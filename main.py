#!/usr/bin/env python3
"""桥接常驻入口（单 Telegram 通道）。

- 连接 Telegram（channel_tg，Telethon），登记入站消息与来电事件；
- 每条 incoming 经 Inbox 持久化游标去重后交给 core.Bridge；
- 每 60 秒周期：可选通知扩展（notify_worker，见 NOTIFY_WORKER_DIR）+ 桥接
  自维护（每日 compact / 静音 outbox 出箱）+ 补漏轮询；
- 持久化状态在 state/tg/（cursor / inbox / main / goal / quiet_outbox /
  ntf_dead / media）。

可选通知扩展：设置环境变量 NOTIFY_WORKER_DIR 指向包含 notify_worker.py 的
目录（也可让 Python 直接 import 到），未提供或导入失败时全部通知相关功能
自动跳过，桥接其余功能照常工作。

启动：python3 main.py
自检：python3 main.py --check
"""
import argparse
import asyncio
import fcntl
import os
import signal
import sys
import time
from pathlib import Path

sys.path.insert(0, str(Path(__file__).resolve().parent))

from common import log, atomic_write_json, load_json          # noqa: E402
import channel_tg as channel_tg_mod                            # noqa: E402
import core as core_mod                                        # noqa: E402
import oc as oc_mod                                            # noqa: E402
import profiles                                                # noqa: E402

# 可选通知扩展：notify_worker.py 不在本仓库内，通过 NOTIFY_WORKER_DIR 或
# 现有 sys.path 导入；失败不影响主流程。
_notify_dir = (os.environ.get("NOTIFY_WORKER_DIR") or "").strip()
if _notify_dir:
    _nd = Path(_notify_dir).expanduser()
    if _nd.is_dir():
        sys.path.insert(0, str(_nd))
try:
    import notify_worker  # noqa: E402
except Exception as _e:  # noqa: BLE001
    notify_worker = None
    if _notify_dir:
        log(f"optional notify_worker not loaded from {_notify_dir}: {_e}")

CYCLE_INTERVAL = 60
CHANNEL_ERRORS = (channel_tg_mod.ChannelError,)


class NotifyClient:
    """传给可选 notify_worker 的通道适配器。

    notify_worker 只需要 send_message() / send_image() / send_ephemeral()；
    这里基于 Telethon 客户端与 Channel 提供，单通道无扇出。
    """

    def __init__(self, ch):
        self.ch = ch

    async def send_message(self, entity, text, parse_mode=None, **kw):
        return await self.ch.client.send_message(
            entity, text, parse_mode=parse_mode, **kw)

    async def send_image(self, entity, path, caption=None):
        return await self.ch.client.send_file(
            entity, path, caption=caption or "", parse_mode=None)

    async def send_ephemeral(self, entity, text, delete_after=10):
        msg = await self.send_message(entity, text, parse_mode=None)
        ids = [getattr(msg, "id", None)]
        ids = [i for i in ids if i]
        if ids:
            asyncio.create_task(self._delete_later(entity, ids, delete_after))
        return msg

    async def _delete_later(self, entity, ids, delay):
        try:
            await asyncio.sleep(delay)
            await self.ch.client.delete_messages(entity, ids)
        except Exception as e:  # noqa: BLE001
            log(f"notify ephemeral delete failed ({type(e).__name__}: {e})")


class Inbox:
    """入站可靠性：先落盘再入队，处理完成才 ack。

    - cursor.json 只存「已全部处理完」的最高位（acked_max 在 pending 清空时
      才写入），重启补漏不会重复处理已 ack 的消息；
    - inbox.json 存 {cursor, acked_max, pending}：pending 是已收到未完成的
      消息 id（有序）；acked_max 是历史最高 ack 位（pending 清空时才成为
      新 cursor，中间无空洞）；
    - ack 规则：pending 非空时 cursor = min(pending)-1（不跳过未完成的）；
      pending 清空时 cursor = acked_max（所有见过的都处理完了）。
    """

    def __init__(self, state_dir):
        sd = Path(state_dir)
        self.inbox_path = sd / "inbox.json"
        self.cursor_path = sd / "cursor.json"
        state = load_json(self.inbox_path, {}) or {}
        self.pending = [x for x in (state.get("pending") or [])
                        if isinstance(x, int)]
        self.acked_max = int(state.get("acked_max") or 0)
        cur = load_json(self.cursor_path, {}) or {}
        self.last_read_id = int(cur.get("last_read_id") or 0)

    def received(self, mid):
        """收到消息：只记 pending（cursor 不动，防重启丢消息）。"""
        if mid not in self.pending:
            self.pending.append(mid)
            self.pending.sort()
        self._save()

    def ack(self, mid):
        """处理完成：从 pending 移除；pending 清空才推进 cursor。"""
        if mid in self.pending:
            self.pending.remove(mid)
        self.acked_max = max(self.acked_max, int(mid))
        if self.pending:
            self.last_read_id = min(self.pending) - 1
        else:
            self.last_read_id = self.acked_max
        self._save()

    def _save(self):
        atomic_write_json(self.inbox_path, {
            "cursor": self.last_read_id, "acked_max": self.acked_max,
            "pending": self.pending})
        atomic_write_json(self.cursor_path, {"last_read_id": self.last_read_id})


class BridgeApp:
    """一个 Telegram 桥接实例（通道 + Bridge + 游标 + 60s 周期）。"""

    def __init__(self, name, prof):
        self.name = name
        self.profile = prof
        self.channel_mod = channel_tg_mod
        self.state_dir = Path(prof["state_dir"])
        self.ch = None
        self.bridge = None
        self.cursor = None

    async def dispatch(self, m):
        """事件与补漏轮询的唯一分发口：先记 inbox → 去重 → 处理。"""
        cursor = self.cursor
        if (m.id <= cursor.last_read_id or m.id in cursor.pending
                or m.id <= cursor.acked_max):
            return
        cursor.received(m.id)
        await self.bridge.handle_event(m)

    async def cycle_once(self):
        """每分钟周期：可选通知扩展 → 桥接自维护 → 补漏。"""
        now = time.time()
        if notify_worker is not None and self.ch is not None:
            state = notify_worker.load_state(now)
            client, entity = NotifyClient(self.ch), self.ch.entity
            try:
                await notify_worker.outage_recovery_notice(client, entity, state)
            except Exception as e:  # noqa: BLE001
                log(f"cycle: outage notice failed: {e}")
            try:
                delivered = await notify_worker.deliver_due_reminders(
                    client, entity, now)
                if delivered:
                    log(f"cycle: reminders delivered: {delivered}")
            except Exception as e:  # noqa: BLE001
                log(f"cycle: reminder delivery failed: {e}")
            try:
                sent, dropped, held, routed = await notify_worker.drain_queue(
                    client, entity, state, now,
                    quiet_router=self.bridge.route_quiet_notification)
                if sent or dropped or held or routed:
                    log(f"cycle: queue sent={sent} dropped={dropped} "
                        f"held={held} routed={routed} "
                        f"left={len(notify_worker.queue_files())}")
            except Exception as e:  # noqa: BLE001
                log(f"cycle: drain_queue failed: {e}")
        # 桥接自维护：每日 UTC 00:00 自动 compact + 静音 outbox 出箱调度
        try:
            await self.bridge.cycle_maintenance(now)
        except Exception as e:  # noqa: BLE001
            log(f"cycle: bridge maintenance failed: {e}")
        # 补漏：断线/重启期间错过的事件消息
        try:
            if self.cursor.last_read_id is not None:
                missed = await self.ch.fetch_new(self.cursor.last_read_id)
                for m in missed:
                    await self.dispatch(m)
        except Exception as e:  # noqa: BLE001
            log(f"cycle: catch-up poll failed: {e}")

    async def cycle_loop(self):
        while True:
            try:
                await self.cycle_once()
            except Exception as e:  # noqa: BLE001
                log(f"cycle error (non-fatal): {e}")
            await asyncio.sleep(CYCLE_INTERVAL)

    async def run(self, stop_event, check_only=False):
        # 单实例 flock
        self.state_dir.mkdir(parents=True, exist_ok=True)
        bridge_lock = open(self.state_dir / "bridge.lock", "w")
        try:
            fcntl.flock(bridge_lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
        except BlockingIOError:
            print(f"nexus-bridge[{self.name}]: already running")
            return 3

        # 连接层
        ch = self.channel_mod.Channel()
        await ch.connect()
        self.ch = ch
        if check_only:
            me = await ch.client.get_me()
            c = oc_mod.OCClient()
            agents = await c.req("GET", "/api/agent")
            main_state = load_json(self.state_dir / "main.json", {}) or {}
            print(f"ok: {self.name} account={me.id} "
                  f"target={self.channel_mod.TARGET} id={ch.entity_id} "
                  f"opencode_agent_count={len(agents[0]['data'])} "
                  f"main_session={main_state.get('id') or '(将在启动时创建)'}")
            await ch.disconnect()
            return 0

        # 游标：首次启动 = 当前最新消息 id，不回放历史
        cursor = Inbox(self.state_dir)
        self.cursor = cursor
        if not cursor.cursor_path.exists() and not cursor.pending:
            latest = await ch.latest_id()
            cursor.last_read_id = latest
            cursor.acked_max = max(cursor.acked_max, latest)
            cursor._save()
            log(f"[{self.name}] incoming cursor initialized at {latest}")

        # opencode 主 session
        c = oc_mod.OCClient()
        c.bridge_prefix = self.profile["idem_prefix"]
        bridge = core_mod.Bridge(ch, c, notify_worker,
                                 profile=profiles.core_overrides(self.profile))
        self.bridge = bridge
        bridge.ack = cursor.ack
        await bridge.ensure_main_session()
        # 启动恢复：重启前已收到未处理完的消息 → 重放（幂等类安全）
        if cursor.pending:
            try:
                missed = await ch.fetch_new(cursor.last_read_id)
                byid = {m.id: m for m in missed}
                replay, dropped_life = [], 0
                for mid in list(cursor.pending):
                    m = byid.get(mid)
                    if m is None:
                        cursor.ack(mid)
                        log(f"recovery: pending msg={mid} not found in fetch "
                            f"window, acked")
                        continue
                    if core_mod.classify(m.message or "", m) in (
                            "life", "link", "command"):
                        cursor.ack(mid)
                        dropped_life += 1
                    else:
                        replay.append(m)
                if dropped_life:
                    log(f"recovery: dropped {dropped_life} non-idempotent "
                        f"life/link/command item(s) to avoid double-execution")
                for m in replay:
                    log(f"recovery: replay msg={m.id} (idempotent prompt path)")
                    await bridge.handle_event(m)
            except Exception as e:  # noqa: BLE001
                log(f"inbox recovery failed (non-fatal): {e}")

        # 事件 + 周期任务
        ch.on_message = self.dispatch
        ch.register()
        try:
            me = await ch.client.get_me()
            ch.my_id = me.id
        except Exception as e:  # noqa: BLE001
            ch.my_id = None
            log(f"get_me failed, call judge falls back to any-pending: {e}")
        ch.register_calls()
        worker = await bridge.start()
        cycle = asyncio.create_task(self.cycle_loop())
        log(f"[{self.name}] bridge started (serial mode, no SSE)")

        await stop_event.wait()

        cycle.cancel()
        worker.cancel()
        perm_task = getattr(self.bridge, "_perm_task", None)
        if perm_task is not None:
            perm_task.cancel()
        adj_task = getattr(self.bridge, "_perm_adj_task", None)
        if adj_task is not None:
            adj_task.cancel()
        await ch.disconnect()
        log(f"[{self.name}] bridge stopped")
        return 0


async def amain(args):
    app = BridgeApp("tg", profiles.PROFILES["tg"])
    stop = asyncio.Event()

    if args.check:
        return await app.run(stop, check_only=True)

    def _sig(*_):
        log("shutdown signal received")
        stop.set()

    loop = asyncio.get_running_loop()
    for s in (signal.SIGINT, signal.SIGTERM):
        try:
            loop.add_signal_handler(s, _sig)
        except NotImplementedError:
            pass

    return await app.run(stop)


def main():
    ap = argparse.ArgumentParser()
    ap.add_argument("--check", action="store_true",
                    help="一次性自检（连接/凭据/主会话），不常驻不建会话")
    args = ap.parse_args()
    try:
        return asyncio.run(amain(args))
    except CHANNEL_ERRORS as e:
        log(f"channel error: {e}")
        return 2
    except oc_mod.OCError as e:
        log(f"opencode error: {e}")
        return 2


if __name__ == "__main__":
    sys.exit(main())
