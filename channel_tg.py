#!/usr/bin/env python3
"""Telethon 通道层（无 SSE、无流式，与 OpenCode 交互细节无关）。

职责：
- 连接：从环境变量 TG_API_ID / TG_API_HASH 读取凭据，复用 session 文件
  （TG_SESSION_PATH，默认仓库目录下 bridge.session；本进程是唯一长期持有者）。
- 监听：来自目标用户（TG_APPROVER_ID 且非 outgoing）的新消息，
  通过回调 on_message(m) 交给上层（core/main）。自己发出的消息不回调。
- 发送：单条 ≤4096，按 ~3800 分片；FloodWait ≤60s 睡眠重试，>60s 记日志并抛错。
- 删除：delete(ids) 撤回消息（私聊里对双方生效，revoke=True 语义），
  供斜杠命令延时双向删除用（core 调度）。
- 防回环：记录自己发出的 msg id（兜底；主规则是只回调 incoming 白名单消息）。
- 来电：register_calls()/handle_call_event()——收 UpdatePhoneCall 且是
  本账号为被叫的待接听来电（PhoneCallRequested/Waiting 且 admin_id 非本账号）
  时直接 DiscardCallRequest 挂断（busy），不接听、不发起、不碰媒体。
- 文档发送：send_documents(paths, reply_to)——非图片文件（PDF/zip/音频等）按
  document 发（force_document=True）；单文件失败只记日志不抛错，继续发剩余。
"""
import asyncio
import os
import re
import time
from pathlib import Path

from telethon import TelegramClient, events
from telethon.errors import BadRequestError, FloodWaitError
from telethon.tl import types as tl_types
from telethon.tl.functions.account import UpdateStatusRequest
from telethon.tl.functions.messages import SetTypingRequest
from telethon.tl.functions.phone import DiscardCallRequest

from common import log
from mdrender import render_chunks

BASE = Path(__file__).resolve().parent
TG_LIMIT = 4096
MAX_CHUNK = 3800          # 分片上限，给 reply/格式留余量
FLOOD_MAX_WAIT = 60       # FloodWait 超过该秒数：记日志并放弃
FLOOD_RETRIES = 3
SEND_GAP = 0.3            # 分片间隔
CALL_AUTO_HANGUP = True   # 收到入站来电直接挂断（默认开）
TYPING_REFRESH_S = 3.0    # 「正在输入」状态约 5s 过期：目标 3s 一刷，留网络余量
TYPING_ONLINE_EVERY_S = 30.0  # 在线保活降频（避免与 setTyping 串行顶过 5s 过期线）
FETCH_MAX_PAGES = 20      # 补漏轮询最多翻的页数（每页 100）
TG_CAPTION_LIMIT = 1024   # 图文同条时 caption 字数上限（Telegram 限制）

def _session_path():
    """Telegram session 文件路径（TG_SESSION_PATH，可相对仓库目录）。"""
    raw = (os.environ.get("TG_SESSION_PATH") or "bridge.session").strip()
    p = Path(raw).expanduser()
    return p if p.is_absolute() else BASE / p

def _env_int(name):
    """读取整数环境变量；空值返回 0，非法值抛 ChannelError。"""
    raw = (os.environ.get(name) or "").strip()
    if not raw:
        return 0
    try:
        return int(raw)
    except ValueError as e:
        raise ChannelError(f"environment variable {name} must be an integer") from e

# 目标对话与白名单发送者（TG_TARGET 可为 username 或数字 id）
TARGET = (os.environ.get("TG_TARGET") or "").strip()
APPROVER_ID = _env_int("TG_APPROVER_ID")
# 入站引用：被引用消息若是本账号自己发的，prompt 里的署名（可用 QUOTE_SELF_LABEL 覆盖）
QUOTE_SELF_LABEL = (os.environ.get("QUOTE_SELF_LABEL") or "桥接账号").strip()

def _load_credentials():
    """从环境变量读取 Telegram api_id / api_hash。"""
    api_id = (os.environ.get("TG_API_ID") or "").strip()
    api_hash = (os.environ.get("TG_API_HASH") or "").strip()
    if not api_id or not api_hash:
        raise ChannelError("missing TG_API_ID / TG_API_HASH in environment")
    try:
        api_id_int = int(api_id)
    except ValueError as e:
        raise ChannelError("TG_API_ID must be an integer") from e
    return api_id_int, api_hash

def chunks(text, size=MAX_CHUNK):
    """按行切分片（与 notify_worker.chunks 同逻辑）。"""
    text = (text or "").strip()
    if len(text) <= size:
        return [text]
    out, cur = [], ""
    for line in text.splitlines(keepends=True):
        if len(cur) + len(line) > size:
            if cur:
                out.append(cur.rstrip())
            cur = line
            while len(cur) > size:
                out.append(cur[:size])
                cur = cur[size:]
        else:
            cur += line
    if cur.strip():
        out.append(cur.rstrip())
    return out


def _peer_display(ent):
    """对话对象的可读名（first_name/title/username 任取其一；都缺省用 id）。"""
    for attr in ("first_name", "title", "username"):
        v = str(getattr(ent, attr, None) or "").strip()
        if v:
            return v
    return str(getattr(ent, "id", "") or "?")


def _is_reply_invalid_error(e):
    """Telegram 报错是否「引用目标无效/不可引用」。

    只认明确指向 reply 的 BadRequest 文案（如被引用消息已删时 Telegram
    回「Replied message not found」类错误）；普通网络错误 / FloodWait /
    其它 BadRequest（HTML 实体被拒等）一律不算——它们不该触发去引用
    重试（防重复发送、防掩盖真实错误）。"""
    s = str(e or "").lower()
    return "repli" in s and ("not found" in s or "invalid" in s)


class ChannelError(Exception):
    pass

def is_incoming_pending_call(pc, my_id=None):
    """phone_call 是否「本账号为被叫方的待接听来电」。

    Telethon 1.46.0 源码：PhoneCallRequested / PhoneCallWaiting 中
    admin_id 是主叫（发起方）、participant_id 是被叫；本桥接不发起通话，
    所以 admin_id != 本账号 即视为入站待接听。my_id 未知时退化为
    「凡 Requested/Waiting 都算」（桥接不主动外呼，收到的就是别人打来的）。
    """
    if not isinstance(pc, (tl_types.PhoneCallRequested, tl_types.PhoneCallWaiting)):
        return False
    admin = getattr(pc, "admin_id", None)
    if my_id is None:
        return True
    return admin is None or admin != my_id


class Channel:
    def __init__(self):
        self.client = None
        self.entity = None
        self.entity_id = None
        self.on_message = None          # 上层注册：async def on_message(m)
        self.my_id = None               # 本账号的 user id，来电判定用
        self.sent_ids = set()           # 自己发出的 msg id，防回环兜底
        self._typing_count = 0          # typing 引用计数（命令与 chat 可能并发）
        self._typing_task = None
        self._typing_cancel_task = None  # stop 后清状态的一次性任务引用（防 GC）
        self._typing_action = "typing"   # "typing" | "record"（语音回复显示「录音中…」）

    def start_typing(self):
        """开始「正在输入」指示（引用计数）。

        注意：发消息并不会自动清掉服务端的输入状态（旧注释「短回复发出后
        Telegram 会自动清掉」的假设是错的，见 2026-12-21 残留 typing 报告）；
        清除靠 stop_typing 计数归零时补发的 SendMessageCancelAction。"""
        self._typing_count += 1
        if self._typing_task is None or self._typing_task.done():
            self._typing_task = asyncio.create_task(self._typing_loop())

    def stop_typing(self):
        """结束一次「正在输入」；计数归零时停刷新任务并清掉服务端状态。

        只取消本地刷新任务不够：最后一次 setTyping 距今 <5s 时（刷新周期
        3s，概率性发生），服务端的输入状态要再挂到约 5s 自然过期——表现为
        「回复已发出、对方仍看到 typing 1–3s」（2026-12-21 用户报告）。
        所以计数归零时补发一条 SendMessageCancelAction 立即清除。"""
        self._typing_count = max(0, self._typing_count - 1)
        if self._typing_count == 0 and self._typing_task is not None:
            self._typing_task.cancel()
            self._typing_task = None
            self._schedule_typing_cancel()

    def _typing_tl_action(self):
        if self._typing_action == "record":
            return tl_types.SendMessageRecordAudioAction()
        return tl_types.SendMessageTypingAction()

    async def set_typing_action(self, kind="typing"):
        """切换「输入状态」类型并立即刷一次（无活跃 typing 时只记类型）。

        kind="record" → SendMessageRecordAudioAction（显示「录音中…」）；
        其它 → SendMessageTypingAction。
        """
        self._typing_action = "record" if kind == "record" else "typing"
        if not self._typing_count or self._typing_task is None:
            return
        if self.client is None or self.entity is None:
            return
        try:
            peer = await self.client.get_input_entity(self.entity)
            await self.client(SetTypingRequest(
                peer, self._typing_tl_action()))
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            log(f"typing action switch failed (non-fatal): {e}")

    def _schedule_typing_cancel(self):
        """fire-and-forget：SetTypingRequest(SendMessageCancelAction)。

        发送前在 _send_typing_cancel 里重查 _typing_task：stop 之后新
        turn 紧接着 start（命令与 chat 并发时可能）就跳过，避免把新 turn
        刚建立的输入状态误清掉；失败只记日志（残留 ≤5s 自然过期，等同
        修复前行为，无害）。"""
        if self.client is None or self.entity is None:
            return
        task = asyncio.create_task(self._send_typing_cancel())
        self._typing_cancel_task = task
        task.add_done_callback(
            lambda _t: setattr(self, "_typing_cancel_task", None))

    async def _send_typing_cancel(self):
        try:
            peer = await self.client.get_input_entity(self.entity)
            if self._typing_task is not None:   # 等待期间新 turn 已开刷，别误清
                return
            await self.client(SetTypingRequest(
                peer, tl_types.SendMessageCancelAction()))
            log("typing status canceled (SendMessageCancelAction)")
        except Exception as e:  # noqa: BLE001
            log(f"typing cancel failed (non-fatal): {e}")

    async def _typing_loop(self):
        """保活「正在输入」：把两次 setTyping 的间隔钉在 TYPING_REFRESH_S。

        旧实现的间隔 = sleep(4) + UpdateStatus RTT + setTyping RTT：网络稍慢
        （两条 RPC 合计 ≥1s）间隔就超过约 5s 的过期线，等待期 typing 周期性
        闪断且不落任何日志（两次 RPC 都成功）。修复：
        - setTyping 先发（关键路径）；在线保活降频到每 TYPING_ONLINE_EVERY_S
          一次，不再每轮占用刷新预算（RTT 计入本轮 t0，不影响下一刷间隔）；
        - 睡眠扣除本轮已耗时间，两次 setTyping 间隔稳定 ≈ TYPING_REFRESH_S
          （3s < 5s 过期线）；
        - 失败 2s 后快速重试（旧固定睡满 4s）；FloodWait 按服务端秒数等待
          （Telethon 对 ≤60s 的 flood 就地睡眠重试，这里收到的都是 >60s）。
        """
        last_online = 0.0
        while True:
            t0 = time.monotonic()
            try:
                if self.client is not None and self.entity is not None:
                    # Telethon 1.46 没有 send_chat_action，用原始 SetTypingRequest
                    peer = await self.client.get_input_entity(self.entity)
                    await self.client(SetTypingRequest(
                        peer, self._typing_tl_action()))
                    # 同时保活「在线」状态（长任务期间否则会掉 offline）
                    now = time.monotonic()
                    if now - last_online >= TYPING_ONLINE_EVERY_S:
                        last_online = now
                        try:
                            await self.client(UpdateStatusRequest(offline=False))
                        except Exception as e:  # noqa: BLE001
                            log(f"online keepalive failed (non-fatal): {e}")
            except asyncio.CancelledError:
                raise
            except FloodWaitError as e:
                log(f"typing action FloodWait={e.seconds}s (non-fatal)")
                await asyncio.sleep(min(float(e.seconds), 300.0) + 1)
                continue
            except Exception as e:  # noqa: BLE001
                log(f"typing action failed (non-fatal): {e}")
                await asyncio.sleep(2.0)
                continue
            await asyncio.sleep(
                max(0.3, TYPING_REFRESH_S - (time.monotonic() - t0)))

    async def connect(self):
        if not TARGET:
            raise ChannelError("missing TG_TARGET in environment")
        if not APPROVER_ID:
            raise ChannelError("missing TG_APPROVER_ID in environment")
        api_id, api_hash = _load_credentials()
        self.client = TelegramClient(str(_session_path()), api_id, api_hash)
        await self.client.connect()
        if not await self.client.is_user_authorized():
            raise ChannelError("session is not authorized")
        self.entity = await self.client.get_entity(TARGET)
        self.entity_id = self.entity.id
        log(f"channel connected: target={TARGET} id={self.entity_id}")
        return self

    def register(self):
        """注册新消息事件。回调里只放行白名单发送者的 incoming。"""
        ch = self

        @ch.client.on(events.NewMessage(chats=ch.entity_id))
        async def _handler(event):  # noqa: ANN001
            m = event.message
            try:
                if m.out:
                    return
                if getattr(m, "sender_id", None) != APPROVER_ID:
                    return
                if m.id in ch.sent_ids:
                    log(f"loop-guard: skipping own msg id={m.id}")
                    return
                if ch.on_message is not None:
                    await ch.on_message(m)
            except Exception as e:  # noqa: BLE001
                log(f"event handler failed msg={getattr(m, 'id', '?')}: {e}")

    def register_calls(self, my_id=None):
        """注册来电监听：UpdatePhoneCall → 入站待接听 → 直接挂断（不接听）。"""
        ch = self
        if my_id is not None:
            ch.my_id = my_id

        @ch.client.on(events.Raw(tl_types.UpdatePhoneCall))
        async def _call_handler(event):  # noqa: ANN001
            try:
                await ch.handle_call_event(event, ch.my_id)
            except Exception as e:  # noqa: BLE001
                log(f"call handler error (non-fatal): {e}")

    async def handle_call_event(self, event, my_id=None):
        """收到 UpdatePhoneCall：入站待接听 → 不接听直接 Discard（最大努力）。

        只处理来电（Requested/Waiting 且主叫非本账号）；不发起、不接听媒体、
        不录音；discard 用 phone.DiscardCallRequest(peer=InputPhoneCall,
        duration=0, reason=PhoneCallDiscardReasonBusy, connection_id=0)。
        任何失败只记日志（返回 False），不影响桥接其它功能。
        返回是否发起了 discard。
        """
        if not CALL_AUTO_HANGUP:
            return False
        pc = getattr(event, "phone_call", None)
        if not is_incoming_pending_call(pc, my_id):
            log(f"call update ignored (not incoming-pending): "
                f"{type(pc).__name__ if pc is not None else 'None'}")
            return False
        peer = tl_types.InputPhoneCall(id=pc.id, access_hash=pc.access_hash)
        try:
            await self.client(DiscardCallRequest(
                peer=peer, duration=0,
                reason=tl_types.PhoneCallDiscardReasonBusy(),
                connection_id=0, video=getattr(pc, "video", None)))
            log(f"incoming call from admin_id={getattr(pc, 'admin_id', '?')} "
                f"call_id={pc.id} -> discard sent (busy)")
            return True
        except Exception as e:  # noqa: BLE001
            log(f"incoming call from admin_id={getattr(pc, 'admin_id', '?')} "
                f"call_id={getattr(pc, 'id', '?')} -> discard failed "
                f"(non-fatal): {e}")
            return False

    async def _send_text_once(self, raw_chunk, html_chunk, reply_to):
        """单个文本分片的一次完整尝试（FloodWait 由调用方兜）。

        顺序：HTML → （BadRequest 非引用类）纯文本；任一步撞上「引用
        目标无效」（_is_reply_invalid_error，如被引用消息已删）就去掉
        引用把**同一种格式**重试一次——正文不丢、只丢引用；其余错误
        原样抛。返回 (msg, reply_dropped)。
        """
        try:
            return await self.client.send_message(
                self.entity, html_chunk, parse_mode="HTML",
                reply_to=reply_to), False
        except BadRequestError as e:
            if reply_to is not None and _is_reply_invalid_error(e):
                log(f"quote target invalid ({e}); resending chunk without quote")
                return await self.client.send_message(
                    self.entity, html_chunk, parse_mode="HTML",
                    reply_to=None), True
            # 转换层是保守子集，正常不会触发；万一 Telegram 拒收
            # HTML 实体，退回纯文本保住这条回复（不丢消息）。
            log(f"HTML send rejected ({e}); fallback to plain chunk")
            try:
                return await self.client.send_message(
                    self.entity, raw_chunk, parse_mode=None,
                    reply_to=reply_to), False
            except BadRequestError as e2:
                if reply_to is not None and _is_reply_invalid_error(e2):
                    log(f"quote target invalid ({e2}); resending plain "
                        f"chunk without quote")
                    return await self.client.send_message(
                        self.entity, raw_chunk, parse_mode=None,
                        reply_to=None), True
                raise

    async def send(self, text, reply_to=None):
        """发送文本：分片 + FloodWait 重试。返回发出去的 msg id 列表。

        FloodWait >60s 或重试耗尽时抛 ChannelError（调用方决定如何上报）。
        引用目标失效（2026-12-22 reviewfix）：分片带 reply_to 被 Telegram
        以「Replied message not found」类 BadRequest 拒收时，去引用重试
        一次该片（正文不丢、只丢引用）；普通网络/FloodWait/其它错误不
        重试，避免重复发送。
        """
        if self.client is None or self.entity is None:
            raise ChannelError("channel not connected")
        sent = []
        rendered = render_chunks(text, chunks, MAX_CHUNK, TG_LIMIT - 96)
        for i, (raw_chunk, html_chunk) in enumerate(rendered):
            if not html_chunk:
                continue
            attempt = 0
            while True:
                try:
                    msg, _dropped = await self._send_text_once(
                        raw_chunk, html_chunk, reply_to if i == 0 else None)
                    self.sent_ids.add(msg.id)
                    sent.append(msg.id)
                    break
                except FloodWaitError as e:
                    if e.seconds > FLOOD_MAX_WAIT or attempt >= FLOOD_RETRIES:
                        log(f"send FloodWait={e.seconds}s, giving up "
                            f"(chunk {i + 1}/{len(rendered)}): {raw_chunk[:80]!r}")
                        raise ChannelError(f"floodwait {e.seconds}s") from e
                    attempt += 1
                    log(f"send FloodWait={e.seconds}s, sleeping and retry "
                        f"(attempt {attempt}/{FLOOD_RETRIES})")
                    await asyncio.sleep(e.seconds + 1)
            await asyncio.sleep(SEND_GAP)
        if sent:
            log(f"sent {len(sent)} chunk(s) reply_to={reply_to}: "
                f"{(text or '')[:60]!r}")
        return sent

    async def delete(self, msg_ids, entity=None):
        """撤回消息（私聊里对双方生效；Telethon delete_messages 默认 revoke=True）。

        msg_ids：消息 id 列表（桥接自己发的回复分片 + 用户发来的命令消息）。
        FloodWait ≤60s 睡眠后重试一次；再失败抛 ChannelError，调用方只记日志。
        """
        if self.client is None:
            raise ChannelError("channel not connected")
        ids = [i for i in (msg_ids or []) if i]
        if not ids:
            return
        target = entity or self.entity
        for attempt in (1, 2):
            try:
                await self.client.delete_messages(target, ids)
                log(f"deleted {len(ids)} message(s) (revoke): {ids}")
                return
            except FloodWaitError as e:
                if e.seconds > FLOOD_MAX_WAIT or attempt >= 2:
                    raise ChannelError(f"delete floodwait {e.seconds}s") from e
                log(f"delete FloodWait={e.seconds}s, sleeping and retry")
                await asyncio.sleep(e.seconds + 1)

    async def send_photos(self, paths, reply_to=None):
        """发送本地图片文件（可多张；Telethon send_file 对图片自动按 photo 发）。

        返回发出去的 msg id 列表（与 send() 一致，供延时撤回等逻辑用）；
        FloodWait 处理与 send() 相同（≤60s 睡眠重试，超限抛 ChannelError）。
        引用目标失效（2026-12-22 reviewfix）同 send()：明确指向 reply 的
        BadRequest → 该图去引用重试一次，图不丢。
        """
        if self.client is None or self.entity is None:
            raise ChannelError("channel not connected")
        sent = []
        for p in (paths or []):
            attempt = 0
            while True:
                try:
                    try:
                        msg = await self.client.send_file(
                            self.entity, p, reply_to=reply_to, parse_mode=None)
                    except BadRequestError as e:
                        if reply_to is not None and _is_reply_invalid_error(e):
                            log(f"quote target invalid ({e}); resending "
                                f"photo without quote: {p}")
                            msg = await self.client.send_file(
                                self.entity, p, reply_to=None, parse_mode=None)
                        else:
                            raise
                    self.sent_ids.add(msg.id)
                    sent.append(msg.id)
                    break
                except FloodWaitError as e:
                    if e.seconds > FLOOD_MAX_WAIT or attempt >= FLOOD_RETRIES:
                        log(f"send_photos FloodWait={e.seconds}s, giving up: {p}")
                        raise ChannelError(f"floodwait {e.seconds}s") from e
                    attempt += 1
                    log(f"send_photos FloodWait={e.seconds}s, sleeping and retry "
                        f"(attempt {attempt}/{FLOOD_RETRIES})")
                    await asyncio.sleep(e.seconds + 1)
            await asyncio.sleep(SEND_GAP)
        if sent:
            log(f"sent {len(sent)} photo(s) reply_to={reply_to}: {[str(p) for p in paths]}")
        return sent

    async def send_voice_note(self, path, reply_to=None):
        """发送本地 Ogg Opus 语音条（voice_note=True；ext.send_voice 用）。

        返回发出去的 msg id 列表（与 send()/send_photos() 一致）；FloodWait
        处理同 send_photos（≤60s 睡眠重试，超限抛 ChannelError）；引用目标
        失效去引用重试一次（同 send() 语义，语音不丢）。
        """
        if self.client is None or self.entity is None:
            raise ChannelError("channel not connected")
        attempt = 0
        while True:
            try:
                try:
                    msg = await self.client.send_file(
                        self.entity, path, voice_note=True,
                        reply_to=reply_to, parse_mode=None)
                except BadRequestError as e:
                    if reply_to is not None and _is_reply_invalid_error(e):
                        log(f"quote target invalid ({e}); resending voice "
                            f"note without quote: {path}")
                        msg = await self.client.send_file(
                            self.entity, path, voice_note=True,
                            reply_to=None, parse_mode=None)
                    else:
                        raise
                self.sent_ids.add(msg.id)
                log(f"sent 1 voice note reply_to={reply_to}: {path}")
                return [msg.id]
            except FloodWaitError as e:
                if e.seconds > FLOOD_MAX_WAIT or attempt >= FLOOD_RETRIES:
                    log(f"send_voice_note FloodWait={e.seconds}s, "
                        f"giving up: {path}")
                    raise ChannelError(f"floodwait {e.seconds}s") from e
                attempt += 1
                log(f"send_voice_note FloodWait={e.seconds}s, sleeping and "
                    f"retry (attempt {attempt}/{FLOOD_RETRIES})")
                await asyncio.sleep(e.seconds + 1)

    async def send_inline(self, blocks, reply_to=None):
        """图文同条（2026-12-21）：文字合成一段 caption 跟着图片一条消息发。

        blocks 有序 [("text", str) | ("image", path)]。TG 不能在同一条消息里任意穿插图文，只能把文字放进图片的 caption（默认文字在图下方）。
        - caption ≤ 1024 字：第一张图带 caption，其余图沿用原 send_photos 补发。
        - caption 太长：退回旧路径（send_photos + send(text)）。
        返回 msg id 列表。
        """
        if self.client is None or self.entity is None:
            raise ChannelError("channel not connected")
        images = [v for k, v in (blocks or []) if k == "image"]
        text = "\n".join(str(v).strip() for k, v in (blocks or [])
                         if k == "text" and str(v).strip())
        if not images:
            return await self.send(text, reply_to=reply_to)
        if not text:
            return await self.send_photos(images, reply_to=reply_to)
        if len(text) > TG_CAPTION_LIMIT:
            log(f"send_inline caption too long ({len(text)} > {TG_CAPTION_LIMIT}), "
                f"fallback to separate photo+text")
            sent = await self.send_photos(images, reply_to=reply_to)
            sent += await self.send(text)
            return sent
        attempt = 0
        while True:
            try:
                try:
                    msg = await self.client.send_file(
                        self.entity, images[0], caption=text, reply_to=reply_to,
                        parse_mode=None)
                except BadRequestError as e:
                    if reply_to is not None and _is_reply_invalid_error(e):
                        log(f"quote target invalid ({e}); resending inline "
                            f"photo+caption without quote")
                        msg = await self.client.send_file(
                            self.entity, images[0], caption=text, reply_to=None,
                            parse_mode=None)
                    else:
                        raise
                break
            except FloodWaitError as e:
                if e.seconds > FLOOD_MAX_WAIT or attempt >= FLOOD_RETRIES:
                    log(f"send_inline FloodWait={e.seconds}s, giving up")
                    raise ChannelError(f"floodwait {e.seconds}s") from e
                attempt += 1
                log(f"send_inline FloodWait={e.seconds}s, sleeping and retry "
                    f"(attempt {attempt}/{FLOOD_RETRIES})")
                await asyncio.sleep(e.seconds + 1)
        self.sent_ids.add(msg.id)
        sent = [msg.id]
        if len(images) > 1:
            sent += await self.send_photos(images[1:], reply_to=reply_to)
        log(f"sent inline photo+caption (caption={len(text)} chars, "
            f"{len(images)} image(s)): {text[:60]!r}")
        return sent

    async def send_documents(self, paths, reply_to=None):
        """发送本地非图片文件（文档/PDF/zip/音频等；force_document=True）。

        与 send_photos 的差异：单个文件失败**不抛错**（记日志后继续发剩余
        文件），避免阻断后续文本发送；FloodWait ≤60s 睡眠重试，超限跳过该文件。
        返回成功发出去的 msg id 列表。
        """
        if self.client is None or self.entity is None:
            raise ChannelError("channel not connected")
        sent = []
        for p in (paths or []):
            attempt = 0
            while True:
                try:
                    msg = await self.client.send_file(
                        self.entity, p, reply_to=reply_to,
                        force_document=True, parse_mode=None)
                    self.sent_ids.add(msg.id)
                    sent.append(msg.id)
                    break
                except FloodWaitError as e:
                    if e.seconds > FLOOD_MAX_WAIT or attempt >= FLOOD_RETRIES:
                        log(f"send_documents FloodWait={e.seconds}s, "
                            f"skip file: {p}")
                        break            # 跳过该文件，继续下一个
                    attempt += 1
                    log(f"send_documents FloodWait={e.seconds}s, retry "
                        f"(attempt {attempt}/{FLOOD_RETRIES})")
                    await asyncio.sleep(e.seconds + 1)
                except Exception as e:  # noqa: BLE001
                    log(f"send_documents failed for {p} (skip, non-fatal): {e}")
                    break            # 跳过该文件，继续下一个
            await asyncio.sleep(SEND_GAP)
        if sent:
            log(f"sent {len(sent)} document(s) reply_to={reply_to}: "
                f"{[str(p) for p in paths]}")
        return sent

    async def download_media(self, message, dest_dir):
        """下载消息里的媒体到桥接自己的目录，返回本地文件路径（失败返回 None）。

        文件名：<UTC时间戳>_<msg id>_<原文件名或按 mime 推断的扩展名>。dest_dir 由
        core 传入（MEDIA_IN_DIR），不污染其他目录。尽量保留原文件名与扩展名，
        方便 core 用路径引用交给 agent。
        """
        if self.client is None:
            raise ChannelError("channel not connected")
        dest = Path(dest_dir)
        dest.mkdir(parents=True, exist_ok=True)
        mid = getattr(message, "id", "x")
        ts = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        fobj = getattr(message, "file", None)
        orig = str(getattr(fobj, "name", None) or "") if fobj is not None else ""
        orig = Path(orig).name if orig else ""
        safe = re.sub(r"[^0-9A-Za-z._\-\u4e00-\u9fff]+", "_", orig)[:120]
        if safe and safe not in (".", ".."):
            fname = f"{ts}_{mid}_{safe}"
        else:
            suffix = ".bin"
            doc = getattr(message, "document", None)
            if doc is not None:
                mime = str(getattr(doc, "mime", None)
                           or getattr(doc, "mime_type", None) or "").lower()
                for mt, ext in (("image/png", ".png"), ("image/jpeg", ".jpg"),
                                ("image/webp", ".webp"), ("image/gif", ".gif")):
                    if mime == mt:
                        suffix = ext
                        break
            fname = f"img_{ts}_{mid}{suffix}"
        path = await self.client.download_media(message, file=str(dest / fname))
        return str(path) if path else None

    async def download_media_all(self, message, dest_dir):
        """下载消息里的全部媒体段（供 core 多段媒体路径使用）。

        TG 一条消息只有一个媒体段，所以等价于 download_media 包一层：
        返回 [(seg_type, path, name), ...]（仅成功项）——
        - seg_type: "image"（photo / mime image/* 的 document）或 "file"；
        - path: 本地文件路径（str）；
        - name: 原文件名（document.file.name，无则 ""）。
        下载失败返回 []（core._process_image 按空列表走失败提示分支）。
        """
        path = await self.download_media(message, dest_dir)
        if not path:
            return []
        is_img = bool(getattr(message, "photo", None))
        if not is_img:
            doc = getattr(message, "document", None)
            mime = str(getattr(doc, "mime", None)
                       or getattr(doc, "mime_type", None) or "").lower()
            is_img = mime.startswith("image/")
        seg_type = "image" if is_img else "file"
        name = str(getattr(getattr(message, "file", None), "name", "") or "")
        return [(seg_type, str(path), name)]

    # ---------- 入站引用（2026-12-21，quote 双向支持） ----------
    def _quote_media_desc(self, q):
        """被引用消息的媒体类型标记；纯文本/链接预览返回 ''。

        链接 web 预览（MessageMediaWebPage）不算媒体（与 core._is_real_media
        同判定；Telethon 1.46 的 Message.photo 在预览带图时会返回预览图）。"""
        media = getattr(q, "media", None)
        if media is None or type(media).__name__ == "MessageMediaWebPage":
            return ""
        if getattr(q, "voice", None):
            return "[语音]"
        if getattr(q, "video", None) or getattr(q, "video_note", None):
            return "[视频]"
        if getattr(q, "audio", None):
            return "[音频]"
        if getattr(q, "sticker", None):
            return "[贴纸]"
        if getattr(q, "photo", None):
            return "[图片]"
        doc = getattr(q, "document", None)
        if doc is not None:
            mime = str(getattr(doc, "mime", None)
                       or getattr(doc, "mime_type", None) or "").lower()
            if mime.startswith("image/"):
                return "[图片]"
            name = str(getattr(getattr(q, "file", None), "name", "") or "")
            return f"[文件：{name}]" if name else "[文件]"
        return "[媒体消息]"

    async def get_quote(self, m):
        """入站引用信息：m 是对某条消息的引用回复时取被引用内容。

        返回 {"name": str, "text": str}——name 是被引用消息的署名（对方=
        对话对象名；本账号自己发的=QUOTE_SELF_LABEL），text 是
        「媒体类型标记 + 文字/caption」（纯文本就只有文字；取不到原文时
        text 为空串，core.format_quote_block 会用占位文案兜底）。
        m 不是引用回复（无 reply_to_msg_id）返回 None。
        **绝不抛错**：拉取失败/消息已删只记日志并回空 text（降级不阻塞）。
        """
        rid = getattr(m, "reply_to_msg_id", None)
        if not rid:
            return None
        quoted = None
        try:
            quoted = await self.client.get_messages(self.entity, ids=int(rid))
        except Exception as e:  # noqa: BLE001
            log(f"get_quote: fetch quoted msg {rid} failed (non-fatal): {e}")
            quoted = None
        if quoted is None or isinstance(quoted, tl_types.MessageService):
            # 已删除/不可取/服务消息：给占位（text 空），不让整条消息失败
            return {"name": "", "text": ""}
        name = (QUOTE_SELF_LABEL if getattr(quoted, "out", False)
                else _peer_display(self.entity))
        desc = self._quote_media_desc(quoted)
        body = str(getattr(quoted, "message", "") or "").strip()
        text = f"{desc} {body}".strip() if (desc or body) else ""
        return {"name": name, "text": text}

    async def fetch_new(self, cursor, limit=100):
        """补漏轮询：返回 chat 里 id > cursor 的 incoming 消息（按 id 升序）。

        只放行白名单发送者的 incoming，与事件回调同一过滤规则；
        已处理过的 id 由调用方（main 的 dispatch 游标）挡掉。
        """
        # 用 iter_messages 从旧到新全量翻页（get_messages(min_id, limit) 只给
        # 最新 limit 条，积压多时会漏掉中间的 pending 消息）；封顶 page 数。
        picked = []
        async for m in self.client.iter_messages(
                self.entity, min_id=cursor, reverse=True, limit=limit * FETCH_MAX_PAGES):
            if m.id <= cursor:
                continue
            if m.out or getattr(m, "sender_id", None) != APPROVER_ID:
                continue
            picked.append(m)
        return picked

    async def latest_id(self):
        msgs = await self.client.get_messages(self.entity, limit=1)
        return msgs[0].id if msgs else 0

    async def disconnect(self):
        try:
            await self.client.disconnect()
        except Exception:  # noqa: BLE001
            pass
