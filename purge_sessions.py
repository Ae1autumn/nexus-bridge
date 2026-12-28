#!/usr/bin/env python3
"""定期清理 opencode 会话（独立脚本 + systemd timer，2026-12）。

语义（2026-12-21 用户改版）：**超过 3 天未使用的未活跃会话自动删除**。
- 使用时间取会话的 `time.updated`（缺失时退回 idle/created 的最大值，毫秒）；
- 当前 busy（正在跑 turn）的会话不删，下一轮再看；
- nexus-bridge 当前主会话（state/main.json 的 id）永远不删（豁免保险）；
- 不按目录区分保留：目录规则（/tmp/work 保留）已被年龄规则取代。

timer 每 6 小时唤醒一次，每次扫描全部会话，删掉已陈旧 ≥3 天的；间隔不再
用 state 文件自控（年龄判定本身精确，state 只记 last_run / 统计供观测）。

安全设计：
- 游标翻页拿全量列表（单页 50 上限是实测的，必须翻页）；
- 删除前先 log 一行完整候选列表（含 last_active 与年龄）；
- 删除前逐条 get_session 复查 busy（列表快照可能过期）；DELETE 404 视为已删（幂等）；
- 时间字段缺失的会话不删（无法判定年龄），记日志跳过。

用法：
  python3 purge_sessions.py            # 删陈旧 ≥3 天的非 busy 会话
  ... purge_sessions.py --dry-run    # 只列要删的，不删、不更新状态文件
  ... purge_sessions.py --force      # 忽略 3 天年龄阈值，清掉全部非 busy 会话
  ... purge_sessions.py --check      # 自检：认证 / 列表 / 主会话 / 年龄判定
"""
import argparse
import asyncio
import os
import sys
import time
from pathlib import Path

BASE = Path(__file__).resolve().parent
sys.path.insert(0, str(BASE))

import oc as oc_mod                    # noqa: E402
from common import load_json, atomic_write_json  # noqa: E402

MAIN_STATE_PATH = BASE / "state" / "tg" / "main.json"   # 桥接状态目录
PURGE_STATE_PATH = BASE / "state" / "tg" / "purge_state.json"
LOG_PATH = BASE / "logs" / "purge.log"
INACTIVE_TTL_S = 3 * 86400          # 超过 3 天未使用 → 删

def plog(msg):
    """一行日志：stdout + logs/purge.log（与 bridge.log 分开）。"""
    line = f"[{time.strftime('%Y-%m-%d %H:%M:%S', time.gmtime())} UTC] {msg}"
    print(line, flush=True)
    try:
        LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
        with open(LOG_PATH, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except OSError:
        pass

def last_active_ms(session):
    """会话最后一次使用时间（毫秒 epoch）：time.updated / idle / created 取最大。
    全缺失返回 None（调用方跳过，不删）。"""
    t = (session or {}).get("time") or {}
    vals = [v for v in (t.get("updated"), t.get("idle"), t.get("created"))
            if isinstance(v, (int, float)) and v > 0]
    return max(vals) if vals else None

def load_main_sid():
    st = load_json(MAIN_STATE_PATH, {}) or {}
    return st.get("id")

def load_extra_main_sids():
    """当前桥接的 extra session id 豁免清单（按发送者映射的非主 agent 独立会话）。"""
    sids = []
    st = load_json(MAIN_STATE_PATH, {}) or {}
    for ent in (st.get("extra_sessions") or {}).values():
        esid = (ent or {}).get("id")
        if esid:
            sids.append(esid)
    return sids

def is_busy_item(item):
    """列表项自带 time.busy/idle（实测），busy > idle 即在跑 turn。"""
    t = item.get("time") or {}
    return bool((t.get("busy") or 0) > (t.get("idle") or 0))

def select_victims(sessions, main_sid, now_ms=None, ttl_s=INACTIVE_TTL_S, extra_exempt=None):
    """全量列表 → 要清的陈旧会话（不查 busy，删除阶段单独跳过）。
    年龄按 last_active_ms 算；时间缺失的会话不动（无法判定）；ttl_s<=0 表示不限年龄。"""
    now_ms = now_ms if now_ms is not None else time.time() * 1000
    ttl_ms = ttl_s * 1000
    victims = []
    for s in sessions or []:
        sid = s.get("id")
        if not sid:
            continue
        if main_sid and sid == main_sid:
            continue                       # 主会话豁免（保险）
        if extra_exempt and sid in extra_exempt:
            continue                       # 其它桥接会话（extra session）豁免
        last = last_active_ms(s)
        if last is None:
            continue                       # 时间缺失 → 不动
        if ttl_ms > 0 and (now_ms - last) <= ttl_ms:
            continue                       # 还在 3 天活跃窗内
        victims.append(s)
    return victims

async def run_purge(c, main_sid, dry_run=False, ttl_s=INACTIVE_TTL_S, extra_exempt=()):
    sessions = await c.list_sessions()
    now_ms = time.time() * 1000
    victims = select_victims(sessions, main_sid, now_ms=now_ms, ttl_s=ttl_s, extra_exempt=extra_exempt)
    ttl_desc = f"{ttl_s // 86400}d" if ttl_s > 0 else "unlimited (--force)"
    plog(f"listed {len(sessions)} session(s); main={main_sid or '(none)'} exempt; "
         f"ttl={ttl_desc}; purge candidates: {len(victims)}")
    for s in victims:
        d = (s.get("location") or {}).get("directory")
        last = last_active_ms(s) or 0
        age_d = (now_ms - last) / 86400000.0
        plog(f"candidate: {s.get('id')} dir={d} title={s.get('title')!r} "
             f"last_active={time.strftime('%Y-%m-%d %H:%M UTC', time.gmtime(last / 1000))} "
             f"age={age_d:.1f}d busy={is_busy_item(s)}")
    stats = {"candidates": len(victims), "deleted": 0, "already_gone": 0,
             "skipped_busy": 0, "failed": 0}
    if not victims:
        plog("nothing to purge")
        return stats
    if dry_run:
        plog(f"dry-run: would purge {len(victims)} session(s) "
             f"(busy ones would be skipped); not deleting, state untouched")
        return stats
    for s in victims:
        sid = s.get("id")
        d = (s.get("location") or {}).get("directory")
        # reviewfix #13：列表快照可能过期——DELETE 前重新 get_session 复查
        # （此刻 busy 则跳过；404 视为已删，幂等）
        try:
            busy_now, _ = await c.is_busy(sid)
        except oc_mod.OCError as e:
            if e.status == 404:
                stats["already_gone"] += 1
                plog(f"already gone (404, recheck): {sid} dir={d}")
                continue
            stats["failed"] += 1
            plog(f"recheck FAILED {sid} dir={d}: {e}")
            continue
        if busy_now:
            stats["skipped_busy"] += 1
            plog(f"skip busy session {sid} dir={d} (fresh check, next round)")
            continue
        try:
            await c.delete_session(sid)
            stats["deleted"] += 1
            plog(f"deleted {sid} dir={d}")
        except oc_mod.OCError as e:
            if e.status == 404:
                stats["already_gone"] += 1
                plog(f"already gone (404): {sid} dir={d}")
            else:
                stats["failed"] += 1
                plog(f"delete FAILED {sid} dir={d}: {e}")
    plog(f"purge done: " + " ".join(f"{k}={v}" for k, v in stats.items()))
    return stats

async def amain(args):
    c = oc_mod.OCClient()
    main_sid = load_main_sid()
    extra_exempt = tuple(load_extra_main_sids())
    if args.check:
        sessions = await c.list_sessions()
        ttl_ms = INACTIVE_TTL_S * 1000
        now_ms = time.time() * 1000
        stale = sum(1 for s in sessions
                    if s.get("id") != main_sid and last_active_ms(s) is not None
                    and now_ms - last_active_ms(s) > ttl_ms)
        no_time = sum(1 for s in sessions
                      if s.get("id") != main_sid and last_active_ms(s) is None)
        print(f"ok: auth fine; {len(sessions)} session(s) total, "
              f"{stale} older than {INACTIVE_TTL_S // 86400}d, "
              f"{no_time} missing time (skipped), "
              f"main session = {main_sid or '(missing: bridge not deployed?)'}")
        return 0
    if args.dry_run:
        plog("dry-run requested: listing only, age rule "
             + ("(disabled by --force)" if args.force else f"(>{INACTIVE_TTL_S // 86400}d)"))
        stats = await run_purge(c, main_sid, dry_run=True,
                                ttl_s=0 if args.force else INACTIVE_TTL_S,
                                extra_exempt=extra_exempt)
        return 0
    stats = await run_purge(c, main_sid, dry_run=False,
                            ttl_s=0 if args.force else INACTIVE_TTL_S,
                            extra_exempt=extra_exempt)
    # 有失败时不改 last_run 的成功时间，留痕以便重试；timer 6h 后下一轮兜底
    atomic_write_json(PURGE_STATE_PATH,
                      {"last_run": time.time(), "stats": stats,
                       "failed_run": bool(stats.get("failed"))})
    if stats.get("failed"):
        plog(f"purge had {stats['failed']} failure(s); unit exits non-zero, "
             f"timer will retry next window")
        return 1
    return 0

def main():
    ap = argparse.ArgumentParser(description="purge opencode sessions inactive for >3 days")
    ap.add_argument("--dry-run", action="store_true", help="只列候选不删除")
    ap.add_argument("--force", action="store_true", help="忽略 3 天年龄阈值，清全部非 busy 会话")
    ap.add_argument("--check", action="store_true", help="自检（认证/列表/主会话）")
    args = ap.parse_args()
    try:
        return asyncio.run(amain(args))
    except oc_mod.OCError as e:
        plog(f"opencode error: {e}")
        return 2

if __name__ == "__main__":
    sys.exit(main())
