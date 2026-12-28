#!/usr/bin/env python3
"""opencode v2 REST 客户端（无 SSE、无流式，纯 REST 轮询）。

认证：环境变量 OPENCODE_API_URL / OPENCODE_SERVER_USERNAME /
OPENCODE_SERVER_PASSWORD（Basic auth，不打印密码）。
未知响应（非 2xx / 非预期 JSON）记日志并抛 OCError，由调用方决定兜底，不让进程崩。

关键端点：
- POST   /api/session                          body: {title, agent, location:{directory}}
- POST   /api/session/{id}/prompt              body: {id(幂等), text, delivery:"queue"}
- POST   /api/experimental/session/{id}/wait  空闲 204，忙则阻塞
- POST   /api/session/{id}/interrupt
- POST   /api/location/reload                  重建 location（重读配置；204）
- GET    /api/config                            探活（/restart 后轮询恢复用）
- POST   /api/session/{id}/compact
- GET    /api/session/{id}/message             ?order=desc&limit=N
- GET    /api/session/{id}/permission          待回答权限请求列表
- POST   /api/session/{id}/permission/{requestID}/reply  {decision:"once"|"always"|"reject"}
- GET    /api/permission/request?location[directory]=…   按 location 列全部待答请求
- GET    /api/session/{id}                     Session.Info（busy/idle 时间戳）
- GET    /api/session/{id}/form                  待填表单列表（Form.Info）
- POST   /api/session/{id}/form/{formID}/reply   {"answer": {key: value}}，204/400/404
- GET    /api/session                            会话列表（?cursor= 翻页，单页 50）
- DELETE /api/session/{id}
"""
import asyncio
import base64
import json
import os
import re
import time
import urllib.error
import urllib.parse
import urllib.request
from pathlib import Path

from common import log


# 上下文管理（DCP）会给消息正文尾部附加元数据标记，如 "@58@"、"@b1@"。
# 这些是给模型看的，不该原样发到 Telegram（用户能看到）。
_DCP_TAIL_RE = re.compile(r"(?:^|[\s\n])(?:@(?:b?\d+|blocked)@\s*)+$")


def strip_metadata_markers(text):
    """去掉正文末尾的元数据标记（@12@ / @b1@ / @blocked@），可连续多个。"""
    t = (text or "").rstrip()
    while True:
        m = _DCP_TAIL_RE.search(t)
        if not m:
            return t
        t = t[:m.start()].rstrip()


class OCError(Exception):
    def __init__(self, msg, status=None, body=None):
        super().__init__(msg)
        self.status = status
        self.body = body


def load_auth():
    """从环境变量读取 OpenCode 连接凭据；只返回内存对象，不打印。"""
    base = (os.environ.get("OPENCODE_API_URL") or "").strip()
    user = os.environ.get("OPENCODE_SERVER_USERNAME") or ""
    password = os.environ.get("OPENCODE_SERVER_PASSWORD") or ""
    missing = [k for k, v in (("OPENCODE_API_URL", base),
                              ("OPENCODE_SERVER_USERNAME", user),
                              ("OPENCODE_SERVER_PASSWORD", password)) if not v]
    if missing:
        raise OCError("missing environment variable(s): " + ", ".join(missing))
    return {"base": base.rstrip("/"), "user": user, "password": password}


class OCClient:
    def __init__(self, auth=None, http_timeout=30, wait_http_timeout=90):
        self.auth = auth or load_auth()
        self.http_timeout = http_timeout
        self.wait_http_timeout = wait_http_timeout
        # 桥接 prompt 幂等 id 前缀（reply_after / idle_error_after 靠它识别
        # 「下一条桥接自己发的 user 消息」来截断回复收集）。必须与
        # core.Bridge.cfg("IDEM_PREFIX") 一致。
        self.bridge_prefix = "msg_tg_"
        self._b64 = base64.b64encode(
            f"{self.auth['user']}:{self.auth['password']}".encode()).decode()

    # ---- 底层 ----
    def _req_sync(self, method, path, body=None, timeout=None):
        url = f"{self.auth['base']}{path}"
        data = None
        headers = {"Authorization": f"Basic {self._b64}"}
        if body is not None:
            data = json.dumps(body, ensure_ascii=False).encode("utf-8")
            headers["Content-Type"] = "application/json"
        req = urllib.request.Request(url, data=data, headers=headers, method=method)
        try:
            with urllib.request.urlopen(req, timeout=timeout or self.http_timeout) as resp:
                raw = resp.read()
                if resp.status == 204 or not raw:
                    return None, resp.status
                return json.loads(raw.decode("utf-8")), resp.status
        except urllib.error.HTTPError as e:
            raw = b""
            try:
                raw = e.read()
            except Exception:  # noqa: BLE001
                pass
            text = raw.decode("utf-8", "replace")
            # 脱敏：响应正文不进日志（可能含会话/消息内容），只记状态码与长度
            log(f"opencode {method} {path} -> HTTP {e.code} "
                f"(body {len(text)}B suppressed)")
            raise OCError(f"HTTP {e.code} {method} {path}", status=e.code, body=text) from e
        except urllib.error.URLError as e:
            log(f"opencode {method} {path} -> connection error: {e}")
            raise OCError(f"connection error {method} {path}: {e}") from e
        except OSError as e:
            # 读超时（socket.timeout/TimeoutError）等不会包成 URLError：转成无
            # status 的 OCError，让 wait_loop 按连接问题退避重试而不是整轮失败
            log(f"opencode {method} {path} -> transport error: {e}")
            raise OCError(f"transport error {method} {path}: {e}") from e

    async def req(self, method, path, body=None, timeout=None):
        """异步请求包装。未知响应已记日志，这里只抛 OCError。"""
        return await asyncio.to_thread(self._req_sync, method, path, body, timeout)

    @staticmethod
    def _q(params):
        return "?" + urllib.parse.urlencode(params) if params else ""

    # ---- session ----
    async def create_session(self, title=None, directory=None, agent=None,
                             model=None):
        body = {"title": title}
        if directory:
            body["location"] = {"directory": directory}
        if agent:
            body["agent"] = agent
        if model:
            body["model"] = model
        data, _ = await self.req("POST", "/api/session", body)
        return data["data"]

    async def get_session(self, sid):
        data, _ = await self.req("GET", f"/api/session/{sid}")
        return data["data"]

    async def list_sessions(self):
        """全量会话列表（游标翻页）。

        实测（v2.6.3）：单页 50 条，返回 {"data":[...], "cursor":{"next":...}}；
        末页 next 为 None/空。注意首页的 next 可能非空、但跟过去就是空列表
        （anchor 式游标不预知结尾），所以要一直跟到 next 为假值为止。
        """
        out, cursor, seen = [], None, set()
        while True:
            path = "/api/session"
            if cursor:
                path += self._q({"cursor": cursor})
            data, _ = await self.req("GET", path)
            out.extend(data.get("data") or [])
            nxt = (data.get("cursor") or {}).get("next")
            if not nxt or nxt in seen:
                break
            seen.add(nxt)
            cursor = nxt
        return out

    async def delete_session(self, sid):
        await self.req("DELETE", f"/api/session/{sid}")

    async def is_busy(self, sid):
        """busy：time.busy > time.idle（Session.Info 的时间戳，毫秒）。"""
        info = await self.get_session(sid)
        t = info.get("time", {})
        return bool(t.get("busy", 0) > t.get("idle", 0)), info

    # ---- prompt / wait ----
    async def prompt(self, sid, text, idem_id, delivery="queue", files=None,
                     resume=None):
        """幂等 id 必须以 msg_ 开头（实测 400），桥接用 bridge 前缀幂等 id
        （msg_tg_ + <chat_id>_<msg_id>）；
        queue 保证每条独立成 turn（steer 会把多条搅进一个 turn）。

        files：可选的本地图片路径列表（图片输入用）。转成
        [{"uri": "file://<abs>", "name": <basename>}] 附件结构——live 实测
        （v2.6.3，2026-12-20）：服务端在 prompt 时读取文件内容并内嵌为
        base64 data（模型能看到图），所以 prompt 返回 2xx 后本地文件即可清理。
        不传 files 时 body 与旧版完全一致（向后兼容）。"""
        body = {"id": idem_id, "text": text, "delivery": delivery}
        if files:
            body["files"] = [{"uri": f"file://{Path(f).resolve()}",
                               "name": Path(f).name} for f in files]
        if resume is not None:
            body["resume"] = bool(resume)
        data, _ = await self.req("POST", f"/api/session/{sid}/prompt", body)
        return data["data"]

    async def wait_once(self, sid, http_timeout=None):
        """阻塞到空闲（204）。连接层超时会抛 OCError，由 wait_loop 兜住重发。"""
        await self.req("POST", f"/api/experimental/session/{sid}/wait",
                       body={}, timeout=http_timeout or self.wait_http_timeout)
        return True

    async def wait_loop(self, sid, deadline_ts=None):
        """等 turn 跑完。单次 HTTP 挂 90s，超时就重发 wait，直到空闲或超过 deadline。

        注意：wait_once 会阻塞整段 turn，权限轮询不能塞在这里，
        由 core 的常驻任务（_perm_daemon，2026-12-22 起）在旁边跑。
        返回 True=空闲；False=超过 deadline（调用方自行 interrupt）。
        """
        backoff = 0.5
        while True:
            try:
                await self.wait_once(sid)
                return True
            except OCError as e:
                # 服务不可达/连接层超时（无 status，如 wait 90s 读超时）：
                # 退避重试（0.5→1→2→4→8s 封顶），直到空闲或超过 deadline；
                # 5xx 也按暂时性故障重试；4xx 是真失败，抛给调用方。
                if e.status is not None and e.status < 500:
                    raise
                log(f"wait_loop: connection issue, backoff {backoff:.1f}s: {e}")
                await asyncio.sleep(backoff)
                backoff = min(backoff * 2, 8.0)
            if deadline_ts is not None and time.time() > deadline_ts:
                return False

    async def reload_location(self):
        """POST /api/location/reload：重建所有已加载 location，
        重读 agents/skills/mcp/commands/config。成功 204。

        副作用（调用方要注意）：pending 权限/表单被取消；
        running session 在下个 step 边界换到新服务。
        """
        await self.req("POST", "/api/location/reload", body={})

    # ---- form（表单问答） ----
    async def list_forms(self, sid):
        """GET /api/session/{sid}/form：待填表单列表（Form.Info：
        id/sessionID/title/metadata?/fields）。"""
        data, _ = await self.req("GET", f"/api/session/{sid}/form")
        return data["data"]

    async def get_form(self, sid, form_id):
        """GET /api/session/{sid}/form/{formID}：Form.Detail（多一个 state）。"""
        data, _ = await self.req("GET", f"/api/session/{sid}/form/{form_id}")
        return data["data"]

    async def reply_form(self, sid, form_id, answer):
        """POST /api/session/{sid}/form/{formID}/reply。

        answer 是 {字段 key: 值} 映射；204 成功；400=校验失败（调用方提示重答）；
        404=表单已结束。
        """
        await self.req("POST", f"/api/session/{sid}/form/{form_id}/reply",
                       {"answer": answer})

    async def interrupt(self, sid):
        await self.req("POST", f"/api/session/{sid}/interrupt", body={})
        log(f"interrupted session {sid}")

    async def compact(self, sid):
        data, _ = await self.req("POST", f"/api/session/{sid}/compact", body={})
        return data["data"]

    # ---- messages ----
    async def get_messages(self, sid, limit=200):
        """最新 limit 条消息，按 created 升序返回（API 默认 desc，这里翻转）。"""
        data, _ = await self.req("GET", f"/api/session/{sid}/message" +
                                 self._q({"order": "desc", "limit": limit}))
        msgs = data["data"]
        msgs.sort(key=lambda m: (m.get("time", {}).get("created", 0)))
        return msgs

    @staticmethod
    def assistant_text(msg):
        """拼接一条 assistant 消息里的 text parts（跳过 reasoning）。"""
        out = []
        for part in msg.get("content", []):
            if part.get("type") == "text" and part.get("text"):
                out.append(strip_metadata_markers(part["text"]).strip())
        return "\n\n".join(x for x in out if x)

    def reply_after(self, msgs, user_msg_id):
        """从消息列表里按 user msg id 找它对应的 assistant 最终文本。

        规则：找到 id==user_msg_id 的 user 消息后，收集其后所有 assistant
        消息的 text parts，直到出现下一条「桥接机器发的」user 消息——凡
        msg_ 前缀的幂等 id 都算（本实例聊天 prompt 走 self.bridge_prefix
        per-profile 前缀；2026-12-22 起内部权限裁决 prompt 走 msg_perm_*
        前缀，同为机器消息、其回复由裁决任务自己收集，绝不能混进聊天
        回复）。子代理 background-result 等合成消息不算边界。同时找 idle
        标记的 outcome 一起返回。
        """
        idx = None
        for i, m in enumerate(msgs):
            if m.get("type") == "user" and m.get("id") == user_msg_id:
                idx = i
                break
        if idx is None:
            return None, None
        texts, outcome = [], None
        for m in msgs[idx + 1:]:
            t = m.get("type")
            if t == "assistant":
                piece = self.assistant_text(m)
                if piece:
                    texts.append(piece)
            elif t == "idle" and outcome is None:
                outcome = m.get("outcome")
            elif t == "user" and str(m.get("id", "")).startswith("msg_"):
                break  # 下一条桥接机器消息开始，停止
        return "\n\n".join(texts), outcome

    def idle_error_after(self, msgs, user_msg_id):
        """取该 user 消息之后、下一条桥接机器消息之前 idle 失败的错误说明。"""
        idx = None
        for i, m in enumerate(msgs):
            if m.get("type") == "user" and m.get("id") == user_msg_id:
                idx = i
                break
        if idx is None:
            return ""
        for m in msgs[idx + 1:]:
            t = m.get("type")
            if t == "idle" and m.get("outcome") == "failed":
                err = m.get("error") or {}
                msg = err.get("message") or err.get("type") or ""
                return str(msg).strip()[:600]
            if t == "user" and str(m.get("id", "")).startswith("msg_"):
                break
        return ""

    # ---- permission ----
    async def list_permissions(self, sid):
        data, _ = await self.req("GET", f"/api/session/{sid}/permission")
        return data["data"]

    async def reply_permission(self, sid, request_id, decision="once", message=None):
        body = {"decision": decision}
        if message is not None:
            body["message"] = message
        await self.req("POST", f"/api/session/{sid}/permission/{request_id}/reply", body)

    async def list_location_permissions(self, directory):
        """按 location 列待答权限请求（含子代理会话的）。"""
        q = urllib.parse.urlencode({"location[directory]": directory})
        data, _ = await self.req("GET", f"/api/permission/request?{q}")
        return data["data"]
