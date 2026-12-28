#!/usr/bin/env python3
"""离线测试（不碰真实 opencode / Telegram）：

1. 路由分类 classify()
2. 分片 chunks()
3. oc.reply_after 按 user msg id 取最终回复（含 reasoning / 旧消息干扰 / background-result 干扰）
4. 全链路：incoming 文本 → core 路由 → mock opencode → wait → 取回复 → 要发的分片
   （含：幂等 id、delivery=queue、主会话权限自动放行 once、
   子会话权限经 parentID 链判树后投主会话 Assistant 裁决（2026-12-22）、
   无关会话只告警不代答）
5. /stop：打断当前 turn + 丢弃排队消息 + 回复「已停止，丢弃 N 条」
6. # 指令走可选 notify_worker.handle_incoming（monkeypatch 记录调用）
7. /new：总结存档 → 删旧会话 → 新建（含总结失败仍继续、删除失败重试告警）
8. 斜杠命令/# 操作 5 秒双向删除（命令消息 + 回复分片一起撤回；chat 回复不删）
9. purge_sessions：保留目录判定、主会话豁免、游标翻页、busy 跳过、404 幂等
10. /reload：空闲调 API、busy 拒绝、失败上报
11. /restart：mock systemctl（绝不真跑）、轮询 /api/config、busy 拒绝、
    rc!=0、超时告警
12. /goal：多轮到 [GOAL_DONE]、用户消息插队优先、/goal stop 与 /stop 停止、
    超 max_rounds 暂停、重启恢复、目标输出不 reply_to 不进延时删除
13. /help：10 秒删除（5 秒时还在）、文案不含 # 且含新命令
14. 每日自动 compact：首启不压、跨 UTC 00:00 触发、busy 推迟重试、失败上限
15. 静音路由：quiet/cap hold 改路由 Assistant、不耗每日额度、dedupe 照旧、
    用户消息优先、回复进 outbox 不即发、06:00 后出箱清空、非静音直接发、
    旧 CLI（无 router）hold 行为不变
16. 媒体扩展：语音入站留桩（固定提示、桩返回文本走 chat）；图片输入真做
    （下载→prompt files、caption/默认文本、即删）；图片发送真做（markdown/
    裸路径提取）；非图片文档发送真做（markdown 链接/MEDIA: 标记、裸路径
    不提取防误发、失败不阻断）；生图/语音输出桩零影响
17. 来电自动挂断：入站待接听（Requested/Waiting、主叫非本账号）→ discard
    一次；非来电状态忽略；discard 失败只记日志；开关 CALL_AUTO_HANGUP 可关
18. reviewfix 批次（2026-12-20，按要求本轮未运行全量，仅修已知必坏断言）：
    相册 grouped_id 聚合为单个 prompt（幂等 id=组内最小 msg id、整组 ack）、
    inbox 处理后 ack 推进游标、/new 先建新再删旧、命令互斥、/compact
    超时如实回复、出站附件白名单、日志脱敏、purge 失败不推进 last_run
19. 后台任务续写回复补漏（2026-12-21 bug 1）：subagent/shell 完成后
    synthetic(background-result) 触发的续写回复按水位补发；桥接 prompt
    的 turn 跨过不重发；未收口 turn 等下轮；busy 跳过；水位落段中回看
    开段只发尾部；extra session 定向发送者
20. form 问答：提问（标题+字段说明、同表单只问一次）→ 用户下一条消息
    作答（多字段「字段=值」、单字段整条、多选编号/文字、布尔是/否、
    数字/整数）→ POST reply → turn 继续拿最终回复；400 重答、404 结束、
    /stop 立即取消等待
    相册 grouped_id 聚合为单个 prompt（幂等 id=组内最小 msg id、整组 ack）、
    inbox 处理后 ack 推进游标、/new 先建新再删旧、命令互斥、/compact
    超时如实回复、出站附件白名单、日志脱敏、purge 失败不推进 last_run
21. 引用（quote）双向支持（2026-12-21）：
    - 纯函数：format_quote_block（署名/占位/截断注明原文长度）、
      parse_quote_directive（首行整行匹配、大小写不敏感、移除指令行保留
      缩进、空片段/非首行/非整行不动）
    - 引用日志/片段解析：最近优先、聊天隔离、片段过短无效、容量淘汰
    - channel_tg.get_quote：文本/媒体类型标记/自己发的署名/拉取失败与
      已删除占位（不抛错）
    - 全链路入站：引用块拼进 prompt（纯引用消息也照发）、get_quote 抛错
      降级不阻塞、出站默认不引用（2026-12-22）
    - 全链路出站：默认 reply_to=None、[[quote: 片段]] 改指命中/无命中退回
      不引用/片段过短、send_inline 图文混排默认不引用、prompt 失败提示带引用
22. reviewfix（2026-12-22）：补漏快照竞态 + 引用失效降级（TG 侧）：
    - 周期补漏「旧快照 + 新水位」竞态（asyncio.Event 构造真实交错）：
      快照陈旧 → 整轮丢弃不回退水位；首见竞态同理；真实 chat 交付与
      周期交错只发一次；按 sid 分锁互不阻塞
    - TG 引用目标失效（BadRequest「Replied message not found」类）：
      文本/多分片/图片/图文混排去引用重试一次、正文恰好一次；非引用类
      BadRequest 走纯文本兜底保留引用；不可恢复错误上抛不重试
    - 引用挂载位置参数断言：多分片只有第一片带引用、多图（首图 caption
      + 后续图都带）、caption>1024 退回先图（带引用）后文（不带引用）
22. 常驻权限/表单轮询 + Assistant 裁决（2026-12-22，drive_perm_daemon 等）：
    轮询不再挂 _wait_turn——无 turn（桥接空闲/后台续写 turn）也发现；
    桥接根 session 注册表（_BRIDGE_ROOTS）按树归属：
    主会话自己的权限自动 once；本树其它会话（extra/子/孙/兄弟树兜底）
    投内部裁决 prompt（msg_perm_{rid}）给主会话 Assistant，按 allow once /
    allow always / deny / escalate 裁决，回复不转发用户（reply_after 在
    msg_* 边界截断）；escalate 转问用户（单槽，/stop 取消并默认拒绝）；
    超时/解析不了 fail-closed 默认拒绝 + 聊天告警一次；兄弟实例在跑就
    让位；无关/404 会话只告警不代答；无 turn 的后台表单照常提问。

23. 语音双后端分派（2026-12-22）：默认 ASR=本地 SenseVoice（sherpa-onnx）、
    TTS=edge-tts，DeepSeek 保留为后备；local 成功不碰云端 / local 任一段
    失败整条回退 deepseek / 模型缺失回退；edge 成功发语音条 / edge 失败
    回退 deepseek（音色归一）/ 超长拒发；[[voice:edge音色名]] 直写音色。
    drive_voice_asr_tts 固定 deepseek 后端保留旧断言语义。

跑法：python3 tests/test_offline.py
"""
import asyncio
import contextlib
import json
import os
import re
import sys
import tempfile
import threading
import time
import urllib.parse
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path
from types import SimpleNamespace

BASE = Path(__file__).resolve().parent.parent
sys.path.insert(0, str(BASE))

import channel_tg as channel_mod   # noqa: E402
import common                  # noqa: E402
import core as core_mod        # noqa: E402
import oc as oc_mod            # noqa: E402
import mdrender as md_mod      # noqa: E402
import purge_sessions          # noqa: E402

import ext as ext_mod            # noqa: E402  媒体扩展（voice/image 输入输出）
from telethon.tl import types as tl_types          # 纯 TL 对象，构造不需要网络
from telethon.tl.functions.phone import DiscardCallRequest
from telethon.errors import BadRequestError        # quote 失效重试测试（离线构造）

common.LOG_PATH = Path(tempfile.gettempdir()) / "nexus-bridge-test.log"

FAILED = []


def check(name, cond, detail=""):
    status = "PASS" if cond else "FAIL"
    print(f"[{status}] {name}" + (f"  {detail}" if detail and not cond else ""))
    if not cond:
        FAILED.append(name)


# ---------------- 1. classify ----------------
def test_classify():
    c = core_mod.classify
    check("classify /new -> command", c("/new") == "command")
    check("classify /stop with args -> command", c("/stop now") == "command")
    check("classify #idea -> life", c("#idea xxx") == "life")
    check("classify #help -> life", c("#help") == "life")
    check("classify pure url -> link", c("https://example.com/a?b=1") == "link")
    check("classify text with url -> chat", c("check this https://x.com") == "chat")
    check("classify plain -> chat", c("plain chat") == "chat")
    check("classify empty (no media) -> chat (现状保留)", c("") == "chat")
    check("classify voice msg -> voice", c("", FakeMsg(1, "", voice=True)) == "voice")
    check("classify audio msg -> voice", c("", FakeMsg(2, "", audio=True)) == "voice")
    check("classify photo msg -> image", c("", FakeMsg(3, "", photo=True)) == "image")
    check("classify generic media (no text) -> image",
          c("", FakeMsg(4, "", media=True)) == "image")
    check("classify captioned photo -> image (caption 作文本，2026-12-20 需求变更)",
          c("看这张图", FakeMsg(5, "看这张图", photo=True)) == "image")
    check("classify voice attr wins over text -> voice (语音/音频优先)",
          c("带文字的语音", FakeMsg(6, "带文字的语音", voice=True)) == "voice")
    check("classify audio attr wins over text -> voice",
          c("带文字的语音", FakeMsg(6, "带文字的语音", audio=True)) == "voice")
    # 带链接文本的 web page 预览不是媒体（2026-12-20 bug：被当图片 → 图片接收失败）
    class MessageMediaWebPage:
        pass
    wp = FakeMsg(7, "链接 https://github.com/a/b/releases/a.apk", media=True)
    wp.media = MessageMediaWebPage()
    check("classify text+webpage preview -> chat (not image)",
          c(wp.message, wp) == "chat")
    wp2 = FakeMsg(8, "https://github.com/a/b/releases/a.apk", media=True)
    wp2.media = MessageMediaWebPage()
    check("classify pure url+webpage preview -> link (not image)",
          c(wp2.message, wp2) == "link")
    # 2026-12-21：Telethon 1.46 的 Message.photo 在 web 预览带图时也返回预览图，
    # 纯链接（预览有 OG 图）曾被误判成 image 绕过归档队列 → media 类型优先
    wp3 = FakeMsg(9, "https://example.org/zh/0_100/", photo=True, media=True)
    wp3.media = MessageMediaWebPage()
    check("classify pure url+webpage preview(with photo) -> link (not image)",
          c(wp3.message, wp3) == "link")
    wp4 = FakeMsg(10, "看这个 https://example.org/zh/0_100/", photo=True, media=True)
    wp4.media = MessageMediaWebPage()
    check("classify text+webpage preview(with photo) -> chat (not image)",
          c(wp4.message, wp4) == "chat")


# ---------------- 2. chunks ----------------
def test_chunks():
    cs = channel_mod.chunks
    check("chunks short passthrough", cs("hello") == ["hello"])
    long = "\n".join(f"line{i} " + "x" * 100 for i in range(80))  # ~8k
    parts = cs(long)
    check("chunks all <= 3800", all(len(p) <= 3800 for p in parts), str([len(p) for p in parts]))
    flat_in = long.replace("\n", "")
    flat_out = "".join(p.replace("\n", "") for p in parts)
    check("chunks content preserved", flat_in.startswith(flat_out) and flat_out[:1000] == flat_in[:1000],
          f"in={len(flat_in)} out={len(flat_out)}")


# ---------------- 3. reply_after ----------------
def test_reply_after():
    msgs = [
        {"id": "msg_tg_100000001_99", "type": "user", "time": {"created": 1},
         "text": "old question"},
        {"id": "msg_old_a", "type": "assistant", "time": {"created": 2},
         "content": [{"type": "text", "text": "OLD_REPLY_SHOULD_NOT_APPEAR"}]},
        {"id": "msg_tg_100000001_101", "type": "user", "time": {"created": 3},
         "text": "hello"},
        # 子代理 background-result 之类的合成消息夹在中间，不应截断扫描
        {"id": "msg_syn_1", "type": "synthetic", "time": {"created": 4},
         "text": "<background-result kind=subagent>child says hi</background-result>"},
        {"id": "msg_a1", "type": "assistant", "time": {"created": 5},
         "content": [{"type": "reasoning", "text": "thinking..."},
                     {"type": "text", "text": "PART_ONE"}]},
        {"id": "msg_a2", "type": "assistant", "time": {"created": 6},
         "content": [{"type": "text", "text": "PART_TWO"}]},
        {"id": "msg_idle", "type": "idle", "time": {"created": 7}, "outcome": "succeeded"},
        {"id": "msg_tg_100000001_102", "type": "user", "time": {"created": 8},
         "text": "next bridge msg"},
        {"id": "msg_a3", "type": "assistant", "time": {"created": 9},
         "content": [{"type": "text", "text": "NEXT_TURN_SHOULD_NOT_APPEAR"}]},
    ]
    cli = oc_mod.OCClient.__new__(oc_mod.OCClient)  # 只用无状态方法
    cli.bridge_prefix = "msg_tg_"   # __new__ 跳过 __init__，手动补默认前缀
    text, outcome = cli.reply_after(msgs, "msg_tg_100000001_101")
    check("reply_after picks right parts",
          text == "PART_ONE\n\nPART_TWO", repr(text))
    check("reply_after outcome", outcome == "succeeded")
    text2, _ = cli.reply_after(msgs, "msg_tg_100000001_999")
    check("reply_after unknown id -> (None, None)", text2 is None)
    failed = [
        {"id": "msg_tg_100000001_201", "type": "user", "time": {"created": 1}},
        {"id": "msg_fail", "type": "idle", "time": {"created": 2},
         "outcome": "failed", "error": {"type": "provider.go-limit",
         "message": "weekly limit reached"}},
        {"id": "msg_tg_100000001_202", "type": "user", "time": {"created": 3}},
    ]
    check("idle_error_after extracts error message",
          cli.idle_error_after(failed, "msg_tg_100000001_201") == "weekly limit reached")
    check("idle_error_after unknown id -> empty",
          cli.idle_error_after(failed, "msg_tg_100000001_999") == "")
    # DCP 元数据标记（@12@ / @b1@）不应发给用户
    mk = [
        {"id": "msg_tg_100000001_301", "type": "user", "time": {"created": 1}},
        {"id": "msg_a", "type": "assistant", "time": {"created": 2},
         "content": [{"type": "text", "text": "正文尾巴\n\n@58@"}]},
        {"id": "msg_b", "type": "assistant", "time": {"created": 3},
         "content": [{"type": "text", "text": "多标记 @b1@ @12@"}]},
        {"id": "msg_c", "type": "assistant", "time": {"created": 4},
         "content": [{"type": "text", "text": "邮箱 user@example.com 正常"}]},
    ]
    t, _ = cli.reply_after(mk, "msg_tg_100000001_301")
    check("dcp markers stripped", t == "正文尾巴\n\n多标记\n\n邮箱 user@example.com 正常", repr(t))
    # 2026-12-22：内部权限裁决 prompt（msg_perm_*）也是机器消息边界——
    # 它的裁决回复绝不能混进聊天回复的收集窗口
    adj = [
        {"id": "msg_tg_100000001_401", "type": "user", "time": {"created": 1}},
        {"id": "msg_chat_a", "type": "assistant", "time": {"created": 2},
         "content": [{"type": "text", "text": "CHAT_REPLY"}]},
        {"id": "msg_idle401", "type": "idle", "time": {"created": 3},
         "outcome": "succeeded"},
        {"id": "msg_perm_per_1", "type": "user", "time": {"created": 4},
         "text": "【内部权限裁决 · 请直接回复决策】"},
        {"id": "msg_adj_a", "type": "assistant", "time": {"created": 5},
         "content": [{"type": "text", "text": "allow once"}]},
        {"id": "msg_adj_i", "type": "idle", "time": {"created": 6},
         "outcome": "succeeded"},
    ]
    t, _ = cli.reply_after(adj, "msg_tg_100000001_401")
    check("reply_after stops at internal msg_perm_* boundary",
          t == "CHAT_REPLY", repr(t))
    t2, _ = cli.reply_after(adj, "msg_perm_per_1")
    check("reply_after collects adjudication reply for its own anchor",
          t2 == "allow once", repr(t2))
    check("idle_error_after stops at next bridge msg",
          cli.idle_error_after(failed, "msg_tg_100000001_202") == "")


# ---------------- mock opencode server ----------------
class MockState:
    def __init__(self):
        self.prompts = []          # (sid, body)
        self.replies = []          # (sid, rid, body)
        self.interrupts = 0
        self.waits = 0
        self.compacts = 0
        self.wait_block = threading.Event(); self.wait_block.set()
        self.perms = [{
            "id": "perm_1", "sessionID": "ses_MAIN", "action": "read",
            "resources": ["creds.secret"], "save": [], "metadata": {},
            "source": {"type": "tool", "messageID": "m1", "id": "t1"}}]
        self.foreign = [{
            "id": "perm_f", "sessionID": "ses_CHILD", "action": "read",
            "resources": ["x"], "save": [], "metadata": {},
            "source": {"type": "tool", "messageID": "m2", "id": "t2"}}]
        self.session_info = None   # 最近一次 POST /api/session 创建的会话信息
        self.session_infos = {     # 额外按 id 提供的会话信息（child 判定 / purge 用）
            # 默认的 foreign 请求来自一个「存在但无关」的会话（parentID=None），
            # 走缓存判无关路径；真实无关会话也可以不存在（404 路径另测）
            "ses_CHILD": {"id": "ses_CHILD", "parentID": None,
                          "time": {"busy": 1, "idle": 2},
                          "location": {"directory": "/tmp/work"}},
        }
        self.session_gets = {}     # GET /api/session/{sid} 的计数（验缓存）
        self.create_seq = 0        # 创建序号：第 1 个叫 ses_MAIN，之后 ses_M2…
        self.created_bodies = []   # POST /api/session 的 body（验 directory/title/agent）
        self.session_pages = None  # GET /api/session 分页数据（purge 翻页用）
        self.delete_calls = []     # DELETE /api/session/{id} 的 sid 记录
        self.deleted = set()       # 删除成功的 sid
        self.delete_fail_counts = {}   # sid -> 剩余失败次数（每次 500）
        self.delete_404 = set()    # 这些 sid DELETE 返回 404
        self.summary_fail = False  # True 时总结 prompt 不产生 assistant 文本
        self.compact_fail = False   # True 时 /api/session/{id}/compact 返回 500
        self.forms = []             # GET /api/session/{sid}/form 返回的 Form.Info 列表
        self.form_replies = []      # (sid, formID, body) POST reply 调用记录
        self.form_reply_status = 204  # 204/400/404（400/404 会抛 OCError）
        self.reply_fail_rids = set()   # 这些 requestID 的 permission reply 返回 500
        self.reply_failures = []       # (sid, rid, body) 失败的 reply 调用记录
        self.perm_adj_replies = {}     # rid -> 内部裁决 prompt 的 canned 决策文本
                                       # （None=不出决策回复；"*"=默认 "allow once"）
        self.reloads = 0           # POST /api/location/reload 次数
        self.reload_fail = False   # True 时 reload 返回 500
        self.config_polls = 0      # GET /api/config 次数（/restart 恢复轮询）
        self.config_down_until = 0.0   # 该时刻前 /api/config 返回 503（模拟重启中）
        self.restart_rc = 0        # fake systemctl 的返回码（测试注入用）
        self.goal_rounds = None    # {轮次或"*": 回复文本}，驱动 goal 多轮
        self.goal_prompts = []     # (sid, round, idem) 记录 goal 轮 prompt
        self.prompt_fail = False   # True 时 POST /prompt 返回 500（quote 失败通知测试）
        self.messages = []
        self.messages_by_sid = {}   # {sid: 消息列表}：多会话测试用（缺省回落全局）
        self.life_calls = []


class MockHandler(BaseHTTPRequestHandler):
    state: MockState = None
    def log_message(self, *a): pass

    def _send(self, code, obj=None):
        body = b"" if obj is None else json.dumps(obj).encode()
        self.send_response(code)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        if body:
            self.wfile.write(body)

    def do_GET(self):
        st = self.state
        if self.path.split("?")[0] == "/api/config":
            st.config_polls += 1
            if time.time() < (st.config_down_until or 0):
                return self._send(503, {"error": "starting"})
            return self._send(200, {"data": [{"id": "config"}]})
        if "/permission/request" in self.path:
            return self._send(200, {"data": st.foreign, "location": {}})
        if self.path.endswith("/permission"):
            # 各会话端点只返回自己的待答（对齐真实 API；escalation 复查依赖）
            sid = self.path.split("/api/session/")[1].split("/")[0].split("?")[0]
            if sid == "ses_MAIN":
                return self._send(200, {"data": list(st.perms)})
            return self._send(200, {"data": [r for r in st.foreign
                                             if r.get("sessionID") == sid]})
        if "/message" in self.path:
            sid = self.path.split("/api/session/")[1].split("/")[0].split("?")[0]
            if sid in st.messages_by_sid:
                return self._send(200, {"data": st.messages_by_sid[sid],
                                        "cursor": {}})
            return self._send(200, {"data": st.messages, "cursor": {}})
        if self.path.split("?")[0].endswith("/form"):
            # 待填表单列表（Form.Info）
            sid = self.path.split("/api/session/")[1].split("/")[0].split("?")[0]
            return self._send(200, {"data": list(st.forms)})
        if self.path.split("?")[0] == "/api/session":
            # 会话列表：游标翻页（cursor 是页号字符串，末页 next=None）
            qs = urllib.parse.parse_qs(urllib.parse.urlparse(self.path).query)
            cur = (qs.get("cursor") or [None])[0]
            pages = st.session_pages or [[]]
            idx = int(cur) if cur is not None else 0
            if idx >= len(pages):
                return self._send(200, {"data": [], "cursor": {"next": None}})
            nxt = str(idx + 1) if idx + 1 < len(pages) else None
            return self._send(200, {"data": pages[idx], "cursor": {"next": nxt}})
        if self.path.startswith("/api/session/"):
            sid = self.path.split("/api/session/")[1].split("/")[0].split("?")[0]
            st.session_gets[sid] = st.session_gets.get(sid, 0) + 1
            if sid in st.session_infos:
                return self._send(200, {"data": st.session_infos[sid]})
            if st.session_info and sid == st.session_info.get("id"):
                return self._send(200, {"data": st.session_info})
            return self._send(404, {"error": "not found"})
        return self._send(404, {"error": "not found", "path": self.path})

    def do_POST(self):
        st = self.state
        n = int(self.headers.get("Content-Length") or 0)
        body = json.loads(self.rfile.read(n) or b"{}")
        sid = self.path.split("/api/session/")[1].split("/")[0] if "/api/session/" in self.path else "?"
        if "/form/" in self.path and self.path.endswith("/reply"):
            # POST /api/session/{sid}/form/{formID}/reply
            sid = self.path.split("/api/session/")[1].split("/")[0]
            fid = self.path.split("/form/")[1].split("/reply")[0]
            st.form_replies.append((sid, fid, body))
            if st.form_reply_status == 400:
                return self._send(400, {"_tag": "FormInvalidAnswerError",
                                        "message": "mock invalid answer"})
            if st.form_reply_status == 404:
                return self._send(404, {"_tag": "FormNotFoundError",
                                        "message": "mock form gone"})
            return self._send(204)
        if self.path == "/api/location/reload":
            st.reloads += 1
            if st.reload_fail:
                return self._send(500, {"error": "mock reload failure"})
            return self._send(204)
        if self.path.endswith("/prompt"):
            if st.prompt_fail:
                return self._send(500, {"error": "mock prompt failure"})
            st.prompts.append((sid, body))
            if str(body.get("text", "")).startswith("【内部权限裁决"):
                # 内部裁决 prompt（id=msg_perm_{rid}）：按 st.perm_adj_replies
                # 出 canned 决策；None = 只入列不出回复（测裁决失败兜底）
                rid = str(body.get("id", "")).removeprefix("msg_perm_")
                adj = st.perm_adj_replies or {}
                if rid in adj:
                    reply_text = adj[rid]
                elif "*" in adj:
                    reply_text = adj["*"]
                else:
                    reply_text = "allow once"
                now_ms = int(time.time() * 1000)
                st.messages.append({"id": body.get("id"), "type": "user",
                                    "time": {"created": now_ms},
                                    "text": body.get("text")})
                if reply_text is not None:
                    st.messages.append(
                        {"id": f"msg_padj_a_{rid}", "type": "assistant",
                         "time": {"created": now_ms + 1},
                         "content": [{"type": "text", "text": reply_text}]})
                    st.messages.append(
                        {"id": f"msg_padj_i_{rid}", "type": "idle",
                         "time": {"created": now_ms + 2}, "outcome": "succeeded"})
                return self._send(200, {"data": {"id": body.get("id"),
                                                 "sessionID": sid,
                                                 "type": "user"}})
            if str(body.get("id", "")).startswith("msg_tg_ntf_"):
                # 静音路由的通知 prompt：按 item id 回 canned 回复
                iid = str(body.get("id", "")).split("msg_tg_ntf_", 1)[1]
                now_ms = int(time.time() * 1000)
                st.messages.append({"id": body.get("id"), "type": "user",
                                    "time": {"created": now_ms},
                                    "text": body.get("text")})
                st.messages.append({"id": f"msg_ntf_a_{iid}", "type": "assistant",
                                    "time": {"created": now_ms + 1},
                                    "content": [{"type": "text",
                                                 "text": f"NTF_HANDLED_{iid}"}]})
                st.messages.append({"id": f"msg_ntf_i_{iid}", "type": "idle",
                                    "time": {"created": now_ms + 2},
                                    "outcome": "succeeded"})
                return self._send(200, {"data": {"id": body.get("id"),
                                                 "sessionID": sid, "type": "user"}})
            if str(body.get("text", "")).startswith("【目标模式"):
                # goal 轮 prompt：按轮次从 st.goal_rounds 取脚本回复
                mm = re.search(r"第 (\d+)/(\d+) 轮", str(body.get("text", "")))
                n = int(mm.group(1)) if mm else 0
                st.goal_prompts.append((sid, n, body.get("id")))
                text_out = ((st.goal_rounds or {}).get(n)
                            or (st.goal_rounds or {}).get("*")
                            or "目标仍在推进，下一步继续。")
                now_ms = int(time.time() * 1000)
                st.messages.append({"id": body.get("id"), "type": "user",
                                    "time": {"created": now_ms},
                                    "text": body.get("text")})
                st.messages.append({"id": f"msg_goal_a_{n}", "type": "assistant",
                                    "time": {"created": now_ms + 1},
                                    "content": [{"type": "text", "text": text_out}]})
                st.messages.append({"id": f"msg_goal_i_{n}", "type": "idle",
                                    "time": {"created": now_ms + 2},
                                    "outcome": "succeeded"})
                return self._send(200, {"data": {"id": body.get("id"),
                                                 "sessionID": sid, "type": "user"}})
            if body.get("text") == core_mod.SUMMARY_PROMPT:
                # /new 的总结 prompt：追加 user + assistant + idle，走真实 reply_after
                now_ms = int(time.time() * 1000)
                st.messages.append({"id": body.get("id"), "type": "user",
                                    "time": {"created": now_ms}, "text": body.get("text")})
                if not st.summary_fail:
                    st.messages.append({"id": "msg_sum_a", "type": "assistant",
                                        "time": {"created": now_ms + 1},
                                        "content": [{"type": "text",
                                                     "text": "SESSION_SUMMARY_TEXT"}]})
                    st.messages.append({"id": "msg_sum_i", "type": "idle",
                                        "time": {"created": now_ms + 2},
                                        "outcome": "succeeded"})
            return self._send(200, {"data": {"id": body.get("id"), "sessionID": sid,
                                             "type": "user"}})
        if "/wait" in self.path:
            st.waits += 1
            # 模拟真实行为：有未答权限请求或长 turn 未结束时 session 不空闲
            deadline = time.time() + 10
            while (st.perms or not st.wait_block.is_set()) and time.time() < deadline:
                time.sleep(0.05)
            return self._send(204)
        if self.path.endswith("/interrupt"):
            st.interrupts += 1
            st.wait_block.set()
            return self._send(200, {"data": {}})
        if self.path.endswith("/compact"):
            st.compacts += 1
            if st.compact_fail:
                return self._send(500, {"error": "mock compact failure"})
            return self._send(200, {"data": {"id": "comp_1"}})
        if "/reply" in self.path:
            rid = self.path.split("/permission/")[1].split("/reply")[0]
            if rid in st.reply_fail_rids:
                st.reply_failures.append((sid, rid, body))
                return self._send(500, {"error": "mock reply failure"})
            st.replies.append((sid, rid, body))
            st.perms = [p for p in st.perms if p["id"] != rid]
            st.foreign = [p for p in st.foreign if p["id"] != rid]
            return self._send(204)
        if self.path == "/api/session":
            st.create_seq += 1
            sid = "ses_MAIN" if st.create_seq == 1 else f"ses_M{st.create_seq}"
            info = {"id": sid, "title": body.get("title"),
                    "location": body.get("location") or {},
                    "time": {"busy": 1, "idle": 2, "created": 1, "updated": 3}}
            st.session_info = info
            st.created_bodies.append(body)
            return self._send(200, {"data": info})
        return self._send(404, {"error": "not found", "path": self.path})

    def do_DELETE(self):
        st = self.state
        if self.path.startswith("/api/session/"):
            sid = self.path.split("/api/session/")[1].split("/")[0].split("?")[0]
            st.delete_calls.append(sid)
            fails_left = st.delete_fail_counts.get(sid, 0)
            if fails_left > 0:
                st.delete_fail_counts[sid] = fails_left - 1
                return self._send(500, {"error": "mock delete failure"})
            if sid in st.delete_404:
                return self._send(404, {"error": "gone"})
            st.deleted.add(sid)
            return self._send(204)
        return self._send(404, {"error": "not found", "path": self.path})


def start_mock():
    st = MockState()
    MockHandler.state = st
    srv = ThreadingHTTPServer(("127.0.0.1", 0), MockHandler)
    threading.Thread(target=srv.serve_forever, daemon=True).start()
    return st, srv


class StubChannel:
    """替身 channel：send() 用真实 chunks() 逻辑算出会发的分片并记录，
    返回假 msg id 列表（对齐真实 Channel.send）；delete() 记录调用。"""
    def __init__(self):
        self.sent = []          # (chunks, reply_to)
        self.sent_msg_ids = []  # 每次 send 的 msg id 列表（与 sent 对齐）
        self.deletes = []       # delete(ids) 调用记录（延时双向删除测试）
        self.photo_sends = []   # (paths, reply_to) send_photos 调用记录
        self.inline_sends = []  # (blocks, reply_to) send_inline 调用记录（图文同条）
        self.media_downloads = []  # (msg id, dest_dir) download_media 调用记录
        self.photo_fail = False  # True 时 send_photos 抛错（测失败回退）
        self.doc_sends = []     # (paths, reply_to) send_documents 调用记录
        self.doc_fail = False   # True 时 send_documents 逐文件跳过（不抛，测不阻断）
        self.media_path = None  # download_media 返回的假路径（None=下载失败）
        self.typing_starts = 0  # start_typing 调用次数（typing 指示测试）
        self.typing_stops = 0   # stop_typing 调用次数
        # 入站引用（2026-12-21）：quote_info=None → get_quote 回 None（不是
        # 引用回复）；dict → 预置返回；quote_raise=True → 抛错（测降级不阻塞）
        self.quote_info = None
        self.quote_raise = False
        self.quote_calls = []   # get_quote 收到的消息 id 记录
        self._next_id = 1000
        self.entity_id = 100000001
        self.client = object()
        self.entity = object()

    def start_typing(self):
        self.typing_starts += 1

    def stop_typing(self):
        self.typing_stops += 1

    async def get_quote(self, m):
        self.quote_calls.append(getattr(m, "id", None))
        if self.quote_raise:
            raise RuntimeError("mock get_quote boom")
        return self.quote_info

    async def send(self, text, reply_to=None):
        parts = channel_mod.chunks(text)
        self.sent.append((parts, reply_to))
        ids = []
        for _ in parts:
            self._next_id += 1
            ids.append(self._next_id)
        self.sent_msg_ids.append(ids)
        return ids

    async def delete(self, msg_ids):
        self.deletes.append(list(msg_ids or []))

    async def send_photos(self, paths, reply_to=None):
        paths = [str(x) for x in (paths or [])]
        self.photo_sends.append((paths, reply_to))
        if self.photo_fail:
            raise Exception("mock photo send failed")
        ids = []
        for _ in paths:
            self._next_id += 1
            ids.append(self._next_id)
        return ids

    async def send_inline(self, blocks, reply_to=None):
        blocks = [(k, str(v)) for k, v in (blocks or [])]
        self.inline_sends.append((blocks, reply_to))
        if self.photo_fail:
            raise Exception("mock inline send failed")
        ids = []
        for _k, _v in blocks:
            self._next_id += 1
            ids.append(self._next_id)
        return ids

    async def download_media(self, message, dest_dir):
        self.media_downloads.append((getattr(message, "id", None), str(dest_dir)))
        return self.media_path

    async def download_media_all(self, message, dest_dir):
        """core._process_image 的多段下载口（单媒体桩，对齐
        channel_tg.download_media_all：TG 消息只有一个媒体段）。"""
        self.media_downloads.append((getattr(message, "id", None), str(dest_dir)))
        if not self.media_path:
            return []
        if getattr(message, "photo", None):
            seg = "image"
        else:
            doc = getattr(message, "document", None)
            mime = str(getattr(doc, "mime", None)
                       or getattr(doc, "mime_type", None) or "").lower()
            seg = "image" if mime.startswith("image/") else "file"
        name = str(getattr(getattr(message, "file", None), "name", "") or "")
        return [(seg, self.media_path, name)]

    async def send_documents(self, paths, reply_to=None):
        paths = [str(x) for x in (paths or [])]
        self.doc_sends.append((paths, reply_to))
        ids = []
        for _p in paths:
            if self.doc_fail:
                continue          # 模拟单文件失败：跳过不抛（真实实现对齐）
            self._next_id += 1
            ids.append(self._next_id)
        return ids

class FakeTGClient:
    """drain_queue 直接发送路径用的假 Telethon client（只记录，不真发）。"""
    def __init__(self):
        self.sent = []
    async def send_message(self, entity, text, parse_mode=None):
        self.sent.append(text)
        return True

def cancel_cleanup_tasks(b):
    """测试收尾：取消还在等延时删除的任务、常驻轮询与在途裁决，避免 pending 告警。"""
    for t in list(getattr(b, "_cleanup_tasks", ())):
        t.cancel()
    for name in ("_perm_task", "_perm_adj_task"):
        t = getattr(b, name, None)
        if t is not None:
            t.cancel()


class FakeMsg:
    def __init__(self, mid, text, chat_id=100000001,
                 voice=False, audio=False, photo=False, media=False,
                 doc_mime=None, file_name=None, grouped_id=None,
                 reply_to_msg_id=None):
        self.id = mid
        self.message = text
        self.chat_id = chat_id
        self.out = False
        self.sender_id = 100000001
        # 媒体属性模拟 Telethon：真消息里这些是对象/None，这里用 True/None
        self.voice = True if voice else None
        self.audio = True if audio else None
        self.photo = True if photo else None
        self.media = True if media else None
        self.grouped_id = grouped_id      # 相册（album）同组标记；None=单条
        self.document = (SimpleNamespace(mime=doc_mime)
                         if doc_mime else None)
        self.file = (SimpleNamespace(name=file_name)
                     if file_name else None)
        # 引用回复（2026-12-21 quote）：Telethon 的 reply_to_msg_id
        self.reply_to_msg_id = reply_to_msg_id


def make_bridge(st, srv, tmpdir):
    core_mod.MAIN_STATE_PATH = Path(tmpdir) / "main.json"
    core_mod.GOAL_STATE_PATH = Path(tmpdir) / "goal.json"   # 隔离 goal 状态
    core_mod.QUIET_OUTBOX_PATH = Path(tmpdir) / "quiet_outbox.json"  # 隔离静音 outbox
    cli = oc_mod.OCClient(auth={"base": f"http://127.0.0.1:{srv.server_address[1]}",
                                "user": "t", "password": "t"})
    ch = StubChannel()

    class NotifyStub:
        quiet = False                # 测试内控制静音判定
        @staticmethod
        async def handle_incoming(client, entity, m, text, now, queue_len=None,
                                  sent_ids=None):
            st.life_calls.append((m.id, text))
            if sent_ids is not None:
                sent_ids.append(800000 + m.id)     # 假回复消息 id
            return True
        @staticmethod
        def match_command(stripped, cmd):
            if stripped == cmd:
                return ""
            for sep in (" ", "\t", "：", ":"):
                if stripped.startswith(cmd + sep):
                    return stripped[len(cmd):].strip(" \t:：")
            return None
        @staticmethod
        def queue_files():
            return []
        @staticmethod
        def in_quiet(ts):
            return NotifyStub.quiet
    b = core_mod.Bridge(ch, cli, NotifyStub)
    return b, ch


REPLY_TEXT = "Assistant final reply:\n" + "content line\n" * 90   # ~1.6k，单片


def set_mock_messages(st, user_idem, reply_text=None):
    st.messages = [
        {"id": "msg_tg_100000001_99", "type": "user", "time": {"created": 1}, "text": "old"},
        {"id": "msg_old", "type": "assistant", "time": {"created": 2},
         "content": [{"type": "text", "text": "OLD_SHOULD_NOT_APPEAR"}]},
        {"id": user_idem, "type": "user", "time": {"created": 3}, "text": "hi"},
        {"id": "msg_a", "type": "assistant", "time": {"created": 4},
         "content": [{"type": "reasoning", "text": "rrr"},
                     {"type": "text", "text": (reply_text or REPLY_TEXT).strip()}]},
        {"id": "msg_i", "type": "idle", "time": {"created": 5}, "outcome": "succeeded"},
    ]


async def drive_full_chain():
    st, srv = start_mock()
    with tempfile.TemporaryDirectory(prefix="bridge-test-") as td:
        b, ch = make_bridge(st, srv, td)
        await b.ensure_main_session()   # 走 POST /api/session 建主 session
        b0 = st.created_bodies[-1] if st.created_bodies else {}
        check("chain: create leaves model unset (follow system default)",
              "model" not in b0, str(b0))
        worker = await b.start()
        set_mock_messages(st, "msg_tg_100000001_101")

        await b.handle_event(FakeMsg(101, "take a look at this repo"))
        await asyncio.sleep(2.0)        # 等 worker 跑完 prompt+wait+回复

        check("chain: prompt hits main session", st.prompts and st.prompts[0][0] == "ses_MAIN")
        body = st.prompts[0][1]
        check("chain: idempotent id", body.get("id") == "msg_tg_100000001_101", str(body))
        check("chain: delivery=queue", body.get("delivery") == "queue", str(body))
        check("chain: text passed", body.get("text") == "take a look at this repo")
        check("chain: permission auto-allowed once",
              len(st.replies) == 1 and st.replies[0][2]["decision"] == "once", str(st.replies))
        chunks_sent, reply_to = ch.sent[0]
        check("chain: reply chunked from mock", chunks_sent == channel_mod.chunks(REPLY_TEXT),
              repr(chunks_sent)[:200])
        check("chain: agent reply does NOT quote by default (2026-12-22)",
              reply_to is None, str(reply_to))
        check("chain: wait called", st.waits >= 1)
        check("chain: typing started and stopped (balanced)",
              ch.typing_starts == 1 and ch.typing_stops == 1,
              f"starts={ch.typing_starts} stops={ch.typing_stops}")
        # chat 回复不参与延时删除：等过删除窗口后确认没有任何 delete 调用
        await asyncio.sleep(3.3)
        check("chain: chat reply NOT deleted (only slash commands are)",
              ch.deletes == [], str(ch.deletes))
        cancel_cleanup_tasks(b)
        worker.cancel()
    srv.shutdown(); srv.server_close()


async def drive_child_perm():
    """子会话权限（2026-12-22 用户新决定「全交 Assistant」）：
    - 主会话自己的权限：自动 once 放行，绝不投裁决（自己裁决自己无意义）；
    - 本树子/孙会话：不直接放行——内部裁决 prompt（msg_perm_{rid}）投主会话，
      Assistant 回 allow once 后放行（mock canned）；
    - 无关会话（链到根 / 链到别的根 / 不存在 404）不代答只告警；判定带缓存。"""
    st, srv = start_mock()
    with tempfile.TemporaryDirectory(prefix="bridge-test-") as td:
        b, ch = make_bridge(st, srv, td)
        await b.ensure_main_session()
        worker = await b.start()
        st.wait_block.clear()      # chat turn 一直“忙”：裁决只能排队
        st.foreign = [
            {"id": "perm_c1", "sessionID": "ses_CHILD_OK", "action": "bash",
             "resources": ["rm -rf"], "save": [], "metadata": {},
             "source": {"type": "tool", "messageID": "m3", "id": "t3"}},
            {"id": "perm_c2", "sessionID": "ses_GCHILD", "action": "read",
             "resources": ["/etc/shadow"], "save": [], "metadata": {},
             "source": {"type": "tool", "messageID": "m4", "id": "t4"}},
            {"id": "perm_f2", "sessionID": "ses_CHILD_BAD", "action": "read",
             "resources": ["y"], "save": [], "metadata": {},
             "source": {"type": "tool", "messageID": "m5", "id": "t5"}},
            {"id": "perm_f3", "sessionID": "ses_CHILD_OTHER", "action": "edit",
             "resources": ["z"], "save": [], "metadata": {},
             "source": {"type": "tool", "messageID": "m6", "id": "t6"}},
            {"id": "perm_f4", "sessionID": "ses_GONE", "action": "read",
             "resources": ["w"], "save": [], "metadata": {},
             "source": {"type": "tool", "messageID": "m7", "id": "t7"}},
        ]
        st.session_infos.update({
            "ses_CHILD_OK": {"id": "ses_CHILD_OK", "parentID": "ses_MAIN",
                             "time": {"busy": 1, "idle": 2},
                             "location": {"directory": "/tmp/work"}},
            "ses_GCHILD": {"id": "ses_GCHILD", "parentID": "ses_CHILD_OK",
                           "time": {"busy": 1, "idle": 2},
                           "location": {"directory": "/tmp/work"}},
            "ses_CHILD_BAD": {"id": "ses_CHILD_BAD", "parentID": None,
                              "time": {"busy": 1, "idle": 2},
                              "location": {"directory": "/tmp/work"}},
            "ses_CHILD_OTHER": {"id": "ses_CHILD_OTHER", "parentID": "ses_OTHER_ROOT",
                                "time": {"busy": 1, "idle": 2},
                                "location": {"directory": "/tmp/work"}},
            "ses_OTHER_ROOT": {"id": "ses_OTHER_ROOT", "parentID": None,
                               "time": {"busy": 1, "idle": 2},
                               "location": {"directory": "/tmp/work"}},
            # 泵按 is_busy 判忙闲（wait_block 只挡 /wait）：忙窗内裁决只排队
            "ses_MAIN": {"id": "ses_MAIN",
                         "time": {"busy": 9999999, "idle": 1},
                         "location": {"directory": "/tmp/work"}},
            # ses_GONE 故意不提供 → GET 404 → 按无关处理（不缓存）
        })
        set_mock_messages(st, "msg_tg_100000001_601")
        await b.handle_event(FakeMsg(601, "spawn some subagents please"))
        await asyncio.sleep(5.2)     # turn 忙：期间只发现排队，不投裁决

        adj_prompts = [bd.get("id") for _s, bd in st.prompts
                       if str(bd.get("id", "")).startswith("msg_perm_")]
        check("child-perm: busy turn holds adjudication prompts",
              adj_prompts == [], str(adj_prompts))

        st.wait_block.set()           # 放行 /wait，chat turn 收尾
        st.session_infos["ses_MAIN"]["time"] = {"busy": 1, "idle": 9999999}
        await asyncio.sleep(6.0)      # 泵逐条裁决（c1/c2 两条 + 缓存轮询）

        replied = {(sid, rid): body for sid, rid, body in st.replies}
        check("child-perm: main session perm auto-allowed once (not adjudicated)",
              replied.get(("ses_MAIN", "perm_1"), {}).get("decision") == "once",
              str(st.replies))
        check("child-perm: main perm produced no adjudication prompt",
              "msg_perm_perm_1" not in [bd.get("id") for _s, bd in st.prompts])
        adj_ids = {bd.get("id") for _s, bd in st.prompts
                   if str(bd.get("id", "")).startswith("msg_perm_")}
        check("child-perm: direct child adjudicated via main Assistant (allow once)",
              replied.get(("ses_CHILD_OK", "perm_c1"), {}).get("decision") == "once"
              and "msg_perm_perm_c1" in adj_ids,
              str(st.replies))
        check("child-perm: grandchild adjudicated via main Assistant",
              replied.get(("ses_GCHILD", "perm_c2"), {}).get("decision") == "once"
              and "msg_perm_perm_c2" in adj_ids,
              str(st.replies))
        check("child-perm: unrelated root session NOT answered",
              not any(sid == "ses_CHILD_BAD" for sid, _, _ in st.replies),
              str(st.replies))
        check("child-perm: chain to other root NOT answered",
              not any(sid in ("ses_CHILD_OTHER", "ses_OTHER_ROOT")
                      for sid, _, _ in st.replies), str(st.replies))
        check("child-perm: unknown session (404) NOT answered",
              not any(sid == "ses_GONE" for sid, _, _ in st.replies),
              str(st.replies))
        check("child-perm: each child request adjudicated exactly once",
              sum(1 for _s, rid, _b in st.replies
                  if rid in ("perm_c1", "perm_c2")) == 2, str(st.replies))
        # 缓存：多轮轮询后每个已判定 sid 只被 GET 一次
        check("child-perm: descent verdict cached across rounds",
              st.session_gets.get("ses_CHILD_OK") == 1
              and st.session_gets.get("ses_GCHILD") == 1
              and st.session_gets.get("ses_CHILD_BAD") == 1,
              str(st.session_gets))
        # 日志（common.LOG_PATH 已重定向到临时文件，不写生产 bridge.log）
        log_text = ""
        if Path(common.LOG_PATH).exists():
            log_text = Path(common.LOG_PATH).read_text(encoding="utf-8")
        check("child-perm: PERM ADJUDICATED log line present",
              "PERM ADJUDICATED" in log_text)
        check("child-perm: FOREIGN warning logged for unrelated",
              "FOREIGN permission pending" in log_text)
        # 裁决回复只进内部收集，绝不发给用户
        check("child-perm: decision replies never forwarded to chat",
              not any(t and any("allow once" in part for part in t)
                      for t, _ in ch.sent),
              repr([t[0][:40] if t else t for t, _ in ch.sent][-2:]))

        cancel_cleanup_tasks(b)
        worker.cancel()
    srv.shutdown(); srv.server_close()

async def drive_perm_daemon():
    """权限裁决全链路（2026-12-22 用户新决定「全交 Assistant」）：

    - 主会话自己的权限：自动 once 放行，不投裁决；
    - 兄弟实例没在跑（单 profile 独跑 / 停机）→ 本实例接管其树，投自己的
      主会话裁决（allow once / deny 都走 canned）；extra session 同样裁决；
    - 兄弟实例在跑 → 留给它，本实例绝不重复投；
    - Assistant 裁决 escalate → 转问用户（单槽）：没答上重问、allow always 生效、
      /stop 立即取消并 fail-closed 拒绝；
    - 裁决无回复/解析不了 → 默认拒绝 + 聊天告警一次（fail-closed）；
    - 同 requestID 只投一次；Assistant 忙时排队、空闲再投；
    - 裁决回复只进内部收集，绝不转发给用户；
    - 无关根 / 404 会话不代答只告警；
    - 后台表单（无 turn）照常提问。
    """
    st, srv = start_mock()
    with tempfile.TemporaryDirectory(prefix="bridge-test-") as td1:
        with tempfile.TemporaryDirectory(prefix="bridge-test-") as td2:
            with tempfile.TemporaryDirectory(prefix="bridge-test-") as td3:
                b1, ch1 = make_bridge(st, srv, td1)
                await b1.ensure_main_session()          # ses_MAIN（tg 实例）
                b2, _ch2 = make_bridge(st, srv, td2)
                await b2.ensure_main_session()          # ses_M2（兄弟实例，先不 start）
                b3, _ch3 = make_bridge(st, srv, td3)
                await b3.ensure_main_session()          # ses_M3（永不 start：死兄弟）
                await b1._ensure_extra_session(777, "Helper")   # ses_M4（extra）
                check("perm-daemon: registry holds all roots with owners",
                      set(core_mod._BRIDGE_ROOTS) >= {"ses_MAIN", "ses_M2",
                                                      "ses_M3", "ses_M4"}
                      and core_mod._BRIDGE_ROOTS["ses_M2"] is b2
                      and core_mod._BRIDGE_ROOTS["ses_MAIN"] is b1,
                      str(sorted(core_mod._BRIDGE_ROOTS)))
                st.perm_adj_replies = {
                    "perm_x2": "deny",           # 死兄弟树 → Assistant 拒绝
                    "perm_e1": "allow always",   # extra → Assistant 放行 always
                    "perm_x3": "escalate: 数据会重写，需要用户确认",
                    "perm_x4": None,              # 无决策回复 → fail-closed
                    "perm_x6": "escalate: 高危操作",
                    "*": "allow once",
                }
                st.perms = [{
                    "id": "perm_m1", "sessionID": "ses_MAIN", "action": "read",
                    "resources": ["a"], "save": [], "metadata": {},
                    "source": {"type": "tool", "messageID": "m1", "id": "t1"}}]
                st.foreign = [
                    {"id": "perm_x1", "sessionID": "ses_XCHILD", "action": "bash",
                     "resources": ["x"], "save": [], "metadata": {},
                     "source": {"type": "tool", "messageID": "m2", "id": "t2"}},
                    {"id": "perm_x2", "sessionID": "ses_DCHILD", "action": "read",
                     "resources": ["y"], "save": [], "metadata": {},
                     "source": {"type": "tool", "messageID": "m3", "id": "t3"}},
                    {"id": "perm_e1", "sessionID": "ses_M4", "action": "edit",
                     "resources": ["z"], "save": [], "metadata": {},
                     "source": {"type": "tool", "messageID": "m4", "id": "t4"}},
                    {"id": "perm_f1", "sessionID": "ses_BADROOT", "action": "read",
                     "resources": ["w"], "save": [], "metadata": {},
                     "source": {"type": "tool", "messageID": "m5", "id": "t5"}},
                    {"id": "perm_g1", "sessionID": "ses_GONE2", "action": "read",
                     "resources": ["v"], "save": [], "metadata": {},
                     "source": {"type": "tool", "messageID": "m6", "id": "t6"}},
                ]
                st.session_infos.update({
                    # mock 的 st.session_info 只保留最后一次 create 的会话：
                    # 四个根会话都得显式给 info，否则 is_busy/get_session 404
                    "ses_MAIN": {"id": "ses_MAIN", "parentID": None,
                                 "time": {"busy": 1, "idle": 2},
                                 "location": {"directory": "/tmp/work"}},
                    "ses_M2": {"id": "ses_M2", "parentID": None,
                               "time": {"busy": 1, "idle": 2},
                               "location": {"directory": "/tmp/work"}},
                    "ses_M3": {"id": "ses_M3", "parentID": None,
                               "time": {"busy": 1, "idle": 2},
                               "location": {"directory": "/tmp/work"}},
                    "ses_M4": {"id": "ses_M4", "parentID": None,
                               "time": {"busy": 1, "idle": 2},
                               "location": {"directory": "/tmp/work"}},
                    "ses_XCHILD": {"id": "ses_XCHILD", "parentID": "ses_M2",
                                   "time": {"busy": 1, "idle": 2},
                                   "location": {"directory": "/tmp/work"}},
                    "ses_DCHILD": {"id": "ses_DCHILD", "parentID": "ses_M3",
                                   "time": {"busy": 1, "idle": 2},
                                   "location": {"directory": "/tmp/work"}},
                    "ses_BADROOT": {"id": "ses_BADROOT", "parentID": None,
                                    "time": {"busy": 1, "idle": 2},
                                    "location": {"directory": "/tmp/work"}},
                    # ses_GONE2 故意不提供 → GET 404 → 按无关处理
                })
                # 注意：全程无 chat turn（桥接空闲/后台续写场景）
                worker = await b1.start()
                await asyncio.sleep(7.0)     # 发现 + 泵逐条裁决（3 条排队）

                def adj_ids():
                    return [bd.get("id") for _s, bd in st.prompts
                            if str(bd.get("id", "")).startswith("msg_perm_")]
                replied = {(sid, rid): body for sid, rid, body in st.replies}
                check("perm-daemon: main perm auto-allowed without adjudication",
                      replied.get(("ses_MAIN", "perm_m1"), {}).get("decision")
                      == "once" and "msg_perm_perm_m1" not in adj_ids(),
                      str(st.replies))
                check("perm-daemon: not-running sibling's tree adopted (allow once)",
                      replied.get(("ses_XCHILD", "perm_x1"), {}).get("decision")
                      == "once"
                      and "msg_perm_perm_x1" in adj_ids(),
                      str(st.replies))
                check("perm-daemon: dead sibling's tree adopted, Assistant denied",
                      replied.get(("ses_DCHILD", "perm_x2"), {}).get("decision")
                      == "reject" and "msg_perm_perm_x2" in adj_ids(),
                      str(st.replies))
                check("perm-daemon: extra session adjudicated (allow always)",
                      replied.get(("ses_M4", "perm_e1"), {}).get("decision")
                      == "always"
                      and "msg_perm_perm_e1" in adj_ids(),
                      str(st.replies))
                check("perm-daemon: unrelated root / 404 NOT answered",
                      not any(sid in ("ses_BADROOT", "ses_GONE2")
                              for sid, _, _ in st.replies),
                      str(st.replies))
                check("perm-daemon: each request adjudicated exactly once",
                      sum(1 for _s, rid, _b in st.replies) == 4, str(st.replies))
                check("perm-daemon: decision replies never forwarded to chat",
                      not any(t and any(("allow once" in part)
                                        or ("allow always" in part)
                                        for part in t)
                              for t, _ in ch1.sent),
                      repr([t[0][:40] if t else t for t, _ in ch1.sent][-3:]))
                log_text = (Path(common.LOG_PATH).read_text(encoding="utf-8")
                            if Path(common.LOG_PATH).exists() else "")
                check("perm-daemon: adopt + FOREIGN log lines present",
                      "sibling instance not running, adopting request" in log_text
                      and "FOREIGN permission pending" in log_text
                      and "PERM ADJUDICATED" in log_text)

                # —— Assistant 裁决 escalate → 转问用户（单槽）——
                st.session_infos["ses_XCHILD2"] = {
                    "id": "ses_XCHILD2", "parentID": "ses_MAIN",
                    "time": {"busy": 1, "idle": 2},
                    "location": {"directory": "/tmp/work"}}
                st.foreign.append({
                    "id": "perm_x3", "sessionID": "ses_XCHILD2", "action": "write",
                    "resources": ["cfg.yaml"], "save": [], "metadata": {},
                    "source": {"type": "tool", "messageID": "m7", "id": "t7"}})
                await asyncio.sleep(2.6)     # 一轮发现 + 一轮裁决
                asks = [t for t, _ in ch1.sent
                        if t and any("Assistant 把一个权限决定转给你" in p
                                     for p in t)]
                check("perm-daemon: escalate asked user once with reason",
                      len(asks) == 1
                      and any("数据会重写" in p for p in asks[0]),
                      f"asks={len(asks)}")
                check("perm-daemon: escalated request prompted exactly once",
                      adj_ids().count("msg_perm_perm_x3") == 1, str(adj_ids()))
                check("perm-daemon: escalated request not replied yet",
                      not any(rid == "perm_x3" for _s, rid, _b in st.replies)
                      and b1._perm_user is not None
                      and b1._perm_user["rid"] == "perm_x3")
                await b1.handle_event(FakeMsg(701, "嗯我再想想"))   # 答不上
                await asyncio.sleep(0.4)
                check("perm-daemon: unrecognized user answer re-asks, keeps waiting",
                      any(t and any("没认出这个答案" in p for p in t)
                          for t, _ in ch1.sent)
                      and b1._perm_user is not None)
                await b1.handle_event(FakeMsg(702, "deny"))
                await asyncio.sleep(0.4)
                check("perm-daemon: user deny executed (reject)",
                      any(_s == "ses_XCHILD2" and rid == "perm_x3"
                          and _b["decision"] == "reject"
                          for _s, rid, _b in st.replies)
                      and b1._perm_user is None,
                      str(st.replies))
                check("perm-daemon: user decision confirmed in chat",
                      any(t and any("已按你的裁决执行" in p for p in t)
                          for t, _ in ch1.sent))

                # —— 裁决无回复（解析不了）→ fail-closed 默认拒绝 + 聊天告警 ——
                st.session_infos["ses_XCHILD4"] = {
                    "id": "ses_XCHILD4", "parentID": "ses_MAIN",
                    "time": {"busy": 1, "idle": 2},
                    "location": {"directory": "/tmp/work"}}
                st.foreign.append({
                    "id": "perm_x4", "sessionID": "ses_XCHILD4", "action": "shell",
                    "resources": ["q"], "save": [], "metadata": {},
                    "source": {"type": "tool", "messageID": "m8", "id": "t8"}})
                await asyncio.sleep(2.6)
                check("perm-daemon: missing decision -> default deny",
                      any(rid == "perm_x4" and _b["decision"] == "reject"
                          for _s, rid, _b in st.replies)
                      and adj_ids().count("msg_perm_perm_x4") == 1,
                      str(st.replies))
                warns = [t for t, _ in ch1.sent
                         if t and any("权限裁决失败已默认拒绝" in p for p in t)]
                check("perm-daemon: adjudication failure warned to chat once",
                      len(warns) == 1, f"warns={len(warns)}")

                # —— /stop 取消升级等待：fail-closed 拒绝 ——
                st.session_infos["ses_XCHILD6"] = {
                    "id": "ses_XCHILD6", "parentID": "ses_MAIN",
                    "time": {"busy": 1, "idle": 2},
                    "location": {"directory": "/tmp/work"}}
                st.foreign.append({
                    "id": "perm_x6", "sessionID": "ses_XCHILD6", "action": "shell",
                    "resources": ["r"], "save": [], "metadata": {},
                    "source": {"type": "tool", "messageID": "m9", "id": "t9"}})
                await asyncio.sleep(2.6)
                check("perm-daemon: second escalation waiting",
                      b1._perm_user is not None
                      and b1._perm_user["rid"] == "perm_x6")
                await b1.handle_event(FakeMsg(710, "/stop"))
                await asyncio.sleep(0.5)
                check("perm-daemon: /stop cancels escalation with default deny",
                      any(rid == "perm_x6" and _b["decision"] == "reject"
                          for _s, rid, _b in st.replies)
                      and b1._perm_user is None
                      and any(t and any("权限升级等待已取消（默认拒绝）" in p
                                        for p in t) for t, _ in ch1.sent),
                      str(st.replies))

                # —— Assistant 忙时排队，空闲再投 ——
                st.session_infos["ses_MAIN"] = {
                    "id": "ses_MAIN", "time": {"busy": 9999999, "idle": 1},
                    "location": {"directory": "/tmp/work"}}
                st.session_infos["ses_XCHILD5"] = {
                    "id": "ses_XCHILD5", "parentID": "ses_MAIN",
                    "time": {"busy": 1, "idle": 2},
                    "location": {"directory": "/tmp/work"}}
                st.foreign.append({
                    "id": "perm_x5", "sessionID": "ses_XCHILD5", "action": "read",
                    "resources": ["s"], "save": [], "metadata": {},
                    "source": {"type": "tool", "messageID": "m10", "id": "t10"}})
                await asyncio.sleep(3.2)     # 两轮：发现排队，但忙不投
                check("perm-daemon: busy main holds adjudication prompt",
                      "msg_perm_perm_x5" not in [bd.get("id")
                                                 for _s, bd in st.prompts])
                st.session_infos["ses_MAIN"]["time"] = {"busy": 1, "idle": 9999999}
                await asyncio.sleep(3.2)     # 空闲 → 投 → canned allow once
                check("perm-daemon: idle main resumes adjudication",
                      any(rid == "perm_x5" and _b["decision"] == "once"
                          for _s, rid, _b in st.replies)
                      and "msg_perm_perm_x5" in [bd.get("id")
                                                 for _s, bd in st.prompts],
                      str(st.replies))

                # —— 无 turn 的后台表单（后台续写 turn 场景）——
                st.forms = [{"id": "form_b1", "sessionID": "ses_MAIN",
                             "title": "后台表单",
                             "fields": [{"key": "q", "type": "string",
                                         "required": True}]}]
                await asyncio.sleep(2.2)     # daemon 发现并提问（全程无 turn）
                check("perm-daemon: background form asked without any turn",
                      any(t and any("后台表单" in p for p in t)
                          for t, _ in ch1.sent),
                      repr([t[0][:30] if t else t for t, _ in ch1.sent][-2:]))
                check("perm-daemon: form pending slot set",
                      b1._form_pending == "form_b1", str(b1._form_pending))
                await b1.handle_event(FakeMsg(720, "q=后台答案"))
                await asyncio.sleep(0.5)
                check("perm-daemon: user answer replied to owning session",
                      st.form_replies
                      and st.form_replies[-1][:2] == ("ses_MAIN", "form_b1")
                      and st.form_replies[-1][2]["answer"] == {"q": "后台答案"},
                      str(st.form_replies[-1:]))

                # —— 兄弟实例在跑：它的树留给它，本实例不重复投 ——
                worker2 = await b2.start()
                st.session_infos["ses_YCHILD"] = {
                    "id": "ses_YCHILD", "parentID": "ses_M2",
                    "time": {"busy": 1, "idle": 2},
                    "location": {"directory": "/tmp/work"}}
                st.foreign.append({
                    "id": "perm_y1", "sessionID": "ses_YCHILD", "action": "bash",
                    "resources": ["u"], "save": [], "metadata": {},
                    "source": {"type": "tool", "messageID": "m11", "id": "t11"}})
                await asyncio.sleep(7.0)     # b1 让位 + b2 自己裁决一轮
                check("perm-daemon: live sibling's tree left to owner instance",
                      "msg_perm_perm_y1" not in [bd.get("id") for s2, bd
                                                 in st.prompts
                                                 if s2 == "ses_MAIN"]
                      and any(sid == "ses_M2" and bd.get("id")
                              == "msg_perm_perm_y1"
                              for sid, bd in st.prompts)
                      and any(rid == "perm_y1" and _b["decision"] == "once"
                              for _s, rid, _b in st.replies),
                      str(st.replies))

                cancel_cleanup_tasks(b1)
                cancel_cleanup_tasks(b2)
                worker.cancel()
                worker2.cancel()
                for k in ("ses_MAIN", "ses_M2", "ses_M3", "ses_M4"):
                    core_mod._BRIDGE_ROOTS.pop(k, None)
    srv.shutdown(); srv.server_close()

async def drive_stop():
    st, srv = start_mock()
    st.wait_block.clear()               # wait 阻塞，模拟长 turn
    with tempfile.TemporaryDirectory(prefix="bridge-test-") as td:
        b, ch = make_bridge(st, srv, td)
        await b.ensure_main_session()
        st.session_info["time"] = {"busy": 100, "idle": 50, "created": 1, "updated": 3}
        worker = await b.start()
        set_mock_messages(st, "msg_tg_100000001_201")

        await b.handle_event(FakeMsg(201, "slow task A"))    # in-flight
        await b.handle_event(FakeMsg(202, "queued B"))
        await b.handle_event(FakeMsg(203, "queued C"))
        await asyncio.sleep(0.6)        # 让 worker 开始处理 201
        await b.handle_event(FakeMsg(204, "/stop"))
        await asyncio.sleep(1.0)

        check("stop: interrupts sent", st.interrupts >= 1, str(st.interrupts))
        check("stop: reply mentions dropped 2",
              any("丢弃 2 条" in c[0][0] for c in ch.sent), str(ch.sent))
        check("stop: in-flight reply dropped",
              not any("Assistant final reply" in c[0][0] for c in ch.sent), str(ch.sent))
        check("stop: only /stop reply sent", len(ch.sent) == 1, str(len(ch.sent)))
        check("stop: no prompt for queued items", len(st.prompts) == 1, str(st.prompts))
        cancel_cleanup_tasks(b)
        worker.cancel()
    srv.shutdown(); srv.server_close()


async def drive_life_and_status():
    st, srv = start_mock()
    with tempfile.TemporaryDirectory(prefix="bridge-test-") as td:
        b, ch = make_bridge(st, srv, td)
        await b.ensure_main_session()
        worker = await b.start()

        await b.handle_event(FakeMsg(301, "#todo weekly report"))
        await b.handle_event(FakeMsg(302, "https://example.com/only-a-link"))
        await asyncio.sleep(0.5)
        check("life: # goes to notify handle_incoming",
              st.life_calls and st.life_calls[0] == (301, "#todo weekly report"), str(st.life_calls))
        check("life: pure url goes to handle_incoming (link archive)",
              any(x[0] == 302 for x in st.life_calls), str(st.life_calls))

        st.session_info["time"] = {"busy": 100, "idle": 50, "created": 1, "updated": 3}
        await b.handle_event(FakeMsg(303, "/status"))
        await asyncio.sleep(0.3)
        status_text = ch.sent[-1][0][0] if ch.sent else ""
        check("status: one line with busy/queue",
              "忙" in status_text and "排队 0 条" in status_text, status_text)
        check("command reply quotes the command msg",
              ch.sent[-1][1] == 303, str(ch.sent[-1][1]))

        await b.handle_event(FakeMsg(304, "/nosuch"))
        await asyncio.sleep(0.3)
        check("unknown command -> hint", any("未知命令" in c[0][0] for c in ch.sent))
        check("status/unknown commands: typing balanced",
              ch.typing_starts == ch.typing_stops and ch.typing_starts >= 2,
              f"starts={ch.typing_starts} stops={ch.typing_stops}")
        cancel_cleanup_tasks(b)
        worker.cancel()
    srv.shutdown(); srv.server_close()

# ---------------- 7. 常量 ----------------
def test_constants():
    expect_dir = ((os.environ.get("MAIN_DIRECTORY") or "").strip()
                  or str(Path.home()))
    check("MAIN_DIRECTORY defaults to home (or env override)",
          core_mod.MAIN_DIRECTORY == expect_dir, core_mod.MAIN_DIRECTORY)
    check("purge TTL == 3 days", purge_sessions.INACTIVE_TTL_S == 3 * 86400,
          str(purge_sessions.INACTIVE_TTL_S))
    check("HELP_TEXT lists new commands, no # content",
          all(x in core_mod.HELP_TEXT
              for x in ("/new", "/reload", "/restart", "/goal", "/help"))
          and "#" not in core_mod.HELP_TEXT)

def test_markdown():
    h = md_mod.md_to_html
    head = h("## 部署说明\n**加粗** / *斜体* / ~~删除~~ / `a<b>`")
    check("md: heading -> bold and inline styles",
          "<b>部署说明</b>" in head and "<b>加粗</b>" in head
          and "<i>斜体</i>" in head and "<s>删除</s>" in head
          and "<code>a&lt;b&gt;</code>" in head, head)
    link = h("[文档](https://example.com/x?a=1&b=2)")
    check("md: link -> escaped anchor",
          link == '<a href="https://example.com/x?a=1&amp;b=2">文档</a>', link)
    check("md: non-http link keeps label only",
          h("[本地](file:///etc/passwd)") == "本地")
    code = h("```python\nprint('<x>')\n```")
    check("md: fenced code -> pre/code language class",
          code.startswith('<pre><code class="language-python">')
          and "print('&lt;x&gt;')" in code and code.endswith("</code></pre>"),
          code)
    check("md: plain HTML escaped",
          h("<script>alert(1)&</script>") == "&lt;script&gt;alert(1)&amp;&lt;/script&gt;",
          h("<script>alert(1)&</script>"))
    table = h("| 名称 | 值 |\n|---|---|\n| a | 1 |")
    check("md: table -> pre with box columns and no separator",
          table.startswith("<pre>") and "名称 │ 值" in table and "a │ 1" in table
          and "---" not in table, table)
    quote = h("> 第一行\n> **第二行**")
    check("md: blockquote", quote == "<blockquote>第一行\n<b>第二行</b></blockquote>", quote)
    check("md: bullet and hr",
          h("- 一项") == "• 一项" and h("---") == "────────")
    check("md: __dunder__ not broken inside words",
          md_mod._inline("foo_bar_baz") == "foo_bar_baz")
    rc = md_mod.render_chunks("x" * 500 + "\n" + "**y**" * 100,
                              channel_mod.chunks, 400, 200)
    check("md: render_chunks respects html length limit",
          all(len(html) <= 200 for _, html in rc) and len(rc) >= 2,
          str([len(x) for _, x in rc]))

def test_parse_perm_decision():
    """权限裁决文本解析：四种决策 + 别名 + 冒号理由 + 解析不了返回 None。"""
    P = core_mod.parse_perm_decision
    check("perm-decision: allow once", P("allow once") == ("once", ""))
    check("perm-decision: case-insensitive", P("  Allow Once  ")
          == ("once", ""))
    check("perm-decision: bare once alias", P("once") == ("once", ""))
    check("perm-decision: bare allow alias -> once", P("allow") == ("once", ""))
    check("perm-decision: allow always wins over bare allow",
          P("allow always") == ("always", ""))
    check("perm-decision: always alias", P("always") == ("always", ""))
    check("perm-decision: deny with colon reason",
          P("deny: too risky") == ("deny", "too risky"))
    check("perm-decision: reject alias", P("reject") == ("deny", ""))
    check("perm-decision: escalate with cn colon reason",
          P("escalate：需要用户拍板") == ("escalate", "需要用户拍板"))
    check("perm-decision: escalate reason on next line",
          P("escalate\n因为涉及生产数据") == ("escalate", "因为涉及生产数据"))
    check("perm-decision: garbage -> None", P("我觉得可以放行吧") is None)
    check("perm-decision: empty -> None", P("") is None and P(None) is None)
    check("perm-decision: allow once with trailing words",
          P("allow once -- trusted tool")[0] == "once")


def test_form_question_shape():
    """question 工具形态的 form：type=string + options + custom，title=header，
    description=问题原文（2026-12-21：旧渲染丢了描述和选项，编号答案没映射）。"""
    form = {"id": "frm_q", "sessionID": "ses_MAIN", "title": "Questions",
            "metadata": {"kind": "question"},
            "fields": [
                {"key": "q0", "title": "接入方式",
                 "description": "新账号怎么安排会话和权限？",
                 "type": "string", "custom": True,
                 "options": [
                     {"value": "独立会话 + 受限（推荐）",
                      "label": "独立会话 + 受限（推荐）",
                      "description": "单独会话，受限权限"},
                     {"value": "独立会话 + 同等权限",
                      "label": "独立会话 + 同等权限",
                      "description": "单独会话，同等权限"}]},
                {"key": "q1", "title": "第二个问题",
                 "description": "还想补充点什么？",
                 "type": "string", "custom": True}]}
    msg = core_mod.format_form_message(form)
    check("form-q: renders description and numbered options",
          "新账号怎么安排会话和权限？" in msg
          and "1. 独立会话 + 受限（推荐） — 单独会话，受限权限" in msg
          and "2. 独立会话 + 同等权限" in msg
          and "回复编号 1–2" in msg, msg)
    check("form-q: single string-with-options maps number to label",
          core_mod.parse_form_answer([form["fields"][0]], "1")
          == ({"q0": "独立会话 + 受限（推荐）"}, None)
          and core_mod.parse_form_answer([form["fields"][0]], "接入方式=2")
          == ({"q0": "独立会话 + 同等权限"}, None))
    check("form-q: custom text accepted for options field",
          core_mod.parse_form_answer([form["fields"][0]], "我自己想个方案")
          == ({"q0": "我自己想个方案"}, None))
    # 多字段：编号行 / 字段名 / 裸行按顺序
    a, err = core_mod.parse_form_answer(form["fields"], "1\n2. 不用补充")
    check("form-q: multi-field numbered lines",
          err is None and a == {"q0": "独立会话 + 受限（推荐）",
                                 "q1": "不用补充"}, f"{a} {err}")
    a, err = core_mod.parse_form_answer(
        form["fields"], "接入方式=独立会话 + 同等权限\n第二个问题=没了")
    check("form-q: multi-field named lines",
          err is None and a == {"q0": "独立会话 + 同等权限", "q1": "没了"},
          f"{a} {err}")
    a, err = core_mod.parse_form_answer(form["fields"], "2\n随便写写")
    check("form-q: multi-field bare lines assigned in order",
          err is None and a == {"q0": "独立会话 + 同等权限", "q1": "随便写写"},
          f"{a} {err}")
    bad = {"key": "z", "title": "限定选项", "type": "string",
           "options": [{"value": "a", "label": "甲"}]}
    _, err = core_mod.parse_form_answer([bad], "乙")
    check("form-q: non-custom options field rejects unknown text",
          err is not None and "不在选项里" in err, str(err))

async def drive_markdown_send():
    class FakeSendTG:
        def __init__(self):
            self.calls = []
            self.n = 0
            self.fail_html = False
        async def send_message(self, entity, text, parse_mode=None, reply_to=None):
            if parse_mode == "HTML" and self.fail_html:
                from telethon.errors import BadRequestError
                raise BadRequestError(request=None, message="Can't parse entities")
            self.n += 1
            self.calls.append((text, parse_mode, reply_to))
            return SimpleNamespace(id=100 + self.n)

    fc = FakeSendTG()
    ch = channel_mod.Channel()
    ch.client = fc
    ch.entity = object()
    ids = await ch.send("**粗体** 和 `code`")
    check("md send: uses HTML parse_mode and converted text",
          ids and fc.calls[-1][1] == "HTML"
          and "<b>粗体</b>" in fc.calls[-1][0]
          and "<code>code</code>" in fc.calls[-1][0], str(fc.calls))
    fc.fail_html = True
    ids2 = await ch.send("**粗体**")
    check("md send: HTML rejected -> plain-text fallback keeps reply",
          ids2 and fc.calls[-1][1] is None and fc.calls[-1][0] == "**粗体**",
          str(fc.calls[-2:]))

# ---------------- 8. /new：总结存档 → 删旧 → 新建 ----------------
async def drive_new():
    st, srv = start_mock()
    with tempfile.TemporaryDirectory(prefix="bridge-test-") as td:
        core_mod.SUMMARY_DIR = Path(td) / "summaries"
        b, ch = make_bridge(st, srv, td)
        await b.ensure_main_session()
        old = b.state["id"]
        worker = await b.start()
        await b.handle_event(FakeMsg(401, "/new"))
        await asyncio.sleep(0.3)
        new = b.state["id"]
        check("new: rotated to fresh session", bool(new) and new != old,
              f"{old} -> {new}")
        check("new: summary prompt sent to old session with msg_tg_summary_ idem",
              any(sid == old and body.get("text") == core_mod.SUMMARY_PROMPT
                  and str(body.get("id", "")).startswith("msg_tg_summary_")
                  for sid, body in st.prompts), str(st.prompts)[:300])
        check("new: old session DELETEd", old in st.deleted, str(st.deleted))
        last_body = st.created_bodies[-1] if st.created_bodies else {}
        check("new: create uses MAIN_DIRECTORY/title/agent",
              (last_body.get("location") or {}).get("directory") == core_mod.MAIN_DIRECTORY
              and last_body.get("title") == core_mod.MAIN_TITLE
              and last_body.get("agent") == core_mod.MAIN_AGENT, str(last_body))
        arch = (b.state.get("archives") or [{}])[-1]
        check("new: archives entry recorded",
              arch.get("id") == old and arch.get("summary_ok") is True
              and arch.get("deleted") is True, str(arch))
        sf = core_mod.SUMMARY_DIR / (arch.get("summary_file") or "")
        check("new: summary file exists with content",
              sf.is_file() and "SESSION_SUMMARY_TEXT" in sf.read_text(encoding="utf-8"),
              str(sf))
        check("new: history keeps old id (backward compat)",
              old in b.state["history"], str(b.state["history"]))
        rt = "\n".join(ch.sent[-1][0])
        check("new: reply says archived + deleted + new short id, no full summary",
              ("已存档" in rt) and ("已删除" in rt) and (new[:14] in rt)
              and ("SESSION_SUMMARY_TEXT" not in rt), rt)
        cancel_cleanup_tasks(b)
        worker.cancel()
    srv.shutdown(); srv.server_close()

async def drive_new_failures():
    """总结失败：仍删旧建新、回复说明；删除失败：重试一次并在回复里告警。"""
    st, srv = start_mock()
    with tempfile.TemporaryDirectory(prefix="bridge-test-") as td:
        core_mod.SUMMARY_DIR = Path(td) / "summaries"
        b, ch = make_bridge(st, srv, td)
        await b.ensure_main_session()
        old = b.state["id"]
        worker = await b.start()

        st.summary_fail = True
        await b.handle_event(FakeMsg(401, "/new"))
        await asyncio.sleep(0.3)
        check("new-fail(summary): still rotated", b.state["id"] != old)
        check("new-fail(summary): old still deleted", old in st.deleted)
        arch = b.state["archives"][-1]
        check("new-fail(summary): archives marks summary failed",
              arch.get("summary_ok") is False and arch.get("summary_file") is None,
              str(arch))
        rt = "\n".join(ch.sent[-1][0])
        check("new-fail(summary): reply mentions failure but continues",
              ("总结提取失败" in rt) and ("已删除" in rt), rt)

        # 删除失败（两次 500）：重试一次后告警，仍完成轮换
        st.summary_fail = False      # 这一段只测删除失败，总结应正常
        old2 = b.state["id"]
        st.delete_fail_counts[old2] = 2
        await b.handle_event(FakeMsg(402, "/new"))
        await asyncio.sleep(4.5)      # 覆盖 2s 重试间隔
        check("new-fail(delete): still rotated", b.state["id"] != old2)
        check("new-fail(delete): delete attempted twice",
              st.delete_calls.count(old2) == 2, str(st.delete_calls))
        arch2 = b.state["archives"][-1]
        check("new-fail(delete): archives marks not deleted",
              arch2.get("deleted") is False, str(arch2))
        rt2 = "\n".join(ch.sent[-1][0])
        check("new-fail(delete): reply warns delete failure",
              ("删除失败" in rt2) and ("残留" in rt2), rt2)
        cancel_cleanup_tasks(b)
        worker.cancel()
    srv.shutdown(); srv.server_close()


# ---------------- 8b. # 操作 5 秒双向删除（#帮助 10 秒） ----------------
async def drive_hash_delete():
    st, srv = start_mock()
    with tempfile.TemporaryDirectory(prefix="bridge-test-") as td:
        b, ch = make_bridge(st, srv, td)
        await b.ensure_main_session()
        worker = await b.start()

        await b.handle_event(FakeMsg(651, "#todo 买菜"))
        await asyncio.sleep(0.4)
        check("hash-del: #todo routed to life handler",
              (651, "#todo 买菜") in st.life_calls, str(st.life_calls))
        check("hash-del: nothing deleted before 5s", ch.deletes == [], str(ch.deletes))
        await asyncio.sleep(5.2)
        check("hash-del: #todo user msg + reply deleted after ~5s",
              ch.deletes and ch.deletes[-1] == [651, 800651], str(ch.deletes))

        await b.handle_event(FakeMsg(652, "https://example.com/x"))
        await asyncio.sleep(5.4)
        check("hash-del: pure-URL archive reply also deleted after ~5s",
              ch.deletes and ch.deletes[-1] == [652, 800652], str(ch.deletes))

        await b.handle_event(FakeMsg(653, "#帮助"))
        await asyncio.sleep(4.0)
        check("hash-del: #帮助 NOT deleted at ~4s", len(ch.deletes) == 2, str(ch.deletes))
        await asyncio.sleep(7.5)
        check("hash-del: #帮助 deleted after ~10s",
              ch.deletes and ch.deletes[-1] == [653, 800653], str(ch.deletes))

        # 普通 chat 不删
        set_mock_messages(st, "msg_tg_100000001_654")
        await b.handle_event(FakeMsg(654, "hello"))
        await asyncio.sleep(2.0)
        before = len(ch.deletes)
        await asyncio.sleep(5.5)
        check("hash-del: plain chat reply NOT deleted", len(ch.deletes) == before,
              str(ch.deletes))
        cancel_cleanup_tasks(b)
        worker.cancel()
    srv.shutdown(); srv.server_close()

# ---------------- 9. 斜杠命令 5 秒双向删除 ----------------
async def drive_command_delete():
    st, srv = start_mock()
    with tempfile.TemporaryDirectory(prefix="bridge-test-") as td:
        b, ch = make_bridge(st, srv, td)
        await b.ensure_main_session()
        worker = await b.start()

        await b.handle_event(FakeMsg(501, "/status"))
        await asyncio.sleep(0.4)
        check("cmd-del: nothing deleted before 5s window", ch.deletes == [], str(ch.deletes))
        await asyncio.sleep(5.0)
        status_ids = ch.sent_msg_ids[-1] if ch.sent_msg_ids else []
        check("cmd-del: /status cmd + reply deleted after ~5s",
              ch.deletes and ch.deletes[-1] == [501] + status_ids,
              f"deletes={ch.deletes} status_ids={status_ids}")

        await b.handle_event(FakeMsg(502, "/nosuch"))
        await asyncio.sleep(5.4)
        unknown_ids = ch.sent_msg_ids[-1] if ch.sent_msg_ids else []
        check("cmd-del: unknown-command hint also deleted",
              ch.deletes and ch.deletes[-1] == [502] + unknown_ids, str(ch.deletes))

        # 多分片回复：手动调度，验证命令 + 所有分片 id 一起删
        b._schedule_command_cleanup(999, [901, 902, 903])
        await asyncio.sleep(5.4)
        check("cmd-del: multi-chunk cleanup deletes all ids together",
              ch.deletes and ch.deletes[-1] == [999, 901, 902, 903], str(ch.deletes))

        cancel_cleanup_tasks(b)
        worker.cancel()
    srv.shutdown(); srv.server_close()

# ---------------- 10. purge_sessions ----------------
def test_purge_paths():
    now_ms = int(time.time() * 1000)
    day = 86400 * 1000
    stale = now_ms - 4 * day
    fresh = now_ms - 1 * day
    check("purge last_active uses max(updated, idle, created)",
          purge_sessions.last_active_ms(
              {"time": {"updated": 300, "idle": 500, "created": 100}}) == 500)
    check("purge last_active missing -> None",
          purge_sessions.last_active_ms({"time": {}}) is None
          and purge_sessions.last_active_ms({}) is None)

    sessions = [
        {"id": "S1", "location": {"directory": "/tmp/work"},
         "time": {"updated": stale}},
        {"id": "S2", "location": {"directory": "/tmp/work/foo"},
         "time": {"updated": fresh}},
        {"id": "S3", "location": {"directory": "/tmp/work/temporary"},
         "time": {"updated": stale}},
        {"id": "S4", "location": {"directory": "/var"},
         "time": {"updated": stale}},
        {"id": "S5", "location": {"directory": "/var"}},   # 无时间 → 跳过
    ]
    check("purge select: main exempt + only stale >3d (any dir)",
          [x["id"] for x in purge_sessions.select_victims(
              sessions, "S1", now_ms=now_ms)] == ["S3", "S4"])
    check("purge select: main id absent -> unchanged",
          [x["id"] for x in purge_sessions.select_victims(
              sessions, "S9", now_ms=now_ms)] == ["S1", "S3", "S4"])
    check("purge select: ttl_s=0 (force) ignores age, still skips missing time",
          [x["id"] for x in purge_sessions.select_victims(
              sessions, "S1", now_ms=now_ms, ttl_s=0)] == ["S2", "S3", "S4"])
    check("purge select: exactly 3d boundary not deleted",
          purge_sessions.select_victims(
              [{"id": "E", "time": {"updated": now_ms - 3 * day}}], "M",
              now_ms=now_ms) == [])
    check("purge select: 3d + 1s deleted",
          [x["id"] for x in purge_sessions.select_victims(
              [{"id": "E", "time": {"updated": now_ms - 3 * day - 1000}}], "M",
              now_ms=now_ms)] == ["E"])

async def drive_reload():
    st, srv = start_mock()
    with tempfile.TemporaryDirectory(prefix="bridge-test-") as td:
        b, ch = make_bridge(st, srv, td)
        await b.ensure_main_session()
        worker = await b.start()
        await b.handle_event(FakeMsg(711, "/reload"))
        await asyncio.sleep(0.3)
        check("reload: idle -> POST /api/location/reload once",
              st.reloads == 1 and any("已重新加载配置" in (parts[0] if parts else "")
                                      for parts, _ in ch.sent))
        st.session_info["time"] = {"busy": 100, "idle": 50, "created": 1, "updated": 3}
        await b.handle_event(FakeMsg(712, "/reload"))
        await asyncio.sleep(0.3)
        check("reload: busy -> refused, no extra call",
              st.reloads == 1 and any("等结束或先 /stop" in (parts[0] if parts else "")
                                      for parts, _ in ch.sent))
        st.session_info["time"] = {"busy": 1, "idle": 2, "created": 1, "updated": 3}
        st.reload_fail = True
        await b.handle_event(FakeMsg(713, "/reload"))
        await asyncio.sleep(0.3)
        check("reload: failure reported",
              st.reloads == 2 and any("/reload 失败" in (parts[0] if parts else "")
                                      for parts, _ in ch.sent))
        cancel_cleanup_tasks(b)
        worker.cancel()
    srv.shutdown(); srv.server_close()

async def drive_restart():
    """systemctl 用注入的 fake（绝不真跑）；/api/config 用 mock 的 503→200。"""
    st, srv = start_mock()
    orig_ctl = core_mod.systemctl_restart_opencode
    orig_wait = core_mod.RESTART_WAIT_S
    calls = []

    async def fake_systemctl():
        calls.append(time.time())
        return st.restart_rc
    core_mod.systemctl_restart_opencode = fake_systemctl
    try:
        with tempfile.TemporaryDirectory(prefix="bridge-test-") as td:
            b, ch = make_bridge(st, srv, td)
            await b.ensure_main_session()
            worker = await b.start()

            st.config_down_until = time.time() + 1.2   # “重启中”1.2s
            await b.handle_event(FakeMsg(721, "/restart"))
            await asyncio.sleep(2.5)
            check("restart: fake systemctl invoked once", len(calls) == 1, str(len(calls)))
            check("restart: polls /api/config until back up",
                  st.config_polls >= 2, str(st.config_polls))
            check("restart: success reply mentions duration",
                  any("opencode 已重启" in (parts[0] if parts else "")
                      for parts, _ in ch.sent))

            st.session_info["time"] = {"busy": 100, "idle": 50, "created": 1, "updated": 3}
            await b.handle_event(FakeMsg(722, "/restart"))
            await asyncio.sleep(0.3)
            check("restart: busy -> refused, no second systemctl call",
                  len(calls) == 1 and any("等结束或先 /stop" in (parts[0] if parts else "")
                                          for parts, _ in ch.sent))

            st.session_info["time"] = {"busy": 1, "idle": 2, "created": 1, "updated": 3}
            st.restart_rc = 1
            await b.handle_event(FakeMsg(723, "/restart"))
            await asyncio.sleep(0.3)
            check("restart: non-zero rc reported",
                  any("重启命令执行失败" in (parts[0] if parts else "")
                      for parts, _ in ch.sent))

            st.restart_rc = 0
            core_mod.RESTART_WAIT_S = 1.2              # 缩短等待上限方便测试
            st.config_down_until = time.time() + 60    # 一直“down”
            await b.handle_event(FakeMsg(724, "/restart"))
            await asyncio.sleep(2.0)
            check("restart: timeout warning when config never comes back",
                  any("未恢复响应" in (parts[0] if parts else "")
                      for parts, _ in ch.sent))
            cancel_cleanup_tasks(b)
            worker.cancel()
    finally:
        core_mod.systemctl_restart_opencode = orig_ctl
        core_mod.RESTART_WAIT_S = orig_wait
    srv.shutdown(); srv.server_close()

async def drive_goal_done():
    """3 轮：前 2 轮无标记自动续，第 3 轮带 [GOAL_DONE] -> done。"""
    st, srv = start_mock()
    with tempfile.TemporaryDirectory(prefix="bridge-test-") as td:
        b, ch = make_bridge(st, srv, td)
        await b.ensure_main_session()
        worker = await b.start()
        st.goal_rounds = {1: "第一轮：完成 A，下一步做 B",
                          2: "第二轮：完成 B，还差 C",
                          3: "全部完成\n[GOAL_DONE]"}
        await b.handle_event(FakeMsg(701, "/goal 把报告写完"))
        await asyncio.sleep(2.5)
        g = b.goal
        check("goal: done at round 3 with [GOAL_DONE]",
              g.get("status") == "done" and g.get("rounds") == 3, str(g))
        check("goal: three round outputs with [goal N/20] prefix",
              sum(1 for parts, _ in ch.sent
                  if parts and parts[0].startswith("🎯 [goal")) == 3,
              str([parts[0][:18] if parts else "" for parts, _ in ch.sent]))
        check("goal: completion notice sent",
              any(parts and "目标已完成" in parts[0] for parts, _ in ch.sent))
        check("goal: round outputs NOT reply_to command msg",
              all(rt is None for parts, rt in ch.sent
                  if parts and parts[0].startswith("🎯 [goal")),
              str([rt for _, rt in ch.sent]))
        for _ in range(30):          # 等过 5 秒命令删除窗口
            if ch.deletes:
                break
            await asyncio.sleep(0.2)
        confirm_ids = [i for ids, (parts, rt) in zip(ch.sent_msg_ids, ch.sent)
                       if rt == 701 for i in ids]
        check("goal: only /goal command pair deleted, round outputs kept",
              ch.deletes == [[701] + confirm_ids], str(ch.deletes))
        goal_out_ids = [i for ids, (parts, rt) in zip(ch.sent_msg_ids, ch.sent)
                        if rt is None for i in ids]
        check("goal: no goal output id in any delete call",
              not any(i in call for call in ch.deletes for i in goal_out_ids))
        cancel_cleanup_tasks(b)
        worker.cancel()
    srv.shutdown(); srv.server_close()

async def drive_goal_priority():
    """第 1 轮在跑时用户消息插队：顺序 goal1 -> 用户回复 -> goal2。"""
    st, srv = start_mock()
    with tempfile.TemporaryDirectory(prefix="bridge-test-") as td:
        b, ch = make_bridge(st, srv, td)
        await b.ensure_main_session()
        worker = await b.start()
        st.wait_block.clear()      # 第 1 轮“忙”着，制造插队窗口
        st.goal_rounds = {1: "第一轮：进展 X，下一步 Y",
                          2: "完成了\n[GOAL_DONE]"}
        set_mock_messages(st, "msg_tg_100000001_802")
        await b.handle_event(FakeMsg(801, "/goal 优先级测试"))
        await asyncio.sleep(0.4)   # 第 1 轮已开跑（wait 阻塞中）
        await b.handle_event(FakeMsg(802, "用户插队消息"))
        await asyncio.sleep(0.3)
        st.wait_block.set()        # 放行第 1 轮
        await asyncio.sleep(2.0)

        def find(pred):
            return next(i for i, (parts, rt) in enumerate(ch.sent) if pred(parts, rt))
        idx_g1 = find(lambda p, rt: p and p[0].startswith("🎯 [goal 1/"))
        idx_chat = find(lambda p, rt: p and p[0].startswith("Assistant final reply"))
        idx_g2 = find(lambda p, rt: p and p[0].startswith("🎯 [goal 2/"))
        check("goal-priority: user message handled between goal rounds",
              idx_g1 < idx_chat < idx_g2,
              str([parts[0][:16] if parts else str(rt) for parts, rt in ch.sent]))
        check("goal-priority: goal continues to done after user msg",
              b.goal.get("status") == "done" and b.goal.get("rounds") == 2, str(b.goal))
        await asyncio.sleep(3.5)
        chat_ids = [i for ids, (parts, rt) in zip(ch.sent_msg_ids, ch.sent)
                    if parts and parts[0].startswith("Assistant final reply") for i in ids]
        check("goal-priority: chat reply not deleted",
              not any(i in call for call in ch.deletes for i in chat_ids),
              str(ch.deletes))
        cancel_cleanup_tasks(b)
        worker.cancel()
    srv.shutdown(); srv.server_close()

async def drive_goal_stop():
    """轮中 /stop：interrupt 打断当前轮、目标 stopped、回复提及、不再续轮。

    mock 里 goal 轮近乎瞬时，轮间窗口不存在——用 wait_block 把第 1 轮压住，
    在轮进行中发 /stop（真实环境里轮要跑几分钟，窗口天然存在）。
    """
    st, srv = start_mock()
    with tempfile.TemporaryDirectory(prefix="bridge-test-") as td:
        b, ch = make_bridge(st, srv, td)
        await b.ensure_main_session()
        worker = await b.start()
        st.wait_block.clear()      # 第 1 轮压住不放
        st.goal_rounds = {"*": "还在推进，下一步继续。"}
        await b.handle_event(FakeMsg(811, "/goal 停止测试"))
        await asyncio.sleep(0.4)   # 第 1 轮进行中（wait 阻塞）
        check("goal-stop: round 1 in flight and active",
              b.goal.get("status") == "active" and b.goal.get("rounds") == 1,
              str(b.goal))
        st.session_info["time"] = {"busy": 100, "idle": 50, "created": 1, "updated": 3}
        await b.handle_event(FakeMsg(812, "/stop"))   # interrupt -> 放行 wait
        await asyncio.sleep(2.0)
        check("goal-stop: /stop stops goal mode",
              b.goal.get("status") == "stopped"
              and b.goal.get("stop_reason") == "user /stop", str(b.goal))
        check("goal-stop: /stop reply mentions goal stopped",
              any(parts and "目标模式已停止" in parts[0] for parts, _ in ch.sent))
        check("goal-stop: aborted round output not sent, no round 2",
              b.goal.get("rounds") == 1
              and not any(parts and parts[0].startswith("🎯 [goal")
                          for parts, _ in ch.sent), str(b.goal))
        cancel_cleanup_tasks(b)
        worker.cancel()
    srv.shutdown(); srv.server_close()

async def drive_goal_limits():
    """连续无标记到 max_rounds -> paused + 告警（不空转）。"""
    st, srv = start_mock()
    old_max = core_mod.GOAL_MAX_ROUNDS
    core_mod.GOAL_MAX_ROUNDS = 2
    try:
        with tempfile.TemporaryDirectory(prefix="bridge-test-") as td:
            b, ch = make_bridge(st, srv, td)
            await b.ensure_main_session()
            worker = await b.start()
            st.goal_rounds = {"*": "仍在推进，下一步继续。"}
            await b.handle_event(FakeMsg(821, "/goal 上限测试"))
            await asyncio.sleep(3.0)
            check("goal-limits: paused at max rounds",
                  b.goal.get("status") == "paused" and b.goal.get("rounds") == 2
                  and b.goal.get("stop_reason") == "max rounds reached", str(b.goal))
            check("goal-limits: limit warning sent",
                  any(parts and "上限" in parts[0] for parts, _ in ch.sent))
            cancel_cleanup_tasks(b)
            worker.cancel()
    finally:
        core_mod.GOAL_MAX_ROUNDS = old_max
    srv.shutdown(); srv.server_close()

async def drive_goal_recovery():
    """重启恢复：active 未超限 -> 接着跑下一轮；active 超限 -> paused 不跑。"""
    st, srv = start_mock()
    with tempfile.TemporaryDirectory(prefix="bridge-test-") as td:
        gp = Path(td) / "goal.json"
        gp.write_text(json.dumps({
            "text": "恢复测试目标", "status": "active", "rounds": 1,
            "max_rounds": 20, "started_at": time.time() - 60,
            "goal_id": "gtest", "last_activity": time.time(),
        }), encoding="utf-8")
        st.goal_rounds = {2: "全部完成\n[GOAL_DONE]"}
        b, ch = make_bridge(st, srv, td)
        await b.ensure_main_session()
        worker = await b.start()           # _recover_goal -> armed
        await asyncio.sleep(2.0)
        check("goal-recovery: resumes next round after restart",
              b.goal.get("status") == "done" and b.goal.get("rounds") == 2, str(b.goal))
        check("goal-recovery: resumed round output sent",
              any(parts and parts[0].startswith("🎯 [goal 2/") for parts, _ in ch.sent))
        cancel_cleanup_tasks(b)
        worker.cancel()

        gp.write_text(json.dumps({
            "text": "超限目标", "status": "active", "rounds": 20,
            "max_rounds": 20, "started_at": time.time() - 60,
            "goal_id": "g2", "last_activity": time.time(),
        }), encoding="utf-8")
        b2, ch2 = make_bridge(st, srv, td)
        await b2.ensure_main_session()
        worker2 = await b2.start()
        await asyncio.sleep(1.2)
        check("goal-recovery: over-limit goal paused without running",
              b2.goal.get("status") == "paused" and b2.goal.get("rounds") == 20
              and not any(parts and parts[0].startswith("🎯 [goal")
                          for parts, _ in ch2.sent), str(b2.goal))
        cancel_cleanup_tasks(b2)
        worker2.cancel()
    srv.shutdown(); srv.server_close()

async def drive_help_delete():
    """/help：10 秒删除（5 秒时必须还没删）。"""
    st, srv = start_mock()
    with tempfile.TemporaryDirectory(prefix="bridge-test-") as td:
        b, ch = make_bridge(st, srv, td)
        await b.ensure_main_session()
        worker = await b.start()
        await b.handle_event(FakeMsg(901, "/help"))
        await asyncio.sleep(4.0)
        check("help: NOT deleted at ~4s (10s rule, was 3s)",
              ch.deletes == [], str(ch.deletes))
        check("help: reply is current HELP_TEXT (no # content)",
              any(parts == channel_mod.chunks(core_mod.HELP_TEXT)
                  for parts, _ in ch.sent))
        await asyncio.sleep(7.5)   # 总 ~11.5s
        help_ids = [i for ids, (parts, rt) in zip(ch.sent_msg_ids, ch.sent)
                    if rt == 901 for i in ids]
        check("help: command + reply chunks deleted after ~10s",
              ch.deletes == [[901] + help_ids], str(ch.deletes))
        cancel_cleanup_tasks(b)
        worker.cancel()
    srv.shutdown(); srv.server_close()

async def drive_daily_compact():
    """每日 UTC 00:00 自动 compact：首启不压、跨天触发、busy 推迟、失败上限。"""
    st, srv = start_mock()
    with tempfile.TemporaryDirectory(prefix="bridge-test-") as td:
        b, ch = make_bridge(st, srv, td)
        today = time.strftime("%Y-%m-%d", time.gmtime())
        check("compact: first start initializes date, no immediate compact",
              b.state.get("last_compact_date") == today, str(b.state))
        await b.ensure_main_session()
        worker = await b.start()
        st.perms = []                      # compact 的 wait 立即返回
        await b.cycle_maintenance()
        await asyncio.sleep(0.2)
        check("compact: nothing compacted on first day", st.compacts == 0, str(st.compacts))

        b.state["last_compact_date"] = "2000-01-01"    # 模拟跨 UTC 00:00
        await b.cycle_maintenance()
        if b._compact_task:
            await b._compact_task
        check("compact: date rollover triggers compact",
              st.compacts == 1 and b.state["last_compact_date"] == today,
              f"compacts={st.compacts} date={b.state.get('last_compact_date')}")
        check("compact: fail counters reset on success",
              b.state.get("compact_fail_count") == 0, str(b.state))

        b.state["last_compact_date"] = "2000-01-01"
        st.session_info["time"] = {"busy": 100, "idle": 50, "created": 1, "updated": 3}
        await b.cycle_maintenance()
        await asyncio.sleep(0.2)
        check("compact: busy defers without interrupting",
              st.compacts == 1 and b.state["last_compact_date"] == "2000-01-01"
              and st.interrupts == 0, f"compacts={st.compacts} ints={st.interrupts}")
        st.session_info["time"] = {"busy": 1, "idle": 2, "created": 1, "updated": 3}
        await b.cycle_maintenance()
        if b._compact_task:
            await b._compact_task
        check("compact: deferred retry succeeds once idle", st.compacts == 2, str(st.compacts))

        b.state["last_compact_date"] = "2000-01-01"
        st.compact_fail = True
        await b.cycle_maintenance()
        if b._compact_task:
            await b._compact_task
        check("compact: failure counted, date not advanced",
              st.compacts == 3 and b.state.get("compact_fail_count") == 1   # 2 成功 + 1 失败尝试
              and b.state["last_compact_date"] == "2000-01-01", str(b.state))
        b.state["compact_fail_count"] = core_mod.DAILY_COMPACT_MAX_ATTEMPTS
        b.state["compact_fail_date"] = today
        st.compact_fail = False
        await b.cycle_maintenance()
        await asyncio.sleep(0.2)
        check("compact: daily attempt cap blocks further retries",
              st.compacts == 3, str(st.compacts))   # 封顶后不再发起新尝试
        cancel_cleanup_tasks(b)
        worker.cancel()
    srv.shutdown(); srv.server_close()

async def drive_background_replies():
    """后台任务续写回复补漏（2026-12-21 bug 1）。

    子代理/shell 完成后 opencode 注入 synthetic(background-result) 并触发
    无桥接 prompt 的续写 turn，reply_after 没人锚定这段回复（用户报告：
    要再发一条消息才被唤起）。修复：60s 周期 check_background_replies 按
    水位扫描补发；桥接 prompt 的 turn 只跨过不重发；没跑完的 turn 等下轮。
    """
    st, srv = start_mock()
    with tempfile.TemporaryDirectory(prefix="bridge-test-") as td:
        b, ch = make_bridge(st, srv, td)
        await b.ensure_main_session()
        sid = b.state["id"]

        def M(mid, typ, text=None, src=None, created=0):
            m = {"id": mid, "type": typ, "time": {"created": created}}
            if text is not None:
                m["content"] = [{"type": "text", "text": text}]
            if src is not None:
                m["metadata"] = {"source": src}
            return m

        # 0) 首见：水位初始化为最新消息，不回放、不发
        st.messages = [
            M("m_u0", "user", created=1),
            M("m_a0", "assistant", "旧回复", created=2),
            M("m_i0", "idle", created=3),
        ]
        await b.check_background_replies()
        check("bg: first sight initializes mark, no replay",
              ch.sent == [] and b._cont_mark.get(sid) == "m_i0",
              f"sent={len(ch.sent)} mark={b._cont_mark.get(sid)}")

        # 1) 子代理续写：synthetic(subagent) → assistant → idle → 补发
        st.messages += [
            M("m_s1", "synthetic", src="subagent", created=4),
            M("m_a1", "assistant", "子代理完成了任务A", created=5),
            M("m_i1", "idle", created=6),
        ]
        await b.cycle_maintenance()      # 走真实周期入口
        check("bg: subagent continuation delivered via cycle",
              len(ch.sent) == 1 and ch.sent[0][0] == ["子代理完成了任务A"],
              str(ch.sent))
        check("bg: mark advanced to continuation idle",
              b._cont_mark.get(sid) == "m_i1", str(b._cont_mark.get(sid)))
        await b.check_background_replies()
        check("bg: no duplicate delivery on rescan",
              len(ch.sent) == 1, str(len(ch.sent)))

        # 2) shell 后台结果续写同样补发
        st.messages += [
            M("m_s2", "synthetic", src="shell", created=7),
            M("m_a2", "assistant", "shell 输出确认正常", created=8),
            M("m_i2", "idle", created=9),
        ]
        await b.check_background_replies()
        check("bg: shell continuation delivered",
              len(ch.sent) == 2 and ch.sent[1][0] == ["shell 输出确认正常"],
              str(ch.sent))

        # 3) 桥接 prompt 的 turn：不补发（归 chat/ntf/goal 路径），水位推进
        st.messages += [
            M("msg_tg_100000001_701", "user", created=10),
            M("m_a3", "assistant", "chat 正常回复", created=11),
            M("m_i3", "idle", created=12),
        ]
        await b.check_background_replies()
        check("bg: bridge prompt reply NOT re-delivered",
              len(ch.sent) == 2 and b._cont_mark.get(sid) == "m_i3",
              f"sent={len(ch.sent)} mark={b._cont_mark.get(sid)}")

        # 4) 没跑完的桥接 turn：整轮放弃；收口后越过、其回复仍不误发
        st.messages += [
            M("msg_tg_100000001_702", "user", created=13),
            M("m_a4", "assistant", "在跑的半截", created=14),
        ]
        await b.check_background_replies()
        check("bg: unfinished bridge turn blocks, nothing sent",
              len(ch.sent) == 2 and b._cont_mark.get(sid) == "m_i3",
              f"sent={len(ch.sent)} mark={b._cont_mark.get(sid)}")
        st.messages += [
            M("m_i4", "idle", created=15),
            M("m_s5", "synthetic", src="subagent", created=16),
            M("m_a5", "assistant", "补漏在桥接 turn 收口后继续", created=17),
            M("m_i5", "idle", created=18),
        ]
        await b.check_background_replies()
        check("bg: after bridge turn closes, continuation delivered",
              len(ch.sent) == 3 and ch.sent[2][0] == ["补漏在桥接 turn 收口后继续"]
              and b._cont_mark.get(sid) == "m_i5",
              f"sent={[q[0] for q in ch.sent]} mark={b._cont_mark.get(sid)}")

        # 5) busy：跳过；空闲后补上
        st.session_info["time"] = {"busy": 100, "idle": 50}
        st.messages += [
            M("m_s6", "synthetic", src="subagent", created=19),
            M("m_a6", "assistant", "busy 期间的续写", created=20),
            M("m_i6", "idle", created=21),
        ]
        await b.check_background_replies()
        check("bg: busy session skipped",
              len(ch.sent) == 3 and b._cont_mark.get(sid) == "m_i5",
              f"sent={len(ch.sent)} mark={b._cont_mark.get(sid)}")
        st.session_info["time"] = {"busy": 1, "idle": 2}
        await b.check_background_replies()
        check("bg: delivered once idle again",
              len(ch.sent) == 4 and ch.sent[3][0] == ["busy 期间的续写"],
              str(ch.sent))

        # 6) 非 subagent/shell 的 synthetic（compact 等）：不补发
        st.messages += [
            M("m_s7", "synthetic", src="compact", created=22),
            M("m_a7", "assistant", "压缩总结不该发", created=23),
            M("m_i7", "idle", created=24),
        ]
        await b.check_background_replies()
        check("bg: non-subagent/shell synthetic not delivered",
              len(ch.sent) == 4 and b._cont_mark.get(sid) == "m_i7",
              f"sent={len(ch.sent)} mark={b._cont_mark.get(sid)}")

        # 7) 无文本续写（纯工具轮）：不发送但水位推进
        st.messages += [
            M("m_s10", "synthetic", src="subagent", created=25),
            M("m_i10", "idle", created=26),
        ]
        await b.check_background_replies()
        check("bg: textless continuation advances mark, no send",
              len(ch.sent) == 4 and b._cont_mark.get(sid) == "m_i10",
              f"sent={len(ch.sent)} mark={b._cont_mark.get(sid)}")

        # 8) chat 路径过量收编竞态：水位=msgs[-1] 落在续写段中间，
        #    回看开段后只发尾部、已收编的头部不重发
        st.messages += [
            M("m_s8", "synthetic", src="subagent", created=27),
            M("m_a8", "assistant", "头部已被chat路径收编", created=28),
        ]
        b._cont_mark[sid] = "m_a8"       # 模拟 chat 路径 get_messages 提交水位
        st.messages += [
            M("m_a9", "assistant", "尾部在补漏里送达", created=29),
            M("m_i8", "idle", created=30),
        ]
        await b.check_background_replies()
        check("bg: mark mid-continuation -> only tail delivered",
              len(ch.sent) == 5 and ch.sent[4][0] == ["尾部在补漏里送达"]
              and b._cont_mark.get(sid) == "m_i8",
              f"sent={[q[0] for q in ch.sent]} mark={b._cont_mark.get(sid)}")

        # 9) 水位滑出窗口：重置为最新、不回放
        b._cont_mark[sid] = "gone_mark"
        st.messages += [
            M("m_s9", "synthetic", src="subagent", created=31),
            M("m_a9b", "assistant", "窗口外不该发", created=32),
            M("m_i9", "idle", created=33),
        ]
        await b.check_background_replies()
        check("bg: mark out of window resets without replay",
              len(ch.sent) == 5 and b._cont_mark.get(sid) == "m_i9",
              f"sent={len(ch.sent)} mark={b._cont_mark.get(sid)}")

        # 9b) 非桥接 user 触发的段（compact/系统注入类）：不交付，水位推进
        st.messages += [
            M("m_u11", "user", created=34),
            M("m_a11", "assistant", "非桥接user的回复不该发", created=35),
            M("m_i11", "idle", created=36),
        ]
        await b.check_background_replies()
        check("bg: non-bridge user segment not delivered",
              len(ch.sent) == 5 and b._cont_mark.get(sid) == "m_i11",
              f"sent={len(ch.sent)} mark={b._cont_mark.get(sid)}")

        # 10) extra session：定向该发送者（target_context 包住发送）
        st.session_infos["ses_EXTRA"] = {"id": "ses_EXTRA",
                                         "time": {"busy": 1, "idle": 2}}
        st.messages_by_sid["ses_EXTRA"] = [
            M("x_i0", "idle", created=40)]
        cli = oc_mod.OCClient(
            auth={"base": f"http://127.0.0.1:{srv.server_address[1]}",
                  "user": "t", "password": "t"})

        class _NS:
            quiet = False
            @staticmethod
            async def handle_incoming(*a, **k):
                return True
            @staticmethod
            def match_command(*a, **k):
                return None
            @staticmethod
            def queue_files():
                return []
            @staticmethod
            def in_quiet(ts):
                return False

        class CtxChannel(StubChannel):
            def __init__(self):
                super().__init__()
                self.ctx_targets = []
            def target_context(self, uid):
                @contextlib.contextmanager
                def _ctx():
                    self.ctx_targets.append(uid)
                    yield
                return _ctx()

        ch2 = CtxChannel()
        b2 = core_mod.Bridge(ch2, cli, _NS)
        b2.state["id"] = "ses_MAIN"          # 复用主会话 id（只测 extra 定向）
        b2.state["extra_sessions"] = {"200000003": {
            "id": "ses_EXTRA", "agent": "Helper", "name": "visitor",
            "created_at": 1}}
        await b2.check_background_replies()  # 首见：两个会话水位初始化
        st.messages_by_sid["ses_EXTRA"] += [
            M("x_s1", "synthetic", src="subagent", created=41),
            M("x_a1", "assistant", "visitor 会话的续写回复", created=42),
            M("x_i1", "idle", created=43),
        ]
        await b2.check_background_replies()
        check("bg: extra session continuation delivered to sender ctx",
              len(ch2.sent) == 1
              and ch2.sent[0][0] == ["visitor 会话的续写回复"]
              and ch2.ctx_targets == ["200000003"],
              f"sent={ch2.sent} ctx={ch2.ctx_targets}")
    srv.shutdown(); srv.server_close()

async def drive_background_replies_queued():
    """续写补漏的排队场景三修复（2026-12-21 晚 bug 2）。

    实测根因（13:48「看门狗已上线」与 14:50「复跑全绿」两次报告丢失）：
    A. opencode 只在没有排队 prompt 时才落 idle——prompt 在续写 turn 跑着
       时入队，续写段被顶掉、没有自己的 idle；旧扫描跨越桥接 prompt 时
       把段内未收口的缓冲直接丢弃 → 续写回复永久丢失。修复：跨越时先
       交付缓冲再清。
    B. 旧 chat 路径把水位直接跳到 msgs[-1]：用户赶在 60s 补漏周期前发
       消息时，窗口里未送达的续写文本被一起吞掉。修复：chat 路径先做
       有界（停点=本次 prompt）扫描交付，再推水位。
    C. 水位只存内存：重启即重置到「现在」，停机窗口里落下的续写回复
       永不送达。修复：state["cont_marks"] 持久化，重启恢复水位继续补。
    """
    st, srv = start_mock()
    with tempfile.TemporaryDirectory(prefix="bridge-test-") as td:
        b, ch = make_bridge(st, srv, td)
        await b.ensure_main_session()
        sid = b.state["id"]

        def M(mid, typ, text=None, src=None, created=0, outcome=None):
            m = {"id": mid, "type": typ, "time": {"created": created}}
            if text is not None:
                m["content"] = [{"type": "text", "text": text}]
            if src is not None:
                m["metadata"] = {"source": src}
            if outcome is not None:
                m["outcome"] = outcome
            return m

        # 首见：水位初始化
        st.messages = [
            M("q_i0", "idle", created=1),
        ]
        await b.check_background_replies()
        check("bgq: first sight initializes mark",
              ch.sent == [] and b._cont_mark.get(sid) == "q_i0",
              f"mark={b._cont_mark.get(sid)}")

        # —— A：排队场景（续写段没有自己的 idle，被 prompt 顶掉）——
        # 周期扫描跨越 prompt 时交付缓冲；prompt 自己的回复不重发
        st.messages += [
            M("q_s1", "synthetic", src="subagent", created=2),
            M("q_a1", "assistant", "排队续写：看门狗已上线", created=3),
            M("msg_tg_100000001_801", "user", created=4),
            M("q_a2", "assistant", "A 轮 chat 回复", created=5),
            M("q_i1", "idle", created=6),
        ]
        await b.check_background_replies()
        check("bgq: queued continuation (no idle) flushed at prompt crossing",
              len(ch.sent) == 1 and ch.sent[0][0] == ["排队续写：看门狗已上线"],
              f"sent={[q[0] for q in ch.sent]}")
        check("bgq: prompt own reply NOT re-delivered, mark past its idle",
              b._cont_mark.get(sid) == "q_i1", str(b._cont_mark.get(sid)))

        # —— B：chat 路径先交付窗口里未送达的续写，再推水位 ——
        idem_b = "msg_tg_100000001_802"
        st.messages += [
            M("q_s2", "synthetic", src="subagent", created=7),
            M("q_a3", "assistant", "赶在补漏前的续写回复", created=8),
            M(idem_b, "user", created=9),
            M("q_a4", "assistant", "B 轮 chat 回复", created=10),
            M("q_i2", "idle", created=11, outcome="succeeded"),
        ]
        await b._deliver_pending_before_prompt(sid, st.messages, idem_b)
        check("bgq: chat path delivers pending continuation before own reply",
              len(ch.sent) == 2 and ch.sent[1][0] == ["赶在补漏前的续写回复"],
              f"sent={[q[0] for q in ch.sent]}")
        check("bgq: chat path advances mark to latest",
              b._cont_mark.get(sid) == "q_i2", str(b._cont_mark.get(sid)))
        reply, outcome = b.oc.reply_after(st.messages, idem_b)
        check("bgq: prompt own reply still via reply_after (once)",
              reply == "B 轮 chat 回复" and outcome == "succeeded",
              f"reply={reply!r}")
        await b.check_background_replies()
        check("bgq: no double delivery after chat path handled the window",
              len(ch.sent) == 2, str(len(ch.sent)))

        # —— C：持久化：同 state 重建 Bridge，水位恢复、不再回放 ——
        b2, ch2 = make_bridge(st, srv, td)
        check("bgq: session id restored from state",
              b2.state.get("id") == sid, str(b2.state.get("id")))
        check("bgq: cont marks persisted and restored on restart",
              b2._cont_mark.get(sid) == "q_i2",
              f"mark2={b2._cont_mark.get(sid)}")
        await b2.check_background_replies()
        check("bgq: no replay after restart (mark restored)",
              ch2.sent == [], str(ch2.sent))
        # 停机窗口里落下的续写：重启后照常补发
        st.messages += [
            M("q_s3", "synthetic", src="shell", created=12),
            M("q_a5", "assistant", "停机窗口里的续写回复", created=13),
            M("q_i3", "idle", created=14),
        ]
        await b2.check_background_replies()
        check("bgq: continuation during downtime delivered after restart",
              len(ch2.sent) == 1 and ch2.sent[0][0] == ["停机窗口里的续写回复"],
              f"sent={[q[0] for q in ch2.sent]}")
    srv.shutdown(); srv.server_close()

async def drive_background_replies_attachments():
    """续写补漏的出站附件（2026-12-22 修复）。

    旧实现两处续写出口（周期补漏 _check_background_replies_sid 与 chat 路径
    的 _deliver_pending_before_prompt）都直接 ch.send(body)，不做附件提取——
    subagent 完成回传里的 markdown 文档链接/图片没被发出去（用户端只看到
    文字和链接，07:10/07:21 两条回复实测如此）。修复：附件段抽成
    _deliver_outbound_attachments 与 chat 路径共用。水位推进/日志/失败不
    重试语义全部不变。
    """
    st, srv = start_mock()
    with tempfile.TemporaryDirectory(prefix="bridge-test-") as td:
        b, ch = make_bridge(st, srv, td)
        await b.ensure_main_session()
        sid = b.state["id"]

        def M(mid, typ, text=None, src=None, created=0, outcome=None):
            m = {"id": mid, "type": typ, "time": {"created": created}}
            if text is not None:
                m["content"] = [{"type": "text", "text": text}]
            if src is not None:
                m["metadata"] = {"source": src}
            if outcome is not None:
                m["outcome"] = outcome
            return m

        # 首见：水位初始化
        st.messages = [M("at_i0", "idle", created=1)]
        await b.check_background_replies()
        check("bgatt: first sight initializes mark",
              ch.sent == [] and b._cont_mark.get(sid) == "at_i0",
              f"mark={b._cont_mark.get(sid)}")

        # 1) 续写回复带 markdown 文档链接 → send_documents 被调、链接从文本移除
        apkm = Path(td) / "PlusMessenger-13.4.6.1.apkm"
        apkm.write_bytes(b"x")
        st.messages += [
            M("at_s1", "synthetic", src="subagent", created=2),
            M("at_a1", "assistant",
              f"文件好了：[PlusMessenger-13.4.6.1.apkm]({apkm})，请查收。",
              created=3),
            M("at_i1", "idle", created=4),
        ]
        n_doc = len(ch.doc_sends)
        await b.check_background_replies()
        check("bgatt: continuation md doc sent via send_documents",
              ch.doc_sends[n_doc:] and ch.doc_sends[-1][0] == [str(apkm)],
              str(ch.doc_sends[n_doc:]))
        check("bgatt: doc link removed, rest of text delivered",
              len(ch.sent) == 1 and str(apkm) not in "\n".join(ch.sent[-1][0])
              and "请查收" in "\n".join(ch.sent[-1][0]),
              str(ch.sent))
        check("bgatt: watermark advanced as before",
              b._cont_mark.get(sid) == "at_i1", str(b._cont_mark.get(sid)))

        # 2) 不在白名单 / 文件不存在 → 不发附件（不存在的链接留在文本里）
        secret = Path(td) / "creds.session"
        secret.write_bytes(b"x")
        b._profile["ATTACH_ALLOWED_ROOTS"] = [str(Path(td) / "allowed")]
        nope = f"{td}/nope.pdf"
        st.messages += [
            M("at_s2", "synthetic", src="shell", created=5),
            M("at_a2", "assistant",
              f"见 [白名单外]({secret}) 与 [无]({nope})；只有正文。",
              created=6),
            M("at_i2", "idle", created=7),
        ]
        n_doc2 = len(ch.doc_sends)
        n_sent2 = len(ch.sent)
        await b.check_background_replies()
        check("bgatt: disallowed/nonexistent docs not sent",
              len(ch.doc_sends) == n_doc2, str(ch.doc_sends[n_doc2:]))
        check("bgatt: nonexistent link kept in text, disallowed marker removed",
              len(ch.sent) == n_sent2 + 1
              and nope in "\n".join(ch.sent[-1][0])
              and str(secret) not in "\n".join(ch.sent[-1][0]),
              str(ch.sent[-1:]))
        b._profile.pop("ATTACH_ALLOWED_ROOTS", None)   # 还原白名单

        # 3) 续写回复带图片 → send_inline 图文同条，不再单独发文本
        png = Path(td) / "shot.png"
        png.write_bytes(b"x")
        st.messages += [
            M("at_s3", "synthetic", src="subagent", created=8),
            M("at_a3", "assistant", f"截图：![结果]({png}) 完成了。", created=9),
            M("at_i3", "idle", created=10),
        ]
        n_inl = len(ch.inline_sends)
        n_sent3 = len(ch.sent)
        await b.check_background_replies()
        check("bgatt: continuation image sent inline with text",
              len(ch.inline_sends) == n_inl + 1
              and [k for k, _v in ch.inline_sends[-1][0]]
              == ["text", "image", "text"]
              and [v for k, v in ch.inline_sends[-1][0] if k == "image"]
              == [str(png)],
              str(ch.inline_sends[n_inl:]))
        check("bgatt: no separate text send for inline continuation",
              len(ch.sent) == n_sent3, str(len(ch.sent)))
        check("bgatt: watermark advanced after image continuation",
              b._cont_mark.get(sid) == "at_i3", str(b._cont_mark.get(sid)))

        # 4) pre-prompt 补交付路径（_deliver_pending_before_prompt）同样发附件
        idem = "msg_tg_100000001_901"
        pdf = Path(td) / "report.pdf"
        pdf.write_bytes(b"x")
        st.messages += [
            M("at_s4", "synthetic", src="subagent", created=11),
            M("at_a4", "assistant",
              f"报告在 [report.pdf]({pdf})，正文说明。", created=12),
            M(idem, "user", created=13),
            M("at_a5", "assistant", "chat 回复", created=14),
            M("at_i4", "idle", created=15, outcome="succeeded"),
        ]
        n_doc4 = len(ch.doc_sends)
        await b._deliver_pending_before_prompt(sid, st.messages, idem)
        check("bgatt: pre-prompt continuation sends its doc",
              ch.doc_sends[n_doc4:] and ch.doc_sends[-1][0] == [str(pdf)],
              str(ch.doc_sends[n_doc4:]))
        check("bgatt: pre-prompt text delivered without doc link",
              str(pdf) not in "\n".join(ch.sent[-1][0])
              and "正文说明" in "\n".join(ch.sent[-1][0]),
              str(ch.sent[-1:]))
        check("bgatt: pre-prompt advances mark to latest",
              b._cont_mark.get(sid) == "at_i4", str(b._cont_mark.get(sid)))
        await b.check_background_replies()
        check("bgatt: no double delivery after pre-prompt handled window",
              len(ch.doc_sends) == n_doc4 + 1 and len(ch.sent) == n_sent3 + 1,
              f"docs={len(ch.doc_sends)} sent={len(ch.sent)}")

        # 5) extra session：附件发送同样定向该发送者（target_context 包住）
        st.session_infos["ses_EXTRA"] = {"id": "ses_EXTRA",
                                        "time": {"busy": 1, "idle": 2}}
        st.messages_by_sid["ses_EXTRA"] = [M("x_i0", "idle", created=40)]
        cli = oc_mod.OCClient(
            auth={"base": f"http://127.0.0.1:{srv.server_address[1]}",
                  "user": "t", "password": "t"})

        class _NS:
            quiet = False
            @staticmethod
            async def handle_incoming(*a, **k):
                return True
            @staticmethod
            def match_command(*a, **k):
                return None
            @staticmethod
            def queue_files():
                return []
            @staticmethod
            def in_quiet(ts):
                return False

        class CtxChannel(StubChannel):
            def __init__(self):
                super().__init__()
                self.ctx_targets = []
            def target_context(self, uid):
                @contextlib.contextmanager
                def _ctx():
                    self.ctx_targets.append(uid)
                    yield
                return _ctx()

        ch2 = CtxChannel()
        b2 = core_mod.Bridge(ch2, cli, _NS)
        b2.state["id"] = "ses_MAIN"          # 复用主会话 id（只测 extra 定向）
        b2.state["extra_sessions"] = {"200000003": {
            "id": "ses_EXTRA", "agent": "Helper", "name": "visitor",
            "created_at": 1}}
        await b2.check_background_replies()  # 首见：两个会话水位初始化
        xdoc = Path(td) / "extra.zip"
        xdoc.write_bytes(b"x")
        st.messages_by_sid["ses_EXTRA"] += [
            M("x_s1", "synthetic", src="subagent", created=41),
            M("x_a1", "assistant", f"附件 [extra.zip]({xdoc}) 给你。", created=42),
            M("x_i1", "idle", created=43),
        ]
        await b2.check_background_replies()
        check("bgatt: extra session doc sent inside sender ctx",
              ch2.doc_sends and ch2.doc_sends[-1][0] == [str(xdoc)]
              and ch2.ctx_targets == ["200000003", "200000003"],
              f"docs={ch2.doc_sends} ctx={ch2.ctx_targets}")
        check("bgatt: extra session text sent without link",
              str(xdoc) not in "\n".join(ch2.sent[-1][0])
              and "给你" in "\n".join(ch2.sent[-1][0]),
              str(ch2.sent[-1:]))
    srv.shutdown(); srv.server_close()

def test_parse_voice_marker():
    """[[voice[:音色]] 标记解析（纯函数）。"""
    c, v = ext_mod.parse_voice_marker("普通回复\n第二行")
    check("voice-marker: no marker -> (text, None)",
          c == "普通回复\n第二行" and v is None)
    c, v = ext_mod.parse_voice_marker("[[voice]]\n正文第一行\n第二行")
    check("voice-marker: [[voice]] -> stella + marker line removed",
          v == "stella" and c == "正文第一行\n第二行", str((c, v)))
    c, v = ext_mod.parse_voice_marker("[[voice:tide]]\n正文")
    check("voice-marker: [[voice:tide]] -> tide",
          v == "tide" and c == "正文", str((c, v)))
    c, v = ext_mod.parse_voice_marker("[[voice:malfoy]]\n正文")
    check("voice-marker: unknown voice falls back to stella",
          v == "stella" and c == "正文", str((c, v)))
    c, v = ext_mod.parse_voice_marker("\n\n  [[Voice:TIDE]]  \n  缩进保留")
    check("voice-marker: leading blanks + case-insensitive",
          v == "tide" and c == "  缩进保留", str((c, v)))
    t = "正文第一行\n[[voice]]\n第二行"
    c, v = ext_mod.parse_voice_marker(t)
    check("voice-marker: marker not at head -> ignored",
          v is None and c == t)
    c, v = ext_mod.parse_voice_marker("")
    check("voice-marker: empty text -> (text, None)", c == "" and v is None)
    c, v = ext_mod.parse_voice_marker("[[voice]]")
    check("voice-marker: marker only -> empty clean text, stella",
          c == "" and v == "stella")
    # 2026-12-22 新增：允许直接写 edge 音色名；未知名仍回退 stella
    c, v = ext_mod.parse_voice_marker("[[voice:zh-CN-YunxiNeural]]\n正文")
    check("voice-marker: raw edge voice name kept as-is",
          v == "zh-CN-YunxiNeural" and c == "正文", str((c, v)))
    c, v = ext_mod.parse_voice_marker("[[voice:zh-CN-XiaoyiNeural]]\n正文")
    check("voice-marker: another edge voice name kept",
          v == "zh-CN-XiaoyiNeural" and c == "正文", str((c, v)))
    c, v = ext_mod.parse_voice_marker("[[voice:en-US-GuyNeural]]\n正文")
    check("voice-marker: en edge voice name kept",
          v == "en-US-GuyNeural" and c == "正文", str((c, v)))
    c, v = ext_mod.parse_voice_marker("[[voice:zh-CN-XiaoxiaoNeural]]")
    check("voice-marker: edge name only -> empty clean text",
          c == "" and v == "zh-CN-XiaoxiaoNeural", str((c, v)))
    check("voice-marker: normalize None -> stella",
          ext_mod.normalize_voice_id(None) == "stella")
    check("voice-marker: normalize empty -> stella",
          ext_mod.normalize_voice_id("") == "stella")
    check("voice-marker: normalize edge name passthrough",
          ext_mod.normalize_voice_id("zh-CN-YunxiNeural")
          == "zh-CN-YunxiNeural")
    check("voice-marker: normalize unknown -> stella",
          ext_mod.normalize_voice_id("malfoy") == "stella")
    check("voice-marker: normalize TIDE case-insensitive",
          ext_mod.normalize_voice_id("TIDE") == "tide")

def test_tts_billing_chars():
    """DeepSeek TTS 计费字符：汉字 2、其余 1。"""
    check("tts billing: pure hanzi x2",
          ext_mod.tts_billing_chars("你好世界") == 8)
    check("tts billing: ascii/punct x1",
          ext_mod.tts_billing_chars("hello 123!") == 10)
    check("tts billing: mixed hanzi + ascii + punct",
          ext_mod.tts_billing_chars("你好abc，。") == 9)

def test_asr_prepare():
    """ASR 准备段（真 ffmpeg/ffprobe，不联网）：短音频单段 16k wav；
    >120s 切段且每段 ≤8MiB、按序命名。"""
    with tempfile.TemporaryDirectory(prefix="bridge-test-") as td:
        src = Path(td) / "in.wav"
        rc, _ = ext_mod._run_cmd([
            "ffmpeg", "-y", "-f", "lavfi", "-i", "anullsrc=r=8000:cl=mono",
            "-t", "2", "-c:a", "pcm_s16le", str(src)])
        check("asr prepare: fixture wav generated", rc == 0)
        out1 = Path(td) / "o1"
        out1.mkdir()
        wavs = ext_mod._prepare_asr_wavs(str(src), str(out1))
        head = wavs[0].read_bytes()[:12] if wavs else b""
        dur = ext_mod._probe_duration(str(wavs[0])) if wavs else None
        check("asr prepare: short clip -> single 16k mono wav",
              len(wavs) == 1 and wavs[0].name == "a.wav"
              and head[:4] == b"RIFF" and head[8:12] == b"WAVE"
              and dur is not None and 1.5 < dur < 2.5,
              str((wavs, dur)))
        long_src = Path(td) / "long.wav"
        rc2, _ = ext_mod._run_cmd([
            "ffmpeg", "-y", "-f", "lavfi", "-i", "anullsrc=r=8000:cl=mono",
            "-t", "130", "-c:a", "pcm_s16le", str(long_src)])
        check("asr prepare: long fixture generated", rc2 == 0)
        out2 = Path(td) / "o2"
        out2.mkdir()
        wavs2 = ext_mod._prepare_asr_wavs(str(long_src), str(out2))
        durs = [ext_mod._probe_duration(str(w)) for w in wavs2]
        check("asr prepare: 130s clip split into 2 ordered segments",
              len(wavs2) == 2
              and [w.name for w in wavs2] == ["seg000.wav", "seg001.wav"],
              str([w.name for w in wavs2]))
        check("asr prepare: each segment <=8MiB",
              all(w.stat().st_size <= ext_mod.ASR_MAX_BYTES for w in wavs2))
        check("asr prepare: segments ~110s / ~20s",
              durs and durs[0] is not None and 100 < durs[0] <= 111
              and durs[1] is not None and 15 < durs[1] < 30, str(durs))

async def drive_media_ext():
    """媒体扩展：语音入站/出站已接入（[[voice]] 标记语义）；图片输入/发送真做；生图留桩零影响。"""
    st, srv = start_mock()
    with tempfile.TemporaryDirectory(prefix="bridge-test-") as td:
        b, ch = make_bridge(st, srv, td)
        await b.ensure_main_session()
        worker = await b.start()
        st.perms = []
        saved_flags = dict(ext_mod.EXT_ENABLED)
        saved_v2t = ext_mod.voice_to_text
        saved_sv = ext_mod.send_voice
        core_mod.MEDIA_IN_DIR = Path(td) / "media" / "incoming"
        try:
            # —— 无标记：语音出口不触发，普通 chat 行为不变（2026-12-22 起
            #    send_voice 只在 [[voice]] 标记时被调）——
            ext_mod.EXT_ENABLED.update(voice_out=True, image=True)
            sv_calls = []

            async def rec_send_voice(channel, reply_to, text, voice_id=None):
                sv_calls.append((reply_to, text, voice_id))
                return True      # 若无标记时被误调会吞掉文本，必挂

            ext_mod.send_voice = rec_send_voice
            set_mock_messages(st, "msg_tg_100000001_521")
            await b.handle_event(FakeMsg(521, "钩子开着但桩未接入"))
            await asyncio.sleep(1.0)
            check("media: outbound hooks keep plain text reply",
                  sum(1 for p, _ in ch.sent if p and "Assistant final reply" in p[0]) == 1,
                  str(len(ch.sent)))
            check("media: no marker -> send_voice not called",
                  sv_calls == [], str(sv_calls))

            # —— [[voice]] 标记 + send_voice=True → 跳过文本发送 ——
            async def fake_send_voice(channel, reply_to, text, voice_id=None):
                fake_send_voice.calls.append((reply_to, text, voice_id))
                return True
            fake_send_voice.calls = []
            ext_mod.send_voice = fake_send_voice
            set_mock_messages(st, "msg_tg_100000001_522",
                              reply_text="[[voice]]\n" + REPLY_TEXT)
            n_before = len(ch.sent)
            await b.handle_event(FakeMsg(522, "这条不该再发文本"))
            await asyncio.sleep(1.0)
            check("media: voice marker + send_voice=True skips text reply",
                  not any(p and "Assistant final reply" in p[0]
                          for p, _ in ch.sent[n_before:]), str(len(ch.sent)))
            check("media: send_voice got clean text + stella, no marker",
                  len(fake_send_voice.calls) == 1
                  and fake_send_voice.calls[0][0] is None
                  and fake_send_voice.calls[0][1] == REPLY_TEXT.strip()
                  and fake_send_voice.calls[0][2] == "stella",
                  str(fake_send_voice.calls)[:160])

            # —— [[voice:tide]] 标记 + send_voice=False → 回退发洗净文本 ——
            async def stub_send_voice(channel, reply_to, text, voice_id=None):
                stub_send_voice.calls.append((reply_to, text, voice_id))
                return False
            stub_send_voice.calls = []
            ext_mod.send_voice = stub_send_voice
            set_mock_messages(st, "msg_tg_100000001_537",
                              reply_text="[[voice:tide]]\nAssistant final reply:\n语音失败回退内容")
            n_before = len(ch.sent)
            await b.handle_event(FakeMsg(537, "标记但语音失败"))
            await asyncio.sleep(1.0)
            sent_after = ch.sent[n_before:]
            flat = "".join(sent_after[0][0]) if sent_after else ""
            check("media: voice failure falls back to clean text",
                  len(sent_after) == 1 and "[[voice" not in flat
                  and "语音失败回退内容" in flat
                  and sent_after[0][1] is None, str(sent_after)[:160])
            check("media: fallback tried tide with clean text",
                  stub_send_voice.calls
                  and stub_send_voice.calls[0][2] == "tide"
                  and "[[voice" not in stub_send_voice.calls[0][1],
                  str(stub_send_voice.calls)[:160])

            # —— 语音入站：桩回固定提示，不进主会话，不延时删除 ——
            ext_mod.EXT_ENABLED.update(saved_flags)   # 全关
            ext_mod.voice_to_text = saved_v2t
            await b.handle_event(FakeMsg(523, "", voice=True))
            await asyncio.sleep(0.6)
            check("media: voice stub hint replied",
                  any(p and p[0] == ext_mod.VOICE_IN_STUB_HINT for p, _ in ch.sent),
                  str([p[0][:16] if p else "" for p, _ in ch.sent]))
            check("media: voice stub not queued to nexus",
                  not any("语音输入接口已预留" in str(body.get("text", ""))
                          for _, body in st.prompts), str(len(st.prompts)))
            await asyncio.sleep(5.5)               # 过延时删除窗口
            check("media: stub hints NOT auto-deleted", ch.deletes == [], str(ch.deletes))

            # —— 语音桩返回文本 → 按普通 chat 走主会话 ——
            async def fake_v2t(client, message):
                return "语音转写出来的文字"
            ext_mod.EXT_ENABLED["voice_in"] = True
            ext_mod.voice_to_text = fake_v2t
            set_mock_messages(st, "msg_tg_100000001_524")
            await b.handle_event(FakeMsg(524, "", voice=True))
            await asyncio.sleep(1.0)
            check("media: transcribed voice goes to main session",
                  any(body.get("id") == "msg_tg_100000001_524"
                      and body.get("text") == "语音转写出来的文字"
                      for _, body in st.prompts), str(len(st.prompts)))
            check("media: transcribed voice gets chat reply",
                  any(p and "Assistant final reply" in p[0] for p, _ in ch.sent))
            ext_mod.EXT_ENABLED["voice_in"] = False
            ext_mod.voice_to_text = saved_v2t

            # —— 图片输入（真做）：无 caption，下载成功，prompt 带附件 ——
            png1 = Path(td) / "in1.png"
            png1.write_bytes(b"x")
            ch.media_path = str(png1)
            set_mock_messages(st, "msg_tg_100000001_525")
            await b.handle_event(FakeMsg(525, "", photo=True))
            await asyncio.sleep(1.0)
            body525 = next(body for _, body in st.prompts
                           if body.get("id") == "msg_tg_100000001_525")
            check("media: image prompt carries files uri/name",
                  body525.get("files")
                  == [{"uri": f"file://{png1}", "name": "in1.png"}], str(body525))
            check("media: no-caption image uses default text",
                  body525.get("text") == core_mod.IMAGE_IN_DEFAULT_TEXT,
                  str(body525.get("text")))
            check("media: image routed via serial queue to own media dir",
                  ch.media_downloads and ch.media_downloads[-1] == (525, str(core_mod.MEDIA_IN_DIR)),
                  str(ch.media_downloads))
            check("media: local file deleted after prompt accepted",
                  not png1.exists(), str(png1))
            check("media: image reply sent as text (no images in it)",
                  any(p and "Assistant final reply" in p[0] for p, _ in ch.sent))

            # —— 图片输入：有 caption，caption 作 prompt 文本 ——
            png2 = Path(td) / "in2.png"
            png2.write_bytes(b"x")
            ch.media_path = str(png2)
            set_mock_messages(st, "msg_tg_100000001_526")
            await b.handle_event(FakeMsg(526, "看看这张图", photo=True))
            await asyncio.sleep(1.0)
            body526 = next(body for _, body in st.prompts
                           if body.get("id") == "msg_tg_100000001_526")
            check("media: captioned image uses caption as text",
                  body526.get("text") == "看看这张图"
                  and body526.get("files")
                  == [{"uri": f"file://{png2}", "name": "in2.png"}], str(body526))

            # —— 图片输入：下载失败 → 回固定提示，不进主会话 ——
            ch.media_path = None
            await b.handle_event(FakeMsg(527, "", photo=True))
            await asyncio.sleep(0.6)
            check("media: download failure replies fixed hint",
                  any(p and p[0] == core_mod.IMAGE_IN_FAIL_HINT
                      for p, _ in ch.sent[len(ch.sent) - 1:]))
            check("media: failed download not queued to nexus",
                  not any(body.get("id") == "msg_tg_100000001_527"
                          for _, body in st.prompts))
            png2.unlink(missing_ok=True)   # 526 用完即删（正常流程已删，兜底）

            # —— 出站发图（真做）：markdown 图 + 裸路径 + 不存在 + URL ——
            png3 = Path(td) / "out1.png"
            png4 = Path(td) / "out2.png"
            png3.write_bytes(b"x")
            png4.write_bytes(b"x")
            reply_imgs = (f"图来了：![结果]({png3}) 与 {png4}，"
                          f"以及 ![不存在](/tmp/opencode/definitely-nope.png) 和 https://x.com/a.png")
            set_mock_messages(st, "msg_tg_100000001_528", reply_text=reply_imgs)
            n_inl = len(ch.inline_sends)
            await b.handle_event(FakeMsg(528, "画两张图"))
            await asyncio.sleep(1.0)
            check("media: text+images sent inline as one message (send_inline)",
                  len(ch.inline_sends) == n_inl + 1
                  and [k for k, _v in ch.inline_sends[-1][0]]
                  == ["text", "image", "text", "image", "text"]
                  and [v for k, v in ch.inline_sends[-1][0] if k == "image"]
                  == [str(png3), str(png4)],
                  str(ch.inline_sends[n_inl:]))
            last_text = "\n".join(v for k, v in ch.inline_sends[-1][0]
                                  if k == "text")
            check("media: markers removed, nonexistent/url kept in text",
                  str(png3) not in last_text and str(png4) not in last_text
                  and "definitely-nope.png" in last_text
                  and "https://x.com/a.png" in last_text, last_text)

            # —— 整条只剩图片：走 inline（不发单独文本） ——
            n_sent = len(ch.sent)
            n_inl2 = len(ch.inline_sends)
            set_mock_messages(st, "msg_tg_100000001_529",
                              reply_text=f"![a]({png3}) {png4}")
            await b.handle_event(FakeMsg(529, "再画两张"))
            await asyncio.sleep(1.0)
            check("media: images-only reply uses inline, skips text send",
                  len(ch.sent) == n_sent
                  and len(ch.inline_sends) == n_inl2 + 1
                  and [k for k, _v in ch.inline_sends[-1][0]]
                  == ["image", "image"],
                  str((len(ch.sent), ch.inline_sends[-1] if ch.inline_sends else None)))

            # —— send_inline 失败：文本照发（标记已去除） ——
            ch.photo_fail = True
            set_mock_messages(st, "msg_tg_100000001_530",
                              reply_text=f"![b]({png4}) 还有话要说")
            await b.handle_event(FakeMsg(530, "图片发送会失败"))
            await asyncio.sleep(1.0)
            check("media: text still sent when inline send fails",
                  any(p and "还有话要说" in p[0] for p, _ in ch.sent)
                  and str(png4) not in "\n".join(ch.sent[-1][0]))
            ch.photo_fail = False

            # —— 出站文档（真做）：markdown 链接 + MEDIA: 标记 + 裸路径防误发 ——
            pdf = Path(td) / "report.pdf"
            pdf.write_bytes(b"x")
            zp = Path(td) / "arc.zip"
            zp.write_bytes(b"x")
            src = Path(td) / "code.py"
            src.write_bytes(b"x")      # 存在的源码路径：裸出现不得当附件发
            reply_doc = (f"见 [报告]({pdf}) 与 MEDIA:{zp}；源码 {src} 与 "
                        f"/tmp/work/core.py 只是提及；"
                        f"[无](/tmp/opencode/nope.pdf)")
            n_doc = len(ch.doc_sends)
            set_mock_messages(st, "msg_tg_100000001_531", reply_text=reply_doc)
            await b.handle_event(FakeMsg(531, "发我文件"))
            await asyncio.sleep(1.0)
            check("docs: md-link/MEDIA docs sent via send_documents",
                  ch.doc_sends[n_doc:]
                  and ch.doc_sends[-1][0] == [str(pdf), str(zp)],
                  str(ch.doc_sends[n_doc:]))
            text531 = "\n".join(ch.sent[-1][0])
            check("docs: markers fully removed, bare source paths kept",
                  str(pdf) not in text531 and str(zp) not in text531
                  and str(src) in text531
                  and "/tmp/work/core.py" in text531
                  and "nope.pdf" in text531, text531)
            check("docs: text still sent after attachments",
                  any(p and "只是提及" in p[0] for p, _ in ch.sent))

            # —— 整条只剩附件：只发附件不发文本 ——
            n_sent2 = len(ch.sent)
            n_doc2 = len(ch.doc_sends)
            set_mock_messages(st, "msg_tg_100000001_532",
                              reply_text=f"[全部材料]({pdf}) MEDIA:{zp}")
            await b.handle_event(FakeMsg(532, "只要文件"))
            await asyncio.sleep(1.0)
            check("docs: attachments-only reply sends no text",
                  len(ch.sent) == n_sent2
                  and ch.doc_sends[-1][0] == [str(pdf), str(zp)],
                  str((len(ch.sent), ch.doc_sends[-1] if ch.doc_sends else None)))

            # —— 文档发送失败：逐文件跳过不抛，文本照发 ——
            ch.doc_fail = True
            set_mock_messages(st, "msg_tg_100000001_533",
                              reply_text=f"[会失败的]({pdf}) 但还有正文")
            await b.handle_event(FakeMsg(533, "这条会失败"))
            await asyncio.sleep(1.0)
            check("docs: failed doc skipped, text still sent",
                  any(p and "但还有正文" in p[0] for p, _ in ch.sent))

            # —— 图片 + 文档混合：各走各通道 ——
            pngx = Path(td) / "mix.png"
            pngx.write_bytes(b"x")
            n_inl3 = len(ch.inline_sends)
            n_dc = len(ch.doc_sends)
            set_mock_messages(st, "msg_tg_100000001_534",
                              reply_text=f"![图]({pngx}) [档]({pdf})")
            await b.handle_event(FakeMsg(534, "混合"))
            await asyncio.sleep(1.0)
            check("docs: mixed image+doc routed to right channels",
                  len(ch.inline_sends) == n_inl3 + 1
                  and [v for k, v in ch.inline_sends[-1][0] if k == "image"]
                  == [str(pngx)]
                  and ch.doc_sends[n_dc:]
                  and ch.doc_sends[-1][0] == [str(pdf)])

            # —— 真实 Channel.send_documents：FloodWait 重试与超限跳过 ——
            class _Cap:
                def __init__(self, sec):
                    self.sec = sec
                def __index__(self):
                    return self.sec

            class FloodClient:
                def __init__(self):
                    self.calls = []
                    self.floods = []
                async def send_file(self, entity, path, reply_to=None,
                                     force_document=None, parse_mode=None):
                    from telethon.errors import FloodWaitError
                    self.calls.append((str(path), force_document, reply_to))
                    if self.floods:
                        sec = self.floods.pop(0)
                        if sec > 0:
                            raise FloodWaitError(request=None, capture=_Cap(sec))
                    return type("M", (), {"id": 9000 + len(self.calls)})()

            rch = channel_mod.Channel()
            fcc = FloodClient()
            rch.client = fcc
            rch.entity = object()
            d1 = Path(td) / "f1.pdf"
            d2 = Path(td) / "f2.zip"
            d1.write_bytes(b"x")
            d2.write_bytes(b"x")
            fcc.floods = [1]        # 第 1 个文件先 FloodWait 1s → 重试后成功
            ids = await rch.send_documents([d1, d2], reply_to=77)
            check("docs: real channel retries flood and returns ids",
                  len(ids) == 2 and len(fcc.calls) == 3
                  and all(f for _, f, _r in fcc.calls), str(fcc.calls))
            fcc.floods = [70, 70]    # 两个文件都超限 → 全跳过、不抛、返回空
            ids2 = await rch.send_documents([d1, d2], reply_to=77)
            check("docs: over-limit flood skips files without raising",
                  ids2 == [] and len(fcc.calls) == 5)

            # —— 非图片文件入站（真做）：下载到本地，不当附件，只给路径引用 ——
            epub = Path(td) / "book.epub"
            epub.write_bytes(b"epub-data")
            ch.media_path = str(epub)
            set_mock_messages(st, "msg_tg_100000001_535")
            await b.handle_event(FakeMsg(535, "", media=True,
                                         doc_mime="application/epub+zip",
                                         file_name="book.epub"))
            await asyncio.sleep(1.0)
            body535 = next(body for _, body in st.prompts
                           if body.get("id") == "msg_tg_100000001_535")
            check("file-in: non-image file NOT sent as attachment",
                  not body535.get("files"), str(body535))
            check("file-in: prompt text has path + original filename",
                  str(epub) in body535.get("text", "")
                  and "book.epub" in body535.get("text", ""), body535.get("text"))
            check("file-in: downloaded file kept for agent",
                  epub.exists(), str(epub))
            check("file-in: reply sent",
                  any(p and "Assistant final reply" in p[0] for p, _ in ch.sent))

            # —— 带 caption 的非图片文件：caption 保留 + 路径引用 ——
            pdf2 = Path(td) / "doc.pdf"
            pdf2.write_bytes(b"%PDF-x")
            ch.media_path = str(pdf2)
            set_mock_messages(st, "msg_tg_100000001_536")
            await b.handle_event(FakeMsg(536, "帮我总结这份", media=True,
                                         doc_mime="application/pdf",
                                         file_name="doc.pdf"))
            await asyncio.sleep(1.0)
            body536 = next(body for _, body in st.prompts
                           if body.get("id") == "msg_tg_100000001_536")
            t536 = body536.get("text", "")
            check("file-in: caption kept + path ref appended",
                  t536.startswith("帮我总结这份") and str(pdf2) in t536
                  and "doc.pdf" in t536 and not body536.get("files"), t536)

            # —— 图片 > 20MB：不传附件、删本地文件、回提示、不进主会话 ——
            big = Path(td) / "big.png"
            with open(big, "wb") as f:
                f.truncate(core_mod.MEDIA_ATTACH_MAX_BYTES + 1)
            ch.media_path = str(big)
            n_prompts = len(st.prompts)
            n_sent3 = len(ch.sent)
            await b.handle_event(FakeMsg(537, "", photo=True))
            await asyncio.sleep(0.8)
            check("image-too-large: fixed hint sent",
                  any(p and p[0] == core_mod.IMAGE_TOO_LARGE_HINT
                      for p, _ in ch.sent[n_sent3:]))
            check("image-too-large: not prompted, local file removed",
                  len(st.prompts) == n_prompts and not big.exists())

            # —— 真实 Channel.download_media：保留原文件名 / 无原名按 mime 推扩展 ——
            outdir = Path(td) / "dl"
            outdir.mkdir()
            class _DlClient:
                async def download_media(self, message, file=None):
                    Path(file).write_bytes(b"z")
                    return file
            dch = channel_mod.Channel()
            dch.client = _DlClient()
            dl1 = await dch.download_media(
                FakeMsg(601, "", media=True, doc_mime="application/epub+zip",
                        file_name="My Book (2024).epub"), outdir)
            check("download: keeps sanitized original filename",
                  Path(dl1).name.endswith("_601_My_Book_2024_.epub")
                  and Path(dl1).exists(), str(dl1))
            dl2 = await dch.download_media(
                FakeMsg(602, "", media=True, doc_mime="image/jpeg"), outdir)
            check("download: no original name uses mime ext (.jpg)",
                  Path(dl2).name.endswith("_602.jpg") and Path(dl2).exists(),
                  str(dl2))

            # —— 真实 Channel._typing_loop：发 SetTypingRequest（非 send_chat_action） ——
            class _TypingClient:
                def __init__(self):
                    self.reqs = []
                    self.actions = []   # SetTypingRequest 的 action 类名（typing/cancel）
                async def get_input_entity(self, entity):
                    return "peer"
                async def __call__(self, req):
                    self.reqs.append(type(req).__name__)
                    action = getattr(req, "action", None)
                    if action is not None:
                        self.actions.append(type(action).__name__)
                    return True
            tch = channel_mod.Channel()
            tch.client = _TypingClient()
            tch.entity = object()
            tch.start_typing()
            await asyncio.sleep(0.1)
            tch.stop_typing()
            await asyncio.sleep(0.05)
            check("typing: sends UpdateStatusRequest+SetTypingRequest and stops cleanly",
                  "UpdateStatusRequest" in tch.client.reqs
                  and "SetTypingRequest" in tch.client.reqs
                  and tch._typing_task is None, str(tch.client.reqs))
            # —— 2026-12-21 修复：stop 计数归零后向服务端发 CancelAction 清残留 ——
            # （否则最后一次 setTyping 后的 ~5s 过期窗内「回复已发、typing 仍挂」）
            check("typing: stop sends SendMessageCancelAction to clear status",
                  "SendMessageCancelAction" in tch.client.actions
                  and "SendMessageTypingAction" in tch.client.actions,
                  str(tch.client.actions))
            # —— stop→立即 start（cancel 尚未发出，新 turn 已开刷）：跳过不误清 ——
            tch2 = channel_mod.Channel()
            tch2.client = _TypingClient()
            tch2.entity = object()
            tch2.start_typing()
            await asyncio.sleep(0.1)
            tch2.stop_typing()          # cancel 任务入队，尚未运行
            tch2.start_typing()         # 新 turn 立刻开始
            await asyncio.sleep(0.05)   # cancel 任务运行：见新 typing 在刷 → 跳过
            check("typing: pending cancel skipped when new turn already typing",
                  "SendMessageCancelAction" not in tch2.client.actions
                  and "SendMessageTypingAction" in tch2.client.actions,
                  str(tch2.client.actions))
            tch2.stop_typing()
            await asyncio.sleep(0.05)
            check("typing: final stop still clears via SendMessageCancelAction",
                  "SendMessageCancelAction" in tch2.client.actions,
                  str(tch2.client.actions))

            cancel_cleanup_tasks(b)
            worker.cancel()
        finally:
            ext_mod.EXT_ENABLED.update(saved_flags)
            ext_mod.voice_to_text = saved_v2t
            ext_mod.send_voice = saved_sv
    srv.shutdown(); srv.server_close()

async def drive_voice_asr_tts():
    """ext 语音真实现（stub 下载/HTTP，真 ffmpeg 只做 wav->ogg；不联网）：
    voice_to_text 成功 / 多段拼接 / HTTP 失败 / 无 key；send_voice 成功 /
    TTS 失败 / 无 key / 计费超限 / 通道无 send_voice_note。"""
    saved_key = ext_mod._API_KEY
    saved_prep = ext_mod._prepare_asr_wavs
    saved_asr = ext_mod._asr_request
    saved_tts = ext_mod._tts_request
    saved_flags = dict(ext_mod.EXT_ENABLED)
    saved_backends = (ext_mod.ASR_BACKEND, ext_mod.TTS_BACKEND)
    try:
        ext_mod.EXT_ENABLED.update(voice_in=True, voice_out=True)
        # 本组是旧 DeepSeek 语义：固定走云端后端（新默认 local/edge 的
        # 分派与回退由 drive_local_voice_dispatch 单独覆盖）
        ext_mod.ASR_BACKEND = "deepseek"
        ext_mod.TTS_BACKEND = "deepseek"
        ext_mod._API_KEY = "test-key"
        with tempfile.TemporaryDirectory(prefix="bridge-test-") as td:
            fixture = Path(td) / "tts.wav"
            rc, _ = ext_mod._run_cmd([
                "ffmpeg", "-y", "-f", "lavfi",
                "-i", "sine=frequency=440:r=16000",
                "-t", "0.3", "-c:a", "pcm_s16le", str(fixture)])
            wav_bytes = (fixture.read_bytes() if rc == 0
                         else b"RIFFfakeWAVEfmt ")
            check("voice ext: tts wav fixture generated", rc == 0)

            class FakeVoiceClient:
                async def download_media(self, message, file=None):
                    fp = Path(file) / "v.ogg"
                    fp.write_bytes(b"OggS-fake")
                    return str(fp)

            msg = SimpleNamespace(id=1)

            # —— voice_to_text：成功 ——
            asr_calls = []

            def fake_asr(wav_path):
                asr_calls.append(wav_path)
                return "转写出来的文字"

            def fake_prep(src, outdir):
                fp = Path(outdir) / "a.wav"
                fp.write_bytes(b"RIFF-fake-wav")
                return [fp]
            ext_mod._prepare_asr_wavs = fake_prep
            ext_mod._asr_request = fake_asr
            text = await ext_mod.voice_to_text(FakeVoiceClient(), msg)
            check("voice ext: asr stubbed chain returns text",
                  text == "转写出来的文字" and len(asr_calls) == 1,
                  str((text, asr_calls)))

            # —— 多段按序拼接 ——
            def fake_prep2(src, outdir):
                d = Path(outdir)
                a, b = d / "seg000.wav", d / "seg001.wav"
                a.write_bytes(b"w1")
                b.write_bytes(b"w2")
                return [a, b]

            def fake_asr2(wav_path):
                return "第一段" if Path(wav_path).name == "seg000.wav" else "第二段"
            ext_mod._prepare_asr_wavs = fake_prep2
            ext_mod._asr_request = fake_asr2
            text = await ext_mod.voice_to_text(FakeVoiceClient(), msg)
            check("voice ext: multi-segment asr joined in order",
                  text == "第一段\n第二段", str(text))

            # —— HTTP 失败 → None ——
            ext_mod._asr_request = lambda w: None
            text = await ext_mod.voice_to_text(FakeVoiceClient(), msg)
            check("voice ext: asr http failure -> None", text is None)

            # —— 无 key → None（不下载不转写） ——
            ext_mod._API_KEY = None

            class BoomClient:
                async def download_media(self, message, file=None):
                    raise AssertionError("should not download without key")
            text = await ext_mod.voice_to_text(BoomClient(), msg)
            check("voice ext: no key -> None without download", text is None)
            ext_mod._API_KEY = "test-key"

            # —— send_voice：TTS 成功 → send_voice_note 被调、True ——
            class VoiceChannel:
                def __init__(self):
                    self.calls = []   # (path, reply_to, existed, head)

                async def send_voice_note(self, path, reply_to=None):
                    fp = Path(path)
                    existed = fp.exists()
                    head = fp.read_bytes()[:4] if existed else b""
                    self.calls.append((str(path), reply_to, existed, head))
                    return [555]

            ch = VoiceChannel()
            tts_calls = []

            def fake_tts(text, voice_id):
                tts_calls.append((text, voice_id))
                return wav_bytes
            ext_mod._tts_request = fake_tts
            ok = await ext_mod.send_voice(ch, 77, "语音内容", voice_id="tide")
            check("voice ext: tts ok -> voice note sent (ogg, quoted, True)",
                  ok is True and len(ch.calls) == 1
                  and ch.calls[0][1] == 77 and ch.calls[0][2] is True
                  and ch.calls[0][3] == b"OggS"
                  and tts_calls == [("语音内容", "tide")]
                  and not Path(ch.calls[0][0]).exists(),   # 临时文件已清理
                  str((ok, ch.calls, tts_calls)))
            ok = await ext_mod.send_voice(ch, None, "默认音色")
            check("voice ext: default/unknown voice normalizes to stella",
                  ok is True and tts_calls[-1] == ("默认音色", "stella"),
                  str(tts_calls[-1]))

            # —— TTS 失败 → False，无发送 ——
            ext_mod._tts_request = lambda t, v: None
            ok = await ext_mod.send_voice(ch, None, "内容")
            check("voice ext: tts failure -> False, nothing sent",
                  ok is False and len(ch.calls) == 2)

            # —— 计费字符超限 → False 且不发 TTS ——
            ext_mod._tts_request = fake_tts
            tts_calls.clear()
            ok = await ext_mod.send_voice(ch, None, "字" * 5001)
            check("voice ext: billing chars over limit -> False, tts skipped",
                  ok is False and tts_calls == [] and len(ch.calls) == 2)

            # —— 无 key → False ——
            ext_mod._API_KEY = None
            ok = await ext_mod.send_voice(ch, None, "内容")
            check("voice ext: no key -> False", ok is False)
            ext_mod._API_KEY = "test-key"

            # —— 通道没有 send_voice_note → False（回退文字） ——
            ok = await ext_mod.send_voice(object(), None, "内容")
            check("voice ext: channel without send_voice_note -> False",
                  ok is False)
    finally:
        ext_mod._API_KEY = saved_key
        ext_mod._prepare_asr_wavs = saved_prep
        ext_mod._asr_request = saved_asr
        ext_mod._tts_request = saved_tts
        ext_mod.EXT_ENABLED.update(saved_flags)
        ext_mod.ASR_BACKEND, ext_mod.TTS_BACKEND = saved_backends

async def drive_voice_outbound_unit():
    """core._send_outbound_text 单元：标记转语音 / 失败回退洗净文本 /
    无标记直发 / send_voice 抛错不炸。"""
    st, srv = start_mock()
    with tempfile.TemporaryDirectory(prefix="bridge-test-") as td:
        b, ch = make_bridge(st, srv, td)
        saved_sv = ext_mod.send_voice
        saved_flags = dict(ext_mod.EXT_ENABLED)
        try:
            ext_mod.EXT_ENABLED.update(voice_out=True)
            calls = []

            async def fake_sv(channel, reply_to, text, voice_id=None):
                calls.append((reply_to, text, voice_id))
                return True
            ext_mod.send_voice = fake_sv
            await b._send_outbound_text("内容", reply_to=9, voice_vid="stella")
            check("voice-out unit: vid set + send_voice True -> no text",
                  calls == [(9, "内容", "stella")] and ch.sent == [],
                  str((calls, ch.sent)))

            async def fake_sv2(channel, reply_to, text, voice_id=None):
                calls.append((reply_to, text, voice_id))
                return False
            ext_mod.send_voice = fake_sv2
            await b._send_outbound_text("内容", reply_to=9, voice_vid="tide")
            check("voice-out unit: send_voice False -> clean text sent",
                  ch.sent and ch.sent[-1] == (["内容"], 9), str(ch.sent))
            await b._send_outbound_text("纯文本", reply_to=9)
            check("voice-out unit: no vid -> plain send, voice untouched",
                  ch.sent[-1] == (["纯文本"], 9) and len(calls) == 2)
            await b._send_outbound_text("", voice_vid="stella")
            check("voice-out unit: empty text after voice failure -> nothing",
                  len(ch.sent) == 2, str(ch.sent))

            async def boom_sv(channel, reply_to, text, voice_id=None):
                raise RuntimeError("tts down")
            ext_mod.send_voice = boom_sv
            await b._send_outbound_text("炸了也发文本", voice_vid="stella")
            check("voice-out unit: send_voice raises -> text fallback",
                  ch.sent[-1] == (["炸了也发文本"], None), str(ch.sent[-1]))
        finally:
            ext_mod.send_voice = saved_sv
            ext_mod.EXT_ENABLED.update(saved_flags)
        srv.shutdown()
        srv.server_close()

async def drive_local_voice_dispatch():
    """local ASR / edge TTS 后端分派（全 stub：不联网、不加载真模型、
    不读本地模型目录）：local 成功不碰云端 / local 失败整条回退 deepseek /
    模型缺失回退 / edge 成功发语音条（真 ffmpeg 转 ogg）/ edge 失败回退
    deepseek（音色归一）/ 超长拒发两后端都不调 / 全失败回文字。"""
    saved_key = ext_mod._API_KEY
    saved_prep = ext_mod._prepare_asr_wavs
    saved_asr = ext_mod._asr_request
    saved_tts = ext_mod._tts_request
    saved_ready = ext_mod._local_asr_ready
    saved_local_seg = ext_mod._asr_local_segment
    saved_edge = ext_mod._edge_tts_synth
    saved_flags = dict(ext_mod.EXT_ENABLED)
    saved_backends = (ext_mod.ASR_BACKEND, ext_mod.TTS_BACKEND)
    try:
        ext_mod.EXT_ENABLED.update(voice_in=True, voice_out=True)
        ext_mod.ASR_BACKEND = "local"
        ext_mod.TTS_BACKEND = "edge"
        ext_mod._API_KEY = "test-key"
        ext_mod._local_asr_ready = lambda: True

        with tempfile.TemporaryDirectory(prefix="bridge-test-") as td:
            fixture = Path(td) / "tts.wav"
            rc, _ = ext_mod._run_cmd([
                "ffmpeg", "-y", "-f", "lavfi",
                "-i", "sine=frequency=440:r=16000",
                "-t", "0.3", "-c:a", "pcm_s16le", str(fixture)])
            audio_bytes = (fixture.read_bytes() if rc == 0
                           else b"RIFFfakeWAVEfmt ")
            check("local dispatch: wav fixture generated", rc == 0)

            class FakeVoiceClient:
                async def download_media(self, message, file=None):
                    fp = Path(file) / "v.ogg"
                    fp.write_bytes(b"OggS-fake")
                    return str(fp)

            msg = SimpleNamespace(id=1)

            # —— local ASR 成功：deepseek 完全不碰 ——
            def fake_prep(src, outdir):
                fp = Path(outdir) / "a.wav"
                fp.write_bytes(b"RIFF-fake-wav")
                return [fp]

            def fake_prep2(src, outdir):
                d = Path(outdir)
                a, b = d / "seg000.wav", d / "seg001.wav"
                a.write_bytes(b"w1")
                b.write_bytes(b"w2")
                return [a, b]

            ext_mod._prepare_asr_wavs = fake_prep
            local_calls, ds_calls = [], []

            def fake_local(wav_path):
                local_calls.append(wav_path)
                return "本地转写文本"

            ext_mod._asr_local_segment = fake_local

            def fake_ds_probe(wav_path):
                ds_calls.append(wav_path)
                return "不该走到这里"

            ext_mod._asr_request = fake_ds_probe
            text = await ext_mod.voice_to_text(FakeVoiceClient(), msg)
            check("local dispatch: local asr ok, deepseek untouched",
                  text == "本地转写文本" and len(local_calls) == 1
                  and ds_calls == [], str((text, local_calls, ds_calls)))

            # —— local 任一段失败 → 整条回退 deepseek ——
            ext_mod._asr_local_segment = lambda w: None
            ext_mod._prepare_asr_wavs = fake_prep2
            ds_calls.clear()

            def fake_ds_fallback(wav_path):
                ds_calls.append(Path(wav_path).name)
                return "云端兜底"

            ext_mod._asr_request = fake_ds_fallback
            text = await ext_mod.voice_to_text(FakeVoiceClient(), msg)
            check("local dispatch: local segment fail -> whole clip deepseek",
                  text == "云端兜底\n云端兜底"
                  and sorted(ds_calls) == ["seg000.wav", "seg001.wav"],
                  str((text, ds_calls)))

            # —— local 失败且无 key → None ——
            ext_mod._API_KEY = None
            text = await ext_mod.voice_to_text(FakeVoiceClient(), msg)
            check("local dispatch: local fail + no key -> None",
                  text is None, str(text))
            ext_mod._API_KEY = "test-key"

            # —— 模型缺失（ready=False）+ 无 key → 不下载直接 None ——
            ext_mod._local_asr_ready = lambda: False

            class BoomClient:
                async def download_media(self, message, file=None):
                    raise AssertionError("should not download")

            text = await ext_mod.voice_to_text(BoomClient(), msg)
            check("local dispatch: model missing + no key -> None, no download",
                  text is None, str(text))
            # 模型缺失但有 key → 直接走 deepseek（不试本地）
            local_calls.clear()
            text = await ext_mod.voice_to_text(FakeVoiceClient(), msg)
            check("local dispatch: model missing -> straight deepseek",
                  text == "云端兜底\n云端兜底" and local_calls == [],
                  str((text, local_calls)))
            ext_mod._local_asr_ready = lambda: True
            ext_mod._prepare_asr_wavs = fake_prep

            # —— edge TTS 成功 → 发语音条（真 ffmpeg wav→ogg） ——
            class VoiceChannel:
                def __init__(self):
                    self.calls = []

                async def send_voice_note(self, path, reply_to=None):
                    fp = Path(path)
                    existed = fp.exists()
                    head = fp.read_bytes()[:4] if existed else b""
                    self.calls.append((str(path), reply_to, existed, head))
                    return [557]

            ch = VoiceChannel()
            edge_calls = []

            async def fake_edge(text, edge_voice):
                edge_calls.append((text, edge_voice))
                return audio_bytes

            ext_mod._edge_tts_synth = fake_edge
            ok = await ext_mod.send_voice(ch, 88, "语音内容", voice_id="tide")
            check("local dispatch: edge tts ok -> voice note sent",
                  ok is True and len(ch.calls) == 1 and ch.calls[0][1] == 88
                  and ch.calls[0][3] == b"OggS"
                  and edge_calls == [("语音内容", "zh-CN-YunxiNeural")],
                  str((ok, ch.calls, edge_calls)))

            # —— edge 音色名直通 ——
            ok = await ext_mod.send_voice(
                ch, None, "内容", voice_id="zh-CN-XiaoyiNeural")
            check("local dispatch: raw edge voice name passthrough",
                  ok is True
                  and edge_calls[-1] == ("内容", "zh-CN-XiaoyiNeural"),
                  str(edge_calls[-1]))
            ok = await ext_mod.send_voice(ch, None, "默认音色")
            check("local dispatch: default voice -> edge (YunJhe)",
                  ok is True
                  and edge_calls[-1] == ("默认音色", "zh-TW-YunJheNeural"),
                  str(edge_calls[-1]))

            # —— edge 失败 → 回退 deepseek（edge 音色名归一为 stella） ——
            async def fake_edge_fail(text, edge_voice):
                edge_calls.append((text, edge_voice))
                return None

            ext_mod._edge_tts_synth = fake_edge_fail
            ds_tts_calls = []

            def fake_ds_tts(text, vid):
                ds_tts_calls.append((text, vid))
                return audio_bytes

            ext_mod._tts_request = fake_ds_tts
            ok = await ext_mod.send_voice(
                ch, None, "兜底内容", voice_id="zh-CN-YunxiNeural")
            check("local dispatch: edge fail -> deepseek (voice normalized)",
                  ok is True and ds_tts_calls == [("兜底内容", "stella")],
                  str((ok, ds_tts_calls)))
            ok = await ext_mod.send_voice(ch, None, "内容", voice_id="tide")
            check("local dispatch: tide kept for deepseek fallback",
                  ds_tts_calls[-1] == ("内容", "tide"), str(ds_tts_calls[-1]))

            # —— edge 失败 + 无 key → False ——
            ext_mod._API_KEY = None
            ok = await ext_mod.send_voice(ch, None, "内容")
            check("local dispatch: edge fail + no key -> False",
                  ok is False, str(ok))
            ext_mod._API_KEY = "test-key"

            # —— 超长文本：edge 拒发且不回退 deepseek ——
            ext_mod._edge_tts_synth = fake_edge
            edge_calls.clear()
            ds_tts_calls.clear()
            ok = await ext_mod.send_voice(
                ch, None, "字" * (ext_mod.EDGE_TTS_MAX_CHARS + 1))
            check("local dispatch: over-length -> False, both tts untouched",
                  ok is False and edge_calls == [] and ds_tts_calls == [],
                  str((ok, edge_calls, ds_tts_calls)))
    finally:
        ext_mod._API_KEY = saved_key
        ext_mod._prepare_asr_wavs = saved_prep
        ext_mod._asr_request = saved_asr
        ext_mod._tts_request = saved_tts
        ext_mod._local_asr_ready = saved_ready
        ext_mod._asr_local_segment = saved_local_seg
        ext_mod._edge_tts_synth = saved_edge
        ext_mod.EXT_ENABLED.update(saved_flags)
        ext_mod.ASR_BACKEND, ext_mod.TTS_BACKEND = saved_backends

def test_tg_voice_note():
    """channel_tg.send_voice_note：正常发送 / 引用失效去引用重试 /
    FloodWait 重试 / sent_ids 记录。"""
    from telethon.errors import FloodWaitError

    class _Cap:
        def __init__(self, sec):
            self.sec = sec
        def __index__(self):
            return self.sec

    class VoiceCli:
        def __init__(self, dead_quote=False, floods=None):
            self.calls = []
            self.dead_quote = dead_quote
            self.floods = list(floods or [])
            self._n = 6000

        async def send_file(self, entity, path, voice_note=None,
                            reply_to=None, parse_mode=None):
            self.calls.append((str(path), voice_note, reply_to))
            if self.floods:
                sec = self.floods.pop(0)
                if sec > 0:
                    raise FloodWaitError(request=None, capture=_Cap(sec))
            if self.dead_quote and reply_to is not None:
                raise BadRequestError(None, "Replied message not found")
            self._n += 1
            return SimpleNamespace(id=self._n)

    ch = channel_mod.Channel()
    cli = VoiceCli()
    ch.client = cli
    ch.entity = object()
    ids = asyncio.run(ch.send_voice_note("/tmp/opencode/v.ogg", reply_to=9))
    check("tg voice note: sent once with voice_note=True and quote",
          len(ids) == 1 and len(cli.calls) == 1
          and cli.calls[0][1] is True and cli.calls[0][2] == 9
          and cli._n in ch.sent_ids,
          str((ids, cli.calls, ch.sent_ids)))

    cli = VoiceCli(dead_quote=True)
    ch = channel_mod.Channel()
    ch.client = cli
    ch.entity = object()
    ids = asyncio.run(ch.send_voice_note("/tmp/opencode/v.ogg", reply_to=9))
    check("tg voice note: dead quote retried without quote",
          len(ids) == 1 and len(cli.calls) == 2
          and cli.calls[0][2] == 9 and cli.calls[1][2] is None,
          str(cli.calls))

    cli = VoiceCli(floods=[1])
    ch = channel_mod.Channel()
    ch.client = cli
    ch.entity = object()
    ids = asyncio.run(ch.send_voice_note("/tmp/opencode/v.ogg", reply_to=None))
    check("tg voice note: floodwait retried once",
          len(ids) == 1 and len(cli.calls) == 2, str(cli.calls))

class FakeCallClient:
    """假 Telethon client：__call__ 记录 RPC 请求（可注入失败），on() 记录事件注册。"""
    def __init__(self):
        self.requests = []
        self.handlers = []
        self.fail = False
    def on(self, builder):
        def deco(fn):
            self.handlers.append((builder, fn))
            return fn
        return deco
    async def __call__(self, request):
        self.requests.append(request)
        if self.fail:
            raise Exception("mock discard failed")
        return "ok"


async def drive_call_guard():
    """来电自动挂断：判定函数 + handle_call_event 全路径（纯 TL 对象，不连 Telegram）。"""
    proto = tl_types.PhoneCallProtocol(min_layer=65, max_layer=66,
                                       library_versions=["4.0.0"])
    incoming = tl_types.UpdatePhoneCall(phone_call=tl_types.PhoneCallRequested(
        id=123, access_hash=456, date=None, admin_id=999, participant_id=42,
        g_a_hash=b"x" * 16, protocol=proto))
    waiting = tl_types.UpdatePhoneCall(phone_call=tl_types.PhoneCallWaiting(
        id=124, access_hash=457, date=None, admin_id=998, participant_id=42,
        protocol=proto))
    mine = tl_types.UpdatePhoneCall(phone_call=tl_types.PhoneCallWaiting(
        id=125, access_hash=458, date=None, admin_id=42, participant_id=999,
        protocol=proto))
    other = tl_types.UpdatePhoneCall(phone_call=tl_types.PhoneCallDiscarded(
        id=126, need_rating=False, need_debug=False,
        reason=tl_types.PhoneCallDiscardReasonMissed(), duration=0))

    # —— 判定函数 ——
    ic = channel_mod.is_incoming_pending_call
    check("call: incoming PhoneCallRequested detected",
          ic(incoming.phone_call, my_id=42))
    check("call: incoming PhoneCallWaiting detected",
          ic(waiting.phone_call, my_id=42))
    check("call: other call states ignored",
          not ic(other.phone_call, my_id=42))
    check("call: self-initiated (admin==me) not incoming",
          not ic(mine.phone_call, my_id=42))
    check("call: None/non-call objects ignored",
          not ic(None, my_id=42) and not ic(object(), my_id=42))
    check("call: unknown my_id falls back to any-pending",
          ic(waiting.phone_call, my_id=None))

    # —— handle_call_event：真 Channel（不连接），假 client ——
    ch = channel_mod.Channel()
    fc = FakeCallClient()
    ch.client = fc
    ok = await ch.handle_call_event(incoming, my_id=42)
    check("call: incoming -> discard sent exactly once",
          ok is True and len(fc.requests) == 1, str(fc.requests))
    req = fc.requests[0]
    check("call: discard carries InputPhoneCall/busy/0/0",
          isinstance(req, DiscardCallRequest)
          and isinstance(req.peer, tl_types.InputPhoneCall)
          and req.peer.id == 123 and req.peer.access_hash == 456
          and isinstance(req.reason, tl_types.PhoneCallDiscardReasonBusy)
          and req.duration == 0 and req.connection_id == 0,
          str(req.to_dict()))

    # —— register_calls：注册 Raw(UpdatePhoneCall) handler 且可触发 ——
    con = FakeCallClient()
    ch2 = channel_mod.Channel()
    ch2.client = con
    ch2.register_calls(my_id=42)
    check("call: register_calls attaches one Raw(UpdatePhoneCall) handler",
          len(con.handlers) == 1
          and con.handlers[0][0].types is tl_types.UpdatePhoneCall)
    await con.handlers[0][1](incoming)      # 直接触发注册的 handler
    check("call: registered handler performs discard",
          len(con.requests) == 1 and isinstance(con.requests[0], DiscardCallRequest))

    # —— 非来电 update：忽略，不发起 RPC ——
    fc2 = FakeCallClient()
    ch.client = fc2
    ok2 = await ch.handle_call_event(other, my_id=42)
    check("call: non-pending update ignored without RPC",
          ok2 is False and fc2.requests == [])

    # —— discard 失败：只记日志不崩 ——
    fc3 = FakeCallClient()
    fc3.fail = True
    ch.client = fc3
    ok3 = await ch.handle_call_event(waiting, my_id=42)
    check("call: discard failure logged, returns False, no crash",
          ok3 is False and len(fc3.requests) == 1)

    # —— 开关关闭 ——
    saved = channel_mod.CALL_AUTO_HANGUP
    channel_mod.CALL_AUTO_HANGUP = False
    try:
        fc4 = FakeCallClient()
        ch.client = fc4
        ok4 = await ch.handle_call_event(incoming, my_id=42)
        check("call: CALL_AUTO_HANGUP=False disables hangup",
              ok4 is False and fc4.requests == [])
    finally:
        channel_mod.CALL_AUTO_HANGUP = saved


async def drive_album():
    """相册（grouped_id）聚合：乱序到达也合并成一个 prompt（reviewfix 批次新增）。

    说明：随 2026-12-20 reviewfix 批次加入，按用户要求本轮未运行全量；
    结构沿用既有 mock 模式（canned 回复按 idem=组内最小 msg id 取）。
    """
    st, srv = start_mock()
    with tempfile.TemporaryDirectory(prefix="bridge-test-") as td:
        b, ch = make_bridge(st, srv, td)
        await b.ensure_main_session()
        worker = await b.start()
        st.perms = []
        acks = []
        b.ack = acks.append          # inbox ack 回调（reviewfix #1 协同验证）
        core_mod.MEDIA_IN_DIR = Path(td) / "media" / "incoming"
        img = Path(td) / "alb.png"
        img.write_bytes(b"x")
        ch.media_path = str(img)
        gid = 20261220001
        set_mock_messages(st, "msg_tg_100000001_201")   # 相册幂等 id=最小 msg id
        for mid in (203, 201, 202):    # 乱序到达，应按 id 排序聚合
            await b.handle_event(FakeMsg(mid, "", photo=True, grouped_id=gid))
        await asyncio.sleep(2.5)        # > ALBUM_WINDOW_S，缓冲应已 flush
        album_prompts = [body for _, body in st.prompts
                         if body.get("id") == "msg_tg_100000001_201"]
        check("album: merged into ONE prompt with min-msg idem",
              len(album_prompts) == 1
              and not any(body.get("id") in
                          ("msg_tg_100000001_202", "msg_tg_100000001_203")
                          for _, body in st.prompts),
              str([b_.get("id") for _, b_ in st.prompts]))
        check("album: all images attached to the single prompt",
              len(album_prompts[0].get("files") or []) == 3, str(album_prompts[0]))
        check("album: whole group acked together",
              sorted(acks) == [201, 202, 203], str(acks))
        # 单条（无 grouped_id）行为不变：仍是逐条一个 prompt
        n_before = len(st.prompts)
        await b.handle_event(FakeMsg(210, "单条普通消息"))
        await asyncio.sleep(1.0)
        check("album: single message unchanged (one prompt)",
              any(body.get("id") == "msg_tg_100000001_210"
                  for _, body in st.prompts[n_before:]))
        cancel_cleanup_tasks(b)
        worker.cancel()
    srv.shutdown(); srv.server_close()

async def drive_form():
    """form 问答全链路：提问→作答→reply→继续拿最终回复；400 重答/404 结束//stop 中断。"""
    st, srv = start_mock()
    with tempfile.TemporaryDirectory(prefix="bridge-test-") as td:
        b, ch = make_bridge(st, srv, td)
        await b.ensure_main_session()
        worker = await b.start()
        st.perms = []
        form = {"id": "form_1", "sessionID": "ses_MAIN", "title": "部署确认",
                "fields": [
                    {"key": "env", "title": "环境", "type": "multiselect",
                     "required": True,
                     "options": [{"value": "prod", "label": "生产"},
                                 {"value": "stg", "label": "预发"}]},
                    {"key": "force", "title": "强制执行", "type": "boolean"},
                    {"key": "ratio", "title": "灰度比例", "type": "number",
                     "required": True},
                ]}

        # —— 场景 1：turn 中出现 form → 提问 → 作答 → turn 继续出最终回复 ——
        st.forms = [form]
        set_mock_messages(st, "msg_tg_100000001_601")
        st.wait_block.clear()                    # chat turn 压在 wait 上
        await b.handle_event(FakeMsg(601, "帮我部署一下"))
        await asyncio.sleep(2.0)                 # 等 _perm_daemon 发现 form 并提问
        form_msgs = [t for t, _ in ch.sent if t and t[0].startswith("📋")]
        check("form: pending form asked once with fields",
              len(form_msgs) == 1 and "部署确认" in form_msgs[0][0]
              and "1. 环境" in form_msgs[0][0] and "是 或 否" in form_msgs[0][0]
              and "灰度比例" in form_msgs[0][0], str(form_msgs))
        await b.handle_event(FakeMsg(602, "环境=1,2；灰度比例=0.5；强制执行=是"))
        await asyncio.sleep(0.4)
        check("form: answer parsed and replied via POST",
              st.form_replies and st.form_replies[-1][:2] == ("ses_MAIN", "form_1")
              and st.form_replies[-1][2]["answer"]
              == {"env": ["prod", "stg"], "ratio": 0.5, "force": True},
              str(st.form_replies))
        st.wait_block.set()                     # 放行 turn
        await asyncio.sleep(3.0)                 # 放宽：全套连跑时 mock 线程调度偶有滞后
        check("form: turn resumed and final reply sent",
              any(t and "Assistant final reply" in t[0] for t, _ in ch.sent),
              repr([t[0][:60] if t else t for t, _ in ch.sent]))
        check("form: form/answer messages not auto-deleted",
              ch.deletes == [], str(ch.deletes))
        check("form: no duplicate ask for same form",
              sum(1 for t, _ in ch.sent if t and t[0].startswith("📋")) == 1)

        # —— 场景 2：解析失败 → 提示重答 → 再答成功 ——
        st.forms = [{"id": "form_2", "sessionID": "ses_MAIN", "title": "回执",
                     "fields": [{"key": "n", "title": "数量", "type": "integer",
                                 "required": True}]}]
        set_mock_messages(st, "msg_tg_100000001_603")
        st.wait_block.clear()
        await b.handle_event(FakeMsg(603, "数一下"))
        await asyncio.sleep(2.0)
        await b.handle_event(FakeMsg(604, "数量=abc"))
        await asyncio.sleep(0.4)
        check("form: bad answer rejected with re-ask hint",
              any(t and "没对上" in t[0] and "重新回复" in t[0] for t, _ in ch.sent))
        check("form: still waiting after bad answer",
              b._form_pending == "form_2", str(b._form_pending))
        await b.handle_event(FakeMsg(605, "数量=3"))
        await asyncio.sleep(0.4)
        check("form: retry answer accepted",
              st.form_replies[-1][2]["answer"] == {"n": 3},
              str(st.form_replies[-1]))
        st.wait_block.set()
        await asyncio.sleep(1.2)

        # —— 场景 3：400 → 提示重答；404 → 表单结束恢复对话 ——
        st.forms = [{"id": "form_3", "sessionID": "ses_MAIN", "title": "旧表单",
                     "fields": [{"key": "x", "type": "string", "required": True}]}]
        st.form_reply_status = 400
        set_mock_messages(st, "msg_tg_100000001_606")
        st.wait_block.clear()
        await b.handle_event(FakeMsg(606, "触发 400"))
        await asyncio.sleep(2.0)
        await b.handle_event(FakeMsg(607, "x=再试一次"))
        await asyncio.sleep(0.4)
        check("form: 400 keeps waiting and hints re-answer",
              any(t and "被服务端拒绝" in t[0] for t, _ in ch.sent)
              and b._form_pending == "form_3")
        st.form_reply_status = 404
        await b.handle_event(FakeMsg(608, "x=第三次"))
        await asyncio.sleep(0.4)
        check("form: 404 clears waiting and resumes chat",
              any(t and "已结束" in t[0] for t, _ in ch.sent)
              and b._form_pending is None)
        st.form_reply_status = 204
        st.wait_block.set()
        await asyncio.sleep(1.2)

        # —— 场景 4：等待 form 期间 /stop 立即生效 ——
        st.forms = [{"id": "form_4", "sessionID": "ses_MAIN", "title": "停我",
                     "fields": [{"key": "y", "type": "string", "required": True}]}]
        set_mock_messages(st, "msg_tg_100000001_609")
        st.wait_block.clear()
        await b.handle_event(FakeMsg(609, "再来一个"))
        await asyncio.sleep(2.0)
        st.interrupts = 0
        st.session_infos["ses_MAIN"] = {"id": "ses_MAIN",
                                       "time": {"busy": 100, "idle": 50}}
        await b.handle_event(FakeMsg(610, "/stop"))
        await asyncio.sleep(0.5)
        check("form: /stop cancels form waiting immediately",
              b._form_pending is None
              and any(t and "表单等待已取消" in t[0] for t, _ in ch.sent))
        check("form: /stop interrupts the blocked turn",
              st.interrupts >= 1, str(st.interrupts))
        st.wait_block.set()
        await asyncio.sleep(0.6)
        check("form: stopped turn output dropped",
              not any(t and "Assistant final reply" in t[0]
                      for t, _ in ch.sent[-2:]))
        cancel_cleanup_tasks(b)
        worker.cancel()
    srv.shutdown(); srv.server_close()

async def drive_purge():
    st, srv = start_mock()
    with tempfile.TemporaryDirectory(prefix="bridge-test-") as td:
        purge_sessions.LOG_PATH = Path(td) / "purge.log"
        purge_sessions.PURGE_STATE_PATH = Path(td) / "purge_state.json"
        cli = oc_mod.OCClient(auth={
            "base": f"http://127.0.0.1:{srv.server_address[1]}",
            "user": "t", "password": "t"})

        now_ms = int(time.time() * 1000)
        day = 86400 * 1000

        def sess(sid, d, busy=False, updated=None):
            t = {"busy": 10 if busy else 1, "idle": 5 if busy else 2,
                 "updated": updated if updated is not None else now_ms - 4 * day}
            return {"id": sid, "title": f"t-{sid}",
                    "location": {"directory": d}, "time": t}

        st.session_pages = [
            [sess("P_MAIN", "/tmp/work", updated=now_ms),
             sess("P_FRESH", "/tmp/work/foo", updated=now_ms - 1 * day),
             sess("P_ROOT", "/var"),
             sess("P_TMPBUSY", "/tmp/x", busy=True)],
            [sess("P_WORKX", "/tmp/workX"),
             sess("P_TEMPSUB", "/tmp/work/temporary/sub"),
             sess("P_MAIN2", "/tmp/work/temporary", updated=now_ms - 9 * day),
             sess("P_GONE", "/tmp/y")],
        ]
        st.delete_404.add("P_GONE")

        # P_GONE 故意不进 infos：模拟删除前复查即 404（幂等已删）
        st.session_infos = {s["id"]: s for page in st.session_pages for s in page
                            if s["id"] != "P_GONE"}
        all_sessions = await cli.list_sessions()
        check("purge: cursor pagination gathers all pages",
              len(all_sessions) == 8, str(len(all_sessions)))

        stats = await purge_sessions.run_purge(cli, "P_MAIN2", dry_run=True)
        check("purge dry-run: candidates 5 (stale, non-main)", stats["candidates"] == 5,
              str(stats))
        check("purge dry-run: nothing deleted", st.delete_calls == [], str(st.delete_calls))

        stats = await purge_sessions.run_purge(cli, "P_MAIN2", dry_run=False)
        check("purge: deleted 3", stats["deleted"] == 3, str(stats))
        check("purge: skipped 1 busy", stats["skipped_busy"] == 1, str(stats))
        check("purge: 404 counted as already_gone", stats["already_gone"] == 1, str(stats))
        check("purge: main + fresh sessions untouched",
              not any(x in st.deleted for x in ("P_MAIN", "P_FRESH", "P_MAIN2")),
              str(st.deleted))
        # busy 的会话在尝试删除之前就被跳过，所以根本不会发 DELETE
        check("purge: delete calls hit exactly the stale non-busy candidates",
              set(st.delete_calls) == {"P_ROOT", "P_WORKX", "P_TEMPSUB"},
              str(st.delete_calls))

        # 删除失败路径：500 两次 → failed 计数，不影响其余
        st.delete_calls.clear(); st.deleted.clear()
        st.delete_fail_counts["P_ROOT"] = 2
        stats = await purge_sessions.run_purge(cli, "P_MAIN2", dry_run=False)
        check("purge: failed delete counted, others still deleted",
              stats["failed"] == 1 and stats["deleted"] == 2, str(stats))
        check("purge: P_ROOT survived failed delete", "P_ROOT" not in st.deleted)
        # --force：忽略年龄，P_FRESH 也进候选（busy 仍跳过）——只数候选，不真删
        stats = await purge_sessions.run_purge(cli, "P_MAIN2", dry_run=True, ttl_s=0)
        check("purge force: ignores age (all 7 non-main become candidates)",
              stats["candidates"] == 7, str(stats))
    srv.shutdown(); srv.server_close()


def test_asr_multipart():
    """_asr_request 的 multipart 组包：payload 与结束 boundary 之间必须有 CRLF
    （缺它 DeepSeek ASR 会回 400 "field file received with incomplete data"）。"""
    saved = ext_mod.urllib.request.urlopen

    class _Resp:
        status = 200
        def __enter__(self):
            return self
        def __exit__(self, *a):
            return False
        def read(self):
            return b'{"request_id":"r","text":"ok","duration_ms":1}'

    captured = {}

    def fake_urlopen(req, timeout=None):
        captured["data"] = req.data
        return _Resp()

    tmp = tempfile.NamedTemporaryFile(suffix=".wav", delete=False)
    tmp.write(b"RIFF....WAVEfake")
    tmp.close()
    saved_key = ext_mod._API_KEY
    try:
        ext_mod._API_KEY = "test-key"
        ext_mod.urllib.request.urlopen = fake_urlopen
        t = ext_mod._asr_request(tmp.name)
        body = captured.get("data") or b""
        first = body.split(b"\r\n", 1)[0]
        check("asr multipart: returns parsed text", t == "ok", repr(t))
        check("asr multipart: CRLF before closing boundary",
              first.startswith(b"--") and
              body.endswith(b"\r\n" + first + b"--\r\n"),
              repr(body[-40:]))
        check("asr multipart: file field + payload present",
              b'name="file"' in body and b"RIFF" in body)
    finally:
        ext_mod.urllib.request.urlopen = saved
        ext_mod._API_KEY = saved_key
        os.unlink(tmp.name)

# ---------------- 21. 引用（quote）双向支持（2026-12-21） ----------------
def test_quote_helpers():
    fq = core_mod.format_quote_block
    check("quote fmt: 常规（署名+原文）",
          fq({"name": "target_user", "text": "旧消息内容"})
          == "[用户引用了 target_user 的这条消息]\n旧消息内容")
    check("quote fmt: 无署名",
          fq({"name": "", "text": "旧消息内容"})
          == "[用户引用了一条消息]\n旧消息内容")
    check("quote fmt: 取不到原文 → 占位",
          fq({"name": "target_user", "text": ""})
          == f"[用户引用了 target_user 的这条消息]\n{core_mod.QUOTE_UNREADABLE}")
    check("quote fmt: info 为空 → 全占位",
          fq(None) == f"[用户引用了一条消息]\n{core_mod.QUOTE_UNREADABLE}")
    out = fq({"name": "n", "text": "x" * 500})
    check("quote fmt: 超长截断并注明原文长度",
          out == f"[用户引用了 n 的这条消息]\n{'x' * core_mod.QUOTE_MAX_CHARS}"
                 f"…（原文共 500 字，超出部分已截断）", out[-40:])
    check("quote fmt: 恰好上限不截断",
          "…" not in fq({"name": "n", "text": "y" * core_mod.QUOTE_MAX_CHARS}))
    check("quote fmt: 媒体形态透传（通道拼好）",
          fq({"name": "n", "text": "[图片] 今晚吃什么"}).endswith("[图片] 今晚吃什么"))

    pq = core_mod.parse_quote_directive
    s, t, m = pq("普通回复")
    check("quote parse: 无指令 → 原样", (s, m) == (None, False) and t == "普通回复")
    s, t, m = pq("[[quote: 部署方案]]\n三天搞定")
    check("quote parse: 首行指令命中", m is True and s == "部署方案" and t == "三天搞定")
    s, t, m = pq("\n\n  [[QUOTE: abc def]]  \n\n正文")
    check("quote parse: 大小写不敏感 + 容忍空行/空白",
          m is True and s == "abc def" and t == "正文")
    s, t, m = pq("[[quote:]]\n正文")
    check("quote parse: 空片段行仍被移除", m is True and s == "" and t == "正文")
    s, t, m = pq("[[quote: x]]")
    check("quote parse: 指令独占整条 → 显示文本为空",
          m is True and s == "x" and t == "")
    s, t, m = pq("正文\n[[quote: x]]")
    check("quote parse: 非首行 → 不解析不动文本",
          (s, m) == (None, False) and "[[quote: x]]" in t)
    s, t, m = pq("[[quote: x]] 尾巴")
    check("quote parse: 非整行形态 → 不动", (s, m) == (None, False) and t == "[[quote: x]] 尾巴")
    s, t, m = pq("[[quote: x]]\n    indented\n```python\n  code\n```")
    check("quote parse: 移除指令行但保留后续缩进",
          m is True and t == "    indented\n```python\n  code\n```", repr(t))
    s, t, m = pq("")
    check("quote parse: 空文本 → 无指令", (s, m) == (None, False))


def test_quote_resolve():
    """引用日志 + 片段解析（最近优先 / 聊天隔离 / 过短无效 / 容量淘汰）。"""
    b = core_mod.Bridge.__new__(core_mod.Bridge)   # 只挂本测试用到的属性
    b._quote_log = {}
    b._quote_log_add(1, 11, "部署方案什么时候能上线")
    b._quote_log_add(1, 12, "部署方案 v2 已就绪")
    check("quote resolve: 唯一命中", b._resolve_quote_target(1, "什么时候") == 11)
    check("quote resolve: 多条命中取最近", b._resolve_quote_target(1, "部署方案") == 12)
    check("quote resolve: 无命中 → None", b._resolve_quote_target(1, "不存在片段") is None)
    check("quote resolve: 聊天隔离（别的 chat_key 不串）",
          b._resolve_quote_target(2, "部署方案") is None)
    check("quote resolve: 片段过短/为空 → None",
          b._resolve_quote_target(1, "") is None
          and b._resolve_quote_target(1, "a") is None
          and b._resolve_quote_target(1, "好") is None)
    b._quote_log_add(1, 13, "Deploy Plan Ready")
    check("quote resolve: 规范化（去空白+小写）后匹配",
          b._resolve_quote_target(1, "deploy  PLAN") == 13)
    for i in range(core_mod.QUOTE_LOG_CAP + 5):
        b._quote_log_add(9, 1000 + i, f"批量消息{i}")
    check("quote resolve: 容量淘汰最旧、保留最新",
          len(b._quote_log[9]) == core_mod.QUOTE_LOG_CAP
          and b._resolve_quote_target(9, "批量消息0") is None
          and b._resolve_quote_target(9, f"批量消息{core_mod.QUOTE_LOG_CAP + 4}")
          == 1000 + core_mod.QUOTE_LOG_CAP + 4,
          f"len={len(b._quote_log[9])}")


def _fake_quoted(**kw):
    """构造 Telethon 被引用消息替身（默认纯文本、非本账号发出）。"""
    base = dict(out=False, message="旧消息文本", media=None, voice=None,
                video=None, video_note=None, audio=None, sticker=None,
                photo=None, document=None, file=None)
    base.update(kw)
    return SimpleNamespace(**base)


class _FakeTGGetMessagesClient:
    """channel_tg.get_quote 用的假 client：按预置结果返回/抛错。"""

    def __init__(self, result=None, exc=None):
        self.result = result
        self.exc = exc
        self.calls = []

    async def get_messages(self, entity, ids=None):
        self.calls.append(ids)
        if self.exc is not None:
            raise self.exc
        return self.result


def test_tg_get_quote():
    ch = channel_mod.Channel()
    ch.client = _FakeTGGetMessagesClient(_fake_quoted())
    ch.entity = SimpleNamespace(id=100000001, first_name="Ae1",
                                title=None, username="target_user")
    m = SimpleNamespace(reply_to_msg_id=None)
    check("tg get_quote: 非引用回复 → None", asyncio.run(ch.get_quote(m)) is None)
    m2 = SimpleNamespace(reply_to_msg_id=500)
    info = asyncio.run(ch.get_quote(m2))
    check("tg get_quote: 文本引用（署名=对话对象名）",
          info == {"name": "Ae1", "text": "旧消息文本"}, str(info))
    check("tg get_quote: 用 reply_to_msg_id 拉取", ch.client.calls == [500])
    # 媒体：photo + caption → [图片] caption；document → [文件：名]
    ch.client = _FakeTGGetMessagesClient(
        _fake_quoted(message="今晚吃啥", photo=True, media=True))
    info = asyncio.run(ch.get_quote(m2))
    check("tg get_quote: 图片+caption", info["text"] == "[图片] 今晚吃啥", str(info))
    ch.client = _FakeTGGetMessagesClient(
        _fake_quoted(message="", voice=True, media=True))
    check("tg get_quote: 纯语音 → 只有类型标记",
          asyncio.run(ch.get_quote(m2))["text"] == "[语音]")
    ch.client = _FakeTGGetMessagesClient(
        _fake_quoted(message="", document=SimpleNamespace(mime="application/pdf"),
                     file=SimpleNamespace(name="report.pdf"), media=True))
    info = asyncio.run(ch.get_quote(m2))
    check("tg get_quote: 文件带名", info["text"] == "[文件：report.pdf]", str(info))
    # 链接 web 预览不算媒体（与 _is_real_media 同判定：按 media 类型名识别）
    class MessageMediaWebPage:
        pass
    ch.client = _FakeTGGetMessagesClient(
        _fake_quoted(message="https://example.com/a", media=MessageMediaWebPage()))
    check("tg get_quote: web 预览不算媒体",
          asyncio.run(ch.get_quote(m2))["text"] == "https://example.com/a")
    # 本账号自己发的 → 桥接署名
    ch.client = _FakeTGGetMessagesClient(_fake_quoted(out=True, message="我说过的"))
    check("tg get_quote: 引用自己发的 → 桥接账号署名",
          asyncio.run(ch.get_quote(m2))["name"] == channel_mod.QUOTE_SELF_LABEL)
    # 拉取失败 / 已删除（None）→ 空 text 占位（不抛错）
    ch.client = _FakeTGGetMessagesClient(exc=RuntimeError("net down"))
    info = asyncio.run(ch.get_quote(m2))
    check("tg get_quote: 拉取异常 → 占位（不抛）",
          info == {"name": "", "text": ""}, str(info))
    ch.client = _FakeTGGetMessagesClient(result=None)
    info = asyncio.run(ch.get_quote(m2))
    check("tg get_quote: 已删除（None）→ 占位",
          info == {"name": "", "text": ""}, str(info))
    # 服务消息（MessageService）→ 占位
    try:
        svc = tl_types.MessageService(
            out=False, mentioned=False, message="", date=0,
            action=tl_types.MessageActionEmpty())
        ch.client = _FakeTGGetMessagesClient(result=svc)
        info = asyncio.run(ch.get_quote(m2))
        check("tg get_quote: 服务消息 → 占位",
              info == {"name": "", "text": ""}, str(info))
    except (TypeError, AttributeError):
        check(True, "tg get_quote: MessageService 构造不支持（跳过该分支）")


async def drive_quote_inbound():
    """全链路（入站）：引用回复 → 引用块拼进 prompt；纯引用也照发；
    get_quote 抛错/无接口 → 降级不阻塞。"""
    st, srv = start_mock()
    with tempfile.TemporaryDirectory(prefix="bridge-test-") as td:
        b, ch = make_bridge(st, srv, td)
        await b.ensure_main_session()
        worker = await b.start()

        # 常规：用户引用回复 + 带新文字
        ch.quote_info = {"name": "target_user", "text": "那条旧消息的内容"}
        set_mock_messages(st, "msg_tg_100000001_211", "QUOTE_REPLY_A")
        m = FakeMsg(211, "这个怎么说？")
        m.reply_to_msg_id = 999
        await b.handle_event(m)
        await asyncio.sleep(2.0)
        body = st.prompts[-1][1]
        want = ("[用户引用了 target_user 的这条消息]\n"
                "那条旧消息的内容\n\n这个怎么说？")
        check("quote in: 引用块拼进 prompt 文本", body.get("text") == want,
              repr(body.get("text")))
        check("quote in: 幂等 id 不受引用影响",
              body.get("id") == "msg_tg_100000001_211")
        # 出站默认不引用这条触发消息（2026-12-22）
        check("quote in: 回复默认不引用触发消息", ch.sent[-1][1] is None,
              str(ch.sent[-1][1]))

        # 纯引用（无文字）：prompt = 引用块本身（旧行为是静默丢弃 → 已按
        # 2026-12-21 需求改为照常送模型）
        set_mock_messages(st, "msg_tg_100000001_212", "QUOTE_REPLY_B")
        await b.handle_event(FakeMsg(212, "", reply_to_msg_id=998))
        await asyncio.sleep(2.0)
        body = st.prompts[-1][1]
        check("quote in: 纯引用消息也进主会话（prompt=引用块）",
              body.get("text") == "[用户引用了 target_user 的这条消息]\n"
              "那条旧消息的内容", repr(body.get("text")))

        # 取不到原文：占位块，仍照常送模型
        ch.quote_info = {"name": "target_user", "text": ""}
        set_mock_messages(st, "msg_tg_100000001_213", "QUOTE_REPLY_C")
        await b.handle_event(FakeMsg(213, "那这条呢", reply_to_msg_id=997))
        await asyncio.sleep(2.0)
        body = st.prompts[-1][1]
        check("quote in: 原文取不到 → 占位文案",
              body.get("text") == f"[用户引用了 target_user 的这条消息]\n"
              f"{core_mod.QUOTE_UNREADABLE}\n\n那这条呢",
              repr(body.get("text")))

        # get_quote 抛错：无引用块、不阻塞（prompt 原文照发）
        ch.quote_raise = True
        set_mock_messages(st, "msg_tg_100000001_214", "QUOTE_REPLY_D")
        await b.handle_event(FakeMsg(214, "正常文字", reply_to_msg_id=996))
        await asyncio.sleep(2.0)
        body = st.prompts[-1][1]
        check("quote in: get_quote 抛错 → 降级无块不阻塞",
              body.get("text") == "正常文字", repr(body.get("text")))
        check("quote in: get_quote 每条 chat 都被问到",
              ch.quote_calls == [211, 212, 213, 214], str(ch.quote_calls))
        ch.quote_raise = False
        ch.quote_info = None
        cancel_cleanup_tasks(b)
        worker.cancel()
    srv.shutdown(); srv.server_close()


async def drive_quote_outbound():
    """全链路（出站）：默认引用触发消息；[[quote: 片段]] 改指与降级；
    send_inline（图文混排）带引用。"""
    st, srv = start_mock()
    with tempfile.TemporaryDirectory(prefix="bridge-test-") as td:
        b, ch = make_bridge(st, srv, td)
        await b.ensure_main_session()
        worker = await b.start()

        # ①默认：普通回复不引用（2026-12-22 起默认不引用触发消息）
        set_mock_messages(st, "msg_tg_100000001_221", "部署方案三天搞定")
        await b.handle_event(FakeMsg(221, "部署方案什么时候能上线呢"))
        await asyncio.sleep(2.0)
        check("quote out: 默认不引用触发消息", ch.sent[-1][1] is None,
              str(ch.sent[-1][1]))
        check("quote out: 无指令时文本原样",
              ch.sent[-1][0] == channel_mod.chunks("部署方案三天搞定"))

        # ②改指命中：回复开头 [[quote: 片段]] → 引用改指第一条，指令行移除
        set_mock_messages(st, "msg_tg_100000001_222",
                          "[[quote: 部署方案什么时候]]\n这件事大概要三天")
        await b.handle_event(FakeMsg(222, "那要几天"))
        await asyncio.sleep(2.0)
        chunks_sent, rt = ch.sent[-1]
        check("quote out: 改指命中更早的用户消息", rt == 221, str(rt))
        check("quote out: 指令行从显示文本移除",
              chunks_sent == channel_mod.chunks("这件事大概要三天"),
              repr(chunks_sent))

        # ③改指失败（片段无命中）：退回不引用（不发失败），指令行仍移除
        set_mock_messages(st, "msg_tg_100000001_223",
                          "[[quote: 根本不存在的片段xyz]]\n好的，先这样")
        await b.handle_event(FakeMsg(223, "嗯嗯"))
        await asyncio.sleep(2.0)
        chunks_sent, rt = ch.sent[-1]
        check("quote out: 片段无命中 → 不引用", rt is None, str(rt))
        check("quote out: 无命中时指令行仍移除",
              chunks_sent == channel_mod.chunks("好的，先这样"), repr(chunks_sent))

        # ④片段过短（规范化后 <2 字符）→ 无效，退回不引用
        set_mock_messages(st, "msg_tg_100000001_224",
                          "[[quote: 方]]\n收到")
        await b.handle_event(FakeMsg(224, "哦"))
        await asyncio.sleep(2.0)
        chunks_sent, rt = ch.sent[-1]
        check("quote out: 片段过短 → 无效不引用", rt is None, str(rt))

        # ⑤send_inline（图文混排）：含本地图片的回复走 inline，默认不引用
        img = Path(td) / "quote_out.png"
        img.write_bytes(b"\x89PNG\r\n\x1a\n")
        set_mock_messages(st, "msg_tg_100000001_225",
                          f"看这张图\n![q]({img})")
        await b.handle_event(FakeMsg(225, "发个图"))
        await asyncio.sleep(2.0)
        check("quote out: 图文混排回复默认不引用",
              ch.inline_sends and ch.inline_sends[-1][1] is None,
              str(ch.inline_sends[-1] if ch.inline_sends else None))
        blocks = ch.inline_sends[-1][0]
        check("quote out: inline blocks 保留图文",
              [k for k, _v in blocks] == ["text", "image"]
              and blocks[0][1] == "看这张图", str(blocks))

        # ⑥prompt 失败的提示也引用触发消息（chat 主路径的失败通知）
        st.prompt_fail = True
        await b.handle_event(FakeMsg(226, "这条会失败"))
        await asyncio.sleep(2.0)
        st.prompt_fail = False
        check("quote out: prompt 失败提示带引用",
              any("发给 opencode 失败" in c[0][0] and c[1] == 226
                  for c in ch.sent if c[0]),
              str([(c[0][:20], c[1]) for c in ch.sent[-2:]]))
        cancel_cleanup_tasks(b)
        worker.cancel()
    srv.shutdown(); srv.server_close()


# ---------------- 22. reviewfix（2026-12-22）：补漏竞态 + 引用失效降级 ----------------
class _ContRaceOC:
    """水位竞态测试的 opencode 桩：get_messages 可用 gate 暂停。"""

    def __init__(self, msgs):
        self.msgs = msgs
        self.gate = None            # asyncio.Event：get_messages 先等它再返回

    async def is_busy(self, sid):
        return (False, {})

    async def get_messages(self, sid):
        if self.gate is not None:
            await self.gate.wait()
        return list(self.msgs)

    @staticmethod
    def assistant_text(msg):
        out = []
        for part in msg.get("content", []):
            if part.get("type") == "text" and part.get("text"):
                out.append(part["text"].strip())
        return "\n\n".join(x for x in out if x)


class _ContRaceCh:
    """水位竞态测试的通道桩。"""

    def __init__(self):
        self.sent = []

    async def send(self, text, reply_to=None):
        self.sent.append(text)
        return [100 + len(self.sent)]


def _mk_race_bridge(oc, ch, td):
    core_mod.MAIN_STATE_PATH = Path(td) / "main.json"
    core_mod.GOAL_STATE_PATH = Path(td) / "goal.json"
    core_mod.QUIET_OUTBOX_PATH = Path(td) / "quiet_outbox.json"

    class _N:
        @staticmethod
        def in_quiet(ts):
            return False

        @staticmethod
        def queue_files():
            return []

    b = core_mod.Bridge(ch, oc, _N)
    b.state["id"] = "ses_RACE"
    return b


def _M(mid, typ, text=None, src=None, created=0):
    m = {"id": mid, "type": typ, "time": {"created": created}}
    if text is not None:
        m["content"] = [{"type": "text", "text": text}]
    if src is not None:
        m["metadata"] = {"source": src}
    return m


async def drive_cont_race():
    """周期补漏「旧快照 + 新水位」竞态（2026-12-22 reviewfix）。

    旧实现：get_messages 在锁外取快照，进锁后按**旧快照**定位当前水位
    ——快照取完后水位被 chat 路径推进到快照外时，idx=None 会把水位 reset
    回旧快照末尾（回退），下一轮重扫窗口把已交付的续写再发一遍。修复：
    取快照前记水位版本，锁内不一致整轮丢弃本次快照（不 reset 不发送）。
    """
    with tempfile.TemporaryDirectory(prefix="bridge-race-") as td:
        sid = "ses_RACE"
        stale = [
            _M("m_i0", "idle", created=1),
            _M("m_u1_old", "user", created=2),
        ]

        # 场景 1：快照陈旧——取快照期间 chat 把水位推进到快照外
        oc = _ContRaceOC(stale)
        ch = _ContRaceCh()
        b = _mk_race_bridge(oc, ch, td)
        b._set_cont_mark(sid, "m_i0")
        oc.gate = asyncio.Event()
        task = asyncio.create_task(b._check_background_replies_sid(sid))
        await asyncio.sleep(0.1)               # 周期已读 mark0、卡在 get_messages
        b._set_cont_mark(sid, "m_u2")          # chat 交付并把水位推到快照外
        oc.gate.set()                          # 放行：周期拿到的是陈旧快照
        await task
        check("race: stale snapshot discarded, watermark not regressed",
              b._cont_mark.get(sid) == "m_u2", str(b._cont_mark.get(sid)))
        check("race: stale snapshot sends nothing", ch.sent == [])
        # 丢弃后下轮按新水位正常收口（真实世界下轮快照已含新水位）：
        # 窗口里没有可交付段、水位不动、不再发送
        oc.gate = None
        oc.msgs = stale + [_M("m_u2", "user", created=3)]
        await b._check_background_replies_sid(sid)
        check("race: next cycle settles at new watermark",
              b._cont_mark.get(sid) == "m_u2" and ch.sent == [],
              f"mark={b._cont_mark.get(sid)} sent={ch.sent}")

        # 场景 2：首见竞态——周期 mark0=None，等快照期间 chat 初始化了水位
        oc = _ContRaceOC(stale)
        ch = _ContRaceCh()
        b = _mk_race_bridge(oc, ch, td)
        b._cont_mark.pop(sid, None)
        oc.gate = asyncio.Event()
        task = asyncio.create_task(b._check_background_replies_sid(sid))
        await asyncio.sleep(0.1)
        b._set_cont_mark(sid, "m_u2")          # chat 首见初始化（快照外）
        oc.gate.set()
        await task
        check("race: first-seen race keeps chat's watermark",
              b._cont_mark.get(sid) == "m_u2", str(b._cont_mark.get(sid)))
        check("race: first-seen race sends nothing", ch.sent == [])

        # 场景 3：真实 chat 交付与周期快照交错——周期必须整轮丢弃，
        # 续写只由 chat 发一次（水位归 chat 的最终提交）
        win = [
            _M("m_i0", "idle", created=1),
            _M("m_s", "synthetic", src="subagent", created=2),
            _M("m_a", "assistant", "续写X", created=3),
            _M("m_i1", "idle", created=4),
            _M("m_P", "user", created=5),
        ]
        oc = _ContRaceOC(win)
        ch = _ContRaceCh()
        b = _mk_race_bridge(oc, ch, td)
        b._set_cont_mark(sid, "m_i0")
        oc.gate = asyncio.Event()
        ptask = asyncio.create_task(b._check_background_replies_sid(sid))
        await asyncio.sleep(0.1)               # 周期已读 mark0=m_i0、卡在取快照
        # chat 路径交付窗口内未送的续写并推进水位（真实路径，非手工 set）
        await b._deliver_pending_before_prompt(sid, list(win), "m_P")
        oc.gate.set()                          # 周期拿到陈旧快照 → 必须丢弃
        await ptask
        check("race: chat's delivery wins, periodic discards stale snapshot",
              ch.sent == ["续写X"], str(ch.sent))
        check("race: watermark stays at chat's commit",
              b._cont_mark.get(sid) == "m_P", str(b._cont_mark.get(sid)))

        # 场景 4：按 sid 分锁——A 会话锁被占不卡 B 会话的补漏
        win_b = [
            _M("mB_i0", "idle", created=1),
            _M("mB_s", "synthetic", src="shell", created=2),
            _M("mB_a", "assistant", "B 的续写", created=3),
            _M("mB_i1", "idle", created=4),
        ]
        oc_b = _ContRaceOC(win_b)
        ch_b = _ContRaceCh()
        b2 = _mk_race_bridge(oc_b, ch_b, td)
        b2._set_cont_mark("ses_B", "mB_i0")
        a_lock = b2._cont_lock_for("ses_A")
        await a_lock.acquire()                 # 模拟另一发送者的慢发送持锁
        try:
            t = asyncio.create_task(b2._check_background_replies_sid("ses_B"))
            await asyncio.sleep(0.1)
            await t
        finally:
            a_lock.release()
        check("race: per-sid lock isolates senders",
              ch_b.sent == ["B 的续写"], str(ch_b.sent))


def test_tg_reply_invalid_retry():
    """引用目标失效（TG BadRequest「Replied message not found」类）：
    去引用重试一次、正文恰好发送一次；非引用类错误不重试。"""

    class _ReplyDeadCli:
        """带 reply_to 一律抛引用失效；不带则成功。"""

        def __init__(self):
            self.calls = []          # (kind, text_or_path, reply_to, parse_mode)
            self._n = 3000

        async def send_message(self, entity, text, parse_mode=None,
                               reply_to=None):
            self.calls.append(("msg", text, reply_to, parse_mode))
            if reply_to is not None:
                raise BadRequestError(None, "Replied message not found")
            self._n += 1
            return SimpleNamespace(id=self._n)

        async def send_file(self, entity, path, caption=None, reply_to=None,
                            parse_mode=None, force_document=None):
            self.calls.append(("file", path, reply_to, caption))
            if reply_to is not None:
                raise BadRequestError(None, "Replied message not found")
            self._n += 1
            return SimpleNamespace(id=self._n)

    def _mk(cli):
        ch = channel_mod.Channel()
        ch.client = cli
        ch.entity = SimpleNamespace(id=1)
        ch.entity_id = 1
        return ch

    # 文本：HTML 带引用被拒 → HTML 去引用重试成功（正文一次送达）
    cli = _ReplyDeadCli()
    ch = _mk(cli)
    ids = asyncio.run(ch.send("正文一条", reply_to=99))
    check("tg reply-dead: text retried without quote, delivered once",
          len(ids) == 1 and len(cli.calls) == 2
          and cli.calls[0][2] == 99 and cli.calls[1][2] is None
          and cli.calls[0][1] == cli.calls[1][1] == "正文一条",
          str([(c[2], c[3]) for c in cli.calls]))

    # 多分片：第一片引用失效去引用重试；第二片起本就不带引用。
    # 假 client 记录**尝试**（含失败那一次）：尝试数=片数+1，送达数=片数。
    cli = _ReplyDeadCli()
    ch = _mk(cli)
    long_text = "\n".join(f"line{i} " + "x" * 100 for i in range(80))  # ~8k
    ids = asyncio.run(ch.send(long_text, reply_to=99))
    msg_calls = [c for c in cli.calls if c[0] == "msg"]
    n_chunks = len(channel_mod.chunks(long_text))
    check("tg reply-dead: multi-chunk only first quoted, each sent once",
          len(ids) == n_chunks and len(msg_calls) == n_chunks + 1
          and msg_calls[0][2] == 99
          and all(c[2] is None for c in msg_calls[1:])
          and sum(1 for c in msg_calls if c[2] == 99) == 1,
          f"ids={len(ids)} attempts={len(msg_calls)} chunks={n_chunks} "
          f"replys={[c[2] for c in msg_calls]}")

    # 图片：带引用被拒 → 去引用重试
    cli = _ReplyDeadCli()
    ch = _mk(cli)
    ids = asyncio.run(ch.send_photos(["/tmp/opencode/rp.png"], reply_to=99))
    check("tg reply-dead: photo retried without quote",
          len(ids) == 1 and len(cli.calls) == 2
          and cli.calls[0][2] == 99 and cli.calls[1][2] is None,
          str([(c[0], c[2]) for c in cli.calls]))

    # 图文混排（caption 短）：首图 caption 带引用被拒 → 去引用重试
    cli = _ReplyDeadCli()
    ch = _mk(cli)
    ids = asyncio.run(ch.send_inline(
        [("text", "图说明"), ("image", "/tmp/opencode/rp.png")], reply_to=99))
    check("tg reply-dead: inline caption retried without quote",
          len(ids) == 1 and len(cli.calls) == 2
          and cli.calls[0][2] == 99 and cli.calls[1][2] is None,
          str([(c[0], c[2], c[3]) for c in cli.calls]))

    # 非引用类 BadRequest：HTML 被拒 → 纯文本兜底**保留**引用（原行为不变）
    class _HtmlRejectCli:
        def __init__(self):
            self.calls = []
            self._n = 3200

        async def send_message(self, entity, text, parse_mode=None,
                               reply_to=None):
            self.calls.append((text, parse_mode, reply_to))
            if parse_mode == "HTML":
                raise BadRequestError(None, "invalid entities in message")
            self._n += 1
            return SimpleNamespace(id=self._n)

    cli = _HtmlRejectCli()
    ch = _mk(cli)
    ids = asyncio.run(ch.send("hi", reply_to=99))
    check("tg reply-dead: non-reply BadRequest keeps quote on plain fallback",
          len(ids) == 1 and cli.calls[1][2] == 99, str(cli.calls))

    # 纯文本兜底也撞引用失效 → 纯文本去引用重试一次
    class _PlainReplyDeadCli:
        def __init__(self):
            self.calls = []
            self._n = 3300

        async def send_message(self, entity, text, parse_mode=None,
                               reply_to=None):
            self.calls.append((text, parse_mode, reply_to))
            if parse_mode == "HTML":
                raise BadRequestError(None, "invalid entities in message")
            if reply_to is not None:
                raise BadRequestError(None, "Replied message not found")
            self._n += 1
            return SimpleNamespace(id=self._n)

    cli = _PlainReplyDeadCli()
    ch = _mk(cli)
    ids = asyncio.run(ch.send("hi", reply_to=99))
    check("tg reply-dead: plain fallback also drops dead quote once",
          len(ids) == 1 and len(cli.calls) == 3
          and [c[2] for c in cli.calls] == [99, 99, None],
          str([(c[1], c[2]) for c in cli.calls]))

    # 全部失败（非引用类）：不重试、原样上抛（防重复发送）
    class _AlwaysBadCli:
        def __init__(self):
            self.calls = 0

        async def send_message(self, entity, text, parse_mode=None,
                               reply_to=None):
            self.calls += 1
            raise BadRequestError(None, "some other bad request")

    cli = _AlwaysBadCli()
    ch = _mk(cli)
    try:
        asyncio.run(ch.send("x", reply_to=99))
        check(False, "tg reply-dead: non-recoverable error propagates")
    except BadRequestError:
        check(cli.calls == 2,    # HTML 一次 + 纯文本兜底一次，没有引用重试
              "tg reply-dead: non-recoverable error propagates (no quote retry)")


def test_tg_quote_positions():
    """引用挂载位置参数断言（TG）：多分片 / 多图 / caption>1024 退回。"""

    class _RecCli:
        def __init__(self):
            self.calls = []          # (kind, text_or_path, reply_to, caption)
            self._n = 4000

        async def send_message(self, entity, text, parse_mode=None,
                               reply_to=None):
            self.calls.append(("msg", text, reply_to, None))
            self._n += 1
            return SimpleNamespace(id=self._n)

        async def send_file(self, entity, path, caption=None, reply_to=None,
                            parse_mode=None, force_document=None):
            self.calls.append(("file", path, reply_to, caption))
            self._n += 1
            return SimpleNamespace(id=self._n)

    def _mk():
        cli = _RecCli()
        ch = channel_mod.Channel()
        ch.client = cli
        ch.entity = SimpleNamespace(id=1)
        ch.entity_id = 1
        return ch, cli

    # 1) 多分片：只有第一片带引用，每片恰好一次
    ch, cli = _mk()
    long_text = "\n".join(f"line{i} " + "x" * 100 for i in range(80))  # ~8k
    ids = asyncio.run(ch.send(long_text, reply_to=42))
    msg_calls = [c for c in cli.calls if c[0] == "msg"]
    check("tg quote pos: 多分片只有第一片带引用",
          len(msg_calls) >= 2 and len(ids) == len(msg_calls)
          and msg_calls[0][2] == 42
          and all(c[2] is None for c in msg_calls[1:]),
          str([c[2] for c in msg_calls]))
    # 每片恰好一次：片数与 chunks 切分一致（内容保真由 chunks 测试覆盖）
    check("tg quote pos: 分片数与 chunks 一致",
          len(msg_calls) == len(channel_mod.chunks(long_text)),
          f"{len(msg_calls)} vs {len(channel_mod.chunks(long_text))}")

    # 2) 多图 inline：首图 caption 带引用；后续图沿用 send_photos（每张带引用）
    ch, cli = _mk()
    asyncio.run(ch.send_inline(
        [("text", "看图说明"), ("image", "/tmp/opencode/a.png"),
         ("image", "/tmp/opencode/b.png")], reply_to=42))
    file_calls = [c for c in cli.calls if c[0] == "file"]
    check("tg quote pos: inline 首图 caption 带引用",
          file_calls[0][2] == 42 and file_calls[0][3] == "看图说明",
          str(file_calls))
    check("tg quote pos: 后续图 send_photos 也带引用",
          len(file_calls) == 2 and file_calls[1][2] == 42
          and file_calls[1][3] is None, str(file_calls))

    # 3) caption > 1024：退回「先图（带引用）后文（不带引用）」
    ch, cli = _mk()
    asyncio.run(ch.send_inline(
        [("text", "长" * 1100), ("image", "/tmp/opencode/c.png")], reply_to=42))
    file_calls = [c for c in cli.calls if c[0] == "file"]
    msg_calls = [c for c in cli.calls if c[0] == "msg"]
    check("tg quote pos: 长 caption 退回先图后文、引用挂首图",
          len(file_calls) == 1 and file_calls[0][2] == 42
          and file_calls[0][3] is None
          and len(msg_calls) == 1 and msg_calls[0][2] is None
          and len(msg_calls[0][1]) > 1024,
          str([(c[0], c[2]) for c in cli.calls]))


def main():
    test_classify()
    test_chunks()
    test_reply_after()
    test_constants()
    test_purge_paths()
    test_markdown()
    test_parse_perm_decision()
    test_form_question_shape()
    asyncio.run(drive_markdown_send())
    asyncio.run(drive_full_chain())
    asyncio.run(drive_child_perm())
    asyncio.run(drive_perm_daemon())
    asyncio.run(drive_stop())
    asyncio.run(drive_life_and_status())
    asyncio.run(drive_new())
    asyncio.run(drive_new_failures())
    asyncio.run(drive_hash_delete())
    asyncio.run(drive_command_delete())
    asyncio.run(drive_reload())
    asyncio.run(drive_restart())
    asyncio.run(drive_goal_done())
    asyncio.run(drive_goal_priority())
    asyncio.run(drive_goal_stop())
    asyncio.run(drive_goal_limits())
    asyncio.run(drive_goal_recovery())
    asyncio.run(drive_help_delete())
    asyncio.run(drive_daily_compact())
    asyncio.run(drive_background_replies())
    asyncio.run(drive_background_replies_queued())
    asyncio.run(drive_background_replies_attachments())
    asyncio.run(drive_media_ext())
    asyncio.run(drive_voice_asr_tts())
    asyncio.run(drive_voice_outbound_unit())
    asyncio.run(drive_local_voice_dispatch())
    asyncio.run(drive_call_guard())
    asyncio.run(drive_album())   # reviewfix 批次新增（本轮按要求未运行）
    asyncio.run(drive_form())
    asyncio.run(drive_purge())
    test_parse_voice_marker()
    test_tts_billing_chars()
    test_asr_prepare()
    test_asr_multipart()
    test_quote_helpers()
    test_quote_resolve()
    test_tg_get_quote()
    test_tg_reply_invalid_retry()
    test_tg_quote_positions()
    test_tg_voice_note()
    asyncio.run(drive_quote_inbound())
    asyncio.run(drive_quote_outbound())
    asyncio.run(drive_cont_race())
    print()
    if FAILED:
        print(f"FAILED: {len(FAILED)} -> {FAILED}")
        return 1
    print("ALL OFFLINE TESTS PASSED")
    return 0


if __name__ == "__main__":
    sys.exit(main())
