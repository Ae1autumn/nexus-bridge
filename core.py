#!/usr/bin/env python3
"""路由与状态层（单主会话、串行队列、无 SSE）。

消息路由：
1. `/` 开头 → 桥接命令（/new /compact /stop /status /reload /restart /goal /help），
   立即处理不排队；
2. `#` 开头或整条纯 URL → 可选通知扩展（notify_worker.handle_incoming，未安装时跳过）；
3. 其他文本 → 主 session：prompt(queue) → 常驻权限/表单轮询 → wait → 按 user
   msg id 取最终 assistant 文本 → 分片回复；出站经 ext 媒体扩展处理；
4. 语音/音频 → ext.voice_to_text；图片/文件 → 下载到 state/media 后作为附件
   prompt；下载失败回固定提示。

串行队列、斜杠命令/# 操作延时双向删除、/stop 打断与丢弃、/new 总结存档后
轮换主会话、权限裁决与表单问答、/reload /restart /goal、静音通知路由与
outbox、extra session（按发送者映射 agent）等行为见对应方法说明。
"""
import asyncio
import contextlib
import os
import re
import time
from pathlib import Path

from common import log, atomic_write_json, load_json, ts_str
import oc as oc_mod
import ext as ext_mod

BASE = Path(__file__).resolve().parent
STATE_DIR = BASE / "state"
# 以下 MAIN_* / IDEM_PREFIX / 各 *_PATH 是**模块级默认**：仅服务于
# profile=None 的离线测试（可 monkeypatch）；正式运行（main.py）按
# profile 走 profiles.core_overrides（state/tg/、msg_tg_）。
MAIN_STATE_PATH = STATE_DIR / "main.json"

MAIN_TITLE = os.environ.get("MAIN_TITLE") or "tg-bridge main"
MAIN_DIRECTORY = (os.environ.get("MAIN_DIRECTORY") or "").strip() or str(Path.home())
MAIN_AGENT = (os.environ.get("MAIN_AGENT") or "").strip() or "Assistant"
# 主会话模型跟随 opencode 系统默认（不显式传 model）
# MAIN_MODEL 保留仅作兼容引用，已不使用。
MAIN_MODEL = {"id": "deepseek-flash", "providerID": "deepseek"}
TURN_DEADLINE_S = 1800          # 单条消息 turn 的安全上限（30 分钟），超时 interrupt
PERM_POLL_INTERVAL = 1.5        # 权限/表单轮询间隔（秒，常驻 _perm_daemon）
FORM_ASK_MAX_FAILURES = 3       # 表单提问发送连续失败上限（通道断了别每 1.5s 空转刷日志）
PERM_ADJUDICATE_TIMEOUT_S = 180  # Assistant 裁决回复的超时（用户拍板 2-3 分钟；超时默认拒绝）
PERM_PROMPT_MAX_FAILURES = 3    # 裁决 prompt 投递失败重试上限（同 idem 幂等，重放安全）

# 本进程内全部 Bridge 实例的「桥接根 session」注册表：
# {sessionID: 拥有它的 Bridge 实例}。各实例把主会话与 extra session 注册
# 进来；树归属判定沿 parentID 链判到注册表里的根、返回拥有它的实例。
_BRIDGE_ROOTS = {}
COMPACT_DEADLINE_S = 600        # /compact 的等待上限
SUMMARY_DIR = Path((os.environ.get("SUMMARY_DIR") or "").strip()
                   or (BASE / "summaries")).expanduser()   # /new 旧会话总结存档目录
SUMMARY_DEADLINE_S = 120        # /new 提取总结的等待上限，超时 interrupt 并继续
DELETE_RETRY_DELAY_S = 2        # /new 删旧会话失败后的重试间隔
COMMAND_DELETE_DELAY_S = 5.0    # 斜杠命令与 # 操作执行完毕到双向删除的延时（/help、#帮助 除外）
HELP_DELETE_DELAY_S = 10.0      # /help 的命令+回复删除延时（帮助文本长，给阅读时间）
GOAL_STATE_PATH = STATE_DIR / "goal.json"   # 目标模式状态
MEDIA_IN_DIR = STATE_DIR / "media" / "incoming"   # 媒体输入的落盘目录（桥接私有）
MEDIA_KEEP_DAYS = 3            # 兜底清理：超过 N 天的遗留媒体文件（图片 prompt 后即删；文件按路径引用保留）
MEDIA_ATTACH_MAX_BYTES = 20 * 1024 * 1024  # opencode 附件上限 20MB（仅图片走附件）
IMAGE_IN_DEFAULT_TEXT = "（用户发来一张图片）"          # 图片输入无 caption 时的默认文本
IMAGE_IN_FAIL_HINT = "🖼 图片接收失败，请重试或改发文字。"   # 下载失败时的提示
IMAGE_TOO_LARGE_HINT = "🖼 图片超过 20MB，无法作为附件上传，请压缩后再发。"
QUIET_OUTBOX_PATH = STATE_DIR / "quiet_outbox.json"  # 静音期 Assistant 回复暂存（06:00 后批量发）
NTF_DEAD_PATH = STATE_DIR / "ntf_dead.json"          # 静音通知重试超限的死信
DAILY_COMPACT_MAX_ATTEMPTS = 3   # 每日自动 compact 同一天最多尝试次数（含成功那次）
ALBUM_WINDOW_S = 1.2          # 相册收齐窗口：新成员到达则顺延（封顶 ALBUM_MAX_WAIT_S）
ALBUM_MAX_WAIT_S = 3.0         # 相册聚合的绝对上限（从首条起算，防慢滴漏无限等）
NTF_MAX_ATTEMPTS = 3           # 静音通知 prompt 失败重试上限（同 idem，跨 cycle 有效）
NTF_RETRY_DELAY_S = 2.0        # 静音通知重试间隔
CHANGE_WAIT_S = 10             # 变更命令等待在途任务排空的时限（秒）
# 出站附件白名单根：只允许这些目录下的文件发给用户/上传给 opencode（resolve 后校验）。
# 可用环境变量 ATTACH_ALLOWED_ROOTS（os.pathsep 分隔）覆盖，默认主会话目录、/tmp
# 与桥接媒体目录。明确排除 session、~/.config、/etc 等非白名单路径。
_env_attach_roots = [x.strip() for x in (os.environ.get("ATTACH_ALLOWED_ROOTS") or "").split(os.pathsep) if x.strip()]
ATTACH_ALLOWED_ROOTS = _env_attach_roots or [
    MAIN_DIRECTORY, "/tmp", str(BASE / "state" / "tg" / "media")]
ATTACH_FAIL_HINT = "⚠️ 附件发送失败（未返回消息 id），请稍后重试。"
GOAL_MAX_ROUNDS = 20            # 目标模式轮数上限
GOAL_MAX_HOURS = 2              # 目标模式总时长上限（小时）
RESTART_WAIT_S = 30             # /restart 后轮询 /api/config 恢复的总上限
RESTART_POLL_S = 0.5            # /restart 恢复轮询间隔
SYSTEMCTL_BIN = "/usr/bin/systemctl"
# 非主 agent 发送者（extra session）的固定提示与命令拒绝文案
EXTRA_CMD_HINT = ("这个发送者目前只支持普通对话，斜杠命令不可用"
                  "（如有需要请让主用户代为操作）。")

# /new 时发给旧主会话的总结 prompt（用 IDEM_PREFIX 前缀幂等 id，
# delivery=queue，等本 turn 结束后用 reply_after 取最终文本）
SUMMARY_PROMPT = (
    "请对本会话从头到尾的全部内容做一次存档总结（中文，markdown）："
    "涵盖讨论过的主题、关键事实与决定、做过的改动、未完成/待办事项。"
    "直接输出总结正文，不要寒暄、不要解释你在做什么。"
)

PURE_URL_RE = re.compile(r"^https?://\S+$")
# 出站回复里的本地图片标记：markdown ![alt](/abs/path) 与裸绝对路径 .png/.jpg/.jpeg/.webp/.gif
# （仅当文件真实存在才提取；不存在/URL/相对路径一律留在文本里原样放行）
MD_IMAGE_RE = re.compile(r"!\[[^\]]*\]\((/[^)\s]+)\)")
BARE_IMAGE_PATH_RE = re.compile(
    r"(?<![\w/])((?:/|[A-Za-z]:\\)[\w./~+-]+\.(?:png|jpe?g|webp|gif))",
    re.IGNORECASE)
# 文档显式形态（避免把正文里提到的裸源码路径误当附件）：
# 1) markdown 链接 [label](/abs/path)（可带 file:// 前缀，非 ! 图片语法）；
# 2) 显式标记 MEDIA:/abs/path（file:// 亦可，给模型一个强制发文件的写法）。
MD_DOC_RE = re.compile(r"(?<!!)\[([^\]]*)\]\((?:file://)?(/[^)\s]+)\)")
MEDIA_DOC_RE = re.compile(r"(?<![\w:])MEDIA:((?:file://)?/[\w./~+-]+)")
# prompt 幂等 id：API 要求 msg_ 前缀（实测 400 Expected a string starting with "msg_"）
IDEM_PREFIX = "msg_tg_"

# ---------- 引用（quote）双向支持（2026-12-21） ----------
QUOTE_MAX_CHARS = 300        # 入站被引用内容摘要上限（超出截断并注明原文长度）
QUOTE_UNREADABLE = "（引用的消息已无法读取）"   # 取不到被引用原文时的占位文案
QUOTE_LOG_CAP = 200          # 每个聊天的可改指目标缓存条数（仅内存，重启即失）
QUOTE_SNIPPET_MIN = 2        # [[quote: 片段]] 规范化后最小长度（过短视为无效）
# 出站改指指令：回复的第一个非空行整行形如 [[quote: 片段]]（quote 大小写
# 不敏感）；命中则该行从显示文本移除、引用目标改指片段匹配到的消息。
QUOTE_DIRECTIVE_RE = re.compile(
    r"^\s*\[\[\s*quote\s*:\s*(.*?)\s*\]\]\s*$", re.IGNORECASE)

HELP_TEXT = (
    "桥接命令：\n"
    "- /new —— 新建主会话（旧会话总结存档后删除，始终保持一个主会话）\n"
    "- /compact —— 压缩主会话上下文\n"
    "- /stop —— 中断当前任务并丢弃还在排队的消息\n"
    "- /status —— 主会话一行状态\n"
    "- /reload —— 重载 opencode 配置（agents / skills / mcp / commands）\n"
    "- /restart —— 重启 opencode 服务\n"
    "- /goal <目标> —— 目标模式：自动逐轮推进直到完成（/goal stop 停止）\n"
    "- /help —— 本帮助\n"
    "整条纯链接会进归档队列；其余文字都会交给主代理处理后回你。"
)


def is_image_media(m):
    """是否图片（photo 或 mime image/* 的 document）；其余媒体算文件。"""
    if getattr(m, "photo", None):
        return True
    doc = getattr(m, "document", None)
    if doc is not None:
        mime = str(getattr(doc, "mime", None)
                   or getattr(doc, "mime_type", None) or "").lower()
        return mime.startswith("image/")
    return False


def chunks(text, size=3800):
    """按行切分片（与 channel_tg.chunks 同逻辑；静音 outbox 出箱也用）。"""
    text = (text or "").strip()
    if len(text) <= size:
        return [text]
    out, cur = "", ""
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


def _is_real_media(m):
    """真实附件媒体判定：Telegram 给含链接的文本消息挂的 web page 预览
    （MessageMediaWebPage）不算媒体，否则「带 URL 的普通文字」会被误判成图片。

    2026-12-21 修：必须先判 media 类型再判 photo。Telethon 1.46 的
    Message.photo 在 web 预览带图时会返回预览图（见其 photo property 源码），
    先前 photo 优先导致带 OG 图的纯链接被误判成 image，绕过链接归档队列。"""
    media = getattr(m, "media", None)
    if type(media).__name__ == "MessageMediaWebPage":
        return False
    if getattr(m, "photo", None):
        return True
    if not media:
        return False
    return True


def classify(text, m=None):
    """返回 'command' | 'life' | 'link' | 'chat' | 'voice' | 'image'。

    m 传入 Telethon 消息对象时：语音/音频（m.voice/m.audio）→ voice；
    图片/其它真实媒体（m.photo 或非 web 预览的 m.media）→ image；
    含链接文本的 web page 预览（MessageMediaWebPage）忽略，按文本分类。
    """
    stripped = (text or "").strip()
    # 语音/音频判定优先于通用 media（reviewfix 11a）：有无 caption 都走 voice
    if m is not None and (getattr(m, "voice", None) or getattr(m, "audio", None)):
        return "voice"
    if m is not None and _is_real_media(m):
        return "image"       # 图片/媒体（有无 caption 都走图片输入，caption 作文本）
    if stripped.startswith("/"):
        return "command"
    if stripped.startswith("#"):
        return "life"       # handle_incoming 内部含 # 前缀与 URL 兜底
    if PURE_URL_RE.match(stripped):
        return "link"      # 同样交给 handle_incoming，内部走链接归档
    return "chat"


async def systemctl_restart_opencode():
    """重启 opencode.service（子进程执行，不阻塞事件循环）。

    独立成模块级函数是为了测试可注入（monkeypatch），测试绝不真跑 systemctl。
    """
    proc = await asyncio.create_subprocess_exec(
        SYSTEMCTL_BIN, "restart", "opencode.service",
        stdout=asyncio.subprocess.PIPE, stderr=asyncio.subprocess.PIPE)
    _, err = await proc.communicate()
    if proc.returncode != 0:
        log(f"systemctl restart opencode.service failed rc={proc.returncode}: "
            f"{err.decode('utf-8', 'replace')[:200]}")
    return proc.returncode

def extract_local_files(text):
    """提取回复文本里 assistant 要发给用户的本地附件（图片 + 非图片文档）。

    图片（走 send_photos）：markdown 图片 `![alt](/abs/path)` 或裸绝对路径
    `/abs/x.png|.jpg|.jpeg|.webp|.gif`（含 Windows 盘符）。
    文档（走 send_documents）：仅认两种**显式**形态——markdown 链接
    `[label](/abs/path)`（可带 `file://` 前缀，整体移除）与显式标记
    `MEDIA:/abs/path`；
    **不认裸绝对路径**（模型正文常提源码路径如仓库内文件路径，
    不能误发）；要求文件真实存在、是普通文件、扩展名不是图片（图片归图片规则）。
    markdown 文档链接与 MEDIA: 标记均**整体移除**（label 不保留，避免只剩
    孤立 label 的残文本；要强调的文字请模型写在正文里）。
    同一路径只发一次；`[x](/a.png)` 这类非 ! 的图片链接不重复计（图片规则
    只认 `!` 形态与裸路径）。不存在的路径/URL/相对路径留在文本里原样放行。
    返回 (图片路径列表, 文档路径列表, 去掉标记后的文本)。
    """
    text = text or ""
    md_img_hits = [(m.start(), m.end(), m.group(1), False, "")
                   for m in MD_IMAGE_RE.finditer(text)]
    md_doc_hits = [(m.start(), m.end(), m.group(2), True, m.group(1))
                   for m in MD_DOC_RE.finditer(text)]
    md_spans = [(a, b) for a, b, _p, _d, _l in md_img_hits + md_doc_hits]
    hits = md_img_hits + md_doc_hits
    # 裸绝对路径（仅图片扩展名）；落在 markdown 标记（图片或文档）内部的不重复计
    for m in BARE_IMAGE_PATH_RE.finditer(text):
        a, b = m.start(), m.end()
        if any(x <= a and b <= y for x, y in md_spans):
            continue
        hits.append((a, b, m.group(1), False, ""))
    hits += [(m.start(), m.end(), m.group(1), True, "")
             for m in MEDIA_DOC_RE.finditer(text)]
    hits.sort()
    images, docs, seen = [], [], set()
    for a, b, path, is_doc, label in hits:
        ok = path and path not in seen and Path(path).is_file() \
            and (not is_doc or not path.lower().endswith(
                (".png", ".jpg", ".jpeg", ".webp", ".gif")))
        if not ok:
            continue
        seen.add(path)
        (docs if is_doc else images).append(path)
    out = text
    for a, b, path, is_doc, label in sorted(hits, reverse=True):
        if path not in seen:
            continue
        out = out[:a] + out[b:]                   # 标记整体移除（含 label）
    return images, docs, out.strip()


def extract_inline_blocks(text):
    """出站图文混排解析（2026-12-21）：把回复切成有序 blocks。

    返回 (blocks, docs)：
    - blocks：有序 [("text", str) | ("image", path)] —— 图片保留在原文位置
      （文字合成 caption，与图片同发）。
    - docs：非图片文档路径（仍由 send_documents 单独发、marker 从文本移除）。

    识别规则同 extract_local_files（md 图片 / 裸图片路径 / md 文档链接 /
    MEDIA: 标记；文件必须存在）；同一路径只内联一次。白名单过滤
    （attachment_allowed）由调用方做。
    """
    text = text or ""
    md_img = [(m.start(), m.end(), m.group(1), False)
              for m in MD_IMAGE_RE.finditer(text)]
    md_doc = [(m.start(), m.end(), m.group(2), True)
              for m in MD_DOC_RE.finditer(text)]
    md_spans = [(a, b) for a, b, _p, _d in md_img + md_doc]
    hits = md_img + md_doc
    for m in BARE_IMAGE_PATH_RE.finditer(text):
        a, b = m.start(), m.end()
        if any(x <= a and b <= y for x, y in md_spans):
            continue
        hits.append((a, b, m.group(1), False))
    hits += [(m.start(), m.end(), m.group(1), True)
             for m in MEDIA_DOC_RE.finditer(text)]
    hits.sort()
    valid, docs = [], []
    for a, b, path, is_doc in hits:
        ok = bool(path) and Path(path).is_file() and (
            not is_doc or not path.lower().endswith(
                (".png", ".jpg", ".jpeg", ".webp", ".gif")))
        if not ok:
            continue
        valid.append((a, b, path, is_doc))
        if is_doc:
            docs.append(path)
    blocks, cur, emitted = [], 0, set()
    for a, b, path, is_doc in valid:
        chunk = text[cur:a]
        if chunk.strip():
            blocks.append(("text", chunk.strip()))
        if not is_doc and path not in emitted:
            blocks.append(("image", path))
            emitted.add(path)
        cur = b
    tail = text[cur:]
    if tail.strip():
        blocks.append(("text", tail.strip()))
    return blocks, list(dict.fromkeys(docs))


FORM_UNSUPPORTED_HINT = "⚠️ 这张表单里有暂不支持的字段类型，请回复文字说明情况。"

def _visible_fields(form):
    return [f for f in (form.get("fields") or []) if not f.get("hidden")]

def _opt_label(o):
    return str(o.get("label") or o.get("value") or "")


def _norm_ans(s):
    """选项比对用：全角括号/逗号归半角、去空白、小写。"""
    s = str(s or "")
    s = s.replace("（", "(").replace("）", ")").replace("，", ",")
    return re.sub(r"\s+", "", s).lower()


def _options_help(opts):
    return "；".join(f"{i}. {_opt_label(o)}" for i, o in enumerate(opts, 1))


def _match_option(opts, raw):
    """把一个 token 匹配到 options → 选项 value；匹配不到返回 None。

    支持：1-based 编号（"2"）、value、label（忽略空白/大小写/全角半角），
    以及带编号前缀的选项文字（"2. 独立会话 + 受限（推荐）"）。
    """
    s = str(raw or "").strip()
    if not s:
        return None
    if s.isdigit():
        n = int(s)
        if 1 <= n <= len(opts):
            return str(opts[n - 1].get("value"))
    ns = _norm_ans(s)
    for o in opts:
        if ns and ns in (_norm_ans(o.get("value")), _norm_ans(o.get("label"))):
            return str(o.get("value"))
    m = re.match(r"^(?:选项\s*)?(\d+)\s*[.、)）]\s*(.+)$", s)
    if m:
        n = int(m.group(1))
        if 1 <= n <= len(opts):
            rest = _norm_ans(m.group(2))
            o = opts[n - 1]
            if rest and rest in (_norm_ans(o.get("value")), _norm_ans(o.get("label"))):
                return str(o.get("value"))
    return None


def _field_hint(f):
    """单个字段的作答说明（按 type；带 options 的 string 也有专门说明）。"""
    t = f.get("type")
    opts = list(f.get("options") or [])
    custom = bool(f.get("custom"))
    if t == "boolean":
        return "回复 是 或 否"
    if t == "number":
        return "回复一个数字（可带小数）"
    if t == "integer":
        return "回复一个整数"
    if t == "multiselect":
        if not opts:
            return "多选（无选项，回复文字）"
        s = "多选：回复选项编号（多个用逗号分隔，如：1,3）"
        if custom:
            s += "，也可直接输入文字"
        return s
    if t == "string":
        if opts:
            s = f"回复编号 1–{len(opts)} 选一项，或直接回复选项文字"
            if custom:
                s += "（也可以输入其它文字作为自定义答案）"
            return s
        return "直接回复文本"
    if t == "external":
        return "直接回复链接/URL"
    return None    # 未知类型

def format_form_message(form):
    """把 Form.Info 渲染成 Telegram 提问消息。

    2026-12-21：opencode 的 question 工具把每个问题做成 type=string/
    multiselect + options[{value,label,description}] + custom:true 的字段
    （title=短标题，description=问题原文）。旧版只显示标题和「直接回复文本」，
    选项和问题原文全丢了；现在逐字段显示 description 与编号选项。
    """
    fields = _visible_fields(form)
    lines = [f"📋 opencode 需要你填一张表单：**{form.get('title') or '(无标题)'}**"]
    if not fields:
        lines.append("（无可见字段——回复任意内容即视为提交。）")
        return "\n".join(lines)
    unsupported = []
    if len(fields) > 1:
        lines.append(f"共 {len(fields)} 个字段。请用**一条消息**作答："
                     "每行一个「编号. 答案」（如「1. 2」），或「字段名=值」。")
    for i, f in enumerate(fields, 1):
        name = str(f.get("title") or f.get("key") or "?")
        opt = "" if f.get("required", True) else "（可不答）"
        hint = _field_hint(f)
        if hint is None:
            unsupported.append(name)
            hint = "回复任意文字（该类型暂由人工处理）"
        # 单字段不编号（编号只用于多字段时指定答哪一题）
        head = f"{i}. {name}{opt}" if len(fields) > 1 else f"{name}{opt}"
        lines.append(head)
        desc = str(f.get("description") or "").strip()
        if desc:
            for dl in desc.splitlines():
                lines.append(f"   {dl}".rstrip())
        opts = list(f.get("options") or [])
        if opts:
            lines.append("   选项：")
            for j, o in enumerate(opts, 1):
                s = f"   {j}. {_opt_label(o)}"
                od = str(o.get("description") or "").strip()
                if od:
                    s += f" — {od}"
                lines.append(s)
        lines.append(f"   → {hint}")
    lines.append("直接回复这一条消息即可提交。")
    if unsupported:
        lines.append(f"⚠️ 注意：{','.join(unsupported)} 字段类型暂不支持自动解析。")
    return "\n".join(lines)

def _parse_one_field(f, raw):
    """单个字段的一个答案 token → (value, err)。raw 已 strip。"""
    t = f.get("type")
    opts = list(f.get("options") or [])
    custom = bool(f.get("custom"))
    if t in ("string", "external"):
        if opts:
            hit = _match_option(opts, raw)
            if hit is not None:
                return hit, None
            if custom:
                return raw, None       # 不在选项里：当作自定义答案原样提交
            return None, (f"「{raw}」不在选项里（可选：{_options_help(opts)}）")
        return raw, None
    if t == "boolean":
        low = raw.lower()
        if low in ("是", "yes", "true", "y", "1"):
            return True, None
        if low in ("否", "no", "false", "n", "0"):
            return False, None
        return None, f"「{raw}」不是 是/否"
    if t == "number":
        try:
            return float(raw), None
        except ValueError:
            return None, f"「{raw}」不是数字"
    if t == "integer":
        try:
            return int(raw), None
        except ValueError:
            return None, f"「{raw}」不是整数"
    if t == "multiselect":
        if not opts:
            return raw, None
        picked = []
        for tok in re.split(r"[,，、\s]+", raw):
            if not tok:
                continue
            hit = _match_option(opts, tok)
            if hit is None:
                if custom:
                    hit = tok          # custom：自定义项原样收下
                else:
                    return None, (f"「{tok}」不在选项里（可选："
                                  + _options_help(opts) + "）")
            if hit not in picked:
                picked.append(hit)
        if picked:
            return picked, None
        return None, "多选至少选一项"
    return None, f"字段类型 {t} 暂不支持"

def parse_form_answer(fields, text):
    """把用户一条消息解析成 {"answer": {字段 key: 值}}。

    单字段：整条消息就是该字段的答案（可带「字段名=」前缀）。
    多字段：按行（或分号）拆分，每段依次尝试：
      1. 「编号. 答案」（编号 = 字段序号，如「1. 2」）→ 第 N 个字段
      2. 「字段名=值 / 字段名：值」（认字段 key 或标题）
      3. 其余当作「裸答案」：若数量恰好等于还没答的字段数，按字段顺序认领
         （只剩一个字段没答时，所有裸答案拼给它）
    返回 (answer_dict, err)；err 非空时 answer 为 None，调用方提示重答。
    """
    fields = _visible_fields({"fields": fields})
    if not fields:
        return {}, None            # 无可见字段：任意内容即可
    text = (text or "").strip()
    if len(fields) == 1:
        f0 = fields[0]
        raw = text
        # 用户可能带上「字段名=」前缀（单字段时非必需），匹配则剥掉
        m1 = re.match(r"([^=：:]{1,60})[=：:]\s*(.*)$", text)
        if m1 and m1.group(1).strip() in (str(f0.get("key")), str(f0.get("title"))):
            raw = m1.group(2).strip()
        v, err = _parse_one_field(f0, raw)
        if err:
            return None, f"字段「{f0.get('title') or f0.get('key')}」{err}"
        return {f0.get("key"): v}, None
    answer, seen, loose = {}, set(), []
    for seg in re.split(r"[;；\n]+", text):
        seg = seg.strip()
        if not seg:
            continue
        mn = re.match(r"(\d+)\s*[.、)）:：]\s*(.*)$", seg)
        if mn and 1 <= int(mn.group(1)) <= len(fields):
            n = int(mn.group(1))
            f = fields[n - 1]
            raw = mn.group(2).strip()
            if f["key"] in seen:
                return None, f"第 {n} 个字段重复作答了"
            if not raw and not f.get("required", True):
                seen.add(f["key"])
                continue
            v, err = _parse_one_field(f, raw)
            if err:
                return None, f"字段「{f.get('title') or f.get('key')}」{err}"
            answer[f["key"]] = v
            seen.add(f["key"])
            continue
        m = re.match(r"([^=：:]{1,60})[=：:]\s*(.*)$", seg)
        f = None
        key = ""
        if m:
            key = m.group(1).strip()
            for x in fields:
                if key == str(x.get("key")) or key == str(x.get("title")):
                    f = x
                    break
        if f is not None:
            if f["key"] in seen:
                continue
            raw = m.group(2).strip()
            if not raw and not f.get("required", True):
                seen.add(f["key"])      # 可选项留空 = 跳过（不进 answer）
                continue
            v, err = _parse_one_field(f, raw)
            if err:
                return None, f"字段「{key}」{err}"
            answer[f["key"]] = v
            seen.add(f["key"])
            continue
        loose.append(seg)
    rest = [x for x in fields if x["key"] not in seen]
    if loose:
        if len(loose) == len(rest):
            pairs = zip(rest, loose)
            for f, seg in pairs:
                v, err = _parse_one_field(f, seg)
                if err:
                    return None, f"字段「{f.get('title') or f.get('key')}」{err}"
                answer[f["key"]] = v
                seen.add(f["key"])
        elif len(rest) == 1:
            f = rest[0]
            v, err = _parse_one_field(f, "；".join(loose))
            if err:
                return None, f"字段「{f.get('title') or f.get('key')}」{err}"
            answer[f["key"]] = v
            seen.add(f["key"])
        else:
            return None, (f"「{loose[0][:30]}」看不懂；请每行一个「编号. 答案」"
                          "（如「1. 2」）或「字段名=值」")
    missing = [str(x.get("title") or x.get("key")) for x in fields
               if x.get("required", True) and x["key"] not in seen]
    if missing:
        return None, f"还缺必填字段：{'、'.join(missing)}"
    return answer, None

def attachment_allowed(path, roots=ATTACH_ALLOWED_ROOTS):
    """出站附件路径白名单校验：resolve 后必须落在允许根内。

    防止把凭据/配置等敏感文件（session、~/.config、/etc 等，
    它们本就不在白名单根下）当附件发出去；越界返回 False（调用方记日志跳过）。
    """
    try:
        rp = Path(path).resolve()
        return any(rp == Path(r) or rp.is_relative_to(Path(r)) for r in roots)
    except (OSError, ValueError, RuntimeError):
        return False

def _bound_set(s, cap):
    """长期集合有界：超限丢最旧一半（保序尽力，防无限增长）。"""
    if len(s) > cap:
        for k in list(s)[:len(s) - cap // 2]:
            s.discard(k)

def _bound_dict(d, cap):
    """同 _bound_set，dict 版（按插入序丢最旧一半）。"""
    if len(d) > cap:
        for k in list(d)[:len(d) - cap // 2]:
            d.pop(k, None)

# 权限裁决：Assistant 回复的解析（2026-12-22 用户新决定——日常决定全交 Assistant，
# 重大决定/严重错误才推用户）。约定第一行决策词，大小写不敏感：
#   allow once / allow always / deny / escalate[: 原因]
# 容错别名：once / always / allow（→once）/ reject（→deny）。解析不了返回
# None（调用方按 fail-closed 默认拒绝 + 聊天告警处理，绝不放行也不悬挂）。
_PERM_DECISION_RE = [
    ("escalate", re.compile(r"^escalate\b")),
    ("always", re.compile(r"^(?:allow\s+always|always)\b")),
    ("once", re.compile(r"^(?:allow\s+once|once|allow)\b")),
    ("deny", re.compile(r"^(?:deny|reject)\b")),
]

def parse_perm_decision(text):
    """Assistant/用户的权限裁决文本 -> (kind, reason) 或 None。

    kind ∈ once / always / deny / escalate；reason 为一行内冒号后的说明或
    后续行的附注（仅 escalate 展示、其余只进日志）。第一行不是约定决策词
    （含空文本）一律 None——宁拒绝不猜测。匹配顺序 escalate > always >
    once > deny（防裸 allow 抢先吞掉 allow always）。
    """
    if not text:
        return None
    lines = [ln.strip() for ln in str(text).strip().splitlines() if ln.strip()]
    if not lines:
        return None
    first = lines[0].lower()
    for kind, rx in _PERM_DECISION_RE:
        if rx.match(first):
            reason = ""
            for sep in (":", "："):
                if sep in lines[0]:
                    reason = lines[0].split(sep, 1)[1].strip()
                    break
            if not reason and len(lines) > 1:
                reason = lines[1][:200]
            return (kind, reason)
    return None

# 高危动作提示（可选、非强制）：action/resources 命中明显 T3 级模式时在裁决
# prompt 里提醒 Assistant「多半应 escalate」。宁可漏报不误报，只放最典型的。
_PERM_HIGHRISK_RE = re.compile(
    r"(?:rm\s+-rf\s|mkfs|\bdd\b|\bshutdown\b|\breboot\b|\bsudo\b"
    r"|git\s+push\s+.*--force|:\(\)\s*\{.*\};\s*:"
    r"|/etc/|/boot/|/sys/|\bmkswap\b|\bsystemctl\s+(?:poweroff|halt)\b)",
    re.IGNORECASE)

def _perm_highrisk_hint(r):
    """高危模式命中 -> 给 Assistant 的一行提醒；未命中返回空串。"""
    res = r.get("resources") or []
    hay = " ".join(str(x) for x in res)
    hit = _PERM_HIGHRISK_RE.search(hay) or _PERM_HIGHRISK_RE.search(
        str(r.get("action") or ""))
    if not hit:
        return ""
    return ("⚠️ 提示：该请求看起来命中高危模式"
            f"（{hit.group(0).strip()[:60]}）。除非你明确确认安全，"
            "多半应该 escalate 转给用户裁决。\n")


def extract_local_images(text):
    """兼容包装（旧调用方）：只取图片部分。"""
    images, _docs, rest = extract_local_files(text)
    return images, rest


# ---------- 引用（quote）双向支持（2026-12-21）：纯函数 ----------

def _norm_quote_snippet(s):
    """片段/日志文本规范化：去全部空白 + 小写（中文不受影响，英文大小写不敏感）。"""
    return re.sub(r"\s+", "", str(s or "")).lower()


def format_quote_block(info, max_chars=QUOTE_MAX_CHARS):
    """入站引用 info（channel.get_quote 返回）→ prompt 前缀块。

    info: {"name": str, "text": str}——text 为空表示通道确认是引用回复但
    取不到原文（用占位文案）；name 可能为空（发送者信息一并取不到）。
    媒体类被引用消息 text 形如 "[图片] caption" / "[文件：x.pdf]"（通道拼好）。
    超长截断并注明原文总长度（用户要求「给出明确长度」）。
    """
    name = str((info or {}).get("name") or "").strip()
    text = str((info or {}).get("text") or "").strip()
    if len(text) > max_chars:
        text = text[:max_chars] + f"…（原文共 {len(text)} 字，超出部分已截断）"
    elif not text:
        text = QUOTE_UNREADABLE
    head = (f"[用户引用了 {name} 的这条消息]" if name
            else "[用户引用了一条消息]")
    return f"{head}\n{text}"


def parse_quote_directive(text):
    """解析回复开头的 [[quote: 片段]] 改指指令行。

    只看**第一个非空行**，且必须整行匹配（quote 大小写不敏感）；命中则该行
    从显示文本移除，其余行原样保留（含缩进——不能破坏后续代码块）。
    返回 (snippet, cleaned, matched)：
    - matched=False：开头不是指令行 → (None, 原文, False)，文本原样返回；
    - matched=True：snippet 为指令里的片段（可能为空/过短——由
      Bridge._resolve_quote_target 判无效并退回不引用）；cleaned 为
      去掉指令行后的显示文本（可能为空=只剩附件）。
    """
    text = text or ""
    lines = text.splitlines()
    i = 0
    while i < len(lines) and not lines[i].strip():
        i += 1
    if i >= len(lines):
        return None, text, False
    m = QUOTE_DIRECTIVE_RE.match(lines[i])
    if not m:
        return None, text, False
    rest = "\n".join(lines[i + 1:]).strip("\n")
    return m.group(1).strip(), rest, True


class Bridge:
    def __init__(self, channel, oc_client, notify_mod, profile=None):
        self.ch = channel
        self.oc = oc_client
        self.notify = notify_mod
        self.queue = asyncio.Queue()
        self.stop_seq = 0
        self.current_sid = None          # 正在跑 turn 的 session（/stop 用）
        self.worker_task = None
        self._perm_task = None           # 常驻权限/表单轮询任务（start() 起，main 停机时取消）
        self._perm_adj_task = None       # 进行中的单条裁决任务（同一时刻至多一个）
        self._perm_adj_rid = None         # 该裁决任务对应的 requestID
        self._perm_warned = set()        # 无关会话的权限请求只告警一次
        self._perm_escalated = set()      # 已推聊天告警过的 requestID（裁决/放行失败，同 rid 只推一次）
        self._perm_reqs = {}             # rid -> 请求原文（已发现未决：排队/裁决中/升级等用户）
        self._perm_queue = []            # 待裁决 rid FIFO（Assistant 忙时排队，空闲由泵取出）
        self._perm_terminal = set()      # 已处理完（答复/拒绝/放弃）的 rid，重复轮询不再碰
        self._perm_user = None           # 升级给用户的单等待槽 {rid, sid, request, at}
        self._form_ask_failures = {}     # fid -> 连续发送失败次数（上限后放弃重问，防刷屏）
        self._child_cache = {}           # sid -> 拥有它的 Bridge 实例或 None（parentID 链判定，带缓存）
        self._profile = profile or {}    # profile 覆盖值（profiles.core_overrides；None=离线测试）
        self.state = load_json(self.cfg("MAIN_STATE_PATH"), {}) or {}
        self.state.setdefault("id", None)
        # 2026-12-22：本实例的主会话/extra session 都是「桥接根」，进跨实例
        # 注册表（_bridge_tree_owner 据此判定树归属）。
        # ensure_main_session / new_main_session / _ensure_extra_session 会维护。
        if self.state.get("id"):
            _BRIDGE_ROOTS[self.state["id"]] = self
        self.state.setdefault("history", [])      # 历代旧主会话 id（向后兼容保留）
        self.state.setdefault("created_at", None)
        self.state.setdefault("last_activity", None)
        # 2026-12 起 /new 的存档明细：[{id, summary_file, at, summary_ok, deleted}]
        self.state.setdefault("archives", [])
        self._cleanup_tasks = set()               # 斜杠命令延时删除任务
        self.goal = load_json(self.cfg("GOAL_STATE_PATH"), {}) or {}   # 目标模式（state/goal.json）
        self._goal_armed = None      # 待跑的下一轮 goal_id（队列空时 worker 触发）
        # 每日自动 compact：首次见到该字段时初始化为「今天」——首次启动不立刻压，
        # 保证次日 00:00 UTC 一定触发；失败计数按天存，防无限重试
        if "last_compact_date" not in self.state:
            self.state["last_compact_date"] = time.strftime("%Y-%m-%d", time.gmtime())
            self.state["compact_fail_date"] = None
            self.state["compact_fail_count"] = 0
            self.save_state()
            log(f"daily compact: initialized at {self.state['last_compact_date']} "
                f"(first start, no immediate compact)")
        self.state.setdefault("last_compact_date", None)
        self.state.setdefault("compact_fail_date", None)
        self.state.setdefault("compact_fail_count", 0)
        self._compact_task = None    # 进行中的每日 compact 任务（防重复起）
        self._compact_defer_log = None   # busy 推迟日志按天去重
        self._quiet_outbox = None    # 惰性加载的静音回复暂存
        self._outbox_flush_pending = False  # 出箱 marker 是否已在队列里
        # 入站可靠性（2026-12-20 reviewfix）：处理完成 ack 回调（main 注入，
        # 推进持久化 inbox 游标/删待处理记录）；worker 每处理完一项调用一次。
        self.ack = None
        # 变更命令互斥（/new /reload /restart /goal）；/stop 不走这把锁
        self._change_lock = asyncio.Lock()
        self._worker_paused = False      # 变更临界区：暂停 worker 出队
        self._worker_resume = asyncio.Event()
        self._inflight = 0              # worker 正在处理的一项（临界区等它归零）
        # 相册（grouped_id）聚合缓冲：gid -> {"msgs": [m,...], "first": ts, "deadline": ts}
        self._album_buf = {}
        # gid -> 本组 flush 定时任务（按组隔离：两组相册在窗口内交叠时，
        # 不能让 B 组的到达 cancel 掉 A 组还没到点的 flush——那会让 A 组
        # 永远留在 buf/pending 里不 ack，游标冻住整个聊天）
        self._album_tasks = {}
        self._child_cap = 2000           # _child_cache 容量上限（防无限增长）
        # form 问答（2026-12-20）：已提示过的 form id（防重复发）；等待中的 form
        self._form_notified = set()
        self._form_pending = None
        self._form_sid = None            # 等待中的 form 属于哪个 session（多 agent 用）
        self._form_cache = {}            # fid -> Form.Info（提示时缓存字段定义）
        # 按发送者映射的非主 agent 独立会话（2026-12-21）：
        # {str(sender_id): {"id": sid, "agent": agent, "name": ..., "created_at": ...}}
        # 持久化在 main.json；404 重建（_ensure_extra_session）
        self.state.setdefault("extra_sessions", {})
        # 后台任务续写回复补漏水位（2026-12-21 bug 1）：{sid: 消息 id}——
        # 该消息之前的内容都已被各自的收集路径处理过（已发或明确跳过）。
        # 2026-12-21 晚起持久化在 state["cont_marks"]（main.json）：重启
        # 不再把水位重置到「现在」——停机窗口里落下的续写回复重启后照常
        # 补发（实测 14:50 重启把 pending 的「复跑全绿」报告一起带走）；
        # 无持久化水位的新会话仍「首见=最新消息」（不回放历史）。
        # _cont_locks：60s 周期补漏与 chat 路径 _deliver_pending_before_prompt
        # 的互斥锁——两条路径按同一水位各扫一遍会重复送达同一份文本。
        # 2026-12-22 改为**按 sid 分锁**（_cont_lock_for）：旧全局单锁会把
        # 一个 extra session 的续写发送（锁内等网络）卡住其它发送者的 chat。
        self._cont_mark = dict(self.state.get("cont_marks") or {})
        self._cont_locks = {}       # sid -> asyncio.Lock（惰性创建）
        # 引用（2026-12-21）：出站改指目标缓存 chat_key -> [{"ref","text","at"}]
        # （时间升序）。记录的是真正送达 opencode 的 prompt 全文（含引用块与
        # 文件路径引用），模型可从中逐字复制片段来改指。仅内存、重启即失
        # （丢失后改指找不到目标 → 退回不引用，默认引用不受影响）。
        self._quote_log = {}

    def cfg(self, name):
        """profile 覆盖值优先，否则落到模块级默认（模块默认可被测试 monkeypatch）。"""
        if self._profile and name in self._profile:
            return self._profile[name]
        return globals()[name]

    def attach_allowed(self, path):
        """出站附件白名单（roots 可被 profile 覆盖，profile 会补进本实例媒体目录）。"""
        return attachment_allowed(path, roots=self.cfg("ATTACH_ALLOWED_ROOTS"))

    def _send_ctx(self, sender_key):
        """出站发送目标绑定（后台续写补漏用）：sender_key 非 None 且通道支持
        target_context 时返回绑定该发送者的 ctx，否则空 ctx（chat 路径本就
        在发送者上下文里，传 None 即可）。"""
        if sender_key is None:
            return contextlib.nullcontext()
        ctx = getattr(self.ch, "target_context", None)
        if ctx is None:
            return contextlib.nullcontext()
        return ctx(sender_key)

    async def _deliver_outbound_attachments(self, body, *, reply_to=None,
                                            sender_key=None):
        """出站附件处理公共段（chat 与后台续写共用；2026-12-22 修复「续写
        回复里的本地附件没被发出去」——旧续写路径直接 ch.send(body)，不做
        附件提取）：extract_inline_blocks → attach_allowed 过滤 →
        send_documents → 图片 send_inline。

        只发附件、不发剩余纯文本——返回 (text, inline_done)：
        - text：去掉附件标记后的纯文本（可能为空）；
        - inline_done：True = 有内联图片且 send_inline 已把图文发出（或其
          失败后已回退发了文本），调用方不再发文本。
        附件/图片发送失败记日志不致命、文本照发（同原 chat 语义）；
        sender_key 非 None 时整个发送序列绑定该发送者（extra session 定向）。
        """
        blocks, docs = extract_inline_blocks(body)
        blocks = [(k, v) for (k, v) in blocks
                  if k == "text" or self.attach_allowed(v)]
        docs = [x for x in docs if self.attach_allowed(x)]
        has_image = any(k == "image" for k, _ in blocks)
        text = "\n\n".join(v for k, v in blocks if k == "text").strip()
        if not docs and not has_image:
            # 纯文本：不进发送上下文（剩余文本由调用方按各自路径发）
            return text, False
        with self._send_ctx(sender_key):
            if docs:
                try:
                    ids = await self.ch.send_documents(docs)
                    if not ids:
                        log(f"send_documents returned no ids for "
                            f"{len(docs)} path(s)")
                        await self.ch.send(ATTACH_FAIL_HINT, reply_to=reply_to)
                except Exception as e:  # noqa: BLE001
                    log(f"send_documents failed (non-fatal, text still sent): {e}")
            if has_image:
                try:
                    ids = await self.ch.send_inline(blocks, reply_to=reply_to)
                    if not ids:
                        log(f"send_inline returned no ids for inline reply")
                        await self.ch.send(ATTACH_FAIL_HINT, reply_to=reply_to)
                except Exception as e:  # noqa: BLE001
                    log(f"send_inline failed (non-fatal): {e}")
                    if text:
                        try:
                            await self.ch.send(text, reply_to=reply_to)
                        except Exception:  # noqa: BLE001
                            pass
                return text, True
        return text, False

    async def _send_outbound_text(self, text, *, reply_to=None,
                                  sender_key=None, voice_vid=None):
        """出站纯文本发送公共段（chat 主回复 / 周期补漏 / pre-prompt 补交付
        共用；2026-12-22 语音输出接入后保证三路 [[voice]] 标记行为一致）：

        - voice_vid 非 None（回复开头带 [[voice[:音色]] 标记，调用方已洗净
          文本）→ 先试 ext.send_voice；True = 已发语音即完成；False/异常 →
          回退发洗净文本（标记行绝不外发）。
        - voice_vid None → 与旧路径完全一致，直接发文本。
        水位/幂等/去重不在本段（调用方各自推进；发送失败由调用方兜日志）。
        sender_key 非 None 时发送序列绑定该发送者（与 ch.send 同 _send_ctx）。
        """
        with self._send_ctx(sender_key):
            if voice_vid and ext_mod.EXT_ENABLED["voice_out"]:
                # 语音回复期间把「输入状态」换成「录音中」（TG RecordAudio），
                # 发完（或回退文字）切回 typing。
                set_ta = getattr(self.ch, "set_typing_action", None)
                if set_ta is not None:
                    try:
                        await set_ta("record")
                    except Exception as e:  # noqa: BLE001
                        log(f"set_typing_action(record) failed (non-fatal): {e}")
                try:
                    done = await ext_mod.send_voice(self.ch, reply_to, text,
                                                    voice_id=voice_vid)
                except Exception as e:  # noqa: BLE001
                    done = False
                    log(f"ext send_voice failed (non-fatal, text fallback): {e}")
                if set_ta is not None:
                    try:
                        await set_ta("typing")
                    except Exception as e:  # noqa: BLE001
                        log(f"set_typing_action(typing) failed (non-fatal): {e}")
                if done:
                    return
            if not (text or "").strip():
                log("outbound voice-marker reply had no text; nothing sent")
                return
            await self.ch.send(text, reply_to=reply_to)

    # ---------- 按发送者映射 agent（channel 无该接口时返回 None） ----------
    def _sender_agent(self, m):
        """发送者映射的 agent；无映射/映射 MAIN_AGENT/通道不支持 → None
        （None = 默认主会话路径）。"""
        fn = getattr(self.ch, "agent_for", None)
        if fn is None:
            return None
        try:
            return fn(m) or None
        except Exception as e:  # noqa: BLE001
            log(f"agent_for failed (treat as default): {e}")
            return None

    async def _ensure_extra_session(self, sender_id, agent):
        """非主 agent 发送者的独立会话：持久化在 state["extra_sessions"]，
        首次用（或会话 404）时 create_session（**不传 model**——让 agent 配置
        的模型生效）；其它错误（5xx/连接）原样抛给调用方。"""
        key = str(int(sender_id or 0))
        es = self.state.setdefault("extra_sessions", {})
        ent = es.get(key)
        if ent and ent.get("id"):
            sid = ent["id"]
            try:
                await self.oc.get_session(sid)
                _BRIDGE_ROOTS[sid] = self
                return sid
            except oc_mod.OCError as e:
                if e.status != 404:
                    raise
                log(f"extra session {sid} (sender {key}) gone, recreating")
                _BRIDGE_ROOTS.pop(sid, None)
        name = ""
        nfn = getattr(self.ch, "user_name", None)
        if nfn is not None:
            try:
                name = str(nfn(sender_id) or "")
            except Exception:  # noqa: BLE001
                name = ""
        title = (str(self.cfg("MAIN_TITLE")).removesuffix(" main")
                 + f" extra {name or key}")
        info = await self.oc.create_session(
            title=title, directory=MAIN_DIRECTORY, agent=agent)
        es[key] = {"id": info["id"], "agent": agent, "name": name,
                   "created_at": time.time()}
        _BRIDGE_ROOTS[info["id"]] = self
        self.save_state()
        log(f"extra session created: sender={key} agent={agent} "
            f"sid={info['id']}")
        # 首次建会话：把最近 200 条聊天记录作为背景塞进 inbox
        # （resume=False：不启动 turn、不产生回复；下次用户消息时一起送达）
        try:
            await self._inject_sender_history(sender_id, info["id"])
        except Exception as e:  # noqa: BLE001
            log(f"inject history to extra session failed (non-fatal): {e}")
        return info["id"]

    async def _inject_sender_history(self, sender_id, sid):
        """把最近 200 条聊天记录以 resume=False 塞进 sid 的 inbox。"""
        fn = getattr(self.ch, "history_context_text", None)
        if fn is None:
            return
        uid = int(sender_id or 0)
        text = await fn(uid, 200)
        if not text:
            return
        idem = (f"{self.cfg('IDEM_PREFIX')}hist_{uid}_{int(time.time() * 1000)}")
        await self.oc.prompt(sid, text, idem_id=idem, delivery="queue",
                             resume=False)
        log(f"injected recent chat history (200 msgs) into extra session "
            f"sender={uid} sid={sid}")

    async def _resolve_sender_sid(self, m):
        """消息 → 目标 session id：默认发送者走主会话；映射到非主 agent 的
        走该发送者的 extra session（按需创建/重建）。"""
        agent = self._sender_agent(m)
        if not agent or agent == MAIN_AGENT:
            return self.state["id"]
        return await self._ensure_extra_session(
            getattr(m, "sender_id", None), agent)


    # ---------- 后台任务续写回复补漏（2026-12-21 bug 1） ----------
    async def check_background_replies(self):
        """60s 周期补漏：子代理 / 后台 shell 完成后的续写回复送达聊天。

        opencode 在后台任务完成时向父会话注入 synthetic 消息
        （<background-result>，metadata.source=subagent/shell）并触发一轮
        **没有桥接 prompt** 的续写 turn；reply_after 只锚定桥接 prompt
        （IDEM_PREFIX 前缀的 user 消息），这轮回复没人收集也不发聊天
        （2026-12-21 用户报告：子代理完成后要再发一条消息才被唤起，
        实测 13:45/13:48 两次续写回复均未送达）。

        扫描主会话 + extra session：水位 _cont_mark[sid] 之后到下一条桥接
        prompt 之间的 assistant 文本，段内只要有 subagent/shell 的 synthetic
        在前就补发（分片由通道自己切）。桥接 prompt 自己的 turn
        （chat/ntf/goal/summary）由各自路径收集，这里只跨过不重发；turn
        没跑完（消息里还没有它的 idle）就整轮放弃等下个周期。其它来源的
        文本（compact 总结等）一律不补发（保守，宁可漏发不误发）。
        """
        sids = [(self.state.get("id"), None)]
        for key, ent in (self.state.get("extra_sessions") or {}).items():
            if isinstance(ent, dict) and ent.get("id"):
                sids.append((ent["id"], key))
        for sid, sender_key in sids:
            if not sid:
                continue
            try:
                await self._check_background_replies_sid(sid, sender_key)
            except Exception as e:  # noqa: BLE001
                log(f"background reply check failed sid={str(sid)[:14]}… "
                    f"(non-fatal): {e}")

    async def _check_background_replies_sid(self, sid, sender_key=None):
        """单个会话的续写补漏；异常由调用方兜住（周期不中断）。

        2026-12-21 晚 bug 2：扫描+交付+水位提交整体包进 per-sid 锁——
        chat 路径（_deliver_pending_before_prompt）可能在本周期扫描的
        同一窗口并发做同样的事，不互斥会按同一水位重复送达。

        2026-12-22 竞态修复（reviewfix）：get_messages 快照在锁外取。
        旧实现进锁后直接读当前水位并按**旧快照**定位——若取快照期间
        chat 路径已交付并把水位推到快照外的新位置，旧快照里 idx=None
        会把水位 reset 回旧快照末尾（水位回退），下一轮重扫窗口把已
        交付的续写再发一遍。修法：取快照前记下水位版本 mark0，进锁后
        水位 ≠ mark0（被人推进过）→ 整轮丢弃本次快照（不 reset、不写
        水位、不发），等下个周期按新水位重来。首见/idx-None 的写水位
        同样在锁内版本校验之后，绝不按陈旧快照 reset。
        """
        prefix = self.cfg("IDEM_PREFIX")
        mark0 = self._cont_mark.get(sid)   # 快照前水位版本（锁内校验用）
        try:
            busy, _ = await self.oc.is_busy(sid)
        except oc_mod.OCError:
            return                     # 服务不稳本轮跳过，下个周期再试
        if busy:
            return                     # 有 turn 在跑：等它结束（正常路径/下轮）
        try:
            msgs = await self.oc.get_messages(sid)
        except oc_mod.OCError:
            return
        if not msgs:
            return
        async with self._cont_lock_for(sid):
            if self._cont_mark.get(sid) != mark0:
                # 取快照期间水位被推进（chat 交付/另一路周期）：快照已陈旧
                log(f"background reply snapshot stale sid={str(sid)[:14]}…, "
                    f"dropping this cycle (watermark moved while fetching)")
                return
            mark = mark0
            if mark is None:
                # 首见（无持久化水位的新会话）：从「现在」开始，绝不回放历史
                self._set_cont_mark(sid, msgs[-1].get("id"))
                return
            idx = next((i for i, m in enumerate(msgs)
                        if m.get("id") == mark), None)
            if idx is None:
                # 版本校验已保证水位就是 mark0 且快照取自其后；还找不到
                # = 真正滑出窗口（水位处的消息被服务端清出 200 条窗口）
                log(f"background reply mark out of window "
                    f"sid={str(sid)[:14]}…, reset to latest (no replay)")
                self._set_cont_mark(sid, msgs[-1].get("id"))
                return
            texts, new_mark = self._scan_background_replies(msgs, idx, prefix)
            if new_mark is not None:
                self._set_cont_mark(sid, new_mark)
            body = "\n\n".join(t for t in texts if t).strip()
            if not body:
                return
            # [[voice]] 标记（2026-12-22）：与 chat 主回复同语义（洗净后再进
            # 出口，失败回退发洗净文本），见 _send_outbound_text。
            body, voice_vid = ext_mod.parse_voice_marker(body)
            body, _ = ext_mod.parse_text_opt_out(body)
            if not body.strip():
                return
            log(f"background continuation reply -> chat: sid={str(sid)[:14]}… "
                f"text_len={len(body)}")
            try:
                # 2026-12-22：续写回复同样做出站附件处理（与 chat 路径共用
                # _deliver_outbound_attachments；修复续写里 markdown 文档链接/
                # 图片没被发出去）。水位已在此前推进，发送失败只记日志不重试。
                text, inline_done = await self._deliver_outbound_attachments(
                    body, sender_key=sender_key)
                if not inline_done and text:
                    await self._send_outbound_text(
                        text, sender_key=sender_key, voice_vid=voice_vid)
            except Exception as e:  # noqa: BLE001
                # 发送失败同 chat 路径语义：记日志不重试（水位已过，不重复发）
                log(f"background continuation send failed (non-fatal): {e}")
                return
        self.state["last_activity"] = time.time()
        self.save_state()

    def _cont_lock_for(self, sid):
        """该 session 的续写水位锁（按 sid 分锁、惰性创建）。

        2026-12-22：旧实现是全局单锁——一个 extra session 的续写发送在
        锁内等网络（慢/超时/多分片）会卡住其它发送者的 chat 路径
        （_deliver_pending_before_prompt 排队等锁）。锁的互斥语义只需要
        覆盖「同一 session 的水位窗口」，按 sid 分锁即可。"""
        lock = self._cont_locks.get(sid)
        if lock is None:
            lock = self._cont_locks[sid] = asyncio.Lock()
        return lock

    def _set_cont_mark(self, sid, mid):
        """续写水位写入 + 持久化（state["cont_marks"] → main.json）。

        与水位语义绑定：水位之前=已处理（已发或明确跳过），水位推进必须
        落盘——否则重启回退到旧水位会把已发文本再发一遍，或（旧行为：
        重置到最新）把停机窗口里落下的续写回复永久吞掉。"""
        self._cont_mark[sid] = mid
        self.state["cont_marks"] = dict(self._cont_mark)
        self.save_state()

    async def _deliver_pending_before_prompt(self, sid, msgs, idem):
        """chat 路径在提交水位前，先送达本 prompt 之前未补发的续写回复。

        2026-12-21 晚 bug 2 的主修复：60s 补漏有最长一个周期的滞后，
        用户在这个窗口里发来新消息时，旧实现把水位直接跳到 msgs[-1]，
        窗口里还没送达的续写文本连同水位一起被跳过——永久丢失（实测
        13:48 的「看门狗已上线」与 14:50 的「复跑全绿」两次报告均如此）。
        这里按水位做**有界扫描**（停点=本次 prompt 的 user 消息；该消息
        已在会话里=排队语义保证它前面的段已被服务端收口，缺的 idle 由
        停点交付补上）：有文本就先发（顺序在本轮回复之前，与发生顺序
        一致），没有就不动。水位最终仍推进到 msgs[-1]（本轮回复归
        reply_after；「提交最新一条」防后续段双发的原设计不变——若恰有
        续写 turn 紧接着开跑，扫描侧会回看水位判定自己已开段，尾部不丢）。
        与周期补漏共用 per-sid 锁（_cont_lock_for）。

        2026-12-22 竞态修复（reviewfix）：水位读取/定位/提交全部挪进
        锁内，并做快照版本校验——进锁前先记 mark0，锁内当前水位 ≠ mark0
        说明等锁的空档周期补漏已推进过水位（窗口归它），本次不再按旧
        快照交付/写水位，防重复送达。首见/idx-None 的写水位同样只在
        版本一致时进行，绝不按陈旧快照 reset。
        """
        if not msgs:
            return
        prefix = self.cfg("IDEM_PREFIX")
        mark0 = self._cont_mark.get(sid)   # 进锁前水位版本（锁内校验用）
        stop = next((i for i, m in enumerate(msgs)
                     if m.get("type") == "user" and m.get("id") == idem), None)
        async with self._cont_lock_for(sid):
            if self._cont_mark.get(sid) != mark0:
                # 等锁期间周期补漏推进过水位：本窗口归它，别按旧快照重复交付
                return
            mark = mark0
            if mark is None:
                # 首见（无持久化水位的新会话）：从「现在」开始，不回放
                self._set_cont_mark(sid, msgs[-1].get("id"))
                return
            idx = next((i for i, m in enumerate(msgs)
                        if m.get("id") == mark), None)
            if idx is None:
                log(f"background reply mark out of window sid={str(sid)[:14]}…, "
                    f"reset to latest (no replay)")
                self._set_cont_mark(sid, msgs[-1].get("id"))
                return
            if stop is None or stop <= idx:
                # 本次 prompt 不在窗口里（罕见：窗口滑过/服务端未入列）：
                # 维持旧行为只推水位，不猜
                self._set_cont_mark(sid, msgs[-1].get("id"))
                return
            texts, _new_mark = self._scan_background_replies(
                msgs, idx, prefix, stop_idx=stop)
            self._set_cont_mark(sid, msgs[-1].get("id"))
            body = "\n\n".join(t for t in texts if t).strip()
            if not body:
                return
            # [[voice]] 标记（2026-12-22）：与 chat 主回复同语义，见
            # _send_outbound_text。
            body, voice_vid = ext_mod.parse_voice_marker(body)
            body, _ = ext_mod.parse_text_opt_out(body)
            if not body.strip():
                return
            log(f"background continuation reply -> chat: "
                f"sid={str(sid)[:14]}… text_len={len(body)} (pre-prompt)")
            try:
                # 2026-12-22：同上，pre-prompt 补交付也走出站附件处理（无
                # sender_key——本路径本就跑在 chat turn 的发送者上下文里）
                text, inline_done = await self._deliver_outbound_attachments(body)
                if not inline_done and text:
                    await self._send_outbound_text(text, voice_vid=voice_vid)
            except Exception as e:  # noqa: BLE001
                # 发送失败同补漏语义：水位已过，记日志不重试（防重复发）
                log(f"background continuation send failed (non-fatal): {e}")

    @staticmethod
    def _cont_state_at(msgs, idx):
        """水位 msgs[idx] 处的段状态：True=此刻开着的段是续写（subagent/
        shell）。水位**自身**的类型先判（idle=段已收口；qualifying
        synthetic=续写刚开；user=新段非续写），其余（assistant/system）才
        回看，回看遇到任何段边界（synthetic/user/idle）即停——只有
        qualifying synthetic 返回 True。"""
        m = msgs[idx]
        t = m.get("type")
        if t == "synthetic":
            return (m.get("metadata") or {}).get("source") in ("subagent", "shell")
        if t in ("idle", "user"):
            return False
        for m2 in reversed(msgs[:idx]):
            t2 = m2.get("type")
            if t2 == "synthetic":
                return (m2.get("metadata") or {}).get("source") \
                    in ("subagent", "shell")
            if t2 in ("idle", "user"):
                return False
            # assistant / system：继续回看
        return False

    def _scan_background_replies(self, msgs, idx, prefix, stop_idx=None):
        """从水位 msgs[idx] 起扫描可补发的续写文本；返回 (texts, new_mark)。

        stop_idx（2026-12-21 晚 bug 2）：调用方指定的停点下标——chat 路径
        传本次 prompt 的位置，扫描到停点为止（其后的内容归 reply_after）；
        停点消息已在会话里=排队语义证明它前面的段已被服务端收口，段内
        未收口的续写缓冲在停点一并交付（同下述排队场景）。

        段边界纪律（2026-12-21 复盘修复：初版在「已交付续写段之后紧跟
        compact 段」时把 compact 的总结也当续写发了——回看没把水位自身的
        idle 算进去、且非 qualifying synthetic/user/idle 不重置段开关）：
        - 每一轮 turn 的触发消息（桥接 prompt / 任意 synthetic / 任意非
          桥接 user）都开启一个新段并重置段开关；只有 subagent/shell 的
          synthetic 开「可交付」段。
        - 段内 assistant 文本进缓冲，段被 idle 收口才计入交付（防
          get_messages 撞上刚起的 turn 拿半截）；idle 同时把段开关归
          False（收口后不再收，直到下一个 qualifying 触发）。
        - 水位可能是 chat 路程 get_messages 时提交的最新消息：用
          _cont_state_at 判定水位处段状态——落在未收口续写段中间时
          继承开段（chat 已过量收编的头部不重发，水位后的尾部不丢）。
        - 桥接 prompt（prefix 前缀 user，含 hist 与真实消息连发）：跨到
          该轮 idle 之后（其回复归 chat/ntf/goal 路径）；没有 idle
          （排队/在跑）就停，水位停在最后越过的 idle。**跨越时若段内还
          有未收口的续写缓冲，先交付再清**（2026-12-21 晚 bug 2 排队
          场景：prompt 在续写 turn 跑着时入队，续写段被顶掉、没有自己
          的 idle——缓冲不在此交付就随水位越过永久丢失，实测 14:50
          [184]-[199]「复跑全绿」报告即此丢失）。
        - 其它类型（system 等）：跳过，不改段状态（turn 中插进的系统
          消息不截断续写段）。
        new_mark=None 表示窗口里没有可安全越过的 idle（水位不动，下轮再扫）。
        """
        texts, buf = [], []
        new_mark = None
        saw_bg = self._cont_state_at(msgs, idx)
        i, n = idx + 1, len(msgs)
        while i < n:
            if stop_idx is not None and i >= stop_idx:
                # 调用方停点：前面的段已被服务端收口（排队语义），
                # 未收口的续写缓冲在此一并交付，水位由调用方提交。
                if buf:
                    texts.extend(buf)
                    if new_mark is None and i > idx + 1:
                        new_mark = msgs[i - 1].get("id")
                break
            m = msgs[i]
            t = m.get("type")
            if t == "user":
                if str(m.get("id") or "").startswith(prefix):
                    j = i
                    while (j < n and msgs[j].get("type") == "user"
                           and str(msgs[j].get("id") or "").startswith(prefix)):
                        j += 1      # hist 注入与真实消息连发，一起跨
                    while j < n and msgs[j].get("type") != "idle":
                        j += 1
                    if j >= n:
                        break        # 该桥接 turn 没跑完：等下个周期
                    if buf:
                        # 排队场景：续写段被这条 prompt 顶掉、没有自己的
                        # idle 收口（opencode 只在没有排队 prompt 时落
                        # idle）——缓冲文本在此交付，否则永久丢失
                        texts.extend(buf)
                    new_mark = msgs[j].get("id")
                    buf, saw_bg = [], False
                    i = j + 1
                    continue
                buf, saw_bg = [], False   # 非桥接 user：新段，不交付
                i += 1
                continue
            if t == "synthetic":
                # 任意 synthetic 都开新段：只有 subagent/shell 可交付
                saw_bg = ((m.get("metadata") or {}).get("source")
                          in ("subagent", "shell"))
                buf = []
                i += 1
                continue
            if t == "assistant":
                if saw_bg:
                    piece = self.oc.assistant_text(m)
                    if piece:
                        buf.append(piece)
                i += 1
                continue
            if t == "idle":
                texts.extend(buf)    # 段收口：缓冲文本进入交付集
                buf = []
                saw_bg = False       # 收口即关段，下个触发前不再收
                new_mark = m.get("id")
                i += 1
                continue
            i += 1                  # system 等其它类型：跳过
        return texts, new_mark

    # ---------- 主 session ----------
    def save_state(self):
        atomic_write_json(self.cfg("MAIN_STATE_PATH"), self.state)

    # ---------- 目标模式（/goal） ----------
    def save_goal(self):
        self.goal["updated_at"] = time.time()
        atomic_write_json(self.cfg("GOAL_STATE_PATH"), self.goal)

    def _goal_elapsed_h(self):
        started = self.goal.get("started_at")
        return (time.time() - started) / 3600 if started else 0.0

    def _goal_over_limit(self):
        return (int(self.goal.get("rounds") or 0)
                >= int(self.goal.get("max_rounds") or GOAL_MAX_ROUNDS)
                or self._goal_elapsed_h() >= GOAL_MAX_HOURS)

    def _recover_goal(self):
        """启动恢复：goal.json 仍 active 且未超限 → 接着排下一轮；超限 → paused。"""
        g = self.goal
        if g.get("status") != "active":
            return
        if self._goal_over_limit():
            g["status"] = "paused"
            g["stop_reason"] = "limits exceeded while bridge offline"
            self.save_goal()
            log("goal recovery: over limits, paused")
            return
        self._goal_armed = g.get("goal_id")
        log(f"goal recovered: round {g.get('rounds', 0)} of "
            f"{(g.get('text') or '')[:40]!r} will continue")

    # ---------- 每日自动 compact（00:00 UTC 后第一个空闲 cycle） ----------
    async def cycle_maintenance(self, now=None):
        """60s 周期里的桥接自维护（main.py cycle 调用）：

        1) 每日自动 compact 检查（后台任务执行，不阻塞周期）；
        2) 静音 outbox 出箱调度（非静音时段且有存货 → 排给串行 worker）；
        3) 后台任务续写回复补漏（子代理/shell 完成后没有桥接 prompt 的
           续写 turn，60s 内兜底发到聊天；见 check_background_replies）。
        """
        await self.daily_compact_check()
        self._schedule_quiet_flush(now if now is not None else time.time())
        await self.check_background_replies()

    async def daily_compact_check(self):
        """UTC 日期翻过 last_compact_date 且当天尝试次数未超限 → 空闲时后台 compact。

        busy 只推迟不 interrupt；失败当天最多试 DAILY_COMPACT_MAX_ATTEMPTS 次，
        之后等次日。compact 本身在 create_task 里跑（含等 turn，上限
        COMPACT_DEADLINE_S=600s），不卡 60s 周期。
        """
        today = time.strftime("%Y-%m-%d", time.gmtime())
        if self.state.get("last_compact_date") == today:
            return
        if (self.state.get("compact_fail_date") == today
                and int(self.state.get("compact_fail_count") or 0)
                >= DAILY_COMPACT_MAX_ATTEMPTS):
            return
        if self._compact_task is not None and not self._compact_task.done():
            return
        sid = self.state.get("id")
        if not sid:
            return
        try:
            busy, _ = await self.oc.is_busy(sid)
        except oc_mod.OCError as e:
            log(f"daily compact: busy check failed (non-fatal): {e}")
            return
        if busy:
            if self._compact_defer_log != today:   # 推迟日志按天去重，避免每分钟刷屏
                self._compact_defer_log = today
                log("daily compact deferred: main session busy, will retry next cycle")
            return
        self._compact_task = asyncio.create_task(self._daily_compact_run(sid, today))

    async def _daily_compact_run(self, sid, day):
        """后台跑一次 compact（与 /compact 同逻辑：compact → 等 turn ≤600s）。"""
        try:
            await self.oc.compact(sid)
            idle = await self._wait_turn(sid, deadline=time.time() + COMPACT_DEADLINE_S,
                                         perm=False)
            if not idle:
                # 等 turn 超时：不打断（绝不 interrupt），记为失败等下个周期重试
                raise RuntimeError("compaction turn still running after "
                                   f"{COMPACT_DEADLINE_S}s (not interrupted)")
            self.state["last_compact_date"] = day
            self.state["compact_fail_date"] = None
            self.state["compact_fail_count"] = 0
            self.save_state()
            log(f"daily compact done for {day} (session {sid[:14]}…)")
        except Exception as e:  # noqa: BLE001
            if self.state.get("compact_fail_date") == day:
                self.state["compact_fail_count"] = int(self.state.get("compact_fail_count") or 0) + 1
            else:
                self.state["compact_fail_date"] = day
                self.state["compact_fail_count"] = 1
            self.save_state()
            log(f"daily compact failed ({self.state['compact_fail_count']}/"
                f"{DAILY_COMPACT_MAX_ATTEMPTS} today): {e}")

    # ---------- 静音时段通知路由 + outbox ----------
    def _channel_notify_enabled(self):
        """本通道是否接收主动通知（通道无该接口 → True；有则按通道返回）。"""
        fn = getattr(self.ch, "notify_enabled", None)
        if fn is None:
            return True
        try:
            return bool(fn())
        except Exception as e:  # noqa: BLE001
            log(f"notify_enabled check failed (assume enabled): {e}")
            return True

    def route_quiet_notification(self, item):
        """notify_worker.drain_queue 的 quiet_router 回调：通知入串行队列交给主代理。

        只做入队（cycle 上下文调用，绝不阻塞）；实际 prompt/等回复/存 outbox
        由串行 worker 做，天然排在已入队的用户消息之后。
        通道 notify_enabled 返回 false 时不接这种路由（raise 让 drain_queue
        记 held、留在队列里，不丢）。
        """
        if not self._channel_notify_enabled():
            raise RuntimeError("quiet route skipped: channel notify disabled")
        self.queue.put_nowait((item, "ntf"))
        return True

    def _quiet_outbox_load(self):
        if self._quiet_outbox is None:
            self._quiet_outbox = load_json(self.cfg("QUIET_OUTBOX_PATH"), []) or []
        return self._quiet_outbox

    def _quiet_outbox_save(self):
        atomic_write_json(self.cfg("QUIET_OUTBOX_PATH"), self._quiet_outbox or [])

    def _schedule_quiet_flush(self, now):
        """非静音时段且 outbox 有货 → 排一个出箱任务给 worker（同时刻最多一个）。
        notify=false 的账号不出箱（quiet 路由已被挡，这里兜底挡遗留条目）。"""
        if self.notify is None or not self._channel_notify_enabled():
            return
        if self._outbox_flush_pending:
            return
        if not self._quiet_outbox_load():
            return
        try:
            quiet = self.notify.in_quiet(now)
        except Exception:  # noqa: BLE001
            return
        if quiet:
            return
        self._outbox_flush_pending = True
        self.queue.put_nowait((None, "outbox"))
        log(f"quiet outbox flush scheduled ({len(self._quiet_outbox)} entries)")

    async def _process_ntf(self, item):
        """静音时段的通知任务：prompt 主会话 → 等 turn → 回复存 quiet_outbox。

        失败（prompt 失败/超时/无回复）只记日志不重试——该通知在 drain_queue
        路由时已记 dedupe 并出队，重试会导致重复处理；丢失的回复有日志可查。
        """
        sid = self.state["id"]
        iid = str(item.get("id") or f"item{int(time.time() * 1000)}")
        kind = str(item.get("kind") or "info")
        source = str(item.get("source") or "?")
        text = str(item.get("text") or "")
        idem = f"{self.cfg('IDEM_PREFIX')}ntf_{iid}"
        prompt = (
            f"【静音时段通知 · 请处理/知悉】\n"
            f"kind: {kind}\nsource: {source}\n通知原文：\n{text}\n\n"
            f"现在是用户的静音时段（Asia/Shanghai 01:00–06:00），这条通知没有直接推给"
            f"用户。请简要处理或评估它：需要行动的就做，需要用户决策的整理成待办；"
            f"你的回复会在 06:00 后转达给用户。"
        )
        log(f"quiet ntf {iid} kind={kind} -> session {sid[:14]}…")
        # reviewfix #8：prompt 失败用同 idem 有限重试（opencode 幂等，重放安全），
        # 超限写死信 + 告警，不静默丢。
        for attempt in range(1, NTF_MAX_ATTEMPTS + 1):
            try:
                await self.oc.prompt(sid, prompt, idem_id=idem, delivery="queue")
                break
            except oc_mod.OCError as e:
                if attempt >= NTF_MAX_ATTEMPTS:
                    self._ntf_dead_letter(item, f"prompt failed: {e}")
                    return
                log(f"quiet ntf {iid} prompt attempt {attempt} failed, retry: {e}")
                await asyncio.sleep(NTF_RETRY_DELAY_S)
        # reviewfix #4：seq 在 prompt 前捕获（prompt 在途的 /stop 不再漏掉）
        my_seq = self.stop_seq
        self.current_sid = sid
        try:
            idle = await self._wait_turn(sid, deadline=time.time() + TURN_DEADLINE_S,
                                         perm=True, my_seq=my_seq)
        finally:
            self.current_sid = None
        if self.stop_seq != my_seq:
            log(f"quiet ntf {iid} aborted by /stop")
            return
        if not idle:
            try:
                await self.oc.interrupt(sid)
            except oc_mod.OCError:
                pass
            log(f"quiet ntf {iid} exceeded 30m and was interrupted; reply lost")
            return
        try:
            msgs = await self.oc.get_messages(sid)
            reply, outcome = self.oc.reply_after(msgs, idem)
        except Exception as e:  # noqa: BLE001
            log(f"quiet ntf {iid} read reply failed: {e}")
            return
        if not reply:
            log(f"quiet ntf {iid}: no text reply (outcome={outcome}), not stored")
            return
        # reviewfix #4：入箱前再复查（/stop 后的结果不存不发）
        if self.stop_seq != my_seq:
            log(f"quiet ntf {iid} dropped before outbox (stopped)")
            return
        box = self._quiet_outbox_load()
        box.append({"at": time.time(), "item_id": iid, "kind": kind,
                    "source": source, "text": reply})
        self._quiet_outbox_save()
        log(f"quiet ntf {iid} reply stored in outbox ({len(box)} pending)")

    def _ntf_dead_letter(self, item, reason):
        """静音通知重试超限：写 state/ntf_dead.json 死信 + 告警日志（不静默丢）。"""
        dead = load_json(self.cfg("NTF_DEAD_PATH"), []) or []
        dead.append({"at": time.time(),
                     "item_id": str(item.get("id") or "?"),
                     "kind": str(item.get("kind") or "info"),
                     "source": str(item.get("source") or "?"),
                     "reason": str(reason)[:200],
                     "text_len": len(str(item.get("text") or ""))})
        atomic_write_json(self.cfg("NTF_DEAD_PATH"), dead)
        log(f"⚠️ quiet ntf {item.get('id')} dead-lettered after "
            f"{NTF_MAX_ATTEMPTS} attempts: {reason}")

    async def _flush_quiet_outbox(self):
        """把静音期攒下的 Assistant 回复批量发回用户。

        reviewfix #8：逐分片记录发送进度（entry["sent_chunks"]），部分分片
        已发后重试只补发剩余分片，不会重复发同一条；单分片失败保留条目下轮再试。
        """
        box = self._quiet_outbox_load()
        if not box:
            return
        sent = 0
        for entry in list(box):
            full = (f"🌙 静音期通知处理结果（{ts_str(entry.get('at'))}，"
                    f"来源 {entry.get('source')}）：\n"
                    + str(entry.get("text") or ""))
            parts = chunks(full)
            done = int(entry.get("sent_chunks") or 0)
            ok = True
            for i in range(done, len(parts)):
                try:
                    await self.ch.send(parts[i])
                    done = i + 1
                    entry["sent_chunks"] = done
                    self._quiet_outbox_save()   # 逐分片持久化进度
                except Exception as e:  # noqa: BLE001
                    log(f"quiet outbox chunk {i}/{len(parts)} failed for "
                        f"{entry.get('item_id')} (kept, resume next cycle): {e}")
                    ok = False
                    break
            if ok:
                box.remove(entry)
                self._quiet_outbox_save()
                sent += 1
        if sent:
            log(f"quiet outbox flushed: {sent} sent, {len(box)} left")

    async def ensure_main_session(self):
        """启动时：state 有 id 就复用（校验存在），否则新建。"""
        sid = self.state.get("id")
        if sid:
            try:
                info = await self.oc.get_session(sid)
                log(f"main session reused: {sid}")
                _BRIDGE_ROOTS[sid] = self
                return sid
            except oc_mod.OCError as e:
                if e.status == 404:
                    log(f"main session {sid} gone, recreating")
                    self.state["history"].append(sid)
                    _BRIDGE_ROOTS.pop(sid, None)   # 旧根注销：旧树后代不再凭它放行
                else:
                    raise
        info = await self.oc.create_session(
            title=self.cfg("MAIN_TITLE"), directory=MAIN_DIRECTORY, agent=MAIN_AGENT)
        sid = info["id"]
        self.state["id"] = sid
        self.state["created_at"] = time.time()
        self.state["history"] = [h for h in self.state["history"] if h != sid]
        _BRIDGE_ROOTS[sid] = self
        self.save_state()
        log(f"main session created: {sid}")
        return sid

    async def new_main_session(self):
        """换新主会话：总结旧会话 → **先创建新会话并持久化 state** → 再删旧会话。

        顺序修复（reviewfix #3）：创建失败时 state 仍指向旧会话、不会出现
        「指向已删会话」的悬空状态；删除失败时 state 已在新会话上，旧会话
        残留只影响会话列表（archives/history 如实记录 deleted 标记）。
        总结失败不阻断；删除失败重试一次，仍失败在结果里带明原因。
        目标模式在跑则置 paused；同时清空 _child_cache（reviewfix #7：旧
        子会话不能凭缓存继续被自动放行）。
        """
        old = self.state.get("id")
        result = {"old": old, "new": None, "summary_ok": False,
                  "summary_file": None, "deleted": False, "delete_err": None,
                  "goal_paused": False}
        if self.goal.get("status") == "active":
            self.goal["status"] = "paused"
            self.goal["stop_reason"] = "superseded by /new"
            self.goal["last_activity"] = time.time()
            self._goal_armed = None
            self.save_goal()
            result["goal_paused"] = True
            log("goal paused: main session rotated by /new")
        # reviewfix #7：换代即清子会话缓存；旧会话的 form 也一并作废
        self._child_cache.clear()
        self._form_pending = None
        self._form_sid = None
        self._form_notified.clear()
        self._form_cache.clear()
        self._form_ask_failures.clear()
        # 2026-12-22：旧主会话从桥接根注册表注销（旧树后代不再被自动放行）
        if old:
            _BRIDGE_ROOTS.pop(old, None)
        if old:
            text = await self._summarize_session(old)
            if text:
                result["summary_file"] = self._save_summary(old, text)
                result["summary_ok"] = True
            else:
                log(f"/new: summary of old session {old} failed, continuing")
            arch = {"id": old, "summary_file": result["summary_file"],
                    "at": time.time(), "summary_ok": result["summary_ok"],
                    "deleted": False}
            self.state["archives"].append(arch)
            self.state["history"].append(old)
        info = await self.oc.create_session(
            title=self.cfg("MAIN_TITLE"), directory=MAIN_DIRECTORY, agent=MAIN_AGENT)
        # 先落盘新会话 id，再删旧会话（reviewfix #3 顺序）
        self.state["id"] = info["id"]
        self.state["created_at"] = time.time()
        self.state["history"] = [h for h in self.state["history"] if h != info["id"]]
        result["new"] = info["id"]
        _BRIDGE_ROOTS[info["id"]] = self
        self.save_state()
        if old:
            result["deleted"], result["delete_err"] = await self._delete_session_hard(old)
            arch["deleted"] = result["deleted"]
            self.save_state()
        log(f"main session rotated: {old} -> {info['id']} "
            f"(summary_ok={result['summary_ok']} deleted={result['deleted']})")
        return result

    async def _summarize_session(self, sid, deadline_s=SUMMARY_DEADLINE_S):
        """对旧主会话提取总结文本：发总结 prompt → 等 turn → 取最终文本。

        compact 端点实测只返回 compaction 消息（payload 为空，拿不到文本），
        所以用 prompt 方案。任何失败/超时都返回 None，绝不抛出（/new 不卡死）。
        """
        idem = f"{self.cfg('IDEM_PREFIX')}summary_{int(time.time() * 1000)}"
        try:
            await self.oc.prompt(sid, SUMMARY_PROMPT, idem_id=idem, delivery="queue")
            idle = await self._wait_turn(sid, deadline=time.time() + deadline_s,
                                         perm=True)
            if not idle:
                try:
                    await self.oc.interrupt(sid)
                except oc_mod.OCError as e:
                    log(f"summary interrupt failed: {e}")
                log(f"summary of {sid} timed out after {deadline_s}s")
                return None
            msgs = await self.oc.get_messages(sid)
            reply, _ = self.oc.reply_after(msgs, idem)
            if not reply:
                log(f"summary of {sid}: no assistant text produced")
            return reply or None
        except Exception as e:  # noqa: BLE001
            log(f"summary of {sid} failed: {e}")
            return None

    def _save_summary(self, sid, text):
        """总结写入 summaries/<UTC时间戳>_<sid>.md，返回文件名。"""
        SUMMARY_DIR.mkdir(parents=True, exist_ok=True)
        ts = time.strftime("%Y%m%dT%H%M%SZ", time.gmtime())
        name = f"{ts}_{sid}.md"
        # 存档头跟随 profile（MAIN_TITLE 形如 "<名> main"）
        label = str(self.cfg("MAIN_TITLE")).removesuffix(" main")
        header = (f"# {label} 主会话存档\n\n"
                  f"- session: `{sid}`\n"
                  f"- archived_at: {ts}\n\n---\n\n")
        (SUMMARY_DIR / name).write_text(
            header + (text or "").strip() + "\n", encoding="utf-8")
        log(f"summary saved: {SUMMARY_DIR}/{name} ({len(text or '')} chars)")
        return name

    async def _delete_session_hard(self, sid):
        """DELETE 会话，失败重试一次；404 视为已删除。返回 (ok, err_text)。"""
        err = None
        for attempt in (1, 2):
            try:
                await self.oc.delete_session(sid)
                if attempt == 2:
                    log(f"delete session {sid} succeeded on retry")
                return True, None
            except oc_mod.OCError as e:
                if e.status == 404:
                    return True, "already gone (404)"
                err = str(e)
                log(f"delete session {sid} attempt {attempt} failed: {e}")
                if attempt == 1:
                    await asyncio.sleep(DELETE_RETRY_DELAY_S)
        return False, err

    # ---------- 入口（main.dispatch 调用） ----------
    async def handle_event(self, m):
        """每条白名单 incoming 消息的唯一入口。命令立即处理，其余入队串行。

        相册（grouped_id 非空）不直接入队：先缓冲，等短窗口收齐同组消息后
        合并成**一个**媒体 item 再入队（一次 prompt、一条回复、幂等 id 用组内
        最小 msg id）——避免一张图一个 prompt。单条消息（无 grouped_id）不变。

        整条处理可包在 channel.target_context(sender_id) 里（通道支持时
        回复定向发送者；channel_tg 无该接口时照旧）。
        """
        ctx = getattr(self.ch, "target_context", None)
        uid = getattr(m, "sender_id", None)
        if ctx is not None and uid:
            with ctx(uid):
                await self._handle_event_inner(m)
        else:
            await self._handle_event_inner(m)

    async def _handle_event_inner(self, m):
        text = m.message or ""
        self.state["last_activity"] = time.time()
        gid = getattr(m, "grouped_id", None)
        if gid:
            self._album_buffer(m, gid)
            return
        kind = classify(text, m)
        # 非主 agent 发送者（channel.agent_for 映射到别的 agent）：
        # 命令一律拒绝；# /纯链接当普通 chat 文本送其 agent（不走 life/link
        # 归档）；chat/image/voice 照常分类路由。
        agent = self._sender_agent(m)
        is_extra = bool(agent) and agent != MAIN_AGENT
        # 权限升级等待中（2026-12-22）：下一条带文字的非命令消息当作用户的
        # 裁决（allow / allow always / deny）。放在表单拦截之前——安全决定
        # 优先；没答上就重问，表单继续等下一条。extra 发送者不当裁决。
        if (self._perm_user is not None and not is_extra
                and kind != "command" and text.strip()):
            await self._answer_pending_perm_user(m, text.strip())
            if self.ack:
                self.ack(m.id)      # 裁决答案已消费（重答也一样），别卡住 pending
            return
        # form 等待中：下一条带文字的非命令消息当作表单答案（含纯 URL/含 # 的
        # 文本——external/string 字段可能就要 URL；斜杠命令照常执行）。
        # extra 发送者的消息不当主会话表单的答案。
        if (self._form_pending is not None and not is_extra
                and kind != "command" and text.strip()):
            await self._answer_pending_form(m, text.strip())
            if self.ack:
                self.ack(m.id)      # 表单答案已消费（重答/400 也一样），别卡住 pending
            return
        if is_extra:
            if kind == "command":
                await self._extra_command_reject(m, text)
                if self.ack:
                    self.ack(m.id)
                return
            if kind in ("life", "link"):
                kind = "chat"       # 不触发 notify.handle_incoming 的 life/link 处理
        if kind == "command":
            await self.handle_command(text.strip(), m)
            if self.ack:
                self.ack(m.id)      # 命令是内联执行的，完成即 ack
            return
        await self.queue.put((m, kind))

    async def _extra_command_reject(self, m, text):
        """非主 agent 发送者发来斜杠命令：回固定提示并延时撤回。"""
        cmd = (text or "").strip().split()[0] if (text or "").strip() else ""
        sent_ids = []
        try:
            sent_ids = await self.ch.send(EXTRA_CMD_HINT, reply_to=m.id) or []
        except Exception as e:  # noqa: BLE001
            log(f"extra command reject send failed: {e}")
        log(f"extra sender {getattr(m, 'sender_id', '?')} command "
            f"{cmd!r} rejected")
        self._schedule_command_cleanup(m.id, sent_ids)

    async def _run_with_sender_ctx(self, mm, coro_fn, *args):
        """在 mm（消息对象）发送者的 target_context 里执行 coro_fn(*args)；
        channel 无该接口（TG）或拿不到 sender 时直接执行。"""
        ctx = getattr(self.ch, "target_context", None)
        uid = getattr(mm, "sender_id", None)
        if ctx is None or not uid:
            return await coro_fn(*args)
        with ctx(uid):
            return await coro_fn(*args)


    # ---------- 相册（grouped_id）聚合 ----------
    def _album_buffer(self, m, gid):
        """把相册成员放进缓冲并（重）排定时合并；窗口内新成员到达则顺延。

        绝对上限 ALBUM_MAX_WAIT_S 防慢速滴漏导致无限等待；窗口到点由
        _album_flush 合并整组交给 worker。
        """
        import time as _t
        now = _t.time()
        buf = self._album_buf.setdefault(gid, {"msgs": [], "first": now})
        buf["msgs"].append(m)
        buf["msgs"].sort(key=lambda x: x.id)
        deadline = min(buf["first"] + ALBUM_MAX_WAIT_S, now + ALBUM_WINDOW_S)
        buf["deadline"] = deadline
        old = self._album_tasks.get(gid)
        if old is not None:
            old.cancel()
        self._album_tasks[gid] = asyncio.create_task(
            self._album_flush_at(deadline, gid))
        log(f"album {gid}: buffered msg={m.id} members={len(buf['msgs'])} "
            f"deadline in {deadline - now:.1f}s")

    async def _album_flush_at(self, deadline, gid):
        """到点合并一个相册组 → 单个媒体 item 入队。

        2026-12-20 修复①：caption 的默认值 "" 原来写成了 `next(gen), ""`
        ——逗号落在 next() 外面，caption 变成元组，后面 `caption + "\n"`
        必然 TypeError；组内无 caption 时则 next(gen) 直接 StopIteration。
        flush 是无人 await 的后台任务，异常死掉后 bridge.log 与 journal
        双静默，整组消息永不 ack。
        修复②：整个合并过程包 try——任何异常都落日志并按 worker 出错
        同款策略 ack 整组（宁可丢这一组，不让 inbox pending 卡死、
        cursor 冻结、补漏每轮把已 ack 消息整批重放重发）。
        CancelledError 是 BaseException，不会被 except Exception 吞，
        缓冲取消语义不变。
        """
        await asyncio.sleep(max(0.05, deadline - time.time()))
        cur = asyncio.current_task()
        if self._album_tasks.get(gid) is cur:
            self._album_tasks.pop(gid, None)   # 只清自己这组的占位
        buf = self._album_buf.pop(gid, None)
        if not buf or not buf.get("msgs"):
            return
        msgs = buf["msgs"]
        member_ids = [x.id for x in msgs]
        try:
            caption = next(((x.message or "").strip() for x in msgs
                            if (x.message or "").strip()), "")
            files, refs = [], []
            for x in msgs:
                try:
                    fpath = await self.ch.download_media(x, self.cfg("MEDIA_IN_DIR"))
                except Exception as e:  # noqa: BLE001
                    log(f"album {gid}: download msg={x.id} failed: {e}")
                    fpath = None
                if not fpath:
                    continue
                if is_image_media(x):
                    try:
                        if Path(fpath).stat().st_size > MEDIA_ATTACH_MAX_BYTES:
                            log(f"album {gid}: msg={x.id} image too large, "
                                f"as path-ref only")
                            refs.append(str(fpath))
                            continue
                    except OSError:
                        pass
                    files.append(str(fpath))
                else:
                    refs.append(str(fpath))
            if not files and not refs:
                log(f"album {gid}: all downloads failed, replying hint")
                try:
                    await self.ch.send(IMAGE_IN_FAIL_HINT)
                except Exception as e:  # noqa: BLE001
                    log(f"album hint send failed: {e}")
                for mid in member_ids:
                    if self.ack:
                        self.ack(mid)     # 整组都算已处理（reviewfix #1 协同）
                return
            ref_lines = "".join(f"\n- 文件：{r}" for r in refs)
            text = (caption + "\n" + ref_lines).strip() or IMAGE_IN_DEFAULT_TEXT
            item = {"m": msgs[0], "member_ids": member_ids,
                    "text": text, "files": files}
            self.queue.put_nowait((item, "album"))
            log(f"album {gid}: merged {len(msgs)} msg(s) -> one item "
                f"(files={len(files)} refs={len(refs)})")
        except Exception as e:  # noqa: BLE001
            log(f"album {gid}: flush failed, acking whole group "
                f"(non-fatal): {e!r}")
            for mid in member_ids:
                if self.ack:
                    self.ack(mid)

    # ---------- form 问答 ----------
    async def _answer_pending_form(self, m, text):
        """等待 form 期间的用户消息 → 解析 → POST reply。

        turn 在服务端继续跑（reply 成功后 _wait_turn 自然返回、回复照发）；
        解析失败/400 → 提示重答（继续等待下一条）；404 → 表单已结束、恢复
        普通对话；其它错误保留等待、提示稍后重试（只记状态码，不落正文）。

        表单属于哪个 session 就 reply 到哪个 session（_form_sid 在提问时
        记下；主会话路径下 == state["id"]，行为不变；extra session 的表单
        同样可答）。
        """
        fid = self._form_pending
        fsid = self._form_sid or self.current_sid or self.state["id"]
        form = self._form_cache.get(fid)
        if form is None:
            try:
                form = await self.oc.get_form(fsid, fid)
                self._form_cache[fid] = form
            except oc_mod.OCError as e:
                log(f"form {fid} detail fetch failed: HTTP {e.status}")
                form = {"fields": []}
        answer, perr = parse_form_answer(form.get("fields"), text)
        if perr:
            log(f"form {fid} answer parse failed, re-asking: {perr}")
            try:
                await self.ch.send(f"⚠️ 表单答案没对上：{perr}\n"
                                   "请按上面的说明**重新回复一条消息**作答。")
            except Exception as e:  # noqa: BLE001
                log(f"form re-ask send failed: {e}")
            return                       # 保持 _form_pending，下一条继续当答案
        try:
            await self.oc.reply_form(fsid, fid, answer)
            self._form_pending = None
            self._form_sid = None
            log(f"form {fid} answered ({len(answer)} field(s)), turn resumes")
        except oc_mod.OCError as e:
            if e.status == 400:
                log(f"form {fid} reply rejected (400), re-asking")
                try:
                    await self.ch.send("⚠️ 表单答案被服务端拒绝（校验失败），"
                                       "请检查格式后**重新回复一条消息**。")
                except Exception as ex:  # noqa: BLE001
                    log(f"form re-ask send failed: {ex}")
            elif e.status == 404:
                self._form_pending = None
                self._form_sid = None
                log(f"form {fid} already finished (404)")
                try:
                    await self.ch.send("这张表单已结束（或已被处理），继续正常对话即可。")
                except Exception as ex:  # noqa: BLE001
                    log(f"form gone send failed: {ex}")
            else:
                log(f"form {fid} reply failed (HTTP {e.status}), keep waiting")

    async def _process_album(self, item):
        """相册合并项：等价一次图片输入（files 附件 + 路径引用文本）。

        幂等 id 用组内最小 msg id（IDEM_PREFIX+<chat_id>_<min_id>，per-profile）——重放安全。
        """
        m0 = item["m"]   # msgs[0] 已按 id 升序，m0.id 即组内最小 msg id
        await self._process_chat_text(m0, item.get("text") or "",
                                     files=item.get("files") or [])

    # ---------- 命令（不排队，随时可用） ----------
    async def handle_command(self, stripped, m):
        """斜杠命令统一入口：执行 + 回复，完毕后延时双向删除命令与回复。

        sent_ids 收集本条命令触发的所有回复分片 msg id（含异常兜底回复），
        处理结束后交给 _schedule_command_cleanup；删除失败只记日志。
        删除延时默认 5 秒；/help 是 10 秒（帮助文本长，给阅读时间）。
        变更命令互斥（reviewfix #5）：/new /reload /restart /goal 共用
        _change_lock；/stop 不加锁——必须随时可用。
        """
        cmd = stripped.split()[0].strip() if stripped.split() else ""
        rest = stripped[len(cmd):].strip()
        sent_ids = []
        cleanup_delay = COMMAND_DELETE_DELAY_S

        async def reply(text):
            try:
                sent_ids.extend(await self.ch.send(text, reply_to=m.id) or [])
            except Exception as e:  # noqa: BLE001
                log(f"command {cmd} reply send failed: {e}")

        start_typing = getattr(self.ch, "start_typing", None)
        stop_typing = getattr(self.ch, "stop_typing", None)
        if start_typing:
            start_typing()

        async def _run():
            nonlocal cleanup_delay
            try:
                if cmd == "/new":
                    r = await self.new_main_session()
                    lines = [f"已新建主会话 {r['new'][:14]}…"]
                    if r["old"]:
                        if r["summary_ok"]:
                            lines.append(f"旧会话 {r['old'][:14]}… 的总结已存档"
                                         f"（{r['summary_file']}）")
                        else:
                            lines.append(f"旧会话 {r['old'][:14]}… 的总结提取失败"
                                         f"（已记日志），未存档")
                        if r["deleted"]:
                            lines.append("旧会话已删除，主会话保持唯一。")
                        else:
                            lines.append(f"⚠️ 旧会话删除失败：{r['delete_err']}，"
                                         f"会话可能残留，需要手动处理。")
                    if r.get("goal_paused"):
                        lines.append("目标模式已暂停（旧会话上下文随 /new 丢弃）。")
                    await reply("\n".join(lines))
                elif cmd == "/compact":
                    sid = self.state["id"]
                    await self.oc.compact(sid)
                    idle = await self._wait_turn(
                        sid, deadline=time.time() + COMPACT_DEADLINE_S, perm=False)
                    if not idle:
                        # 超时：不打断（让压缩 turn 自己跑完），如实告知状态未知
                        await reply("⏱ 主会话压缩尚未结束（等待超时，状态未知），"
                                    "稍后可再发 /compact 或用 /status 确认。")
                        return
                    await reply("主会话上下文已压缩。")
                elif cmd == "/stop":
                    await self.cmd_stop(m, reply)
                elif cmd == "/status":
                    await self.cmd_status(m, reply)
                elif cmd == "/reload":
                    await self.cmd_reload(reply)
                elif cmd == "/restart":
                    await self.cmd_restart(reply)
                elif cmd == "/goal":
                    await self.cmd_goal(rest, reply)
                elif cmd == "/help":
                    await reply(HELP_TEXT)
                    cleanup_delay = HELP_DELETE_DELAY_S
                else:
                    await reply(f"未知命令 {cmd}。可用："
                                f"/new /compact /stop /status /reload /restart "
                                f"/goal /help")
            except Exception as e:  # noqa: BLE001
                log(f"command {cmd} failed: {e}")
                await reply(f"命令 {cmd} 执行失败：{e}")
            finally:
                self._schedule_command_cleanup(m.id, sent_ids,
                                               delay=cleanup_delay)

        need_lock = cmd in ("/new", "/reload", "/restart", "/goal")
        if need_lock:
            await self._change_lock.acquire()
        try:
            await _run()
        finally:
            if need_lock:
                self._change_lock.release()
            if stop_typing:
                stop_typing()

    def _schedule_command_cleanup(self, command_msg_id, reply_ids,
                                  delay=COMMAND_DELETE_DELAY_S):
        """延时撤回「用户的消息 + 桥接回复的全部分片」；默认 5 秒。

        双向删除依赖通道 delete(ids) 语义：Telegram 私聊 revoke 双方都删；
        只删本会话内刚发/刚收的消息 id。"""
        ids = [i for i in ([command_msg_id] + list(reply_ids or [])) if i]
        if not ids:
            return
        task = asyncio.create_task(self._delete_after(delay, ids))
        self._cleanup_tasks.add(task)
        task.add_done_callback(self._cleanup_tasks.discard)

    async def _delete_after(self, delay, ids):
        await asyncio.sleep(delay)
        try:
            await self.ch.delete(ids)
            log(f"command cleanup: deleted {len(ids)} message(s) "
                f"(cmd + reply chunks): {ids}")
        except Exception as e:  # noqa: BLE001
            log(f"command cleanup failed (non-fatal): {e}")

    # ---------- /reload、/restart ----------
    async def _main_busy(self):
        """主会话是否在跑 turn。返回 (busy, known)：

        查不到（OCError）时 known=False——变更命令必须当**状态未知**处理，
        不能当不忙（reviewfix #4：is_busy 出错时照旧尝试 interrupt）。
        """
        sid = self.state.get("id")
        if not sid:
            return False, True
        try:
            busy, _ = await self.oc.is_busy(sid)
        except oc_mod.OCError as e:
            log(f"main busy check failed (treat as unknown): {e}")
            return False, False
        return busy, True

    async def _pause_worker(self):
        """变更临界区：暂停 worker 出队并等在途任务归零（限时，防死等长 turn）。

        返回 False 表示超时未排空（调用方应放弃操作并恢复 worker）。
        """
        self._worker_paused = True
        self._worker_resume.clear()
        deadline = time.time() + CHANGE_WAIT_S
        while self._inflight and time.time() < deadline:
            await asyncio.sleep(0.1)
        if self._inflight:
            return False
        return True

    def _resume_worker(self):
        self._worker_paused = False
        self._worker_resume.set()

    async def cmd_reload(self, reply):
        """POST /api/location/reload：重读 agents/skills/mcp/commands/config。

        副作用：pending 权限/表单被取消，running session 下个 step 边界换新
        服务——所以走「暂停 worker → 确认无在途 → busy 检查（状态未知即拒绝）
        → reload → 恢复 worker」的临界区，避免打断当前 turn 的权限等待。
        """
        if not await self._pause_worker():
            self._resume_worker()
            await reply("⏱ 有任务长时间未结束，暂不 /reload；可先 /stop 再试。")
            return
        try:
            busy, known = await self._main_busy()
            if busy or not known:
                await reply("主会话正在执行或状态未知，等结束或先 /stop 再 /reload。")
                return
            try:
                await self.oc.reload_location()
                await reply("已重新加载配置（agents / skills / mcp / commands）。")
            except oc_mod.OCError as e:
                await reply(f"/reload 失败：{e}")
        finally:
            self._resume_worker()

    async def cmd_restart(self, reply):
        """systemctl restart opencode.service → 轮询 /api/config 等恢复。

        临界区同 /reload（暂停 worker → 确认无在途 → busy/未知即拒绝 →
        systemctl → 轮询 → 恢复）；排队消息保留（重启后继续处理）；
        session 存盘，state/main.json 的主会话 id 不变，无需重建。
        """
        if not await self._pause_worker():
            self._resume_worker()
            await reply("⏱ 有任务长时间未结束，暂不 /restart；可先 /stop 再试。")
            return
        try:
            busy, known = await self._main_busy()
            if busy or not known:
                await reply("主会话正在执行或状态未知，等结束或先 /stop 再 /restart。")
                return
            t0 = time.time()
            rc = await systemctl_restart_opencode()
            if rc != 0:
                await reply(f"重启命令执行失败（exit {rc}），服务状态未知，请手动检查。")
                return
            deadline = t0 + RESTART_WAIT_S
            while time.time() < deadline:
                await asyncio.sleep(RESTART_POLL_S)
                try:
                    await self.oc.req("GET", "/api/config")
                    await reply(f"opencode 已重启（约 {time.time() - t0:.0f} 秒）。")
                    return
                except oc_mod.OCError:
                    continue
            await reply(f"⚠️ opencode 重启后 {RESTART_WAIT_S:.0f} 秒内未恢复响应，"
                        f"服务可能仍在启动；稍后可用 /status 确认。")
        finally:
            self._resume_worker()

    # ---------- /goal：目标模式 ----------
    async def cmd_goal(self, args, reply):
        """/goal <文本> 启动并立即排第 1 轮；/goal 看状态；/goal stop 停止。"""
        args = (args or "").strip()
        if not args:
            g = self.goal
            if not g.get("text"):
                await reply("用法：/goal <目标描述> —— 进入目标模式，自动逐轮推进"
                            "直到完成；/goal stop 停止；/goal 查看当前状态。")
                return
            extra = f"；原因：{g['stop_reason']}" if g.get("stop_reason") else ""
            await reply(
                f"🎯 当前目标：{g.get('text')}\n"
                f"状态：{g.get('status')}；第 {g.get('rounds', 0)}/"
                f"{g.get('max_rounds')} 轮；"
                f"已用 {self._goal_elapsed_h() * 60:.0f} 分钟{extra}")
            return
        if args.lower() == "stop":
            if self.goal.get("status") == "active":
                self.goal["status"] = "stopped"
                self.goal["stop_reason"] = "user /goal stop"
                self.goal["last_activity"] = time.time()
                self._goal_armed = None
                self.save_goal()
                await reply("🎯 目标模式已停止，不会再排下一轮。")
            else:
                await reply("🎯 当前没有进行中的目标。")
            return
        # 新目标（已有 active 目标则替换：在跑的那轮跑完即止，不续旧目标）
        self.goal = {
            "text": args,
            "status": "active",
            "started_at": time.time(),
            "updated_at": time.time(),
            "rounds": 0,
            "max_rounds": GOAL_MAX_ROUNDS,
            "last_activity": None,
            "stop_reason": None,
            "goal_id": f"g{int(time.time() * 1000)}",
        }
        self.save_goal()
        gid = self.goal["goal_id"]
        # marker 入队唤醒 worker：队列里排在前面的用户消息先处理，队列空即开跑
        self.queue.put_nowait((gid, "goal"))
        log(f"goal started (id={gid})")
        await reply(f"🎯 目标模式已启动：{args[:80]}\n"
                    f"最多 {GOAL_MAX_ROUNDS} 轮 / {GOAL_MAX_HOURS} 小时，"
                    f"用 /goal stop 或 /stop 随时停止。")

    async def _goal_round(self, gid):
        """跑一轮目标：prompt → 等 turn → 取回复 → 判 [GOAL_DONE] / 续轮 / 暂停。

        回复用普通 send（不 reply_to 命令消息、不进延时删除）——命令消息早删了。
        任何单轮失败/超时都 paused + 告警，不空转重试。
        """
        g = self.goal
        if g.get("status") != "active" or g.get("goal_id") != gid:
            return
        n = int(g.get("rounds") or 0) + 1
        maxr = int(g.get("max_rounds") or GOAL_MAX_ROUNDS)
        g["rounds"] = n
        g["last_activity"] = time.time()
        self.save_goal()
        sid = self.state["id"]
        idem = f"{self.cfg('IDEM_PREFIX')}goal_{int((g.get('started_at') or time.time()) * 1000)}_{n}"
        prompt_text = (
            f"【目标模式 第 {n}/{maxr} 轮】\n目标：{g['text']}\n"
            f"请持续推进该目标：本轮做实际能做的工作；尚未完成就说明当前进展与"
            f"下一步；已全部完成时，在回复的最后单独一行写 [GOAL_DONE]。"
        )
        log(f"goal round {n}/{maxr} prompt -> session {sid} "
            f"goal_len={len(g.get('text') or '')}")

        async def gsend(text):
            try:
                await self.ch.send(text)
            except Exception as e:  # noqa: BLE001
                log(f"goal send failed (non-fatal): {e}")

        try:
            await self.oc.prompt(sid, prompt_text, idem_id=idem, delivery="queue")
        except oc_mod.OCError as e:
            g["status"] = "paused"
            g["stop_reason"] = f"prompt failed: {e}"
            self.save_goal()
            await gsend(f"🎯 [goal {n}/{maxr}] 目标轮发送失败，目标模式已暂停：{e}")
            return
        my_seq = self.stop_seq
        self.current_sid = sid
        try:
            idle = await self._wait_turn(sid, deadline=time.time() + TURN_DEADLINE_S,
                                         perm=True, my_seq=my_seq)
        finally:
            self.current_sid = None
        # 状态被用户改了（/stop、/goal stop、新目标、/new）→ 本轮结果不发了
        if (self.goal.get("status") != "active" or self.goal.get("goal_id") != gid
                or self.stop_seq != my_seq):
            log(f"goal round {n} aborted (status={self.goal.get('status')} "
                f"replaced={self.goal.get('goal_id') != gid})")
            return
        if not idle:
            try:
                await self.oc.interrupt(sid)
            except oc_mod.OCError:
                pass
            g["status"] = "paused"
            g["stop_reason"] = "round exceeded 30m and was interrupted"
            self.save_goal()
            await gsend(f"🎯 [goal {n}/{maxr}] 本轮超过 30 分钟被中断，目标模式已暂停"
                        f"（可 /goal <文本> 重新开始）。")
            return
        try:
            msgs = await self.oc.get_messages(sid)
            rtext, outcome = self.oc.reply_after(msgs, idem)
        except Exception as e:  # noqa: BLE001
            g["status"] = "paused"
            g["stop_reason"] = f"read reply failed: {e}"
            self.save_goal()
            await gsend(f"🎯 [goal {n}/{maxr}] 读取本轮回复失败，目标模式已暂停：{e}")
            return
        g["last_activity"] = time.time()
        self.save_goal()
        if not rtext:
            g["status"] = "paused"
            g["stop_reason"] = f"no text reply (outcome={outcome})"
            self.save_goal()
            await gsend(f"🎯 [goal {n}/{maxr}] 本轮没有产生文本回复，目标模式已暂停。")
            return
        if outcome == "failed":
            await gsend(f"🎯 [goal {n}/{maxr}] ⚠️ 本轮执行失败：\n\n{rtext[:3500]}")
            g["status"] = "paused"
            g["stop_reason"] = "round failed"
            self.save_goal()
            await gsend(f"🎯 目标模式已暂停（第 {n}/{maxr} 轮执行失败，不自动重试）。")
            return
        await gsend(f"🎯 [goal {n}/{maxr}]\n{rtext}")
        if "[goal_done]" in rtext.lower().replace(" ", ""):
            g["status"] = "done"
            g["stop_reason"] = None
            self.save_goal()
            await gsend(f"🎯 目标已完成，共 {n} 轮。")
            return
        if n >= maxr or self._goal_elapsed_h() >= GOAL_MAX_HOURS:
            g["status"] = "paused"
            g["stop_reason"] = ("max rounds reached" if n >= maxr
                                else "time limit reached")
            self.save_goal()
            await gsend(f"🎯 [goal {n}/{maxr}] 已达轮数/时间上限，目标模式暂停；"
                        f"可 /goal <文本> 重新开始。")
            return
        self._goal_armed = gid    # 队列空时 worker 自动跑下一轮（用户消息优先）

    async def cmd_stop(self, m, reply):
        """随时可用：打断当前 turn + 丢弃排队消息。"""
        self.stop_seq += 1
        my_seq = self.stop_seq
        dropped = 0
        keep = []
        while True:
            try:
                _m, _kind = self.queue.get_nowait()
            except asyncio.QueueEmpty:
                break
            if _kind in ("goal", "ntf"):
                pass      # 内部调度项不算用户消息：goal marker 丢弃，ntf 任务随之丢弃（dedupe 已记账）
            elif _kind == "outbox":
                keep.append((_m, _kind))   # 出箱任务保留：/stop 不影响已攒下的静音回复补发
            else:
                dropped += 1
        for it in keep:
            self.queue.put_nowait(it)
        note = ""
        sid = self.state.get("id")
        if sid:
            # reviewfix #4：is_busy 出错不能当不忙——不确定时也尝试 interrupt 并记录
            try:
                busy, _ = await self.oc.is_busy(sid)
                known = True
            except oc_mod.OCError as e:
                busy, known = False, False
                log(f"/stop: busy check failed (will still interrupt): {e}")
            if busy or not known:
                try:
                    await self.oc.interrupt(sid)
                    note = "；正在运行的任务已中断" if busy else "；已尝试中断（状态未知）"
                except oc_mod.OCError as e:
                    note = f"；中断请求发出但失败：{e}"
        # /stop 同时丢弃表单/权限升级等待与目标模式（必须随时可用、立即生效）
        if self._form_pending is not None:
            self._form_pending = None
            self._form_sid = None
            note += "；表单等待已取消"
        if self._perm_user is not None:
            slot, self._perm_user = self._perm_user, None
            # 升级等待取消：请求 fail-closed 默认拒绝（不放行也不悬挂）
            try:
                await self.oc.reply_permission(slot["sid"], slot["rid"],
                                               decision="reject")
                log(f"/stop: escalated perm {slot['rid']} denied (fail-closed)")
            except oc_mod.OCError as e:
                log(f"/stop: deny escalated perm {slot['rid']} failed: {e}")
            self._perm_terminal.add(slot["rid"])
            self._perm_reqs.pop(slot["rid"], None)
            note += "；权限升级等待已取消（默认拒绝）"
        if self.goal.get("status") == "active":
            self.goal["status"] = "stopped"
            self.goal["stop_reason"] = "user /stop"
            self.goal["last_activity"] = time.time()
            self._goal_armed = None
            self.save_goal()
            note += "；目标模式已停止"
        log(f"/stop: dropped {dropped} queued (stop_seq={my_seq}){note}")
        await reply(f"已停止，丢弃 {dropped} 条{note}")

    async def cmd_status(self, m, reply):
        sid = self.state.get("id") or "?"
        try:
            busy, info = await self.oc.is_busy(sid)
        except oc_mod.OCError as e:
            await reply(f"主会话 {sid[:14]}… 状态查询失败：{e}")
            return
        q = self.queue.qsize()
        last = self.state.get("last_activity")
        last_s = ts_str(last) if last else "无"
        await reply(
            f"主会话 {sid[:14]}… {'忙' if busy else '闲'}；排队 {q} 条；"
            f"最后活动 {last_s}")

    # ---------- 串行 worker ----------
    async def start(self):
        self.worker_task = asyncio.create_task(self._worker())
        # 2026-12-22：权限/表单轮询改为常驻任务——不再依赖 _wait_turn（chat
        # turn）存在。此前后台续写 turn / 桥接空闲期间没人轮询：权限请求挂死
        # （12-21 open-items「后台续写 turn 里的表单/权限没人推」）、表单提问
        # 也送不到聊天。main.py 停机时与 worker 一起取消。
        self._perm_task = asyncio.create_task(self._perm_daemon())
        self._recover_goal()      # 重启前目标还在跑：接着排下一轮
        return self.worker_task

    async def _worker(self):
        """串行 worker：用户消息（life/link/chat/媒体）一条条处理；目标模式穿插。

        规则：goal 的下一轮只在**队列空**时跑——队列里有用户消息就先处理用户
        消息（用户永远优先）。/goal 启动时放一个 goal marker 进队列唤醒本 worker；
        marker 出队时如果还有用户消息排着，就改为 armed 标记、等队列清空再跑。
        stale marker（目标已停/被替换）出队即跳过。变更临界区（/reload /
        /restart）会先暂停本 worker 出队、等在途任务归零再操作。
        每处理完一项调用 self.ack（main 注入的 inbox 推进回调）；相册项
        ack 的是组内全部成员 id（整组完成才推进游标）。
        """
        while True:
            if self._worker_paused:
                self._worker_resume.clear()
                await self._worker_resume.wait()
                continue
            if (self._goal_armed and self.queue.empty()
                    and self.goal.get("status") == "active"
                    and self._goal_armed == self.goal.get("goal_id")):
                gid = self._goal_armed
                self._goal_armed = None
                self._inflight += 1
                try:
                    await self._goal_round(gid)
                except Exception as e:  # noqa: BLE001
                    log(f"goal round crashed (non-fatal): {e}")
                finally:
                    self._inflight -= 1
                continue
            m, kind = await self.queue.get()
            self._inflight += 1
            try:
                if kind == "goal":
                    gid = m
                    if (self.goal.get("status") == "active"
                            and gid == self.goal.get("goal_id")):
                        if self.queue.qsize() > 0:
                            # 用户消息在排：先让他们跑，本轮等队列清空再触发
                            self._goal_armed = gid
                            log("goal round deferred: user messages go first")
                        else:
                            await self._goal_round(gid)
                    else:
                        log(f"goal marker skipped (stale/finished): {gid}")
                elif kind == "ntf":
                    # 静音时段路由来的通知任务：prompt 主会话 → 回复存 outbox。
                    # FIFO 排在已入队的用户消息之后（用户优先）。
                    await self._process_ntf(m)
                elif kind == "outbox":
                    # 非静音时段出箱：把攒下的 Assistant 回复批量发给用户
                    self._outbox_flush_pending = False
                    await self._flush_quiet_outbox()
                elif kind == "album":
                    # 相册合并项：一次 prompt + 一条回复；ack 整组成员
                    await self._run_with_sender_ctx(
                        m.get("m"), self._process_album, m)
                    for mid in (m.get("member_ids") or []):
                        if self.ack:
                            self.ack(mid)
                else:
                    # 用户消息（life/link/chat/voice/image）：包在发送者的
                    # target_context 里，处理期间的回复定向该发送者
                    await self._run_with_sender_ctx(m, self._process, m, kind)
                mid = getattr(m, "id", None)
                if mid and self.ack:
                    self.ack(mid)
            except Exception as e:  # noqa: BLE001
                log(f"process failed msg={getattr(m, 'id', kind)} kind={kind}: {e}")
                mid = getattr(m, "id", None)
                if mid and self.ack:   # 出错也算处理完（不卡游标），异常已有日志
                    self.ack(mid)
            finally:
                self._inflight -= 1
                self.queue.task_done()

    async def _process(self, m, kind):
        if kind in ("life", "link"):
            text = m.message or ""
            now = time.time()
            if self.notify is None:
                log(f"route msg={m.id} kind={kind} skipped: notify extension not available")
                try:
                    await self.ch.send("可选通知扩展未安装，无法处理 # 指令或链接归档。")
                except Exception as e:  # noqa: BLE001
                    log(f"notify-unavailable hint send failed: {e}")
                return
            qcount = len(self.notify.queue_files())
            log(f"route msg={m.id} kind={kind} text_len={len(text)}")
            # 旧逻辑原样复用（含它自己的回复与异常兜底）；sent_ids 收集它的
            # 回复消息 id，处理完延时双向撤回（与斜杠命令同一套机制）。
            sent_ids = []
            handled = False
            try:
                handled = await self.notify.handle_incoming(
                    self.ch.client, self.ch.entity, m, text, now,
                    queue_len=qcount, sent_ids=sent_ids)
            finally:
                if handled or sent_ids:
                    stripped = text.strip()
                    mc = getattr(self.notify, "match_command", None)
                    is_help = bool(mc and mc(stripped, "#帮助") is not None)
                    self._schedule_command_cleanup(
                        m.id, sent_ids,
                        delay=HELP_DELETE_DELAY_S if is_help
                        else COMMAND_DELETE_DELAY_S)
            return
        if kind == "voice":
            await self._process_voice(m)
            return
        if kind == "image":
            await self._process_image(m)
            return
        # kind == 'chat'
        await self._process_chat(m)

    async def _process_chat(self, m):
        await self._process_chat_text(m, (m.message or "").strip())

    # ---------- 引用（quote，2026-12-21）：入站取原文 / 出站改指 ----------
    def _quote_log_add(self, chat_key, ref, text):
        """记录一条可改指的用户消息（prompt 成功送达后才记，失败的没进模型
        上下文、不该被改指命中）。ref = 通道语义的消息引用（TG msg id，
        与 send 的 reply_to 同一取值空间）。"""
        lst = self._quote_log.setdefault(chat_key, [])
        lst.append({"ref": ref, "text": str(text or ""), "at": time.time()})
        if len(lst) > QUOTE_LOG_CAP:
            del lst[:len(lst) - QUOTE_LOG_CAP]

    def _resolve_quote_target(self, chat_key, snippet):
        """[[quote: 片段]] → 可引用消息的 ref；无命中返回 None。

        片段与日志文本都先规范化（去全部空白 + 小写）再做子串匹配，**最近
        优先**（同一片段命中多条时取最新一条）；片段过短（规范化后 <
        QUOTE_SNIPPET_MIN）视为无效。仅在同一 chat_key 内找。"""
        needle = _norm_quote_snippet(snippet)
        if len(needle) < QUOTE_SNIPPET_MIN:
            return None
        for ent in reversed(self._quote_log.get(chat_key) or []):
            if needle in _norm_quote_snippet(ent.get("text")):
                return ent.get("ref")
        return None

    async def _incoming_quote_block(self, m):
        """入站引用：m 是对某条消息的引用回复时，取被引用内容拼 prompt 前缀块。

        通道无 get_quote 接口 / m 不是引用回复 → None（prompt 不动）；
        是引用回复 → 返回 format_quote_block 的块（通道取不到原文时块内
        是占位文案）。任何异常都吞掉只记日志——引用是增强信息，绝不能
        阻塞主链路（用户拍板：不抛错、不阻塞）。"""
        getter = getattr(self.ch, "get_quote", None)
        if getter is None:
            return None
        try:
            info = await getter(m)
        except Exception as e:  # noqa: BLE001
            log(f"incoming quote fetch failed (non-fatal): {e}")
            return None
        if not info:
            return None
        return format_quote_block(info)

    async def _process_voice(self, m):
        """语音/音频入站：ext.voice_to_text 桩。未接入回固定提示（不进延时删除）。

        桩返回文本时按普通 chat 走主会话（幂等 id 复用 chat 规则，转写文本
        即 prompt 文本），接入后只需实现 ext.voice_to_text 即可启用整条链路。
        """
        # 语音/音频判定优先于通用 media（reviewfix 11a）；caption 有字
        # 就以 caption 为文本（真接入后转写结果可覆盖 caption）。
        caption = (m.message or "").strip()
        text = None
        if ext_mod.EXT_ENABLED["voice_in"]:
            text = await ext_mod.voice_to_text(self.ch.client, m)
        text = text or caption or None
        if not text:
            log(f"route msg={m.id} kind=voice: ext 未接入且无 caption，回固定提示")
            try:
                await self.ch.send(ext_mod.VOICE_IN_STUB_HINT)
            except Exception as e:  # noqa: BLE001
                log(f"voice stub hint send failed: {e}")
            return
        log(f"route msg={m.id} kind=voice: text {len(text)} chars -> chat")
        # 2026-12-25 用户要求「之后先不要用语音了」：语音入站只转写，回复回到文字
        await self._process_chat_text(m, text, voice_default=False)

    async def _process_image(self, m):
        """媒体入站（真实接入）：下载**全部**媒体段到本地目录，再分两类交给主会话：

        - 图片（image 段）：全部走 opencode 附件 files[]（逐张 ≤20MB 判断，
          服务端 prompt 时读文件内嵌，2xx 后删本地文件）。一条消息里多张图
          全部附上（2026-12-21 修：此前只下载第一个媒体段，其余图被丢）。
        - 非图片文件（file/video 段）：**不作附件上传**，只在 prompt 文本里
          给本地路径引用（受 opencode 20MB 限制的只有附件；大文件也能让
          agent 直接读路径）；同一消息多个文件段全部列出。

        caption 有文字就用 caption 作文本，没有用默认文本；幂等 id /
        delivery=queue / 串行队列 / 权限自动放行 / 不引用原消息（与 chat 一致）。
        """
        is_img = is_image_media(m)
        caption = (m.message or "").strip()
        results = []
        try:
            results = await self.ch.download_media_all(m, self.cfg("MEDIA_IN_DIR"))
        except Exception as e:  # noqa: BLE001
            log(f"route msg={m.id} media: download failed: {e}")
        self._sweep_old_media()
        if not results:
            log(f"route msg={m.id} media: 下载失败，回固定提示")
            try:
                await self.ch.send(IMAGE_IN_FAIL_HINT)
            except Exception as e:  # noqa: BLE001
                log(f"media fail hint send failed: {e}")
            return
        kind = "image" if is_img else "file"
        log(f"route msg={m.id} kind={kind}: "
            f"files={[_p for _t, _p, _n in results]} caption={bool(caption)}")
        # 逐段分流：image → 附件候选（逐张 20MB 判断，超限删文件跳过）；
        # file/video → 文本里的路径引用（与单文件消息同格式，逐个列出）
        img_files, file_refs, had_image, too_large = [], [], False, False
        for seg_type, path, name in results:
            if seg_type != "image":
                nm = name or Path(path).name
                file_refs.append(f"[用户发来文件：{nm}，已保存到本地路径：{path}]")
                continue
            had_image = True
            try:
                size = Path(path).stat().st_size
            except OSError:
                size = 0
            if size > MEDIA_ATTACH_MAX_BYTES:
                too_large = True
                try:
                    Path(path).unlink()
                except OSError:
                    pass
                log(f"route msg={m.id} kind=image: too large ({size} bytes), "
                    f"skip {path}")
                continue
            img_files.append(path)
        ref_text = "\n".join(file_refs)
        if had_image and not img_files:
            # 图片段全部超限：与单图 too-large 行为一致（删文件 + 回提示，
            # 整条不发附件；同消息的文件引用也一并放弃，沿用原 return 语义）
            if too_large:
                try:
                    await self.ch.send(IMAGE_TOO_LARGE_HINT)
                except Exception as e:  # noqa: BLE001
                    log(f"image too-large hint send failed: {e}")
            else:
                log(f"route msg={m.id} kind=image: image segments all failed")
            return
        if img_files:
            # 图片附件（可能混有 file/video 段：路径引用拼进文本）
            text = caption or IMAGE_IN_DEFAULT_TEXT
            if ref_text:
                text = f"{text}\n\n{ref_text}"
            await self._process_chat_text(m, text, files=img_files)
            return
        # 非图片文件：路径引用（不占附件额度，文件保留供 agent 读取，>3 天兜底清扫）
        text = (f"{caption}\n\n{ref_text}" if caption
                else f"{ref_text} 请查看。")
        await self._process_chat_text(m, text)

    def _sweep_old_media(self):
        """兜底清理：正常流程 prompt 2xx 后即删文件（服务端已内嵌内容，live 实测）；
        这里再清掉超过 MEDIA_KEEP_DAYS 的遗留（下载后崩溃/prompt 失败残留）。"""
        try:
            cutoff = time.time() - MEDIA_KEEP_DAYS * 86400
            for f in self.cfg("MEDIA_IN_DIR").glob("*"):
                try:
                    if f.is_file() and f.stat().st_mtime < cutoff:
                        f.unlink()
                except OSError:
                    pass
        except OSError:
            pass

    async def _process_chat_text(self, m, text, files=None, voice_default=False):
        """chat 主流程（带「正在输入」指示：处理期间占据对方输入框）。

        voice_default=True（语音消息入站）：回复默认用语音发（默认音色），
        除非回复开头写 [[text]] 强制定制文字。"""
        start = getattr(self.ch, "start_typing", None)
        stop = getattr(self.ch, "stop_typing", None)
        if start:
            start()
        try:
            await self._process_chat_text_inner(
                m, text, files, voice_default=voice_default)
        finally:
            if stop:
                stop()

    async def _process_chat_text_inner(self, m, text, files=None, idem=None,
                                       voice_default=False):
        """chat 主流程（文本来源：m.message / 语音转写 / 相册合并文本）。

        目标 session 按发送者解析（_resolve_sender_sid）：默认用户走主会话
        state["id"]；映射到非主 agent 的走该发送者的 extra session。
        幂等 id 前缀 per-profile，同一前缀下 chat_id=<发送者 id> 天然区分不同用户。

        idem：幂等 id（相册合并项传入组内最小 msg id 的 idem；单条消息缺省
        自动生成）。files：随 prompt 上传的本地图片附件（≤20MB，白名单内，
        2xx 后删本地文件）。出站回复先发附件（图片→文档，均须过白名单）、
        再发去标记后剩余文本；/stop 的复查在 wait 后与发送前各做一次。

        引用（2026-12-21）：①入站——m 引用回复了某条消息时，被引用内容
        （发送者+摘要/媒体类型/占位）作为前缀块拼进 prompt 文本；纯引用
        不带文字的消息也照发（prompt=引用块本身）。②出站——默认不引用
        （2026-12-22 用户要求：不再默认引用触发消息，reply_to=None）；回复
        开头一行 [[quote: 片段]] 才引用（指到同聊天更早的用户消息，
        见 BRIDGE.md「引用」）。
        """
        quote_block = await self._incoming_quote_block(m)
        if not text and not quote_block:
            return
        if quote_block:
            text = (quote_block + "\n\n" + text).strip()
        sid = await self._resolve_sender_sid(m)
        my_seq = self.stop_seq          # reviewfix #4：prompt 前捕获
        chat_key = getattr(m, "chat_id", self.ch.entity_id)   # 引用日志的聊天键
        if idem is None:
            idem = f"{self.cfg('IDEM_PREFIX')}{chat_key}_{m.id}"
        # reviewfix #10：日志不落文本内容，只记 id/kind/长度
        log(f"route id={getattr(m, 'id', '?')} idem={idem} text_len={len(text)}"
            f" quoted={bool(quote_block)}")
        try:
            await self.oc.prompt(sid, text, idem_id=idem, delivery="queue",
                                 files=files)
            for f in (files or []):     # prompt 已带走内容，本地文件即删
                try:
                    Path(f).unlink()
                except OSError:
                    pass
            # prompt 送达后才进引用日志（模型见过这段文本，才能逐字改指）
            self._quote_log_add(chat_key, m.id, text)
        except oc_mod.OCError as e:
            await self.ch.send(f"发给 opencode 失败（HTTP {e.status}），稍后可重发。",
                               reply_to=m.id)
            return
        self.current_sid = sid
        try:
            idle = await self._wait_turn(sid, deadline=time.time() + TURN_DEADLINE_S,
                                         perm=True, my_seq=my_seq)
        finally:
            self.current_sid = None
        if self._form_pending is not None:
            # turn 已结束（正常空闲/超时/服务端取消表单）：不让陈旧表单吞下一条消息
            log(f"form {self._form_pending} stale after turn end, cleared")
            self._form_pending = None
            self._form_sid = None
        if self.stop_seq != my_seq:
            log(f"idem={idem} dropped after /stop (seq changed)")
            return
        if not idle:
            await self.oc.interrupt(sid)
            await self.ch.send("⏱ 这条消息处理超过 30 分钟，已中断。",
                               reply_to=m.id)
            return
        try:
            msgs = await self.oc.get_messages(sid)
            # 先把本 prompt 之前、60s 补漏还没来得及送达的续写回复发掉并
            # 推进水位（2026-12-21 晚 bug 2：旧实现直接把水位跳到
            # msgs[-1]，用户赶在补漏周期前发消息时，窗口里未送达的续写
            # 文本被一起吞掉——见 _deliver_pending_before_prompt）。
            # 水位最终仍提交「最新一条」而非本轮 idle（本轮回复由
            # reply_after 负责；若恰有续写 turn 紧接着开跑，扫描侧会回看
            # 水位判定自己已开段，尾部不会丢，见 _scan_background_replies）。
            await self._deliver_pending_before_prompt(sid, msgs, idem)
            reply, outcome = self.oc.reply_after(msgs, idem)
        except Exception as e:  # noqa: BLE001
            log(f"idem={idem} read reply failed: {e}")
            return
        if not reply:
            if outcome == "failed":
                err = ""
                try:
                    err = self.oc.idle_error_after(msgs, idem)
                except Exception:  # noqa: BLE001
                    err = ""
                if err:
                    await self.ch.send(f"⚠️ opencode 执行失败：{err}",
                                       reply_to=m.id)
                    return
            tail = f"（outcome={outcome}）" if outcome else ""
            await self.ch.send(f"opencode 没有产生文本回复{tail}",
                               reply_to=m.id)
            return
        # 出站改指指令要在「失败前缀」拼接之前解析（保持「第一个非空行」
        # 语义在两种 outcome 下一致）
        snippet, reply, q_matched = parse_quote_directive(reply)
        if outcome == "failed":
            reply = f"⚠️ 本次执行失败：\n\n{reply[:3500]}"
        # reviewfix #4：发送前最后复查 /stop（被停的输出不发送）
        if self.stop_seq != my_seq:
            log(f"idem={idem} dropped before send (stopped)")
            return
        # 出站引用：默认不引用触发消息（2026-12-22 用户要求）；回复开头一行
        # [[quote: 片段]] 才引用同聊天里更早的用户消息（找不到/片段无效 →
        # 不引用，只记日志）
        reply_to = None
        if q_matched:
            target = self._resolve_quote_target(chat_key, snippet)
            if target is None:
                log(f"quote directive: no target for snippet "
                    f"len={len(snippet or '')} chat={chat_key}, "
                    f"sending without quote")
                reply_to = None
            else:
                reply_to = target
                log(f"quote directive: retarget quote to ref={target}")
        # 出站附件（白名单内才发；reviewfix #9）。
        # 2026-12-21 图文同条：有图片时不再「图片单独发、文字另发」，交给
        # send_inline 按原文顺序拼（TG 用 caption 把文字与图片合成一条消息）。
        # 引用随主回复走：send_inline / send 文本第一片引用 reply_to（文档
        # 上传无 reply 语义，不带引用——见 BRIDGE.md「引用」已知限制）。
        # 2026-12-22 起附件段抽成 _deliver_outbound_attachments，与后台续写
        # 补漏共用（修复续写回复里附件不发）；此处只留「发不发剩余文本」。
        # [[voice]] 显式语音标记（2026-12-22 语音输出接入 DeepSeek）：洗净后
        # 再进附件/文本出口（标记行绝不随 caption/文本外发）；语音只在「剩余
        # 纯文本」出口尝试——图文同条时文本已随 caption 发出，不重复转语音。
        reply, voice_vid = ext_mod.parse_voice_marker(reply)
        reply, force_text = ext_mod.parse_text_opt_out(reply)
        reply, inline_done = await self._deliver_outbound_attachments(
            reply, reply_to=reply_to)
        if inline_done:
            self.state["last_activity"] = time.time()
            self.save_state()
            return
        if not reply.strip():
            log(f"idem={idem}: reply was attachments-only, text skipped")
            self.state["last_activity"] = time.time()
            self.save_state()
            return
        # 生图仍留桩：接入后返回路径列表则 TODO 发送（channel 发送方法届时
        # 再补）；语音已真接入，走 _send_outbound_text（带标记转语音、
        # 失败回退发洗净文本）。
        # 语音输入（voice_default）：回复默认转语音（默认音色），除非回复
        # 开头写了 [[text]] 显式要求文字。
        if voice_vid is None and voice_default and not force_text:
            voice_vid = "stella"
        if ext_mod.EXT_ENABLED["image"]:
            gen = await ext_mod.generate_image(reply)
            if gen:
                gen = [x for x in gen if self.attach_allowed(x)]
                if gen:
                    log(f"ext generate_image returned {len(gen)} allowed file(s); "
                        f"sending not wired yet (TODO channel 生图发送方法)")
        await self._send_outbound_text(reply, reply_to=reply_to,
                                       voice_vid=voice_vid)
        self.state["last_activity"] = time.time()
        self.save_state()

    async def _wait_turn(self, sid, deadline, perm=True, my_seq=None):
        """等 session 空闲。

        perm 参数自 2026-12-22 起不再使用（保留签名兼容既有调用方）：权限与
        表单轮询已挪到常驻 _perm_daemon（start() 创建），与本 turn 无关——
        后台续写 turn、compact turn、桥接空闲期间同样有人轮询。"""
        return await self.oc.wait_loop(sid, deadline_ts=deadline)

    # ---------- 权限：本桥接树（主/extra/后代，跨 profile）一律自动允许 ----------
    async def _perm_daemon(self):
        """常驻权限/表单轮询：每 PERM_POLL_INTERVAL 一轮，与 turn 完全解耦。

        2026-12-22 修复（open-items「后台续写 turn 里的表单/权限没人推」）：
        原实现把轮询挂在 _wait_turn → _perm_loop，只有 chat/ntf/goal/summary
        turn 在跑时才有人轮询——子代理完成触发的后台续写 turn（无桥接 prompt
        不经 _wait_turn）、compact turn、桥接空闲期间都没人管，权限请求挂在
        半空用户收不到提示（实测 12-21 16:52 起 ses_d6686a6e… 一批挂 7h+）。

        每轮四件事：
        1) 主会话自己的待答权限 → 一律自动 once 放行（Assistant 自己的执行被
           挡时路由给自己无意义，维持 2026-12-20 拍板）；
        2) 同 location 全部待答权限（含 extra / 子代理 / 孙代理 / 另一
           profile 的树）→ 按树归属处置（2026-12-22 用户新决定「全交
           Assistant」）：本树（含兄弟实例已死时兜底）的不直接放行，进未决表
           排队，由泵投给主会话 Assistant 裁决（_adjudicate_perm）；兄弟实例
           活着就留给它；无关会话只告警一次，绝不代答；
        3) 泵：主会话空闲且无在途裁决/升级等待时，取队首 rid 启动裁决任务
           （Assistant 正跑 turn 时请求排队不打断，空闲再问；同一时刻至多一个
           裁决在途，升级给用户的也单槽）；
        4) 主会话 + 每个 extra session 的待填表单 → 提问用户（绝不自动代答）。
        """
        while True:
            try:
                # 1) 主会话自己的请求
                main = self.state.get("id")
                try:
                    pending = await self.oc.list_permissions(main) if main else []
                except oc_mod.OCError as e:
                    log(f"perm poll failed (non-fatal): {e}")
                    pending = []
                for r in pending or []:
                    rid = r.get("id")
                    try:
                        await self.oc.reply_permission(main, rid, decision="once")
                        log(f"AUTO-ALLOW permission: action={r.get('action')} "
                            f"n_resources={len(r.get('resources') or [])} "
                            f"requestID={rid} session={main[:14]}… "
                            f"time={ts_str(time.time())}")
                    except oc_mod.OCError as e:
                        await self._escalate_perm_failure(main, r, e)
                # 2) 同 location 其它会话的请求（extra/子代理/孙代理/另一 profile）
                #    2026-12-22 用户新决定：本树的不直接放行，排队交主会话
                #    Assistant 裁决；兄弟实例的树留给它；无关的只告警。
                try:
                    loc_pending = await self.oc.list_location_permissions(MAIN_DIRECTORY)
                except oc_mod.OCError:
                    loc_pending = []
                _bound_dict(self._perm_reqs, 2000)
                _bound_set(self._perm_terminal, 2000)
                for r in loc_pending or []:
                    rsid = r.get("sessionID")
                    rid = r.get("id")
                    if not rsid or not rid or rsid == main:
                        continue          # 主会话自己的已在上面处理
                    if rid in self._perm_terminal or rid in self._perm_reqs:
                        continue          # 已处理完 / 已在未决表（含升级等用户）
                    owner = await self._bridge_tree_owner(rsid)
                    if owner is None:
                        if rid not in self._perm_warned:
                            self._perm_warned.add(rid)
                            log(f"FOREIGN permission pending (not auto-answered): "
                                f"session={rsid} action={r.get('action')} "
                                f"n_resources={len(r.get('resources') or [])} "
                                f"requestID={rid} —— 非本桥接会话，不代答")
                        continue
                    if owner is not self:
                        # 兄弟实例的树：它活着就由它裁决；没起 daemon（单
                        # profile 独跑 / 停机中）则本实例兜底，投给自己的主会话
                        sib = getattr(owner, "_perm_task", None)
                        if sib is not None and not sib.done():
                            if rid not in self._perm_warned:
                                self._perm_warned.add(rid)
                                log(f"sibling-tree permission left to owner "
                                    f"instance: requestID={rid} "
                                    f"session={rsid[:14]}…")
                            continue
                        log(f"sibling instance not running, adopting request: "
                            f"requestID={rid} session={rsid[:14]}…")
                    self._perm_reqs[rid] = r
                    self._perm_queue.append(rid)
                    log(f"perm adjudication queued: requestID={rid} "
                        f"session={rsid[:14]}… action={r.get('action')} "
                        f"n_resources={len(r.get('resources') or [])}")
                # 3) 泵：空闲 + 无在途裁决 + 无升级等待 -> 取队首问 Assistant
                if (self._perm_queue
                        and (self._perm_adj_task is None
                             or self._perm_adj_task.done())
                        and self._perm_user is None and main):
                    try:
                        busy, _ = await self.oc.is_busy(main)
                    except oc_mod.OCError:
                        busy = True       # 查不清就等下轮，别抢跑
                    if not busy:
                        rid = self._perm_queue.pop(0)
                        self._perm_adj_rid = rid
                        self._perm_adj_task = asyncio.create_task(
                            self._adjudicate_perm(rid))
                # 4) 表单提问：主会话 + 每个 extra session（后台 turn 同样覆盖）
                form_sids = [main]
                for ent in (self.state.get("extra_sessions") or {}).values():
                    if isinstance(ent, dict) and ent.get("id"):
                        form_sids.append(ent["id"])
                for fsid in form_sids:
                    if not fsid:
                        continue
                    try:
                        forms = await self.oc.list_forms(fsid)
                    except oc_mod.OCError:
                        forms = []
                    for f in (forms or []):
                        await self._ask_form(fsid, f)
            except asyncio.CancelledError:
                raise
            except Exception as e:  # noqa: BLE001
                # 常驻任务：任何一轮的意外错误都不能让 daemon 挂掉
                log(f"perm daemon round failed (non-fatal): {e}")
            await asyncio.sleep(PERM_POLL_INTERVAL)

    async def _ask_form(self, sid, f):
        """发现待填表单 → 提问用户（沿用 2026-12-20 单等待语义，2026-12-22
        从 _perm_loop 提出来常驻化；同表单只发一次；表单属于哪个 session，
        答案就 reply 到哪个 session）。

        发送失败的旧行为是清标记下轮重问；常驻轮询下通道断着会变成每
        1.5s 空转刷日志——改为按 fid 计连续失败，达到 FORM_ASK_MAX_FAILURES
        次后放弃该表单提问（保留已通知标记不再重试、清掉等待槽避免吞掉
        用户消息；新表单不受影响）。
        """
        fid = f.get("id")
        if not fid or fid in self._form_notified:
            return
        self._form_notified.add(fid)
        self._form_cache[fid] = f
        if self._form_pending is None:
            self._form_pending = fid   # 下一条用户消息当作该表单的答案
            self._form_sid = sid        # 表单属于哪个 session 就答到哪个
        try:
            await self.ch.send(format_form_message(f))
            self._form_ask_failures.pop(fid, None)
            log(f"form {fid[:14]}… pending -> asked user "
                f"({len(_visible_fields(f))} field(s))")
        except Exception as e:  # noqa: BLE001
            fails = self._form_ask_failures.get(fid, 0) + 1
            self._form_ask_failures[fid] = fails
            log(f"form {fid[:14]}… ask send failed ({fails}/"
                f"{FORM_ASK_MAX_FAILURES}): {e}")
            if fails >= FORM_ASK_MAX_FAILURES:
                if self._form_pending == fid:
                    self._form_pending = None
                    self._form_sid = None
                log(f"form {fid[:14]}… ask abandoned after "
                    f"{FORM_ASK_MAX_FAILURES} failures (channel down?); "
                    f"form stays pending server-side")
                return
            # 未到上限：按旧行为清标记，下轮重试
            self._form_notified.discard(fid)
            if self._form_pending == fid:
                self._form_pending = None
                self._form_sid = None
            self._form_cache.pop(fid, None)

    async def _perm_failure_note(self, rid, r, text):
        """严重错误推聊天（同 rid 只推一次，共享 _perm_escalated 去重）。

        用户拍板「只在重大决定/严重错误时打扰」：这一类是「权限处理链路
        本身坏了」的告警（放行/拒绝失败、裁决超时/解析不了、升级送不出），
        收到的人可以人工处理或忽略。推送失败只记日志（通道可能正断着）。
        """
        if not rid or rid in self._perm_escalated:
            return
        self._perm_escalated.add(rid)
        _bound_set(self._perm_escalated, 2000)
        try:
            await self.ch.send(
                f"⚠️ {text}\n"
                f"action={r.get('action')} "
                f"session={str(r.get('sessionID'))[:18]}… requestID={rid}")
        except Exception as e:  # noqa: BLE001
            log(f"perm failure note send failed requestID={rid}: {e}")

    async def _escalate_perm_failure(self, rsid, r, err):
        """reply 放行/拒绝失败 → 复查该请求是否仍在：仍在才推聊天告警（一次）。

        请求已消失 = 另一实例抢先处理成功（多实例会轮询同一
        批请求），属正常竞态不算失败。
        """
        rid = r.get("id")
        if not rid:
            return
        try:
            still = any(x.get("id") == rid
                        for x in (await self.oc.list_permissions(rsid)) or [])
        except oc_mod.OCError as e:
            if e.status == 404:
                still = False        # 会话都没了，请求随之作废
            else:
                log(f"escalate recheck failed requestID={rid} (non-fatal): {e}")
                still = True        # 查不清就当还在：宁告警不漏告警
        if not still:
            log(f"perm reply failed requestID={rid} but request already "
                f"gone (answered elsewhere): {err}")
            return
        log(f"PERM REPLY FAILED requestID={rid}: {err}")
        await self._perm_failure_note(rid, r, "权限自动处理失败（reply 报错），可能需要人工处理")

    async def _bridge_tree_owner(self, sid):
        """sid 属于哪棵桥接树 → 拥有它的 Bridge 实例；无关会话返回 None。

        桥接根 = 本进程内全部 Bridge 实例的主会话与
        extra session（_BRIDGE_ROOTS 注册表；构造 / ensure_main_session /
        new_main_session / _ensure_extra_session 维护，/new 换代注销旧根）。
        判定：sid 本身是根 -> 拥有者；否则沿 parentID 链向上，链上节点是根
        -> 该根的拥有者。链断 / 走到根 / 成环 / 查不到（404 等）都算无关
        （None）。结果缓存（_child_cache：链上节点传递写入，存实例或 None）；
        查不到的不缓存（下轮重试，一条 GET）。
        """
        if not sid:
            return None
        _bound_set(self._child_cache, self._child_cap)
        _bound_set(self._perm_warned, 2000)
        if sid in _BRIDGE_ROOTS:
            return _BRIDGE_ROOTS[sid]
        if sid in self._child_cache:
            return self._child_cache[sid]
        chain, visited = [], set()
        cur, owner = sid, None
        while cur and cur not in visited:
            visited.add(cur)
            if cur in _BRIDGE_ROOTS:
                owner = _BRIDGE_ROOTS[cur]
                break
            if cur in self._child_cache:
                owner = self._child_cache[cur]
                break
            try:
                info = await self.oc.get_session(cur)
            except oc_mod.OCError as e:
                log(f"bridge-tree: get_session({cur}) failed: {e} "
                    f"—— 按无关会话处理（不缓存）")
                return None
            chain.append(cur)
            cur = info.get("parentID")
        for c in chain:
            self._child_cache[c] = owner
        return owner

    # ---------- 权限裁决：内部 prompt 投给主会话 Assistant（2026-12-22） ----------
    def _format_perm_adjudication(self, r):
        """裁决 prompt 正文（内部机器消费，回复不转发用户）。

        幂等 id 用 msg_perm_{rid}（服务端要求 msg_ 前缀；刻意不带本实例
        IDEM_PREFIX——reply_after 只在 msg_* 边界截断收集、续写补漏把这段
        当普通非桥接段跳过，裁决回复不会被任何聊天路径转发给用户）。
        """
        rsid = str(r.get("sessionID") or "?")
        res = r.get("resources") or []
        lines = ["【内部权限裁决 · 请直接回复决策，不要把这条当聊天消息】",
                 "另一个桥接会话的执行被权限挡住了。用户已授权：日常决定由你"
                 "（Assistant）全权裁决，只有重大决定或把握不大时才 escalate 给用户。",
                 f"- session: {rsid[:26]}…",
                 f"- action: {r.get('action')}",
                 f"- resources（{len(res)} 条）："]
        for x in res[:8]:
            lines.append(f"  - {str(x)[:200]}")
        if len(res) > 8:
            lines.append(f"  - …（共 {len(res)} 条，其余略）")
        lines.append(f"- requestID: {r.get('id')}")
        hint = _perm_highrisk_hint(r)
        if hint:
            lines.append(hint.rstrip("\n"))
        lines.append(
            "请回复（第一行，大小写不敏感）：\n"
            "  allow once | allow always | deny | escalate[: 原因]\n"
            "可另起一行附一句理由。escalate 会把这个问题转给用户裁决。"
            "你的回复由桥接机器解析执行，不会展示给用户。")
        return "\n".join(lines)

    async def _adjudicate_perm(self, rid):
        """单条裁决：投内部 prompt 给主会话 -> 等 Assistant 回复 -> 解析执行。

        结果四种：once/always -> reply_permission 放行；deny -> reject；
        escalate -> 转用户（占 _perm_user 单槽，请求留在未决表）；超时/
        解析不了 -> 默认拒绝 + 聊天告警（fail-closed：不放行也不悬挂）。
        同 rid 只投一次（发现侧未决表已去重；prompt 用固定幂等 id，重试
        重放安全）。任务崩溃也走 fail-closed。
        """
        r = self._perm_reqs.get(rid) or {}
        rsid = r.get("sessionID")
        main = self.state.get("id")
        try:
            if not rsid or not main:
                log(f"perm adjudication skipped (no session/main): "
                    f"requestID={rid}")
                self._perm_terminal.add(rid)
                self._perm_reqs.pop(rid, None)
                return
            idem = f"msg_perm_{rid}"
            delivered = False
            for attempt in range(1, PERM_PROMPT_MAX_FAILURES + 1):
                try:
                    await self.oc.prompt(main, self._format_perm_adjudication(r),
                                         idem_id=idem, delivery="queue")
                    delivered = True
                    break
                except oc_mod.OCError as e:
                    log(f"perm adjudication prompt attempt {attempt}/"
                        f"{PERM_PROMPT_MAX_FAILURES} failed requestID={rid}: {e}")
                    await asyncio.sleep(1.0)
            if not delivered:
                await self._perm_adjudication_give_up(rid, r, "裁决 prompt 投递失败")
                return
            idle = await self._wait_turn(
                main, deadline=time.time() + PERM_ADJUDICATE_TIMEOUT_S, perm=False)
            try:
                msgs = await self.oc.get_messages(main)
            except oc_mod.OCError as e:
                await self._perm_adjudication_give_up(rid, r, f"读裁决回复失败: {e}")
                return
            reply, _outcome = self.oc.reply_after(msgs, idem)
            decision = parse_perm_decision(reply)
            if decision is None:
                why = "裁决超时（默认拒绝）" if not idle else "裁决回复无法解析"
                if reply:
                    why += f"（回复开头: {str(reply)[:80]!r}）"
                await self._perm_adjudication_give_up(rid, r, why)
                return
            kind, reason = decision
            if kind == "escalate":
                await self._escalate_perm_to_user(rid, r, reason)
                return
            api = {"once": "once", "always": "always", "deny": "reject"}[kind]
            try:
                await self.oc.reply_permission(rsid, rid, decision=api)
                log(f"PERM ADJUDICATED: session={rsid[:14]}… requestID={rid} "
                    f"-> {kind} (by main Assistant) time={ts_str(time.time())}")
                self._perm_terminal.add(rid)
                self._perm_reqs.pop(rid, None)
            except oc_mod.OCError as e:
                await self._escalate_perm_failure(rsid, r, e)
                self._perm_terminal.add(rid)
                self._perm_reqs.pop(rid, None)
        except asyncio.CancelledError:
            raise
        except Exception as e:  # noqa: BLE001
            log(f"perm adjudication crashed (non-fatal): {e}")
            await self._perm_adjudication_give_up(rid, r, f"裁决任务异常: {e}")
        finally:
            if self._perm_adj_rid == rid:
                self._perm_adj_rid = None

    async def _perm_adjudication_give_up(self, rid, r, why):
        """裁决失败兜底（fail-closed）：默认拒绝 + 聊天告警一次。"""
        rsid = r.get("sessionID")
        try:
            await self.oc.reply_permission(rsid, rid, decision="reject")
            log(f"PERM ADJUDICATION FAILED: requestID={rid} -> default deny "
                f"({why})")
        except oc_mod.OCError as e:
            await self._escalate_perm_failure(rsid, r, e)
        await self._perm_failure_note(
            rid, r, f"权限裁决失败已默认拒绝（{why}）")
        self._perm_terminal.add(rid)
        self._perm_reqs.pop(rid, None)

    async def _escalate_perm_to_user(self, rid, r, reason):
        """Assistant 裁决 escalate -> 转问用户（单槽；请求留在未决表不重复投）。

        用户不回就一直等（与表单同语义，/stop 可取消并默认拒绝）；通道断
        送不出去则 fail-closed 默认拒绝。
        """
        rsid = str(r.get("sessionID") or "?")
        res = r.get("resources") or []
        res_preview = "; ".join(str(x)[:120] for x in res[:4])
        if len(res) > 4:
            res_preview += "…"
        self._perm_user = {"rid": rid, "sid": r.get("sessionID"),
                           "request": r, "at": time.time()}
        lines = ["🤝 Assistant 把一个权限决定转给你：",
                 f"action={r.get('action')}  session={rsid[:18]}…"]
        if reason:
            lines.append(f"Assistant 说明：{reason[:200]}")
        lines.append(f"对象：{res_preview}" if res_preview else "对象：（无）")
        lines.append(f"requestID={rid}")
        lines.append("请回复 allow（=once）/ allow always / deny。")
        try:
            await self.ch.send("\n".join(lines))
            log(f"perm escalated to user: requestID={rid} "
                f"session={rsid[:14]}… (Assistant: {reason or '?'})")
        except Exception as e:  # noqa: BLE001
            self._perm_user = None
            log(f"perm escalation send failed requestID={rid}: {e}")
            await self._perm_adjudication_give_up(rid, r, "升级推送发送失败")

    async def _answer_pending_perm_user(self, m, text):
        """升级等待期间的用户消息 -> 解析 allow/allow always/deny -> reply。

        解析不了提示重答（继续等待，同表单重答语义）；reply 失败推聊天告警。
        """
        slot = self._perm_user
        if not slot:
            return
        rid, rsid = slot["rid"], slot["sid"]
        r = slot.get("request") or {}
        decision = parse_perm_decision(text)
        kind = decision[0] if decision else None
        if kind not in ("once", "always", "deny"):
            log(f"perm user answer not recognized requestID={rid}, re-asking")
            try:
                await self.ch.send("⚠️ 没认出这个答案。请回复 "
                                   "allow / allow always / deny。")
            except Exception as e:  # noqa: BLE001
                log(f"perm re-ask send failed requestID={rid}: {e}")
            return                      # 保持等待槽，下一条继续当答案
        api = {"once": "once", "always": "always", "deny": "reject"}[kind]
        try:
            await self.oc.reply_permission(rsid, rid, decision=api)
            self._perm_user = None
            self._perm_terminal.add(rid)
            self._perm_reqs.pop(rid, None)
            log(f"PERM USER ADJUDICATED: requestID={rid} -> {kind} (by user)")
            try:
                await self.ch.send(f"已按你的裁决执行：{kind}。")
            except Exception as e:  # noqa: BLE001
                log(f"perm confirm send failed requestID={rid}: {e}")
        except oc_mod.OCError as e:
            self._perm_user = None
            self._perm_terminal.add(rid)
            self._perm_reqs.pop(rid, None)
            await self._escalate_perm_failure(rsid, r, e)
