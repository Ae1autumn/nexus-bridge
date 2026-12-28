#!/usr/bin/env python3
"""把模型输出的 GFM/Markdown 子集转成 Telegram HTML（parse_mode="HTML"）。

背景：桥接原先 parse_mode=None 纯文本发送，模型输出里的 **加粗**、# 标题、
``` 代码块 等原样显示成 Markdown 源码。直接开 Telegram MarkdownV2 又太脆
（GFM 表格/标题不支持，且大量符号必须逐字符转义，容易 400）。

做法（保守子集，任何未识别语法都按普通文本转义，绝不产生未转义的 < > &）：
- 围栏代码块 ```lang … ``` → <pre><code class="language-lang">（无 lang 用 <pre>）
- 行内 `code` → <code>
- 标题 # … → <b>…</b>（Telegram 没有标题标签）
- **bold** / __bold__ → <b>，~~strike~~ → <s>，*italic* / _italic_ → <i>
- [label](http/https/mailto/tg) → <a href>；其它协议只留 label
- > 引用 → <blockquote>；--- 分隔线 → ────────；列表 -/*/+ → •
- | 表格 | → 等宽 <pre>（去掉分隔行，列用 │ 连接）
- HTML 特殊字符统一转义

纯文本通道（无 parse_mode）走 md_to_plain(text)：同一套 GFM 子集
转成纯文本——只去标记、不加任何标签、不做转义，普通文本
（路径、下划线标识符等）原样保留，详见 md_to_plain 的 docstring。
"""
import html
import re

_LINK_RE = re.compile(r"\[([^\]\n]+)\]\(([^)\s]+)\)")
_IMG_RE = re.compile(r"!\[([^\]\n]*)\]\(([^)\s]+)\)")
_CODE_SPAN_RE = re.compile(r"`([^`\n]+)`")
_PLACEHOLDER_RE = re.compile(r"\x00(\d+)\x00")


def _esc(s):
    return html.escape(s or "", quote=False)


def _esc_attr(s):
    return html.escape(s or "", quote=True)


def _inline(s):
    """单行行内格式：先保护代码/链接，再转义，再加 em 标签，最后还原占位。"""
    slots = []

    def stash(v):
        slots.append(v)
        return f"\x00{len(slots) - 1}\x00"

    s = _CODE_SPAN_RE.sub(lambda m: stash("<code>" + _esc(m.group(1)) + "</code>"), s)

    def link(m):
        label, url = m.group(1), m.group(2)
        if not re.match(r"^(https?://|mailto:|tg://)", url, re.I):
            return label
        return stash(f'<a href="{_esc_attr(url)}">{_esc(label)}</a>')

    s = _IMG_RE.sub(lambda m: m.group(1) or "", s)
    s = _LINK_RE.sub(link, s)
    s = _esc(s)
    s = re.sub(r"\*\*(.+?)\*\*", r"<b>\1</b>", s, flags=re.S)
    s = re.sub(r"(?<!\w)__(?=\S)(.+?)(?<=\S)__(?!\w)", r"<b>\1</b>", s, flags=re.S)
    s = re.sub(r"~~(.+?)~~", r"<s>\1</s>", s, flags=re.S)
    s = re.sub(r"(?<!\*)\*(?!\s)([^*\n]+?)(?<!\s)\*(?!\*)", r"<i>\1</i>", s)
    s = re.sub(r"(?<![\w])_(?!\s)([^_\n]+?)(?<!\s)_(?![\w])", r"<i>\1</i>", s)

    def restore(m):
        idx = int(m.group(1))
        return slots[idx] if idx < len(slots) else ""

    # 允许占位里面再嵌占位（例如粗体包行内代码时其实不会发生，但兜一下）
    for _ in range(3):
        new = _PLACEHOLDER_RE.sub(restore, s)
        if new == s:
            break
        s = new
    return s


def md_to_html(text):
    lines = (text or "").replace("\r\n", "\n").replace("\r", "\n").split("\n")
    out = []
    i = 0
    n = len(lines)
    while i < n:
        line = lines[i]
        stripped = line.lstrip()

        # 围栏代码块
        m = re.match(r"^\s*(```+|~~~+)\s*([\w.+-]*)\s*$", line)
        if m:
            fence, lang = m.group(1), m.group(2)
            close_re = re.compile(r"^\s*" + re.escape(fence[0]) + r"{3,}\s*$")
            buf = []
            i += 1
            while i < n:
                if close_re.match(lines[i]):
                    i += 1
                    break
                buf.append(lines[i])
                i += 1
            body = _esc("\n".join(buf))
            if lang:
                out.append(f'<pre><code class="language-{_esc_attr(lang)}">'
                           f"{body}</code></pre>")
            else:
                out.append(f"<pre>{body}</pre>")
            continue

        # markdown 表格 → 等宽预格式化块
        if re.match(r"^\s*\|.*\|\s*$", line) and line.count("|") >= 2:
            rows = []
            while (i < n and re.match(r"^\s*\|.*\|\s*$", lines[i])
                   and lines[i].count("|") >= 2):
                row = lines[i].strip().strip("|")
                if not re.match(r"^[\s:\-|]+$", row):
                    cells = [c.strip() for c in row.split("|")]
                    rows.append(" │ ".join(cells))
                i += 1
            if rows:
                out.append("<pre>" + _esc("\n".join(rows)) + "</pre>")
            continue

        # 引用块
        if stripped.startswith(">"):
            q = []
            while i < n and lines[i].lstrip().startswith(">"):
                t = lines[i].lstrip()[1:]
                if t.startswith(" "):
                    t = t[1:]
                q.append(_inline(t))
                i += 1
            out.append("<blockquote>" + "\n".join(q) + "</blockquote>")
            continue

        # 标题
        m = re.match(r"^\s{0,3}(#{1,6})\s+(.*?)\s*#*\s*$", line)
        if m:
            out.append("<b>" + _inline(m.group(2)) + "</b>")
            i += 1
            continue

        # 水平分隔线
        if re.match(r"^\s*([-*_])(\s*\1){2,}\s*$", line):
            out.append("────────")
            i += 1
            continue

        # 无序列表
        m = re.match(r"^(\s*)[-*+]\s+(.*)$", line)
        if m:
            indent = m.group(1).replace("\t", "  ")
            out.append(indent + "• " + _inline(m.group(2)))
            i += 1
            continue

        out.append(_inline(line))
        i += 1
    return "\n".join(out)


def _inline_plain(s):
    """单行行内的纯文本化（纯文本通道用）：与 _inline 同一套保护顺序，但只去
    标记、不转义、不加标签；占位符里的内容（代码/链接/图片）原样保留。
    """
    slots = []

    def stash(v):
        slots.append(v)
        return f"\x00{len(slots) - 1}\x00"

    # 行内 code：去反引号保留内容
    s = _CODE_SPAN_RE.sub(lambda m: stash(m.group(1)), s)

    # 图片 ![alt](url) → alt（空则 url）；先于链接处理
    s = _IMG_RE.sub(lambda m: m.group(1) or m.group(2), s)

    def link(m):
        label, url = m.group(1), m.group(2)
        if not re.match(r"^(https?://|mailto:|tg://)", url, re.I):
            return label
        if label.strip() == url.strip():
            return stash(label.strip() or url)
        # label 留在主流里继续去强调标记，url 进占位
        return label + " (" + stash(url) + ")"

    s = _LINK_RE.sub(link, s)
    s = re.sub(r"\*\*(.+?)\*\*", r"\1", s, flags=re.S)
    s = re.sub(r"(?<!\w)__(?=\S)(.+?)(?<=\S)__(?!\w)", r"\1", s, flags=re.S)
    s = re.sub(r"~~(.+?)~~", r"\1", s, flags=re.S)
    s = re.sub(r"(?<!\*)\*(?!\s)([^*\n]+?)(?<!\s)\*(?!\*)", r"\1", s)
    s = re.sub(r"(?<![\w])_(?!\s)([^_\n]+?)(?<!\s)_(?![\w])", r"\1", s)

    def restore(m):
        idx = int(m.group(1))
        return slots[idx] if idx < len(slots) else ""

    for _ in range(3):
        new = _PLACEHOLDER_RE.sub(restore, s)
        if new == s:
            break
        s = new
    return s

def md_to_plain(text):
    """GFM 子集 → 纯文本（纯文本通道无 Markdown 渲染，原样发会显示源码）。

    与 md_to_html 同一套块级识别（围栏代码块/表格/引用/标题/分隔线/列表），
    行内走 _inline_plain：
    - **bold** / __bold__ / *italic* / _italic_ / ~~strike~~ 去标记留文字
      （「foo_bar_baz 不拆」的下划线保护与 _inline 一致）
    - 标题去 # 留文字；行内 `code` 去反引号留内容
    - 围栏代码块去掉 ``` 围栏行，代码正文原样保留（不转义、不加标签）
    - [label](url)：http/https/mailto/tg → "label (url)"（label 与 url 相同
      则只留一个）；其它协议只留 label；![alt](url) → alt（空则 url）
    - > 引用去前缀；--- → ────────；-/*/+ 列表 → • （保留缩进）；
      表格与 TG 版同逻辑：去分隔行、列用 " │ " 拼
    - 不做 HTML 转义、不产生任何标签；普通文本（路径、下划线标识符）原样
    """
    lines = (text or "").replace("\r\n", "\n").replace("\r", "\n").split("\n")
    out = []
    i = 0
    n = len(lines)
    while i < n:
        line = lines[i]
        stripped = line.lstrip()

        # 围栏代码块：去围栏行，正文原样（纯文本）
        m = re.match(r"^\s*(```+|~~~+)\s*([\w.+-]*)\s*$", line)
        if m:
            fence = m.group(1)
            close_re = re.compile(r"^\s*" + re.escape(fence[0]) + r"{3,}\s*$")
            buf = []
            i += 1
            while i < n:
                if close_re.match(lines[i]):
                    i += 1
                    break
                buf.append(lines[i])
                i += 1
            if buf:
                out.append("\n".join(buf))
            continue

        # 表格 → 逐行 " │ " 拼接（去掉分隔行），与 TG 版同逻辑
        if re.match(r"^\s*\|.*\|\s*$", line) and line.count("|") >= 2:
            rows = []
            while (i < n and re.match(r"^\s*\|.*\|\s*$", lines[i])
                   and lines[i].count("|") >= 2):
                row = lines[i].strip().strip("|")
                if not re.match(r"^[\s:\-|]+$", row):
                    cells = [c.strip() for c in row.split("|")]
                    rows.append(" │ ".join(cells))
                i += 1
            if rows:
                out.append("\n".join(rows))
            continue

        # 引用块：去 > 前缀
        if stripped.startswith(">"):
            q = []
            while i < n and lines[i].lstrip().startswith(">"):
                t = lines[i].lstrip()[1:]
                if t.startswith(" "):
                    t = t[1:]
                q.append(_inline_plain(t))
                i += 1
            out.append("\n".join(q))
            continue

        # 标题：去 # 留文字
        m = re.match(r"^\s{0,3}(#{1,6})\s+(.*?)\s*#*\s*$", line)
        if m:
            out.append(_inline_plain(m.group(2)))
            i += 1
            continue

        # 水平分隔线
        if re.match(r"^\s*([-*_])(\s*\1){2,}\s*$", line):
            out.append("────────")
            i += 1
            continue

        # 无序列表：-/*/+ → •（保留缩进）
        m = re.match(r"^(\s*)[-*+]\s+(.*)$", line)
        if m:
            indent = m.group(1).replace("\t", "  ")
            out.append(indent + "• " + _inline_plain(m.group(2)))
            i += 1
            continue

        out.append(_inline_plain(line))
        i += 1
    return "\n".join(out)

def render_chunks(text, chunk_fn, size, max_html):
    """把原文分片并逐片转 HTML；某片 HTML 超长时对半再分。

    chunk_fn(text, size) 由 channel.chunks 传入，避免循环 import。
    """
    def rec(raw):
        h = md_to_html(raw)
        if len(h) <= max_html or len(raw) <= 120:
            return [(raw, h)]
        mid = len(raw) // 2
        nl = raw.rfind("\n", 0, mid)
        if nl > mid // 2:
            mid = nl + 1
        return rec(raw[:mid]) + rec(raw[mid:])

    out = []
    for c in chunk_fn(text, size):
        if c:
            out.extend(rec(c))
    return out
