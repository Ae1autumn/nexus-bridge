#!/usr/bin/env python3
"""媒体扩展接口——语音双后端（2026-12-22）：默认 ASR=本地 SenseVoice
（sherpa-onnx CPU，免费无 key）、TTS=edge-tts（微软神经语音，免费无 key）；
DeepSeek 保留为后备（env NEXUS_ASR_BACKEND / NEXUS_TTS_BACKEND 可强制
切回）。生图仍留桩。

core 只依赖本模块的函数签名与返回约定；通道/服务细节全部封在本文件里。

通用契约（与旧桩一致）：
- 全部为 async 函数（core 侧统一 await）；
- 返回 None（或 send_voice 的 False）一律表示【未接入/未处理/失败】，
  调用方走原有默认路径（回固定提示或发原文本）；
- 返回非 None 表示【已处理】，调用方按对应分支继续；
- 任何失败只记一行非致命日志（绝不带 API key、不打长响应体），不抛错。

DeepSeek key：环境变量 DEEPSEEK_API_KEY（key 只进内存与 Authorization 头，
绝不打印/落日志）。无 key 时所有语音功能视为未接入（返回 None/False，不炸）。

1. voice_to_text(client, message) -> str | None   [开关 voice_in]
   Telethon 语音/音频入站 → 文字：
   - client.download_media(message, file=tmpdir) 下载；
   - ffmpeg 统一转 16k 单声道 16-bit PCM wav；ffprobe 测时长 > 120s 时
     用 -f segment -segment_time 110 切段逐段转写、按序拼接（DeepSeek
     ASR 单请求 ≤120s / ≤8MiB）；
   - 默认逐段本地识别（SenseVoice int8，模型目录默认仓库下
     models/sense-voice/，可用 env VOICE_MODEL_DIR 覆盖）；模型缺失/加载失败/任一段识别失败 → 整条
     自动回退 DeepSeek ASR（multipart，字段 file；无 key 则 None）；
   - 成功返回 strip 后的文本；两后端都失败 → None（core 回
     VOICE_IN_STUB_HINT 固定提示）。

2. text_to_voice(text, voice_id="stella") -> bytes | None   [开关 voice_out]
   回复文本 → 音频 bytes（默认 edge-tts mp3 24k/48kbps；失败回退 DeepSeek
   TTS wav，filter_markdown=true）。edge 无计费限制，但设长文本保护
   （>5000 字拒发回文字，不回退云端）；走 DeepSeek 时仍按计费字符
   （1 汉字=2、其余=1，>10000 拒发）。返回 None = 未接入/超限/失败。

3. parse_voice_marker(text) -> (clean_text, voice_id | None)
   TTS 触发用**显式标记**（只影响文字回复，避免每条回复都被转语音）：
   回复的第一个非空行整行形如 [[voice]] / [[voice:stella]] /
   [[voice:tide]] / [[voice:edge音色名]]（voice 大小写不敏感、允许前导
   空白）才转语音；音色三选：语义名 stella（女，默认）/ tide（男）、
   或直接写 edge 音色名（如 [[voice:zh-CN-YunxiNeural]]）；未知名回退
   默认 stella；无标记返回 (原文本, None)（行为与接入前完全一致）。
   有标记时 clean_text = 去掉标记行后的剩余文本——标记行绝不发给用户。

4. send_voice(channel, reply_to, text, voice_id=None) -> bool   [开关 voice_out]
   text 已是去掉标记的干净文本：text_to_voice 合成音频（wav/mp3）→ ffmpeg 转
   Ogg Opus（libopus 32k 单声道 48k）→ channel.send_voice_note 发语音条。
   True = 已发（core 跳过文本发送）；False/异常 = 回退发干净文本。
   通道没有 send_voice_note → False 回退文字。

5. generate_image(text) -> list[str] | None          [开关 image，仍留桩]
   未接入：返回 None（core 直接发原文本）。
"""

import array
import asyncio
import ctypes
import gc
import json
import os
import re
import shutil
import subprocess
import tempfile
import threading
import time
import urllib.error
import urllib.request
import uuid
import wave
from pathlib import Path

from common import log
from mdrender import md_to_plain

BASE = Path(__file__).resolve().parent
ASR_URL = "https://api.deepseek.com/v1/tools/asr"
TTS_URL = "https://api.deepseek.com/v1/tools/tts"
ASR_TIMEOUT_S = 120          # ASR 上传+识别（含 120s 上限的音频）
TTS_TIMEOUT_S = 120          # TTS 合成
ASR_MAX_BYTES = 8 * 1024 * 1024   # DeepSeek ASR 单请求 ≤8MiB
ASR_MAX_DURATION_S = 120.0   # DeepSeek ASR 单请求 ≤120s
ASR_SEGMENT_S = 110          # 超长切段步长（留 10s 余量）
TTS_MAX_BILLING_CHARS = 10000    # DeepSeek TTS 计费字符上限
TTS_VOICES = ("stella", "tide")   # 语义音色：stella=女（默认）tide=男

# ---------- 语音后端选择（环境变量可覆盖；默认 ASR=local、TTS=edge） ----------
ASR_BACKEND = (os.environ.get("NEXUS_ASR_BACKEND") or "local").strip().lower()
TTS_BACKEND = (os.environ.get("NEXUS_TTS_BACKEND") or "edge").strip().lower()
_voice_model_raw = (os.environ.get("VOICE_MODEL_DIR") or "").strip()
if _voice_model_raw:
    _vm_p = Path(_voice_model_raw).expanduser()
    VOICE_MODEL_DIR = str(_vm_p if _vm_p.is_absolute() else BASE / _vm_p)
else:
    VOICE_MODEL_DIR = str(BASE / "models" / "sense-voice")
ASR_NUM_THREADS = 1               # SenseVoice CPU 线程数（2C 机器留核给事件循环）
ASR_IDLE_UNLOAD_S = 1800.0        # 本地 ASR 空闲超时自动卸载（秒；env
                                  # NEXUS_ASR_IDLE_UNLOAD_S 覆盖；<=0 关闭）
try:
    ASR_IDLE_UNLOAD_S = float(os.environ.get("NEXUS_ASR_IDLE_UNLOAD_S")
                              or ASR_IDLE_UNLOAD_S)
except ValueError:
    ASR_IDLE_UNLOAD_S = 1800.0    # env 非法值回默认
EDGE_TTS_MAX_CHARS = 5000          # edge 长文本保护：超限拒发回文字（不回退云端）
EDGE_DEFAULT_VOICE = "zh-TW-YunJheNeural"           # stella 对应的默认 edge 音色
EDGE_TTS_RATE = "+10%"             # edge 默认语速
EDGE_VOICE_RATE_OVERRIDE = {"zh-TW-YunJheNeural": "+0%"}  # 该音色不支持调语速（带 rate 直接 1006）
EDGE_VOICE_MAP = {"stella": EDGE_DEFAULT_VOICE,
                  "tide": "zh-CN-YunxiNeural"}       # tide=男声
EDGE_VOICE_RE = re.compile(        # 允许 [[voice:zh-CN-XxxNeural]] 直写 edge 音色名
    r"^[A-Za-z]{2,3}-[A-Za-z]{2,4}-[A-Za-z0-9]+Neural$", re.IGNORECASE)

FFMPEG = "ffmpeg"
FFPROBE = "ffprobe"

# [[voice]] / [[voice:音色] 出站显式标记（第一个非空行、整行匹配）。
VOICE_MARKER_RE = re.compile(
    r"^\s*\[\[\s*voice\s*(?::\s*([^\]\s]+))?\s*\]\]\s*$", re.IGNORECASE)

EXT_ENABLED = {"voice_in": True, "voice_out": True, "image": False}

VOICE_IN_STUB_HINT = "🎙 这条语音没转成文字（未配置或转写失败），请发文字或重试。"


# ---------- key（仅 env；绝不打印） ----------

def _load_api_key():
    """读 DeepSeek key：仅环境变量 DEEPSEEK_API_KEY。
    缺失 → None（语音功能整体视为未接入）。"""
    key = (os.environ.get("DEEPSEEK_API_KEY") or "").strip()
    return key or None


_API_KEY = _load_api_key()


def get_api_key():
    """当前生效的 DeepSeek key（无 = None）。测试可 monkeypatch 本函数。"""
    return _API_KEY


# ---------- 出站标记 / 计费字符 ----------

def normalize_voice_id(voice_id):
    """音色 id 归一：语义名 stella/tide（小写）、edge 音色名原样保留
    （如 zh-CN-YunxiNeural，需匹配 ^xx-XX-YyyNeural 形式）；None/空/
    未知名 → "stella"（默认女声）。"""
    v = (voice_id or "").strip()
    if not v:
        return "stella"
    lv = v.lower()
    if lv in TTS_VOICES:
        return lv
    if EDGE_VOICE_RE.match(v):
        return v
    return "stella"


def parse_voice_marker(text):
    """解析回复开头的 [[voice[:音色]] 显式语音标记行。

    只看第一个非空行、必须整行匹配（voice 大小写不敏感、允许前导空白）；
    音色经 normalize_voice_id 归一（stella/tide/edge 音色名；未知名回退
    默认 "stella"、无参数默认 "stella"）；未命中（含标记在文中不在开头）
    → (原文, None)。剩余文本保留原有缩进，只去掉首尾换行。
    """
    text = text or ""
    lines = text.splitlines()
    i = 0
    while i < len(lines) and not lines[i].strip():
        i += 1
    if i >= len(lines):
        return text, None
    m = VOICE_MARKER_RE.match(lines[i])
    if not m:
        return text, None
    voice_id = normalize_voice_id(m.group(1))
    rest = "\n".join(lines[i + 1:]).strip("\n")
    return rest, voice_id


TEXT_OPT_OUT_RE = re.compile(r"^\s*\[\[\s*text\s*\]\]\s*$", re.IGNORECASE)

def parse_text_opt_out(text):
    """回复开头一行写 [[text]] → 强制文字回复（语音输入默认语音回复时
    用来关掉语音）。只看首个非空行、整行匹配；命中返回 (去掉该行后的文本,
    True)，否则 (原文, False)。"""
    text = text or ""
    lines = text.splitlines()
    i = 0
    while i < len(lines) and not lines[i].strip():
        i += 1
    if i >= len(lines) or not TEXT_OPT_OUT_RE.match(lines[i]):
        return text, False
    rest = "\n".join(lines[i + 1:]).strip("\n")
    return rest, True

def _is_cjk_ideograph(ch):
    """是否汉字（CJK 统一表意文字区段；DeepSeek 计费 1 汉字 = 2 字符）。"""
    cp = ord(ch)
    return (0x3400 <= cp <= 0x4DBF      # 扩展 A
            or 0x4E00 <= cp <= 0x9FFF   # 基本区
            or 0xF900 <= cp <= 0xFAFF   # 兼容表意
            or 0x20000 <= cp <= 0x2FA1F)  # 扩展 B+


def tts_billing_chars(text):
    """DeepSeek TTS 计费字符数：汉字 2、其余（字母/数字/空格/标点）1。"""
    return sum(2 if _is_cjk_ideograph(ch) else 1 for ch in (text or ""))


# ---------- ffmpeg / ffprobe（同步；async 侧用 to_thread 跑） ----------

def _run_cmd(args):
    """跑一条 ffmpeg/ffprobe 命令，返回 (returncode, stdout)。失败 (None, None)。"""
    try:
        p = subprocess.run(args, capture_output=True, timeout=300)
        return p.returncode, p.stdout
    except (OSError, subprocess.TimeoutExpired) as e:
        log(f"ext media cmd failed (non-fatal): {type(e).__name__}")
        return None, None


def _probe_duration(path):
    """ffprobe 取音频时长（秒）；失败 → None。"""
    rc, out = _run_cmd([
        FFPROBE, "-v", "error", "-show_entries", "format=duration",
        "-of", "default=noprint_wrappers=1:nokey=1", str(path)])
    if rc != 0:
        return None
    try:
        return float((out or b"").decode("utf-8", "replace").strip())
    except ValueError:
        return None


def _prepare_asr_wavs(src, outdir):
    """入站音频 → DeepSeek ASR 可收的 16k 单声道 16-bit PCM wav 列表。

    时长 > 120s → ffmpeg -f segment 每 110s 切段；否则整段一个 wav。
    返回有序 wav 路径列表；失败/产物为空 → 空列表。单段 110s@16k mono
    ≈ 3.4MiB，天然满足 ≤8MiB；仍逐段做保险检查（超限/空文件剔除并记日志）。
    """
    dur = _probe_duration(src)
    if dur is not None and dur > ASR_MAX_DURATION_S:
        pattern = str(Path(outdir) / "seg%03d.wav")
        rc, _ = _run_cmd([
            FFMPEG, "-y", "-i", str(src), "-ac", "1", "-ar", "16000",
            "-c:a", "pcm_s16le", "-f", "segment",
            "-segment_time", str(int(ASR_SEGMENT_S)), pattern])
        if rc != 0:
            return []
        segs = sorted(Path(outdir).glob("seg*.wav"))
    else:
        dst = Path(outdir) / "a.wav"
        rc, _ = _run_cmd([
            FFMPEG, "-y", "-i", str(src), "-ac", "1", "-ar", "16000",
            "-c:a", "pcm_s16le", str(dst)])
        if rc != 0:
            return []
        segs = [dst]
    out = []
    for p in segs:
        try:
            size = p.stat().st_size
        except OSError:
            size = 0
        if size <= 0:
            log(f"ext asr wav segment empty, skipped: {p.name}")
            continue
        if size > ASR_MAX_BYTES:
            log(f"ext asr wav segment {size} bytes > {ASR_MAX_BYTES}, "
                f"skipped: {p.name}")
            continue
        out.append(p)
    return out


def _wav_to_ogg(wav_path, ogg_path):
    """TTS 音频（wav 或 mp3，ffmpeg 按内容嗅探容器）→ Ogg Opus 语音条
    （32k 单声道 48k）。成功 True。"""
    rc, _ = _run_cmd([
        FFMPEG, "-y", "-i", str(wav_path), "-ac", "1", "-ar", "48000",
        "-c:a", "libopus", "-b:a", "32k", str(ogg_path)])
    if rc != 0:
        log("ext wav->ogg convert failed (non-fatal)")
        return False
    try:
        return Path(ogg_path).stat().st_size > 0
    except OSError:
        return False


# ---------- 本地 ASR（sherpa-onnx SenseVoice；懒加载进程内复用） ----------

_ASR_RECOGNIZER = None
_ASR_LOAD_FAILED = False
_ASR_LOAD_LOCK = threading.Lock()
_ASR_LAST_USE = 0.0           # 最近一次使用（time.monotonic()；加载成功时打点）
_ASR_INFLIGHT = 0              # 正在进行的本地解码数（锁内增减；>0 时不卸载）
_ASR_REAPER_STARTED = False    # 空闲卸载 reaper 只启动一次（锁内判定）
_ASR_REAPER_CHECK_S = 30       # reaper 巡检间隔（秒）


def _local_asr_ready():
    """本地模型文件是否就位（只查存在，不加载；缺失时上层回退 DeepSeek）。"""
    d = Path(VOICE_MODEL_DIR)
    return (d / "model.int8.onnx").is_file() and (d / "tokens.txt").is_file()


def _get_local_recognizer():
    """懒加载 SenseVoice recognizer 并进程内复用（首次加载约几秒）。
    未装包/加载失败 → None，且失败只试一次（进程内不再重试，防每次请求
    都白等几秒），上层自动回退 DeepSeek。"""
    global _ASR_RECOGNIZER, _ASR_LOAD_FAILED, _ASR_LAST_USE
    if _ASR_RECOGNIZER is not None:
        return _ASR_RECOGNIZER
    with _ASR_LOAD_LOCK:
        if _ASR_RECOGNIZER is not None:
            return _ASR_RECOGNIZER
        if _ASR_LOAD_FAILED:
            return None
        if not _local_asr_ready():
            log(f"ext local asr model missing under {VOICE_MODEL_DIR} "
                f"(non-fatal)")
            return None
        try:
            import sherpa_onnx
        except ImportError:
            log("ext local asr: sherpa_onnx not installed (non-fatal)")
            _ASR_LOAD_FAILED = True
            return None
        try:
            _ASR_RECOGNIZER = sherpa_onnx.OfflineRecognizer.from_sense_voice(
                model=str(Path(VOICE_MODEL_DIR) / "model.int8.onnx"),
                tokens=str(Path(VOICE_MODEL_DIR) / "tokens.txt"),
                num_threads=ASR_NUM_THREADS, language="auto", use_itn=True)
        except Exception as e:  # noqa: BLE001
            log(f"ext local asr load failed (non-fatal): {type(e).__name__}")
            _ASR_LOAD_FAILED = True
            return None
        log("ext local asr ready (sense-voice int8, threads="
            f"{ASR_NUM_THREADS})")
        _ASR_LAST_USE = time.monotonic()
    _start_asr_reaper_once()
    return _ASR_RECOGNIZER


def _start_asr_reaper_once():
    """首次成功加载后启动空闲卸载 reaper（daemon 线程，只启动一个）。"""
    global _ASR_REAPER_STARTED
    if _ASR_REAPER_STARTED:
        return
    with _ASR_LOAD_LOCK:
        if _ASR_REAPER_STARTED:
            return
        _ASR_REAPER_STARTED = True
    threading.Thread(target=_asr_idle_reaper,
                     name="asr-idle-reaper", daemon=True).start()


def _asr_idle_reaper():
    """空闲卸载巡检（daemon 线程）：每 ASR_REAPER_CHECK_S 秒看一次，
    recognizer 在位、无 in-flight 解码、距最后使用超过 ASR_IDLE_UNLOAD_S
    → 置 None 释放（下一条语音走原有懒加载路径重载，非失败，不动
    _ASR_LOAD_FAILED）；随后 gc.collect + 尽力 malloc_trim 归还内存。
    判定在 _ASR_LOAD_LOCK 内做；丢引用与内存回收都在解锁后做。
    任何异常只记一行日志，绝不让线程退出。"""
    global _ASR_RECOGNIZER
    while True:
        try:
            time.sleep(_ASR_REAPER_CHECK_S)
            if ASR_IDLE_UNLOAD_S <= 0:
                continue  # 显式关闭卸载
            idle = None
            with _ASR_LOAD_LOCK:
                if _ASR_RECOGNIZER is None or _ASR_INFLIGHT > 0:
                    continue
                idle = time.monotonic() - _ASR_LAST_USE
                if idle < ASR_IDLE_UNLOAD_S:
                    continue
            # 锁内只判定；解锁后再真正丢引用（在途解码持有本地引用，
            # 对象存活不受影响，下次调用照常走懒加载重载）
            _ASR_RECOGNIZER = None
            log(f"ext local asr unloaded (idle {idle:.0f}s)")
            gc.collect()
            try:
                ctypes.CDLL("libc.so.6").malloc_trim(0)
            except Exception:  # noqa: BLE001  非 glibc / 符号缺失 → 忽略
                pass
        except Exception as e:  # noqa: BLE001
            log(f"ext local asr reaper error (non-fatal): "
                f"{type(e).__name__}")


def _asr_local_segment(wav_path):
    """16k 单声道 16-bit PCM wav → 文本（SenseVoice，CPU 同步调用，
    async 侧用 to_thread 跑）。识别失败 → None。
    计入 in-flight（锁内增减）并刷新最后使用时间：空闲卸载只在无
    in-flight 时进行；即便中途被卸载，本地引用 rec 也保证对象存活到
    本次解码结束。"""
    rec = _get_local_recognizer()
    if rec is None:
        return None
    global _ASR_INFLIGHT, _ASR_LAST_USE
    with _ASR_LOAD_LOCK:
        _ASR_INFLIGHT += 1
        _ASR_LAST_USE = time.monotonic()
    try:
        try:
            with wave.open(str(wav_path), "rb") as w:
                raw = w.readframes(w.getnframes())
            feats = [s / 32768.0 for s in array.array("h", raw)]
        except Exception as e:  # noqa: BLE001
            log(f"ext local asr read wav failed (non-fatal): {type(e).__name__}")
            return None
        try:
            stream = rec.create_stream()
            stream.accept_waveform(16000, feats)
            rec.decode_stream(stream)
        except Exception as e:  # noqa: BLE001
            log(f"ext local asr decode failed (non-fatal): {type(e).__name__}")
            return None
        return (stream.result.text or "").strip() or None
    finally:
        with _ASR_LOAD_LOCK:
            _ASR_INFLIGHT -= 1
            _ASR_LAST_USE = time.monotonic()


# ---------- DeepSeek HTTP（同步；async 侧用 to_thread 跑） ----------

def _asr_request(wav_path):
    """POST DeepSeek ASR（multipart，字段 file）。成功返回 strip 文本；失败 None。"""
    key = get_api_key()
    if not key:
        return None
    try:
        with open(wav_path, "rb") as f:
            payload = f.read()
    except OSError as e:
        log(f"ext asr read file failed: {type(e).__name__}")
        return None
    boundary = "nb-voice-" + uuid.uuid4().hex
    body = b"".join([
        ("--" + boundary + "\r\n"
         'Content-Disposition: form-data; name="file"; filename="a.wav"\r\n'
         "Content-Type: audio/wav\r\n\r\n").encode("utf-8"),
        payload,
        ("\r\n--" + boundary + "--\r\n").encode("utf-8"),
    ])
    req = urllib.request.Request(
        ASR_URL, data=body, method="POST",
        headers={"Authorization": f"Bearer {key}",
                 "Content-Type": f"multipart/form-data; boundary={boundary}"})
    try:
        with urllib.request.urlopen(req, timeout=ASR_TIMEOUT_S) as resp:
            if not (200 <= resp.status < 300):
                log(f"deepseek asr HTTP {resp.status} (non-fatal)")
                return None
            raw = resp.read()
    except urllib.error.HTTPError as e:
        log(f"deepseek asr HTTP {e.code} (non-fatal)")
        return None
    except Exception as e:  # noqa: BLE001  超时 / 连接失败 / 解码
        log(f"deepseek asr request failed (non-fatal): {type(e).__name__}")
        return None
    try:
        data = json.loads(raw.decode("utf-8"))
    except Exception:  # noqa: BLE001
        log("deepseek asr returned non-JSON (non-fatal)")
        return None
    text = str(data.get("text") or "").strip()
    return text or None


def _tts_request(text, voice_id):
    """POST DeepSeek TTS（JSON）。成功返回 wav bytes；失败 None。"""
    key = get_api_key()
    if not key:
        return None
    body = json.dumps({"text": text, "voice_id": voice_id, "format": "wav",
                      "filter_markdown": True}, ensure_ascii=False).encode("utf-8")
    req = urllib.request.Request(
        TTS_URL, data=body, method="POST",
        headers={"Authorization": f"Bearer {key}",
                 "Content-Type": "application/json"})
    try:
        with urllib.request.urlopen(req, timeout=TTS_TIMEOUT_S) as resp:
            if not (200 <= resp.status < 300):
                log(f"deepseek tts HTTP {resp.status} (non-fatal)")
                return None
            data = resp.read()
    except urllib.error.HTTPError as e:
        # 错误体只留前 160 字节做排障线索（可能含 Content Exists Risk 等
        # 短错误说明；绝不打请求体/长响应）
        snippet = b""
        try:
            snippet = e.read()[:160]
        except Exception:  # noqa: BLE001
            pass
        log(f"deepseek tts HTTP {e.code} "
            f"{snippet.decode('utf-8', 'replace')!r} (non-fatal)")
        return None
    except Exception as e:  # noqa: BLE001
        log(f"deepseek tts request failed (non-fatal): {type(e).__name__}")
        return None
    return data or None


async def _edge_tts_synth(text, edge_voice):
    """edge-tts 流式合成 mp3 bytes（免费无 key；默认 24k/48kbps）。
    未安装/网络失败 → None（上层回退 DeepSeek TTS）。"""
    try:
        import edge_tts
    except ImportError:
        log("ext edge_tts not installed (non-fatal)")
        return None
    # edge 端点偶发 ConnectionClosedBeforeAudio（实测 25-12-25 连发多条后频繁），
    # 单次失败就回退 DeepSeek 会让用户听到旧默认音色（stella）。重试 3 次。
    for attempt in range(1, 4):
        try:
            chunks = []
            comm = edge_tts.Communicate(
                text, edge_voice,
                rate=EDGE_VOICE_RATE_OVERRIDE.get(edge_voice, EDGE_TTS_RATE))
            async for chunk in comm.stream():
                if chunk.get("type") == "audio":
                    chunks.append(chunk["data"])
            data = b"".join(chunks)
            if data:
                return data
            log(f"ext edge tts empty audio (attempt {attempt}/3, non-fatal)")
        except Exception as e:  # noqa: BLE001
            log(f"ext edge tts synth failed (attempt {attempt}/3, non-fatal): "
                f"{type(e).__name__}")
        if attempt < 3:
            await asyncio.sleep(1.5 * attempt)
    return None


# ---------- 对外接口（全部 async；失败一律 None/False，不抛） ----------

async def voice_to_text(client, message):
    """语音/音频入站 → 文字。默认本地 SenseVoice；模型缺失/任一段识别
    失败 → 整条自动回退 DeepSeek ASR（无 key/下载失败/全部失败 → None）。"""
    if not EXT_ENABLED["voice_in"]:
        return None
    use_local = ASR_BACKEND == "local" and _local_asr_ready()
    if not use_local and not get_api_key():
        return None
    tmpdir = tempfile.mkdtemp(prefix="nb-voice-")
    try:
        try:
            path = await client.download_media(message, file=tmpdir)
        except Exception as e:  # noqa: BLE001
            log(f"ext voice download failed (non-fatal): {type(e).__name__}")
            return None
        if not path:
            log("ext voice download returned no path (non-fatal)")
            return None
        try:
            wavs = await asyncio.to_thread(_prepare_asr_wavs, str(path), tmpdir)
        except Exception as e:  # noqa: BLE001
            log(f"ext voice ffmpeg prepare failed (non-fatal): {e}")
            return None
        if not wavs:
            log("ext voice: no asr wav segment produced (non-fatal)")
            return None
        if use_local:
            texts = []
            for w in wavs:
                t = await asyncio.to_thread(_asr_local_segment, str(w))
                if not t:
                    # 任一段失败整条放弃本地路线（防半截转写被当成全文）
                    log(f"ext local asr segment failed: {w.name}, "
                        f"falling back to deepseek (non-fatal)")
                    break
                texts.append(t)
            else:
                joined = "\n".join(texts).strip()
                return joined or None
        if not get_api_key():
            log("ext voice asr: local path unavailable and no deepseek "
                "key (non-fatal)")
            return None
        texts = []
        for w in wavs:
            t = await asyncio.to_thread(_asr_request, str(w))
            if not t:
                # 任一段失败整条放弃（防半截转写被当成全文）
                log(f"ext voice asr segment failed: {w.name}, "
                    f"giving up whole clip (non-fatal)")
                return None
            texts.append(t)
        joined = "\n".join(texts).strip()
        return joined or None
    finally:
        shutil.rmtree(tmpdir, ignore_errors=True)


async def text_to_voice(text, voice_id="stella"):
    """回复文本 → 音频 bytes。默认 edge-tts（mp3）；失败回退 DeepSeek TTS
    （wav）。进入 TTS 前先经 md_to_plain 去 Markdown 标记。
    未接入/空文本/超长/失败 → None。"""
    if not EXT_ENABLED["voice_out"]:
        return None
    text = (text or "").strip()
    if not text:
        return None
    # TTS 前先去掉 Markdown 标记（**加粗**、# 标题、``` 围栏、列表符号等），
    # 免得语音里读出/带上符号；与纯文本发送共用同一套清洗。
    text = md_to_plain(text).strip()
    if not text:
        return None
    vid = normalize_voice_id(voice_id)
    if TTS_BACKEND == "edge":
        if len(text) > EDGE_TTS_MAX_CHARS:
            # 长文本保护：超限直接放弃语音回文字（不回退云端——那只会更慢）
            log(f"ext tts text {len(text)} chars > {EDGE_TTS_MAX_CHARS} "
                f"(voice skipped, text will be sent)")
            return None
        data = await _edge_tts_synth(text, EDGE_VOICE_MAP.get(vid, vid))
        if data:
            return data
        log("ext edge tts unavailable, trying deepseek fallback (non-fatal)")
    if not get_api_key():
        return None
    n = tts_billing_chars(text)
    if n > TTS_MAX_BILLING_CHARS:
        log(f"ext tts billing chars {n} > {TTS_MAX_BILLING_CHARS} "
            f"(voice skipped, text will be sent)")
        return None
    ds_vid = vid if vid in TTS_VOICES else "stella"
    return await asyncio.to_thread(_tts_request, text, ds_vid)


async def send_voice(channel, reply_to, text, voice_id=None):
    """合成并发送语音条（音色可为 stella/tide 或 edge 音色名）。
    text 为已去标记的干净文本；True=已发，False=回退文字。"""
    if not EXT_ENABLED["voice_out"]:
        return False
    try:
        wav = await text_to_voice(text, voice_id=voice_id or "stella")
        if not wav:
            return False
        sender = getattr(channel, "send_voice_note", None)
        if sender is None:
            log("ext send_voice: channel has no send_voice_note "
                "(voice skipped, text fallback)")
            return False
        tmpdir = tempfile.mkdtemp(prefix="nb-tts-")
        try:
            wav_path = os.path.join(tmpdir, "tts.wav")
            with open(wav_path, "wb") as f:
                f.write(wav)
            ogg_path = os.path.join(tmpdir, "tts.ogg")
            ok = await asyncio.to_thread(_wav_to_ogg, wav_path, ogg_path)
            if not ok:
                return False
            ids = await sender(ogg_path, reply_to=reply_to)
            if ids:
                log(f"ext sent voice note reply_to={reply_to}")
                return True
            log("ext send_voice_note returned no ids (non-fatal)")
            return False
        finally:
            shutil.rmtree(tmpdir, ignore_errors=True)
    except Exception as e:  # noqa: BLE001
        log(f"ext send_voice failed (non-fatal): {type(e).__name__}")
        return False


async def generate_image(text):
    """回复文本 → 生图。仍留桩：未接入，返回 None（core 照发原文本）。"""
    if not EXT_ENABLED["image"]:
        return None
    return None
