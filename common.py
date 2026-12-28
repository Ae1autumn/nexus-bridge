"""共享小工具：日志、原子写 JSON、时间格式化。

独立于 channel/oc/core，避免循环 import。
"""
import json
import os
import sys
from datetime import datetime, timezone
from pathlib import Path

BASE = Path(__file__).resolve().parent
LOG_PATH = BASE / "logs" / "bridge.log"


def log(msg):
    """关键事件一行，stdout + logs/bridge.log 双落点。"""
    line = f"[{datetime.now(timezone.utc).strftime('%Y-%m-%d %H:%M:%S')} UTC] {msg}"
    print(line, flush=True)
    try:
        LOG_PATH.parent.mkdir(parents=True, exist_ok=True)
        with open(LOG_PATH, "a", encoding="utf-8") as f:
            f.write(line + "\n")
    except OSError:
        pass


def atomic_write_json(path: Path, obj):
    path = Path(path)
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp = path.with_name(f".{path.name}.{os.getpid()}.tmp")
    with open(tmp, "w", encoding="utf-8") as f:
        json.dump(obj, f, ensure_ascii=False, indent=1)
    try:
        os.chmod(tmp, 0o600)
    except OSError:
        pass
    os.replace(tmp, path)


def load_json(path, default=None):
    try:
        return json.loads(Path(path).read_text(encoding="utf-8"))
    except FileNotFoundError:
        return default
    except Exception as e:  # noqa: BLE001
        log(f"state file corrupted, using fresh ({path}): {e}")
        return default


def ts_str(ts):
    """epoch 秒 → 东八区可读时间。"""
    from zoneinfo import ZoneInfo
    try:
        return datetime.fromtimestamp(ts, tz=ZoneInfo("Asia/Shanghai")).strftime("%m-%d %H:%M")
    except Exception:  # noqa: BLE001
        return str(ts)


def ensure_import_path():
    """把本目录加进 sys.path，方便 tests/ 以模块方式 import。"""
    here = str(Path(__file__).resolve().parent)
    if here not in sys.path:
        sys.path.insert(0, here)
