"""运行时 profile 配置（单 Telegram 通道）。

- channel：通道模块名（channel_tg）；
- state_dir：实例的全部持久化状态（main.json / goal.json / cursor.json /
  inbox.json / quiet_outbox.json / ntf_dead.json / media/ 等）；
- main_title：opencode 主会话标题（也是会话列表里的辨识名）；
- idem_prefix：prompt 幂等 id 前缀（必须 msg_ 开头）。
"""
from pathlib import Path

BASE = Path(__file__).resolve().parent
STATE_ROOT = BASE / "state"

PROFILES = {
    "tg": {
        "name": "tg",
        "channel": "channel_tg",
        "state_dir": STATE_ROOT / "tg",
        "main_title": "tg-bridge main",
        "idem_prefix": "msg_tg_",
    },
}


def core_overrides(p):
    """profile → core.Bridge 的 cfg 覆盖字典（Bridge.cfg 逐项优先于模块默认）。

    模块级默认（core.py 里的 MAIN_TITLE 等）服务于 profile=None 的离线测试
    （测试可 monkeypatch 模块全局）；正式运行走这里。
    """
    sd = p["state_dir"]
    import core as core_mod
    roots = list(core_mod.ATTACH_ALLOWED_ROOTS) + [str(sd / "media")]
    return {
        "MAIN_TITLE": p["main_title"],
        "IDEM_PREFIX": p["idem_prefix"],
        "MAIN_STATE_PATH": sd / "main.json",
        "GOAL_STATE_PATH": sd / "goal.json",
        "MEDIA_IN_DIR": sd / "media" / "incoming",
        "QUIET_OUTBOX_PATH": sd / "quiet_outbox.json",
        "NTF_DEAD_PATH": sd / "ntf_dead.json",
        "ATTACH_ALLOWED_ROOTS": roots,
    }
