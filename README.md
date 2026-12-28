# nexus-bridge

一个将个人 Telegram 私聊桥接到本机 OpenCode 服务的常驻桥接程序。

它在 Telegram 侧使用 Telethon **用户账号**（不是 Bot）收发消息，在本地侧通过 OpenCode 的 REST API 驱动一个主会话（agent 默认 `Assistant`），把对话、语音、图片/文档、斜杠命令与会话维护串起来。

> 结构说明：本仓库只包含 Telegram 通道。QQ / NapCat、切号脚本、tgdrive IPC、看门狗等无关组件未包含在此仓库中。

## 功能

- **双向对话**：你在 Telegram 给桥接账号发消息，程序把消息送进 OpenCode 主会话，等回复完成后按原样分片发回。
- **消息可靠性**：入站消息先持久化（`state/tg/inbox.json` + `cursor.json`）再处理，处理完成才推进游标；断线重启后会补漏并重放未完成的幂等消息。
- **斜杠命令**：`/new`（总结旧会话并存档后开新会话）、`/compact`、`/stop`、`/status`、`/reload`、`/restart`、`/goal`、`/help`。
- **权限与表单问答**：常驻轮询 OpenCode 的权限请求与表单请求；权限在安全范围内自动放行，需要人工确认的会转发给管理者并由回复裁决。
- **富文本渲染**：把模型输出中的常见 Markdown 子集转成 Telegram HTML（代码块、标题、加粗/斜体/删除线、链接、引用、列表、表格等），不支持或无法识别的语法按纯文本安全转义。
- **媒体**：
  - 入站语音/音频 → 可选语音识别（本地 SenseVoice 或 DeepSeek ASR 回退）；
  - 出站文本带 `[[voice]]` / `[[voice:音色]]` 标记 → 可选文字转语音（edge-tts 或 DeepSeek TTS 回退）；
  - 图片/文档入站下载到状态目录并作为附件提示；出站可发送白名单目录内的图片与文档；
  - 图片/视频等出站附件按白名单根目录校验（默认主会话目录、`/tmp` 与状态媒体目录）。
- **静音与提醒**：支持静音时段，期间需要主动推送的通知先落入 outbox，非静音时段再由排空任务发出。
- **extra session**：通过通道可选的发送者 → agent 映射接口，可为不同发送者分配独立的 OpenCode 会话（本仓库的 Telegram 通道默认不启用发送者映射）。
- **来电保护**：收到入站 Telegram 语音来电时自动挂断（可配置），不接听、不发起通话。
- **定期会话清理**：附带 `purge_sessions.py`，定期清理超过 3 天未活跃的旧 OpenCode 会话（默认保留当前主会话与 extra session）。
- **可选通知扩展**：若环境中提供 `notify_worker.py`（通过 `NOTIFY_WORKER_DIR` 或 Python 路径），`#` 指令与纯链接归档会被转交给它处理；未提供时这些消息会收到提示并跳过，其余功能不受影响。扩展通过回调接收静音时段通知路由。

## 环境要求

- Python 3.10+
- 可访问的 OpenCode 服务，且已设置 API 用户名/密码（Basic auth）
- Telegram API 凭据（`api_id` / `api_hash`，来自 <https://my.telegram.org>）
- 一个已登录的 Telethon 用户账号 session 文件（可通过本仓库代码或独立脚本生成）
- 可选：`ffmpeg` / `ffprobe`（语音输入输出）、SenseVoice 模型目录、edge-tts、DeepSeek API key

## 安装

```bash
git clone <repo-url> nexus-bridge
cd nexus-bridge
python3 -m venv .venv
. .venv/bin/activate
pip install telethon
# 如使用语音功能：
# pip install edge-tts
# 以及本机可用的 ffmpeg/ffprobe、sherpa-onnx（本地 ASR）
```

复制配置模板并填好真实值：

```bash
cp .env.example .env
chmod 600 .env
$EDITOR .env
```

配置也可以通过 systemd 的 `EnvironmentFile=` 注入，不要求存在 `.env` 文件本身。

### 首次登录 Telegram

仓库不包含任何 session 文件。首次使用需要在本地生成一个已授权的用户 session（例如用 Telethon 的交互式登录方法），并把生成的文件放到 `TG_SESSION_PATH` 指向的位置（默认仓库下的 `bridge.session`）。注意：session 等同于账号登录凭据，请限制文件权限并确保不会提交到版本库。

## 配置

所有配置都通过环境变量读取，完整示例见 [`.env.example`](.env.example)。常用项：

| 变量 | 说明 | 默认值 |
| --- | --- | --- |
| `TG_API_ID` / `TG_API_HASH` | Telegram API 凭据 | 必填 |
| `TG_SESSION_PATH` | Telethon session 文件路径（相对路径按仓库目录解析） | `bridge.session` |
| `TG_TARGET` | 对话目标（用户名或数字 ID） | 必填 |
| `TG_APPROVER_ID` | 允许消息进入桥接的管理者数字 ID（只处理该发送者） | 必填 |
| `QUOTE_SELF_LABEL` | 引用本账号自己消息时的署名 | `桥接账号` |
| `OPENCODE_API_URL` | OpenCode 服务基础 URL | 必填 |
| `OPENCODE_SERVER_USERNAME` / `OPENCODE_SERVER_PASSWORD` | OpenCode Basic auth 凭据 | 必填 |
| `DEEPSEEK_API_KEY` | DeepSeek ASR/TTS 回退密钥（可选） | 无 |
| `MAIN_DIRECTORY` | 主会话工作目录 | 当前用户主目录 |
| `MAIN_AGENT` | 主会话使用的 agent 名 | `Assistant` |
| `MAIN_TITLE` | 主会话标题 | `tg-bridge main` |
| `SUMMARY_DIR` | `/new` 会话总结存档目录 | 仓库下 `summaries/` |
| `ATTACH_ALLOWED_ROOTS` | 出站附件允许根目录（`os.pathsep` 分隔） | 主会话目录、`/tmp`、`state/tg/media` |
| `VOICE_MODEL_DIR` | 本地 SenseVoice 模型目录 | 仓库下 `models/sense-voice/` |
| `NOTIFY_WORKER_DIR` | 可选通知扩展所在目录（含 `notify_worker.py`） | 无 |
| `NEXUS_ASR_BACKEND` / `NEXUS_TTS_BACKEND` | 语音后端：`local`/`edge`/`deepseek` | `local` / `edge` |
| `NEXUS_ASR_IDLE_UNLOAD_S` | 本地 ASR 空闲卸载秒数（`<=0` 关闭） | `1800` |

会话状态、日志、总结与媒体默认都落在仓库目录下的 `state/`、`logs/`、`summaries/`，它们已在 `.gitignore` 中排除。

## 运行

```bash
python3 main.py --check   # 一次性自检：连接 Telegram / OpenCode、打印 agent 数与主会话 id
python3 main.py            # 常驻运行
```

常驻进程有单实例文件锁（`state/tg/bridge.lock`），重复启动会退出并提示。

## 部署（systemd）

`deploy/` 下提供了带占位符的单元模板，使用时替换路径：

- `deploy/nexus-bridge.service.example`：常驻桥接进程；用 `EnvironmentFile` 指向你的环境变量文件。
- `deploy/nexus-bridge-purge.service.example` + `deploy/nexus-bridge-purge.timer.example`：每 6 小时唤醒一次、按 3 天未活跃规则清理旧会话（脚本自身会保留当前主会话与 extra session）。

复制为 `*.service` / `*.timer` 并修改路径后：

```bash
sudo cp nexus-bridge.service /etc/systemd/system/
sudo systemctl daemon-reload
sudo systemctl enable --now nexus-bridge.service
```

## 测试

离线测试不访问网络、不连接真实 Telegram / OpenCode，也不依赖仓库外路径：

```bash
# 在已安装依赖（至少 telethon）的环境中运行
python3 tests/test_offline.py
```

测试使用假的通道、假的 OpenCode HTTP 服务与临时目录，覆盖消息路由、命令、权限与表单轮询、媒体与语音分支、会话轮换/清理、引用与竞态等行为。

## 注意事项与风险

- 本程序使用 Telegram **用户账号**，请遵守 Telegram 服务条款并自行评估账号风险；频繁操作可能触发限流（程序对 `FloodWait` 有重试上限）。
- session 文件、`api_hash`、OpenCode 密码、DeepSeek key 都属于敏感凭据，不要提交到版本库、不要贴到日志或聊天中。
- 入站消息只处理来自 `TG_APPROVER_ID` 的私聊；不要把 `TG_TARGET` / `TG_APPROVER_ID` 配成不受信任的对象。
- 程序可在本机执行 OpenCode 会话中的操作，并允许向白名单目录发送文件；请根据实际需求收紧 `ATTACH_ALLOWED_ROOTS` 与相关目录权限。
- 出站 `/restart` 会调用本机 `systemctl restart opencode.service`，请确认运行用户具备相应权限，或按需调整 `core.SYSTEMCTL_BIN`。
- 旧版本可能包含的 QQ / NapCat 多账号、切号、tgdrive IPC、看门狗等组件不在本仓库内；如从旧版本迁移，请只保留 Telegram 相关配置。

## 许可证

本项目使用 0BSD 许可证，详见 [`LICENSE`](LICENSE)。
