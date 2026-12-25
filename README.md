# 飞书 Codex 桥接（Rust）

通过飞书长连接接收私聊及群里 `@` 机器人的文字、图片和图文消息。机器人先回复「收到，正在处理中～」，再把本机 Codex 或 Orca 的结果以 Markdown 卡片回复原消息。每个会话独立续聊，消息队列、去重记录和卡片发送进度由 SQLite 持久化。

## 构建与启动

构建需要 Rust stable 和 C 编译器，运行需要当前用户可用的 `codex` CLI。使用 Orca 时需要本机正在运行 Orca，且启动用户可以执行 `orca`。

1. 根据 `.env.example` 在项目根目录配置 `FEISHU_APP_ID` 和 `FEISHU_APP_SECRET`，也可以通过环境变量传入。`FEISHU_ALLOWED_OPEN_IDS` 可限制允许向本机 Codex 提问的用户。
2. 在飞书应用中开启长连接，订阅 `im.message.receive_v1`。私聊需要 `im:message.p2p_msg:readonly` 和 `im:message:send_as_bot`，群聊还需要 `im:message.group_at_msg:readonly` 并将机器人加入群。下载图片需要 `im:message:readonly`、`im:message.history:readonly` 或 `im:message` 中至少一项。修改权限后发布应用版本。

### 准备终端环境

以下命令以本机 macOS 的 `Admin` 账户为例。如果当前是 `root`，先单独执行以下命令，等切换到账户后再继续。已使用 `Admin` 时跳过此步。

```bash
su - Admin
```

进入项目根目录。其他机器请替换为实际路径。

```bash
cd /Users/Admin/wangrongyi/AiProject/project/feishu-robot-bridge-rust
```

如果执行 Cargo 命令时提示 `zsh: command not found: cargo`，在当前终端加载 rustup 安装的 Cargo 环境并检查版本。

```bash
source ~/.cargo/env
cargo --version
```

### 仅构建

```bash
cargo build --release --locked
```

### 启动服务

启动前先停止使用同一个飞书应用的旧桥接或监听进程。以下方式任选一种。

**构建并在前台启动**，适合首次运行或修改源码后使用。

```bash
cargo run --release --locked
```

**直接在前台启动**，使用已有构建产物，同时将日志追加到文件。

```bash
mkdir -p .data
./target/release/feishu-robot-bridge 2>&1 | tee -a .data/bridge-run.log
```

**后台启动**，使用已有构建产物，关闭终端后继续运行。

```bash
mkdir -p .data
nohup ./target/release/feishu-robot-bridge >> .data/bridge-run.log 2>&1 < /dev/null &
```

使用上述直接启动或后台启动命令后，可在项目根目录实时查看日志。

```bash
tail -f .data/bridge-run.log
```

构建产物为 `target/release/feishu-robot-bridge`。单独运行二进制时，它以启动目录为配置目录，也可用 `--project-dir <目录>` 指定。`.env`、`.data` 和默认的 `system-prompt.md` 都从该目录定位。运行 Rust 服务无需安装 Node.js。

## 配置

| 配置 | 行为 |
| --- | --- |
| `CODEX_BACKEND` | 默认 `cli`，也可设为 `orca`。CLI 后端以只读沙箱运行。 |
| `CODEX_BIN`、`ORCA_BIN` | 对应后端的可执行文件名或绝对路径。 |
| `ORCA_MODEL` | 新建 Orca 会话使用的 Codex 模型 ID，留空时使用 Orca 默认模型。 |
| `ORCA_EFFORT` | 可选。设置时必须同时指定 `ORCA_MODEL`，并使用该模型支持的推理强度。 |
| `ORCA_SANDBOX` | 发送前为当前 Orca 会话设置沙箱。留空时保留会话权限。支持 `read-only`（只读，越权需批准）、`workspace-write`（工作区可写，自动审核）和 `danger-full-access`（关闭沙箱）。 |
| `CODEX_WORKDIR` | Codex 工作目录，默认是 `.data/workspace`。 |
| `CODEX_TIMEOUT_SECONDS` | 默认 300 秒，允许 1 至 3600 秒。 |
| `CODEX_SYSTEM_PROMPT_FILE` | 系统提示词文件，默认 `system-prompt.md`。相对路径以配置目录为准。每轮读取最新内容，空文件关闭。 |

以下 `.env` 示例指定模型、推理强度和只读沙箱。

```dotenv
CODEX_BACKEND=orca
ORCA_MODEL=gpt-6-astra
ORCA_EFFORT=high
ORCA_SANDBOX=read-only
```

修改后重启桥接服务。模型和推理强度仅在创建会话时生效。沙箱权限也适用于已有会话，保存在该会话中，不影响其他会话。删除配置后会保留上次保存的权限。CLI 后端忽略以上 Orca 配置。

Orca CLI 暂未提供沙箱参数。桥接通过本机 Orca 的 Unix 套接字读取并更新会话权限，已在 macOS 的 Orca 1.4.318 上验证。只读对应 Orca 的 `ask`，下轮执行时生效。运行时接口可能随 Orca 升级而变化，无法确认权限时桥接会停止发送该条消息。已发送的请求仍按原回执等待结果。

图片保存在配置目录的 `.data/images`。CLI 通过 `--image` 接收附件，Orca 在对应会话里打开本地图片。

飞书 HTTP 请求若需代理，请在启动服务前通过进程环境提供 `HTTPS_PROXY` 等变量。WebSocket 长连接需要能直连飞书网关。

## 从 Node.js 版迁移

先停止旧桥接，然后备份 SQLite 数据库。现有 `.env`、提示词与 `.data` 可用于新项目。SQLite 按飞书应用 ID 和工作目录的真实绝对路径定位，因此续聊时需将 `CODEX_WORKDIR` 指向原目录。旧版使用默认 `.data/workspace` 时，将它显式设为旧工作区的绝对路径。Codex CLI 续聊还需要同一启动用户可访问原 Codex 会话记录，Orca 续聊需要原 Orca 会话所在的本机环境。

旧库存在已成功发出部分卡片的回复时，Rust 会提示迁移卡片。此时可让旧版发完待发送卡片后再迁移，或用下面的一次性工具在数据库副本中保存旧版卡片分段。工具需要旧版项目及其已安装的 `marked`，用旧版的格式化规则精确恢复剩余卡片和幂等键。

```bash
node tools/migrate-replies.mjs /path/to/feishu-robot-bridge .data/your-database.sqlite
```

## 验证

```bash
cargo fmt --check
cargo test --locked
cargo clippy --all-targets --locked -- -D warnings
```

本地测试使用模拟 WebSocket 和子进程，无需飞书凭证。首次部署时，用测试应用验证私聊、群 `@`、图片和断线重连。
