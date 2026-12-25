use std::collections::HashMap;
use std::future::pending;
use std::io::ErrorKind;
use std::path::PathBuf;
use std::process::{ExitStatus, Stdio};
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use serde::Deserialize;
use tokio::fs::File;
use tokio::io::{AsyncRead, AsyncReadExt, AsyncWriteExt};
use tokio::process::{ChildStdin, Command};
use tokio::time::{Instant, sleep};
use tokio_util::sync::CancellationToken;

mod orca_sandbox;
pub use orca_sandbox::OrcaSandbox;

/// 子进程的标准输出、错误输出各自的字节上限，也用于限制最终回复文件。
const MAX_OUTPUT_BYTES: u64 = 8 * 1024 * 1024;
/// 启动检查的最长耗时。
const CODEX_VERSION_TIMEOUT: Duration = Duration::from_secs(5);
/// Orca 普通命令的最长耗时。
const ORCA_COMMAND_TIMEOUT: Duration = Duration::from_secs(20);
/// Orca 每次查询等待的最长时长。
const ORCA_WAIT_SLICE: Duration = Duration::from_secs(30);
/// Orca 等待命令完成后供 CLI 返回结果的额外时间。
const ORCA_WAIT_GRACE: Duration = Duration::from_secs(10);
/// 持久化时用于区分 Orca 会话和独立 CLI 线程。
const ORCA_SESSION_PREFIX: &str = "orca_session_id:";

/// Codex 轮次的执行方式。
pub enum BackendKind {
    /// 通过 Codex CLI 在只读沙箱中运行。
    Cli,
    /// 通过本机 Orca 结构化聊天运行。
    Orca(OrcaSettings),
}

/// Orca 后端的可选设置，未指定时沿用应用的配置。
#[derive(Default)]
pub struct OrcaSettings {
    /// 仅新建会话时指定模型。
    pub model: Option<OrcaModel>,
    /// 每次发送新消息前确认的沙箱权限。
    pub sandbox: Option<OrcaSandbox>,
}

/// 仅在新建 Orca 会话时指定的模型配置。
pub struct OrcaModel {
    /// Codex 提供的模型 ID。
    pub id: String,
    /// 模型支持的推理强度，留空时由 Orca 决定。
    pub effort: Option<String>,
}

/// 本机后端与其工作目录和轮次时限。
pub struct Backend {
    kind: BackendKind,
    binary: PathBuf,
    working_directory: PathBuf,
    timeout: Duration,
    child_env: HashMap<String, String>,
}

/// 执行或恢复一条飞书消息所对应的轮次。
pub struct Turn<'a> {
    /// 本轮提示词，包含已应用的系统提示词。
    pub prompt: &'a str,
    /// 前一轮保存的会话 ID 或 CLI 线程 ID。
    pub thread_id: Option<&'a str>,
    /// 为本轮下载的飞书图片文件。
    pub image_paths: &'a [PathBuf],
    /// 关联 Orca 对话文本的飞书消息 ID。
    pub message_id: &'a str,
    /// 已发送给 Orca 的轮次回执，恢复时直接等待。
    pub request_id: Option<&'a str>,
}

/// 已完成的轮次及其会话信息。
pub struct TurnResult {
    /// 后续轮次可恢复的会话 ID 或 CLI 线程 ID。
    pub thread_id: String,
    /// 本条飞书消息对应的最终回复。
    pub reply: String,
}

impl Backend {
    /// 检查配置的后端可用，并按需将工作目录加入本机 Orca。
    pub async fn new(
        kind: BackendKind,
        binary: PathBuf,
        working_directory: PathBuf,
        timeout: Duration,
        child_env: HashMap<String, String>,
    ) -> Result<Self> {
        let backend = Self {
            kind,
            binary,
            working_directory,
            timeout,
            child_env,
        };
        match backend.kind {
            BackendKind::Cli => backend.check_cli().await?,
            BackendKind::Orca(_) => backend.prepare_orca().await?,
        }
        Ok(backend)
    }

    /// 已有 Orca 回执时可直接等待，跳过构建提示词和下载附件。
    pub fn resumes_request(&self, request_id: Option<&str>) -> bool {
        matches!(self.kind, BackendKind::Orca(_)) && request_id.is_some_and(|id| !id.is_empty())
    }

    /// 执行轮次，收到 Orca 会话和回执后立即通过回调保存。
    pub async fn run(
        &self,
        turn: Turn<'_>,
        shutdown: &CancellationToken,
        remember_session: impl Fn(&str) -> Result<()>,
        remember_request: impl Fn(&str) -> Result<()>,
    ) -> Result<TurnResult> {
        ensure_running(shutdown)?;
        match self.kind {
            BackendKind::Cli => self.run_cli(turn, shutdown).await,
            BackendKind::Orca(_) => {
                self.run_orca(turn, shutdown, remember_session, remember_request)
                    .await
            }
        }
    }

    fn command(&self) -> Command {
        let mut command = Command::new(&self.binary);
        command
            .envs(&self.child_env)
            .env_remove("FEISHU_APP_ID")
            .env_remove("FEISHU_APP_SECRET");
        command
    }

    async fn check_cli(&self) -> Result<()> {
        const ERROR: &str = "启动环境无法运行 Codex CLI。请检查 PATH 或配置 CODEX_BIN 的绝对路径。";
        let mut command = self.command();
        command.arg("--version");
        let output = execute(command, None, CODEX_VERSION_TIMEOUT, None)
            .await
            .context(ERROR)?;
        ensure!(output.status.success(), "{ERROR}");
        Ok(())
    }

    async fn run_cli(&self, turn: Turn<'_>, shutdown: &CancellationToken) -> Result<TurnResult> {
        let thread_id = turn
            .thread_id
            .filter(|id| !id.is_empty() && !id.starts_with(ORCA_SESSION_PREFIX));
        let temporary = tempfile::Builder::new()
            .prefix("feishu-codex-")
            .tempdir()
            .context("无法创建 Codex 回复目录。")?;
        let reply_path = temporary.path().join("reply.txt");
        let mut command = self.command();
        command.current_dir(&self.working_directory).arg("exec");
        if thread_id.is_some() {
            command.args(["resume", "-c", "sandbox_mode=\"read-only\""]);
        } else {
            command.args(["--sandbox", "read-only"]);
        }
        command
            .args([
                "-c",
                "approval_policy=\"never\"",
                "--skip-git-repo-check",
                "--json",
                "--output-last-message",
            ])
            .arg(&reply_path);
        for image in turn.image_paths {
            command.arg("--image").arg(image);
        }
        if let Some(id) = thread_id {
            command.arg(id);
        }
        command.arg("-");

        let output = execute(command, Some(turn.prompt), self.timeout, Some(shutdown))
            .await
            .context("Codex 调用失败。")?;
        ensure!(
            output.status.success(),
            "Codex 进程退出失败（{}）。",
            output.status
        );
        let thread_id = completed_cli_thread(&output.stdout, thread_id)?;
        let file = File::open(&reply_path)
            .await
            .context("无法读取 Codex 最终回复。")?;
        let content = read_bounded(file)
            .await
            .context("无法读取 Codex 最终回复。")?;
        let reply = String::from_utf8_lossy(&content).trim().to_owned();
        ensure!(!reply.is_empty(), "Codex 未返回最终回复。");
        Ok(TurnResult { thread_id, reply })
    }

    fn orca_directory(&self) -> Result<&str> {
        self.working_directory
            .to_str()
            .context("Orca 工作目录需要有效的 UTF-8 路径。")
    }

    async fn prepare_orca(&self) -> Result<()> {
        let directory = self.orca_directory()?;
        let workspace = format!("path:{directory}");
        let response = self
            .orca_call::<serde::de::IgnoredAny>(
                &["worktree", "show", "--worktree", &workspace],
                ORCA_COMMAND_TIMEOUT,
                None,
            )
            .await?;
        if response.error_code() == "selector_not_found" {
            self.orca_call::<serde::de::IgnoredAny>(
                &["repo", "add", "--kind", "folder", "--path", directory],
                ORCA_COMMAND_TIMEOUT,
                None,
            )
            .await?
            .require_ok("repo add")?;
        } else {
            ensure!(
                response.ok,
                "无法连接 Orca 工作区（{}）。",
                response.error_code()
            );
        }
        Ok(())
    }

    async fn run_orca(
        &self,
        turn: Turn<'_>,
        shutdown: &CancellationToken,
        remember_session: impl Fn(&str) -> Result<()>,
        remember_request: impl Fn(&str) -> Result<()>,
    ) -> Result<TurnResult> {
        let thread_id = match turn.thread_id {
            Some(id) if id.starts_with(ORCA_SESSION_PREFIX) => id.to_owned(),
            _ => {
                let id = self.launch_orca().await?;
                remember_session(&id)?;
                id
            }
        };

        let marker = format!("<!-- feishu-message: {} -->", turn.message_id);
        let request_id = match turn.request_id {
            Some(id) if self.resumes_request(Some(id)) => id.to_owned(),
            _ => {
                ensure_running(shutdown)?;
                if let BackendKind::Orca(settings) = &self.kind
                    && let Some(sandbox) = settings.sandbox
                {
                    let session = thread_id.trim_start_matches(ORCA_SESSION_PREFIX);
                    sandbox.apply(session).await?;
                    ensure_running(shutdown)?;
                }
                let id = self.send_orca(&thread_id, &turn, &marker).await?;
                remember_request(&id)?;
                id
            }
        };
        self.wait_orca(&request_id, shutdown).await?;

        let result = self
            .orca_call::<OrcaHistory>(
                &["agent", "read", &thread_id, "--limit", "100"],
                ORCA_COMMAND_TIMEOUT,
                Some(shutdown),
            )
            .await?
            .require_ok("agent read")?;
        let reply = result
            .as_ref()
            .and_then(|history| reply_for_message(&history.entries, &marker))
            .context("Orca 未返回本条飞书消息对应的助手回复。")?
            .to_owned();
        Ok(TurnResult { thread_id, reply })
    }

    /// 等待启动命令结束，使关机时也能保存已创建的会话 ID。
    async fn launch_orca(&self) -> Result<String> {
        let workspace = format!("path:{}", self.orca_directory()?);
        let mut args = vec![
            "agent",
            "launch",
            "--agent",
            "codex",
            "--surface",
            "chat",
            "--worktree",
            &workspace,
        ];
        if let BackendKind::Orca(settings) = &self.kind
            && let Some(model) = &settings.model
        {
            args.extend(["--model", model.id.as_str()]);
            if let Some(effort) = &model.effort {
                args.extend(["--effort", effort.as_str()]);
            }
        }
        let result = self
            .orca_call::<OrcaLaunch>(&args, ORCA_COMMAND_TIMEOUT, None)
            .await?
            .require_ok("agent launch")?;
        let session_id = result
            .and_then(|launch| launch.outcome)
            .filter(|outcome| outcome.kind.as_deref() == Some("structured"))
            .and_then(|outcome| outcome.session_id)
            .filter(|id| !id.is_empty())
            .context("Orca 未创建结构化 Codex 聊天。")?;
        Ok(format!("{ORCA_SESSION_PREFIX}{session_id}"))
    }

    /// 等待发送命令结束，使关机时也能保存已接收的轮次回执。
    async fn send_orca(&self, thread_id: &str, turn: &Turn<'_>, marker: &str) -> Result<String> {
        let mut prompt = turn.prompt.to_owned();
        if !turn.image_paths.is_empty() {
            prompt.push_str("\n\n飞书图片附件（请使用 view_image 工具打开本地图片后再回答）：");
            for path in turn.image_paths {
                prompt.push_str("\n- ");
                prompt.push_str(&serde_json::to_string(path)?);
            }
        }
        prompt.push_str("\n\n");
        prompt.push_str(marker);
        let result = self
            .orca_call::<OrcaSend>(
                &["agent", "send", "--id", thread_id, "--text", &prompt],
                ORCA_COMMAND_TIMEOUT,
                None,
            )
            .await?
            .require_ok("agent send")?;
        result
            .filter(|send| send.status.as_deref() == Some("accepted"))
            .and_then(|send| send.receipt)
            .and_then(|receipt| receipt.request_id)
            .filter(|id| !id.is_empty())
            .context("Orca 未确认接收消息。")
    }

    /// 轮询指定回执，并验证本轮由当前请求独立完成。
    async fn wait_orca(&self, request_id: &str, shutdown: &CancellationToken) -> Result<()> {
        let deadline = Instant::now() + self.timeout;
        loop {
            let remaining = deadline.saturating_duration_since(Instant::now());
            ensure!(
                !remaining.is_zero(),
                "Orca 在 {} 秒内未完成本轮。",
                self.timeout.as_secs_f64()
            );
            let wait = remaining.min(ORCA_WAIT_SLICE);
            let seconds = wait.as_secs() + u64::from(wait.subsec_nanos() != 0);
            let response = self
                .orca_call::<OrcaWait>(
                    &[
                        "agent",
                        "wait",
                        request_id,
                        "--timeout",
                        &seconds.to_string(),
                    ],
                    Duration::from_secs(seconds) + ORCA_WAIT_GRACE,
                    Some(shutdown),
                )
                .await?;
            let code = response.error_code().to_owned();
            let turn = response
                .result
                .with_context(|| format!("Orca 未返回发送回执（{code}）。"))?;
            if turn.status.as_deref() == Some("timed_out") {
                continue;
            }
            ensure!(
                turn.status.as_deref() == Some("done")
                    && turn.outcome.as_deref() == Some("success")
                    && turn.turn.as_deref() == Some("own"),
                "Orca 未独立完成本轮（{}/{}）。",
                turn.status.as_deref().unwrap_or("unknown"),
                turn.outcome.or(turn.turn).as_deref().unwrap_or("unknown")
            );
            return Ok(());
        }
    }

    async fn orca_call<T: serde::de::DeserializeOwned>(
        &self,
        args: &[&str],
        timeout: Duration,
        shutdown: Option<&CancellationToken>,
    ) -> Result<OrcaResponse<T>> {
        let action = args[..2].join(" ");
        let mut command = self.command();
        command
            .current_dir(&self.working_directory)
            .args(args)
            .args(["--environment", "local", "--json"]);
        let output = execute(command, None, timeout, shutdown)
            .await
            .with_context(|| format!("Orca {action} 调用失败。"))?;
        // Orca 会以非零状态退出并在标准输出返回结构化错误。
        ensure!(
            output.status.success() || !output.stdout.is_empty(),
            "Orca {action} 调用失败（{}）。",
            output.status
        );
        serde_json::from_str(&String::from_utf8_lossy(&output.stdout))
            .with_context(|| format!("Orca {action} 未返回有效的 JSON。"))
    }
}

/// 从 CLI 的 JSON Lines 事件中确认完整轮次及线程归属。
fn completed_cli_thread(stdout: &[u8], resume_id: Option<&str>) -> Result<String> {
    let mut thread_started = false;
    let mut thread_id = None;
    let mut completed = false;
    for line in String::from_utf8_lossy(stdout).lines() {
        if line.trim().is_empty() {
            continue;
        }
        let event: serde_json::Value =
            serde_json::from_str(line).context("Codex 返回的轮次事件格式无效。")?;
        match event["type"].as_str() {
            Some("thread.started") if !thread_started => {
                thread_started = true;
                thread_id = event["thread_id"].as_str().map(str::to_owned);
            }
            Some("turn.completed") => completed = true,
            _ => {}
        }
    }
    thread_id
        .filter(|id| completed && !id.is_empty() && resume_id.is_none_or(|expected| expected == id))
        .context("Codex 未返回完整的轮次结果。")
}

/// 读取本条飞书消息与下一条用户消息之间的最后一条助手回复。
fn reply_for_message<'a>(entries: &'a [OrcaEntry], marker: &str) -> Option<&'a str> {
    let start = entries.iter().rposition(|entry| {
        entry.role.as_deref() == Some("user")
            && entry
                .text
                .as_deref()
                .is_some_and(|text| text.ends_with(marker))
    })?;
    entries[start + 1..]
        .iter()
        .take_while(|entry| entry.role.as_deref() != Some("user"))
        .filter(|entry| {
            entry.kind.as_deref() == Some("message") && entry.role.as_deref() == Some("assistant")
        })
        .filter_map(|entry| entry.text.as_deref())
        .filter(|text| !text.trim().is_empty())
        .last()
}

#[derive(Deserialize)]
struct OrcaResponse<T> {
    ok: bool,
    result: Option<T>,
    error: Option<OrcaError>,
}

impl<T> OrcaResponse<T> {
    fn error_code(&self) -> &str {
        self.error
            .as_ref()
            .and_then(|error| error.code.as_deref())
            .unwrap_or("unknown")
    }

    fn require_ok(self, action: &str) -> Result<Option<T>> {
        ensure!(self.ok, "Orca {action} 失败（{}）。", self.error_code());
        Ok(self.result)
    }
}

#[derive(Deserialize)]
struct OrcaError {
    code: Option<String>,
}

#[derive(Deserialize)]
struct OrcaLaunch {
    outcome: Option<OrcaOutcome>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct OrcaOutcome {
    kind: Option<String>,
    session_id: Option<String>,
}

#[derive(Deserialize)]
struct OrcaSend {
    status: Option<String>,
    receipt: Option<OrcaReceipt>,
}

#[derive(Deserialize)]
#[serde(rename_all = "camelCase")]
struct OrcaReceipt {
    request_id: Option<String>,
}

#[derive(Deserialize)]
struct OrcaWait {
    status: Option<String>,
    outcome: Option<String>,
    turn: Option<String>,
}

#[derive(Deserialize)]
struct OrcaHistory {
    #[serde(default)]
    entries: Vec<OrcaEntry>,
}

#[derive(Deserialize)]
struct OrcaEntry {
    kind: Option<String>,
    role: Option<String>,
    text: Option<String>,
}

struct ProcessOutput {
    status: ExitStatus,
    stdout: Vec<u8>,
}

fn ensure_running(shutdown: &CancellationToken) -> Result<()> {
    ensure!(!shutdown.is_cancelled(), "后端轮次已取消。");
    Ok(())
}

/// 并行读写子进程管道，取消、超时或输出超限后终止并回收进程。
async fn execute(
    mut command: Command,
    input: Option<&str>,
    timeout: Duration,
    shutdown: Option<&CancellationToken>,
) -> Result<ProcessOutput> {
    if let Some(shutdown) = shutdown {
        ensure_running(shutdown)?;
    }
    command
        .stdin(if input.is_some() {
            Stdio::piped()
        } else {
            Stdio::null()
        })
        .stdout(Stdio::piped())
        .stderr(Stdio::piped())
        .kill_on_drop(true);
    let mut child = command.spawn().context("无法启动子进程。")?;
    let stdin = child.stdin.take();
    let stdout = child.stdout.take().context("缺少子进程标准输出。")?;
    let stderr = child.stderr.take().context("缺少子进程错误输出。")?;

    let result = tokio::select! {
        biased;
        _ = async {
            match shutdown {
                Some(token) => token.cancelled().await,
                None => pending::<()>().await,
            }
        } => Err(anyhow::anyhow!("后端轮次已取消。")),
        _ = sleep(timeout) => Err(anyhow::anyhow!("子进程在 {} 秒内未结束。", timeout.as_secs_f64())),
        result = async {
            let (status, stdout, _, _) = tokio::try_join!(
                child.wait(),
                read_bounded(stdout),
                read_bounded(stderr),
                write_prompt(stdin, input.unwrap_or_default()),
            )?;
            Ok(ProcessOutput { status, stdout })
        } => result,
    };
    if result.is_err() {
        let _ = child.kill().await;
    }
    result
}

async fn read_bounded(reader: impl AsyncRead + Unpin) -> std::io::Result<Vec<u8>> {
    let mut bytes = Vec::new();
    reader
        .take(MAX_OUTPUT_BYTES + 1)
        .read_to_end(&mut bytes)
        .await?;
    if bytes.len() as u64 > MAX_OUTPUT_BYTES {
        return Err(std::io::Error::other("后端输出超过 8 MiB。"));
    }
    Ok(bytes)
}

async fn write_prompt(stdin: Option<ChildStdin>, input: &str) -> std::io::Result<()> {
    if let Some(mut stdin) = stdin {
        match stdin.write_all(input.as_bytes()).await {
            Err(error) if error.kind() != ErrorKind::BrokenPipe => return Err(error),
            _ => {}
        }
    }
    Ok(())
}

#[cfg(all(test, unix))]
mod tests {
    use std::cell::OnceCell;
    use std::fs::{self, Permissions};
    use std::os::unix::fs::PermissionsExt;
    use std::path::Path;

    use super::*;

    fn fixture(directory: &Path, name: &str, script: &str) -> Result<PathBuf> {
        let path = directory.join(name);
        fs::write(&path, script)?;
        fs::set_permissions(&path, Permissions::from_mode(0o700))?;
        Ok(path)
    }

    #[tokio::test]
    async fn cli_uses_read_only_arguments_and_resumes_only_cli_threads() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let script = r#"#!/bin/sh
set -eu
[ "${FEISHU_APP_ID+x}${FEISHU_APP_SECRET+x}" = '' ]
[ "$BRIDGE_TEST_ENV" = 'dotenv value' ]
if [ "$1" = '--version' ]; then exit 0; fi
[ "$1" = 'exec' ]
shift
case "$1" in
    resume)
        [ "$2" = '-c' ] && [ "$3" = 'sandbox_mode="read-only"' ] || exit 1
        expected_thread='local-thread'
        shift 3
        ;;
    --sandbox)
        [ "$2" = 'read-only' ]
        expected_thread=''
        shift 2
        ;;
    *) exit 1 ;;
esac
[ "$1" = '-c' ]
[ "$2" = 'approval_policy="never"' ]
[ "$3" = '--skip-git-repo-check' ]
[ "$4" = '--json' ]
[ "$5" = '--output-last-message' ]
reply="$6"
[ "$7" = '--image' ]
[ "$8" = 'test image.png' ]
shift 8
if [ -n "$expected_thread" ]; then
    [ "$1" = "$expected_thread" ]
    shift
fi
[ "$#" = 1 ] && [ "$1" = '-' ]
[ "$(cat)" = '保留 $(literal)' ]
printf '%s\n' '{"type":"thread.started","thread_id":"local-thread"}' '{"type":"turn.completed"}'
printf '  回复  \n' > "$reply"
"#;
        let binary = fixture(directory.path(), "codex mock", script)?;
        let backend = Backend::new(
            BackendKind::Cli,
            binary,
            directory.path().to_path_buf(),
            Duration::from_secs(5),
            HashMap::from([
                ("BRIDGE_TEST_ENV".to_owned(), "dotenv value".to_owned()),
                ("FEISHU_APP_ID".to_owned(), "test id".to_owned()),
                ("FEISHU_APP_SECRET".to_owned(), "test secret".to_owned()),
            ]),
        )
        .await?;
        assert!(!backend.resumes_request(Some("req_123")));
        let shutdown = CancellationToken::new();
        for thread in ["orca_session_id:old-session", "local-thread"] {
            let result = backend
                .run(
                    Turn {
                        prompt: "保留 $(literal)",
                        thread_id: Some(thread),
                        image_paths: &[PathBuf::from("test image.png")],
                        message_id: "om_123",
                        request_id: None,
                    },
                    &shutdown,
                    |_| panic!("CLI 轮次不提前保存会话"),
                    |_| panic!("CLI 轮次没有 Orca 回执"),
                )
                .await?;
            assert_eq!(result.thread_id, "local-thread");
            assert_eq!(result.reply, "回复");
        }
        let command = backend.command();
        for expected in ["FEISHU_APP_ID", "FEISHU_APP_SECRET"] {
            assert!(
                command
                    .as_std()
                    .get_envs()
                    .any(|(name, value)| { name == expected && value.is_none() })
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn orca_launch_passes_model_and_optional_effort() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let script = r#"#!/bin/sh
set -eu
case "$1 $2" in
    'worktree show') printf '%s\n' '{"ok":true}' ;;
    'agent launch')
        shift 8
        printf '%s\n' "$@" > args
        printf '%s\n' '{"ok":true,"result":{"outcome":{"kind":"structured","sessionId":"test"}}}'
        ;;
    *) exit 1 ;;
esac
"#;
        let binary = fixture(directory.path(), "orca mock", script)?;
        for (effort, expected) in [
            (None, "--model\ntest-model\n"),
            (Some("high"), "--model\ntest-model\n--effort\nhigh\n"),
        ] {
            let backend = Backend::new(
                BackendKind::Orca(OrcaSettings {
                    model: Some(OrcaModel {
                        id: "test-model".to_owned(),
                        effort: effort.map(str::to_owned),
                    }),
                    ..Default::default()
                }),
                binary.clone(),
                directory.path().to_path_buf(),
                Duration::from_secs(5),
                HashMap::new(),
            )
            .await?;
            backend.launch_orca().await?;
            assert_eq!(
                fs::read_to_string(directory.path().join("args"))?,
                format!("{expected}--environment\nlocal\n--json\n")
            );
        }
        Ok(())
    }

    #[tokio::test]
    async fn orca_persists_receipt_before_shutdown_and_resumes_without_resend() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let script = r#"#!/bin/sh
set -eu
[ "${FEISHU_APP_ID+x}${FEISHU_APP_SECRET+x}" = '' ]
[ "$BRIDGE_TEST_ENV" = 'dotenv value' ]
case "$1 $2" in
    'worktree show')
        [ "$3" = '--worktree' ] && [ "$4" = "path:$(pwd -P)" ]
        printf '%s\n' '{"ok":false,"error":{"code":"selector_not_found"}}'
        exit 1
        ;;
    'repo add')
        [ "$3" = '--kind' ] && [ "$4" = 'folder' ]
        [ "$5" = '--path' ] && [ "$6" = "$(pwd -P)" ]
        printf '%s\n' '{"ok":true}'
        ;;
    'agent launch')
        [ "$3 $4 $5 $6" = '--agent codex --surface chat' ]
        [ "$7" = '--worktree' ] && [ "$8" = "path:$(pwd -P)" ]
        shift 8
        [ "$*" = '--environment local --json' ]
        printf '%s\n' '{"ok":true,"result":{"outcome":{"kind":"structured","sessionId":"test-session"}}}'
        ;;
    'agent send')
        [ ! -e sent ]
        [ "$3 $4 $5" = '--id orca_session_id:test-session --text' ]
        case "$6" in
            '测试'*'- "test image.png"'*'<!-- feishu-message: om_123 -->') ;;
            *) exit 2 ;;
        esac
        touch sent
        printf '%s\n' '{"ok":true,"result":{"status":"accepted","receipt":{"requestId":"req_123"}}}'
        ;;
    'agent wait')
        [ "$3 $4 $5" = 'req_123 --timeout 5' ]
        if [ ! -e waited ]; then
            touch waited
            printf '%s\n' '{"ok":true,"result":{"status":"timed_out"}}'
        else
            printf '%s\n' '{"ok":true,"result":{"status":"done","outcome":"success","turn":"own"}}'
        fi
        ;;
    'agent read')
        [ "$3 $4 $5" = 'orca_session_id:test-session --limit 100' ]
        printf '%s\n' '{"ok":true,"result":{"entries":[{"role":"assistant","kind":"message","text":"上一轮"},{"role":"user","text":"测试\n\n<!-- feishu-message: om_123 -->"},{"role":"assistant","kind":"message","text":"处理中"},{"role":"assistant","kind":"message","text":"本轮回复"},{"role":"assistant","kind":"tool","text":"调用工具"},{"role":"user","text":"新的本机请求"},{"role":"assistant","kind":"message","text":"下一轮"}]}}'
        ;;
    *) exit 3 ;;
esac
"#;
        let binary = fixture(directory.path(), "orca mock", script)?;
        let backend = Backend::new(
            BackendKind::Orca(OrcaSettings::default()),
            binary,
            fs::canonicalize(directory.path())?,
            Duration::from_secs(5),
            HashMap::from([("BRIDGE_TEST_ENV".to_owned(), "dotenv value".to_owned())]),
        )
        .await?;
        assert!(backend.resumes_request(Some("req_123")));
        assert!(!backend.resumes_request(Some("")));
        let session = OnceCell::new();
        let request = OnceCell::new();
        let shutdown = CancellationToken::new();
        let result = backend
            .run(
                Turn {
                    prompt: "测试",
                    thread_id: Some("old-cli-thread"),
                    image_paths: &[PathBuf::from("test image.png")],
                    message_id: "om_123",
                    request_id: None,
                },
                &shutdown,
                |id| {
                    assert!(session.set(id.to_owned()).is_ok());
                    Ok(())
                },
                |id| {
                    assert!(session.get().is_some());
                    assert!(request.set(id.to_owned()).is_ok());
                    shutdown.cancel();
                    Ok(())
                },
            )
            .await;
        assert!(result.is_err());
        assert!(!directory.path().join("waited").exists());

        let result = backend
            .run(
                Turn {
                    prompt: "",
                    thread_id: session.get().map(String::as_str),
                    image_paths: &[],
                    message_id: "om_123",
                    request_id: request.get().map(String::as_str),
                },
                &CancellationToken::new(),
                |_| panic!("恢复时应使用已保存的 Orca 会话"),
                |_| panic!("恢复时应使用已保存的 Orca 回执"),
            )
            .await?;
        assert_eq!(result.thread_id, "orca_session_id:test-session");
        assert_eq!(result.reply, "本轮回复");
        Ok(())
    }

    #[tokio::test]
    async fn subprocess_honors_timeout_cancellation_and_output_limit() -> Result<()> {
        let mut command = Command::new("/bin/sh");
        command.args(["-c", "exec sleep 30"]);
        let error = execute(command, None, Duration::from_millis(20), None)
            .await
            .err()
            .context("子进程应超时")?;
        assert!(error.to_string().contains("未结束"));

        let mut command = Command::new("/bin/sh");
        command.args(["-c", "exec sleep 30"]);
        let shutdown = CancellationToken::new();
        let (result, ()) = tokio::join!(
            execute(command, None, Duration::from_secs(5), Some(&shutdown)),
            async {
                sleep(Duration::from_millis(20)).await;
                shutdown.cancel();
            },
        );
        let error = result.err().context("子进程应取消")?;
        assert!(error.to_string().contains("已取消"));

        let error = read_bounded(tokio::io::repeat(0)).await.unwrap_err();
        assert!(error.to_string().contains("8 MiB"));
        Ok(())
    }

    #[test]
    fn cli_discards_incomplete_or_mismatched_turns() {
        let started = r#"{"type":"thread.started","thread_id":"thread-a"}"#;
        assert!(completed_cli_thread(started.as_bytes(), None).is_err());
        let completed = format!("{started}\n{{\"type\":\"turn.completed\"}}");
        assert!(completed_cli_thread(completed.as_bytes(), Some("thread-b")).is_err());
        assert!(completed_cli_thread(format!("{completed}\ninvalid").as_bytes(), None).is_err());
    }
}
