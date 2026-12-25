use anyhow::{Context, Result, ensure};
use serde_json::{Value, json};
use sha2::{Digest, Sha256};
use std::time::{SystemTime, UNIX_EPOCH};

/// Codex 沙箱等级与 Orca 结构化聊天权限的对应关系。
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub enum OrcaSandbox {
    /// 只读，越权操作需用户批准。
    ReadOnly,
    /// 工作区可写，额外权限由 Orca 自动审核。
    WorkspaceWrite,
    /// 关闭沙箱，仅限显式配置。
    FullAccess,
}

impl OrcaSandbox {
    /// 未指定时沿用各会话的权限。
    pub fn parse(value: Option<&str>) -> Result<Option<Self>> {
        match value.map(str::trim) {
            None | Some("") => Ok(None),
            Some("read-only") => Ok(Some(Self::ReadOnly)),
            Some("workspace-write") => Ok(Some(Self::WorkspaceWrite)),
            Some("danger-full-access") => Ok(Some(Self::FullAccess)),
            _ => anyhow::bail!(
                "ORCA_SANDBOX 必须是 read-only、workspace-write 或 danger-full-access。"
            ),
        }
    }

    fn permission_mode(self) -> &'static str {
        match self {
            Self::ReadOnly => "ask",
            Self::WorkspaceWrite => "auto",
            Self::FullAccess => "full-access",
        }
    }

    /// 只修改目标会话。确认失败时中止发送，避免回退到更宽松的全局默认值。
    pub async fn apply(self, session: &str) -> Result<()> {
        ensure!(!session.is_empty(), "缺少 Orca 会话 ID。");
        #[cfg(unix)]
        return tokio::time::timeout(super::ORCA_COMMAND_TIMEOUT, async {
            let runtime = local::Runtime::load().await?;
            runtime.ensure_mode(session, self.permission_mode()).await
        })
        .await
        .context("Orca 沙箱权限确认超时。")?;
        #[cfg(not(unix))]
        anyhow::bail!("ORCA_SANDBOX 需要本机 Orca 的 Unix 套接字。")
    }
}

/// Orca 按字段名排序后的紧凑 JSON 计算操作指纹，用会话版本防止写入过期设置。
fn permission_request(session: &str, mode: &str, fence: u64) -> Result<Value> {
    let fields = json!({"key":"permissionMode", "value":mode});
    let payload = json!({"fields":fields, "method":SET_OPTION, "sessionId":session});
    let digest = Sha256::digest(serde_json::to_vec(&payload)?);
    let millis = SystemTime::now().duration_since(UNIX_EPOCH)?.as_millis();
    let operation = format!("{millis:013}-{:032x}", fastrand::u128(..));
    Ok(json!({
        "envelope": {
            "sessionId": session,
            "clientOperationId": operation,
            "expectedRuntimeFence": fence,
            "payloadFingerprint": format!("{digest:x}"),
        },
        "key": fields["key"],
        "value": mode,
    }))
}

/// Orca 运行时修改单个会话选项的方法名。
const SET_OPTION: &str = "agentSession.setOption";

#[cfg(unix)]
mod local {
    use super::super::{MAX_OUTPUT_BYTES, OrcaResponse};
    use super::*;
    use std::path::PathBuf;
    use tokio::io::{AsyncBufReadExt, AsyncReadExt, AsyncWriteExt, BufReader};
    use tokio::net::UnixStream;

    /// 本机 Orca 每次启动都会更新连接信息，令牌仅用于本地套接字认证。
    pub(super) struct Runtime {
        socket: PathBuf,
        token: String,
    }

    impl Runtime {
        pub(super) async fn load() -> Result<Self> {
            let home = std::env::home_dir().context("无法定位 Orca 用户目录。")?;
            #[cfg(target_os = "macos")]
            let dir = home.join("Library/Application Support/Orca");
            #[cfg(not(target_os = "macos"))]
            let dir = std::env::var_os("XDG_CONFIG_HOME")
                .map(PathBuf::from)
                .unwrap_or_else(|| home.join(".config"))
                .join("Orca");
            let bytes = tokio::fs::read(dir.join("orca-runtime.json"))
                .await
                .context("无法读取本机 Orca 运行时信息。")?;
            let info: Value = serde_json::from_slice(&bytes)?;
            let socket = info["transports"]
                .as_array()
                .and_then(|items| items.iter().find(|item| item["kind"] == "unix"))
                .and_then(|item| item["endpoint"].as_str())
                .context("Orca 未提供本地套接字。")?;
            let token = info["authToken"]
                .as_str()
                .filter(|s| !s.is_empty())
                .context("Orca 未提供本机认证信息。")?;
            Ok(Self {
                socket: socket.into(),
                token: token.to_owned(),
            })
        }

        /// Orca 本机协议使用单行 JSON，每个请求独立连接，限制响应大小。
        async fn call(&self, method: &str, params: Value) -> Result<Value> {
            let mut stream = UnixStream::connect(&self.socket).await?;
            let mut message = serde_json::to_vec(&json!({
                "id": format!("{:032x}", fastrand::u128(..)),
                "authToken": self.token, "method": method, "params": params
            }))?;
            message.push(b'\n');
            stream.write_all(&message).await?;
            let mut line = Vec::new();
            BufReader::new(stream)
                .take(MAX_OUTPUT_BYTES + 1)
                .read_until(b'\n', &mut line)
                .await?;
            ensure!(line.len() as u64 <= MAX_OUTPUT_BYTES, "Orca 权限响应过大。");
            let response: OrcaResponse<Value> = serde_json::from_slice(&line)?;
            response
                .require_ok(method)?
                .context("Orca 未返回权限操作结果。")
        }

        async fn has_mode(&self, session: &str, mode: &str) -> Result<bool> {
            let result = self
                .call("agentSession.options", json!({"sessionId":session}))
                .await?;
            // reportedPermissionMode 反映上一次执行，permissionMode 决定下一轮。
            Ok(result["current"]["permissionMode"] == mode)
        }

        pub(super) async fn ensure_mode(&self, session: &str, mode: &str) -> Result<()> {
            if self.has_mode(session, mode).await? {
                return Ok(());
            }
            let history = self
                .call(
                    "agentSession.history",
                    json!({"sessionId":session,"direction":"tail","limit":1}),
                )
                .await?;
            let page = &history["page"];
            ensure!(
                history["ok"] == true
                    && page["sessionId"] == session
                    && page["working"] == false
                    && page["queuedMessages"].as_array().is_some_and(Vec::is_empty),
                "无法确认 Orca 会话为空闲状态。"
            );
            let fence = page["fence"].as_u64().context("缺少 Orca 会话版本。")?;
            let result = self
                .call(SET_OPTION, permission_request(session, mode, fence)?)
                .await?;
            ensure!(
                result["ok"] == true && self.has_mode(session, mode).await?,
                "Orca 未确认目标沙箱权限，已停止发送。"
            );
            Ok(())
        }
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use tokio::net::UnixListener;

        #[test]
        fn sandbox_levels_match_orca_permissions() -> Result<()> {
            for (input, mode) in [
                (" read-only ", "ask"),
                ("workspace-write", "auto"),
                ("danger-full-access", "full-access"),
            ] {
                assert_eq!(
                    OrcaSandbox::parse(Some(input))?.unwrap().permission_mode(),
                    mode
                );
            }
            assert_eq!(OrcaSandbox::parse(None)?, None);
            assert_eq!(OrcaSandbox::parse(Some(" "))?, None);
            assert!(OrcaSandbox::parse(Some("readonly")).is_err());
            Ok(())
        }

        #[tokio::test]
        async fn permission_change_requires_confirmation() -> Result<()> {
            let dir = tempfile::tempdir()?;
            let runtime = Runtime {
                socket: dir.path().join("orca.sock"),
                token: "test-token".into(),
            };
            let listener = UnixListener::bind(&runtime.socket)?;
            for confirmed in ["ask", "full-access"] {
                let server = async {
                    for (method, result) in [
                        (
                            "agentSession.options",
                            json!({"current":{"permissionMode":"full-access"}}),
                        ),
                        (
                            "agentSession.history",
                            json!({"ok":true,"page":{
                                "sessionId":"test", "working":false,"queuedMessages":[],"fence":7
                            }}),
                        ),
                        (SET_OPTION, json!({"ok":true})),
                        (
                            "agentSession.options",
                            json!({"current":{"permissionMode":confirmed}}),
                        ),
                    ] {
                        let (mut stream, _) = listener.accept().await?;
                        let mut line = String::new();
                        BufReader::new(&mut stream).read_line(&mut line).await?;
                        let request: Value = serde_json::from_str(&line)?;
                        assert_eq!(request["method"], method);
                        assert_eq!(request["authToken"], "test-token");
                        if method == SET_OPTION {
                            let params = &request["params"];
                            assert_eq!(params["value"], "ask");
                            assert_eq!(params["envelope"]["expectedRuntimeFence"], 7);
                            assert_eq!(
                                params["envelope"]["payloadFingerprint"],
                                "98b843296ac715b49a0aea63764c96059bafbe195c00ddfd153f616f27369442"
                            );
                        }
                        let response = json!({"ok":true,"result":result});
                        stream.write_all(format!("{response}\n").as_bytes()).await?;
                    }
                    Ok::<_, anyhow::Error>(())
                };
                let (served, applied) =
                    tokio::time::timeout(std::time::Duration::from_secs(3), async {
                        tokio::join!(server, runtime.ensure_mode("test", "ask"))
                    })
                    .await?;
                served?;
                assert_eq!(applied.is_ok(), confirmed == "ask");
            }
            Ok(())
        }

        #[tokio::test]
        #[ignore = "仅在本机用已有 Orca 会话验证已保存的只读权限"]
        async fn local_read_only_session() -> Result<()> {
            let session = std::env::var("TEST_ORCA_SESSION_ID")?;
            assert!(Runtime::load().await?.has_mode(&session, "ask").await?);
            Ok(())
        }
    }
}
