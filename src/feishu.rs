//! 飞书应用鉴权、消息接口和长连接事件接收。

use std::collections::HashMap;
use std::future::Future;
use std::path::{Path, PathBuf};
use std::sync::Arc;
use std::time::Duration;

use anyhow::{Context, Result, anyhow, bail, ensure};
use futures_util::{SinkExt, StreamExt};
use prost::Message as _;
use reqwest::{Client, RequestBuilder, Response, StatusCode, Url};
use serde::{Deserialize, Serialize};
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::io::{AsyncRead, AsyncWrite, AsyncWriteExt};
use tokio::net::TcpStream;
use tokio::sync::Mutex;
use tokio::time::{Instant, sleep, sleep_until, timeout};
use tokio_tungstenite::tungstenite::{Error as SocketError, Message as SocketMessage};
use tokio_tungstenite::{MaybeTlsStream, WebSocketStream, connect_async};
use tokio_util::sync::CancellationToken;

use crate::reply_format::ReplyPayload;

const FEISHU_ORIGIN: &str = "https://open.feishu.cn";
const CONNECTION_TIMEOUT: Duration = Duration::from_secs(30);
const DISCOVERY_TIMEOUT: Duration = Duration::from_secs(15);
const API_TIMEOUT: Duration = Duration::from_secs(10);
const TOKEN_REFRESH_MARGIN: Duration = Duration::from_secs(60);
const MESSAGE_API_PATH: [&str; 4] = ["open-apis", "im", "v1", "messages"];
const MESSAGE_EVENT: &str = "im.message.receive_v1";
const MAX_ERROR_BODY_BYTES: usize = 8_192;
const SCOPE_DENIED_CODES: [i64; 2] = [99991672, 99991679];
const HEARTBEAT_TIMEOUT: Duration = Duration::from_secs(10);
const FRAGMENT_TTL: Duration = Duration::from_secs(10);
const MAX_FRAGMENT_GROUPS: usize = 64;
const MAX_FRAGMENTS_PER_EVENT: usize = 1_024;
const MAX_EVENT_BYTES: usize = 8 * 1024 * 1024;
const HEADER_TYPE: &str = "type";
const HEADER_MESSAGE_ID: &str = "message_id";
const HEADER_FRAGMENT_COUNT: &str = "sum";
const HEADER_FRAGMENT_INDEX: &str = "seq";
const HEADER_PROCESSING_MS: &str = "biz_rt";

/// 持有应用凭据并共享租户访问令牌。
#[derive(Clone)]
pub struct FeishuClient {
    inner: Arc<ClientInner>,
}

struct ClientInner {
    app_id: String,
    app_secret: String,
    http: Client,
    token: Mutex<Option<CachedToken>>,
}

struct CachedToken {
    value: String,
    refresh_at: Instant,
}

#[derive(Serialize)]
struct AppCredentials<'a> {
    app_id: &'a str,
    app_secret: &'a str,
}

#[derive(Deserialize)]
struct TokenResponse {
    code: i64,
    tenant_access_token: Option<String>,
    expire: Option<u64>,
}

#[derive(Deserialize)]
struct BotResponse {
    code: i64,
    bot: Option<BotIdentity>,
}

#[derive(Deserialize)]
struct BotIdentity {
    open_id: Option<String>,
}

#[derive(Deserialize)]
struct ApiResponse {
    code: i64,
}

/// 图片下载失败时使用的终端错误和用户提示。
#[derive(Debug)]
pub struct ImageDownloadError {
    detail: String,
    user_message: &'static str,
}

impl ImageDownloadError {
    fn from_response(code: Option<i64>, status: Option<StatusCode>) -> Self {
        let detail = code
            .map(|code| code.to_string())
            .or_else(|| status.map(|status| status.as_u16().to_string()))
            .unwrap_or_else(|| "unknown".to_string());
        if code.is_some_and(|code| SCOPE_DENIED_CODES.contains(&code))
            || status == Some(StatusCode::FORBIDDEN)
        {
            return Self {
                detail: format!("飞书禁止下载图片（{detail}）。"),
                user_message: "没有权限读取这张飞书图片。请检查机器人是否有获取单聊、群组消息权限（im:message:readonly），以及是否在原会话内。",
            };
        }
        Self {
            detail: format!("飞书图片下载失败（{detail}）。"),
            user_message: "无法下载这张飞书图片。请确认图片仍可访问后重试。",
        }
    }

    fn unknown() -> Self {
        Self::from_response(None, None)
    }

    /// 返回可以显示在飞书会话中的提示。
    pub fn user_message(&self) -> &str {
        self.user_message
    }
}

impl std::fmt::Display for ImageDownloadError {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter.write_str(&self.detail)
    }
}

impl std::error::Error for ImageDownloadError {}

impl FeishuClient {
    /// 使用自建应用凭据初始化 HTTP 客户端。
    pub fn new(app_id: String, app_secret: String) -> Result<Self> {
        let http = Client::builder()
            .connect_timeout(API_TIMEOUT)
            .read_timeout(API_TIMEOUT)
            .user_agent(concat!(
                "feishu-robot-bridge-rust/",
                env!("CARGO_PKG_VERSION")
            ))
            .redirect(reqwest::redirect::Policy::custom(|attempt| {
                use reqwest::redirect::Policy;

                // 图片 GET 可以跳转到签名下载地址。应用凭据的 POST 只发往固定地址。
                if attempt.url().scheme() == "https"
                    && attempt.previous().first().is_some_and(is_resource_url)
                {
                    Policy::limited(10).redirect(attempt)
                } else {
                    attempt.stop()
                }
            }))
            .build()
            .map_err(|_| anyhow!("无法初始化飞书 HTTP 客户端。"))?;
        Ok(Self {
            inner: Arc::new(ClientInner {
                app_id,
                app_secret,
                http,
                token: Mutex::new(None),
            }),
        })
    }

    /// 查询当前应用机器人的 open_id。
    pub async fn get_bot_open_id(&self) -> Result<Option<String>> {
        let token = self.tenant_token().await?;
        let response: BotResponse = read_api(
            self.inner
                .http
                .get(format!("{FEISHU_ORIGIN}/open-apis/bot/v3/info"))
                .timeout(CONNECTION_TIMEOUT)
                .bearer_auth(token),
        )
        .await?;
        check_api_code(response.code)?;
        Ok(response
            .bot
            .and_then(|bot| bot.open_id)
            .filter(|open_id| !open_id.is_empty()))
    }

    /// 按原消息 ID 回复，沿用消息体携带的幂等 UUID。
    pub async fn reply(&self, message_id: &str, payload: &ReplyPayload) -> Result<()> {
        let token = self.tenant_token().await?;
        let url = message_url(message_id, &["reply"]);
        let response: ApiResponse = read_api(
            self.inner
                .http
                .post(url)
                .timeout(API_TIMEOUT)
                .bearer_auth(token)
                .json(payload),
        )
        .await?;
        check_api_code(response.code)
    }

    async fn tenant_token(&self) -> Result<String> {
        let mut cache = self.inner.token.lock().await;
        if let Some(token) = cache
            .as_ref()
            .filter(|token| Instant::now() < token.refresh_at)
        {
            return Ok(token.value.clone());
        }
        let started = Instant::now();
        let response: TokenResponse = read_api(
            self.inner
                .http
                .post(format!(
                    "{FEISHU_ORIGIN}/open-apis/auth/v3/tenant_access_token/internal"
                ))
                .timeout(API_TIMEOUT)
                .json(&AppCredentials {
                    app_id: &self.inner.app_id,
                    app_secret: &self.inner.app_secret,
                }),
        )
        .await?;
        check_api_code(response.code)?;
        let value = response
            .tenant_access_token
            .filter(|value| !value.is_empty())
            .context("飞书未返回租户访问令牌。")?;
        let lifetime = Duration::from_secs(response.expire.unwrap_or_default());
        let refresh_at = started
            .checked_add(lifetime.saturating_sub(TOKEN_REFRESH_MARGIN))
            .unwrap_or(started);
        *cache = Some(CachedToken {
            value: value.clone(),
            refresh_at,
        });
        Ok(value)
    }

    /// 将图片按消息内的顺序存入绝对目录，返回可交给本机代理的路径。
    pub async fn download_images(
        &self,
        message_id: &str,
        image_keys: &[String],
        directory: &Path,
        shutdown: &CancellationToken,
    ) -> Result<Vec<PathBuf>, ImageDownloadError> {
        if !directory.is_absolute() {
            return Err(ImageDownloadError {
                detail: "图片下载目录必须为绝对路径。".to_string(),
                ..ImageDownloadError::unknown()
            });
        }
        tokio::select! {
            biased;
            () = shutdown.cancelled() => Err(ImageDownloadError {
                detail: "飞书图片下载已取消。".to_string(),
                ..ImageDownloadError::unknown()
            }),
            result = async {
                let mut builder = tokio::fs::DirBuilder::new();
                builder.recursive(true);
                #[cfg(unix)]
                builder.mode(0o700);
                builder.create(directory).await.map_err(|_| ImageDownloadError::unknown())?;
                let mut paths = Vec::with_capacity(image_keys.len());
                for image_key in image_keys {
                    paths.push(self.download_image(message_id, image_key, directory).await?);
                }
                Ok(paths)
            } => result,
        }
    }

    async fn download_image(
        &self,
        message_id: &str,
        image_key: &str,
        directory: &Path,
    ) -> Result<PathBuf, ImageDownloadError> {
        let token = self
            .tenant_token()
            .await
            .map_err(|_| ImageDownloadError::unknown())?;
        let url = message_url(message_id, &["resources", image_key]);
        let mut response = self
            .inner
            .http
            .get(url)
            .query(&[("type", "image")])
            .bearer_auth(token)
            .send()
            .await
            .map_err(|error| ImageDownloadError::from_response(None, error.status()))?;
        let status = response.status();
        let content_type = response
            .headers()
            .get(reqwest::header::CONTENT_TYPE)
            .and_then(|value| value.to_str().ok())
            .unwrap_or_default()
            .split(';')
            .next()
            .unwrap_or_default()
            .trim()
            .to_ascii_lowercase();
        if !status.is_success() || content_type == "application/json" {
            let code = read_image_error_code(&mut response).await;
            return Err(ImageDownloadError::from_response(
                code,
                (!status.is_success()).then_some(status),
            ));
        }

        let (file, partial) = tempfile::Builder::new()
            .suffix(".part")
            .tempfile_in(directory)
            .map_err(|_| ImageDownloadError::unknown())?
            .into_parts();
        let mut file = tokio::fs::File::from_std(file);
        let mut header = Vec::with_capacity(16);
        while let Some(chunk) = response
            .chunk()
            .await
            .map_err(|_| ImageDownloadError::unknown())?
        {
            header.extend_from_slice(&chunk[..chunk.len().min(16 - header.len())]);
            file.write_all(&chunk)
                .await
                .map_err(|_| ImageDownloadError::unknown())?;
        }
        file.flush()
            .await
            .map_err(|_| ImageDownloadError::unknown())?;
        drop(file);
        let extension =
            image_extension(&content_type, &header).ok_or_else(|| ImageDownloadError {
                detail: "下载的资源未识别为图片。".to_string(),
                user_message: "无法识别这张图片，请换成 PNG 或 JPEG 后重试。",
            })?;
        let key = serde_json::to_vec(&(message_id, image_key))
            .map_err(|_| ImageDownloadError::unknown())?;
        let path = directory.join(format!("{:x}.{extension}", Sha256::digest(key)));
        partial
            .persist(&path)
            .map_err(|_| ImageDownloadError::unknown())?;
        Ok(path)
    }
}

/// 将调用方提供的消息 ID 和资源 Key 作为单独的路径片段编码。
fn message_url(message_id: &str, suffix: &[&str]) -> Url {
    let mut url = Url::parse(FEISHU_ORIGIN).expect("飞书地址应为固定的 HTTPS URL");
    url.path_segments_mut()
        .expect("飞书地址应支持路径片段")
        .pop_if_empty()
        .extend(MESSAGE_API_PATH)
        .push(message_id)
        .extend(suffix.iter().copied());
    url
}

fn is_resource_url(url: &Url) -> bool {
    let Some(mut segments) = url.path_segments() else {
        return false;
    };
    if !segments
        .by_ref()
        .take(MESSAGE_API_PATH.len())
        .eq(MESSAGE_API_PATH)
    {
        return false;
    }
    let _message_id = segments.next();
    segments.next() == Some("resources") && segments.next().is_some()
}

/// 解析飞书 JSON 响应，错误信息只包含 HTTP 状态码。
async fn read_api<T: serde::de::DeserializeOwned>(request: RequestBuilder) -> Result<T> {
    let response = request
        .send()
        .await
        .map_err(|_| anyhow!("飞书 API 请求失败。"))?;
    let status = response.status();
    ensure!(
        status.is_success(),
        "飞书 API 请求失败（HTTP {}）。",
        status.as_u16()
    );
    response
        .json()
        .await
        .map_err(|_| anyhow!("飞书 API 响应格式无效。"))
}

fn check_api_code(code: i64) -> Result<()> {
    ensure!(code == 0, "飞书错误码 {code}。");
    Ok(())
}

/// 读取有大小上限的错误响应，避免把资源响应或隐私信息读入日志。
async fn read_image_error_code(response: &mut Response) -> Option<i64> {
    let mut body = Vec::new();
    while let Some(chunk) = response.chunk().await.ok()? {
        if chunk.len() > MAX_ERROR_BODY_BYTES - body.len() {
            return None;
        }
        body.extend_from_slice(&chunk);
    }
    let json: Value = serde_json::from_slice(&body).ok()?;
    let code = json.get("code")?;
    code.as_i64().or_else(|| code.as_str()?.parse().ok())
}

/// 优先使用飞书的媒体类型，兼容以通用二进制类型返回的常见图片。
fn image_extension(content_type: &str, header: &[u8]) -> Option<&'static str> {
    match content_type {
        "image/png" => Some("png"),
        "image/jpeg" => Some("jpg"),
        "image/gif" => Some("gif"),
        "image/webp" => Some("webp"),
        "image/bmp" => Some("bmp"),
        "image/tiff" => Some("tiff"),
        "image/heic" => Some("heic"),
        "image/heif" => Some("heif"),
        "image/avif" => Some("avif"),
        _ if header.starts_with(b"\x89PNG\r\n\x1a\n") => Some("png"),
        _ if header.starts_with(b"\xff\xd8\xff") => Some("jpg"),
        _ if header.starts_with(b"GIF87a") || header.starts_with(b"GIF89a") => Some("gif"),
        _ if header.starts_with(b"RIFF") && header.get(8..12) == Some(b"WEBP") => Some("webp"),
        _ if header.starts_with(b"BM") => Some("bmp"),
        _ if header.starts_with(b"II*\0") || header.starts_with(b"MM\0*") => Some("tiff"),
        _ if header.get(4..12) == Some(b"ftypavif") => Some("avif"),
        _ => None,
    }
}

type Socket = WebSocketStream<MaybeTlsStream<TcpStream>>;

/// 已完成握手的飞书连接及服务端下发的运行配置。
pub struct EventConnection {
    socket: Socket,
    service: i32,
    settings: SocketSettings,
}

struct SocketSettings {
    ping_interval: Duration,
    reconnect_count: i32,
    reconnect_interval: Duration,
    reconnect_nonce_ms: u64,
}

impl Default for SocketSettings {
    fn default() -> Self {
        Self {
            ping_interval: Duration::from_secs(120),
            reconnect_count: -1,
            reconnect_interval: Duration::from_secs(120),
            reconnect_nonce_ms: 30_000,
        }
    }
}

#[derive(Deserialize)]
#[serde(rename_all = "PascalCase")]
struct ServerSettings {
    ping_interval: Option<u32>,
    reconnect_count: Option<i32>,
    reconnect_interval: Option<u32>,
    reconnect_nonce: Option<u32>,
}

impl SocketSettings {
    /// 飞书配置中的时间值以秒为单位，负数重连次数表示不限次数。
    fn update(&mut self, settings: ServerSettings) {
        if let Some(value) = settings.ping_interval.filter(|value| *value > 0) {
            self.ping_interval = Duration::from_secs(value.into());
        }
        if let Some(value) = settings.reconnect_count {
            self.reconnect_count = value;
        }
        if let Some(value) = settings.reconnect_interval {
            self.reconnect_interval = Duration::from_secs(value.into());
        }
        if let Some(value) = settings.reconnect_nonce {
            self.reconnect_nonce_ms = u64::from(value) * 1_000;
        }
    }
}

#[derive(Serialize)]
struct DiscoveryCredentials<'a> {
    #[serde(rename = "AppID")]
    app_id: &'a str,
    #[serde(rename = "AppSecret")]
    app_secret: &'a str,
}

#[derive(Deserialize)]
struct DiscoveryResponse {
    code: i64,
    data: Option<DiscoveryData>,
}

#[derive(Deserialize)]
struct DiscoveryData {
    #[serde(rename = "URL")]
    url: Option<String>,
    #[serde(rename = "ClientConfig")]
    settings: Option<ServerSettings>,
}

/// 区分需要修正的应用配置与可重试的网络错误。
enum ConnectionFailure {
    Terminal(anyhow::Error),
    Retryable(anyhow::Error),
}

impl FeishuClient {
    /// 在启动时限内建立飞书长连接，短暂的连接错误可以重试。
    pub async fn connect(&self) -> Result<EventConnection> {
        timeout(CONNECTION_TIMEOUT, async {
            loop {
                match self.connect_once().await {
                    Ok(connection) => return Ok(connection),
                    Err(ConnectionFailure::Terminal(error)) => return Err(error),
                    Err(ConnectionFailure::Retryable(_)) => sleep(Duration::from_secs(1)).await,
                }
            }
        })
        .await
        .context("建立飞书长连接超时。")?
    }

    async fn connect_once(&self) -> Result<EventConnection, ConnectionFailure> {
        let response = self
            .inner
            .http
            .post(format!("{FEISHU_ORIGIN}/callback/ws/endpoint"))
            .timeout(DISCOVERY_TIMEOUT)
            .header("locale", "zh")
            .json(&DiscoveryCredentials {
                app_id: &self.inner.app_id,
                app_secret: &self.inner.app_secret,
            })
            .send()
            .await
            .map_err(|_| ConnectionFailure::Retryable(anyhow!("飞书长连接配置请求失败。")))?;
        let status = response.status();
        if !status.is_success() {
            let error = anyhow!("飞书长连接配置请求失败（HTTP {}）。", status.as_u16());
            return Err(match status {
                StatusCode::BAD_REQUEST | StatusCode::UNAUTHORIZED | StatusCode::FORBIDDEN => {
                    ConnectionFailure::Terminal(error)
                }
                _ => ConnectionFailure::Retryable(error),
            });
        }
        let response: DiscoveryResponse = response
            .json()
            .await
            .map_err(|_| ConnectionFailure::Retryable(anyhow!("飞书长连接配置格式无效。")))?;
        if response.code != 0 {
            let error = anyhow!("飞书长连接配置错误码 {}。", response.code);
            return Err(match response.code {
                // 系统繁忙和长连接网关内部错误。
                1 | 1000040343 => ConnectionFailure::Retryable(error),
                _ => ConnectionFailure::Terminal(error),
            });
        }
        let data = response
            .data
            .ok_or_else(|| ConnectionFailure::Retryable(anyhow!("飞书未返回长连接配置。")))?;
        let endpoint = data
            .url
            .as_deref()
            .ok_or_else(|| ConnectionFailure::Retryable(anyhow!("飞书未返回长连接地址。")))?;
        let (url, service) = socket_endpoint(endpoint).map_err(ConnectionFailure::Terminal)?;
        let (socket, _) = timeout(DISCOVERY_TIMEOUT, connect_async(url.as_str()))
            .await
            .map_err(|_| ConnectionFailure::Retryable(anyhow!("飞书长连接握手超时。")))?
            .map_err(|error| match error {
                SocketError::Http(response) if [401, 403].contains(&response.status().as_u16()) => {
                    ConnectionFailure::Terminal(anyhow!("飞书长连接握手未通过鉴权。"))
                }
                _ => ConnectionFailure::Retryable(anyhow!("飞书长连接握手失败。")),
            })?;
        let mut settings = SocketSettings::default();
        if let Some(server_settings) = data.settings {
            settings.update(server_settings);
        }
        Ok(EventConnection {
            socket,
            service,
            settings,
        })
    }

    /// 按飞书事件顺序提交接收回调，断线后按网关配置重连。
    ///
    /// 回调只负责事件持久化。成功返回后发送成功确认，失败会告知飞书重投。
    pub async fn run_events<F, Fut>(
        &self,
        mut connection: EventConnection,
        shutdown: CancellationToken,
        on_event: F,
    ) -> Result<()>
    where
        F: Fn(Value) -> Fut,
        Fut: Future<Output = Result<()>>,
    {
        loop {
            let failure = tokio::select! {
                biased;
                () = shutdown.cancelled() => return Ok(()),
                result = socket_loop(&mut connection.socket, connection.service, &mut connection.settings, &on_event) => result,
            };
            let settings = connection.settings;
            drop(connection.socket);
            if let Err(error) = failure {
                eprintln!("飞书连接断开，正在重连。{error}");
            }
            let mut delay = if settings.reconnect_nonce_ms > 0 {
                Duration::from_millis(fastrand::u64(0..settings.reconnect_nonce_ms))
            } else {
                Duration::ZERO
            };
            let mut attempts = 0_u32;
            loop {
                let result = tokio::select! {
                    biased;
                    () = shutdown.cancelled() => return Ok(()),
                    result = async {
                        sleep(delay).await;
                        self.connect_once().await
                    } => result,
                };
                match result {
                    Ok(new_connection) => {
                        connection = new_connection;
                        println!("飞书连接已恢复。");
                        break;
                    }
                    Err(ConnectionFailure::Terminal(error)) => return Err(error),
                    Err(ConnectionFailure::Retryable(error)) => {
                        attempts = attempts.saturating_add(1);
                        if settings.reconnect_count >= 0
                            && attempts >= settings.reconnect_count as u32
                        {
                            return Err(error.context("已用尽飞书长连接重试次数。"));
                        }
                        delay = settings.reconnect_interval;
                    }
                }
            }
        }
    }
}

/// 解析网关签发的地址，保留查询参数供握手使用。
fn socket_endpoint(endpoint: &str) -> Result<(Url, i32)> {
    let url = Url::parse(endpoint).map_err(|_| anyhow!("飞书长连接地址无效。"))?;
    ensure!(
        url.scheme() == "wss"
            && url.host().is_some()
            && url.username().is_empty()
            && url.password().is_none()
            && url.fragment().is_none(),
        "飞书长连接地址无效。"
    );
    let service = url
        .query_pairs()
        .find(|(key, _)| key == "service_id")
        .and_then(|(_, value)| value.parse().ok())
        .context("飞书长连接地址缺少有效的 service_id。")?;
    Ok((url, service))
}

/// 飞书长连接用 pbbp2.Frame，前四个字段在零值时也要编码。
#[derive(Clone, PartialEq, prost::Message)]
struct Frame {
    #[prost(uint64, required, tag = "1")]
    sequence: u64,
    #[prost(uint64, required, tag = "2")]
    log_id: u64,
    #[prost(int32, required, tag = "3")]
    service: i32,
    #[prost(enumeration = "FrameMethod", required, tag = "4")]
    method: i32,
    #[prost(message, repeated, tag = "5")]
    headers: Vec<FrameHeader>,
    #[prost(string, optional, tag = "6")]
    payload_encoding: Option<String>,
    #[prost(string, optional, tag = "7")]
    payload_type: Option<String>,
    #[prost(bytes = "vec", optional, tag = "8")]
    payload: Option<Vec<u8>>,
    #[prost(string, optional, tag = "9")]
    log_id_new: Option<String>,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq, prost::Enumeration)]
#[repr(i32)]
enum FrameMethod {
    Control = 0,
    Data = 1,
}

#[derive(Clone, PartialEq, prost::Message)]
struct FrameHeader {
    #[prost(string, required, tag = "1")]
    key: String,
    #[prost(string, required, tag = "2")]
    value: String,
}

#[derive(Serialize)]
struct EventAck {
    code: u16,
}

impl Frame {
    /// 构造飞书协议心跳，WebSocket 原生 Ping 无法代替。
    fn ping(service: i32) -> Self {
        Self {
            service,
            method: FrameMethod::Control as i32,
            headers: vec![FrameHeader {
                key: HEADER_TYPE.to_string(),
                value: "ping".to_string(),
            }],
            ..Self::default()
        }
    }

    fn header(&self, key: &str) -> Option<&str> {
        self.headers
            .iter()
            .find(|header| header.key == key)
            .map(|header| header.value.as_str())
    }

    /// 保留原帧的序列、日志标识和分片头以便网关关联确认。
    fn acknowledge(mut self, code: StatusCode, started: Instant) -> Self {
        self.headers.push(FrameHeader {
            key: HEADER_PROCESSING_MS.to_string(),
            value: started.elapsed().as_millis().to_string(),
        });
        self.payload = Some(
            serde_json::to_vec(&EventAck {
                code: code.as_u16(),
            })
            .expect("协议状态码应始终可序列化"),
        );
        self
    }
}

/// 连接进入接收循环后会持续运行，直到关闭或传输失败。
async fn socket_loop<S, F, Fut>(
    socket: &mut WebSocketStream<S>,
    service: i32,
    settings: &mut SocketSettings,
    on_event: &F,
) -> Result<()>
where
    S: AsyncRead + AsyncWrite + Unpin,
    F: Fn(Value) -> Fut,
    Fut: Future<Output = Result<()>>,
{
    let mut fragments = FragmentCache::default();
    let mut next_ping = Instant::now();
    let mut heartbeat_deadline = None;
    loop {
        tokio::select! {
            biased;
            () = sleep_until(heartbeat_deadline.unwrap_or(next_ping)), if heartbeat_deadline.is_some() => {
                bail!("飞书长连接心跳超时。");
            }
            () = sleep_until(next_ping) => {
                send_frame(socket, Frame::ping(service)).await?;
                let now = Instant::now();
                heartbeat_deadline.get_or_insert(now + HEARTBEAT_TIMEOUT);
                next_ping = now + settings.ping_interval;
            }
            message = socket.next() => {
                heartbeat_deadline = None;
                match message {
                    Some(Ok(SocketMessage::Binary(data))) => {
                        let Ok(mut frame) = Frame::decode(data) else {
                            eprintln!("飞书长连接收到格式无效的帧。");
                            continue;
                        };
                        match (FrameMethod::try_from(frame.method), frame.header(HEADER_TYPE)) {
                            (Ok(FrameMethod::Control), Some("pong")) => {
                                if let Some(payload) = frame.payload.as_deref().filter(|data| !data.is_empty()) {
                                    match serde_json::from_slice(payload) {
                                        Ok(server_settings) => {
                                            let old_interval = settings.ping_interval;
                                            settings.update(server_settings);
                                            next_ping = next_ping - old_interval + settings.ping_interval;
                                        }
                                        Err(_) => eprintln!("飞书长连接心跳配置格式无效。"),
                                    }
                                }
                            }
                            (Ok(FrameMethod::Data), Some("event")) => {
                                let Some(event) = completed_event(&mut fragments, &mut frame) else {
                                    continue;
                                };
                                let started = Instant::now();
                                let mut code = StatusCode::OK;
                                if let Some(event) = event && on_event(event).await.is_err() {
                                    eprintln!("飞书事件入队失败，等待飞书重新投递。");
                                    code = StatusCode::INTERNAL_SERVER_ERROR;
                                }
                                send_frame(socket, frame.acknowledge(code, started)).await?;
                            }
                            _ => {}
                        }
                    }
                    Some(Ok(SocketMessage::Ping(_))) => {
                        // tungstenite 已排队回复原生 Pong，需要刷新写缓冲。
                        timeout(API_TIMEOUT, socket.flush()).await
                            .ok().and_then(std::result::Result::ok).context("飞书长连接写入失败。")?;
                    }
                    Some(Ok(SocketMessage::Close(_)) | Err(_)) | None => {
                        bail!("飞书长连接已关闭。");
                    }
                    _ => {}
                }
            }
        }
    }
}

async fn send_frame<S: AsyncRead + AsyncWrite + Unpin>(
    socket: &mut WebSocketStream<S>,
    frame: Frame,
) -> Result<()> {
    timeout(
        API_TIMEOUT,
        socket.send(SocketMessage::Binary(frame.encode_to_vec().into())),
    )
    .await
    .ok()
    .and_then(std::result::Result::ok)
    .context("飞书长连接写入失败。")
}

/// 区分尚待组装和无需派发的完整事件，后者仍需要向飞书确认接收。
fn completed_event(cache: &mut FragmentCache, frame: &mut Frame) -> Option<Option<Value>> {
    let result = cache
        .push(frame)
        .and_then(|payload| payload.map(message_event).transpose());
    match result {
        Ok(event) => event,
        Err(error) => {
            eprintln!("{error}");
            None
        }
    }
}

/// 从事件信封提取消息事件正文，兼容两种飞书事件结构。
fn message_event(payload: Vec<u8>) -> Result<Option<Value>> {
    let mut envelope: Value =
        serde_json::from_slice(&payload).map_err(|_| anyhow!("飞书事件 JSON 格式无效。"))?;
    let event_type = envelope
        .pointer("/header/event_type")
        .or_else(|| envelope.pointer("/event/type"))
        .and_then(Value::as_str);
    if event_type != Some(MESSAGE_EVENT) {
        return Ok(None);
    }
    let event = envelope
        .get_mut("event")
        .filter(|event| event.is_object())
        .context("飞书消息事件缺少正文。")?;
    Ok(Some(event.take()))
}

/// 按协议消息 ID 暂存乱序分片，收到全部分片后按下标拼接。
#[derive(Default)]
struct FragmentCache {
    pending: HashMap<String, FragmentGroup>,
}

struct FragmentGroup {
    created_at: Instant,
    parts: Vec<Option<Vec<u8>>>,
    received: usize,
    bytes: usize,
}

impl FragmentCache {
    fn push(&mut self, frame: &mut Frame) -> Result<Option<Vec<u8>>> {
        let payload = frame.payload.take().context("飞书事件帧缺少数据。")?;
        let read_position = |key| {
            frame
                .header(key)
                .and_then(|value| value.parse::<usize>().ok())
                .context("飞书事件分片头格式无效。")
        };
        let count = read_position(HEADER_FRAGMENT_COUNT)?;
        let index = read_position(HEADER_FRAGMENT_INDEX)?;
        ensure!(
            count <= MAX_FRAGMENTS_PER_EVENT && index < count,
            "飞书事件分片下标超出范围。"
        );
        ensure!(payload.len() <= MAX_EVENT_BYTES, "飞书事件数据过长。");
        if count == 1 {
            return Ok(Some(payload));
        }
        let id = frame
            .header(HEADER_MESSAGE_ID)
            .filter(|id| !id.is_empty())
            .context("飞书事件分片缺少协议消息 ID。")?;
        let now = Instant::now();
        self.pending
            .retain(|_, group| now.duration_since(group.created_at) < FRAGMENT_TTL);
        let buffered_bytes = self
            .pending
            .values()
            .map(|group| group.bytes)
            .sum::<usize>();
        if !self.pending.contains_key(id) {
            ensure!(
                self.pending.len() < MAX_FRAGMENT_GROUPS,
                "待合并的飞书事件过多。"
            );
        }
        let group = self
            .pending
            .entry(id.to_string())
            .or_insert_with(|| FragmentGroup {
                created_at: now,
                parts: vec![None; count],
                received: 0,
                bytes: 0,
            });
        ensure!(group.parts.len() == count, "飞书事件分片总数不一致。");
        let part = &mut group.parts[index];
        let previous_len = part.as_ref().map_or(0, Vec::len);
        ensure!(
            buffered_bytes - previous_len + payload.len() <= MAX_EVENT_BYTES,
            "飞书事件分片缓存已满。"
        );
        group.bytes = group.bytes - previous_len + payload.len();
        if part.replace(payload).is_none() {
            group.received += 1;
        }
        if group.received < count {
            return Ok(None);
        }
        let group = self.pending.remove(id).expect("完整的分片应存在");
        let mut payload = Vec::with_capacity(group.bytes);
        for part in group.parts.into_iter().flatten() {
            payload.extend(part);
        }
        Ok(Some(payload))
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;
    use tokio::io::{DuplexStream, duplex};
    use tokio::sync::{mpsc, oneshot};
    use tokio_tungstenite::tungstenite::protocol::Role;

    use super::*;

    const EVENT_BODY: &[u8] =
        br#"{"header":{"event_type":"im.message.receive_v1"},"event":{"message":{},"sender":{}}}"#;

    fn data_frame(sequence: u64, count: usize, index: usize, data: &[u8]) -> Frame {
        Frame {
            sequence,
            log_id: 3,
            service: 7,
            method: FrameMethod::Data as i32,
            headers: [
                (HEADER_TYPE, "event".to_string()),
                (HEADER_MESSAGE_ID, "fragment-key".to_string()),
                (HEADER_FRAGMENT_COUNT, count.to_string()),
                (HEADER_FRAGMENT_INDEX, index.to_string()),
            ]
            .into_iter()
            .map(|(key, value)| FrameHeader {
                key: key.to_string(),
                value,
            })
            .collect(),
            payload: Some(data.to_vec()),
            ..Frame::default()
        }
    }

    #[test]
    fn ping_matches_sdk_protobuf_layout() {
        let expected = b"\x08\x00\x10\x00\x18\x07\x20\x00\x2a\x0c\x0a\x04type\x12\x04ping";
        assert_eq!(Frame::ping(7).encode_to_vec(), expected);
        assert_eq!(Frame::decode(expected.as_slice()).unwrap(), Frame::ping(7));
        let (_, service) =
            socket_endpoint("wss://example.test/ws?ticket=encoded%2Fticket&service_id=7").unwrap();
        assert_eq!(service, 7);
    }

    #[test]
    fn event_fragments_tolerate_duplicates_and_reject_inconsistent_counts() {
        let mut cache = FragmentCache::default();
        let (first, second) = EVENT_BODY.split_at(15);
        assert!(
            cache
                .push(&mut data_frame(1, 2, 1, second))
                .unwrap()
                .is_none()
        );
        assert!(
            cache
                .push(&mut data_frame(2, 2, 1, second))
                .unwrap()
                .is_none()
        );
        assert!(cache.push(&mut data_frame(3, 3, 0, first)).is_err());
        let payload = cache
            .push(&mut data_frame(4, 2, 0, first))
            .unwrap()
            .unwrap();
        assert_eq!(
            message_event(payload).unwrap(),
            Some(json!({"message": {}, "sender": {}}))
        );
        assert!(cache.pending.is_empty());
    }

    async fn read_frame(socket: &mut WebSocketStream<DuplexStream>) -> Frame {
        let result = timeout(Duration::from_secs(1), socket.next())
            .await
            .unwrap();
        let SocketMessage::Binary(body) = result.unwrap().unwrap() else {
            panic!("应收到二进制协议帧");
        };
        Frame::decode(body).unwrap()
    }

    #[tokio::test]
    async fn event_ack_waits_for_durable_callback_and_reports_failure() {
        let (client, server) = duplex(4096);
        let mut client = WebSocketStream::from_raw_socket(client, Role::Client, None).await;
        let mut server = WebSocketStream::from_raw_socket(server, Role::Server, None).await;
        let (events, mut received) = mpsc::unbounded_channel();
        let handler = tokio::spawn(async move {
            socket_loop(&mut client, 7, &mut SocketSettings::default(), &|event| {
                let (allow_ack, finished) = oneshot::channel();
                events.send((event, allow_ack)).unwrap();
                async { finished.await.unwrap() }
            })
            .await
        });

        assert_eq!(read_frame(&mut server).await, Frame::ping(7));
        let (first, second) = EVENT_BODY.split_at(20);
        send_frame(&mut server, data_frame(1, 2, 1, second))
            .await
            .unwrap();
        send_frame(&mut server, data_frame(2, 2, 0, first))
            .await
            .unwrap();
        let (event, allow_ack) = timeout(Duration::from_secs(1), received.recv())
            .await
            .unwrap()
            .unwrap();
        assert_eq!(event, json!({"message": {}, "sender": {}}));
        assert!(futures_util::FutureExt::now_or_never(server.next()).is_none());
        allow_ack.send(Ok(())).unwrap();
        let ack = read_frame(&mut server).await;
        assert_eq!(ack.sequence, 2);
        assert_eq!(ack.header(HEADER_FRAGMENT_INDEX), Some("0"));
        assert!(ack.header(HEADER_PROCESSING_MS).is_some());
        assert_eq!(ack.payload.as_deref(), Some(br#"{"code":200}"#.as_slice()));

        send_frame(&mut server, data_frame(3, 1, 0, EVENT_BODY))
            .await
            .unwrap();
        let (_, allow_ack) = timeout(Duration::from_secs(1), received.recv())
            .await
            .unwrap()
            .unwrap();
        allow_ack.send(Err(anyhow!("记录写入失败"))).unwrap();
        let ack = read_frame(&mut server).await;
        assert_eq!(ack.sequence, 3);
        assert_eq!(ack.payload.as_deref(), Some(br#"{"code":500}"#.as_slice()));
        server.close(None).await.unwrap();
        assert!(handler.await.unwrap().is_err());
    }

    #[test]
    fn image_type_detection_preserves_legacy_extensions() {
        assert_eq!(image_extension("image/heif", &[]), Some("heif"));
        assert_eq!(
            image_extension("application/octet-stream", b"RIFFxxxxWEBP"),
            Some("webp")
        );
        assert_eq!(
            image_extension("application/octet-stream", b"\x89PNG\r\n\x1a\n"),
            Some("png")
        );
        assert_eq!(image_extension("text/html", b"<!doctype html>"), None);
        assert!(
            ImageDownloadError::from_response(Some(99991672), None)
                .user_message()
                .contains("im:message:readonly")
        );
    }

    #[test]
    fn message_api_encodes_variable_segments_and_identifies_resource_downloads() {
        let reply = message_url("om_abc", &["reply"]);
        assert_eq!(
            reply.as_str(),
            "https://open.feishu.cn/open-apis/im/v1/messages/om_abc/reply"
        );
        assert!(!is_resource_url(&reply));

        let image = message_url("om_abc", &["resources", "img/one?two"]);
        assert_eq!(
            image.path(),
            "/open-apis/im/v1/messages/om_abc/resources/img%2Fone%3Ftwo"
        );
        assert!(is_resource_url(&image));
    }
}
