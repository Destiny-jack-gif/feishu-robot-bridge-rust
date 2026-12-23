use std::collections::{HashMap, HashSet};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use anyhow::{Context, Result, ensure};
use serde_json::Value;
use sha2::{Digest, Sha256};
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;

use crate::backend::{Backend, Turn, TurnResult};
use crate::config::prepend_system_prompt;
use crate::event::parse_event;
use crate::feishu::{FeishuClient, ImageDownloadError};
use crate::reply_format::{ReplyPayload, build_card_replies, build_receipt};
use crate::store::{PendingMessage, Store};

const RECEIPT_TEXT: &str = "收到，正在处理中～";
const FAILURE_REPLY: &str = "本机 Codex 未能完成这条消息。请查看桥接服务终端。";
/// 同会话消息 API 限制为 5 QPS，连续卡片留出发送间隔。
const CARD_INTERVAL: Duration = Duration::from_millis(250);
const REPLY_RETRY_DELAYS: [Duration; 2] = [Duration::from_secs(1), Duration::from_secs(5)];

pub(crate) struct BridgeSettings {
    pub allowed_open_ids: HashSet<String>,
    pub bot_open_id: Option<String>,
    pub images_root: PathBuf,
    pub prompt_file: PathBuf,
    pub explicit_prompt_file: bool,
}

/// 先持久化消息并确认事件，由单工作循环按顺序处理各轮。
pub(crate) struct Bridge {
    store: Store,
    feishu: FeishuClient,
    backend: Backend,
    settings: BridgeSettings,
    shutdown: CancellationToken,
    new_message: Notify,
    receipts: Mutex<HashMap<String, Arc<Notify>>>,
    receipt_tasks: TaskTracker,
}

enum TurnError {
    Image(ImageDownloadError),
    Other(anyhow::Error),
}

impl From<anyhow::Error> for TurnError {
    fn from(error: anyhow::Error) -> Self {
        Self::Other(error)
    }
}

impl Bridge {
    pub fn new(
        store: Store,
        feishu: FeishuClient,
        backend: Backend,
        settings: BridgeSettings,
        shutdown: CancellationToken,
    ) -> Arc<Self> {
        Arc::new(Self {
            store,
            feishu,
            backend,
            settings,
            shutdown,
            new_message: Notify::new(),
            receipts: Mutex::new(HashMap::new()),
            receipt_tasks: TaskTracker::new(),
        })
    }

    /// 完成队列写入后返回，由长连接立即确认本次投递。
    pub fn receive(self: &Arc<Self>, event: &Value) -> Result<()> {
        if self.shutdown.is_cancelled() {
            return Ok(());
        }
        if let Some(message) = parse_event(
            event,
            &self.settings.allowed_open_ids,
            self.settings.bot_open_id.as_deref(),
        ) && self.store.insert(&message)?
        {
            self.queue_receipt(message.id, message.sender_open_id);
            self.new_message.notify_one();
        }
        Ok(())
    }

    pub fn restore_receipts(self: &Arc<Self>) -> Result<()> {
        for (id, sender_open_id) in self.store.pending_receipts()? {
            self.queue_receipt(id, sender_open_id);
        }
        Ok(())
    }

    fn queue_receipt(self: &Arc<Self>, id: String, sender_open_id: Option<String>) {
        let done = Arc::new(Notify::new());
        self.receipts
            .lock()
            .unwrap()
            .insert(id.clone(), done.clone());
        let bridge = self.clone();
        self.receipt_tasks.spawn(async move {
            if !bridge.shutdown.is_cancelled() {
                let payload = build_receipt(&id, RECEIPT_TEXT, sender_open_id.as_deref());
                match bridge
                    .feishu
                    .reply(&id, &payload)
                    .await
                    .and_then(|_| bridge.store.complete_receipt(&id))
                {
                    Ok(()) => println!("已确认收到飞书消息 {id}。"),
                    Err(error) => eprintln!("确认飞书消息 {id} 失败（{error:#}）。"),
                }
            }
            bridge.receipts.lock().unwrap().remove(&id);
            done.notify_one();
        });
    }

    pub async fn wait_receipts(&self) {
        self.receipt_tasks.close();
        self.receipt_tasks.wait().await;
    }

    pub async fn work(&self) -> Result<()> {
        while !self.shutdown.is_cancelled() {
            let Some(message) = self.store.next_message()? else {
                tokio::select! {
                    _ = self.new_message.notified() => continue,
                    _ = self.shutdown.cancelled() => break,
                }
            };
            let receipt = self.receipts.lock().unwrap().get(&message.id).cloned();
            if let Some(receipt) = receipt {
                tokio::select! {
                    _ = receipt.notified() => {},
                    _ = self.shutdown.cancelled() => break,
                }
            }
            if self.shutdown.is_cancelled() {
                break;
            }
            self.process_message(message).await?;
        }
        Ok(())
    }

    async fn process_message(&self, mut message: PendingMessage) -> Result<()> {
        if message.reply.is_none() {
            println!("开始处理飞书消息 {}。", message.id);
            let result = self.run_turn(&message).await;
            if self.shutdown.is_cancelled() {
                return Ok(());
            }
            let (thread_id, reply) = match result {
                Ok(TurnResult { thread_id, reply }) => (Some(thread_id), reply),
                Err(TurnError::Image(error)) => {
                    eprintln!("{} {error:#}", message.id);
                    (None, error.user_message().to_owned())
                }
                Err(TurnError::Other(error)) => {
                    eprintln!("{} {error:#}", message.id);
                    (None, FAILURE_REPLY.to_owned())
                }
            };
            self.store
                .save_reply(&message, thread_id.as_deref(), &reply)?;
            message.reply = Some(reply);
        }

        let cards: Vec<ReplyPayload> = match message.reply_payloads {
            Some(payloads) => {
                serde_json::from_str(&payloads).context("数据库内的卡片内容格式无效。")?
            }
            None => {
                let reply = message.reply.as_deref().context("缺少已生成的回复。")?;
                let cards =
                    build_card_replies(&message.id, reply, message.sender_open_id.as_deref())?;
                self.store.remember_payloads(&message.id, &cards)?;
                cards
            }
        };
        let next_part =
            usize::try_from(message.sent_reply_parts).context("数据库内的已发送卡片数无效。")?;
        ensure!(
            next_part <= cards.len(),
            "消息 {} 的已发送卡片数超过总数。",
            message.id
        );
        self.send_cards(&message.id, &cards, next_part).await
    }

    async fn run_turn(
        &self,
        message: &PendingMessage,
    ) -> std::result::Result<TurnResult, TurnError> {
        let thread_id = self.store.session(&message.chat_id)?;
        let (prompt, image_paths) = if self.backend.resumes_request(message.request_id.as_deref()) {
            (String::new(), Vec::new())
        } else {
            let prompt = prepend_system_prompt(
                message
                    .prompt
                    .as_deref()
                    .context("缺少待处理消息的正文。")?,
                &self.settings.prompt_file,
                self.settings.explicit_prompt_file,
            )
            .await?;
            let image_keys: Vec<String> =
                serde_json::from_str(message.image_keys.as_deref().unwrap_or("[]"))
                    .context("数据库内的图片资源格式无效。")?;
            let image_paths = if image_keys.is_empty() {
                Vec::new()
            } else {
                let key = format!("{:x}", Sha256::digest(message.id.as_bytes()));
                self.feishu
                    .download_images(
                        &message.id,
                        &image_keys,
                        &self.settings.images_root.join(key),
                        &self.shutdown,
                    )
                    .await
                    .map_err(TurnError::Image)?
            };
            (prompt, image_paths)
        };
        let turn = Turn {
            prompt: &prompt,
            thread_id: thread_id.as_deref(),
            image_paths: &image_paths,
            message_id: &message.id,
            request_id: message.request_id.as_deref(),
        };
        Ok(self
            .backend
            .run(
                turn,
                &self.shutdown,
                |id| self.store.remember_session(&message.chat_id, id),
                |id| self.store.remember_request(&message.id, id),
            )
            .await?)
    }

    async fn send_cards(
        &self,
        message_id: &str,
        cards: &[ReplyPayload],
        mut part: usize,
    ) -> Result<()> {
        let mut retry_delays = REPLY_RETRY_DELAYS.into_iter();
        while part < cards.len() && !self.shutdown.is_cancelled() {
            match self.feishu.reply(message_id, &cards[part]).await {
                Ok(()) => {
                    part += 1;
                    self.store.remember_part(message_id, part)?;
                    if part < cards.len() && !self.delay(CARD_INTERVAL).await {
                        return Ok(());
                    }
                }
                Err(error) => {
                    if self.shutdown.is_cancelled() {
                        return Ok(());
                    }
                    eprintln!("回复飞书消息 {message_id} 失败（{error:#}）。");
                    let Some(delay) = retry_delays.next() else {
                        self.store.finish(message_id)?;
                        return Ok(());
                    };
                    if !self.delay(delay).await {
                        return Ok(());
                    }
                }
            }
        }
        if part == cards.len() {
            self.store.finish(message_id)?;
            println!("已回复飞书消息 {message_id}。");
        }
        Ok(())
    }

    async fn delay(&self, duration: Duration) -> bool {
        tokio::select! {
            _ = tokio::time::sleep(duration) => true,
            _ = self.shutdown.cancelled() => false,
        }
    }
}
