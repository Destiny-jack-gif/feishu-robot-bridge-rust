use std::path::Path;
use std::sync::{Mutex, MutexGuard};

use anyhow::{Context, Result, ensure};
use rusqlite::{Connection, OptionalExtension, params};

use crate::event::IncomingMessage;
use crate::reply_format::ReplyPayload;

/// 保存旧版兼容的消息状态，SQLite 独占锁限制同一个库只由一个进程消费。
pub(crate) struct Store(Mutex<Connection>);

/// 按入队顺序提取的一条待处理消息。
pub(crate) struct PendingMessage {
    pub id: String,
    pub chat_id: String,
    pub prompt: Option<String>,
    pub reply: Option<String>,
    pub request_id: Option<String>,
    pub sender_open_id: Option<String>,
    pub image_keys: Option<String>,
    pub sent_reply_parts: i64,
    pub reply_payloads: Option<String>,
}

impl Store {
    pub fn open(path: &Path) -> Result<Self> {
        let mut connection = Connection::open(path)?;
        connection.busy_timeout(std::time::Duration::ZERO)?;
        connection.execute_batch("PRAGMA locking_mode = EXCLUSIVE; PRAGMA secure_delete = ON;")?;
        let transaction =
            connection.transaction_with_behavior(rusqlite::TransactionBehavior::Exclusive)?;
        transaction.execute_batch(
            "CREATE TABLE IF NOT EXISTS sessions (chat_id TEXT PRIMARY KEY, thread_id TEXT NOT NULL);
             CREATE TABLE IF NOT EXISTS messages (
                 message_id TEXT PRIMARY KEY, chat_id TEXT NOT NULL, prompt TEXT, reply TEXT,
                 completed INTEGER NOT NULL DEFAULT 0 CHECK (completed IN (0, 1))
             );
             CREATE INDEX IF NOT EXISTS pending_messages ON messages (completed);",
        )?;
        let columns = {
            let mut statement = transaction.prepare("PRAGMA table_info(messages)")?;
            statement
                .query_map([], |row| row.get::<_, String>(1))?
                .collect::<rusqlite::Result<Vec<_>>>()?
        };
        for (name, definition) in [
            ("agent_request_id", "TEXT"),
            ("sender_open_id", "TEXT"),
            (
                "receipt_sent",
                "INTEGER NOT NULL DEFAULT 1 CHECK (receipt_sent IN (0, 1))",
            ),
            ("image_keys", "TEXT"),
            ("sent_reply_parts", "INTEGER NOT NULL DEFAULT 0"),
            ("reply_payloads", "TEXT"),
        ] {
            if !columns.iter().any(|column| column == name) {
                transaction.execute_batch(&format!(
                    "ALTER TABLE messages ADD COLUMN {name} {definition}"
                ))?;
            }
        }
        let has_legacy_partial: bool = transaction.query_row(
            "SELECT EXISTS(SELECT 1 FROM messages
             WHERE completed = 0 AND sent_reply_parts > 0 AND reply_payloads IS NULL)",
            [],
            |row| row.get(0),
        )?;
        ensure!(
            !has_legacy_partial,
            "数据库 {} 有旧版发到一半的卡片，请先参考 README 完成卡片迁移。",
            path.display()
        );
        transaction.commit()?;
        Ok(Self(Mutex::new(connection)))
    }

    pub fn insert(&self, message: &IncomingMessage) -> Result<bool> {
        let images = (!message.image_keys.is_empty())
            .then(|| serde_json::to_string(&message.image_keys))
            .transpose()?;
        let rows = self.connection()?.execute(
            "INSERT INTO messages (message_id, chat_id, prompt, sender_open_id, receipt_sent, image_keys)
             VALUES (?1, ?2, ?3, ?4, 0, ?5) ON CONFLICT (message_id) DO NOTHING",
            params![message.id, message.chat_id, message.prompt, message.sender_open_id, images],
        )?;
        Ok(rows == 1)
    }

    pub fn next_message(&self) -> Result<Option<PendingMessage>> {
        Ok(self
            .connection()?
            .query_row(
                "SELECT message_id, chat_id, prompt, reply, agent_request_id, sender_open_id,
                    image_keys, sent_reply_parts, reply_payloads
             FROM messages WHERE completed = 0 ORDER BY rowid LIMIT 1",
                [],
                |row| {
                    Ok(PendingMessage {
                        id: row.get(0)?,
                        chat_id: row.get(1)?,
                        prompt: row.get(2)?,
                        reply: row.get(3)?,
                        request_id: row.get(4)?,
                        sender_open_id: row.get(5)?,
                        image_keys: row.get(6)?,
                        sent_reply_parts: row.get(7)?,
                        reply_payloads: row.get(8)?,
                    })
                },
            )
            .optional()?)
    }

    pub fn pending_receipts(&self) -> Result<Vec<(String, Option<String>)>> {
        let connection = self.connection()?;
        let mut query = connection.prepare(
            "SELECT message_id, sender_open_id FROM messages
             WHERE completed = 0 AND receipt_sent = 0 ORDER BY rowid",
        )?;
        let rows = query.query_map([], |row| Ok((row.get(0)?, row.get(1)?)))?;
        Ok(rows.collect::<rusqlite::Result<_>>()?)
    }

    pub fn complete_receipt(&self, id: &str) -> Result<()> {
        self.connection()?.execute(
            "UPDATE messages SET receipt_sent = 1 WHERE message_id = ?1",
            [id],
        )?;
        Ok(())
    }

    pub fn session(&self, chat_id: &str) -> Result<Option<String>> {
        Ok(self
            .connection()?
            .query_row(
                "SELECT thread_id FROM sessions WHERE chat_id = ?1",
                [chat_id],
                |row| row.get(0),
            )
            .optional()?)
    }

    pub fn remember_session(&self, chat_id: &str, thread_id: &str) -> Result<()> {
        let connection = self.connection()?;
        update_session(&connection, chat_id, thread_id)
    }

    pub fn remember_request(&self, id: &str, request_id: &str) -> Result<()> {
        self.connection()?.execute(
            "UPDATE messages SET agent_request_id = ?2 WHERE message_id = ?1",
            params![id, request_id],
        )?;
        Ok(())
    }

    /// 先原子保存会话与回复，再发送飞书卡片。
    pub fn save_reply(
        &self,
        message: &PendingMessage,
        thread_id: Option<&str>,
        reply: &str,
    ) -> Result<()> {
        let mut connection = self.connection()?;
        let transaction = connection.transaction()?;
        if let Some(thread_id) = thread_id {
            update_session(&transaction, &message.chat_id, thread_id)?;
        }
        transaction.execute("UPDATE messages SET reply = ?2, prompt = NULL, image_keys = NULL WHERE message_id = ?1", params![message.id, reply])?;
        transaction.commit()?;
        Ok(())
    }

    /// 固定卡片的内容和切分边界，使升级或重启后能从同一位置继续。
    pub fn remember_payloads(&self, id: &str, payloads: &[ReplyPayload]) -> Result<()> {
        self.connection()?.execute(
            "UPDATE messages SET reply_payloads = ?2 WHERE message_id = ?1",
            params![id, serde_json::to_string(payloads)?],
        )?;
        Ok(())
    }

    pub fn remember_part(&self, id: &str, next_part: usize) -> Result<()> {
        let next_part = i64::try_from(next_part).context("已发送分段数超出 SQLite 整数范围。")?;
        self.connection()?.execute(
            "UPDATE messages SET sent_reply_parts = ?2 WHERE message_id = ?1",
            params![id, next_part],
        )?;
        Ok(())
    }

    pub fn finish(&self, id: &str) -> Result<()> {
        self.connection()?.execute(
            "UPDATE messages SET completed = 1, reply = NULL, agent_request_id = NULL,
             sender_open_id = NULL, reply_payloads = NULL WHERE message_id = ?1",
            [id],
        )?;
        Ok(())
    }

    fn connection(&self) -> Result<MutexGuard<'_, Connection>> {
        self.0.lock().ok().context("SQLite 连接锁不可用。")
    }
}

fn update_session(connection: &Connection, chat_id: &str, thread_id: &str) -> Result<()> {
    connection.execute(
        "INSERT INTO sessions (chat_id, thread_id) VALUES (?1, ?2)
         ON CONFLICT (chat_id) DO UPDATE SET thread_id = excluded.thread_id",
        params![chat_id, thread_id],
    )?;
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::reply_format::build_card_replies;

    #[test]
    fn preserves_deduplication_and_receipt_progress_after_reopen() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let path = directory.path().join("queue.sqlite");
        let mut incoming = IncomingMessage {
            id: "om_first".to_owned(),
            chat_id: "oc_chat".to_owned(),
            prompt: "原消息".to_owned(),
            sender_open_id: Some("ou_member".to_owned()),
            image_keys: vec!["img_original".to_owned()],
        };
        let store = Store::open(&path)?;
        assert!(store.insert(&incoming)?);
        assert!(!store.insert(&incoming)?);
        incoming.id = "om_second".to_owned();
        assert!(store.insert(&incoming)?);
        assert_eq!(store.next_message()?.unwrap().id, "om_first");
        store.complete_receipt("om_first")?;
        store.finish("om_first")?;
        store.remember_session(&incoming.chat_id, "orca_session_id:existing")?;
        store.remember_request(&incoming.id, "request_1")?;
        drop(store);

        let store = Store::open(&path)?;
        let second = store.next_message()?.unwrap();
        assert_eq!(second.id, "om_second");
        assert_eq!(second.request_id.as_deref(), Some("request_1"));
        assert_eq!(second.image_keys.as_deref(), Some(r#"["img_original"]"#));
        assert_eq!(
            store.session(&incoming.chat_id)?.as_deref(),
            Some("orca_session_id:existing")
        );
        assert_eq!(
            store.pending_receipts()?,
            [(incoming.id, incoming.sender_open_id)]
        );
        incoming.id = "om_first".to_owned();
        incoming.sender_open_id = None;
        assert!(!store.insert(&incoming)?);
        Ok(())
    }

    #[test]
    fn resumes_legacy_queue_and_keeps_saved_card_boundaries() -> Result<()> {
        let dir = tempfile::tempdir()?;
        let path = dir.path().join("legacy.sqlite");
        let legacy = Connection::open(&path)?;
        legacy.execute_batch(
            "CREATE TABLE sessions (chat_id TEXT PRIMARY KEY, thread_id TEXT NOT NULL);
             CREATE TABLE messages (message_id TEXT PRIMARY KEY, chat_id TEXT NOT NULL,
             prompt TEXT, reply TEXT, completed INTEGER NOT NULL DEFAULT 0);
             INSERT INTO sessions VALUES ('oc_1', 'original-session');
             INSERT INTO messages VALUES ('om_1', 'oc_1', NULL, '旧版已生成回复', 0);",
        )?;
        drop(legacy);

        let store = Store::open(&path)?;
        assert!(Store::open(&path).is_err());
        assert_eq!(store.session("oc_1")?.as_deref(), Some("original-session"));
        assert!(store.pending_receipts()?.is_empty());
        let pending = store.next_message()?.unwrap();
        assert_eq!(pending.reply.as_deref(), Some("旧版已生成回复"));
        let cards = build_card_replies(&pending.id, &"长回复\n".repeat(9000), None)?;
        assert!(cards.len() > 1);
        store.remember_payloads(&pending.id, &cards)?;
        store.remember_part(&pending.id, 1)?;
        drop(store);

        let reopened = Store::open(&path)?;
        let pending = reopened.next_message()?.unwrap();
        assert_eq!(pending.sent_reply_parts, 1);
        assert_eq!(
            serde_json::from_str::<Vec<ReplyPayload>>(&pending.reply_payloads.unwrap())?,
            cards
        );
        reopened.finish(&pending.id)?;
        assert!(reopened.next_message()?.is_none());
        Ok(())
    }
}
