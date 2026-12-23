use std::collections::HashSet;
use std::sync::LazyLock;

use regex::Regex;
use serde_json::Value;

const IMAGE_PROMPT: &str = "请根据本轮附带的图片回答。如无具体问题，请简要描述图片。";
static MENTION_TOKEN: LazyLock<Regex> = LazyLock::new(|| Regex::new(r"@_user_[0-9]+").unwrap());

/// 通过权限过滤、可写入队列的飞书消息。
pub(crate) struct IncomingMessage {
    pub id: String,
    pub chat_id: String,
    pub prompt: String,
    pub sender_open_id: Option<String>,
    pub image_keys: Vec<String>,
}

/// 提取授权私聊及群内提及机器人的文本、图片和图文消息。
pub(crate) fn parse_event(
    event: &Value,
    allowed: &HashSet<String>,
    bot_open_id: Option<&str>,
) -> Option<IncomingMessage> {
    let message = &event["message"];
    let sender = &event["sender"];
    let sender_open_id = sender["sender_id"]["open_id"].as_str();
    if sender["sender_type"] != "user"
        || (!allowed.is_empty() && !sender_open_id.is_some_and(|id| allowed.contains(id)))
    {
        return None;
    }

    let id = nonempty_string(&message["message_id"])?;
    let chat_id = nonempty_string(&message["chat_id"])?;
    let bot_mentions: Vec<&Value> = match message["chat_type"].as_str()? {
        "p2p" => Vec::new(),
        "group" => {
            let bot_open_id = bot_open_id?;
            let mentions: Vec<_> = message["mentions"]
                .as_array()?
                .iter()
                .filter(|mention| mention["id"]["open_id"].as_str() == Some(bot_open_id))
                .collect();
            if mentions.is_empty() {
                return None;
            }
            mentions
        }
        _ => return None,
    };

    let message_type = message["message_type"].as_str()?;
    if !matches!(message_type, "text" | "image" | "post") {
        return None;
    }
    let body: Value = match serde_json::from_str(message["content"].as_str()?) {
        Ok(body) => body,
        Err(_) => {
            eprintln!("飞书消息解析失败（{id}）。");
            return None;
        }
    };
    let (prompt, image_keys) = match message_type {
        "text" => (
            body["text"].as_str().unwrap_or_default().to_owned(),
            Vec::new(),
        ),
        "image" => (String::new(), vec![&body["image_key"]]),
        _ => parse_post(&body),
    };
    let mut seen = HashSet::new();
    let image_keys: Vec<String> = image_keys
        .into_iter()
        .filter_map(Value::as_str)
        .filter(|key| !key.trim().is_empty() && seen.insert(*key))
        .map(str::to_owned)
        .collect();
    if message_type != "text" && image_keys.is_empty() {
        return None;
    }

    let prompt = if bot_mentions.is_empty() {
        prompt
    } else {
        MENTION_TOKEN
            .replace_all(&prompt, |captures: &regex::Captures<'_>| {
                let token = captures.get(0).unwrap().as_str();
                if bot_mentions
                    .iter()
                    .any(|mention| mention["key"].as_str() == Some(token))
                {
                    String::new()
                } else {
                    token.to_owned()
                }
            })
            .into_owned()
    };
    let prompt = prompt.trim();
    if prompt.is_empty() && image_keys.is_empty() {
        return None;
    }
    Some(IncomingMessage {
        id: id.to_owned(),
        chat_id: chat_id.to_owned(),
        sender_open_id: sender_open_id.map(str::to_owned),
        prompt: if prompt.is_empty() {
            IMAGE_PROMPT
        } else {
            prompt
        }
        .to_owned(),
        image_keys,
    })
}

fn parse_post(body: &Value) -> (String, Vec<&Value>) {
    let post = if body["content"].is_array() {
        body
    } else {
        ["zh_cn", "en_us", "ja_jp"]
            .iter()
            .map(|locale| &body[*locale])
            .find(|post| !post.is_null())
            .unwrap_or(&Value::Null)
    };
    let mut paragraphs = vec![post["title"].as_str().unwrap_or_default().to_owned()];
    let mut images = Vec::new();
    for line in post["content"]
        .as_array()
        .into_iter()
        .flatten()
        .filter_map(Value::as_array)
    {
        let mut text = String::new();
        for item in line {
            match item["tag"].as_str() {
                Some("img") => images.push(&item["image_key"]),
                Some("text" | "a" | "md") => {
                    text.push_str(item["text"].as_str().unwrap_or_default())
                }
                _ => {}
            }
        }
        paragraphs.push(text);
    }
    paragraphs.retain(|paragraph| !paragraph.is_empty());
    (paragraphs.join("\n"), images)
}

fn nonempty_string(value: &Value) -> Option<&str> {
    value.as_str().filter(|value| !value.is_empty())
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn filters_senders_and_extracts_group_images_and_text() {
        let mut event = json!({
            "sender": {"sender_type": "user", "sender_id": {"open_id": "ou_member"}},
            "message": {
                "message_id": "om_1", "chat_id": "oc_group", "chat_type": "group", "message_type": "post",
                "content": json!({"zh_cn": {"title": "图片", "content": [[
                    {"tag": "text", "text": "@_user_1 检查 @_user_10"},
                    {"tag": "img", "image_key": "img_1"},
                    {"tag": "img", "image_key": "img_1"}
                ]]}}).to_string(),
                "mentions": [{"key": "@_user_1", "id": {"open_id": "ou_bot"}}]
            }
        });
        let allowed = HashSet::from(["ou_member".to_owned()]);
        assert!(parse_event(&event, &allowed, None).is_none());
        assert!(parse_event(&event, &allowed, Some("ou_other_bot")).is_none());
        let message = parse_event(&event, &allowed, Some("ou_bot")).unwrap();
        assert_eq!(message.prompt, "图片\n 检查 @_user_10");
        assert_eq!(message.image_keys, ["img_1"]);
        event["sender"]["sender_id"]["open_id"] = json!("ou_other");
        assert!(parse_event(&event, &allowed, Some("ou_bot")).is_none());

        event["message"]["chat_type"] = json!("p2p");
        event["message"]["message_type"] = json!("image");
        event["message"]["content"] = json!(json!({"image_key": "img_direct"}).to_string());
        assert_eq!(
            parse_event(&event, &HashSet::new(), None).unwrap().prompt,
            IMAGE_PROMPT
        );
    }
}
