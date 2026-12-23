//! 飞书文本回执和 Markdown 卡片的请求格式。

use std::{borrow::Cow, ops::Range};

use anyhow::{Result, anyhow, ensure};
use pulldown_cmark::{CodeBlockKind, Event, Options, Parser, Tag};
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// 飞书 JSON 2.0 卡片请求体的 UTF-8 字节数上限。
const MAX_CARD_BYTES: usize = 30_000;

/// 飞书每个 Markdown 组件允许渲染的表格数。
const MAX_TABLES_PER_COMPONENT: usize = 4;

/// 旧版桥接程序截取 SHA-256 十六进制摘要的长度。
const UUID_LENGTH: usize = 50;

/// 飞书回复接口的 JSON 请求体。
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
pub struct ReplyPayload {
    /// 飞书消息类型。
    pub msg_type: String,
    /// 序列化为字符串的消息内容。
    pub content: String,
    /// 重试同一条回复时使用的飞书幂等键。
    pub uuid: String,
}

/// 生成原消息的短文本回执，可提及发送者。
pub fn build_receipt(message_id: &str, text: &str, sender_open_id: Option<&str>) -> ReplyPayload {
    #[derive(Serialize)]
    struct TextContent<'a> {
        text: &'a str,
    }

    let text = match sender_open_id.filter(|id| valid_open_id(id)) {
        Some(id) => Cow::Owned(format!("<at user_id=\"{id}\"></at> {text}")),
        None => Cow::Borrowed(text),
    };
    payload(
        "text",
        json_string(&TextContent { text: &text }),
        &format!("receipt:{message_id}"),
    )
}

/// 将 Markdown 按块拆分为飞书 JSON 2.0 卡片，在首张卡片提及发送者。
///
/// 消息过长时按表格行或 Unicode 字符边界拆分。提及本身超过请求限制时返回错误。
pub fn build_card_replies(
    message_id: &str,
    reply: &str,
    sender_open_id: Option<&str>,
) -> Result<Vec<ReplyPayload>> {
    let mention = sender_open_id
        .filter(|id| valid_open_id(id))
        .map(|id| format!("<at id={id}></at>"));
    let empty_card = ReplyPayload {
        msg_type: "interactive".into(),
        content: card_content("", mention.as_deref()),
        uuid: "0".repeat(UUID_LENGTH),
    };
    // 沿用旧版按首卡开销拆分续卡的规则，保持常见 Markdown 的卡片边界。
    let budget = MAX_CARD_BYTES
        .checked_sub(serde_json::to_vec(&empty_card)?.len())
        .ok_or_else(|| anyhow!("发送者提及超过飞书卡片大小上限。"))?;
    let normalized = if reply.contains('\r') {
        Cow::Owned(reply.replace("\r\n", "\n").replace('\r', "\n"))
    } else {
        Cow::Borrowed(reply)
    };
    let mut parts = CardParts {
        budget,
        parts: Vec::new(),
        pending: String::new(),
        pending_bytes: 0,
        tables: 0,
    };
    let mut cursor = 0;
    for block in markdown_blocks(&normalized) {
        if cursor < block.source.start {
            parts.append(&normalized, cursor..block.source.start, BlockKind::Other, 0)?;
        }
        let end = block.source.end.max(cursor);
        parts.append(
            &normalized,
            cursor.max(block.source.start)..end,
            block.kind,
            block.tables,
        )?;
        cursor = end;
    }
    parts.append(&normalized, cursor..normalized.len(), BlockKind::Other, 0)?;
    parts.flush();
    if parts.parts.is_empty() {
        // 保留旧版空回复的原始空白字符。
        if escaped_len(reply) <= budget {
            parts.parts.push(reply.to_owned());
        } else {
            split_literal(&mut parts.parts, reply, "", budget)?;
        }
    }
    Ok(parts
        .parts
        .into_iter()
        .enumerate()
        .map(|(index, markdown)| {
            let key = if index == 0 {
                Cow::Borrowed(message_id)
            } else {
                Cow::Owned(format!("card:{message_id}:{index}"))
            };
            let mention = mention.as_deref().filter(|_| index == 0);
            payload("interactive", card_content(&markdown, mention), &key)
        })
        .collect())
}

fn payload(msg_type: &str, content: String, key: &str) -> ReplyPayload {
    let mut uuid = format!("{:x}", Sha256::digest(key.as_bytes()));
    uuid.truncate(UUID_LENGTH);
    ReplyPayload {
        msg_type: msg_type.into(),
        content,
        uuid,
    }
}

fn json_string<T: Serialize>(value: &T) -> String {
    serde_json::to_string(value).expect("飞书消息的结构只包含可序列化的字符串和容器")
}

fn card_content(markdown: &str, mention: Option<&str>) -> String {
    #[derive(Serialize)]
    struct Card<'a> {
        schema: &'static str,
        body: Body<'a>,
    }

    #[derive(Serialize)]
    struct Body<'a> {
        elements: Vec<Markdown<'a>>,
    }

    #[derive(Serialize)]
    struct Markdown<'a> {
        tag: &'static str,
        content: &'a str,
    }

    let elements = mention
        .into_iter()
        .chain(std::iter::once(markdown))
        .map(|content| Markdown {
            tag: "markdown",
            content,
        })
        .collect();
    json_string(&Card {
        schema: "2.0",
        body: Body { elements },
    })
}

fn valid_open_id(id: &str) -> bool {
    id.strip_prefix("ou_").is_some_and(|rest| {
        !rest.is_empty()
            && rest
                .bytes()
                .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'_' | b'-'))
    })
}

/// 计算 Markdown 内容经过内外两次 JSON 字符串转义后的字节数。
fn escaped_len(text: &str) -> usize {
    text.bytes()
        .map(|byte| match byte {
            b'"' | b'\\' => 4,
            b'\n' | b'\r' | b'\t' | 0x08 | 0x0c => 3,
            0x00..=0x1f => 7,
            _ => 1,
        })
        .sum()
}

/// 旧版 JavaScript 的空白字符集合，用于兼容末尾裁剪和提及识别。
fn is_js_whitespace(character: char) -> bool {
    matches!(
        character,
        '\u{0009}'..='\u{000d}' | ' ' | '\u{00a0}' | '\u{1680}' | '\u{2000}'..='\u{200a}'
            | '\u{2028}' | '\u{2029}' | '\u{202f}' | '\u{205f}' | '\u{3000}' | '\u{feff}'
    )
}

/// 转义模型输出的飞书提及标记，用户提及由发送者 ID 单独生成。
fn escape_mentions(source: &str, following: Option<char>) -> Cow<'_, str> {
    let mut escaped = String::new();
    let mut cursor = 0;
    for (position, _) in source.match_indices('<') {
        let end = position + 3;
        if source
            .as_bytes()
            .get(position..end)
            .is_some_and(|prefix| prefix.eq_ignore_ascii_case(b"<at"))
            && source[end..]
                .chars()
                .next()
                .or(following)
                .is_some_and(|character| {
                    matches!(character, '/' | '>') || is_js_whitespace(character)
                })
        {
            escaped.push_str(&source[cursor..position]);
            escaped.push_str("&lt;at");
            cursor = end;
        }
    }
    if cursor == 0 {
        return Cow::Borrowed(source);
    }
    escaped.push_str(&source[cursor..]);
    Cow::Owned(escaped)
}

/// 支持在保留 Markdown 原文的同时识别可独立拆分的表格和代码。
enum BlockKind {
    Code {
        language: String,
        text: String,
        fenced: bool,
    },
    Table,
    Other,
}

/// 顶层 Markdown 块及其嵌套表格数量。
struct Block {
    source: Range<usize>,
    kind: BlockKind,
    tables: usize,
}

fn markdown_blocks(reply: &str) -> Vec<Block> {
    let options =
        Options::ENABLE_TABLES | Options::ENABLE_TASKLISTS | Options::ENABLE_STRIKETHROUGH;
    let mut blocks = Vec::new();
    let mut open = None::<Block>;
    let mut depth = 0;
    for (event, source) in Parser::new_ext(reply, options).into_offset_iter() {
        match event {
            Event::Start(tag) => {
                let table = usize::from(matches!(tag, Tag::Table(_)));
                if let Some(block) = &mut open {
                    block.tables += table;
                } else {
                    let kind = match tag {
                        Tag::CodeBlock(CodeBlockKind::Fenced(info)) => {
                            let length = info
                                .bytes()
                                .take(32)
                                .take_while(|byte| {
                                    byte.is_ascii_alphanumeric()
                                        || matches!(*byte, b'_' | b'+' | b'-')
                                })
                                .count();
                            BlockKind::Code {
                                language: info[..length].to_owned(),
                                text: String::new(),
                                fenced: true,
                            }
                        }
                        Tag::CodeBlock(CodeBlockKind::Indented) => BlockKind::Code {
                            language: String::new(),
                            text: String::new(),
                            fenced: false,
                        },
                        Tag::Table(_) => BlockKind::Table,
                        _ => BlockKind::Other,
                    };
                    open = Some(Block {
                        source,
                        kind,
                        tables: table,
                    });
                }
                depth += 1;
            }
            Event::End(_) => {
                depth -= 1;
                if depth == 0 {
                    let mut block = open.take().expect("Markdown 结束事件对应开始事件");
                    block.source.end = block.source.end.max(source.end);
                    // 兼容旧版围栏 Token 对单个末尾换行的处理。
                    if let BlockKind::Code {
                        text, fenced: true, ..
                    } = &mut block.kind
                        && text.ends_with('\n')
                        && !text.ends_with("\n\n")
                    {
                        text.pop();
                    }
                    blocks.push(block);
                }
            }
            Event::Text(content) => {
                if let Some(Block {
                    kind: BlockKind::Code { text, .. },
                    ..
                }) = &mut open
                {
                    text.push_str(&content);
                }
            }
            _ if depth == 0 => blocks.push(Block {
                source,
                kind: BlockKind::Other,
                tables: 0,
            }),
            _ => {}
        }
    }
    blocks
}

/// 按飞书的请求字节数与表格数量上限累积 Markdown 块。
struct CardParts {
    budget: usize,
    parts: Vec<String>,
    pending: String,
    pending_bytes: usize,
    tables: usize,
}

impl CardParts {
    fn append(
        &mut self,
        reply: &str,
        range: Range<usize>,
        kind: BlockKind,
        tables: usize,
    ) -> Result<()> {
        let following = reply[range.end..].chars().next();
        let source = &reply[range];
        let markdown = if matches!(kind, BlockKind::Code { .. }) {
            Cow::Borrowed(source)
        } else {
            escape_mentions(source, following)
        };
        let bytes = escaped_len(&markdown);
        if tables <= MAX_TABLES_PER_COMPONENT && bytes <= self.budget {
            if self.tables + tables > MAX_TABLES_PER_COMPONENT
                || self.pending_bytes + bytes > self.budget
            {
                self.flush();
            }
            self.pending.push_str(&markdown);
            self.pending_bytes += bytes;
            self.tables += tables;
            return Ok(());
        }

        self.flush();
        if matches!(kind, BlockKind::Table)
            && let Some(table_parts) = split_table(&markdown, self.budget)
        {
            self.parts.extend(table_parts);
            return Ok(());
        }
        let (literal, language) = match &kind {
            BlockKind::Code { language, text, .. } if !text.is_empty() => {
                (text.as_str(), language.as_str())
            }
            _ => (source, ""),
        };
        split_literal(&mut self.parts, literal, language, self.budget)
    }

    fn flush(&mut self) {
        let markdown = self.pending.trim_end_matches(is_js_whitespace);
        if !markdown.is_empty() {
            self.parts.push(markdown.to_owned());
        }
        self.pending.clear();
        self.pending_bytes = 0;
        self.tables = 0;
    }
}

/// 将长表格按行拆分，每张续卡重复表头和对齐行。
fn split_table(markdown: &str, budget: usize) -> Option<Vec<String>> {
    let mut lines = markdown.trim_end_matches(is_js_whitespace).split('\n');
    let title = lines.next()?;
    let divider = lines.next()?;
    let mut rows = lines.peekable();
    rows.peek()?;

    let header = format!("{title}\n{divider}");
    let header_bytes = escaped_len(&header);
    let mut parts = Vec::new();
    let mut part = header.clone();
    let mut bytes = header_bytes;
    for row in rows {
        let row_bytes = escaped_len(row) + escaped_len("\n");
        if header_bytes + row_bytes > budget {
            return None;
        }
        if bytes + row_bytes > budget {
            parts.push(part);
            part = header.clone();
            bytes = header_bytes;
        }
        part.push('\n');
        part.push_str(row);
        bytes += row_bytes;
    }
    parts.push(part);
    Some(parts)
}

/// 围栏长度至少为三个反引号，并长于块内连续的任意反引号。
fn fence_width(text: &str) -> usize {
    text.split(|character| character != '`')
        .map(str::len)
        .max()
        .unwrap_or(0)
        .max(2)
        + 1
}

/// 围栏化无法整体发送的块，优先在后半部分的已有换行处拆分。
fn split_literal(parts: &mut Vec<String>, text: &str, language: &str, budget: usize) -> Result<()> {
    let offsets: Vec<_> = text
        .char_indices()
        .map(|(offset, _)| offset)
        .chain([text.len()])
        .collect();
    let end = offsets.len() - 1;
    let mut start = 0;
    let delimiter_bytes = escaped_len(language) + escaped_len("\n\n");
    while start < end {
        let mut lower = start;
        let mut upper = (start + MAX_CARD_BYTES).min(end);
        while lower < upper {
            let middle = lower + (upper - lower).div_ceil(2);
            let candidate = &text[offsets[start]..offsets[middle]];
            if escaped_len(candidate) + 2 * fence_width(candidate) + delimiter_bytes <= budget {
                lower = middle;
            } else {
                upper = middle - 1;
            }
        }
        ensure!(lower > start, "单个 Markdown 字符超过飞书卡片大小上限。");
        if lower < end {
            let halfway = start + (lower - start).div_ceil(2);
            if let Some(newline) = text[offsets[halfway]..offsets[lower]].rfind('\n') {
                let after_newline = offsets[halfway] + newline + 1;
                lower = offsets
                    .binary_search(&after_newline)
                    .expect("换行符位于 Unicode 字符边界");
            }
        }
        let body = &text[offsets[start]..offsets[lower]];
        let fence = "`".repeat(fence_width(body));
        parts.push(format!("{fence}{language}\n{body}\n{fence}"));
        start = lower;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use std::collections::HashSet;

    use serde_json::{Value, json};

    use super::*;

    const MESSAGE_ID: &str = "om_test";
    const SENDER_ID: &str = "ou_sender";

    fn markdown(card: &ReplyPayload) -> String {
        let content: Value = serde_json::from_str(&card.content).unwrap();
        content["body"]["elements"]
            .as_array()
            .unwrap()
            .last()
            .unwrap()["content"]
            .as_str()
            .unwrap()
            .to_owned()
    }

    #[test]
    fn receipt_and_first_card_match_existing_wire_format() -> Result<()> {
        let reply = "# 答案\n\n| 结果 |\n| --- |\n| 成功 |\n\n```js\nconst n = 1;\n```";
        let receipt = build_receipt(MESSAGE_ID, "收到，正在处理中～", Some(SENDER_ID));
        assert_eq!(receipt.msg_type, "text");
        assert_eq!(
            receipt.content,
            r#"{"text":"<at user_id=\"ou_sender\"></at> 收到，正在处理中～"}"#
        );
        assert_eq!(
            receipt.uuid,
            "9b9d2e02d6abf5055cc2f71f365ea1b2ca543d9aaa45dd24be"
        );

        let cards = build_card_replies(MESSAGE_ID, reply, Some(SENDER_ID))?;
        assert_eq!(cards.len(), 1);
        assert_eq!(cards[0].msg_type, "interactive");
        assert_eq!(
            cards[0].uuid,
            "c021fe27dab9568f72cd1a86faa0114347bc44b9d5ec6b296b"
        );
        assert_eq!(
            serde_json::from_str::<Value>(&cards[0].content)?,
            json!({
                "schema": "2.0",
                "body": { "elements": [
                    { "tag": "markdown", "content": "<at id=ou_sender></at>" },
                    { "tag": "markdown", "content": reply },
                ] },
            })
        );
        Ok(())
    }

    #[test]
    fn long_code_and_tables_fit_and_keep_all_content() -> Result<()> {
        let code = format!("```js\n{}```", "console.log(\"中文\");\n".repeat(3_000));
        let header = "| 行号 | 内容 |\n| --- | --- |";
        let rows: Vec<_> = (0..1_000)
            .map(|index| format!("| {index} | {} |", "内容".repeat(12)))
            .collect();
        let reply = format!("{code}\n\n{header}\n{}", rows.join("\n"));
        let parts = build_card_replies(MESSAGE_ID, &reply, Some(SENDER_ID))?;
        let contents: Vec<_> = parts.iter().map(markdown).collect();
        let code_parts: Vec<_> = contents
            .iter()
            .filter(|part| part.starts_with("```js\n"))
            .collect();
        let table_parts: Vec<_> = contents
            .iter()
            .filter(|part| part.starts_with(header))
            .collect();

        assert!(code_parts.len() > 1);
        assert!(table_parts.len() > 1);
        assert!(code_parts.iter().all(|part| part.ends_with("\n```")));
        assert_eq!(
            code_parts
                .iter()
                .map(|part| part.matches("console.log").count())
                .sum::<usize>(),
            3_000
        );
        assert_eq!(
            table_parts
                .iter()
                .flat_map(|part| part.split('\n').skip(2))
                .collect::<Vec<_>>(),
            rows
        );
        assert!(
            parts
                .iter()
                .all(|part| serde_json::to_vec(part).unwrap().len() <= MAX_CARD_BYTES)
        );
        assert_eq!(
            parts
                .iter()
                .map(|part| &part.uuid)
                .collect::<HashSet<_>>()
                .len(),
            parts.len()
        );
        assert_eq!(
            parts
                .iter()
                .filter(|part| part.content.contains("<at id=ou_sender>"))
                .count(),
            1
        );
        assert_eq!(
            build_card_replies(MESSAGE_ID, &reply, Some(SENDER_ID))?,
            parts
        );
        assert_eq!(
            parts
                .iter()
                .map(|part| serde_json::to_vec(part).unwrap().len())
                .collect::<Vec<_>>(),
            [29_990, 29_928, 29_928, 4_009, 29_860, 29_885, 25_805],
        );
        Ok(())
    }

    #[test]
    fn five_tables_use_two_cards() -> Result<()> {
        let table = "| head |\n| --- |\n| data |";
        let cards = build_card_replies(MESSAGE_ID, &[table; 5].join("\n\n"), Some(SENDER_ID))?;
        assert_eq!(
            cards
                .iter()
                .map(|card| markdown(card).matches("| head |").count())
                .collect::<Vec<_>>(),
            [4, 1]
        );
        assert_eq!(
            cards[1].uuid,
            "6bb493728173b6f5b1d388fbce4fda12a13406ea4a1435e9a1"
        );
        Ok(())
    }

    #[test]
    fn references_and_code_stay_intact_and_manual_mentions_are_escaped() -> Result<()> {
        let reply = "[引用][target] <AT id=ou_other></AT>\r\n\r\n[target]: /path\r\n\r\n```text\r\n<at id=ou_other></at>\r\n```";
        let invalid_id = "ou_bad\" onclick=attack";
        let cards = build_card_replies(MESSAGE_ID, reply, Some(invalid_id))?;
        let content: Value = serde_json::from_str(&cards[0].content)?;
        assert_eq!(content["body"]["elements"].as_array().unwrap().len(), 1);
        assert_eq!(
            markdown(&cards[0]),
            "[引用][target] &lt;at id=ou_other></AT>\n\n[target]: /path\n\n```text\n<at id=ou_other></at>\n```"
        );
        assert_eq!(
            build_receipt(MESSAGE_ID, "收到", Some(invalid_id)).content,
            "{\"text\":\"收到\"}"
        );
        Ok(())
    }

    #[test]
    fn mentions_are_escaped_at_markdown_block_boundaries() -> Result<()> {
        let cards = build_card_replies(MESSAGE_ID, "<at\n\nid=ou_other></at>", None)?;
        assert_eq!(markdown(&cards[0]), "&lt;at\n\nid=ou_other></at>");
        Ok(())
    }

    #[test]
    fn card_budget_includes_both_layers_of_json_escaping() -> Result<()> {
        let text = "标\"\\\t\n\0\u{0008}\u{000c}\u{001f}\u{0085}\u{2028}🧪";
        let empty = payload("interactive", card_content("", None), MESSAGE_ID);
        let filled = payload("interactive", card_content(text, None), MESSAGE_ID);
        assert_eq!(
            serde_json::to_vec(&filled)?.len() - serde_json::to_vec(&empty)?.len(),
            escaped_len(text)
        );

        let at_limit = "a".repeat(MAX_CARD_BYTES - serde_json::to_vec(&empty)?.len());
        let cards = build_card_replies(MESSAGE_ID, &at_limit, None)?;
        assert_eq!(cards.len(), 1);
        assert_eq!(serde_json::to_vec(&cards[0])?.len(), MAX_CARD_BYTES);
        assert_eq!(markdown(&cards[0]), at_limit);

        let above_limit = format!("{at_limit}🧪");
        let cards = build_card_replies(MESSAGE_ID, &above_limit, None)?;
        assert_eq!(cards.len(), 2);
        assert!(
            cards
                .iter()
                .all(|card| serde_json::to_vec(card).unwrap().len() <= MAX_CARD_BYTES)
        );
        assert!(markdown(&cards[1]).ends_with("🧪\n```"));
        Ok(())
    }
}
