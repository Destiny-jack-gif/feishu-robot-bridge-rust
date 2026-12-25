use std::collections::{HashMap, HashSet};
use std::ffi::OsStr;
use std::path::{Path, PathBuf};
use std::time::Duration;
use std::{env, fs};

use anyhow::{Context, Result, ensure};
use sha2::{Digest, Sha256};

use crate::backend::{BackendKind, OrcaModel, OrcaSandbox, OrcaSettings};

/// 从环境变量和启动目录的 `.env` 加载桥接配置。
pub(crate) struct Config {
    pub app_id: String,
    pub app_secret: String,
    pub backend: BackendKind,
    pub binary: PathBuf,
    pub working_directory: PathBuf,
    pub timeout: Duration,
    pub allowed_open_ids: HashSet<String>,
    pub data_directory: PathBuf,
    pub state_path: PathBuf,
    pub prompt_file: PathBuf,
    pub explicit_prompt_file: bool,
    pub child_env: HashMap<String, String>,
}

impl Config {
    pub fn load(project_directory: &Path) -> Result<Self> {
        let variables = load_env_file(&project_directory.join(".env"))?;
        let get = |key: &str| {
            env::var_os(key)
                .map(|value| value.to_string_lossy().into_owned())
                .or_else(|| variables.get(key).cloned())
        };
        let app_id = get("FEISHU_APP_ID").unwrap_or_default().trim().to_owned();
        let app_secret = get("FEISHU_APP_SECRET")
            .unwrap_or_default()
            .trim()
            .to_owned();
        ensure!(
            !app_id.is_empty() && !app_secret.is_empty(),
            "请在 .env 中填写 FEISHU_APP_ID 和 FEISHU_APP_SECRET。"
        );

        let timeout = get("CODEX_TIMEOUT_SECONDS").filter(|value| !value.is_empty());
        let seconds = timeout.as_deref().map(parse_timeout).unwrap_or(Some(300));
        let timeout = Duration::from_secs(
            seconds.context("CODEX_TIMEOUT_SECONDS 必须是 1 到 3600 之间的整数。")?,
        );

        let backend = get("CODEX_BACKEND").filter(|value| !value.is_empty());
        let (backend, binary_key, default_binary) = match backend.as_deref() {
            None | Some("cli") => (BackendKind::Cli, "CODEX_BIN", "codex"),
            Some("orca") => {
                let model =
                    parse_orca_model(get("ORCA_MODEL").as_deref(), get("ORCA_EFFORT").as_deref())?;
                let sandbox = OrcaSandbox::parse(get("ORCA_SANDBOX").as_deref())?;
                (
                    BackendKind::Orca(OrcaSettings { model, sandbox }),
                    "ORCA_BIN",
                    "orca",
                )
            }
            _ => anyhow::bail!("CODEX_BACKEND 必须是 cli 或 orca。"),
        };
        let mut binary = PathBuf::from(
            get(binary_key)
                .filter(|value| !value.is_empty())
                .unwrap_or_else(|| default_binary.to_owned()),
        );
        if binary.is_relative()
            && binary.as_os_str() != OsStr::new(default_binary)
            && binary.components().count() > 1
        {
            binary = project_directory.join(binary);
        }

        let data_directory = project_directory.join(".data");
        let working_directory =
            if let Some(path) = get("CODEX_WORKDIR").filter(|value| !value.is_empty()) {
                project_directory.join(path)
            } else {
                let path = data_directory.join("workspace");
                fs::create_dir_all(&path)?;
                path
            };
        let working_directory = fs::canonicalize(&working_directory)
            .with_context(|| format!("无法读取 Codex 工作目录 {}", working_directory.display()))?;
        ensure!(working_directory.is_dir(), "CODEX_WORKDIR 必须是目录。");
        fs::create_dir_all(&data_directory)?;

        let allowed_open_ids = get("FEISHU_ALLOWED_OPEN_IDS")
            .as_deref()
            .unwrap_or_default()
            .split(',')
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .map(str::to_owned)
            .collect();
        let explicit_prompt = get("CODEX_SYSTEM_PROMPT_FILE")
            .map(|value| value.trim().to_owned())
            .filter(|value| !value.is_empty());
        let prompt_file =
            project_directory.join(explicit_prompt.as_deref().unwrap_or("system-prompt.md"));
        let state_path = data_directory.join(state_file_name(&app_id, &working_directory)?);
        let child_env = variables
            .into_iter()
            .filter(|(key, _)| {
                key != "FEISHU_APP_ID" && key != "FEISHU_APP_SECRET" && env::var_os(key).is_none()
            })
            .collect();

        Ok(Self {
            app_id,
            app_secret,
            backend,
            binary,
            working_directory,
            timeout,
            allowed_open_ids,
            data_directory,
            state_path,
            prompt_file,
            explicit_prompt_file: explicit_prompt.is_some(),
            child_env,
        })
    }
}

/// Orca 要求指定推理强度时同时提供模型 ID，具体取值由 Orca 校验。
fn parse_orca_model(model: Option<&str>, effort: Option<&str>) -> Result<Option<OrcaModel>> {
    let model = model.map(str::trim).filter(|value| !value.is_empty());
    let effort = effort.map(str::trim).filter(|value| !value.is_empty());
    ensure!(
        effort.is_none() || model.is_some(),
        "设置 ORCA_EFFORT 时必须同时设置 ORCA_MODEL。"
    );
    Ok(model.map(|id| OrcaModel {
        id: id.to_owned(),
        effort: effort.map(str::to_owned),
    }))
}

/// 兼容 Node 版按应用 ID 和工作目录真实路径生成的数据库文件名。
fn state_file_name(app_id: &str, working_directory: &Path) -> Result<String> {
    let directory = working_directory
        .to_str()
        .context("CODEX_WORKDIR 必须由有效 UTF-8 字符组成。")?;
    let key = serde_json::to_vec(&[app_id, directory])?;
    Ok(format!("{:x}.sqlite", Sha256::digest(key)))
}

fn load_env_file(path: &Path) -> Result<HashMap<String, String>> {
    match fs::read(path) {
        Ok(source) => Ok(parse_env_file(&String::from_utf8_lossy(&source))),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(HashMap::new()),
        Err(error) => Err(error).context("无法读取 .env。"),
    }
}

/// 兼容旧版 Node `--env-file-if-exists` 的值格式，保留字面量 `$` 和引号内的换行。
fn parse_env_file(source: &str) -> HashMap<String, String> {
    let normalized = source.replace('\r', "");
    let mut remaining = normalized.trim_matches([' ', '\t', '\n']);
    let mut variables = HashMap::new();
    while !remaining.is_empty() {
        let (line, next) = remaining.split_once('\n').unwrap_or((remaining, ""));
        if line.trim_start_matches([' ', '\t']).starts_with('#') {
            remaining = next;
            continue;
        }
        let Some((raw_key, _)) = line.split_once('=') else {
            remaining = next;
            continue;
        };
        let key = raw_key.trim_matches([' ', '\t']);
        let key = key
            .strip_prefix("export ")
            .unwrap_or(key)
            .trim_start_matches([' ', '\t']);
        if key.is_empty() {
            remaining = next;
            continue;
        }
        let input = &remaining[raw_key.len() + 1..];
        let (value, next) = parse_env_value(input);
        variables.insert(key.to_owned(), value);
        remaining = next;
    }
    variables
}

/// 读取一个 `.env` 值并返回剩余内容，引号外的 `#` 结束未加引号的值。
fn parse_env_value(input: &str) -> (String, &str) {
    if let Some(next) = input.strip_prefix('\n') {
        return (String::new(), next);
    }
    let input = input.trim_matches([' ', '\t', '\n']);
    if let Some(quote @ ('\'' | '"' | '`')) = input.chars().next() {
        if let Some((value, tail)) = input[1..].split_once(quote) {
            let value = if quote == '"' {
                value.replace("\\n", "\n")
            } else {
                value.to_owned()
            };
            return (value, tail.split_once('\n').map_or("", |(_, next)| next));
        }
        let (value, next) = input.split_once('\n').unwrap_or((input, ""));
        return (value.to_owned(), next);
    }
    let (line, next) = input.split_once('\n').unwrap_or((input, ""));
    let value = line.split_once('#').map_or(line, |(value, _)| value);
    (value.trim_matches([' ', '\t']).to_owned(), next)
}

fn parse_timeout(value: &str) -> Option<u64> {
    let value = value.trim();
    let number = [("0x", 16), ("0o", 8), ("0b", 2)]
        .iter()
        .find_map(|(prefix, radix)| {
            value
                .get(..2)
                .filter(|start| start.eq_ignore_ascii_case(prefix))
                .and_then(|_| u64::from_str_radix(&value[2..], *radix).ok())
                .map(|number| number as f64)
        })
        .or_else(|| value.parse::<f64>().ok())?;
    ((1.0..=3600.0).contains(&number) && number.fract() == 0.0).then_some(number as u64)
}

/// 每轮重新读取提示词，保留原消息的多行格式。
pub(crate) async fn prepend_system_prompt(
    prompt: &str,
    path: &Path,
    explicit: bool,
) -> Result<String> {
    let text = match tokio::fs::read_to_string(path).await {
        Ok(text) => text,
        Err(error) if !explicit && error.kind() == std::io::ErrorKind::NotFound => {
            return Ok(prompt.to_owned());
        }
        Err(error) => {
            return Err(error)
                .with_context(|| format!("无法读取系统提示词文件 {}", path.display()));
        }
    };
    let text = text.trim_start_matches('\u{feff}').trim();
    if text.is_empty() {
        Ok(prompt.to_owned())
    } else {
        Ok(format!(
            "## 系统提示词\n\n{text}\n\n## 飞书消息\n\n{prompt}"
        ))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn orca_model_trims_values_and_requires_model_for_effort() -> Result<()> {
        assert!(parse_orca_model(None, None)?.is_none());
        assert!(parse_orca_model(Some("  "), Some(""))?.is_none());
        let model = parse_orca_model(Some(" test-model "), Some("  "))?.unwrap();
        assert_eq!(model.id, "test-model");
        assert!(model.effort.is_none());
        let model = parse_orca_model(Some("other-model"), Some(" high "))?.unwrap();
        assert_eq!(model.effort.as_deref(), Some("high"));
        assert!(parse_orca_model(None, Some("high")).is_err());
        assert!(parse_orca_model(Some(" "), Some("high")).is_err());
        Ok(())
    }

    #[test]
    fn dotenv_matches_node_quoting_comments_and_duplicate_keys() {
        let source = concat!(
            "FEISHU_APP_SECRET=literal $TOKEN ${TOKEN}#comment\r\n",
            "export CODEX_WORKDIR = /path with spaces # comment\r\n",
            "SINGLE='  first\r\nsecond #literal\\n  ' # comment\r\n",
            "DOUBLE=\"first\\nsecond\\t$TOKEN\"\r\n",
            "TICKS=`line 1\r\nline 2#literal`\r\n",
            "EMPTY=\r\n",
            "malformed line\r\n",
            "DUPLICATE=first\r\nDUPLICATE=last\r\n",
        );
        assert_eq!(
            parse_env_file(source),
            HashMap::from([
                ("FEISHU_APP_SECRET".into(), "literal $TOKEN ${TOKEN}".into()),
                ("CODEX_WORKDIR".into(), "/path with spaces".into()),
                ("SINGLE".into(), "  first\nsecond #literal\\n  ".into()),
                ("DOUBLE".into(), "first\nsecond\\t$TOKEN".into()),
                ("TICKS".into(), "line 1\nline 2#literal".into()),
                ("EMPTY".into(), "".into()),
                ("DUPLICATE".into(), "last".into()),
            ])
        );
    }

    #[tokio::test]
    async fn reloads_prompt_each_turn() -> Result<()> {
        let directory = tempfile::tempdir()?;
        let file = directory.path().join("prompt.md");
        assert_eq!(prepend_system_prompt("原文", &file, false).await?, "原文");
        assert!(prepend_system_prompt("原文", &file, true).await.is_err());
        fs::write(&file, "\u{feff}  规则一\n规则二\n")?;
        assert_eq!(
            prepend_system_prompt("原文\n续行", &file, true).await?,
            "## 系统提示词\n\n规则一\n规则二\n\n## 飞书消息\n\n原文\n续行"
        );
        fs::write(&file, "\n")?;
        assert_eq!(prepend_system_prompt("原文", &file, true).await?, "原文");
        Ok(())
    }
}
