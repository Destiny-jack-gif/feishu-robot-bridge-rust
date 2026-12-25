mod backend;
mod bridge;
mod config;
mod event;
mod feishu;
mod reply_format;
mod store;

use std::path::PathBuf;

use anyhow::{Context, Result};
use tokio_util::sync::CancellationToken;

use crate::backend::{Backend, BackendKind};
use crate::bridge::{Bridge, BridgeSettings};
use crate::config::Config;
use crate::feishu::FeishuClient;
use crate::store::Store;

fn main() -> std::process::ExitCode {
    match run() {
        Ok(()) => std::process::ExitCode::SUCCESS,
        Err(error) => {
            eprintln!("{error:#}");
            std::process::ExitCode::FAILURE
        }
    }
}

fn run() -> Result<()> {
    let mut args = std::env::args_os().skip(1);
    let first = args.next();
    let project_directory = match first.as_deref().and_then(|arg| arg.to_str()) {
        Some("-h" | "--help") => {
            println!(
                "飞书 Codex 桥接\n\n用法: feishu-robot-bridge [--project-dir <目录>]\n从启动目录加载 .env，数据库和图片保存在 .data。"
            );
            return Ok(());
        }
        Some("-V" | "--version") => {
            println!("feishu-robot-bridge {}", env!("CARGO_PKG_VERSION"));
            return Ok(());
        }
        Some("--project-dir") => PathBuf::from(args.next().context("--project-dir 缺少目录。")?),
        None if first.is_none() => std::env::current_dir()?,
        _ => anyhow::bail!("未知参数。请运行 --help 查看用法。"),
    };
    anyhow::ensure!(args.next().is_none(), "参数过多。请运行 --help 查看用法。");
    let project_directory = project_directory
        .canonicalize()
        .context("无法定位启动目录。")?;
    anyhow::ensure!(project_directory.is_dir(), "启动路径必须为目录。");

    // 在启动异步线程之前统一限制数据库、日志临时文件和图片的权限。
    #[cfg(unix)]
    unsafe {
        libc::umask(0o077);
    }
    let config = Config::load(&project_directory)?;
    tokio::runtime::Builder::new_multi_thread()
        .enable_all()
        .build()?
        .block_on(serve(config))
}

async fn serve(config: Config) -> Result<()> {
    let Config {
        app_id,
        app_secret,
        binary,
        backend,
        working_directory,
        timeout,
        child_env,
        state_path,
        allowed_open_ids,
        data_directory,
        prompt_file,
        explicit_prompt_file,
    } = config;
    let store = Store::open(&state_path)
        .with_context(|| format!("无法打开桥接数据库 {}", state_path.display()))?;
    let backend_name = match backend {
        BackendKind::Cli => "cli",
        BackendKind::Orca(_) => "orca",
    };
    println!(
        "Codex 后端 {backend_name}，工作目录 {}",
        working_directory.display()
    );
    let backend = Backend::new(backend, binary, working_directory, timeout, child_env).await?;
    let feishu = FeishuClient::new(app_id, app_secret)?;
    let bot_open_id = match feishu.get_bot_open_id().await {
        Ok(Some(id)) => Some(id),
        _ => {
            eprintln!("未能取得机器人 open_id，群消息暂不可用。");
            None
        }
    };

    let shutdown = CancellationToken::new();
    let signal_task = tokio::spawn({
        let shutdown = shutdown.clone();
        async move {
            if let Err(error) = shutdown_signal().await {
                eprintln!("无法监听退出信号（{error}）。");
            }
            shutdown.cancel();
        }
    });
    let connection = tokio::select! {
        result = feishu.connect() => result.context("无法建立飞书长连接。请检查网络及应用事件订阅设置。")?,
        _ = shutdown.cancelled() => return Ok(()),
    };
    println!(
        "{}",
        if bot_open_id.is_some() {
            "已连接飞书，等待私聊和群 @ 消息。"
        } else {
            "已连接飞书，等待私聊消息。"
        }
    );

    let bridge = Bridge::new(
        store,
        feishu.clone(),
        backend,
        BridgeSettings {
            allowed_open_ids,
            bot_open_id,
            images_root: data_directory.join("images"),
            prompt_file,
            explicit_prompt_file,
        },
        shutdown.clone(),
    );
    bridge.restore_receipts()?;
    let receive_events = async {
        let result = feishu
            .run_events(connection, shutdown.clone(), |event| {
                let bridge = &bridge;
                async move { bridge.receive(&event) }
            })
            .await;
        shutdown.cancel();
        result
    };
    let drain_messages = async {
        let result = bridge.work().await;
        shutdown.cancel();
        result
    };
    let (events, worker) = tokio::join!(receive_events, drain_messages);
    bridge.wait_receipts().await;
    signal_task.abort();
    worker.and(events)
}

async fn shutdown_signal() -> std::io::Result<()> {
    #[cfg(unix)]
    {
        use tokio::signal::unix::{SignalKind, signal};
        let mut terminate = signal(SignalKind::terminate())?;
        tokio::select! {
            result = tokio::signal::ctrl_c() => result,
            _ = terminate.recv() => Ok(()),
        }
    }
    #[cfg(not(unix))]
    tokio::signal::ctrl_c().await
}
