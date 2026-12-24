pub mod gpu;
mod handlers;
pub mod scheme;
pub mod state;
mod workers;

use axum::{Router, routing::get, routing::post};
use state::{ChannelMessage, ServerState, TaskAction};
use std::sync::Arc;
use tokio::net::TcpListener;
use tokio::sync::mpsc;
pub async fn server(server_host: String) {
    // NVML 初始化 + GPU 发现
    let (nvml, gpu_infos) = match nvml_wrapper::Nvml::init() {
        Ok(nvml) => {
            let infos = gpu::discover_gpus(&nvml);
            println!("Discovered {} GPU(s)", infos.len());
            (Some(nvml), infos)
        }
        Err(e) => {
            eprintln!("NVML init failed (no NVIDIA GPU?): {}", e);
            (None, vec![])
        }
    };

    // 用无界 mpsc 传递进程状态。旧实现用 tokio::sync::watch，那是单槽覆盖式通道：
    // 多个任务几乎同时结束时只有最后一条通知会被收到，先结束的任务会永久停在
    // Running 并继续占着槽位与显存预留。
    let (tx, rx) = mpsc::unbounded_channel::<ChannelMessage>();

    let state = Arc::new(ServerState::new(1, nvml, gpu_infos, tx.clone()));

    // 启动时触发一次调度
    let _ = tx.send(ChannelMessage {
        task_id: None,
        task_action: TaskAction::Run,
    });

    // 创建 rx 处理线程
    let rx_worker_fut = workers::rx_worker(tx, rx, Arc::clone(&state));

    let app = Router::new()
        .route("/health", get(|| async { "Hello, World!" }))
        .route("/tasks/edit", post(handlers::edit_tasks))
        .route("/tasks/info", get(handlers::get_task_info))
        .route("/tasks/list", get(handlers::list_tasks))
        .route("/tasks/remove", get(handlers::remove_task))
        .route("/tasks/push", post(handlers::push_task))
        .route("/tasks/kill", get(handlers::kill_task))
        .route(
            "/configure",
            get(handlers::get_configuration).post(handlers::configure),
        )
        .with_state(state);

    let listener = TcpListener::bind(&server_host).await.unwrap_or_else(|e| {
        eprintln!("Cannot be bound to {}: {}", &server_host, e);
        std::process::exit(1);
    });
    println!("Server is running on http://{}", &server_host);
    tokio::try_join!(axum::serve(listener, app), rx_worker_fut).unwrap_or_else(|e| {
        eprintln!("The server cannot run: {}", e);
        std::process::exit(1);
    });
}
