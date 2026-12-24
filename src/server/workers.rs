use super::gpu;
use super::state::{ChannelMessage, ServerState, Task, TaskAction, TaskStatus};
use crate::errors::ServerError;
use chrono::Local;
use std::collections::{BTreeMap, HashMap};
use std::error::Error;
use std::fs::{self, File};
#[cfg(unix)]
use std::os::unix::process::CommandExt;
use std::path::PathBuf;
use std::process::Stdio;
use std::sync::Arc;
use tempfile::NamedTempFile;
use tokio::process;
use tokio::sync::{
    MutexGuard,
    mpsc::{UnboundedReceiver, UnboundedSender},
};
use tokio::time::{self, Duration};

fn send_task_action(tx: &UnboundedSender<ChannelMessage>, task_id: u32, task_action: TaskAction) {
    let _ = tx.send(ChannelMessage {
        task_id: Some(task_id),
        task_action,
    });
}

fn update_required_status(
    task_id: u32,
    task_status: TaskStatus,
    required: &[u32],
    tasks: &mut BTreeMap<u32, Task>,
) {
    for (required_id, required_t) in tasks.iter_mut().filter(|(id, _)| required.contains(*id)) {
        if let Some(t) = required_t.dependencies.get_mut(&task_id) {
            *t = task_status;
            if !required_t.not_safely_depends
                && matches!(
                    task_status,
                    TaskStatus::Failed | TaskStatus::Killed | TaskStatus::Skipped
                )
            {
                required_t.status = TaskStatus::Skipped;
            }
        } else {
            eprintln!(
                "Task {} is dependent on task {}, but task {} does not require task {}",
                task_id, required_id, required_id, task_id
            );
        }
    }
}

fn create_task(
    task_id: u32,
    command: &str,
    log_path: &Option<PathBuf>,
    current_dir: &PathBuf,
    envs: &HashMap<String, String>,
    tx: UnboundedSender<ChannelMessage>,
) -> Result<(Option<u32>, PathBuf), Box<dyn Error>> {
    // 创建 /tmp/rtx/ 临时目录
    if let Err(e) = fs::create_dir_all("/tmp/rtx") {
        return Err(Box::new(ServerError::InternalError(format!(
            "Cannot create dir /tmp/rtx : {}",
            e
        ))));
    };
    let mut child: process::Child;
    let persistent_path: PathBuf;
    if let Some(log_path) = log_path {
        // 有 log_path 则用作日志文件
        let log = File::create(log_path)?;

        let mut command_builder = process::Command::new("sh");
        command_builder
            .arg("-c")
            .arg(command)
            .current_dir(current_dir)
            .envs(envs);
        // 每个任务使用独立的 process group，kill 时才能回收 shell 及其子进程。
        #[cfg(unix)]
        command_builder.as_std_mut().process_group(0);
        child = command_builder
            .stdout(Stdio::from(log.try_clone()?))
            .stderr(Stdio::from(log))
            .spawn()?;
        persistent_path = log_path.clone();
    } else {
        // 没 log_path 则创建临时日志文件
        // 创建临时文件
        let log = NamedTempFile::new_in("/tmp/rtx")?;

        let mut command_builder = process::Command::new("sh");
        command_builder
            .arg("-c")
            .arg(command)
            .current_dir(current_dir)
            .envs(envs);
        // 每个任务使用独立的 process group，kill 时才能回收 shell 及其子进程。
        #[cfg(unix)]
        command_builder.as_std_mut().process_group(0);
        child = command_builder
            .stdout(Stdio::from(log.reopen()?))
            .stderr(Stdio::from(log.reopen()?))
            .spawn()?;
        let (_file, path) = log.keep()?;
        persistent_path = path;
    }

    let pid = child.id();

    // 启用一个新线程监控新进程中所执行的命令
    tokio::spawn(async move {
        let status = child.wait().await;
        let task_action = match status {
            Ok(s) => {
                if s.success() {
                    TaskAction::Complete
                } else {
                    if let Some(code) = s.code() {
                        TaskAction::Fail(code)
                    } else {
                        TaskAction::Kill
                    }
                }
            }
            _ => TaskAction::Fail(1),
        };
        send_task_action(&tx, task_id, task_action);
    });
    Ok((pid, persistent_path))
}

async fn try_create_tasks(
    mut used_slots: MutexGuard<'_, u32>,
    num_slots: u32,
    mut tasks: MutexGuard<'_, BTreeMap<u32, Task>>,
    tx: &UnboundedSender<ChannelMessage>,
    state: &Arc<ServerState>,
) {
    for (task_id, task) in tasks.iter_mut() {
        try_create_task(&mut used_slots, num_slots, *task_id, task, tx, state).await;
    }
}
fn dependencies_ready(task: &Task) -> bool {
    task.dependencies.values().all(|status| match status {
        TaskStatus::Completed => true,
        TaskStatus::Pending | TaskStatus::Running => false,
        _ => task.not_safely_depends,
    })
}

pub(super) async fn waiting_reason(state: &ServerState, task: &Task) -> String {
    if !dependencies_ready(task) {
        return "dependencies".into();
    }
    let slots = *state.num_slots.lock().await;
    if *state.used_slots.lock().await >= slots {
        return "no free slots".into();
    }
    let ready = "scheduler (resources currently available)";
    match &task.gpu_requirement {
        Some(req) => select_gpus(state, req)
            .await
            .err()
            .unwrap_or_else(|| ready.into()),
        None => ready.into(),
    }
}

// Both diagnostics and scheduling account for reservations not yet visible in NVML.
async fn select_gpus(
    state: &ServerState,
    req: &super::state::GpuRequirement,
) -> Result<Vec<(u32, u64)>, String> {
    let nvml = state.nvml.as_ref().ok_or("NVML unavailable")?;
    let pool = state.gpu_ids.lock().await.clone();
    if pool.len() < req.count as usize {
        return Err(format!(
            "insufficient GPUs (pool {}, need {})",
            pool.len(),
            req.count
        ));
    }
    let threshold = *state.gpu_mem_threshold.lock().await;
    let free = gpu::query_gpu_free_memory(nvml, &pool);
    let allocations = state.gpu_allocations.lock().await;
    let mut selected = Vec::new();
    let mut peak = 0;
    for g in &state.gpu_infos {
        if !pool.contains(&g.index) {
            continue;
        }
        let reserved: u64 = allocations
            .values()
            .flatten()
            .filter(|(id, _)| *id == g.index)
            .map(|(_, mem)| *mem)
            .sum();
        let available = free
            .get(&g.index)
            .copied()
            .unwrap_or(0)
            .min(g.total_memory_bytes.saturating_sub(reserved));
        peak = peak.max(available);
        let required = req
            .min_free_mem_bytes
            .unwrap_or((g.total_memory_bytes as f64 * threshold) as u64);
        if available >= required {
            selected.push((g.index, required));
            if selected.len() == req.count as usize {
                return Ok(selected);
            }
        }
    }
    Err(format!(
        "insufficient GPU memory ({} of {} required GPUs eligible, max available {:.2} GiB)",
        selected.len(),
        req.count,
        peak as f64 / 1073741824.0
    ))
}

async fn try_create_task(
    used_slots: &mut MutexGuard<'_, u32>,
    num_slots: u32,
    task_id: u32,
    task: &mut Task,
    tx: &UnboundedSender<ChannelMessage>,
    state: &Arc<ServerState>,
) {
    // 槽位满则 return
    if **used_slots >= num_slots {
        return;
    }
    if task.status == TaskStatus::Pending {
        if !dependencies_ready(task) {
            return;
        }
        if let Some(req) = &task.gpu_requirement {
            let Ok(selected) = select_gpus(state, req).await else {
                return;
            };
            let assigned_gpus: Vec<_> = selected.iter().map(|(id, _)| *id).collect();
            state.gpu_allocations.lock().await.insert(task_id, selected);
            // 注入 CUDA_VISIBLE_DEVICES
            task.envs.insert(
                "CUDA_VISIBLE_DEVICES".to_string(),
                assigned_gpus
                    .iter()
                    .map(|i| i.to_string())
                    .collect::<Vec<_>>()
                    .join(","),
            );
        }
        **used_slots += 1;
        task.status = TaskStatus::Running;
        task.start_time = Some(Local::now());
        match create_task(
            task_id,
            &task.command,
            &task.log_path,
            &task.current_dir,
            &task.envs,
            tx.clone(),
        ) {
            Ok((pid, log_path)) => {
                task.pid = pid;
                task.log_path = Some(log_path);
            }
            Err(_) => send_task_action(tx, task_id, TaskAction::Fail(1)),
        }
    }
}

fn process_alive(pid: u32) -> bool {
    #[cfg(target_os = "linux")]
    {
        std::path::Path::new(&format!("/proc/{pid}")).exists()
    }
    #[cfg(not(target_os = "linux"))]
    {
        // 非 Linux 平台没有 /proc，退化为「视为存活」，不做对账。
        let _ = pid;
        true
    }
}

/// 回收「pid 已消失但仍标记为 Running」的任务。
///
/// 正常退出会通过 channel 通知调度器；这里是兜底，防止通知丢失后任务永久停在
/// Running 并占着槽位与显存预留，外部表现就是「rts 说在跑、GPU 上却没活干」。
async fn reconcile_dead_tasks(state: &Arc<ServerState>) {
    let mut tasks = state.tasks.lock().await;
    let dead: Vec<u32> = tasks
        .iter()
        .filter(|(_, task)| task.status == TaskStatus::Running)
        .filter(|(_, task)| task.pid.map(process_alive) == Some(false))
        .map(|(task_id, _)| *task_id)
        .collect();
    if dead.is_empty() {
        return;
    }
    let num_slots = *state.num_slots.lock().await;
    let mut used_slots = state.used_slots.lock().await;
    for task_id in dead {
        let Some(task) = tasks.get_mut(&task_id) else {
            continue;
        };
        task.status = TaskStatus::Failed;
        task.exit_code = Some(-1);
        task.end_time = Some(Local::now());
        let status = task.status;
        let required = task.required.clone();
        *used_slots = used_slots.saturating_sub(1);
        state.gpu_allocations.lock().await.remove(&task_id);
        update_required_status(task_id, status, &required, &mut tasks);
        eprintln!("Task {task_id} pid is gone but status was Running; slot reclaimed");
    }
    try_create_tasks(used_slots, num_slots, tasks, &state.tx, state).await;
}

pub async fn rx_worker(
    tx: UnboundedSender<ChannelMessage>,
    mut rx: UnboundedReceiver<ChannelMessage>,
    state: Arc<ServerState>,
) -> Result<(), std::io::Error> {
    let mut tick = time::interval(Duration::from_secs(5));
    loop {
        tokio::select! {
            biased;
            message = rx.recv() => {
                // recv 返回 None 表示所有发送端都已销毁，此时退出循环。
                let Some(message) = message else {
                    break;
                };
                let ChannelMessage {
                    task_id,
                    task_action,
                } = message;

                let mut tasks = state.tasks.lock().await;
                let num_slots = *state.num_slots.lock().await;
                let mut used_slots = state.used_slots.lock().await;
                match task_id {
                    None => {
                        if task_action == TaskAction::Run {
                            try_create_tasks(used_slots, num_slots, tasks, &tx, &state).await;
                        }
                    }
                    Some(task_id) => {
                        let Some(task) = tasks.get_mut(&task_id) else {
                            eprintln!("Cannot find task with ID {}", task_id);
                            continue;
                        };
                        match task_action {
                            TaskAction::Complete => {
                                task.status = TaskStatus::Completed;
                                task.exit_code = Some(0);
                            }
                            TaskAction::Fail(code) => {
                                task.status = TaskStatus::Failed;
                                task.exit_code = Some(code);
                            }
                            TaskAction::Kill => {
                                task.status = TaskStatus::Killed;
                                task.exit_code = Some(1);
                            }
                            TaskAction::Run => {
                                eprintln!("Cannot start given task {}", task_id);
                                continue;
                            }
                        }
                        task.end_time = Some(Local::now());
                        let status = task.status;
                        let required = task.required.clone();

                        *used_slots -= 1;

                        // 释放 GPU 分配
                        state.gpu_allocations.lock().await.remove(&task_id);

                        update_required_status(task_id, status, &required, &mut tasks);
                        try_create_tasks(used_slots, num_slots, tasks, &tx, &state).await;
                    }
                }
            }
            _ = tick.tick() => {
                // 兜底对账：Running 任务的 pid 若已消失，说明退出通知丢失，
                // 直接回收槽位与显存预留，避免任务永久停在 Running。
                reconcile_dead_tasks(&state).await;
                if state.gpu_infos.is_empty() {
                    continue;
                }
                // 检查是否有 pending GPU 任务，有则触发调度
                let has_pending_gpu = {
                    let tasks = state.tasks.lock().await;
                    tasks.values().any(|t| {
                        t.status == TaskStatus::Pending && t.gpu_requirement.is_some()
                    })
                };
                if has_pending_gpu {
                    let _ = tx.send(ChannelMessage {
                        task_id: None,
                        task_action: TaskAction::Run,
                    });
                }
            }
        }
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::str::FromStr;
    use std::time::Duration;
    use tokio::sync::mpsc;
    use tokio::time::{self, timeout};

    async fn get_tasks<'a>(state: &'a Arc<ServerState>) -> MutexGuard<'a, BTreeMap<u32, Task>> {
        state.tasks.lock().await
    }

    async fn wait_for_status(state: &Arc<ServerState>, task_id: u32, expected: TaskStatus) {
        timeout(Duration::from_secs(5), async {
            loop {
                let tasks = state.tasks.lock().await;
                if let Some(task) = tasks.get(&task_id) {
                    if task.status == expected {
                        return;
                    }
                }
                drop(tasks);
                time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| {
            panic!(
                "Timeout waiting for task {} to become {:?}",
                task_id, expected
            )
        });
    }

    async fn wait_for_end_time(state: &Arc<ServerState>, task_id: u32) {
        timeout(Duration::from_secs(5), async {
            loop {
                let tasks = state.tasks.lock().await;
                if let Some(task) = tasks.get(&task_id) {
                    if task.end_time.is_some() {
                        return;
                    }
                }
                drop(tasks);
                time::sleep(Duration::from_millis(10)).await;
            }
        })
        .await
        .unwrap_or_else(|_| panic!("Timeout waiting for task {} end_time", task_id));
    }

    fn init_worker(num_slots: u32) -> Arc<ServerState> {
        // 创建信道
        let (tx, rx) = mpsc::unbounded_channel::<ChannelMessage>();
        // 创建全局 state
        let server_state = ServerState::new(num_slots, None, vec![], tx.clone());
        let state = Arc::new(server_state);
        let state_clone = Arc::clone(&state);

        // 运行 rx_worker 线程
        tokio::spawn(async move { rx_worker(tx, rx, state_clone).await });
        state
    }

    #[tokio::test]
    async fn test_rx_work() -> Result<(), Box<dyn Error>> {
        let state = init_worker(2);

        // 创建示例任务
        for task_id in 0..3 {
            state
                .push_task(
                    Task {
                        command: format!("echo Hi task {task_id} && sleep 0.1"),
                        log_path: Some(PathBuf::from(format!("/tmp/rtx/test_worker_{task_id}"))),
                        current_dir: PathBuf::from_str("/")?,
                        ..Default::default()
                    },
                    &[],
                )
                .await?;
        }

        // Wait for tasks 0,1 to start running
        wait_for_status(&state, 0, TaskStatus::Running).await;
        wait_for_status(&state, 1, TaskStatus::Running).await;

        // Verify task 2 is still pending
        {
            let tasks_now = get_tasks(&state).await;
            assert_eq!(tasks_now.get(&2).unwrap().status, TaskStatus::Pending);
        }

        // 检查日志文件内容 (need a small extra wait for echo output)
        time::sleep(Duration::from_millis(50)).await;
        assert_eq!(fs::read_to_string("/tmp/rtx/test_worker_0")?, "Hi task 0\n");
        assert_eq!(fs::read_to_string("/tmp/rtx/test_worker_1")?, "Hi task 1\n");

        // Wait for tasks to complete
        wait_for_end_time(&state, 0).await;
        wait_for_end_time(&state, 1).await;

        Ok(())
    }

    #[tokio::test]
    async fn test_exit_code() -> Result<(), Box<dyn Error>> {
        let state = init_worker(2);

        // 创建示例任务
        state
            .push_task(
                Task {
                    command: format!("exit 127"),
                    log_path: Some(PathBuf::from(format!("/tmp/rtx/test_exit_code"))),
                    current_dir: PathBuf::from_str("/")?,
                    ..Default::default()
                },
                &[],
            )
            .await?;

        // 检查任务状态
        wait_for_status(&state, 0, TaskStatus::Failed).await;
        let tasks_now = get_tasks(&state).await;
        assert_eq!(tasks_now.get(&0).unwrap().exit_code, Some(127));

        Ok(())
    }

    #[tokio::test]
    async fn test_dependence() -> Result<(), Box<dyn Error>> {
        let state = init_worker(2);

        // 创建示例任务
        for task_id in 0..3 {
            state
                .push_task(
                    Task {
                        command: format!("sleep 0.1"),
                        log_path: Some(PathBuf::from(format!(
                            "/tmp/rtx/test_dependence_{task_id}"
                        ))),
                        current_dir: PathBuf::from_str("/")?,
                        ..Default::default()
                    },
                    &[],
                )
                .await?;
        }
        state
            .push_task(
                Task {
                    command: format!("sleep 0.1"),
                    log_path: Some(PathBuf::from(format!("/tmp/rtx/test_dependence_4"))),
                    current_dir: PathBuf::from_str("/")?,
                    ..Default::default()
                },
                &[0, 1, 2],
            )
            .await?;

        // Wait for tasks 0,1 to start running
        wait_for_status(&state, 0, TaskStatus::Running).await;
        wait_for_status(&state, 1, TaskStatus::Running).await;

        // Tasks 2,3 should be pending
        {
            let tasks_now = get_tasks(&state).await;
            assert_eq!(tasks_now.get(&2).unwrap().status, TaskStatus::Pending);
            assert_eq!(tasks_now.get(&3).unwrap().status, TaskStatus::Pending);
        }

        // Wait for tasks 0,1 to complete
        wait_for_status(&state, 0, TaskStatus::Completed).await;
        wait_for_status(&state, 1, TaskStatus::Completed).await;

        // Task 2 should now be running (dependency satisfied)
        wait_for_status(&state, 2, TaskStatus::Running).await;

        // Task 3 still pending (waiting for task 2)
        {
            let tasks_now = get_tasks(&state).await;
            assert_eq!(tasks_now.get(&3).unwrap().status, TaskStatus::Pending);
        }

        Ok(())
    }

    #[tokio::test]
    async fn test_simultaneous_completions_release_all_slots() -> Result<(), Box<dyn Error>> {
        // 回归测试：旧实现用 tokio::sync::watch 单槽通道传递进程状态，五个任务
        // 几乎同时结束时只有最后一条通知会被收到，先结束的任务会永久停在 Running
        // 并继续占着槽位。改成无界 mpsc 后，五个槽位都应归还。
        let state = init_worker(5);

        for task_id in 0..5 {
            state
                .push_task(
                    Task {
                        command: "sleep 0.05".to_string(),
                        log_path: Some(PathBuf::from(format!(
                            "/tmp/rtx/test_simultaneous_{task_id}"
                        ))),
                        current_dir: PathBuf::from_str("/")?,
                        ..Default::default()
                    },
                    &[],
                )
                .await?;
        }

        for task_id in 0..5 {
            wait_for_status(&state, task_id, TaskStatus::Completed).await;
        }
        assert_eq!(
            *state.used_slots.lock().await,
            0,
            "所有任务结束后槽位应全部归还"
        );

        Ok(())
    }
}
