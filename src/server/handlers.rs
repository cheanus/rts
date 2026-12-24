use crate::errors::ServerError;
use crate::server::scheme::{
    ConfigureRequest, ConfigureResponse, ListTaskResponse, PushTaskRequest, RemoveTaskRequest,
    TaskIdRequest, TaskInfoResponse,
};
use crate::server::state::{ChannelMessage, ServerState, Task, TaskAction, TaskStatus};
use axum::Json;
use axum::extract::{Query, State};
use chrono::Local;
use nix::sys::signal::{Signal, kill};
use nix::unistd::Pid;
use std::sync::Arc;

pub async fn edit_tasks(
    State(state): State<Arc<ServerState>>,
    Json(req): Json<super::scheme::EditRequest>,
) -> Result<(), ServerError> {
    use super::state::GpuRequirement;
    use ServerError::InvalidParams;
    if req.ids.is_empty() || (req.gpu.is_none() && req.memory_gib.is_none() && req.label.is_none())
    {
        return Err(InvalidParams(
            "Provide task IDs and at least one of -G, -m or -l".into(),
        ));
    }
    let bytes = req.memory_gib.map(|v| v * 1073741824.0);
    if bytes.is_some_and(|b| !(1.0..u64::MAX as f64).contains(&b)) {
        return Err(InvalidParams("Invalid memory in GiB".into()));
    }
    let mut tasks = state.tasks.lock().await;
    let pool_size = state.gpu_ids.lock().await.len();
    // Validate the entire batch under the scheduler lock before mutating it.
    for id in &req.ids {
        let task = tasks
            .get(id)
            .ok_or_else(|| InvalidParams(format!("Unknown task {id}")))?;
        if task.status != TaskStatus::Pending {
            return Err(InvalidParams(format!("Task {id} is not Pending")));
        }
        if let Some(n) = req.gpu {
            if n == 0 || n as usize > pool_size {
                return Err(InvalidParams(format!(
                    "Requested {n} GPUs, pool size {pool_size}"
                )));
            }
        } else if bytes.is_some() && task.gpu_requirement.is_none() {
            return Err(InvalidParams(format!("Task {id} requires -G to add GPUs")));
        }
    }
    state
        .tx
        .send(ChannelMessage {
            task_id: None,
            task_action: TaskAction::Run,
        })
        .map_err(|e| ServerError::InternalError(e.to_string()))?;
    for id in req.ids {
        let task = tasks.get_mut(&id).unwrap();
        if let Some(label) = &req.label {
            task.label = Some(label.clone());
        }
        if let Some(n) = req.gpu {
            task.gpu_requirement
                .get_or_insert_with(GpuRequirement::default)
                .count = n;
        }
        if let Some(b) = bytes {
            task.gpu_requirement.as_mut().unwrap().min_free_mem_bytes = Some(b as u64);
        }
    }
    Ok(())
}

pub async fn push_task(
    State(state): State<Arc<ServerState>>,
    Json(request): Json<PushTaskRequest>,
) -> Result<(), ServerError> {
    let log_path = request.log_path;
    // 验证 GPU 需求
    if let Some(gpu_req) = &request.gpu_requirement {
        if gpu_req.count == 0 {
            return Err(ServerError::InvalidParams("GPU count must be > 0".into()));
        }
        let gpu_infos_empty = state.gpu_infos.is_empty();
        if gpu_infos_empty {
            return Err(ServerError::InvalidParams(
                "No GPU available on this server".into(),
            ));
        }
        let pool = state.gpu_ids.lock().await;
        if gpu_req.count > pool.len() as u32 {
            return Err(ServerError::InvalidParams(format!(
                "Requested {} GPUs but only {} in pool",
                gpu_req.count,
                pool.len()
            )));
        }
    }
    let task = Task {
        label: request.label,
        status: TaskStatus::Pending,
        command: request.command,
        log_path,
        current_dir: request.current_dir,
        envs: request.envs,
        create_time: Local::now(),
        not_safely_depends: request.not_safely_depends,
        gpu_requirement: request.gpu_requirement,
        ..Default::default()
    };
    state.push_task(task, &request.dependencies).await
}

pub async fn remove_task(
    State(state): State<Arc<ServerState>>,
    Query(request): Query<RemoveTaskRequest>,
) -> Result<(), ServerError> {
    let mut tasks = state.tasks.lock().await;
    if request.is_all {
        let id_to_remove: Vec<u32> = tasks
            .iter()
            .filter(|(_, task)| !matches!(task.status, TaskStatus::Pending | TaskStatus::Running))
            .map(|(id, _)| *id)
            .collect();
        for id in id_to_remove {
            if tasks.remove(&id).is_none() {
                eprintln!("No task {} need to be remove", id);
            };
        }
        Ok(())
    } else {
        let task_id = request.task_id;
        match tasks.get(&task_id) {
            Some(task) if task.status == TaskStatus::Running => Err(ServerError::InvalidParams(
                format!("Task {task_id} is running!"),
            )),
            Some(_) => {
                tasks.remove(&task_id);
                Ok(())
            }
            None => Err(ServerError::InvalidParams(format!(
                "No task with ID {}",
                request.task_id
            ))),
        }
    }
}

pub async fn get_task_info(
    State(state): State<Arc<ServerState>>,
    Query(request): Query<TaskIdRequest>,
) -> Result<Json<TaskInfoResponse>, ServerError> {
    let task = {
        let tasks = state.tasks.lock().await;
        tasks.get(&request.task_id).cloned().ok_or_else(|| {
            ServerError::InvalidParams(format!("No task with ID {}", request.task_id))
        })?
    };
    // 该任务当前占用的 GPU，来自调度器的显存预留表
    let gpu_ids = state
        .gpu_allocations
        .lock()
        .await
        .get(&request.task_id)
        .map(|pairs| pairs.iter().map(|(idx, _)| *idx).collect())
        .unwrap_or_default();
    let waiting = if task.status == TaskStatus::Pending {
        Some(super::workers::waiting_reason(&state, &task).await)
    } else {
        None
    };
    Ok(Json(TaskInfoResponse {
        task,
        gpu_ids,
        waiting,
        default_threshold: Some(*state.gpu_mem_threshold.lock().await),
    }))
}

pub async fn kill_task(
    State(state): State<Arc<ServerState>>,
    Query(request): Query<TaskIdRequest>,
) -> Result<(), ServerError> {
    let tasks = state.tasks.lock().await;
    let Some(task) = tasks.get(&request.task_id) else {
        return Err(ServerError::InvalidParams(format!(
            "No task with ID {}",
            request.task_id
        )));
    };
    let Some(pid) = task.pid else {
        return Err(ServerError::InternalError(
            "The task may not has run".to_string(),
        ));
    };
    let Ok(pid) = i32::try_from(pid) else {
        return Err(ServerError::InternalError(
            "The task PID is too big!".to_string(),
        ));
    };
    // Tasks are spawned as process-group leaders. A negative PID targets the
    // whole process group, preventing shell children from surviving `kill`.
    let process_group = pid
        .checked_neg()
        .ok_or_else(|| ServerError::InternalError("The task PID cannot be negated".to_string()))?;
    kill(Pid::from_raw(process_group), Signal::SIGTERM)
        .map_err(|e| ServerError::InternalError(e.to_string()))
}

pub async fn list_tasks(State(state): State<Arc<ServerState>>) -> Json<ListTaskResponse> {
    let tasks_snapshot = { state.tasks.lock().await.clone() };
    let num_slots = *state.num_slots.lock().await;
    let used_slots = *state.used_slots.lock().await;
    let gpu_ids = state.gpu_ids.lock().await.clone();
    let gpu_allocations = state.gpu_allocations.lock().await.clone();
    let list_tasks_json = ListTaskResponse {
        num_slots,
        used_slots,
        tasks: tasks_snapshot,
        gpu_ids,
        gpu_allocations,
    };
    Json(list_tasks_json)
}

pub async fn get_configuration(State(state): State<Arc<ServerState>>) -> Json<ConfigureResponse> {
    Json(ConfigureResponse {
        num_slots: *state.num_slots.lock().await,
        gpu_ids: state.gpu_ids.lock().await.clone(),
        gpu_threshold: *state.gpu_mem_threshold.lock().await,
    })
}

pub async fn configure(
    State(state): State<Arc<ServerState>>,
    Json(request): Json<ConfigureRequest>,
) -> Result<(), ServerError> {
    let mut sent = false;
    if let Some(num_slots) = request.num_slots {
        state.set_num_slots(num_slots).await?;
        sent = true;
    }
    if let Some(mut gpu_ids) = request.gpu_ids {
        // 空列表对应 CLI 单独使用 -G，恢复启动时发现的全部显卡。
        if gpu_ids.is_empty() {
            gpu_ids = state.gpu_infos.iter().map(|g| g.index).collect();
        }
        if gpu_ids
            .iter()
            .any(|id| !state.gpu_infos.iter().any(|g| g.index == *id))
        {
            return Err(ServerError::InvalidParams("GPU ID out of range".into()));
        }
        // 释放不再属于池的 GPU 上的分配
        let mut gpu_allocations = state.gpu_allocations.lock().await;
        gpu_allocations.retain(|_, assigned| assigned.iter().all(|(idx, _)| gpu_ids.contains(idx)));
        *state.gpu_ids.lock().await = gpu_ids.clone();
        sent = true;
    }
    if let Some(threshold) = request.gpu_threshold {
        if !(0.0..=1.0).contains(&threshold) {
            return Err(ServerError::InvalidParams(
                "GPU threshold must be between 0.0 and 1.0".into(),
            ));
        }
        *state.gpu_mem_threshold.lock().await = threshold;
        sent = true;
    }
    // 配置变更后触发调度
    if sent {
        state
            .tx
            .send(ChannelMessage {
                task_id: None,
                task_action: TaskAction::Run,
            })
            .map_err(|e| ServerError::InternalError(e.to_string()))?;
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    mod push_tests {
        use super::super::*;
        use crate::server::state::{ChannelMessage, GpuRequirement, TaskAction};
        use std::collections::HashMap;
        use std::error::Error;
        use std::path::PathBuf;
        use std::str::FromStr;
        use tokio::sync::mpsc;

        #[tokio::test]
        async fn test_push_task() -> Result<(), Box<dyn Error>> {
            let (tx, mut rx) = mpsc::unbounded_channel::<ChannelMessage>();
            let state = Arc::new(ServerState::new(1, None, vec![], tx));
            let request = PushTaskRequest {
                label: Some("test".to_string()),
                command: "echo hi".to_string(),
                log_path: Some(PathBuf::from_str("/tmp/rtx/test_push")?),
                current_dir: PathBuf::from_str("/")?,
                envs: HashMap::from([("PYTHONPATH".to_string(), "/".to_string())]),
                not_safely_depends: false,
                dependencies: Vec::new(),
                gpu_requirement: None,
            };
            push_task(State(Arc::clone(&state)), Json(request.clone())).await?;
            {
                let tasks = state.tasks.lock().await;
                let task0 = tasks.get(&0).unwrap();
                assert_eq!(task0.label, request.label);
                assert_eq!(task0.status, TaskStatus::Pending);
                assert_eq!(task0.command, request.command);
                assert_eq!(
                    task0.log_path,
                    Some(PathBuf::from_str("/tmp/rtx/test_push")?)
                );
                assert_eq!(task0.current_dir, request.current_dir);
                assert_eq!(task0.envs, request.envs);
            }
            let message = rx.recv().await.expect("channel should carry a Run trigger");
            assert_eq!(
                message,
                ChannelMessage {
                    task_id: None,
                    task_action: TaskAction::Run,
                }
            );
            Ok(())
        }

        #[tokio::test]
        async fn test_push_task_invalid_dependency() -> Result<(), Box<dyn Error>> {
            let (tx, _rx) = mpsc::unbounded_channel::<ChannelMessage>();
            let state = Arc::new(ServerState::new(1, None, vec![], tx));
            // Request with a dependency ID that doesn't exist (999)
            let request = PushTaskRequest {
                label: None,
                command: "echo hi".to_string(),
                log_path: None,
                current_dir: PathBuf::from_str("/")?,
                envs: HashMap::new(),
                not_safely_depends: false,
                dependencies: vec![999],
                gpu_requirement: None,
            };
            let result = push_task(State(Arc::clone(&state)), Json(request)).await;
            assert!(result.is_err());
            match result {
                Err(ServerError::InvalidParams(msg)) => {
                    assert_eq!(msg, "Invalid dependence task IDs");
                }
                _ => panic!("Expected ServerError::InvalidParams"),
            }
            Ok(())
        }

        #[tokio::test]
        async fn test_push_task_gpu_no_gpu_available() -> Result<(), Box<dyn Error>> {
            let (tx, _rx) = mpsc::unbounded_channel::<ChannelMessage>();
            let state = Arc::new(ServerState::new(1, None, vec![], tx));
            let request = PushTaskRequest {
                label: None,
                command: "echo hi".to_string(),
                log_path: None,
                current_dir: PathBuf::from_str("/")?,
                envs: HashMap::new(),
                not_safely_depends: false,
                dependencies: Vec::new(),
                gpu_requirement: Some(GpuRequirement {
                    count: 1,
                    min_free_mem_bytes: None,
                }),
            };
            let result = push_task(State(Arc::clone(&state)), Json(request)).await;
            assert!(result.is_err());
            match result {
                Err(ServerError::InvalidParams(msg)) => {
                    assert_eq!(msg, "No GPU available on this server");
                }
                _ => panic!("Expected ServerError::InvalidParams"),
            }
            Ok(())
        }
    }

    mod remove_tests {
        use super::super::*;
        use crate::server::state::{ChannelMessage, Task, TaskStatus};
        use std::error::Error;
        use tokio::sync::mpsc;

        #[tokio::test]
        async fn test_remove_running_task() -> Result<(), Box<dyn Error>> {
            let (tx, _rx) = mpsc::unbounded_channel::<ChannelMessage>();
            let state = Arc::new(ServerState::new(1, None, vec![], tx));
            {
                let task = Task {
                    status: TaskStatus::Running,
                    command: "echo hi".into(),
                    ..Default::default()
                };
                let mut tasks = state.tasks.lock().await;
                tasks.insert(0, task);
            }
            let result = remove_task(
                State(state),
                Query(RemoveTaskRequest {
                    task_id: 0,
                    is_all: false,
                }),
            )
            .await;
            assert!(result.is_err());
            Ok(())
        }

        #[tokio::test]
        async fn test_clear_finished_keeps_pending_and_running() -> Result<(), Box<dyn Error>> {
            let (tx, _rx) = mpsc::unbounded_channel::<ChannelMessage>();
            let state = Arc::new(ServerState::new(1, None, vec![], tx));
            {
                let mut tasks = state.tasks.lock().await;
                tasks.insert(
                    0,
                    Task {
                        status: TaskStatus::Completed,
                        command: "a".into(),
                        ..Default::default()
                    },
                );
                tasks.insert(
                    1,
                    Task {
                        status: TaskStatus::Failed,
                        command: "b".into(),
                        ..Default::default()
                    },
                );
                tasks.insert(
                    2,
                    Task {
                        status: TaskStatus::Pending,
                        command: "c".into(),
                        ..Default::default()
                    },
                );
                tasks.insert(
                    3,
                    Task {
                        status: TaskStatus::Running,
                        command: "d".into(),
                        ..Default::default()
                    },
                );
            }
            remove_task(
                State(state.clone()),
                Query(RemoveTaskRequest {
                    task_id: 0,
                    is_all: true,
                }),
            )
            .await?;
            let tasks = state.tasks.lock().await;
            assert_eq!(tasks.len(), 2, "-C must keep Pending and Running only");
            assert!(tasks.get(&2).is_some(), "Pending survived");
            assert!(tasks.get(&3).is_some(), "Running survived");
            Ok(())
        }

        #[tokio::test]
        async fn test_remove_unrun_task() -> Result<(), Box<dyn Error>> {
            let (tx, _rx) = mpsc::unbounded_channel::<ChannelMessage>();
            let state = Arc::new(ServerState::new(1, None, vec![], tx));
            {
                let task = Task {
                    status: TaskStatus::Completed,
                    command: "echo hi".into(),
                    ..Default::default()
                };
                let mut tasks = state.tasks.lock().await;
                tasks.insert(0, task);
            }
            let result = remove_task(
                State(state),
                Query(RemoveTaskRequest {
                    task_id: 0,
                    is_all: false,
                }),
            )
            .await;
            assert!(result.is_ok());
            Ok(())
        }

        #[tokio::test]
        async fn test_remove_all_task() -> Result<(), Box<dyn Error>> {
            let (tx, _rx) = mpsc::unbounded_channel::<ChannelMessage>();
            let state = Arc::new(ServerState::new(1, None, vec![], tx));
            {
                let mut tasks = state.tasks.lock().await;
                tasks.insert(
                    0,
                    Task {
                        status: TaskStatus::Pending,
                        command: "echo hi".into(),
                        ..Default::default()
                    },
                );
                tasks.insert(
                    1,
                    Task {
                        status: TaskStatus::Completed,
                        command: "echo hi".into(),
                        ..Default::default()
                    },
                );
            }
            let state_clone = Arc::clone(&state);
            let result = remove_task(
                State(state_clone),
                Query(RemoveTaskRequest {
                    task_id: 0,
                    is_all: true,
                }),
            )
            .await;
            assert!(result.is_ok());
            let tasks = state.tasks.lock().await;
            assert!(tasks.get(&0).is_some());
            assert!(tasks.get(&1).is_none());
            Ok(())
        }
    }

    mod info_tests {
        use super::super::*;
        use crate::server::state::{ChannelMessage, TaskStatus};
        use std::error::Error;
        use std::path::PathBuf;
        use tokio::sync::mpsc;

        #[tokio::test]
        async fn test_list_tasks() -> Result<(), Box<dyn Error>> {
            let (tx, _rx) = mpsc::unbounded_channel::<ChannelMessage>();
            let state = Arc::new(ServerState::new(1, None, vec![], tx));
            let task = Task {
                status: TaskStatus::Running,
                command: "echo hi".into(),
                log_path: Some(PathBuf::from("/tmp/a")),
                ..Default::default()
            };
            {
                let mut tasks = state.tasks.lock().await;
                tasks.insert(0, task.clone());
            }
            let Json(result) =
                get_task_info(State(state), Query(TaskIdRequest { task_id: 0 })).await?;
            assert_eq!(result.task, task);
            // 该任务没有通过调度器分配 GPU，占用列表应为空
            assert!(result.gpu_ids.is_empty());
            Ok(())
        }
    }

    mod kill_tests {
        use super::super::*;
        use crate::server::state::{ChannelMessage, Task, TaskStatus};
        use std::error::Error;
        use tokio::process;
        use tokio::sync::mpsc;

        #[tokio::test]
        async fn test_list_tasks() -> Result<(), Box<dyn Error>> {
            let (tx, _rx) = mpsc::unbounded_channel::<ChannelMessage>();
            let state = Arc::new(ServerState::new(1, None, vec![], tx));
            let mut command_builder = process::Command::new("sh");
            #[cfg(unix)]
            std::os::unix::process::CommandExt::process_group(command_builder.as_std_mut(), 0);
            let mut child = command_builder.arg("-c").arg("sleep 10").spawn()?;
            let task = Task {
                status: TaskStatus::Running,
                command: "sleep 10".into(),
                pid: child.id(),
                ..Default::default()
            };
            {
                let mut tasks = state.tasks.lock().await;
                tasks.insert(0, task.clone());
            }
            kill_task(State(state), Query(TaskIdRequest { task_id: 0 })).await?;
            let status = child.wait().await?;
            assert_eq!(status.success(), false);
            assert!(status.code().is_none());
            Ok(())
        }
    }

    mod list_tests {
        use super::super::*;
        use crate::server::state::{ChannelMessage, Task, TaskStatus};
        use std::error::Error;
        use std::{collections::BTreeMap, path::PathBuf};
        use tokio::sync::mpsc;

        #[tokio::test]
        async fn test_list_tasks() -> Result<(), Box<dyn Error>> {
            let (tx, _rx) = mpsc::unbounded_channel::<ChannelMessage>();
            let state = Arc::new(ServerState::new(1, None, vec![], tx));
            let mut tasks = BTreeMap::new();
            tasks.insert(
                0,
                Task {
                    status: TaskStatus::Running,
                    command: "echo hi".into(),
                    log_path: Some(PathBuf::from("/tmp/a")),
                    ..Default::default()
                },
            );
            tasks.insert(
                1,
                Task {
                    label: Some("higher".to_string()),
                    status: TaskStatus::Pending,
                    command: "sleep 10".into(),
                    ..Default::default()
                },
            );
            *state.tasks.lock().await = tasks.clone();
            let Json(result) = list_tasks(State(state)).await;
            assert_eq!(result.num_slots, 1);
            assert_eq!(result.used_slots, 0);
            assert_eq!(result.tasks, tasks);
            Ok(())
        }
    }

    mod configure_tests {
        use super::super::*;
        use crate::server::state::{ChannelMessage, TaskAction};
        use std::error::Error;
        use tokio::sync::mpsc;

        #[tokio::test]
        async fn test_configure() -> Result<(), Box<dyn Error>> {
            let (tx, mut rx) = mpsc::unbounded_channel::<ChannelMessage>();
            let state = Arc::new(ServerState::new(1, None, vec![], tx));
            let request = ConfigureRequest {
                num_slots: Some(2),
                gpu_ids: None,
                gpu_threshold: None,
            };
            configure(State(Arc::clone(&state)), Json(request)).await?;
            assert_eq!(*state.num_slots.lock().await, 2);
            let message = rx.recv().await.expect("channel should carry a Run trigger");
            assert_eq!(
                message,
                ChannelMessage {
                    task_id: None,
                    task_action: TaskAction::Run,
                }
            );
            Ok(())
        }
    }
}

#[cfg(test)]
mod configuration_tests {
    use super::*;
    use crate::server::state::GpuInfo;
    use tokio::sync::mpsc;

    #[tokio::test]
    async fn configuration_round_trip() -> Result<(), ServerError> {
        let (tx, mut rx) = mpsc::unbounded_channel();
        // 使用不连续索引，确保重置只包含实际发现的显卡。
        let infos = [0, 2]
            .into_iter()
            .map(|index| GpuInfo {
                index,
                total_memory_bytes: 1024,
            })
            .collect();
        let state = Arc::new(ServerState::new(5, None, infos, tx));
        configure(
            State(state.clone()),
            Json(ConfigureRequest {
                num_slots: Some(3),
                gpu_ids: Some(vec![2]),
                gpu_threshold: Some(0.9),
            }),
        )
        .await?;
        let Json(config) = get_configuration(State(state.clone())).await;
        assert_eq!(config.num_slots, 3);
        assert_eq!(config.gpu_ids, vec![2]);
        assert_eq!(config.gpu_threshold, 0.9);
        assert!(rx.try_recv().is_ok());
        // 查询不会触发调度。
        assert!(rx.try_recv().is_err());

        configure(
            State(state.clone()),
            Json(ConfigureRequest {
                num_slots: Some(4),
                gpu_ids: None,
                gpu_threshold: None,
            }),
        )
        .await?;
        assert_eq!(*state.gpu_ids.lock().await, vec![2]);
        configure(
            State(state.clone()),
            Json(ConfigureRequest {
                num_slots: None,
                gpu_ids: Some(vec![]),
                gpu_threshold: None,
            }),
        )
        .await?;
        let Json(config) = get_configuration(State(state.clone())).await;
        assert_eq!(config.gpu_ids, vec![0, 2]);
        assert_eq!(config.num_slots, 4);
        assert_eq!(config.gpu_threshold, 0.9);
        assert!(
            configure(
                State(state),
                Json(ConfigureRequest {
                    num_slots: None,
                    gpu_ids: Some(vec![1]),
                    gpu_threshold: None,
                })
            )
            .await
            .is_err()
        );
        Ok(())
    }

    #[tokio::test]
    async fn reset_without_gpus() -> Result<(), ServerError> {
        let (tx, _rx) = mpsc::unbounded_channel();
        let state = Arc::new(ServerState::new(1, None, vec![], tx));
        configure(
            State(state.clone()),
            Json(ConfigureRequest {
                num_slots: None,
                gpu_ids: Some(vec![]),
                gpu_threshold: None,
            }),
        )
        .await?;
        let Json(config) = get_configuration(State(state)).await;
        assert!(config.gpu_ids.is_empty());
        Ok(())
    }
}

#[cfg(test)]
mod edit_tests {
    use super::*;
    use crate::server::{scheme::EditRequest, state::GpuInfo};

    #[tokio::test]
    async fn batch_edit_is_atomic_and_wakes_scheduler() {
        let (tx, mut rx) = tokio::sync::mpsc::unbounded_channel();
        let state = Arc::new(ServerState::new(
            1,
            None,
            vec![GpuInfo {
                index: 0,
                total_memory_bytes: 8 << 30,
            }],
            tx,
        ));
        let mut tasks = state.tasks.lock().await;
        tasks.insert(1, Task::default());
        tasks.insert(
            2,
            Task {
                status: TaskStatus::Running,
                ..Default::default()
            },
        );
        drop(tasks);
        let edit = || {
            edit_tasks(
                State(state.clone()),
                Json(EditRequest {
                    ids: vec![1, 2],
                    gpu: Some(1),
                    memory_gib: Some(2.5),
                    label: Some("new".into()),
                }),
            )
        };
        assert!(edit().await.is_err());
        assert!(state.tasks.lock().await[&1].label.is_none());
        assert!(rx.try_recv().is_err());
        state.tasks.lock().await.get_mut(&2).unwrap().status = TaskStatus::Pending;
        edit().await.unwrap();
        assert_eq!(rx.try_recv().unwrap().task_action, TaskAction::Run);
        for task in state.tasks.lock().await.values() {
            assert_eq!(task.label.as_deref(), Some("new"));
            assert_eq!(
                task.gpu_requirement.as_ref().unwrap().min_free_mem_bytes,
                Some(5 << 29)
            );
        }
    }
}
