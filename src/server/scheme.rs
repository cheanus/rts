use super::state::Task;

#[derive(serde::Serialize, serde::Deserialize)]
#[serde(deny_unknown_fields)]
pub struct EditRequest {
    pub ids: Vec<u32>,
    pub gpu: Option<u32>,
    pub memory_gib: Option<f64>,
    pub label: Option<String>,
}
use std::{
    collections::{BTreeMap, HashMap},
    path::PathBuf,
};

#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct PushTaskRequest {
    pub label: Option<String>,
    pub command: String,
    pub log_path: Option<PathBuf>,
    pub current_dir: PathBuf,
    pub envs: HashMap<String, String>,
    pub not_safely_depends: bool,
    pub dependencies: Vec<u32>,
    pub gpu_requirement: Option<crate::server::state::GpuRequirement>,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct ConfigureRequest {
    pub num_slots: Option<u32>,
    pub gpu_ids: Option<Vec<u32>>,
    pub gpu_threshold: Option<f64>,
}

/// 当前可修改的服务器配置。
#[derive(Debug, serde::Serialize, serde::Deserialize)]
pub struct ConfigureResponse {
    pub num_slots: u32,
    pub gpu_ids: Vec<u32>,
    pub gpu_threshold: f64,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct ListTaskResponse {
    pub num_slots: u32,
    pub used_slots: u32,
    pub tasks: BTreeMap<u32, Task>,
    pub gpu_ids: Vec<u32>,
    pub gpu_allocations: HashMap<u32, Vec<(u32, u64)>>,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct TaskIdRequest {
    pub task_id: u32,
}

/// /tasks/info 的响应：任务详情，外加该任务当前占用的 GPU 列表。
///
/// 单独包一层，是为了让 CLI 不必再去解析 /tasks/list 里的分配表。
#[derive(Clone, serde::Serialize, serde::Deserialize)]
pub struct TaskInfoResponse {
    #[serde(default)]
    pub waiting: Option<String>,
    pub default_threshold: Option<f64>,
    pub task: Task,
    pub gpu_ids: Vec<u32>,
}

#[derive(serde::Serialize, serde::Deserialize)]
pub struct RemoveTaskRequest {
    pub task_id: u32,
    pub is_all: bool,
}
