use clap::{Parser, Subcommand};

/// Task orchestration
#[derive(Parser)]
#[command(
    version,
    about,
    long_about = "A task queue tool for deep learning written in Rust ",
    subcommand_required = false
)]
pub struct Args {
    #[command(subcommand)]
    pub command: Option<Commands>,
}

#[derive(Subcommand, Debug)]
pub enum Commands {
    /// Start the RTS server
    Server,

    /// Execute a command (trailing args)
    #[command(trailing_var_arg = true)]
    Run {
        /// Optional label for the command
        #[arg(short, long)]
        label: Option<String>,
        /// Optional log path
        #[arg(short, long)]
        path: Option<String>,
        /// Optional dependence mode
        #[command(flatten)]
        mode: Option<DependTaskMode>,
        /// The command to execute
        #[arg(required = true, allow_hyphen_values = true)]
        command: Vec<String>,
        /// 请求 N 张 GPU
        #[arg(short = 'G', value_name = "N")]
        gpu: Option<u32>,
        /// 每张 GPU 所需最低空闲显存（GB），须配合 -G 使用
        #[arg(short = 'm', value_name = "GB")]
        gpu_mem: Option<f64>,
    },

    /// 修改一个或多个 Pending 任务，全部成功或全部不改
    Edit {
        #[arg(value_delimiter = ',', value_name = "ID,...", required = true)]
        ids: Vec<u32>,
        /// GPU 数量
        #[arg(short = 'G')]
        gpu: Option<u32>,
        /// 每张 GPU 最低空闲显存 (GiB)
        #[arg(short = 'm')]
        memory_gib: Option<f64>,
        #[arg(short, long)]
        label: Option<String>,
    },

    /// List tasks
    List,

    /// Operate tasks
    Do {
        // Choose mode to get task
        #[command(flatten)]
        mode: DoTaskMode,
    },

    /// 查看当前配置，或修改 RTS 服务器配置
    Config {
        /// 设置最大并行任务数
        #[arg(short = 'S')]
        num_slots: Option<u32>,
        /// 设置 GPU 池（逗号分隔）；单独 -G 恢复全部显卡
        #[arg(short = 'G', value_delimiter = ',', value_name = "IDS", num_args = 0..=1)]
        gpu_ids: Option<Vec<u32>>,
        /// 设置 GPU 空闲显存阈值（0.0 ~ 1.0），默认 0.98
        #[arg(short = 'T', value_name = "THRESHOLD")]
        gpu_threshold: Option<f64>,
    },
}

#[derive(Debug, Parser)]
#[group(multiple = false)]
pub struct DoTaskMode {
    /// Get information of task
    #[arg(short, value_name = "ID")]
    pub info: Option<u32>,
    /// Cat log of task（省略 ID 时取最新的运行中任务）
    #[arg(short, value_name = "ID", num_args = 0..=1)]
    pub cat: Option<Option<u32>>,
    /// Tail log of task（省略 ID 时取最新的运行中任务）
    #[arg(short, value_name = "ID", num_args = 0..=1)]
    pub tail: Option<Option<u32>>,
    /// Remove a task
    #[arg(short, value_name = "ID")]
    pub remove: Option<u32>,
    /// Clear finished tasks (Completed / Failed); never touches Pending / Running
    #[arg(short = 'C')]
    pub clear: bool,
    /// Kill a task
    #[arg(short, value_name = "ID")]
    pub kill: Option<u32>,
}

#[derive(Debug, Parser)]
#[group(multiple = false)]
pub struct DependTaskMode {
    /// The job will be run after the job of given IDs ends well (exit code 0).
    #[arg(short, value_name = "ID,...", value_delimiter = ',')]
    pub wait: Option<Vec<u32>>,
    /// The job will be run after the job of given IDs ends.
    #[arg(short, value_name = "ID,...", value_delimiter = ',')]
    pub delay: Option<Vec<u32>>,
}

#[cfg(test)]
mod config_tests {
    use super::*;

    #[test]
    fn config_gpu_pool_options() {
        for (args, expected, slots) in [
            (vec!["rts", "config"], None, None),
            (vec!["rts", "config", "-G"], Some(vec![]), None),
            (vec!["rts", "config", "-G", "0,2"], Some(vec![0, 2]), None),
            (
                vec!["rts", "config", "-G", "-S", "5"],
                Some(vec![]),
                Some(5),
            ),
        ] {
            let Args {
                command:
                    Some(Commands::Config {
                        gpu_ids, num_slots, ..
                    }),
            } = Args::try_parse_from(args).unwrap()
            else {
                panic!("expected config")
            };
            assert_eq!(gpu_ids, expected);
            assert_eq!(num_slots, slots);
        }
        assert!(Args::try_parse_from(["rts", "config", "-G", "bad"]).is_err());
    }
}
