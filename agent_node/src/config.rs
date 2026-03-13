use serde::Deserialize;
use std::env::current_exe;
use std::{fs, path::PathBuf};

#[derive(Debug, Clone, Deserialize)]
#[serde(default)]
pub struct GlobalConfig {
    pub n_index_workers: usize,
    pub index_service_url: String,
    pub index_batch_size: usize,
    pub index_idle_sleep_secs: f64,

    pub n_fetch_workers: usize,

    pub n_judge_workers: usize,
    pub judge_service_url: String,
    pub judge_batch_size: usize,
    pub judge_wait_timeout_secs: f64,

    pub result_upload_service_url: String,
    pub n_result_upload_workers: usize,
    pub result_upload_batch_size: usize,
    pub result_upload_wait_timeout_secs: f64,

    pub n_lfss_upload_workers: usize,
    pub lfss_upload_dir: String,

    pub image_record_queue_size: usize,
    pub result_pending_queue_size: usize,
    pub judge_pending_queue_size: usize,
    pub lfss_upload_queue_size: usize,

    pub queue_print_interval_secs: u64,
    pub fetch_stats_interval: usize,
}

impl Default for GlobalConfig {
    fn default() -> Self {
        Self {
            n_index_workers: 2,
            index_service_url: "http://localhost:8000".to_string(),
            index_batch_size: 64,
            index_idle_sleep_secs: 0.1,
            n_fetch_workers: 64,
            n_judge_workers: 2,
            judge_service_url: "http://localhost:8001".to_string(),
            judge_batch_size: 32,
            judge_wait_timeout_secs: 30.0,
            result_upload_service_url: "http://localhost:8002".to_string(),
            n_result_upload_workers: 2,
            result_upload_batch_size: 32,
            result_upload_wait_timeout_secs: 30.0,
            n_lfss_upload_workers: 2,
            lfss_upload_dir: "d_crawler/images/".to_string(),
            image_record_queue_size: 128,
            result_pending_queue_size: 64,
            judge_pending_queue_size: 48,
            lfss_upload_queue_size: 16,
            queue_print_interval_secs: 5,
            fetch_stats_interval: 100,
        }
    }
}

pub fn load_config(path_override: Option<&str>) -> anyhow::Result<GlobalConfig> {
    let path = if let Some(path) = path_override {
        PathBuf::from(path)
    } else {
        PathBuf::from(current_exe()?)
            .parent()
            .unwrap()
            .join("config.json")
    };

    if !path.exists() {
        return Ok(GlobalConfig::default());
    }

    let content = fs::read_to_string(&path)?;
    let cfg: GlobalConfig = serde_json::from_str(&content)?;
    Ok(cfg)
}
