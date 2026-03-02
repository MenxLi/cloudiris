from dataclasses import dataclass
import os, json

@dataclass
class GlobalConfig:
    n_index_workers: int = 1
    index_service_url: str = "http://localhost:8000"
    index_batch_size: int = 64

    n_fetch_workers: int = 32

    n_judge_workers: int = 1
    judge_service_url: str = "http://localhost:8001"
    judge_batch_size: int = 16
    judge_wait_timeout: float = 5.0

    n_result_upload_workers: int = 1
    result_upload_batch_size: int = 32
    result_upload_wait_timeout: float = 5.0

    n_lfss_upload_workers: int = 2
    lfss_upload_dir: str = "d_crawler/images/"

    image_record_queue_size: int = 1024
    result_pending_queue_size: int = 1024
    judge_pending_queue_size: int = 512
    lfss_upload_queue_size: int = 512

    index_high_watermark: float = 0.8
    index_idle_sleep: float = 0.05

def load_config() -> GlobalConfig:
    __this_dir = os.path.dirname(os.path.abspath(__file__))
    config_file = os.path.join(__this_dir, "config.json")
    if os.path.exists(config_file):
        with open(config_file, "r") as f:
            file_config = json.load(f)
            config = GlobalConfig(**file_config)
            print(f"Loaded config from {config_file}: {config}")
    else:
        config = GlobalConfig()
        print(f"No config file found at {config_file}, using default config: {config}")
    return config
