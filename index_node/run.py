import signal
import subprocess
from pathlib import Path

def start_index(
    parquet_path: str, 
    result_path: str, 
    host: str = "localhost",
    port: int = 8000,
    start_from: float = 0.0
    ):
    finished_flag = Path(result_path).parent / (Path(result_path).stem + "_finished.flag")
    if finished_flag.exists():
        print(f"Finished flag {finished_flag} already exists, skipping starting index node.")
        return

    cmd = [
        "python3", "-m", "index_node.main",
        "--host", host,
        "--port", str(port),
        "--data-path", parquet_path,
        "--result-path", result_path,
        "--start-from", str(start_from),
    ]
    print(f"Starting index node with command: {' '.join(cmd)}")

    # blocking call, will run until the index node is stopped
    try:
        subprocess.run(cmd, check=True)
        # skip sigterm
    except subprocess.CalledProcessError as e:
        if e.returncode == -signal.SIGTERM:
            print(f"Index node for {parquet_path} terminated gracefully.")
        else:
            print(f"Index node for {parquet_path} exited with error: {e}")

if __name__ == "__main__":
    parquet_dir = Path("/workspace/limengxun-remote/laion-2b-multi/")
    result_dir = Path("./data/results/")
    result_dir.mkdir(exist_ok=True)

    print(f"Starting index nodes for parquet files in {parquet_dir}, results will be saved to {result_dir}...")
    for parquet_file in parquet_dir.glob("*.snappy.parquet"):
        result_file = result_dir / (parquet_file.stem + "_results.db")
        start_index(str(parquet_file), str(result_file))