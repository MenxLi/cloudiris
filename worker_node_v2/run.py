from pathlib import Path
import subprocess
import time

# babysitter to restart the worker process when it crashes
if __name__ == "__main__":
    __this_dir = Path(__file__).resolve().parent
    exec_path = __this_dir / "worker_node_v2"
    crash_log_path = __this_dir / "worker_crash.log"
    while True:
        print(f"Starting worker process: {exec_path}")
        process = subprocess.Popen([str(exec_path)], cwd=__this_dir)
        process.wait()
        print(f"Worker process exited with code {process.returncode}, restarting...")
        with open(crash_log_path, "a") as f:
            f.write(f"[{time.strftime('%Y-%m-%d %H:%M:%S')}] Worker process exited with code {process.returncode}\n")
        time.sleep(5)  # Add a short delay before restarting to avoid rapid crash loops