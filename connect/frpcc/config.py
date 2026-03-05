from __future__ import annotations

from dataclasses import dataclass, field
from datetime import datetime, timezone
import hashlib
import json
from pathlib import Path
import socket
from typing import Any

STATE_FILE = Path("frpcc.json")
RUNTIME_DIR = Path(".frpcc")
GENERATED_DIR = RUNTIME_DIR / "generated"
LOG_DIR = RUNTIME_DIR / "logs"


@dataclass(slots=True)
class NodeConfig:
    id: str
    ip: str


@dataclass(slots=True)
class RuntimeInfo:
    pid: int
    config_path: str
    log_path: str
    started_at: str


@dataclass(slots=True)
class FrpccState:
    version: int = 1
    nodes: dict[str, NodeConfig] = field(default_factory=dict)
    runtime: dict[str, RuntimeInfo] = field(default_factory=dict)
    settings: dict[str, str] = field(default_factory=dict)


def default_client_id() -> str:
    machine_id_path = Path("/etc/machine-id")
    if machine_id_path.exists():
        value = machine_id_path.read_text(encoding="utf-8", errors="ignore").strip()
        if value:
            return value[:12]

    host = socket.gethostname().strip() or "unknown-host"
    digest = hashlib.sha1(host.encode("utf-8")).hexdigest()[:8]
    return f"{host}-{digest}"[:32]


def now_iso() -> str:
    return datetime.now(tz=timezone.utc).isoformat()


def ensure_runtime_layout() -> None:
    GENERATED_DIR.mkdir(parents=True, exist_ok=True)
    LOG_DIR.mkdir(parents=True, exist_ok=True)


def _as_state(raw: dict[str, Any]) -> FrpccState:
    nodes = {
        node_id: NodeConfig(id=node_id, ip=node_data["ip"])
        for node_id, node_data in raw.get("nodes", {}).items()
    }
    runtime = {
        node_id: RuntimeInfo(
            pid=int(info["pid"]),
            config_path=info["config_path"],
            log_path=info["log_path"],
            started_at=info["started_at"],
        )
        for node_id, info in raw.get("runtime", {}).items()
    }
    settings_raw = raw.get("settings", {})
    settings: dict[str, str] = {}
    if isinstance(settings_raw, dict):
        for key, value in settings_raw.items():
            if isinstance(value, str):
                settings[key] = value

    if not settings.get("client_id"):
        settings["client_id"] = default_client_id()

    return FrpccState(version=int(raw.get("version", 1)), nodes=nodes, runtime=runtime, settings=settings)


def _to_dict(state: FrpccState) -> dict[str, Any]:
    return {
        "version": state.version,
        "nodes": {
            node_id: {"ip": node.ip}
            for node_id, node in sorted(state.nodes.items(), key=lambda item: item[0])
        },
        "runtime": {
            node_id: {
                "pid": rt.pid,
                "config_path": rt.config_path,
                "log_path": rt.log_path,
                "started_at": rt.started_at,
            }
            for node_id, rt in sorted(state.runtime.items(), key=lambda item: item[0])
        },
        "settings": state.settings,
    }


def load_state(path: Path = STATE_FILE) -> FrpccState:
    if not path.exists():
        raise FileNotFoundError(f"State file not found: {path}")
    raw = json.loads(path.read_text(encoding="utf-8"))
    return _as_state(raw)


def save_state(state: FrpccState, path: Path = STATE_FILE) -> None:
    path.write_text(json.dumps(_to_dict(state), indent=2, ensure_ascii=True) + "\n", encoding="utf-8")


def init_state(path: Path = STATE_FILE, *, force: bool = False) -> None:
    if path.exists() and not force:
        raise FileExistsError(f"State file already exists: {path}")
    save_state(FrpccState(settings={"client_id": default_client_id()}), path)
