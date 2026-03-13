from __future__ import annotations

from datetime import datetime, timezone
import ipaddress
from pathlib import Path
import re
from typing import Optional

import typer
from rich.console import Console
from rich.markup import escape
from rich.table import Table

from .config import (
    FrpccState,
    LOG_DIR,
    NodeConfig,
    RuntimeInfo,
    default_client_id,
    ensure_runtime_layout,
    init_state,
    load_state,
    now_iso,
    save_state,
)
from .process import is_running, pid_matches, start_frpc, stop_process, stream_log, tail_lines
from .template import generated_config_path, render_template

app = typer.Typer(help="frpcc - FRP client controller")
console = Console()

__working_dir = Path.cwd()
FRPC_BIN = __working_dir / "frpc"
FRPC_TEMPLATE = __working_dir / "frpc.template.toml"
DEFAULT_TEMPLATE = """# Default frpcc template.

# Variables available:
# - {{ node_ip }}
# - {{ node_id }}
# - {{ client_id }}
# - {{ unique(\"name\") }}

serverAddr = \"{{ node_ip }}\"
serverPort = 7000
auth.method = \"token\"
auth.token = \"CHANGE_ME\"
transport.protocol = \"tcp\"

[[proxies]]
# Explicit composition using both ids.
name = \"ssh-{{ client_id }}-{{ node_id }}\"
type = \"tcp\"
localIP = \"127.0.0.1\"
localPort = 22
remotePort = 20022

[[proxies]]
# Helper form, equivalent to: http-{{ client_id }}-{{ node_id }}
name = \"{{ unique('http') }}\"
type = \"tcp\"
localIP = \"127.0.0.1\"
localPort = 8080
remotePort = 28080
"""


def _require_assets() -> None:
    missing = []
    if not FRPC_BIN.exists():
        missing.append(str(FRPC_BIN))
    elif not FRPC_BIN.is_file():
        raise typer.BadParameter(f"frpc path is not a file: {FRPC_BIN}")
    elif not FRPC_BIN.stat().st_mode & 0o111:
        raise typer.BadParameter(f"frpc is not executable: {FRPC_BIN}")
    if not FRPC_TEMPLATE.exists():
        missing.append(str(FRPC_TEMPLATE))
    elif not FRPC_TEMPLATE.is_file():
        raise typer.BadParameter(f"template path is not a file: {FRPC_TEMPLATE}")

    if missing:
        raise typer.BadParameter(f"Required files are missing: {', '.join(missing)}")


def _validate_id(node_id: str) -> str:
    allowed = set("abcdefghijklmnopqrstuvwxyzABCDEFGHIJKLMNOPQRSTUVWXYZ0123456789_-")
    if not node_id or any(ch not in allowed for ch in node_id):
        raise typer.BadParameter("id must match [a-zA-Z0-9_-]+")
    return node_id


def _ensure_client_id(state: FrpccState) -> str:
    value = state.settings.get("client_id", "")
    if value:
        return value
    value = default_client_id()
    state.settings["client_id"] = value
    return value


def _load_state_or_exit() -> FrpccState:
    try:
        return load_state()
    except FileNotFoundError as exc:
        raise typer.BadParameter("frpcc.json not found. Run: frpcc init") from exc


def _is_node_running(node_id: str, state: FrpccState) -> bool:
    rt = state.runtime.get(node_id)
    if not rt:
        return False

    config_path = Path(rt.config_path)
    if not is_running(rt.pid):
        return False

    return pid_matches(rt.pid, frpc_bin=FRPC_BIN, config_path=config_path)


def _start_node(node_id: str, state: FrpccState) -> bool:
    node = state.nodes[node_id]

    if _is_node_running(node_id, state):
        console.print(f"[yellow]{node_id} already running[/yellow]")
        return False

    ensure_runtime_layout()

    rendered = render_template(
        FRPC_TEMPLATE,
        node_id=node.id,
        node_ip=node.ip,
        client_id=_ensure_client_id(state),
    )
    config_path = generated_config_path(node.id)
    config_path.write_text(rendered, encoding="utf-8")

    log_path = LOG_DIR / f"{node.id}.log"
    pid = start_frpc(frpc_bin=FRPC_BIN, config_path=config_path, log_path=log_path)

    state.runtime[node_id] = RuntimeInfo(
        pid=pid,
        config_path=str(config_path),
        log_path=str(log_path),
        started_at=now_iso(),
    )
    return True


def _stop_node(node_id: str, state: FrpccState) -> bool:
    rt = state.runtime.get(node_id)
    if not rt:
        return False

    if not is_running(rt.pid):
        state.runtime.pop(node_id, None)
        return True

    stopped = stop_process(rt.pid)
    if stopped:
        state.runtime.pop(node_id, None)
    return stopped


def _utc_age(started_at: str) -> str:
    try:
        start = datetime.fromisoformat(started_at)
    except ValueError:
        return "unknown"

    if start.tzinfo is None:
        start = start.replace(tzinfo=timezone.utc)

    delta = datetime.now(tz=timezone.utc) - start
    seconds = int(max(delta.total_seconds(), 0))
    hours, rem = divmod(seconds, 3600)
    minutes, secs = divmod(rem, 60)
    return f"{hours:02d}:{minutes:02d}:{secs:02d}"


@app.command()
def init(
    force: bool = typer.Option(False, "--force", help="Overwrite existing frpcc.json"),
    init_template: bool = typer.Option(False, "--template", help="Create frpc.template.toml if missing"),
    force_template: bool = typer.Option(
        False,
        "--force-template",
        help="Overwrite frpc.template.toml (implies --template)",
    ),
) -> None:
    """Create frpcc.json."""
    try:
        init_state(force=force)
        console.print("[green]Initialized frpcc.json[/green]")
    except FileExistsError as exc:
        console.print("[yellow]frpcc.json already exists, skip (use --force to overwrite)[/yellow]")

    write_template = init_template or force_template
    if write_template:
        if FRPC_TEMPLATE.exists() and not force_template:
            console.print("[yellow]Template exists, skip (use --force-template to overwrite)[/yellow]")
        else:
            FRPC_TEMPLATE.write_text(DEFAULT_TEMPLATE, encoding="utf-8")
            console.print(f"[green]Initialized template[/green] {FRPC_TEMPLATE}")


@app.command()
def settings(
    client_id: Optional[str] = typer.Option(None, "--client-id", help="Set client unique id"),
    reset_client_id: bool = typer.Option(False, "--reset-client-id", help="Reset client id to machine default"),
) -> None:
    """Show or update frpcc settings."""
    state = _load_state_or_exit()

    changed = False
    had_client_id = bool(state.settings.get("client_id"))
    if reset_client_id:
        state.settings["client_id"] = default_client_id()
        changed = True
    elif client_id is not None:
        state.settings["client_id"] = _validate_id(client_id)
        changed = True

    if changed:
        save_state(state)

    # Persist lazily-populated default client id for older state files.
    if not changed and not had_client_id:
        ensured = _ensure_client_id(state)
        if state.settings.get("client_id") == ensured:
            save_state(state)

    table = Table(title="frpcc settings")
    table.add_column("key")
    table.add_column("value")
    table.add_row("client_id", _ensure_client_id(state))
    console.print(table)


@app.command()
def add(node_id: str = typer.Argument(..., help="Node id"), ip: str = typer.Argument(..., help="Node IP")) -> None:
    """Add or update one node in frpcc.json."""
    node_id = _validate_id(node_id)
    try:
        ipaddress.ip_address(ip)
    except ValueError as exc:
        raise typer.BadParameter(f"Invalid IP address: {ip}") from exc

    state = _load_state_or_exit()
    state.nodes[node_id] = NodeConfig(id=node_id, ip=ip)
    save_state(state)

    console.print(f"[green]Saved node[/green] id={node_id} ip={ip}")

@app.command()
def remove(node_id: str = typer.Argument(..., help="Node id")) -> None:
    """Remove one node from frpcc.json."""
    node_id = _validate_id(node_id)
    state = _load_state_or_exit()

    if node_id not in state.nodes:
        raise typer.BadParameter(f"Unknown node id: {node_id}")

    state.nodes.pop(node_id, None)
    state.runtime.pop(node_id, None)
    save_state(state)

    console.print(f"[green]Removed node[/green] id={node_id}")

@app.command("start")
def start_one(node_id: str = typer.Argument(..., help="Node id")) -> None:
    """Start frpc for one node in background."""
    _require_assets()
    node_id = _validate_id(node_id)
    state = _load_state_or_exit()

    if node_id not in state.nodes:
        raise typer.BadParameter(f"Unknown node id: {node_id}")

    changed = _start_node(node_id, state)
    if changed:
        save_state(state)
        rt = state.runtime[node_id]
        console.print(f"[green]Started[/green] id={node_id} pid={rt.pid} log={rt.log_path}")


@app.command("start-all")
def start_all() -> None:
    """Start frpc for all nodes in background."""
    _require_assets()
    state = _load_state_or_exit()

    if not state.nodes:
        console.print("[yellow]No nodes configured[/yellow]")
        return

    started = 0
    for node_id in sorted(state.nodes.keys()):
        if _start_node(node_id, state):
            started += 1

    save_state(state)
    console.print(f"[green]Started {started} node(s)[/green]")


@app.command("stop")
def stop_one(node_id: str = typer.Argument(..., help="Node id")) -> None:
    """Stop one running frpc connection."""
    node_id = _validate_id(node_id)
    state = _load_state_or_exit()

    if _stop_node(node_id, state):
        save_state(state)
        console.print(f"[green]Stopped[/green] id={node_id}")
    else:
        console.print(f"[yellow]No running process tracked for[/yellow] id={node_id}")


@app.command("stop-all")
def stop_all() -> None:
    """Stop all running frpc connections."""
    state = _load_state_or_exit()
    if not state.runtime:
        console.print("[yellow]No running nodes tracked[/yellow]")
        return

    stopped = 0
    for node_id in list(state.runtime.keys()):
        if _stop_node(node_id, state):
            stopped += 1

    save_state(state)
    console.print(f"[green]Stopped {stopped} node(s)[/green]")

@app.command("restart")
def restart_one(node_id: str = typer.Argument(..., help="Node id")) -> None:
    """Restart one node."""
    _require_assets()
    node_id = _validate_id(node_id)
    state = _load_state_or_exit()

    if node_id not in state.nodes:
        raise typer.BadParameter(f"Unknown node id: {node_id}")

    _stop_node(node_id, state)
    changed = _start_node(node_id, state)
    if changed:
        save_state(state)
        rt = state.runtime[node_id]
        console.print(f"[green]Restarted[/green] id={node_id} pid={rt.pid} log={rt.log_path}")


def _clean_log_line(line: str) -> str:
    # Remove ANSI escape codes
    ansi_escape = re.compile(r'\x1B(?:[@-Z\\-_]|\[[0-?]*[ -/]*[@-~])')
    return ansi_escape.sub('', line).strip()


@app.command()
def status(node_id: Optional[str] = typer.Argument(None, help="Optional node id")) -> None:
    """Show status for one node or all nodes."""
    state = _load_state_or_exit()

    ids = [node_id] if node_id else sorted(state.nodes.keys())
    table = Table(title="frpcc status")
    table.add_column("id")
    table.add_column("ip")
    table.add_column("state")
    table.add_column("pid")
    table.add_column("uptime")
    # table.add_column("log")
    table.add_column("last log")

    for nid in ids:
        node = state.nodes.get(nid)
        if not node:
            table.add_row(nid, "-", "unknown", "-", "-", "-", "-")
            continue

        rt = state.runtime.get(nid)
        log_path = Path(rt.log_path) if rt else (LOG_DIR / f"{nid}.log")
        lines = tail_lines(log_path, 20)
        last_log = "-"

        # calculate terminal-appropriate log length with ANSI codes removed
        def get_last_col_len() -> int:
            max_node_id = max((len(n.id) for n in state.nodes.values()), default=10)
            max_ip = max((len(n.ip) for n in state.nodes.values()), default=15)
            max_status = len("running")
            max_pid = len(str(max((rt.pid for rt in state.runtime.values()), default=0)))
            max_uptime = len("00:00:00")
            used = max_node_id + max_ip + max_status + max_pid + max_uptime + 20
            return console.width - used - 1

        term_len_aval = get_last_col_len()
        for line in reversed(lines):
            cleaned = _clean_log_line(line)
            if cleaned:
                # Truncate very long lines for display
                if len(cleaned) > term_len_aval:
                    cleaned = cleaned[:term_len_aval-3] + "..."
                last_log = escape(cleaned)
                break

        if rt and _is_node_running(nid, state):
            table.add_row(nid, node.ip, "running", str(rt.pid), _utc_age(rt.started_at), last_log)
        else:
            table.add_row(nid, node.ip, "stopped", "-", "-", last_log)

    console.print(table)


@app.command()
def log(
    node_id: str = typer.Argument(..., help="Node id"),
    lines: int = typer.Option(200, "--lines", "-n", min=1, help="How many lines to show"),
    follow: bool = typer.Option(False, "--follow", "-f", help="Stream logs"),
) -> None:
    """Show logs for one node."""
    node_id = _validate_id(node_id)
    state = _load_state_or_exit()

    log_path = LOG_DIR / f"{node_id}.log"
    if node_id in state.runtime:
        log_path = Path(state.runtime[node_id].log_path)

    if not log_path.exists():
        raise typer.BadParameter(f"Log not found: {log_path}")

    if follow:
        console.print(f"[cyan]Following[/cyan] {log_path} (Ctrl+C to stop)")
        try:
            for line in stream_log(log_path, from_end_lines=min(lines, 1000)):
                console.print(line.rstrip("\n"))
        except KeyboardInterrupt:
            console.print("\n[cyan]Stopped following[/cyan]")
        return

    output = "".join(tail_lines(log_path, lines))
    if not output:
        console.print("[yellow](log is empty)[/yellow]")
        return

    with console.pager(styles=False):
        console.print(output, end="")


def main() -> None:
    app()


if __name__ == "__main__":
    main()
