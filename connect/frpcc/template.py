from __future__ import annotations

from pathlib import Path
import tomllib

from jinja2 import Environment, StrictUndefined


def render_template(template_path: Path, *, node_id: str, node_ip: str, client_id: str) -> str:
    source = template_path.read_text(encoding="utf-8")
    env = Environment(undefined=StrictUndefined, trim_blocks=True, lstrip_blocks=True)
    template = env.from_string(source)

    rendered = template.render(
        node_id=node_id,
        node_ip=node_ip,
        client_id=client_id,
        unique=lambda value: f"{value}-{client_id}-{node_id}",
    )

    # Validate generated content is TOML before returning.
    tomllib.loads(rendered)
    return rendered


def generated_config_path(node_id: str) -> Path:
    return Path(".frpcc") / "generated" / f"frpc.{node_id}.toml"
