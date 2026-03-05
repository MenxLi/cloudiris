# frpcc

`frpcc` is a CLI controller to run multiple `frpc` clients from one machine using one template.

## Requirements

Run commands in the directory that contains:

- `./frpc`
- `./frpc.template.toml`

## Install

```bash
cd connect
poetry install
```

This installs command `frpcc`.

## Commands

```bash
frpcc init
frpcc init --template
frpcc init --template --force-template
frpcc settings
frpcc settings --client-id myclient01
frpcc settings --reset-client-id
frpcc add <id> <ip>
frpcc up <id>
frpcc add-all
frpcc down <id>
frpcc down-all
frpcc status [id]
frpcc log <id> [-n 200] [-f]
```

## State Files

- `frpcc.json`: desired nodes + runtime tracking
- `frpc.template.toml`: template source (can be bootstrapped by `frpcc init --template`)
- `.frpcc/generated/frpc.<id>.toml`: generated runtime config per node
- `.frpcc/logs/<id>.log`: frpc logs

## Template Syntax (`frpc.template.toml`)

Template rendering uses Jinja2 with strict variables:

- `{{ node_id }}`
- `{{ node_ip }}`
- `{{ client_id }}`
- `{{ unique("name") }}` -> `name-<client_id>-<node_id>`

`frpcc` does not mutate proxy names automatically. Name uniqueness is fully controlled by your template, for example via `{{ client_id }}`, `{{ node_id }}`, or `{{ unique("...") }}`.

Example:

```toml
serverAddr = "{{ node_ip }}"
serverPort = 7000

[[proxies]]
name = "ssh-{{ client_id }}"
type = "tcp"
localIP = "127.0.0.1"
localPort = 22
remotePort = 20022
```

When started with `id=hk1` and `client_id=pc001`, proxy `name` stays `ssh-pc001` unless you include `{{ node_id }}` or `{{ unique(...) }}` in template.
