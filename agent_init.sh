#!/bin/bash

# run this via ssh after the agent node is created, 
# to initialize the agent node environment and start the agent node service
# e.g. 
# ssh user@agent_node_ip 'bash -s' < agent_init.sh
# or with secret env vars
# ssh user@agent_node_ip "LFSS_ENDPOINT='https://xxx' LFSS_TOKEN

export DATA_DIR="d_crawler/agent/"

if [ -z "$LFSS_ENDPOINT" ] || [ -z "$LFSS_TOKEN" ]; then
    echo "Error: LFSS_ENDPOINT and LFSS_TOKEN must be set"
    exit 1
fi

# ================== Script Start ==================
set -e
cd /
apt update && apt install vim tmux -y

# check if have python3 and pip and venv, if not, install them
if ! command -v python3 &> /dev/null || ! command -v pip3 &> /dev/null || ! python3 -m venv &> /dev/null; then

    # first try install python, if failed, do a update then install again
    if ! apt install python3 python3-pip python3-venv -y; then
        apt update
        apt install python3 python3-pip python3-venv -y
    fi

fi

# download agent files
python3 -m venv ./venv

source venv/bin/activate
pip3 install lfss

lfss down ${DATA_DIR} ./agent/ -j 4 --conflict "overwrite"
chmod +x agent/agent_node

# setup network
(
    cd agent/
    chmod +x network_setup.sh
    ./network_setup.sh
)

# setup systemd service, run in a login shell to ensure env vars are loaded
SERVICE_FILE=/etc/systemd/system/agent_node.service
cat <<EOL > $SERVICE_FILE
[Unit]
Description=Agent Node Service
After=network.target

[Service]
Type=simple
ExecStart=/agent/agent_node
Environment=LFSS_ENDPOINT=${LFSS_ENDPOINT}
Environment=LFSS_TOKEN=${LFSS_TOKEN}
Restart=on-failure
RestartSec=5s
StandardOutput=journal
StandardError=journal
SyslogIdentifier=agent_node
Environment="RUST_LOG=info"
Environment="LOG_LEVEL=debug"

[Install]
WantedBy=multi-user.target
EOL

# reload systemd daemon and enable the service
systemctl daemon-reload
systemctl enable agent_node.service
systemctl restart agent_node.service

# some machine requires reset journalctl to see the logs
systemctl restart systemd-journald

echo "Agent node initialized and service started successfully!"