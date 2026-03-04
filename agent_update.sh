#!/bin/bash
# run this script via ssh after the agent node is created,
# to update the agent node to the latest version
#
# e.g.
# ssh user@agent_node_ip 'bash -s' < agent_update.sh
#
# or with secret env vars:
# ssh user@agent_node_ip "LFSS_ENDPOINT='https://xxx' LFSS_TOKEN='xxx' bash -s" < agent_update.sh

export DATA_DIR="d_crawler/agent/"

if [ -z "$LFSS_ENDPOINT" ] || [ -z "$LFSS_TOKEN" ]; then
    echo "Error: LFSS_ENDPOINT and LFSS_TOKEN must be set"
    exit 1
fi

# ================== Script Start ==================
cd /

source venv/bin/activate

systemctl stop agent_node.service

lfss down ${DATA_DIR} ./agent/ -j 4 --conflict "overwrite"
chmod +x agent/agent_node

systemctl start agent_node.service