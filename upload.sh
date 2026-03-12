set -e
cd agent_node && cargo build --release && cd ..
cd connect && poetry build && cd ..

export LFSS_DATA_DIR="d_crawler/"

AGENT_DIR=${LFSS_DATA_DIR}agent/
JUDGE_DIR=${LFSS_DATA_DIR}judge/

echo "---"
echo "Uploading files..."

lfss upload agent_node/target/release/agent_node ${AGENT_DIR} --conflict "overwrite"

lfss upload data/frp/frps.toml ${AGENT_DIR}frp/frps.toml --conflict "overwrite"
lfss upload data/frp/frps ${AGENT_DIR}frp/frps --conflict "overwrite"
lfss upload network/network_setup.sh ${AGENT_DIR}network_setup.sh --conflict "overwrite"

lfss upload judge_node/main.py ${JUDGE_DIR} --conflict "overwrite"
lfss upload data/frpc/frpc ${JUDGE_DIR}frp/ --conflict "overwrite"
lfss upload data/frpc/frpc.template.toml ${JUDGE_DIR}frp/ --conflict "overwrite"
lfss upload connect/dist/frpcc-0.1.0-py3-none-any.whl ${JUDGE_DIR}frp/ --conflict "overwrite"

echo "Upload completed successfully!"