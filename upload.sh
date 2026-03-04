cd agent_node && cargo build --release; cd ..

export LFSS_DATA_DIR="d_crawler/agent/"

lfss upload agent_node/target/release/agent_node ${LFSS_DATA_DIR} --conflict "overwrite"

lfss upload data/frp/frps.toml ${LFSS_DATA_DIR}frp/frps.toml --conflict "overwrite"
lfss upload data/frp/frps ${LFSS_DATA_DIR}frp/frps --conflict "overwrite"
lfss upload network/network_setup.sh ${LFSS_DATA_DIR}network_setup.sh --conflict "overwrite"

echo "Upload completed successfully!"