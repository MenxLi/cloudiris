export LFSS_DATA_DIR="d_crawler/worker/"

# upload everying under worker_node/ except venv and __pycache__
for file in $(find worker_node/ -type f ! -path "worker_node/venv/*" ! -path "worker_node/__pycache__/*"); do
    lfss upload $file ${LFSS_DATA_DIR} --conflict "overwrite"
done

lfss upload data/frp/frps.toml ${LFSS_DATA_DIR}frp/frps.toml --conflict "overwrite"
lfss upload data/frp/frps ${LFSS_DATA_DIR}frp/frps --conflict "overwrite"

lfss upload worker_download.sh ${LFSS_DATA_DIR} --conflict "overwrite" --permission "public"