export LFSS_DATA_DIR="d_crawler/worker/"

for file in main.py image_fetcher.py protocol.py service_client.py requirements.txt config.py config.json; do
    lfss upload worker_node/$file ${LFSS_DATA_DIR} --conflict "overwrite"
done

lfss upload data/frp/frps.toml ${LFSS_DATA_DIR}frp/frps.toml --conflict "overwrite"
lfss upload data/frp/frps ${LFSS_DATA_DIR}frp/frps --conflict "overwrite"
lfss upload worker_setup.sh ${LFSS_DATA_DIR} --conflict "overwrite"
lfss upload worker_download.sh ${LFSS_DATA_DIR} --conflict "overwrite" --permission "public"