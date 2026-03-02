export LFSS_DATA_DIR="d_crawler/worker/"

apt update
apt install python3 python3-pip tmux vim -y

pip3 install lfss
lfss down ${LFSS_DATA_DIR} ./worker/ -j 4 --conflict "overwrite"