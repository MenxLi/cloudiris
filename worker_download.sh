export LFSS_DATA_DIR="d_crawler/worker/"

apt update
apt install python3 python3-pip python3-venv tmux vim -y

python3 -m venv ./venv
source venv/bin/activate

pip3 install lfss
lfss down ${LFSS_DATA_DIR} ./worker/ -j 4 --conflict "overwrite"