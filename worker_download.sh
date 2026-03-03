export LFSS_DATA_DIR="d_crawler/worker/"

# check if have python3 and pip and venv, if not, install them
if ! command -v python3 &> /dev/null || ! command -v pip3 &> /dev/null || ! python3 -m venv &> /dev/null; then

    # first try install python, if failed, do a update then install again
    if ! apt install python3 python3-pip python3-venv -y; then
        apt update
        apt install python3 python3-pip python3-venv -y
    fi

fi

python3 -m venv ./venv
source venv/bin/activate

pip3 install lfss
lfss down ${LFSS_DATA_DIR} ./worker/ -j 4 --conflict "overwrite"