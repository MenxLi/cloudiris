
# CloudIris

This is a distributed web image filter, used in our paper: 

> Learning from Unlabeled Photographs for Generalizable and Label-efficient Oral Image Analysis  
> Zhong-Shi Zhang, Zi-Li Yu, Xiao Xiao, Huan Liu, Gui-Song Xia, Cui Huang, Meng-Xun Li  
> [arXiv:2611.04709](https://arxiv.org/abs/2611.04709)

It filters the image from the [LAION-5B](https://laion.ai/blog/laion-5b/) dataset in a distributed manner, with the following components: 
- Index node: Dispatch image urls
- Judge node: The image classification service
- Agent node: The worker node that retrieves the image, sends it for filtering, and saves the results
- Log node: Collect and store logs from agent nodes, using the [Sqlog](https://github.com/MenxLi/sqlog)
- Storage node: Handles the storage of filtered images, using the [LFSS](https://github.com/MenxLi/lfss) system (In essence, it can be replaced by any object storage system, e.g. AWS S3, Alibaba Cloud OSS)

At deployment, it relies on the [FRP](https://github.com/fatedier/frp) for connecting the nodes and load balancing.

![arch](arch.png)

Ideally, the system can be scaled horizontally by adding more agent nodes and judge nodes. 
In our setup, we use ~20 low-bandwidth agent nodes and 2 judge nodes to achieve ~2000 images processed per second.

# Adapt to your usage

The current setup has some hard coded configurations, 
such as the model/parquet paths. You may need to modify these values according to your environment and requirements.

Refer to:
- `judge_node/main.py:L79-80`
- `index_node/run.py:L38-39`

You should also setup the `LFSS_ENDPOINT` and `LFSS_TOKEN` environment variables for the agent nodes, as they are required for connecting to the storage system.

# Setup and Usage

The network setup requires agent nodes serve `frps`, and all other services map their respective ports to the agent nodes for communication through the FRP tunnel.

I use `systemd` for managing the frp and agent's service: 

<details>
<summary>Setup FRP server as a systemd service</summary>

```bash
# add frps to systemd for ubuntu 22.04
echo "Setting up frps as a systemd service..."
cp frp/frps /usr/local/bin/frps
cp frp/frps.toml /etc/frps.toml
chmod +x /usr/local/bin/frps
chmod 644 /etc/frps.toml

cat <<EOF > /etc/systemd/system/frps.service
[Unit]
Description=FRP Server Service
After=network.target syslog.target
Wants=network.target
[Service]
Type=simple
ExecStart=/usr/local/bin/frps -c /etc/frps.toml
Restart=always
[Install]
WantedBy=multi-user.target
EOF
systemctl daemon-reload
systemctl enable frps
systemctl start frps
echo "FRP server started successfully!"

# check if have ufw, if not, install it
if ! command -v ufw &> /dev/null; then
    apt install ufw -y
fi

ufw allow 7000/udp  # FRP
ufw deny 8000/tcp
ufw deny 8001/tcp
ufw deny 8002/tcp
ufw reload
echo "Firewall rules updated: allowed UDP port 7000 for FRP, denied TCP ports 8000, 8001, 8002."
```
</details>

<details>
<summary>Setup worker agent as a systemd service</summary>

```bash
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
```
</details>

---

Overall, the setup may be a bit hard to reproduce as frp and lfss setups are external to this repo and overall system needs automation for scaling.

But I believe nowadays the coding agents can handle the necessary adjustments.

Now this repo serves more as a code base for understanding the image handing process for the paper. 
Theoratically, by changing the image classification model, the setup could be adapted for different domains. 