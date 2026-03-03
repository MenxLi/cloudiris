
source ../venv/bin/activate

pip install -r requirements.txt

# check current ip address
echo "Successfully set up worker node!"
echo "Current IP address:"
ip a | grep eth0 | grep inet | awk '{print $2}' | cut -d/ -f1

# add frps to systemd for ubuntu 22.04
echo "Setting up frps as a systemd service..."
cp frp/frps /usr/local/bin/frps
cp frp/frps.toml /etc/frps.toml
chmod +x /usr/local/bin/frps
chmod 644 /etc/frps.toml

cat <<EOF > /etc/systemd/system/frps.service
[Unit]
Description=FRP Server Service
After=network.target
[Service]
Type=simple
ExecStart=/usr/local/bin/frps -c /etc/frps.toml
Restart=on-failure
[Install]
WantedBy=multi-user.target
EOF
systemctl daemon-reload
systemctl enable frps
systemctl start frps
echo "FRP server started successfully!"

ufw allow 7000/udp  # FRP
ufw deny 8000/tcp
ufw deny 8001/tcp
ufw reload
echo "Firewall rules updated: allowed UDP port 7000 for FRP, denied TCP ports 8000 and 8001 for security."