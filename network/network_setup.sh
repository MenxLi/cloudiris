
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