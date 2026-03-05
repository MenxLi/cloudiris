# just run with: ssh root@agent_node_ip < agent_check.sh

echo "---------------- FRP status -----------------"
# check if frps is running
if pgrep frps > /dev/null; then
    echo "frps is running"
else
    echo "frps is NOT running!"
    exit 1
fi

echo "---------------- Service config -----------------"
cat /etc/systemd/system/agent_node.service

echo "---------------- Service status -----------------"

service status agent_node

echo "---------------- Service logs -----------------"

journalctl -u agent_node.service -f