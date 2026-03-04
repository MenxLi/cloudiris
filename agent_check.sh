# just run with: ssh root@agent_node_ip < agent_check.sh

cat /etc/systemd/system/agent_node.service

echo "---------------- Service status -----------------"

service status agent_node

echo "---------------- Service logs -----------------"

journalctl -u agent_node.service -f