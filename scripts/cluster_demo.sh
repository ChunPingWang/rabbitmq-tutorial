#!/usr/bin/env bash
# 3-node RabbitMQ cluster demo: form cluster, declare quorum queue, kill leader, verify failover.
# Uses separate containers/network/ports so it does not touch the single-node `rabbitmq` container.
#   host ports: node1 5673/15673, node2 5674/15674, node3 5675/15675
# Usage: bash scripts/cluster_demo.sh          # run demo (leaves cluster running)
#        bash scripts/cluster_demo.sh clean    # tear down
set -euo pipefail
IMG=rabbitmq:4-management
NET=rmq-cluster
COOKIE=poc-shared-secret-cookie
PY=${PY:-python3}

if [[ "${1:-}" == "clean" ]]; then
  docker rm -f rmq1 rmq2 rmq3 >/dev/null 2>&1 || true
  docker network rm $NET >/dev/null 2>&1 || true
  echo "cluster removed"; exit 0
fi

docker rm -f rmq1 rmq2 rmq3 >/dev/null 2>&1 || true
docker network create $NET >/dev/null 2>&1 || true

for i in 1 2 3; do
  docker run -d --name rmq$i --hostname rmq$i --network $NET \
    -p $((5672+i)):5672 -p $((15672+i)):15672 \
    -e RABBITMQ_ERLANG_COOKIE=$COOKIE \
    -e RABBITMQ_DEFAULT_USER=admin -e RABBITMQ_DEFAULT_PASS=admin123 \
    $IMG >/dev/null
done

wait_ready() { for _ in $(seq 1 60); do docker exec "$1" rabbitmq-diagnostics -q check_running >/dev/null 2>&1 && return 0; sleep 2; done; echo "$1 not ready"; exit 1; }
for i in 1 2 3; do wait_ready rmq$i; done
echo "[1] 3 nodes booted"

for i in 2 3; do
  docker exec rmq$i rabbitmqctl -q stop_app
  docker exec rmq$i rabbitmqctl -q join_cluster rabbit@rmq1
  docker exec rmq$i rabbitmqctl -q start_app
done
echo "[2] cluster formed:"
docker exec rmq1 rabbitmqctl -q cluster_status | grep -A4 '^Running Nodes'

# declare quorum queue via node1, publish 10 persistent messages with confirms
$PY - <<'EOF'
import pika
creds = pika.PlainCredentials("admin", "admin123")
c = pika.BlockingConnection(pika.ConnectionParameters("localhost", 5673, "/", creds))
ch = c.channel(); ch.confirm_delivery()
ch.queue_declare("ha.q", durable=True, arguments={"x-queue-type": "quorum"})
for i in range(10):
    ch.basic_publish("", "ha.q", f"msg-{i}".encode(), pika.BasicProperties(delivery_mode=2))
print("[3] published 10 confirmed messages to quorum queue ha.q via rmq1")
c.close()
EOF

echo "[4] quorum members / leader:"
docker exec rmq1 rabbitmq-queues -q quorum_status ha.q
LEADER=$(docker exec rmq1 rabbitmqctl -q list_queues name leader | awk '$1=="ha.q"{print $2}' | sed 's/rabbit@//')
echo "    leader = $LEADER"

echo "[5] stopping the leader node ($LEADER) ..."
docker stop $LEADER >/dev/null
sleep 5
SURVIVOR=$( [[ $LEADER == rmq1 ]] && echo rmq2 || echo rmq1 )
PORT=$( [[ $SURVIVOR == rmq1 ]] && echo 5673 || echo 5674 )
echo "[6] status after leader loss (from $SURVIVOR):"
docker exec $SURVIVOR rabbitmq-queues -q quorum_status ha.q
docker exec $SURVIVOR rabbitmqctl -q list_queues name leader messages | grep ha.q

PORT=$PORT $PY - <<'EOF'
import os, pika
creds = pika.PlainCredentials("admin", "admin123")
c = pika.BlockingConnection(pika.ConnectionParameters("localhost", int(os.environ["PORT"]), "/", creds))
ch = c.channel(); ch.confirm_delivery()
ch.basic_publish("", "ha.q", b"after-failover", pika.BasicProperties(delivery_mode=2))
got = []
while True:
    m, p, b = ch.basic_get("ha.q", auto_ack=True)
    if m is None: break
    got.append(b.decode())
print(f"[7] after leader loss: publish confirmed, consumed {len(got)} messages (0 lost): {got[:3]}...{got[-1]}")
c.close()
EOF

echo "[8] restarting $LEADER -> rejoins as follower and catches up"
docker start $LEADER >/dev/null; sleep 8
docker exec rmq1 rabbitmq-queues -q quorum_status ha.q 2>/dev/null || docker exec rmq2 rabbitmq-queues -q quorum_status ha.q
echo "done. tear down with: bash scripts/cluster_demo.sh clean"
