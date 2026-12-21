#!/bin/sh
# Start a three-master Redis Cluster for the test suite, in one container.
#
# The slots are split between the masters, so a key sent to the wrong node
# gets MOVED and a multi-key command across slots gets CROSSSLOT, as on a
# real cluster. A single node that owns every slot hides both kinds of bug.
set -eu

# Default away from macOS Control Center's claim on 7000.
first=${REDIS_CLUSTER_PORT:-6370}
ports="$first $((first + 1)) $((first + 2))"
# Announce the host-mapped address so clients outside the container
# (tox / GitHub Actions) do not get MOVED to an unreachable Docker IP. The
# nodes share a network namespace, so they reach each other there as well.
announce_ip=${REDIS_CLUSTER_ANNOUNCE_IP:-127.0.0.1}

# The cluster bus is unauthenticated without tls-cluster, and redis-server
# refuses to start until that is acknowledged. Fine here: the bus ports are
# not published, so only this throwaway container's Docker network has them.
nodes=
pids=
for port in $ports; do
  mkdir -p "/data/$port"
  redis-server \
    --port "$port" \
    --dir "/data/$port" \
    --cluster-enabled yes \
    --cluster-node-timeout 5000 \
    --cluster-bus-port-protected-mode no \
    --cluster-announce-ip "$announce_ip" \
    --cluster-announce-port "$port" \
    --appendonly no \
    --save '' \
    "$@" &
  pids="$pids $!"
  nodes="$nodes $announce_ip:$port"
done
trap 'kill $pids 2>/dev/null; exit 0' TERM INT

# Stop the container, instead of running a partial cluster, if a node dies.
check_alive() {
  for pid in $pids; do
    kill -0 "$pid" 2>/dev/null || { echo "redis-server died" >&2; exit 1; }
  done
}

for port in $ports; do
  until redis-cli -p "$port" ping 2>/dev/null | grep -q PONG; do
    check_alive
    sleep 0.2
  done
done

# A restarted container still has its nodes.conf, and so its cluster.
if ! redis-cli -p "$first" cluster info | grep -q '^cluster_slots_assigned:16384'; then
  # shellcheck disable=SC2086
  redis-cli --cluster create $nodes --cluster-replicas 0 --cluster-yes
fi

while sleep 1; do
  check_alive
done
