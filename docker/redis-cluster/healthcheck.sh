#!/bin/sh
# Healthy once every node, not just the first, sees the whole cluster.
first=${REDIS_CLUSTER_PORT:-6370}
for port in "$first" $((first + 1)) $((first + 2)); do
  info=$(redis-cli -p "$port" cluster info) || exit 1
  echo "$info" | grep -q '^cluster_state:ok' || exit 1
  echo "$info" | grep -q '^cluster_size:3' || exit 1
done
