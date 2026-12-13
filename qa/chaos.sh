#!/usr/bin/env bash
# Usage: qa/chaos.sh broker|worker   (run while the simulator is producing)
set -euo pipefail
case "${1:-broker}" in
  broker)
    echo ">> killing kafka2 (a partition leader for ~1/3 of partitions)"
    docker kill kafka2
    echo ">> watching for 30 s – UI must keep moving, lag may bump then drain"
    sleep 30
    echo ">> restarting kafka2"; docker start kafka2 ;;
  worker)
    W=$(docker ps --filter "name=worker" --format '{{.Names}}' | head -1)
    echo ">> killing $W (SIGKILL, no graceful shutdown)"; docker kill "$W"
    sleep 20; echo ">> restarting"; docker start "$W" ;;
esac
echo ">> after the simulator finishes and lag hits 0, run:  make verify"
