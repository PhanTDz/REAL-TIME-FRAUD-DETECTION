#!/bin/bash
set -e

ROLE="$1"

echo "SPARK ROLE: $ROLE"

if [ "$ROLE" = "master" ]; then
  exec /opt/spark/sbin/start-master.sh -p 7077

elif [ "$ROLE" = "worker" ]; then
  exec /opt/spark/sbin/start-worker.sh spark://spark-master:7077

elif [ "$ROLE" = "history" ]; then
  exec /opt/spark/sbin/start-history-server.sh

else
  exec bash
fi
