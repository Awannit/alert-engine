#!/bin/sh
# Runs the engine forever: if it exits or is killed (even with kill -9), it
# is started again after one second. Secrets are read from ENV_FILE and are
# never printed.
#   ENV_FILE=/path/.env DATA_DIR=/path/data BIN=/path/alert-engine ./run-supervised.sh
set -u
: "${ENV_FILE:?}" "${DATA_DIR:?}" "${BIN:?}"
mkdir -p "$DATA_DIR"
while true; do
  (
    set -a
    . "$ENV_FILE"
    set +a
    export DB_PATH="$DATA_DIR/alerts.db"
    exec "$BIN" serve
  ) >>"$DATA_DIR/engine.log" 2>&1
  echo "$(date -u +%FT%TZ) engine exited ($?), restarting in 1s" >>"$DATA_DIR/engine.log"
  sleep 1
done
