#!/usr/bin/env bash
# Recreate the three MySQL nodes from scratch and wire replication (mysql1 = source).
# usage: experiments/lab_reset.sh [--semisync]
set -euo pipefail
cd "$(dirname "$0")/.."
DC="${DC:-docker compose}"
$DC rm -sf mysql1 mysql2 mysql3 >/dev/null 2>&1 || true
rm -rf data/mysql1 data/mysql2 data/mysql3 2>/dev/null || sudo rm -rf data/mysql1 data/mysql2 data/mysql3
mkdir -p data/mysql1 data/mysql2 data/mysql3
$DC up -d --wait mysql1 mysql2 mysql3 >/dev/null 2>&1
python3 tools/setup_replication.py "$@"
$DC restart proxysql >/dev/null 2>&1
sleep 3
