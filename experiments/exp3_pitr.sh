#!/usr/bin/env bash
# Experiment 3: "someone ran DROP TABLE on production". Restore to the moment just before it.
#  1. physical backup with XtraBackup, taken from a replica (no load on the source)
#  2. keep writing, then DROP TABLE lab.orders on the source
#  3. restore the backup into a fresh MySQL, then replay the source's binlogs
#     from the backup's GTID set, skipping only the DROP transaction
#  4. check: every write acknowledged before the DROP is back
set -euo pipefail
cd "$(dirname "$0")/.."
DC="${DC:-docker compose}"; DOCKER="${DOCKER:-docker}"
NET=$($DOCKER inspect -f '{{range $k,$v := .NetworkSettings.Networks}}{{$k}}{{end}}' "$($DC ps -q mysql1)")
OUT=results/exp3_pitr.txt; : > $OUT
say(){ echo "$(date +%H:%M:%S.%3N) $*" | tee -a $OUT; }
ms(){ date +%s%3N; }

experiments/lab_reset.sh >/dev/null
rm -rf backup data/restore 2>/dev/null || sudo rm -rf backup data/restore; mkdir -p backup data/restore

say "writes start (60/s)"
python3 tools/writer.py --threads 2 --delay 0.03 --seconds 40 --out /tmp/pitr_writer.json > /dev/null &
WPID=$!
sleep 10

say "backup start (xtrabackup on replica mysql2)"; T=$(ms)
$DOCKER run --rm --user root --network "$NET" --volumes-from "$($DC ps -q mysql2)" -v "$PWD/backup:/backup" \
  percona/percona-xtrabackup:8.4 xtrabackup --backup --host=mysql2 --user=backup --password=backuppw \
  --target-dir=/backup/full > /tmp/xb_backup.log 2>&1
say "backup done in $(( $(ms) - T )) ms, size $(du -sh backup/full | cut -f1)"
say "backup GTID: $(cat backup/full/xtrabackup_binlog_info | tr '\t\n' '  ')"

sleep 15
DROP_AT=$(python3 -c 'import time;print(time.time())')
mysql_src(){ $DC exec -T mysql1 mysql -uroot -prootpw -N -e "$1" 2>/dev/null; }
say "ACCIDENT: DROP TABLE lab.orders on the source"
mysql_src "DROP TABLE lab.orders"
wait $WPID || true

# find the GTID of the DROP in the source binlog
# the mysql:8.4 image has no mysqlbinlog; the xtrabackup image does
XB(){ $DOCKER run --rm -i --user root --network "$NET" -v "$PWD/data/mysql1:/source-binlogs:ro" \
        --entrypoint bash percona/percona-xtrabackup:8.4 -c "$1"; }
DROP_GTID=$(XB 'mysqlbinlog /source-binlogs/mysql-bin.[0-9]*' 2>/dev/null \
  | awk '/SET @@SESSION.GTID_NEXT=/{g=$0} /^DROP TABLE/ && !d {print g; d=1}' | sed -E "s/.*GTID_NEXT= *'([^']+)'.*/\\1/" || true)
[ -n "$DROP_GTID" ] || { say "could not find the DROP in the binlog"; exit 1; }
say "DROP transaction GTID: $DROP_GTID"

say "restore start"; T=$(ms)
$DOCKER run --rm --user root -v "$PWD/backup:/backup" percona/percona-xtrabackup:8.4 \
  xtrabackup --prepare --target-dir=/backup/full > /tmp/xb_prepare.log 2>&1
say "  prepare (apply redo log) done at +$(( $(ms) - T )) ms"
$DOCKER run --rm --user root -v "$PWD/backup:/backup" -v "$PWD/data/restore:/var/lib/mysql" \
  percona/percona-xtrabackup:8.4 bash -c 'xtrabackup --copy-back --target-dir=/backup/full --datadir=/var/lib/mysql >/dev/null 2>&1 && chown -R 999:999 /var/lib/mysql'
$DOCKER rm -f pitr-restore >/dev/null 2>&1 || true
$DOCKER run -d --name pitr-restore --network "$NET" -v "$PWD/data/restore:/var/lib/mysql" mysql:8.4 --server-id=99 --gtid-mode=ON \
  --enforce-gtid-consistency=ON --log-bin=mysql-bin --skip-replica-start --mysql-native-password=ON >/dev/null
until $DOCKER exec pitr-restore mysql -uroot -prootpw -e 'SELECT 1' >/dev/null 2>&1; do sleep 0.5; done
$DOCKER exec pitr-restore mysql -uroot -prootpw -e 'SET GLOBAL super_read_only=OFF' 2>/dev/null
say "  backup restored and server up at +$(( $(ms) - T )) ms (rows: $($DOCKER exec pitr-restore mysql -uroot -prootpw -N -e 'SELECT COUNT(*) FROM lab.orders' 2>/dev/null))"
# replay: transactions already in the backup are skipped automatically by GTID; skip the DROP explicitly
XB "mysqlbinlog --exclude-gtids='$DROP_GTID' /source-binlogs/mysql-bin.[0-9]* | mysql -h pitr-restore -uroot -prootpw" 2>/dev/null
say "  binlog replay done at +$(( $(ms) - T )) ms"
say "restore total: $(( $(ms) - T )) ms"

RESTORED=$($DOCKER exec pitr-restore mysql -uroot -prootpw -N -e 'SELECT id FROM lab.orders' 2>/dev/null)
python3 - "$DROP_AT" <<PY | tee -a $OUT
import json, sys
drop_at = float(sys.argv[1])
w = json.load(open("/tmp/pitr_writer.json"))
acked_before = {i for i, t in zip(w["acked_ids"], w["acked_times"]) if t < drop_at}
restored = {int(x) for x in """$RESTORED""".split()}
missing = acked_before - restored
print(f"acknowledged before DROP: {len(acked_before)}, restored rows: {len(restored)}, missing: {len(missing)}")
PY
