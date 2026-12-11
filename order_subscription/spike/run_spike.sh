#!/usr/bin/env bash
# Critical-path spike: PG16 streaming replica + logical slot on the standby,
# pgoutput decoding of an insert committed on the primary.
set -u
export LD_LIBRARY_PATH=/home/node/os-runtime/pg16/usr/lib/x86_64-linux-gnu
PGBIN=/home/node/os-runtime/pg16/usr/lib/postgresql/16/bin
SP=/home/node/os-spike
P1=15501; P2=15502
rm -rf "$SP"; mkdir -p "$SP/socks" "$SP/logs"

trust_hba() {
  cat > "$1" <<'EOF'
local   all             all                                     trust
local   replication     all                                     trust
host    all             all             127.0.0.1/32            trust
host    replication     all             127.0.0.1/32            trust
EOF
}

echo '== initdb primary'
"$PGBIN/initdb" -D "$SP/p1" -U node --encoding=UTF8 --data-checksums \
  --auth-local=trust --auth-host=trust >"$SP/logs/initdb-p1.log" 2>&1
cat >> "$SP/p1/postgresql.conf" <<EOF
listen_addresses = '127.0.0.1'
port = $P1
unix_socket_directories = '$SP/socks'
wal_level = logical
max_wal_senders = 20
max_replication_slots = 20
wal_keep_size = 256MB
hot_standby = on
fsync = off
full_page_writes = off
log_min_messages = warning
EOF
trust_hba "$SP/p1/pg_hba.conf"
"$PGBIN/pg_ctl" -D "$SP/p1" -l "$SP/logs/p1.log" -w start

echo '== create db/table/publication on primary'
PSQL="$PGBIN/psql -h 127.0.0.1 -p $P1 -U node -d postgres -v ON_ERROR_STOP=1"
$PSQL -c "CREATE DATABASE spikedb;"
$PSQL -d spikedb -c "CREATE TABLE orders (id bigint PRIMARY KEY, order_no text NOT NULL, amount numeric(12,2), created_at timestamptz DEFAULT now());"
$PSQL -d spikedb -c "CREATE PUBLICATION pub_spike FOR TABLE public.orders WITH (publish='insert');"

echo '== pg_basebackup replica'
"$PGBIN/pg_basebackup" -h 127.0.0.1 -p $P1 -U node -D "$SP/r1" -Fp -Xs -P -R \
  >"$SP/logs/basebackup.log" 2>&1
cat >> "$SP/r1/postgresql.conf" <<EOF
listen_addresses = '127.0.0.1'
port = $P2
unix_socket_directories = '$SP/socks'
wal_level = logical
max_wal_senders = 20
max_replication_slots = 20
wal_keep_size = 256MB
hot_standby = on
fsync = off
full_page_writes = off
log_min_messages = warning
EOF
trust_hba "$SP/r1/pg_hba.conf"
"$PGBIN/pg_ctl" -D "$SP/r1" -l "$SP/logs/r1.log" -w start
sleep 3

echo '== replica recovery state'
"$PGBIN/psql" -h 127.0.0.1 -p $P2 -U node -d spikedb -tAc \
  "SELECT 'in_recovery='||pg_is_in_recovery();"
"$PGBIN/psql" -h 127.0.0.1 -p $P2 -U node -d spikedb -tAc \
  "SELECT 'walreceiver='||status FROM pg_stat_wal_receiver;" 2>&1

echo '== KEY TEST: create logical slot ON STANDBY'
"$PGBIN/psql" -h 127.0.0.1 -p $P2 -U node -d spikedb -v ON_ERROR_STOP=1 \
  -c "SELECT slot_name, lsn FROM pg_create_logical_replication_slot('spike_r','pgoutput');" \
  2>&1 | tee "$SP/logs/slot-replica.log"
RC=${PIPESTATUS[0]}
echo "slot-on-standby rc=$RC"

echo '== also create slot on primary for comparison'
$PSQL -d spikedb -c "SELECT slot_name, lsn FROM pg_create_logical_replication_slot('spike_p','pgoutput');" 2>&1 | tee "$SP/logs/slot-primary.log"

echo '== start decoder probe against REPLICA slot (12s window)'
python3 -I /workspace/order_subscription/spike/probe.py 127.0.0.1 $P2 spikedb spike_r pub_spike 12 \
  > "$SP/logs/probe-replica.log" 2>&1 &
PROBE_PID=$!
sleep 3
echo '== insert two transactions on primary (one multi-row)'
$PSQL -d spikedb -c "INSERT INTO orders (id,order_no,amount) VALUES (1,'O-1',10.50);"
$PSQL -d spikedb -c "INSERT INTO orders (id,order_no,amount) VALUES (2,'O-2',20.00),(3,'O-3',30.25);"
$PSQL -d spikedb -c "INSERT INTO orders (id,order_no,amount) VALUES (4,'O-4',1.0);"
$PSQL -d spikedb -c "BEGIN; INSERT INTO orders (id,order_no,amount) VALUES (99,'O-ROLLBACK',9.9); ROLLBACK;"
sleep 3
wait $PROBE_PID || true
echo '== probe output:'
cat "$SP/logs/probe-replica.log"
echo '== replica slot state:'
"$PGBIN/psql" -h 127.0.0.1 -p $P2 -U node -d spikedb -tAc \
  "SELECT slot_name, active, restart_lsn, confirmed_flush_lsn FROM pg_replication_slots;"
echo '== stopping spike cluster'
"$PGBIN/pg_ctl" -D "$SP/r1" stop -m fast -w >/dev/null 2>&1 || true
"$PGBIN/pg_ctl" -D "$SP/p1" stop -m fast -w >/dev/null 2>&1 || true
echo 'SPIKE DONE'
