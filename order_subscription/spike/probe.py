#!/usr/bin/env python3
"""Spike: decode pgoutput from a logical slot created ON A PG16 STANDBY."""
import sys, os, time, threading, struct
sys.path.insert(0, '/home/node/os-pylibs')
sys.path.insert(0, '/workspace/order_subscription')
import psycopg2
from psycopg2.extras import ReplicationCursor, LogicalReplicationConnection
from osub.pgwire import PgOutputDecoder

host = sys.argv[1]; port = int(sys.argv[2]); db = sys.argv[3]
slot = sys.argv[4]; pub = sys.argv[5]; duration = float(sys.argv[6])

dsn = (f"host={host} port={port} dbname={db} user=node sslmode=disable "
       f"replication=database application_name=spike-probe connect_timeout=5")
conn = LogicalReplicationConnection(dsn)
cur = conn.cursor(cursor_factory=ReplicationCursor)
cur.start_replication(slot_name=slot, options={'proto_version': '2',
                                              'publication_names': pub})
dec = PgOutputDecoder('public', 'orders')
deadline = time.time() + duration

def closer():
    time.sleep(duration)
    try: conn.close()
    except Exception: pass
threading.Thread(target=closer, daemon=True).start()

nmsg = 0
try:
    while time.time() < deadline:
        msg = cur.read_message()
        if msg is None:
            continue
        nmsg += 1
        p = msg.payload
        head = p[:1].decode('latin1') if p else '?'
        print(f"MSG #{nmsg} kind={head!r} len={len(p)} first16={p[:16].hex()}", flush=True)
        tx = dec.feed(p)
        if tx is not None:
            print(f"DECODED commit_lsn={tx.commit_lsn_text} xid={tx.xid} "
                  f"rows={tx.rows}", flush=True)
            try:
                cur.send_feedback(write_lsn=tx.commit_lsn, flush_lsn=tx.commit_lsn,
                                  apply_lsn=tx.commit_lsn)
            except Exception as e:
                print("feedback error:", e, flush=True)
except Exception as e:
    print(f"READ LOOP ENDED: {type(e).__name__}: {e}", flush=True)
print(f"PROBE DONE messages={nmsg}", flush=True)
