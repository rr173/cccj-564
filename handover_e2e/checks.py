"""Record-ledger reconciliation and PostgreSQL replication helpers for the E2E."""
import json
import time

import psycopg2

TABLE = 'ho_logical_records'


def connect(dsn, timeout=5):
    return psycopg2.connect(dsn, connect_timeout=timeout)


def read_ledger(ledger_path, cluster_id=None):
    records = []
    with open(ledger_path, 'r', encoding='utf-8') as f:
        for line in f:
            line = line.strip()
            if line:
                rec = json.loads(line)
                if cluster_id is None or rec.get('cluster_id') == cluster_id:
                    records.append(rec)
    return records


def reconcile_ledger(ledger_path, target_dsn, cluster_id, wait_seconds=60.0,
                     poll_interval=1.0, logger=print, strict_extras=False):
    """Verify every confirmed ledger record is present and unchanged on the target.

    The ledger is appended immediately after a successful primary commit, so for
    a live writer the target can momentarily contain a record whose ledger line
    has not been read yet.  The ledger is therefore re-read on every poll and
    such extra target rows are treated as pending, not errors.  Payload/identity
    mismatches are always hard failures.  With ``strict_extras=True`` (used after
    the writer has been stopped and drained) any target row outside the final
    ledger is also a hard failure.

    :returns: a statistics dictionary.
    :raises AssertionError: on permanent loss, mismatch or (strict) extra rows.
    """
    deadline = time.monotonic() + wait_seconds
    last_stats = None
    while True:
        try:
            ledger = read_ledger(ledger_path, cluster_id)
            expected = {int(r['seq']): r for r in ledger}
            conn = connect(target_dsn)
            try:
                cur = conn.cursor()
                cur.execute(
                    'SELECT seq, rid, writer_name, payload FROM {0} '
                    'WHERE cluster_id = %s ORDER BY seq'.format(TABLE),
                    (cluster_id,))
                rows = {int(seq): (rid, writer, payload)
                        for seq, rid, writer, payload in cur.fetchall()}
            finally:
                conn.close()

            problems = []
            for seq, rec in expected.items():
                actual = rows.get(seq)
                if actual is None:
                    problems.append(('missing', seq))
                    continue
                rid, writer, payload = actual
                if rid != rec['rid'] or payload != rec['payload'] \
                        or writer != rec.get('writer_name'):
                    problems.append(('mismatch', seq))
            extra = sorted(set(rows) - set(expected))
            stats = {'cluster_id': cluster_id, 'confirmed': len(expected),
                     'target_rows': len(rows), 'extra_seqs': extra,
                     'problems': problems}
            last_stats = stats

            hard_mismatch = [p for p in problems if p[0] == 'mismatch']
            if hard_mismatch:
                raise AssertionError('ledger reconciliation mismatch for {0}: {1}'.format(
                    cluster_id, stats))
            missing = [p for p in problems if p[0] == 'missing']
            if not missing and (not extra or not strict_extras):
                return stats
            if strict_extras and extra:
                raise AssertionError('strict ledger reconciliation found extra rows for {0}: {1}'.format(
                    cluster_id, stats))
        except psycopg2.Error as exc:
            last_stats = {'db_error': str(exc)}

        if time.monotonic() >= deadline:
            raise AssertionError('ledger not fully replicated to {0} within {1}s: {2}'.format(
                cluster_id, wait_seconds, last_stats))
        if logger:
            logger('reconcile {0}: waiting for catch-up ({1} ledger records, {2} target rows)'.format(
                cluster_id, (last_stats or {}).get('confirmed', '?'),
                (last_stats or {}).get('target_rows', '?')))
        time.sleep(poll_interval)


def pg_scalar(dsn, sql, params=None, timeout=5):
    conn = connect(dsn, timeout=timeout)
    try:
        cur = conn.cursor()
        cur.execute(sql, params or ())
        return cur.fetchone()[0]
    finally:
        conn.close()


def wait_for(target_dsn, predicate, timeout=60, interval=1.0, description='condition'):
    deadline = time.monotonic() + timeout
    last = None
    while time.monotonic() < deadline:
        try:
            last = predicate(target_dsn)
            if last:
                return last
        except Exception as exc:  # noqa: BLE001
            last = exc
        time.sleep(interval)
    raise TimeoutError('timed out waiting for {0}; last={1!r}'.format(description, last))
