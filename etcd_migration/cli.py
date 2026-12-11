"""Command line interface for the online Patroni etcd migration.

Examples
--------
Perform the migration (the on-call operator supplies the current cluster and
the destination etcd address + namespace)::

    python3 -m etcd_migration.cli migrate \\
        --source-etcd 10.0.0.11:2379 --source-namespace old-ns --scope main \\
        --dest-etcd  10.0.0.21:2379 --dest-namespace new-ns \\
        --report /var/log/etcd-migration/report.json --json

Inspect which etcd currently manages the cluster::

    python3 -m etcd_migration.cli status \\
        --source-etcd 10.0.0.11:2379 --source-namespace old-ns --scope main \\
        --dest-etcd  10.0.0.21:2379 --dest-namespace new-ns --json

Verdict after the cutover (also usable after the old etcd is disconnected,
then only ``--dest-etcd``/``--dest-namespace`` are needed)::

    python3 -m etcd_migration.cli verify \\
        --dest-etcd 10.0.0.21:2379 --dest-namespace new-ns --scope main \\
        --member-api http://pg-primary:8008 --json
"""
from __future__ import annotations

import argparse
import json
import logging
import sys
import time
from typing import Any, Dict, List, Optional

from .migrator import EtcdMigration, MigrationError

LOG = logging.getLogger('etcd_migration')

PRECONDITION_REASONS = {
    'source_cluster_empty', 'source_cluster_invalid', 'source_config_invalid',
    'destination_cluster_exists', 'topology_unexpected', 'member_apis_unavailable',
    'destination_cluster_absent', 'identity_mismatch', 'bad_request',
    'unsupported_dcs', 'config_file_unavailable',
}


def _split_endpoints(values: Optional[List[str]]) -> List[str]:
    eps: List[str] = []
    for value in values or []:
        for part in str(value).split(','):
            part = part.strip()
            if part:
                eps.append(part)
    return eps


def _add_common(p: argparse.ArgumentParser, *, source: bool = True, dest: bool = True) -> None:
    if source:
        p.add_argument('--source-etcd', action='append', default=[],
                       help='source/current etcd endpoint host:port (repeat or comma-separate)')
        p.add_argument('--source-namespace', default=None,
                       help='Patroni namespace prefix currently used by the cluster, e.g. old-ns')
    if dest:
        p.add_argument('--dest-etcd', action='append', default=[],
                       help='destination etcd endpoint host:port reachable from the members')
        p.add_argument('--dest-namespace', default=None,
                       help='destination Patroni namespace prefix, e.g. new-ns')
    p.add_argument('--scope', '--cluster', dest='scope', required=True,
                   help='Patroni cluster name (scope), kept unchanged by the migration')
    p.add_argument('--member-api', action='append', default=[],
                   help='Patroni REST API base URL of a member (repeat); defaults to DCS api_urls')
    p.add_argument('--id', default=None, help='migration idempotency key (default: generated)')
    p.add_argument('--timeout', type=float, default=15.0, help='HTTP/etcd timeout seconds')
    p.add_argument('--dcs', default='etcd3', choices=['etcd3', 'etcd'], help='DCS type')
    p.add_argument('--json', action='store_true', help='emit machine-readable JSON')
    p.add_argument('--report', default=None, help='write the full JSON report to this path')
    p.add_argument('-v', '--verbose', action='store_true')


def _build(args: argparse.Namespace, *, need_source: bool, need_dest: bool) -> EtcdMigration:
    src = _split_endpoints(args.source_etcd) if need_source else []
    dst = _split_endpoints(args.dest_etcd) if need_dest else []
    if need_source and not src:
        raise SystemExit('error: --source-etcd is required')
    if need_dest and not dst:
        raise SystemExit('error: --dest-etcd is required')
    if need_source and not args.source_namespace:
        raise SystemExit('error: --source-namespace is required')
    if need_dest and not args.dest_namespace:
        raise SystemExit('error: --dest-namespace is required')
    # When verifying against the destination only, synthesize a harmless source
    # client lazily; the verify path only touches the destination in that mode.
    return EtcdMigration(
        source_endpoints=src or dst,
        source_namespace=args.source_namespace or args.dest_namespace or 'service',
        scope=args.scope,
        dest_endpoints=dst or src,
        dest_namespace=args.dest_namespace or args.source_namespace or 'service',
        member_apis=args.member_api,
        migration_id=args.id,
        timeout=args.timeout,
        dcs_type=args.dcs)


def _emit(args: argparse.Namespace, payload: Dict[str, Any], human: str) -> None:
    if args.json:
        print(json.dumps(payload, indent=2, ensure_ascii=False, default=str))
    else:
        print(human)
    if args.report:
        with open(args.report, 'w', encoding='utf-8') as f:
            json.dump(payload, f, indent=2, ensure_ascii=False, default=str)
        if not args.json:
            print('report written to {0}'.format(args.report), file=sys.stderr)


def _human_status(mig: EtcdMigration, preflight: Dict[str, Any]) -> str:
    lines = [
        'Migration id:      {0}'.format(mig.migration_id),
        'Cluster (scope):   {0}'.format(mig.scope),
        'Source prefix:     {0} on {1}'.format(mig.src_prefix, ', '.join(mig.src_eps)),
        'Destination prefix:{0} on {1}'.format(mig.dst_prefix, ', '.join(mig.dst_eps)),
        'Cluster identity:  {0}'.format(preflight.get('sysid')),
        'Current leader:    {0}'.format(preflight.get('leader')),
        'Members:           {0}'.format(', '.join(preflight.get('member_names') or [])),
    ]
    for m in preflight.get('members', []):
        lines.append('  - {name:<12} role={role:<8} state={state:<10} api={api_url}'.format(**m))
    return '\n'.join(lines)


def cmd_migrate(args: argparse.Namespace) -> int:
    mig = _build(args, need_source=True, need_dest=True)
    started = time.time()
    report: Dict[str, Any] = {'command': 'migrate', 'migration_id': mig.migration_id}
    try:
        preflight = mig.preflight()
        report['preflight'] = preflight
        LOG.info('preflight OK; copying keyspace')
        copy_result = mig.copy_keyspace()
        report['copy'] = {k: v for k, v in copy_result.items() if k != 'keys'}
        report['copy']['copied_keys'] = copy_result['copied_keys']
        LOG.info('copied %d keys', copy_result['copied_keys'])
        switches = mig.switch_all_members(persist_config=not args.no_persist_config)
        report['switches'] = switches
        verdict = mig.verify(expected_leader=preflight.get('leader'))
        report['verification'] = verdict
        report['elapsed_seconds'] = round(time.time() - started, 2)
        report['complete'] = bool(verdict.get('ok'))
        _emit(args, report, _human_status(mig, preflight) + '\n\n' + _human_verdict(verdict))
        return 0 if report['complete'] else 3
    except MigrationError as e:
        report.update({'complete': False, 'error': {'reason': e.reason, 'message': str(e),
                                                     'details': e.details}})
        _emit(args, report, 'MIGRATION BLOCKED [{0}]: {1}'.format(e.reason, e))
        return 2 if e.reason in PRECONDITION_REASONS else 3


def cmd_status(args: argparse.Namespace) -> int:
    mig = _build(args, need_source=bool(args.source_etcd), need_dest=bool(args.dest_etcd))
    out: Dict[str, Any] = {'command': 'status', 'migration_id': mig.migration_id}
    try:
        if args.source_etcd and args.source_namespace:
            preflight = mig.preflight()
            out['preflight'] = preflight
        out['etcd'] = mig.etcd_side_status()
        out['members'] = mig.member_statuses() if mig.members or args.member_api else []
        # If member APIs were given but preflight was not run, discover them now.
        if args.member_api and not mig.members:
            mig._discover_members({})
            out['members'] = mig.member_statuses()
        out['managed_by'] = _managed_by(out)
        _emit(args, out, _human_status_output(out))
        return 0
    except MigrationError as e:
        out.update({'error': {'reason': e.reason, 'message': str(e)}})
        _emit(args, out, 'STATUS ERROR [{0}]: {1}'.format(e.reason, e))
        return 2 if e.reason in PRECONDITION_REASONS else 3


def cmd_verify(args: argparse.Namespace) -> int:
    # verify only needs the destination; source info is optional context.
    mig = _build(args, need_source=bool(args.source_etcd), need_dest=True)
    expected_config = {}
    for item in args.expected_config or []:
        if '=' not in item:
            raise SystemExit('error: --expected-config expects dotted.path=value')
        key, raw = item.split('=', 1)
        try:
            value: Any = json.loads(raw)
        except ValueError:
            value = raw
        expected_config[key] = value
    try:
        if args.source_etcd and args.source_namespace:
            mig.preflight()
        elif args.member_api:
            mig._discover_members({})
        report = mig.verify(expected_config=expected_config or None,
                            expected_leader=args.expected_leader)
        report['command'] = 'verify'
        _emit(args, report, _human_verdict(report))
        return 0 if report.get('ok') else 3
    except MigrationError as e:
        report = {'command': 'verify', 'ok': False,
                  'error': {'reason': e.reason, 'message': str(e), 'details': e.details}}
        _emit(args, report, 'VERIFY ERROR [{0}]: {1}'.format(e.reason, e))
        return 2 if e.reason in PRECONDITION_REASONS else 3


def _human_verdict(report: Dict[str, Any]) -> str:
    lines = ['VERDICT: {0}'.format('COMPLETE' if report.get('ok') else 'INCOMPLETE')]
    for chk in report.get('checks', []):
        lines.append('  [{0}] {1}'.format('PASS' if chk['ok'] else 'FAIL', chk['name']))
    return '\n'.join(lines)


def _managed_by(out: Dict[str, Any]) -> Dict[str, Any]:
    members = out.get('members') or []
    if not members:
        return {'verdict': 'unknown', 'reason': 'no member API status available'}
    prefixes = sorted({(m.get('active_dcs') or {}).get('prefix') for m in members
                       if (m.get('active_dcs') or {}).get('prefix')})
    return {'member_count': len(members), 'active_prefixes': prefixes,
            'verdict': 'destination' if len(prefixes) == 1 else 'mixed/unknown'}


def _human_status_output(out: Dict[str, Any]) -> str:
    lines = ['ETCD MIGRATION STATUS']
    for side in ('source', 'destination'):
        info = (out.get('etcd') or {}).get(side) or {}
        lines.append('{0}: reachable={1} prefix={2} leader={3} members={4} config={5}'.format(
            side, info.get('reachable'), info.get('prefix'), info.get('leader'),
            info.get('members'), info.get('config_present')))
    for m in out.get('members') or []:
        active = m.get('active_dcs') or {}
        lines.append('  member {name:<12} role={role:<8} state={state:<10} dcs={dcs} prefix={prefix}'.format(
            name=m.get('name'), role=m.get('role'), state=m.get('state'),
            dcs=active.get('dcs_class'), prefix=active.get('prefix')))
    lines.append('managed_by: {0}'.format(json.dumps(out.get('managed_by'), ensure_ascii=False)))
    return '\n'.join(lines)


def build_parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog='python -m etcd_migration.cli',
                                    description='Online migration of a Patroni cluster between etcd clusters.')
    sub = parser.add_subparsers(dest='command', required=True)

    p_mig = sub.add_parser('migrate', help='copy keyspace and switch all members online')
    _add_common(p_mig)
    p_mig.add_argument('--no-persist-config', action='store_true',
                       help='do not rewrite each member Patroni YAML with the new etcd/namespace')
    p_mig.set_defaults(func=cmd_migrate)

    p_status = sub.add_parser('status', help='show which etcd manages the cluster now')
    _add_common(p_status)
    p_status.set_defaults(func=cmd_status)

    p_verify = sub.add_parser('verify', help='assert migration completion and config/identity')
    _add_common(p_verify)
    p_verify.add_argument('--expected-leader', default=None)
    p_verify.add_argument('--expected-config', action='append', default=[],
                          help='dotted.config.path=expected JSON value (repeatable)')
    p_verify.set_defaults(func=cmd_verify)
    return parser


def main(argv: Optional[List[str]] = None) -> int:
    logging.basicConfig(level=logging.INFO, format='%(asctime)s %(levelname)s %(name)s: %(message)s')
    parser = build_parser()
    args = parser.parse_args(argv)
    return int(args.func(args))


if __name__ == '__main__':
    sys.exit(main())
