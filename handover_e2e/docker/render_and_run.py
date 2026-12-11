#!/usr/bin/env python3
"""Render a Patroni YAML config from environment variables and exec Patroni.

Used by the Docker Compose harness so every node shares one image while keeping
its own name/ports/topology tag.
"""
import os
import sys

import yaml


def main():
    name = os.environ['NODE_NAME']
    scope = os.environ['CLUSTER_SCOPE']
    etcd_host = os.environ.get('ETCD_HOST', 'etcd-a:2379')
    pg_port = int(os.environ.get('PG_PORT', '5432'))
    api_port = int(os.environ.get('API_PORT', '8008'))
    hostname = os.environ.get('HOSTNAME', name)
    rest_connect = os.environ.get('REST_CONNECT_ADDRESS', '{0}:{1}'.format(hostname, api_port))
    pg_connect = os.environ.get('PG_CONNECT_ADDRESS', '{0}:{1}'.format(hostname, pg_port))
    replicatefrom = os.environ.get('REPLICATEFROM') or None
    data_dir = os.environ.get('PGDATA', '/var/lib/postgresql/data')
    bin_dir = os.environ.get('HO_PGBIN', '/usr/lib/postgresql/15/bin')

    hba = [
        'local all all trust',
        'local replication all trust',
        'host all all 0.0.0.0/0 trust',
        'host replication all 0.0.0.0/0 trust',
    ]
    cfg = {
        'scope': scope,
        'name': name,
        'restapi': {'listen': '0.0.0.0:{0}'.format(api_port),
                    'connect_address': rest_connect},
        'etcd': {'host': etcd_host},
        'bootstrap': {
            'dcs': {
                'ttl': 30, 'loop_wait': 2, 'retry_timeout': 5,
                'maximum_lag_on_failover': 1048576,
                'postgresql': {
                    'use_pg_rewind': False, 'pg_hba': hba,
                    'parameters': {'wal_level': 'replica', 'max_wal_senders': 16,
                                  'max_replication_slots': 16, 'wal_keep_size': 64,
                                  'hot_standby': 'on'}}},
            'initdb': [{'encoding': 'UTF8'}, 'data-checksums'],
        },
        'postgresql': {
            'listen': '0.0.0.0:{0}'.format(pg_port),
            'connect_address': pg_connect,
            'data_dir': data_dir,
            'bin_dir': bin_dir,
            'pg_hba': hba,
            'authentication': {'superuser': {'username': 'postgres'},
                               'replication': {'username': 'postgres'}},
            'parameters': {'unix_socket_directories': '/tmp',
                           'max_wal_senders': 16, 'max_replication_slots': 16,
                           'wal_keep_size': 64},
        },
        'tags': {'noloadbalance': False, 'clonefrom': False, 'nostream': False},
    }
    if replicatefrom:
        cfg['tags']['replicatefrom'] = replicatefrom

    path = '/tmp/patroni-{0}.yml'.format(name)
    with open(path, 'w', encoding='utf-8') as f:
        yaml.safe_dump(cfg, f, sort_keys=False)
    os.execv('/opt/venv/bin/python',
             ['/opt/venv/bin/python', '/opt/patroni-src/patroni.py', path])


if __name__ == '__main__':
    main()
