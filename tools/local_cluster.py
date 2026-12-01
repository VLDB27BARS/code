#!/usr/bin/env python3
"""Start and stop the owned single-machine HRKV services."""
import argparse
import json
from pathlib import Path
import subprocess
import sys

ROOT = Path(__file__).resolve().parents[1]
DEFAULT_CONFIG = ROOT / 'configs/local.json'
WORKERS = ROOT / 'runtime/local/workers.json'


def validate_local(config):
    """Reject nonlocal or overlapping endpoints before managing any process."""
    nodes = config['nodes']
    if not nodes or any(n['host'] != '127.0.0.1' for n in nodes):
        raise ValueError('The local cluster requires 127.0.0.1 for every instance')
    ids = [n['id'] for n in nodes]
    ports = [n['memcached_port'] for n in nodes]
    if len(set(ids)) != len(ids) or len(set(ports)) != len(ports):
        raise ValueError('Instance IDs and Memcached ports must be unique')
    if any(type(p) is not int or not 1024 <= p <= 65535 for p in ports):
        raise ValueError('Memcached ports must be unprivileged TCP ports')
    if config['coding'].get('layout') != 'hierarchical_data_only_v1':
        raise ValueError('The local configuration must use hierarchical redundancy')
    mysql = config['mysql']
    if (mysql['host'], mysql['port'], mysql['database']) != ('127.0.0.1', 13306, 'hrkv'):
        raise ValueError('The optional backup database is hrkv at 127.0.0.1:13306')
    if mysql['port'] in ports:
        raise ValueError('MySQL and Memcached ports overlap')
    from local_workers import validate_map, worker_map
    validate_map(config, worker_map(config, base_port=13111))
    return config


def load_config(path):
    return validate_local(json.loads(Path(path).read_text(encoding='utf-8')))


def command(*args, env=None):
    subprocess.run([str(a) for a in args], check=True, env=env)


def mysql_environment():
    """Load only the generated credentials of this project-owned MySQL server."""
    import local_mysql
    cred = json.loads((local_mysql.BASE / 'credentials.json').read_text())
    env = local_mysql.environment()
    env['HRKV_MYSQL_USER'] = cred['username']
    env['HRKV_MYSQL_PASSWORD'] = cred['password']
    return env


def prepare_workers(config):
    from local_workers import validate_map, worker_map
    settings = worker_map(config, base_port=13111)
    validate_map(config, settings)
    WORKERS.parent.mkdir(parents=True, exist_ok=True)
    if WORKERS.exists():
        existing = json.loads(WORKERS.read_text())
        if existing != settings:
            raise RuntimeError('Existing worker mapping differs; stop that cluster first')
    else:
        WORKERS.write_text(json.dumps(settings, indent=2) + '\n', encoding='utf-8')
    return WORKERS


def initialize_schema(config_path):
    from trace_common import BIN_DIR
    command(BIN_DIR / 'hrkv-db', 'init-backup', '--config', config_path,
            '--project-root', ROOT, env=mysql_environment())


def start(config_path, config, with_mysql=False, with_workers=False):
    from local_encoding_cluster import start as start_caches
    start_caches(config)
    if with_mysql:
        import local_mysql
        if local_mysql.BASE.exists():
            local_mysql.start()
        else:
            local_mysql.init()
        initialize_schema(config_path)
    if with_workers:
        prepare_workers(config)
        command(sys.executable, ROOT / 'tools/local_workers.py', 'start',
                '--config', config_path, '--workers', WORKERS)


def stop(config_path, config, with_mysql=False):
    # Workers release their cache connections before the cache processes stop.
    if WORKERS.exists():
        command(sys.executable, ROOT / 'tools/local_workers.py', 'stop',
                '--config', config_path, '--workers', WORKERS)
    from local_encoding_cluster import stop as stop_caches
    stop_caches(config)
    if with_mysql:
        import local_mysql
        if (local_mysql.BASE / 'owned-by-HRKV').is_file():
            if local_mysql.client('SELECT 1').returncode == 0:
                command(sys.executable, ROOT / 'tools/local_mysql.py', 'stop')


def status(config_path, config):
    from local_encoding_cluster import status as cache_status
    report = {'config': str(config_path), 'caches': [cache_status(config, n) for n in config['nodes']]}
    if WORKERS.exists():
        from local_workers import owned_pid, validate_map
        settings = json.loads(WORKERS.read_text())
        validate_map(config, settings)
        directory = ROOT / 'runtime/workers' / config['dataset_id']
        report['workers'] = [dict(n, running=bool(owned_pid(directory, n, config_path, WORKERS)))
                             for n in settings['workers']]
    else:
        report['workers'] = []
    import local_mysql
    report['mysql_owned'] = (local_mysql.BASE / 'owned-by-HRKV').is_file()
    if report['mysql_owned']:
        try:
            report['mysql_running'] = local_mysql.client('SELECT 1').returncode == 0
        except OSError:
            report['mysql_running'] = False
    else:
        report['mysql_running'] = False
    return report


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=['start', 'stop', 'status'])
    parser.add_argument('--config', type=Path, default=DEFAULT_CONFIG)
    parser.add_argument('--with-mysql', action='store_true', help='Also manage the optional asynchronous backup database')
    parser.add_argument('--with-workers', action='store_true', help='Start one local repair worker per instance')
    args = parser.parse_args()
    if not sys.platform.startswith('linux'):
        parser.error('Service management requires Linux; use a Linux host or WSL2')
    config_path = args.config.resolve()
    config = load_config(config_path)
    if args.command == 'start':
        start(config_path, config, args.with_mysql, args.with_workers)
    elif args.command == 'stop':
        stop(config_path, config, args.with_mysql)
    print(json.dumps(status(config_path, config), indent=2))


if __name__ == '__main__':
    try:
        main()
    except (OSError, ValueError, RuntimeError, subprocess.CalledProcessError) as error:
        print(str(error), file=sys.stderr)
        raise SystemExit(1)
