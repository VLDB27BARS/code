#!/usr/bin/env python3
"""Run the six block repair methods on a loopback HRKV deployment."""
import argparse
import base64
from contextlib import ExitStack, contextmanager
import hashlib
import json
import os
from pathlib import Path
import select
import socket
import subprocess
import sys
import time
import uuid

import cooperative_planner
import pipeline_planner
from local_workers import WorkerProcess, validate_map, worker_map
from trace_common import BIN_DIR, ROOT, Ring, load, save

METHODS = ('CR-Intra', 'CR-Cross', 'CR-BARS', 'PR-Intra', 'PR-Cross', 'PR-BARS')


def environment(config):
    """Library paths only: repair needs neither credentials nor a database."""
    env = os.environ.copy()
    libraries = [ROOT / 'runtime/dependencies/mysql-8.4.7-linux-glibc2.28-x86_64-minimal/lib',
                 ROOT / 'runtime/dependencies/libaio/usr/lib/x86_64-linux-gnu']
    env['LD_LIBRARY_PATH'] = ':'.join(str(p) for p in libraries if p.is_dir()) + ':' + env.get('LD_LIBRARY_PATH', '')
    return env


def backup_environment(config, env):
    """Credentials are scoped to writers or the explicit fallback process."""
    env = env.copy()
    credentials = ROOT / 'runtime/local-mysql/credentials.json'
    if credentials.is_file():
        values = load(credentials)
        env.setdefault(config['mysql']['username_env'], values['username'])
        env.setdefault(config['mysql']['password_env'], values['password'])
    return env


def native(binary, command, config_path, env):
    result = subprocess.run([str(BIN_DIR / binary), command, '--config', str(config_path),
        '--project-root', str(ROOT)], capture_output=True, text=True, env=env, timeout=180)
    if result.returncode:
        raise RuntimeError(f'{binary} {command} failed: {result.stdout.strip() or result.stderr.strip()}')
    report = json.loads(result.stdout)
    if report.get('status') != 'OK':
        raise RuntimeError(f'{binary} {command}: {report.get("status", "invalid response")}')
    return report


def prepare(config_path, config, count, env):
    """Use normal INSERTs and finish protection before any measured repair."""
    existing = native('hrkv-metadata', 'directory', config_path, env)['count']
    if not 1 <= count <= config['objects']['max_objects']:
        raise ValueError('--objects must fit objects.max_objects in the dataset configuration')
    if existing >= count:
        native('hrkv-proxy', 'encode', config_path, env)
        return dict(inserted_objects=0, existing_objects=existing, reused=True)
    to_insert = count - existing
    # Only the write preparation process receives backup credentials. The repair
    # process below never requires them, even when the backup server is stopped.
    env = backup_environment(config, env)
    value_bytes = config['grouping']['value_bytes']
    directory = ROOT / 'runtime/repair'
    directory.mkdir(parents=True, exist_ok=True)
    prefix = uuid.uuid4().hex
    with (directory / 'prepare.stderr.log').open('w') as log:
        process = subprocess.Popen([str(BIN_DIR / 'hrkv-proxy'), 'serve', '--config', str(config_path),
            '--project-root', str(ROOT), '--drain-after-eof'], stdin=subprocess.PIPE,
            stdout=subprocess.PIPE, stderr=log, text=True, env=env, bufsize=1)
        try:
            for i in range(to_insert):
                key = f'hrkv-demo-{prefix}-{i}'.encode()
                value = hashlib.shake_256(key).digest(value_bytes)
                request = dict(format_version=1, op='INSERT', dataset_id=config['dataset_id'],
                    request_id=uuid.uuid4().hex, table_b64=base64.b64encode(b'hrkv-demo').decode(),
                    key_b64=base64.b64encode(key).decode(), value_b64=base64.b64encode(value).decode())
                process.stdin.write(json.dumps(request) + '\n')
                process.stdin.flush()
                response = receive(process, max(60, config['proxy']['request_timeout_ms'] / 1000 + 5))
                if response.get('status') != 'OK':
                    raise RuntimeError(f'INSERT {i} failed: {response.get("status")}')
            process.stdin.close()
            process.wait(timeout=config['encoding']['drain_budget_ms'] / 1000 + 60)
            if process.returncode:
                raise RuntimeError('Protection did not finish; inspect runtime/repair/prepare.stderr.log')
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)
    return dict(inserted_objects=to_insert, existing_objects=existing, reused=False)


def metadata(config_path, env):
    groups = native('hrkv-metadata', 'stripes', config_path, env)
    chunks = native('hrkv-metadata', 'chunks', config_path, env)
    committed = sorted((s for s in groups['stripes'] if s['state'] == 'COMMITTED'), key=lambda s: s['sequence'])
    if not committed:
        raise RuntimeError('No committed protection group; use --prepare or insert and protect more objects')
    return committed, {c['chunk_id']: c for c in chunks['chunks']}


def select_target(groups, stripe_id=None, row=None, column=None):
    if (row is None) != (column is None):
        raise ValueError('--row and --column must be supplied together')
    for group in groups:
        if stripe_id and group['stripe_id'] != stripe_id:
            continue
        for block in group['blocks']:
            if block['role'] != 'DATA':
                continue
            if row is not None and (block['row'], block['column']) != (row, column):
                continue
            blocks = [dict(b, node=b['node_id']) for b in group['blocks']]
            target = next(b for b in blocks if b['chunk_id'] == block['chunk_id'])
            return group['stripe_id'], blocks, target
    raise ValueError('No matching committed data block')


def select_instance_targets(groups, node_id):
    targets = []
    for group in groups:
        blocks = [dict(block, node=block['node_id']) for block in group['blocks']]
        targets.extend((group['stripe_id'], blocks, target) for target in blocks
                       if target['role'] == 'DATA' and target['node'] == node_id)
    if not targets:
        raise ValueError('The selected instance has no committed data blocks')
    return targets


def plan_job(config, blocks, target, method, snapshot):
    """Keep baseline helpers fixed; use bandwidth only for BARS."""
    if method not in METHODS:
        raise ValueError('Unknown repair method')
    pipeline = method.startswith('PR-')
    job = {'--row': str(target['row']), '--column': str(target['column']), '--request-id': uuid.uuid4().hex}
    decision = None
    if method.endswith('BARS'):
        branches, decision = (pipeline_planner if pipeline else cooperative_planner).plan(config, blocks, target, snapshot)
        active = [branch for branch in branches if branch['objects']]
        if pipeline and len(active) == 1:
            branch = active[0]
            job.update({'--axis': branch['axis'].upper(), '--mode': 'PIPELINE',
                        '--helper-nodes': ','.join(str(h['node']) for h in branch['helpers'])})
        else:
            job.update({'--axis': 'BOTH', '--mode': 'DUAL_PIPELINE' if pipeline else 'COOPERATIVE'})
            for branch in branches:
                axis = branch['axis']
                job[f'--{axis}-objects'] = str(branch['objects'])
                if branch['objects']:
                    job[f'--{axis}-helper-nodes'] = ','.join(str(h['node']) for h in branch['helpers'])
                    job[f'--{axis}-decoder-node'] = str(branch['decoder'])
    else:
        axis = 'row' if method.endswith('Intra') else 'column'
        required = config['coding']['k1' if axis == 'row' else 'k2']
        helpers = [b for b in blocks if b['node'] != target['node'] and b[axis] == target[axis]][:required]
        if len(helpers) != required:
            raise ValueError('Insufficient helpers for the selected baseline')
        job.update({'--axis': axis.upper(), '--mode': 'PIPELINE' if pipeline else 'DIRECT',
                    '--helper-nodes': ','.join(str(h['node']) for h in helpers)})
    if pipeline or job['--mode'] == 'COOPERATIVE':
        job['--packet-bytes'] = str(min(16384, config['coding']['chunk_bytes']))
    return job, decision


def erase(config, target, chunks):
    chunk = chunks[target['chunk_id']]
    members = chunk['members']
    if chunk['member_count'] != len(members) or chunk['used_bytes'] != config['coding']['chunk_bytes']:
        raise RuntimeError('Fault injection requires a complete data block')
    node = next(n for n in config['nodes'] if n['id'] == target['node'])
    ring = Ring(config)
    with socket.create_connection((node['host'], node['memcached_port']), timeout=10) as sock:
        with sock.makefile('rb') as reader:
            for member in members:
                key = ring.internal_key(bytes.fromhex(member['key_digest']))
                sock.sendall(b'delete ' + key.encode() + b'\r\n')
                if reader.readline(4096) not in (b'DELETED\r\n', b'NOT_FOUND\r\n'):
                    raise RuntimeError('Target Memcached did not confirm fault injection')
    return len(members)


def receive(process, timeout):
    ready, _, _ = select.select([process.stdout], [], [], timeout)
    if not ready:
        raise TimeoutError('Native coordinator response timed out')
    line = process.stdout.readline()
    if not line:
        raise RuntimeError('Native coordinator stopped before returning a response')
    return json.loads(line)


def recover_fallback(config_path, config, settings, env, stripe, target):
    """Invoke the isolated fallback reader only after the chosen EC plan fails."""
    result = subprocess.run([str(BIN_DIR / 'hrkv-fallback'), '--config', str(config_path),
        '--project-root', str(ROOT), '--stripe-id', stripe, '--row', str(target['row']),
        '--column', str(target['column']), '--timeout-ms', str(settings['repair_timeout_ms'])],
        capture_output=True, text=True, env=backup_environment(config, env),
        timeout=settings['repair_timeout_ms'] / 1000 + 30)
    try:
        report = json.loads(result.stdout)
    except (ValueError, TypeError) as error:
        raise RuntimeError('Fallback recovery returned no valid result: ' + result.stderr.strip()) from error
    if result.returncode or report.get('status') != 'OK':
        raise RuntimeError('EC repair and fallback recovery both failed: ' + str(report))
    if (report.get('fallback_used') is not True or
        report.get('recovery_source') not in ('CACHE', 'EC_FALLBACK', 'MYSQL_FALLBACK') or
        report.get('restored_bytes') != config['coding']['chunk_bytes']):
        raise RuntimeError('Invalid fallback recovery receipt: ' + str(report))
    return report


def repair_one(process, config_path, config, settings, env, stripe, blocks, target,
               method, snapshot, clock_domain):
    began = time.monotonic_ns()
    decision = None
    response = None
    failure = None
    try:
        job, decision = plan_job(config, blocks, target, method, snapshot)
    except (ValueError, RuntimeError) as error:
        failure = str(error)
    if failure is None:
        job['--stripe'] = stripe
        process.stdin.write(json.dumps(job) + '\n')
        process.stdin.flush()
        response = receive(process, settings['repair_timeout_ms'] / 1000 + 30)
        if response.get('code') or response.get('status') != 'OK' or not response.get('writeback_verified'):
            failure = str(response)
    fallback_used = failure is not None
    if fallback_used:
        recovery = recover_fallback(config_path, config, settings, env, stripe, target)
        acknowledged = recovery['set_complete_received_ns']
        domain = recovery.get('clock_domain', clock_domain)
        source = recovery['recovery_source']
    else:
        recovery = response
        acknowledged = response['timing']['set_complete_received_ns']
        domain = response['timing']['clock_domain']
        source = 'EC'
    finished = time.monotonic_ns()
    if domain != clock_domain or not began <= acknowledged <= finished:
        raise RuntimeError('Coordinator and caller must share the Linux monotonic clock')
    report = dict(stripe=stripe, row=target['row'], column=target['column'],
        repair_latency_ms=(acknowledged - began) / 1e6,
        selection_scheduling_ms=decision['decision_ms'] if decision else 0,
        request_roundtrip_ms=(finished - began) / 1e6, planning=decision, result=recovery,
        fallback_used=fallback_used, recovery_source=source)
    if fallback_used:
        report['ec_failure'] = failure
        if response is not None:
            report['ec_attempt'] = response
    return report, acknowledged


@contextmanager
def repair_session(config_path, worker_path, config, env):
    log_path = ROOT / 'runtime/repair/coordinator.stderr.log'
    log_path.parent.mkdir(parents=True, exist_ok=True)
    with log_path.open('w') as log:
        process = subprocess.Popen([str(BIN_DIR / 'hrkv-repair'), 'session', '--config', str(config_path),
            '--workers', str(worker_path), '--project-root', str(ROOT)], stdin=subprocess.PIPE,
            stdout=subprocess.PIPE, stderr=log, text=True, env=env, bufsize=1)
        try:
            ready = receive(process, 180)
            if ready.get('event') != 'READY' or ready.get('metadata_source') != 'LOCAL':
                raise RuntimeError('Repair metadata snapshot was not prepared: ' + str(ready))
            yield process, ready
        finally:
            if process.poll() is None:
                try:
                    process.stdin.write('QUIT\n')
                    process.stdin.flush()
                    process.wait(timeout=5)
                except (BrokenPipeError, subprocess.TimeoutExpired):
                    process.terminate()
                    process.wait(timeout=5)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--config', type=Path, default=ROOT / 'configs/local.json')
    parser.add_argument('--workers', type=Path, help='Use already running workers described by this map')
    parser.add_argument('--method', choices=(*METHODS, 'all'), default='CR-BARS')
    parser.add_argument('--profile', choices=('4x', '8x', '10x'), default='4x')
    parser.add_argument('--bandwidth', type=Path, help='Override the bandwidth snapshot CSV')
    parser.add_argument('--prepare', action='store_true', help='Insert synthetic values through the normal write path first')
    parser.add_argument('--objects', type=int, default=50000)
    parser.add_argument('--list', action='store_true', help='List committed data blocks without starting repair')
    parser.add_argument('--stripe')
    parser.add_argument('--row', type=int)
    parser.add_argument('--column', type=int)
    parser.add_argument('--instance', type=int, help='Repair all committed data blocks on this instance sequentially')
    parser.add_argument('--erase', action='store_true', help='Remove the chosen block or instance data before each method')
    parser.add_argument('--output', type=Path, default=ROOT / 'results/repair.json')
    args = parser.parse_args()
    if sys.platform != 'linux':
        parser.error('The native storage and repair processes require Linux')
    config_path = args.config.resolve()
    config = load(config_path)
    if any(n['host'] != '127.0.0.1' for n in config['nodes']):
        parser.error('This entry supports loopback instances only')
    env = environment(config)
    preparation = prepare(config_path, config, args.objects, env) if args.prepare else None
    groups, chunks = metadata(config_path, env)
    if args.list:
        print(json.dumps([dict(stripe=g['stripe_id'], row=b['row'], column=b['column'],
            node=b['node_id'], chunk=b['chunk_id']) for g in groups for b in g['blocks'] if b['role'] == 'DATA'], indent=2))
        return 0
    if args.instance is not None:
        if args.stripe is not None or args.row is not None or args.column is not None:
            parser.error('--instance cannot be combined with block coordinates')
        targets = select_instance_targets(groups, args.instance)
    else:
        targets = [select_target(groups, args.stripe, args.row, args.column)]
    bandwidth = (args.bandwidth or ROOT / f'configs/bandwidth/{args.profile}.csv').resolve()
    snapshot = cooperative_planner.read_bandwidth(bandwidth, config)
    worker_path = args.workers.resolve() if args.workers else ROOT / 'runtime/local/workers.json'
    use_existing = worker_path.is_file()
    with ExitStack() as stack:
        if use_existing:
            settings = load(worker_path)
            validate_map(config, settings)
        else:
            if args.workers:
                parser.error('--workers does not exist')
            settings = worker_map(config)
            worker_path = ROOT / 'runtime/repair/workers.json'
            worker_path.parent.mkdir(parents=True, exist_ok=True)
            save(worker_path, settings)
            for node in settings['workers']:
                worker = WorkerProcess(config_path, worker_path, node, ROOT / 'runtime/repair/workers')
                stack.callback(worker.stop)
                worker.start()
        process, ready = stack.enter_context(repair_session(config_path, worker_path, config, env))
        reports = []
        clock_domain = 'linux-monotonic:' + Path('/proc/sys/kernel/random/boot_id').read_text().strip()
        for method in METHODS if args.method == 'all' else (args.method,):
            removed = sum(erase(config, target, chunks) for _, _, target in targets) if args.erase else 0
            trial_began = time.monotonic_ns()
            block_reports = []
            for stripe, blocks, target in targets:
                block, acknowledged = repair_one(process, config_path, config, settings, env,
                    stripe, blocks, target, method, snapshot, clock_domain)
                block_reports.append(block)
            latency_ms = (acknowledged - trial_began) / 1e6
            report = dict(method=method, erased_objects=removed, repaired_blocks=len(targets),
                          repair_latency_ms=latency_ms, blocks=block_reports,
                          fallback_used=any(block['fallback_used'] for block in block_reports),
                          recovery_sources=sorted({block['recovery_source'] for block in block_reports}))
            if args.instance is not None:
                report['throughput_mib_s'] = len(targets) * config['coding']['chunk_bytes'] / (1024 ** 2) / (latency_ms / 1000)
            else:
                report.update(block_reports[0])
            reports.append(report)
    output = dict(dataset_id=config['dataset_id'], instance=args.instance,
        targets=[dict(stripe=stripe, row=target['row'], column=target['column'], node=target['node'])
                 for stripe, _, target in targets],
        coding=config['coding'], value_bytes=config['grouping']['value_bytes'], packet_bytes=min(16384, config['coding']['chunk_bytes']),
        bandwidth=str(bandwidth), preparation=preparation, metadata_load_us=ready['metadata_load_us'],
        latency_definition='request preparation through receipt of all target SET acknowledgments',
        fallback_used=any(report['fallback_used'] for report in reports),
        reports=reports)
    args.output.parent.mkdir(parents=True, exist_ok=True)
    save(args.output, output)
    print(json.dumps(dict(output=str(args.output), results=[dict(method=r['method'],
        repair_latency_ms=r['repair_latency_ms'], fallback_used=r['fallback_used'],
        recovery_sources=r['recovery_sources']) for r in reports]), indent=2))
    return 0


if __name__ == '__main__':
    try:
        raise SystemExit(main())
    except (ValueError, OSError, RuntimeError, TimeoutError, subprocess.TimeoutExpired) as error:
        print(str(error), file=sys.stderr)
        raise SystemExit(1)
