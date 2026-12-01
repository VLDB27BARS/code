#!/usr/bin/env python3
"""Run one owned local repair worker per storage instance."""
import argparse
import ipaddress
import os
from pathlib import Path
import signal
import socket
import subprocess
import time
from trace_common import BIN_DIR, ROOT, load, save
from project_limits import MAX_REPAIR_BUDGET_MS


def worker_map(config, ports=None, base_port=13111, per_host_ports=False):
    large=config['coding']['chunk_bytes']>5120
    budget=min(MAX_REPAIR_BUDGET_MS,max(60000,30000+10*(config['coding']['chunk_bytes']//config['grouping']['value_bytes']))) if large else 30000
    ranks={}; workers=[]
    ordered=sorted(config['nodes'],key=lambda n:n['id']) if per_host_ports else config['nodes']
    for i,n in enumerate(ordered):
        rank=ranks.get(n['host'],0); ranks[n['host']]=rank+1
        port=ports[i] if ports is not None else base_port+(rank if per_host_ports else i)
        workers.append(dict(node_id=n['id'],host=n['host'],port=port))
    return dict(format_version=1,dataset_id=config['dataset_id'],rpc_timeout_ms=budget if large else 3000,
                repair_timeout_ms=budget,workers=workers)


def validate_map(config,settings):
    """Validate the complete mapping before touching any process or PID file."""
    if set(settings)!={'format_version','dataset_id','rpc_timeout_ms','repair_timeout_ms','workers'}:
        raise ValueError('Worker map fields mismatch')
    if type(settings['format_version']) is not int or settings['format_version']!=1 or settings['dataset_id']!=config['dataset_id']:
        raise ValueError('Worker dataset/version mismatch')
    rpc_budget,repair_budget=settings['rpc_timeout_ms'],settings['repair_timeout_ms']
    if any(type(v) is not int for v in (rpc_budget,repair_budget)) or not 0<rpc_budget<=repair_budget<=MAX_REPAIR_BUDGET_MS:
        raise ValueError('Worker budgets invalid')
    expected={n['id']:n for n in config['nodes']}; seen=set(); endpoints=set()
    cache_endpoints={(n['host'],n['memcached_port']) for n in config['nodes']}
    if not isinstance(settings['workers'],list) or len(settings['workers'])!=len(expected):
        raise ValueError('Worker map must cover every configured node')
    for node in settings['workers']:
        if not isinstance(node,dict) or set(node)!={'node_id','host','port'}:
            raise ValueError('Worker endpoint fields mismatch')
        node_id,port=node['node_id'],node['port']
        if type(node_id) is not int or node_id not in expected or node_id in seen:
            raise ValueError('Invalid or repeated worker node')
        if type(port) is not int or not 1<=port<=65535:
            raise ValueError('Invalid worker port')
        if not isinstance(node['host'],str) or node['host']!=expected[node_id]['host']:
            raise ValueError('Worker node/host mismatch')
        ipaddress.IPv4Address(node['host'])
        endpoint=(node['host'],port)
        if endpoint in endpoints or endpoint in cache_endpoints:
            raise ValueError('Worker endpoint repeated or overlaps a cache')
        seen.add(node_id); endpoints.add(endpoint)


class WorkerProcess:
    """Private test/demo subprocess with explicit readiness and scoped cleanup."""
    def __init__(self,config_path,map_path,node,directory):
        self.config_path,self.map_path=Path(config_path).resolve(),Path(map_path).resolve()
        self.node,self.directory=node,Path(directory)
        self.process=None; self.log=None

    def start(self):
        if self.process and self.process.poll() is None: return
        if self.process is not None: self.stop()
        self.directory.mkdir(parents=True,exist_ok=True)
        self.ready_path=self.directory/f"worker-{self.node['node_id']}.stderr.log"
        self.log=self.ready_path.open('wb')
        self.process=subprocess.Popen([str(BIN_DIR/'hrkv-worker'),'serve','--config',str(self.config_path),
            '--workers',str(self.map_path),'--node-id',str(self.node['node_id']),'--project-root',str(ROOT),
            '--log',str(self.directory/f"worker-{self.node['node_id']}.jsonl")],stdout=self.log,stderr=self.log,
            stdin=subprocess.DEVNULL,start_new_session=True)
        deadline=time.monotonic()+10
        while time.monotonic()<deadline:
            if self.process.poll() is not None:
                error=self.ready_path.read_text()[:1000]; self.stop()
                raise RuntimeError('Worker failed: '+error)
            for line in self.ready_path.read_text().splitlines():
                try:
                    import json
                    event=json.loads(line)
                except ValueError: continue
                if event.get('event')=='WORKER_READY' and event.get('node_id')==self.node['node_id']:
                    if event.get('wire_format')!='hrkv-binary-v2':
                        self.stop(); raise RuntimeError('Rebuild worker: hrkv-binary-v2 is required')
                    if event.get('pipeline_protocol')!='parallel-scoped-v1':
                        self.stop(); raise RuntimeError('Rebuild worker: parallel-scoped-v1 is required')
                    self.ready=event; return
            time.sleep(.02)
        self.stop(); raise TimeoutError('Worker did not become ready')

    def stop(self):
        if self.process is not None:
            if self.process.poll() is None:
                self.process.terminate()
                try: self.process.wait(timeout=5)
                except subprocess.TimeoutExpired: self.process.kill(); self.process.wait(timeout=5)
            self.log.close(); self.process=None


def owned_pid(directory,node,config_path,map_path):
    path=directory/f"worker-{node['node_id']}.pid"
    if not path.exists(): return None
    pid=int(path.read_text()); proc=Path(f'/proc/{pid}')
    if pid<=1: raise RuntimeError('Invalid owned worker PID')
    if not proc.exists(): return None
    try:
        if proc.joinpath('stat').read_text().split(')',1)[1].strip().split()[0]=='Z': return None
        args=proc.joinpath('cmdline').read_bytes().rstrip(b'\0').split(b'\0')
        executable=os.readlink(proc/'exe')
        # Rebuilding/replacing a running executable leaves the old inode alive.
        # Linux appends this suffix to /proc/PID/exe; the project path and exact
        # serve options must still match before the process can be managed.
        if executable.endswith(' (deleted)'):
            executable=executable[:-len(' (deleted)')]
        expected=(BIN_DIR/'hrkv-worker').resolve()

        def reject(reason):
            raise RuntimeError(
                f"PID is not the owned worker (node={node['node_id']}, pid={pid}): "
                f'{reason}; no stop signal was sent'
            )

        if Path(executable).resolve()!=expected:
            reject(f'executable mismatch: actual={executable!r}, expected={str(expected)!r}')
        if args[1:2]!=[b'serve'] or (len(args)-2)%2:
            reject('expected serve followed by option/value pairs')
        options=dict(zip(args[2::2],args[3::2]))
        allowed={b'--config',b'--workers',b'--node-id',b'--project-root',b'--log',b'--listen-host'}
        if len(options)!=(len(args)-2)//2 or not set(options)<=allowed:
            reject('duplicate or unknown worker options')
        for name,value in ((b'--config',os.fsencode(config_path)),
                           (b'--workers',os.fsencode(map_path)),
                           (b'--node-id',str(node['node_id']).encode())):
            if options.get(name)!=value:
                reject(f'{name.decode()} does not match the requested worker')
    except FileNotFoundError: return None
    return pid


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command', choices=['prepare', 'start', 'stop', 'status'])
    parser.add_argument('--config', type=Path, default=ROOT / 'configs/local.json')
    parser.add_argument('--workers', type=Path, default=ROOT / 'runtime/local/workers.json')
    parser.add_argument('--base-port', type=int, default=13111)
    args = parser.parse_args()
    config_path = args.config.resolve()
    config = load(config_path)
    if any(node['host'] != '127.0.0.1' for node in config['nodes']):
        raise ValueError('The local worker manager requires loopback endpoints')
    if args.command in ('prepare', 'start'):
        native = subprocess.run([str(BIN_DIR / 'hrkv-inspect'), 'check-config',
            '--config', str(config_path), '--project-root', str(ROOT)],
            capture_output=True, text=True, timeout=20)
        if native.returncode:
            raise ValueError('Configuration failed native validation')
    if not config['coding']['enabled'] or not config['grouping']['enabled']:
        raise ValueError('Workers require coding and fixed-length grouping')
    directory = ROOT / 'runtime/workers' / config['dataset_id']
    if directory.exists() and not (directory / 'owned-by-HRKV').is_file():
        raise RuntimeError('Unowned worker directory')
    if not directory.exists() and args.command in ('prepare', 'start'):
        directory.mkdir(parents=True)
        (directory / 'owned-by-HRKV').write_text('owned HRKV workers\n')
    map_path = args.workers.resolve()
    if not map_path.exists():
        if args.command not in ('prepare', 'start'):
            print('{"workers": [], "running": 0}')
            return
        settings = worker_map(config, base_port=args.base_port)
        validate_map(config, settings)
        map_path.parent.mkdir(parents=True, exist_ok=True)
        save(map_path, settings)
    settings = load(map_path)
    validate_map(config, settings)
    if args.command == 'prepare':
        import json
        print(json.dumps(dict(config=str(config_path), workers=str(map_path))))
        return
    nodes = []
    for node in settings['workers']:
        pid = owned_pid(directory, node, config_path, map_path)
        if args.command == 'start' and pid is None:
            with socket.socket() as probe:
                probe.settimeout(.3)
                if probe.connect_ex((node['host'], node['port'])) == 0:
                    raise RuntimeError('Worker port occupied by an unowned listener')
            process = WorkerProcess(config_path, map_path, node, directory)
            try:
                process.start()
            except BaseException:
                process.stop()
                raise
            pid = process.process.pid
            (directory / f"worker-{node['node_id']}.pid").write_text(str(pid) + '\n')
            process.log.close()
        if args.command == 'stop' and pid is not None:
            os.kill(pid, signal.SIGTERM)
            deadline = time.monotonic() + 6
            while owned_pid(directory, node, config_path, map_path) and time.monotonic() < deadline:
                time.sleep(.05)
            if owned_pid(directory, node, config_path, map_path):
                raise TimeoutError('Owned worker failed to stop')
            pid = None
        nodes.append(dict(node_id=node['node_id'], port=node['port'], running=bool(pid), pid=pid))
    import json
    print(json.dumps(dict(command=args.command, workers=str(map_path), nodes=nodes)))


if __name__ == '__main__':
    main()
