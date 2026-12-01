#!/usr/bin/env python3
"""Manage only the owned loopback Memcached instances for encoding experiments."""
import argparse
import json
import os
from pathlib import Path
import signal
import socket
import subprocess
import time
from local_memcached import binary
from trace_common import ROOT,load
from verify_backend import cache

BASE=ROOT/'runtime/encoding-memcached'

def owned():
    if not (BASE/'owned-by-HRKV').is_file(): raise RuntimeError('Unowned encoding instance directory')

def process(node):
    owned(); path=BASE/f"node-{node['id']}.pid"
    if not path.exists(): return None
    pid=int(path.read_text()); proc=Path(f'/proc/{pid}')
    if pid<=1: raise RuntimeError('Invalid instance PID')
    if not proc.exists(): return None
    try:
        if proc.joinpath('stat').read_text().split(')',1)[1].strip().split()[0]=='Z': return None
        command=proc.joinpath('cmdline').read_bytes().split(b'\0')
        if proc.joinpath('exe').resolve()!=binary() or str(path).encode() not in command or str(node['memcached_port']).encode() not in command:
            raise RuntimeError('Encoding PID does not match owned executable/port/pidfile')
    except FileNotFoundError: return None
    return pid

def status(config,node):
    pid=process(node) if BASE.exists() else None
    result=dict(node_id=node['id'],port=node['memcached_port'],running=bool(pid),pid=pid)
    if pid:
        stats=cache(config,node,b'stats')
        if int(stats['pid'])!=pid: raise RuntimeError('Encoding listener PID differs from pidfile')
        result['version']=stats['version']
        settings=cache(config,node,b'stats settings')
        result['max_item_bytes']=int(settings['item_size_max'])
        result['memory_mib']=int(settings['maxbytes'])//1048576
    return result

def start(config):
    if not BASE.exists():
        BASE.mkdir(parents=True,mode=0o700); (BASE/'owned-by-HRKV').write_text('owned encoding experiment caches\n')
    owned()
    for node in config['nodes']:
        if node['host']!='127.0.0.1': raise ValueError('Local cluster requires loopback endpoints')
        if process(node):
            current=status(config,node)
            if current['max_item_bytes']!=config['memcached']['max_item_bytes'] or current['memory_mib']!=config['memcached']['memory_mib_per_node']:
                raise RuntimeError(f"Node {node['id']} cache settings differ from this dataset config; explicitly reconfigure the existing instances before loading it")
            continue
        with socket.socket() as probe:
            probe.settimeout(.3)
            if probe.connect_ex((node['host'],node['memcached_port']))==0: raise RuntimeError('Port occupied by unowned cache')
        path=BASE/f"node-{node['id']}.pid"
        with (BASE/f"node-{node['id']}.log").open('ab') as log:
            command=[str(binary()),'-d','-P',str(path),'-l',node['host'],'-p',str(node['memcached_port']),
                '-U','0','-B','ascii','-m',str(config['memcached']['memory_mib_per_node']),
                '-I',str(config['memcached']['max_item_bytes']),'-t','2','-F']
            result=subprocess.run(command,stdout=log,stderr=log,timeout=10)
        if result.returncode: raise RuntimeError('Owned encoding cache could not start')
        deadline=time.monotonic()+10
        while time.monotonic()<deadline:
            try:
                if status(config,node)['running']: break
            except OSError: pass
            time.sleep(.05)
        else: raise TimeoutError('Encoding cache startup deadline')

def stop(config):
    if not BASE.exists(): return
    for node in config['nodes']:
        pid=process(node)
        if not pid: continue
        os.kill(pid,signal.SIGTERM)
        deadline=time.monotonic()+8
        while process(node) and time.monotonic()<deadline: time.sleep(.05)
        if process(node): raise TimeoutError('Owned encoding cache still stopping')

def main():
    parser=argparse.ArgumentParser(description=__doc__)
    parser.add_argument('command',choices=['start','stop','status'])
    parser.add_argument('--config',type=Path,default=ROOT/'configs/local.json')
    args=parser.parse_args(); config=load(args.config)
    if args.command=='start': start(config)
    if args.command=='stop': stop(config)
    print(json.dumps(dict(command=args.command,nodes=[status(config,n) for n in config['nodes']])))
if __name__=='__main__': main()
