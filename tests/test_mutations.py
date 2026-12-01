"""Versioned mutations against the native coordinator and private cache fixtures."""
import base64
from contextlib import ExitStack, contextmanager
import json
import os
from pathlib import Path
import select
import socket
import socketserver
import subprocess
import sys
import tempfile
import threading
import time
import unittest
import uuid

ROOT = Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT / 'tools'))
from codec_reference import encode, generator, weighted_sum
from coding_layout import block_index
from trace_common import key_digest

BINARY = Path(os.environ.get('HRKV_BIN_DIR', ROOT / 'build')) / 'hrkv-basic-coordinator'
VALUE_BYTES = BLOCK_BYTES = 64


class CacheHandler(socketserver.StreamRequestHandler):
    def handle(self):
        try:
            while True:
                line = self.rfile.readline(16384)
                if not line:
                    return
                fields = line.rstrip(b'\r\n').split()
                if fields[0] == b'set' and len(fields) == 5:
                    length = int(fields[4])
                    if not 0 <= length <= 16 * 1024 * 1024:
                        raise ValueError('invalid fixture item length')
                    value = self.rfile.read(length)
                    if len(value) != length or self.rfile.read(2) != b'\r\n':
                        raise ValueError('truncated fixture SET')
                    with self.server.lock:
                        self.server.items[fields[1].decode('ascii')] = value
                    self.wfile.write(b'STORED\r\n')
                elif fields[0] == b'get' and len(fields) >= 2:
                    with self.server.lock:
                        values = [(key, self.server.items.get(key.decode('ascii'))) for key in fields[1:]]
                    for key, value in values:
                        if value is not None:
                            self.wfile.write(b'VALUE ' + key + b' 0 ' + str(len(value)).encode()
                                             + b'\r\n' + value + b'\r\n')
                    self.wfile.write(b'END\r\n')
                elif fields[0] == b'delete' and len(fields) == 2:
                    with self.server.lock:
                        present = self.server.items.pop(fields[1].decode('ascii'), None) is not None
                    self.wfile.write(b'DELETED\r\n' if present else b'NOT_FOUND\r\n')
                elif fields == [b'version']:
                    self.wfile.write(b'VERSION 1.6.99\r\n')
                else:
                    raise ValueError('unexpected fixture command')
                self.wfile.flush()
        except (BrokenPipeError, ConnectionResetError):
            pass
        except Exception as error:
            with self.server.lock:
                self.server.errors.append(str(error))


class CacheServer(socketserver.ThreadingTCPServer):
    allow_reuse_address = True
    daemon_threads = True
    block_on_close = False

    def __init__(self):
        self.items = {}
        self.errors = []
        self.lock = threading.Lock()
        super().__init__(('127.0.0.1', 0), CacheHandler)

    def __enter__(self):
        self.thread = threading.Thread(target=self.serve_forever, kwargs={'poll_interval': 0.01}, daemon=True)
        self.thread.start()
        return self

    def __exit__(self, *_):
        self.shutdown()
        self.server_close()
        self.thread.join(timeout=2)

    def snapshot(self):
        with self.lock:
            return dict(self.items)


def command(cache, wire):
    with socket.create_connection(cache.server_address, timeout=5) as connection:
        connection.sendall(wire)
        with connection.makefile('rb') as stream:
            return stream.readline(16384)


@contextmanager
def coordinator(mode):
    with ExitStack() as stack:
        caches = [stack.enter_context(CacheServer()) for _ in range(36)]
        directory = Path(stack.enter_context(tempfile.TemporaryDirectory()))
        config = dict(format='hrkv-basic-request-cluster-v1', dataset_id=uuid.uuid4().hex,
            ring=dict(algorithm='sha256-u64be-v1', epoch=1, seed=42, virtual_nodes_per_node=128),
            nodes=[dict(id=i, role='active', host='127.0.0.1', memcached_port=server.server_address[1])
                   for i, server in enumerate(caches)], block_bytes=BLOCK_BYTES,
            memory_mib_per_instance=64, item_limit_bytes=16 * 1024 * 1024)
        path = directory / 'cluster.json'
        path.write_text(json.dumps(config), encoding='utf-8')
        with socket.socket() as port_probe:
            port_probe.bind(('127.0.0.1', 0))
            port = port_probe.getsockname()[1]
        def launch():
            return subprocess.Popen([str(BINARY), '--config', str(path), '--mode', mode,
                '--host', '127.0.0.1', '--port', str(port), '--value-bytes', str(VALUE_BYTES),
                '--output', str(directory / 'output')], stdout=subprocess.DEVNULL,
                stderr=subprocess.PIPE, text=True)

        def wait_ready(process):
            deadline = time.monotonic() + 15
            while True:
                if time.monotonic() >= deadline:
                    raise TimeoutError('native coordinator did not become ready')
                readable, _, _ = select.select([process.stderr], [], [], 0.1)
                if readable:
                    line = process.stderr.readline()
                    if not line:
                        raise RuntimeError('native coordinator exited before readiness')
                    event = json.loads(line)
                    if event.get('event') == 'BASIC_COORDINATOR_READY':
                        break
                    if event.get('status') != 'OK':
                        raise RuntimeError(str(event))
                if process.poll() is not None:
                    raise RuntimeError('native coordinator failed before readiness')

        process = launch()
        connection = stream = None
        try:
            wait_ready(process)
            with socket.create_connection(('127.0.0.1', port), timeout=10) as connection:
                connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                with connection.makefile('rwb') as stream:
                    def request(op, value=None, key=b'object'):
                        message = dict(op=op)
                        if op not in {'DRAIN', 'VERIFY', 'CLEANUP', 'STOP', 'STATS'}:
                            message.update(format_version=1, dataset_id=config['dataset_id'],
                                request_id=uuid.uuid4().hex, table_b64=base64.b64encode(b'mutations').decode(),
                                key_b64=base64.b64encode(key).decode())
                            if value is not None:
                                message['value_b64'] = base64.b64encode(value).decode()
                        stream.write(json.dumps(message).encode() + b'\n')
                        stream.flush()
                        line = stream.readline(1048576)
                        if not line:
                            raise RuntimeError('native coordinator closed before its response')
                        return json.loads(line)

                    def restart():
                        nonlocal process, connection, stream
                        # Abrupt termination leaves partial protection for the new
                        # coordinator to resume from its local metadata and cache.
                        stream.close()
                        connection.close()
                        process.kill()
                        process.wait(timeout=5)
                        process.stderr.close()
                        process = launch()
                        wait_ready(process)
                        connection = socket.create_connection(('127.0.0.1', port), timeout=10)
                        connection.setsockopt(socket.IPPROTO_TCP, socket.TCP_NODELAY, 1)
                        stream = connection.makefile('rwb')

                    request.restart = restart
                    request.metadata_path = directory / 'runtime' / 'basic' / config['dataset_id'] / mode / 'metadata.jsonl'
                    yield request, caches, config
                    reply = request('STOP')
                    if reply.get('status') != 'OK':
                        raise RuntimeError('native coordinator did not stop cleanly')
            if process.wait(timeout=15) != 0:
                raise RuntimeError('native coordinator failed during final drain')
            if any(cache.errors for cache in caches):
                raise RuntimeError('cache protocol fixture rejected a native command')
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=5)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)
            process.stderr.close()
            if stream is not None:
                stream.close()
            if connection is not None:
                connection.close()


class CacheFixtureTests(unittest.TestCase):
    def test_binary_multiget_and_delete(self):
        with CacheServer() as cache:
            value = b'a\x00b\r\nc'
            wire = b'set first 0 0 ' + str(len(value)).encode() + b'\r\n' + value + b'\r\n'
            self.assertEqual(command(cache, wire), b'STORED\r\n')
            with socket.create_connection(cache.server_address, timeout=5) as connection:
                connection.sendall(b'get missing first\r\n')
                with connection.makefile('rb') as stream:
                    self.assertEqual(stream.readline(), b'VALUE first 0 6\r\n')
                    self.assertEqual(stream.read(8), value + b'\r\n')
                    self.assertEqual(stream.readline(), b'END\r\n')
            self.assertEqual(command(cache, b'delete first\r\n'), b'DELETED\r\n')
            self.assertEqual(command(cache, b'delete first\r\n'), b'NOT_FOUND\r\n')
            self.assertEqual(cache.snapshot(), {})
            self.assertEqual(cache.errors, [])

    def test_cache_instances_keep_separate_items(self):
        with CacheServer() as first, CacheServer() as second:
            self.assertNotEqual(first.server_address[1], second.server_address[1])
            self.assertEqual(command(first, b'set same 0 0 1\r\na\r\n'), b'STORED\r\n')
            self.assertEqual(command(second, b'set same 0 0 1\r\nb\r\n'), b'STORED\r\n')
            self.assertEqual(first.snapshot()['same'], b'a')
            self.assertEqual(second.snapshot()['same'], b'b')


@unittest.skipUnless(sys.platform.startswith('linux') and BINARY.is_file(), 'Linux native coordinator required')
class NativeMutationTests(unittest.TestCase):
    def assert_retained(self, caches, previous):
        for cache, items in zip(caches, previous):
            current = cache.snapshot()
            for key, value in items.items():
                self.assertEqual(current.get(key), value, 'an earlier version or its protection was changed')

    def assert_parity(self, caches):
        snapshots = [cache.snapshot() for cache in caches]
        for items in snapshots:
            for key, value in items.items():
                if not key.startswith('hrkvbench:m:'):
                    continue
                manifest = json.loads(value)
                data = []
                for block in manifest['data_blocks']:
                    values = snapshots[block['node_id']]
                    payload = b''.join(values[item] for item in block['object_keys'])
                    data.append(payload.ljust(manifest['block_bytes'], b'\0'))
                if manifest['system'] == 'RS':
                    parity = [weighted_sum(coefficients, data) for coefficients in generator(4, 2)[4:]]
                    expected = {(0, 4 + i): value for i, value in enumerate(parity)}
                else:
                    parameters = dict(k1=4, m1=2, k2=2, m2=2, chunk_bytes=manifest['block_bytes'],
                                      layout='hierarchical_data_only_v1')
                    values = encode(data, parameters)
                    expected = {(block['row'], block['column']): values[block_index(parameters, block)]
                                for block in manifest['parity_blocks']}
                for block in manifest['parity_blocks']:
                    self.assertEqual(snapshots[block['node_id']][block['key']],
                                     expected[block['row'], block['column']])

    def exercise(self, mode):
        values = [bytes([i]) * VALUE_BYTES for i in (1, 2, 3)]
        with coordinator(mode) as (request, caches, config):
            first = request('INSERT', values[0])
            self.assertEqual((first['status'], first['object_version']), ('OK', 1))
            self.assertEqual(request('DRAIN')['status'], 'OK')
            initial = [cache.snapshot() for cache in caches]
            self.assert_parity(caches)
            self.assertEqual(request('INSERT', values[1])['status'], 'ALREADY_EXISTS')

            update = request('UPDATE', values[1])
            self.assertEqual((update['status'], update['object_version']), ('OK', 2))
            read = request('READ')
            self.assertEqual((read['status'], read['object_version']), ('OK', 2))
            self.assertEqual(base64.b64decode(read['value_b64']), values[1])
            self.assertEqual(request('DRAIN')['status'], 'OK')
            self.assert_retained(caches, initial)
            self.assert_parity(caches)

            self.assertEqual(request('UPDATE', values[1], key=b'missing')['status'], 'NOT_FOUND')
            self.assertEqual(request('DELETE')['status'], 'OK')
            self.assertEqual(request('READ')['status'], 'NOT_FOUND')
            self.assertEqual(request('DELETE')['status'], 'NOT_FOUND')
            self.assertEqual(request('UPDATE', values[1])['status'], 'NOT_FOUND')
            # Completing a stale repair writes an old key, never the current head.
            old_key = f"hrkv1:o:{config['dataset_id']}:{key_digest(b'mutations', b'object').hex()}:v1"
            old_cache = caches[first['node_id']]
            self.assertEqual(command(old_cache, b'delete ' + old_key.encode() + b'\r\n'), b'DELETED\r\n')
            wire = b'set ' + old_key.encode() + b' 0 0 64\r\n' + values[0] + b'\r\n'
            self.assertEqual(command(old_cache, wire), b'STORED\r\n')
            self.assertEqual(request('READ')['status'], 'NOT_FOUND')
            self.assert_retained(caches, initial)

            again = request('INSERT', values[2])
            self.assertEqual((again['status'], again['object_version']), ('OK', 3))
            self.assertEqual(request('DRAIN')['status'], 'OK')
            read = request('READ')
            self.assertEqual((read['status'], read['object_version']), ('OK', 3))
            self.assertEqual(base64.b64decode(read['value_b64']), values[2])
            self.assertEqual(request('VERIFY')['status'], 'OK')
            self.assert_parity(caches)
            self.assert_retained(caches, initial)
            self.assertEqual(request('DRAIN')['retained_versions'], 3)

            result = request('CLEANUP')
            self.assertEqual(result['status'], 'OK')
            self.assertEqual(result['expected'], result['deleted'])
            self.assertGreaterEqual(result['deleted'], 3)
            self.assertTrue(all(not cache.snapshot() for cache in caches))

    def test_ideal_mutations(self):
        self.exercise('Ideal')

    def test_rep3_mutations(self):
        self.exercise('Rep3')

    def test_rs_mutations_preserve_parity(self):
        self.exercise('RS')

    def test_hrkv_mutations_preserve_both_levels(self):
        self.exercise('HRKV')

    def test_missing_primary_recovers_without_database(self):
        value = bytes([127]) * VALUE_BYTES
        for mode in ('Rep3', 'RS', 'HRKV'):
            with self.subTest(mode=mode), coordinator(mode) as (request, caches, config):
                reply = request('INSERT', value)
                self.assertEqual(reply['status'], 'OK')
                self.assertEqual(request('DRAIN')['status'], 'OK')
                digest = key_digest(b'mutations', b'object').hex()
                internal = f"hrkv1:o:{config['dataset_id']}:{digest}:v1"
                self.assertEqual(command(caches[reply['node_id']], b'delete ' + internal.encode() + b'\r\n'),
                                 b'DELETED\r\n')
                recovered = request('READ')
                self.assertEqual((recovered['status'], recovered['source']), ('OK', 'DEGRADED'))
                self.assertEqual(base64.b64decode(recovered['value_b64']), value)
                normal = request('READ')
                self.assertEqual((normal['source'], normal['cache_refilled']), ('CACHE', False))
                events = [json.loads(line) for line in request.metadata_path.read_text().splitlines()]
                self.assertTrue(events)
                self.assertTrue(all('value_b64' not in event for event in events))

    def test_restart_resumes_protection_and_retains_deleted_versions(self):
        for mode in ('Ideal', 'Rep3', 'RS', 'HRKV'):
            with self.subTest(mode=mode), coordinator(mode) as (request, caches, config):
                self.assertEqual(request('INSERT', b'a' * VALUE_BYTES)['status'], 'OK')
                self.assertEqual(request('UPDATE', b'b' * VALUE_BYTES)['status'], 'OK')
                request.restart()
                self.assertEqual(request('DRAIN')['status'], 'OK')
                read = request('READ')
                self.assertEqual((read['status'], read['object_version']), ('OK', 2))
                self.assertEqual(base64.b64decode(read['value_b64']), b'b' * VALUE_BYTES)
                self.assertEqual(request('DRAIN')['retained_versions'], 2)
                self.assert_parity(caches)
                self.assertEqual(request('DELETE')['status'], 'OK')
                request.restart()
                self.assertEqual(request('READ')['status'], 'NOT_FOUND')
                self.assertEqual(request('INSERT', b'c' * VALUE_BYTES)['object_version'], 3)
                self.assertEqual(request('DRAIN')['status'], 'OK')
                self.assertEqual(request('CLEANUP')['status'], 'OK')
                self.assertTrue(all(not cache.snapshot() for cache in caches))


if __name__ == '__main__':
    unittest.main()
