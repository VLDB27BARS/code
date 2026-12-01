"""Independent Memcached probes; no database reads are involved."""
from contextlib import contextmanager
import socket
import time


_cache_pool = None


@contextmanager
def persistent_cache_connections():
    """Bound one verification process to at most one socket per cache endpoint."""
    global _cache_pool
    if _cache_pool is not None:
        raise RuntimeError('A verification connection pool is already active')
    _cache_pool = {}
    try:
        yield
    finally:
        for sock, stream in _cache_pool.values():
            stream.close()
            sock.close()
        _cache_pool = None


@contextmanager
def cache_stream(node):
    endpoint = (node['host'], node['memcached_port'])
    if _cache_pool is None:
        with socket.create_connection(endpoint, timeout=3) as sock:
            sock.settimeout(3)
            with sock.makefile('rb') as stream:
                yield sock, stream
        return
    if endpoint not in _cache_pool:
        sock = socket.create_connection(endpoint, timeout=3)
        sock.settimeout(3)
        _cache_pool[endpoint] = (sock, sock.makefile('rb'))
    try:
        yield _cache_pool[endpoint]
    except BaseException:
        sock, stream = _cache_pool.pop(endpoint)
        stream.close()
        sock.close()
        raise


def cache(config, node, command, key=None):
    with cache_stream(node) as (sock, stream):
        sock.sendall(command + b'\r\n')
        if key is not None:
            header = stream.readline(4096)
            if header == b'END\r\n': return None
            parts = header.rstrip(b'\r\n').split(b' ')
            if len(parts) != 4 or parts[:3] != [b'VALUE', key.encode('ascii'), b'0']:
                raise ValueError('Malformed independent Memcached GET response')
            if not parts[3].isdigit(): raise ValueError('Invalid cache value length')
            size = int(parts[3])
            if size > config['memcached']['max_item_bytes']: raise ValueError('Oversized cache item')
            value = stream.read(size)
            if len(value) != size or stream.read(2) != b'\r\n' or stream.readline(4096) != b'END\r\n':
                raise ValueError('Incomplete independent cache response')
            return value
        stats = {}
        for _ in range(10000):
            line = stream.readline(16384)
            if line == b'END\r\n': return stats
            parts = line.rstrip(b'\r\n').split(b' ', 2)
            if len(parts) != 3 or parts[0] != b'STAT': raise ValueError('Malformed cache statistics')
            name = parts[1].decode('ascii')
            if name in stats: raise ValueError('Duplicate cache statistic')
            stats[name] = parts[2].decode('ascii')
        raise ValueError('Cache statistics exceeded limit')


def statistics(config):
    report = {'captured_unix_ns': time.time_ns(), 'memcached': []}
    for node in config['nodes']:
        entry = {'node_id': node['id']}
        try:
            entry.update(status='OK', stats=cache(config, node, b'stats'), settings=cache(config, node, b'stats settings'))
        except (OSError, ValueError) as error:
            entry.update(status='UNAVAILABLE', error=str(error))
        report['memcached'].append(entry)
    return report
