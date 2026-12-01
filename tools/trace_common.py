"""Byte-safe trace validation and independently implemented foundation routing."""
import base64
import binascii
import bisect
import hashlib
import json
import math
import os
from pathlib import Path
import re
import struct

ROOT = Path(__file__).resolve().parents[1]
BIN_DIR = Path(os.environ.get('HRKV_BIN_DIR', ROOT / 'build')).resolve()


def unique_object(pairs):
    result = {}
    for key, value in pairs:
        if key in result: raise ValueError('Duplicate JSON field: ' + key)
        result[key] = value
    return result


def loads(text):
    return json.loads(text, object_pairs_hook=unique_object,
                      parse_constant=lambda _: (_ for _ in ()).throw(ValueError('Non-finite JSON number')))


def load(path): return loads(Path(path).read_text(encoding='utf-8'))


def save(path, value):
    Path(path).write_text(json.dumps(value, indent=2, ensure_ascii=True, allow_nan=False) + '\n', encoding='utf-8')


def sha(path):
    h = hashlib.sha256()
    with Path(path).open('rb') as source:
        for block in iter(lambda: source.read(1024 * 1024), b''): h.update(block)
    return h.hexdigest()


def b64(value): return base64.b64encode(value).decode('ascii')


def decode(value):
    if not isinstance(value, str): raise ValueError('Base64 must be a string')
    try: raw = base64.b64decode(value, validate=True)
    except (ValueError, binascii.Error): raise ValueError('Invalid Base64') from None
    if b64(raw) != value: raise ValueError('Noncanonical Base64')
    return raw


def identifier(value):
    if not isinstance(value, str) or not re.fullmatch('[0-9a-f]{32}', value):
        raise ValueError('Identifier must contain 32 lowercase hexadecimal characters')
    return value


def validate(record, config, source=False):
    if not isinstance(record, dict): raise ValueError('Request must be a JSON object')
    common = {'format_version', 'op', 'table_b64', 'key_b64'}
    if not source: common |= {'dataset_id', 'request_id'}
    if record.get('op') == 'INSERT': required, optional = common | {'value_b64'}, set()
    elif record.get('op') == 'READ': required, optional = common, {'expected_value_b64'}
    else: raise ValueError('Only INSERT and READ are supported')
    if not required <= record.keys() or record.keys() - required - optional:
        raise ValueError('Missing or unknown request field')
    if type(record['format_version']) is not int or record['format_version'] != 1:
        raise ValueError('Unsupported format version')
    if not source:
        if identifier(record['dataset_id']) != config['dataset_id']: raise ValueError('Dataset mismatch')
        identifier(record['request_id'])
    for field, limit in [('table_b64', 'max_table_bytes'), ('key_b64', 'max_key_bytes'),
                         ('value_b64', 'max_value_bytes'), ('expected_value_b64', 'max_value_bytes')]:
        if field in record and not 1 <= len(decode(record[field])) <= config['objects'][limit]:
            raise ValueError('Byte length outside configured limit: ' + field)
    if record['op'] == 'INSERT' and config.get('grouping', {}).get('enabled', False):
        if len(decode(record['value_b64'])) != config['grouping']['value_bytes']:
            raise ValueError('Grouping requires fixed value_bytes')
    return record


def records(path, config, source=False):
    with Path(path).open('rb') as stream:
        number = 0
        while True:
            line = stream.readline(config['proxy']['max_line_bytes'] + 2)
            if not line: break
            number += 1
            if len(line.rstrip(b'\n')) > config['proxy']['max_line_bytes']:
                raise ValueError(f'{path}:{number}: line exceeds configured byte limit')
            try: record = validate(loads(line.decode('utf-8')), config, source)
            except (ValueError, UnicodeError, RecursionError) as error:
                raise ValueError(f'{path}:{number}: {error}') from None
            yield number, record


def identity(record): return decode(record['table_b64']), decode(record['key_b64'])


def key_digest(table, key):
    return hashlib.sha256(struct.pack('>I', len(table)) + table + struct.pack('>I', len(key)) + key).digest()


def request_digest(record):
    table, key = identity(record)
    value = decode(record['value_b64'])
    return hashlib.sha256(b'hrkv1:insert\0' + bytes.fromhex(record['dataset_id']) +
                          struct.pack('>I', len(table)) + table + struct.pack('>I', len(key)) + key +
                          struct.pack('>Q', len(value)) + value).hexdigest()


class Ring:
    def __init__(self, config):
        self.config = config
        ring = config['ring']
        self.seed = struct.pack('>Q', ring['seed'])
        self.tokens = sorted((int.from_bytes(hashlib.sha256(b'hrkv-ring-v1\0' + self.seed +
                             struct.pack('>II', node['id'], vnode)).digest()[:8], 'big'), node['id'], vnode)
                             for node in config['nodes'] if node['role'] == 'active'
                             for vnode in range(ring['virtual_nodes_per_node']))
        if not self.tokens: raise ValueError('Ring has no active node')

    def owner(self, digest):
        position = int.from_bytes(hashlib.sha256(b'hrkv-key-v1\0' + self.seed + digest).digest()[:8], 'big')
        index = bisect.bisect_left(self.tokens, (position, -1, -1))
        return self.tokens[index % len(self.tokens)][1]

    def internal_key(self, digest): return f"hrkv1:o:{self.config['dataset_id']}:{digest.hex()}:v1"


def percentiles(values):
    ordered = sorted(values)
    result = {f'p{p}': ordered[max(0, math.ceil(len(ordered) * p / 100) - 1)] if ordered else None
              for p in (50, 95, 99)}
    result.update(samples=len(ordered), mean_ns=sum(ordered) / len(ordered) if ordered else None)
    return result
