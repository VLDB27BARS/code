"""Binary worker framing for independent probes and integration relays.

Raw payloads are never embedded in the JSON metadata. All socket lengths are
validated before allocating payloads; this module does not change tc settings.
"""
import json
import struct
import re
from pathlib import Path
from trace_common import loads
from project_limits import MAX_WORKER_FRAME_BYTES, MAX_CHUNK_BYTES

HEADER = struct.Struct('!4sII')
MAGIC = b'HRK2'
COOPERATIVE_KEYS = tuple(re.findall(r'HRKV_WIRE_FIELD\("([^"]+)"\)',
    (Path(__file__).resolve().parents[1]/'src/cooperative_wire_fields.inc').read_text()))


def expand_cooperative(metadata):
    if set(metadata) != {'compact_cooperative', 'message'} or metadata['compact_cooperative'] != 3:
        raise ValueError('Cooperative compact envelope')
    def expand(value):
        if isinstance(value, list): return [expand(v) for v in value]
        if not isinstance(value, dict): return value
        result = {}
        for key, item in value.items():
            if key.startswith('@@'): key = key[1:]
            elif key.startswith('@'):
                digits = key[1:]
                if not digits.isascii() or not digits.isdecimal() or len(digits)>3:
                    raise ValueError('Cooperative compact key')
                index = int(digits)
                if str(index) != digits or index >= len(COOPERATIVE_KEYS): raise ValueError('Cooperative compact key')
                key = COOPERATIVE_KEYS[index]
            if key in result: raise ValueError('Duplicate cooperative field')
            result[key] = expand(item)
        return result
    return expand(metadata['message'])


def encode_frame(metadata, payload=b''):
    body = json.dumps(metadata, sort_keys=True, separators=(',', ':'), ensure_ascii=False).encode()
    if not body or len(payload) > MAX_CHUNK_BYTES or len(body) + len(payload) > MAX_WORKER_FRAME_BYTES:
        raise ValueError('Worker frame size')
    return HEADER.pack(MAGIC, len(body), len(payload)) + body + payload


def read_frame(sock):
    def exact(size):
        result = bytearray(size)
        view = memoryview(result)
        offset = 0
        while offset < size:
            count = sock.recv_into(view[offset:])
            if not count:
                raise EOFError('Worker frame ended')
            offset += count
        return bytes(result)

    header = exact(HEADER.size)
    magic, length, size = HEADER.unpack(header)
    if magic != MAGIC:
        raise ValueError('Worker requires hrkv-binary-v2')
    if not length or size > MAX_CHUNK_BYTES or length + size > MAX_WORKER_FRAME_BYTES:
        raise ValueError('Worker frame size')
    body = exact(length)
    metadata = loads(body.decode())
    if isinstance(metadata, dict) and 'compact_cooperative' in metadata:
        metadata = expand_cooperative(metadata)
    payload = exact(size)
    return header + body + payload, metadata, payload
