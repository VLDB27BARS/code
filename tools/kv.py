#!/usr/bin/env python3
"""Send one object operation to the local basic-request coordinator."""
import argparse
import base64
import json
from pathlib import Path
import socket
import uuid

ROOT = Path(__file__).resolve().parents[1]
OPERATIONS = {'put': 'INSERT', 'get': 'READ', 'update': 'UPDATE', 'delete': 'DELETE'}


def request(config, operation, table, key, value=None):
    if operation not in OPERATIONS or not table or not key:
        raise ValueError('Choose put, get, update or delete with a nonempty table and key')
    if len(table) > config['objects']['max_table_bytes'] or len(key) > config['objects']['max_key_bytes']:
        raise ValueError('Table or key exceeds the configured size limit')
    writes = operation in ('put', 'update')
    if writes and (value is None or len(value) != config['grouping']['value_bytes']):
        raise ValueError(f"The configured object value must contain exactly {config['grouping']['value_bytes']} bytes")
    if not writes and value is not None:
        raise ValueError('get and delete do not take a value')
    result = dict(format_version=1, op=OPERATIONS[operation], dataset_id=config['dataset_id'],
                  request_id=uuid.uuid4().hex, table_b64=base64.b64encode(table).decode(),
                  key_b64=base64.b64encode(key).decode())
    if writes:
        result['value_b64'] = base64.b64encode(value).decode()
    return result


def send(message, host='127.0.0.1', port=14000, timeout=30):
    if host not in ('127.0.0.1', 'localhost') or not 1 <= port <= 65535:
        raise ValueError('Use a local coordinator and a valid TCP port')
    with socket.create_connection((host, port), timeout=timeout) as connection:
        connection.sendall((json.dumps(message) + '\n').encode())
        with connection.makefile('rb') as stream:
            line = stream.readline(1024 * 1024)
    if not line.endswith(b'\n'):
        raise RuntimeError('The coordinator returned an incomplete response')
    reply = json.loads(line)
    if reply.get('request_id') != message['request_id'] or reply.get('op') != message['op']:
        raise RuntimeError('Coordinator response does not match the request')
    return reply


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('operation', choices=tuple(OPERATIONS))
    parser.add_argument('key')
    parser.add_argument('--table', default='objects')
    parser.add_argument('--config', type=Path, default=ROOT / 'configs/local.json')
    parser.add_argument('--host', default='127.0.0.1')
    parser.add_argument('--port', type=int, default=14000)
    values = parser.add_mutually_exclusive_group()
    values.add_argument('--value', help='UTF-8 value of the configured byte length')
    values.add_argument('--value-file', type=Path, help='Read the complete binary value from this file')
    args = parser.parse_args()
    config = json.loads(args.config.read_text(encoding='utf-8'))
    value = args.value_file.read_bytes() if args.value_file else args.value.encode() if args.value is not None else None
    try:
        message = request(config, args.operation, args.table.encode(), args.key.encode(), value)
        reply = send(message, args.host, args.port)
    except (OSError, ValueError, RuntimeError) as error:
        parser.exit(1, str(error) + '\n')
    print(json.dumps(reply, ensure_ascii=False))
    return 0 if reply.get('status') == 'OK' else 1


if __name__ == '__main__':
    raise SystemExit(main())
