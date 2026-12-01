import base64
import json
from pathlib import Path
import socket
import sys
import threading
import unittest

sys.path.insert(0, str(Path(__file__).resolve().parents[1] / 'tools'))
import kv


class ObjectClientTests(unittest.TestCase):
    def setUp(self):
        self.config = dict(dataset_id='1' * 32, objects=dict(max_table_bytes=128, max_key_bytes=1024),
                           grouping=dict(value_bytes=4))

    def test_updates_preserve_binary_identity_and_value(self):
        message = kv.request(self.config, 'update', b't\x00', b'k\xff', b'\x00\xff\x00\x01')
        self.assertEqual(message['op'], 'UPDATE')
        for field, expected in [('table_b64', b't\x00'), ('key_b64', b'k\xff'), ('value_b64', b'\x00\xff\x00\x01')]:
            self.assertEqual(base64.b64decode(message[field]), expected)

    def test_read_and_delete_have_no_payload(self):
        for operation, name in [('get', 'READ'), ('delete', 'DELETE')]:
            message = kv.request(self.config, operation, b't', b'k')
            self.assertEqual(message['op'], name)
            self.assertNotIn('value_b64', message)
        with self.assertRaises(ValueError):
            kv.request(self.config, 'delete', b't', b'k', b'abcd')

    def test_invalid_update_is_rejected_before_io(self):
        for value in (None, b'', b'abc', b'abcde'):
            with self.assertRaises(ValueError):
                kv.request(self.config, 'update', b't', b'k', value)

    def test_socket_response_is_bound_to_request(self):
        listener = socket.socket()
        listener.bind(('127.0.0.1', 0))
        listener.listen(1)
        listener.settimeout(5)
        message = kv.request(self.config, 'delete', b't', b'k')
        port = listener.getsockname()[1]
        def serve():
            with listener, listener.accept()[0] as connection:
                with connection.makefile('rb') as stream:
                    incoming = json.loads(stream.readline())
                reply = dict(status='OK', op=incoming['op'], request_id=incoming['request_id'])
                connection.sendall((json.dumps(reply) + '\n').encode())
        worker = threading.Thread(target=serve, daemon=True)
        worker.start()
        try:
            self.assertEqual(kv.send(message, port=port)['status'], 'OK')
        finally:
            worker.join(timeout=3)


if __name__ == '__main__':
    unittest.main()
