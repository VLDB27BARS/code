"""Local JSONL test/demo client for the standalone arithmetic executable."""

import base64
import json
import os
import selectors
import subprocess
import time
from pathlib import Path
from project_limits import MAX_CODEC_JSON_BYTES
from coding_layout import block_index


def b64(value):
    return base64.b64encode(value).decode("ascii")


def raw(value):
    return base64.b64decode(value, validate=True)


class CodecClient:
    def __init__(self, binary, journal=None):
        self.journal = Path(journal).open("x", encoding="utf-8") if journal else None
        self.process = subprocess.Popen([str(binary), "serve"], stdin=subprocess.PIPE,
                                        stdout=subprocess.PIPE, stderr=subprocess.PIPE)
        self.selector = selectors.DefaultSelector()
        self.selector.register(self.process.stdout, selectors.EVENT_READ)
        self.buffer = bytearray()
        self.calls = 0

    def __enter__(self):
        return self

    def __exit__(self, exception_type, exception, traceback):
        self.close(check_exit=exception_type is None)

    def close(self, check_exit=True):
        if self.process.stdin and not self.process.stdin.closed:
            self.process.stdin.close()
        try:
            self.process.wait(timeout=5)
        except subprocess.TimeoutExpired:
            self.process.kill()
            self.process.wait(timeout=5)
        self.selector.close()
        error = self.process.stderr.read().decode("utf-8", errors="replace")
        self.process.stdout.close()
        self.process.stderr.close()
        if self.journal:
            self.journal.close()
        if self.process.returncode and check_exit:
            raise RuntimeError(f"codec exited {self.process.returncode}: {error[:2000]}")

    def request_raw(self, line):
        self.calls += 1
        started = time.monotonic()
        self.process.stdin.write((line + "\n").encode())
        self.process.stdin.flush()
        deadline = started + 30
        while b"\n" not in self.buffer:
            if not self.selector.select(max(0, deadline-time.monotonic())):
                raise TimeoutError("standalone codec response deadline exceeded")
            chunk = os.read(self.process.stdout.fileno(), 65536)
            if not chunk:
                raise RuntimeError("standalone codec closed before response")
            self.buffer.extend(chunk)
            if len(self.buffer) > MAX_CODEC_JSON_BYTES:
                raise RuntimeError("standalone codec response exceeds limit")
        response_line, _, remainder = self.buffer.partition(b"\n")
        self.buffer = bytearray(remainder)
        response = json.loads(response_line)
        if self.journal:
            self.journal.write(json.dumps({"request_json": line, "response": response,
                                          "client_elapsed_seconds": time.monotonic()-started},
                                         ensure_ascii=True, separators=(",", ":")) + "\n")
            self.journal.flush()
        return response

    def request(self, request):
        return self.request_raw(json.dumps(request, separators=(",", ":")))

    def checked(self, request):
        response = self.request(request)
        if response.get("status") != "OK":
            raise RuntimeError(f"codec rejected request: {response}")
        return response


def decode_request(parameters, axis, target, helpers, survivors, offset, length, generation=1):
    return {"op": "DECODE", "parameters": parameters, "stripe_generation": generation,
            "axis": axis, "target": target, "offset_bytes": offset, "length_bytes": length,
            "helpers": [{"coordinate": c, "stripe_generation": generation, "offset_bytes": offset,
                         "value_b64": b64(survivors[block_index(parameters, c)][offset:offset+length])}
                        for c in helpers]}
