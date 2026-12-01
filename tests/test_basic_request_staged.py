"""Focused native-client check for protected writes followed by clean reads."""

import base64
import importlib.util
import json
import os
from pathlib import Path
import socket
import struct
import subprocess
import tempfile
import threading
import unittest


ROOT = Path(__file__).resolve().parents[1]
CLIENT = Path(os.environ.get("HRKV_BIN_DIR", ROOT / "build")) / "hrkv-basic-client"
LAUNCHER = ROOT / "tools/benchmark.py"
SPEC = importlib.util.spec_from_file_location("basic_request_native_campaign", LAUNCHER)
campaign = importlib.util.module_from_spec(SPEC)
SPEC.loader.exec_module(campaign)


class FakeCoordinator:
    def __init__(self):
        self.listener = socket.socket()
        self.listener.bind(("127.0.0.1", 0))
        self.listener.listen(1)
        self.port = self.listener.getsockname()[1]
        self.events = []
        self.error = None
        self.objects = {}
        self.inserts = self.reads = self.protected = 0
        self.cache_sets = self.cache_gets = 0

    def stats(self):
        return dict(status="OK", mode="Rep3", insert_ok=self.inserts,
                    read_ok=self.reads, cache_set_commands=self.cache_sets,
                    cache_get_commands=self.cache_gets, protection_processing_ns=0,
                    protected_objects=self.protected, parity_items=0,
                    replica_items=2 * self.protected, metadata_items=0,
                    filler_items=0, groups=0, full_data_blocks=0, full_groups=0,
                    pending_tasks=self.inserts - self.protected, background_error=None)

    def reply(self, request):
        op = request["op"]
        table = base64.b64decode(request.get("table_b64", "")).decode()
        self.events.append((op, table))
        if op == "DRAIN":
            self.cache_sets += 2 * (self.inserts - self.protected)
            self.protected = self.inserts
            return {**self.stats(), "op": op}
        if op == "STATS":
            return self.stats()
        if op == "VERIFY":
            return dict(op=op, status="OK", verified=0, sample_count=0)
        if op == "CLEANUP":
            return dict(op=op, status="OK", expected=len(self.objects),
                        deleted=len(self.objects))
        if op == "STOP":
            return dict(op=op, status="OK")
        key = (table, request["key_b64"])
        if op == "INSERT":
            self.objects[key] = request["value_b64"]
            self.inserts += 1
            self.cache_sets += 1
            return dict(op=op, status="OK", request_id=request["request_id"],
                        elapsed_us=10)
        if op == "READ" and key in self.objects:
            self.reads += 1
            self.cache_gets += 1
            return dict(op=op, status="OK", request_id=request["request_id"],
                        source="CACHE", value_b64=self.objects[key], elapsed_us=10)
        raise AssertionError(f"unexpected request: {request}")

    def serve(self):
        try:
            with self.listener, self.listener.accept()[0] as connection:
                with connection.makefile("rwb") as stream:
                    for line in stream:
                        request = json.loads(line)
                        stream.write((json.dumps(self.reply(request)) + "\n").encode())
                        stream.flush()
                        if request["op"] == "STOP":
                            break
        except Exception as error:
            self.error = error


class StagedRequestTests(unittest.TestCase):
    def test_pure_workload_traces_are_unchanged(self):
        for workload in ("W100", "R100"):
            with self.subTest(workload=workload):
                self.assertEqual(
                    campaign.trace(workload, 20, 1, 12345, "writes-then-reads"),
                    campaign.trace(workload, 20, 1, 12345, "interleaved"),
                )

    def test_staged_trace_targets_written_objects(self):
        for workload, expected_writes in (("W50R50", 10), ("W95R5", 19)):
            with self.subTest(workload=workload):
                first = campaign.trace(workload, 20, 1, 12345, "writes-then-reads")
                second = campaign.trace(workload, 20, 1, 12345, "writes-then-reads")
                self.assertEqual(first, second)
                operations, targets, writes, reads, _ = first
                self.assertEqual((writes, reads), (expected_writes, 20 - expected_writes))
                self.assertEqual(sum(operations), reads)
                self.assertTrue(all(0 <= target < writes
                                    for op, target in zip(operations, targets) if op))
                with tempfile.TemporaryDirectory() as temporary:
                    first_path, identity = campaign.trace_file(
                        Path(temporary), workload, 256, 20, 12345, "writes-then-reads")
                    second_path, second_identity = campaign.trace_file(
                        Path(temporary), workload, 256, 20, 12345, "writes-then-reads")
                    self.assertEqual(first_path, second_path)
                    self.assertEqual(identity, second_identity)
                    self.assertEqual(identity["read_target_pool"], "measured_writes")
                    self.assertEqual(identity["phase_order"], "writes-then-reads")

    def exercise_native(self, workload, expected_writes):
        server = FakeCoordinator()
        thread = threading.Thread(target=server.serve, daemon=True)
        thread.start()
        with tempfile.TemporaryDirectory() as temporary:
            trace = Path(temporary) / "trace.bin"
            operations, targets, writes, reads, _ = campaign.trace(
                workload, 20, 1, 12345, "writes-then-reads")
            self.assertEqual(writes, expected_writes)
            trace.write_bytes(b"".join(struct.pack(">BI", op, index)
                                       for op, index in zip(operations, targets)))
            output = Path(temporary) / "result.json"
            completed = subprocess.run([
                str(CLIENT), "--host", "127.0.0.1", "--port", str(server.port),
                "--dataset-id", "1" * 32, "--run-id", "2" * 32,
                "--trace", str(trace), "--output", str(output),
                "--value-bytes", "256", "--count", "20", "--read-seeds", str(reads),
                "--phase-order", "writes-then-reads", "--timeout-seconds", "10",
            ], capture_output=True, text=True, timeout=20)
            thread.join(timeout=5)
            self.assertIsNone(server.error)
            self.assertEqual(completed.returncode, 0, completed.stderr)
            result = json.loads(output.read_text())
            self.assertEqual(result["phase_order"], "writes-then-reads")
            self.assertEqual((result["write_count"], result["read_count"]), (writes, reads))
            self.assertEqual(result["read_seed_objects"], 0)
            self.assertAlmostEqual(result["write_protection_latency_mean_us"],
                                   result["write_phase_elapsed_seconds"] * 1e6 / writes,
                                   places=4)
            self.assertAlmostEqual(result["read_latency_mean_us"],
                                   result["read_phase_elapsed_seconds"] * 1e6 / reads,
                                   places=4)
            self.assertGreaterEqual(result["elapsed_seconds"],
                                    result["write_phase_elapsed_seconds"]
                                    + result["read_phase_elapsed_seconds"])
            self.assertAlmostEqual(result["throughput_ops_s"],
                                   20 / result["elapsed_seconds"], places=4)
            measured_writes = [i for i, event in enumerate(server.events)
                               if event == ("INSERT", "basic-write")]
            first_verify = next(i for i, event in enumerate(server.events)
                                if event[0] == "VERIFY")
            measured_reads = [i for i, event in enumerate(server.events)
                              if i < first_verify and event == ("READ", "basic-write")]
            self.assertEqual(len(measured_writes), writes)
            self.assertEqual(len(measured_reads), reads)
            self.assertFalse(any(event == ("INSERT", "basic-seed") for event in server.events))
            self.assertLess(max(measured_writes), min(measured_reads))
            self.assertTrue(any(event[0] == "DRAIN" for event in
                                server.events[max(measured_writes) + 1:min(measured_reads)]))

    @unittest.skipUnless(CLIENT.is_file() and os.name != "nt", "Linux native client required")
    def test_w50r50_protects_writes_before_reads(self):
        self.exercise_native("W50R50", 10)

    @unittest.skipUnless(CLIENT.is_file() and os.name != "nt", "Linux native client required")
    def test_w95r5_protects_writes_before_reads(self):
        self.exercise_native("W95R5", 19)


if __name__ == "__main__":
    unittest.main()
