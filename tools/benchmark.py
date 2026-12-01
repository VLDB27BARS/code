#!/usr/bin/env python3
"""One local basic-request trial with protected writes followed by reads."""
import argparse
from array import array
import csv
import hashlib
import json
import os
from pathlib import Path
import random
import socket
import struct
import subprocess
import time
import uuid

ROOT = Path(__file__).resolve().parents[1]
MODES = ("Ideal", "Rep3", "RS", "HRKV")
WRITE_PERCENT = {"W100": 100, "W95R5": 95, "W50R50": 50, "R100": 0}


def save(path, data):
    Path(path).write_text(json.dumps(data, indent=2) + "\n", encoding="utf-8")


def digest(path):
    return hashlib.sha256(Path(path).read_bytes()).hexdigest()


def trace(workload, count, repetition, seed, phase_order="interleaved"):
    """Identical operation counts and targets for all four storage schemes."""
    if phase_order not in ("interleaved", "writes-then-reads"):
        raise ValueError("invalid phase order")
    if count <= 0 or workload not in WRITE_PERCENT or count * WRITE_PERCENT[workload] % 100:
        raise ValueError("request count must permit the exact workload ratio")
    writes = count * WRITE_PERCENT[workload] // 100
    reads = count - writes
    rng = random.Random(seed + repetition * 1009 + WRITE_PERCENT[workload])
    operations = bytearray([0]) * writes + bytearray([1]) * reads
    rng.shuffle(operations)
    targets = array("I")
    write_index = 0
    checksum = hashlib.sha256()
    pool = writes if phase_order == "writes-then-reads" and writes else reads
    for operation in operations:
        index = rng.randrange(pool) if operation else write_index
        if not operation:
            write_index += 1
        targets.append(index)
        checksum.update(struct.pack(">BI", operation, index))
    return operations, targets, writes, reads, checksum.hexdigest()


def trace_file(output, workload, size, count, seed, phase_order="interleaved"):
    directory = Path(output) / "traces"
    directory.mkdir(exist_ok=True)
    path = directory / f"{size}B-{workload}.bin"
    manifest = path.with_suffix(".json")
    operations, targets, writes, reads, checksum = trace(workload, count, 1, seed, phase_order)
    identity = dict(workload=workload, size=size, count=count, seed=seed,
                    phase_order=phase_order, writes=writes, reads=reads,
                    read_target_pool="none" if not reads else "measured_writes"
                    if phase_order == "writes-then-reads" and writes else "preloaded_seeds",
                    trace_sha256=checksum, file_sha256=checksum)
    if path.exists() or manifest.exists():
        if not path.is_file() or not manifest.is_file() or json.loads(manifest.read_text()) != identity:
            raise ValueError("existing trace configuration differs")
        if digest(path) != checksum:
            raise ValueError("existing trace is corrupted")
        return path, identity
    path.write_bytes(b"".join(struct.pack(">BI", op, index) for op, index in zip(operations, targets)))
    save(manifest, identity)
    return path, identity


def cluster_config(config, profile, block_bytes=None):
    """Translate the common local configuration to the native benchmark input."""
    with Path(profile).open(newline="", encoding="utf-8-sig") as stream:
        rows = list(csv.DictReader(stream))
    rates = {int(row["node_id"]): row for row in rows}
    nodes = config["nodes"]
    if len(rows) != 36 or len(nodes) != 36 or set(rates) != {n["id"] for n in nodes}:
        raise ValueError("the local benchmark requires the 36 configured instances")
    if any(n["host"] != "127.0.0.1" or rates[n["id"]]["host"] != n["host"] for n in nodes):
        raise ValueError("only loopback storage instances are supported")
    if len({n["memcached_port"] for n in nodes}) != len(nodes):
        raise ValueError("Memcached ports must be distinct")
    return dict(format="hrkv-basic-request-cluster-v1", dataset_id=config["dataset_id"],
                project_root=str(ROOT), mysql=config["mysql"],
                ring=config["ring"], nodes=[dict(n, up_mbps=int(rates[n["id"]]["up_mbps"]),
                down_mbps=int(rates[n["id"]]["down_mbps"])) for n in nodes],
                block_bytes=block_bytes or config["coding"]["chunk_bytes"],
                memory_mib_per_instance=config["memcached"]["memory_mib_per_node"],
                item_limit_bytes=config["memcached"]["max_item_bytes"],
                ec_configuration=[4, 2], hrkv_configuration=[4, 2, 2, 2])


def cache_snapshot(nodes):
    result = {}
    for node in nodes:
        with socket.create_connection((node["host"], node["memcached_port"]), timeout=3) as connection:
            connection.sendall(b"stats\r\n")
            with connection.makefile("rb") as stream:
                stats = {}
                while True:
                    line = stream.readline(16384)
                    if line == b"END\r\n":
                        break
                    fields = line.split()
                    if len(fields) != 3 or fields[0] != b"STAT":
                        raise RuntimeError("invalid Memcached stats response")
                    stats[fields[1].decode()] = fields[2].decode()
            result[str(node["id"])] = {field: int(stats[field]) for field in ("pid", "evictions")}
    return result


def wait_ready(process, log):
    deadline = time.monotonic() + 30
    while time.monotonic() < deadline:
        for line in log.read_text(encoding="utf-8", errors="replace").splitlines():
            try:
                event = json.loads(line)
            except ValueError:
                continue
            if event.get("event") == "BASIC_COORDINATOR_READY":
                return
        if process.poll() is not None:
            raise RuntimeError("coordinator failed; see " + str(log))
        time.sleep(0.05)
    raise TimeoutError("coordinator did not become ready")


def backup_environment(config):
    """Use the owned backup's credentials without requiring it to be online."""
    from local_mysql import BASE, environment
    env = environment()
    credentials = BASE / "credentials.json"
    if credentials.is_file():
        values = json.loads(credentials.read_text(encoding="utf-8"))
        env.setdefault(config["mysql"]["username_env"], values["username"])
        env.setdefault(config["mysql"]["password_env"], values["password"])
    return env


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--config", type=Path, default=ROOT / "configs/local.json")
    parser.add_argument("--profile", type=Path, default=ROOT / "configs/bandwidth/4x.csv")
    parser.add_argument("--mode", choices=MODES, default="HRKV")
    parser.add_argument("--workload", choices=tuple(WRITE_PERCENT), default="W100")
    parser.add_argument("--requests", type=int, default=2000)
    parser.add_argument("--value-bytes", type=int, choices=(256, 512, 1024), default=1024)
    parser.add_argument("--block-bytes", type=int)
    parser.add_argument("--seed", type=int, default=20261117)
    parser.add_argument("--bin-dir", type=Path, default=Path(os.environ.get("HRKV_BIN_DIR", ROOT / "build")))
    parser.add_argument("--output", type=Path)
    args = parser.parse_args()
    if os.name != "posix":
        parser.error("the native programs run on Linux")
    trace(args.workload, args.requests, 1, args.seed, "writes-then-reads")
    config = cluster_config(json.loads(args.config.read_text()), args.profile, args.block_bytes)
    if config["block_bytes"] % args.value_bytes:
        parser.error("block size must be divisible by value size")
    binaries = {"coordinator": args.bin_dir / "hrkv-basic-coordinator", "client": args.bin_dir / "hrkv-basic-client"}
    for name, binary in binaries.items():
        if not binary.is_file():
            parser.error(f"missing {name}: {binary}")
    output = args.output or ROOT / "results/basic" / uuid.uuid4().hex
    output.mkdir(parents=True, exist_ok=False)
    run_id = uuid.uuid4().hex
    config["dataset_id"] = run_id
    config_path = output / "cluster.json"
    save(config_path, config)
    path, identity = trace_file(output, args.workload, args.value_bytes, args.requests, args.seed, "writes-then-reads")
    before = cache_snapshot(config["nodes"])
    with socket.socket() as listener:
        listener.bind(("127.0.0.1", 0))
        port = listener.getsockname()[1]
    log = output / "coordinator.log"
    with log.open("w") as stderr, (output / "coordinator.stdout").open("w") as stdout:
        process = subprocess.Popen([str(binaries["coordinator"]), "--config", str(config_path),
            "--mode", args.mode, "--host", "127.0.0.1", "--port", str(port),
            "--value-bytes", str(args.value_bytes), "--output", str(output / "coordinator")],
            stderr=stderr, stdout=stdout, env=backup_environment(config))
        try:
            wait_ready(process, log)
            command = [str(binaries["client"]), "--host", "127.0.0.1", "--port", str(port),
                "--dataset-id", run_id, "--run-id", run_id, "--trace", str(path),
                "--output", str(output / "result.json"), "--value-bytes", str(args.value_bytes),
                "--count", str(args.requests), "--read-seeds", str(identity["reads"]),
                "--phase-order", "writes-then-reads", "--timeout-seconds", "1800"]
            with (output / "client.stdout").open("w") as out, (output / "client.log").open("w") as err:
                result = subprocess.run(command, stdout=out, stderr=err, timeout=1900)
            if result.returncode or process.wait(timeout=30):
                raise RuntimeError("native request trial failed; see " + str(output))
        finally:
            if process.poll() is None:
                process.terminate()
                try:
                    process.wait(timeout=10)
                except subprocess.TimeoutExpired:
                    process.kill()
                    process.wait(timeout=5)
    after = cache_snapshot(config["nodes"])
    if before != after:
        raise RuntimeError("a storage instance restarted or evicted data during the trial")
    result = json.loads((output / "result.json").read_text())
    if result.get("status") != "PASS":
        raise RuntimeError("native client did not report success")
    result.update(mode=args.mode, workload=args.workload,
                  bandwidth_profile=str(args.profile), bandwidth_enforced=False)
    save(output / "result.json", result)
    metrics = {key: result[key] for key in ("throughput_ops_s", "read_latency_mean_us", "write_protection_latency_mean_us")}
    print(json.dumps(dict(status="PASS", output=str(output), **metrics)))


if __name__ == "__main__":
    main()
