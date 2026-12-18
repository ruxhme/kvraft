#!/usr/bin/env python3
"""Compare blocking and io_uring WAL with verified YCSB Workload A."""

import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
import platform
import re
import subprocess
import sys
import time


ROOT = Path(__file__).resolve().parents[1]
PORTS = (7101, 7102, 7103)
CLUSTER = ROOT / "scripts/run-local-cluster.sh"


def status(binary):
    states = []
    for port in PORTS:
        result = subprocess.run(
            [binary, "ping", f"127.0.0.1:{port}"], capture_output=True, text=True, timeout=5,
        )
        if result.returncode:
            return []
        states.append(dict(field.split("=", 1) for field in result.stdout.split()))
    return states


def wait_for_cluster(binary, index=0):
    until = time.monotonic() + 20
    while time.monotonic() < until:
        states = status(binary)
        leaders = [node for node in states if node["role"] == "leader"]
        if len(leaders) == 1:
            leader = leaders[0]
            if all(node["leader"] == leader["node"] and node["term"] == leader["term"]
                   and int(node["applied"]) >= index for node in states):
                return leader, states
        time.sleep(0.1)
    raise RuntimeError(f"cluster did not converge at applied index {index}")


def ycsb(options, leader, phase, log, operations):
    args = [
        sys.executable, ROOT / "scripts/ycsb-kvraft.py", phase, "a",
        "--port", str(7100 + int(leader["node"])), "--records", str(options.records),
        "--threads", str(options.workers), "--field-length", str(options.value_bytes),
        "--operations", str(operations),
    ]
    with log.open("w") as output:
        subprocess.run(args, stdout=output, stderr=subprocess.STDOUT, check=True, timeout=600)


def measured_counts(log, operations):
    metrics = {}
    for line in log.read_text().splitlines():
        match = re.fullmatch(r"\[(OVERALL|READ|UPDATE|VERIFY)\], ([^,]+), ([0-9.eE+-]+)", line)
        if match:
            metrics[(match[1], match[2])] = float(match[3])
    reads = int(metrics["READ", "Return=OK"])
    updates = int(metrics["UPDATE", "Return=OK"])
    if reads + updates != operations or reads != int(metrics["VERIFY", "Return=OK"]):
        raise RuntimeError("measured operation and verification counts differ")
    return {
        "operations": operations, "reads": reads, "updates": updates,
        "operations_per_second": round(metrics["OVERALL", "Throughput(ops/sec)"], 2),
        "read_p99_us": int(metrics["READ", "99thPercentileLatency(us)"]),
        "update_p99_us": int(metrics["UPDATE", "99thPercentileLatency(us)"]),
    }


def sample(options, backend, number):
    output = options.output / f"{number:02d}-{backend}"
    output.mkdir()
    env = os.environ | {
        "KVRAFT_BIN": str(options.binary),
        "KVRAFT_DATA_DIR": str(output),
        "KVRAFT_WAL_BACKEND": backend,
        "KVRAFT_PRE_VOTE": "1",
        "KVRAFT_SPLIT_PEER_LISTENERS": "1",
        "KVRAFT_ELECTION_TIMEOUT_BASE_MS": "2000",
        "KVRAFT_SNAPSHOT_AFTER_ENTRIES": "4096",
        "KVRAFT_CONNECTION_WORKERS": "32",
    }
    with (output / "cluster.log").open("w") as log:
        try:
            subprocess.run([CLUSTER, "start"], env=env, stdout=log, stderr=subprocess.STDOUT, check=True)
            leader, _ = wait_for_cluster(options.binary)
            ycsb(options, leader, "load", output / "load.log", options.records)
            leader, _ = wait_for_cluster(options.binary, index=options.records + 1)
            ycsb(options, leader, "run", output / "warmup.log", options.warmup)
            warm_leader, _ = wait_for_cluster(options.binary)
            before, states_before = wait_for_cluster(options.binary, index=int(warm_leader["commit"]))
            measurement = output / "run.log"
            ycsb(options, before, "run", measurement, options.operations)
            last, _ = wait_for_cluster(options.binary)
            after, states_after = wait_for_cluster(options.binary, index=int(last["commit"]))
            snapshot = {"before": states_before, "after": states_after}
            (output / "replicas.json").write_text(json.dumps(snapshot, indent=2) + "\n")
            if before["node"] != after["node"] or before["term"] != after["term"]:
                raise RuntimeError("leadership changed during measurement")
            if any(node["wal_backend"] != backend or node["connection_rejections"] != "0"
                   or node["peer_connection_rejections"] != "0" for node in states_after):
                raise RuntimeError("unexpected WAL backend or connection rejections")
            return {
                "sample": number,
                "backend": backend,
                **measured_counts(measurement, options.operations),
                "leader_wal_syncs": int(after["wal_syncs"]) - int(before["wal_syncs"]),
                "leader_raft_syncs": int(after["log_syncs"]) - int(before["log_syncs"]),
            }
        finally:
            subprocess.run([CLUSTER, "stop"], env=env, stdout=log, stderr=subprocess.STDOUT, check=True)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--binary", type=Path, default=ROOT / "target/release/kvraft")
    parser.add_argument("--operations", type=int, default=120000)
    parser.add_argument("--records", type=int, default=4096)
    parser.add_argument("--workers", type=int, default=12)
    parser.add_argument("--value-bytes", type=int, default=1000)
    parser.add_argument("--warmup", type=int, default=6000)
    options = parser.parse_args()
    if platform.system() != "Linux":
        parser.error("use a Linux host that permits io_uring")
    if min(options.operations, options.records, options.workers, options.value_bytes, options.warmup) < 1:
        parser.error("workload settings must be positive")
    if options.workers > 24:
        parser.error("use up to 24 clients with the supported 32-worker cluster setup")
    options.binary = options.binary.resolve(strict=True)
    options.output = options.output.resolve()
    options.output.mkdir(parents=True)
    manifest = {
        "platform": platform.platform(),
        "binary_sha256": hashlib.sha256(options.binary.read_bytes()).hexdigest(),
        "operations": options.operations,
        "records": options.records,
        "workers": options.workers,
        "value_bytes": options.value_bytes,
        "warmup": options.warmup,
        "java": subprocess.check_output(["java", "-version"], stderr=subprocess.STDOUT, text=True).strip(),
    }
    (options.output / "settings.json").write_text(json.dumps(manifest, indent=2) + "\n")
    with (options.output / "samples.csv").open("w", newline="") as result:
        writer = None
        for number, backend in enumerate(("blocking", "io_uring", "io_uring", "blocking"), start=1):
            row = sample(options, backend, number)
            if writer is None:
                writer = csv.DictWriter(result, fieldnames=row, lineterminator="\n")
                writer.writeheader()
            writer.writerow(row)
            result.flush()
            print(json.dumps(row), flush=True)


if __name__ == "__main__":
    main()
