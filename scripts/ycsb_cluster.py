"""Shared loopback fixture and YCSB log reader for the cluster benchmarks."""

from contextlib import contextmanager
import os
from pathlib import Path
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


def ycsb(options, node, phase, log, operations, workload="a", target=0):
    args = [
        sys.executable, ROOT / "scripts/ycsb-kvraft.py", phase, workload,
        "--port", str(7100 + int(node["node"])), "--records", str(options.records),
        "--threads", str(options.workers), "--field-length", str(options.value_bytes),
        "--operations", str(operations), "--target", str(target),
    ]
    with log.open("w") as output:
        subprocess.run(args, stdout=output, stderr=subprocess.STDOUT, check=True, timeout=600)


def ycsb_metrics(log):
    metrics = {}
    for line in log.read_text().splitlines():
        match = re.fullmatch(r"\[(OVERALL|READ|UPDATE|VERIFY)\], ([^,]+), ([0-9.eE+-]+)", line)
        if match:
            metrics[(match[1], match[2])] = float(match[3])
    return metrics


@contextmanager
def cluster(binary, output, backend, **overrides):
    output.mkdir()
    env = os.environ | {
        "KVRAFT_BIN": str(binary),
        "KVRAFT_DATA_DIR": str(output),
        "KVRAFT_WAL_BACKEND": backend,
        "KVRAFT_PRE_VOTE": "1",
        "KVRAFT_SPLIT_PEER_LISTENERS": "1",
        "KVRAFT_ELECTION_TIMEOUT_BASE_MS": "2000",
        "KVRAFT_SNAPSHOT_AFTER_ENTRIES": "4096",
        "KVRAFT_CONNECTION_WORKERS": "32",
    } | overrides
    with (output / "cluster.log").open("w") as log:
        try:
            subprocess.run([CLUSTER, "start"], env=env, stdout=log, stderr=subprocess.STDOUT, check=True)
            yield
        finally:
            subprocess.run([CLUSTER, "stop"], env=env, stdout=log, stderr=subprocess.STDOUT, check=True)
