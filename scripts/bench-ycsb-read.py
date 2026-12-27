#!/usr/bin/env python3
"""Compare two kvraft binaries using verified 64 KiB YCSB Workload C reads."""

import argparse
import csv
import hashlib
import json
from pathlib import Path
import platform
import subprocess
import time

from ycsb_cluster import ROOT, cluster, wait_for_cluster, ycsb, ycsb_metrics


RECORDS = 512
VALUE_BYTES = 65536
LOADED_INDEX = RECORDS + 1


def settle(binary):
    deadline = time.monotonic() + 25
    while time.monotonic() < deadline:
        leader, states = wait_for_cluster(binary, LOADED_INDEX)
        if all(int(node["compaction_count"]) >= 2 for node in states):
            return leader, states
        time.sleep(0.1)
    raise RuntimeError("the loaded cluster did not finish its first two compactions")


def sample(options, binary, build, ordinal):
    path = options.output / f"{ordinal:02d}-{build}"
    with cluster(binary, path, options.backend, KVRAFT_FOLLOWER_READS="1"):
        leader, _ = wait_for_cluster(binary)
        ycsb(options, leader, "load", path / "load.log", RECORDS, "c")
        leader, states = settle(binary)
        node = leader if options.role == "leader" else next(s for s in states if s["role"] == "follower")
        ycsb(options, node, "run", path / "warmup.log", options.warmup, "c", options.target)
        _, before = settle(binary)
        log = path / "measurement.log"
        ycsb(options, node, "run", log, options.operations, "c", options.target)
        _, after = settle(binary)
        (path / "replicas.json").write_text(json.dumps({"before": before, "after": after}, indent=2) + "\n")
        invariant = ("term", "leader", "commit", "applied", "flush_count", "compaction_count", "wal_backend")
        for initial, final in zip(before, after, strict=True):
            if any(initial[key] != final[key] for key in invariant):
                raise RuntimeError(f"replica changed during the read sample: {initial['node']}")
            if (final["term"] != leader["term"] or final["leader"] != leader["node"]
                    or int(final["applied"]) != LOADED_INDEX or int(final["commit"]) != LOADED_INDEX
                    or final["wal_backend"] != options.backend
                    or final["connection_rejections"] != "0" or final["peer_connection_rejections"] != "0"):
                raise RuntimeError(f"unexpected replica state after the read sample: {final}")
        target_before = next(s for s in before if s["node"] == node["node"])
        target_after = next(s for s in after if s["node"] == node["node"])
        forwarded = int(target_after["forwarded_read_requests"]) - int(target_before["forwarded_read_requests"])
        if forwarded != (options.operations if options.role == "follower" else 0):
            raise RuntimeError(f"unexpected count of forwarded read requests: {forwarded}")
        report = ycsb_metrics(log)
        if any(report[operation, "Return=OK"] != options.operations for operation in ("READ", "VERIFY")):
            raise RuntimeError("every operation must complete and verify its value")
        return {
            "sample": ordinal, "build": build, "role": options.role,
            "verified_reads": options.operations, "forwarded_reads": forwarded,
            "reads_per_second": round(report["OVERALL", "Throughput(ops/sec)"], 2),
            "read_p95_us": int(report["READ", "95thPercentileLatency(us)"]),
            "read_p99_us": int(report["READ", "99thPercentileLatency(us)"]),
            "read_max_us": int(report["READ", "MaxLatency(us)"]),
            "verify_p99_us": int(report["VERIFY", "99thPercentileLatency(us)"]),
        }


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="new directory for logs, settings, and results")
    parser.add_argument("--baseline", type=Path, required=True)
    parser.add_argument("--candidate", type=Path, default=ROOT / "target/release/kvraft")
    parser.add_argument("--role", choices=("leader", "follower"), default="follower")
    parser.add_argument("--backend", choices=("blocking", "io_uring"), default="blocking")
    parser.add_argument("--workers", type=int, default=12)
    parser.add_argument("--operations", type=int, default=300000)
    parser.add_argument("--warmup", type=int, default=24000)
    parser.add_argument("--target", type=int, default=0, help="YCSB target ops/s, or 0 for unrestricted load")
    options = parser.parse_args()
    if not 1 <= options.workers <= 24 or min(options.operations, options.warmup) < 1 or options.target < 0:
        parser.error("use 1 to 24 workers, positive operation counts, and a nonnegative target")
    options.records = RECORDS
    options.value_bytes = VALUE_BYTES
    binaries = {name: getattr(options, name).resolve(strict=True) for name in ("baseline", "candidate")}
    options.output = options.output.resolve()
    options.output.mkdir(parents=True)
    settings = {
        "platform": platform.platform(), "role": options.role, "wal_backend": options.backend,
        "records": RECORDS, "value_bytes": VALUE_BYTES, "workers": options.workers,
        "operations_per_sample": options.operations, "warmup": options.warmup, "target": options.target,
        "binary_sha256": {name: hashlib.sha256(binary.read_bytes()).hexdigest() for name, binary in binaries.items()},
        "java": subprocess.check_output(["java", "-version"], stderr=subprocess.STDOUT, text=True).strip(),
    }
    (options.output / "settings.json").write_text(json.dumps(settings, indent=2) + "\n")
    with (options.output / "samples.csv").open("w", newline="") as file:
        for ordinal, name in enumerate(("baseline", "candidate", "candidate", "baseline"), start=1):
            result = sample(options, binaries[name], name, ordinal)
            if ordinal == 1:
                writer = csv.DictWriter(file, fieldnames=result, lineterminator="\n")
                writer.writeheader()
            writer.writerow(result)
            file.flush()
            print(json.dumps(result), flush=True)


if __name__ == "__main__":
    main()
