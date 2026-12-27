#!/usr/bin/env python3
"""Compare WAL backends and optionally MemTables with verified YCSB Workload A."""

import argparse
import csv
import hashlib
import json
from pathlib import Path
import platform
import subprocess


from ycsb_cluster import ROOT, cluster, wait_for_cluster, ycsb, ycsb_metrics


def measured_counts(log, operations):
    metrics = ycsb_metrics(log)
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


def sample(options, binary, backend, number):
    output = options.output / f"{number:02d}-{backend}"
    with cluster(binary, output, backend):
        leader, _ = wait_for_cluster(binary)
        ycsb(options, leader, "load", output / "load.log", options.records)
        leader, _ = wait_for_cluster(binary, index=options.records + 1)
        ycsb(options, leader, "run", output / "warmup.log", options.warmup)
        warm_leader, _ = wait_for_cluster(binary)
        before, states_before = wait_for_cluster(binary, index=int(warm_leader["commit"]))
        measurement = output / "run.log"
        ycsb(options, before, "run", measurement, options.operations)
        last, _ = wait_for_cluster(binary)
        after, states_after = wait_for_cluster(binary, index=int(last["commit"]))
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


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path)
    parser.add_argument("--binary", type=Path, default=ROOT / "target/release/kvraft")
    parser.add_argument("--locked-memtable", type=Path,
                        help="matching control built with benchmarks/locked-memtable.patch")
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
    binary = options.binary.resolve(strict=True)
    options.output = options.output.resolve()
    manifest = {
        "platform": platform.platform(),
        "binary_sha256": hashlib.sha256(binary.read_bytes()).hexdigest(),
        "operations": options.operations,
        "records": options.records,
        "workers": options.workers,
        "value_bytes": options.value_bytes,
        "warmup": options.warmup,
        "java": subprocess.check_output(["java", "-version"], stderr=subprocess.STDOUT, text=True).strip(),
    }
    configs = [("skipmap", binary, "blocking"), ("skipmap", binary, "io_uring")]
    if options.locked_memtable:
        control = options.locked_memtable.resolve(strict=True)
        digest = hashlib.sha256(control.read_bytes()).hexdigest()
        if digest == manifest["binary_sha256"]:
            parser.error("the locked MemTable control must be a distinct build")
        manifest["locked_memtable_binary_sha256"] = digest
        configs = [("btree", control, "blocking"), ("skipmap", binary, "io_uring"),
                   ("skipmap", binary, "blocking"), ("btree", control, "io_uring")]
    options.output.mkdir(parents=True)
    (options.output / "settings.json").write_text(json.dumps(manifest, indent=2) + "\n")
    with (options.output / "samples.csv").open("w", newline="") as result:
        writer = None
        for number, (memtable, executable, backend) in enumerate(configs + configs[::-1], start=1):
            row = sample(options, executable, backend, number)
            if options.locked_memtable:
                row["memtable"] = memtable
            if writer is None:
                writer = csv.DictWriter(result, fieldnames=row, lineterminator="\n")
                writer.writeheader()
            writer.writerow(row)
            result.flush()
            print(json.dumps(row), flush=True)


if __name__ == "__main__":
    main()
