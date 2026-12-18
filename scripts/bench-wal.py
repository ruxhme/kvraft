"""Compare durable local WAL backends on the same Linux binary and filesystem."""

import argparse
import csv
import hashlib
import json
import os
from pathlib import Path
import platform
import subprocess
import sys
import tempfile


ROOT = Path(__file__).resolve().parents[1]
BACKENDS = ("blocking", "io_uring")


def benchmark(opts):
    if platform.system() != "Linux":
        raise ValueError("the WAL comparison needs a Linux build with --features uring")

    executable = opts.binary.resolve(strict=True)
    output = opts.output.resolve()
    output.mkdir(parents=True, exist_ok=False)
    metadata = {
        "kernel": platform.release(),
        "architecture": platform.machine(),
        "binary_sha256": hashlib.sha256(executable.read_bytes()).hexdigest(),
        "operations": opts.operations,
        "workers": opts.workers,
        "read_percent": opts.read_percent,
        "distribution": opts.distribution,
        "pairs": opts.pairs,
    }
    (output / "environment.json").write_text(json.dumps(metadata, indent=2) + "\n")
    with (output / "results.csv").open("w", newline="") as results:
        writer = csv.writer(results)
        writer.writerow(("pair", "backend", "operation", "count", "ops_per_second",
                         "p50_us", "p99_us", "p999_us", "max_us"))
        for pair in range(1, opts.pairs + 1):
            order = BACKENDS if pair % 2 else BACKENDS[::-1]
            for backend in order:
                log = output / f"pair-{pair}-{backend}.log"
                with tempfile.TemporaryDirectory(prefix="store-", dir=output) as data:
                    command = [executable, "bench", data, str(opts.operations), str(opts.workers),
                               str(opts.read_percent), opts.distribution]
                    with log.open("w") as handle:
                        result = subprocess.run(command, stdout=handle, stderr=subprocess.STDOUT,
                                                env={**os.environ, "KVRAFT_WAL_BACKEND": backend})
                lines = log.read_text().splitlines()
                if result.returncode or f"# wal_backend={backend}" not in lines:
                    raise ValueError(f"{backend} benchmark failed. See {log}")
                rows = list(csv.reader(line for line in lines if line.startswith(("read,", "write,", "all,"))))
                if [row[0] for row in rows] != ["read", "write", "all"] or int(rows[-1][1]) != opts.operations:
                    raise ValueError(f"incomplete benchmark output in {log}")
                writer.writerows((pair, backend, *row) for row in rows)
                results.flush()
                print(f"pair={pair} backend={backend} ops_per_second={rows[-1][2]} "
                      f"write_p99_us={rows[1][4]}", flush=True)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("output", type=Path, help="new output directory on the test filesystem")
    parser.add_argument("--binary", type=Path, default=ROOT / "target/release/kvraft")
    parser.add_argument("--operations", type=int, default=100_000)
    parser.add_argument("--workers", type=int, default=8)
    parser.add_argument("--read-percent", type=int, default=50)
    parser.add_argument("--distribution", choices=("uniform", "zipfian"), default="uniform")
    parser.add_argument("--pairs", type=int, default=3)
    options = parser.parse_args()
    if min(options.operations, options.workers, options.pairs) <= 0 or not 0 <= options.read_percent <= 100:
        parser.error("counts must be positive and read percentage must be between 0 and 100")
    try:
        benchmark(options)
    except (OSError, ValueError) as error:
        sys.exit(f"WAL comparison failed: {error}")
