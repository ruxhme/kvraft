"""Run upstream YCSB 0.17.0 Workload A, B, C or E on a dedicated kvraft cluster."""

import argparse
import hashlib
import os
from pathlib import Path
import re
import subprocess
import sys
import tempfile
from urllib.request import urlopen
from zipfile import ZipFile


ROOT = Path(__file__).resolve().parents[1]
MAVEN = "https://repo.maven.apache.org/maven2/"
WORKLOADS = "https://raw.githubusercontent.com/brianfrankcooper/YCSB/0.17.0/workloads/"
JARS = {
    "site/ycsb/core/0.17.0/core-0.17.0.jar":
        "e1c64d09bfc642715428c2e53ec129b0a98a0e634ee32bf0ae77e5b4eebb3cda",
    "org/apache/htrace/htrace-core4/4.1.0-incubating/htrace-core4-4.1.0-incubating.jar":
        "5d45b7904857c3e4ad36b3bcc57be2d2c5f308c69b5f6a58bd86aa7d48a25ef6",
    "org/codehaus/jackson/jackson-mapper-asl/1.9.4/jackson-mapper-asl-1.9.4.jar":
        "f013389c3eb92aa997df801e4a352464925af634a4af3e5bd77c6c0763dc9c99",
    "org/codehaus/jackson/jackson-core-asl/1.9.4/jackson-core-asl-1.9.4.jar":
        "6129e1b91d7850ba250b1375094c8ca215a0f7cf234b6f60a2f4a88d5b1272c9",
    "org/hdrhistogram/HdrHistogram/2.1.4/HdrHistogram-2.1.4.jar":
        "8e68b9608ab107690350b904eab24087785f69218e5c6acd860d28116eded708",
}
CORE_SOURCES = "site/ycsb/core/0.17.0/core-0.17.0-sources.jar"
CORE_SOURCES_DIGEST = "709f2110c9babb2c8d0e36f23d61ed0b9d0840d8e65fed4d08ecb89039081b9b"
WORKLOAD_DIGESTS = {
    "a": "54b8ef52cd6056b4192377f80e557caf73ccf9eed22a471c217a3864ba26e80f",
    "b": "3211561099a1e7bf52fbe6e5899b056e6afdfecf1e83e10b71e0601eea84463a",
    "c": "c5c6019eb1e8959a5ab3cb9058b34b0a8869e47cb74718630094b69ccf3f09e1",
    "e": "0e75eea21df10bc1304f25c8daa6e16c2bfbfcb83f9b5a4d794260f470cf7dd1",
}


def fetch(cache, url, digest):
    path = cache / url.rsplit("/", 1)[1]
    if path.exists():
        data = path.read_bytes()
        if hashlib.sha256(data).hexdigest() == digest:
            return path
    with urlopen(url, timeout=30) as response:
        data = response.read(8 * 1024 * 1024 + 1)
    if hashlib.sha256(data).hexdigest() != digest:
        raise ValueError(f"SHA-256 mismatch for {url}")
    with tempfile.NamedTemporaryFile(dir=cache, delete=False) as handle:
        try:
            handle.write(data)
            handle.close()
            os.replace(handle.name, path)
        finally:
            Path(handle.name).unlink(missing_ok=True)
    return path


def prepare_ycsb_sources(cache, classes):
    archive = fetch(cache, MAVEN + CORE_SOURCES, CORE_SOURCES_DIGEST)
    patches = {
        "site/ycsb/workloads/CoreWorkload.java": {
            "    while (sb.length() < size) {\n      sb.append(':');\n"
            "      sb.append(sb.toString().hashCode());\n    }":
                "    kvraft.bench.DeterministicValues.appendSuffix(sb, size);",
            'measurements.measure("VERIFY", (int) (endTime - startTime) / 1000);':
                'measurements.measure("VERIFY", '
                '(int) Math.min(Integer.MAX_VALUE, (endTime - startTime) / 1_000L));',
        },
        "site/ycsb/ClientThread.java": {
            "nextInt((int) targetOpsTickNs)": "nextLong(targetOpsTickNs)",
        },
    }
    patched_sources = []
    with ZipFile(archive) as sources:
        for name, replacements in patches.items():
            source = sources.read(name).decode("utf-8")
            for original, replacement in replacements.items():
                if source.count(original) != 1:
                    raise ValueError(f"pinned YCSB source no longer matches the patch for {name}")
                source = source.replace(original, replacement, 1)
            path = Path(classes) / Path(name).name
            path.write_text(source, encoding="utf-8")
            patched_sources.append(path)
    return patched_sources


def run(opts):
    cache = ROOT / "target" / "ycsb-0.17.0"
    cache.mkdir(parents=True, exist_ok=True)
    jars = [fetch(cache, MAVEN + path, digest) for path, digest in JARS.items()]
    workload = fetch(cache, WORKLOADS + "workload" + opts.workload, WORKLOAD_DIGESTS[opts.workload])
    with tempfile.TemporaryDirectory(dir=cache) as classes:
        classpath = os.pathsep.join(map(str, jars))
        subprocess.run(
            ["javac", "--release", "11", "-cp", classpath, "-d", classes,
             ROOT / "benchmarks/ycsb/KvraftDB.java", ROOT / "benchmarks/ycsb/DeterministicValues.java",
             *prepare_ycsb_sources(cache, classes)],
            check=True,
        )
        command = [
            "java", "-cp", os.pathsep.join((classes, classpath)), "site.ycsb.Client",
            "-load" if opts.phase == "load" else "-t",
            "-db", "kvraft.bench.KvraftDB", "-P", str(workload), "-threads", str(opts.threads),
            "-p", f"recordcount={opts.records}", "-p", f"operationcount={opts.operations}",
            "-p", f"kvraft.host={opts.host}", "-p", f"kvraft.port={opts.port}",
            "-p", f"table={opts.table}", "-p", "fieldcount=1",
            "-p", f"fieldlength={opts.field_length}", "-p", "dataintegrity=true",
            "-p", "measurementtype=hdrhistogram",
        ]
        if opts.target:
            command.extend(["-target", str(opts.target)])
        if opts.report_every:
            command.extend(["-s", "-p", f"status.interval={opts.report_every}"])
        print(f"# ycsb=0.17.0 workload={opts.workload.upper()} phase={opts.phase} "
              f"records={opts.records} operations={opts.operations} threads={opts.threads} "
              f"target={opts.target} field_length={opts.field_length} table={opts.table} "
              "integrity=rolling-hash", flush=True)
        completed = subprocess.run(command, stdout=subprocess.PIPE, text=True)
    print(completed.stdout, end="", flush=True)
    completed.check_returncode()
    verify_counts(completed.stdout, opts)


def verify_counts(output, opts):
    statuses = {}
    for op, status, count in re.findall(
        r"^\[([A-Z]+)\], Return=([A-Z_]+), ([0-9]+)$", output, re.MULTILINE
    ):
        if status != "OK" and int(count):
            raise ValueError(f"{op} reported {count} {status} operations")
        if status == "OK":
            statuses[op] = int(count)
    expected = opts.records if opts.phase == "load" else opts.operations
    reads = statuses.get("READ", 0)
    actual = (statuses.get("INSERT", 0) if opts.phase == "load"
              else sum(statuses.get(op, 0) for op in ("READ", "UPDATE", "INSERT", "SCAN")))
    if actual != expected or reads != statuses.get("VERIFY", 0):
        raise ValueError(f"expected {expected} operations and a verification per read, got {statuses}")


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("phase", choices=["load", "run"])
    parser.add_argument("workload", choices=tuple(WORKLOAD_DIGESTS))
    parser.add_argument("--host", default="127.0.0.1")
    parser.add_argument("--port", type=int, required=True)
    parser.add_argument("--table", default="usertable")
    parser.add_argument("--records", type=int, default=1000)
    parser.add_argument("--operations", type=int, default=1000)
    parser.add_argument("--threads", type=int, default=8)
    parser.add_argument("--field-length", type=int, default=1000)
    parser.add_argument("--target", type=int, default=0, help="YCSB target ops/s, 0 means unlimited")
    parser.add_argument("--report-every", type=int, default=0, help="seconds between YCSB status reports")
    options = parser.parse_args()
    if not (1 <= options.port <= 65535 and 1 <= options.threads <= 256
            and min(options.records, options.operations, options.field_length) > 0
            and min(options.target, options.report_every) >= 0):
        parser.error("use positive counts and lengths, a valid port, 1–256 threads and nonnegative target and interval")
    try:
        run(options)
    except (OSError, ValueError, subprocess.CalledProcessError) as error:
        sys.exit(f"YCSB failed: {error}")
