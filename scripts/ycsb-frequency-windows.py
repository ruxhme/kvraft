#!/usr/bin/env python3
"""Align five-second YCSB read reports with one-second macmon JSON samples.

Capture `macmon pipe --interval 1000` to a file while running ycsb-kvraft.py
with `run c --report-every 5`. Redirect both YCSB output streams to its log.
Pass both files after the run. Add --timezone when analyzing on another host.
"""

import argparse
from bisect import bisect_right
import csv
from datetime import datetime
import json
from pathlib import Path
import re
import sys
from zoneinfo import ZoneInfo

STATUS = re.compile(r"^(\d{4}-\d\d-\d\d \d\d:\d\d:\d\d:\d{3}) (\d+) sec: (\d+) operations;")
METRICS = ("p_mhz", "e_mhz", "p_active_pct", "e_active_pct", "cpu_temp_c", "cpu_watts")


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("ycsb_log", type=Path)
    parser.add_argument("macmon_jsonl", type=Path)
    parser.add_argument("--host-csv", type=Path, help="wall_clock, thermal_state and optional other_observed_cpu_s")
    parser.add_argument("--timezone", help="IANA zone of the JVM timestamps (default: local time)")
    args = parser.parse_args()
    zone = ZoneInfo(args.timezone) if args.timezone else None
    log = args.ycsb_log.read_text()
    expected = re.search(r"^# ycsb=.* operations=(\d+)", log, re.M)
    if not expected:
        parser.error("missing YCSB run header")
    for metric in ("READ", "VERIFY"):
        results = re.findall(rf"^\[{metric}\], Return=([^,]+), (\d+)$", log, re.M)
        if results != [("OK", expected[1])]:
            parser.error(f"expected {expected[1]} successful {metric} operations, found {results}")

    times, metrics = [], []
    with args.macmon_jsonl.open() as raw:
        for line in raw:
            sample = json.loads(line)
            stamp = datetime.fromisoformat(sample["timestamp"]).timestamp()
            if times and stamp <= times[-1]:
                parser.error("macmon timestamps must increase")
            times.append(stamp)
            metrics.append((sample["pcpu_freq_mhz"], sample["ecpu_freq_mhz"],
                            100 * sample["pcpu_active_ratio"], 100 * sample["ecpu_active_ratio"],
                            sample["temp"]["cpu_temp_avg"], sample["cpu_power"]))
    host = []
    if args.host_csv:
        with args.host_csv.open() as handle:
            host = [(datetime.fromisoformat(row["wall_clock"]).timestamp(), row)
                    for row in csv.DictReader(handle)]

    writer = csv.writer(sys.stdout)
    writer.writerow(("elapsed_s", "reads_per_s", "read_p99_us", *METRICS,
                     "telemetry_coverage_s", "thermal_state", "other_cpu_s"))
    previous = None
    written = 0
    for line in log.splitlines():
        match = STATUS.match(line)
        if not match:
            continue
        stamp = datetime.strptime(match[1], "%Y-%m-%d %H:%M:%S:%f").replace(tzinfo=zone).timestamp()
        sec, operations = int(match[2]), int(match[3])
        start = previous
        previous = stamp
        if start is None or not 4.5 <= stamp - start <= 5.5 or operations == int(expected[1]):
            continue
        rate = re.search(r" ([\d.]+) current ops/sec;", line)
        p99 = re.search(r"\[READ: [^\]]*? 99=(\d+)", line)
        if not (rate and p99):
            continue
        sums = [0.0] * len(METRICS)
        covered = 0.0
        # Each frequency sample describes the interval since the previous sample.
        first = max(1, bisect_right(times, start))
        last = min(len(times), bisect_right(times, stamp) + 1)
        for i in range(first, last):
            if times[i] - times[i - 1] > 2.5 or None in metrics[i]:
                continue
            overlap = min(times[i], stamp) - max(times[i - 1], start)
            covered += overlap
            for j, value in enumerate(metrics[i]):
                sums[j] += value * overlap
        if covered < (stamp - start) * 0.90:
            continue
        row = {}
        if host:
            end, nearest = min(host, key=lambda sample: abs(sample[0] - stamp))
            if abs(end - stamp) <= 1.5:
                row = nearest
        writer.writerow((sec, rate[1], p99[1], *(round(total / covered, 2) for total in sums),
                         round(covered, 3), row.get("thermal_state", ""), row.get("other_observed_cpu_s", "")))
        written += 1
    if not written:
        parser.error("no complete aligned windows (check time zone and telemetry coverage)")


if __name__ == "__main__":
    main()
