#!/usr/bin/env bash
set -euo pipefail

ROOT="$(cd "$(dirname "$0")/.." && pwd)"
BIN="${KVRAFT_BIN:-$ROOT/target/release/kvraft}"

usage() {
  echo "Usage: $0 <leader-address> <operations> <threads> <read-percent> <uniform|zipfian> <runs>"
  echo "Set KVRAFT_BIN to select a binary and KVRAFT_BENCH_OUTPUT to choose the log path."
}

if [[ $# -ne 6 ]]; then
  usage >&2
  exit 2
fi

ADDRESS="$1"
OPERATIONS="$2"
THREADS="$3"
READ_PERCENT="$4"
DISTRIBUTION="$5"
RUNS="$6"

is_positive_integer() {
  [[ "$1" =~ ^[1-9][0-9]*$ ]]
}

if ! is_positive_integer "$OPERATIONS" || ! is_positive_integer "$THREADS" || ! is_positive_integer "$RUNS"; then
  echo "operations, threads, and runs must be positive integers" >&2
  exit 2
fi
if [[ ! "$READ_PERCENT" =~ ^(0|[1-9][0-9]?|100)$ ]]; then
  echo "read-percent must be an integer from 0 to 100" >&2
  exit 2
fi
if [[ "$DISTRIBUTION" != "uniform" && "$DISTRIBUTION" != "zipfian" ]]; then
  echo "distribution must be uniform or zipfian" >&2
  exit 2
fi
if [[ ! -x "$BIN" ]]; then
  echo "kvraft binary is not executable: $BIN" >&2
  echo "Build it with: cargo build --release" >&2
  exit 1
fi

STAMP="$(date +%Y%m%d-%H%M%S)"
OUTPUT="${KVRAFT_BENCH_OUTPUT:-${TMPDIR:-/tmp}/p3-kvraft-cluster-bench-$STAMP.log}"
if [[ -e "$OUTPUT" ]]; then
  echo "Refusing to overwrite benchmark log: $OUTPUT" >&2
  exit 1
fi
mkdir -p "$(dirname "$OUTPUT")"
METRICS="$(mktemp "${TMPDIR:-/tmp}/p3-kvraft-bench-metrics.XXXXXX")"
RAW="$(mktemp "${TMPDIR:-/tmp}/p3-kvraft-bench-run.XXXXXX")"
trap 'rm -f "$METRICS" "$RAW"' EXIT

{
  printf '# binary=%s\n' "$BIN"
  printf '# leader=%s\n' "$ADDRESS"
  printf '# operations=%s threads=%s read_percent=%s distribution=%s runs=%s\n' \
    "$OPERATIONS" "$THREADS" "$READ_PERCENT" "$DISTRIBUTION" "$RUNS"
} | tee "$OUTPUT"

for ((run = 1; run <= RUNS; run++)); do
  printf '# run=%s/%s\n' "$run" "$RUNS" | tee -a "$OUTPUT"
  "$BIN" bench-cluster "$ADDRESS" "$OPERATIONS" "$THREADS" "$READ_PERCENT" "$DISTRIBUTION" \
    | tee "$RAW" \
    | tee -a "$OUTPUT"
  awk -F, '$1 == "all" { print $3 "," $4 "," $5; found = 1 } END { if (!found) exit 1 }' "$RAW" \
    | awk -v run="$run" '{ print run "," $0 }' >> "$METRICS"
done

{
  printf 'run,all_ops_per_second,p50_us,p99_us\n'
  cat "$METRICS"
  awk -F, '
    NR == 1 { min = max = $2 }
    { sum_ops += $2; sum_p50 += $3; sum_p99 += $4; if ($2 < min) min = $2; if ($2 > max) max = $2 }
    END {
      if (NR == 0) exit 1
      printf "# mean_ops_per_second=%.2f mean_p50_us=%.2f mean_p99_us=%.2f\n", sum_ops / NR, sum_p50 / NR, sum_p99 / NR
      printf "# ops_per_second_range=%.2f..%.2f\n", min, max
    }
  ' "$METRICS"
} | tee -a "$OUTPUT"

printf 'Full output: %s\n' "$OUTPUT"
