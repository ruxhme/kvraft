# kvraft v0.1.3

kvraft runs MemTable flushes and LSM compaction on separate workers. A flush can publish while an existing compaction continues, and the Level 0 high watermark bounds the backlog.

## Changes since v0.1.2

- Flush and compaction workers share a serialized manifest update. Compaction preserves SSTables published while a merge is running.
- Compaction syncs each output file and syncs their shared directory before publishing the manifest. The background worker releases the storage state lock before retiring compaction inputs.
- SSTable creation buffers large writes and reuses the index it builds. WAL rotation skips the extra sync of the drained segment. Cleanup relies on the durable manifest and WAL checkpoint to recover safely if retired files reappear after a crash.
- Crash recovery tests cover promotion with multiple output files and errors during manifest publication. [Storage architecture](architecture.md#storage-engine)

## Benchmark results

The 64 KiB storage workload compared v0.1.2 with the storage changes in this release. The table shows the median of the samples for each build. Each sample verified all 512 keys after reopening the store.

| Environment | v0.1.2 write p99 | v0.1.3 write p99 | v0.1.2 ops/s | v0.1.3 ops/s |
| --- | ---: | ---: | ---: | ---: |
| macOS ARM64, blocking WAL | 242 ms | 170 ms | 352 | 548 |
| Linux ARM64 guest, io_uring WAL | 77.9 ms | 15.5 ms | 1,250 | 2,390 |

The Mac ran 20,480 mutations per sample, with two samples per build. The Linux guest ran 5,120 mutations per sample, with four samples per build. Linux p99.9 varied and reached 923 ms in one updated-build sample.

In a separate 160 MiB promotion test, the updated build published the flush before promotion completed on both platforms. The flush published in 23–25 ms on macOS and 9–11 ms on Linux, compared with 547–1,019 ms and 476–972 ms on v0.1.2. Every trial verified all 2,561 keys after reopening. [Benchmark methods](benchmark-results.md#macos-tail-latency-follow-up) · [Raw samples and binary checksums](verification/compaction-pressure-followup.json)

## Run the demo

The release includes a source archive and ARM64 executable archives for macOS and Linux. The source builds with Rust 1.88 or later. The demo needs Python 3.10 or later.

    ./scripts/demo.sh

In the source archive, first run `cargo build --release --locked`. The native archives include `bin/kvraft`. On Linux, use `KVRAFT_WAL_BACKEND=io_uring ./scripts/demo.sh` on a kernel that permits io_uring.

The demo kills the leader while clients write, verifies the replacement leader and recovered replica, then checks point reads, scans, and retry results after a full restart. Use `--output-dir path/to/new-directory` to keep logs and the summary. [Operations guide](operations.md#sustained-mixed-workload-through-failover)

## Verify the release

Run this from the directory containing the downloads.

    shasum -a 256 -c SHA256SUMS

On Linux, use `sha256sum -c SHA256SUMS`. Native archives include Rust dependency notices in `licenses/`. Each archive includes `verification/v0.1.3-build-provenance.json` with the exact source commit, toolchains, and binary digests. [GitHub release](https://github.com/ruxhme/kvraft/releases/tag/v0.1.3) · [CI workflow](../.github/workflows/ci.yml)
