# kvraft v0.1.2

This release streams Raft snapshots through creation, startup recovery, follower installation, and network transfer. kvraft is a Rust key-value store with Raft replication and a checksummed LSM engine.

## Changes since v0.1.1

- Local creation writes rows from the storage merge to a staging file and computes the checksum in bounded blocks.
- Startup and follower installation validate the snapshot before advancing the journal. They stream the verified rows into a replacement SSTable. Completed chunked transfers publish their synced staging file directly.
- Leaders and followers stream single-frame snapshot bodies in 64 KiB blocks using the existing wire format. A follower that loses a partial single-frame transfer discards it and retries from byte zero. A matching chunked transfer can still resume from its staged offset.
- The mixed-workload harness can coordinate three separately managed replicas. Three Linux guests on one Mac passed leader process crashes and forced guest reboots. Physical-host failover and hardware power-loss validation are pending. [Linux guest results](benchmark-results.md#v011-failover-across-linux-vms)

kvraft reads snapshot versions 1–3 and caps serialized snapshots at 256 MiB. The mixed-version tests completed a single-frame transfer in both directions between the buffered and streaming implementations. [Snapshot design](architecture.md#raft-state-and-protocol)

## Run the demo from an archive

The release includes a source archive and ARM64 executable archives for macOS and Linux. The source builds with Rust 1.88 or later. The demo needs Python 3.10 or later.

    ./scripts/demo.sh

In the source archive, build first with `cargo build --release --locked`. In a native archive the demo discovers `bin/kvraft` automatically. On Linux, set `KVRAFT_WAL_BACKEND=io_uring` to exercise the ring backend on a kernel that permits rings.

The demo starts three temporary replicas, kills the leader while clients write, and verifies point reads, bounded scans, and original write indices after retry. It checks the same results again after restarting all replicas. Use `--output-dir path/to/new-directory` to retain the logs and summary. [Operations guide](operations.md#sustained-mixed-workload-through-failover)

## Release validation

In the Mac benchmark, a 96 MiB snapshot used about 8 MiB of sampled process RSS during startup recovery and 9–10 MiB during chunked follower installation. The buffered builds used about 292–295 MiB in those samples. For a 62.5 MiB single-frame transfer, peak RSS fell from about 134 MiB to 11 MiB on the sender and from 132 MiB to 10 MiB on the follower. [Recovery measurements](benchmark-results.md#streaming-snapshot-recovery-and-follower-installation) · [Single-frame measurements](benchmark-results.md#streaming-single-frame-snapshot-transfers)

Six single-frame samples installed byte-identical snapshots and verified all 1,000 values. A separate test killed the leader mid-transfer and verified that the follower discarded the partial file and recovered from the replacement. A sustained mixed workload completed 29,872 operations through five leader crashes and verified all replicas after restart. [Failover and compatibility evidence](https://github.com/ruxhme/kvraft/pull/7)

## Verify and reproduce

Run the following command from the directory containing the archives and checksum manifest.

    shasum -a 256 -c SHA256SUMS

On Linux, `sha256sum -c SHA256SUMS` is equivalent. Native archives include the Rust dependency notices in `licenses/`. Every archive includes `verification/v0.1.2-build-provenance.json` with the source commit, toolchains, and binary digests.

    python3 scripts/package-release.py target/github-release-v0.1.2 \
      --binary aarch64-apple-darwin=target/release-validation/kvraft-macos-arm64 \
      --binary aarch64-unknown-linux-gnu=target/release-validation/kvraft-linux-arm64 \
      --evidence target/release-validation/v0.1.2-build-provenance.json

The release workflow verifies Linux with both WAL backends and macOS with the blocking WAL. [GitHub release](https://github.com/ruxhme/kvraft/releases/tag/v0.1.2) · [CI workflow](../.github/workflows/ci.yml)
