# kvraft v0.1.1

This release hardens data-directory ownership, snapshot creation, and compaction in kvraft, a Rust key-value store with Raft replication and a checksummed LSM engine.

## Changes since v0.1.0

- Raft nodes and the local store acquire exclusive data-directory locks before recovery. A competing open fails before it can modify the first owner's files. On normal shutdown, the owner explicitly releases the lock so a briefly inherited file descriptor cannot delay reopening.
- Snapshot creation budgets the encoded rows during collection, reserving space for the header, membership, client sessions, and checksum within the 256 MiB serialized limit.
- The compaction worker drains pending work while idle. It rechecks the queue between jobs and wakes after snapshot replacement or manual compaction.
- SSTable open reuses frame and key buffers during checksum and index validation.
- Hosted Linux CI runs the release suite with both WAL backends and verifies the configured backend on all three replicas in the failover demo.

Stop each running node before replacing its executable. Give each node its own data directory and use the network client while the node is running. An existing `LOCK` file is normal. [Operations guide](operations.md#data-directory-ownership)

## Run the demo from an archive

The release includes a source archive and ARM64 executable archives for macOS and Linux. Source builds require Rust 1.88 or later. The demo needs Python 3.10 or later. Extract the selected archive and run the demo from the extracted directory.

    ./scripts/demo.sh

For the source archive, build first with `cargo build --release --locked`. In the executable archives the demo discovers `bin/kvraft` automatically. Set `KVRAFT_BIN` to use another executable. On the Linux executable build, set `KVRAFT_WAL_BACKEND=io_uring` to run the demo with io_uring on a kernel that permits rings.

The demo creates fresh state on dynamically assigned loopback ports. It reports the election and the time to the first acknowledged write after the crash. It verifies point reads, bounded scans, and retry indices after healing and after a full restart. Pass `--output-dir path/to/new-directory` to keep the state, node logs, and summary.

## Release validation

The release suite includes regressions for competing owners and reopening while a duplicate descriptor is still open. The Linux io_uring hardening benchmark completed 31,632 mixed 64 KiB operations through five leader crashes. All three replicas matched the expected state after a full restart, and the eight sequenced retries returned their original commit indices. The paired YCSB runs verified 1.44 million large-value reads, and the four-way WAL and MemTable benchmark completed 960,000 operations. [Benchmark results](benchmark-results.md#directory-ownership-snapshot-budget-and-idle-compaction-follow-up) · [Linux recovery report](verification/hardening-linux-mixed.json)

## Verify and reproduce

Compare each archive’s SHA-256 with `SHA256SUMS` in the release directory.

    shasum -a 256 -c SHA256SUMS

On Linux, the equivalent command is `sha256sum -c SHA256SUMS`. Native archives include the Rust dependency license files under `licenses/`.

The archives include `verification/v0.1.1-build-provenance.json` with the source commit, toolchain versions, and native binary SHA-256 digests. The operations guide gives the full workload command and the architecture notes describe the durability assumptions. [Sustained failover command](operations.md#sustained-mixed-workload-through-failover) · [Durability and consistency](architecture.md#durability-and-consistency)

The package generator reads the version from Cargo, selects project source and documentation files, and accepts native executables that have already been validated.

    python3 scripts/package-release.py target/github-release-v0.1.1 \
      --binary aarch64-apple-darwin=target/release-validation/kvraft-macos-arm64 \
      --binary aarch64-unknown-linux-gnu=target/release-validation/kvraft-linux-arm64 \
      --evidence target/release-validation/v0.1.1-build-provenance.json

The demo and benchmarks run on loopback. The deployment described in this release assumes a trusted network, a stable peer-address registry, and filesystems that honor the documented sync and rename semantics.

## GitHub release and CI

The GitHub release contains the source archive, both native ARM64 archives, and `SHA256SUMS`. The CI matrix covers Linux with blocking and io_uring WAL I/O and macOS with the blocking WAL. [GitHub release](https://github.com/ruxhme/kvraft/releases/tag/v0.1.1) · [CI workflow](../.github/workflows/ci.yml)
