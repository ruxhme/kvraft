# p3-kvraft v0.1.0

This portfolio release runs a three-node Raft-replicated key-value store with a checksummed LSM engine, leveled compaction, per-level SSTable indexing, and crash recovery. It includes leader and follower quorum reads, live voter changes through joint consensus, snapshots, and sequenced write retries.

## Run the demo from an archive

The release includes a source archive and ARM64 executable archives for macOS and Linux. Source builds require Rust 1.88 or later. The demo needs Python 3.10 or later. Extract the selected archive and run the demo from the extracted directory.

    ./scripts/demo.sh

For the source archive, build first with `cargo build --release --locked`. In the executable archives the demo discovers `bin/kvraft` automatically. Set `KVRAFT_BIN` to use another executable. On the Linux executable build, set `KVRAFT_WAL_BACKEND=io_uring` to run the demo with io_uring on a kernel that permits rings.

The demo creates fresh state on dynamically assigned loopback ports. It publishes one event with the killed and elected leaders and the number of writes acknowledged while the old leader was down. It then verifies point reads, bounded scans, and retry indices after healing and after a full restart. It cleans up the temporary cluster on exit. Pass `--output-dir path/to/new-directory` to keep the state, node logs, and summary.

## Release validation

The Apple M2 run completed 75,388 mixed 64 KiB operations in six minutes through eight leader crashes. Linux ARM64 with io_uring completed 8,163 operations through three leader crashes in a shorter run. After a full restart, both clusters verified 192 keys on all three replicas and replayed all eight client sessions with their original commit indices. [Full measurements](benchmark-results.md#sustained-64-kib-mixed-workload-through-leader-crashes)

## Verify and reproduce

Compare each archive’s SHA-256 with `SHA256SUMS` in the release directory.

    shasum -a 256 -c SHA256SUMS

On Linux, the equivalent command is `sha256sum -c SHA256SUMS`. Native archives include the Rust dependency license files under `licenses/`.

The measured reports and build provenance ship with the source and both native archives. [macOS report](verification/macos-arm64-mixed.json) · [Linux report](verification/linux-arm64-mixed.json) · [Build provenance](verification/build-provenance.json) The [operations guide](operations.md#sustained-mixed-workload-through-failover) gives the full workload command. See the [architecture notes](architecture.md#durability-and-consistency) for guarantees and assumptions and the [benchmark report](benchmark-results.md) for measurement results.

The package generator reads the version from Cargo, selects project source and documentation files, and accepts native executables that have already been validated.

    python3 scripts/package-release.py target/github-release \
      --binary aarch64-apple-darwin=target/release-validation/kvraft-macos-arm64 \
      --binary aarch64-unknown-linux-gnu=target/release-validation/kvraft-linux-arm64

The demo and benchmarks run on loopback. The deployment described in this release assumes a trusted network, a stable peer-address registry, and filesystems that honor the documented sync and rename semantics.

## GitHub release handoff

The source repository is intended for the public `main` branch. Publish the `v0.1.0` tag from the tested commit. Attach the source archive, both native archives, and `SHA256SUMS` to the GitHub Release. The GitHub Actions workflow is configured to run the release tests and failover demo on Linux x86-64 and macOS ARM64. It builds the Linux io_uring feature, and the Linux ARM64 report records a separate run with that WAL selected. [Import local code to GitHub](https://docs.github.com/en/migrations/importing-source-code/using-the-command-line-to-import-source-code/adding-locally-hosted-code-to-github)
