# Benchmark results

Start with the [release failover run](#sustained-64-kib-mixed-workload-through-leader-crashes), the [verified 64 KiB thermal traces](#cpu-frequency-during-sustained-64-kib-reads), or the [matched Linux YCSB WAL comparison](#release-build-linux-ycsb-wal-comparison). Paths under `target/` refer to working directories from the measured runs. The [release reports](release.md#verify-and-reproduce) link to archived evidence.


Captured 2026-12-04 on one Apple M2 arm64 laptop running Darwin 27.2.0 with Rust 1.96.0. Local measurements use a release build, four workers, a 50/50 requested read/write mix, and Zipfian keys with theta 0.99. Cluster runs use a release build with the same mix and key distribution; the staged 500-op comparison uses four clients, with two samples for each newer implementation stage. The 1,000-op cluster run uses eight clients. CPU pinning, warmup, background-load control, and full repeated-run statistics were not used. Treat these as smoke measurements from this machine, not portable performance claims.

## Local storage baseline, before group commit

Command:

    target/release/kvraft bench /tmp/p3-kvraft-localbench.7nmO6n 10000 4 50 zipfian

Setup took 28,676.437 ms and is excluded from operation throughput. Setup writes and measured writes both use durable WAL sync.

| Operation | Count | Ops/s | p50 (µs) | p99 (µs) |
| --- | ---: | ---: | ---: | ---: |
| Read | 5,042 | 363.13 | 3.92 | 331.58 |
| Write | 4,958 | 357.08 | 11,897.62 | 56,860.46 |
| All | 10,000 | 720.21 | 339.00 | 38,791.79 |

## Local storage after group commit

Command:

    target/release/kvraft bench /tmp/p3-kvraft-groupbench.gIMTGI 10000 4 50 zipfian

Setup took 28,904.291 ms. During the measured run, 4,958 writes shared 1,338 WAL syncs, averaging 3.71 records per sync.

| Operation | Count | Ops/s | p50 (µs) | p99 (µs) |
| --- | ---: | ---: | ---: | ---: |
| Read | 5,042 | 1,279.01 | 3.00 | 461.08 |
| Write | 4,958 | 1,257.70 | 2,991.62 | 5,890.58 |
| All | 10,000 | 2,536.71 | 491.62 | 5,679.88 |

This single follow-up run measured 3.52× the total throughput and 3.52× the write throughput of the earlier run on the same machine and workload. The before/after runs were not repeated or load-controlled, so the ratio is an initial observation rather than a stable benchmark result.

## Three-node Raft cluster before incremental log persistence

Command:

    target/release/kvraft bench-cluster 127.0.0.1:7101 500 4 50 zipfian

The old combined `raft.state` implementation ran at a 5,399-entry log. Setup took 17,116.649 ms and is excluded from operation throughput. The leader remained healthy during the measured run.

| Operation | Count | Ops/s | p50 (µs) | p99 (µs) |
| --- | ---: | ---: | ---: | ---: |
| Read | 251 | 29.29 | 40,762.46 | 72,191.50 |
| Write | 249 | 29.06 | 95,025.75 | 148,073.88 |
| All | 500 | 58.35 | 60,007.00 | 142,065.25 |

## Three-node Raft cluster with append-only Raft persistence

Command:

    target/release/kvraft bench-cluster 127.0.0.1:7101 500 4 50 zipfian

The same legacy three-node dataset was migrated before these runs. The two samples reached 138.24 and 133.84 ops/s overall. Setup took 7,329.737 ms and 7,353.990 ms respectively. These samples start with a slightly longer log because the prior run has added entries.

| Sample | Read ops/s | Write ops/s | All ops/s | All p50 (µs) | All p99 (µs) |
| --- | ---: | ---: | ---: | ---: | ---: |
| 1 | 69.40 | 68.84 | 138.24 | 24,769.33 | 64,120.33 |
| 2 | 67.19 | 66.65 | 133.84 | 24,838.50 | 71,051.67 |

## Three-node Raft cluster with proposal and state-machine batching

Raft groups up to 64 concurrent proposals for at most 200 µs, persists them in one journal sync, and replicates them in one AppendEntries batch. The state machine sends committed Put/Delete commands to the local WAL as a batch. The two 500-op samples reached 251.56 and 252.91 ops/s overall. A 1,000-op run reached 404.33 ops/s with eight clients before persistent peer streams were added.

| Run | Setup (ms) | Read ops/s | Write ops/s | All ops/s | All p50 (µs) | All p99 (µs) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 500 ops, 4 clients, sample 1 | 7,358.186 | 126.28 | 125.28 | 251.56 | 14,529.79 | 35,907.21 |
| 500 ops, 4 clients, sample 2 | 7,612.712 | 126.96 | 125.95 | 252.91 | 14,913.54 | 32,843.67 |
| 1,000 ops, 8 clients | 14,884.027 | 203.38 | 200.95 | 404.33 | 17,245.33 | 47,922.21 |

## Three-node cluster with persistent peer streams

Command:

    target/release/kvraft bench-cluster 127.0.0.1:7102 1000 8 50 zipfian

Two further 1,000-op/eight-client samples ran after the previously offline node had caught up and all three peers were healthy. Total throughput measured 390.99 and 435.36 ops/s; the earlier sample without peer connection reuse measured 404.33 ops/s. These results overlap, so this run does not establish a throughput gain from connection reuse. It removes a TCP handshake from steady-state replication and passed reconnect/catch-up checks after a peer restart.

| Sample | Setup (ms) | Read ops/s | Write ops/s | All ops/s | All p50 (µs) | All p99 (µs) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 16,418.538 | 196.67 | 194.32 | 390.99 | 17,827.83 | 49,670.58 |
| 2 | 16,202.366 | 218.99 | 216.37 | 435.36 | 16,082.38 | 44,353.08 |

After the two samples, the leader remained at term 124 with `commit=15140` and `applied=15140`. Its process counters showed 2,995 log entries over 2,291 journal syncs and 3,043 WAL records over 2,291 local syncs. The totals include the follower catch-up after process restart.

Across the staged 500-op samples, the final proposal/state-machine batching results were about 4.3× the initial full-state result. This is an observed comparison rather than a controlled benchmark: the log length grew between stages and the laptop was not isolated. The cluster benchmark overwrites its `cluster-key-` namespace; local benchmarks used separate temporary directories.

## Runtime checks

`cargo test` passed the 14-test suite at the time of the earlier run, including WAL tail recovery and checksum rejection, flush/compaction/reopen behavior, ordered scans, concurrent same-key writes, WAL batch recovery, applied-checkpoint validation, legacy Raft state migration, metadata and log checksum checks, torn-log recovery, conflict replacement, Raft batch sync, single-node commits, and three-node leader failover/restart catch-up.

The live cluster migrated all three nodes from `raft.state` to `raft.meta`/`raft.log`, remained leader-stable through the benchmarks, and returned previously stored values. After node 1 was stopped while leader, node 2 became leader in term 123, read the value committed before the failure, and committed a new write. On the next three-node restart, node 1 caught up its lagging Raft log and applied progress to the leader's commit index. A final clean restart of the rebuilt binary elected node 2 in term 125; all three nodes reached `commit=15141` and `applied=15141`, and both the failover value and benchmark key remained readable. Catch-up applied 36 WAL records in one sync. All benchmark setup and measured operations completed with no redirects or failed requests.

## Snapshot and log compaction check

On 2026-12-05, a release three-node cluster ran three 100-op, four-client, 50/50 uniform mixed samples with the default 1,024-entry threshold. Mean throughput was 256.39 ops/s, mean p50 was 14,107 µs, and mean p99 was 32,548 µs. All nodes reached `commit=472` and `applied=472`; the short run did not cross the default snapshot threshold.

A second release run on the final build set `KVRAFT_SNAPSHOT_AFTER_ENTRIES=16` to stress snapshot creation during a small workload. It measured 222.21 ops/s mean, 13,407 µs mean p50, and 59,405 µs mean p99. All nodes reached `commit=472`, `applied=472`, `snapshot_index=457`, and retained 15 log entries. Each snapshot was about 4.5 KiB. This intentionally frequent-snapshot run is a behavior check, not a comparison with the default threshold or a production performance claim.

The three-process catch-up test commits two 32 MiB values while one follower is offline. Their encoded snapshot exceeds the 64 MiB single-frame limit, so the restarted follower must install it in chunks, then replay the suffix. The test verifies both large values after the original leader stops and a replacement is elected, and checks that the healthy follower stays in the leader's term during catch-up. A 5-second test-only election base allows the deliberately heavy storage workload; production defaults remain unchanged. The release-mode cluster test passed in 17.61 seconds. Snapshot and journal tests cover crash recovery between publication and log replacement, partial-transfer cleanup, stale-transfer expiry, duplicate chunks, and checksum failures. Bulk snapshot writes now happen outside the core lock, replication is isolated per peer, and keepalives protect the other followers during catch-up. CRC32 now uses a compile-time lookup table and is checked against the IEEE check value and a bitwise reference on a 1 MiB input. Deterministic election-timeout tests verify both the default jitter interval and its scaling for slow test nodes. The December 5 suite contained 33 tests; `cargo fmt --check`, `cargo test`, strict clippy, and the release build pass. Range-scan tests cover lower and upper bounds across sparse-index stride boundaries.

## Streaming scans and chunked snapshots

On 2026-12-05, bounded storage scans were changed to seek into each SSTable and merge records incrementally, stopping after the requested number of live values. Tests cover multiple flush generations, version selection, tombstones, limits, and sparse-index boundaries. Raft snapshots above the configured single-frame threshold travel in 1 MiB chunks to a temporary follower file. Tests reject out-of-order and corrupted transfers, accept exact duplicate chunks, deliver leader hints before large Raft frames finish reading, and verify multi-process installation through peer TCP.

Two three-node release-cluster samples completed a 200-op, four-client, 50/50 uniform mixed benchmark. Setup is excluded from measured operation throughput. The second sample used the same persisted cluster after a clean process restart; a previously benchmarked value remained readable, and all nodes reconverged after the run.

| Sample | Setup (ms) | Read ops/s | Write ops/s | All ops/s | All p50 (µs) | All p99 (µs) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 3,017.978 | 113.39 | 125.32 | 238.71 | 14,951.33 | 37,929.83 |
| 2, restart | 3,158.929 | 114.74 | 126.81 | 241.55 | 15,820.71 | 35,220.04 |
| 3, worker pool, restart | 3,361.234 | 108.96 | 120.43 | 229.39 | 17,055.92 | 36,489.54 |

The first two sample mean was 240.13 ops/s with 15,386 µs p50 and 36,575 µs p99. Sample 3 used the new fixed worker pool; the persisted key was readable after restart, and all nodes reported `commit=918` and `applied=918` in term 3. These runs stayed below the default snapshot threshold. The samples are smoke measurements rather than controlled comparisons; the third run's small throughput difference does not isolate the worker-pool effect.

A separate eight-client release run exercised the final worker pool with 1,000 measured operations and 1,000 setup keys, uniform distribution, and a 50/50 read/write mix. Setup took 13,876.480 ms and is excluded from throughput. It measured 452.04 ops/s with 15,787 µs p50 and 44,932 µs p99. The workload crossed the default snapshot threshold: all nodes reached `commit=2416`, `applied=2416`, `snapshot_index=2052`, and retained 364 log entries. Each node reported `connection_rejections=0`. This sample also includes snapshot compaction and is not directly comparable to the 200-op runs above.

After the early leader-hint reader change, the persisted cluster restarted on the current release build and served a previously written value before another 1,000-op/eight-client uniform run. Setup took 15,390.373 ms; measured throughput was 485.11 ops/s with 14,425 µs p50 and 36,781 µs p99. All nodes converged at `commit=3914`, `applied=3914`, and `snapshot_index=3076`, retaining 838 log entries with zero connection rejections. This sample verifies the current runtime path but does not isolate the reader change's performance effect.

The final release build, with per-peer replication, snapshot keepalives, and table-based CRC32, completed a fresh three-node, 1,000-op, eight-client, uniform 50/50 run. Setup took 16,124.930 ms; measured throughput was 461.09 ops/s (231.93 reads/s, 229.16 writes/s), with p50 15,059 µs and p99 50,579 µs. All nodes reached `commit=1498`, `applied=1498`, and `snapshot_index=1026` with zero rejected connections. A benchmark key remained readable after a clean restart, and all nodes reconverged at `commit=1499` and `applied=1499` in term 2. This sample includes snapshot/compaction state and is not a controlled comparison with prior runs.

A fresh release run after the election-timeout regression checks used the same three-node, 1,000-op, eight-client uniform 50/50 workload. Setup took 15,028.676 ms; measured throughput was 471.42 ops/s (237.12 reads/s, 234.29 writes/s), with p50 15,473 µs and p99 48,749 µs. All nodes converged at `commit=1499`, `applied=1499`, and `snapshot_index=1031` with zero rejected connections. The benchmark key remained readable after a clean restart, when node 2 became leader in term 2. This is a runtime smoke sample, not a controlled comparison or an HFT latency claim.

## December 7 · Verified Zipfian reads and writes

Three consecutive release samples used `scripts/bench-cluster-repeat.sh 127.0.0.1:7103 10000 8 50 zipfian 3` with a fresh three-node cluster on the same Mac. A second cluster ran partition checks concurrently. Each sample loaded 1,000 keys, then measured 5,019 reads and 4,981 writes over persistent connections. Each read had to return its seeded value. Setup time is excluded from throughput.

| Run | Setup (s) | Ops/s | p50 (ms) | p99 (ms) | p99.9 (ms) | Max (ms) |
| --- | ---: | ---: | ---: | ---: | ---: | ---: |
| 1 | 16.96 | 410.02 | 17.58 | 50.23 | 67.19 | 81.67 |
| 2 | 17.01 | 416.06 | 17.01 | 48.99 | 64.08 | 74.10 |
| 3 | 21.76 | 266.08 | 24.92 | 80.02 | 105.12 | 124.13 |

The arithmetic mean of the three rates was 364.05 ops/s. The third sample had slower setup and higher tail latency. Concurrent host load and reuse of the same data directories limit attribution. All nodes reported term 1, commit and applied index 17,944, snapshot index 17,441 and zero rejected connections. The benchmark cluster shut down after the samples.

A separate local storage sample used `kvraft bench <fresh-dir> 2000 8 50 zipfian`. Setup took 5.81 s. The measured 991 reads and 1,009 writes reached 5,436.28 ops/s with p50 1.21 ms, p99 5.68 ms, p99.9 6.75 ms and maximum 8.79 ms. The WAL synced 143 times, averaging 7.06 writes per sync. The local workload uses a different key count and excludes networking and consensus.

## December 10 · Buffered SSTable point reads

Four release samples ran on the same laptop using fresh local stores. Each loaded and flushed 10,000 small records, then ran 50,000 verified uniform reads with eight workers. The sample order was before, after, after, before. Setup time is excluded. Separate Raft partition runs generated concurrent host load.

| Sample | Reads/s | p50 (µs) | p99 (µs) |
| --- | ---: | ---: | ---: |
| Per-record file reads 1 | 30,533 | 33.67 | 5,749.04 |
| Per-record file reads 2 | 30,875 | 31.92 | 3,078.62 |
| Buffered block reads 1 | 337,466 | 7.21 | 132.21 |
| Buffered block reads 2 | 332,457 | 7.92 | 132.54 |

![Two samples per build of local SSTable throughput and p99 latency](benchmark-storage-2026-12-10.png)

These samples characterize warm point reads from one flushed store. The cluster includes other costs, including TCP, Raft and disk sync.

## December 10 · Upstream YCSB 0.17.0

Each sample used eight YCSB workers on a three-node loopback cluster, a 1,024-record load, 4,000 measured operations and one 1,000-byte field per record. YCSB verified all point read values. The binding checked the order and table bounds of returned scan keys. The runs shared the host with Raft partition checks. Workload E ran separately on the build with network scans.

| Workload | Successful operations | Ops/s | Read or scan p99 (ms) | Update or insert p99 (ms) |
| --- | --- | ---: | ---: | ---: |
| A | 1,932 reads, 2,068 updates | 349.01 | 35.94 | 75.33 |
| B | 3,802 reads, 198 updates | 1,260.24 | 27.82 | 50.24 |
| C | 4,000 reads | 15,325.67 | 1.36 | — |
| E | 3,817 scans, 183 inserts | 974.42 | 49.38 | 63.17 |

In A–C, all nodes applied through index 3,291 and reported zero connection rejections. In E, all nodes applied through index 1,248 and reported zero connection rejections. Workload C completed in 261 ms, so its rate is sensitive to short-run variation.

## December 10 · Silent follower

A loopback relay accepted peer connections but withheld replies from one follower. With a 1,000 ms election base on both releases, the previous build took 1,058 ms for the write and 1,413 ms for the subsequent verified read. The peer-worker build completed them in 14.48 ms and 5.54 ms, then the formerly stalled node caught up when its links were restored. This is one fault scenario measured through the CLI.

## December 10 · Connection concurrency

A separate loopback release run configured 96 connection workers per node and loaded 4,096 records. Each Workload C sample completed and verified 25,000 Zipfian point reads. The cluster stayed at term 1 and applied index 4,097 with zero rejected connections.

| YCSB clients | Reads/s | Read p99 (ms) |
| ---: | ---: | ---: |
| 1 | 5,559 | 0.684 |
| 4 | 16,202 | 0.397 |
| 8 | 23,408 | 0.675 |
| 16 | 23,878 | 2.125 |
| 32 | 24,201 | 3.835 |
| 64 | 23,127 | 15.959 |

The workload reached similar throughput from 8 to 64 clients while tail latency increased. Each row represents one short sample on a laptop also running partition tests.

## December 10 · Partition and restart

A 12-round release run used `--scan --snapshot-every 16`. Every isolated leader refused the point read, write and scan. The harness checked the committed row after healing, forced the former minority back into a read quorum, restarted all nodes and verified all 12 values. The run finished in 81.3 s with zero redirects.

## December 10 · Quorum notifications at 64 clients

The follow-up comparison changed the notification path so new requests wake peer workers and completed replication wakes waiting clients. Each sample used a fresh three-node cluster with 96 connection workers, loaded 4,096 records and verified 100,000 Workload C reads. The order was before, after, after, before.

| Sample | Reads/s | Read p99 (ms) |
| --- | ---: | ---: |
| Shared notifications 1 | 22,173 | 34.495 |
| Shared notifications 2 | 22,894 | 31.135 |
| Separate notifications 1 | 31,456 | 6.259 |
| Separate notifications 2 | 31,358 | 5.403 |

The sample pairs show the observed host-level change for this workload. The simultaneous partition tests added background traffic and storage activity.

## December 10–11 · Mixed workload endurance

A fresh three-node release cluster on the same Mac loaded 4,096 one-field, 1,000-byte records. It completed 1,800,000 YCSB Workload A operations using eight clients and a target of 200 ops/s. The measured run took 9,000.056 s and averaged 199.999 ops/s.

| Operation | Successful count | p95 (ms) | p99 (ms) | Max (ms) |
| --- | ---: | ---: | ---: | ---: |
| Read | 899,329 | 23.22 | 37.70 | 352.51 |
| Update | 900,671 | 49.66 | 79.36 | 397.31 |

All reads passed value verification. All nodes ended in term 2 at commit and applied index 904,768, with snapshot index 904,742, 26 retained log entries and zero connection rejections. The one-minute throughput samples ranged from 198.90 to 201.17 ops/s. Concurrent partition tests ran on the same host. Read and update p99 rose together in several intervals. The checked cluster status and logs did not establish a cause.

![One-minute throughput and p99 latency during the 150-minute mixed workload](benchmark-endurance-2026-12-11.png)

After restarting all three nodes from their original directories, they reached term 3 and applied index 904,769. A new Workload C run verified all 10,000 reads. The endurance cluster shut down after that check.

## December 10–11 · Sustained partition recovery

| Pinned release | Rounds | Elapsed | Redirects | Values verified after full restart |
| --- | ---: | ---: | ---: | ---: |
| Independent peer workers | 1,963 | 10,262.9 s | 0 | 64 |
| Peer workers, buffered reads, scans and storage failure handling | 1,410 | 9,736.0 s | 0 | 64 |

The second run used `--scan --snapshot-every 64`. Each round exercised a majority election, explicit minority refusals, convergence after healing and a verified read with the former minority participating. It also checked scan refusal during isolation and the exact committed row after healing. The harness stopped its temporary nodes after checking the latest 64 values. Raw logs are under `target/soak/`.

## December 12 storage and failover verification

An intermediate three-node YCSB Workload E comparison used the Apple M2 host, macOS 27.2.1, APFS, Rust 1.96, 48 connection workers per node and a 4,096-entry snapshot threshold. Each sample loaded 8,192 one-field records of 1,000 bytes on a fresh cluster, then completed 12,000 operations across 16 clients. The baseline preceded SSTable range buffering. The candidate enabled range buffering and tracked the active WAL offset in memory. Both used the blocking backend. A separate partition test ran on the host.

| Run | Build | Throughput (ops/s) | Scan p99 (ms) |
| ---: | --- | ---: | ---: |
| 1 | Baseline | 1,196 | 43.33 |
| 2 | Candidate | 1,577 | 27.49 |
| 3 | Candidate | 1,444 | 29.30 |
| 4 | Baseline | 1,309 | 31.47 |

The two-sample averages were 1,253 and 1,510 ops/s, with scan p99 averages of 37.40 and 28.39 ms. These are short-run build comparisons under the same workload. Raw output is under `target/bench-dec12/`.

The final build added sequential buffering when it creates and validates SSTables. A leader change interrupted one load during the first comparison attempt. The complete rerun enabled pre-vote and used a 1,000 ms base election timeout for both builds. All four fresh clusters stayed in term 1, and all 48,000 measured operations completed successfully. The host was also running the fault harness and provisioning the Linux guest.

| Run | Build | Throughput (ops/s) | Scan p99 (ms) |
| ---: | --- | ---: | ---: |
| 1 | Baseline | 1,348 | 28.99 |
| 2 | Final | 1,491 | 33.79 |
| 3 | Final | 1,492 | 29.14 |
| 4 | Baseline | 1,418 | 29.34 |

The final build averaged 1,492 ops/s, about 8% above the baseline average of 1,383 ops/s. Mean scan p99 across the two samples rose from 29.17 to 31.46 ms. The final-build nodes reported two completed flushes and zero background compactions. Raw output and cluster status are under `target/bench-dec12-rerun/`.

![Per-run throughput and scan p99 on the YCSB Workload E rerun](benchmark-sstable-2026-12-12.png)

The release build with sequential SSTable buffering passed 47 tests. The three-node checks verified that an isolated follower rejoined with the leader still in term 1, process failure elected a replacement with the value intact, and a one-way partition allowed the leader to step down and a successor to commit a new value. The lost-reply check dropped the committed response at a proxy, killed the original leader, and verified that the retry returned index 2 while preserving a newer overwritten value. A 60-round run with sequenced writes, scans, and a 64-entry snapshot threshold finished in 51.4 seconds, with no redirects and 60 values and retry acknowledgements verified after full restart. Election p50 and p99 were 417.0 and 816.9 ms, including status polling and CLI startup.

A separate 10-minute run finished 728 rounds in 602.1 seconds. It verified the latest 64 values and retry acknowledgements after a full three-node restart with zero redirects. Election p50, p99, and maximum were 417.7, 695.4, and 810.0 ms. That build included the buffered range cursors and WAL offset tracking. The raw log is `target/soak/2026-12-12-verified.log`.

### Local compaction comparison

The fixture contained 50,000 keys written twice, with 512-byte values and 5,000 deletions in the second pass. Both builds started each sample from an identical copy of 14 Level 0 files totaling 52,544,806 bytes. The timer covered the `local compact` process from startup, including open validation, full merge, and durable publication. Baseline samples took 1.084 and 0.976 seconds. Final-build samples took 0.532 and 0.511 seconds. All four runs produced the same SHA-256 hashes for six output SSTables totaling 24,798,914 bytes. Reopened stores returned the latest value and honored the sampled tombstone. The comparison covers manual compaction on one machine. Raw output is under `target/bench-dec12-compaction/`.

### Linux io_uring WAL

The native ARM64 release build used Rust 1.88.0 on an Ubuntu 24.04 Lima VM with Linux 6.8.0-147, three vCPUs, 3 GiB of memory and an ext4 guest filesystem. With `KVRAFT_WAL_BACKEND=io_uring` and pre-vote enabled, all 47 release tests passed, including WAL recovery, manifest crash recovery, and multi-process snapshot catch-up. A separate check reopened one store across both WAL backends before and after compaction and rotation. The reply-loss and one-way failover scenarios also passed using io_uring on all nodes. The native build and test logs are under `target/linux-tools/`.

The local comparison used one Linux release binary, six fresh stores, and 100,000 measured uniform operations with eight workers and a 50% read target per sample. The benchmark verified every returned value. Both backends waited for durable WAL completion before acknowledging writes.

| Backend | Throughput by run (ops/s) | Write p99 by run (ms) |
| --- | ---: | ---: |
| Blocking | 24,806 / 25,405 / 23,836 | 1.87 / 0.86 / 1.03 |
| io_uring | 24,516 / 23,728 / 23,958 | 0.96 / 0.99 / 1.30 |

Blocking averaged 24,682 ops/s and io_uring averaged 24,067 ops/s. Their mean per-run write p99 values were 1.25 and 1.08 ms, with overlapping ranges. These measurements describe the guest and the tested workload. The raw logs, settings, binary digest and CSV are under `target/linux-tools/bench-linux-wal/`.

![Per-run throughput and write p99 for the blocking and io_uring WAL backends](benchmark-linux-wal-2026-12-12.png)

The Linux partition harness also completed 50 rounds using io_uring inside a network namespace. Netem applied 0.15% random packet loss and about 0.5 ms of delay. The kernel reported 216 dropped packets and 138,094 sent. The run finished in 73.6 seconds with zero redirects. It verified all 50 values and retry acknowledgements after restarting the cluster. Election p50 and p99, including status polling and CLI startup, were 743.3 and 1,734.3 ms. Raw output is in `target/linux-tools/netem-guest.log`.

The same Linux binary also ran four three-node `bench-cluster` samples with a fresh cluster per sample, eight workers, 12,000 uniform operations and a 50% read target. Each node used 48 connection workers, pre-vote and a 1,000 ms base election timeout. All clusters stayed in term 1 with zero rejected connections. The benchmark verified every returned read value.

| Backend | Cluster throughput by run (ops/s) | Cluster write p99 by run (ms) |
| --- | ---: | ---: |
| Blocking | 8,955 / 9,244 | 4.04 / 3.29 |
| io_uring | 8,448 / 6,965 | 3.87 / 6.08 |

In the three-node samples, blocking averaged 9,100 ops/s and io_uring averaged 7,706 ops/s. Mean per-run write p99 was 3.66 ms for blocking and 4.97 ms for io_uring. Both modes use blocking Raft journal syncs. Raw command output and per-node status are in `target/linux-tools/bench-linux-cluster/`.

## December 12 live voter changes and retry handling

Six-node CLI runs alternated between voter sets `1,2,3` and `4,5,6`. Each run completed 24 live transitions and restarted the outgoing leader six times. The harness checked the active voter set, matching retry acknowledgements, and a newer overwritten value throughout. One run used macOS with blocking I/O and the other used the Linux ARM64 guest with io_uring. Separate five-node tests withheld each majority independently and exercised rollback and snapshot recovery. The live logs are under `target/soak/` and `target/linux-tools/`.

### Commit calculation under a backlog

An isolated Rust release-mode microbenchmark replayed a replica acknowledgement that did not advance the commit index. It compared the previous log-suffix scan with selecting the majority's match index directly. Both functions used the same in-memory log and match indices on the Apple M2 host. The stable case used five voters and the joint case used two five-voter sets. Each value averages two samples of the calculation, with networking and disk I/O outside the measurement.

| Voter configuration | Uncommitted entries | Suffix scan (µs) | Direct selection (µs) |
| --- | ---: | ---: | ---: |
| Stable | 4,096 | 40.54 | 0.014 |
| Stable | 1,000,000 | 9,649.65 | 0.014 |
| Joint | 4,096 | 48.80 | 0.032 |
| Joint | 1,000,000 | 11,853.89 | 0.031 |

The source fixture and raw output are in `target/soak/quorum-backlog-measure.rs` and `target/soak/2026-12-12-quorum-backlog.log`.

### Repeated sequenced writes

Each sample used a fresh three-node macOS cluster and eight persistent clients. Each client committed one mutation during setup, then sent 1,500 copies of that same request during measurement. The harness checked every original commit index and verified that a newer overwrite remained visible. Both builds used blocking local I/O and the same quorum-index calculation. The final build can answer a known retry after confirming a fresh quorum. When it cannot immediately inspect the applied sessions, it uses the proposal path.

| Run | Build | Retries/s | Retry p99 (ms) | Journal entries added |
| ---: | --- | ---: | ---: | ---: |
| 1 | Baseline | 660 | 26.27 | 12,000 |
| 2 | Final | 2,821 | 21.93 | 1,335 |
| 3 | Final | 2,307 | 25.02 | 1,572 |
| 4 | Baseline | 559 | 28.04 | 12,000 |

Across the two samples per build, mean throughput rose from 609 to 2,564 retries/s and the final build added about 88% fewer journal entries. Neither build added local WAL records during the retry measurement. The raw output is in `target/soak/2026-12-12-retry-benchmark.csv`.

The final release also completed the 24-transition, six-leader-restart run on both platforms. The lost-reply check verified that an isolated leader refused a retry and that the replacement returned the original commit index and preserved a newer value. With io_uring enabled, the Linux packet-loss run completed another 20 partition rounds in 29.2 seconds and checked every retained value and acknowledgement after restart. The kernel recorded 71 packet drops at the configured 0.15% random loss rate. Raw output is under `target/soak/` and `target/linux-tools/`.

The release suite passed 51 tests on macOS and on the Linux ARM64 guest with io_uring enabled. A separate cluster-suite rerun passed on both platforms after the learner fixture began reserving each port until launch.

## Dedicated peer listeners under client load

The new integration test starts three nodes with two client workers and five dedicated Raft workers each. It occupies every client worker with a persistent connection and confirms that an extra client request waits in the queue. The cluster commits a write while the workers are occupied, elects a replacement after the leader is killed, returns the committed value, and commits another write through an existing connection. The test also checks that each listener rejects traffic intended for the other, including an AppendEntries request that would otherwise advance the term. All 52 release tests passed on macOS and on Linux ARM64 with io_uring enabled.

The CLI demo stopped a shared-listener cluster and reopened the same data directories with dedicated peer ports. The stored value remained readable. A separate stalled-peer check completed a write in 11.83 ms and a read in 4.17 ms with one replication link held open by the fault relay.

| Platform and fault setting | Partition rounds | Elapsed (s) | Election p50 (ms) | Election p99 (ms) |
| --- | ---: | ---: | ---: | ---: |
| macOS, blocking WAL | 50 | 38.6 | 413.3 | 700.7 |
| Linux ARM64, io_uring WAL | 30 | 20.1 | 379.1 | 653.1 |
| Linux ARM64, io_uring WAL and packet loss | 20 | 27.9 | 729.6 | 1,034.4 |

All three runs used sequenced writes and scans, recorded zero redirects, and checked every value and retry acknowledgement after a full restart. The packet-loss run added approximately 0.5 ms delay and 0.15% random loss in a private network namespace. The kernel reported 79 drops and 56,816 packets sent. Election times include status polling and CLI startup. Raw logs are under `target/soak/` and `target/linux-tools/`.

A six-node macOS run with dedicated peer listeners completed 24 transitions between voter sets `1,2,3` and `4,5,6`, including six forced restarts of the outgoing leader. Each round checked the active voter set, the original commit index returned by a retry, and the latest stored value. The highest reported snapshot index reached 116. The raw log is `target/soak/2026-12-12-split-peer-voters.log`.

### Shared and split listeners under a mixed workload

Four macOS samples used fresh three-node clusters, blocking WAL, eight persistent benchmark clients, and 12,000 measured uniform operations with a 50% read target. Each node had 32 connection workers in both modes. Split mode reserved six of them for Raft. All samples stayed in term 1, verified every read, and recorded zero connection rejections.

| Run | Listeners | Throughput (ops/s) | Read p99 (ms) | Write p99 (ms) |
| ---: | --- | ---: | ---: | ---: |
| 1 | Shared | 443 | 28.04 | 47.03 |
| 2 | Split | 451 | 29.08 | 47.29 |
| 3 | Split | 478 | 27.31 | 46.07 |
| 4 | Shared | 442 | 28.78 | 46.88 |

The two samples per mode averaged 443 ops/s with shared listeners and 465 ops/s with split listeners. Mean per-run write p99 was 46.96 and 46.68 ms, respectively. These local samples used spare client workers throughout. Raw benchmark output, node status, and the runner are under `target/bench-split-peer-2026-12-12/`.

### Chunked snapshot catch-up through a dedicated peer listener

The three-node regression stops a follower before the leader compacts its log. It writes two 1 MiB values and sets the single-frame snapshot threshold to 512 KiB to force a chunked transfer when the follower returns. It checks that the follower applies the snapshot and the remaining log entries without a term change. After the leader is killed, the replacement returns the original commit index for a sequenced retry and preserves a later overwrite. The test reopens the recovered follower's store independently and checks every byte of a snapshotted value and a write from the log suffix.

The macOS fault harness also passed the lost-reply and one-way partition checks with dedicated peer listeners enabled. The original leader refused a retry while isolated, and the replacement returned the committed index without overwriting a newer value. The one-way partition check elected a replacement and committed a new write. Raw output is in `target/soak/2026-12-12-split-snapshot-live.log`.

The release suite passed 53 tests on macOS and Linux ARM64 with io_uring enabled. The test fixture binds each port without listening and serializes the release of reservations and child process startup. Some parallel repeats still encountered listener bind errors or membership catch-up timeouts. The suite logs are `target/soak/2026-12-12-split-snapshot-handoff.log` and `target/linux-tools/split-snapshot-complete-2026-12-12.log`.

## December 13 snapshot streaming and follower reads

The Unix integration fixture passes the initial bound client and peer sockets directly to the node processes. This keeps the addresses reserved throughout startup. Three consecutive Linux ARM64 cluster-suite runs passed with io_uring after this change. The latest release suite passed 54 tests on macOS and Linux ARM64. The logs are `target/linux-tools/activation-repeat-2026-12-13.log`, `target/soak/2026-12-13-rpc-timeout-mac.log`, and `target/linux-tools/rpc-timeout-2026-12-13.log`.

### Snapshot reconnects and sender memory

Two real learners caught up from a 67,109,004-byte snapshot. The relay forwarded the first chunk to each learner and dropped both attempts to deliver its acknowledgement. Both streaming transfers resumed at byte 1,048,576 after reconnecting. The baseline began again at byte zero. Both builds installed the data, and the fixture reopened each learner's local store and verified a snapshotted value.

The resident-memory samples below use one macOS leader per trial. They compare the process 1.5 seconds after restarting from its snapshot with the same process while it waits for the first chunk acknowledgement from both learners. The snapshots contained eight deterministic 8 MiB values. Catch-up time includes both dropped acknowledgements, and other partition tests ran on the host.

| Trial | Sender | RSS before (MiB) | RSS during pause (MiB) | Change (MiB) | Catch-up (ms) |
| ---: | --- | ---: | ---: | ---: | ---: |
| 1 | Whole-file | 81.6 | 185.9 | +104.2 | 1,774 |
| 2 | Streaming | 163.8 | 141.6 | −22.1 | 2,257 |
| 3 | Streaming | 219.9 | 222.8 | +3.0 | 2,996 |
| 4 | Whole-file | 13.3 | 144.9 | +131.6 | 2,368 |

The starting RSS varied across samples. The streaming sender holds the open file and a bounded chunk per transfer. The elapsed results cover these four local runs. The fixture and samples are `target/soak/snapshot-memory-settled.py` and `target/soak/2026-12-13-snapshot-memory-settled.csv`.

### Follower read barriers

The directed-partition check passed on macOS using both shared and dedicated listeners, and on Linux ARM64 using io_uring and dedicated listeners. It cut replication to a follower while leaving its ReadIndex path open. A read timed out when the follower could obtain an index but could not apply it. A later read returned the new value after replication recovered. An isolated follower refused a read, and a healthy follower served the latest value after the original leader was killed. A separate Linux run verified 60 follower point reads during partitions and 60 follower scans after healing. Raw logs are under `target/soak/` and `target/linux-tools/`.

### Recovering a stalled snapshot acknowledgement

A relay held the first acknowledgement for a small snapshot after the follower installed it. The prior build exceeded the five-second catch-up window. With a two-second timeout on small snapshot RPCs, the leader reconnected and replicated the remaining suffix in 1,948 ms on macOS and 2,001 ms on Linux with io_uring. The three nodes stayed with the original leader. The regression is available through `--check-small-snapshot-retry`.

### Endurance and concurrent follower reads

| Run | Partition rounds | Runtime (s) | Redirects | Election p50 (ms) | Election p99 (ms) |
| --- | ---: | ---: | ---: | ---: | ---: |
| macOS baseline | 2,284 | 1,801.6 | 0 | 409.5 | 713.6 |
| macOS with snapshot streaming | 9,306 | 7,201.2 | 0 | 414.9 | 702.1 |
| Linux ARM64 with io_uring, ReadIndex batching and packet loss | 3,080 | 4,503.0 | 0 | 763.7 | 1,798.2 |

Each run checked 64 retained values and their retry acknowledgements after a full restart. The Linux run additionally verified 3,080 follower point reads during partitions and 3,080 follower scans after healing. The kernel recorded 13,585 dropped packets at the configured 0.15% random loss rate. Raw logs are `target/soak/2026-12-13-peer-baseline.log`, `target/soak/2026-12-13-two-hour-streaming.log`, and `target/linux-tools/netem-batched-readindex-2026-12-13.log`.

A separate 30-minute macOS test checked the real-time order of reads and writes to one monotonically increasing key. It recorded 81,636 acknowledged writes, 162,382 verified reads and 58 forced leader restarts. It recorded 5,028 read errors and 4,929 write errors during the deliberate failover windows. Sequenced retries handled ambiguous writes. Every node returned the final acknowledged value. The fixture and log are `target/soak/read-history-persistent.py` and `target/soak/2026-12-13-read-history-batched-30m.log`.

Four local YCSB Workload C samples used one 1,000-byte field, 2,048 records, 12 client threads and 8,000 verified reads per sample. Leader samples averaged 21,659 ops/s and follower samples averaged 22,475 ops/s on the same cluster while other tests ran on the host. The two follower samples required 1,738 and 1,839 ReadIndex RPCs for 8,000 reads each. The 65,536-byte run reported errors and was excluded. Raw output and status counters are in `target/bench-follower-read-batch-2026-12-13/`.

A shorter 65,536-byte YCSB check loaded 512 records and verified all 256 reads on each of the leader and follower targets. A thread sample during the larger run showed YCSB workers spending time in deterministic value generation and verification. The short runs are recorded as data-integrity checks in `target/bench-follower-large-2026-12-13/`.

### Planned leadership transfers

The release suite passed 56 tests on macOS and on Linux ARM64 with io_uring. The transfer regression held a voter offline until the catch-up deadline. The original leader refused a write during the transfer and accepted it after the timeout. A second request waited for the voter to return and catch up from a snapshot, then completed the election in the next term. It also checked that a learner, a request targeting the leader itself, and a TimeoutNow message with a mismatched log tail were refused. The new leader returned the original index for a sequenced retry and served the updated value.

| Platform | Planned handoffs | Former-leader maintenance restarts | Command p50 (ms) | Command p99 (ms) |
| --- | ---: | ---: | ---: | ---: |
| macOS | 48 | 12 | 51.76 | 117.28 |
| Linux ARM64, io_uring | 48 | 12 | 26.98 | 145.60 |

The command timings include CLI startup and observation of the target's new term. Each sample used a three-second base election timeout. The CLI runs verified 192 reads each and checked that the original retry index survived every handoff. With the TimeoutNow acknowledgement held at the relay, the old leader confirmed success in about 659 ms on macOS and 688 ms on Linux after observing the target lead in the new term.

The same lost-acknowledgement check passed on macOS with the default shared listener. The final macOS build also completed 60 partition rounds with 60 follower point reads, 60 follower scans, no read retries, and 60 retained values checked after restart.

Separate six-node runs on both platforms performed 48 voter-set changes and 12 forced leader restarts each. Each run verified 288 reads across all registered replicas, including learners, and checked the original retry indexes. Logs for the transfer and membership checks are under `target/soak/` and `target/linux-tools/`.

### Full 64 KiB YCSB rerun and positional SSTable reads

The original full run logged negative HDR histogram samples and 20 reads with `SERVICE_UNAVAILABLE`. YCSB 0.17.0 narrowed elapsed nanoseconds to a signed 32-bit integer before dividing by 1,000, which made a verification taking just over 2.147 seconds appear negative. Its verifier also rebuilt each deterministic value by hashing successively longer prefixes. The runner now generates identical bytes using a rolling Java string hash and converts elapsed time to microseconds before narrowing it. A compatibility check compared 54 values with the original jar and recorded an additional verification with a forced 2.25-second delay. [YCSB 0.17.0 CoreWorkload](https://github.com/brianfrankcooper/YCSB/blob/0.17.0/core/src/main/java/site/ycsb/workloads/CoreWorkload.java)

The original binding raised `EOFException` and returned `SERVICE_UNAVAILABLE` when a worker reused its socket after a forced 3.5-second pause. The binding now reconnects before sending when the socket has been idle for 2.5 seconds. The original benchmark log recorded status counts only, so the cause of its individual transport failures remains open. The patched binding verified the full value after the same pause. A four-client test at one operation per second also verified all 16 reads after fixing a separate 32-bit overflow in YCSB’s initial throttle delay. [YCSB 0.17.0 ClientThread](https://github.com/brianfrankcooper/YCSB/blob/0.17.0/core/src/main/java/site/ycsb/ClientThread.java)

The repeat matched the original settings on the Apple M2, macOS 27.2.1, APFS, Rust 1.96, and JDK 23. Each three-node loopback cluster loaded 512 records with one 65,536-byte field. It ran four unlimited-rate Workload C samples in leader, follower, follower, leader order, with 12 clients and 8,000 reads per sample. Both builds used blocking WAL sync, pre-vote, follower reads, and separate client and Raft listeners. The previous server and the final server each completed 32,000 reads with 32,000 successful verifications and zero operation errors. The final rerun averaged 7,447 reads/s across the leader samples and 7,217 reads/s across the follower samples. The leader read p99 ranged from 6.42 to 9.61 ms and the follower read p99 ranged from 5.06 to 5.24 ms. The initial throughput comparison changed direction between samples and included activity from post-load compaction.

Each controlled comparison used four fresh clusters in before, after, after, before order. Sampling began after all replicas had applied index 513, flushed eight MemTables, and finished two compactions. All 256,000 reads across the two comparisons verified successfully and the clusters stayed in term 1. Each cell summarizes four samples. The p99 ranges use the p99 from each sample.

| Comparison | SSTable read path | Leader mean reads/s | Follower mean reads/s | Leader p99 range (ms) | Follower p99 range (ms) |
| --- | --- | ---: | ---: | ---: | ---: |
| First | Shared seek cursor | 6,833 | 6,189 | 5.81–11.95 | 5.71–9.11 |
| First | Positional reads | 6,761 | 7,077 | 6.61–10.84 | 4.95–6.22 |
| Repeat | Shared seek cursor | 6,793 | 6,844 | 5.95–8.03 | 4.92–8.79 |
| Repeat | Positional reads | 6,387 | 6,505 | 8.06–10.94 | 4.76–8.59 |

Positional reads removed the shared file cursor on macOS and Linux for both buffered blocks and oversized records. Follower throughput rose 14.3% in the first comparison and fell 4.9% in the repeat. Leader throughput fell 1.1% and 6.0%, respectively. The short cluster samples include the JVM verifier, TCP, Raft, and storage on one host. Raw logs, CSV files, and the run commands are under `target/bench-ycsb64-recovery/`.

A separate storage-only comparison reopened the same flushed SSTable for each sample. It held the 512 records with 64 KiB values in a single file. Opening and warming the table were outside the timer. Each single-reader sample verified 12,000 point reads, and each 12-reader sample verified 36,000 point reads. Single-reader throughput averaged 5,991 reads/s before and 5,972 reads/s with positional I/O. With 12 readers, throughput rose from 5,662 to 35,156 reads/s across two samples per build. This measures concurrent reads of one warm immutable file on the Apple M2. The source, inputs, and results are under `target/bench-ycsb64-recovery/`.

The release suite passed 57 tests on macOS and on Linux ARM64 with io_uring. The new storage regression mixed concurrent point reads and scans across buffered and oversized records. A separate 12-round loopback partition run verified follower point reads, follower scans, sequenced writes, and recovery after restart.

### Longer 64 KiB cluster comparison

The longer comparison used four fresh three-node loopback clusters on the Apple M2 in shared-cursor, positional, positional, shared-cursor order. The build pair alternated which role ran first. Each cluster loaded 512 records and used 12 YCSB Workload C clients, a fixed 512 MiB JVM heap, two completed compactions per node, and 24,000 warmup reads per target. Each measured sample ran 300,000 reads in a fresh JVM and reported five-second throughput windows. Across eight samples, all 2.4 million measured reads verified successfully. The nodes stayed in term 1 and reported zero rejected connections. The timed samples lasted 29–52 seconds. The original samples contained 8,000 reads each.

| SSTable read path | Target | Mean reads/s | Reads/s range | Read p99 range (ms) |
| --- | --- | ---: | ---: | ---: |
| Shared cursor | Leader | 8,488 | 6,648–10,328 | 3.93–7.01 |
| Positional reads | Leader | 9,320 | 9,026–9,615 | 5.80–6.26 |
| Shared cursor | Follower | 8,254 | 6,312–10,196 | 2.24–4.89 |
| Positional reads | Follower | 8,049 | 5,775–10,322 | 2.72–6.08 |

Follower throughput changed by about 38% between the two samples from the same shared-cursor binary and about 44% between the two samples from the positional binary. In both slower follower samples the three servers consumed roughly 494 µs of CPU per measured read, up from roughly 300 µs in the faster samples. Mean READ time rose from 0.72–0.73 ms to 1.38–1.54 ms, and mean VERIFY time rose from 0.43 ms to 0.50–0.52 ms. Value verification accounted for 25–38% of the combined mean READ and VERIFY latency across all eight samples. The median five-second throughput window after the first was higher in all eight samples. Followers completed 1.25–1.95 reads per ReadIndex RPC. Each replica had eight SSTables holding 478–483 of the loaded records, with the rest in the active MemTable. These measurements cover the whole request path on a shared host and show substantial variation within each build.

A separate storage-only test used the same 512 fully flushed records in one SSTable and in nine SSTables. Each 12-worker sample made 36,000 verified point reads. Over two samples per build and layout, the shared cursor averaged about 5,700 reads/s in both layouts. Positional reads averaged about 35,900 reads/s with one file and 35,400 reads/s with nine. The number of SSTables alone did not account for the gap between the storage-only and cluster comparisons.

### Vectored GET responses

The next server build sent successful GET responses with a header and the existing value buffer in one vectored write when the socket had room. An additional before, after, after, before comparison used the same 300,000-read samples and alternated the role order. All 2.4 million measured reads verified successfully. There were two samples per build and role.

| Response writer | Target | Mean reads/s | Reads/s range | Read p99 range (ms) |
| --- | --- | ---: | ---: | ---: |
| Contiguous encoding | Leader | 7,471 | 6,418–8,524 | 6.42–8.15 |
| Vectored write | Leader | 8,671 | 8,381–8,961 | 3.28–4.02 |
| Contiguous encoding | Follower | 7,755 | 7,203–8,307 | 3.67–4.56 |
| Vectored write | Follower | 8,100 | 8,061–8,140 | 3.05–3.23 |

Read p99 was lower in both vectored-write samples for each role. Throughput ranges overlapped. Average server CPU per read across the two samples was within 2% of the previous writer in each role. The results describe the observed loopback runs on one shared host.

The vectored build also completed a continuous, profiled follower run of 1.2 million verified reads in 120.56 seconds, averaging 9,954 reads/s with 3.60 ms read p99. Across the two comparison matrices and the sustained run, all six million timed reads verified and every cluster stayed in term 1. In the Java Flight Recorder data, 98.7% of 7,136 sampled Java execution stacks included value verification and 94.5% included deterministic value generation. In the four-second server stack sample, 65% of sampled client-worker stacks inside the request handler were in the follower read barrier and 32% were checking SSTable records. The server stack sample includes time spent waiting. These profiles identify substantial costs outside the SSTable file cursor. The trigger for the slower periods on the host remains unresolved.

The release suite passed 58 tests on macOS and on Linux ARM64 with io_uring. The new protocol regression compares the generated bytes with the regular encoder and tests empty values, the frame size limit, partial writes and interrupted writes. A live 12-round partition test verified follower point reads, scans and sequenced retry recovery. Benchmark commands, pinned binary digests, profiles, GC logs, node counters and per-sample results are in `target/bench-ycsb64-long/`.

### Slow-period investigation and ARM64 checksums

The follow-up recorded host CPU use, per-process CPU time, memory activity, JVM GC, and Raft counters alongside five-second YCSB windows. All cluster runs used 12 clients, 512 records, one 65,536-byte field, and a fixed 512 MiB JVM heap. Measurements began after 24,000 warmup reads for the target role and after compaction settled.

The unchanged binary reproduced a sustained slowdown during a continuous 1.2 million-read follower run. The medians for the initial, transition, and sustained windows were 9,719, 7,319, and 7,823 reads/s. Other observed processes used 2.10, 4.82, and 1.90 CPU-seconds per five-second window on average. Server CPU cost rose from 322 to 444 µs per read and stayed elevated after other CPU use fell. Host CPU utilization stayed near 99%. Public macOS thermal readings taken during the slow interval reported `fair`, an elevated state. Raft stayed in term 1 with commit and applied index 513 and stable compaction counts. The original runs lacked per-core frequency and thermal traces. [Apple thermal state documentation](https://developer.apple.com/documentation/foundation/processinfo/thermalstate-swift.enum/fair)

Four temporary CPU workers added about one core of actual CPU use in two controlled intervals. Median five-second throughput changed from 11,040 to 9,874 reads/s in the first interval and from 9,751 to 9,396 reads/s in the second. Median read p99 went from 1.51 to 5.26 ms and from 3.40 to 5.50 ms, respectively. The median later recovered to 10,198 reads/s after the workers exited. A separate temporary scheduling-priority change on the benchmark follower moved the median from 8,398 to 7,595 reads/s during its first full intervention and to 8,010 reads/s after restoration. The host reported `fair` throughout that experiment. The interventions establish that CPU competition and scheduling can move these measurements. The sustained slowdown also coincided with increased per-read CPU cost after competition subsided.

The same binary recovered after cooldown. Its follower windows had a median of 9,910 reads/s in `nominal` and 8,763 reads/s in `fair`. The three servers averaged 299 and 388 µs of CPU per read, respectively. Other observed process activity also rose from 3.63 to 5.46 CPU-seconds per window. The two changes overlapped in this comparison. GC time stayed near 2% of the elapsed time across the diagnostic runs. Core frequency and residency were unavailable through the host metrics used here.

The shared IEEE CRC-32 routine now uses ARM64 CRC instructions when the extension is available and a portable lookup table otherwise. The old server used the table. Both benchmark clusters started after two `nominal` readings ten seconds apart, then measured 1.2 million follower reads and 300,000 leader reads in that order. Both spent most timed windows in `fair`. The baseline leader also saw more background CPU use than the accelerated leader. Each row describes one timed sample.

| CRC-32 implementation | Target | Verified reads | Reads/s | Read p99 (ms) |
| --- | --- | ---: | ---: | ---: |
| Lookup table | Follower | 1,200,000 | 7,933 | 4.91 |
| ARM64 CRC instructions | Follower | 1,200,000 | 10,806 | 3.22 |
| Lookup table | Leader | 300,000 | 5,603 | 8.83 |
| ARM64 CRC instructions | Leader | 300,000 | 7,287 | 7.73 |

Across the `fair` follower windows, other observed process activity was similar at 5.46 and 5.38 CPU-seconds per five-second window. Server CPU cost averaged 388 µs per read with the lookup table and 156 µs with ARM64 CRC. Median window throughput was 8,763 and 11,204 reads/s, respectively. A separate warm single-SSTable test with 12 readers averaged 30,601 and 183,195 verified reads/s across two samples per build. The cluster totals include TCP, Raft, and full YCSB value verification.

All 6.1 million timed cluster reads verified successfully, and every timed cluster stayed in term 1 with zero connection rejections. The release suite passed 59 tests on macOS and on Linux ARM64 with io_uring. The two builds opened each other's 64 KiB WAL records, and the previous build read the accelerated build's compacted SSTable. A live 12-round partition test passed follower reads, scans, and sequenced retry recovery. Commands, binary digests, per-window telemetry, and raw samples are under `target/bench-ycsb64-cpu/`.

### CPU frequency during sustained 64 KiB reads

On the Apple M2 MacBook Air, the three-node Workload C runs again used 512 records, one 65,536-byte field, 12 clients, a fixed 512 MiB JVM heap, and separate peer listeners. Each role warmed up with 24,000 reads after all three replicas had applied the load and completed compaction. The long follower samples doubled the earlier measurement to 2.4 million reads. Complete runs followed with a 600,000-read leader sample. The host started each run after two `nominal` thermal readings ten seconds apart.

One-second [macmon v0.12.2](https://github.com/vladkens/macmon/tree/v0.12.2) samples supplied per-tier active-state frequency, active residency, CPU power, and mean CPU sensor temperature. The host monitor recorded the public macOS thermal state, other processes’ CPU time, and node health every five seconds. The analysis aligns macmon’s interval deltas with YCSB’s five-second status windows and verifies the final READ and VERIFY counts. [Apple thermal state documentation](https://developer.apple.com/documentation/foundation/processinfo/thermalstate-swift.enum/fair)

The ARM64 checksum build’s follower run went from 12,966 reads/s and 3.17 GHz on the performance cores in the first third of its windows to 7,674 reads/s and 1.19 GHz in the last third. The efficiency cores held near 2.42 GHz. The peak five-second CPU sensor mean was about 97 °C before the lowest throughput windows. During the last third the median sensor reading fell to 65 °C, performance-core frequency stayed low, and macOS still reported `fair`. Raft stayed in term 1 at commit and applied index 513, with two compactions and no connection rejections.

The December 18 repeat of the leveled compaction build showed the same sequence. Median follower throughput fell from 11,598 to 8,231 reads/s across the first and last thirds, and performance-core frequency from 3.50 to 1.19 GHz. Median background CPU time fell from 6.43 to 3.20 CPU-seconds per five seconds. In `fair` windows with 3–6 CPU-seconds of other observed activity, median throughput was 12,587 reads/s across seven windows above 2.8 GHz and 8,142 reads/s across seven windows below 1.6 GHz. This associates the sustained drop with lower performance-core frequency even when filtering on observed background activity. The macOS thermal state and interval averages leave the exact frequency-control trigger unresolved.

The original portable-checksum build also slowed. Among its `fair` windows, the median was 10,057 reads/s above 2.8 GHz and 6,982 reads/s below 1.6 GHz. Median other-process activity was 2.04 and 2.15 CPU-seconds per window, respectively. Across the three builds, the efficiency-core frequency held near 2.42 GHz during these periods. The cluster ran on one shared host.

| Server build | Follower reads/s | Follower read p99 (ms) | Leader reads/s | Leader read p99 (ms) |
| --- | ---: | ---: | ---: | ---: |
| Original lookup-table CRC | 7,784 | 3.54 | 7,620 | 6.44 |
| ARM64 CRC | 9,781 | 3.61 | 9,182 | 5.03 |
| ARM64 CRC with leveled compaction, December 18 repeat | 10,624 | 3.08 | 9,679 | 4.40 |

The three complete runs verified all 9 million timed reads. An earlier run of the leveled build verified another 2.4 million follower reads at 9,231 reads/s and 3.53 ms read p99 before its leader sample was interrupted. Each row summarizes one run on the shared Mac. The ARM64 CRC row was recorded on December 13. The original and leveled comparison runs were recorded on December 18 under macOS 27.3. The 512-record fixture stayed below the Level 1 compaction budget, so these results describe read behavior under host load. [Aligned CSV](benchmark-64kib-frequency-windows.csv). Raw traces, logs, binary digests, and the rerun harness are under `target/bench-ycsb64-frequency/`.

![Follower throughput, CPU frequency, temperature and other-process CPU time over three 64 KiB runs](benchmark-64kib-frequency.png)

### Indexed SSTable reads and compaction validation

A local storage probe compared the previous leveled build with the per-level key-range index on macOS 27.3. It used two immutable fixtures of four and 512 disjoint Level 1 SSTables. Each file held two 128-byte values. Each single-threaded sample verified 50,000 warm lookups or one-row bounded scans after reopening the same fixture. The order was previous, indexed, indexed, previous. These measurements cover the storage API and warm filesystem cache.

| Level 1 files | Operation | Previous ops/s range | Indexed ops/s range |
| --- | --- | ---: | ---: |
| 4 | GET | 1,195,869–1,926,408 | 1,055,800–1,981,660 |
| 4 | One-row scan | 568,207–572,300 | 1,029,492–1,181,472 |
| 512 | GET | 277,972–304,098 | 1,569,725–1,602,860 |
| 512 | One-row scan | 6,205–6,254 | 993,456–999,958 |

At 512 tables, mean throughput reached 5.45 times the previous rate for point reads and 160 times the previous rate for one-row scans. The indexed scan skips files outside the requested range before initializing their cursors. Four-table GET results varied within both builds. The probe, build commands, and individual measurements are under `target/bench-ycsb64-frequency/lookup/`.

The indexed release passed all 62 tests on macOS and on Linux ARM64 with the io_uring WAL. Storage tests checked a real Level 1 byte-budget promotion, tombstones after reopen, overlapping legacy layouts, and recovery before and after manifest rename. An injected rename error removed the unpublished promotion outputs. An injected directory-sync error after rename preserved both generations.

A fresh three-node cluster loaded 1,024 64 KiB records. All three nodes published Level 2 SSTables. At 12 clients, YCSB Workload A completed 1,996 updates and 2,004 verified reads. Workload C verified 24,000 follower reads before and another 24,000 after a full cluster restart. The same release passed 12 partition and failover rounds with 12 verified follower point reads, 12 follower scans, and 12 values recovered after restart. A copy of the previous leveled build’s three persisted node directories started on the indexed release and passed another 24,000 verified follower reads without reloading. A clean source copy built offline and its release executable displayed CLI help. The live and clean-build logs are under `target/bench-ycsb64-frequency/`.

### Sustained 64 KiB mixed workload through leader crashes

The release build ran on a three-node loopback cluster on the Apple M2 with blocking WAL I/O. Eight persistent clients shared a target of 240 operations/s over 192 keys. The requested mix was 50% reads, 40% distinct-value PUTs, and 10% deletes. Each client owned its own key range and used sequenced writes to retry the same payload through failover.

In 360.02 seconds, the cluster completed 75,388 workload operations at an average 209.4 ops/s. This included 37,876 verified GETs, 30,005 PUTs, and 7,507 deletes. Sixty-four logical operations retried before completing. Complete-operation p99 was 55.10 ms for GET, 101.07 ms for PUT, and 95.92 ms for DELETE. These times include retry and reconnect latency.

The test killed the current leader eight times while mutations were in flight. The surviving pair agreed on the replacement in 818–953 ms, with a median of 934 ms measured from the kill request. Each replacement acknowledged at least 600 mutations before the killed process was restarted. Every restarted replica reached the acknowledged checkpoint for that round.

After the last recovery, and again after killing and restarting the entire cluster, all three replicas agreed with the expected state. Each pass checked 576 point reads, including 117 expected misses, and 24 bounded scans. All eight clients replayed their last mutation and received its original commit index. The workload exercised repeatable crashes and exact state recovery on one host. See the [release notes](release.md) for the packaged reports and demo.

The Linux ARM64 release repeated the recovery check in an Ubuntu 24.04.5 guest using io_uring for the WAL. At a target of 180 ops/s it completed 8,163 operations in 48 seconds through three leader crashes. The replacement acknowledged at least 540 writes in each outage. After a full restart, all three replicas agreed on the 192-key workload and the eight retry indices survived. The two platform runs used different durations and target rates.

### Release build Linux YCSB WAL comparison

The release io_uring-capable binary ran all four YCSB 0.17.0 Workload A samples in the same Ubuntu 24.04.5 ARM64 guest on the Apple M2. Each sample started a fresh three-node loopback cluster, loaded 4,096 keys with 1,000-byte values, warmed up for 6,000 operations, and measured 120,000 operations with 12 clients. The order was blocking, io_uring, io_uring, then blocking. Both backends used the same SkipMap, Raft journal, and durability settings.

| WAL backend | Throughput per run (ops/s) | Read p99 per run (ms) | Update p99 per run (ms) |
| --- | ---: | ---: | ---: |
| Blocking | 9,152 / 9,671 | 2.91 / 2.45 | 6.66 / 6.20 |
| io_uring | 9,310 / 9,803 | 3.00 / 2.37 | 6.96 / 6.24 |

All 480,000 measured operations succeeded, including 240,185 reads with matching value verification. Each cluster stayed in term 1. All replicas converged on the measured commit index and reported zero client and peer connection rejections. Throughput averaged 9,412 ops/s for blocking and 9,557 ops/s for io_uring. The throughput and tail-latency ranges overlapped. The average read p99 was 2.68 ms for both backends. The average update p99 was 6.43 ms for blocking and 6.60 ms for io_uring. The run-to-run variation is larger than the difference in average throughput. These results cover the tested guest and workload. [Per-run CSV](verification/linux-ycsb-wal.csv) · [Run settings and binary digest](verification/linux-ycsb-wal-settings.json)

![Throughput, read p99, and update p99 for four matched Linux WAL samples](benchmark-linux-ycsb-wal.png)

Run the same comparison on Linux with the io_uring feature and a JDK installed:

    cargo build --release --features uring --locked
    python3 scripts/bench-ycsb-wal.py target/linux-ycsb-wal

### SSTable validation and large-value read comparison

The first candidate combined reusable SSTable validation buffers with a larger point-read buffer. A matched Linux ARM64 comparison used three local replicas with io_uring, 12 YCSB Workload C clients, and 512 values of 64 KiB. Both builds ran on the same guest and JVM. Each series followed baseline, candidate, candidate, baseline order. The unrestricted series measured 300,000 reads per sample, and the 3,000-reads/s target series measured 60,000 per sample. All 1,440,000 reads were forwarded through the follower and verified their values.

| Mode | v0.1.0 mean reads/s | Point-buffer trial mean reads/s | v0.1.0 mean read p99 | Point-buffer trial mean read p99 |
| --- | ---: | ---: | ---: | ---: |
| Unrestricted | 8,327 | 8,210 | 3.010 ms | 3.008 ms |
| Target 3,000/s | 2,998 | 2,999 | 2.094 ms | 2.308 ms |

At the fixed target the trial's mean read p95 dropped from 0.955 ms to 0.747 ms, while its mean read p99 increased. The candidate kept reusable buffers for table validation and dropped the wider point-read buffer. [Unrestricted trial samples](verification/sstable-point-trial-unrestricted.csv) · [Fixed-target trial samples](verification/sstable-point-trial-fixed-rate.csv)

The storage-only probe measured the retained validation change on an Apple M2 with macOS 27.3. Both builds used the same warm 32 MiB SSTable, with 512 values of 64 KiB. Each build ran three samples of 120 opens, 96,000 single-worker GETs, and 240,000 GETs across 12 workers. The probe compared returned values with the fixture and timed only the open calls in the open samples. [Storage probe samples](verification/sstable-read-local.csv)

| Measurement | v0.1.0 median (range) | Reusable validation buffers median (range) |
| --- | ---: | ---: |
| 120 opens | 1.408 s (1.387–1.448 s) | 1.255 s (1.161–1.319 s) |
| Single-worker GETs | 61,183/s (59,980–61,634/s) | 57,745/s (56,198–60,545/s) |
| 12-worker GETs | 200,934/s (194,894–216,062/s) | 197,986/s (176,790–214,777/s) |

The median open time dropped 10.9%. The candidate recorded lower median GET throughput at both worker counts, with overlapping ranges.

The retained candidate repeated the same Linux comparison against the published `v0.1.0` binary. All 1,440,000 measured reads were forwarded and verified. Each replica stayed in term 1 at commit and applied index 513, with stable flush and compaction counts and zero rejected client or peer connections.

| Mode | v0.1.0 mean reads/s | Retained candidate mean reads/s | v0.1.0 mean read p99 | Retained candidate mean read p99 |
| --- | ---: | ---: | ---: | ---: |
| Unrestricted | 8,468 | 8,880 | 3.069 ms | 2.667 ms |
| Target 3,000/s | 2,998 | 2,999 | 1.767 ms | 2.088 ms |

At the fixed target, the per-run read p99 spans overlapped at 1.566–1.967 ms for `v0.1.0` and 1.698–2.477 ms for the candidate. The read phase starts after table construction and compaction finish. The cluster samples show mixed tail-latency results under steady load, while the storage probe measures the direct effect on reopening a table. [Unrestricted samples](verification/sstable-validation-unrestricted.csv) · [Unrestricted settings](verification/sstable-validation-unrestricted-settings.json) · [Fixed-target samples](verification/sstable-validation-fixed-rate.csv) · [Fixed-target settings](verification/sstable-validation-fixed-rate-settings.json)

### Candidate Linux mixed-workload recovery

The retained build passed all 63 release tests on macOS and on Linux ARM64 with io_uring. In the Linux three-node guest it also completed 31,527 mixed operations in 180 seconds at a target of 180 ops/s. Eight clients exercised 192 keys with 64 KiB values. Each of the five leader crashes occurred while a mutation was in flight.

The surviving nodes agreed on a leader in 792–971 ms. The replacement first acknowledged a write in 836–1,027 ms from the kill request, including election detection and client routing. It acknowledged at least 541 mutations before the killed replica restarted. GET, PUT, and DELETE p99 across the entire workload were 16.40, 40.33, and 39.01 ms. These include retries. After the final recovery and again after a full cluster restart, every replica agreed with the expected state. Each pass checked 576 point reads, including 117 expected misses, and 24 scans. All eight replayed mutations returned their original commit indices. [Mixed-workload report](verification/sstable-validation-linux-mixed.json)

### Linux WAL and MemTable comparison

The candidate and a control build used the same Linux ARM64 guest, release profile, Raft journal, and LSM settings. The control changes only the MemTable implementation to an `RwLock<BTreeMap>` and passed all 17 storage integration tests with the io_uring WAL. Each of the eight fresh three-node clusters loaded 4,096 keys with 1,000-byte values and ran YCSB Workload A with 12 clients, a 6,000-operation warm-up, and 120,000 measured operations. The four configurations ran in one order and again in reverse order. All 960,000 measured operations succeeded, including 479,517 verified reads. All samples stayed in term 1, the replicas agreed on the commit and applied indices, and the commit index advances matched the successful update counts. [Control patch](../benchmarks/locked-memtable.patch) · [Run commands](operations.md#comparing-wal-and-memtable-choices) · [Samples](verification/linux-wal-memtable.csv) · [Settings and binary digests](verification/linux-wal-memtable-settings.json)

| MemTable | WAL | Mean ops/s | Mean read p99 | Mean update p99 |
| --- | --- | ---: | ---: | ---: |
| Locked BTreeMap | Blocking | 7,189 | 4.991 ms | 10.515 ms |
| Locked BTreeMap | io_uring | 9,121 | 2.525 ms | 6.289 ms |
| SkipMap | Blocking | 8,486 | 3.100 ms | 6.961 ms |
| SkipMap | io_uring | 7,437 | 4.407 ms | 9.931 ms |

Compared with the locked map and blocking WAL, SkipMap with io_uring averaged 3.4% higher throughput with overlapping per-run throughput ranges. Its mean read and update p99 were lower by 0.584 ms each. The locked map with io_uring had the highest throughput and lowest p99s in this run. Each configuration has two samples on one host, and swapping the maps changes both the data structure and its synchronization.

![Throughput and p99 latency for both MemTables with both WAL backends](benchmark-linux-wal-memtable.png)

### Directory ownership, snapshot budget, and idle compaction follow-up

The macOS storage probe compared the hardening build with `dc6ac32` on the same warm SSTable containing 512 values of 64 KiB. Three samples per build measured 120 opens, 96,000 single-worker GETs, and 240,000 GETs across 12 workers. All tested values matched the fixture. The open and 12-worker throughput ranges overlapped. [Storage probe samples](verification/hardening-storage-probe.csv) · [Settings and probe digests](verification/hardening-storage-probe-settings.json)

| Measurement | `dc6ac32` median | Hardening build median |
| --- | ---: | ---: |
| 120 opens | 1.230 s | 1.218 s |
| Single-worker GETs | 55,815/s | 58,644/s |
| 12-worker GETs | 183,303/s | 197,991/s |

The Linux comparison ran the two builds in baseline, hardening, hardening, baseline order. Each sample used three fresh loopback replicas with the io_uring WAL, 12 YCSB Workload C clients, and 512 values of 64 KiB. The unrestricted samples measured 300,000 reads after 24,000 warm-up reads. The fixed-rate samples measured 60,000 after 6,000 warm-up reads. All 1,440,000 requests were forwarded through a follower and verified their values. Every cluster stayed in term 1 at applied and commit index 513. [Unrestricted samples](verification/hardening-read-unrestricted.csv) · [Unrestricted settings](verification/hardening-read-unrestricted-settings.json) · [Fixed-rate samples](verification/hardening-read-fixed-rate.csv) · [Fixed-rate settings](verification/hardening-read-fixed-rate-settings.json)

| Mode | `dc6ac32` mean reads/s | `8102db8` mean reads/s | `dc6ac32` mean read p99 | `8102db8` mean read p99 |
| --- | ---: | ---: | ---: | ---: |
| Unrestricted | 8,604 | 8,607 | 2.746 ms | 2.710 ms |
| Target 3,000/s | 2,990 | 2,999 | 1.253 ms | 1.335 ms |

Unrestricted throughput differed by less than 0.1%. At the fixed target, the hardening build's mean of per-run p99s rose by 0.082 ms, with overlapping per-run ranges.

The three-node Linux io_uring build also completed 31,632 mixed 64 KiB operations in 180.01 seconds through five leader crashes. A replacement acknowledged its first write 758–976 ms after each kill request. Each replacement acknowledged at least 540 mutations while the old leader was down. GET, PUT, and DELETE p99, including retries, were 16.06 ms, 34.89 ms, and 36.62 ms. Every replica matched the expected state after healing and after a full restart. Each check verified 576 point reads, including 129 expected misses, 24 scans, and eight client replays at their original commit indices. [Mixed recovery report](verification/hardening-linux-mixed.json)

All 68 release tests passed on macOS with the blocking WAL and on Linux ARM64 with each WAL backend. Both platforms passed eight live partition rounds, and the replacement-leader demo reported the configured WAL on every restarted replica. The GitHub Actions matrix includes a dedicated io_uring configuration and its failover report check. [CI workflow](../.github/workflows/ci.yml)

The four-way Linux WAL and MemTable comparison repeated the same Workload A setup on `8102db8`. The locked BTreeMap control passed all 18 storage integration tests with io_uring. Each of the eight fresh-cluster samples completed 120,000 operations. Across the samples, all 960,000 operations succeeded, including 480,527 verified reads, and the committed index advanced by exactly the successful update count in each sample. [Samples](verification/hardening-wal-memtable.csv) · [Settings and build digests](verification/hardening-wal-memtable-settings.json)

| MemTable | WAL | Mean ops/s | Mean read p99 | Mean update p99 |
| --- | --- | ---: | ---: | ---: |
| Locked BTreeMap | Blocking | 8,637 | 2.837 ms | 6.769 ms |
| Locked BTreeMap | io_uring | 8,791 | 2.766 ms | 6.337 ms |
| SkipMap | Blocking | 9,107 | 2.463 ms | 6.233 ms |
| SkipMap | io_uring | 8,771 | 2.727 ms | 6.285 ms |

SkipMap with the blocking WAL led by mean throughput in this rerun. The earlier run favored the locked BTreeMap with io_uring. The ranking is sensitive to the run and should be read alongside the per-sample values.

### v0.1.1 failover across Linux VMs

The released ARM64 executable at `df2b70c` ran on three Ubuntu 24.04 guests with Linux 6.8.0-147, one vCPU, 1 GiB of RAM, and an ext4 virtual disk per guest. Raft traffic used the guests' private network. The verifier ran on the Mac and reached each client port over a separate forwarded endpoint. The three guests shared the same physical Mac and storage. All replicas reported the io_uring WAL backend. [Lima private guest network](https://lima-vm.io/docs/config/network/user-v2/) · [Run command and controller contract](operations.md#run-on-separate-hosts)

Each run used fresh data and measured 180 seconds with eight clients, a 180 operations/s target, and 64 KiB PUT values. Faults occurred during in-flight mutations. First write is measured from the fault request to the first client write acknowledged by the replacement leader.

| Leader fault | Faults | Completed operations | Operations/s | First write after fault |
| --- | ---: | ---: | ---: | ---: |
| Process SIGKILL | 5 | 31,599 | 175.56 | 961–1,045 ms |
| Forced VM shutdown | 3 | 31,574 | 175.41 | 1,612–1,709 ms |

Each replacement acknowledged at least 540 writes while the original leader was down. In the forced VM run the original leader booted from the same virtual disk and rejoined with a different Linux boot ID after each fault. The last boot logs from both affected guests recorded ext4 journal recovery. Each verification pass checked 576 point reads, 24 scans, and eight replayed mutations at their original commit indices. Those checks passed in both runs after healing and again after restarting all replica processes. [Process failover report](verification/v0.1.1-linux-vm-process-failover.json) · [VM failover report with boot IDs](verification/v0.1.1-linux-vm-guest-failover.json)

Failover across independent physical hosts and durability under physical loss of power remain open validation items.

### Streaming local snapshot creation

The test loaded 1,536 distinct 64 KiB values through eight clients on a single ARM64 node with the blocking WAL. The next write crossed the snapshot threshold at index 1,538. The Mac sampled process RSS during that write until the node reported the new snapshot index. Time includes staging, file sync, and journal compaction. The samples ran in baseline, streaming, streaming, baseline order on an Apple M2 with macOS 27.3.

| Build | RSS before trigger | Highest sampled RSS | Time to publish |
| --- | ---: | ---: | ---: |
| v0.1.1 A | 123.2 MiB | 309.8 MiB | 164.43 ms |
| Streaming A | 116.5 MiB | 124.8 MiB | 137.89 ms |
| Streaming B | 125.1 MiB | 125.2 MiB | 135.06 ms |
| v0.1.1 B | 122.3 MiB | 308.5 MiB | 188.74 ms |

Each run produced the same 100,698,660-byte snapshot. The node was killed after publication, and the v0.1.1 executable reopened the directory and verified all 1,536 values in each run. The RSS samples cover local creation. Startup recovery and follower installation have separate memory costs. [Snapshot design](architecture.md#raft-state-and-protocol)

### Streaming snapshot recovery and follower installation

Both builds recovered or installed a 100,698,660-byte snapshot of 1,536 distinct 64 KiB values. Startup samples reopened identical node directories and measured from process launch through leader readiness on a single node. Follower samples started an empty third replica after the other two had elected a leader. They measured through snapshot application on that replica. Each measurement used macOS process RSS sampling, the blocking WAL, and an Apple M2 with macOS 27.3. Each mode ran in baseline, streaming, streaming, baseline order.

| Mode | Baseline highest sampled RSS | Streaming highest sampled RSS | Baseline elapsed | Streaming elapsed |
| --- | ---: | ---: | ---: | ---: |
| Startup recovery | 292.2–292.7 MiB | 7.8 MiB | 1.17–1.19 s | 0.94–1.21 s |
| Chunked follower installation | 292.7–295.1 MiB | 8.8–9.7 MiB | 0.49–1.62 s | 0.34–1.43 s |

Every sample verified all 1,536 values. The followers installed byte-identical snapshots. In one streaming run, the original leader was killed after the third replica joined. The replacement acknowledged another write, and the third replica verified that write and the full fixture after restarting. Elapsed times include election or transfer and vary between samples. Transfers in these samples used the chunked protocol. [Raw samples](verification/snapshot-recovery-memory.json) · [Snapshot design](architecture.md#raft-state-and-protocol)

### Streaming single-frame snapshot transfers

Two live replicas installed a 65,559,036-byte snapshot on a fresh third replica. The snapshot held 1,000 distinct 64 KiB values. A local TCP relay counted the frames and confirmed that each sample used one InstallSnapshot frame and zero chunked snapshot frames. The test sampled the sender and follower's process RSS from follower launch through installation on an Apple M2 with macOS 27.3 and the blocking WAL. Each same-build pair ran twice, in baseline, streaming, streaming, baseline order.

| Process | Buffered peak RSS | Streaming peak RSS |
| --- | ---: | ---: |
| Sender | 133.6–134.7 MiB | 10.6–10.8 MiB |
| Follower | 131.8–132.5 MiB | 9.7–9.9 MiB |

One mixed-version sample ran in each direction between the baseline and streaming builds. All six runs installed byte-identical snapshots and verified all 1,000 values. In one streaming run, killing the original leader elected a replacement that acknowledged another write. The follower verified the fixture and the post-failover write after restarting. [Raw samples](verification/single-frame-snapshot-memory.json) · [Snapshot design](architecture.md#raft-state-and-protocol)

### Independent flush and compaction workers

The standalone storage probe seeds 512 keys with 64 KiB values, then starts eight clients that issue 5,120 updates and deletes in total. The MemTable flush threshold is 2 MiB and the Level 0 trigger is four files. The probe measures foreground throughput and per-mutation latency. It separately measures elapsed time through a final manual compaction. After reopening the store it checks all 512 keys, including expected deletions. [Compaction probe](../examples/compaction-pressure.rs)

Build the probe against each revision with the same toolchain, then run it on fresh directories in baseline, candidate, candidate, baseline order. For the baseline, use the probe source from this change with the v0.1.2 engine.

    cargo build --release --locked --example compaction-pressure
    KVRAFT_WAL_BACKEND=blocking target/release/examples/compaction-pressure target/pressure-sample

For an io_uring sample, build with `--features uring` and set `KVRAFT_WAL_BACKEND=io_uring` on Linux.

| Saturated write workload | v0.1.2 ops/s | Initial worker split ops/s | v0.1.2 write p99 | Initial worker split write p99 |
| --- | ---: | ---: | ---: | ---: |
| macOS ARM64, blocking WAL | 288–536 | 289–418 | 138–254 ms | 225–349 ms |
| Linux ARM64 guest, io_uring WAL | 845–1,565 | 1,009–1,818 | 64–145 ms | 68–79 ms |

Every run reopened and verified the expected state. All eight samples completed 151 flushes and 38 compactions. On Linux, the candidate completed the foreground workload and final compaction in 2.87–5.17 s, compared with 3.36–6.11 s for the baseline. The macOS candidate had a higher p99 in both comparisons. The two baseline repeats varied substantially on each platform.

For a targeted promotion sample, the probe seeds a 160 MiB Level 1 snapshot table and waits until the compactor creates its first Level 2 output. It issues one 64 KiB write that immediately schedules a flush and measures until the flush publication counter advances.

    KVRAFT_WAL_BACKEND=blocking target/release/examples/compaction-pressure target/promotion-sample promotion

On the Mac, v0.1.2 published the flush after the promotion, in 533–632 ms. The candidate published the flush in 28–31 ms while the promotion was still running. Each run verified all 2,561 keys after reopening. These samples measure a flush during an existing promotion. The saturated workload above captures the effects of sharing one storage device under sustained pressure. [Raw samples](verification/compaction-pressure.json)

#### macOS tail-latency follow-up

A rerun reproduced the initial macOS branch's 260–266 ms write p99, compared with 204–213 ms on v0.1.2. Batching the compaction output directory syncs and moving input retirement outside the state lock together reduced p99 to 226–228 ms in a separate comparison against 260–270 ms on the initial branch. Reusing the index built during SSTable creation and removing the redundant sync of the drained WAL segment during rotation improved throughput. The first longer macOS comparison still showed a higher p99, so the final build also buffers several large records per SSTable write and skips directory syncs for retired files after durable publication. The compactor still syncs every output file and syncs their directory before publishing the manifest. The recovery tests exercise process exits and manifest failures with multiple promotion outputs.

The initial macOS samples showed fast and slow periods on both builds. The sampled CPU temperature peaked at 47.5 °C during the short `ABBA BAAB` run, and macOS recorded no thermal or performance warning. The final macOS rerun increased `OPERATIONS_PER_WORKER` from 640 to 2,560 in both copies of the probe. Each sample ran 20,480 mutations and verified all 512 keys after reopening. The order was updated build, baseline, baseline, updated build. Median write p99 fell from 242 ms to 170 ms, and both updated-build samples had a lower p99 than both baseline samples. Median throughput rose from 352 to 548 ops/s.

In the Linux ARM64 guest, the final io_uring comparison used four 5,120-mutation samples per build in `ABBA BAAB` order. Median write p99 fell from 77.9 ms to 15.5 ms and median throughput rose from 1,250 to 2,390 ops/s. Every updated-build sample had a lower p99 than every baseline sample. Linux p99.9 still varied, reaching 923 ms in one updated-build sample. Every sample used io_uring and verified all 512 keys after reopening.

| Flush during active promotion | v0.1.2 flush publication | Updated branch flush publication |
| --- | ---: | ---: |
| macOS ARM64, blocking WAL | 547–1,019 ms | 23–25 ms |
| Linux ARM64 guest, io_uring WAL | 476–972 ms | 9–11 ms |

On the updated branch, the flush published before the promotion finished in all four trials. On v0.1.2, it published after the promotion. Each trial verified all 2,561 keys after reopening. [Follow-up samples and binary checksums](verification/compaction-pressure-followup.json)

### Sparse Level 0 compaction

The sparse probe seeds one Level 1 table with 512 keys and 64 KiB values. It writes 64 updates to two keys outside that table's range and flushes after each update. Each sample completes 16 compactions and checks all 514 keys after reopening. The probe uses the same source and separate build directories for v0.1.3 and the updated engine. Four samples per build ran in `ABBA BAAB` order on each platform.

    cargo build --release --locked --example compaction-pressure
    KVRAFT_WAL_BACKEND=blocking target/release/examples/compaction-pressure target/sparse-sample sparse

On Linux, build with `--features uring` and set `KVRAFT_WAL_BACKEND=io_uring`. The reported sparse throughput includes the explicit flush after every write.

| Sparse workload | v0.1.3 median writes/s | Updated median writes/s | v0.1.3 median compaction time | Updated median compaction time |
| --- | ---: | ---: | ---: | ---: |
| macOS ARM64, blocking WAL | 22.7 | 39.7 | 1,400 ms | 249 ms |
| Linux ARM64 guest, io_uring WAL | 31.7 | 252.6 | 1,602 ms | 50 ms |

On both platforms, compaction input fell from 543,393,249 bytes to 6,170,348 bytes and output fell from 539,323,776 bytes to 2,100,544 bytes. The sparse fixture isolates the cost of rewriting one untouched table between two hot key ranges.

The dense probe uses eight writers and overlaps the same keyspace. The short runs used four 5,120-mutation samples per build. The longer Mac run doubled `OPERATIONS_PER_WORKER` to 1,280 in both probes and ran two samples per build in updated, baseline, baseline, updated order. Median compaction bytes differed by less than 0.1% in each comparison. The short Mac p99 median was higher on the updated build, while the longer Mac run showed a lower median. Short-run Linux throughput was lower on the updated build with a lower p99 median.

| Dense workload | v0.1.3 median ops/s | Updated median ops/s | v0.1.3 median write p99 | Updated median write p99 |
| --- | ---: | ---: | ---: | ---: |
| macOS ARM64, 5,120 mutations | 471 | 484 | 171 ms | 198 ms |
| macOS ARM64, 10,240 mutations | 391 | 559 | 218 ms | 171 ms |
| Linux ARM64 guest, 5,120 mutations | 1,329 | 1,263 | 59.1 ms | 56.4 ms |

The separate 160 MiB promotion probe verified flush publication before the promotion finished on both builds in every trial. Each trial checked all 2,561 keys after reopening. [Raw samples and binary checksums](verification/sparse-compaction.json)

### Per-key tombstone reclamation

The delete probe promotes a 42 MiB table into Level 2 and adds 2,048 keys in two ranges outside it. It deletes all 2,048 edge keys and two Level 2 keys, using four batches of 512 edge deletes with explicit flushes. Each sample measures the resulting Level 0 compaction and verifies all 2,720 keys after reopening. The baseline is the merge of the sparse compaction change into `main`. Both builds use the same probe source and separate build directories. Four samples per build run in `ABBA BAAB` order on each platform.

    cargo build --release --locked --example compaction-pressure
    KVRAFT_WAL_BACKEND=blocking target/release/examples/compaction-pressure target/tombstone-sample tombstones

On Linux, build with `--features uring` and use `KVRAFT_WAL_BACKEND=io_uring`.

The compaction took 2,414,659 bytes of input in every sample. Output fell from 1,139,626 bytes to 1,663 bytes on both platforms, a 99.85% reduction. The updated build kept the two tombstones needed to mask retained Level 2 values.

| Delete workload | Baseline median compaction | Updated median compaction | Baseline median delete and flush | Updated median delete and flush |
| --- | ---: | ---: | ---: | ---: |
| macOS ARM64, blocking WAL | 20.49 ms | 15.08 ms | 192.01 ms | 192.83 ms |
| Linux ARM64 guest, io_uring WAL | 4.92 ms | 2.29 ms | 37.39 ms | 35.30 ms |

Each dense comparison used two samples per build. The short comparison ran 5,120 mutations per sample in baseline, updated, updated, baseline order. The longer comparison doubled `OPERATIONS_PER_WORKER` to 1,280 in both copies of the probe and reversed the order. The short dense runs had higher median p99 on the updated build, while the longer runs had lower median p99 on both platforms. Median dense compaction bytes differed by less than 0.1% in each comparison.

| Dense workload | Baseline median ops/s | Updated median ops/s | Baseline median p99 | Updated median p99 |
| --- | ---: | ---: | ---: | ---: |
| macOS ARM64, 5,120 mutations | 533 | 454 | 191.5 ms | 236.1 ms |
| macOS ARM64, 10,240 mutations | 466 | 588 | 185.6 ms | 174.1 ms |
| Linux ARM64 guest, 5,120 mutations | 2,007 | 1,872 | 28.9 ms | 41.8 ms |
| Linux ARM64 guest, 10,240 mutations | 1,487 | 1,614 | 58.2 ms | 45.1 ms |

The sparse probe measured identical compaction bytes for both builds. Median write-plus-flush throughput moved from 36.3 to 35.7 ops/s on macOS and from 326.8 to 270.6 ops/s in the Linux guest. In every promotion trial, the flush published before the promotion finished, and all 2,561 keys were verified after reopening. [Raw samples and binary checksums](verification/compaction-tombstones.json)

### Follower commit-to-application latency

The loopback probe appends one uncommitted 1 KiB put at a time to a fresh follower and waits for its journal acknowledgement. It then sends an empty AppendEntries with an advanced commit index, and polls follower status until that entry is applied. A varying 0–9 ms delay before the commit samples different phases of the idle polling interval. The timed interval includes the commit RPC, durable local WAL application, and observation through the status socket. The harness requests a 250 µs delay between status polls. After 64 writes, it restarts the follower and verifies the durable applied checkpoint.

    cargo build --release --all-features --locked
    python3 scripts/bench-append-receive.py target/release/kvraft --commit-wake

The comparison uses baseline `7f863ca` and four samples per build in `ABBA BAAB` order. Each sample contains 64 commit-to-application measurements. macOS uses the blocking WAL and the Linux ARM64 guest uses io_uring.

| Platform | Median, baseline | Median, updated | p95, baseline | p95, updated |
| --- | ---: | ---: | ---: | ---: |
| macOS ARM64 | 9.77 ms | 3.92 ms | 15.75 ms | 4.94 ms |
| Linux ARM64 guest | 7.43 ms | 1.68 ms | 12.28 ms | 2.61 ms |

The table reports the median of the four per-sample statistics for each build. Both builds applied all 64 entries on every run and recovered applied index 64 after restart. The fixture measures an idle follower receiving commit notices one at a time. [Raw benchmark samples and binary digests](verification/raft-apply-wake.json)

### Raft conflict hints

The probe fills a fresh follower journal with 17 entries in term 1 and a suffix of 256 or 524,288 entries in term 2. It sends 128 empty AppendEntries requests over a persistent loopback peer connection. Each request supplies the last index with the wrong term and must return conflict index 18. The measured interval is the request and reply. Seeding and restart checks run outside the timer. After restart, a heartbeat with the correct term confirms the tail and the conflicting heartbeat must return the same hint.

    cargo build --release --all-features --locked
    python3 scripts/bench-append-receive.py target/release/kvraft --conflict-hints

The comparison uses four samples per build in `ABBA BAAB` order against merged baseline `8f3ee41`. Each sample reports the median of its 128 requests. The macOS run uses the blocking WAL, and the Linux ARM64 guest uses io_uring.

| Platform | 256 entries, baseline | 256 entries, updated | 524,288 entries, baseline | 524,288 entries, updated |
| --- | ---: | ---: | ---: | ---: |
| macOS ARM64 | 67.91 µs | 67.65 µs | 838.14 µs | 85.94 µs |
| Linux ARM64 guest | 18.15 µs | 17.76 µs | 1,013.07 µs | 17.85 µs |

The table reports the median across the four sample medians. Both builds returned conflict index 18 for every measured request and verified the retained journal after restart. The fixture leaves entries uncommitted to exercise a retained term without state-machine application. The timing covers the rejection round trip. [Raw samples and binary digests](verification/raft-conflict-hints.json)

### Retained-log follower catch-up

The probe isolates one follower across all of its peer links. Twelve clients commit 4,096 distinct 1 KiB values through the remaining two voters. Every sample starts with a fresh three-node cluster, a 16 MiB MemTable on each node, and a snapshot threshold above the fixture. The leader stays in the same term. The follower starts one entry into the log and catches up over 16 journal syncs with a snapshot index of zero.

    cargo build --release --all-features --locked
    python3 scripts/partition-check.py --binary target/release/kvraft \
        --append-catch-up-entries 4096 --value-bytes 1024 --workers 12

Timing starts when the follower's links reopen. The probe polls local status to record when the follower has synced the final entry and when it has applied that entry. Scans then verify every value through the follower's quorum-confirmed read path. Four samples per build run in `ABBA BAAB` order against baseline `39fea6f`. macOS uses the blocking WAL and the Linux ARM64 guest uses io_uring.

| Platform | Baseline median journal catch-up | Updated median journal catch-up | Baseline median applied catch-up | Updated median applied catch-up |
| --- | ---: | ---: | ---: | ---: |
| macOS ARM64 | 561.79 ms | 108.90 ms | 643.07 ms | 634.94 ms |
| Linux ARM64 guest | 428.26 ms | 59.18 ms | 436.90 ms | 129.54 ms |

Both builds performed the same 16 journal syncs and verified all 4,096 values in every sample. Applied catch-up improved in the Linux guest. The macOS applied-time ranges overlapped even though journal catch-up improved. The stalled-peer check on macOS also passed a write and verified read using the healthy quorum. Separate 64 KiB mixed-workload failover runs verified every replica after healing and after a full restart on both platforms. [Raw samples and failover evidence](verification/raft-catch-up.json)

### Buffered WAL recovery

The recovery probe seeds two single-segment WAL fixtures using the baseline engine at `0c9b86a`. The small fixture has 262,144 records and 512 distinct keys. The large fixture has 1,024 records and 256 distinct keys. Values are 64 bytes and 64 KiB respectively, with deletes mixed in. Both builds use identical probe source and separate build directories. After a warm-up open for each build, each pair runs four samples per build in `ABBA BAAB` order. In each comparison, both builds reopen the same fixture, and the fixture checksum is checked again after the runs.

    cargo build --release --locked --example wal-recovery
    KVRAFT_WAL_BACKEND=blocking target/release/examples/wal-recovery target/wal-small seed small
    KVRAFT_WAL_BACKEND=blocking target/release/examples/wal-recovery target/wal-small reopen small

Use `large` for the second fixture and a fresh seed directory. For Linux io_uring, build with `--features uring` and set `KVRAFT_WAL_BACKEND=io_uring`. The same buffered reader replays the WAL under both backends.

| Warm-cache environment | Small baseline | Small buffered | Large baseline | Large buffered |
| --- | ---: | ---: | ---: | ---: |
| macOS ARM64, blocking WAL | 588.25 ms | 55.20 ms | 21.80 ms | 20.34 ms |
| Linux ARM64 guest, blocking WAL | 345.93 ms | 44.61 ms | 19.60 ms | 19.13 ms |
| Linux ARM64 guest, io_uring WAL | 345.71 ms | 45.32 ms | 20.30 ms | 20.00 ms |

The table reports median `Store::open` time, including record validation, MemTable rebuild, and worker startup. Each run then verifies every key and the final sequence number. The fixtures were byte-identical on macOS and Linux. [Raw samples, fixture checksums and binary checksums](verification/wal-recovery.json)

### Streamed follower AppendEntries

The probe sends one production-format batch of 256 puts to a fresh follower over its dedicated loopback peer socket. The two fixtures use 1 KiB and 192 KiB values. The large payload is 48 MiB before frame metadata. A heartbeat warms the connection before timing. The measured interval starts when the client sends the batch and ends when the follower returns a successful durable acknowledgement. The batch leaves the commit index at zero to measure replication without applying the puts to the state machine. Each run kills and restarts the follower, checks that it acknowledges a heartbeat at the recovered index, and hashes the journal.

    cargo build --release --all-features --locked
    python3 scripts/bench-append-receive.py target/release/kvraft --wal blocking

Use `--wal io_uring` on Linux to select the local storage WAL backend. Both backends use the same Raft journal path. Each platform compares four samples per build in `ABBA BAAB` order against baseline `9589bc7`. The Linux guest uses one discarded warm-up per build. Peak RSS is the follower process high-water mark from `wait4` on macOS and `VmHWM` after exec on Linux.

| Platform and value size | Baseline median peak RSS | Streamed median peak RSS | Baseline median durable ack | Streamed median durable ack |
| --- | ---: | ---: | ---: | ---: |
| macOS ARM64, 1 KiB | 5.23 MiB | 4.75 MiB | 3.50 ms | 2.63 ms |
| macOS ARM64, 192 KiB | 149.09 MiB | 52.88 MiB | 66.61 ms | 57.11 ms |
| Linux ARM64 guest, 1 KiB | 5.29 MiB | 5.05 MiB | 1.44 ms | 1.18 ms |
| Linux ARM64 guest, 192 KiB | 102.55 MiB | 53.74 MiB | 119.02 ms | 62.89 ms |

The 192 KiB fixture reduced median peak RSS by 65% on macOS and 48% in the Linux guest. Large-batch acknowledgement times in the guest varied from 88 to 138 ms on the baseline and 58 to 109 ms with streaming. Every sample recovered the expected last index and produced the same journal bytes for its fixture.

Separate 64 KiB mixed-workload runs killed the leader while requests were active and verified data after healing and after restarting every replica. These runs passed on macOS with the blocking WAL, on Linux with io_uring, and on macOS with a baseline leader and two updated followers. The mixed-version run elected an updated successor. [Raw benchmark samples and failover checks](verification/append-entries-receive.json)

### Streamed leader AppendEntries

The probe runs the production AppendEntries writer against a draining loopback socket. The small fixture sends 32 frames of 256 entries with 1 KiB values. The large fixture sends one frame of 256 entries with 192 KiB values, or 48 MiB before metadata. The timer starts before the first write and stops when the reader reports that it consumed the last timed frame. The process records peak RSS at that point, including the input batch and the reader's 64 KiB scratch buffer. It then repeats the transfers without timing to verify a SHA-256 digest of the wire bytes.

    cargo build --release --all-features --locked --example append-entries-send
    target/release/examples/append-entries-send small
    target/release/examples/append-entries-send large

The comparison uses baseline `39fea6f` and runs four samples per build in `ABBA BAAB` order. Linux repeats the sequence with the same release binaries after the live tests, for eight samples per build. Each sequence starts after one discarded warm-up per fixture and build. All measured binaries produced the same wire digest for each fixture.

| Host and fixture | Baseline median peak RSS | Updated median peak RSS | Baseline median send and drain | Updated median send and drain |
| --- | ---: | ---: | ---: | ---: |
| macOS ARM64, 1 KiB | 2.39 MiB | 2.23 MiB | 6.44 ms | 6.42 ms |
| macOS ARM64, 192 KiB | 99.45 MiB | 49.91 MiB | 28.04 ms | 24.97 ms |
| Linux ARM64 guest, 1 KiB | 2.38 MiB | 2.38 MiB | 1.33 ms | 1.39 ms |
| Linux ARM64 guest, 192 KiB | 98.25 MiB | 50.49 MiB | 24.45 ms | 9.87 ms |

The large fixture roughly halved peak RSS on both platforms. The first Linux small-fixture comparison measured medians of 1.27 ms for baseline and 2.10 ms for the update. The repeat measured 1.37 ms and 1.35 ms with identical executables.

Three-node clusters on macOS with the blocking WAL and on Linux with io_uring passed the 64 KiB mixed workload through leader failure, healing, and full restart. A macOS mixed-version cluster verified replication from an updated leader to baseline followers. A baseline follower took over and the cluster recovered the acknowledged data after restart. [Raw benchmark samples and failover checks](verification/append-entries-send.json)

### Buffered Raft journal writes

The journal probe measures production appends with one sync per group and atomic journal replacement with file and directory syncs. It compares the buffered writer with `aabbafe`, the merged baseline. The 64-byte fixture writes 16,384 entries in groups of 64. The 64 KiB fixture writes 512 entries in groups of 16. Each platform runs four samples per build in `ABBA BAAB` order from separate executables with the same probe source. Each sample reopens the appended and replaced journals and checks every entry, every file offset, and the journal checksum.

    cargo test --release --locked --lib raft::applied_checkpoint_tests::journal_write_probe -- --exact --ignored --nocapture

The separate three-node loopback comparison uses `kvraft bench-cluster <leader-address> 4096 16 0 uniform`. Each sample seeds 1,000 keys and times 4,096 writes with 16 clients. It checks that all three replicas applied the writes. Runs use dedicated peer listeners, pre-vote, a 2-second election timeout base, 32 client workers, and a snapshot threshold of 16,384 entries. Two samples per build run in `ABBA` order on each platform.

| Journal fixture | Baseline median append | Buffered median append | Baseline median replacement | Buffered median replacement |
| --- | ---: | ---: | ---: | ---: |
| macOS ARM64, 64-byte values | 1,000.8 ms | 704.4 ms | 96.1 ms | 9.2 ms |
| macOS ARM64, 64 KiB values | 119.0 ms | 118.5 ms | 29.9 ms | 31.0 ms |
| Linux ARM64 VM, 64-byte values | 133.1 ms | 110.8 ms | 19.5 ms | 3.1 ms |
| Linux ARM64 VM, 64 KiB values | 71.4 ms | 71.6 ms | 39.2 ms | 41.1 ms |

Each fixture had the same journal length and checksum on both builds and platforms. The small-entry journal benefited from buffering across entries. Large-record times stayed close and median replacement time was slightly higher on the buffered build.

| Three-node workload | Baseline median writes/s | Buffered median writes/s | Baseline median write p99 | Buffered median write p99 |
| --- | ---: | ---: | ---: | ---: |
| macOS ARM64, blocking WAL | 745 | 802 | 42.2 ms | 41.2 ms |
| Linux ARM64 VM, io_uring WAL | 7,717 | 8,029 | 3.74 ms | 3.49 ms |

The Raft journal uses the same buffered file writer with either local storage WAL backend. The raw samples include the earlier macOS run that buffered entries before the encoder was changed to emit each frame contiguously. [Raw samples and binary checksums](verification/raft-journal-writes.json)

### Buffered Raft journal recovery

The probe compares the buffered reader with the merged baseline `9589bc7`. It warms the file cache before timing `read_log`, which opens the journal, validates frames, decodes entries, and rebuilds offsets. Each build uses the same probe source and the production writer to generate its fixtures. Both fixtures use a nonzero snapshot base and two entry terms, with one delete for every 31 puts. The small fixture contains 65,536 entries with 64-byte put values and the large fixture contains 1,024 entries with 64 KiB put values. Each sample checks every decoded entry, the base index and term, every offset, and the journal length and checksum.

    cargo test --release --all-features --locked --lib raft::applied_checkpoint_tests::journal_recovery_probe -- --exact --ignored --nocapture

| Warm-cache environment | Small baseline | Small buffered | Large baseline | Large buffered |
| --- | ---: | ---: | ---: | ---: |
| macOS ARM64 | 97.18 ms | 4.06 ms | 19.90 ms | 18.43 ms |
| Linux ARM64 guest | 64.69 ms | 5.95 ms | 26.41 ms | 26.73 ms |

Each column reports the median of four samples per build on each platform in `ABBA BAAB` order. The Linux guest ran on the same Apple M2 as the native macOS run. The small journal recovered in about one twenty-fourth of the baseline time on macOS and one eleventh on Linux. The large-journal medians were within 1.5 ms of baseline. These are warm-cache journal recovery timings. The probe excludes snapshot loading, log application, and leader election. [Raw samples, fixture checksums, and executable digests](verification/raft-journal-recovery.json)
