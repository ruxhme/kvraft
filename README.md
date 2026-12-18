# kvraft

A Rust key-value store that combines a durable log-structured merge tree with Raft replication. It includes a Linux io_uring WAL, leveled compaction, quorum reads, and a live failover demo.

## Quick start

Use Rust 1.88 or later and Python 3.10 or later on macOS or Linux.

```sh
cargo build --release --locked
./scripts/demo.sh
```

The demo starts three temporary loopback nodes, runs concurrent GET, PUT, and DELETE requests, and kills the leader during traffic. It checks all three replicas after the remaining nodes elect a replacement and again after a full restart. The workload also checks that retried writes return their original commit indices. A typical run takes about half a minute. [Release notes](docs/release.md)

## Architecture

```text
Client → TCP → Raft leader
                  │
                  ├─ AppendEntries → voter quorum → commit
                  │                                   │
                  └────────── reply after local apply ─┘
                                                      │
                                      LSM WAL → concurrent SkipMap
                                                      │
                                    background flush → Level 0 SSTables
                                                      │
                                               leveled compaction
```

- **Storage.** Group-committed, checksummed WAL records precede MemTable publication. Flushes write immutable SSTables with sparse indexes and Bloom filters. Background compaction merges overlapping ranges and preserves tombstones while older values may still exist elsewhere.
- **Replication.** Followers sync log entries before acknowledging replication. The leader applies committed commands in order and then acknowledges the client. The default read path passes a fresh quorum barrier. Optional follower reads obtain a read index from the leader and wait for local application.
- **Recovery.** Snapshots compact the journal and let lagging replicas catch up. Joint consensus supports live voter changes among registered peers. Sequenced mutations preserve the original commit index across retries, failover, and snapshots.

[Architecture and guarantees](docs/architecture.md) · [Review against the original design](docs/architecture-review.md)

## Verification and benchmarks

| Exercise | Observed result |
| --- | --- |
| Six-minute mixed 64 KiB cluster workload | 75,388 operations through eight leader crashes. After full restart, all three replicas agreed on 192 keys and all eight latest client retries returned their original commit indices. |
| Sustained 64 KiB YCSB Workload C | 9 million verified reads across three complete loopback runs. Per-window traces show the effect of performance-core frequency on sustained throughput. |
| Warm storage probe with 512 SSTables | Per-level indexing reached 5.45× the previous point-read rate and 160× the previous one-row scan rate. |

These measurements cover one shared host or a warm local storage fixture, as indicated in the benchmark report. It includes test settings, throughput, latency percentiles, and the blocking versus io_uring comparison. [Benchmark results](docs/benchmark-results.md)

Run the release tests and a loopback partition check:

```sh
cargo test --release --locked
KVRAFT_PRE_VOTE=1 python3 scripts/partition-check.py --rounds 8 --scan --sequenced
```

On a Linux host that permits io_uring:

```sh
cargo build --release --locked --features uring
KVRAFT_WAL_BACKEND=io_uring ./scripts/demo.sh
```

## Work with the cluster

```sh
./scripts/run-local-cluster.sh start
./scripts/run-local-cluster.sh status
```

The helper uses local ports 7101–7103. Use the port of the node shown as leader for writes and default reads. For example, if node 2 is the leader:

```sh
target/release/kvraft put 127.0.0.1:7102 symbol:ABC 101.25
target/release/kvraft get 127.0.0.1:7102 symbol:ABC
target/release/kvraft scan 127.0.0.1:7102 symbol: 100 'symbol;'
./scripts/run-local-cluster.sh stop
```

The standalone storage CLI starts at `target/release/kvraft local data/local`. The operations guide covers reusable client IDs, membership changes, leadership handoffs, benchmarks, and node configuration. [Operations guide](docs/operations.md)

## Deployment assumptions

The default service uses plaintext TCP on a trusted network and a peer address registry supplied at startup. Durability assumes the filesystem honors sync and atomic rename. The tests exercise abrupt process exits, partitions, and replica restart. [Limits and guarantees](docs/architecture.md#durability-and-consistency)

[MIT license](LICENSE)
