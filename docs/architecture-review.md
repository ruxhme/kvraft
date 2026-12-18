# Architecture review

This maps the storage, consensus, and evaluation requirements in the original design brief to the implementation and release evidence.

| Original requirement | Implementation and verification |
| --- | --- |
| Durable append-only WAL and crash recovery | The WAL writer batches checksummed writes and waits for data sync before MemTable publication. Logs with incomplete final frames and corrupt complete frames are covered by storage recovery tests. [WAL backend](../src/storage/wal_io.rs) · [Storage tests](../tests/storage.rs) |
| Linux asynchronous WAL with io_uring | The opt-in ring backend writes the same record format and waits for sync completion. The Linux build was exercised with release tests and mixed failover using the ring. Its paired YCSB comparison holds the MemTable implementation constant. [io_uring configuration](operations.md#linux-wal-backend) · [Matched YCSB results](benchmark-results.md#release-build-linux-ycsb-wal-comparison) |
| Concurrent ordered MemTable | A concurrent SkipMap holds the latest sequence for each key. Reservation, WAL ordering, and rotation have separate coordination. Flush freezes one immutable MemTable while the replacement accepts writes. [Storage engine](architecture.md#storage-engine) |
| Immutable Level 0 SSTables with indexes and Bloom filters | Background flush produces key-sorted files with per-record checksums, a sparse block index, and a table-wide Bloom filter. Readers use positional I/O on Unix. Fixtures exercise exact block boundaries, corruption, and concurrent cursors. [SSTables](../src/storage/sstable.rs) · [Storage tests](../tests/storage.rs) |
| Leveled merge and reclamation | Byte budgets promote files into deeper levels, merges retain the latest sequence, and tombstone removal checks overlapping retained files. Manifest publication is atomic and tested across recovery points. The live fixture promoted files to Level 2 on every replica. [Storage engine](architecture.md#storage-engine) · [Compaction validation](benchmark-results.md#indexed-sstable-reads-and-compaction-validation) |
| Raft elections, log replication, and state-machine application | Randomized elections and heartbeats use the configured voters. AppendEntries confirms durability before the leader advances commit. Reads require a fresh quorum. A write succeeds after quorum commit and local application. [Raft state and protocol](architecture.md#raft-state-and-protocol) · [Cluster tests](../tests/raft_cluster.rs) |
| Integrated YCSB and simulated failures | Workloads A, B, C, and E use the pinned 0.17.0 client. The live harness exercises partitions and lost replies. A sustained mixed workload verifies the acknowledged state after repeated leader exits and a full restart. [YCSB commands](operations.md#ycsb-workloads-a-b-c-and-e) · [Sustained failover](benchmark-results.md#sustained-64-kib-mixed-workload-through-leader-crashes) |

## Release boundaries

The design brief described eBPF compaction offload as exploratory. The release implements background compaction in userspace. The io_uring evaluation compares two WAL implementations on the same build and reports the measured direction of each change. Default reads go through the leader. Opt-in follower reads obtain a fresh read index from the leader and wait for local application.

The validated faults are software partitions, process exits, and restart. Hardware power loss and geographically distributed deployments remain outside the measured release scope. See [durability and consistency assumptions](architecture.md#durability-and-consistency).
