# Local operations

## Data directory ownership

Give each node its own `--data-dir`. The node locks that directory and its `kv` store before recovery. The local CLI also locks the store, including for `get` and `stats`, because it opens the WAL for recovery and writing. Use the network client while a node is running. An existing `LOCK` file is normal. The operating system releases its lock when the owner shuts down or exits.

## Three-node demo

Build the binary and start all three local nodes:

    cargo build --release
    ./scripts/run-local-cluster.sh start

The helper waits until all three nodes respond to ping. It keeps stable node data under data/local-cluster/node-1 through node-3, records process IDs under data/local-cluster/pids, and redirects output to node-specific logs. `status` shows each node's role and known leader. Restarting the processes with those directories preserves the Raft and LSM state.

Check node status:

    ./scripts/run-local-cluster.sh status
    target/release/kvraft ping 127.0.0.1:7101

To scan sorted keys through the leader, run `kvraft scan <leader> <start> <limit> [end]`. The start is inclusive and the optional end is exclusive. A scan returns up to 1,000 live rows and rejects responses that would exceed 64 MiB. Each result row prints a key and value separated by a tab.

The ping response includes node ID, role, term, known leader, commit index, and log length. The demo does not automatically redirect client requests; use the leader ID to choose the matching port.

The local storage `stats` command reports active/immutable MemTable accounting, SSTable and WAL sizes, group-commit sync and record totals, flush state, and flags for background flush, WAL write, or compaction failure. A failed flush or compaction can be retried with `local <data-dir> compact` or the storage API's `compact()` method. After a WAL write failure, inspect the disk state before reopening; recovery truncates an incomplete final frame and rejects checksum corruption.

`local stats` and cluster `ping` include `wal_backend` and cumulative flush and compaction counts since the store opened. `flush_micros` and `compaction_micros` sum successful work through durable manifest publication. Compaction byte counters sum full input and output SSTable file sizes, including indexes. Use differences between samples from the same running node to measure work performed during a load interval.

## Linux WAL backend

The store uses the blocking backend by default. To select the ring backend on a Linux kernel that allows io_uring, build and run with the feature enabled.

    cargo build --release --locked --features uring
    KVRAFT_WAL_BACKEND=io_uring target/release/kvraft local data/linux-wal put key value
    KVRAFT_WAL_BACKEND=blocking target/release/kvraft local data/linux-wal get key
    KVRAFT_WAL_BACKEND=io_uring cargo test --release --locked --features uring

Both backends use the same on-disk format, so an offline store can reopen with either. An explicit io_uring selection fails startup with an error if the build or kernel cannot open a ring. Set the environment variable before starting cluster nodes to use the backend for their local LSM stores. Raft journal syncs remain separate from LSM WAL syncs.

The comparison runs both modes against the same binary in alternating order. Use a new output directory on the filesystem being measured. The script keeps the binary digest, options, per-run logs, and CSV results in that directory.

    python3 scripts/bench-wal.py target/bench-linux-wal --operations 100000 --workers 8 --read-percent 50 --pairs 3

To compare the WAL backends in a live three-node cluster using verified YCSB Workload A, install a JDK and use a new output directory. The harness uses ports 7101–7103 and 7201–7203 during each sample. It records the binary digest, per-replica counters, operation counts, and throughput and latency results.

    python3 scripts/bench-ycsb-wal.py target/linux-ycsb-wal

[Matched Linux YCSB results](benchmark-results.md#release-build-linux-ycsb-wal-comparison)

## Retrying writes after a lost reply

Allocate a stable, nonzero client ID and advance its decimal sequence only after receiving a successful reply. Keep the exact request payload until the reply is known. If the connection times out or the leader changes, send the same sequence and payload to the current leader.

    target/release/kvraft put-once 127.0.0.1:7101 c71e17 1 symbol:ABC 101.25
    target/release/kvraft delete-once 127.0.0.1:7101 c71e17 2 symbol:ABC

Client IDs are hexadecimal values up to 128 bits. Use a randomly generated ID for a real client. Keep one outstanding mutation per ID. A retry of the most recent successful mutation returns its original commit index. An older sequence or a different payload for the same sequence returns an error. The cluster retains at most 65,536 IDs. Those IDs remain available across node restarts and snapshots. Upgrade all nodes before using sequenced writes because their journal records and session snapshots require the updated reader.

## Manual node configuration

Give each process the same peer IDs and addresses, excluding its own ID from `--peers`.

    target/release/kvraft node --id 1 --listen 127.0.0.1:7101 \
      --data-dir data/node-1 \
      --peers 2=127.0.0.1:7102,3=127.0.0.1:7103

The default MemTable flush threshold is 4 MiB and automatic compaction starts at four Level 0 SSTables. A dedicated worker merges Level 0 and promotes files from over-budget levels. If Level 0 reaches eight tables at the default settings, the flusher gives a Level 0 merge a turn before adding another SSTable. The on-disk budget starts at 40 MiB for Level 1 and grows tenfold per level. Each successful merge increments the compaction counter. Set the flush threshold with `--memtable-bytes N` and the Level 0 compaction trigger with `--compact-after-tables N` (minimum 2). The high watermark is twice the compaction trigger. Store files live in the node data directory's `kv` subdirectory. Raft persistence uses `raft.meta`, `raft.log`, `raft.snapshot`, and `raft.applied`.

The default shared listener serves client and peer sockets through 16 blocking workers, with a queue of up to 128 additional sockets. Set `KVRAFT_CONNECTION_WORKERS` from 1 to 512 before starting the nodes to change the pool size. Budget a worker for each active client and incoming peer connection, plus room for elections and status requests. Ping reports `connection_workers` and `active_connections`, including the socket serving the ping. New sockets close when the queue is full, and `ping` exposes the cumulative `connection_rejections` count for the current process. Idle connections time out after three seconds. Clients should reuse healthy connections for multi-request workloads. Each peer worker sends heartbeats independently and handles its own snapshot transfers. The leader returns once a majority confirms the read barrier or commits the write, with a 2-second quorum timeout.

Do not run two processes with the same node ID or data directory. Do not expose the demo protocol to an untrusted network.

Raft term and vote metadata live in `raft.meta`; the checksummed journal lives in `raft.log`, and the checksummed applied-state snapshot lives in `raft.snapshot`. By default a node snapshots after 1,024 applied entries beyond its current snapshot base. Set `KVRAFT_SNAPSHOT_AFTER_ENTRIES` to a positive integer to change that threshold. Snapshot bytes are synced to a temporary file outside the Raft core lock before publication and journal compaction. Snapshots support up to one million live keys and 256 MiB of encoded state. Payloads above the single-frame threshold transfer in 1 MiB chunks through a temporary staging file; the default threshold is just below 64 MiB, and `KVRAFT_SNAPSHOT_FRAME_LIMIT_BYTES` can lower it. A follower suppresses elections during an active transfer and its final installation; stalled transfers expire after 30 seconds without a valid chunk. An interrupted transfer or unpublished snapshot is discarded on restart. `KVRAFT_ELECTION_TIMEOUT_BASE_MS` can tune the base election timeout for slower environments; it defaults to 220 ms, adds 0–179 ms of jitter at the default, and scales the jitter window to half the configured base for larger values. The base is capped at 60 seconds. States beyond the key or byte cap are retried every 1,024 applied entries and can eventually reach the journal's 16 GiB or 10 million retained-entry cap. Older `raft.state` files and version-1 journals remain readable. `ping` reports commit/applied progress, the snapshot base, snapshot-install byte progress and whether installation is active, rejected connections, Raft log sync and record totals, and local WAL sync and record totals since process start.

Startup and follower installation validate the staged snapshot and stream its rows into a replacement SSTable. Single-frame transfers keep their existing wire layout and stream the body in 64 KiB blocks. To test the chunked receive path with smaller snapshots, set `KVRAFT_SNAPSHOT_FRAME_LIMIT_BYTES` on the sending replicas. [Recovery memory measurements](benchmark-results.md#streaming-snapshot-recovery-and-follower-installation) · [Single-frame transfer measurements](benchmark-results.md#streaming-single-frame-snapshot-transfers)

## Dedicated peer listeners

Use `--peer-listen` to reserve a separate TCP listener, queue, and worker pool for Raft messages. Point `--peers` at the other nodes' peer listeners and point clients at each node's `--listen` address.

    target/release/kvraft node --id 1 --listen 127.0.0.1:7101 \
      --peer-listen 127.0.0.1:7201 --data-dir data/node-1 \
      --peers 2=127.0.0.1:7202,3=127.0.0.1:7203

With split listeners, `KVRAFT_CONNECTION_WORKERS` sizes the client pool. The peer pool defaults to two workers per configured peer plus two, with a minimum of four and a maximum of 512. Set `KVRAFT_PEER_CONNECTION_WORKERS` to override that pool. The `peer_connection_workers`, `peer_active_connections`, and `peer_connection_rejections` fields in `ping` report the separate peer pool. Each pool has its own queue of 128 sockets.

Connection errors identify the `client`, `peer`, or `shared` listener in the node log.

On Unix, a process supervisor can pass a bound TCP socket as `--listen-fd <fd>` or `--peer-listen-fd <fd>`. The node opens its own reference to the socket and starts listening. Specify one client source and at most one peer source. The peer registry must use the bound peer addresses. The partition harness's `--inherited-listeners` option exercises this startup path.

For the local demo, `KVRAFT_SPLIT_PEER_LISTENERS=1 ./scripts/run-local-cluster.sh start` sets up client ports 7101–7103 and peer ports 7201–7203. Add `--split-peer-listeners` to the partition harness to route its link faults through dedicated peer ports.

To switch an existing cluster, stop the nodes, update each peer map to match the new peer ports, and restart using the same data directories and node IDs. The original `--listen` addresses continue to serve clients.

## Reading from followers

Start the replicas that should serve reads with `KVRAFT_FOLLOWER_READS=1`. The usual `get` and `scan` commands can then target these replicas. Each follower asks its current leader for a quorum-confirmed read index and waits until it has applied that index locally. Send mutations to the leader. All participants need a binary that supports the `ReadIndex` peer request before enabling the option.

Each read has two seconds for queueing, a peer request, and the local application wait. The follower returns an error if replication remains behind, the leader cannot confirm a quorum, or the follower learns of a leader change while waiting. One worker batches up to 64 pending reads for each fresh quorum confirmation and reuses its connection to the leader's peer endpoint. The queue holds up to 128 reads. Ping reports the number of requests forwarded and ReadIndex RPCs attempted. Dedicated peer listeners give the read-index exchange a worker pool independent of client connections.

    python3 scripts/partition-check.py --split-peer-listeners --inherited-listeners --check-follower-read

Use `--verify-follower-reads --scan` on partition rounds to verify a read on the surviving follower during isolation and a follower scan after healing.

## Changing Raft voters

Register all nodes participating in the change in each node's startup peer map. Use the same `--voters` bootstrap list on fresh data directories. For example, with five registered nodes, `--voters 1,2,3` starts nodes 4 and 5 as learners. Existing clusters create `raft.bootstrap` the first time they start with the updated binary. On that first start, use their existing voter IDs and peer configuration. Subsequent restarts use the stored bootstrap information even if `--voters` is omitted. The Raft log and snapshots carry subsequent voter changes. Upgrade all participating nodes before reconfiguring. Enabling pre-vote on all nodes helps a replica rejoin after it spent time offline with an older voter configuration.

Use `ping` on the current leader to find `configuration_index` and the current `voters` list. To move from bootstrap configuration 0 to voters 1, 4, and 5 when the leader listens on port 7101, run the following command.

    target/release/kvraft reconfigure 127.0.0.1:7101 0 1,4,5

The leader first verifies that each newly added voter has caught up to its commit index. If it reports a lagging learner, wait for replication and retry. The expected index prevents an outdated request from replacing a newer configuration. Repeating the current target reports its phase and commit state.

The client reply reports the proposed index and whether it has committed so far. Follow the current leader with `ping` until `voters` lists the target set, `outgoing_voters=-`, and `configuration_committed=true`. The leader completes the transition automatically, including after failover. A removed leader steps down after the new set commits. Removed nodes can be stopped once the final configuration has committed. Nodes that stay running continue to receive replication as learners.

## Transferring leadership before maintenance

Send the request to the current leader and choose another voter from the committed configuration. This example transfers leadership from the node on port 7101 to voter 2.

    target/release/kvraft transfer-leadership 127.0.0.1:7101 2

The leader pauses client reads, writes and reconfiguration while the target catches up. Ping reports `transfer_target` while the request is active. The command succeeds after the old leader observes the target in a higher term. A transfer that times out releases the pause. Use `ping` to check the current leader before stopping a node or retrying a transfer. The transfer requires a stable voter configuration and binaries that support TimeoutNow.

## Benchmark interpretation

Run the local storage benchmark with:

    target/release/kvraft bench data/bench 100000 8 50

It overwrites keys under the `key-` prefix in the selected data directory, so use a dedicated benchmark directory.

The command prepares up to 10,000 keys, then runs a concurrent mixed workload. Its optional arguments are operation count, worker count, read percentage, and key distribution (`uniform` or `zipfian`). Zipfian mode uses theta 0.99. Setup time is reported separately; the measured run reports throughput and p50, p99, p99.9 and maximum latency by operation type, plus measured WAL sync count and average records per sync. Writes include a durable WAL sync. It measures one local process and does not include Raft replication, client networking, background system load controls, or hardware counters. Preserve the output with machine, OS, filesystem, compiler, and command details before comparing runs.

For an end-to-end Raft run, target the current leader:

    target/release/kvraft bench-cluster 127.0.0.1:7101 10000 8 50

It overwrites keys under the `cluster-key-` prefix, so run it against a dedicated demo cluster.

Each worker reuses a TCP connection to the leader. Latencies include replication and quorum reads. Both benchmark modes compare each read with the seeded value. All writes for a key use the same value, so these checks detect missing or incorrect data but cannot distinguish stale versions of that value. The CSV reports nearest-rank percentiles in microseconds and uses `n/a` for empty operation classes. A redirect, invalid reply, or value mismatch fails the cluster run.

For repeated samples with per-run results and mean/range summaries, use:

    scripts/bench-cluster-repeat.sh 127.0.0.1:7101 1000 8 50 zipfian 5

The address must be the current leader. The script saves full output under the system temporary directory; set `KVRAFT_BENCH_OUTPUT` to select another new path. It refuses to overwrite an existing log. Each run overwrites the same `cluster-key-` namespace, so use a dedicated cluster.

## Live partition and restart check

    cargo build --release
    python3 scripts/partition-check.py --rounds 5

Python 3.10 or later runs three temporary nodes and six directed peer relays on dynamically allocated loopback ports. Each round commits a value, isolates the leader in both directions, and waits for the majority to elect a replacement and overwrite that value. Clients connect directly to each node. The isolated leader must explicitly refuse both a read and a conflicting write for lack of quorum.

After healing, the harness waits for applied indices to converge, stops a follower to require the recovered node in a read quorum, and brings the follower back. A final full restart checks the latest values for up to 64 keys. The harness removes temporary state after shutdown. Add `--scan` to exercise scan refusal in the minority and check the returned row after healing. Use `--snapshot-every 64` to test snapshot and journal recovery more frequently. Use `--seconds 600` for at least ten minutes of rounds. When both options are set, both minima must be met. Election timing includes status polling and CLI overhead.


Run `python3 scripts/partition-check.py --stalled-peer` to keep one follower's TCP connection silent while the other follower stays available. The check measures a write and a verified read and requires each to complete within 250 ms by default, including CLI startup. Use `--binary` to compare release binaries or `--max-ms` to change the latency limit for a slower machine.

Use `--check-small-snapshot-retry` to hold the first snapshot acknowledgement on a connection and verify that the follower catches up over a new connection.

Use `--check-transfer-reply-loss` to hold a TimeoutNow acknowledgement and verify that the caller observes the requested handoff through normal Raft traffic.

Add `--sequenced` to retry each acknowledged mutation after a leader change and retry the latest mutations again after full restart. The separate reply-loss scenario drops a successful reply at a proxy, isolates the original leader and checks that it refuses the retry. It then stops that node and verifies that the replacement returns the original index while preserving a newer value.

    python3 scripts/partition-check.py --check-reply-loss

Set `KVRAFT_PRE_VOTE=1` on all nodes for the pre-vote and leader stepdown checks. `ping` reports the setting. The rejoin check requires a healthy leader to stay in its original term and verifies that a subsequent process failure still elects a replacement. The asymmetric check leaves only the future leader able to dial the old one.

    KVRAFT_PRE_VOTE=1 python3 scripts/partition-check.py --check-follower-rejoin
    KVRAFT_PRE_VOTE=1 python3 scripts/partition-check.py --check-asymmetric-failover

On Linux, run the harness inside a private network namespace to test TCP retransmission and partitions together. The example adds 0.15% random loss and about 0.5 ms delay to the namespace's loopback interface. It prints packet counters before the namespace is discarded. [Linux netem manual](https://www.man7.org/linux/man-pages/man8/tc-netem.8.html).

    sudo unshare --net bash -ec '
      ip link set lo up
      tc qdisc add dev lo root netem delay 500us 100us loss random 0.15%
      runuser -u "$1" -- env KVRAFT_PRE_VOTE=1 KVRAFT_ELECTION_TIMEOUT_BASE_MS=500 \
        python3 scripts/partition-check.py --rounds 50 --scan --sequenced --snapshot-every 64
      tc -s qdisc show dev lo
    ' netem "$(id -un)"

## Sustained mixed workload through failover

    KVRAFT_WAL_BACKEND=blocking python3 scripts/partition-check.py \
      --mixed-failover --seconds 360 --rounds 8 --workers 8 --rate 240 \
      --value-bytes 65536 --snapshot-every 512 \
      --binary target/release/kvraft --output-dir target/mixed-failover

Each client owns a separate 24-key range. The workload targets a 50/40/10 split across GET, PUT, and DELETE. PUTs generate distinct values. Each client sends one mutation at a time and retries a lost or redirected mutation with the same client ID, sequence, and payload. Every successful GET is checked against that client’s acknowledged state. The fault driver kills the current leader during an in-flight mutation, waits for the surviving majority to resume writes, and restarts the killed node on its persisted data. The run verifies every key and scans each range on all replicas after healing and after restarting all processes. It checks that replaying the last mutation for each client still returns its original index.

Use a new path for `--output-dir` to keep process logs, node data, and the JSON report. The report includes complete-operation latency with retries, per-fault election and recovery evidence, and post-restart checks. The `first_write_ms` field measures from the kill request to the first client write acknowledged by the replacement after routing resumes. The test uses the production wire protocol over loopback and measures one controlled failure mode with an available majority.

### Run on separate hosts

Use three dedicated test replicas with fresh data directories and a workload client that stays up during the faults. Configure each replica with a private Raft listener, the same three voter IDs, reachable peer endpoints, `KVRAFT_PRE_VOTE=1`, and `KVRAFT_FOLLOWER_READS=1`. Restrict access to the client and peer ports to the test network. Give the coordinator three client endpoints in node ID order.

    python3 scripts/mixed-cluster.py \
      --node replica1.test:7100 --node replica2.test:7100 --node replica3.test:7100 \
      --controller /path/to/test-node-controller --wal-backend io_uring \
      --seconds 180 --rounds 5 --workers 8 --rate 180 --value-bytes 65536 \
      --output-dir target/mixed-separate-hosts

The controller is a local executable that receives an action and a node ID. Map each ID to the intended test replica. `start ID` launches the replica using its original data directory. `kill ID` abruptly stops the requested replica and returns after the fault takes effect. `stop ID` stops a replica for a cluster restart or final cleanup and succeeds if it is already down. Keep the controller scoped to the test processes and storage. The harness may call `stop` after an unsuccessful `start`. Controller output is inherited, so capture stdout and stderr along with the settings and JSON report.

For a physical power-loss run, use a dedicated test machine with independently controlled power and approved test storage. Keep the other replicas and the verifier powered. Record the power-control events and the machine's boot identifier before and after each cut. Reopen the original data and verify the workload through recovery. Record which devices and caches share the machine's power supply so the results identify the tested failure domain.

## YCSB Workloads A, B, C and E

Use a dedicated cluster and pass the current leader port. The runner needs Python 3.10+, JDK 11+, and access to Maven Central and GitHub on its first run. It pins YCSB 0.17.0 and checks the SHA-256 of the downloaded jars, source archive, and workload files before caching them under `target/ycsb-0.17.0`. It compiles a patched `CoreWorkload` that generates the same deterministic value bytes with an incremental hash and converts verification timings to microseconds before narrowing the counter. The patched `ClientThread` keeps the initial throttle delay in a 64-bit integer so low target rates work with several workers.

    python3 scripts/ycsb-kvraft.py load a --port 7101 --records 1024 --threads 8
    python3 scripts/ycsb-kvraft.py run a --port 7101 --records 1024 --operations 4000 --threads 8
    python3 scripts/ycsb-kvraft.py run b --port 7101 --records 1024 --operations 4000 --threads 8
    python3 scripts/ycsb-kvraft.py run c --port 7101 --records 1024 --operations 4000 --threads 8
    python3 scripts/ycsb-kvraft.py run e --port 7101 --records 1024 --operations 4000 --threads 8

Use the same table, record count and field length for load and run. The binding uses one 1,000-byte field by default and sends each update as one Raft write. Before sending a request, it reconnects sockets unused for 2.5 seconds to account for the server’s 3-second idle timeout. Upstream Workloads A, B and C each use Zipfian keys and specify 50%, 95%, and 100% reads respectively. The runner checks operation counts, server status codes and YCSB data integrity verifications. Workload E uses 95% scans and 5% inserts. The binding checks scan row count, key order and table bounds. YCSB performs value verification on point reads. Use `--target` to set a YCSB throughput target and `--table` for separate datasets.

### Capturing CPU frequency alongside YCSB

On Apple Silicon, run [macmon](https://github.com/vladkens/macmon/tree/v0.12.2) in a separate terminal while collecting status from YCSB. Keep the sampler running through the final YCSB status line.

    macmon pipe --interval 1000 > macmon.jsonl
    python3 scripts/ycsb-kvraft.py run c --port 7101 --records 512 --operations 2400000 --threads 12 --field-length 65536 --report-every 5 > ycsb.log 2>&1
    python3 scripts/ycsb-frequency-windows.py ycsb.log macmon.jsonl --timezone Asia/Kolkata > frequency-windows.csv

Load the 512 records with the same field length first. Use the benchmark host’s time zone when analyzing elsewhere. The alignment script verifies the read and value-verification totals, weights one-second samples by their overlap with each five-second YCSB window, and excludes partial or under-sampled windows. An optional host CSV adds the macOS thermal state and other process CPU time by timestamp.

## Comparing 64 KiB reads across builds

Use two release executables and an empty output path on a host with Python and a JDK. The runner starts four fresh loopback clusters in baseline, candidate, candidate, baseline order. Each cluster loads 512 values of 64 KiB, waits for the initial compactions, and verifies every point read. It checks the measured replica role and forwarding counts, the WAL backend, and stable Raft and maintenance counters. The workload can target a leader or a follower, with unrestricted throughput or a specified YCSB target.

    python3 scripts/bench-ycsb-read.py target/read-comparison \
      --baseline /path/to/baseline/kvraft --candidate target/release/kvraft \
      --role follower --backend blocking

Set `--target 3000 --operations 60000 --warmup 6000` to run the same comparison at a fixed target rate. The report records a binary digest per build, workload settings, per-replica status, verified read totals, and read and verification latency.

The storage-only probe compares reopening and point reads on a single 32 MiB SSTable. Build both source revisions with the same probe and use a new directory for `seed`. The subsequent runs reopen that same immutable dataset and verify values.

    cargo build --release --locked --example sstable-read-probe
    target/release/examples/sstable-read-probe target/sstable-probe-fixture seed
    target/release/examples/sstable-read-probe target/sstable-probe-fixture open 120
    target/release/examples/sstable-read-probe target/sstable-probe-fixture 12 240000

## Comparing WAL and MemTable choices

On Linux, use a second checkout of the same commit to build the locked MemTable control. The benchmark patch replaces the concurrent SkipMap with an `RwLock<BTreeMap>` while keeping the MemTable byte budget, WAL, Raft, and dataset configuration the same.

    git worktree add --detach ../kvraft-locked HEAD
    git -C ../kvraft-locked apply benchmarks/locked-memtable.patch
    cargo build --release --locked --features uring
    cargo build --release --locked --features uring --manifest-path ../kvraft-locked/Cargo.toml
    python3 scripts/bench-ycsb-wal.py target/wal-memtable-comparison \
      --locked-memtable ../kvraft-locked/target/release/kvraft

With the control supplied, the runner tests both binaries with both WAL backends. It starts a fresh cluster for each sample and repeats the first sequence in reverse order. The CSV includes throughput, read and update p99, and the MemTable and WAL used in each run. The settings record both binary digests.
