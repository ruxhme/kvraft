use p3_kvraft::protocol::{ClientRequest, ClientResult, Message, read_frame, write_frame};
use p3_kvraft::raft::{ClientSequence, Mutation, NodeConfig, RaftNode, Voters};
use p3_kvraft::storage::{Store, StoreOptions};
use std::collections::BTreeMap;
use std::env;
use std::io;
use std::net::{TcpListener, TcpStream, ToSocketAddrs};
use std::path::PathBuf;
use std::sync::Arc;
use std::thread;
use std::time::{Duration, Instant};

fn main() {
    if let Err(error) = run() {
        eprintln!("error: {error}");
        std::process::exit(1);
    }
}

fn run() -> io::Result<()> {
    let mut args = env::args().skip(1);
    let Some(command) = args.next() else {
        print_usage();
        return Ok(());
    };
    match command.as_str() {
        "node" => run_node(args.collect()),
        "put" => client_command(args.collect(), "put"),
        "get" => client_command(args.collect(), "get"),
        "delete" => client_command(args.collect(), "delete"),
        "put-once" => client_command(args.collect(), "put-once"),
        "delete-once" => client_command(args.collect(), "delete-once"),
        "scan" => client_command(args.collect(), "scan"),
        "ping" => client_command(args.collect(), "ping"),
        "reconfigure" => client_command(args.collect(), "reconfigure"),
        "transfer-leadership" => client_command(args.collect(), "transfer-leadership"),
        "local" => local_command(args.collect()),
        "bench" => benchmark(args.collect()),
        "bench-cluster" => cluster_benchmark(args.collect()),
        "help" | "--help" | "-h" => {
            print_usage();
            Ok(())
        }
        _ => {
            print_usage();
            Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("unknown command: {command}"),
            ))
        }
    }
}

fn run_node(args: Vec<String>) -> io::Result<()> {
    let options = parse_flags(&args)?;
    let id = required(&options, "id")?
        .parse::<u64>()
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "--id must be an integer"))?;
    let listen = options.get("listen");
    let listen_fd = options.get("listen-fd");
    let peer_listen = options.get("peer-listen");
    let peer_listen_fd = options.get("peer-listen-fd");
    if listen.is_some() == listen_fd.is_some() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "specify exactly one of --listen and --listen-fd",
        ));
    }
    if peer_listen.is_some() && peer_listen_fd.is_some() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "specify at most one of --peer-listen and --peer-listen-fd",
        ));
    }
    let data_dir = PathBuf::from(required(&options, "data-dir")?);
    let peers = parse_peers(options.get("peers").map(String::as_str).unwrap_or(""))?;
    let memtable_bytes = options
        .get("memtable-bytes")
        .map(|value| value.parse::<usize>())
        .transpose()
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "--memtable-bytes must be an integer",
            )
        })?
        .unwrap_or(4 * 1024 * 1024);
    let compact_after_tables = options
        .get("compact-after-tables")
        .map(|value| value.parse::<usize>())
        .transpose()
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "--compact-after-tables must be an integer",
            )
        })?
        .unwrap_or(4);
    let config = NodeConfig {
        id,
        listen: listen.cloned().unwrap_or_default(),
        peers,
        data_dir,
        store_options: StoreOptions {
            memtable_bytes,
            compact_after_tables,
        },
    };
    let voters = options
        .get("voters")
        .map(|voters| parse_voters(voters))
        .transpose()?;
    let node = if listen_fd.is_some() || peer_listen_fd.is_some() {
        let open = |address: Option<&String>, fd: Option<&String>| {
            if let Some(fd) = fd {
                inherited_tcp_listener(fd).map(Some)
            } else {
                address.map(TcpListener::bind).transpose()
            }
        };
        let listener = open(listen, listen_fd)?.expect("client listener specified");
        let peer_listener = open(peer_listen, peer_listen_fd)?;
        RaftNode::start_on_listeners(config, voters, listener, peer_listener)
    } else {
        match (peer_listen, voters) {
            (Some(address), voters) => {
                RaftNode::start_with_peer_listener(config, voters, address.clone())
            }
            (None, Some(voters)) => RaftNode::start_with_voters(config, voters),
            (None, None) => RaftNode::start(config),
        }
    }?;
    println!("started {} on {}", node.status(), node.address());
    loop {
        std::thread::park();
    }
}

#[cfg(unix)]
fn inherited_tcp_listener(argument: &str) -> io::Result<TcpListener> {
    use std::os::fd::{AsRawFd, FromRawFd, OwnedFd, RawFd};

    let fd = argument.parse::<RawFd>().ok().filter(|&fd| fd >= 3);
    let fd = fd.ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "listener descriptor must be at least 3",
        )
    })?;
    // Duplicate the inherited handle before taking ownership. The descriptor
    // number supplied by the supervisor is borrowed.
    let duplicate = unsafe { libc::fcntl(fd, libc::F_DUPFD_CLOEXEC, 3) };
    if duplicate < 0 {
        return Err(io::Error::last_os_error());
    }
    // The successful fcntl created a new descriptor owned by this call.
    let owned = unsafe { OwnedFd::from_raw_fd(duplicate) };
    let listener = TcpListener::from(owned);
    if listener.local_addr()?.port() == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "listener descriptor must be bound to a TCP port",
        ));
    }
    // The owned descriptor is live. listen also accepts an existing TCP listener.
    if unsafe { libc::listen(listener.as_raw_fd(), libc::SOMAXCONN) } < 0 {
        return Err(io::Error::last_os_error());
    }
    listener.set_nonblocking(false)?;
    Ok(listener)
}

#[cfg(not(unix))]
fn inherited_tcp_listener(_: &str) -> io::Result<TcpListener> {
    Err(io::Error::new(
        io::ErrorKind::Unsupported,
        "inherited TCP listeners require Unix",
    ))
}

fn client_command(args: Vec<String>, operation: &str) -> io::Result<()> {
    let expected = match operation {
        "put" | "reconfigure" => 3,
        "put-once" => 5,
        "delete-once" => 4,
        "scan" if args.len() == 4 => 4,
        "scan" => 3,
        "get" | "delete" | "transfer-leadership" => 2,
        _ => 1,
    };
    if args.len() != expected {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            format!("wrong number of arguments for {operation}"),
        ));
    }
    let address = &args[0];
    let request = match operation {
        "reconfigure" => ClientRequest::Reconfigure {
            expected_index: args[1].parse().map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "expected configuration index must be an integer",
                )
            })?,
            voters: Voters::new(parse_voters(&args[2])?)?,
        },
        "transfer-leadership" => {
            ClientRequest::TransferLeadership(args[1].parse().map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "target voter ID must be an integer",
                )
            })?)
        }
        "put" => ClientRequest::Put(args[1].as_bytes().to_vec(), args[2].as_bytes().to_vec()),
        "get" => ClientRequest::Get(args[1].as_bytes().to_vec()),
        "delete" => ClientRequest::Delete(args[1].as_bytes().to_vec()),
        "put-once" | "delete-once" => {
            let client_id = u128::from_str_radix(&args[1], 16)
                .ok()
                .filter(|id| *id != 0)
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "client ID must be a nonzero 128-bit hexadecimal integer",
                    )
                })?;
            let sequence = args[2]
                .parse::<u64>()
                .ok()
                .filter(|sequence| *sequence != 0)
                .ok_or_else(|| {
                    io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "sequence must be a positive decimal integer",
                    )
                })?;
            let key = args[3].as_bytes().to_vec();
            let mutation = if operation == "put-once" {
                Mutation::Put(key, args[4].as_bytes().to_vec())
            } else {
                Mutation::Delete(key)
            };
            ClientRequest::Sequenced(
                ClientSequence {
                    client_id,
                    sequence,
                },
                mutation,
            )
        }
        "scan" => ClientRequest::Scan {
            start: args[1].as_bytes().to_vec(),
            limit: args[2].parse().map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "scan limit must be a nonnegative integer",
                )
            })?,
            end: args.get(3).map(|end| end.as_bytes().to_vec()),
        },
        _ => ClientRequest::Ping,
    };
    let response = send_client(address, request)?;
    match response {
        ClientResult::Ok(message) => println!("{message}"),
        ClientResult::Value(Some(value)) => {
            println!("{}", String::from_utf8_lossy(&value));
        }
        ClientResult::Value(None) => println!("(not found)"),
        ClientResult::Rows(rows) => {
            for (key, value) in rows {
                println!(
                    "{}\t{}",
                    String::from_utf8_lossy(&key),
                    String::from_utf8_lossy(&value)
                );
            }
        }
        ClientResult::Error(message) => {
            return Err(io::Error::other(message));
        }
    }
    Ok(())
}

fn send_client(address: &str, request: ClientRequest) -> io::Result<ClientResult> {
    let mut stream = connect_client(address)?;
    send_client_on_stream(&mut stream, request)
}

fn connect_client(address: &str) -> io::Result<TcpStream> {
    let socket = address.to_socket_addrs()?.next().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "address resolved to no sockets",
        )
    })?;
    let stream = TcpStream::connect_timeout(&socket, Duration::from_secs(2))?;
    stream.set_nodelay(true)?;
    stream.set_read_timeout(Some(Duration::from_secs(3)))?;
    stream.set_write_timeout(Some(Duration::from_secs(3)))?;
    Ok(stream)
}

fn send_client_on_stream(
    stream: &mut TcpStream,
    request: ClientRequest,
) -> io::Result<ClientResult> {
    write_frame(stream, &Message::Client(request))?;
    match read_frame(stream)? {
        Message::ClientResult(result) => Ok(result),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "server returned an unexpected response",
        )),
    }
}

fn local_command(args: Vec<String>) -> io::Result<()> {
    if args.len() < 2 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "usage: kvraft local <data-dir> <put|get|delete|scan|compact|stats> ...",
        ));
    }
    let valid_command = match args[1].as_str() {
        "put" => args.len() == 4,
        "get" | "delete" => args.len() == 3,
        "scan" => args.len() == 4,
        "compact" | "stats" => args.len() == 2,
        _ => false,
    };
    if !valid_command {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "invalid local command or arguments",
        ));
    }
    let store = Store::open(&args[0], StoreOptions::default())?;
    match args[1].as_str() {
        "put" if args.len() == 4 => {
            let sequence = store.put(args[2].as_bytes(), args[3].as_bytes())?;
            println!("stored at sequence {sequence}");
        }
        "get" if args.len() == 3 => match store.get(args[2].as_bytes())? {
            Some(value) => println!("{}", String::from_utf8_lossy(&value)),
            None => println!("(not found)"),
        },
        "delete" if args.len() == 3 => {
            let sequence = store.delete(args[2].as_bytes())?;
            println!("deleted at sequence {sequence}");
        }
        "scan" if args.len() == 4 => {
            let limit = args[3].parse::<usize>().map_err(|_| {
                io::Error::new(io::ErrorKind::InvalidInput, "scan limit must be an integer")
            })?;
            let prefix = args[2].as_bytes();
            for (key, value) in store.scan(prefix, prefix_end(prefix).as_deref(), limit)? {
                println!(
                    "{}\t{}",
                    String::from_utf8_lossy(&key),
                    String::from_utf8_lossy(&value)
                );
            }
        }
        "compact" if args.len() == 2 => {
            store.compact()?;
            println!("compaction complete");
        }
        "stats" if args.len() == 2 => {
            let stats = store.stats()?;
            println!(
                "sequence={} memtable_bytes={} immutable_memtables={} sstables={} wal_bytes={} wal_write_syncs={} wal_records_synced={} flush_pending={} flush_failed={} wal_failed={} compaction_failed={} wal_backend={} flush_count={} flush_micros={} compaction_count={} compaction_micros={} compaction_input_bytes={} compaction_output_bytes={}",
                stats.sequence,
                stats.memtable_bytes,
                stats.immutable_memtables,
                stats.sstable_count,
                stats.wal_bytes,
                stats.wal_write_syncs,
                stats.wal_records_synced,
                stats.flush_pending,
                stats.flush_failed,
                stats.wal_failed,
                stats.compaction_failed,
                stats.wal_backend,
                stats.maintenance.flush_count,
                stats.maintenance.flush_micros,
                stats.maintenance.compaction_count,
                stats.maintenance.compaction_micros,
                stats.maintenance.compaction_input_bytes,
                stats.maintenance.compaction_output_bytes
            );
        }
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid local command or arguments",
            ));
        }
    }
    Ok(())
}

fn prefix_end(prefix: &[u8]) -> Option<Vec<u8>> {
    if prefix.is_empty() {
        return None;
    }
    let mut end = prefix.to_vec();
    for index in (0..end.len()).rev() {
        if end[index] != u8::MAX {
            end[index] += 1;
            end.truncate(index + 1);
            return Some(end);
        }
    }
    None
}

fn benchmark(args: Vec<String>) -> io::Result<()> {
    if args.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "usage: kvraft bench <data-dir> [operations] [threads] [read-percent] [uniform|zipfian]",
        ));
    }
    let (operations, requested_threads, read_percent, distribution) =
        parse_benchmark_options(&args)?;
    let store = Store::open(&args[0], StoreOptions::default())?;
    let key_count = operations.min(10_000);
    let distribution_cdf = zipf_cdf(key_count);
    let keys: Vec<Vec<u8>> = (0..key_count)
        .map(|index| format!("key-{index:08}").into_bytes())
        .collect();
    let values: Vec<Vec<u8>> = (0..key_count)
        .map(|index| format!("value-{index:08}").into_bytes())
        .collect();
    let setup_start = Instant::now();
    for (key, value) in keys.iter().zip(&values) {
        store.put(key, value)?;
    }
    store.flush()?;
    let setup_elapsed = setup_start.elapsed();
    let setup_stats = store.stats()?;

    let workers = requested_threads.min(operations);
    let store = Arc::new(store);
    let run_start = Instant::now();
    let worker_results = thread::scope(|scope| {
        let mut handles = Vec::with_capacity(workers);
        for worker in 0..workers {
            let worker_operations =
                operations / workers + usize::from(worker < operations % workers);
            let store = Arc::clone(&store);
            let keys = &keys;
            let values = &values;
            let distribution_cdf = &distribution_cdf;
            handles.push(scope.spawn(move || -> io::Result<(Vec<u64>, Vec<u64>)> {
                let mut read_latencies = Vec::new();
                let mut write_latencies = Vec::new();
                let mut random = XorShift64::new((worker as u64 + 1).wrapping_mul(0x9e37_79b9));
                for _ in 0..worker_operations {
                    let key_index =
                        sample_key(&mut random, keys.len(), distribution, distribution_cdf);
                    let start = Instant::now();
                    if random.next() % 100 < read_percent as u64 {
                        verify_read(store.get(&keys[key_index])?.as_deref(), &values[key_index])?;
                        read_latencies.push(start.elapsed().as_nanos() as u64);
                    } else {
                        store.put(&keys[key_index], &values[key_index])?;
                        write_latencies.push(start.elapsed().as_nanos() as u64);
                    }
                }
                Ok((read_latencies, write_latencies))
            }));
        }
        handles
            .into_iter()
            .map(|handle| {
                handle
                    .join()
                    .map_err(|_| io::Error::other("benchmark worker panicked"))?
            })
            .collect::<io::Result<Vec<_>>>()
    })?;
    let run_elapsed = run_start.elapsed();
    let end_stats = store.stats()?;
    let run_wal_write_syncs = end_stats
        .wal_write_syncs
        .saturating_sub(setup_stats.wal_write_syncs);
    store.flush()?;

    let (mut read_latencies, mut write_latencies): (Vec<_>, Vec<_>) = worker_results
        .into_iter()
        .fold((Vec::new(), Vec::new()), |mut all, (reads, writes)| {
            all.0.extend(reads);
            all.1.extend(writes);
            all
        });
    let mut all_latencies = Vec::with_capacity(read_latencies.len() + write_latencies.len());
    all_latencies.extend_from_slice(&read_latencies);
    all_latencies.extend_from_slice(&write_latencies);
    write_latencies.sort_unstable();
    read_latencies.sort_unstable();
    all_latencies.sort_unstable();
    println!("# workload=local_mixed");
    println!("# setup_keys={key_count}");
    println!("# key_prefix=key- (existing keys in this range are overwritten)");
    println!(
        "# setup_elapsed_ms={:.3}",
        setup_elapsed.as_secs_f64() * 1000.0
    );
    println!("# threads={workers}");
    println!("# read_percent={read_percent}");
    println!("# distribution={}", distribution.name());
    println!("# wal_backend={}", setup_stats.wal_backend);
    println!("# measured_wal_write_syncs={run_wal_write_syncs}");
    println!(
        "# measured_flush_count={}",
        end_stats.maintenance.flush_count - setup_stats.maintenance.flush_count
    );
    println!(
        "# measured_flush_micros={}",
        end_stats.maintenance.flush_micros - setup_stats.maintenance.flush_micros
    );
    println!(
        "# measured_compaction_count={}",
        end_stats.maintenance.compaction_count - setup_stats.maintenance.compaction_count
    );
    println!(
        "# measured_compaction_micros={}",
        end_stats.maintenance.compaction_micros - setup_stats.maintenance.compaction_micros
    );
    if run_wal_write_syncs > 0 {
        println!(
            "# measured_write_records_per_wal_sync={:.2}",
            write_latencies.len() as f64 / run_wal_write_syncs as f64
        );
    }
    println!("operation,count,ops_per_second,p50_us,p99_us,p999_us,max_us");
    print_benchmark_row("read", &read_latencies, run_elapsed);
    print_benchmark_row("write", &write_latencies, run_elapsed);
    print_benchmark_row("all", &all_latencies, run_elapsed);
    println!(
        "# note=local {distribution_name} workload; writes include durable WAL sync",
        distribution_name = distribution.name()
    );
    Ok(())
}

fn cluster_benchmark(args: Vec<String>) -> io::Result<()> {
    if args.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "usage: kvraft bench-cluster <leader-address> [operations] [threads] [read-percent] [uniform|zipfian]",
        ));
    }
    let (operations, requested_threads, read_percent, distribution) =
        parse_benchmark_options(&args)?;
    let address = &args[0];
    let key_count = operations.min(1_000);
    let distribution_cdf = zipf_cdf(key_count);
    let keys: Vec<Vec<u8>> = (0..key_count)
        .map(|index| format!("cluster-key-{index:06}").into_bytes())
        .collect();
    let values: Vec<Vec<u8>> = (0..key_count)
        .map(|index| format!("cluster-value-{index:06}").into_bytes())
        .collect();

    let setup_start = Instant::now();
    let mut setup_stream = connect_client(address)?;
    for (key, value) in keys.iter().zip(&values) {
        verify_response(
            send_client_on_stream(
                &mut setup_stream,
                ClientRequest::Put(key.clone(), value.clone()),
            )?,
            None,
        )?;
    }
    let setup_elapsed = setup_start.elapsed();
    drop(setup_stream);

    let workers = requested_threads.min(operations);
    let streams = (0..workers)
        .map(|_| connect_client(address))
        .collect::<io::Result<Vec<_>>>()?;
    let run_start = Instant::now();
    let worker_results = thread::scope(|scope| {
        let mut handles = Vec::with_capacity(workers);
        for (worker, mut stream) in streams.into_iter().enumerate() {
            let worker_operations =
                operations / workers + usize::from(worker < operations % workers);
            let keys = &keys;
            let values = &values;
            let distribution_cdf = &distribution_cdf;
            handles.push(scope.spawn(move || -> io::Result<(Vec<u64>, Vec<u64>)> {
                let mut read_latencies = Vec::new();
                let mut write_latencies = Vec::new();
                let mut random = XorShift64::new((worker as u64 + 1).wrapping_mul(0xd1b5_4a32));
                for _ in 0..worker_operations {
                    let key_index =
                        sample_key(&mut random, keys.len(), distribution, distribution_cdf);
                    let start = Instant::now();
                    let request = if random.next() % 100 < read_percent as u64 {
                        ClientRequest::Get(keys[key_index].clone())
                    } else {
                        ClientRequest::Put(keys[key_index].clone(), values[key_index].clone())
                    };
                    let is_read = matches!(request, ClientRequest::Get(_));
                    let result = send_client_on_stream(&mut stream, request)?;
                    verify_response(result, is_read.then_some(values[key_index].as_slice()))?;
                    let elapsed = start.elapsed().as_nanos() as u64;
                    if is_read {
                        read_latencies.push(elapsed);
                    } else {
                        write_latencies.push(elapsed);
                    }
                }
                Ok((read_latencies, write_latencies))
            }));
        }
        handles
            .into_iter()
            .map(|handle| {
                handle
                    .join()
                    .map_err(|_| io::Error::other("cluster benchmark worker panicked"))?
            })
            .collect::<io::Result<Vec<_>>>()
    })?;
    let run_elapsed = run_start.elapsed();
    let (mut read_latencies, mut write_latencies): (Vec<_>, Vec<_>) = worker_results
        .into_iter()
        .fold((Vec::new(), Vec::new()), |mut all, (reads, writes)| {
            all.0.extend(reads);
            all.1.extend(writes);
            all
        });
    let mut all_latencies = Vec::with_capacity(read_latencies.len() + write_latencies.len());
    all_latencies.extend_from_slice(&read_latencies);
    all_latencies.extend_from_slice(&write_latencies);
    read_latencies.sort_unstable();
    write_latencies.sort_unstable();
    all_latencies.sort_unstable();

    println!("# workload=raft_cluster_mixed");
    println!("# setup_keys={key_count}");
    println!("# key_prefix=cluster-key- (existing keys in this range are overwritten)");
    println!(
        "# setup_elapsed_ms={:.3}",
        setup_elapsed.as_secs_f64() * 1000.0
    );
    println!("# threads={workers}");
    println!("# read_percent={read_percent}");
    println!("# distribution={}", distribution.name());
    println!("operation,count,ops_per_second,p50_us,p99_us,p999_us,max_us");
    print_benchmark_row("read", &read_latencies, run_elapsed);
    print_benchmark_row("write", &write_latencies, run_elapsed);
    print_benchmark_row("all", &all_latencies, run_elapsed);
    println!(
        "# note=Raft leader TCP workload; persistent client and peer connections; no redirects"
    );
    Ok(())
}

#[derive(Clone, Copy)]
enum KeyDistribution {
    Uniform,
    Zipfian,
}

impl KeyDistribution {
    fn name(self) -> &'static str {
        match self {
            Self::Uniform => "uniform",
            Self::Zipfian => "zipfian(theta=0.99)",
        }
    }
}

fn parse_benchmark_options(args: &[String]) -> io::Result<(usize, usize, usize, KeyDistribution)> {
    let operations = args
        .get(1)
        .map(|value| value.parse::<usize>())
        .transpose()
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "operations must be an integer"))?
        .unwrap_or(10_000);
    if operations == 0 || operations > 10_000_000 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "operations must be from 1 to 10,000,000",
        ));
    }
    let requested_threads = args
        .get(2)
        .map(|value| value.parse::<usize>())
        .transpose()
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "threads must be an integer"))?
        .unwrap_or_else(|| {
            thread::available_parallelism()
                .map_or(1, usize::from)
                .min(256)
        });
    if requested_threads == 0 || requested_threads > 256 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "threads must be from 1 to 256",
        ));
    }
    let read_percent = args
        .get(3)
        .map(|value| value.parse::<usize>())
        .transpose()
        .map_err(|_| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "read-percent must be an integer from 0 to 100",
            )
        })?
        .unwrap_or(50);
    if read_percent > 100 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "read-percent must be from 0 to 100",
        ));
    }
    if args.len() > 5 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "too many benchmark options",
        ));
    }
    let distribution = match args.get(4).map(String::as_str).unwrap_or("uniform") {
        "uniform" => KeyDistribution::Uniform,
        "zipfian" => KeyDistribution::Zipfian,
        _ => {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "distribution must be uniform or zipfian",
            ));
        }
    };
    Ok((operations, requested_threads, read_percent, distribution))
}

fn zipf_cdf(key_count: usize) -> Vec<f64> {
    let weights: Vec<f64> = (1..=key_count)
        .map(|rank| 1.0 / (rank as f64).powf(0.99))
        .collect();
    let total = weights.iter().sum::<f64>();
    let mut cumulative = 0.0;
    let mut cdf: Vec<f64> = weights
        .into_iter()
        .map(|weight| {
            cumulative += weight;
            cumulative / total
        })
        .collect();
    if let Some(last) = cdf.last_mut() {
        *last = 1.0;
    }
    cdf
}

fn sample_key(
    random: &mut XorShift64,
    key_count: usize,
    distribution: KeyDistribution,
    zipf_cdf: &[f64],
) -> usize {
    match distribution {
        KeyDistribution::Uniform => random.next() as usize % key_count,
        KeyDistribution::Zipfian => {
            let unit = (random.next() >> 11) as f64 / (1u64 << 53) as f64;
            zipf_cdf.partition_point(|cumulative| *cumulative < unit)
        }
    }
}

fn verify_read(actual: Option<&[u8]>, expected: &[u8]) -> io::Result<()> {
    if actual != Some(expected) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "benchmark read returned missing or incorrect data",
        ));
    }
    Ok(())
}

fn verify_response(result: ClientResult, expected_read: Option<&[u8]>) -> io::Result<()> {
    match (result, expected_read) {
        (ClientResult::Error(message), _) => Err(io::Error::other(message)),
        (ClientResult::Value(value), Some(expected)) => verify_read(value.as_deref(), expected),
        (ClientResult::Ok(_), None) => Ok(()),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "wrong benchmark response type",
        )),
    }
}

fn print_benchmark_row(operation: &str, latencies: &[u64], elapsed: Duration) {
    let micros = |permille| {
        if latencies.is_empty() {
            "n/a".to_owned()
        } else {
            format!("{:.2}", percentile(latencies, permille) as f64 / 1000.0)
        }
    };
    let throughput = latencies.len() as f64 / elapsed.as_secs_f64();
    println!(
        "{operation},{},{throughput:.2},{},{},{},{}",
        latencies.len(),
        micros(500),
        micros(990),
        micros(999),
        micros(1000)
    );
}

struct XorShift64(u64);

impl XorShift64 {
    fn new(seed: u64) -> Self {
        Self(seed.max(1))
    }

    fn next(&mut self) -> u64 {
        self.0 ^= self.0 << 13;
        self.0 ^= self.0 >> 7;
        self.0 ^= self.0 << 17;
        self.0
    }
}

fn percentile(sorted: &[u64], permille: usize) -> u64 {
    if sorted.is_empty() {
        return 0;
    }
    let rank = (sorted.len() as u64 * permille as u64)
        .div_ceil(1000)
        .max(1) as usize;
    sorted[rank - 1]
}

fn parse_peers(value: &str) -> io::Result<BTreeMap<u64, String>> {
    let mut peers = BTreeMap::new();
    if value.is_empty() {
        return Ok(peers);
    }
    for item in value.split(',') {
        let (id, address) = item.split_once('=').ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidInput, "peer format is ID=ADDRESS")
        })?;
        let id = id.parse::<u64>().map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "peer ID must be an integer")
        })?;
        if address.is_empty() || peers.insert(id, address.to_owned()).is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "peer address is empty or ID is duplicated",
            ));
        }
    }
    Ok(peers)
}

fn parse_flags(args: &[String]) -> io::Result<BTreeMap<String, String>> {
    let mut options = BTreeMap::new();
    let mut index = 0;
    while index < args.len() {
        let flag = args[index].strip_prefix("--").ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "node options must use --name value",
            )
        })?;
        let value = args.get(index + 1).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("missing value for --{flag}"),
            )
        })?;
        if options.insert(flag.to_owned(), value.clone()).is_some() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("duplicate --{flag} option"),
            ));
        }
        index += 2;
    }
    for key in options.keys() {
        if !matches!(
            key.as_str(),
            "id" | "listen"
                | "listen-fd"
                | "peer-listen"
                | "peer-listen-fd"
                | "data-dir"
                | "peers"
                | "voters"
                | "memtable-bytes"
                | "compact-after-tables"
        ) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                format!("unknown node option --{key}"),
            ));
        }
    }
    Ok(options)
}

fn parse_voters(value: &str) -> io::Result<Vec<u64>> {
    value
        .split(',')
        .map(|id| {
            id.parse().map_err(|_| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "voters must be a comma-separated list of node IDs",
                )
            })
        })
        .collect()
}

fn required<'a>(options: &'a BTreeMap<String, String>, key: &str) -> io::Result<&'a str> {
    options
        .get(key)
        .map(String::as_str)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, format!("missing --{key}")))
}

fn print_usage() {
    println!("p3-kvraft — Raft-replicated LSM key-value store");
    println!();
    println!("Run a node:");
    println!(
        "  kvraft node --id 1 --listen 127.0.0.1:7101 --data-dir data/n1 --peers 2=127.0.0.1:7102,3=127.0.0.1:7103"
    );
    println!("  [--voters 1,2,3] sets the bootstrap voters. Other peers replicate as learners.");
    println!("  [--peer-listen 127.0.0.1:7201] reserves a listener and workers for Raft traffic.");
    println!("  On Unix, --listen-fd and --peer-listen-fd accept inherited bound TCP sockets.");
    println!();
    println!("Cluster client:");
    println!("  kvraft put 127.0.0.1:7101 symbol:ABC 101.25");
    println!("  kvraft put-once 127.0.0.1:7101 <client-hex> <sequence> <key> <value>");
    println!("  kvraft delete-once 127.0.0.1:7101 <client-hex> <sequence> <key>");
    println!("  kvraft get 127.0.0.1:7101 symbol:ABC");
    println!("  kvraft delete 127.0.0.1:7101 symbol:ABC");
    println!("  kvraft scan 127.0.0.1:7101 symbol: 100 [end-exclusive]");
    println!("  kvraft ping 127.0.0.1:7101");
    println!(
        "  kvraft reconfigure 127.0.0.1:7101 <expected-configuration-index> <comma-separated-voters>"
    );
    println!("  kvraft transfer-leadership 127.0.0.1:7101 <target-voter-id>");
    println!();
    println!("Single-node storage and benchmark:");
    println!("  kvraft local data/local put key value");
    println!("  kvraft local data/local get key");
    println!("  kvraft local data/local scan key-prefix 100");
    println!("  kvraft local data/local stats");
    println!("  kvraft bench data/bench 100000 8 50");
    println!("  kvraft bench-cluster 127.0.0.1:7101 10000 8 50");
}

#[cfg(test)]
mod benchmark_tests {
    use super::*;

    #[test]
    fn reads_require_the_seeded_value_and_writes_require_an_ack() {
        let expected = Some(b"value".as_slice());
        assert!(verify_response(ClientResult::Value(Some(b"value".to_vec())), expected).is_ok());
        assert!(verify_response(ClientResult::Value(Some(b"wrong".to_vec())), expected).is_err());
        assert!(verify_response(ClientResult::Value(None), expected).is_err());
        assert!(verify_response(ClientResult::Ok(String::new()), expected).is_err());
        assert!(verify_response(ClientResult::Value(None), None).is_err());
        assert!(verify_response(ClientResult::Error("failed".into()), None).is_err());
    }

    #[test]
    fn tail_latency_uses_nearest_rank() {
        let samples = (1..=1000).collect::<Vec<u64>>();
        assert_eq!(percentile(&samples, 500), 500);
        assert_eq!(percentile(&samples, 990), 990);
        assert_eq!(percentile(&samples, 999), 999);
        assert_eq!(percentile(&samples, 1000), 1000);
        assert_eq!(percentile(&samples[..3], 999), 3);
    }
}
