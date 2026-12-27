use p3_kvraft::protocol::{ClientRequest, ClientResult, Message, read_frame, write_frame};
use p3_kvraft::raft::{ClientSequence, Mutation, Voters};
use p3_kvraft::storage::{Store, StoreOptions};
use socket2::{Domain, Socket, Type};
use std::fs;
use std::io;
use std::net::{SocketAddr, TcpStream};
use std::path::{Path, PathBuf};
use std::process::{Child, Command, Stdio};
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::{Duration, Instant};

static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> io::Result<Self> {
        let sequence = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "p3-kvraft-cluster-test-{}-{sequence}",
            std::process::id()
        ));
        fs::create_dir_all(&path)?;
        Ok(Self(path))
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = fs::remove_dir_all(&self.0);
    }
}

struct ChildNodes(Vec<Child>);

impl Drop for ChildNodes {
    fn drop(&mut self) {
        for child in &mut self.0 {
            if child.try_wait().ok().flatten().is_none() {
                let _ = child.kill();
                let _ = child.wait();
            }
        }
    }
}

fn client(address: SocketAddr, request: ClientRequest) -> io::Result<ClientResult> {
    let mut stream = TcpStream::connect_timeout(&address, Duration::from_millis(200))?;
    stream.set_read_timeout(Some(Duration::from_secs(15)))?;
    stream.set_write_timeout(Some(Duration::from_secs(15)))?;
    client_on_stream(&mut stream, request)
}

fn client_on_stream(stream: &mut TcpStream, request: ClientRequest) -> io::Result<ClientResult> {
    write_frame(stream, &Message::Client(request))?;
    match read_frame(stream)? {
        Message::ClientResult(result) => Ok(result),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "unexpected response type",
        )),
    }
}

fn spawn_node(id: usize, addresses: &[SocketAddr], data_dir: &Path) -> io::Result<Child> {
    spawn_with_listeners(
        &mut node_command(id, addresses, data_dir),
        (addresses[id - 1], None),
        None,
    )
}

fn spawn_with_listeners(
    command: &mut Command,
    client: (SocketAddr, Option<Socket>),
    peer: Option<(SocketAddr, Option<Socket>)>,
) -> io::Result<Child> {
    #[cfg(unix)]
    let mut listeners = Vec::new();
    for (is_peer, (address, reservation)) in
        std::iter::once((false, client)).chain(peer.map(|peer| (true, peer)))
    {
        #[cfg(unix)]
        if let Some(socket) = reservation {
            use std::os::fd::AsRawFd;
            let flag = if is_peer {
                "--peer-listen-fd"
            } else {
                "--listen-fd"
            };
            command.args([flag, &socket.as_raw_fd().to_string()]);
            listeners.push(socket);
            continue;
        }
        #[cfg(not(unix))]
        drop(reservation);
        let flag = if is_peer { "--peer-listen" } else { "--listen" };
        command.args([flag, &address.to_string()]);
    }
    #[cfg(unix)]
    if !listeners.is_empty() {
        use std::os::fd::AsRawFd;
        use std::os::unix::process::CommandExt;
        let descriptors: Vec<_> = listeners.iter().map(AsRawFd::as_raw_fd).collect();
        // The parent retains every socket while spawning. Only this child
        // clears close-on-exec, so other node processes cannot inherit them.
        unsafe {
            command.pre_exec(move || {
                for &fd in &descriptors {
                    if libc::fcntl(fd, libc::F_SETFD, 0) < 0 {
                        return Err(io::Error::last_os_error());
                    }
                }
                Ok(())
            });
        }
    }
    let child = command.spawn();
    #[cfg(unix)]
    drop(listeners);
    child
}

fn node_command(id: usize, addresses: &[SocketAddr], data_dir: &Path) -> Command {
    let peers = addresses
        .iter()
        .enumerate()
        .filter(|(index, _)| *index != id - 1)
        .map(|(index, address)| format!("{}={address}", index + 1))
        .collect::<Vec<_>>()
        .join(",");
    let mut command = Command::new(env!("CARGO_BIN_EXE_kvraft"));
    command
        .arg("node")
        .arg("--id")
        .arg(id.to_string())
        .arg("--data-dir")
        .arg(data_dir.join(format!("node-{id}")))
        .arg("--peers")
        .arg(peers)
        .stdout(Stdio::null())
        .stderr(Stdio::null());
    command
}

#[test]
fn dedicated_peer_listener_preserves_quorum_when_client_workers_are_busy() -> io::Result<()> {
    let directory = TempDir::new()?;
    let (clients, mut listeners) = reserve_addresses(3)?;
    let (peers, mut peer_listeners) = reserve_addresses(3)?;
    let mut children = ChildNodes(Vec::new());
    for index in 0..3 {
        let log = fs::File::create(directory.0.join(format!("split-{}.log", index + 1)))?;
        let mut command = node_command(index + 1, &peers, &directory.0);
        command
            .stderr(log)
            .env("KVRAFT_CONNECTION_WORKERS", "2")
            .env("KVRAFT_PEER_CONNECTION_WORKERS", "5")
            .env("KVRAFT_PRE_VOTE", "1")
            .env("KVRAFT_ELECTION_TIMEOUT_BASE_MS", "400");
        children.0.push(spawn_with_listeners(
            &mut command,
            (clients[index], listeners.next()),
            Some((peers[index], peer_listeners.next())),
        )?);
    }
    for (index, &address) in clients.iter().enumerate() {
        assert!(
            wait_for_status(address, Duration::from_secs(10), |status| {
                status_index(status, "peer_connection_workers") == Some(5)
            })
            .is_some(),
            "split node {} did not start: {}",
            index + 1,
            fs::read_to_string(directory.0.join(format!("split-{}.log", index + 1)))?
        );
    }
    let leader = wait_for_leader(&clients, None).expect("split cluster elected a leader");
    let ClientResult::Ok(status) = client(clients[leader], ClientRequest::Ping)? else {
        panic!("leader status unavailable");
    };
    let term = status_index(&status, "term").unwrap();

    let mut peer_stream = TcpStream::connect(peers[leader])?;
    peer_stream.set_read_timeout(Some(Duration::from_secs(2)))?;
    write_frame(&mut peer_stream, &Message::Client(ClientRequest::Ping))?;
    assert!(
        matches!(read_frame(&mut peer_stream), Err(error) if matches!(error.kind(), io::ErrorKind::UnexpectedEof | io::ErrorKind::ConnectionReset))
    );

    let mut client_stream = TcpStream::connect(clients[leader])?;
    client_stream.set_read_timeout(Some(Duration::from_secs(2)))?;
    let other = (leader + 1) % 3;
    write_frame(
        &mut client_stream,
        &Message::AppendEntries {
            term: term + 1,
            leader_id: (other + 1) as u64,
            previous_index: 0,
            previous_term: 0,
            entries: Vec::new(),
            leader_commit: 0,
        },
    )?;
    assert!(
        matches!(read_frame(&mut client_stream), Err(error) if matches!(error.kind(), io::ErrorKind::UnexpectedEof | io::ErrorKind::ConnectionReset))
    );

    let mut busy = Vec::new();
    for &address in &clients {
        let mut sockets = Vec::new();
        for _ in 0..2 {
            let mut stream = TcpStream::connect(address)?;
            stream.set_read_timeout(Some(Duration::from_secs(2)))?;
            let ClientResult::Ok(status) = client_on_stream(&mut stream, ClientRequest::Ping)?
            else {
                panic!("client worker could not serve its established socket");
            };
            assert_eq!(status_index(&status, "term"), Some(term));
            sockets.push(stream);
        }
        busy.push(sockets);
    }
    let mut queued = TcpStream::connect(clients[leader])?;
    queued.set_read_timeout(Some(Duration::from_millis(100)))?;
    assert!(
        matches!(client_on_stream(&mut queued, ClientRequest::Ping), Err(error) if matches!(error.kind(), io::ErrorKind::WouldBlock | io::ErrorKind::TimedOut))
    );

    let key = b"reserved-raft-workers".to_vec();
    let value = b"before-failover".to_vec();
    assert!(matches!(
        client_on_stream(
            &mut busy[leader][0],
            ClientRequest::Put(key.clone(), value.clone())
        )?,
        ClientResult::Ok(_)
    ));
    children.0[leader].kill()?;
    children.0[leader].wait()?;

    let deadline = Instant::now() + Duration::from_secs(6);
    let mut replacement = None;
    while replacement.is_none() && Instant::now() < deadline {
        for (index, sockets) in busy
            .iter_mut()
            .enumerate()
            .filter(|(index, _)| *index != leader)
        {
            for stream in sockets {
                let ClientResult::Ok(status) = client_on_stream(stream, ClientRequest::Ping)?
                else {
                    panic!("surviving client connection lost its status reply");
                };
                assert_eq!(status_index(&status, "active_connections"), Some(2));
                if status.contains("role=leader") {
                    replacement = Some(index);
                }
            }
        }
        thread::sleep(Duration::from_millis(25));
    }
    let replacement =
        replacement.expect("peer workers elected a replacement through saturated client listeners");
    let stream = &mut busy[replacement][0];
    assert_eq!(
        client_on_stream(stream, ClientRequest::Get(key.clone()))?,
        ClientResult::Value(Some(value))
    );
    assert!(matches!(
        client_on_stream(stream, ClientRequest::Put(key, b"after-failover".to_vec()))?,
        ClientResult::Ok(_)
    ));
    Ok(())
}

fn status_index(status: &str, field: &str) -> Option<u64> {
    status
        .split_whitespace()
        .find_map(|part| part.strip_prefix(&format!("{field}="))?.parse::<u64>().ok())
}

#[test]
fn planned_transfer_waits_for_a_voter_and_releases_the_leader_after_timeout() -> io::Result<()> {
    let directory = TempDir::new()?;
    let (addresses, mut listeners) = reserve_addresses(4)?;
    let (peers, mut peer_listeners) = reserve_addresses(4)?;
    let spawn = |index: usize, client_listener, peer_listener| {
        let mut command = node_command(index + 1, &peers, &directory.0);
        command
            .args(["--voters", "1,2,3"])
            .env("KVRAFT_PRE_VOTE", "1")
            .env("KVRAFT_FOLLOWER_READS", "1")
            .env("KVRAFT_ELECTION_TIMEOUT_BASE_MS", "3000")
            .env("KVRAFT_SNAPSHOT_AFTER_ENTRIES", "8")
            .stderr(Stdio::inherit());
        spawn_with_listeners(
            &mut command,
            (addresses[index], client_listener),
            Some((peers[index], peer_listener)),
        )
    };
    let mut children = ChildNodes(Vec::new());
    for index in 0..4 {
        children
            .0
            .push(spawn(index, listeners.next(), peer_listeners.next())?);
    }
    let leader = wait_for_leader(&addresses[..3], None).expect("cluster elected a leader");
    let target = (leader + 1) % 3;
    let target_id = (target + 1) as u64;
    let old_leader = addresses[leader];
    let marker = b"planned-transfer".to_vec();
    let original = once(
        0x3a7,
        1,
        Mutation::Put(marker.clone(), b"original".to_vec()),
    );
    let acknowledged = client(old_leader, original.clone())?;
    assert!(matches!(acknowledged, ClientResult::Ok(_)));
    for address in &addresses {
        assert!(
            wait_for_applied(*address, 2).is_some(),
            "replica at {address} did not start"
        );
    }
    let ClientResult::Ok(status) = client(addresses[target], ClientRequest::Ping)? else {
        panic!("target status unavailable");
    };
    let follower_term = status_index(&status, "term").unwrap();
    let mut peer = TcpStream::connect(peers[target])?;
    peer.set_read_timeout(Some(Duration::from_secs(2)))?;
    write_frame(
        &mut peer,
        &Message::TimeoutNow {
            term: follower_term,
            leader_id: (leader + 1) as u64,
            configuration_index: 0,
            last_index: 99,
            last_term: follower_term,
        },
    )?;
    assert_eq!(
        read_frame(&mut peer)?,
        Message::TimeoutNowResponse {
            term: follower_term,
            accepted: false,
        }
    );
    drop(peer);
    for invalid in [4, (leader + 1) as u64] {
        assert!(matches!(
            client(old_leader, ClientRequest::TransferLeadership(invalid))?,
            ClientResult::Error(error) if error.contains("another current voter")
        ));
    }

    children.0[target].kill()?;
    children.0[target].wait()?;
    for offset in 0..12 {
        assert!(matches!(
            client(old_leader, ClientRequest::Put(vec![offset], vec![offset]))?,
            ClientResult::Ok(_)
        ));
    }
    let leader_status = wait_for_status(old_leader, Duration::from_secs(2), |status| {
        status_index(status, "snapshot_index").is_some_and(|index| index >= 8)
    })
    .expect("leader generated a snapshot while the target was offline");
    let term = status_index(&leader_status, "term").unwrap();

    thread::scope(|scope| -> io::Result<()> {
        let pending =
            scope.spawn(|| client(old_leader, ClientRequest::TransferLeadership(target_id)));
        assert!(
            wait_for_status(old_leader, Duration::from_secs(1), |status| {
                status_index(status, "transfer_target") == Some(target_id)
            })
            .is_some(),
            "leader fenced requests during transfer"
        );
        assert!(matches!(
            client(old_leader, ClientRequest::Put(marker.clone(), b"blocked".to_vec()))?,
            ClientResult::Error(error) if error.contains("leadership transfer")
        ));
        assert!(matches!(
            pending.join().expect("transfer client thread panicked")?,
            ClientResult::Error(error) if error.contains("did not catch up")
        ));
        Ok(())
    })?;
    assert!(matches!(
        client(
            old_leader,
            ClientRequest::Put(marker.clone(), b"updated".to_vec())
        )?,
        ClientResult::Ok(_)
    ));

    thread::scope(|scope| -> io::Result<()> {
        let pending =
            scope.spawn(|| client(old_leader, ClientRequest::TransferLeadership(target_id)));
        assert!(
            wait_for_status(old_leader, Duration::from_secs(1), |status| {
                status_index(status, "transfer_target") == Some(target_id)
            })
            .is_some(),
            "the second transfer waited for the offline voter"
        );
        children.0[target] = spawn(target, None, None)?;
        let result = pending.join().expect("transfer client thread panicked")?;
        assert_eq!(
            result,
            ClientResult::Ok(format!(
                "leadership transferred to node {target_id} in term {}",
                term + 1
            ))
        );
        Ok(())
    })?;

    let target_address = addresses[target];
    assert_eq!(client(target_address, original)?, acknowledged);
    assert_eq!(
        client(target_address, ClientRequest::Get(marker.clone()))?,
        ClientResult::Value(Some(b"updated".to_vec()))
    );
    assert_eq!(
        client(old_leader, ClientRequest::Get(marker))?,
        ClientResult::Value(Some(b"updated".to_vec()))
    );
    let status = wait_for_status(target_address, Duration::from_secs(2), |status| {
        status.contains("role=leader")
    })
    .unwrap();
    assert!(status_index(&status, "snapshot_index").is_some_and(|index| index >= 8));
    Ok(())
}

fn wait_for_leader(addresses: &[SocketAddr], excluded: Option<usize>) -> Option<usize> {
    let deadline = Instant::now() + Duration::from_secs(20);
    while Instant::now() < deadline {
        for (index, address) in addresses.iter().enumerate() {
            if Some(index) == excluded {
                continue;
            }
            if let Ok(ClientResult::Ok(status)) = client(*address, ClientRequest::Ping)
                && status.contains("role=leader")
            {
                return Some(index);
            }
        }
        thread::sleep(Duration::from_millis(25));
    }
    None
}

fn wait_for_applied(address: SocketAddr, index: u64) -> Option<String> {
    wait_for_applied_for(address, index, Duration::from_secs(10))
}

fn wait_for_applied_for(address: SocketAddr, index: u64, timeout: Duration) -> Option<String> {
    wait_for_status(address, timeout, |status| {
        status_index(status, "applied").is_some_and(|applied| applied >= index)
    })
}

fn wait_for_status(
    address: SocketAddr,
    timeout: Duration,
    ready: impl Fn(&str) -> bool,
) -> Option<String> {
    let deadline = Instant::now() + timeout;
    while Instant::now() < deadline {
        if let Ok(ClientResult::Ok(status)) = client(address, ClientRequest::Ping)
            && ready(&status)
        {
            return Some(status);
        }
        thread::sleep(Duration::from_millis(25));
    }
    None
}

fn reserve_addresses(count: usize) -> io::Result<(Vec<SocketAddr>, std::vec::IntoIter<Socket>)> {
    let listeners = (0..count)
        .map(|_| reserve_listener())
        .collect::<io::Result<Vec<_>>>()?;
    let (addresses, listeners): (Vec<_>, Vec<_>) = listeners.into_iter().unzip();
    Ok((addresses, listeners.into_iter()))
}

fn reserve_listener() -> io::Result<(SocketAddr, Socket)> {
    let socket = Socket::new(Domain::IPV4, Type::STREAM, None)?;
    socket.set_reuse_address(true)?;
    socket.bind(&SocketAddr::from(([127, 0, 0, 1], 0)).into())?;
    let address = socket.local_addr()?.as_socket().expect("IPv4 test socket");
    Ok((address, socket))
}

fn spawn_membership_node(
    index: usize,
    addresses: &[SocketAddr],
    directory: &Path,
    bootstrap: bool,
    reservation: Option<Socket>,
) -> io::Result<Child> {
    let mut command = node_command(index + 1, addresses, directory);
    let log = fs::OpenOptions::new()
        .create(true)
        .append(true)
        .open(directory.join(format!("membership-{}.log", index + 1)))?;
    if bootstrap {
        command.args(["--voters", "1,2,3"]);
    }
    command
        .stderr(log)
        .env("KVRAFT_PRE_VOTE", "1")
        .env("KVRAFT_ELECTION_TIMEOUT_BASE_MS", "3000")
        .env("KVRAFT_SNAPSHOT_AFTER_ENTRIES", "4");
    spawn_with_listeners(&mut command, (addresses[index], reservation), None)
}

#[test]
fn membership_waits_for_incoming_majority_and_recovers_from_snapshots() -> io::Result<()> {
    let directory = TempDir::new()?;
    let (addresses, mut listeners) = reserve_addresses(5)?;
    let spawn = |index, bootstrap, reservation| {
        spawn_membership_node(index, &addresses, &directory.0, bootstrap, reservation)
    };
    let mut children = ChildNodes(Vec::new());
    for index in 0..4 {
        children.0.push(spawn(index, true, listeners.next())?);
    }
    let leader = wait_for_leader(&addresses[..3], None).expect("bootstrap voters elected a leader");
    let old = addresses[leader];
    let survivor = (0..3).find(|&index| index != leader).unwrap();
    let retired = (0..3)
        .find(|&index| index != leader && index != survivor)
        .unwrap();
    let voters = Voters::new(vec![(survivor + 1) as u64, 4, 5])?;
    let change = ClientRequest::Reconfigure {
        expected_index: 0,
        voters: voters.clone(),
    };
    let key = b"membership-marker".to_vec();
    let write = once(0xa27, 1, Mutation::Put(key.clone(), b"before".to_vec()));
    let ack = client(old, write.clone())?;
    let ClientResult::Ok(committed) = &ack else {
        panic!("initial sequenced write failed: {ack:?}");
    };
    let index = committed
        .split_whitespace()
        .last()
        .unwrap()
        .parse()
        .unwrap();
    wait_for_applied(addresses[3], index)
        .expect("first learner caught up before cold promotion check");
    assert!(
        matches!(client(old, change.clone())?, ClientResult::Error(ref error) if error.contains("learner 5"))
    );
    children.0.push(spawn(4, true, listeners.next())?);
    for (position, &address) in addresses.iter().enumerate() {
        let status = wait_for_applied(address, index).unwrap_or_else(|| {
            let node = position + 1;
            let log = fs::read_to_string(directory.0.join(format!("membership-{node}.log")));
            panic!(
                "replica {node} did not apply index {index}: {:?}; server log: {log:?}",
                client(address, ClientRequest::Ping)
            );
        });
        assert!(status.contains(if position < 3 {
            "voter=true"
        } else {
            "voter=false"
        }));
    }

    for offline in [retired, 3, 4] {
        children.0[offline].kill()?;
        children.0[offline].wait()?;
    }
    let reply = client(old, change)?;
    let ClientResult::Ok(reply) = reply else {
        panic!("joint proposal was refused: {reply:?}");
    };
    assert!(reply.contains("phase joint committed false"), "{reply}");
    let joint_index = reply
        .split_whitespace()
        .nth(2)
        .unwrap()
        .parse::<u64>()
        .unwrap();
    let get = ClientRequest::Get(key.clone());
    assert!(
        matches!(client(old, get.clone())?, ClientResult::Error(ref error) if error.contains("did not reach a Raft majority"))
    );

    wait_for_status(addresses[survivor], Duration::from_secs(3), |status| {
        status_index(status, "configuration_index") == Some(joint_index)
            && status.contains("configuration_committed=false")
    })
    .expect("an outgoing majority received the joint entry");
    for learner in [3, 4] {
        children.0[learner] = spawn(learner, false, None)?;
    }
    let replacement =
        wait_for_leader(&addresses, Some(leader)).expect("new voters elected a replacement");
    let next = addresses[replacement];
    let new_voters = format!("voters={voters}");
    wait_for_status(next, Duration::from_secs(6), |status| {
        status.contains(&new_voters)
            && status.contains("outgoing_voters=- configuration_index=")
            && status.contains("configuration_committed=true")
    })
    .expect("replacement committed the final voter set");
    let final_index = joint_index + 1;
    for n in 0..12 {
        assert!(matches!(
            client(
                next,
                ClientRequest::Put(format!("later-{n}").into_bytes(), vec![n])
            )?,
            ClientResult::Ok(_)
        ));
    }
    for voter in [survivor, 3, 4] {
        wait_for_status(addresses[voter], Duration::from_secs(6), |status| {
            status_index(status, "snapshot_index").is_some_and(|value| value >= final_index)
        })
        .expect("final configuration was compacted into a snapshot");
        let snapshot = fs::read(
            directory
                .0
                .join(format!("node-{}/raft.snapshot", voter + 1)),
        )?;
        assert!(snapshot.starts_with(b"P3RSNP03"));
    }

    for index in [leader, survivor, 3, 4] {
        children.0[index].kill()?;
        children.0[index].wait()?;
    }
    for index in [survivor, 3, 4] {
        children.0[index] = spawn(index, false, None)?;
    }
    let recovered =
        wait_for_leader(&addresses, None).expect("final quorum elected a leader after restart");
    let recovered_address = addresses[recovered];
    assert_eq!(
        client(recovered_address, get.clone())?,
        ClientResult::Value(Some(b"before".to_vec()))
    );
    assert_eq!(client(recovered_address, write)?, ack);
    assert!(
        matches!(client(recovered_address, ClientRequest::Reconfigure {
        expected_index: 0, voters: Voters::new(vec![1, 2, 3])?,
    })?, ClientResult::Error(ref error) if error.contains("configuration index changed"))
    );

    children.0[retired] = spawn(retired, false, None)?;
    wait_for_status(addresses[retired], Duration::from_secs(10), |status| {
        status.contains("voter=false")
            && status.contains(&new_voters)
            && status_index(status, "snapshot_index").is_some_and(|value| value >= final_index)
    })
    .expect("retired replica caught up from the membership snapshot");
    assert!(
        matches!(client(addresses[retired], get)?, ClientResult::Error(ref error) if error.contains("not the leader"))
    );
    Ok(())
}

#[test]
fn membership_waits_for_outgoing_majority_and_rolls_back_uncommitted_change() -> io::Result<()> {
    let directory = TempDir::new()?;
    let (addresses, mut listeners) = reserve_addresses(5)?;
    let spawn = |index, bootstrap, reservation| {
        spawn_membership_node(index, &addresses, &directory.0, bootstrap, reservation)
    };
    let mut children = ChildNodes(Vec::new());
    for index in 0..5 {
        children.0.push(spawn(index, true, listeners.next())?);
    }
    let leader = wait_for_leader(&addresses[..3], None).expect("bootstrap voters elected a leader");
    let old = addresses[leader];
    let old_followers: Vec<_> = (0..3).filter(|&index| index != leader).collect();
    let key = b"membership-rollback".to_vec();
    let reply = client(old, ClientRequest::Put(key.clone(), b"retained".to_vec()))?;
    let ClientResult::Ok(committed) = reply else {
        panic!("initial write refused: {reply:?}");
    };
    let index = committed
        .split_whitespace()
        .last()
        .unwrap()
        .parse()
        .unwrap();
    for address in &addresses {
        wait_for_applied(*address, index).expect("all replicas caught up");
    }
    for &follower in &old_followers {
        children.0[follower].kill()?;
        children.0[follower].wait()?;
    }
    let change = ClientRequest::Reconfigure {
        expected_index: 0,
        voters: Voters::new(vec![(old_followers[0] + 1) as u64, 4, 5])?,
    };
    let reply = client(old, change)?;
    let ClientResult::Ok(reply) = reply else {
        panic!("joint proposal was refused: {reply:?}");
    };
    assert!(reply.contains("phase joint committed false"), "{reply}");
    let joint_index = reply
        .split_whitespace()
        .nth(2)
        .unwrap()
        .parse::<u64>()
        .unwrap();
    for learner in [3, 4] {
        wait_for_status(addresses[learner], Duration::from_secs(3), |status| {
            status_index(status, "configuration_index") == Some(joint_index)
                && status.contains("outgoing_voters=1,2,3")
        })
        .expect("an incoming majority received the joint entry");
    }
    assert!(
        matches!(client(old, ClientRequest::Put(key.clone(), b"uncommitted".to_vec()))?,
        ClientResult::Error(ref error) if error.contains("did not reach a Raft majority"))
    );
    children.0[leader].kill()?;
    children.0[leader].wait()?;
    for follower in old_followers {
        children.0[follower] = spawn(follower, false, None)?;
    }
    let replacement =
        wait_for_leader(&addresses[..3], Some(leader)).expect("old quorum elected a leader");
    let next = addresses[replacement];
    assert_eq!(
        client(next, ClientRequest::Get(key))?,
        ClientResult::Value(Some(b"retained".to_vec()))
    );
    for learner in [3, 4] {
        wait_for_status(addresses[learner], Duration::from_secs(6), |status| {
            status.contains("voter=false voters=1,2,3 outgoing_voters=- configuration_index=0")
        })
        .expect("conflict repair restored the original configuration on the learners");
    }
    Ok(())
}

fn once(client_id: u128, sequence: u64, mutation: Mutation) -> ClientRequest {
    ClientRequest::Sequenced(
        ClientSequence {
            client_id,
            sequence,
        },
        mutation,
    )
}

#[test]
fn sequenced_retries_recover_from_the_applied_checkpoint() -> io::Result<()> {
    let directory = TempDir::new()?;
    let (address, reservation) = reserve_listener()?;
    let addresses = [address];
    let mut children = ChildNodes(vec![spawn_with_listeners(
        &mut node_command(1, &addresses, &directory.0),
        (address, Some(reservation)),
        None,
    )?]);
    wait_for_leader(&addresses, None).expect("test node did not elect itself");
    let key = b"replayed-key".to_vec();
    let request = once(11, 1, Mutation::Put(key.clone(), b"old".to_vec()));
    let ack = client(address, request.clone())?;
    assert!(matches!(ack, ClientResult::Ok(_)));

    for i in 0..66 {
        let reply = client(address, ClientRequest::Put(key.clone(), vec![i]))?;
        assert!(matches!(reply, ClientResult::Ok(_)));
    }
    let checkpoint = fs::read(directory.0.join("node-1/raft.applied"))?;
    assert_eq!(
        u64::from_be_bytes(checkpoint[8..16].try_into().unwrap()),
        64
    );
    assert!(!directory.0.join("node-1/raft.snapshot").exists());
    children.0[0].kill()?;
    children.0[0].wait()?;
    children.0[0] = spawn_node(1, &addresses, &directory.0)?;
    wait_for_leader(&addresses, None).expect("restarted node did not elect itself");
    assert_eq!(
        client(address, ClientRequest::Get(key.clone()))?,
        ClientResult::Value(Some(vec![65]))
    );
    let ClientResult::Ok(before_retry) = client(address, ClientRequest::Ping)? else {
        panic!("missing leader status before retry");
    };
    assert_eq!(client(address, request.clone())?, ack);
    let ClientResult::Ok(after_retry) = client(address, ClientRequest::Ping)? else {
        panic!("missing leader status after retry");
    };
    assert_eq!(
        status_index(&before_retry, "log_entries"),
        status_index(&after_retry, "log_entries")
    );
    assert_eq!(
        status_index(&before_retry, "log_syncs"),
        status_index(&after_retry, "log_syncs")
    );
    assert_eq!(
        client(address, ClientRequest::Get(key.clone()))?,
        ClientResult::Value(Some(vec![65]))
    );

    let delete = once(11, 2, Mutation::Delete(key.clone()));
    let deleted = client(address, delete.clone())?;
    assert!(matches!(deleted, ClientResult::Ok(_)));
    assert_eq!(
        client(address, ClientRequest::Get(key.clone()))?,
        ClientResult::Value(None)
    );
    assert!(
        matches!(client(address, request)?, ClientResult::Error(error) if error.contains("stale"))
    );
    assert!(matches!(
        client(address, once(11, 2, Mutation::Put(key.clone(), vec![9])))?,
        ClientResult::Error(error) if error.contains("different mutation")
    ));
    assert!(matches!(
        client(address, ClientRequest::Put(key.clone(), vec![99]))?,
        ClientResult::Ok(_)
    ));
    assert_eq!(client(address, delete)?, deleted);
    assert_eq!(
        client(address, ClientRequest::Get(key))?,
        ClientResult::Value(Some(vec![99]))
    );
    Ok(())
}

#[test]
fn leader_failure_elects_a_replacement_with_committed_data() -> io::Result<()> {
    let directory = TempDir::new()?;
    let (addresses, mut listeners) = reserve_addresses(3)?;
    let mut children = ChildNodes(Vec::new());
    for id in 1..=3 {
        children.0.push(spawn_with_listeners(
            node_command(id, &addresses, &directory.0).stderr(Stdio::inherit()),
            (addresses[id - 1], listeners.next()),
            None,
        )?);
    }
    let leader = wait_for_leader(&addresses, None).expect("cluster did not elect a leader");

    let key = b"failover-check".to_vec();
    let value = b"committed-before-failure".to_vec();
    let response = client(
        addresses[leader],
        ClientRequest::Put(key.clone(), value.clone()),
    )?;
    let ClientResult::Ok(committed) = response else {
        panic!("initial write refused: {response:?}");
    };
    let index = committed
        .split_whitespace()
        .last()
        .unwrap()
        .parse()
        .unwrap();
    for address in &addresses {
        wait_for_applied(*address, index)
            .unwrap_or_else(|| panic!("node at {address} did not apply the initial write"));
    }
    assert!(matches!(
        client(
            addresses[(leader + 1) % addresses.len()],
            ClientRequest::Scan { start: Vec::new(), end: None, limit: 1 },
        )?,
        ClientResult::Error(message) if message.contains("not the leader")
    ));

    children.0[leader].kill()?;
    children.0[leader].wait()?;
    let replacement = wait_for_leader(&addresses, Some(leader))
        .expect("remaining nodes did not elect a replacement leader");
    assert!(matches!(
        client(addresses[replacement], ClientRequest::Get(key.clone()))?,
        ClientResult::Value(Some(found)) if found == value
    ));

    let after_failover = b"committed-after-failure".to_vec();
    let committed_index = match client(
        addresses[replacement],
        ClientRequest::Put(key.clone(), after_failover.clone()),
    )? {
        ClientResult::Ok(message) => message
            .split_whitespace()
            .last()
            .and_then(|index| index.parse::<u64>().ok())
            .expect("write response includes its committed index"),
        other => panic!("expected committed write, received {other:?}"),
    };
    assert!(matches!(
        client(addresses[replacement], ClientRequest::Get(key.clone()))?,
        ClientResult::Value(Some(found)) if found == after_failover
    ));
    assert_eq!(
        client(
            addresses[replacement],
            ClientRequest::Scan {
                start: key.clone(),
                end: Some(b"g".to_vec()),
                limit: 100,
            }
        )?,
        ClientResult::Rows(vec![(key.clone(), after_failover)])
    );
    assert_eq!(
        client(
            addresses[replacement],
            ClientRequest::Scan {
                start: Vec::new(),
                end: Some(key),
                limit: 100,
            }
        )?,
        ClientResult::Rows(Vec::new())
    );

    children.0[leader] = spawn_node(leader + 1, &addresses, &directory.0)?;
    let restarted_status = wait_for_applied(addresses[leader], committed_index)
        .expect("restarted follower did not durably apply the committed suffix");
    assert!(restarted_status.contains("role=follower"));
    Ok(())
}

#[test]
fn second_node_cannot_recover_a_running_nodes_directory() -> io::Result<()> {
    let directory = TempDir::new()?;
    let (address, reservation) = reserve_listener()?;
    let addresses = [address];
    let mut children = ChildNodes(vec![spawn_with_listeners(
        &mut node_command(1, &addresses, &directory.0),
        (address, Some(reservation)),
        None,
    )?]);
    wait_for_leader(&addresses, None).expect("test node did not elect itself");
    let key = b"existing".to_vec();
    let value = b"durable".to_vec();
    assert!(matches!(
        client(address, ClientRequest::Put(key.clone(), value.clone()))?,
        ClientResult::Ok(_)
    ));

    let staging = directory.0.join("node-1/raft.snapshot.installing");
    fs::write(&staging, b"in-progress snapshot")?;
    let (other_address, other_listener) = reserve_listener()?;
    children.0.push(spawn_with_listeners(
        node_command(1, &[other_address], &directory.0).stderr(Stdio::piped()),
        (other_address, Some(other_listener)),
        None,
    )?);
    let deadline = Instant::now() + Duration::from_secs(5);
    while children.0[1].try_wait()?.is_none() {
        assert!(Instant::now() < deadline, "the second node kept running");
        thread::sleep(Duration::from_millis(25));
    }
    let rejected = children.0.pop().unwrap().wait_with_output()?;
    assert!(!rejected.status.success());
    let error = String::from_utf8_lossy(&rejected.stderr);
    assert!(
        error.contains("data directory is already in use"),
        "{error}"
    );
    assert_eq!(fs::read(&staging)?, b"in-progress snapshot");

    children.0[0].kill()?;
    children.0[0].wait()?;
    children.0[0] = spawn_node(1, &addresses, &directory.0)?;
    wait_for_leader(&addresses, None).expect("test node could not reopen its directory");
    assert!(!staging.exists());
    assert_eq!(
        client(address, ClientRequest::Get(key))?,
        ClientResult::Value(Some(value))
    );
    Ok(())
}

#[test]
fn vote_persistence_failure_disables_node_until_restart() -> io::Result<()> {
    let directory = TempDir::new()?;
    let (address, reservation) = reserve_listener()?;
    let addresses = [address];
    let mut children = ChildNodes(vec![spawn_with_listeners(
        &mut node_command(1, &addresses, &directory.0),
        (address, Some(reservation)),
        None,
    )?]);
    wait_for_leader(&addresses, None).expect("test node did not elect itself");
    let key = b"before-failure".to_vec();
    let value = b"durable".to_vec();
    assert!(matches!(
        client(address, ClientRequest::Put(key.clone(), value.clone()))?,
        ClientResult::Ok(_)
    ));
    children.0[0].kill()?;
    children.0[0].wait()?;

    let blocked_path = directory.0.join("node-1/raft.meta.tmp");
    fs::create_dir(&blocked_path)?;
    children.0[0] = spawn_node(1, &addresses, &directory.0)?;
    let deadline = Instant::now() + Duration::from_secs(5);
    loop {
        if let Ok(ClientResult::Error(error)) = client(address, ClientRequest::Ping) {
            assert!(
                error.contains("term or vote could not be persisted"),
                "{error}"
            );
            break;
        }
        assert!(
            Instant::now() < deadline,
            "node did not report its persistence failure"
        );
        thread::sleep(Duration::from_millis(25));
    }
    fs::remove_dir(&blocked_path)?;
    assert!(matches!(
        client(address, ClientRequest::Get(key.clone()))?,
        ClientResult::Error(message) if message.contains("unavailable after a persistence error")
    ));
    children.0[0].kill()?;
    children.0[0].wait()?;
    children.0[0] = spawn_node(1, &addresses, &directory.0)?;
    wait_for_leader(&addresses, None).expect("restarted node did not elect itself");
    assert_eq!(
        client(address, ClientRequest::Get(key))?,
        ClientResult::Value(Some(value))
    );
    Ok(())
}

#[test]
fn lagging_follower_installs_snapshot_and_keeps_data_after_failover() -> io::Result<()> {
    verify_snapshot_catchup_and_failover(false, 32 * 1024 * 1024)
}

#[test]
fn lagging_follower_installs_chunked_snapshot_on_dedicated_peer_listener() -> io::Result<()> {
    verify_snapshot_catchup_and_failover(true, 1024 * 1024)
}

fn verify_snapshot_catchup_and_failover(
    split_listeners: bool,
    large_value_bytes: usize,
) -> io::Result<()> {
    let directory = TempDir::new()?;
    let (addresses, mut listeners) = reserve_addresses(3)?;
    let (peers, mut peer_listeners) = reserve_addresses(if split_listeners { 3 } else { 0 })?;
    let spawn = |id: usize, client_reservation: Option<Socket>, peer_reservation| {
        let mut command = if split_listeners {
            let mut command = node_command(id, &peers, &directory.0);
            command.env("KVRAFT_PEER_CONNECTION_WORKERS", "6");
            command
        } else {
            node_command(id, &addresses, &directory.0)
        };
        command
            .stderr(Stdio::inherit())
            .env("KVRAFT_SNAPSHOT_AFTER_ENTRIES", "32")
            .env(
                "KVRAFT_SNAPSHOT_FRAME_LIMIT_BYTES",
                (512 * 1024).to_string(),
            )
            .env("KVRAFT_ELECTION_TIMEOUT_BASE_MS", "5000");
        spawn_with_listeners(
            &mut command,
            (addresses[id - 1], client_reservation),
            split_listeners.then(|| (peers[id - 1], peer_reservation)),
        )
    };

    let mut children = ChildNodes(Vec::new());
    for id in 1..=3 {
        children
            .0
            .push(spawn(id, listeners.next(), peer_listeners.next())?);
    }
    let leader = wait_for_leader(&addresses, None).expect("cluster did not elect a leader");
    for address in &addresses {
        wait_for_applied(*address, 1)
            .unwrap_or_else(|| panic!("node at {address} did not apply the first leader entry"));
    }
    let offline = (leader + 1) % addresses.len();
    children.0[offline].kill()?;
    children.0[offline].wait()?;

    let retry_key = b"snapshot-retry".to_vec();
    let original = once(25, 1, Mutation::Put(retry_key.clone(), b"first".to_vec()));
    let ack = client(addresses[leader], original.clone())?;
    assert!(matches!(ack, ClientResult::Ok(_)));
    assert!(matches!(
        client(
            addresses[leader],
            ClientRequest::Put(retry_key.clone(), b"latest".to_vec())
        )?,
        ClientResult::Ok(_)
    ));

    let mut last_index = 0;
    let mut first_key = Vec::new();
    let mut first_value = Vec::new();
    let mut last_key = Vec::new();
    let mut last_value = Vec::new();
    let large_key = b"snapshot-large-0".to_vec();
    for operation in 0..40 {
        let (key, value) = match operation {
            16 => (large_key.clone(), vec![0xa5; large_value_bytes]),
            17 => (b"snapshot-large-1".to_vec(), vec![0x5a; large_value_bytes]),
            _ => (
                format!("snapshot-key-{operation:03}").into_bytes(),
                format!("snapshot-value-{operation:03}").into_bytes(),
            ),
        };
        if operation == 0 {
            first_key = key.clone();
            first_value = value.clone();
        }
        if operation == 39 {
            last_key = key.clone();
            last_value = value.clone();
        }
        let response = client(addresses[leader], ClientRequest::Put(key.clone(), value))?;
        if let ClientResult::Ok(message) = response {
            last_index = message
                .split_whitespace()
                .last()
                .and_then(|index| index.parse::<u64>().ok())
                .expect("write response includes its committed index");
        } else {
            panic!(
                "expected committed snapshot-test write at operation {operation}, received {response:?}"
            );
        }
    }
    let leader_status = match client(addresses[leader], ClientRequest::Ping)? {
        ClientResult::Ok(status) => status,
        other => panic!("expected leader status, received {other:?}"),
    };
    assert!(
        status_index(&leader_status, "snapshot_index").unwrap_or(0) >= 32,
        "leader did not compact its applied log: {leader_status}"
    );
    let transfer_term = status_index(&leader_status, "term").expect("status includes term");

    children.0[offline] = spawn(offline + 1, None, None)?;
    let restarted_status =
        wait_for_applied_for(addresses[offline], last_index, Duration::from_secs(90))
            .unwrap_or_else(|| {
                let status = client(addresses[offline], ClientRequest::Ping).ok();
                panic!(
                    "restarted follower did not apply the committed suffix; last ping: {status:?}"
                )
            });
    assert!(
        status_index(&restarted_status, "snapshot_index").unwrap_or(0) >= 32,
        "restarted follower did not install a snapshot: {restarted_status}"
    );
    assert_eq!(
        status_index(&restarted_status, "peer_connection_workers"),
        Some(if split_listeners { 6 } else { 0 })
    );
    let leader_after_catchup = match client(addresses[leader], ClientRequest::Ping)? {
        ClientResult::Ok(status) => status,
        other => panic!("expected leader status after catch-up, received {other:?}"),
    };
    assert!(leader_after_catchup.contains("role=leader"));
    assert_eq!(
        status_index(&leader_after_catchup, "term"),
        Some(transfer_term)
    );
    let healthy_follower = (0..addresses.len())
        .find(|index| *index != leader && *index != offline)
        .expect("one follower remains online during catch-up");
    let healthy_status = match client(addresses[healthy_follower], ClientRequest::Ping)? {
        ClientResult::Ok(status) => status,
        other => panic!("expected healthy follower status, received {other:?}"),
    };
    assert_eq!(status_index(&healthy_status, "term"), Some(transfer_term));
    assert!(healthy_status.contains(&format!("leader={}", leader + 1)));

    children.0[leader].kill()?;
    children.0[leader].wait()?;
    let replacement = wait_for_leader(&addresses, Some(leader)).unwrap_or_else(|| {
        let statuses = addresses
            .iter()
            .map(|address| client(*address, ClientRequest::Ping).ok())
            .collect::<Vec<_>>();
        panic!("remaining nodes did not elect a leader after snapshot catch-up: {statuses:?}")
    });
    assert_eq!(client(addresses[replacement], original)?, ack);
    assert_eq!(
        client(addresses[replacement], ClientRequest::Get(retry_key))?,
        ClientResult::Value(Some(b"latest".to_vec()))
    );
    assert!(matches!(
        client(addresses[replacement], ClientRequest::Get(first_key))?,
        ClientResult::Value(Some(found)) if found == first_value
    ));
    assert!(matches!(
        client(addresses[replacement], ClientRequest::Get(last_key.clone()))?,
        ClientResult::Value(Some(found)) if found == last_value
    ));
    assert!(matches!(
        client(addresses[replacement], ClientRequest::Get(large_key.clone()))?,
        ClientResult::Value(Some(found))
            if found.len() == large_value_bytes && found.first() == Some(&0xa5)
    ));

    children.0[offline].kill()?;
    children.0[offline].wait()?;
    let recovered = Store::open(
        directory.0.join(format!("node-{}", offline + 1)).join("kv"),
        StoreOptions::default(),
    )?;
    assert_eq!(recovered.get(&last_key)?, Some(last_value));
    assert!(matches!(
        recovered.get(&large_key)?,
        Some(found)
            if found.len() == large_value_bytes && found.iter().all(|&byte| byte == 0xa5)
    ));
    Ok(())
}
