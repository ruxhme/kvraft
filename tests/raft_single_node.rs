use p3_kvraft::protocol::{ClientRequest, ClientResult, Message, read_frame, write_frame};
use p3_kvraft::raft::{NodeConfig, RaftNode};
use p3_kvraft::storage::StoreOptions;
use std::collections::BTreeMap;
use std::fs;
use std::io;
use std::net::{TcpListener, TcpStream};
use std::path::PathBuf;
use std::sync::atomic::{AtomicU64, Ordering};
use std::thread;
use std::time::Duration;

static NEXT_DIR: AtomicU64 = AtomicU64::new(0);

struct TempDir(PathBuf);

impl TempDir {
    fn new() -> io::Result<Self> {
        let sequence = NEXT_DIR.fetch_add(1, Ordering::Relaxed);
        let path = std::env::temp_dir().join(format!(
            "p3-kvraft-raft-test-{}-{sequence}",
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

fn request(address: &str, request: ClientRequest) -> io::Result<ClientResult> {
    let mut stream = TcpStream::connect(address)?;
    stream.set_read_timeout(Some(Duration::from_secs(3)))?;
    write_frame(&mut stream, &Message::Client(request))?;
    match read_frame(&mut stream)? {
        Message::ClientResult(result) => Ok(result),
        _ => Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "unexpected response type",
        )),
    }
}

#[test]
fn single_node_commits_requests_and_checkpoints_applied_progress() -> io::Result<()> {
    let directory = TempDir::new()?;
    let listener = TcpListener::bind("127.0.0.1:0")?;
    let address = listener.local_addr()?.to_string();
    drop(listener);

    let node = RaftNode::start(NodeConfig {
        id: 1,
        listen: address.clone(),
        peers: BTreeMap::new(),
        data_dir: directory.0.clone(),
        store_options: StoreOptions::default(),
    })?;
    let mut elected = false;
    for _ in 0..200 {
        let status = node.status();
        if status.contains("role=leader") && status.contains("commit=1 applied=1 ") {
            elected = true;
            break;
        }
        thread::sleep(Duration::from_millis(10));
    }
    assert!(
        elected,
        "idle leader failed to apply its no-op: {}",
        node.status()
    );

    for operation in 0..70 {
        let value = format!("value-{operation}").into_bytes();
        assert!(matches!(
            request(
                &address,
                ClientRequest::Put(b"checkpoint-key".to_vec(), value)
            )?,
            ClientResult::Ok(_)
        ));
    }
    assert!(matches!(
        request(
            &address,
            ClientRequest::Get(b"checkpoint-key".to_vec())
        )?,
        ClientResult::Value(Some(value)) if value == b"value-69"
    ));

    let checkpoint = fs::read(directory.0.join("raft.applied"))?;
    assert_eq!(&checkpoint[..8], b"P3APPL01");
    assert_eq!(
        u64::from_be_bytes(checkpoint[8..16].try_into().unwrap()),
        64
    );
    Ok(())
}
