use crate::directory_lock::DirectoryLock;
use crate::protocol::{
    APPEND_ENTRIES_HEADER_BYTES, ClientRequest, ClientResult, MAX_FRAME_BYTES, Message,
    ReceivedFrame, RequestListener, SnapshotFrame, read_frame, read_frame_for_listener,
    write_frame, write_snapshot_frame,
};
use crate::storage::codec::{Crc32, MAX_RECORD_BYTES, crc32, invalid};
use crate::storage::{Store, StoreOptions};
use std::collections::{BTreeMap, BTreeSet};
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
use std::net::{TcpListener, TcpStream, ToSocketAddrs};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, Ordering};
use std::sync::mpsc::{self, Receiver, Sender, SyncSender};
use std::sync::{Arc, Condvar, Mutex, OnceLock, TryLockError};
use std::thread;
use std::time::{Duration, Instant, SystemTime, UNIX_EPOCH};

pub(crate) mod membership;
mod session;
mod snapshot;
pub use membership::Voters;
use membership::{
    Membership, check_addresses, configuration_size, decode_configuration, encode_configuration,
    load_or_create_bootstrap,
};
#[cfg(test)]
use session::Session;
use session::{MAX_SESSIONS, Outcome, SESSION_BYTES, SessionChanges, Sessions};
use snapshot::SnapshotReader;

const STATE_MAGIC: &[u8; 8] = b"P3RAFT01";
const APPLIED_MAGIC: &[u8; 8] = b"P3APPL01";
const META_MAGIC: &[u8; 8] = b"P3RMET01";
const LOG_MAGIC_V1: &[u8; 8] = b"P3RLOG01";
const LOG_MAGIC: &[u8; 8] = b"P3RLOG02";
const SNAPSHOT_MAGIC: &[u8; 8] = b"P3RSNP01";
const SESSION_SNAPSHOT_MAGIC: &[u8; 8] = b"P3RSNP02";
const MEMBERSHIP_SNAPSHOT_MAGIC: &[u8; 8] = b"P3RSNP03";
const SEQUENCE_BYTES: usize = 24;
const MAX_RAFT_LOG_BYTES: u64 = 16 * 1024 * 1024 * 1024;
const MAX_LEGACY_STATE_BYTES: u64 = 256 * 1024 * 1024;
const MAX_LOG_ENTRIES: usize = 10_000_000;
const MAX_APPEND_BATCH: usize = 256;
const MAX_REPLICATED_DATA_BYTES: usize = MAX_RECORD_BYTES - 64;
const APPLIED_CHECKPOINT_INTERVAL: u64 = 64;
const LOG_HEADER_BYTES: u64 = 28;
const LEGACY_LOG_HEADER_BYTES: u64 = 12;
const MAX_SNAPSHOT_FRAME_BYTES: usize = MAX_FRAME_BYTES - 64;
const SNAPSHOT_PREFIX_BYTES: usize = 24;
const MIN_SNAPSHOT_BYTES: usize = 36;
const MAX_SNAPSHOT_BYTES: usize = 256 * 1024 * 1024;
const SNAPSHOT_CHUNK_BYTES: usize = 1024 * 1024;
const SMALL_SNAPSHOT_RPC_TIMEOUT: Duration = Duration::from_secs(2);
const SNAPSHOT_TRANSFER_IDLE_TIMEOUT: Duration = Duration::from_secs(30);
const MAX_SNAPSHOT_ENTRIES: usize = 1_000_000;
const DEFAULT_SNAPSHOT_LOG_THRESHOLD: u64 = 1_024;
const DEFAULT_ELECTION_TIMEOUT_BASE_MS: u64 = 220;
const DEFAULT_ELECTION_TIMEOUT_JITTER_MS: u64 = 180;
const MAX_PROPOSAL_BATCH: usize = 64;
const PROPOSAL_BATCH_WINDOW: Duration = Duration::from_micros(200);
const PROPOSAL_QUEUE_CAPACITY: usize = 1_024;
const MAX_READ_INDEX_BATCH: usize = 64;
const READ_INDEX_QUEUE_CAPACITY: usize = 128;
const HEARTBEAT_INTERVAL: Duration = Duration::from_millis(25);
const QUORUM_TIMEOUT: Duration = Duration::from_secs(2);
const LEADERSHIP_TRANSFER_TIMEOUT: Duration = Duration::from_millis(2_500);
const LEADERSHIP_TRANSFER_RPC_TIMEOUT: Duration = Duration::from_millis(650);
const DEFAULT_CONNECTION_WORKERS: usize = 16;
const MAX_CONNECTION_WORKERS: usize = 512;
const CONNECTION_QUEUE_CAPACITY: usize = 128;

fn snapshot_log_threshold() -> u64 {
    static THRESHOLD: OnceLock<u64> = OnceLock::new();
    *THRESHOLD.get_or_init(|| {
        std::env::var("KVRAFT_SNAPSHOT_AFTER_ENTRIES")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .filter(|value| *value > 0)
            .unwrap_or(DEFAULT_SNAPSHOT_LOG_THRESHOLD)
    })
}

fn snapshot_frame_limit_bytes() -> usize {
    static LIMIT: OnceLock<usize> = OnceLock::new();
    *LIMIT.get_or_init(|| {
        std::env::var("KVRAFT_SNAPSHOT_FRAME_LIMIT_BYTES")
            .ok()
            .and_then(|value| value.parse::<usize>().ok())
            .filter(|value| *value > 0)
            .map(|value| value.min(MAX_SNAPSHOT_FRAME_BYTES))
            .unwrap_or(MAX_SNAPSHOT_FRAME_BYTES)
    })
}

fn election_timeout_base_ms() -> u64 {
    static BASE_MS: OnceLock<u64> = OnceLock::new();
    *BASE_MS.get_or_init(|| {
        std::env::var("KVRAFT_ELECTION_TIMEOUT_BASE_MS")
            .ok()
            .and_then(|value| value.parse::<u64>().ok())
            .filter(|value| *value > 0)
            .map(|value| value.min(60_000))
            .unwrap_or(DEFAULT_ELECTION_TIMEOUT_BASE_MS)
    })
}

fn connection_worker_count(variable: &str, default: usize) -> io::Result<usize> {
    match std::env::var(variable) {
        Err(std::env::VarError::NotPresent) => Ok(default),
        value => value
            .ok()
            .and_then(|value| value.parse().ok())
            .filter(|count| (1..=MAX_CONNECTION_WORKERS).contains(count))
            .ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    format!("{variable} must be an integer from 1 to {MAX_CONNECTION_WORKERS}"),
                )
            }),
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Command {
    Noop,
    Put(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
    Sequenced(ClientSequence, Mutation),
    Configuration {
        voters: Voters,
        outgoing: Option<Voters>,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct ClientSequence {
    pub client_id: u128,
    pub sequence: u64,
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Mutation {
    Put(Vec<u8>, Vec<u8>),
    Delete(Vec<u8>),
}

impl Mutation {
    fn into_operation(self) -> (Vec<u8>, Option<Vec<u8>>) {
        match self {
            Self::Put(key, value) => (key, Some(value)),
            Self::Delete(key) => (key, None),
        }
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct LogEntry {
    pub term: u64,
    pub command: Command,
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum Role {
    Follower,
    Candidate,
    Leader,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct LeadershipTransfer {
    term: u64,
    target: u64,
    last_index: u64,
}

#[derive(Clone, Copy)]
struct TransferElection {
    term: u64,
    leader: u64,
    configuration_index: u64,
    last_index: u64,
    last_term: u64,
    expires: Instant,
}

struct Core {
    current_term: u64,
    voted_for: Option<u64>,
    base_index: u64,
    base_term: u64,
    log: Vec<LogEntry>,
    role: Role,
    leader_id: Option<u64>,
    commit_index: u64,
    last_applied: u64,
    next_index: BTreeMap<u64, u64>,
    match_index: BTreeMap<u64, u64>,
    election_deadline: Instant,
    leader_activity: Option<LeaderActivity>,
    outgoing_transfer: Option<LeadershipTransfer>,
    transfer_election: Option<TransferElection>,
    membership: Membership,
    base_membership: Membership,
}

impl Core {
    fn transfer_target(&self) -> Option<u64> {
        self.outgoing_transfer
            .filter(|transfer| self.role == Role::Leader && transfer.term == self.current_term)
            .map(|transfer| transfer.target)
    }

    fn ensure_client_leader(&self) -> io::Result<()> {
        if self.role != Role::Leader {
            return Err(not_leader(self.leader_id));
        }
        if let Some(target) = self.transfer_target() {
            return Err(io::Error::new(
                io::ErrorKind::WouldBlock,
                format!("leadership transfer to node {target} is in progress"),
            ));
        }
        Ok(())
    }

    fn can_start_transfer_election(&self, transfer: TransferElection, id: u64) -> bool {
        self.role == Role::Follower
            && self.current_term == transfer.term
            && self.leader_id == Some(transfer.leader)
            && self.membership.index == transfer.configuration_index
            && self.membership.outgoing.is_none()
            && self.membership.contains(id)
            && self.membership.contains(transfer.leader)
            && last_log_index(self.base_index, &self.log) == transfer.last_index
            && term_at(
                self.base_index,
                self.base_term,
                &self.log,
                transfer.last_index,
            ) == Some(transfer.last_term)
            && Instant::now() < transfer.expires
    }

    fn membership_at(&self, index: u64) -> Membership {
        if self.membership.index <= index {
            return self.membership.clone();
        }
        membership_from_suffix(
            &self.base_membership,
            self.base_index,
            &self.log[..(index - self.base_index) as usize],
        )
    }

    fn refresh_membership(&mut self) {
        self.membership = membership_from_suffix(&self.base_membership, self.base_index, &self.log);
    }
}

fn membership_from_suffix(base: &Membership, base_index: u64, log: &[LogEntry]) -> Membership {
    log.iter()
        .enumerate()
        .rev()
        .find_map(|(offset, entry)| {
            if let Command::Configuration { voters, outgoing } = &entry.command {
                Some(Membership {
                    index: base_index + offset as u64 + 1,
                    voters: voters.clone(),
                    outgoing: outgoing.clone(),
                })
            } else {
                None
            }
        })
        .unwrap_or_else(|| base.clone())
}

fn validate_membership_suffix(
    mut membership: Membership,
    previous_index: u64,
    log: &[LogEntry],
    mut known: impl FnMut(u64) -> bool,
) -> io::Result<Membership> {
    for (offset, entry) in log.iter().enumerate() {
        if let Command::Configuration { voters, outgoing } = &entry.command {
            check_addresses(voters, outgoing.as_ref(), &mut known)?;
            let valid = match outgoing {
                Some(previous) => {
                    membership.outgoing.is_none()
                        && previous == &membership.voters
                        && voters != previous
                }
                None => membership.outgoing.is_some() && voters == &membership.voters,
            };
            if !valid {
                return Err(invalid(
                    "invalid sequence of joint and final Raft configurations",
                ));
            }
            membership = Membership {
                index: previous_index + offset as u64 + 1,
                voters: voters.clone(),
                outgoing: outgoing.clone(),
            };
        }
    }
    Ok(membership)
}

struct LeaderActivity {
    grace_until: Instant,
    last_reply: BTreeMap<u64, Instant>,
}

impl LeaderActivity {
    fn lost_majority(&self, now: Instant, membership: &Membership, local: u64) -> bool {
        if now < self.grace_until {
            return false;
        }
        let window = quorum_activity_window();
        !membership.has_quorum(|id| {
            id == local
                || self
                    .last_reply
                    .get(&id)
                    .is_some_and(|reply| now.saturating_duration_since(*reply) < window)
        })
    }
}

pub struct NodeConfig {
    pub id: u64,
    pub listen: String,
    pub peers: BTreeMap<u64, String>,
    pub data_dir: PathBuf,
    pub store_options: StoreOptions,
}

struct RaftPersistence {
    directory: PathBuf,
    log_file: File,
    log_offsets: Vec<u64>,
    base_index: u64,
    base_term: u64,
    current_term: u64,
    voted_for: Option<u64>,
    failure: Option<String>,
    log_syncs: u64,
    log_entries_synced: u64,
}

#[cfg(test)]
#[derive(Clone, Debug, PartialEq, Eq)]
struct Snapshot {
    last_included_index: u64,
    last_included_term: u64,
    entries: Vec<(Vec<u8>, Vec<u8>)>,
    sessions: Sessions,
    membership: Option<Membership>,
    bytes: Vec<u8>,
}

struct IncomingSnapshot {
    term: u64,
    leader_id: u64,
    last_included_index: u64,
    last_included_term: u64,
    total_bytes: u64,
    next_offset: u64,
    last_activity: Instant,
    path: PathBuf,
    file: Option<File>,
}

impl Drop for IncomingSnapshot {
    fn drop(&mut self) {
        drop(self.file.take());
        let _ = fs::remove_file(&self.path);
    }
}

type OpenRaftResult = (
    RaftPersistence,
    u64,
    Option<u64>,
    u64,
    u64,
    Vec<LogEntry>,
    Option<SnapshotReader>,
);

fn last_log_index(base_index: u64, log: &[LogEntry]) -> u64 {
    base_index.saturating_add(log.len() as u64)
}

fn term_at(base_index: u64, base_term: u64, log: &[LogEntry], index: u64) -> Option<u64> {
    if index == base_index {
        return Some(base_term);
    }
    if index < base_index {
        return None;
    }
    let offset = usize::try_from(index - base_index - 1).ok()?;
    log.get(offset).map(|entry| entry.term)
}

fn append_conflict_index(
    base_index: u64,
    base_term: u64,
    log: &[LogEntry],
    previous_index: u64,
    previous_term: u64,
) -> Option<u64> {
    if previous_index < base_index {
        return Some(base_index.saturating_add(1));
    }
    if previous_index == base_index {
        return (previous_term != base_term).then_some(base_index);
    }
    let last_index = last_log_index(base_index, log);
    if previous_index > last_index {
        return Some(last_index.saturating_add(1));
    }
    let offset = (previous_index - base_index - 1) as usize;
    let local_term = log[offset].term;
    if local_term == previous_term {
        return None;
    }
    // Retained log terms are nondecreasing. Search up to the mismatched entry.
    let first = log[..offset].partition_point(|entry| entry.term < local_term);
    Some(base_index + first as u64 + 1)
}

fn log_is_up_to_date(core: &Core, candidate_index: u64, candidate_term: u64) -> bool {
    let local_index = last_log_index(core.base_index, &core.log);
    let local_term = term_at(core.base_index, core.base_term, &core.log, local_index).unwrap_or(0);
    (candidate_term, candidate_index) >= (local_term, local_index)
}

#[cfg(test)]
fn encode_snapshot(
    last_included_index: u64,
    last_included_term: u64,
    entries: Vec<(Vec<u8>, Vec<u8>)>,
) -> io::Result<Snapshot> {
    encode_snapshot_with_sessions(
        last_included_index,
        last_included_term,
        entries,
        &Sessions::new(),
        None,
    )
}

fn snapshot_row_budget(
    byte_limit: usize,
    sessions: &Sessions,
    membership: Option<&Membership>,
) -> io::Result<usize> {
    let session_bytes = if membership.is_some() || !sessions.is_empty() {
        8 + sessions.len() * SESSION_BYTES
    } else {
        0
    };
    let membership_bytes = membership.map_or(0, |config| {
        12 + configuration_size(&config.voters, config.outgoing.as_ref())
    });
    byte_limit
        .checked_sub(MIN_SNAPSHOT_BYTES + session_bytes + membership_bytes)
        .ok_or_else(snapshot_size_error)
}

fn snapshot_size_error() -> io::Error {
    io::Error::new(
        io::ErrorKind::OutOfMemory,
        "Raft snapshot exceeds the configured size limit",
    )
}

#[cfg(test)]
fn encode_snapshot_with_sessions(
    last_included_index: u64,
    last_included_term: u64,
    entries: Vec<(Vec<u8>, Vec<u8>)>,
    sessions: &Sessions,
    membership: Option<&Membership>,
) -> io::Result<Snapshot> {
    let mut output = io::Cursor::new(Vec::new());
    write_snapshot(
        &mut output,
        (last_included_index, last_included_term),
        sessions,
        membership,
        MAX_SNAPSHOT_BYTES,
        |write_row| {
            entries
                .iter()
                .try_for_each(|(key, value)| write_row(key, value))
        },
    )?;
    Ok(Snapshot {
        last_included_index,
        last_included_term,
        entries,
        sessions: sessions.clone(),
        membership: membership.cloned(),
        bytes: output.into_inner(),
    })
}

type SnapshotRowWriter<'a> = dyn FnMut(&[u8], &[u8]) -> io::Result<()> + 'a;

fn write_snapshot(
    output: &mut (impl Read + Write + Seek),
    (last_included_index, last_included_term): (u64, u64),
    sessions: &Sessions,
    membership: Option<&Membership>,
    byte_limit: usize,
    visit_rows: impl FnOnce(&mut SnapshotRowWriter<'_>) -> io::Result<()>,
) -> io::Result<()> {
    if last_included_index == 0 || last_included_term == 0 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Raft snapshot index and term must be non-zero",
        ));
    }
    if sessions.len() > MAX_SESSIONS {
        return Err(invalid("too many client sessions to encode"));
    }
    if membership.is_some_and(|config| config.index == 0 || config.index > last_included_index) {
        return Err(invalid(
            "Raft snapshot configuration index is outside its committed prefix",
        ));
    }
    let mut remaining = snapshot_row_budget(byte_limit, sessions, membership)?;
    let mut writer = BufWriter::with_capacity(64 * 1024, &mut *output);
    let include_sessions = membership.is_some() || !sessions.is_empty();
    writer.write_all(if membership.is_some() {
        MEMBERSHIP_SNAPSHOT_MAGIC
    } else if sessions.is_empty() {
        SNAPSHOT_MAGIC
    } else {
        SESSION_SNAPSHOT_MAGIC
    })?;
    writer.write_all(&last_included_index.to_be_bytes())?;
    writer.write_all(&last_included_term.to_be_bytes())?;
    writer.write_all(&0u64.to_be_bytes())?;
    let mut count = 0u64;
    let mut previous_key = Vec::new();
    visit_rows(&mut |key, value| {
        if count == MAX_SNAPSHOT_ENTRIES as u64 {
            return Err(io::Error::new(
                io::ErrorKind::OutOfMemory,
                "Raft snapshot exceeds the configured key-count limit",
            ));
        }
        if key.is_empty() || previous_key.as_slice() >= key {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "snapshot keys must be non-empty, strictly sorted, and unique",
            ));
        }
        if 17usize
            .checked_add(key.len())
            .and_then(|size| size.checked_add(value.len()))
            .is_none_or(|size| size > MAX_RECORD_BYTES)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "snapshot record exceeds the storage record limit",
            ));
        }
        remaining = remaining
            .checked_sub(8 + key.len() + value.len())
            .ok_or_else(snapshot_size_error)?;
        write_snapshot_field(&mut writer, key)?;
        write_snapshot_field(&mut writer, value)?;
        previous_key.clear();
        previous_key.extend_from_slice(key);
        count += 1;
        Ok(())
    })?;
    if let Some(config) = membership {
        writer.write_all(&config.index.to_be_bytes())?;
        write_snapshot_field(
            &mut writer,
            &encode_configuration(&config.voters, config.outgoing.as_ref()),
        )?;
    }
    if include_sessions {
        writer.write_all(&(sessions.len() as u64).to_be_bytes())?;
        for (&id, session) in sessions {
            writer.write_all(&id.to_be_bytes())?;
            writer.write_all(&session.sequence.to_be_bytes())?;
            writer.write_all(&session.index.to_be_bytes())?;
            writer.write_all(&session.digest)?;
        }
    }
    // The count is known only after visiting the merge. Include the final header
    // in the checksum by reading the staged bytes back in bounded chunks.
    let payload_len = writer.stream_position()?;
    writer.seek(SeekFrom::Start(SNAPSHOT_PREFIX_BYTES as u64))?;
    writer.write_all(&count.to_be_bytes())?;
    writer.flush()?;
    drop(writer);
    output.rewind()?;
    let checksum = read_snapshot_checksum(output, payload_len)?;
    output.write_all(&checksum.to_be_bytes())
}

fn write_snapshot_field(writer: &mut impl Write, bytes: &[u8]) -> io::Result<()> {
    let len = u32::try_from(bytes.len()).map_err(|_| invalid("snapshot field is too large"))?;
    writer.write_all(&len.to_be_bytes())?;
    writer.write_all(bytes)
}

fn snapshot_base(bytes: &[u8]) -> io::Result<(u64, u64)> {
    if bytes.len() < SNAPSHOT_PREFIX_BYTES
        || (&bytes[..8] != SNAPSHOT_MAGIC
            && &bytes[..8] != SESSION_SNAPSHOT_MAGIC
            && &bytes[..8] != MEMBERSHIP_SNAPSHOT_MAGIC)
    {
        return Err(invalid("invalid Raft snapshot header"));
    }
    let index = u64::from_be_bytes(bytes[8..16].try_into().unwrap());
    let term = u64::from_be_bytes(bytes[16..24].try_into().unwrap());
    if index == 0 || term == 0 {
        return Err(invalid("Raft snapshot has an invalid base index or term"));
    }
    Ok((index, term))
}

struct SnapshotSource {
    file: File,
    len: u64,
}

impl SnapshotSource {
    fn open(path: &Path, index: u64, term: u64) -> io::Result<Self> {
        let mut file = File::open(path)?;
        let len = file.metadata()?.len();
        if !(MIN_SNAPSHOT_BYTES as u64..=MAX_SNAPSHOT_BYTES as u64).contains(&len) {
            return Err(invalid("invalid or oversized Raft snapshot"));
        }
        let mut prefix = [0; SNAPSHOT_PREFIX_BYTES];
        file.read_exact(&mut prefix)?;
        if snapshot_base(&prefix)? != (index, term) {
            return Err(invalid("Raft snapshot metadata changed during replication"));
        }
        // The open file retains this generation if publication replaces the path.
        file.rewind()?;
        Ok(Self { file, len })
    }

    fn validate_checksum(&mut self) -> io::Result<()> {
        let checksum = read_snapshot_checksum(&mut self.file, self.len - 4)?;
        let mut trailer = [0; 4];
        self.file.read_exact(&mut trailer)?;
        if checksum != u32::from_be_bytes(trailer) {
            return Err(invalid("Raft snapshot checksum mismatch"));
        }
        Ok(())
    }
}

fn read_snapshot_checksum(reader: &mut impl Read, mut len: u64) -> io::Result<u32> {
    let mut checksum = Crc32::new();
    let mut buffer = [0; 64 * 1024];
    while len != 0 {
        let count = len.min(buffer.len() as u64) as usize;
        reader.read_exact(&mut buffer[..count])?;
        checksum.update(&buffer[..count]);
        len -= count as u64;
    }
    Ok(checksum.finish())
}

#[cfg(test)]
fn decode_snapshot(bytes: Vec<u8>) -> io::Result<Snapshot> {
    let mut reader = SnapshotReader::new(io::Cursor::new(&bytes), bytes.len() as u64)?;
    let entries = reader.rows()?.collect::<io::Result<_>>()?;
    Ok(Snapshot {
        last_included_index: reader.last_included_index,
        last_included_term: reader.last_included_term,
        entries,
        sessions: reader.sessions,
        membership: reader.membership,
        bytes,
    })
}

fn discard_interrupted_snapshot_staging(directory: &Path) -> io::Result<()> {
    for name in [
        "raft.snapshot.installing",
        "raft.snapshot.single",
        "raft.snapshot.tmp",
    ] {
        match fs::remove_file(directory.join(name)) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

struct StagedSnapshot {
    path: PathBuf,
}

struct SnapshotInstallActivity<'a>(&'a AtomicBool);

impl<'a> SnapshotInstallActivity<'a> {
    fn try_begin(active: &'a AtomicBool) -> Option<Self> {
        active
            .compare_exchange(false, true, Ordering::AcqRel, Ordering::Acquire)
            .ok()
            .map(|_| Self(active))
    }
}

impl Drop for SnapshotInstallActivity<'_> {
    fn drop(&mut self) {
        self.0.store(false, Ordering::Release);
    }
}

impl StagedSnapshot {
    #[cfg(test)]
    fn write(directory: &Path, snapshot: &Snapshot) -> io::Result<Self> {
        Self::create(directory.join("raft.snapshot.tmp"), |file| {
            file.write_all(&snapshot.bytes)
        })
    }

    fn create(path: PathBuf, write: impl FnOnce(&mut File) -> io::Result<()>) -> io::Result<Self> {
        let mut file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&path)?;
        let staged = Self { path };
        let result = write(&mut file).and_then(|()| file.sync_all());
        drop(file);
        result?;
        Ok(staged)
    }

    fn from_store(
        directory: &Path,
        base: (u64, u64),
        store: &Store,
        sessions: &Sessions,
        membership: Option<&Membership>,
        byte_limit: usize,
    ) -> io::Result<Self> {
        Self::create(directory.join("raft.snapshot.tmp"), |file| {
            write_snapshot(file, base, sessions, membership, byte_limit, |write_row| {
                store.visit_range(b"", None, |key, value| {
                    write_row(&key, &value)?;
                    Ok(true)
                })
            })
        })
    }
}

impl Drop for StagedSnapshot {
    fn drop(&mut self) {
        let _ = fs::remove_file(&self.path);
    }
}

struct ProposalRequest {
    command: Command,
    response: Sender<io::Result<u64>>,
}

enum ProposalEvent {
    Write(ProposalRequest),
    WakeForApply,
}

#[derive(Clone, Copy, PartialEq, Eq)]
struct ReadLeader {
    id: u64,
    term: u64,
}

struct ReadIndexRequest {
    leader: ReadLeader,
    deadline: Instant,
    response: SyncSender<io::Result<u64>>,
}

struct ReadIndexConnection {
    leader: ReadLeader,
    stream: TcpStream,
}

#[derive(Default)]
struct AppliedState {
    sessions: Sessions,
    // Only the proposal worker registers a batch. A reader can apply that
    // batch first, so keep its results under the same lock as application.
    pending: Option<PendingOutcomes>,
}

struct PendingOutcomes {
    term: u64,
    first_index: u64,
    outcomes: Vec<Option<Outcome>>,
}

impl PendingOutcomes {
    fn record(&mut self, term: u64, index: u64, outcome: Outcome) {
        if term == self.term
            && let Some(offset) = index.checked_sub(self.first_index)
            && let Ok(offset) = usize::try_from(offset)
            && let Some(slot) = self.outcomes.get_mut(offset)
        {
            *slot = Some(outcome);
        }
    }
}

struct CommitResult {
    first_index: u64,
    outcomes: Vec<Option<Outcome>>,
}

impl RaftPersistence {
    fn open(directory: &Path) -> io::Result<OpenRaftResult> {
        let meta_path = directory.join("raft.meta");
        let log_path = directory.join("raft.log");
        let legacy_path = directory.join("raft.state");
        let snapshot = SnapshotReader::open(&directory.join("raft.snapshot"))?;
        let (term, vote, entries, legacy_migration) =
            if !meta_path.exists() && !log_path.exists() && legacy_path.exists() {
                let (term, vote, entries) = load_state(&legacy_path)?;
                (term, vote, entries, true)
            } else if meta_path.exists() && log_path.exists() {
                let (term, vote) = load_meta(&meta_path)?;
                let (mut base_index, mut base_term, mut entries, mut offsets) =
                    read_log(&log_path)?;
                if entries.last().is_some_and(|entry| entry.term > term) {
                    return Err(invalid("Raft log contains an entry newer than raft.meta"));
                }
                match &snapshot {
                    Some(snapshot) if snapshot.last_included_index < base_index => {
                        return Err(invalid("Raft journal starts after its durable snapshot"));
                    }
                    Some(snapshot) if snapshot.last_included_index == base_index => {
                        if snapshot.last_included_term != base_term {
                            return Err(invalid(
                                "Raft snapshot term does not match the journal base",
                            ));
                        }
                    }
                    Some(snapshot) => {
                        let trim = snapshot.last_included_index - base_index;
                        let trim = usize::try_from(trim).unwrap_or(usize::MAX);
                        let suffix_matches = trim > 0
                            && trim <= entries.len()
                            && entries[trim - 1].term == snapshot.last_included_term;
                        if suffix_matches {
                            entries.drain(..trim);
                        } else {
                            // Snapshot publication precedes journal replacement.
                            // A crash in that window can leave a shorter or
                            // conflicting old suffix; the snapshot is the
                            // durable state-machine authority in that case.
                            entries.clear();
                        }
                        base_index = snapshot.last_included_index;
                        base_term = snapshot.last_included_term;
                        offsets = rewrite_log_file(directory, base_index, base_term, &entries)?;
                    }
                    None if base_index != 0 || base_term != 0 => {
                        return Err(invalid("Raft journal is compacted without a snapshot"));
                    }
                    None => {}
                }
                if base_term > term {
                    return Err(invalid("Raft journal base is newer than raft.meta"));
                }
                let mut persistence =
                    Self::open_files(directory, term, vote, base_index, base_term, offsets)?;
                persistence.failure = None;
                return Ok((
                    persistence,
                    term,
                    vote,
                    base_index,
                    base_term,
                    entries,
                    snapshot,
                ));
            } else if !meta_path.exists() && log_path.exists() && legacy_path.exists() {
                let (term, vote, entries) = load_state(&legacy_path)?;
                (term, vote, entries, true)
            } else if !meta_path.exists() && log_path.exists() {
                let (base_index, base_term, entries, _offsets) = read_log(&log_path)?;
                if !entries.is_empty() || base_index != 0 || base_term != 0 {
                    return Err(invalid("raft.meta is missing for a non-empty Raft log"));
                }
                (0, None, entries, false)
            } else if meta_path.exists() || log_path.exists() {
                return Err(invalid("Raft metadata and log files must both exist"));
            } else {
                (0, None, Vec::new(), false)
            };

        if snapshot.is_some() {
            return Err(invalid(
                "Raft snapshot exists without its metadata and journal",
            ));
        }
        let mut persistence = Self::create(directory, term, vote, &entries)?;
        if legacy_migration {
            fs::remove_file(&legacy_path)?;
            File::open(directory)?.sync_all()?;
        }
        persistence.log_file.seek(SeekFrom::End(0))?;
        debug_assert_eq!(persistence.log_offsets.len(), entries.len() + 1);
        Ok((persistence, term, vote, 0, 0, entries, None))
    }

    fn create(
        directory: &Path,
        term: u64,
        vote: Option<u64>,
        entries: &[LogEntry],
    ) -> io::Result<Self> {
        let log_path = directory.join("raft.log");
        let temporary = directory.join("raft.log.tmp");
        let offsets = write_log_file(&temporary, 0, 0, entries)?;
        fs::rename(&temporary, &log_path)?;
        File::open(directory)?.sync_all()?;
        write_meta(directory, term, vote)?;
        let mut persistence = Self::open_files(directory, term, vote, 0, 0, offsets)?;
        persistence.log_file.seek(SeekFrom::End(0))?;
        Ok(persistence)
    }

    fn open_files(
        directory: &Path,
        current_term: u64,
        voted_for: Option<u64>,
        base_index: u64,
        base_term: u64,
        log_offsets: Vec<u64>,
    ) -> io::Result<Self> {
        let mut log_file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(directory.join("raft.log"))?;
        log_file.seek(SeekFrom::End(0))?;
        Ok(Self {
            directory: directory.to_owned(),
            log_file,
            log_offsets,
            base_index,
            base_term,
            current_term,
            voted_for,
            failure: None,
            log_syncs: 0,
            log_entries_synced: 0,
        })
    }

    fn persist(
        &mut self,
        term: u64,
        vote: Option<u64>,
        entries: &[LogEntry],
        rewrite_from: Option<usize>,
    ) -> io::Result<()> {
        if let Some(failure) = &self.failure {
            return Err(io::Error::other(format!(
                "Raft persistence is failed: {failure}"
            )));
        }
        if let Some(index) = rewrite_from
            && index > entries.len()
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Raft log rewrite index exceeds the log length",
            ));
        }

        if term != self.current_term || vote != self.voted_for {
            if let Err(error) = write_meta(&self.directory, term, vote) {
                self.failure = Some(format!("Raft term or vote could not be persisted: {error}"));
                return Err(error);
            }
            self.current_term = term;
            self.voted_for = vote;
        }

        if let Some(index) = rewrite_from {
            if let Err(error) = self.rewrite_log(entries, index) {
                self.failure = Some(format!("Raft journal replacement failed: {error}"));
                return Err(error);
            }
        } else {
            let persisted = self.log_offsets.len() - 1;
            if entries.len() < persisted {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "Raft log shortened without a rewrite boundary",
                ));
            }
            self.append_log(&entries[persisted..])?;
        }
        Ok(())
    }

    fn append_log(&mut self, entries: &[LogEntry]) -> io::Result<()> {
        if entries.is_empty() {
            return Ok(());
        }
        let old_len = *self.log_offsets.last().unwrap_or(&LOG_HEADER_BYTES);
        let mut new_offsets = Vec::with_capacity(entries.len());
        let result = (|| {
            self.log_file.seek(SeekFrom::Start(old_len))?;
            write_log_entries(&mut self.log_file, old_len, entries, &mut new_offsets)?;
            self.log_file.sync_data()
        })();
        if let Err(error) = result {
            let rollback = self
                .log_file
                .set_len(old_len)
                .and_then(|()| self.log_file.sync_data())
                .and_then(|()| self.log_file.seek(SeekFrom::End(0)).map(|_| ()));
            if let Err(rollback_error) = rollback {
                self.failure = Some(rollback_error.to_string());
                return Err(io::Error::other(format!(
                    "Raft log append failed ({error}) and rollback failed ({rollback_error})"
                )));
            }
            return Err(error);
        }
        self.log_offsets.extend(new_offsets);
        self.log_syncs += 1;
        self.log_entries_synced += entries.len() as u64;
        Ok(())
    }

    fn rewrite_log(&mut self, entries: &[LogEntry], from: usize) -> io::Result<()> {
        if from > self.log_offsets.len() - 1 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Raft log rewrite boundary exceeds the persisted log",
            ));
        }
        let temporary = self.directory.join("raft.log.tmp");
        let offsets = write_log_file(&temporary, self.base_index, self.base_term, entries)?;
        fs::rename(&temporary, self.directory.join("raft.log"))?;
        File::open(&self.directory)?.sync_all()?;
        self.log_file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(self.directory.join("raft.log"))?;
        self.log_file.seek(SeekFrom::End(0))?;
        self.log_offsets = offsets;
        self.log_syncs += 1;
        self.log_entries_synced += entries.len() as u64;
        Ok(())
    }

    #[cfg(test)]
    fn persist_snapshot(&mut self, snapshot: &Snapshot, suffix: &[LogEntry]) -> io::Result<()> {
        let staged = StagedSnapshot::write(&self.directory, snapshot)?;
        self.persist_staged_snapshot(
            (snapshot.last_included_index, snapshot.last_included_term),
            suffix,
            &staged.path,
        )
    }

    fn persist_staged_snapshot(
        &mut self,
        (base_index, base_term): (u64, u64),
        suffix: &[LogEntry],
        staged_path: &Path,
    ) -> io::Result<()> {
        if base_index <= self.base_index {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Raft snapshot must advance the journal base",
            ));
        }
        let snapshot_path = self.directory.join("raft.snapshot");
        fs::rename(staged_path, &snapshot_path)?;
        File::open(&self.directory)?.sync_all()?;

        if let Err(error) = self.rewrite_log_with_base(base_index, base_term, suffix) {
            self.failure = Some(error.to_string());
            return Err(error);
        }
        Ok(())
    }

    fn rewrite_log_with_base(
        &mut self,
        base_index: u64,
        base_term: u64,
        entries: &[LogEntry],
    ) -> io::Result<()> {
        let temporary = self.directory.join("raft.log.tmp");
        let offsets = write_log_file(&temporary, base_index, base_term, entries)?;
        fs::rename(&temporary, self.directory.join("raft.log"))?;
        File::open(&self.directory)?.sync_all()?;
        self.log_file = OpenOptions::new()
            .read(true)
            .write(true)
            .open(self.directory.join("raft.log"))?;
        self.log_file.seek(SeekFrom::End(0))?;
        self.log_offsets = offsets;
        self.base_index = base_index;
        self.base_term = base_term;
        self.log_syncs += 1;
        self.log_entries_synced += entries.len() as u64;
        Ok(())
    }
}

#[derive(Default)]
struct Replication {
    progress: Mutex<ReplicationProgress>,
    requested: Condvar,
    changed: Condvar,
    applied: Condvar,
    forwarded_read_requests: AtomicU64,
    read_index_rpcs: AtomicU64,
}

#[derive(Default)]
struct ReplicationProgress {
    generation: u64,
    acknowledged: BTreeMap<u64, (u64, u64)>, // peer -> (term, generation)
}

#[derive(Debug, Eq, PartialEq)]
enum ReplicationResult {
    NoAcknowledgement,
    Acknowledged { continue_catch_up: bool },
}

impl ReplicationProgress {
    fn confirmed_since(&self, peer: u64, term: u64, generation: u64) -> bool {
        self.acknowledged
            .get(&peer)
            .is_some_and(|&(reply_term, seen)| reply_term == term && seen >= generation)
    }
}

impl Replication {
    fn request(&self) -> u64 {
        let mut progress = self.progress.lock().unwrap_or_else(|p| p.into_inner());
        progress.generation += 1;
        self.requested.notify_all();
        progress.generation
    }
}

struct ConnectionPool {
    workers: usize,
    active: AtomicU64,
    rejected: AtomicU64,
}

fn bind_listener(address: &str) -> io::Result<TcpListener> {
    TcpListener::bind(address).map_err(|error| {
        io::Error::new(error.kind(), format!("bind listener at {address}: {error}"))
    })
}

fn bind_listeners(
    client: &str,
    peer: Option<&str>,
) -> io::Result<(TcpListener, Option<TcpListener>)> {
    Ok((bind_listener(client)?, peer.map(bind_listener).transpose()?))
}

impl ConnectionPool {
    fn new(workers: usize) -> Self {
        Self {
            workers,
            active: AtomicU64::new(0),
            rejected: AtomicU64::new(0),
        }
    }
}

pub struct RaftNode {
    id: u64,
    listen: String,
    peers: BTreeMap<u64, String>,
    peer_connections: BTreeMap<u64, Mutex<Option<TcpStream>>>,
    pre_vote: bool,
    read_index_sender: Option<SyncSender<ReadIndexRequest>>,
    data_dir: PathBuf,
    store: Store,
    persistence: Mutex<RaftPersistence>,
    core: Mutex<Core>,
    proposal_sender: SyncSender<ProposalEvent>,
    apply: Mutex<AppliedState>,
    replication: Replication,
    snapshot_installing: AtomicBool,
    fatal_error: Mutex<Option<String>>,
    snapshot_retry_at: AtomicU64,
    incoming_snapshot: Mutex<Option<IncomingSnapshot>>,
    single_snapshot_receive: Mutex<()>,
    client_pool: ConnectionPool,
    peer_pool: Option<ConnectionPool>,
    _directory_lock: DirectoryLock,
}

impl RaftNode {
    pub fn start(config: NodeConfig) -> io::Result<Arc<Self>> {
        Self::start_configured(config, None, None, bind_listeners)
    }

    pub fn start_with_voters(config: NodeConfig, voters: Vec<u64>) -> io::Result<Arc<Self>> {
        Self::start_configured(config, Some(Voters::new(voters)?), None, bind_listeners)
    }

    pub fn start_with_peer_listener(
        config: NodeConfig,
        voters: Option<Vec<u64>>,
        peer_listen: String,
    ) -> io::Result<Arc<Self>> {
        Self::start_configured(
            config,
            voters.map(Voters::new).transpose()?,
            Some(peer_listen),
            bind_listeners,
        )
    }

    /// Starts the node on already listening, blocking TCP sockets.
    pub fn start_on_listeners(
        mut config: NodeConfig,
        voters: Option<Vec<u64>>,
        listener: TcpListener,
        peer_listener: Option<TcpListener>,
    ) -> io::Result<Arc<Self>> {
        config.listen = listener.local_addr()?.to_string();
        let peer_listen = peer_listener
            .as_ref()
            .map(|socket| socket.local_addr().map(|address| address.to_string()))
            .transpose()?;
        if peer_listen.as_ref() == Some(&config.listen) {
            return Err(invalid(
                "client and peer listeners must have distinct addresses",
            ));
        }
        Self::start_configured(
            config,
            voters.map(Voters::new).transpose()?,
            peer_listen,
            move |_, _| Ok((listener, peer_listener)),
        )
    }

    fn start_configured(
        config: NodeConfig,
        supplied: Option<Voters>,
        peer_listen: Option<String>,
        open_listeners: impl FnOnce(
            &str,
            Option<&str>,
        ) -> io::Result<(TcpListener, Option<TcpListener>)>,
    ) -> io::Result<Arc<Self>> {
        let connection_workers =
            connection_worker_count("KVRAFT_CONNECTION_WORKERS", DEFAULT_CONNECTION_WORKERS)?;
        let peer_workers = peer_listen
            .as_ref()
            .map(|_| {
                // A peer may have a persistent replication socket and an election RPC.
                let default = config
                    .peers
                    .len()
                    .saturating_mul(2)
                    .saturating_add(2)
                    .clamp(4, MAX_CONNECTION_WORKERS);
                connection_worker_count("KVRAFT_PEER_CONNECTION_WORKERS", default)
            })
            .transpose()?;
        if config.id == u64::MAX || config.peers.contains_key(&config.id) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "node ID is reserved or the peer list contains this node ID",
            ));
        }
        if config.peers.keys().any(|peer_id| *peer_id == u64::MAX)
            || config.peers.values().any(String::is_empty)
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "peer IDs must not be reserved and peer addresses must not be empty",
            ));
        }
        let peer_addresses: BTreeSet<&String> = config.peers.values().collect();
        if peer_addresses.len() != config.peers.len()
            || config
                .peers
                .values()
                .any(|address| address == &config.listen || peer_listen.as_ref() == Some(address))
        {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "peer addresses must be unique and must not point to this node",
            ));
        }
        let known = |id| id == config.id || config.peers.contains_key(&id);
        if supplied
            .as_ref()
            .is_some_and(|voters| voters.ids().iter().any(|&id| !known(id)))
        {
            return Err(invalid(
                "bootstrap voters must be present in the configured peer registry",
            ));
        }
        let (listener, peer_listener) = open_listeners(&config.listen, peer_listen.as_deref())?;
        let directory_lock = DirectoryLock::acquire(&config.data_dir)?;
        let implicit_voters =
            || Voters::new(config.peers.keys().copied().chain([config.id]).collect());
        if let Some(voters) = &supplied
            && !config.data_dir.join("raft.bootstrap").try_exists()?
            && ["raft.meta", "raft.log", "raft.state", "raft.snapshot"]
                .iter()
                .any(|name| config.data_dir.join(name).exists())
            && *voters != implicit_voters()?
        {
            return Err(invalid(
                "open the legacy cluster with its existing voter set before changing membership",
            ));
        }
        let bootstrap = load_or_create_bootstrap(&config.data_dir, supplied, implicit_voters)?;
        if bootstrap.ids().iter().any(|&id| !known(id)) {
            return Err(invalid(
                "a stored bootstrap voter has no configured address",
            ));
        }
        discard_interrupted_snapshot_staging(&config.data_dir)?;
        let (persistence, current_term, voted_for, base_index, base_term, log, snapshot) =
            RaftPersistence::open(&config.data_dir)?;
        let base_membership = snapshot
            .as_ref()
            .and_then(|snapshot| snapshot.membership.clone())
            .unwrap_or_else(|| Membership::stable(0, bootstrap));
        check_addresses(
            &base_membership.voters,
            base_membership.outgoing.as_ref(),
            known,
        )?;
        let membership =
            validate_membership_suffix(base_membership.clone(), base_index, &log, known)?;
        let store = Store::open(config.data_dir.join("kv"), config.store_options)?;
        let mut sessions = Sessions::new();
        let last_applied = if let Some(mut snapshot) = snapshot {
            store.replace_with_snapshot_rows(snapshot.rows()?)?;
            sessions = snapshot.sessions;
            snapshot.last_included_index
        } else {
            let checkpoint = load_applied_index(
                &config.data_dir,
                base_index,
                last_log_index(base_index, &log),
            )?;
            // The store already contains the effects through this checkpoint.
            // Recover only session metadata for those entries, then let Raft
            // apply the uncheckpointed suffix in order.
            let mut changes = SessionChanges::default();
            for (offset, entry) in log
                .iter()
                .take((checkpoint - base_index) as usize)
                .enumerate()
            {
                if let Command::Sequenced(request, mutation) = &entry.command {
                    changes.record(
                        &sessions,
                        *request,
                        mutation,
                        base_index + offset as u64 + 1,
                    );
                }
            }
            changes.publish(&mut sessions);
            checkpoint
        };
        let id = config.id;
        let peer_connections = config
            .peers
            .keys()
            .map(|peer_id| (*peer_id, Mutex::new(None)))
            .collect();
        let (proposal_sender, proposal_receiver) = mpsc::sync_channel(PROPOSAL_QUEUE_CAPACITY);
        let (read_index_sender, read_index_receiver) =
            if std::env::var("KVRAFT_FOLLOWER_READS").is_ok_and(|value| value == "1") {
                let (send, recv) = mpsc::sync_channel(READ_INDEX_QUEUE_CAPACITY);
                (Some(send), Some(recv))
            } else {
                (None, None)
            };
        let node = Arc::new(Self {
            id,
            listen: config.listen,
            peers: config.peers,
            peer_connections,
            pre_vote: std::env::var("KVRAFT_PRE_VOTE").is_ok_and(|value| value == "1"),
            read_index_sender,
            data_dir: config.data_dir,
            store,
            persistence: Mutex::new(persistence),
            core: Mutex::new(Core {
                current_term,
                voted_for,
                base_index,
                base_term,
                log,
                role: Role::Follower,
                leader_id: None,
                commit_index: base_index,
                last_applied,
                next_index: BTreeMap::new(),
                match_index: BTreeMap::new(),
                election_deadline: Instant::now() + election_timeout(id),
                leader_activity: None,
                outgoing_transfer: None,
                transfer_election: None,
                membership,
                base_membership,
            }),
            proposal_sender,
            apply: Mutex::new(AppliedState {
                sessions,
                pending: None,
            }),
            replication: Replication::default(),
            snapshot_installing: AtomicBool::new(false),
            fatal_error: Mutex::new(None),
            snapshot_retry_at: AtomicU64::new(0),
            incoming_snapshot: Mutex::new(None),
            single_snapshot_receive: Mutex::new(()),
            client_pool: ConnectionPool::new(connection_workers),
            peer_pool: peer_workers.map(ConnectionPool::new),
            _directory_lock: directory_lock,
        });
        let listener_kind = if peer_listener.is_some() {
            RequestListener::Client
        } else {
            RequestListener::Shared
        };
        let activate_client = node.prepare_listener(listener, listener_kind)?;
        let activate_peer = peer_listener
            .map(|listener| node.prepare_listener(listener, RequestListener::Peer))
            .transpose()?;
        for (&peer_id, address) in &node.peers {
            let replica = Arc::clone(&node);
            let address = address.clone();
            thread::Builder::new()
                .name(format!("raft-peer-{id}-{peer_id}"))
                .spawn(move || replica.replicate_loop(peer_id, &address))?;
        }
        let ticker_node = Arc::clone(&node);
        thread::Builder::new()
            .name(format!("raft-ticker-{id}"))
            .spawn(move || ticker_node.tick_loop())?;
        let proposal_node = Arc::clone(&node);
        thread::Builder::new()
            .name(format!("raft-proposals-{id}"))
            .spawn(move || proposal_worker(proposal_node, proposal_receiver))?;
        if let Some(receiver) = read_index_receiver {
            let read_node = Arc::clone(&node);
            thread::Builder::new()
                .name(format!("raft-read-index-{id}"))
                .spawn(move || read_index_worker(read_node, receiver))?;
        }
        for listener in activate_peer.into_iter().chain([activate_client]) {
            listener
                .send(())
                .map_err(|_| io::Error::other("connection service stopped during startup"))?;
        }
        Ok(node)
    }

    pub fn id(&self) -> u64 {
        self.id
    }

    pub fn address(&self) -> &str {
        &self.listen
    }

    fn knows(&self, id: u64) -> bool {
        id == self.id || self.peers.contains_key(&id)
    }

    fn persist_state(
        &self,
        term: u64,
        vote: Option<u64>,
        log: &[LogEntry],
        rewrite_from: Option<usize>,
    ) -> io::Result<()> {
        self.ensure_available()?;
        let mut persistence = self
            .persistence
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let result = persistence.persist(term, vote, log, rewrite_from);
        if let Some(failure) = &persistence.failure {
            *self.fatal_error.lock().unwrap_or_else(|p| p.into_inner()) = Some(failure.clone());
        }
        result
    }

    fn ensure_available(&self) -> io::Result<()> {
        let failure = self.fatal_error.lock().unwrap_or_else(|p| p.into_inner());
        match failure.as_ref() {
            Some(failure) => Err(io::Error::other(format!(
                "node is unavailable after a persistence error: {failure}"
            ))),
            None => Ok(()),
        }
    }

    pub fn status(&self) -> String {
        let core = self
            .core
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let persistence = self
            .persistence
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let (snapshot_install_bytes, snapshot_install_total_bytes) = self
            .incoming_snapshot
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .as_ref()
            .map_or((0, 0), |snapshot| {
                (snapshot.next_offset, snapshot.total_bytes)
            });
        let snapshot_installing = self.snapshot_installing.load(Ordering::Acquire);
        let storage_stats = self.store.stats().ok();
        let maintenance = storage_stats
            .as_ref()
            .map_or_else(Default::default, |stats| stats.maintenance);
        let role = match core.role {
            Role::Follower => "follower",
            Role::Candidate => "candidate",
            Role::Leader => "leader",
        };
        format!(
            "node={} role={} term={} leader={} commit={} applied={} snapshot_index={} snapshot_install_bytes={} snapshot_install_total_bytes={} snapshot_installing={} connection_workers={} active_connections={} connection_rejections={} peer_connection_workers={} peer_active_connections={} peer_connection_rejections={} log_entries={} log_syncs={} log_entries_synced={} wal_syncs={} wal_records_synced={} wal_backend={} pre_vote={} follower_reads={} forwarded_read_requests={} read_index_rpcs={} flush_count={} flush_micros={} compaction_count={} compaction_micros={} compaction_input_bytes={} compaction_output_bytes={} voter={} voters={} outgoing_voters={} configuration_index={} configuration_committed={} transfer_target={}",
            self.id,
            role,
            core.current_term,
            core.leader_id
                .map_or_else(|| "unknown".to_owned(), |id| id.to_string()),
            core.commit_index,
            core.last_applied,
            core.base_index,
            snapshot_install_bytes,
            snapshot_install_total_bytes,
            snapshot_installing,
            self.client_pool.workers,
            self.client_pool.active.load(Ordering::Relaxed),
            self.client_pool.rejected.load(Ordering::Relaxed),
            self.peer_pool.as_ref().map_or(0, |pool| pool.workers),
            self.peer_pool
                .as_ref()
                .map_or(0, |pool| pool.active.load(Ordering::Relaxed)),
            self.peer_pool
                .as_ref()
                .map_or(0, |pool| pool.rejected.load(Ordering::Relaxed)),
            core.log.len(),
            persistence.log_syncs,
            persistence.log_entries_synced,
            storage_stats
                .as_ref()
                .map_or(0, |stats| stats.wal_write_syncs),
            storage_stats
                .as_ref()
                .map_or(0, |stats| stats.wal_records_synced),
            storage_stats
                .as_ref()
                .map_or("unknown", |stats| stats.wal_backend),
            self.pre_vote,
            self.read_index_sender.is_some(),
            self.replication
                .forwarded_read_requests
                .load(Ordering::Relaxed),
            self.replication.read_index_rpcs.load(Ordering::Relaxed),
            maintenance.flush_count,
            maintenance.flush_micros,
            maintenance.compaction_count,
            maintenance.compaction_micros,
            maintenance.compaction_input_bytes,
            maintenance.compaction_output_bytes,
            core.membership.contains(self.id),
            core.membership.voters,
            core.membership
                .outgoing
                .as_ref()
                .map_or_else(|| "-".to_owned(), ToString::to_string),
            core.membership.index,
            core.commit_index >= core.membership.index,
            core.transfer_target()
                .map_or_else(|| "-".to_owned(), |id| id.to_string())
        )
    }

    fn incoming_snapshot_is_active(&self) -> bool {
        let mut transfer = self
            .incoming_snapshot
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if transfer.as_ref().is_some_and(|snapshot| {
            snapshot.last_activity.elapsed() >= SNAPSHOT_TRANSFER_IDLE_TIMEOUT
        }) {
            drop(transfer.take());
            return false;
        }
        transfer.is_some()
    }

    fn listener_pool(&self, kind: RequestListener) -> &ConnectionPool {
        match kind {
            RequestListener::Shared | RequestListener::Client => &self.client_pool,
            RequestListener::Peer => self.peer_pool.as_ref().expect("peer listener configured"),
        }
    }

    fn prepare_listener(
        self: &Arc<Self>,
        listener: TcpListener,
        kind: RequestListener,
    ) -> io::Result<Sender<()>> {
        let (ready, started) = mpsc::sync_channel(0);
        let (activate, activation) = mpsc::channel();
        let node = Arc::clone(self);
        let plane = match kind {
            RequestListener::Shared => "shared",
            RequestListener::Client => "client",
            RequestListener::Peer => "peer",
        };
        thread::Builder::new()
            .name(format!("raft-{plane}-listener-{}", node.id))
            .spawn(move || node.serve(listener, kind, plane, ready, activation))?;
        started
            .recv()
            .map_err(|_| io::Error::other("connection service stopped during startup"))??;
        Ok(activate)
    }

    fn serve(
        self: Arc<Self>,
        listener: TcpListener,
        kind: RequestListener,
        plane: &'static str,
        ready: SyncSender<io::Result<()>>,
        activation: Receiver<()>,
    ) {
        let (connection_sender, connection_receiver) =
            mpsc::sync_channel::<TcpStream>(CONNECTION_QUEUE_CAPACITY);
        let connection_receiver = Arc::new(Mutex::new(connection_receiver));
        let pool = self.listener_pool(kind);
        for worker in 0..pool.workers {
            let node = Arc::clone(&self);
            let receiver = Arc::clone(&connection_receiver);
            if let Err(error) = thread::Builder::new()
                .name(format!("raft-{plane}-worker-{}-{worker}", self.id))
                .spawn(move || {
                    loop {
                        let stream = receiver.lock().unwrap_or_else(|p| p.into_inner()).recv();
                        match stream {
                            Ok(stream) => {
                                let pool = node.listener_pool(kind);
                                pool.active.fetch_add(1, Ordering::Relaxed);
                                node.serve_connection(stream, kind, plane);
                                pool.active.fetch_sub(1, Ordering::Relaxed);
                            }
                            Err(_) => break,
                        }
                    }
                })
            {
                eprintln!(
                    "node {} could not start {plane} connection worker: {error}",
                    self.id
                );
                let _ = ready.send(Err(error));
                return;
            }
        }
        if ready.send(Ok(())).is_err() || activation.recv().is_err() {
            return;
        }

        for incoming in listener.incoming() {
            match incoming {
                Ok(stream) => match connection_sender.try_send(stream) {
                    Ok(()) => {}
                    Err(mpsc::TrySendError::Full(_)) => {
                        pool.rejected.fetch_add(1, Ordering::Relaxed);
                    }
                    Err(mpsc::TrySendError::Disconnected(_)) => {
                        eprintln!("node {} {plane} connection workers stopped", self.id);
                        break;
                    }
                },
                Err(error) => {
                    eprintln!("node {} {plane} accept error: {error}", self.id);
                    thread::sleep(Duration::from_millis(10));
                }
            }
        }
    }

    fn serve_connection(&self, mut stream: TcpStream, kind: RequestListener, plane: &str) {
        let _ = stream.set_nodelay(true);
        let _ = stream.set_read_timeout(Some(Duration::from_secs(3)));
        let _ = stream.set_write_timeout(Some(Duration::from_secs(3)));
        loop {
            let response = read_frame_for_listener(&mut stream, kind, |term, leader_id| {
                let _ = self.accept_snapshot_transfer_leader(term, leader_id);
            })
            .and_then(|frame| match frame {
                ReceivedFrame::Message(message) => Ok(self.handle_message(message)),
                ReceivedFrame::Snapshot(header) => {
                    self.receive_single_snapshot(header, &mut stream)
                }
            });
            let response = match response {
                Ok(response) => response,
                Err(error)
                    if matches!(
                        error.kind(),
                        io::ErrorKind::UnexpectedEof | io::ErrorKind::PermissionDenied
                    ) =>
                {
                    break;
                }
                Err(error) => {
                    eprintln!("node {} {plane} connection error: {error}", self.id);
                    break;
                }
            };
            if write_frame(&mut stream, &response).is_err() {
                break;
            }
        }
    }

    fn tick_loop(self: Arc<Self>) {
        loop {
            thread::sleep(Duration::from_millis(25));
            if self
                .fatal_error
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner())
                .is_some()
            {
                continue;
            }
            if self.snapshot_installing.load(Ordering::Acquire)
                || self.incoming_snapshot_is_active()
            {
                continue;
            }
            let now = Instant::now();
            let (start_election, relinquished_term, transfer) = {
                let mut core = self.core.lock().unwrap_or_else(|p| p.into_inner());
                let transfer = core
                    .transfer_election
                    .take()
                    .filter(|transfer| core.can_start_transfer_election(*transfer, self.id));
                if core.role != Role::Leader {
                    (
                        transfer.is_some()
                            || (now >= core.election_deadline && core.membership.contains(self.id)),
                        None,
                        transfer,
                    )
                } else if core
                    .leader_activity
                    .as_ref()
                    .is_some_and(|activity| activity.lost_majority(now, &core.membership, self.id))
                {
                    core.role = Role::Follower;
                    core.leader_id = None;
                    core.leader_activity = None;
                    core.election_deadline = now + election_timeout(self.id);
                    (false, Some(core.current_term), None)
                } else {
                    (false, None, None)
                }
            };
            if let Some(term) = relinquished_term {
                let _progress = self
                    .replication
                    .progress
                    .lock()
                    .unwrap_or_else(|p| p.into_inner());
                self.replication.changed.notify_all();
                eprintln!(
                    "node {} lost quorum and stepped down in term {term}",
                    self.id
                );
            }
            if start_election {
                self.start_election(transfer);
            }
        }
    }

    fn handle_message(&self, message: Message) -> Message {
        if let Err(error) = self.ensure_available() {
            let core = self
                .core
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            return match message {
                Message::Client(_) => Message::ClientResult(ClientResult::Error(error.to_string())),
                Message::RequestVote { .. } => Message::VoteResponse {
                    term: core.current_term,
                    granted: false,
                },
                Message::PreVote { .. } => Message::PreVoteResponse {
                    current_term: core.current_term,
                    granted: false,
                },
                Message::ReadIndex { .. } => Message::ReadIndexResponse {
                    term: core.current_term,
                    index: 0,
                },
                Message::TimeoutNow { .. } => Message::TimeoutNowResponse {
                    term: core.current_term,
                    accepted: false,
                },
                Message::AppendEntries { .. } => Message::AppendResponse {
                    term: core.current_term,
                    success: false,
                    match_index: 0,
                    conflict_index: core.base_index.saturating_add(1),
                },
                Message::InstallSnapshotBegin { .. }
                | Message::InstallSnapshotChunk { .. }
                | Message::InstallSnapshotFinish { .. } => Message::InstallSnapshotChunkResponse {
                    term: core.current_term,
                    success: false,
                    next_offset: 0,
                },
                _ => Message::ClientResult(ClientResult::Error(error.to_string())),
            };
        }
        match message {
            Message::Client(request) => self.handle_client(request),
            Message::ReadIndex { term, requester_id } => self.handle_read_index(term, requester_id),
            Message::TimeoutNow {
                term,
                leader_id,
                configuration_index,
                last_index,
                last_term,
            } => self.handle_timeout_now(TransferElection {
                term,
                leader: leader_id,
                configuration_index,
                last_index,
                last_term,
                expires: Instant::now() + Duration::from_millis(500),
            }),
            Message::PreVote {
                term,
                candidate_id,
                last_index,
                last_term,
            } => self.handle_pre_vote(term, candidate_id, last_index, last_term),
            Message::RequestVote {
                term,
                candidate_id,
                last_index,
                last_term,
            } => {
                let (term, granted) = self.handle_vote(term, candidate_id, last_index, last_term);
                Message::VoteResponse { term, granted }
            }
            Message::AppendEntries {
                term,
                leader_id,
                previous_index,
                previous_term,
                entries,
                leader_commit,
            } => {
                let (term, success, match_index, conflict_index) = self
                    .handle_append(
                        term,
                        leader_id,
                        previous_index,
                        previous_term,
                        entries,
                        leader_commit,
                    )
                    .unwrap_or_else(|error| {
                        eprintln!("node {} append error: {error}", self.id);
                        let core = self
                            .core
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        (
                            core.current_term,
                            false,
                            0,
                            last_log_index(core.base_index, &core.log).saturating_add(1),
                        )
                    });
                Message::AppendResponse {
                    term,
                    success,
                    match_index,
                    conflict_index,
                }
            }
            Message::InstallSnapshotBegin {
                term,
                leader_id,
                last_included_index,
                last_included_term,
                total_bytes,
            } => {
                let (term, success, next_offset) = self
                    .handle_install_snapshot_begin(
                        term,
                        leader_id,
                        last_included_index,
                        last_included_term,
                        total_bytes,
                    )
                    .unwrap_or_else(|error| {
                        eprintln!("node {} snapshot begin error: {error}", self.id);
                        let core = self.core.lock().unwrap_or_else(|p| p.into_inner());
                        (core.current_term, false, 0)
                    });
                Message::InstallSnapshotChunkResponse {
                    term,
                    success,
                    next_offset,
                }
            }
            Message::InstallSnapshotChunk {
                term,
                leader_id,
                last_included_index,
                offset,
                bytes,
            } => {
                let (term, success, next_offset) = self
                    .handle_install_snapshot_chunk(
                        term,
                        leader_id,
                        last_included_index,
                        offset,
                        bytes,
                    )
                    .unwrap_or_else(|error| {
                        eprintln!("node {} snapshot chunk error: {error}", self.id);
                        let core = self.core.lock().unwrap_or_else(|p| p.into_inner());
                        (core.current_term, false, 0)
                    });
                Message::InstallSnapshotChunkResponse {
                    term,
                    success,
                    next_offset,
                }
            }
            Message::InstallSnapshotFinish {
                term,
                leader_id,
                last_included_index,
                last_included_term,
            } => {
                let (term, success, next_offset) = self
                    .handle_install_snapshot_finish(
                        term,
                        leader_id,
                        last_included_index,
                        last_included_term,
                    )
                    .unwrap_or_else(|error| {
                        eprintln!("node {} snapshot finish error: {error}", self.id);
                        let core = self.core.lock().unwrap_or_else(|p| p.into_inner());
                        (core.current_term, false, 0)
                    });
                Message::InstallSnapshotChunkResponse {
                    term,
                    success,
                    next_offset,
                }
            }
            _ => {
                Message::ClientResult(ClientResult::Error("unexpected request message".to_owned()))
            }
        }
    }

    fn handle_client(&self, request: ClientRequest) -> Message {
        let result = match request {
            ClientRequest::Ping => Ok(ClientResult::Ok(self.status())),
            ClientRequest::Put(key, value) => {
                if key.is_empty() {
                    Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "keys must not be empty",
                    ))
                } else {
                    self.propose(Command::Put(key, value))
                        .map(|index| ClientResult::Ok(format!("committed index {index}")))
                }
            }
            ClientRequest::Delete(key) => {
                if key.is_empty() {
                    Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "keys must not be empty",
                    ))
                } else {
                    self.propose(Command::Delete(key))
                        .map(|index| ClientResult::Ok(format!("committed index {index}")))
                }
            }
            ClientRequest::Sequenced(request, mutation) => self
                .propose(Command::Sequenced(request, mutation))
                .map(|index| ClientResult::Ok(format!("committed index {index}"))),
            ClientRequest::Reconfigure {
                expected_index,
                voters,
            } => self
                .reconfigure(expected_index, voters)
                .map(ClientResult::Ok),
            ClientRequest::TransferLeadership(target) => {
                self.transfer_leadership(target).map(ClientResult::Ok)
            }
            ClientRequest::Get(key) => {
                if key.is_empty() {
                    Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "keys must not be empty",
                    ))
                } else {
                    self.client_read_barrier()
                        .and_then(|_| self.store.get(&key).map(ClientResult::Value))
                }
            }
            ClientRequest::Scan { start, end, limit } => {
                if limit > crate::protocol::MAX_SCAN_ROWS {
                    Err(io::Error::new(
                        io::ErrorKind::InvalidInput,
                        "scan limit exceeds 1000 rows",
                    ))
                } else {
                    self.client_read_barrier().and_then(|_| {
                        self.store
                            .scan_with_budget(
                                &start,
                                end.as_deref(),
                                limit as usize,
                                MAX_FRAME_BYTES - 5,
                            )
                            .map(ClientResult::Rows)
                    })
                }
            }
        };
        match result {
            Ok(response) => Message::ClientResult(response),
            Err(error) => Message::ClientResult(ClientResult::Error(error.to_string())),
        }
    }

    fn handle_pre_vote(
        &self,
        term: u64,
        candidate_id: u64,
        last_index: u64,
        last_term: u64,
    ) -> Message {
        let core = self.core.lock().unwrap_or_else(|p| p.into_inner());
        let recently_heard_leader =
            core.leader_id.is_some() && Instant::now() < core.election_deadline;
        let granted = self.ensure_available().is_ok()
            && self.peers.contains_key(&candidate_id)
            && core.membership.contains(self.id)
            && core.membership.contains(candidate_id)
            && core.role != Role::Leader
            && !recently_heard_leader
            && term > core.current_term
            && last_term < term
            && log_is_up_to_date(&core, last_index, last_term);
        Message::PreVoteResponse {
            current_term: core.current_term,
            granted,
        }
    }

    fn handle_vote(
        &self,
        term: u64,
        candidate_id: u64,
        candidate_last_index: u64,
        candidate_last_term: u64,
    ) -> (u64, bool) {
        let mut core = self
            .core
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if self.ensure_available().is_err()
            || !core.membership.contains(self.id)
            || !core.membership.contains(candidate_id)
        {
            return (core.current_term, false);
        }
        if term == 0 || term < core.current_term {
            return (core.current_term, false);
        }
        let old_term = core.current_term;
        let old_vote = core.voted_for;
        if term > old_term {
            eprintln!(
                "node {} observed RequestVote term {} from candidate {}",
                self.id, term, candidate_id
            );
        }
        let next_term = term.max(old_term);
        let mut next_vote = if term > old_term { None } else { old_vote };
        let candidate_is_up_to_date =
            log_is_up_to_date(&core, candidate_last_index, candidate_last_term);
        let available = next_vote.is_none() || next_vote == Some(candidate_id);
        let granted = available && candidate_is_up_to_date;
        if granted {
            next_vote = Some(candidate_id);
        }
        if (next_term != old_term || next_vote != old_vote)
            && let Err(error) = self.persist_state(next_term, next_vote, &core.log, None)
        {
            eprintln!("node {} could not persist vote: {error}", self.id);
            // Reserve the vote in memory without acknowledging it. This
            // prevents a second candidate from receiving a vote this term.
            core.current_term = next_term;
            core.voted_for = next_vote;
            core.role = Role::Follower;
            core.leader_id = None;
            if granted {
                core.election_deadline = Instant::now() + election_timeout(self.id);
            }
            return (core.current_term, false);
        }
        core.current_term = next_term;
        core.voted_for = next_vote;
        if term > old_term || granted {
            core.role = Role::Follower;
            core.leader_id = None;
        }
        if granted {
            core.election_deadline = Instant::now() + election_timeout(self.id);
        }
        (core.current_term, granted)
    }

    fn handle_append(
        &self,
        term: u64,
        leader_id: u64,
        previous_index: u64,
        previous_term: u64,
        entries: Vec<LogEntry>,
        leader_commit: u64,
    ) -> io::Result<(u64, bool, u64, u64)> {
        if leader_id == self.id || !self.peers.contains_key(&leader_id) {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "AppendEntries sender is not a configured peer",
            ));
        }
        let mut previous_entry_term = previous_term;
        for entry in &entries {
            validate_command(&entry.command)?;
            if entry.term == 0 || entry.term < previous_entry_term || entry.term > term {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidData,
                    "AppendEntries contains an invalid term sequence",
                ));
            }
            previous_entry_term = entry.term;
        }
        let mut core = self
            .core
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.ensure_available()?;
        if term == 0 || term < core.current_term {
            return Ok((
                core.current_term,
                false,
                0,
                last_log_index(core.base_index, &core.log).saturating_add(1),
            ));
        }
        let contains_configuration = entries
            .iter()
            .any(|entry| matches!(entry.command, Command::Configuration { .. }));
        if contains_configuration
            && term_at(core.base_index, core.base_term, &core.log, previous_index)
                == Some(previous_term)
        {
            validate_membership_suffix(
                core.membership_at(previous_index),
                previous_index,
                &entries,
                |id| self.knows(id),
            )?;
        }
        let old_term = core.current_term;
        let old_vote = core.voted_for;
        let term_changed = term > core.current_term;
        if term_changed {
            eprintln!(
                "node {} observed AppendEntries term {} from leader {}",
                self.id, term, leader_id
            );
            core.current_term = term;
            core.voted_for = None;
        }
        core.role = Role::Follower;
        core.leader_id = Some(leader_id);
        core.election_deadline = Instant::now() + election_timeout(self.id);
        if let Some(conflict) = append_conflict_index(
            core.base_index,
            core.base_term,
            &core.log,
            previous_index,
            previous_term,
        ) {
            if term_changed
                && let Err(error) =
                    self.persist_state(core.current_term, core.voted_for, &core.log, None)
            {
                core.current_term = term;
                core.voted_for = None;
                core.role = Role::Follower;
                core.leader_id = None;
                return Err(error);
            }
            return Ok((core.current_term, false, 0, conflict));
        }

        // Retransmitted entries overlap the local suffix and consume no extra slots.
        let prefix_len = (previous_index - core.base_index) as usize;
        if prefix_len.saturating_add(entries.len()) > MAX_LOG_ENTRIES {
            if term_changed
                && let Err(error) =
                    self.persist_state(core.current_term, core.voted_for, &core.log, None)
            {
                core.current_term = term;
                core.voted_for = None;
                core.leader_id = None;
                return Err(error);
            }
            return Err(io::Error::other(
                "Raft log reached the entry limit; snapshotting is required",
            ));
        }
        let original_log_length = core.log.len();
        let mut original_suffix: Option<(usize, Vec<LogEntry>)> = None;
        let mut rewrite_from = None;
        let mut changed = false;
        let matched = previous_index + entries.len() as u64;
        for (offset, incoming) in entries.into_iter().enumerate() {
            let index = previous_index + offset as u64 + 1;
            let local_last = last_log_index(core.base_index, &core.log);
            if index <= local_last {
                let local_offset = (index - core.base_index - 1) as usize;
                if core.log[local_offset].term != incoming.term {
                    let suffix = core.log.split_off(local_offset);
                    original_suffix = Some((local_offset, suffix));
                    rewrite_from = Some(local_offset);
                    core.log.push(incoming);
                    changed = true;
                }
            } else {
                core.log.push(incoming);
                changed = true;
            }
        }
        if (changed || term_changed)
            && let Err(error) =
                self.persist_state(core.current_term, core.voted_for, &core.log, rewrite_from)
        {
            if let Some((prefix_length, suffix)) = original_suffix {
                core.log.truncate(prefix_length);
                core.log.extend(suffix);
            } else {
                core.log.truncate(original_log_length);
            }
            core.current_term = if term_changed { term } else { old_term };
            core.voted_for = if term_changed { None } else { old_vote };
            core.role = Role::Follower;
            core.leader_id = None;
            return Err(error);
        }
        if changed && (contains_configuration || rewrite_from.is_some()) {
            core.refresh_membership();
        }
        let new_commit = leader_commit.min(matched);
        if new_commit > core.commit_index {
            let was_idle = core.last_applied == core.commit_index;
            core.commit_index = new_commit;
            if was_idle {
                // The worker checks for committed work before draining a full queue.
                let _ = self.proposal_sender.try_send(ProposalEvent::WakeForApply);
            }
        }
        // The journal is durable. Replaying the state machine on the RPC
        // thread would hold up the next heartbeat on this peer stream.
        Ok((core.current_term, true, matched, 0))
    }

    fn accept_snapshot_transfer_leader(
        &self,
        term: u64,
        leader_id: u64,
    ) -> io::Result<(u64, bool, u64)> {
        if leader_id == self.id || !self.peers.contains_key(&leader_id) {
            return Err(io::Error::new(
                io::ErrorKind::PermissionDenied,
                "snapshot transfer sender is not a configured peer",
            ));
        }
        if term == 0 {
            return Err(invalid("snapshot transfer term must be non-zero"));
        }
        let mut core = self.core.lock().unwrap_or_else(|p| p.into_inner());
        self.ensure_available()?;
        if term < core.current_term {
            return Ok((core.current_term, false, core.base_index));
        }
        if term > core.current_term {
            self.persist_state(term, None, &core.log, None)?;
            core.current_term = term;
            core.voted_for = None;
        }
        core.role = Role::Follower;
        core.leader_id = Some(leader_id);
        core.election_deadline = Instant::now() + election_timeout(self.id);
        Ok((core.current_term, true, core.base_index))
    }

    fn handle_install_snapshot_begin(
        &self,
        term: u64,
        leader_id: u64,
        last_included_index: u64,
        last_included_term: u64,
        total_bytes: u64,
    ) -> io::Result<(u64, bool, u64)> {
        let (current_term, success, _) = self.accept_snapshot_transfer_leader(term, leader_id)?;
        if !success {
            return Ok((current_term, false, 0));
        }
        if last_included_index == 0
            || last_included_term == 0
            || last_included_term > term
            || !(MIN_SNAPSHOT_BYTES as u64..=MAX_SNAPSHOT_BYTES as u64).contains(&total_bytes)
        {
            return Err(invalid("snapshot transfer metadata is out of range"));
        }

        let core = self.core.lock().unwrap_or_else(|p| p.into_inner());
        if core.current_term != term || core.leader_id != Some(leader_id) {
            return Ok((core.current_term, false, 0));
        }
        if last_included_index <= core.base_index {
            return Ok((current_term, true, total_bytes));
        }
        if last_included_index < core.commit_index || last_included_index < core.last_applied {
            return Ok((current_term, false, 0));
        }
        let mut transfer = self
            .incoming_snapshot
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        if self.snapshot_installing.load(Ordering::Acquire) {
            return Ok((current_term, false, 0));
        }
        drop(core);
        if let Some(incoming) = transfer.as_ref()
            && incoming.term == term
            && incoming.leader_id == leader_id
            && incoming.last_included_index == last_included_index
            && incoming.last_included_term == last_included_term
            && incoming.total_bytes == total_bytes
            && incoming.last_activity.elapsed() < SNAPSHOT_TRANSFER_IDLE_TIMEOUT
        {
            return Ok((current_term, true, incoming.next_offset));
        }
        drop(transfer.take());

        let path = self.data_dir.join("raft.snapshot.installing");
        let file = OpenOptions::new()
            .create(true)
            .truncate(true)
            .read(true)
            .write(true)
            .open(&path)?;
        *transfer = Some(IncomingSnapshot {
            term,
            leader_id,
            last_included_index,
            last_included_term,
            total_bytes,
            next_offset: 0,
            last_activity: Instant::now(),
            path,
            file: Some(file),
        });
        Ok((current_term, true, 0))
    }

    fn handle_install_snapshot_chunk(
        &self,
        term: u64,
        leader_id: u64,
        last_included_index: u64,
        offset: u64,
        bytes: Vec<u8>,
    ) -> io::Result<(u64, bool, u64)> {
        let (current_term, success, _) = self.accept_snapshot_transfer_leader(term, leader_id)?;
        if !success {
            return Ok((current_term, false, 0));
        }
        if bytes.is_empty() || bytes.len() > SNAPSHOT_CHUNK_BYTES {
            return Err(invalid("snapshot chunk length is out of range"));
        }
        let mut transfer = self
            .incoming_snapshot
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let Some(incoming) = transfer.as_mut() else {
            return Ok((current_term, false, 0));
        };
        if incoming.term != term
            || incoming.leader_id != leader_id
            || incoming.last_included_index != last_included_index
        {
            return Ok((current_term, false, incoming.next_offset));
        }
        let chunk_end = offset
            .checked_add(bytes.len() as u64)
            .ok_or_else(|| invalid("snapshot chunk offset overflow"))?;
        if chunk_end > incoming.total_bytes {
            return Ok((current_term, false, incoming.next_offset));
        }
        if offset < incoming.next_offset && chunk_end <= incoming.next_offset {
            let file = incoming.file.as_mut().expect("staging file is open");
            file.seek(SeekFrom::Start(offset))?;
            let mut previous = vec![0; bytes.len()];
            file.read_exact(&mut previous)?;
            let next_offset = incoming.next_offset;
            incoming.last_activity = Instant::now();
            return Ok((current_term, previous == bytes, next_offset));
        }
        if offset != incoming.next_offset {
            return Ok((current_term, false, incoming.next_offset));
        }
        let file = incoming.file.as_mut().expect("staging file is open");
        file.seek(SeekFrom::Start(offset))?;
        file.write_all(&bytes)?;
        incoming.next_offset = chunk_end;
        incoming.last_activity = Instant::now();
        Ok((current_term, true, chunk_end))
    }

    fn handle_install_snapshot_finish(
        &self,
        term: u64,
        leader_id: u64,
        last_included_index: u64,
        last_included_term: u64,
    ) -> io::Result<(u64, bool, u64)> {
        let (current_term, success, _) = self.accept_snapshot_transfer_leader(term, leader_id)?;
        if !success {
            return Ok((current_term, false, 0));
        }
        let (mut incoming, _install_activity) = {
            let mut transfer = self
                .incoming_snapshot
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            if transfer.is_none() {
                drop(transfer);
                let core = self.core.lock().unwrap_or_else(|p| p.into_inner());
                let already_installed = last_included_index < core.base_index
                    || (last_included_index == core.base_index
                        && last_included_term == core.base_term);
                return Ok((current_term, already_installed, core.base_index));
            }
            let staged = transfer.as_ref().expect("snapshot transfer was checked");
            if staged.term != term
                || staged.leader_id != leader_id
                || staged.last_included_index != last_included_index
                || staged.last_included_term != last_included_term
                || staged.next_offset != staged.total_bytes
            {
                return Ok((current_term, false, staged.next_offset));
            }
            let Some(install_activity) =
                SnapshotInstallActivity::try_begin(&self.snapshot_installing)
            else {
                return Ok((current_term, false, staged.next_offset));
            };
            (
                transfer.take().expect("snapshot transfer was checked"),
                install_activity,
            )
        };

        let result = (|| {
            let file = incoming.file.take().expect("staging file is open");
            if file.metadata()?.len() != incoming.total_bytes {
                return Err(invalid("snapshot transfer staging file length changed"));
            }
            file.sync_all()?;
            let snapshot = SnapshotReader::new(file, incoming.total_bytes)?;
            let mut applied_state = self
                .apply
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let (installed_term, installed, match_index) = self.install_staged_snapshot(
                term,
                leader_id,
                (last_included_index, last_included_term),
                snapshot,
                &incoming.path,
                &mut applied_state,
            )?;
            Ok((
                installed_term,
                installed,
                if installed {
                    incoming.total_bytes
                } else {
                    match_index
                },
            ))
        })();
        if result.as_ref().is_ok_and(|(_, installed, _)| *installed) {
            let mut core = self.core.lock().unwrap_or_else(|p| p.into_inner());
            if core.current_term == term {
                core.election_deadline = Instant::now() + election_timeout(self.id);
            }
        }
        drop(incoming);
        result
    }

    fn receive_single_snapshot(
        &self,
        header: SnapshotFrame,
        reader: &mut impl Read,
    ) -> io::Result<Message> {
        let rejected = || {
            let core = self.core.lock().unwrap_or_else(|p| p.into_inner());
            Message::InstallSnapshotResponse {
                term: core.current_term,
                success: false,
                match_index: core.base_index,
            }
        };
        let (_, accepted, _) =
            self.accept_snapshot_transfer_leader(header.term, header.leader_id)?;
        if !accepted || header.length < MIN_SNAPSHOT_BYTES {
            header.copy_body(reader, &mut io::sink(), || {})?;
            return Ok(rejected());
        }
        let _receiving = match self.single_snapshot_receive.try_lock() {
            Ok(guard) => guard,
            Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
            Err(TryLockError::WouldBlock) => {
                header.copy_body(reader, &mut io::sink(), || {})?;
                return Ok(rejected());
            }
        };
        // Network reads own the staging slot, while application can continue.
        let mut install_activity = None;
        let staged = StagedSnapshot::create(self.data_dir.join("raft.snapshot.single"), |file| {
            header.copy_body(reader, file, || {
                let _ = self.accept_snapshot_transfer_leader(header.term, header.leader_id);
            })?;
            install_activity = SnapshotInstallActivity::try_begin(&self.snapshot_installing);
            Ok(())
        })?;
        let Some(_install_activity) = install_activity else {
            return Ok(rejected());
        };
        let result = (|| {
            let snapshot = SnapshotReader::open(&staged.path)?
                .ok_or_else(|| invalid("staged Raft snapshot disappeared"))?;
            let mut applied_state = self.apply.lock().unwrap_or_else(|p| p.into_inner());
            self.install_staged_snapshot(
                header.term,
                header.leader_id,
                (header.last_included_index, header.last_included_term),
                snapshot,
                &staged.path,
                &mut applied_state,
            )
        })();
        match result {
            Ok((term, success, match_index)) => Ok(Message::InstallSnapshotResponse {
                term,
                success,
                match_index,
            }),
            Err(error) => {
                eprintln!("node {} snapshot install error: {error}", self.id);
                Ok(rejected())
            }
        }
    }

    fn install_staged_snapshot(
        &self,
        term: u64,
        leader_id: u64,
        base: (u64, u64),
        mut snapshot: SnapshotReader,
        staged_path: &Path,
        applied_state: &mut AppliedState,
    ) -> io::Result<(u64, bool, u64)> {
        if (snapshot.last_included_index, snapshot.last_included_term) != base {
            return Err(invalid(
                "InstallSnapshot metadata does not match its payload",
            ));
        }
        let mut core = self
            .core
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.ensure_available()?;
        if term == 0 || term < core.current_term {
            return Ok((core.current_term, false, core.base_index));
        }
        if snapshot.last_included_term > term {
            return Err(invalid("snapshot term is newer than its installing leader"));
        }
        if term > core.current_term {
            self.persist_state(term, None, &core.log, None)?;
            core.current_term = term;
            core.voted_for = None;
        }
        core.role = Role::Follower;
        core.leader_id = Some(leader_id);
        core.election_deadline = Instant::now() + election_timeout(self.id);
        if snapshot.last_included_index < core.base_index {
            return Ok((core.current_term, true, core.base_index));
        }
        if snapshot.last_included_index == core.base_index {
            return Ok((
                core.current_term,
                snapshot.last_included_term == core.base_term,
                core.base_index,
            ));
        }
        if snapshot.last_included_index < core.commit_index
            || snapshot.last_included_index < core.last_applied
        {
            return Ok((core.current_term, false, core.base_index));
        }

        let suffix = if term_at(
            core.base_index,
            core.base_term,
            &core.log,
            snapshot.last_included_index,
        ) == Some(snapshot.last_included_term)
        {
            let offset = (snapshot.last_included_index - core.base_index) as usize;
            core.log[offset..].to_vec()
        } else {
            Vec::new()
        };
        let base_membership = snapshot
            .membership
            .clone()
            .unwrap_or_else(|| core.base_membership.clone());
        if snapshot.membership.is_none() && core.base_membership.index != 0
            || base_membership.index < core.base_membership.index
        {
            return Err(invalid(
                "snapshot would discard a committed voter configuration",
            ));
        }
        check_addresses(
            &base_membership.voters,
            base_membership.outgoing.as_ref(),
            |id| self.knows(id),
        )?;
        let membership = validate_membership_suffix(
            base_membership.clone(),
            snapshot.last_included_index,
            &suffix,
            |id| self.knows(id),
        )?;
        if let Err(error) = self
            .persistence
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .persist_staged_snapshot(base, &suffix, staged_path)
        {
            *self
                .fatal_error
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(error.to_string());
            return Err(error);
        }

        core.base_index = snapshot.last_included_index;
        core.base_term = snapshot.last_included_term;
        core.log = suffix;
        core.base_membership = base_membership;
        core.membership = membership;
        core.commit_index = snapshot.last_included_index;
        core.last_applied = snapshot.last_included_index;
        core.next_index.clear();
        core.match_index.clear();

        if let Err(error) = snapshot
            .rows()
            .and_then(|rows| self.store.replace_with_snapshot_rows(rows))
        {
            *self
                .fatal_error
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(error.to_string());
            return Err(error);
        }
        if let Err(error) = persist_applied_index(&self.data_dir, snapshot.last_included_index) {
            *self
                .fatal_error
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(error.to_string());
            return Err(error);
        }
        applied_state.sessions = snapshot.sessions;
        core.election_deadline = Instant::now() + election_timeout(self.id);
        self.replication.applied.notify_all();
        Ok((core.current_term, true, core.base_index))
    }

    fn prospective_election(&self) -> Option<(u64, u64)> {
        let (current_term, last_index, last_term, membership) = {
            let mut core = self.core.lock().unwrap_or_else(|p| p.into_inner());
            if core.role == Role::Leader
                || Instant::now() < core.election_deadline
                || !core.membership.contains(self.id)
            {
                return None;
            }
            // A retry deadline must not extend the expired leader's lease.
            core.leader_id = None;
            let index = last_log_index(core.base_index, &core.log);
            (
                core.current_term,
                index,
                term_at(core.base_index, core.base_term, &core.log, index).unwrap_or(0),
                core.membership.clone(),
            )
        };
        let Some(term) = current_term.checked_add(1) else {
            eprintln!("node {} exhausted the Raft term space", self.id);
            return None;
        };
        let request = Message::PreVote {
            term,
            candidate_id: self.id,
            last_index,
            last_term,
        };
        let (votes, observed_term) = thread::scope(|scope| {
            let requests: Vec<_> = self
                .peers
                .iter()
                .filter(|(id, _)| membership.contains(**id))
                .map(|(&id, address)| {
                    let request = &request;
                    (id, scope.spawn(move || rpc(address, request)))
                })
                .collect();
            let mut votes = BTreeSet::from([self.id]);
            let mut observed_term = current_term;
            for (id, request) in requests {
                if let Ok(Ok(Message::PreVoteResponse {
                    current_term,
                    granted,
                })) = request.join()
                {
                    observed_term = observed_term.max(current_term);
                    if granted && current_term < term {
                        votes.insert(id);
                    }
                }
            }
            (votes, observed_term)
        });
        let mut core = self.core.lock().unwrap_or_else(|p| p.into_inner());
        // A heartbeat, append, or vote received while we were polling peers
        // can invalidate the election that triggered this poll.
        if core.current_term != current_term
            || core.membership != membership
            || core.role == Role::Leader
            || Instant::now() < core.election_deadline
        {
            return None;
        }
        if observed_term > current_term {
            // The reply reports the peer's real term, not its proposed term.
            if let Err(error) = self.persist_state(observed_term, None, &core.log, None) {
                eprintln!(
                    "node {} could not persist the observed term: {error}",
                    self.id
                );
                return None;
            }
            core.current_term = observed_term;
            core.voted_for = None;
            core.role = Role::Follower;
            core.leader_id = None;
        }
        if observed_term > current_term || !membership.has_quorum(|id| votes.contains(&id)) {
            core.election_deadline = Instant::now() + election_timeout(self.id);
            return None;
        }
        Some((current_term, membership.index))
    }

    fn handle_timeout_now(&self, transfer: TransferElection) -> Message {
        let mut core = self.core.lock().unwrap_or_else(|p| p.into_inner());
        let accepted = self.ensure_available().is_ok()
            && self.peers.contains_key(&transfer.leader)
            && core.can_start_transfer_election(transfer, self.id);
        if accepted {
            core.transfer_election = Some(transfer);
        }
        Message::TimeoutNowResponse {
            term: core.current_term,
            accepted,
        }
    }

    fn start_election(&self, transfer: Option<TransferElection>) {
        let confirmed_term = if transfer.is_none() && self.pre_vote && !self.peers.is_empty() {
            let Some(term) = self.prospective_election() else {
                return;
            };
            Some(term)
        } else {
            None
        };
        let (term, last_index, last_term, membership) = {
            let mut core = self
                .core
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            let eligible = if let Some(transfer) = transfer {
                core.can_start_transfer_election(transfer, self.id)
            } else {
                core.role != Role::Leader
                    && Instant::now() >= core.election_deadline
                    && core.membership.contains(self.id)
            };
            if !eligible
                || confirmed_term.is_some_and(|(term, index)| {
                    term != core.current_term || index != core.membership.index
                })
            {
                return;
            }
            let Some(next_term) = core.current_term.checked_add(1) else {
                eprintln!("node {} exhausted the Raft term space", self.id);
                return;
            };
            if let Err(error) = self.persist_state(next_term, Some(self.id), &core.log, None) {
                eprintln!("node {} could not persist election: {error}", self.id);
                return;
            }
            core.current_term = next_term;
            core.role = Role::Candidate;
            core.voted_for = Some(self.id);
            core.leader_id = None;
            core.election_deadline = Instant::now() + election_timeout(self.id);
            (
                core.current_term,
                last_log_index(core.base_index, &core.log),
                term_at(
                    core.base_index,
                    core.base_term,
                    &core.log,
                    last_log_index(core.base_index, &core.log),
                )
                .unwrap_or(0),
                core.membership.clone(),
            )
        };

        let mut votes = BTreeSet::from([self.id]);
        thread::scope(|scope| {
            let handles: Vec<_> = self
                .peers
                .iter()
                .filter(|(id, _)| membership.contains(**id))
                .map(|(&id, address)| {
                    (
                        id,
                        scope.spawn(move || {
                            rpc(
                                address,
                                &Message::RequestVote {
                                    term,
                                    candidate_id: self.id,
                                    last_index,
                                    last_term,
                                },
                            )
                        }),
                    )
                })
                .collect();
            for (id, handle) in handles {
                if let Ok(Ok(Message::VoteResponse {
                    term: response_term,
                    granted,
                })) = handle.join()
                {
                    if response_term > term {
                        let mut core = self
                            .core
                            .lock()
                            .unwrap_or_else(|poisoned| poisoned.into_inner());
                        if response_term > core.current_term && core.membership.contains(id) {
                            core.role = Role::Follower;
                            core.leader_id = None;
                            if let Err(error) =
                                self.persist_state(response_term, None, &core.log, None)
                            {
                                eprintln!("node {} could not persist newer term: {error}", self.id);
                            }
                            core.current_term = response_term;
                            core.voted_for = None;
                        }
                    } else if response_term == term && granted {
                        votes.insert(id);
                    }
                }
            }
        });

        let mut became_leader = false;
        {
            let mut core = self
                .core
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if core.role == Role::Candidate
                && core.current_term == term
                && core.membership == membership
                && membership.has_quorum(|id| votes.contains(&id))
                && self.ensure_available().is_ok()
            {
                core.role = Role::Leader;
                core.leader_id = Some(self.id);
                let next = last_log_index(core.base_index, &core.log).saturating_add(1);
                core.next_index = self.peers.keys().map(|peer| (*peer, next)).collect();
                core.match_index = self.peers.keys().map(|peer| (*peer, 0)).collect();
                if core.log.len() >= MAX_LOG_ENTRIES {
                    core.role = Role::Follower;
                    core.leader_id = None;
                    return;
                }
                core.log.push(LogEntry {
                    term,
                    command: Command::Noop,
                });
                if let Err(error) =
                    self.persist_state(core.current_term, core.voted_for, &core.log, None)
                {
                    core.log.pop();
                    eprintln!(
                        "node {} could not persist leadership entry: {error}",
                        self.id
                    );
                    core.role = Role::Follower;
                } else {
                    became_leader = true;
                    if self.pre_vote {
                        core.leader_activity = Some(LeaderActivity {
                            grace_until: Instant::now() + quorum_activity_window(),
                            last_reply: BTreeMap::new(),
                        });
                    }
                    advance_commit(&mut core, self.id);
                }
            }
        }
        if became_leader {
            self.replication.request();
            eprintln!("node {} became leader in term {}", self.id, term);
        }
    }

    fn propose(&self, command: Command) -> io::Result<u64> {
        validate_command(&command)?;
        if let Command::Sequenced(request, mutation) = &command
            && self.apply.try_lock().is_ok_and(|state| {
                state
                    .sessions
                    .get(&request.client_id)
                    .is_some_and(|session| request.sequence <= session.sequence)
            })
        {
            // Confirm leadership before answering from the applied session state.
            self.read_barrier("write did not reach a Raft majority")?;
            let session = self
                .apply
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .sessions
                .get(&request.client_id)
                .copied();
            if let Some(outcome) =
                session.and_then(|session| session.resolve(request.sequence, mutation))
            {
                return outcome.result();
            }
        }
        let (response, receiver) = mpsc::channel();
        self.proposal_sender
            .send(ProposalEvent::Write(ProposalRequest { command, response }))
            .map_err(|_| io::Error::other("Raft proposal worker has stopped"))?;
        receiver
            .recv()
            .map_err(|_| io::Error::other("Raft proposal worker dropped its response"))?
    }

    fn reconfigure(&self, expected_index: u64, voters: Voters) -> io::Result<String> {
        check_addresses(&voters, None, |id| self.knows(id))?;
        let mut core = self.core.lock().unwrap_or_else(|p| p.into_inner());
        self.ensure_available()?;
        core.ensure_client_leader()?;
        if core.membership.voters == voters {
            return Ok(format!(
                "configuration index {} phase {} committed {}",
                core.membership.index,
                if core.membership.outgoing.is_some() {
                    "joint"
                } else {
                    "stable"
                },
                core.commit_index >= core.membership.index
            ));
        }
        if core.membership.index != expected_index {
            return Err(io::Error::other(
                "configuration index changed; read the current leader status",
            ));
        }
        if core.membership.outgoing.is_some() || core.commit_index < core.membership.index {
            return Err(io::Error::other(
                "a voter configuration change is in progress",
            ));
        }
        if core.commit_index == 0
            || term_at(
                core.base_index,
                core.base_term,
                &core.log,
                core.commit_index,
            ) != Some(core.current_term)
        {
            return Err(io::Error::other(
                "leader has not committed an entry in its term yet",
            ));
        }
        for &id in voters.ids() {
            if !core.membership.contains(id)
                && core.match_index.get(&id).copied().unwrap_or(0) < core.commit_index
            {
                return Err(io::Error::other(format!(
                    "learner {id} has not caught up to the commit index"
                )));
            }
        }
        let outgoing = Some(core.membership.voters.clone());
        self.append_configuration(&mut core, voters, outgoing)?;
        let response = format!(
            "configuration index {} phase joint committed {}",
            core.membership.index,
            core.commit_index >= core.membership.index
        );
        drop(core);
        self.replication.request();
        Ok(response)
    }

    fn transfer_leadership(&self, target: u64) -> io::Result<String> {
        let deadline = Instant::now() + LEADERSHIP_TRANSFER_TIMEOUT;
        let (transfer, request) = {
            let mut core = self.core.lock().unwrap_or_else(|p| p.into_inner());
            self.ensure_available()?;
            core.ensure_client_leader()?;
            if !core.membership.contains(target) || !self.peers.contains_key(&target) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "target must be another current voter",
                ));
            }
            if core.membership.outgoing.is_some() || core.commit_index < core.membership.index {
                return Err(io::Error::other(
                    "a voter configuration change is in progress",
                ));
            }
            let last_index = last_log_index(core.base_index, &core.log);
            let last_term = term_at(core.base_index, core.base_term, &core.log, last_index)
                .ok_or_else(|| invalid("leader log has no entry for leadership transfer"))?;
            let transfer = LeadershipTransfer {
                term: core.current_term,
                target,
                last_index,
            };
            core.outgoing_transfer = Some(transfer);
            let request = Message::TimeoutNow {
                term: transfer.term,
                leader_id: self.id,
                configuration_index: core.membership.index,
                last_index,
                last_term,
            };
            (transfer, request)
        };

        let result = self.complete_leadership_transfer(transfer, &request, deadline);
        let mut core = self.core.lock().unwrap_or_else(|p| p.into_inner());
        if core.outgoing_transfer == Some(transfer) {
            core.outgoing_transfer = None;
        }
        result
    }

    fn complete_leadership_transfer(
        &self,
        transfer: LeadershipTransfer,
        request: &Message,
        deadline: Instant,
    ) -> io::Result<String> {
        self.wait_for_quorum(
            transfer.term,
            "leadership transfer target did not catch up",
            |core, progress, generation| {
                (core.commit_index >= transfer.last_index
                    && core.match_index.get(&transfer.target).copied().unwrap_or(0)
                        >= transfer.last_index
                    && progress.confirmed_since(transfer.target, transfer.term, generation))
                .then_some(())
            },
        )?;
        {
            let core = self.core.lock().unwrap_or_else(|p| p.into_inner());
            self.ensure_available()?;
            if core.transfer_target() != Some(transfer.target) || core.current_term != transfer.term
            {
                return Err(not_leader(core.leader_id));
            }
        }
        let address = &self.peers[&transfer.target];
        let rpc_deadline = deadline.min(Instant::now() + LEADERSHIP_TRANSFER_RPC_TIMEOUT);
        match rpc_before_deadline(address, request, rpc_deadline) {
            Ok(Message::TimeoutNowResponse {
                term,
                accepted: false,
            }) if term == transfer.term => {
                return Err(io::Error::other("target declined leadership transfer"));
            }
            Ok(Message::TimeoutNowResponse { .. }) | Err(_) => {}
            Ok(_) => {
                return Err(invalid(
                    "target returned an invalid leadership transfer response",
                ));
            }
        }

        // A lost acknowledgement can still leave the target elected.
        loop {
            {
                let core = self.core.lock().unwrap_or_else(|p| p.into_inner());
                self.ensure_available()?;
                if core.current_term > transfer.term
                    && let Some(leader) = core.leader_id
                {
                    if leader == transfer.target {
                        return Ok(format!(
                            "leadership transferred to node {leader} in term {}",
                            core.current_term
                        ));
                    }
                    return Err(io::Error::other(format!(
                        "node {leader} became leader during transfer"
                    )));
                }
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "leadership transfer did not complete",
                ));
            }
            thread::sleep(remaining.min(Duration::from_millis(10)));
        }
    }

    fn append_configuration(
        &self,
        core: &mut Core,
        voters: Voters,
        outgoing: Option<Voters>,
    ) -> io::Result<()> {
        if core.log.len() >= MAX_LOG_ENTRIES {
            return Err(io::Error::other(
                "Raft log reached the entry limit; snapshotting is required",
            ));
        }
        let term = core.current_term;
        core.log.push(LogEntry {
            term,
            command: Command::Configuration {
                voters: voters.clone(),
                outgoing: outgoing.clone(),
            },
        });
        if let Err(error) = self.persist_state(term, core.voted_for, &core.log, None) {
            core.log.pop();
            return Err(error);
        }
        core.membership = Membership {
            index: last_log_index(core.base_index, &core.log),
            voters,
            outgoing,
        };
        advance_commit(core, self.id);
        Ok(())
    }

    fn finish_configuration(&self) -> io::Result<()> {
        let mut core = self.core.lock().unwrap_or_else(|p| p.into_inner());
        if core.role == Role::Leader
            && core.membership.outgoing.is_some()
            && core.commit_index >= core.membership.index
        {
            let voters = core.membership.voters.clone();
            self.append_configuration(&mut core, voters, None)?;
            drop(core);
            self.replication.request();
        }
        Ok(())
    }

    fn propose_batch(&self, requests: Vec<ProposalRequest>) {
        let mut responses = Vec::with_capacity(requests.len());
        let mut commands = Vec::with_capacity(requests.len());
        for request in requests {
            let sequenced = matches!(request.command, Command::Sequenced(..));
            commands.push(request.command);
            responses.push((sequenced, request.response));
        }
        let result = self.commit_batch(commands);
        match result {
            Ok(committed) => {
                for (offset, (sequenced, response)) in responses.into_iter().enumerate() {
                    let result = if sequenced {
                        committed.outcomes.get(offset).copied().flatten()
                            .ok_or_else(|| io::Error::other("client request result unavailable; retry with the same sequence"))
                            .and_then(Outcome::result)
                    } else {
                        Ok(committed.first_index + offset as u64)
                    };
                    let _ = response.send(result);
                }
            }
            Err(error) => {
                let message = error.to_string();
                for (_, response) in responses {
                    let _ = response.send(Err(io::Error::other(message.clone())));
                }
            }
        }
    }

    fn commit_batch(&self, commands: Vec<Command>) -> io::Result<CommitResult> {
        self.ensure_available()?;
        if commands.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "cannot commit an empty Raft proposal batch",
            ));
        }
        let count = commands.len();
        // Application always acquires this lock before the core lock. Only
        // sequenced proposals need to register their result slots.
        let mut applied_state = commands
            .iter()
            .any(|cmd| matches!(cmd, Command::Sequenced(..)))
            .then(|| self.apply.lock().unwrap_or_else(|p| p.into_inner()));
        let (first_index, last_index, proposal_term) = {
            let mut core = self
                .core
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            self.ensure_available()?;
            core.ensure_client_leader()?;
            if count > MAX_LOG_ENTRIES.saturating_sub(core.log.len()) {
                return Err(io::Error::other(
                    "Raft log reached the entry limit; snapshotting is required",
                ));
            }
            let original_length = core.log.len();
            let term = core.current_term;
            core.log.extend(
                commands
                    .into_iter()
                    .map(|command| LogEntry { term, command }),
            );
            let first_index = core.base_index + original_length as u64 + 1;
            let last_index = last_log_index(core.base_index, &core.log);
            if let Err(error) =
                self.persist_state(core.current_term, core.voted_for, &core.log, None)
            {
                core.log.truncate(original_length);
                return Err(error);
            }
            if core.membership.has_quorum(|id| id == self.id) {
                advance_commit(&mut core, self.id);
            }
            if let Some(state) = &mut applied_state {
                debug_assert!(state.pending.is_none());
                state.pending = Some(PendingOutcomes {
                    term,
                    first_index,
                    outcomes: vec![None; count],
                });
            }
            (first_index, last_index, term)
        };
        let tracked = applied_state.is_some();
        drop(applied_state);
        let applied = self
            .wait_for_quorum(
                proposal_term,
                "write did not reach a Raft majority",
                |core, _, _| (core.commit_index >= last_index).then_some(()),
            )
            .and_then(|()| self.apply_committed());
        let outcomes = if tracked {
            self.apply
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .pending
                .take()
                .map_or_else(Vec::new, |pending| pending.outcomes)
        } else {
            Vec::new()
        };
        applied?;
        Ok(CommitResult {
            first_index,
            outcomes,
        })
    }

    fn read_barrier(&self, timeout_message: &'static str) -> io::Result<()> {
        self.confirm_read_index(None, timeout_message)?;
        self.apply_committed()
    }

    fn confirm_read_index(
        &self,
        expected_term: Option<u64>,
        timeout_message: &'static str,
    ) -> io::Result<(u64, u64)> {
        let barrier_term = {
            let core = self.core.lock().unwrap_or_else(|p| p.into_inner());
            core.ensure_client_leader()?;
            if expected_term.is_some_and(|term| term != core.current_term) {
                return Err(not_leader(core.leader_id));
            }
            core.current_term
        };
        self.wait_for_quorum(
            barrier_term,
            timeout_message,
            |core, progress, generation| {
                // Every counted RPC began after this barrier requested its generation.
                let confirmed = core.commit_index > 0
                    && term_at(
                        core.base_index,
                        core.base_term,
                        &core.log,
                        core.commit_index,
                    ) == Some(barrier_term)
                    && core.membership.has_quorum(|id| {
                        id == self.id || progress.confirmed_since(id, barrier_term, generation)
                    });
                confirmed.then_some((barrier_term, core.commit_index))
            },
        )
    }

    fn handle_read_index(&self, term: u64, requester_id: u64) -> Message {
        if self.peers.contains_key(&requester_id)
            && let Ok((term, index)) =
                self.confirm_read_index(Some(term), "read index did not reach a Raft majority")
        {
            return Message::ReadIndexResponse { term, index };
        }
        let core = self.core.lock().unwrap_or_else(|p| p.into_inner());
        Message::ReadIndexResponse {
            term: core.current_term,
            index: 0,
        }
    }

    fn client_read_barrier(&self) -> io::Result<()> {
        const READ_TIMEOUT: &str = "read barrier did not reach a Raft majority";
        let Some(read_index_sender) = &self.read_index_sender else {
            return self.read_barrier(READ_TIMEOUT);
        };
        let leader = {
            let core = self.core.lock().unwrap_or_else(|p| p.into_inner());
            if core.role == Role::Leader {
                drop(core);
                return self.read_barrier(READ_TIMEOUT);
            }
            if core.role != Role::Follower {
                return Err(not_leader(core.leader_id));
            }
            ReadLeader {
                id: core.leader_id.ok_or_else(|| not_leader(None))?,
                term: core.current_term,
            }
        };
        let deadline = Instant::now() + QUORUM_TIMEOUT;
        let (response, received) = mpsc::sync_channel(1);
        read_index_sender
            .try_send(ReadIndexRequest {
                leader,
                deadline,
                response,
            })
            .map_err(|error| match error {
                mpsc::TrySendError::Full(_) => {
                    io::Error::new(io::ErrorKind::WouldBlock, "follower read queue is full")
                }
                mpsc::TrySendError::Disconnected(_) => {
                    io::Error::other("follower read worker stopped")
                }
            })?;
        let index = received
            .recv_timeout(deadline.saturating_duration_since(Instant::now()))
            .map_err(|error| match error {
                mpsc::RecvTimeoutError::Timeout => {
                    io::Error::new(io::ErrorKind::TimedOut, "read index confirmation timed out")
                }
                mpsc::RecvTimeoutError::Disconnected => {
                    io::Error::other("follower read worker stopped")
                }
            })??;
        self.wait_for_local_application(leader, index, deadline)
    }

    fn wait_for_local_application(
        &self,
        leader: ReadLeader,
        index: u64,
        deadline: Instant,
    ) -> io::Result<()> {
        let mut core = self.core.lock().unwrap_or_else(|p| p.into_inner());
        loop {
            self.ensure_available()?;
            if core.role != Role::Follower
                || core.current_term != leader.term
                || core.leader_id != Some(leader.id)
            {
                return Err(not_leader(core.leader_id));
            }
            if core.last_applied >= index {
                return Ok(());
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "replica did not apply the confirmed read index",
                ));
            }
            (core, _) = self
                .replication
                .applied
                .wait_timeout(core, remaining)
                .unwrap_or_else(|p| p.into_inner());
        }
    }

    fn forward_read_index(
        &self,
        leader: ReadLeader,
        deadline: Instant,
        connection: &mut Option<ReadIndexConnection>,
    ) -> io::Result<u64> {
        self.ensure_available()?;
        let address = self
            .peers
            .get(&leader.id)
            .ok_or_else(|| not_leader(Some(leader.id)))?;
        if connection
            .as_ref()
            .is_some_and(|connection| connection.leader != leader)
        {
            *connection = None;
        }
        let request = Message::ReadIndex {
            term: leader.term,
            requester_id: self.id,
        };
        for attempt in 0..2 {
            let exchange = (|| {
                if connection.is_none() {
                    let timeout = remaining_rpc_time(deadline)?.min(Duration::from_millis(300));
                    *connection = Some(ReadIndexConnection {
                        leader,
                        stream: connect_peer(address, timeout)?,
                    });
                }
                let stream = &mut connection
                    .as_mut()
                    .expect("read-index connection initialized")
                    .stream;
                stream.set_write_timeout(Some(remaining_rpc_time(deadline)?))?;
                self.replication
                    .read_index_rpcs
                    .fetch_add(1, Ordering::Relaxed);
                write_frame(stream, &request)?;
                stream.set_read_timeout(Some(remaining_rpc_time(deadline)?))?;
                read_frame(stream)
            })();
            match exchange {
                Ok(Message::ReadIndexResponse { term, index })
                    if term == leader.term && index != 0 =>
                {
                    return Ok(index);
                }
                Ok(Message::ReadIndexResponse { .. }) => {
                    return Err(io::Error::other("leader did not confirm a read index"));
                }
                Ok(_) => {
                    *connection = None;
                    return Err(invalid("leader returned an invalid read-index response"));
                }
                Err(error) => {
                    *connection = None;
                    if attempt == 1 || Instant::now() >= deadline {
                        return Err(io::Error::new(
                            error.kind(),
                            format!(
                                "could not confirm read index with leader {}: {error}",
                                leader.id
                            ),
                        ));
                    }
                }
            }
        }
        unreachable!("read-index RPC retry loop cannot fall through")
    }

    fn wait_for_quorum<T>(
        &self,
        term: u64,
        timeout_message: &'static str,
        satisfied: impl Fn(&Core, &ReplicationProgress, u64) -> Option<T>,
    ) -> io::Result<T> {
        let generation = self.replication.request();
        let deadline = Instant::now() + QUORUM_TIMEOUT;
        let mut progress = self
            .replication
            .progress
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        loop {
            {
                let core = self.core.lock().unwrap_or_else(|p| p.into_inner());
                self.ensure_available()?;
                if core.role != Role::Leader || core.current_term != term {
                    return Err(not_leader(core.leader_id));
                }
                if let Some(result) = satisfied(&core, &progress, generation) {
                    return Ok(result);
                }
            }
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                return Err(io::Error::new(io::ErrorKind::TimedOut, timeout_message));
            }
            (progress, _) = self
                .replication
                .changed
                .wait_timeout(progress, remaining)
                .unwrap_or_else(|p| p.into_inner());
        }
    }

    fn replicate_loop(&self, peer_id: u64, address: &str) {
        let mut seen = 0;
        let mut continue_catch_up = false;
        loop {
            let generation = {
                let progress = self
                    .replication
                    .progress
                    .lock()
                    .unwrap_or_else(|p| p.into_inner());
                let (progress, _) = self
                    .replication
                    .requested
                    .wait_timeout_while(progress, HEARTBEAT_INTERVAL, |p| {
                        !continue_catch_up && p.generation == seen
                    })
                    .unwrap_or_else(|p| p.into_inner());
                progress.generation
            };
            seen = generation;
            continue_catch_up = false;
            if self
                .fatal_error
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .is_some()
            {
                continue;
            }
            let term = {
                let core = self.core.lock().unwrap_or_else(|p| p.into_inner());
                if core.role != Role::Leader {
                    continue;
                }
                core.current_term
            };
            let result = self.replicate_peer(peer_id, address, term);
            let mut progress = self
                .replication
                .progress
                .lock()
                .unwrap_or_else(|p| p.into_inner());
            if let ReplicationResult::Acknowledged {
                continue_catch_up: more_entries,
            } = result
            {
                progress.acknowledged.insert(peer_id, (term, generation));
                continue_catch_up = more_entries;
            }
            self.replication.changed.notify_all();
        }
    }

    fn replicate_peer(&self, peer_id: u64, address: &str, rpc_term: u64) -> ReplicationResult {
        let (append_request, snapshot_base) = {
            let core = self
                .core
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if core.role != Role::Leader || core.current_term != rpc_term {
                return ReplicationResult::NoAcknowledgement;
            }
            let next = *core
                .next_index
                .get(&peer_id)
                .unwrap_or(&last_log_index(core.base_index, &core.log).saturating_add(1));
            if next <= core.base_index {
                (
                    None,
                    Some((core.current_term, core.base_index, core.base_term)),
                )
            } else {
                let previous_index = next.saturating_sub(1);
                let previous_term =
                    term_at(core.base_index, core.base_term, &core.log, previous_index)
                        .unwrap_or(0);
                let start = (previous_index - core.base_index) as usize;
                let mut end = start;
                let mut payload_len = APPEND_ENTRIES_HEADER_BYTES;
                while end < core.log.len() && end - start < MAX_APPEND_BATCH {
                    let Ok(command_len) = command_encoded_len(&core.log[end].command) else {
                        break;
                    };
                    let Some(entry_len) = command_len.checked_add(8) else {
                        break;
                    };
                    let Some(next_payload_len) = payload_len.checked_add(entry_len) else {
                        break;
                    };
                    if next_payload_len > crate::protocol::MAX_FRAME_BYTES {
                        break;
                    }
                    payload_len = next_payload_len;
                    end += 1;
                }
                if end == start && start < core.log.len() {
                    return ReplicationResult::NoAcknowledgement;
                }
                (
                    Some(Message::AppendEntries {
                        term: core.current_term,
                        leader_id: self.id,
                        previous_index,
                        previous_term,
                        entries: core.log[start..end].to_vec(),
                        leader_commit: core.commit_index,
                    }),
                    None,
                )
            }
        };
        let installing_snapshot = snapshot_base.is_some();
        let response = if let Some((term, index, included_term)) = snapshot_base {
            self.replicate_snapshot(peer_id, address, term, index, included_term)
        } else {
            self.peer_rpc(
                peer_id,
                address,
                append_request
                    .as_ref()
                    .expect("replication request is present"),
            )
        };
        let mut core = self
            .core
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if core.role != Role::Leader {
            return ReplicationResult::NoAcknowledgement;
        }
        let (term, success, match_index, conflict_index) = match response {
            Ok(Message::InstallSnapshotResponse {
                term,
                success,
                match_index,
            }) if installing_snapshot => (term, success, match_index, 0),
            Ok(Message::AppendResponse {
                term,
                success,
                match_index,
                conflict_index,
            }) if !installing_snapshot => (term, success, match_index, conflict_index),
            _ => return ReplicationResult::NoAcknowledgement,
        };
        if term > core.current_term {
            core.role = Role::Follower;
            core.leader_id = None;
            if let Err(error) = self.persist_state(term, None, &core.log, None) {
                eprintln!("node {} could not persist newer term: {error}", self.id);
            }
            core.current_term = term;
            core.voted_for = None;
            return ReplicationResult::NoAcknowledgement;
        }
        if term != core.current_term || term != rpc_term {
            return ReplicationResult::NoAcknowledgement;
        }
        if let Some(activity) = &mut core.leader_activity {
            activity.last_reply.insert(peer_id, Instant::now());
        }
        if success {
            let last_index = last_log_index(core.base_index, &core.log);
            let acknowledged = match_index.min(last_index);
            let previous_match = core.match_index.insert(peer_id, acknowledged).unwrap_or(0);
            core.next_index
                .insert(peer_id, acknowledged.saturating_add(1));
            if core.membership.contains(peer_id) {
                advance_commit(&mut core, self.id);
            }
            ReplicationResult::Acknowledged {
                continue_catch_up: acknowledged > previous_match && acknowledged < last_index,
            }
        } else {
            let current = *core.next_index.get(&peer_id).unwrap_or(&1);
            core.next_index.insert(
                peer_id,
                if installing_snapshot {
                    current.saturating_sub(1).max(1)
                } else {
                    conflict_index.max(1).min(current.saturating_sub(1).max(1))
                },
            );
            ReplicationResult::NoAcknowledgement
        }
    }

    fn replicate_snapshot(
        &self,
        peer_id: u64,
        address: &str,
        term: u64,
        last_included_index: u64,
        last_included_term: u64,
    ) -> io::Result<Message> {
        let log_snapshot_error = |error: &io::Error| {
            eprintln!("node {} could not read its Raft snapshot: {error}", self.id);
        };
        let mut source = SnapshotSource::open(
            &self.data_dir.join("raft.snapshot"),
            last_included_index,
            last_included_term,
        )
        .inspect_err(log_snapshot_error)?;
        source.validate_checksum().inspect_err(log_snapshot_error)?;
        if source.len > snapshot_frame_limit_bytes() as u64 {
            return self.peer_rpc_chunked_snapshot(
                peer_id,
                address,
                term,
                last_included_index,
                last_included_term,
                source,
            );
        }
        let header = SnapshotFrame {
            term,
            leader_id: self.id,
            last_included_index,
            last_included_term,
            length: source.len as usize,
        };
        let timeout = if header.length <= SNAPSHOT_CHUNK_BYTES {
            SMALL_SNAPSHOT_RPC_TIMEOUT
        } else {
            Duration::from_secs(30)
        };
        self.peer_exchange(peer_id, address, timeout, |stream| {
            // Retry on a new connection from the same immutable file generation.
            source.file.rewind()?;
            write_snapshot_frame(stream, header, &mut source.file)
        })
    }

    fn peer_rpc_chunked_snapshot(
        &self,
        peer_id: u64,
        address: &str,
        term: u64,
        last_included_index: u64,
        last_included_term: u64,
        mut source: SnapshotSource,
    ) -> io::Result<Message> {
        let ensure_leader = || {
            let core = self.core.lock().unwrap_or_else(|p| p.into_inner());
            if core.role == Role::Leader && core.current_term == term {
                Ok(())
            } else {
                Err(not_leader(core.leader_id))
            }
        };
        let record_reply = |peer_term| {
            if !self.pre_vote || peer_term != term {
                return;
            }
            let mut core = self.core.lock().unwrap_or_else(|p| p.into_inner());
            if core.role == Role::Leader
                && core.current_term == term
                && let Some(activity) = &mut core.leader_activity
            {
                activity.last_reply.insert(peer_id, Instant::now());
            }
        };
        ensure_leader()?;
        let begin = Message::InstallSnapshotBegin {
            term,
            leader_id: self.id,
            last_included_index,
            last_included_term,
            total_bytes: source.len,
        };
        let response = self.peer_rpc(peer_id, address, &begin)?;
        let (peer_term, success, mut offset) = match response {
            Message::InstallSnapshotChunkResponse {
                term,
                success,
                next_offset,
            } => (term, success, next_offset),
            _ => return Err(invalid("peer returned an invalid snapshot-begin response")),
        };
        record_reply(peer_term);
        if peer_term > term || !success {
            return Ok(Message::InstallSnapshotResponse {
                term: peer_term,
                success: false,
                match_index: 0,
            });
        }
        if offset > source.len {
            return Err(invalid("peer acknowledged beyond the snapshot end"));
        }
        source.file.seek(SeekFrom::Start(offset))?;

        while offset < source.len {
            ensure_leader()?;
            let end = (offset + SNAPSHOT_CHUNK_BYTES as u64).min(source.len);
            let mut bytes = vec![0; (end - offset) as usize];
            source.file.read_exact(&mut bytes)?;
            let chunk = Message::InstallSnapshotChunk {
                term,
                leader_id: self.id,
                last_included_index,
                offset,
                bytes,
            };
            let response = self.peer_rpc(peer_id, address, &chunk)?;
            let (peer_term, success, next_offset) = match response {
                Message::InstallSnapshotChunkResponse {
                    term,
                    success,
                    next_offset,
                } => (term, success, next_offset),
                _ => return Err(invalid("peer returned an invalid snapshot-chunk response")),
            };
            record_reply(peer_term);
            if peer_term > term || !success {
                return Ok(Message::InstallSnapshotResponse {
                    term: peer_term,
                    success: false,
                    match_index: 0,
                });
            }
            if next_offset != end {
                return Ok(Message::InstallSnapshotResponse {
                    term: peer_term,
                    success: false,
                    match_index: 0,
                });
            }
            offset = next_offset;
        }

        ensure_leader()?;
        let finish = Message::InstallSnapshotFinish {
            term,
            leader_id: self.id,
            last_included_index,
            last_included_term,
        };
        let response = self.peer_rpc(peer_id, address, &finish)?;
        let (peer_term, success) = match response {
            Message::InstallSnapshotChunkResponse { term, success, .. } => (term, success),
            _ => return Err(invalid("peer returned an invalid snapshot-finish response")),
        };
        Ok(Message::InstallSnapshotResponse {
            term: peer_term,
            success,
            match_index: if success { last_included_index } else { 0 },
        })
    }

    fn peer_rpc(&self, peer_id: u64, address: &str, message: &Message) -> io::Result<Message> {
        let timeout = match message {
            Message::InstallSnapshotBegin { .. } => SMALL_SNAPSHOT_RPC_TIMEOUT,
            Message::InstallSnapshotChunk { .. } | Message::InstallSnapshotFinish { .. } => {
                Duration::from_secs(30)
            }
            Message::AppendEntries { entries, .. }
                if entries.iter().any(|entry| {
                    command_encoded_len(&entry.command).is_ok_and(|length| length > 1024 * 1024)
                }) =>
            {
                Duration::from_secs(30)
            }
            _ => Duration::from_millis(350),
        };
        self.peer_exchange(peer_id, address, timeout, |stream| {
            write_frame(stream, message)
        })
    }

    fn peer_exchange(
        &self,
        peer_id: u64,
        address: &str,
        timeout: Duration,
        mut write_request: impl FnMut(&mut TcpStream) -> io::Result<()>,
    ) -> io::Result<Message> {
        let connection = self.peer_connections.get(&peer_id).ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::InvalidInput,
                "peer connection is not configured",
            )
        })?;
        let mut connection = connection
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        for attempt in 0..2 {
            if connection.is_none() {
                let stream = connect_peer(address, Duration::from_millis(300))?;
                stream.set_read_timeout(Some(Duration::from_millis(350)))?;
                stream.set_write_timeout(Some(Duration::from_millis(350)))?;
                *connection = Some(stream);
            }
            let stream = connection.as_ref().expect("peer stream initialized");
            stream.set_read_timeout(Some(timeout))?;
            stream.set_write_timeout(Some(timeout))?;
            let result = {
                let stream = connection.as_mut().expect("peer stream initialized");
                write_request(stream).and_then(|()| {
                    match read_frame_for_listener(stream, RequestListener::Shared, |_, _| {})? {
                        ReceivedFrame::Message(response) => Ok(response),
                        ReceivedFrame::Snapshot(_) => {
                            Err(invalid("peer returned a snapshot request"))
                        }
                    }
                })
            };
            match result {
                Ok(response) => {
                    if timeout != Duration::from_millis(350)
                        && let Some(stream) = connection.as_ref()
                    {
                        stream.set_read_timeout(Some(Duration::from_millis(350)))?;
                        stream.set_write_timeout(Some(Duration::from_millis(350)))?;
                    }
                    return Ok(response);
                }
                Err(error) => {
                    *connection = None;
                    if attempt == 1 {
                        return Err(error);
                    }
                }
            }
        }
        Err(io::Error::other("peer RPC retry loop ended unexpectedly"))
    }

    fn apply_committed(&self) -> io::Result<()> {
        let mut state = self
            .apply
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        self.apply_committed_locked(&mut state)
    }

    fn try_apply_committed(&self) -> io::Result<()> {
        let mut state = match self.apply.try_lock() {
            Ok(guard) => guard,
            Err(TryLockError::Poisoned(poisoned)) => poisoned.into_inner(),
            Err(TryLockError::WouldBlock) => return Ok(()),
        };
        self.apply_committed_locked(&mut state)
    }

    fn apply_committed_locked(&self, state: &mut AppliedState) -> io::Result<()> {
        self.ensure_available()?;
        loop {
            let (start, end, commands) = {
                let core = self
                    .core
                    .lock()
                    .unwrap_or_else(|poisoned| poisoned.into_inner());
                if core.last_applied >= core.commit_index {
                    break;
                }
                let start = core.last_applied;
                let end = core
                    .commit_index
                    .min(start.saturating_add(MAX_PROPOSAL_BATCH as u64));
                let local_start = (start - core.base_index) as usize;
                let local_end = (end - core.base_index) as usize;
                (start, end, core.log[local_start..local_end].to_vec())
            };
            let mut changes = SessionChanges::default();
            let mut outcomes = Vec::new();
            let mut operations = Vec::with_capacity(commands.len());
            for (offset, entry) in commands.into_iter().enumerate() {
                let index = start + offset as u64 + 1;
                match entry.command {
                    Command::Noop | Command::Configuration { .. } => {}
                    Command::Put(key, value) => operations.push((key, Some(value))),
                    Command::Delete(key) => operations.push((key, None)),
                    Command::Sequenced(request, mutation) => {
                        let outcome = changes.record(&state.sessions, request, &mutation, index);
                        if outcome == Outcome::Committed(index) {
                            operations.push(mutation.into_operation());
                        }
                        if state.pending.is_some() {
                            outcomes.push((entry.term, index, outcome));
                        }
                    }
                }
            }
            self.store.apply_batch(&operations)?;

            let checkpoint = end / APPLIED_CHECKPOINT_INTERVAL * APPLIED_CHECKPOINT_INTERVAL;
            let previous_checkpoint =
                start / APPLIED_CHECKPOINT_INTERVAL * APPLIED_CHECKPOINT_INTERVAL;
            if checkpoint > previous_checkpoint {
                persist_applied_index(&self.data_dir, checkpoint)?;
            }
            changes.publish(&mut state.sessions);
            if let Some(pending) = &mut state.pending {
                for (term, index, outcome) in outcomes {
                    pending.record(term, index, outcome);
                }
            }
            let mut core = self
                .core
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            debug_assert_eq!(core.last_applied, start);
            core.last_applied = end;
            self.replication.applied.notify_all();
        }
        self.maybe_snapshot(&state.sessions)
    }

    fn maybe_snapshot(&self, sessions: &Sessions) -> io::Result<()> {
        let (index, included_term, membership) = {
            let core = self
                .core
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if core.last_applied.saturating_sub(core.base_index) < snapshot_log_threshold() {
                return Ok(());
            }
            let index = core.last_applied;
            if index < self.snapshot_retry_at.load(Ordering::Acquire) {
                return Ok(());
            }
            let Some(included_term) = term_at(core.base_index, core.base_term, &core.log, index)
            else {
                return Err(invalid("applied Raft index is absent from the local log"));
            };
            (index, included_term, core.membership_at(index))
        };

        let snapshot_membership = (membership.index != 0).then_some(&membership);
        let staged = match StagedSnapshot::from_store(
            &self.data_dir,
            (index, included_term),
            &self.store,
            sessions,
            snapshot_membership,
            MAX_SNAPSHOT_BYTES,
        ) {
            Ok(staged) => staged,
            Err(error) if error.kind() == io::ErrorKind::OutOfMemory => {
                eprintln!(
                    "node {} state snapshot is too large to transfer: {error}",
                    self.id
                );
                self.defer_snapshot_attempt(index);
                return Ok(());
            }
            Err(error) => {
                eprintln!("node {} could not stage a Raft snapshot: {error}", self.id);
                self.defer_snapshot_attempt(index);
                return Ok(());
            }
        };

        let mut core = self
            .core
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if core.last_applied != index || index <= core.base_index {
            return Ok(());
        }
        if term_at(core.base_index, core.base_term, &core.log, index) != Some(included_term) {
            return Ok(());
        }
        let suffix = core.log[(index - core.base_index) as usize..].to_vec();
        if let Err(error) = self
            .persistence
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner())
            .persist_staged_snapshot((index, included_term), &suffix, &staged.path)
        {
            *self
                .fatal_error
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner()) = Some(error.to_string());
            core.role = Role::Follower;
            core.leader_id = None;
            eprintln!("node {} failed to compact its Raft log: {error}", self.id);
            return Ok(());
        }
        core.base_index = index;
        core.base_term = included_term;
        core.log = suffix;
        core.base_membership = membership;
        core.commit_index = core.commit_index.max(index);
        self.snapshot_retry_at.store(0, Ordering::Release);
        Ok(())
    }

    fn defer_snapshot_attempt(&self, index: u64) {
        self.snapshot_retry_at.store(
            index.saturating_add(DEFAULT_SNAPSHOT_LOG_THRESHOLD),
            Ordering::Release,
        );
    }
}

fn read_index_worker(node: Arc<RaftNode>, receiver: Receiver<ReadIndexRequest>) {
    let mut connection = None;
    while let Ok(first) = receiver.recv() {
        let queued =
            std::iter::once(first).chain(receiver.try_iter().take(MAX_READ_INDEX_BATCH - 1));
        let (role, term, leader_id) = {
            let core = node.core.lock().unwrap_or_else(|p| p.into_inner());
            (core.role, core.current_term, core.leader_id)
        };
        let mut batch = Vec::new();
        for request in queued {
            if Instant::now() >= request.deadline {
                let _ = request.response.send(Err(io::Error::new(
                    io::ErrorKind::TimedOut,
                    "read index confirmation timed out",
                )));
            } else if role != Role::Follower
                || term != request.leader.term
                || leader_id != Some(request.leader.id)
            {
                let _ = request.response.send(Err(not_leader(leader_id)));
            } else {
                batch.push(request);
            }
        }
        let Some(first) = batch.first() else { continue };
        // Every request joined this batch before its fresh quorum round began.
        let deadline = batch.iter().map(|request| request.deadline).max().unwrap();
        node.replication
            .forwarded_read_requests
            .fetch_add(batch.len() as u64, Ordering::Relaxed);
        let result = node.forward_read_index(first.leader, deadline, &mut connection);
        for request in batch {
            let reply = match &result {
                Ok(index) => Ok(*index),
                Err(error) => Err(io::Error::new(error.kind(), error.to_string())),
            };
            let _ = request.response.send(reply);
        }
    }
}

fn proposal_worker(node: Arc<RaftNode>, receiver: Receiver<ProposalEvent>) {
    loop {
        // Drain recovered commits on every role, even with no client traffic.
        // A busy queue must not starve application on a follower either.
        let (pending, finalize_configuration) = {
            let core = node.core.lock().unwrap_or_else(|p| p.into_inner());
            (
                core.last_applied < core.commit_index,
                core.role == Role::Leader
                    && core.membership.outgoing.is_some()
                    && core.commit_index >= core.membership.index,
            )
        };
        if pending && let Err(error) = node.try_apply_committed() {
            eprintln!("node {} could not apply commits: {error}", node.id);
            thread::sleep(Duration::from_millis(100));
        }
        if finalize_configuration && let Err(error) = node.finish_configuration() {
            eprintln!(
                "node {} could not finalize its voter configuration: {error}",
                node.id
            );
            thread::sleep(Duration::from_millis(100));
        }
        let first = match receiver.recv_timeout(Duration::from_millis(10)) {
            Ok(ProposalEvent::Write(request)) => request,
            Err(mpsc::RecvTimeoutError::Disconnected) => return,
            Ok(ProposalEvent::WakeForApply) | Err(mpsc::RecvTimeoutError::Timeout) => continue,
        };
        let deadline = Instant::now() + PROPOSAL_BATCH_WINDOW;
        let mut batch = Vec::with_capacity(MAX_PROPOSAL_BATCH);
        batch.push(first);
        while batch.len() < MAX_PROPOSAL_BATCH {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            match receiver.recv_timeout(remaining) {
                Ok(ProposalEvent::Write(request)) => batch.push(request),
                Ok(ProposalEvent::WakeForApply)
                | Err(mpsc::RecvTimeoutError::Timeout | mpsc::RecvTimeoutError::Disconnected) => {
                    break;
                }
            }
        }
        node.propose_batch(batch);
    }
}

fn advance_commit(core: &mut Core, local: u64) {
    let last = last_log_index(core.base_index, &core.log);
    if last <= core.commit_index {
        return;
    }
    let index = core.membership.quorum_index(|id| {
        if id == local {
            last
        } else {
            core.match_index.get(&id).copied().unwrap_or(0)
        }
    });
    // Terms are monotonic, so an older term at this index rules out any
    // earlier current-term entry in the quorum's replicated prefix.
    if index > core.commit_index
        && term_at(core.base_index, core.base_term, &core.log, index) == Some(core.current_term)
    {
        core.commit_index = index;
        if index >= core.membership.index && !core.membership.contains(local) {
            core.role = Role::Follower;
            core.leader_id = None;
            core.leader_activity = None;
        }
    }
}

fn connect_peer(address: &str, timeout: Duration) -> io::Result<TcpStream> {
    let socket = address.to_socket_addrs()?.next().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "peer address resolved to no sockets",
        )
    })?;
    let stream = TcpStream::connect_timeout(&socket, timeout)?;
    stream.set_nodelay(true)?;
    Ok(stream)
}

fn rpc(address: &str, message: &Message) -> io::Result<Message> {
    let mut stream = connect_peer(address, Duration::from_millis(300))?;
    stream.set_read_timeout(Some(Duration::from_millis(350)))?;
    stream.set_write_timeout(Some(Duration::from_millis(350)))?;
    write_frame(&mut stream, message)?;
    read_frame(&mut stream)
}

fn rpc_before_deadline(address: &str, message: &Message, deadline: Instant) -> io::Result<Message> {
    let mut stream = connect_peer(
        address,
        remaining_rpc_time(deadline)?.min(Duration::from_millis(300)),
    )?;
    stream.set_write_timeout(Some(remaining_rpc_time(deadline)?))?;
    write_frame(&mut stream, message)?;
    stream.set_read_timeout(Some(remaining_rpc_time(deadline)?))?;
    read_frame(&mut stream)
}

fn remaining_rpc_time(deadline: Instant) -> io::Result<Duration> {
    let timeout = deadline.saturating_duration_since(Instant::now());
    if timeout.is_zero() {
        return Err(io::Error::new(
            io::ErrorKind::TimedOut,
            "peer RPC deadline expired",
        ));
    }
    Ok(timeout)
}

fn not_leader(leader: Option<u64>) -> io::Error {
    io::Error::new(
        io::ErrorKind::NotConnected,
        leader.map_or_else(
            || "this node is not the leader; leader is unknown".to_owned(),
            |id| format!("this node is not the leader; leader ID is {id}"),
        ),
    )
}

fn election_timeout_for(id: u64, nanos: u64, base_ms: u64) -> Duration {
    let jitter_window_ms = DEFAULT_ELECTION_TIMEOUT_JITTER_MS.max(base_ms / 2);
    let jitter = id.wrapping_mul(0x9e37_79b9_7f4a_7c15).wrapping_add(nanos) % jitter_window_ms;
    Duration::from_millis(base_ms.saturating_add(jitter))
}

fn election_timeout(id: u64) -> Duration {
    let nanos = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .unwrap_or_default()
        .subsec_nanos() as u64;
    election_timeout_for(id, nanos, election_timeout_base_ms())
}

fn quorum_activity_window() -> Duration {
    Duration::from_millis(2 * election_timeout_base_ms())
}

#[cfg(test)]
mod election_timeout_tests {
    use super::*;

    #[test]
    fn jitter_window_preserves_default_and_scales_for_slow_test_nodes() {
        for (base_ms, window_ms) in [
            (
                DEFAULT_ELECTION_TIMEOUT_BASE_MS,
                DEFAULT_ELECTION_TIMEOUT_JITTER_MS,
            ),
            (5_000, 2_500),
        ] {
            let mut observed = (0..window_ms)
                .map(|nanos| election_timeout_for(0, nanos, base_ms).as_millis() as u64)
                .collect::<Vec<_>>();
            observed.sort_unstable();

            assert_eq!(observed, (base_ms..base_ms + window_ms).collect::<Vec<_>>());
        }
    }

    #[test]
    fn jitter_remains_inside_configured_window_for_all_node_ids() {
        for (base_ms, window_ms) in [(220, 180), (5_000, 2_500)] {
            for id in [0, 1, 2, 17, u64::MAX] {
                for nanos in [0, 1, 123_456_789, 999_999_999, u64::MAX] {
                    let timeout_ms = election_timeout_for(id, nanos, base_ms).as_millis() as u64;
                    assert!((base_ms..base_ms + window_ms).contains(&timeout_ms));
                }
            }
        }
    }
}

fn persist_applied_index(directory: &Path, index: u64) -> io::Result<()> {
    let path = directory.join("raft.applied");
    let temporary = directory.join("raft.applied.tmp");
    let mut bytes = Vec::with_capacity(20);
    bytes.extend_from_slice(APPLIED_MAGIC);
    bytes.extend_from_slice(&index.to_be_bytes());
    let checksum = crc32(&bytes);
    bytes.extend_from_slice(&checksum.to_be_bytes());
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&temporary)?;
    file.write_all(&bytes)?;
    file.sync_all()?;
    drop(file);
    fs::rename(&temporary, &path)?;
    File::open(directory)?.sync_all()
}

fn load_applied_index(directory: &Path, base_index: u64, last_index: u64) -> io::Result<u64> {
    let path = directory.join("raft.applied");
    if !path.exists() {
        return Ok(base_index);
    }
    let bytes = fs::read(path)?;
    if bytes.len() != 20 || &bytes[..8] != APPLIED_MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid Raft applied-index checkpoint",
        ));
    }
    let checksum = u32::from_be_bytes(bytes[16..20].try_into().unwrap());
    if crc32(&bytes[..16]) != checksum {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Raft applied-index checkpoint checksum mismatch",
        ));
    }
    let index = u64::from_be_bytes(bytes[8..16].try_into().unwrap());
    if index < base_index || index > last_index {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Raft applied-index checkpoint is outside the retained log",
        ));
    }
    Ok(index)
}

fn write_meta(directory: &Path, term: u64, vote: Option<u64>) -> io::Result<()> {
    let path = directory.join("raft.meta");
    let temporary = directory.join("raft.meta.tmp");
    let mut bytes = Vec::with_capacity(28);
    bytes.extend_from_slice(META_MAGIC);
    bytes.extend_from_slice(&term.to_be_bytes());
    bytes.extend_from_slice(&vote.unwrap_or(u64::MAX).to_be_bytes());
    let checksum = crc32(&bytes);
    bytes.extend_from_slice(&checksum.to_be_bytes());
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&temporary)?;
    file.write_all(&bytes)?;
    file.sync_all()?;
    drop(file);
    fs::rename(temporary, path)?;
    File::open(directory)?.sync_all()
}

fn load_meta(path: &Path) -> io::Result<(u64, Option<u64>)> {
    let bytes = fs::read(path)?;
    if bytes.len() != 28 || &bytes[..8] != META_MAGIC {
        return Err(invalid("invalid Raft metadata file"));
    }
    let checksum = u32::from_be_bytes(bytes[24..28].try_into().unwrap());
    if crc32(&bytes[..24]) != checksum {
        return Err(invalid("Raft metadata checksum mismatch"));
    }
    let term = u64::from_be_bytes(bytes[8..16].try_into().unwrap());
    let vote = u64::from_be_bytes(bytes[16..24].try_into().unwrap());
    Ok((term, if vote == u64::MAX { None } else { Some(vote) }))
}

fn write_log_file(
    path: &Path,
    base_index: u64,
    base_term: u64,
    entries: &[LogEntry],
) -> io::Result<Vec<u64>> {
    if (base_index == 0) != (base_term == 0) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "Raft journal base index and term must both be zero or non-zero",
        ));
    }
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(path)?;
    let mut header = Vec::with_capacity(LOG_HEADER_BYTES as usize);
    header.extend_from_slice(LOG_MAGIC);
    header.extend_from_slice(&base_index.to_be_bytes());
    header.extend_from_slice(&base_term.to_be_bytes());
    let checksum = crc32(&header);
    header.extend_from_slice(&checksum.to_be_bytes());
    file.write_all(&header)?;
    let mut offsets = Vec::with_capacity(entries.len() + 1);
    offsets.push(LOG_HEADER_BYTES);
    let mut previous_term = base_term;
    for entry in entries {
        if entry.term == 0 || entry.term < previous_term {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "Raft journal terms are not monotonic from its base",
            ));
        }
        previous_term = entry.term;
    }
    write_log_entries(&mut file, LOG_HEADER_BYTES, entries, &mut offsets)?;
    file.sync_all()?;
    Ok(offsets)
}

fn write_log_entries(
    file: &mut File,
    mut offset: u64,
    entries: &[LogEntry],
    offsets: &mut Vec<u64>,
) -> io::Result<()> {
    let mut writer = BufWriter::with_capacity(64 * 1024, file);
    let mut frame = Vec::new();
    let result = (|| {
        for entry in entries {
            offset = write_log_entry(&mut writer, entry, &mut frame, offset)?;
            offsets.push(offset);
        }
        writer.flush()
    })();
    // The caller owns rollback or publication. Discard buffered bytes on an
    // error so dropping the writer cannot issue an extra write.
    let _ = writer.into_parts();
    result
}

fn write_log_entry(
    writer: &mut impl Write,
    entry: &LogEntry,
    frame: &mut Vec<u8>,
    offset: u64,
) -> io::Result<u64> {
    validate_command(&entry.command)?;
    let capacity = command_encoded_len(&entry.command)?
        .checked_add(16)
        .ok_or_else(|| io::Error::other("Raft log entry size overflow"))?;
    frame.clear();
    frame.reserve_exact(capacity);
    frame.extend_from_slice(&[0; 4]);
    frame.extend_from_slice(&entry.term.to_be_bytes());
    encode_command(frame, &entry.command)?;
    let body_len = u32::try_from(frame.len() - 4)
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "Raft log entry is too large"))?;
    let checksum = crc32(&frame[4..]);
    frame[..4].copy_from_slice(&body_len.to_be_bytes());
    frame.extend_from_slice(&checksum.to_be_bytes());
    let end = offset
        .checked_add(frame.len() as u64)
        .filter(|&end| end <= MAX_RAFT_LOG_BYTES)
        .ok_or_else(|| {
            io::Error::new(
                io::ErrorKind::OutOfMemory,
                "Raft log reached its configured size limit",
            )
        })?;
    writer.write_all(frame)?;
    Ok(end)
}

fn rewrite_log_file(
    directory: &Path,
    base_index: u64,
    base_term: u64,
    entries: &[LogEntry],
) -> io::Result<Vec<u64>> {
    let temporary = directory.join("raft.log.tmp");
    let offsets = write_log_file(&temporary, base_index, base_term, entries)?;
    fs::rename(&temporary, directory.join("raft.log"))?;
    File::open(directory)?.sync_all()?;
    Ok(offsets)
}

fn read_log(path: &Path) -> io::Result<(u64, u64, Vec<LogEntry>, Vec<u64>)> {
    let file = OpenOptions::new().read(true).write(true).open(path)?;
    let file_len = file.metadata()?.len();
    if file_len > MAX_RAFT_LOG_BYTES {
        return Err(invalid("Raft log exceeds the configured size limit"));
    }
    let mut reader = BufReader::with_capacity(64 * 1024, file);
    let mut magic = [0u8; 8];
    reader
        .read_exact(&mut magic)
        .map_err(|_| invalid("truncated Raft log header"))?;
    let (base_index, base_term, header_bytes) = if &magic == LOG_MAGIC_V1 {
        let mut checksum = [0u8; 4];
        reader
            .read_exact(&mut checksum)
            .map_err(|_| invalid("truncated Raft log header"))?;
        if u32::from_be_bytes(checksum) != crc32(LOG_MAGIC_V1) {
            return Err(invalid("invalid Raft log header checksum"));
        }
        (0, 0, LEGACY_LOG_HEADER_BYTES)
    } else if &magic == LOG_MAGIC {
        let mut header_tail = [0u8; 20];
        reader
            .read_exact(&mut header_tail)
            .map_err(|_| invalid("truncated Raft log header"))?;
        let base_index = u64::from_be_bytes(header_tail[0..8].try_into().unwrap());
        let base_term = u64::from_be_bytes(header_tail[8..16].try_into().unwrap());
        let expected = u32::from_be_bytes(header_tail[16..20].try_into().unwrap());
        let mut header = Vec::with_capacity(LOG_HEADER_BYTES as usize);
        header.extend_from_slice(&magic);
        header.extend_from_slice(&header_tail[..16]);
        if expected != crc32(&header) || (base_index == 0) != (base_term == 0) {
            return Err(invalid("invalid Raft log header or base metadata"));
        }
        (base_index, base_term, LOG_HEADER_BYTES)
    } else {
        return Err(invalid("invalid Raft log header"));
    };

    let mut entries = Vec::new();
    let mut offsets = vec![header_bytes];
    let mut position = header_bytes;
    let mut previous_term = base_term;
    let mut body_buffer = Vec::new();
    while file_len - position >= 4 {
        let mut length_bytes = [0u8; 4];
        reader.read_exact(&mut length_bytes)?;
        let body_len = u32::from_be_bytes(length_bytes) as usize;
        if !(9..=MAX_REPLICATED_DATA_BYTES + 32).contains(&body_len) {
            return Err(invalid("Raft log entry length is out of range"));
        }
        let frame_len = 4u64 + body_len as u64 + 4;
        if frame_len > file_len - position {
            break;
        }
        if body_buffer.len() < body_len {
            body_buffer = vec![0; body_len];
        }
        let body = &mut body_buffer[..body_len];
        reader.read_exact(body)?;
        let mut checksum_bytes = [0u8; 4];
        reader.read_exact(&mut checksum_bytes)?;
        if u32::from_be_bytes(checksum_bytes) != crc32(body) {
            return Err(invalid("Raft log entry checksum mismatch"));
        }
        let mut decoder = StateDecoder {
            bytes: body,
            position: 0,
        };
        let entry = LogEntry {
            term: decoder.u64()?,
            command: decoder.command()?,
        };
        if decoder.position != body.len() || entry.term == 0 || entry.term < previous_term {
            return Err(invalid("Raft log contains an invalid entry"));
        }
        validate_command(&entry.command)?;
        previous_term = entry.term;
        entries.push(entry);
        if entries.len() > MAX_LOG_ENTRIES {
            return Err(invalid("Raft log entry count exceeds its configured limit"));
        }
        position += frame_len;
        offsets.push(position);
    }
    if position != file_len {
        let file = reader.into_inner();
        file.set_len(position)?;
        file.sync_all()?;
    }
    Ok((base_index, base_term, entries, offsets))
}

fn load_state(path: &Path) -> io::Result<(u64, Option<u64>, Vec<LogEntry>)> {
    if !path.exists() {
        return Ok((0, None, Vec::new()));
    }
    let metadata = fs::metadata(path)?;
    if metadata.len() > MAX_LEGACY_STATE_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Raft state exceeds the configured limit",
        ));
    }
    let bytes = fs::read(path)?;
    if bytes.len() < 36 || &bytes[0..8] != STATE_MAGIC {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "invalid Raft state file",
        ));
    }
    let checksum_offset = bytes.len() - 4;
    let checksum = u32::from_be_bytes(bytes[checksum_offset..].try_into().unwrap());
    if crc32(&bytes[..checksum_offset]) != checksum {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Raft state checksum mismatch",
        ));
    }
    let mut decoder = StateDecoder {
        bytes: &bytes[..checksum_offset],
        position: 8,
    };
    let term = decoder.u64()?;
    let vote = decoder.u64()?;
    let count = decoder.u64()?;
    if count > MAX_LOG_ENTRIES as u64 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Raft log entry count is too large",
        ));
    }
    let remaining = checksum_offset
        .checked_sub(decoder.position)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "invalid Raft state length"))?;
    if count > (remaining / 9) as u64 {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Raft log count exceeds the remaining state bytes",
        ));
    }
    let mut log = Vec::with_capacity(count as usize);
    let mut previous_entry_term = 0;
    for _ in 0..count {
        let entry = LogEntry {
            term: decoder.u64()?,
            command: decoder.command()?,
        };
        validate_command(&entry.command)?;
        if entry.term == 0 || entry.term < previous_entry_term || entry.term > term {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Raft log terms are not monotonic or exceed current_term",
            ));
        }
        previous_entry_term = entry.term;
        log.push(entry);
    }
    if decoder.position != checksum_offset {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Raft state has trailing bytes",
        ));
    }
    Ok((term, if vote == u64::MAX { None } else { Some(vote) }, log))
}

fn validate_command(command: &Command) -> io::Result<()> {
    let (key, value_len, overhead) = match command {
        Command::Noop => return Ok(()),
        Command::Configuration { voters, outgoing } => {
            return if outgoing.as_ref() == Some(voters) {
                Err(invalid("joint Raft voter sets must differ"))
            } else {
                Ok(())
            };
        }
        Command::Put(key, value) => (key, value.len(), 0),
        Command::Delete(key) => (key, 0, 0),
        Command::Sequenced(request, mutation) => {
            if request.client_id == 0 || request.sequence == 0 {
                return Err(invalid("client ID and request sequence must be nonzero"));
            }
            match mutation {
                Mutation::Put(key, value) => (key, value.len(), SEQUENCE_BYTES),
                Mutation::Delete(key) => (key, 0, SEQUENCE_BYTES),
            }
        }
    };
    if key.is_empty() {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Raft log commands must have non-empty keys",
        ));
    }
    let command_data_len = key
        .len()
        .checked_add(value_len)
        .and_then(|size| size.checked_add(overhead))
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidData, "Raft command is too large"))?;
    if command_data_len > MAX_REPLICATED_DATA_BYTES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidData,
            "Raft command exceeds the replicated frame size limit",
        ));
    }
    Ok(())
}

fn encode_command(output: &mut Vec<u8>, command: &Command) -> io::Result<()> {
    match command {
        Command::Noop => output.push(0),
        Command::Put(key, value) => {
            output.push(1);
            encode_bytes(output, key)?;
            encode_bytes(output, value)?;
        }
        Command::Delete(key) => {
            output.push(2);
            encode_bytes(output, key)?;
        }
        Command::Sequenced(request, mutation) => {
            output.push(if matches!(mutation, Mutation::Put(..)) {
                3
            } else {
                4
            });
            output.extend_from_slice(&request.client_id.to_be_bytes());
            output.extend_from_slice(&request.sequence.to_be_bytes());
            match mutation {
                Mutation::Put(key, value) => {
                    encode_bytes(output, key)?;
                    encode_bytes(output, value)?;
                }
                Mutation::Delete(key) => encode_bytes(output, key)?,
            }
        }
        Command::Configuration { voters, outgoing } => {
            output.push(5);
            encode_bytes(output, &encode_configuration(voters, outgoing.as_ref()))?;
        }
    }
    Ok(())
}

pub(crate) fn command_encoded_len(command: &Command) -> io::Result<usize> {
    let length = match command {
        Command::Noop => return Ok(1),
        Command::Put(key, value) => 9usize
            .checked_add(key.len())
            .and_then(|length| length.checked_add(value.len())),
        Command::Delete(key) => 5usize.checked_add(key.len()),
        Command::Sequenced(_, Mutation::Put(key, value)) => (SEQUENCE_BYTES + 9)
            .checked_add(key.len())
            .and_then(|length| length.checked_add(value.len())),
        Command::Sequenced(_, Mutation::Delete(key)) => (SEQUENCE_BYTES + 5).checked_add(key.len()),
        Command::Configuration { voters, outgoing } => {
            return Ok(5 + configuration_size(voters, outgoing.as_ref()));
        }
    };
    length.ok_or_else(|| io::Error::other("Raft command size overflow"))
}

fn encode_bytes(output: &mut Vec<u8>, value: &[u8]) -> io::Result<()> {
    let length = u32::try_from(value.len()).map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "Raft command field is too large",
        )
    })?;
    output.extend_from_slice(&length.to_be_bytes());
    output.extend_from_slice(value);
    Ok(())
}

struct StateDecoder<'a> {
    bytes: &'a [u8],
    position: usize,
}

impl StateDecoder<'_> {
    fn u128(&mut self) -> io::Result<u128> {
        Ok(u128::from_be_bytes(self.take(16)?.try_into().unwrap()))
    }
    fn take(&mut self, length: usize) -> io::Result<&[u8]> {
        let end = self.position.checked_add(length).ok_or_else(|| {
            io::Error::new(io::ErrorKind::InvalidData, "Raft state offset overflow")
        })?;
        if end > self.bytes.len() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "truncated Raft state",
            ));
        }
        let value = &self.bytes[self.position..end];
        self.position = end;
        Ok(value)
    }
    fn u8(&mut self) -> io::Result<u8> {
        Ok(self.take(1)?[0])
    }
    fn u32(&mut self) -> io::Result<u32> {
        Ok(u32::from_be_bytes(self.take(4)?.try_into().unwrap()))
    }
    fn u64(&mut self) -> io::Result<u64> {
        Ok(u64::from_be_bytes(self.take(8)?.try_into().unwrap()))
    }
    fn bytes(&mut self) -> io::Result<Vec<u8>> {
        let length = self.u32()? as usize;
        if length > 64 * 1024 * 1024 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "Raft command field is too large",
            ));
        }
        Ok(self.take(length)?.to_vec())
    }
    fn command(&mut self) -> io::Result<Command> {
        match self.u8()? {
            0 => Ok(Command::Noop),
            1 => Ok(Command::Put(self.bytes()?, self.bytes()?)),
            2 => Ok(Command::Delete(self.bytes()?)),
            tag @ (3 | 4) => {
                let request = ClientSequence {
                    client_id: self.u128()?,
                    sequence: self.u64()?,
                };
                let key = self.bytes()?;
                let mutation = if tag == 3 {
                    Mutation::Put(key, self.bytes()?)
                } else {
                    Mutation::Delete(key)
                };
                Ok(Command::Sequenced(request, mutation))
            }
            5 => {
                let (voters, outgoing) = decode_configuration(&self.bytes()?)?;
                Ok(Command::Configuration { voters, outgoing })
            }
            _ => Err(io::Error::new(
                io::ErrorKind::InvalidData,
                "unknown Raft command",
            )),
        }
    }
}

#[cfg(test)]
mod applied_checkpoint_tests {
    use super::*;
    use std::sync::atomic::{AtomicU64, Ordering};

    static NEXT_DIRECTORY: AtomicU64 = AtomicU64::new(0);

    #[test]
    fn append_conflict_hint_preserves_term_and_snapshot_boundaries() {
        let log: Vec<_> = [2, 2, 4, 4, 7]
            .into_iter()
            .map(|term| LogEntry {
                term,
                command: Command::Noop,
            })
            .collect();
        for (index, term, expected) in [
            (63, 2, Some(65)),
            (64, 1, Some(64)),
            (64, 2, None),
            (66, 1, Some(65)),
            (68, 3, Some(67)),
            (68, 4, None),
            (69, 8, Some(69)),
            (72, 7, Some(70)),
        ] {
            assert_eq!(append_conflict_index(64, 2, &log, index, term), expected);
        }
        assert_eq!(append_conflict_index(0, 0, &[], 0, 0), None);
        assert_eq!(append_conflict_index(0, 0, &[], 1, 1), Some(1));
    }

    fn test_directory(label: &str) -> io::Result<PathBuf> {
        let id = NEXT_DIRECTORY.fetch_add(1, Ordering::Relaxed);
        let path =
            std::env::temp_dir().join(format!("p3-raft-{label}-{}-{id}", std::process::id()));
        fs::create_dir_all(&path)?;
        Ok(path)
    }

    #[test]
    fn applied_checkpoint_round_trips_and_rejects_invalid_state() -> io::Result<()> {
        let directory = test_directory("checkpoint")?;
        persist_applied_index(&directory, 64)?;
        assert_eq!(load_applied_index(&directory, 0, 128)?, 64);
        assert!(load_applied_index(&directory, 0, 63).is_err());

        let checkpoint = directory.join("raft.applied");
        let mut bytes = fs::read(&checkpoint)?;
        bytes[9] ^= 1;
        fs::write(&checkpoint, bytes)?;
        let error = load_applied_index(&directory, 0, 128).unwrap_err();
        assert!(error.to_string().contains("checksum"));
        fs::remove_dir_all(directory)?;
        Ok(())
    }

    #[test]
    fn append_only_log_recovers_torn_tail_and_replaces_conflicting_suffix() -> io::Result<()> {
        let directory = test_directory("journal")?;
        let entry = |value: &[u8]| LogEntry {
            term: 1,
            command: Command::Put(b"key".to_vec(), value.to_vec()),
        };
        let first = vec![entry(b"one"), entry(b"old")];
        let (mut persistence, _, _, _, _, loaded, _) = RaftPersistence::open(&directory)?;
        assert!(loaded.is_empty());
        persistence.persist(1, Some(7), &first, None)?;

        let replacement = vec![entry(b"one"), entry(&vec![0x3f; 64 * 1024]), entry(b"new")];
        persistence.persist(1, Some(7), &replacement, Some(1))?;
        let valid_offsets = persistence.log_offsets.clone();
        let valid_length = *valid_offsets.last().unwrap() as usize;
        let mut extended = replacement.clone();
        extended.push(entry(b"next"));
        persistence.persist(1, Some(7), &extended, None)?;
        drop(persistence);

        let log_path = directory.join("raft.log");
        let complete = fs::read(&log_path)?;
        // Leave an incomplete length prefix, body, or checksum in the final frame.
        for torn_length in [valid_length + 3, valid_length + 8, complete.len() - 1] {
            fs::write(&log_path, &complete[..torn_length])?;
            let (persistence, term, vote, _, _, loaded, _) = RaftPersistence::open(&directory)?;
            assert_eq!(term, 1);
            assert_eq!(vote, Some(7));
            assert_eq!(loaded, replacement);
            assert_eq!(persistence.log_offsets, valid_offsets);
            assert_eq!(fs::read(&log_path)?, complete[..valid_length]);
        }

        let (mut persistence, _, _, _, _, _, _) = RaftPersistence::open(&directory)?;
        persistence.persist(1, Some(7), &extended, None)?;
        drop(persistence);
        let (persistence, _, _, _, _, loaded, _) = RaftPersistence::open(&directory)?;
        assert_eq!(loaded, extended);
        assert_eq!(fs::read(&log_path)?, complete);
        drop(persistence);
        fs::remove_dir_all(directory)?;
        Ok(())
    }

    #[test]
    fn append_only_log_rejects_invalid_length_at_eof() -> io::Result<()> {
        let directory = test_directory("invalid-log-length")?;
        let log_path = directory.join("raft.log");
        write_log_file(&log_path, 0, 0, &[])?;
        let mut bytes = fs::read(&log_path)?;
        bytes.extend_from_slice(&0u32.to_be_bytes());
        fs::write(&log_path, &bytes)?;

        let error = read_log(&log_path).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert!(error.to_string().contains("length is out of range"));
        assert_eq!(fs::read(&log_path)?, bytes);
        fs::remove_dir_all(directory)?;
        Ok(())
    }

    #[test]
    fn journal_append_rolls_back_a_partially_written_batch() -> io::Result<()> {
        let directory = test_directory("journal-rollback")?;
        let first = LogEntry {
            term: 1,
            command: Command::Put(b"existing".to_vec(), b"value".to_vec()),
        };
        let (mut persistence, _, _, _, _, _, _) = RaftPersistence::open(&directory)?;
        persistence.persist(1, None, std::slice::from_ref(&first), None)?;
        let path = directory.join("raft.log");
        let original = fs::read(&path)?;
        let offsets = persistence.log_offsets.clone();
        let syncs = persistence.log_syncs;
        let records_synced = persistence.log_entries_synced;

        let large = LogEntry {
            term: 1,
            command: Command::Put(b"large".to_vec(), vec![7; 96 * 1024]),
        };
        let invalid = LogEntry {
            term: 1,
            command: Command::Delete(Vec::new()),
        };
        // The first frame is larger than the write buffer, so the second
        // frame fails validation after bytes have reached the file.
        let error = persistence
            .append_log(&[large.clone(), invalid])
            .unwrap_err();
        assert!(error.to_string().contains("non-empty keys"));
        assert_eq!(fs::read(&path)?, original);
        assert_eq!(persistence.log_offsets, offsets);
        assert_eq!(persistence.log_syncs, syncs);
        assert_eq!(persistence.log_entries_synced, records_synced);

        persistence.append_log(std::slice::from_ref(&large))?;
        let offsets = persistence.log_offsets.clone();
        drop(persistence);
        let (_, _, entries, reopened_offsets) = read_log(&path)?;
        assert_eq!(entries, [first, large]);
        assert_eq!(reopened_offsets, offsets);
        fs::remove_dir_all(directory)?;
        Ok(())
    }

    #[test]
    fn legacy_v1_journal_remains_readable_and_rewrites_as_v2() -> io::Result<()> {
        let directory = test_directory("legacy-journal")?;
        let entry = LogEntry {
            term: 1,
            command: Command::Put(b"legacy".to_vec(), b"value".to_vec()),
        };
        let log_path = directory.join("raft.log");
        let mut file = File::create(&log_path)?;
        file.write_all(LOG_MAGIC_V1)?;
        file.write_all(&crc32(LOG_MAGIC_V1).to_be_bytes())?;
        write_log_entry(&mut file, &entry, &mut Vec::new(), LEGACY_LOG_HEADER_BYTES)?;
        file.sync_all()?;
        drop(file);
        write_meta(&directory, 1, None)?;

        let (mut persistence, _, _, base_index, base_term, entries, _) =
            RaftPersistence::open(&directory)?;
        assert_eq!(base_index, 0);
        assert_eq!(base_term, 0);
        assert_eq!(entries, vec![entry.clone()]);
        let replacement = LogEntry {
            term: 1,
            command: Command::Delete(b"legacy".to_vec()),
        };
        persistence.persist(1, None, &[entry, replacement], Some(1))?;
        drop(persistence);
        assert_eq!(&fs::read(log_path)?[..8], LOG_MAGIC);
        fs::remove_dir_all(directory)?;
        Ok(())
    }

    #[test]
    fn append_only_log_rejects_complete_frame_checksum_corruption() -> io::Result<()> {
        let directory = test_directory("corrupt-log")?;
        let entry = LogEntry {
            term: 1,
            command: Command::Delete(b"key".to_vec()),
        };
        let (mut persistence, _, _, _, _, _, _) = RaftPersistence::open(&directory)?;
        persistence.persist(1, None, &[entry], None)?;
        drop(persistence);

        let log_path = directory.join("raft.log");
        let mut bytes = fs::read(&log_path)?;
        let last = bytes.len() - 1;
        bytes[last] ^= 1;
        fs::write(&log_path, bytes)?;
        let reopen_result = RaftPersistence::open(&directory);
        assert!(matches!(reopen_result, Err(error) if error.to_string().contains("checksum")));
        fs::remove_dir_all(directory)?;
        Ok(())
    }

    #[test]
    #[ignore = "writes and times journal fixtures"]
    fn journal_write_probe() -> io::Result<()> {
        for (value_bytes, groups, batch_size) in [(64, 256, 64), (64 * 1024, 32, 16)] {
            let directory = test_directory("journal-write-probe")?;
            let entries: Vec<_> = (0..groups * batch_size)
                .map(|index| LogEntry {
                    term: 1,
                    command: Command::Put(
                        (index as u64).to_be_bytes().to_vec(),
                        vec![index as u8; value_bytes],
                    ),
                })
                .collect();
            let mut persistence = RaftPersistence::create(&directory, 1, None, &[])?;
            let started = Instant::now();
            for batch in entries.chunks(batch_size) {
                persistence.append_log(batch)?;
            }
            let append = started.elapsed();
            let append_offsets = persistence.log_offsets.clone();
            drop(persistence);

            let path = directory.join("raft.log");
            let bytes = fs::read(&path)?;
            let bytes_len = bytes.len();
            let checksum = crc32(&bytes);
            drop(bytes);
            let (_, _, reopened, offsets) = read_log(&path)?;
            assert_eq!(reopened, entries);
            assert_eq!(offsets, append_offsets);
            assert_eq!(offsets.last().copied(), Some(bytes_len as u64));
            drop(reopened);

            let started = Instant::now();
            let rewrite_offsets = rewrite_log_file(&directory, 0, 0, &entries)?;
            let rewrite = started.elapsed();
            let (_, _, reopened, offsets) = read_log(&path)?;
            assert_eq!(reopened, entries);
            assert_eq!(rewrite_offsets, append_offsets);
            assert_eq!(offsets, rewrite_offsets);
            assert_eq!(crc32(&fs::read(&path)?), checksum);
            println!(
                "journal_probe=value-bytes-{value_bytes} entries={} groups={groups} batch_size={batch_size} journal_bytes={bytes_len} journal_crc={checksum:08x} append_ms={:.3} rewrite_ms={:.3}",
                reopened.len(),
                append.as_secs_f64() * 1000.0,
                rewrite.as_secs_f64() * 1000.0,
            );
            fs::remove_dir_all(directory)?;
        }
        Ok(())
    }

    #[test]
    #[ignore = "writes and times journal recovery fixtures"]
    fn journal_recovery_probe() -> io::Result<()> {
        for (value_bytes, count) in [(64, 65_536), (64 * 1024, 1_024)] {
            let directory = test_directory("journal-recovery-probe")?;
            let path = directory.join("raft.log");
            let entries: Vec<_> = (0..count)
                .map(|index| {
                    let key = (index as u64).to_be_bytes().to_vec();
                    let command = if index % 32 == 0 {
                        Command::Delete(key)
                    } else {
                        Command::Put(key, vec![index as u8; value_bytes])
                    };
                    LogEntry {
                        term: if index < count / 2 { 3 } else { 4 },
                        command,
                    }
                })
                .collect();
            let written_offsets = write_log_file(&path, 17, 2, &entries)?;
            let bytes_len = fs::metadata(&path)?.len();
            // Read the fixture before timing to measure warm-cache recovery.
            let checksum = crc32(&fs::read(&path)?);

            let started = Instant::now();
            let (base_index, base_term, reopened, offsets) = read_log(&path)?;
            let elapsed = started.elapsed();

            assert_eq!((base_index, base_term), (17, 2));
            assert_eq!(reopened, entries);
            assert_eq!(offsets, written_offsets);
            assert_eq!(offsets.last().copied(), Some(bytes_len));
            assert_eq!(crc32(&fs::read(&path)?), checksum);
            println!(
                "journal_recovery=value-bytes-{value_bytes} entries={count} journal_bytes={bytes_len} journal_crc={checksum:08x} recovery_ms={:.3}",
                elapsed.as_secs_f64() * 1000.0,
            );
            fs::remove_dir_all(directory)?;
        }
        Ok(())
    }

    #[test]
    fn snapshot_compacts_the_journal_and_recovers_an_interrupted_rewrite() -> io::Result<()> {
        let directory = test_directory("snapshot-journal")?;
        let entries = vec![
            LogEntry {
                term: 1,
                command: Command::Noop,
            },
            LogEntry {
                term: 2,
                command: Command::Put(b"k".to_vec(), b"v".to_vec()),
            },
            LogEntry {
                term: 2,
                command: Command::Delete(b"old".to_vec()),
            },
        ];
        let (mut persistence, _, _, _, _, _, _) = RaftPersistence::open(&directory)?;
        persistence.persist(2, None, &entries, None)?;
        let snapshot = encode_snapshot(2, 2, vec![(b"k".to_vec(), b"v".to_vec())])?;
        persistence.persist_snapshot(&snapshot, &entries[2..])?;
        drop(persistence);

        let (persistence, _, _, base_index, base_term, suffix, recovered_snapshot) =
            RaftPersistence::open(&directory)?;
        assert_eq!(base_index, 2);
        assert_eq!(base_term, 2);
        assert_eq!(suffix, entries[2..]);
        let mut recovered_snapshot = recovered_snapshot.expect("durable snapshot");
        assert_eq!(
            recovered_snapshot.last_included_index,
            snapshot.last_included_index
        );
        assert_eq!(
            recovered_snapshot.last_included_term,
            snapshot.last_included_term
        );
        assert_eq!(
            recovered_snapshot.rows()?.collect::<io::Result<Vec<_>>>()?,
            snapshot.entries
        );
        drop(recovered_snapshot);
        drop(persistence);

        // Simulate a crash after publishing a snapshot whose index extends past
        // the old journal, but before replacing that journal.
        let interrupted = test_directory("snapshot-interrupted")?;
        let (mut persistence, _, _, _, _, _, _) = RaftPersistence::open(&interrupted)?;
        persistence.persist(1, None, &entries[..1], None)?;
        drop(persistence);
        let ahead = encode_snapshot(20, 1, vec![(b"new".to_vec(), b"state".to_vec())])?;
        fs::write(interrupted.join("raft.snapshot"), &ahead.bytes)?;

        let (persistence, _, _, base_index, base_term, suffix, recovered) =
            RaftPersistence::open(&interrupted)?;
        assert_eq!(base_index, 20);
        assert_eq!(base_term, 1);
        assert!(suffix.is_empty());
        let mut recovered = recovered.expect("durable snapshot");
        assert_eq!(
            recovered.rows()?.collect::<io::Result<Vec<_>>>()?,
            ahead.entries
        );
        drop(recovered);
        drop(persistence);
        fs::remove_dir_all(directory)?;
        fs::remove_dir_all(interrupted)?;
        Ok(())
    }

    #[test]
    fn snapshot_source_keeps_open_generation_and_rejects_a_corrupt_replacement() -> io::Result<()> {
        let directory = test_directory("snapshot-source")?;
        let path = directory.join("raft.snapshot");
        let original = encode_snapshot(32, 1, vec![(b"key".to_vec(), b"first".to_vec())])?;
        fs::write(&path, &original.bytes)?;
        let mut source = SnapshotSource::open(&path, 32, 1)?;

        let mut replacement =
            encode_snapshot(64, 2, vec![(b"key".to_vec(), b"next".to_vec())])?.bytes;
        let trailer = replacement.last_mut().expect("snapshot has a checksum");
        *trailer ^= 1;
        let temporary = directory.join("replacement");
        fs::write(&temporary, &replacement)?;
        fs::rename(temporary, &path)?;

        source.validate_checksum()?;
        source.file.rewind()?;
        let mut bytes = Vec::new();
        source.file.read_to_end(&mut bytes)?;
        assert_eq!(bytes, original.bytes);
        assert!(SnapshotSource::open(&path, 32, 1).is_err());
        let error = SnapshotSource::open(&path, 64, 2)?
            .validate_checksum()
            .unwrap_err();
        assert!(error.to_string().contains("checksum"));
        drop(source);
        fs::remove_dir_all(directory)?;
        Ok(())
    }

    #[test]
    fn malformed_snapshot_cannot_advance_the_durable_journal() -> io::Result<()> {
        let directory = test_directory("snapshot-invalid-recovery")?;
        let (mut persistence, _, _, _, _, _, _) = RaftPersistence::open(&directory)?;
        let entry = LogEntry {
            term: 1,
            command: Command::Noop,
        };
        persistence.persist(1, None, &[entry], None)?;
        drop(persistence);
        let log_path = directory.join("raft.log");
        let original_log = fs::read(&log_path)?;

        let mut snapshot = encode_snapshot(8, 1, vec![(b"k".to_vec(), b"v".to_vec())])?.bytes;
        let value_length_offset = SNAPSHOT_PREFIX_BYTES + 8 + 4 + 1;
        snapshot[value_length_offset..value_length_offset + 4]
            .copy_from_slice(&100u32.to_be_bytes());
        let trailer = snapshot.len() - 4;
        let checksum = crc32(&snapshot[..trailer]);
        snapshot[trailer..].copy_from_slice(&checksum.to_be_bytes());
        fs::write(directory.join("raft.snapshot"), snapshot)?;

        let result = RaftPersistence::open(&directory);
        assert!(
            matches!(result, Err(error) if error.to_string().contains("truncated Raft snapshot"))
        );
        assert_eq!(fs::read(log_path)?, original_log);
        fs::remove_dir_all(directory)?;
        Ok(())
    }

    #[test]
    fn snapshot_validation_rejects_corruption_and_excessive_key_counts() -> io::Result<()> {
        let snapshot = encode_snapshot(8, 2, vec![(b"key".to_vec(), b"value".to_vec())])?;
        let mut corrupt = snapshot.bytes.clone();
        corrupt[9] ^= 1;
        assert!(
            decode_snapshot(corrupt)
                .unwrap_err()
                .to_string()
                .contains("checksum")
        );

        let mut excessive = Vec::new();
        excessive.extend_from_slice(SNAPSHOT_MAGIC);
        excessive.extend_from_slice(&8u64.to_be_bytes());
        excessive.extend_from_slice(&2u64.to_be_bytes());
        excessive.extend_from_slice(&((MAX_SNAPSHOT_ENTRIES as u64) + 1).to_be_bytes());
        excessive.extend_from_slice(&crc32(&excessive).to_be_bytes());
        assert!(
            decode_snapshot(excessive)
                .unwrap_err()
                .to_string()
                .contains("key count")
        );
        Ok(())
    }

    #[test]
    fn snapshot_streaming_preserves_rows_and_cleans_up_at_the_byte_limit() -> io::Result<()> {
        let directory = test_directory("snapshot-streaming-budget")?;
        let store = Store::open(&directory, StoreOptions::default())?;
        store.put(b"a", b"flushed")?;
        store.put(b"old", b"deleted")?;
        store.flush()?;
        store.delete(b"old")?;
        let large_value = vec![11; 128 * 1024];
        store.put(b"b", &large_value)?;

        let sessions = BTreeMap::from([(
            7,
            Session {
                sequence: 1,
                index: 8,
                digest: [42; 32],
            },
        )]);
        let membership = Membership::stable(8, Voters::new(vec![1, 2, 3])?);
        let expected = vec![
            (b"a".to_vec(), b"flushed".to_vec()),
            (b"b".to_vec(), large_value),
        ];
        let byte_limit = MIN_SNAPSHOT_BYTES
            + 12
            + configuration_size(&membership.voters, None)
            + 8
            + SESSION_BYTES
            + expected
                .iter()
                .map(|(key, value)| 8 + key.len() + value.len())
                .sum::<usize>();
        let staged = StagedSnapshot::from_store(
            &directory,
            (8, 2),
            &store,
            &sessions,
            Some(&membership),
            byte_limit,
        )?;
        assert_eq!(fs::metadata(&staged.path)?.len(), byte_limit as u64);
        let mut snapshot = SnapshotReader::open(&staged.path)?.expect("staged snapshot");
        assert_eq!(snapshot.rows()?.collect::<io::Result<Vec<_>>>()?, expected);
        assert_eq!(snapshot.sessions, sessions);
        assert_eq!(snapshot.membership.as_ref(), Some(&membership));
        drop(snapshot);
        let staged_path = staged.path.clone();
        drop(staged);
        assert!(!staged_path.exists());

        let result = StagedSnapshot::from_store(
            &directory,
            (8, 2),
            &store,
            &sessions,
            Some(&membership),
            byte_limit - 1,
        );
        assert_eq!(
            result.err().expect("snapshot exceeds its budget").kind(),
            io::ErrorKind::OutOfMemory,
        );
        assert!(!staged_path.exists());

        drop(store);
        fs::remove_dir_all(directory)?;
        Ok(())
    }

    #[test]
    fn client_session_snapshot_rejects_invalid_metadata() -> io::Result<()> {
        let sessions = BTreeMap::from([(
            1,
            Session {
                sequence: 7,
                index: 8,
                digest: [42; 32],
            },
        )]);
        let snapshot = encode_snapshot_with_sessions(8, 2, Vec::new(), &sessions, None)?;
        assert_eq!(decode_snapshot(snapshot.bytes.clone())?, snapshot);

        const SESSION_START: usize = 8 + 3 * 8 + 8;
        let mut corrupt = snapshot.bytes.clone();
        corrupt[SESSION_START + 32] ^= 1;
        assert!(
            decode_snapshot(corrupt)
                .unwrap_err()
                .to_string()
                .contains("checksum")
        );

        let mut invalid_index = snapshot.bytes;
        invalid_index[SESSION_START + 24..SESSION_START + 32].copy_from_slice(&9u64.to_be_bytes());
        invalid_index.truncate(invalid_index.len() - 4);
        invalid_index.extend_from_slice(&crc32(&invalid_index).to_be_bytes());
        assert!(
            decode_snapshot(invalid_index)
                .unwrap_err()
                .to_string()
                .contains("session metadata")
        );
        Ok(())
    }

    #[test]
    fn bootstrap_voters_survive_restart_and_reject_overrides() -> io::Result<()> {
        let directory = test_directory("bootstrap-voters")?;
        let voters = Voters::new(vec![3, 1, 2])?;
        assert_eq!(
            load_or_create_bootstrap(&directory, Some(voters.clone()), || unreachable!())?,
            voters
        );
        assert_eq!(
            load_or_create_bootstrap(&directory, None, || unreachable!())?,
            voters
        );
        let different = Voters::new(vec![1, 2, 4])?;
        assert!(
            load_or_create_bootstrap(&directory, Some(different), || unreachable!())
                .unwrap_err()
                .to_string()
                .contains("differ")
        );
        let path = directory.join("raft.bootstrap");
        let mut bytes = fs::read(&path)?;
        bytes[13] ^= 1;
        fs::write(path, bytes)?;
        assert!(
            load_or_create_bootstrap(&directory, None, || unreachable!())
                .unwrap_err()
                .to_string()
                .contains("checksum")
        );
        fs::remove_dir_all(directory)?;
        Ok(())
    }

    #[test]
    fn joint_membership_snapshot_retains_both_voter_sets() -> io::Result<()> {
        let voters = Voters::new(vec![1, 4, 5])?;
        let old = Voters::new(vec![1, 2, 3])?;
        let joint = Membership {
            index: 9,
            voters: voters.clone(),
            outgoing: Some(old),
        };
        let snapshot =
            encode_snapshot_with_sessions(11, 2, Vec::new(), &Sessions::new(), Some(&joint))?;
        let snapshot = decode_snapshot(snapshot.bytes)?;
        let recovered = snapshot.membership.expect("snapshot carries voter sets");
        assert_eq!(recovered, joint);
        assert!(!recovered.has_quorum(|id| matches!(id, 4 | 5)));
        assert!(!recovered.has_quorum(|id| matches!(id, 2 | 3)));
        assert!(recovered.has_quorum(|id| matches!(id, 1 | 2 | 5)));
        let matches = [0, 7, 9, 2, 14, 11];
        assert_eq!(recovered.quorum_index(|id| matches[id as usize]), 7);
        let larger = Membership::stable(0, Voters::new((1..=10).collect())?);
        assert_eq!(larger.quorum_index(|id| 2 * id), 10);
        let final_entry = LogEntry {
            term: 2,
            command: Command::Configuration {
                voters: voters.clone(),
                outgoing: None,
            },
        };
        assert_eq!(
            validate_membership_suffix(recovered, 11, &[final_entry], |_| true)?,
            Membership::stable(12, voters)
        );
        Ok(())
    }

    #[test]
    fn startup_cleanup_discards_an_interrupted_snapshot_transfer() -> io::Result<()> {
        let directory = test_directory("snapshot-transfer-cleanup")?;
        let staging_path = directory.join("raft.snapshot.installing");
        let snapshot_temp_path = directory.join("raft.snapshot.tmp");
        fs::write(&staging_path, b"partial snapshot chunk")?;
        fs::write(&snapshot_temp_path, b"unpublished snapshot")?;
        discard_interrupted_snapshot_staging(&directory)?;
        assert!(!staging_path.exists());
        assert!(!snapshot_temp_path.exists());
        discard_interrupted_snapshot_staging(&directory)?;
        fs::remove_dir_all(directory)?;
        Ok(())
    }

    #[test]
    fn installing_snapshot_replaces_follower_state_and_survives_restart() -> io::Result<()> {
        let directory = test_directory("snapshot-install")?;
        let (persistence, term, vote, base_index, base_term, log, _) =
            RaftPersistence::open(&directory)?;
        let store = Store::open(directory.join("kv"), StoreOptions::default())?;
        store.put(b"stale", b"must disappear")?;
        let (proposal_sender, _proposal_receiver) = mpsc::sync_channel(1);
        let mut peers = BTreeMap::new();
        peers.insert(1, "127.0.0.1:1".to_owned());
        let peer_connections = peers.keys().map(|peer| (*peer, Mutex::new(None))).collect();
        let node = RaftNode {
            id: 2,
            listen: "127.0.0.1:0".to_owned(),
            peers,
            peer_connections,
            pre_vote: false,
            read_index_sender: None,
            data_dir: directory.clone(),
            _directory_lock: DirectoryLock::acquire(&directory)?,
            store,
            persistence: Mutex::new(persistence),
            core: Mutex::new(Core {
                current_term: term.max(1),
                voted_for: vote,
                base_index,
                base_term,
                log,
                role: Role::Follower,
                leader_id: None,
                commit_index: base_index,
                last_applied: base_index,
                next_index: BTreeMap::new(),
                match_index: BTreeMap::new(),
                election_deadline: Instant::now(),
                leader_activity: None,
                outgoing_transfer: None,
                transfer_election: None,
                membership: Membership::stable(0, Voters::new(vec![1, 2])?),
                base_membership: Membership::stable(0, Voters::new(vec![1, 2])?),
            }),
            proposal_sender,
            apply: Mutex::new(AppliedState::default()),
            replication: Replication::default(),
            snapshot_installing: AtomicBool::new(false),
            fatal_error: Mutex::new(None),
            snapshot_retry_at: AtomicU64::new(0),
            incoming_snapshot: Mutex::new(None),
            single_snapshot_receive: Mutex::new(()),
            client_pool: ConnectionPool::new(DEFAULT_CONNECTION_WORKERS),
            peer_pool: None,
        };
        let snapshot = encode_snapshot(
            64,
            1,
            vec![
                (b"kept".to_vec(), b"snapshot-value".to_vec()),
                (b"z".to_vec(), b"last".to_vec()),
            ],
        )?;
        let header = SnapshotFrame {
            term: 2,
            leader_id: 1,
            last_included_index: 64,
            last_included_term: 1,
            length: snapshot.bytes.len(),
        };
        let mut partial = &snapshot.bytes[..snapshot.bytes.len() - 1];
        let error = node
            .receive_single_snapshot(header, &mut partial)
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
        assert!(!directory.join("raft.snapshot.single").exists());
        assert!(!directory.join("raft.snapshot").exists());
        assert_eq!(node.store.get(b"stale")?, Some(b"must disappear".to_vec()));
        assert_eq!(
            node.receive_single_snapshot(header, &mut snapshot.bytes.as_slice())?,
            Message::InstallSnapshotResponse {
                term: 2,
                success: true,
                match_index: 64,
            }
        );
        assert!(!directory.join("raft.snapshot.single").exists());
        assert_eq!(node.store.get(b"stale")?, None);
        assert_eq!(node.store.get(b"kept")?, Some(b"snapshot-value".to_vec()));
        drop(node);

        let (persistence, _, _, base_index, base_term, suffix, recovered) =
            RaftPersistence::open(&directory)?;
        assert_eq!(base_index, 64);
        assert_eq!(base_term, 1);
        assert!(suffix.is_empty());
        let mut recovered = recovered.expect("installed snapshot is durable");
        let store = Store::open(directory.join("kv"), StoreOptions::default())?;
        store.replace_with_snapshot_rows(recovered.rows()?)?;
        assert_eq!(store.get(b"stale")?, None);
        assert_eq!(store.get(b"kept")?, Some(b"snapshot-value".to_vec()));
        drop(store);
        drop(recovered);
        drop(persistence);
        fs::remove_dir_all(directory)?;
        Ok(())
    }

    #[test]
    fn chunked_snapshot_transfer_stages_and_installs_complete_state() -> io::Result<()> {
        let directory = test_directory("chunked-snapshot-install")?;
        let (persistence, term, vote, base_index, base_term, log, _) =
            RaftPersistence::open(&directory)?;
        let store = Store::open(directory.join("kv"), StoreOptions::default())?;
        store.put(b"stale", b"must disappear")?;
        let (proposal_sender, _proposal_receiver) = mpsc::sync_channel(1);
        let mut peers = BTreeMap::new();
        peers.insert(1, "127.0.0.1:1".to_owned());
        let peer_connections = peers.keys().map(|peer| (*peer, Mutex::new(None))).collect();
        let node = RaftNode {
            id: 2,
            listen: "127.0.0.1:0".to_owned(),
            peers,
            peer_connections,
            pre_vote: false,
            read_index_sender: None,
            data_dir: directory.clone(),
            _directory_lock: DirectoryLock::acquire(&directory)?,
            store,
            persistence: Mutex::new(persistence),
            core: Mutex::new(Core {
                current_term: term.max(1),
                voted_for: vote,
                base_index,
                base_term,
                log,
                role: Role::Follower,
                leader_id: None,
                commit_index: base_index,
                last_applied: base_index,
                next_index: BTreeMap::new(),
                match_index: BTreeMap::new(),
                election_deadline: Instant::now(),
                leader_activity: None,
                outgoing_transfer: None,
                transfer_election: None,
                membership: Membership::stable(0, Voters::new(vec![1, 2])?),
                base_membership: Membership::stable(0, Voters::new(vec![1, 2])?),
            }),
            proposal_sender,
            apply: Mutex::new(AppliedState::default()),
            replication: Replication::default(),
            snapshot_installing: AtomicBool::new(false),
            fatal_error: Mutex::new(None),
            snapshot_retry_at: AtomicU64::new(0),
            incoming_snapshot: Mutex::new(None),
            single_snapshot_receive: Mutex::new(()),
            client_pool: ConnectionPool::new(DEFAULT_CONNECTION_WORKERS),
            peer_pool: None,
        };
        let large_value = vec![0x5a; SNAPSHOT_CHUNK_BYTES * 2];
        let snapshot = encode_snapshot(64, 1, vec![(b"large".to_vec(), large_value.clone())])?;
        let snapshot_path = directory.join("raft.snapshot.installing");
        let mut corrupt_snapshot = snapshot.bytes.clone();
        let checksum_offset = corrupt_snapshot.len() - 1;
        corrupt_snapshot[checksum_offset] ^= 0xff;
        assert!(
            node.handle_install_snapshot_begin(2, 1, 64, 1, corrupt_snapshot.len() as u64,)?
                .1
        );
        for offset in (0..corrupt_snapshot.len()).step_by(SNAPSHOT_CHUNK_BYTES) {
            let end = offset
                .saturating_add(SNAPSHOT_CHUNK_BYTES)
                .min(corrupt_snapshot.len());
            node.handle_install_snapshot_chunk(
                2,
                1,
                64,
                offset as u64,
                corrupt_snapshot[offset..end].to_vec(),
            )?;
        }
        let error = node
            .handle_install_snapshot_finish(2, 1, 64, 1)
            .unwrap_err();
        assert!(error.to_string().contains("checksum"));
        assert_eq!(node.store.get(b"stale")?, Some(b"must disappear".to_vec()));
        assert!(!snapshot_path.exists());

        assert_eq!(
            node.handle_install_snapshot_begin(2, 1, 64, 1, snapshot.bytes.len() as u64,)?,
            (2, true, 0)
        );
        assert!(snapshot_path.exists());
        assert!(node.status().contains(&format!(
            "snapshot_install_bytes=0 snapshot_install_total_bytes={}",
            snapshot.bytes.len()
        )));
        assert!(node.status().contains("connection_rejections=0"));

        node.incoming_snapshot
            .lock()
            .unwrap_or_else(|p| p.into_inner())
            .as_mut()
            .expect("snapshot transfer is staged")
            .last_activity =
            Instant::now() - SNAPSHOT_TRANSFER_IDLE_TIMEOUT - Duration::from_secs(1);
        assert!(!node.incoming_snapshot_is_active());
        assert!(!snapshot_path.exists());
        assert!(
            node.handle_install_snapshot_begin(2, 1, 64, 1, snapshot.bytes.len() as u64,)?
                .1
        );

        let first_chunk_end = SNAPSHOT_CHUNK_BYTES;
        let out_of_order =
            node.handle_install_snapshot_chunk(2, 1, 64, 1, snapshot.bytes[1..128].to_vec())?;
        assert_eq!(out_of_order, (2, false, 0));

        for offset in (0..snapshot.bytes.len()).step_by(SNAPSHOT_CHUNK_BYTES) {
            let end = offset
                .saturating_add(SNAPSHOT_CHUNK_BYTES)
                .min(snapshot.bytes.len());
            let chunk = snapshot.bytes[offset..end].to_vec();
            assert_eq!(
                node.handle_install_snapshot_chunk(2, 1, 64, offset as u64, chunk.clone(),)?,
                (2, true, end as u64)
            );
            if offset == 0 {
                assert!(node.status().contains(&format!(
                    "snapshot_install_bytes={} snapshot_install_total_bytes={}",
                    end,
                    snapshot.bytes.len()
                )));
                assert_eq!(
                    node.handle_install_snapshot_chunk(2, 1, 64, 0, chunk)?,
                    (2, true, end as u64)
                );
                assert_eq!(
                    node.handle_install_snapshot_finish(2, 1, 64, 1)?,
                    (2, false, end as u64)
                );
                assert_eq!(end, first_chunk_end);
            }
        }

        assert_eq!(
            node.handle_install_snapshot_finish(2, 1, 64, 1)?,
            (2, true, snapshot.bytes.len() as u64)
        );
        assert_eq!(node.store.get(b"stale")?, None);
        assert_eq!(node.store.get(b"large")?, Some(large_value));
        assert!(!snapshot_path.exists());
        drop(node);
        fs::remove_dir_all(directory)?;
        Ok(())
    }

    #[test]
    fn leader_sends_snapshot_over_peer_rpc_when_follower_is_behind() -> io::Result<()> {
        let leader_directory = test_directory("snapshot-rpc-leader")?;
        let follower_directory = test_directory("snapshot-rpc-follower")?;
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let address = listener.local_addr()?.to_string();

        let (mut leader_persistence, _, _, _, _, _, _) = RaftPersistence::open(&leader_directory)?;
        leader_persistence.persist(2, None, &[], None)?;
        let mut replicated_value = vec![0x37; SNAPSHOT_CHUNK_BYTES * 2];
        replicated_value[SNAPSHOT_CHUNK_BYTES..].fill(0xa5);
        let snapshot = encode_snapshot(
            64,
            1,
            vec![(b"replicated".to_vec(), replicated_value.clone())],
        )?;
        let mut suffix = vec![
            LogEntry {
                term: 2,
                command: Command::Noop
            };
            MAX_APPEND_BATCH
        ];
        suffix.push(LogEntry {
            term: 2,
            command: Command::Put(b"from-suffix".to_vec(), b"committed".to_vec()),
        });
        let last_index = 64 + suffix.len() as u64;
        leader_persistence.persist_snapshot(&snapshot, &suffix)?;
        let leader_store = Store::open(leader_directory.join("kv"), StoreOptions::default())?;
        let (leader_proposals, _leader_receiver) = mpsc::sync_channel(1);
        let mut leader_peers = BTreeMap::new();
        leader_peers.insert(2, address.clone());
        let leader_connections = leader_peers
            .keys()
            .map(|peer| (*peer, Mutex::new(None)))
            .collect();
        let leader = RaftNode {
            id: 1,
            listen: "127.0.0.1:0".to_owned(),
            peers: leader_peers,
            peer_connections: leader_connections,
            pre_vote: false,
            read_index_sender: None,
            data_dir: leader_directory.clone(),
            _directory_lock: DirectoryLock::acquire(&leader_directory)?,
            store: leader_store,
            persistence: Mutex::new(leader_persistence),
            core: Mutex::new(Core {
                current_term: 2,
                voted_for: None,
                base_index: 64,
                base_term: 1,
                log: suffix,
                role: Role::Leader,
                leader_id: Some(1),
                commit_index: 64,
                last_applied: 64,
                next_index: BTreeMap::from([(2, 1)]),
                match_index: BTreeMap::from([(2, 0)]),
                election_deadline: Instant::now(),
                leader_activity: None,
                outgoing_transfer: None,
                transfer_election: None,
                membership: Membership::stable(0, Voters::new(vec![1, 2])?),
                base_membership: Membership::stable(0, Voters::new(vec![1, 2])?),
            }),
            proposal_sender: leader_proposals,
            apply: Mutex::new(AppliedState::default()),
            replication: Replication::default(),
            snapshot_installing: AtomicBool::new(false),
            fatal_error: Mutex::new(None),
            snapshot_retry_at: AtomicU64::new(0),
            incoming_snapshot: Mutex::new(None),
            single_snapshot_receive: Mutex::new(()),
            client_pool: ConnectionPool::new(DEFAULT_CONNECTION_WORKERS),
            peer_pool: None,
        };

        let (follower_persistence, term, vote, base_index, base_term, log, _) =
            RaftPersistence::open(&follower_directory)?;
        let follower_store = Store::open(follower_directory.join("kv"), StoreOptions::default())?;
        follower_store.put(b"stale", b"remove")?;
        let (follower_proposals, follower_receiver) = mpsc::sync_channel(2);
        let mut follower_peers = BTreeMap::new();
        follower_peers.insert(1, "127.0.0.1:1".to_owned());
        let follower_connections = follower_peers
            .keys()
            .map(|peer| (*peer, Mutex::new(None)))
            .collect();
        let follower = Arc::new(RaftNode {
            id: 2,
            listen: address.clone(),
            peers: follower_peers,
            peer_connections: follower_connections,
            pre_vote: false,
            read_index_sender: None,
            data_dir: follower_directory.clone(),
            _directory_lock: DirectoryLock::acquire(&follower_directory)?,
            store: follower_store,
            persistence: Mutex::new(follower_persistence),
            core: Mutex::new(Core {
                current_term: term,
                voted_for: vote,
                base_index,
                base_term,
                log,
                role: Role::Follower,
                leader_id: None,
                commit_index: base_index,
                last_applied: base_index,
                next_index: BTreeMap::new(),
                match_index: BTreeMap::new(),
                election_deadline: Instant::now(),
                leader_activity: None,
                outgoing_transfer: None,
                transfer_election: None,
                membership: Membership::stable(0, Voters::new(vec![1, 2])?),
                base_membership: Membership::stable(0, Voters::new(vec![1, 2])?),
            }),
            proposal_sender: follower_proposals,
            apply: Mutex::new(AppliedState::default()),
            replication: Replication::default(),
            snapshot_installing: AtomicBool::new(false),
            fatal_error: Mutex::new(None),
            snapshot_retry_at: AtomicU64::new(0),
            incoming_snapshot: Mutex::new(None),
            single_snapshot_receive: Mutex::new(()),
            client_pool: ConnectionPool::new(DEFAULT_CONNECTION_WORKERS),
            peer_pool: None,
        });

        // The receiver kept a prefix from a previous connection. Resume from
        // that exact byte, including an offset inside the usual chunk boundary.
        let prefix_len = SNAPSHOT_CHUNK_BYTES - 17;
        let begin = follower.handle_message(Message::InstallSnapshotBegin {
            term: 2,
            leader_id: 1,
            last_included_index: 64,
            last_included_term: 1,
            total_bytes: snapshot.bytes.len() as u64,
        });
        assert!(matches!(
            begin,
            Message::InstallSnapshotChunkResponse {
                success: true,
                next_offset: 0,
                ..
            }
        ));
        let partial = follower.handle_message(Message::InstallSnapshotChunk {
            term: 2,
            leader_id: 1,
            last_included_index: 64,
            offset: 0,
            bytes: snapshot.bytes[..prefix_len].to_vec(),
        });
        assert!(
            matches!(partial, Message::InstallSnapshotChunkResponse { success: true, next_offset, .. } if next_offset == prefix_len as u64)
        );

        let server_follower = Arc::clone(&follower);
        let server = thread::spawn(move || -> io::Result<Vec<u64>> {
            let (mut stream, _) = listener.accept()?;
            let mut offsets = Vec::new();
            while let Ok(frame) =
                read_frame_for_listener(&mut stream, RequestListener::Peer, |_, _| {})
            {
                let response = match frame {
                    ReceivedFrame::Message(message) => {
                        if let Message::InstallSnapshotChunk { offset, .. } = &message {
                            offsets.push(*offset);
                        }
                        server_follower.handle_message(message)
                    }
                    ReceivedFrame::Snapshot(header) => {
                        server_follower.receive_single_snapshot(header, &mut stream)?
                    }
                };
                write_frame(&mut stream, &response)?;
            }
            Ok(offsets)
        });
        let mut source = SnapshotSource::open(&leader_directory.join("raft.snapshot"), 64, 1)?;
        source.validate_checksum()?;
        assert!(matches!(
            leader.peer_rpc_chunked_snapshot(2, &address, 2, 64, 1, source)?,
            Message::InstallSnapshotResponse {
                term: 2,
                success: true,
                match_index: 64,
            }
        ));
        // The snapshot and first full batch both advance a follower that still needs entries.
        for _ in 0..2 {
            assert_eq!(
                leader.replicate_peer(2, &address, 2),
                ReplicationResult::Acknowledged {
                    continue_catch_up: true
                },
            );
        }
        // The final batch and a subsequent heartbeat both return to the normal heartbeat cadence.
        for _ in 0..2 {
            assert_eq!(
                leader.replicate_peer(2, &address, 2),
                ReplicationResult::Acknowledged {
                    continue_catch_up: false
                },
            );
        }
        assert!(matches!(
            follower_receiver.try_recv(),
            Ok(ProposalEvent::WakeForApply)
        ));
        assert!(matches!(
            follower_receiver.try_recv(),
            Err(mpsc::TryRecvError::Empty)
        ));
        follower.apply_committed()?;
        assert_eq!(follower.store.get(b"stale")?, None);
        assert_eq!(follower.store.get(b"replicated")?, Some(replicated_value));
        assert_eq!(
            follower.store.get(b"from-suffix")?,
            Some(b"committed".to_vec())
        );
        assert_eq!(
            follower
                .core
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .base_index,
            64
        );
        assert_eq!(
            leader
                .core
                .lock()
                .unwrap_or_else(|p| p.into_inner())
                .next_index[&2],
            last_index + 1
        );

        drop(leader);
        drop(follower);
        let offsets = server.join().expect("snapshot peer server panicked")?;
        assert_eq!(
            offsets,
            [
                prefix_len as u64,
                (prefix_len + SNAPSHOT_CHUNK_BYTES) as u64
            ]
        );
        fs::remove_dir_all(leader_directory)?;
        fs::remove_dir_all(follower_directory)?;
        Ok(())
    }

    #[test]
    fn applied_prefix_snapshot_compacts_local_log() -> io::Result<()> {
        let directory = test_directory("local-snapshot")?;
        let (mut persistence, _, _, _, _, _, _) = RaftPersistence::open(&directory)?;
        let entries = vec![
            LogEntry {
                term: 1,
                command: Command::Noop,
            };
            DEFAULT_SNAPSHOT_LOG_THRESHOLD as usize
        ];
        persistence.persist(1, None, &entries, None)?;
        let store = Store::open(directory.join("kv"), StoreOptions::default())?;
        let (proposal_sender, _proposal_receiver) = mpsc::sync_channel(1);
        let node = RaftNode {
            id: 1,
            listen: "127.0.0.1:0".to_owned(),
            peers: BTreeMap::new(),
            peer_connections: BTreeMap::new(),
            pre_vote: false,
            read_index_sender: None,
            data_dir: directory.clone(),
            _directory_lock: DirectoryLock::acquire(&directory)?,
            store,
            persistence: Mutex::new(persistence),
            core: Mutex::new(Core {
                current_term: 1,
                voted_for: None,
                base_index: 0,
                base_term: 0,
                log: entries,
                role: Role::Leader,
                leader_id: Some(1),
                commit_index: DEFAULT_SNAPSHOT_LOG_THRESHOLD,
                last_applied: DEFAULT_SNAPSHOT_LOG_THRESHOLD,
                next_index: BTreeMap::new(),
                match_index: BTreeMap::new(),
                election_deadline: Instant::now(),
                leader_activity: None,
                outgoing_transfer: None,
                transfer_election: None,
                membership: Membership::stable(0, Voters::new(vec![1])?),
                base_membership: Membership::stable(0, Voters::new(vec![1])?),
            }),
            proposal_sender,
            apply: Mutex::new(AppliedState::default()),
            replication: Replication::default(),
            snapshot_installing: AtomicBool::new(false),
            fatal_error: Mutex::new(None),
            snapshot_retry_at: AtomicU64::new(0),
            incoming_snapshot: Mutex::new(None),
            single_snapshot_receive: Mutex::new(()),
            client_pool: ConnectionPool::new(DEFAULT_CONNECTION_WORKERS),
            peer_pool: None,
        };
        node.maybe_snapshot(&Sessions::new())?;
        {
            let core = node.core.lock().unwrap_or_else(|p| p.into_inner());
            assert_eq!(core.base_index, DEFAULT_SNAPSHOT_LOG_THRESHOLD);
            assert!(core.log.is_empty());
        }
        assert!(directory.join("raft.snapshot").exists());
        drop(node);
        let (persistence, _, _, base_index, base_term, suffix, snapshot) =
            RaftPersistence::open(&directory)?;
        assert_eq!(base_index, DEFAULT_SNAPSHOT_LOG_THRESHOLD);
        assert_eq!(base_term, 1);
        assert!(suffix.is_empty());
        assert_eq!(snapshot.expect("durable snapshot").rows()?.len(), 0);
        drop(persistence);
        fs::remove_dir_all(directory)?;
        Ok(())
    }

    #[test]
    fn raft_metadata_rejects_checksum_corruption() -> io::Result<()> {
        let directory = test_directory("corrupt-meta")?;
        let (persistence, _, _, _, _, _, _) = RaftPersistence::open(&directory)?;
        drop(persistence);
        let meta_path = directory.join("raft.meta");
        let mut bytes = fs::read(&meta_path)?;
        bytes[8] ^= 1;
        fs::write(&meta_path, bytes)?;
        let result = RaftPersistence::open(&directory);
        assert!(matches!(result, Err(error) if error.to_string().contains("checksum")));
        fs::remove_dir_all(directory)?;
        Ok(())
    }

    #[test]
    fn legacy_state_is_migrated_to_metadata_and_append_only_log() -> io::Result<()> {
        let directory = test_directory("migration")?;
        let entry = LogEntry {
            term: 3,
            command: Command::Put(b"legacy".to_vec(), b"value".to_vec()),
        };
        let mut legacy = Vec::new();
        legacy.extend_from_slice(STATE_MAGIC);
        legacy.extend_from_slice(&3u64.to_be_bytes());
        legacy.extend_from_slice(&9u64.to_be_bytes());
        legacy.extend_from_slice(&1u64.to_be_bytes());
        legacy.extend_from_slice(&entry.term.to_be_bytes());
        encode_command(&mut legacy, &entry.command)?;
        let checksum = crc32(&legacy);
        legacy.extend_from_slice(&checksum.to_be_bytes());
        fs::write(directory.join("raft.state"), legacy)?;

        let (persistence, term, vote, _, _, entries, _) = RaftPersistence::open(&directory)?;
        assert_eq!(term, 3);
        assert_eq!(vote, Some(9));
        assert_eq!(entries, vec![entry]);
        assert!(directory.join("raft.meta").exists());
        assert!(directory.join("raft.log").exists());
        assert!(!directory.join("raft.state").exists());
        drop(persistence);
        fs::remove_dir_all(directory)?;
        Ok(())
    }

    #[test]
    fn one_raft_proposal_batch_uses_one_log_sync() -> io::Result<()> {
        let directory = test_directory("proposal-batch")?;
        let (persistence, term, vote, base_index, base_term, log, _snapshot) =
            RaftPersistence::open(&directory)?;
        let store = Store::open(directory.join("kv"), StoreOptions::default())?;
        let (proposal_sender, _proposal_receiver) = mpsc::sync_channel(1);
        let node = RaftNode {
            id: 1,
            listen: "127.0.0.1:0".to_owned(),
            peers: BTreeMap::new(),
            peer_connections: BTreeMap::new(),
            pre_vote: false,
            read_index_sender: None,
            data_dir: directory.clone(),
            _directory_lock: DirectoryLock::acquire(&directory)?,
            store,
            persistence: Mutex::new(persistence),
            core: Mutex::new(Core {
                current_term: term,
                voted_for: vote,
                base_index,
                base_term,
                log,
                role: Role::Leader,
                leader_id: Some(1),
                commit_index: 0,
                last_applied: 0,
                next_index: BTreeMap::new(),
                match_index: BTreeMap::new(),
                election_deadline: Instant::now(),
                leader_activity: None,
                outgoing_transfer: None,
                transfer_election: None,
                membership: Membership::stable(0, Voters::new(vec![1])?),
                base_membership: Membership::stable(0, Voters::new(vec![1])?),
            }),
            proposal_sender,
            apply: Mutex::new(AppliedState::default()),
            replication: Replication::default(),
            snapshot_installing: AtomicBool::new(false),
            fatal_error: Mutex::new(None),
            snapshot_retry_at: AtomicU64::new(0),
            incoming_snapshot: Mutex::new(None),
            single_snapshot_receive: Mutex::new(()),
            client_pool: ConnectionPool::new(DEFAULT_CONNECTION_WORKERS),
            peer_pool: None,
        };

        let request = ClientSequence {
            client_id: 1,
            sequence: 1,
        };
        let first =
            Command::Sequenced(request, Mutation::Put(b"batch-a".to_vec(), b"one".to_vec()));
        let second = Command::Put(b"batch-b".to_vec(), b"two".to_vec());
        let latest = Command::Put(b"batch-a".to_vec(), b"newer".to_vec());
        let conflict = Command::Sequenced(request, Mutation::Delete(b"batch-a".to_vec()));
        let committed = node.commit_batch(vec![first.clone(), second, latest, first, conflict])?;
        assert_eq!(committed.first_index, 1);
        assert_eq!(
            committed.outcomes,
            [
                Some(Outcome::Committed(1)),
                None,
                None,
                Some(Outcome::Committed(1)),
                Some(Outcome::Conflicting)
            ]
        );
        let persistence = node
            .persistence
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        assert_eq!(persistence.log_syncs, 1);
        assert_eq!(persistence.log_entries_synced, 5);
        drop(persistence);
        assert_eq!(node.store.stats()?.wal_records_synced, 3);
        assert_eq!(node.store.get(b"batch-a")?, Some(b"newer".to_vec()));
        assert_eq!(node.store.get(b"batch-b")?, Some(b"two".to_vec()));
        node.store.flush()?;
        drop(node);
        fs::remove_dir_all(directory)?;
        Ok(())
    }
}
