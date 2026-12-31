use super::codec::{MAX_RECORD_BYTES, Record, crc32, invalid, read_record};
use super::sstable::{Sstable, SstableRangeIter, discover, range_buffer_bytes, sync_directory};
use super::wal_io::{Mode as WalMode, Writer as WalWriter};
use crate::directory_lock::DirectoryLock;
use crossbeam_skiplist::SkipMap;
use std::cmp::Reverse;
use std::collections::{BTreeMap, BinaryHeap};
use std::fs::{self, File, OpenOptions};
use std::io::{self, Seek, SeekFrom};
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, AtomicU64, AtomicUsize, Ordering};
use std::sync::mpsc::{self, Receiver, Sender, SyncSender, TryRecvError};
use std::sync::{Arc, Condvar, Mutex, RwLock};
use std::thread;
use std::time::{Duration, Instant};

const MANIFEST_MAGIC: &[u8; 8] = b"P3MAN002";
const MAX_MANIFEST_BYTES: u64 = 16 * 1024 * 1024;
const MAX_MANIFEST_TABLES: usize = 100_000;
const GROUP_COMMIT_WINDOW: Duration = Duration::from_micros(200);
const MAX_GROUP_RECORDS: usize = 64;
const COMPACTION_RETRY_DELAY: Duration = Duration::from_secs(1);

#[derive(Clone, Copy, Debug)]
pub struct StoreOptions {
    pub memtable_bytes: usize,
    pub compact_after_tables: usize,
}

impl Default for StoreOptions {
    fn default() -> Self {
        Self {
            memtable_bytes: 4 * 1024 * 1024,
            compact_after_tables: 4,
        }
    }
}

#[derive(Clone, Copy, Debug)]
pub struct StoreStats {
    pub sequence: u64,
    pub memtable_bytes: usize,
    pub immutable_memtables: usize,
    pub sstable_count: usize,
    pub wal_bytes: u64,
    pub wal_backend: &'static str,
    pub wal_write_syncs: u64,
    pub wal_records_synced: u64,
    pub flush_pending: bool,
    pub flush_failed: bool,
    pub wal_failed: bool,
    pub compaction_failed: bool,
    pub maintenance: MaintenanceStats,
}

#[derive(Clone, Copy, Debug, Default)]
pub struct MaintenanceStats {
    pub flush_count: u64,
    pub flush_micros: u64,
    pub compaction_count: u64,
    pub compaction_micros: u64,
    pub compaction_input_bytes: u64,
    pub compaction_output_bytes: u64,
}

struct State {
    memtable: Arc<MemTable>,
    immutables: Vec<ImmutableMemtable>,
    tables: Arc<TableSet>,
    next_table_id: u64,
    next_immutable_id: u64,
    persisted_sequence: u64,
    flush_error: Option<String>,
    compaction_error: Option<String>,
    maintenance: MaintenanceStats,
}

impl State {
    fn allocate_table_id(&mut self) -> io::Result<u64> {
        let id = self.next_table_id;
        self.next_table_id = id
            .checked_add(1)
            .ok_or_else(|| invalid("SSTable ID exhausted"))?;
        Ok(id)
    }
}

// All readers share one index per manifest generation. An old reader keeps
// its file handles even after compaction publishes and unlinks its inputs.
struct TableSet {
    files: Vec<Arc<Sstable>>,
    overlapping: Vec<usize>,
    disjoint_levels: Vec<Vec<usize>>,
}

impl TableSet {
    fn new(tables: Vec<Arc<Sstable>>) -> Arc<Self> {
        let mut overlapping = Vec::new();
        let mut levels = BTreeMap::<u32, Vec<usize>>::new();
        for (index, table) in tables.iter().enumerate() {
            if table.bounds().is_none() {
                continue;
            }
            if table.level == 0 {
                overlapping.push(index);
            } else {
                levels.entry(table.level).or_default().push(index);
            }
        }
        let mut disjoint_levels = Vec::new();
        for mut level in levels.into_values() {
            level.sort_unstable_by(|&left, &right| {
                let first = |index: usize| tables[index].bounds().unwrap().0;
                first(left).cmp(first(right))
            });
            let overlaps = level.windows(2).any(|pair| {
                tables[pair[0]].bounds().unwrap().1 >= tables[pair[1]].bounds().unwrap().0
            });
            if overlaps {
                // Discovery also accepts older or externally prepared layouts.
                overlapping.extend(level);
            } else {
                disjoint_levels.push(level);
            }
        }
        Arc::new(Self {
            files: tables,
            overlapping,
            disjoint_levels,
        })
    }

    fn bounds(&self, index: usize) -> (&[u8], &[u8]) {
        self.files[index]
            .bounds()
            .expect("indexed table has at least one record")
    }

    fn point_candidates<'a>(&'a self, key: &'a [u8]) -> impl Iterator<Item = usize> + 'a {
        let overlapping = self.overlapping.iter().copied().filter(move |&index| {
            let (first, last) = self.bounds(index);
            first <= key && key <= last
        });
        let disjoint = self.disjoint_levels.iter().filter_map(move |level| {
            let start = level.partition_point(|&index| self.bounds(index).1 < key);
            level
                .get(start)
                .copied()
                .filter(|&index| self.bounds(index).0 <= key)
        });
        overlapping.chain(disjoint)
    }

    fn range_candidates(&self, start: &[u8], end: Option<&[u8]>) -> Vec<usize> {
        if start.is_empty() && end.is_none() {
            return (0..self.files.len()).collect();
        }
        let overlaps = |index| {
            let (first, last) = self.bounds(index);
            last >= start && end.is_none_or(|end| first < end)
        };
        let mut candidates: Vec<_> = self
            .overlapping
            .iter()
            .copied()
            .filter(|&index| overlaps(index))
            .collect();
        for level in &self.disjoint_levels {
            let from = level.partition_point(|&index| self.bounds(index).1 < start);
            let to = end.map_or(level.len(), |end| {
                level.partition_point(|&index| self.bounds(index).0 < end)
            });
            candidates.extend_from_slice(&level[from..to]);
        }
        // The merge uses source position to break equal-sequence ties.
        candidates.sort_unstable();
        candidates
    }
}

struct MemTable {
    entries: SkipMap<Vec<u8>, Record>,
    bytes: AtomicUsize,
}

impl MemTable {
    fn new() -> Self {
        Self {
            entries: SkipMap::new(),
            bytes: AtomicUsize::new(0),
        }
    }

    fn insert(&self, record: Record) {
        self.reserve_unbounded(record_size(&record.key, record.value.as_deref()));
        self.insert_reserved(record);
    }

    fn insert_reserved(&self, record: Record) {
        let key = record.key.clone();
        let sequence = record.sequence;
        self.entries
            .compare_insert(key, record, |current| current.sequence < sequence);
    }

    fn try_reserve(&self, size: usize, limit: usize) -> bool {
        let mut current = self.bytes.load(Ordering::Relaxed);
        loop {
            let next = current.saturating_add(size);
            if current != 0 && next > limit {
                return false;
            }
            match self.bytes.compare_exchange_weak(
                current,
                next,
                Ordering::Relaxed,
                Ordering::Relaxed,
            ) {
                Ok(_) => return true,
                Err(observed) => current = observed,
            }
        }
    }

    fn reserve_unbounded(&self, size: usize) {
        let _ = self
            .bytes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |bytes| {
                Some(bytes.saturating_add(size))
            });
    }

    fn release_reservation(&self, size: usize) {
        let _ = self
            .bytes
            .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |bytes| {
                Some(bytes.saturating_sub(size))
            });
    }

    fn get(&self, key: &[u8]) -> Option<Option<Vec<u8>>> {
        self.entries
            .get(key)
            .map(|entry| entry.value().value.clone())
    }

    fn snapshot(&self) -> Vec<(Vec<u8>, Record)> {
        self.entries
            .iter()
            .map(|entry| (entry.key().clone(), entry.value().clone()))
            .collect()
    }

    fn snapshot_range(
        &self,
        start_inclusive: &[u8],
        end_exclusive: Option<&[u8]>,
    ) -> Vec<(Vec<u8>, Record)> {
        match end_exclusive {
            Some(end) => self
                .entries
                .range(start_inclusive.to_vec()..end.to_vec())
                .map(|entry| (entry.key().clone(), entry.value().clone()))
                .collect(),
            None => self
                .entries
                .range(start_inclusive.to_vec()..)
                .map(|entry| (entry.key().clone(), entry.value().clone()))
                .collect(),
        }
    }

    fn is_empty(&self) -> bool {
        self.entries.is_empty()
    }

    fn bytes(&self) -> usize {
        self.bytes.load(Ordering::Relaxed)
    }
}

struct ImmutableMemtable {
    id: u64,
    table_id: u64,
    bytes: usize,
    records: Arc<MemTable>,
    wal_paths: Vec<PathBuf>,
}

struct FlushTask {
    immutable_id: u64,
    table_id: u64,
    records: Arc<MemTable>,
    wal_paths: Vec<PathBuf>,
}

enum ScanSource<'a> {
    Table(SstableRangeIter<'a>),
    MemTable(std::vec::IntoIter<(Vec<u8>, Record)>),
}

impl ScanSource<'_> {
    fn next_record(&mut self) -> io::Result<Option<Record>> {
        match self {
            Self::Table(records) => records.next().transpose(),
            Self::MemTable(records) => Ok(records.next().map(|(_, record)| record)),
        }
    }
}

struct FlushGate {
    pending: AtomicBool,
    mutex: Mutex<()>,
    changed: Condvar,
}

#[derive(Clone)]
struct CompactionControl {
    exclusive: Arc<Mutex<()>>,
    wake: SyncSender<()>,
}

impl CompactionControl {
    fn request(&self) {
        // A pending wake already tells the compactor to check the latest manifest.
        let _ = self.wake.try_send(());
    }
}

#[derive(Clone)]
pub struct Store {
    directory: Arc<PathBuf>,
    state: Arc<RwLock<State>>,
    wal: Arc<Mutex<WalState>>,
    write_barrier: Arc<RwLock<()>>,
    sequence: Arc<AtomicU64>,
    compaction: CompactionControl,
    options: StoreOptions,
    flush_sender: Sender<FlushTask>,
    wal_sender: Sender<WalRequest>,
    flush_gate: Arc<FlushGate>,
    // Drop this after the senders so the last clone can join the workers.
    _workers: Arc<StoreWorkers>,
}

struct StoreWorkers {
    threads: Vec<thread::JoinHandle<()>>,
    _directory_lock: DirectoryLock,
}

impl Drop for StoreWorkers {
    fn drop(&mut self) {
        for worker in self.threads.drain(..) {
            let _ = worker.join();
        }
    }
}

struct WalState {
    file: File,
    mode: WalMode,
    active_path: PathBuf,
    // File length after the last successful group sync on this segment.
    active_end: u64,
    segments: Vec<PathBuf>,
    next_id: u64,
    write_error: Option<String>,
    write_syncs: u64,
    records_synced: u64,
}

struct WalRequest {
    record: Record,
    response: Sender<io::Result<Record>>,
}

impl Store {
    pub fn open(directory: impl AsRef<Path>, options: StoreOptions) -> io::Result<Self> {
        let mode = WalMode::configured()?;
        if options.memtable_bytes == 0 || options.compact_after_tables < 2 {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid storage options",
            ));
        }
        let directory = directory.as_ref().to_path_buf();
        let mut workers = StoreWorkers {
            threads: Vec::new(),
            _directory_lock: DirectoryLock::acquire(&directory)?,
        };
        let manifest_tmp = directory.join("MANIFEST.tmp");
        if manifest_tmp.exists() {
            fs::remove_file(&manifest_tmp)?;
        }
        cleanup_table_temps(&directory)?;
        let manifest = directory.join("MANIFEST");
        let has_manifest = manifest.exists();
        let (tables, persisted_sequence): (Vec<Arc<Sstable>>, u64) = if has_manifest {
            let (tables, persisted_sequence) = read_manifest(&directory)?;
            (
                tables.into_iter().map(Arc::new).collect(),
                persisted_sequence,
            )
        } else {
            let tables: Vec<Arc<Sstable>> =
                discover(&directory)?.into_iter().map(Arc::new).collect();
            let persisted_sequence = tables
                .iter()
                .map(|table| table.max_sequence)
                .max()
                .unwrap_or(0);
            (tables, persisted_sequence)
        };
        if !has_manifest {
            write_manifest(&directory, &tables, persisted_sequence)?.durable?;
        }
        cleanup_orphan_tables(&directory, &tables)?;
        let mut sequence = tables
            .iter()
            .map(|table| table.max_sequence)
            .max()
            .unwrap_or(0)
            .max(persisted_sequence);
        let next_table_id = tables
            .iter()
            .map(|table| table.id)
            .max()
            .unwrap_or(0)
            .saturating_add(1);
        let mut recovered_records = BTreeMap::new();
        let mut wal_files = discover_wal_segments(&directory)?;
        if wal_files.is_empty() {
            let first_path = wal_path(&directory, 1);
            let file = OpenOptions::new()
                .create_new(true)
                .read(true)
                .write(true)
                .open(&first_path)?;
            file.sync_all()?;
            sync_directory(&directory)?;
            wal_files.push((1, first_path));
        }
        wal_files.sort_by_key(|(id, _)| *id);
        let active_index = wal_files.len() - 1;
        let (active_wal_id, active_wal_path) = wal_files[active_index].clone();
        let mut wal_segments = Vec::with_capacity(active_index);
        let mut active_wal = None;
        for (index, (_, path)) in wal_files.iter().enumerate() {
            let mut file = OpenOptions::new().read(true).write(true).open(path)?;
            let wal_end = recover_wal(
                &mut file,
                &mut sequence,
                &mut recovered_records,
                persisted_sequence,
            )?;
            file.set_len(wal_end)?;
            file.seek(SeekFrom::End(0))?;
            file.sync_all()?;
            if index == active_index {
                active_wal = Some((file, wal_end));
            } else {
                wal_segments.push(path.clone());
            }
        }
        let (wal_file, active_end) =
            active_wal.ok_or_else(|| invalid("active WAL segment is missing"))?;
        let memtable = Arc::new(MemTable::new());
        for record in recovered_records.into_values() {
            memtable.insert(record);
        }

        let state = Arc::new(RwLock::new(State {
            memtable,
            immutables: Vec::new(),
            tables: TableSet::new(tables),
            next_table_id,
            next_immutable_id: 1,
            persisted_sequence,
            flush_error: None,
            compaction_error: None,
            maintenance: MaintenanceStats::default(),
        }));
        let wal = Arc::new(Mutex::new(WalState {
            file: wal_file,
            mode,
            active_path: active_wal_path,
            active_end,
            segments: wal_segments,
            next_id: active_wal_id.saturating_add(1),
            write_error: None,
            write_syncs: 0,
            records_synced: 0,
        }));
        let write_barrier = Arc::new(RwLock::new(()));
        let sequence = Arc::new(AtomicU64::new(sequence));
        let gate = Arc::new(FlushGate {
            pending: AtomicBool::new(false),
            mutex: Mutex::new(()),
            changed: Condvar::new(),
        });
        let (flush_sender, flush_receiver) = mpsc::channel();
        let (compaction_wake, compaction_receiver) = mpsc::sync_channel(1);
        let (wal_sender, wal_receiver) = mpsc::channel();
        let (wal_ready, started) = mpsc::sync_channel(0);
        let writer_wal = Arc::clone(&wal);
        workers.threads.push(
            thread::Builder::new()
                .name("wal-writer".to_owned())
                .spawn(move || wal_worker(wal_receiver, writer_wal, mode, wal_ready))?,
        );
        started
            .recv()
            .map_err(|_| io::Error::other("WAL worker stopped during initialization"))??;
        let compaction = CompactionControl {
            exclusive: Arc::new(Mutex::new(())),
            wake: compaction_wake,
        };
        let worker_compaction = compaction.clone();
        let directory = Arc::new(directory);
        let worker_wal = Arc::clone(&wal);
        let worker_state = Arc::clone(&state);
        let worker_directory = Arc::clone(&directory);
        let worker_gate = Arc::clone(&gate);
        workers.threads.push(
            thread::Builder::new()
                .name("lsm-flusher".to_owned())
                .spawn(move || {
                    flush_worker(
                        flush_receiver,
                        worker_state,
                        worker_directory,
                        options,
                        worker_gate,
                        worker_compaction,
                        worker_wal,
                    )
                })?,
        );
        let compaction_lock = Arc::clone(&compaction.exclusive);
        let compaction_state = Arc::clone(&state);
        let compaction_directory = Arc::clone(&directory);
        workers.threads.push(
            thread::Builder::new()
                .name("lsm-compactor".to_owned())
                .spawn(move || {
                    compaction_worker(
                        compaction_receiver,
                        &compaction_state,
                        &compaction_directory,
                        options,
                        &compaction_lock,
                    )
                })?,
        );
        let store = Self {
            directory,
            state,
            wal,
            write_barrier,
            sequence,
            compaction,
            options,
            flush_sender,
            wal_sender,
            flush_gate: gate,
            _workers: Arc::new(workers),
        };
        Ok(store)
    }

    pub fn put(&self, key: &[u8], value: &[u8]) -> io::Result<u64> {
        self.write_record(key, Some(value))
    }

    pub fn delete(&self, key: &[u8]) -> io::Result<u64> {
        self.write_record(key, None)
    }

    pub fn apply_batch(&self, operations: &[(Vec<u8>, Option<Vec<u8>>)]) -> io::Result<()> {
        if operations.is_empty() {
            return Ok(());
        }
        if operations.len() == 1 {
            let (key, value) = &operations[0];
            self.write_record(key, value.as_deref())?;
            return Ok(());
        }

        let mut total_bytes = 0usize;
        for (key, value) in operations {
            if key.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "keys must not be empty",
                ));
            }
            let encoded_size = 17usize
                .checked_add(key.len())
                .and_then(|size| size.checked_add(value.as_ref().map_or(0, Vec::len)));
            if encoded_size.is_none_or(|size| size > MAX_RECORD_BYTES) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "record is too large",
                ));
            }
            total_bytes = total_bytes.saturating_add(record_size(key, value.as_deref()));
        }

        // Large batches follow the normal per-record path so one committed
        // Raft batch cannot bypass the configured MemTable budget.
        if total_bytes > self.options.memtable_bytes {
            for (key, value) in operations {
                self.write_record(key, value.as_deref())?;
            }
            return Ok(());
        }

        loop {
            let (active_bytes, has_immutable, flush_error) = {
                let state = self.state.read().unwrap_or_else(|p| p.into_inner());
                (
                    state.memtable.bytes(),
                    !state.immutables.is_empty(),
                    state.flush_error.clone(),
                )
            };
            if let Some(error) = flush_error {
                return Err(io::Error::other(format!(
                    "background flush failed; call flush() to retry: {error}"
                )));
            }
            let pending = self.flush_gate.pending.load(Ordering::Acquire);
            if pending && active_bytes >= self.options.memtable_bytes {
                self.wait_for_flush();
                continue;
            }
            if !pending && (has_immutable || active_bytes >= self.options.memtable_bytes) {
                self.schedule_flush()?;
                continue;
            }

            let barrier = self.write_barrier.read().unwrap_or_else(|p| p.into_inner());
            let (active, active_bytes, has_immutable, flush_error) = {
                let state = self.state.read().unwrap_or_else(|p| p.into_inner());
                (
                    Arc::clone(&state.memtable),
                    state.memtable.bytes(),
                    !state.immutables.is_empty(),
                    state.flush_error.clone(),
                )
            };
            if let Some(error) = flush_error {
                drop(barrier);
                return Err(io::Error::other(format!(
                    "background flush failed; call flush() to retry: {error}"
                )));
            }
            let pending = self.flush_gate.pending.load(Ordering::Acquire);
            if active_bytes >= self.options.memtable_bytes || (!pending && has_immutable) {
                drop(barrier);
                if pending {
                    self.wait_for_flush();
                } else {
                    self.schedule_flush()?;
                }
                continue;
            }
            if !active.try_reserve(total_bytes, self.options.memtable_bytes) {
                drop(barrier);
                if pending {
                    self.wait_for_flush();
                } else {
                    self.schedule_flush()?;
                }
                continue;
            }

            let sequence_count = operations.len() as u64;
            let first_sequence =
                match self
                    .sequence
                    .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |sequence| {
                        sequence.checked_add(sequence_count)
                    }) {
                    Ok(sequence) => sequence + 1,
                    Err(_) => {
                        active.release_reservation(total_bytes);
                        drop(barrier);
                        return Err(io::Error::other("sequence number exhausted"));
                    }
                };
            let mut receivers = Vec::with_capacity(operations.len());
            for (offset, (key, value)) in operations.iter().enumerate() {
                let record = Record {
                    sequence: first_sequence + offset as u64,
                    key: key.clone(),
                    value: value.clone(),
                };
                let (response_sender, response_receiver) = mpsc::channel();
                if self
                    .wal_sender
                    .send(WalRequest {
                        record,
                        response: response_sender,
                    })
                    .is_err()
                {
                    let error = io::Error::other("WAL writer has stopped");
                    self.wal
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .write_error = Some(error.to_string());
                    active.release_reservation(total_bytes);
                    drop(barrier);
                    return Err(error);
                }
                receivers.push(response_receiver);
            }

            let mut records = Vec::with_capacity(receivers.len());
            let mut first_error = None;
            for receiver in receivers {
                match receiver.recv() {
                    Ok(Ok(record)) => records.push(record),
                    Ok(Err(error)) => {
                        if first_error.is_none() {
                            first_error = Some(error);
                        }
                    }
                    Err(_) => {
                        let error =
                            io::Error::other("WAL writer stopped before acknowledging a batch");
                        self.wal
                            .lock()
                            .unwrap_or_else(|p| p.into_inner())
                            .write_error = Some(error.to_string());
                        if first_error.is_none() {
                            first_error = Some(error);
                        }
                    }
                }
            }
            if let Some(error) = first_error {
                active.release_reservation(total_bytes);
                drop(barrier);
                return Err(error);
            }
            for record in records {
                active.insert_reserved(record);
            }
            let should_flush = active.bytes() >= self.options.memtable_bytes;
            let flush_was_pending = self.flush_gate.pending.load(Ordering::Acquire);
            drop(barrier);
            if should_flush {
                if flush_was_pending {
                    self.wait_for_flush();
                }
                if let Err(error) = self.schedule_flush() {
                    eprintln!("background flush could not be scheduled: {error}");
                }
            }
            return Ok(());
        }
    }

    fn write_record(&self, key: &[u8], value: Option<&[u8]>) -> io::Result<u64> {
        if key.is_empty() {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "keys must not be empty",
            ));
        }
        let encoded_size = 17usize
            .checked_add(key.len())
            .and_then(|size| size.checked_add(value.map_or(0, <[u8]>::len)));
        if encoded_size.is_none_or(|size| size > MAX_RECORD_BYTES) {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "record is too large",
            ));
        }
        loop {
            let (active_bytes, has_immutable, flush_error) = {
                let state = self.state.read().unwrap_or_else(|p| p.into_inner());
                (
                    state.memtable.bytes(),
                    !state.immutables.is_empty(),
                    state.flush_error.clone(),
                )
            };
            if let Some(error) = flush_error {
                return Err(io::Error::other(format!(
                    "background flush failed; call flush() to retry: {error}"
                )));
            }
            let pending = self.flush_gate.pending.load(Ordering::Acquire);
            if pending && active_bytes >= self.options.memtable_bytes {
                self.wait_for_flush();
                continue;
            }
            if !pending && has_immutable {
                self.schedule_flush()?;
                continue;
            }
            if !pending && active_bytes >= self.options.memtable_bytes {
                self.schedule_flush()?;
                continue;
            }

            let barrier = self.write_barrier.read().unwrap_or_else(|p| p.into_inner());
            let (active, active_bytes, has_immutable, flush_error) = {
                let state = self.state.read().unwrap_or_else(|p| p.into_inner());
                (
                    Arc::clone(&state.memtable),
                    state.memtable.bytes(),
                    !state.immutables.is_empty(),
                    state.flush_error.clone(),
                )
            };
            if let Some(error) = flush_error {
                drop(barrier);
                return Err(io::Error::other(format!(
                    "background flush failed; call flush() to retry: {error}"
                )));
            }
            let pending = self.flush_gate.pending.load(Ordering::Acquire);
            if active_bytes >= self.options.memtable_bytes || (!pending && has_immutable) {
                drop(barrier);
                if pending {
                    self.wait_for_flush();
                } else {
                    self.schedule_flush()?;
                }
                continue;
            }
            let record_bytes = record_size(key, value);
            if !active.try_reserve(record_bytes, self.options.memtable_bytes) {
                drop(barrier);
                if pending {
                    self.wait_for_flush();
                } else {
                    self.schedule_flush()?;
                }
                continue;
            }
            let previous_sequence =
                match self
                    .sequence
                    .fetch_update(Ordering::Relaxed, Ordering::Relaxed, |sequence| {
                        sequence.checked_add(1)
                    }) {
                    Ok(sequence) => sequence,
                    Err(_) => {
                        active.release_reservation(record_bytes);
                        drop(barrier);
                        return Err(io::Error::other("sequence number exhausted"));
                    }
                };
            let sequence = previous_sequence + 1;
            let record = Record {
                sequence,
                key: key.to_vec(),
                value: value.map(ToOwned::to_owned),
            };
            let (response_sender, response_receiver) = mpsc::channel();
            if self
                .wal_sender
                .send(WalRequest {
                    record,
                    response: response_sender,
                })
                .is_err()
            {
                let error = io::Error::other("WAL writer has stopped");
                self.wal
                    .lock()
                    .unwrap_or_else(|p| p.into_inner())
                    .write_error = Some(error.to_string());
                active.release_reservation(record_bytes);
                drop(barrier);
                return Err(error);
            }
            let record = match response_receiver.recv() {
                Ok(Ok(record)) => record,
                Ok(Err(error)) => {
                    active.release_reservation(record_bytes);
                    drop(barrier);
                    return Err(error);
                }
                Err(_) => {
                    let error = io::Error::other("WAL writer stopped before acknowledging a write");
                    self.wal
                        .lock()
                        .unwrap_or_else(|p| p.into_inner())
                        .write_error = Some(error.to_string());
                    active.release_reservation(record_bytes);
                    drop(barrier);
                    return Err(error);
                }
            };
            active.insert_reserved(record);
            let should_flush = active.bytes() >= self.options.memtable_bytes;
            let flush_was_pending = self.flush_gate.pending.load(Ordering::Acquire);
            drop(barrier);
            if should_flush {
                if flush_was_pending {
                    self.wait_for_flush();
                }
                if let Err(error) = self.schedule_flush() {
                    eprintln!("background flush could not be scheduled: {error}");
                }
            }
            return Ok(sequence);
        }
    }

    pub fn get(&self, key: &[u8]) -> io::Result<Option<Vec<u8>>> {
        let state = self
            .state
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let active = Arc::clone(&state.memtable);
        let immutables: Vec<_> = state
            .immutables
            .iter()
            .rev()
            .map(|immutable| Arc::clone(&immutable.records))
            .collect();
        let tables = Arc::clone(&state.tables);
        drop(state);
        if let Some(value) = active.get(key) {
            return Ok(value);
        }
        for immutable in immutables {
            if let Some(value) = immutable.get(key) {
                return Ok(value);
            }
        }
        let mut newest: Option<(usize, Record)> = None;
        for index in tables.point_candidates(key) {
            if let Some(record) = tables.files[index].lookup(key)?
                && newest.as_ref().is_none_or(|(position, current)| {
                    (record.sequence, Reverse(index)) > (current.sequence, Reverse(*position))
                })
            {
                newest = Some((index, record));
            }
        }
        Ok(newest.and_then(|(_, record)| record.value))
    }

    pub fn scan(
        &self,
        start_inclusive: &[u8],
        end_exclusive: Option<&[u8]>,
        limit: usize,
    ) -> io::Result<Vec<(Vec<u8>, Vec<u8>)>> {
        self.scan_with_budget(start_inclusive, end_exclusive, limit, usize::MAX)
    }

    pub(crate) fn scan_with_budget(
        &self,
        start_inclusive: &[u8],
        end_exclusive: Option<&[u8]>,
        limit: usize,
        mut remaining_bytes: usize,
    ) -> io::Result<Vec<(Vec<u8>, Vec<u8>)>> {
        if limit == 0 || end_exclusive.is_some_and(|end| end <= start_inclusive) {
            return Ok(Vec::new());
        }
        let mut results = Vec::with_capacity(limit.min(1024));
        self.visit_range(start_inclusive, end_exclusive, |key, value| {
            let row_bytes = 8 + key.len() + value.len(); // two wire size prefixes
            remaining_bytes = remaining_bytes.checked_sub(row_bytes).ok_or_else(|| {
                io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "scan response exceeds its byte limit",
                )
            })?;
            results.push((key, value));
            Ok(results.len() < limit)
        })?;
        Ok(results)
    }

    pub(crate) fn visit_range(
        &self,
        start_inclusive: &[u8],
        end_exclusive: Option<&[u8]>,
        mut visit: impl FnMut(Vec<u8>, Vec<u8>) -> io::Result<bool>,
    ) -> io::Result<()> {
        let barrier = self
            .write_barrier
            .write()
            .unwrap_or_else(|p| p.into_inner());
        let state = self
            .state
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let active = Arc::clone(&state.memtable);
        let immutables: Vec<_> = state
            .immutables
            .iter()
            .map(|immutable| Arc::clone(&immutable.records))
            .collect();
        let tables = Arc::clone(&state.tables);
        drop(state);
        let active_snapshot = active.snapshot_range(start_inclusive, end_exclusive);
        let immutable_snapshots: Vec<_> = immutables
            .iter()
            .map(|immutable| immutable.snapshot_range(start_inclusive, end_exclusive))
            .collect();
        drop(barrier);

        let candidates = tables.range_candidates(start_inclusive, end_exclusive);
        let mut sources = Vec::with_capacity(candidates.len() + immutable_snapshots.len() + 1);
        let buffer_limit = range_buffer_bytes(candidates.len());
        for index in candidates {
            sources.push(ScanSource::Table(tables.files[index].range_iter(
                start_inclusive,
                end_exclusive,
                buffer_limit,
            )));
        }
        sources.push(ScanSource::MemTable(active_snapshot.into_iter()));
        for snapshot in immutable_snapshots {
            sources.push(ScanSource::MemTable(snapshot.into_iter()));
        }

        merge_newest(sources, |record| {
            if let Some(value) = record.value {
                visit(record.key, value)
            } else {
                Ok(true)
            }
        })
    }

    pub fn flush(&self) -> io::Result<()> {
        self.flush_records()?;
        // Explicit flush still gives eligible maintenance a turn before returning.
        if let Err(error) = compact_background(
            &self.state,
            &self.directory,
            self.options,
            &self.compaction.exclusive,
            true,
        ) {
            record_compaction_error(&self.state, error);
        }
        Ok(())
    }

    fn flush_records(&self) -> io::Result<()> {
        let mut retried_failure = false;
        loop {
            if self.flush_gate.pending.load(Ordering::Acquire) {
                self.wait_for_flush();
            }
            let barrier = self
                .write_barrier
                .write()
                .unwrap_or_else(|p| p.into_inner());
            let mut state = self
                .state
                .write()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            if self.flush_gate.pending.load(Ordering::Acquire) {
                drop(state);
                drop(barrier);
                continue;
            }
            if let Some(error) = state.flush_error.take() {
                if retried_failure {
                    state.flush_error = Some(error.clone());
                    return Err(io::Error::other(error));
                }
                retried_failure = true;
            }
            if !state.immutables.is_empty() || !state.memtable.is_empty() {
                self.enqueue_flush_locked(&mut state)?;
                drop(state);
                drop(barrier);
                continue;
            }
            let wal = self.wal.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(error) = &wal.write_error {
                return Err(io::Error::other(format!(
                    "WAL is unavailable after a write error: {error}"
                )));
            }
            wal.file.sync_all()?;
            return Ok(());
        }
    }

    pub fn compact(&self) -> io::Result<()> {
        self.flush_records()?;
        let _barrier = self
            .write_barrier
            .write()
            .unwrap_or_else(|p| p.into_inner());
        let _compaction = self
            .compaction
            .exclusive
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let mut state = self
            .state
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let result = self.compact_locked(&mut state);
        if let Err(error) = &result {
            state.compaction_error = Some(error.to_string());
        } else {
            self.compaction.request();
        }
        result
    }

    /// Atomically replaces the visible keyspace with a complete state snapshot.
    /// The replacement SSTable and manifest become durable before old WAL
    /// segments are removed, so recovery observes either the old state plus its
    /// WAL or the complete replacement state.
    pub fn replace_with_snapshot(&self, entries: &[(Vec<u8>, Vec<u8>)]) -> io::Result<()> {
        let mut previous_key: Option<&[u8]> = None;
        for (key, value) in entries {
            if key.is_empty() {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "snapshot keys must not be empty",
                ));
            }
            if previous_key.is_some_and(|previous| previous >= key.as_slice()) {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "snapshot keys must be strictly sorted and unique",
                ));
            }
            if 17usize
                .checked_add(key.len())
                .and_then(|size| size.checked_add(value.len()))
                .is_none_or(|size| size > MAX_RECORD_BYTES)
            {
                return Err(io::Error::new(
                    io::ErrorKind::InvalidInput,
                    "snapshot record is too large",
                ));
            }
            previous_key = Some(key);
        }
        self.replace_with_snapshot_rows(entries.iter().cloned().map(Ok))
    }

    /// The caller validates the snapshot's sorted, unique keys and record limits.
    /// Iterator errors leave the previous manifest and WAL contents recoverable.
    pub(crate) fn replace_with_snapshot_rows(
        &self,
        entries: impl ExactSizeIterator<Item = io::Result<(Vec<u8>, Vec<u8>)>>,
    ) -> io::Result<()> {
        self.flush_records()?;
        let _barrier = self
            .write_barrier
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let _compaction = self
            .compaction
            .exclusive
            .lock()
            .unwrap_or_else(|p| p.into_inner());
        let mut state = self
            .state
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if !state.memtable.is_empty() || !state.immutables.is_empty() {
            return Err(io::Error::other(
                "storage changed while preparing the state snapshot",
            ));
        }

        // Include writes that finished while snapshot validation and flush ran.
        let checkpoint = self
            .sequence
            .load(Ordering::Acquire)
            .max(u64::from(entries.len() != 0));
        let records = entries.map(|row| {
            let (key, value) = row?;
            Ok(Record {
                sequence: checkpoint,
                key,
                value: Some(value),
            })
        });
        let table = Arc::new(Sstable::create_from_records(
            &self.directory,
            state.allocate_table_id()?,
            1,
            records,
        )?);

        // Switch to a fresh active segment before publishing the manifest. If
        // publishing fails, all prior segments remain available for recovery.
        let old_wal_paths = (|| -> io::Result<Vec<PathBuf>> {
            let mut wal = self.wal.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(error) = &wal.write_error {
                return Err(io::Error::other(format!(
                    "WAL is unavailable after a write error: {error}"
                )));
            }
            wal.file.sync_all()?;
            let next_path = wal_path(&self.directory, wal.next_id);
            let next_file = OpenOptions::new()
                .create_new(true)
                .read(true)
                .write(true)
                .open(&next_path)?;
            if let Err(error) = next_file
                .sync_all()
                .and_then(|()| sync_directory(&self.directory))
            {
                drop(next_file);
                let _ = fs::remove_file(&next_path);
                let _ = sync_directory(&self.directory);
                return Err(error);
            }
            let old_active = std::mem::replace(&mut wal.active_path, next_path);
            let old_file = std::mem::replace(&mut wal.file, next_file);
            drop(old_file);
            wal.active_end = 0;
            wal.segments.push(old_active);
            wal.next_id = wal.next_id.saturating_add(1);
            Ok(wal.segments.clone())
        })();
        let old_wal_paths = match old_wal_paths {
            Ok(paths) => paths,
            Err(error) => {
                let _ = fs::remove_file(Sstable::path(&self.directory, table.id, table.level));
                let _ = sync_directory(&self.directory);
                return Err(error);
            }
        };

        let publication =
            match write_manifest(&self.directory, std::slice::from_ref(&table), checkpoint) {
                Ok(publication) => publication,
                Err(error) => {
                    let _ = fs::remove_file(Sstable::path(&self.directory, table.id, table.level));
                    let _ = sync_directory(&self.directory);
                    return Err(error);
                }
            };

        let old_tables =
            std::mem::replace(&mut state.tables, TableSet::new(vec![Arc::clone(&table)]));
        state.persisted_sequence = checkpoint;
        state.memtable = Arc::new(MemTable::new());
        state.immutables.clear();
        state.flush_error = None;
        state.compaction_error = None;
        self.sequence.store(checkpoint, Ordering::Release);
        drop(state);

        // A rename is visible even when its directory sync fails. Keep both
        // generations so either manifest has all its inputs after restart.
        publication.durable?;
        let mut removed_table = false;
        for old in &old_tables.files {
            if old.id != table.id || old.level != table.level {
                match fs::remove_file(Sstable::path(&self.directory, old.id, old.level)) {
                    Ok(()) => removed_table = true,
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                    Err(error) => {
                        eprintln!("old SSTable cleanup will be retried after restart: {error}")
                    }
                }
            }
        }
        if removed_table && let Err(error) = sync_directory(&self.directory) {
            eprintln!("old SSTable cleanup will be retried after restart: {error}");
        }

        let mut retained = Vec::new();
        for path in &old_wal_paths {
            match fs::remove_file(path) {
                Ok(()) => {}
                Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                Err(_) => retained.push(path.clone()),
            }
        }
        if !old_wal_paths.is_empty()
            && let Err(error) = sync_directory(&self.directory)
        {
            retained.clone_from(&old_wal_paths);
            eprintln!("old WAL segment cleanup will be retried after restart: {error}");
        }
        let mut wal = self.wal.lock().unwrap_or_else(|p| p.into_inner());
        wal.segments = retained;
        self.compaction.request();
        Ok(())
    }

    pub fn stats(&self) -> io::Result<StoreStats> {
        let state = self
            .state
            .read()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        let wal = self.wal.lock().unwrap_or_else(|p| p.into_inner());
        Ok(StoreStats {
            sequence: self.sequence.load(Ordering::Acquire),
            memtable_bytes: state.memtable.bytes()
                + state
                    .immutables
                    .iter()
                    .map(|immutable| immutable.bytes)
                    .sum::<usize>(),
            immutable_memtables: state.immutables.len(),
            sstable_count: state.tables.files.len(),
            wal_bytes: wal.active_end
                + wal
                    .segments
                    .iter()
                    .filter_map(|path| fs::metadata(path).ok())
                    .map(|metadata| metadata.len())
                    .sum::<u64>()
                + state
                    .immutables
                    .iter()
                    .flat_map(|immutable| immutable.wal_paths.iter())
                    .filter_map(|path| fs::metadata(path).ok())
                    .map(|metadata| metadata.len())
                    .sum::<u64>(),
            wal_backend: wal.mode.name(),
            wal_write_syncs: wal.write_syncs,
            wal_records_synced: wal.records_synced,
            flush_pending: self.flush_gate.pending.load(Ordering::Acquire),
            flush_failed: state.flush_error.is_some(),
            wal_failed: wal.write_error.is_some(),
            compaction_failed: state.compaction_error.is_some(),
            maintenance: state.maintenance,
        })
    }

    pub fn directory(&self) -> &Path {
        self.directory.as_path()
    }

    fn schedule_flush(&self) -> io::Result<()> {
        let _barrier = self
            .write_barrier
            .write()
            .unwrap_or_else(|p| p.into_inner());
        let mut state = self
            .state
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if let Some(error) = &state.flush_error {
            return Err(io::Error::other(format!(
                "background flush failed; call flush() to retry: {error}"
            )));
        }
        self.enqueue_flush_locked(&mut state)
    }

    fn enqueue_flush_locked(&self, state: &mut State) -> io::Result<()> {
        if self.flush_gate.pending.load(Ordering::Acquire) {
            return Ok(());
        }
        let task = if let Some(immutable) = state.immutables.first() {
            FlushTask {
                immutable_id: immutable.id,
                table_id: immutable.table_id,
                records: Arc::clone(&immutable.records),
                wal_paths: immutable.wal_paths.clone(),
            }
        } else {
            if state.memtable.is_empty() {
                return Ok(());
            }
            let table_id = state.allocate_table_id()?;
            let mut wal = self.wal.lock().unwrap_or_else(|p| p.into_inner());
            if let Some(error) = &wal.write_error {
                return Err(io::Error::other(format!(
                    "WAL is unavailable after a write error: {error}"
                )));
            }
            // The write barrier drains writers, and each WAL group completes
            // its data sync before acknowledging. Only the new segment needs
            // to be made durable before writers switch to it.
            let next_id = wal.next_id;
            let next_path = wal_path(&self.directory, next_id);
            let next_wal = OpenOptions::new()
                .create_new(true)
                .read(true)
                .write(true)
                .open(&next_path)?;
            if let Err(error) = next_wal.sync_all() {
                drop(next_wal);
                let _ = fs::remove_file(&next_path);
                return Err(error);
            }
            if let Err(error) = sync_directory(&self.directory) {
                let _ = fs::remove_file(&next_path);
                return Err(error);
            }

            let old_path = std::mem::replace(&mut wal.active_path, next_path);
            let old_wal = std::mem::replace(&mut wal.file, next_wal);
            drop(old_wal);
            wal.active_end = 0;
            wal.segments.push(old_path);
            wal.next_id = wal.next_id.saturating_add(1);

            let records = Arc::clone(&state.memtable);
            let immutable_bytes = records.bytes();
            state.memtable = Arc::new(MemTable::new());
            let immutable_id = state.next_immutable_id;
            state.next_immutable_id = state.next_immutable_id.saturating_add(1);
            let wal_paths = std::mem::take(&mut wal.segments);
            drop(wal);
            state.immutables.push(ImmutableMemtable {
                id: immutable_id,
                table_id,
                bytes: immutable_bytes,
                records: Arc::clone(&records),
                wal_paths: wal_paths.clone(),
            });
            FlushTask {
                immutable_id,
                table_id,
                records,
                wal_paths,
            }
        };

        self.flush_gate.pending.store(true, Ordering::Release);
        if let Err(error) = self.flush_sender.send(task) {
            let _guard = self
                .flush_gate
                .mutex
                .lock()
                .unwrap_or_else(|poisoned| poisoned.into_inner());
            self.flush_gate.pending.store(false, Ordering::Release);
            state.flush_error = Some(error.to_string());
            self.flush_gate.changed.notify_all();
            return Err(io::Error::other(error.to_string()));
        }
        Ok(())
    }

    fn wait_for_flush(&self) {
        let mut guard = self
            .flush_gate
            .mutex
            .lock()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        while self.flush_gate.pending.load(Ordering::Acquire) {
            guard = self
                .flush_gate
                .changed
                .wait(guard)
                .unwrap_or_else(|poisoned| poisoned.into_inner());
        }
    }

    fn compact_locked(&self, state: &mut State) -> io::Result<()> {
        if state.tables.files.len() < 2 {
            state.compaction_error = None;
            return Ok(());
        }
        let current_tables = Arc::clone(&state.tables);
        let selected = &current_tables.files;
        let started = Instant::now();
        let level = selected.iter().map(|t| t.level).max().unwrap_or(1).max(1);
        let outputs = merge_tables(&self.directory, selected, level, &[], &[], || {
            state.allocate_table_id()
        })?;
        publish_compaction(state, &self.directory, selected, outputs, started)?;
        retire_compaction_inputs(&self.directory, selected);
        Ok(())
    }
}

// Sources are strictly sorted and contain at most one version per key.
// Return false from the callback to stop before decoding another record.
fn merge_newest(
    mut sources: Vec<ScanSource<'_>>,
    mut emit: impl FnMut(Record) -> io::Result<bool>,
) -> io::Result<()> {
    let mut heap: BinaryHeap<Reverse<(Vec<u8>, usize)>> = BinaryHeap::new();
    let mut current_records = Vec::with_capacity(sources.len());
    for (source_index, source) in sources.iter_mut().enumerate() {
        let record = source.next_record()?;
        if let Some(record) = &record {
            heap.push(Reverse((record.key.clone(), source_index)));
        }
        current_records.push(record);
    }

    let mut refill_sources = Vec::with_capacity(sources.len());
    while let Some(Reverse((key, _))) = heap.peek().cloned() {
        let mut newest: Option<Record> = None;
        refill_sources.clear();
        while let Some(Reverse((next_key, _))) = heap.peek()
            && next_key == &key
        {
            let Reverse((_, source_index)) = heap.pop().expect("heap entry was observed");
            let record = current_records[source_index]
                .take()
                .expect("heap entry has a current record");
            if newest
                .as_ref()
                .is_none_or(|current| record.sequence > current.sequence)
            {
                newest = Some(record);
            }
            refill_sources.push(source_index);
        }
        if let Some(record) = newest
            && !emit(record)?
        {
            break;
        }
        for &source_index in &refill_sources {
            let record = sources[source_index].next_record()?;
            if let Some(record) = &record {
                heap.push(Reverse((record.key.clone(), source_index)));
            }
            current_records[source_index] = record;
        }
    }

    Ok(())
}

const COMPACTION_TARGET_BYTES: usize = 4 * 1024 * 1024;

// Until the manifest rename, each output belongs solely to this merge. A
// creation or publication error must release the files even without restart.
struct CompactionOutputs<'a> {
    directory: &'a Path,
    paths: Vec<PathBuf>,
    tables: Vec<Arc<Sstable>>,
}

impl Drop for CompactionOutputs<'_> {
    fn drop(&mut self) {
        if self.paths.is_empty() {
            return;
        }
        self.tables.clear();
        for path in &self.paths {
            if let Err(error) = fs::remove_file(path)
                && error.kind() != io::ErrorKind::NotFound
            {
                eprintln!("unpublished SSTable cleanup will be retried after restart: {error}");
            }
        }
        let _ = sync_directory(self.directory);
    }
}

fn merge_tables<'a>(
    directory: &'a Path,
    selected: &[Arc<Sstable>],
    output_level: u32,
    retained: &[Arc<Sstable>],
    mut split_before: &[Vec<u8>],
    mut allocate_table_id: impl FnMut() -> io::Result<u64>,
) -> io::Result<CompactionOutputs<'a>> {
    // Cursors release their file locks between records, including during output sync.
    let buffer_limit = range_buffer_bytes(selected.len());
    let sources = selected
        .iter()
        .map(|table| ScanSource::Table(table.range_iter(b"", None, buffer_limit)))
        .collect();
    let retained_ranges = merged_key_ranges(retained);
    let mut remaining_ranges = retained_ranges.as_slice();
    let mut outputs = CompactionOutputs {
        directory,
        paths: Vec::new(),
        tables: Vec::new(),
    };
    let mut batch = Vec::new();
    let mut bytes = 0usize;
    let mut write_batch = |entries: &mut Vec<(Vec<u8>, Record)>| -> io::Result<()> {
        let id = allocate_table_id()?;
        outputs
            .paths
            .push(Sstable::path(directory, id, output_level));
        outputs
            .tables
            .push(Arc::new(Sstable::create_compaction_output(
                directory,
                id,
                output_level,
                entries,
            )?));
        entries.clear();
        Ok(())
    };
    merge_newest(sources, |record| {
        if record.value.is_none() {
            let key = record.key.as_slice();
            // The merge visits keys in order. Once a retained range ends,
            // it cannot contain an older version of any later key.
            while remaining_ranges.first().is_some_and(|&(_, end)| end < key) {
                remaining_ranges = &remaining_ranges[1..];
            }
            if remaining_ranges
                .first()
                .is_none_or(|&(start, _)| start > key)
            {
                return Ok(true);
            }
        }
        let crosses_gap = split_before.first().is_some_and(|key| key <= &record.key);
        if crosses_gap {
            let passed = split_before.partition_point(|key| key <= &record.key);
            split_before = &split_before[passed..];
        }
        let size = 25 + record.key.len() + record.value.as_ref().map_or(0, Vec::len);
        if !batch.is_empty() && (crosses_gap || bytes + size > COMPACTION_TARGET_BYTES) {
            write_batch(&mut batch)?;
            bytes = 0;
        }
        bytes += size;
        batch.push((record.key.clone(), record));
        Ok(true)
    })?;
    if !batch.is_empty() {
        write_batch(&mut batch)?;
    }
    if !outputs.paths.is_empty() {
        // Make every output rename durable before the manifest can reference it.
        sync_directory(directory)?;
    }
    Ok(outputs)
}

fn publish_compaction(
    state: &mut State,
    directory: &Path,
    selected: &[Arc<Sstable>],
    mut outputs: CompactionOutputs<'_>,
    started: Instant,
) -> io::Result<()> {
    let selected_ids: std::collections::BTreeSet<_> =
        selected.iter().map(|t| (t.id, t.level)).collect();
    let mut tables: Vec<_> = state
        .tables
        .files
        .iter()
        .filter(|t| !selected_ids.contains(&(t.id, t.level)))
        .cloned()
        .collect();
    if tables.len() + selected.len() != state.tables.files.len() {
        return Err(io::Error::other("compaction inputs changed"));
    }
    let input_bytes = selected.iter().map(|table| table.size_bytes).sum::<u64>();
    let output_bytes = outputs
        .tables
        .iter()
        .map(|table| table.size_bytes)
        .sum::<u64>();
    tables.extend(outputs.tables.iter().cloned());
    let publication = write_manifest(directory, &tables, state.persisted_sequence)?;
    // The manifest was renamed. Its new files may already be visible even
    // when the directory sync fails, so keep both generations in that case.
    outputs.paths.clear();
    state.tables = TableSet::new(tables);
    publication.durable?;
    state.compaction_error = None;
    let metrics = &mut state.maintenance;
    metrics.compaction_count = metrics.compaction_count.saturating_add(1);
    metrics.compaction_micros = metrics
        .compaction_micros
        .saturating_add(elapsed_micros(started));
    metrics.compaction_input_bytes = metrics.compaction_input_bytes.saturating_add(input_bytes);
    metrics.compaction_output_bytes = metrics.compaction_output_bytes.saturating_add(output_bytes);
    Ok(())
}

fn retire_compaction_inputs(directory: &Path, selected: &[Arc<Sstable>]) {
    // Recovery follows the durable manifest and removes any retired files
    // whose unlinks did not reach disk before a crash.
    for old in selected {
        let _ = fs::remove_file(Sstable::path(directory, old.id, old.level));
    }
}

fn elapsed_micros(started: Instant) -> u64 {
    u64::try_from(started.elapsed().as_micros()).unwrap_or(u64::MAX)
}

fn flush_worker(
    receiver: Receiver<FlushTask>,
    state: Arc<RwLock<State>>,
    directory: Arc<PathBuf>,
    options: StoreOptions,
    gate: Arc<FlushGate>,
    compaction: CompactionControl,
    wal: Arc<Mutex<WalState>>,
) {
    while let Ok(task) = receiver.recv() {
        let high_watermark = options.compact_after_tables.saturating_mul(2);
        if let Err(error) =
            relieve_level_zero_pressure(&state, &directory, &compaction.exclusive, high_watermark)
        {
            record_compaction_error(&state, error);
        }
        let result = flush_snapshot(&task, &state, &directory, &wal);
        if let Err(error) = &result {
            eprintln!("background flush failed: {error}");
            state.write().unwrap_or_else(|p| p.into_inner()).flush_error = Some(error.to_string());
        }
        {
            let _guard = gate.mutex.lock().unwrap_or_else(|p| p.into_inner());
            gate.pending.store(false, Ordering::Release);
            gate.changed.notify_all();
        }
        if result.is_ok() {
            compaction.request();
        }
    }
}

fn compaction_worker(
    wake: Receiver<()>,
    state: &RwLock<State>,
    directory: &Path,
    options: StoreOptions,
    compaction: &Mutex<()>,
) {
    loop {
        if matches!(wake.try_recv(), Err(TryRecvError::Disconnected)) {
            break;
        }
        match compact_background(state, directory, options, compaction, false) {
            Ok(true) => {}
            Ok(false) => {
                if wake.recv().is_err() {
                    break;
                }
            }
            Err(error) => {
                record_compaction_error(state, error);
                if matches!(
                    wake.recv_timeout(COMPACTION_RETRY_DELAY),
                    Err(mpsc::RecvTimeoutError::Disconnected)
                ) {
                    break;
                }
            }
        }
    }
}

fn record_compaction_error(state: &RwLock<State>, error: io::Error) {
    eprintln!("background compaction failed: {error}");
    state
        .write()
        .unwrap_or_else(|poisoned| poisoned.into_inner())
        .compaction_error = Some(error.to_string());
}

fn wal_worker(
    receiver: Receiver<WalRequest>,
    wal: Arc<Mutex<WalState>>,
    mode: WalMode,
    ready: SyncSender<io::Result<()>>,
) {
    let mut writer = match WalWriter::open(mode) {
        Ok(writer) => writer,
        Err(error) => {
            let _ = ready.send(Err(error));
            return;
        }
    };
    if ready.send(Ok(())).is_err() {
        return;
    }
    while let Ok(first) = receiver.recv() {
        let deadline = Instant::now() + GROUP_COMMIT_WINDOW;
        let mut batch = Vec::with_capacity(MAX_GROUP_RECORDS);
        batch.push(first);
        while batch.len() < MAX_GROUP_RECORDS {
            let remaining = deadline.saturating_duration_since(Instant::now());
            if remaining.is_zero() {
                break;
            }
            match receiver.recv_timeout(remaining) {
                Ok(request) => batch.push(request),
                Err(mpsc::RecvTimeoutError::Timeout | mpsc::RecvTimeoutError::Disconnected) => {
                    break;
                }
            }
        }

        match append_and_sync_batch(&wal, &batch, &mut writer) {
            Ok(()) => {
                for request in batch {
                    let _ = request.response.send(Ok(request.record));
                }
            }
            Err(error) => {
                let message = error.to_string();
                for request in batch {
                    let _ = request
                        .response
                        .send(Err(io::Error::other(message.clone())));
                }
            }
        }
    }
}

fn append_and_sync_batch(
    wal: &Mutex<WalState>,
    batch: &[WalRequest],
    writer: &mut WalWriter,
) -> io::Result<()> {
    let mut wal = wal.lock().unwrap_or_else(|p| p.into_inner());
    if let Some(error) = &wal.write_error {
        return Err(io::Error::other(format!(
            "WAL is unavailable after a write error: {error}"
        )));
    }
    let original_length = wal.active_end;
    let WalState {
        file, active_path, ..
    } = &mut *wal;
    let end = match writer.write_batch(
        file,
        active_path,
        original_length,
        batch.iter().map(|request| &request.record),
    ) {
        Ok(end) => end,
        Err(error) => {
            if let Err(rollback_error) = rollback_wal_write(&mut wal.file, original_length) {
                wal.write_error = Some(rollback_error.to_string());
            }
            return Err(error);
        }
    };
    wal.active_end = end;
    wal.write_syncs = wal.write_syncs.saturating_add(1);
    wal.records_synced = wal.records_synced.saturating_add(batch.len() as u64);
    Ok(())
}

fn flush_snapshot(
    task: &FlushTask,
    state: &RwLock<State>,
    directory: &Path,
    wal: &Mutex<WalState>,
) -> io::Result<()> {
    let started = Instant::now();
    let entries = task.records.snapshot();
    let checkpoint = entries
        .iter()
        .map(|(_, record)| record.sequence)
        .max()
        .unwrap_or(0);
    let table = Arc::new(Sstable::create(directory, task.table_id, 0, &entries)?);
    {
        let mut current = state
            .write()
            .unwrap_or_else(|poisoned| poisoned.into_inner());
        if !current
            .immutables
            .iter()
            .any(|immutable| immutable.id == task.immutable_id)
        {
            return Err(io::Error::other("flush snapshot is no longer active"));
        }
        let mut tables = current.tables.files.clone();
        tables.push(table);
        let checkpoint = current.persisted_sequence.max(checkpoint);
        write_manifest(directory, &tables, checkpoint)?.durable?;
        current.tables = TableSet::new(tables);
        current.persisted_sequence = checkpoint;
        current
            .immutables
            .retain(|immutable| immutable.id != task.immutable_id);
        current.flush_error = None;
        current.maintenance.flush_count = current.maintenance.flush_count.saturating_add(1);
        current.maintenance.flush_micros = current
            .maintenance
            .flush_micros
            .saturating_add(elapsed_micros(started));
    }

    // The durable checkpoint already excludes these WAL records from replay.
    // Recovery can handle any old segments whose unlinks did not reach disk.
    let mut retained = Vec::new();
    for path in &task.wal_paths {
        match fs::remove_file(path) {
            Ok(()) => {}
            Err(error) if error.kind() == io::ErrorKind::NotFound => {}
            Err(_) => retained.push(path.clone()),
        }
    }
    if !retained.is_empty() {
        let mut wal = wal.lock().unwrap_or_else(|p| p.into_inner());
        wal.segments.extend(retained);
    }
    Ok(())
}

// L1 holds ten target-size output files by byte weight. Each deeper level
// has ten times the budget of the previous one.
fn level_budget(level: u32) -> u64 {
    (COMPACTION_TARGET_BYTES as u64).saturating_mul(10u64.saturating_pow(level))
}

struct CompactionPlan {
    inputs: Vec<Arc<Sstable>>,
    output_level: u32,
    retained: Vec<Arc<Sstable>>,
    split_before: Vec<Vec<u8>>,
}

fn key_span(tables: &[Arc<Sstable>]) -> Option<(&[u8], &[u8])> {
    let ranges = tables.iter().filter_map(|table| table.bounds());
    Some((
        ranges.clone().map(|(lo, _)| lo).min()?,
        ranges.map(|(_, hi)| hi).max()?,
    ))
}

fn overlaps(table: &Sstable, span: Option<(&[u8], &[u8])>) -> bool {
    table
        .bounds()
        .zip(span)
        .is_some_and(|((lo, hi), (first, last))| hi >= first && lo <= last)
}

fn merged_key_ranges(tables: &[Arc<Sstable>]) -> Vec<(&[u8], &[u8])> {
    let mut sorted: Vec<_> = tables.iter().filter_map(|table| table.bounds()).collect();
    sorted.sort_unstable();
    let mut ranges = Vec::<(&[u8], &[u8])>::new();
    for (first, last) in sorted {
        if let Some((_, end)) = ranges.last_mut()
            && first <= *end
        {
            *end = (*end).max(last);
        } else {
            ranges.push((first, last));
        }
    }
    ranges
}

impl CompactionPlan {
    fn level_zero(tables: &TableSet, threshold: usize) -> Option<Self> {
        if level_zero_count(&tables.files) < threshold {
            return None;
        }
        // An older overlapping Level 1 layout cannot provide disjoint output
        // boundaries. Use the existing span-based selection for that layout.
        if tables
            .overlapping
            .iter()
            .any(|&index| tables.files[index].level == 1)
        {
            return Some(Self::select(&tables.files, 1, |table| table.level == 0));
        }

        let (mut inputs, remaining): (Vec<_>, Vec<_>) = tables
            .files
            .iter()
            .cloned()
            .partition(|table| table.level == 0);
        let ranges = merged_key_ranges(&inputs);
        let mut neighbors = Vec::new();
        let mut deeper = Vec::new();
        let mut split_before = Vec::new();
        for table in remaining {
            if table.level != 1 {
                deeper.push(table);
            } else if let Some((first, last)) = table.bounds() {
                let next = ranges.partition_point(|&(_, end)| end < first);
                if ranges.get(next).is_some_and(|&(start, _)| start <= last) {
                    neighbors.push(table);
                } else if next != 0 && next < ranges.len() {
                    // This retained file lies between two source ranges.
                    // No output may cover keys on both sides of it.
                    split_before.push(first.to_vec());
                }
            }
        }
        inputs.extend(neighbors);
        split_before.sort_unstable();
        let span = key_span(&inputs);
        // The retained Level 1 files are disjoint from the selected inputs.
        let retained = deeper
            .into_iter()
            .filter(|table| overlaps(table, span))
            .collect();
        Some(Self {
            inputs,
            output_level: 1,
            retained,
            split_before,
        })
    }

    fn select(
        tables: &[Arc<Sstable>],
        output_level: u32,
        source: impl Fn(&Sstable) -> bool,
    ) -> Self {
        let (mut inputs, remaining): (Vec<_>, Vec<_>) =
            tables.iter().cloned().partition(|table| source(table));
        let span = key_span(&inputs);
        let (neighbors, retained): (Vec<_>, Vec<_>) = remaining
            .into_iter()
            .partition(|table| table.level == output_level && overlaps(table, span));
        inputs.extend(neighbors);
        // Destination files can extend the source span. Check the entire
        // merged range before dropping deletes, including for legacy layouts.
        let merged_span = key_span(&inputs);
        let retained = retained
            .into_iter()
            .filter(|table| overlaps(table, merged_span))
            .collect();
        Self {
            inputs,
            output_level,
            retained,
            split_before: Vec::new(),
        }
    }

    fn promotion(tables: &[Arc<Sstable>]) -> Option<Self> {
        let mut levels = BTreeMap::new();
        for table in tables.iter().filter(|t| t.level > 0) {
            let (bytes, oldest) = levels.entry(table.level).or_insert((0u64, table.id));
            *bytes = bytes.saturating_add(table.size_bytes);
            *oldest = (*oldest).min(table.id);
        }
        let (level, (_, id)) = levels
            .into_iter()
            .find(|(level, (bytes, _))| *bytes > level_budget(*level))?;
        Some(Self::select(tables, level + 1, |t| {
            t.level == level && t.id == id
        }))
    }
}

fn level_zero_count(tables: &[Arc<Sstable>]) -> usize {
    tables.iter().filter(|table| table.level == 0).count()
}

fn relieve_level_zero_pressure(
    state: &RwLock<State>,
    directory: &Path,
    compaction: &Mutex<()>,
    high_watermark: usize,
) -> io::Result<()> {
    let count = level_zero_count(&state.read().unwrap_or_else(|p| p.into_inner()).tables.files);
    if count < high_watermark {
        return Ok(());
    }
    // A writer only waits behind a merge when Level 0 has accumulated debt.
    let _compaction = compaction.lock().unwrap_or_else(|p| p.into_inner());
    let plan = CompactionPlan::level_zero(
        &state.read().unwrap_or_else(|p| p.into_inner()).tables,
        high_watermark,
    );
    if let Some(plan) = plan {
        execute_background_merge(state, directory, plan)?;
    }
    Ok(())
}

fn compact_background(
    state: &RwLock<State>,
    directory: &Path,
    options: StoreOptions,
    compaction: &Mutex<()>,
    after_flush: bool,
) -> io::Result<bool> {
    let _compaction = compaction.lock().unwrap_or_else(|p| p.into_inner());
    let flush_plan = {
        let current = state.read().unwrap_or_else(|p| p.into_inner());
        CompactionPlan::level_zero(&current.tables, options.compact_after_tables)
    };
    let merged_l0 = flush_plan.is_some();
    if let Some(plan) = flush_plan {
        execute_background_merge(state, directory, plan)?;
        if !after_flush {
            return Ok(true);
        }
    }
    // An explicit flush gives one L0 merge and one promotion a turn.
    // The compactor otherwise selects one job at a time from the latest manifest.
    let promotion = {
        let current = state.read().unwrap_or_else(|p| p.into_inner());
        CompactionPlan::promotion(&current.tables.files)
    };
    if let Some(plan) = promotion {
        execute_background_merge(state, directory, plan)?;
        return Ok(true);
    }
    Ok(merged_l0)
}

fn execute_background_merge(
    state: &RwLock<State>,
    directory: &Path,
    plan: CompactionPlan,
) -> io::Result<()> {
    let started = Instant::now();
    let outputs = merge_tables(
        directory,
        &plan.inputs,
        plan.output_level,
        &plan.retained,
        &plan.split_before,
        || {
            // A flush can reserve an L0 ID while this merge runs. Both paths
            // allocate under the same state lock, which is released before I/O.
            state
                .write()
                .unwrap_or_else(|p| p.into_inner())
                .allocate_table_id()
        },
    )?;
    {
        let mut current = state.write().unwrap_or_else(|p| p.into_inner());
        publish_compaction(&mut current, directory, &plan.inputs, outputs, started)?;
    }
    retire_compaction_inputs(directory, &plan.inputs);
    Ok(())
}

fn read_manifest(directory: &Path) -> io::Result<(Vec<Sstable>, u64)> {
    let path = directory.join("MANIFEST");
    if fs::metadata(&path)?.len() > MAX_MANIFEST_BYTES {
        return Err(invalid(
            "SSTable manifest exceeds the configured size limit",
        ));
    }
    let bytes = fs::read(path)?;
    if bytes.len() < 28 || &bytes[0..8] != MANIFEST_MAGIC {
        return Err(invalid("invalid SSTable manifest"));
    }
    let checksum_offset = bytes.len() - 4;
    let stored_checksum = u32::from_be_bytes(bytes[checksum_offset..].try_into().unwrap());
    if crc32(&bytes[..checksum_offset]) != stored_checksum {
        return Err(invalid("SSTable manifest checksum mismatch"));
    }
    let mut cursor = 8usize;
    let count = take_u64(&bytes, &mut cursor, checksum_offset)?;
    let persisted_sequence = take_u64(&bytes, &mut cursor, checksum_offset)?;
    if count > MAX_MANIFEST_TABLES as u64 || count > checksum_offset as u64 / 4 {
        return Err(invalid("SSTable manifest count is out of range"));
    }
    let mut tables = Vec::with_capacity(count as usize);
    let mut seen = std::collections::BTreeSet::new();
    for _ in 0..count {
        let name = take_bytes(&bytes, &mut cursor, checksum_offset)?;
        let name = std::str::from_utf8(&name).map_err(|_| invalid("manifest path is not UTF-8"))?;
        let path = Path::new(name);
        if path.components().count() != 1
            || path.file_name().and_then(|file| file.to_str()) != Some(name)
            || !name.starts_with("table-")
            || !name.ends_with(".sst")
            || !seen.insert(name.to_owned())
        {
            return Err(invalid(
                "manifest contains an invalid or duplicate table path",
            ));
        }
        let table = Sstable::open(&directory.join(name))?;
        let canonical_name = Sstable::path(directory, table.id, table.level);
        if canonical_name.file_name().and_then(|file| file.to_str()) != Some(name) {
            return Err(invalid("manifest SSTable name is not canonical"));
        }
        tables.push(table);
    }
    if cursor != checksum_offset {
        return Err(invalid("manifest has trailing bytes"));
    }
    if tables
        .iter()
        .any(|table| table.max_sequence > persisted_sequence)
    {
        return Err(invalid(
            "manifest checkpoint is older than one of its SSTables",
        ));
    }
    Ok((tables, persisted_sequence))
}

struct PublishedManifest {
    durable: io::Result<()>,
}

// An outer error means the manifest was never renamed. After rename callers
// must preserve both generations until the directory entry is durable.
fn write_manifest(
    directory: &Path,
    tables: &[Arc<Sstable>],
    persisted_sequence: u64,
) -> io::Result<PublishedManifest> {
    if tables.len() > MAX_MANIFEST_TABLES {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "SSTable count exceeds the manifest limit",
        ));
    }
    if tables
        .iter()
        .any(|table| table.max_sequence > persisted_sequence)
    {
        return Err(invalid(
            "manifest checkpoint is older than one of its SSTables",
        ));
    }
    let mut bytes = Vec::new();
    bytes.extend_from_slice(MANIFEST_MAGIC);
    bytes.extend_from_slice(&(tables.len() as u64).to_be_bytes());
    bytes.extend_from_slice(&persisted_sequence.to_be_bytes());
    for table in tables {
        let name = Sstable::path(directory, table.id, table.level);
        let name = name
            .file_name()
            .and_then(|file| file.to_str())
            .ok_or_else(|| invalid("table filename is not valid UTF-8"))?;
        let name = name.as_bytes();
        let length = u32::try_from(name.len()).map_err(|_| {
            io::Error::new(io::ErrorKind::InvalidInput, "table filename is too long")
        })?;
        bytes.extend_from_slice(&length.to_be_bytes());
        bytes.extend_from_slice(name);
    }
    bytes.extend_from_slice(&crc32(&bytes).to_be_bytes());
    let temporary = directory.join("MANIFEST.tmp");
    let final_path = directory.join("MANIFEST");
    let mut file = OpenOptions::new()
        .create(true)
        .truncate(true)
        .write(true)
        .open(&temporary)?;
    use std::io::Write;
    file.write_all(&bytes)?;
    file.sync_all()?;
    drop(file);
    #[cfg(test)]
    {
        manifest_fault::crash_at("before-rename");
        if manifest_fault::at("rename-error") {
            return Err(io::Error::other("injected manifest rename failure"));
        }
    }
    fs::rename(&temporary, &final_path)?;
    #[cfg(test)]
    {
        manifest_fault::crash_at("after-rename");
        if manifest_fault::at("sync-error") {
            return Ok(PublishedManifest {
                durable: Err(io::Error::other("injected manifest directory sync failure")),
            });
        }
    }
    let durable = sync_directory(directory);
    #[cfg(test)]
    if durable.is_ok() {
        manifest_fault::crash_at("after-sync");
    }
    Ok(PublishedManifest { durable })
}

fn cleanup_orphan_tables(directory: &Path, active: &[Arc<Sstable>]) -> io::Result<()> {
    let active_paths: std::collections::BTreeSet<PathBuf> = active
        .iter()
        .map(|table| Sstable::path(directory, table.id, table.level))
        .collect();
    for entry in fs::read_dir(directory)? {
        let path = entry?.path();
        if path.extension().is_some_and(|extension| extension == "sst")
            && !active_paths.contains(&path)
        {
            fs::remove_file(path)?;
        }
    }
    sync_directory(directory)
}

fn cleanup_table_temps(directory: &Path) -> io::Result<()> {
    for entry in fs::read_dir(directory)? {
        let path = entry?.path();
        if path.extension().is_some_and(|extension| extension == "tmp")
            && path
                .file_name()
                .is_some_and(|name| name.to_string_lossy().starts_with("table-"))
        {
            fs::remove_file(path)?;
        }
    }
    Ok(())
}

fn take_u64(bytes: &[u8], cursor: &mut usize, end: usize) -> io::Result<u64> {
    let value = take_slice(bytes, cursor, end, 8)?;
    Ok(u64::from_be_bytes(value.try_into().unwrap()))
}

fn take_bytes(bytes: &[u8], cursor: &mut usize, end: usize) -> io::Result<Vec<u8>> {
    let length = take_slice(bytes, cursor, end, 4)?;
    let length = u32::from_be_bytes(length.try_into().unwrap()) as usize;
    Ok(take_slice(bytes, cursor, end, length)?.to_vec())
}

fn take_slice<'a>(
    bytes: &'a [u8],
    cursor: &mut usize,
    end: usize,
    length: usize,
) -> io::Result<&'a [u8]> {
    let next = cursor
        .checked_add(length)
        .ok_or_else(|| invalid("manifest offset overflow"))?;
    if next > end {
        return Err(invalid("manifest is truncated"));
    }
    let result = &bytes[*cursor..next];
    *cursor = next;
    Ok(result)
}

fn wal_path(directory: &Path, id: u64) -> PathBuf {
    directory.join(format!("wal-{id:020}.log"))
}

fn record_size(key: &[u8], value: Option<&[u8]>) -> usize {
    key.len()
        .saturating_add(value.map_or(0, <[u8]>::len))
        .saturating_add(32)
}

fn rollback_wal_write(file: &mut File, original_length: u64) -> io::Result<()> {
    file.set_len(original_length)?;
    file.seek(SeekFrom::End(0))?;
    file.sync_data()
}

fn discover_wal_segments(directory: &Path) -> io::Result<Vec<(u64, PathBuf)>> {
    let mut segments = Vec::new();
    for entry in fs::read_dir(directory)? {
        let path = entry?.path();
        let Some(name) = path.file_name().and_then(|name| name.to_str()) else {
            continue;
        };
        let Some(id) = name
            .strip_prefix("wal-")
            .and_then(|tail| tail.strip_suffix(".log"))
        else {
            continue;
        };
        let id = id
            .parse::<u64>()
            .map_err(|_| invalid("WAL segment filename has an invalid ID"))?;
        segments.push((id, path));
    }
    segments.sort_by_key(|(id, _)| *id);
    if segments.windows(2).any(|window| window[0].0 == window[1].0) {
        return Err(invalid("duplicate WAL segment IDs"));
    }

    let legacy_path = directory.join("wal.log");
    if legacy_path.exists() {
        let id = segments.last().map_or(1, |(id, _)| id.saturating_add(1));
        let migrated_path = wal_path(directory, id);
        fs::rename(legacy_path, &migrated_path)?;
        sync_directory(directory)?;
        segments.push((id, migrated_path));
    }
    Ok(segments)
}

fn recover_wal(
    wal: &mut File,
    sequence: &mut u64,
    memtable: &mut BTreeMap<Vec<u8>, Record>,
    persisted_sequence: u64,
) -> io::Result<u64> {
    let end = wal.metadata()?.len();
    let mut position = 0;
    while position < end {
        let remaining = end - position;
        if remaining < 4 {
            break;
        }
        wal.seek(SeekFrom::Start(position))?;
        let mut len_bytes = [0u8; 4];
        use std::io::Read;
        wal.read_exact(&mut len_bytes)?;
        let body_len = u32::from_be_bytes(len_bytes) as usize;
        if !(17..=super::codec::MAX_RECORD_BYTES).contains(&body_len) {
            return Err(invalid("WAL contains an invalid record length"));
        }
        let frame_len = 4 + body_len as u64 + 4;
        if frame_len > remaining {
            break;
        }
        let mut frame_position = position;
        let record = read_record(wal, &mut frame_position, end)?
            .ok_or_else(|| invalid("WAL record disappeared during recovery"))?;
        if record.key.is_empty() {
            return Err(invalid("WAL contains an empty key"));
        }
        *sequence = (*sequence).max(record.sequence);
        if record.sequence <= persisted_sequence {
            position = frame_position;
            continue;
        }
        let replace = memtable
            .get(&record.key)
            .is_none_or(|current| record.sequence > current.sequence);
        if replace {
            memtable.insert(record.key.clone(), record);
        }
        position = frame_position;
    }
    Ok(position)
}

#[cfg(test)]
mod manifest_fault {
    use std::sync::OnceLock;

    pub(super) static POINT: OnceLock<String> = OnceLock::new();
    pub(super) const EXIT_CODE: i32 = 86;

    pub(super) fn at(point: &str) -> bool {
        POINT.get().is_some_and(|configured| configured == point)
    }

    pub(super) fn crash_at(point: &str) {
        if at(point) {
            std::process::exit(EXIT_CODE);
        }
    }
}

#[cfg(test)]
mod manifest_recovery_tests {
    use super::*;
    use std::process::Command;

    const CHILD_CASE: &str = "KVRAFT_TEST_MANIFEST_CASE";
    const CHILD_DIR: &str = "KVRAFT_TEST_MANIFEST_DIR";
    const CHILD_POINT: &str = "KVRAFT_TEST_MANIFEST_POINT";

    #[test]
    fn scan_budget_counts_the_two_length_prefixes() -> io::Result<()> {
        let path = std::env::temp_dir().join(format!("kvraft-scan-budget-{}", std::process::id()));
        let store = Store::open(&path, StoreOptions::default())?;
        store.put(b"a", b"b")?;
        let complete = store.scan_with_budget(b"", None, 1, 10)?;
        let overflow = store.scan_with_budget(b"", None, 1, 9).unwrap_err();
        drop(store);
        fs::remove_dir_all(path)?;
        assert_eq!(complete, vec![(b"a".to_vec(), b"b".to_vec())]);
        assert_eq!(overflow.kind(), io::ErrorKind::InvalidInput);
        Ok(())
    }

    #[test]
    fn reopened_store_drains_compaction_debt_without_another_flush() -> io::Result<()> {
        let path =
            std::env::temp_dir().join(format!("kvraft-idle-compaction-{}", std::process::id()));
        fs::create_dir(&path)?;
        let value = vec![17; 16 * 1024 * 1024];
        for id in 1..=4u64 {
            let key = id.to_be_bytes().to_vec();
            let record = Record {
                sequence: id,
                key: key.clone(),
                value: Some(value.clone()),
            };
            Sstable::create(&path, id, 1, &[(key, record)])?;
        }

        let store = Store::open(&path, StoreOptions::default())?;
        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let stats = store.stats()?;
            assert!(!stats.compaction_failed);
            assert_eq!(stats.maintenance.flush_count, 0);
            if stats.maintenance.compaction_count == 2 {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "idle compaction did not drain the backlog"
            );
            thread::sleep(Duration::from_millis(10));
        }
        drop(store);

        let (tables, _) = read_manifest(&path)?;
        assert_eq!(tables.iter().filter(|table| table.level == 2).count(), 2);
        assert!(
            tables
                .iter()
                .filter(|table| table.level == 1)
                .map(|table| table.size_bytes)
                .sum::<u64>()
                <= level_budget(1)
        );
        drop(tables);
        let reopened = Store::open(&path, StoreOptions::default())?;
        for id in 1..=4u64 {
            assert_eq!(
                reopened.get(&id.to_be_bytes())?.as_deref(),
                Some(value.as_slice())
            );
        }
        drop(reopened);
        fs::remove_dir_all(path)?;
        Ok(())
    }

    #[test]
    fn flushing_during_a_compaction_keeps_the_newer_table() -> io::Result<()> {
        let path = std::env::temp_dir().join(format!(
            "kvraft-flush-during-compaction-{}",
            std::process::id()
        ));
        let options = StoreOptions {
            memtable_bytes: 1,
            compact_after_tables: 2,
        };
        let store = Store::open(&path, options)?;
        let exclusive = store.compaction.exclusive.lock().unwrap();
        let wait_for_flush_count = |count| -> io::Result<()> {
            let deadline = Instant::now() + Duration::from_secs(5);
            loop {
                let stats = store.stats()?;
                assert!(!stats.flush_failed);
                if !stats.flush_pending && stats.maintenance.flush_count == count {
                    return Ok(());
                }
                assert!(Instant::now() < deadline, "flush waited behind compaction");
                thread::sleep(Duration::from_millis(5));
            }
        };

        store.put(b"key", b"old")?;
        wait_for_flush_count(1)?;
        store.delete(b"key")?;
        wait_for_flush_count(2)?;
        let plan = CompactionPlan::level_zero(&store.state.read().unwrap().tables, 2)
            .expect("two flushed Level 0 inputs");
        assert!(plan.retained.is_empty());

        store.put(b"key", b"new")?;
        wait_for_flush_count(3)?;
        execute_background_merge(&store.state, &path, plan)?;
        assert_eq!(store.stats()?.sstable_count, 1);
        assert_eq!(store.get(b"key")?.as_deref(), Some(b"new".as_slice()));
        drop(exclusive);
        drop(store);

        let store = Store::open(&path, options)?;
        assert_eq!(store.get(b"key")?.as_deref(), Some(b"new".as_slice()));
        assert_eq!(store.stats()?.sequence, 3);
        drop(store);
        fs::remove_dir_all(path)?;
        Ok(())
    }

    #[test]
    fn compaction_reclaims_deletes_outside_retained_ranges() -> io::Result<()> {
        let path = std::env::temp_dir().join(format!(
            "kvraft-compaction-tombstones-{}",
            std::process::id()
        ));
        fs::create_dir(&path)?;
        // Two ranges meet at n across different levels. The range starting
        // at r is separate, leaving q in a gap within the overall span.
        for (id, level, keys) in [
            (1, 2, [b"m", b"n"]),
            (2, 3, [b"n", b"p"]),
            (3, 2, [b"r", b"s"]),
        ] {
            let entries = keys.map(|key| {
                (
                    key.to_vec(),
                    Record {
                        key: key.to_vec(),
                        sequence: id,
                        value: Some(b"older".to_vec()),
                    },
                )
            });
            Sstable::create(&path, id, level, &entries)?;
        }
        let options = StoreOptions {
            compact_after_tables: 2,
            ..StoreOptions::default()
        };
        let store = Store::open(&path, options)?;
        for keys in [[b"a", b"m", b"n", b"p"], [b"q", b"r", b"s", b"z"]] {
            for key in keys {
                store.delete(key)?;
            }
            store.flush()?;
        }
        let sequence = store.stats()?.sequence;
        drop(store);

        let (tables, _) = read_manifest(&path)?;
        let mut output = tables.iter().filter(|table| table.level == 1);
        let merged = output
            .next()
            .expect("the merge retained necessary tombstones");
        assert!(output.next().is_none());
        for key in [b"m", b"n", b"p", b"r", b"s"] {
            let record = merged.lookup(key)?.expect("older value needs a tombstone");
            assert!(record.value.is_none());
        }
        for key in [b"a", b"q", b"z"] {
            assert!(
                merged.lookup(key)?.is_none(),
                "unneeded tombstone for {key:?}"
            );
        }
        drop(tables);

        let reopened = Store::open(&path, options)?;
        for key in [b"a", b"m", b"n", b"p", b"q", b"r", b"s", b"z"] {
            assert_eq!(reopened.get(key)?, None);
        }
        assert!(reopened.scan(b"", None, 16)?.is_empty());
        assert_eq!(reopened.put(b"later", b"value")?, sequence + 1);
        drop(reopened);
        fs::remove_dir_all(path)?;
        Ok(())
    }

    #[test]
    fn replacing_with_an_oversized_snapshot_wakes_the_idle_compactor() -> io::Result<()> {
        let path =
            std::env::temp_dir().join(format!("kvraft-snapshot-compaction-{}", std::process::id()));
        let store = Store::open(&path, StoreOptions::default())?;
        store.replace_with_snapshot(&[(b"large".to_vec(), vec![23; 41 * 1024 * 1024])])?;

        let deadline = Instant::now() + Duration::from_secs(10);
        loop {
            let stats = store.stats()?;
            assert!(!stats.compaction_failed);
            assert_eq!(stats.maintenance.flush_count, 0);
            if stats.maintenance.compaction_count == 1 {
                break;
            }
            assert!(
                Instant::now() < deadline,
                "snapshot installation did not wake compaction"
            );
            thread::sleep(Duration::from_millis(10));
        }
        drop(store);

        let (tables, _) = read_manifest(&path)?;
        assert_eq!(tables.len(), 1);
        assert_eq!(tables[0].level, 2);
        drop(tables);
        fs::remove_dir_all(path)?;
        Ok(())
    }

    #[test]
    fn failed_snapshot_stream_keeps_the_published_store() -> io::Result<()> {
        let path =
            std::env::temp_dir().join(format!("kvraft-snapshot-stream-{}", std::process::id()));
        let store = Store::open(&path, StoreOptions::default())?;
        store.put(b"original", b"committed")?;
        store.flush()?;
        let manifest = fs::read(path.join("MANIFEST"))?;
        let rows = [
            Ok((b"replacement".to_vec(), b"unpublished".to_vec())),
            Err(io::Error::new(
                io::ErrorKind::UnexpectedEof,
                "missing snapshot row",
            )),
        ];
        let error = store
            .replace_with_snapshot_rows(rows.into_iter())
            .unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::UnexpectedEof);
        assert_eq!(fs::read(path.join("MANIFEST"))?, manifest);
        assert_eq!(store.get(b"replacement")?, None);
        drop(store);

        let store = Store::open(&path, StoreOptions::default())?;
        assert_eq!(
            store.get(b"original")?.as_deref(),
            Some(b"committed".as_slice())
        );
        assert_eq!(store.get(b"replacement")?, None);
        drop(store);
        fs::remove_dir_all(path)?;
        Ok(())
    }

    #[test]
    fn indexed_reads_keep_overlapping_versions_and_scan_boundaries() -> io::Result<()> {
        let path = std::env::temp_dir().join(format!("kvraft-table-index-{}", std::process::id()));
        fs::create_dir(&path)?;
        let result = (|| {
            type Entry = (&'static [u8], u64, Option<&'static [u8]>);
            let layouts: &[(u32, &[Entry])] = &[
                (1, &[(b"m", 4, Some(b"keep")), (b"z", 2, Some(b"last"))]),
                (2, &[(b"b", 2, Some(b"old")), (b"d", 2, Some(b"middle"))]),
                (1, &[(b"a", 1, Some(b"first")), (b"b", 1, Some(b"older"))]),
                (2, &[(b"b", 6, None), (b"m", 4, Some(b"tie"))]),
                (0, &[(b"c", 7, Some(b"new")), (b"n", 3, Some(b"live"))]),
                (2, &[]),
            ];
            for (id, (level, entries)) in layouts.iter().enumerate() {
                let records: Vec<_> = entries
                    .iter()
                    .map(|&(key, sequence, value)| {
                        (
                            key.to_vec(),
                            Record {
                                key: key.to_vec(),
                                sequence,
                                value: value.map(<[u8]>::to_vec),
                            },
                        )
                    })
                    .collect();
                Sstable::create(&path, id as u64 + 1, *level, &records)?;
            }
            for _ in 0..2 {
                let store = Store::open(&path, StoreOptions::default())?;
                let tables = Arc::clone(&store.state.read().unwrap().tables);
                assert_eq!(tables.range_candidates(b"b", Some(b"m")), vec![1, 2, 3, 4]);
                assert_eq!(tables.point_candidates(b"b").count(), 3);
                assert_eq!(store.get(b"b")?, None);
                assert_eq!(store.get(b"m")?, Some(b"keep".to_vec()));
                assert_eq!(store.get(b"y")?, None);
                assert_eq!(
                    store.scan(b"b", Some(b"m"), 10)?,
                    vec![
                        (b"c".to_vec(), b"new".to_vec()),
                        (b"d".to_vec(), b"middle".to_vec())
                    ]
                );
                assert_eq!(
                    store.scan(b"m", Some(b"n"), 10)?,
                    vec![(b"m".to_vec(), b"keep".to_vec())]
                );
                assert_eq!(
                    store.scan(b"z", None, 10)?,
                    vec![(b"z".to_vec(), b"last".to_vec())]
                );
            }
            Ok(())
        })();
        fs::remove_dir_all(path)?;
        result
    }

    #[test]
    fn crash_child() -> io::Result<()> {
        let Some(case) = std::env::var_os(CHILD_CASE) else {
            return Ok(());
        };
        let directory = PathBuf::from(std::env::var_os(CHILD_DIR).unwrap());
        let point = std::env::var(CHILD_POINT).unwrap();
        if case == "promote" {
            // A level-2 deletion masks the older value in a level-3 table.
            // Seed real SSTables so recovery checks both sides of publication.
            for (id, level, first_sequence, deleted, live, wide_key) in [
                (1, 3, 1, Some(b"obsolete".as_slice()), b"old", b"wide-a"),
                (2, 2, 4, None, b"new", b"wide-b"),
            ] {
                let mut entries: Vec<_> = [
                    (b"deleted".as_slice(), deleted),
                    (b"live", Some(live.as_slice())),
                ]
                .into_iter()
                .enumerate()
                .map(|(offset, (key, value))| {
                    (
                        key.to_vec(),
                        Record {
                            sequence: first_sequence + offset as u64,
                            key: key.to_vec(),
                            value: value.map(<[u8]>::to_vec),
                        },
                    )
                })
                .collect();
                // The two wide rows force publication of more than one output.
                entries.push((
                    wide_key.to_vec(),
                    Record {
                        sequence: first_sequence + 2,
                        key: wide_key.to_vec(),
                        value: Some(vec![wide_key[5]; COMPACTION_TARGET_BYTES / 2]),
                    },
                ));
                Sstable::create(&directory, id, level, &entries)?;
            }
            let store = Store::open(&directory, StoreOptions::default())?;
            let _compaction = store.compaction.exclusive.lock().unwrap();
            let plan = {
                let mut state = store.state.write().unwrap();
                // Exercise normal byte-based selection without writing 400 MiB.
                let tables = &mut Arc::get_mut(&mut state.tables).unwrap().files;
                let source = tables.iter_mut().find(|t| t.level == 2).unwrap();
                Arc::get_mut(source).unwrap().size_bytes = level_budget(2) + 1;
                CompactionPlan::promotion(tables).unwrap()
            };
            assert_eq!(plan.output_level, 3);
            assert_eq!(plan.inputs.len(), 2);
            assert!(plan.retained.is_empty());
            manifest_fault::POINT.set(point.clone()).unwrap();
            let result = execute_background_merge(&store.state, &directory, plan);
            let failure = match point.as_str() {
                "rename-error" => "injected manifest rename failure",
                "sync-error" => "injected manifest directory sync failure",
                _ => panic!("promotion missed its crash point"),
            };
            assert!(result.unwrap_err().to_string().contains(failure));
            assert_eq!(store.get(b"live")?, Some(b"new".to_vec()));
            assert_eq!(store.get(b"deleted")?, None);
            return Ok(());
        }
        let store = Store::open(directory, StoreOptions::default())?;
        store.put(b"live", b"old")?;
        store.put(b"deleted", b"obsolete")?;
        store.flush()?;
        store.put(b"live", b"new")?;
        store.delete(b"deleted")?;
        if case != "flush" {
            store.flush()?;
        }
        manifest_fault::POINT.set(point.clone()).unwrap();
        let result = match case.to_str().unwrap() {
            "flush" => store.flush(),
            "compact" => store.compact(),
            "snapshot" => store.replace_with_snapshot(&[(b"snapshot".to_vec(), b"value".to_vec())]),
            _ => unreachable!(),
        };
        assert_eq!(point, "sync-error", "child missed its crash point");
        assert!(
            result
                .unwrap_err()
                .to_string()
                .contains("injected manifest directory sync failure")
        );
        assert_eq!(store.get(b"snapshot")?, Some(b"value".to_vec()));
        drop(store);
        Ok(())
    }

    #[test]
    fn process_exit_during_manifest_publication_recovers_complete_generations() -> io::Result<()> {
        for case in ["flush", "compact", "promote", "snapshot"] {
            for point in ["before-rename", "after-rename", "after-sync"] {
                verify_recovery(case, point)?;
            }
        }
        Ok(())
    }

    #[test]
    fn promotion_rename_error_removes_unpublished_outputs() -> io::Result<()> {
        verify_recovery("promote", "rename-error")
    }

    #[test]
    fn directory_sync_error_preserves_both_generations() -> io::Result<()> {
        for case in ["promote", "snapshot"] {
            verify_recovery(case, "sync-error")?;
        }
        Ok(())
    }

    fn verify_recovery(case: &str, point: &str) -> io::Result<()> {
        let path = std::env::temp_dir().join(format!(
            "kvraft-manifest-{}-{case}-{point}",
            std::process::id()
        ));
        fs::create_dir(&path)?;
        // Clean up even when an assertion fails.
        struct Cleanup(PathBuf);
        impl Drop for Cleanup {
            fn drop(&mut self) {
                let _ = fs::remove_dir_all(&self.0);
            }
        }
        let _cleanup = Cleanup(path.clone());
        let child = Command::new(std::env::current_exe()?)
            .args([
                "--exact",
                "storage::store::manifest_recovery_tests::crash_child",
            ])
            .env(CHILD_CASE, case)
            .env(CHILD_DIR, &path)
            .env(CHILD_POINT, point)
            .output()?;
        let expected_exit = if matches!(point, "sync-error" | "rename-error") {
            0
        } else {
            manifest_fault::EXIT_CODE
        };
        assert_eq!(
            child.status.code(),
            Some(expected_exit),
            "{case}/{point}: {:?}\n{:?}",
            String::from_utf8_lossy(&child.stdout),
            String::from_utf8_lossy(&child.stderr)
        );
        assert_eq!(
            path.join("MANIFEST.tmp").exists(),
            matches!(point, "before-rename" | "rename-error")
        );
        let count_tables = || -> io::Result<usize> {
            Ok(fs::read_dir(&path)?
                .collect::<io::Result<Vec<_>>>()?
                .iter()
                .filter(|entry| entry.path().extension().is_some_and(|ext| ext == "sst"))
                .count())
        };
        assert_eq!(
            count_tables()?,
            if case == "flush" || point == "rename-error" {
                2
            } else if case == "promote" {
                4
            } else {
                3
            }
        );
        let reopened = Store::open(&path, StoreOptions::default())?;
        let snapshot = case == "snapshot" && point != "before-rename";
        assert_eq!(reopened.get(b"live")?, (!snapshot).then(|| b"new".to_vec()));
        assert_eq!(reopened.get(b"deleted")?, None);
        assert_eq!(
            reopened.get(b"snapshot")?,
            snapshot.then(|| b"value".to_vec())
        );
        assert_eq!(count_tables()?, reopened.stats()?.sstable_count);
        assert!(!path.join("MANIFEST.tmp").exists());
        if case == "promote" {
            for key in [b"wide-a", b"wide-b"] {
                let value = reopened.get(key)?.expect("promoted row is missing");
                assert_eq!(value.len(), COMPACTION_TARGET_BYTES / 2);
                assert!(value.iter().all(|&byte| byte == key[5]));
            }
        }
        assert_eq!(
            reopened.put(b"later", b"write")?,
            if case == "promote" { 7 } else { 5 }
        );
        Ok(())
    }
}
