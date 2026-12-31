use super::codec::{
    Record, encode_record_into, invalid, read_block_record, read_record_ref, read_record_sequential,
};
use std::borrow::Borrow;
use std::fs::{self, File, OpenOptions};
use std::io::{self, BufReader, BufWriter, Read, Seek, SeekFrom, Write};
#[cfg(unix)]
use std::os::unix::fs::FileExt;
use std::path::{Path, PathBuf};
#[cfg(not(unix))]
use std::sync::Mutex;

const LEGACY_MAGIC: &[u8; 8] = b"P3SST001";
const HEADER_MAGIC: &[u8; 8] = b"P3SST002";
const BLOCK_BYTES: u64 = 16 * 1024;
const RANGE_BUFFER_BUDGET: usize = 2 * 1024 * 1024;
const SEQUENTIAL_BUFFER_BYTES: usize = 64 * 1024;
// Buffer several large records before each table write.
const TABLE_WRITE_BUFFER_BYTES: usize = 256 * 1024;

pub(super) fn range_buffer_bytes(table_count: usize) -> usize {
    (RANGE_BUFFER_BUDGET / table_count.max(1)).min(BLOCK_BYTES as usize)
}

#[derive(Default)]
struct BlockLayout {
    rows: usize,
    bytes: u64,
}

impl BlockLayout {
    // The byte limit applies to whole encoded frames. A larger record
    // starts its own block and the following frame starts a new one.
    fn push(&mut self, size: u64, stride: usize, legacy: bool) -> bool {
        let begins =
            self.rows == 0 || self.rows == stride || (!legacy && self.bytes + size > BLOCK_BYTES);
        if begins {
            *self = Self::default();
        }
        self.rows += 1;
        self.bytes += size;
        begins
    }
}
const FOOTER_MAGIC: &[u8; 8] = b"P3END001";
const HEADER_LEN: u64 = 25;
const FOOTER_LEN: u64 = 24;
const INDEX_STRIDE: usize = 32;
const BLOOM_HASHES: u8 = 7;

struct TableFile {
    file: File,
    #[cfg(not(unix))]
    cursor: Mutex<()>,
}

impl TableFile {
    fn reader(&self, position: u64) -> TableReader<'_> {
        TableReader {
            table: self,
            position,
        }
    }

    #[cfg(unix)]
    fn read_at(&self, bytes: &mut [u8], position: u64) -> io::Result<usize> {
        self.file.read_at(bytes, position)
    }

    #[cfg(not(unix))]
    fn read_at(&self, bytes: &mut [u8], position: u64) -> io::Result<usize> {
        let _cursor = self.cursor.lock().unwrap_or_else(|p| p.into_inner());
        let mut file = &self.file;
        file.seek(SeekFrom::Start(position))?;
        file.read(bytes)
    }
}

struct TableReader<'a> {
    table: &'a TableFile,
    position: u64,
}

impl Read for TableReader<'_> {
    fn read(&mut self, bytes: &mut [u8]) -> io::Result<usize> {
        let count = self.table.read_at(bytes, self.position)?;
        self.position += count as u64;
        Ok(count)
    }
}

pub struct Sstable {
    pub id: u64,
    pub level: u32,
    pub max_sequence: u64,
    pub size_bytes: u64,
    entry_count: u64,
    last_key: Option<Vec<u8>>,
    index: Vec<(Vec<u8>, u64)>,
    bloom: Vec<u8>,
    bloom_hashes: u8,
    data_start: u64,
    index_offset: u64,
    file: TableFile,
}

pub struct SstableRangeIter<'a> {
    file: &'a TableFile,
    position: u64,
    index_offset: u64,
    next_blocks: &'a [(Vec<u8>, u64)],
    buffer: Vec<u8>,
    consumed: usize,
    buffer_limit: usize,
    start_inclusive: Vec<u8>,
    end_exclusive: Option<Vec<u8>>,
    finished: bool,
}

impl Iterator for SstableRangeIter<'_> {
    type Item = io::Result<Record>;

    fn next(&mut self) -> Option<Self::Item> {
        if self.finished {
            return None;
        }
        loop {
            match self.read_next() {
                Ok(Some(record)) if record.key.as_slice() < self.start_inclusive.as_slice() => {
                    continue;
                }
                Ok(Some(record))
                    if self
                        .end_exclusive
                        .as_ref()
                        .is_some_and(|end| record.key.as_slice() >= end.as_slice()) =>
                {
                    self.finished = true;
                    return None;
                }
                Ok(Some(record)) => return Some(Ok(record)),
                Ok(None) => {
                    self.finished = true;
                    return None;
                }
                Err(error) => {
                    self.finished = true;
                    return Some(Err(error));
                }
            }
        }
    }
}

impl SstableRangeIter<'_> {
    fn read_next(&mut self) -> io::Result<Option<Record>> {
        loop {
            let mut unread = &self.buffer[self.consumed..];
            if let Some(record) = read_block_record(&mut unread)? {
                self.consumed = self.buffer.len() - unread.len();
                return Ok(Some(record.into_owned()));
            }
            if self.position == self.index_offset {
                return Ok(None);
            }
            if let Some(((first_key, start), remaining)) = self.next_blocks.split_first()
                && self.position == *start
            {
                if self
                    .end_exclusive
                    .as_ref()
                    .is_some_and(|end| first_key >= end)
                {
                    return Ok(None);
                }
                self.next_blocks = remaining;
            }
            let block_end = self
                .next_blocks
                .first()
                .map_or(self.index_offset, |entry| entry.1);
            let bytes = block_end - self.position;
            if bytes > self.buffer_limit as u64 {
                // Large legacy blocks and oversize records keep the streaming path.
                let mut reader = self.file.reader(self.position);
                return read_record_sequential(&mut reader, &mut self.position, block_end);
            }
            if self.buffer.capacity() == 0 {
                self.buffer = Vec::with_capacity(self.buffer_limit);
            }
            self.buffer.resize(bytes as usize, 0);
            self.file
                .reader(self.position)
                .read_exact(&mut self.buffer)?;
            self.position = block_end;
            self.consumed = 0;
        }
    }
}

impl Sstable {
    pub fn create(
        directory: &Path,
        id: u64,
        level: u32,
        entries: &[(Vec<u8>, Record)],
    ) -> io::Result<Self> {
        Self::create_from_records(
            directory,
            id,
            level,
            entries.iter().map(|(_, record)| Ok(record)),
        )
    }

    pub(super) fn create_from_records(
        directory: &Path,
        id: u64,
        level: u32,
        entries: impl ExactSizeIterator<Item = io::Result<impl Borrow<Record>>>,
    ) -> io::Result<Self> {
        Self::write_table(directory, id, level, entries, true)
    }

    // The merge syncs the shared directory after preparing every output and
    // before publishing a manifest that references any of them.
    pub(super) fn create_compaction_output(
        directory: &Path,
        id: u64,
        level: u32,
        entries: &[(Vec<u8>, Record)],
    ) -> io::Result<Self> {
        Self::write_table(
            directory,
            id,
            level,
            entries.iter().map(|(_, record)| Ok(record)),
            false,
        )
    }

    fn write_table(
        directory: &Path,
        id: u64,
        level: u32,
        entries: impl ExactSizeIterator<Item = io::Result<impl Borrow<Record>>>,
        sync_rename: bool,
    ) -> io::Result<Self> {
        let final_path = table_path(directory, id, level);
        let temporary_path = directory.join(format!("table-{id:020}.tmp"));
        let entry_count = entries.len();
        let mut bloom = vec![0u8; bloom_size(entry_count)];
        let mut index = Vec::new();
        let mut layout = BlockLayout::default();

        let result = (|| {
            let file = OpenOptions::new()
                .read(true)
                .write(true)
                .create_new(true)
                .open(&temporary_path)?;
            let mut file = BufWriter::with_capacity(TABLE_WRITE_BUFFER_BYTES, file);
            file.write_all(HEADER_MAGIC)?;
            file.write_all(&(entry_count as u64).to_be_bytes())?;
            file.write_all(&(INDEX_STRIDE as u32).to_be_bytes())?;
            file.write_all(&(bloom.len() as u32).to_be_bytes())?;
            file.write_all(&[BLOOM_HASHES])?;

            let mut data_offset = HEADER_LEN;
            let mut last_key = Vec::new();
            let mut max_sequence = 0;
            let mut written = 0;
            let mut frame = Vec::new();
            for record in entries {
                let record = record?;
                let record = record.borrow();
                let key = &record.key;
                if last_key.as_slice() >= key.as_slice() {
                    return Err(invalid("SSTable keys must be nonempty and strictly sorted"));
                }
                if record.sequence == 0 {
                    return Err(invalid("record sequence number must be non-zero"));
                }
                frame.clear();
                encode_record_into(record, &mut frame)?;
                if layout.push(frame.len() as u64, INDEX_STRIDE, false) {
                    index.push((key.clone(), data_offset));
                }
                add_bloom(&mut bloom, BLOOM_HASHES, key);
                file.write_all(&frame)?;
                data_offset += frame.len() as u64;
                max_sequence = max_sequence.max(record.sequence);
                last_key.clear();
                last_key.extend_from_slice(key);
                written += 1;
            }
            if written != entry_count {
                return Err(invalid("SSTable entry count changed during creation"));
            }

            let index_offset = data_offset;
            let mut bloom_offset = index_offset + 8;
            file.write_all(&(index.len() as u64).to_be_bytes())?;
            for (key, offset) in &index {
                write_bytes(&mut file, key)?;
                file.write_all(&offset.to_be_bytes())?;
                bloom_offset += 12 + key.len() as u64;
            }
            file.write_all(&bloom)?;
            file.write_all(&index_offset.to_be_bytes())?;
            file.write_all(&bloom_offset.to_be_bytes())?;
            file.write_all(FOOTER_MAGIC)?;
            let file = file.into_inner().map_err(|error| error.into_error())?;
            file.sync_all()?;
            fs::rename(&temporary_path, &final_path)?;
            if sync_rename {
                sync_directory(directory)?;
            }
            // The writer already built and validated this index. Opening a
            // table from disk still checks all records against the metadata.
            Ok(Self {
                id,
                level,
                max_sequence,
                size_bytes: bloom_offset + bloom.len() as u64 + FOOTER_LEN,
                entry_count: entry_count as u64,
                last_key: (!last_key.is_empty()).then_some(last_key),
                index,
                bloom,
                bloom_hashes: BLOOM_HASHES,
                data_start: HEADER_LEN,
                index_offset,
                file: TableFile {
                    file,
                    #[cfg(not(unix))]
                    cursor: Mutex::new(()),
                },
            })
        })();

        if result.is_err() {
            let _ = fs::remove_file(&temporary_path);
        }
        result
    }

    pub fn open(path: &Path) -> io::Result<Self> {
        let file = OpenOptions::new().read(true).open(path)?;
        let length = file.metadata()?.len();
        if length < HEADER_LEN + FOOTER_LEN {
            return Err(invalid("SSTable is too short"));
        }
        let mut file = BufReader::with_capacity(SEQUENTIAL_BUFFER_BYTES, file);
        let mut header = [0u8; HEADER_LEN as usize];
        file.read_exact(&mut header)?;
        let legacy = &header[0..8] == LEGACY_MAGIC;
        if !legacy && &header[0..8] != HEADER_MAGIC {
            return Err(invalid("invalid SSTable header"));
        }
        let entry_count = u64::from_be_bytes(header[8..16].try_into().unwrap());
        let stride = u32::from_be_bytes(header[16..20].try_into().unwrap()) as usize;
        let bloom_len = u32::from_be_bytes(header[20..24].try_into().unwrap()) as usize;
        let bloom_hashes = header[24];
        if stride == 0 || bloom_len == 0 || bloom_hashes == 0 || bloom_hashes > 16 {
            return Err(invalid("invalid SSTable metadata"));
        }

        file.seek(SeekFrom::End(-(FOOTER_LEN as i64)))?;
        let mut footer = [0u8; FOOTER_LEN as usize];
        file.read_exact(&mut footer)?;
        if &footer[16..24] != FOOTER_MAGIC {
            return Err(invalid("invalid SSTable footer"));
        }
        let index_offset = u64::from_be_bytes(footer[0..8].try_into().unwrap());
        let bloom_offset = u64::from_be_bytes(footer[8..16].try_into().unwrap());
        let expected_end = bloom_offset
            .checked_add(bloom_len as u64)
            .and_then(|value| value.checked_add(FOOTER_LEN))
            .ok_or_else(|| invalid("SSTable offset overflow"))?;
        if index_offset < HEADER_LEN
            || bloom_offset < index_offset.saturating_add(8)
            || expected_end != length
            || entry_count > (index_offset - HEADER_LEN) / 26
        {
            return Err(invalid("SSTable offsets are outside the file"));
        }

        file.seek(SeekFrom::Start(index_offset))?;
        let mut count_bytes = [0u8; 8];
        file.read_exact(&mut count_bytes)?;
        let index_count = u64::from_be_bytes(count_bytes);
        let expected_index_count = if entry_count == 0 {
            0
        } else {
            (entry_count - 1) / stride as u64 + 1
        };
        if index_count < expected_index_count
            || index_count > entry_count
            || (legacy && index_count != expected_index_count)
            || index_count > bloom_offset.saturating_sub(index_offset + 8) / 12
        {
            return Err(invalid(
                "SSTable sparse index count does not match its records",
            ));
        }
        let mut index = Vec::with_capacity(index_count as usize);
        for _ in 0..index_count {
            let key = read_bytes(&mut file)?;
            let mut offset_bytes = [0u8; 8];
            file.read_exact(&mut offset_bytes)?;
            let offset = u64::from_be_bytes(offset_bytes);
            if offset < HEADER_LEN || offset >= index_offset {
                return Err(invalid("SSTable index offset is invalid"));
            }
            index.push((key, offset));
        }
        if file.stream_position()? != bloom_offset {
            return Err(invalid("SSTable index length does not match its footer"));
        }
        let mut bloom = vec![0u8; bloom_len];
        file.read_exact(&mut bloom)?;

        let mut scan = HEADER_LEN;
        file.seek(SeekFrom::Start(scan))?;
        let mut max_sequence = 0;
        let mut previous_key = Vec::new();
        let mut sparse_position = 0usize;
        let mut layout = BlockLayout::default();
        let mut body = Vec::new();
        for _ in 0..entry_count {
            let record_offset = scan;
            let record = read_record_ref(&mut file, &mut scan, index_offset, &mut body)?
                .ok_or_else(|| invalid("SSTable has fewer records than declared"))?;
            if record.key.is_empty() {
                return Err(invalid("SSTable contains an empty key"));
            }
            if previous_key.as_slice() >= record.key {
                return Err(invalid("SSTable records are not strictly key-sorted"));
            }
            if layout.push(scan - record_offset, stride, legacy) {
                if index.get(sparse_position).is_none_or(|(key, offset)| {
                    key.as_slice() != record.key || *offset != record_offset
                }) {
                    return Err(invalid("SSTable sparse index does not match its records"));
                }
                sparse_position += 1;
            }
            if !may_contain(&bloom, bloom_hashes, record.key) {
                return Err(invalid("SSTable Bloom filter has a false negative"));
            }
            previous_key.clear();
            previous_key.extend_from_slice(record.key);
            max_sequence = max_sequence.max(record.sequence);
        }
        if scan != index_offset || sparse_position != index.len() {
            return Err(invalid(
                "SSTable data length does not match its record count",
            ));
        }
        Ok(Self {
            id: parse_id(path)?,
            level: parse_level(path)?,
            max_sequence,
            size_bytes: length,
            entry_count,
            last_key: (!previous_key.is_empty()).then_some(previous_key),
            index,
            bloom,
            bloom_hashes,
            data_start: HEADER_LEN,
            index_offset,
            file: TableFile {
                file: file.into_inner(),
                #[cfg(not(unix))]
                cursor: Mutex::new(()),
            },
        })
    }

    pub fn bounds(&self) -> Option<(&[u8], &[u8])> {
        Some((&self.index.first()?.0, self.last_key.as_deref()?))
    }

    pub fn lookup(&self, key: &[u8]) -> io::Result<Option<Record>> {
        if self
            .bounds()
            .is_none_or(|(first, last)| key < first || key > last)
            || !may_contain(&self.bloom, self.bloom_hashes, key)
        {
            return Ok(None);
        }
        let block = self.block_at(key);
        let start = self.index[block].1;
        let end = self
            .index
            .get(block + 1)
            .map_or(self.index_offset, |entry| entry.1);
        let len = end - start;
        if len <= BLOCK_BYTES {
            let mut block = vec![0; len as usize];
            self.file.reader(start).read_exact(&mut block)?;
            let mut records = block.as_slice();
            while let Some(record) = read_block_record(&mut records)? {
                match record.key.cmp(key) {
                    std::cmp::Ordering::Less => {}
                    std::cmp::Ordering::Equal => return Ok(Some(record.into_owned())),
                    std::cmp::Ordering::Greater => return Ok(None),
                }
            }
            return Ok(None);
        }

        // Oversized records and legacy layouts can have a larger indexed span.
        let mut reader = self.file.reader(start);
        let mut position = start;
        while let Some(record) = read_record_sequential(&mut reader, &mut position, end)? {
            match record.key.as_slice().cmp(key) {
                std::cmp::Ordering::Less => {}
                std::cmp::Ordering::Equal => return Ok(Some(record)),
                std::cmp::Ordering::Greater => return Ok(None),
            }
        }
        Ok(None)
    }

    pub fn range_iter(
        &self,
        start_inclusive: &[u8],
        end_exclusive: Option<&[u8]>,
        buffer_limit: usize,
    ) -> SstableRangeIter<'_> {
        let finished =
            self.entry_count == 0 || end_exclusive.is_some_and(|end| end <= start_inclusive);
        let block = self.block_at(start_inclusive);
        SstableRangeIter {
            file: &self.file,
            position: self
                .index
                .get(block)
                .map_or(self.data_start, |entry| entry.1),
            index_offset: self.index_offset,
            next_blocks: &self.index[block.min(self.index.len())..],
            buffer: Vec::new(),
            consumed: 0,
            buffer_limit,
            start_inclusive: start_inclusive.to_vec(),
            end_exclusive: end_exclusive.map(<[u8]>::to_vec),
            finished,
        }
    }

    pub fn path(directory: &Path, id: u64, level: u32) -> PathBuf {
        table_path(directory, id, level)
    }

    fn block_at(&self, key: &[u8]) -> usize {
        self.index
            .partition_point(|(first, _)| first.as_slice() <= key)
            .saturating_sub(1)
    }
}

pub fn discover(directory: &Path) -> io::Result<Vec<Sstable>> {
    let mut paths = Vec::new();
    for entry in fs::read_dir(directory)? {
        let path = entry?.path();
        if path.extension().is_some_and(|extension| extension == "sst") {
            paths.push(path);
        } else if path.extension().is_some_and(|extension| extension == "tmp")
            && path
                .file_name()
                .is_some_and(|name| name.to_string_lossy().starts_with("table-"))
        {
            fs::remove_file(path)?;
        }
    }
    paths.sort();
    paths.iter().map(|path| Sstable::open(path)).collect()
}

pub fn table_path(directory: &Path, id: u64, level: u32) -> PathBuf {
    directory.join(format!("table-{id:020}-L{level}.sst"))
}

pub fn sync_directory(directory: &Path) -> io::Result<()> {
    File::open(directory)?.sync_all()
}

fn parse_id(path: &Path) -> io::Result<u64> {
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("");
    let id = name
        .strip_prefix("table-")
        .and_then(|tail| tail.split('-').next())
        .ok_or_else(|| invalid("invalid SSTable name"))?;
    id.parse().map_err(|_| invalid("invalid SSTable ID"))
}

fn parse_level(path: &Path) -> io::Result<u32> {
    let name = path
        .file_name()
        .and_then(|name| name.to_str())
        .unwrap_or("");
    let level = name
        .split("-L")
        .nth(1)
        .and_then(|tail| tail.strip_suffix(".sst"))
        .ok_or_else(|| invalid("invalid SSTable level"))?;
    level.parse().map_err(|_| invalid("invalid SSTable level"))
}

fn write_bytes(writer: &mut impl Write, bytes: &[u8]) -> io::Result<()> {
    let length = u32::try_from(bytes.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "key is too large"))?;
    writer.write_all(&length.to_be_bytes())?;
    writer.write_all(bytes)
}

fn read_bytes(reader: &mut impl Read) -> io::Result<Vec<u8>> {
    let mut length = [0u8; 4];
    reader.read_exact(&mut length)?;
    let length = u32::from_be_bytes(length) as usize;
    if length > super::codec::MAX_RECORD_BYTES {
        return Err(invalid("SSTable key is too large"));
    }
    let mut bytes = vec![0u8; length];
    reader.read_exact(&mut bytes)?;
    Ok(bytes)
}

fn bloom_size(keys: usize) -> usize {
    if keys == 0 {
        return 8;
    }
    (keys.saturating_mul(10).saturating_add(7) / 8).max(8)
}

fn hashes(key: &[u8]) -> (u64, u64) {
    let mut first = 0xcbf2_9ce4_8422_2325u64;
    for byte in key {
        first ^= u64::from(*byte);
        first = first.wrapping_mul(0x100_0000_01b3);
    }
    let mut second = first.rotate_left(23) ^ 0x9e37_79b9_7f4a_7c15;
    second = second.wrapping_mul(0xbf58_476d_1ce4_e5b9) | 1;
    (first, second)
}

fn add_bloom(bloom: &mut [u8], hashes_count: u8, key: &[u8]) {
    let bit_count = bloom.len() * 8;
    let (first, second) = hashes(key);
    for round in 0..hashes_count {
        let bit = first.wrapping_add(u64::from(round).wrapping_mul(second)) as usize % bit_count;
        bloom[bit / 8] |= 1 << (bit % 8);
    }
}

fn may_contain(bloom: &[u8], hashes_count: u8, key: &[u8]) -> bool {
    if bloom.is_empty() {
        return true;
    }
    let bit_count = bloom.len() * 8;
    let (first, second) = hashes(key);
    (0..hashes_count).all(|round| {
        let bit = first.wrapping_add(u64::from(round).wrapping_mul(second)) as usize % bit_count;
        bloom[bit / 8] & (1 << (bit % 8)) != 0
    })
}
