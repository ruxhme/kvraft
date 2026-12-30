use super::membership::MAX_CONFIGURATION_BYTES;
use super::session::Session;
use super::{
    MAX_RECORD_BYTES, MAX_SESSIONS, MAX_SNAPSHOT_BYTES, MAX_SNAPSHOT_ENTRIES,
    MEMBERSHIP_SNAPSHOT_MAGIC, MIN_SNAPSHOT_BYTES, Membership, SESSION_BYTES,
    SESSION_SNAPSHOT_MAGIC, SNAPSHOT_PREFIX_BYTES, Sessions, StateDecoder, decode_configuration,
    invalid, read_snapshot_checksum, snapshot_base,
};
use std::fs::File;
use std::io::{self, BufReader, Read, Seek, SeekFrom};
use std::path::Path;

const ROWS_OFFSET: usize = SNAPSHOT_PREFIX_BYTES + 8;
const RECORD_OVERHEAD: usize = 17;

pub(super) struct SnapshotReader<R = File> {
    decoder: Decoder<R>,
    row_bytes: usize,
    row_count: usize,
    pub(super) last_included_index: u64,
    pub(super) last_included_term: u64,
    pub(super) membership: Option<Membership>,
    pub(super) sessions: Sessions,
}

impl SnapshotReader<File> {
    pub(super) fn open(path: &Path) -> io::Result<Option<Self>> {
        let file = match File::open(path) {
            Ok(file) => file,
            Err(error) if error.kind() == io::ErrorKind::NotFound => return Ok(None),
            Err(error) => return Err(error),
        };
        let len = file.metadata()?.len();
        Self::new(file, len).map(Some)
    }
}

impl<R: Read + Seek> SnapshotReader<R> {
    pub(super) fn new(mut input: R, len: u64) -> io::Result<Self> {
        if !(MIN_SNAPSHOT_BYTES as u64..=MAX_SNAPSHOT_BYTES as u64).contains(&len) {
            return Err(invalid("invalid or oversized Raft snapshot"));
        }
        let body_len = len as usize - 4;
        input.rewind()?;
        let checksum = read_snapshot_checksum(&mut input, body_len as u64)?;
        let mut trailer = [0; 4];
        input.read_exact(&mut trailer)?;
        if checksum != u32::from_be_bytes(trailer) {
            return Err(invalid("Raft snapshot checksum mismatch"));
        }
        input.rewind()?;
        let mut decoder = Decoder {
            reader: BufReader::with_capacity(64 * 1024, input),
            remaining: body_len,
        };
        let prefix = decoder.fixed::<SNAPSHOT_PREFIX_BYTES>()?;
        let (last_included_index, last_included_term) = snapshot_base(&prefix)?;
        let row_count = decoder.u64()?;
        if row_count > MAX_SNAPSHOT_ENTRIES as u64 || row_count > (decoder.remaining / 8) as u64 {
            return Err(invalid("Raft snapshot key count exceeds its payload"));
        }
        let row_count = row_count as usize;

        // Check the complete structure before any caller can publish the snapshot.
        // The checksum pass already read the values, so only the keys need buffers here.
        let mut key = Vec::new();
        let mut previous = Vec::new();
        for _ in 0..row_count {
            decoder.key(&mut key)?;
            if previous >= key {
                return Err(invalid(
                    "Raft snapshot keys are empty, duplicated, or out of order",
                ));
            }
            let length = decoder.value_length(key.len())?;
            decoder.skip(length)?;
            std::mem::swap(&mut previous, &mut key);
        }
        let row_bytes = body_len - ROWS_OFFSET - decoder.remaining;
        let has_membership = &prefix[..8] == MEMBERSHIP_SNAPSHOT_MAGIC;
        let membership = if has_membership {
            let index = decoder.u64()?;
            if index == 0 || index > last_included_index {
                return Err(invalid(
                    "Raft snapshot configuration index is outside its committed prefix",
                ));
            }
            let length = decoder.field_length(MAX_CONFIGURATION_BYTES)?;
            decoder.bytes(&mut key, length)?;
            let (voters, outgoing) = decode_configuration(&key)?;
            Some(Membership {
                index,
                voters,
                outgoing,
            })
        } else {
            None
        };
        let mut sessions = Sessions::new();
        if has_membership || &prefix[..8] == SESSION_SNAPSHOT_MAGIC {
            let count = decoder.u64()?;
            if (!has_membership && count == 0)
                || count > MAX_SESSIONS as u64
                || decoder.remaining != count as usize * SESSION_BYTES
            {
                return Err(invalid("Raft snapshot has an invalid client session count"));
            }
            for _ in 0..count {
                let bytes = decoder.fixed::<SESSION_BYTES>()?;
                let mut session = StateDecoder {
                    bytes: &bytes,
                    position: 0,
                };
                let id = session.u128()?;
                let sequence = session.u64()?;
                let index = session.u64()?;
                let digest = session.take(32)?.try_into().unwrap();
                if id == 0
                    || sequence == 0
                    || index == 0
                    || index > last_included_index
                    || sessions
                        .last_key_value()
                        .is_some_and(|(&previous, _)| id <= previous)
                {
                    return Err(invalid("Raft snapshot has invalid client session metadata"));
                }
                sessions.insert(
                    id,
                    Session {
                        sequence,
                        index,
                        digest,
                    },
                );
            }
        }
        if decoder.remaining != 0 {
            return Err(invalid("Raft snapshot has trailing bytes"));
        }
        Ok(Self {
            decoder,
            row_bytes,
            row_count,
            last_included_index,
            last_included_term,
            membership,
            sessions,
        })
    }

    pub(super) fn rows(
        &mut self,
    ) -> io::Result<impl ExactSizeIterator<Item = io::Result<(Vec<u8>, Vec<u8>)>> + '_> {
        self.decoder
            .reader
            .seek(SeekFrom::Start(ROWS_OFFSET as u64))?;
        self.decoder.remaining = self.row_bytes;
        Ok((0..self.row_count).map(|_| {
            let mut key = Vec::new();
            let mut value = Vec::new();
            self.decoder.key(&mut key)?;
            let length = self.decoder.value_length(key.len())?;
            self.decoder.bytes(&mut value, length)?;
            Ok((key, value))
        }))
    }
}

struct Decoder<R> {
    reader: BufReader<R>,
    remaining: usize,
}

impl<R: Read + Seek> Decoder<R> {
    fn consume(&mut self, length: usize) -> io::Result<()> {
        self.remaining = self
            .remaining
            .checked_sub(length)
            .ok_or_else(|| invalid("truncated Raft snapshot payload"))?;
        Ok(())
    }

    fn fixed<const N: usize>(&mut self) -> io::Result<[u8; N]> {
        self.consume(N)?;
        let mut bytes = [0; N];
        self.reader.read_exact(&mut bytes)?;
        Ok(bytes)
    }

    fn u64(&mut self) -> io::Result<u64> {
        Ok(u64::from_be_bytes(self.fixed()?))
    }

    fn field_length(&mut self, max: usize) -> io::Result<usize> {
        let length = u32::from_be_bytes(self.fixed()?) as usize;
        if length > max {
            return Err(invalid("Raft snapshot field exceeds its size limit"));
        }
        Ok(length)
    }

    fn key(&mut self, key: &mut Vec<u8>) -> io::Result<()> {
        let length = self.field_length(MAX_RECORD_BYTES - RECORD_OVERHEAD)?;
        if length == 0 {
            return Err(invalid("Raft snapshot keys must not be empty"));
        }
        self.bytes(key, length)
    }

    fn value_length(&mut self, key_len: usize) -> io::Result<usize> {
        self.field_length(MAX_RECORD_BYTES - RECORD_OVERHEAD - key_len)
    }

    fn bytes(&mut self, buffer: &mut Vec<u8>, length: usize) -> io::Result<()> {
        self.consume(length)?;
        buffer.resize(length, 0);
        self.reader.read_exact(buffer)
    }

    fn skip(&mut self, length: usize) -> io::Result<()> {
        self.consume(length)?;
        self.reader.seek_relative(length as i64)
    }
}
