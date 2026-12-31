use std::io::{self, Read};

pub const MAX_RECORD_BYTES: usize = 64 * 1024 * 1024;

const fn crc32_table() -> [u32; 256] {
    let mut table = [0u32; 256];
    let mut index = 0;
    while index < table.len() {
        let mut value = index as u32;
        let mut bit = 0;
        while bit < 8 {
            value = if value & 1 == 0 {
                value >> 1
            } else {
                (value >> 1) ^ 0xedb8_8320
            };
            bit += 1;
        }
        table[index] = value;
        index += 1;
    }
    table
}

const CRC32_TABLE: [u32; 256] = crc32_table();

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Record {
    pub sequence: u64,
    pub key: Vec<u8>,
    pub value: Option<Vec<u8>>,
}

pub(super) struct RecordRef<'a> {
    pub sequence: u64,
    pub key: &'a [u8],
    value: Option<&'a [u8]>,
}

impl RecordRef<'_> {
    pub fn into_owned(self) -> Record {
        Record {
            sequence: self.sequence,
            key: self.key.to_vec(),
            value: self.value.map(<[u8]>::to_vec),
        }
    }
}

pub(super) fn encode_record_into(record: &Record, frame: &mut Vec<u8>) -> io::Result<()> {
    let key_len = u32::try_from(record.key.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "key is too large"))?;
    let value_len = match &record.value {
        Some(value) => u32::try_from(value.len())
            .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "value is too large"))?,
        None => 0,
    };
    let body_len = 17usize
        .checked_add(record.key.len())
        .and_then(|length| length.checked_add(value_len as usize))
        .filter(|length| *length <= MAX_RECORD_BYTES)
        .ok_or_else(|| io::Error::new(io::ErrorKind::InvalidInput, "record is too large"))?;
    frame.reserve(body_len + 8);
    frame.extend_from_slice(&(body_len as u32).to_be_bytes());
    let body_start = frame.len();
    frame.extend_from_slice(&record.sequence.to_be_bytes());
    frame.push(u8::from(record.value.is_none()));
    frame.extend_from_slice(&key_len.to_be_bytes());
    frame.extend_from_slice(&value_len.to_be_bytes());
    frame.extend_from_slice(&record.key);
    if let Some(value) = &record.value {
        frame.extend_from_slice(value);
    }
    let checksum = crc32(&frame[body_start..]);
    frame.extend_from_slice(&checksum.to_be_bytes());
    Ok(())
}

fn decode_body(body: &[u8]) -> io::Result<RecordRef<'_>> {
    if body.len() < 17 {
        return Err(invalid("record body is shorter than its header"));
    }
    let sequence = u64::from_be_bytes(body[0..8].try_into().unwrap());
    if sequence == 0 {
        return Err(invalid("record sequence number must be non-zero"));
    }
    let tombstone = body[8];
    if tombstone > 1 {
        return Err(invalid("invalid record operation"));
    }
    let key_len = u32::from_be_bytes(body[9..13].try_into().unwrap()) as usize;
    let value_len = u32::from_be_bytes(body[13..17].try_into().unwrap()) as usize;
    let expected = 17usize
        .checked_add(key_len)
        .and_then(|n| n.checked_add(value_len))
        .ok_or_else(|| invalid("record length overflow"))?;
    if expected != body.len() || (tombstone == 1 && value_len != 0) {
        return Err(invalid("record lengths do not match the frame"));
    }
    let key = &body[17..17 + key_len];
    let value = if tombstone == 1 {
        None
    } else {
        Some(&body[17 + key_len..])
    };
    Ok(RecordRef {
        sequence,
        key,
        value,
    })
}

fn frame_body_len(bytes: [u8; 4]) -> io::Result<usize> {
    let len = u32::from_be_bytes(bytes) as usize;
    if !(17..=MAX_RECORD_BYTES).contains(&len) {
        return Err(invalid("record frame length is out of range"));
    }
    Ok(len)
}

fn decode_checked<'a>(body: &'a [u8], trailer: [u8; 4]) -> io::Result<RecordRef<'a>> {
    if crc32(body) != u32::from_be_bytes(trailer) {
        return Err(invalid("record checksum mismatch"));
    }
    decode_body(body)
}

pub(super) fn read_block_record<'a>(block: &mut &'a [u8]) -> io::Result<Option<RecordRef<'a>>> {
    if block.is_empty() {
        return Ok(None);
    }
    if block.len() < 8 {
        return Err(invalid("truncated record frame"));
    }
    let body_len = frame_body_len(block[..4].try_into().unwrap())?;
    let body_end = 4 + body_len;
    let frame_end = body_end + 4;
    if block.len() < frame_end {
        return Err(invalid("truncated record frame"));
    }
    let record = decode_checked(
        &block[4..body_end],
        block[body_end..frame_end].try_into().unwrap(),
    )?;
    *block = &block[frame_end..];
    Ok(Some(record))
}

pub(super) fn read_record_sequential(
    reader: &mut impl Read,
    position: &mut u64,
    end: u64,
) -> io::Result<Option<Record>> {
    let mut body = Vec::new();
    Ok(read_record_ref(reader, position, end, &mut body)?.map(RecordRef::into_owned))
}

pub(super) fn read_record_ref<'a>(
    reader: &mut impl Read,
    position: &mut u64,
    end: u64,
    body: &'a mut Vec<u8>,
) -> io::Result<Option<RecordRef<'a>>> {
    if *position == end {
        return Ok(None);
    }
    let remaining = end.saturating_sub(*position);
    if remaining < 8 {
        return Err(invalid("truncated record frame"));
    }
    let mut len_bytes = [0u8; 4];
    reader.read_exact(&mut len_bytes)?;
    let body_len = frame_body_len(len_bytes)?;
    let frame_len = 4u64 + body_len as u64 + 4;
    if frame_len > remaining {
        return Err(invalid("truncated record frame"));
    }
    let record = read_record_body(reader, body_len, body)?;
    *position += frame_len;
    Ok(Some(record))
}

// The caller checks the declared length and file bounds before reading the body.
pub(super) fn read_record_body<'a>(
    reader: &mut impl Read,
    body_len: usize,
    body: &'a mut Vec<u8>,
) -> io::Result<RecordRef<'a>> {
    if body.capacity() < body_len {
        *body = vec![0; body_len];
    } else {
        body.resize(body_len, 0);
    }
    reader.read_exact(body)?;
    let mut crc_bytes = [0u8; 4];
    reader.read_exact(&mut crc_bytes)?;
    decode_checked(body, crc_bytes)
}

pub(crate) struct Crc32(u32);

impl Crc32 {
    pub(crate) fn new() -> Self {
        Self(!0u32)
    }

    pub(crate) fn update(&mut self, bytes: &[u8]) {
        #[cfg(target_arch = "aarch64")]
        if std::arch::is_aarch64_feature_detected!("crc") {
            // SAFETY: The runtime check confirms support for these CRC instructions.
            self.0 = unsafe { update_crc32_arm64(self.0, bytes) };
            return;
        }
        self.0 = update_crc32_table(self.0, bytes);
    }

    pub(crate) fn finish(self) -> u32 {
        !self.0
    }
}

fn update_crc32_table(mut state: u32, bytes: &[u8]) -> u32 {
    for &byte in bytes {
        let index = ((state as u8) ^ byte) as usize;
        state = (state >> 8) ^ CRC32_TABLE[index];
    }
    state
}

#[cfg(target_arch = "aarch64")]
#[target_feature(enable = "crc")]
fn update_crc32_arm64(mut state: u32, bytes: &[u8]) -> u32 {
    use std::arch::aarch64::{__crc32b, __crc32d};

    let (words, tail) = bytes.as_chunks::<8>();
    for word in words {
        state = __crc32d(state, u64::from_le_bytes(*word));
    }
    for &byte in tail {
        state = __crc32b(state, byte);
    }
    state
}

pub fn crc32(bytes: &[u8]) -> u32 {
    let mut checksum = Crc32::new();
    checksum.update(bytes);
    checksum.finish()
}

pub fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[cfg(test)]
mod tests {
    use super::{Crc32, crc32, update_crc32_table};

    fn reference_crc32(bytes: &[u8]) -> u32 {
        let mut crc = !0u32;
        for byte in bytes {
            crc ^= u32::from(*byte);
            for _ in 0..8 {
                let mask = 0u32.wrapping_sub(crc & 1);
                crc = (crc >> 1) ^ (0xedb8_8320 & mask);
            }
        }
        !crc
    }

    #[test]
    fn crc32_matches_the_ieee_check_value() {
        assert_eq!(crc32(b"123456789"), 0xcbf4_3926);
    }

    #[test]
    fn crc32_implementations_match_the_bitwise_reference_for_large_inputs() {
        let bytes = (0..=255).cycle().take(1024 * 1024).collect::<Vec<_>>();
        let expected = reference_crc32(&bytes);
        assert_eq!(!update_crc32_table(!0, &bytes), expected);
        assert_eq!(crc32(&bytes), expected);
    }

    #[test]
    fn incremental_crc32_preserves_byte_order_across_unaligned_chunks() {
        let bytes = (0..=255).cycle().take(65_550).collect::<Vec<_>>();
        let bytes = &bytes[1..];
        let expected = reference_crc32(bytes);
        for chunk_size in [1, 7, 8, 9, 4_099] {
            let mut crc = Crc32::new();
            crc.update(&[]);
            for chunk in bytes.chunks(chunk_size) {
                crc.update(chunk);
            }
            assert_eq!(crc.finish(), expected);
        }
    }
}
