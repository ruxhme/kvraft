use crate::raft::membership::{decode_configuration, encode_configuration};
use crate::raft::{ClientSequence, Command, LogEntry, Mutation, Voters, command_encoded_len};
use std::io::{self, BufReader, BufWriter, IoSlice, Read, Write};
use std::net::TcpStream;

pub(crate) const MAX_FRAME_BYTES: usize = 64 * 1024 * 1024;
pub const MAX_SCAN_ROWS: u32 = 1_000;
const VALUE_RESPONSE_TAG: u8 = 0x82;
const APPEND_ENTRIES_TAG: u8 = 0x12;
pub(crate) const APPEND_ENTRIES_HEADER_BYTES: usize = 1 + 5 * 8 + 4;
const APPEND_BUFFER_BYTES: usize = 64 * 1024;
const MAX_COALESCED_APPEND_BYTES: usize = 512 * 1024;
const INSTALL_SNAPSHOT_TAG: u8 = 0x14;
const SNAPSHOT_HEADER_BYTES: usize = 1 + 4 * 8 + 4;
const LEADER_PROGRESS_BYTES: usize = 1024 * 1024;

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClientRequest {
    Ping,
    Put(Vec<u8>, Vec<u8>),
    Get(Vec<u8>),
    Delete(Vec<u8>),
    Sequenced(ClientSequence, Mutation),
    Reconfigure {
        expected_index: u64,
        voters: Voters,
    },
    TransferLeadership(u64),
    Scan {
        start: Vec<u8>,
        end: Option<Vec<u8>>,
        limit: u32,
    },
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum ClientResult {
    Ok(String),
    Value(Option<Vec<u8>>),
    Rows(Vec<(Vec<u8>, Vec<u8>)>),
    Error(String),
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub enum Message {
    Client(ClientRequest),
    ClientResult(ClientResult),
    RequestVote {
        term: u64,
        candidate_id: u64,
        last_index: u64,
        last_term: u64,
    },
    VoteResponse {
        term: u64,
        granted: bool,
    },
    PreVote {
        term: u64,
        candidate_id: u64,
        last_index: u64,
        last_term: u64,
    },
    PreVoteResponse {
        current_term: u64,
        granted: bool,
    },
    ReadIndex {
        term: u64,
        requester_id: u64,
    },
    ReadIndexResponse {
        term: u64,
        index: u64,
    },
    TimeoutNow {
        term: u64,
        leader_id: u64,
        configuration_index: u64,
        last_index: u64,
        last_term: u64,
    },
    TimeoutNowResponse {
        term: u64,
        accepted: bool,
    },
    AppendEntries {
        term: u64,
        leader_id: u64,
        previous_index: u64,
        previous_term: u64,
        entries: Vec<LogEntry>,
        leader_commit: u64,
    },
    AppendResponse {
        term: u64,
        success: bool,
        match_index: u64,
        conflict_index: u64,
    },
    InstallSnapshot {
        term: u64,
        leader_id: u64,
        last_included_index: u64,
        last_included_term: u64,
        snapshot: Vec<u8>,
    },
    InstallSnapshotResponse {
        term: u64,
        success: bool,
        match_index: u64,
    },
    InstallSnapshotBegin {
        term: u64,
        leader_id: u64,
        last_included_index: u64,
        last_included_term: u64,
        total_bytes: u64,
    },
    InstallSnapshotChunk {
        term: u64,
        leader_id: u64,
        last_included_index: u64,
        offset: u64,
        bytes: Vec<u8>,
    },
    InstallSnapshotFinish {
        term: u64,
        leader_id: u64,
        last_included_index: u64,
        last_included_term: u64,
    },
    InstallSnapshotChunkResponse {
        term: u64,
        success: bool,
        next_offset: u64,
    },
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(crate) struct SnapshotFrame {
    pub term: u64,
    pub leader_id: u64,
    pub last_included_index: u64,
    pub last_included_term: u64,
    pub length: usize,
}

impl SnapshotFrame {
    pub(crate) fn copy_body(
        self,
        reader: &mut impl Read,
        writer: &mut impl Write,
        mut on_progress: impl FnMut(),
    ) -> io::Result<()> {
        let mut buffer = [0; 64 * 1024];
        let mut copied = 0;
        while copied < self.length {
            let size = (self.length - copied).min(buffer.len());
            reader.read_exact(&mut buffer[..size])?;
            writer.write_all(&buffer[..size])?;
            copied += size;
            if copied == self.length || copied.is_multiple_of(LEADER_PROGRESS_BYTES) {
                on_progress();
            }
        }
        Ok(())
    }
}

pub(crate) enum ReceivedFrame {
    Message(Message),
    /// Only the header has been read. The caller must consume the body or close the socket.
    Snapshot(SnapshotFrame),
}

pub fn write_frame(stream: &mut TcpStream, message: &Message) -> io::Result<()> {
    match message {
        Message::ClientResult(ClientResult::Value(Some(value))) => {
            write_value_frame(stream, value)?
        }
        Message::AppendEntries {
            term,
            leader_id,
            previous_index,
            previous_term,
            entries,
            leader_commit,
        } => {
            return write_append_frame(
                stream,
                [
                    *term,
                    *leader_id,
                    *previous_index,
                    *previous_term,
                    *leader_commit,
                ],
                entries,
            );
        }
        Message::InstallSnapshot {
            term,
            leader_id,
            last_included_index,
            last_included_term,
            snapshot,
        } => {
            let header = SnapshotFrame {
                term: *term,
                leader_id: *leader_id,
                last_included_index: *last_included_index,
                last_included_term: *last_included_term,
                length: snapshot.len(),
            };
            return write_snapshot_frame(stream, header, &mut snapshot.as_slice());
        }
        _ => {
            let payload = encode_message(message)?;
            stream.write_all(&frame_length(payload.len())?)?;
            stream.write_all(&payload)?;
        }
    }
    stream.flush()
}

fn write_append_frame(
    writer: &mut impl Write,
    fields: [u64; 5],
    entries: &[LogEntry],
) -> io::Result<()> {
    let mut payload_len = APPEND_ENTRIES_HEADER_BYTES;
    for entry in entries {
        let command_len = command_encoded_len(&entry.command)?;
        payload_len = payload_len
            .checked_add(8)
            .and_then(|length| length.checked_add(command_len))
            .ok_or_else(|| {
                io::Error::new(io::ErrorKind::InvalidInput, "AppendEntries is too large")
            })?;
    }
    let length = frame_length(payload_len)?;
    if payload_len <= MAX_COALESCED_APPEND_BYTES {
        // Coalesce small frames to limit socket writes.
        let mut payload = Vec::with_capacity(payload_len);
        write_append_payload(&mut payload, fields, entries)?;
        writer.write_all(&length)?;
        writer.write_all(&payload)?;
        return writer.flush();
    }
    let mut writer = BufWriter::with_capacity(APPEND_BUFFER_BYTES, writer);
    let result = writer
        .write_all(&length)
        .and_then(|()| write_append_payload(&mut writer, fields, entries))
        .and_then(|()| writer.flush());
    // Discard pending bytes on error before the peer RPC replaces the socket.
    let _ = writer.into_parts();
    result
}

fn write_append_payload(
    writer: &mut impl Write,
    fields: [u64; 5],
    entries: &[LogEntry],
) -> io::Result<()> {
    let count = u32::try_from(entries.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "too many log entries"))?;
    writer.write_all(&[APPEND_ENTRIES_TAG])?;
    for field in fields {
        writer.write_all(&field.to_be_bytes())?;
    }
    writer.write_all(&count.to_be_bytes())?;
    for entry in entries {
        writer.write_all(&entry.term.to_be_bytes())?;
        write_command(writer, &entry.command)?;
    }
    Ok(())
}

pub(crate) fn write_snapshot_frame(
    writer: &mut impl Write,
    header: SnapshotFrame,
    source: &mut impl Read,
) -> io::Result<()> {
    let mut bytes = [0; 4 + SNAPSHOT_HEADER_BYTES];
    bytes[..4].copy_from_slice(&frame_length(
        header.length.saturating_add(SNAPSHOT_HEADER_BYTES),
    )?);
    bytes[4] = INSTALL_SNAPSHOT_TAG;
    bytes[5..13].copy_from_slice(&header.term.to_be_bytes());
    bytes[13..21].copy_from_slice(&header.leader_id.to_be_bytes());
    bytes[21..29].copy_from_slice(&header.last_included_index.to_be_bytes());
    bytes[29..37].copy_from_slice(&header.last_included_term.to_be_bytes());
    bytes[37..].copy_from_slice(&(header.length as u32).to_be_bytes());
    writer.write_all(&bytes)?;
    header.copy_body(source, writer, || {})?;
    writer.flush()
}

fn frame_length(bytes: usize) -> io::Result<[u8; 4]> {
    if !(1..=MAX_FRAME_BYTES).contains(&bytes) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "message is outside the frame size limit",
        ));
    }
    Ok((bytes as u32).to_be_bytes())
}

fn write_value_frame(writer: &mut impl Write, value: &[u8]) -> io::Result<()> {
    const VALUE_METADATA_BYTES: usize = 6;
    let length = frame_length(value.len().saturating_add(VALUE_METADATA_BYTES))?;
    let mut header = [0; 4 + VALUE_METADATA_BYTES];
    header[..4].copy_from_slice(&length);
    header[4] = VALUE_RESPONSE_TAG;
    header[5] = 1;
    header[6..].copy_from_slice(&(value.len() as u32).to_be_bytes());

    let mut slices = [IoSlice::new(&header), IoSlice::new(value)];
    let mut remaining = slices.as_mut_slice();
    while !remaining.is_empty() {
        match writer.write_vectored(remaining) {
            Ok(0) => return Err(io::ErrorKind::WriteZero.into()),
            Ok(written) => IoSlice::advance_slices(&mut remaining, written),
            Err(error) if error.kind() == io::ErrorKind::Interrupted => continue,
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

pub fn read_frame(stream: &mut TcpStream) -> io::Result<Message> {
    read_frame_with_leader_hint(stream, |_, _| {})
}

pub fn read_frame_with_leader_hint<F>(
    stream: &mut TcpStream,
    mut on_leader_hint: F,
) -> io::Result<Message>
where
    F: FnMut(u64, u64),
{
    match read_frame_for_listener(stream, RequestListener::Shared, &mut on_leader_hint)? {
        ReceivedFrame::Message(message) => Ok(message),
        ReceivedFrame::Snapshot(header) => {
            let mut snapshot = Vec::with_capacity(header.length);
            header.copy_body(stream, &mut snapshot, || {
                on_leader_hint(header.term, header.leader_id);
            })?;
            Ok(Message::InstallSnapshot {
                term: header.term,
                leader_id: header.leader_id,
                last_included_index: header.last_included_index,
                last_included_term: header.last_included_term,
                snapshot,
            })
        }
    }
}

#[derive(Clone, Copy)]
pub(crate) enum RequestListener {
    Shared,
    Client,
    Peer,
}

impl RequestListener {
    fn accepts(self, tag: u8) -> bool {
        match self {
            Self::Shared => true,
            Self::Client => matches!(tag, 1..=9),
            Self::Peer => carries_leader_hint(tag) || matches!(tag, 0x10 | 0x1a | 0x1c | 0x1e),
        }
    }
}

fn carries_leader_hint(tag: u8) -> bool {
    matches!(tag, APPEND_ENTRIES_TAG | INSTALL_SNAPSHOT_TAG | 0x16..=0x18)
}

pub(crate) fn read_frame_for_listener<F>(
    stream: &mut TcpStream,
    listener: RequestListener,
    mut on_leader_hint: F,
) -> io::Result<ReceivedFrame>
where
    F: FnMut(u64, u64),
{
    let mut length = [0u8; 4];
    stream.read_exact(&mut length)?;
    let length = u32::from_be_bytes(length) as usize;
    if length == 0 || length > MAX_FRAME_BYTES {
        return Err(invalid("wire message length is out of range"));
    }

    let mut header = [0u8; 17];
    stream.read_exact(&mut header[..1])?;
    if !listener.accepts(header[0]) {
        return Err(io::Error::new(
            io::ErrorKind::PermissionDenied,
            "message type is unavailable on this listener",
        ));
    }
    if header[0] == INSTALL_SNAPSHOT_TAG && length < SNAPSHOT_HEADER_BYTES {
        return Err(invalid("truncated snapshot frame header"));
    }
    let has_leader_header = length >= header.len() && carries_leader_hint(header[0]);
    let payload = if has_leader_header {
        stream.read_exact(&mut header[1..])?;
        let term = u64::from_be_bytes(header[1..9].try_into().unwrap());
        let leader_id = u64::from_be_bytes(header[9..17].try_into().unwrap());
        on_leader_hint(term, leader_id);

        if header[0] == APPEND_ENTRIES_TAG {
            let body_len = length - header.len();
            // Limit socket reads before buffering so read-ahead cannot consume the next frame.
            let body = LeaderBody {
                reader: stream.take(body_len as u64),
                until_progress: LEADER_PROGRESS_BYTES,
                on_progress: || on_leader_hint(term, leader_id),
            };
            let reader = BufReader::with_capacity(body_len.min(APPEND_BUFFER_BYTES), body);
            let mut decoder = Decoder::new(reader, body_len);
            let message = decode_append_entries(&mut decoder, term, leader_id)?;
            decoder.finish()?;
            return Ok(ReceivedFrame::Message(message));
        }

        if header[0] == INSTALL_SNAPSHOT_TAG {
            let mut tail = [0; SNAPSHOT_HEADER_BYTES - 17];
            stream.read_exact(&mut tail)?;
            let declared = u32::from_be_bytes(tail[16..20].try_into().unwrap()) as usize;
            if declared != length - SNAPSHOT_HEADER_BYTES {
                return Err(invalid("snapshot length does not match its frame"));
            }
            return Ok(ReceivedFrame::Snapshot(SnapshotFrame {
                term,
                leader_id,
                last_included_index: u64::from_be_bytes(tail[..8].try_into().unwrap()),
                last_included_term: u64::from_be_bytes(tail[8..16].try_into().unwrap()),
                length: declared,
            }));
        }

        let mut payload = vec![0u8; length];
        payload[..header.len()].copy_from_slice(&header);
        let mut remaining = &mut payload[header.len()..];
        while !remaining.is_empty() {
            let chunk_len = remaining.len().min(LEADER_PROGRESS_BYTES);
            stream.read_exact(&mut remaining[..chunk_len])?;
            remaining = &mut remaining[chunk_len..];
            on_leader_hint(term, leader_id);
        }
        payload
    } else {
        let mut payload = vec![0u8; length];
        payload[0] = header[0];
        stream.read_exact(&mut payload[1..])?;
        payload
    };
    decode_message(&payload).map(ReceivedFrame::Message)
}

struct LeaderBody<R, F> {
    reader: io::Take<R>,
    until_progress: usize,
    on_progress: F,
}

impl<R: Read, F: FnMut()> Read for LeaderBody<R, F> {
    fn read(&mut self, output: &mut [u8]) -> io::Result<usize> {
        let length = output.len().min(self.until_progress);
        let read = self.reader.read(&mut output[..length])?;
        self.until_progress -= read;
        if read > 0 && (self.until_progress == 0 || self.reader.limit() == 0) {
            self.until_progress = LEADER_PROGRESS_BYTES;
            (self.on_progress)();
        }
        Ok(read)
    }
}

fn encode_message(message: &Message) -> io::Result<Vec<u8>> {
    let mut encoder = Encoder::default();
    match message {
        Message::Client(ClientRequest::Ping) => encoder.byte(1),
        Message::Client(ClientRequest::Put(key, value)) => {
            encoder.byte(2);
            encoder.bytes(key)?;
            encoder.bytes(value)?;
        }
        Message::Client(ClientRequest::Get(key)) => {
            encoder.byte(3);
            encoder.bytes(key)?;
        }
        Message::Client(ClientRequest::Delete(key)) => {
            encoder.byte(4);
            encoder.bytes(key)?;
        }
        Message::Client(ClientRequest::Scan { start, end, limit }) => {
            encoder.byte(5);
            encoder.bytes(start)?;
            encoder.byte(u8::from(end.is_some()));
            if let Some(end) = end {
                encoder.bytes(end)?;
            }
            encoder.u32(*limit);
        }
        Message::Client(ClientRequest::Sequenced(request, mutation)) => {
            write_sequenced(&mut encoder.data, request, mutation, 6)?;
        }
        Message::Client(ClientRequest::Reconfigure {
            expected_index,
            voters,
        }) => {
            encoder.byte(8);
            encoder.u64(*expected_index);
            encoder.bytes(&encode_configuration(voters, None))?;
        }
        Message::Client(ClientRequest::TransferLeadership(target)) => {
            encoder.byte(9);
            encoder.u64(*target);
        }
        Message::ClientResult(ClientResult::Ok(message)) => {
            encoder.byte(0x81);
            encoder.string(message)?;
        }
        Message::ClientResult(ClientResult::Value(value)) => {
            encoder.byte(VALUE_RESPONSE_TAG);
            match value {
                Some(value) => {
                    encoder.byte(1);
                    encoder.bytes(value)?;
                }
                None => encoder.byte(0),
            }
        }
        Message::ClientResult(ClientResult::Error(message)) => {
            encoder.byte(0x83);
            encoder.string(message)?;
        }
        Message::ClientResult(ClientResult::Rows(rows)) => {
            if rows.len() > MAX_SCAN_ROWS as usize {
                return Err(invalid("too many scan rows"));
            }
            encoder.byte(0x84);
            encoder.u32(rows.len() as u32);
            for (key, value) in rows {
                encoder.bytes(key)?;
                encoder.bytes(value)?;
            }
        }
        Message::RequestVote {
            term,
            candidate_id,
            last_index,
            last_term,
        } => {
            encoder.byte(0x10);
            encoder.u64(*term);
            encoder.u64(*candidate_id);
            encoder.u64(*last_index);
            encoder.u64(*last_term);
        }
        Message::VoteResponse { term, granted } => {
            encoder.byte(0x11);
            encoder.u64(*term);
            encoder.byte(u8::from(*granted));
        }
        Message::PreVote {
            term,
            candidate_id,
            last_index,
            last_term,
        } => {
            encoder.byte(0x1a);
            encoder.u64(*term);
            encoder.u64(*candidate_id);
            encoder.u64(*last_index);
            encoder.u64(*last_term);
        }
        Message::PreVoteResponse {
            current_term,
            granted,
        } => {
            encoder.byte(0x1b);
            encoder.u64(*current_term);
            encoder.byte(u8::from(*granted));
        }
        Message::ReadIndex { term, requester_id } => {
            encoder.byte(0x1c);
            encoder.u64(*term);
            encoder.u64(*requester_id);
        }
        Message::ReadIndexResponse { term, index } => {
            encoder.byte(0x1d);
            encoder.u64(*term);
            encoder.u64(*index);
        }
        Message::TimeoutNow {
            term,
            leader_id,
            configuration_index,
            last_index,
            last_term,
        } => {
            encoder.byte(0x1e);
            encoder.u64(*term);
            encoder.u64(*leader_id);
            encoder.u64(*configuration_index);
            encoder.u64(*last_index);
            encoder.u64(*last_term);
        }
        Message::TimeoutNowResponse { term, accepted } => {
            encoder.byte(0x1f);
            encoder.u64(*term);
            encoder.byte(u8::from(*accepted));
        }
        Message::AppendEntries {
            term,
            leader_id,
            previous_index,
            previous_term,
            entries,
            leader_commit,
        } => {
            write_append_payload(
                &mut encoder.data,
                [
                    *term,
                    *leader_id,
                    *previous_index,
                    *previous_term,
                    *leader_commit,
                ],
                entries,
            )?;
        }
        Message::AppendResponse {
            term,
            success,
            match_index,
            conflict_index,
        } => {
            encoder.byte(0x13);
            encoder.u64(*term);
            encoder.byte(u8::from(*success));
            encoder.u64(*match_index);
            encoder.u64(*conflict_index);
        }
        Message::InstallSnapshot {
            term,
            leader_id,
            last_included_index,
            last_included_term,
            snapshot,
        } => {
            encoder.byte(INSTALL_SNAPSHOT_TAG);
            encoder.u64(*term);
            encoder.u64(*leader_id);
            encoder.u64(*last_included_index);
            encoder.u64(*last_included_term);
            encoder.bytes(snapshot)?;
        }
        Message::InstallSnapshotResponse {
            term,
            success,
            match_index,
        } => {
            encoder.byte(0x15);
            encoder.u64(*term);
            encoder.byte(u8::from(*success));
            encoder.u64(*match_index);
        }
        Message::InstallSnapshotBegin {
            term,
            leader_id,
            last_included_index,
            last_included_term,
            total_bytes,
        } => {
            encoder.byte(0x16);
            encoder.u64(*term);
            encoder.u64(*leader_id);
            encoder.u64(*last_included_index);
            encoder.u64(*last_included_term);
            encoder.u64(*total_bytes);
        }
        Message::InstallSnapshotChunk {
            term,
            leader_id,
            last_included_index,
            offset,
            bytes,
        } => {
            encoder.byte(0x17);
            encoder.u64(*term);
            encoder.u64(*leader_id);
            encoder.u64(*last_included_index);
            encoder.u64(*offset);
            encoder.bytes(bytes)?;
        }
        Message::InstallSnapshotFinish {
            term,
            leader_id,
            last_included_index,
            last_included_term,
        } => {
            encoder.byte(0x18);
            encoder.u64(*term);
            encoder.u64(*leader_id);
            encoder.u64(*last_included_index);
            encoder.u64(*last_included_term);
        }
        Message::InstallSnapshotChunkResponse {
            term,
            success,
            next_offset,
        } => {
            encoder.byte(0x19);
            encoder.u64(*term);
            encoder.byte(u8::from(*success));
            encoder.u64(*next_offset);
        }
    }
    Ok(encoder.data)
}

fn decode_message(payload: &[u8]) -> io::Result<Message> {
    let mut decoder = Decoder::new(payload, payload.len());
    let message = match decoder.byte()? {
        1 => Message::Client(ClientRequest::Ping),
        2 => Message::Client(ClientRequest::Put(decoder.bytes()?, decoder.bytes()?)),
        3 => Message::Client(ClientRequest::Get(decoder.bytes()?)),
        4 => Message::Client(ClientRequest::Delete(decoder.bytes()?)),
        5 => Message::Client(ClientRequest::Scan {
            start: decoder.bytes()?,
            end: decoder.bool()?.then(|| decoder.bytes()).transpose()?,
            limit: decoder.u32()?,
        }),
        tag @ (6 | 7) => {
            let (request, mutation) = decode_sequenced(&mut decoder, tag == 6)?;
            Message::Client(ClientRequest::Sequenced(request, mutation))
        }
        8 => {
            let expected_index = decoder.u64()?;
            let (voters, outgoing) = decode_configuration(&decoder.bytes()?)?;
            if outgoing.is_some() {
                return Err(invalid(
                    "a client reconfiguration must specify one voter set",
                ));
            }
            Message::Client(ClientRequest::Reconfigure {
                expected_index,
                voters,
            })
        }
        9 => Message::Client(ClientRequest::TransferLeadership(decoder.u64()?)),
        0x81 => Message::ClientResult(ClientResult::Ok(decoder.string()?)),
        VALUE_RESPONSE_TAG => {
            let value = match decoder.byte()? {
                0 => None,
                1 => Some(decoder.bytes()?),
                _ => return Err(invalid("invalid value response")),
            };
            Message::ClientResult(ClientResult::Value(value))
        }
        0x83 => Message::ClientResult(ClientResult::Error(decoder.string()?)),
        0x84 => {
            let count = decoder.u32()?;
            if count > MAX_SCAN_ROWS {
                return Err(invalid("too many scan rows"));
            }
            let mut rows = Vec::with_capacity(count as usize);
            for _ in 0..count {
                rows.push((decoder.bytes()?, decoder.bytes()?));
            }
            Message::ClientResult(ClientResult::Rows(rows))
        }
        0x10 => Message::RequestVote {
            term: decoder.u64()?,
            candidate_id: decoder.u64()?,
            last_index: decoder.u64()?,
            last_term: decoder.u64()?,
        },
        0x11 => Message::VoteResponse {
            term: decoder.u64()?,
            granted: decoder.bool()?,
        },
        0x1a => Message::PreVote {
            term: decoder.u64()?,
            candidate_id: decoder.u64()?,
            last_index: decoder.u64()?,
            last_term: decoder.u64()?,
        },
        0x1b => Message::PreVoteResponse {
            current_term: decoder.u64()?,
            granted: decoder.bool()?,
        },
        0x1c => Message::ReadIndex {
            term: decoder.u64()?,
            requester_id: decoder.u64()?,
        },
        0x1d => Message::ReadIndexResponse {
            term: decoder.u64()?,
            index: decoder.u64()?,
        },
        0x1e => Message::TimeoutNow {
            term: decoder.u64()?,
            leader_id: decoder.u64()?,
            configuration_index: decoder.u64()?,
            last_index: decoder.u64()?,
            last_term: decoder.u64()?,
        },
        0x1f => Message::TimeoutNowResponse {
            term: decoder.u64()?,
            accepted: decoder.bool()?,
        },
        APPEND_ENTRIES_TAG => {
            let term = decoder.u64()?;
            let leader_id = decoder.u64()?;
            decode_append_entries(&mut decoder, term, leader_id)?
        }
        0x13 => Message::AppendResponse {
            term: decoder.u64()?,
            success: decoder.bool()?,
            match_index: decoder.u64()?,
            conflict_index: decoder.u64()?,
        },
        INSTALL_SNAPSHOT_TAG => Message::InstallSnapshot {
            term: decoder.u64()?,
            leader_id: decoder.u64()?,
            last_included_index: decoder.u64()?,
            last_included_term: decoder.u64()?,
            snapshot: decoder.bytes()?,
        },
        0x15 => Message::InstallSnapshotResponse {
            term: decoder.u64()?,
            success: decoder.bool()?,
            match_index: decoder.u64()?,
        },
        0x16 => Message::InstallSnapshotBegin {
            term: decoder.u64()?,
            leader_id: decoder.u64()?,
            last_included_index: decoder.u64()?,
            last_included_term: decoder.u64()?,
            total_bytes: decoder.u64()?,
        },
        0x17 => Message::InstallSnapshotChunk {
            term: decoder.u64()?,
            leader_id: decoder.u64()?,
            last_included_index: decoder.u64()?,
            offset: decoder.u64()?,
            bytes: decoder.bytes()?,
        },
        0x18 => Message::InstallSnapshotFinish {
            term: decoder.u64()?,
            leader_id: decoder.u64()?,
            last_included_index: decoder.u64()?,
            last_included_term: decoder.u64()?,
        },
        0x19 => Message::InstallSnapshotChunkResponse {
            term: decoder.u64()?,
            success: decoder.bool()?,
            next_offset: decoder.u64()?,
        },
        _ => return Err(invalid("unknown wire message type")),
    };
    decoder.finish()?;
    Ok(message)
}

fn decode_append_entries(
    decoder: &mut Decoder<impl Read>,
    term: u64,
    leader_id: u64,
) -> io::Result<Message> {
    let previous_index = decoder.u64()?;
    let previous_term = decoder.u64()?;
    let leader_commit = decoder.u64()?;
    let count = decoder.u32()? as usize;
    if count > 1_000_000 {
        return Err(invalid("AppendEntries contains too many records"));
    }
    if count > decoder.remaining / 9 {
        return Err(invalid(
            "AppendEntries count exceeds the remaining message bytes",
        ));
    }
    let mut entries = Vec::with_capacity(count);
    for _ in 0..count {
        entries.push(LogEntry {
            term: decoder.u64()?,
            command: decode_command(decoder)?,
        });
    }
    Ok(Message::AppendEntries {
        term,
        leader_id,
        previous_index,
        previous_term,
        entries,
        leader_commit,
    })
}

fn write_command(writer: &mut impl Write, command: &Command) -> io::Result<()> {
    match command {
        Command::Noop => writer.write_all(&[0]),
        Command::Put(key, value) => {
            writer.write_all(&[1])?;
            write_bytes(writer, key)?;
            write_bytes(writer, value)
        }
        Command::Delete(key) => {
            writer.write_all(&[2])?;
            write_bytes(writer, key)
        }
        Command::Sequenced(request, mutation) => write_sequenced(writer, request, mutation, 3),
        Command::Configuration { voters, outgoing } => {
            writer.write_all(&[5])?;
            write_bytes(writer, &encode_configuration(voters, outgoing.as_ref()))
        }
    }
}

fn decode_command(decoder: &mut Decoder<impl Read>) -> io::Result<Command> {
    match decoder.byte()? {
        0 => Ok(Command::Noop),
        1 => Ok(Command::Put(decoder.bytes()?, decoder.bytes()?)),
        2 => Ok(Command::Delete(decoder.bytes()?)),
        tag @ (3 | 4) => {
            let (request, mutation) = decode_sequenced(decoder, tag == 3)?;
            Ok(Command::Sequenced(request, mutation))
        }
        5 => {
            let (voters, outgoing) = decode_configuration(&decoder.bytes()?)?;
            Ok(Command::Configuration { voters, outgoing })
        }
        _ => Err(invalid("unknown replicated command")),
    }
}

fn write_sequenced(
    writer: &mut impl Write,
    request: &ClientSequence,
    mutation: &Mutation,
    put_tag: u8,
) -> io::Result<()> {
    let (key, value) = match mutation {
        Mutation::Put(key, value) => (key, Some(value)),
        Mutation::Delete(key) => (key, None),
    };
    writer.write_all(&[put_tag + u8::from(value.is_none())])?;
    writer.write_all(&request.client_id.to_be_bytes())?;
    writer.write_all(&request.sequence.to_be_bytes())?;
    write_bytes(writer, key)?;
    if let Some(value) = value {
        write_bytes(writer, value)?;
    }
    Ok(())
}

fn write_bytes(writer: &mut impl Write, value: &[u8]) -> io::Result<()> {
    let length = u32::try_from(value.len())
        .map_err(|_| io::Error::new(io::ErrorKind::InvalidInput, "field is too large"))?;
    writer.write_all(&length.to_be_bytes())?;
    writer.write_all(value)
}

fn decode_sequenced(
    decoder: &mut Decoder<impl Read>,
    put: bool,
) -> io::Result<(ClientSequence, Mutation)> {
    let request = ClientSequence {
        client_id: u128::from_be_bytes(decoder.array()?),
        sequence: decoder.u64()?,
    };
    let key = decoder.bytes()?;
    let mutation = if put {
        Mutation::Put(key, decoder.bytes()?)
    } else {
        Mutation::Delete(key)
    };
    Ok((request, mutation))
}

#[derive(Default)]
struct Encoder {
    data: Vec<u8>,
}

impl Encoder {
    fn byte(&mut self, value: u8) {
        self.data.push(value);
    }
    fn u32(&mut self, value: u32) {
        self.data.extend_from_slice(&value.to_be_bytes());
    }
    fn u64(&mut self, value: u64) {
        self.data.extend_from_slice(&value.to_be_bytes());
    }
    fn bytes(&mut self, value: &[u8]) -> io::Result<()> {
        write_bytes(&mut self.data, value)
    }
    fn string(&mut self, value: &str) -> io::Result<()> {
        self.bytes(value.as_bytes())
    }
}

struct Decoder<R> {
    reader: R,
    remaining: usize,
}

impl<R: Read> Decoder<R> {
    fn new(reader: R, remaining: usize) -> Self {
        Self { reader, remaining }
    }
    fn consume(&mut self, count: usize) -> io::Result<()> {
        self.remaining = self
            .remaining
            .checked_sub(count)
            .ok_or_else(|| invalid("truncated wire message"))?;
        Ok(())
    }
    fn array<const N: usize>(&mut self) -> io::Result<[u8; N]> {
        self.consume(N)?;
        let mut bytes = [0; N];
        self.reader.read_exact(&mut bytes)?;
        Ok(bytes)
    }
    fn byte(&mut self) -> io::Result<u8> {
        Ok(self.array::<1>()?[0])
    }
    fn bool(&mut self) -> io::Result<bool> {
        match self.byte()? {
            0 => Ok(false),
            1 => Ok(true),
            _ => Err(invalid("invalid boolean field")),
        }
    }
    fn u32(&mut self) -> io::Result<u32> {
        Ok(u32::from_be_bytes(self.array()?))
    }
    fn u64(&mut self) -> io::Result<u64> {
        Ok(u64::from_be_bytes(self.array()?))
    }
    fn bytes(&mut self) -> io::Result<Vec<u8>> {
        let length = self.u32()? as usize;
        if length > MAX_FRAME_BYTES {
            return Err(invalid("wire field is too large"));
        }
        self.consume(length)?;
        let mut bytes = vec![0; length];
        self.reader.read_exact(&mut bytes)?;
        Ok(bytes)
    }
    fn string(&mut self) -> io::Result<String> {
        String::from_utf8(self.bytes()?).map_err(|_| invalid("wire string is not UTF-8"))
    }
    fn finish(&self) -> io::Result<()> {
        if self.remaining == 0 {
            Ok(())
        } else {
            Err(invalid("wire message has trailing bytes"))
        }
    }
}

fn invalid(message: &'static str) -> io::Error {
    io::Error::new(io::ErrorKind::InvalidData, message)
}

#[cfg(test)]
mod message_tests {
    use super::*;
    use std::net::TcpListener;
    use std::sync::mpsc;
    use std::thread;

    #[test]
    fn value_frame_matches_the_regular_encoding_after_short_writes() -> io::Result<()> {
        struct ShortWriter {
            bytes: Vec<u8>,
            limit: usize,
            interrupt: bool,
        }

        impl Write for ShortWriter {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                self.write_vectored(&[IoSlice::new(bytes)])
            }

            fn write_vectored(&mut self, buffers: &[IoSlice<'_>]) -> io::Result<usize> {
                if std::mem::take(&mut self.interrupt) {
                    return Err(io::ErrorKind::Interrupted.into());
                }
                let start = self.bytes.len();
                for buffer in buffers {
                    let available = self.limit - (self.bytes.len() - start);
                    self.bytes
                        .extend_from_slice(&buffer[..buffer.len().min(available)]);
                }
                Ok(self.bytes.len() - start)
            }

            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        for value in [Vec::new(), (0..65_536).map(|index| index as u8).collect()] {
            let mut writer = ShortWriter {
                bytes: Vec::new(),
                limit: 7,
                interrupt: true,
            };
            write_value_frame(&mut writer, &value)?;
            let message = Message::ClientResult(ClientResult::Value(Some(value)));
            let payload = encode_message(&message)?;
            assert_eq!(writer.bytes[..4], frame_length(payload.len())?);
            assert_eq!(writer.bytes[4..], payload);
            assert_eq!(decode_message(&writer.bytes[4..])?, message);
        }

        let mut stalled = ShortWriter {
            bytes: Vec::new(),
            limit: 0,
            interrupt: false,
        };
        assert_eq!(
            write_value_frame(&mut stalled, b"value")
                .unwrap_err()
                .kind(),
            io::ErrorKind::WriteZero
        );
        assert!(frame_length(MAX_FRAME_BYTES).is_ok());
        assert_eq!(
            frame_length(MAX_FRAME_BYTES + 1).unwrap_err().kind(),
            io::ErrorKind::InvalidInput
        );
        Ok(())
    }

    #[test]
    fn read_index_messages_round_trip() -> io::Result<()> {
        let request = Message::ReadIndex {
            term: 7,
            requester_id: 2,
        };
        let payload = encode_message(&request)?;
        assert!(RequestListener::Peer.accepts(payload[0]));
        assert!(!RequestListener::Client.accepts(payload[0]));
        assert!(!carries_leader_hint(payload[0]));
        assert_eq!(decode_message(&payload)?, request);
        let response = Message::ReadIndexResponse { term: 7, index: 42 };
        assert_eq!(decode_message(&encode_message(&response)?)?, response);
        Ok(())
    }

    #[test]
    fn snapshot_install_messages_round_trip() -> io::Result<()> {
        let request = Message::InstallSnapshot {
            term: 7,
            leader_id: 2,
            last_included_index: 512,
            last_included_term: 6,
            snapshot: vec![1, 2, 3, 4],
        };
        match decode_message(&encode_message(&request)?)? {
            Message::InstallSnapshot {
                term,
                leader_id,
                last_included_index,
                last_included_term,
                snapshot,
            } => {
                assert_eq!(term, 7);
                assert_eq!(leader_id, 2);
                assert_eq!(last_included_index, 512);
                assert_eq!(last_included_term, 6);
                assert_eq!(snapshot, vec![1, 2, 3, 4]);
            }
            _ => panic!("decoded a different message type"),
        }

        let response = Message::InstallSnapshotResponse {
            term: 7,
            success: true,
            match_index: 512,
        };
        match decode_message(&encode_message(&response)?)? {
            Message::InstallSnapshotResponse {
                term,
                success,
                match_index,
            } => {
                assert_eq!(term, 7);
                assert!(success);
                assert_eq!(match_index, 512);
            }
            _ => panic!("decoded a different response type"),
        }
        Ok(())
    }

    #[test]
    fn streamed_snapshot_matches_legacy_wire_bytes_and_leaves_the_next_frame() -> io::Result<()> {
        let body = vec![43; LEADER_PROGRESS_BYTES + 19];
        let header = SnapshotFrame {
            term: 7,
            leader_id: 2,
            last_included_index: 512,
            last_included_term: 6,
            length: body.len(),
        };
        let mut streamed = Vec::new();
        write_snapshot_frame(&mut streamed, header, &mut body.as_slice())?;
        let legacy = encode_message(&Message::InstallSnapshot {
            term: header.term,
            leader_id: header.leader_id,
            last_included_index: header.last_included_index,
            last_included_term: header.last_included_term,
            snapshot: body.clone(),
        })?;
        assert_eq!(streamed[..4], frame_length(legacy.len())?);
        assert_eq!(streamed[4..], legacy);

        let listener = TcpListener::bind("127.0.0.1:0")?;
        let address = listener.local_addr()?;
        let sender = thread::spawn(move || -> io::Result<()> {
            let mut stream = TcpStream::connect(address)?;
            stream.write_all(&streamed)?;
            write_frame(&mut stream, &Message::Client(ClientRequest::Ping))
        });
        let (mut stream, _) = listener.accept()?;
        let mut hints = Vec::new();
        let frame =
            read_frame_for_listener(&mut stream, RequestListener::Shared, |term, leader| {
                hints.push((term, leader));
            })?;
        let ReceivedFrame::Snapshot(decoded) = frame else {
            panic!("expected snapshot header");
        };
        assert_eq!(decoded, header);
        assert_eq!(hints, vec![(7, 2)]);
        let mut received = Vec::new();
        let mut progress = 0;
        decoded.copy_body(&mut stream, &mut received, || progress += 1)?;
        assert_eq!(progress, 2);
        assert_eq!(received, body);
        assert_eq!(
            read_frame(&mut stream)?,
            Message::Client(ClientRequest::Ping)
        );
        sender.join().expect("sender panicked")?;
        Ok(())
    }

    #[test]
    fn chunked_snapshot_messages_round_trip() -> io::Result<()> {
        let messages = [
            Message::InstallSnapshotBegin {
                term: 9,
                leader_id: 3,
                last_included_index: 4096,
                last_included_term: 8,
                total_bytes: 128 * 1024 * 1024,
            },
            Message::InstallSnapshotChunk {
                term: 9,
                leader_id: 3,
                last_included_index: 4096,
                offset: 1024,
                bytes: vec![7; 4096],
            },
            Message::InstallSnapshotFinish {
                term: 9,
                leader_id: 3,
                last_included_index: 4096,
                last_included_term: 8,
            },
            Message::InstallSnapshotChunkResponse {
                term: 9,
                success: true,
                next_offset: 5120,
            },
        ];
        for message in messages {
            assert_eq!(decode_message(&encode_message(&message)?)?, message);
        }
        Ok(())
    }

    #[test]
    fn leader_hint_is_delivered_before_the_rest_of_the_frame() -> io::Result<()> {
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let mut writer = TcpStream::connect(listener.local_addr()?)?;
        let (mut reader, _) = listener.accept()?;
        reader.set_read_timeout(Some(std::time::Duration::from_secs(3)))?;
        let request = Message::AppendEntries {
            term: 5,
            leader_id: 2,
            previous_index: 11,
            previous_term: 4,
            entries: vec![
                LogEntry {
                    term: 5,
                    command: Command::Put(b"large".to_vec(), vec![7; LEADER_PROGRESS_BYTES + 4096]),
                },
                LogEntry {
                    term: 5,
                    command: Command::Sequenced(
                        ClientSequence {
                            client_id: 2,
                            sequence: 17,
                        },
                        Mutation::Delete(b"old".to_vec()),
                    ),
                },
            ],
            leader_commit: 11,
        };
        let payload = encode_message(&request)?;
        writer.write_all(&(payload.len() as u32).to_be_bytes())?;
        writer.write_all(&payload[..17])?;

        let (hint_sender, hint_receiver) = mpsc::channel();
        let reader_thread = thread::spawn(move || -> io::Result<_> {
            let append = read_frame_with_leader_hint(&mut reader, |term, leader_id| {
                let _ = hint_sender.send((term, leader_id));
            })?;
            Ok((append, read_frame(&mut reader)?))
        });
        assert_eq!(
            hint_receiver
                .recv_timeout(std::time::Duration::from_secs(1))
                .expect("leader hint was not delivered before the full frame"),
            (5, 2)
        );
        let progress_offset = 17 + LEADER_PROGRESS_BYTES;
        writer.write_all(&payload[17..progress_offset])?;
        assert_eq!(
            hint_receiver
                .recv_timeout(std::time::Duration::from_secs(3))
                .expect("leader hint was not refreshed during the frame"),
            (5, 2)
        );
        writer.write_all(&payload[progress_offset..])?;
        let next = Message::Client(ClientRequest::Ping);
        write_frame(&mut writer, &next)?;
        assert_eq!(
            reader_thread.join().expect("frame reader panicked")?,
            (request, next)
        );
        Ok(())
    }

    #[test]
    fn append_entries_validates_its_frame_boundary() -> io::Result<()> {
        let heartbeat = Message::AppendEntries {
            term: 2,
            leader_id: 1,
            previous_index: 0,
            previous_term: 0,
            entries: vec![],
            leader_commit: 0,
        };
        let base = encode_message(&heartbeat)?;
        let next = Message::Client(ClientRequest::Ping);
        let listener = TcpListener::bind("127.0.0.1:0")?;
        let mut writer = TcpStream::connect(listener.local_addr()?)?;
        let (mut reader, _) = listener.accept()?;
        reader.set_read_timeout(Some(std::time::Duration::from_secs(3)))?;
        let mut impossible_count = base.clone();
        impossible_count[41..45].copy_from_slice(&1u32.to_be_bytes());
        let mut incomplete_field = impossible_count.clone();
        incomplete_field.extend_from_slice(&2u64.to_be_bytes());
        incomplete_field.push(2); // Delete
        incomplete_field.extend_from_slice(&1024u32.to_be_bytes());
        let mut trailing = base;
        trailing.push(0);
        for payload in [impossible_count, incomplete_field, trailing] {
            writer.write_all(&frame_length(payload.len())?)?;
            writer.write_all(&payload)?;
            write_frame(&mut writer, &next)?;
            assert_eq!(
                read_frame(&mut reader).unwrap_err().kind(),
                io::ErrorKind::InvalidData
            );
            assert_eq!(read_frame(&mut reader)?, next);
        }
        Ok(())
    }

    #[test]
    fn append_frame_round_trips_all_commands_across_short_writes() -> io::Result<()> {
        struct ShortWriter(Vec<u8>);

        impl Write for ShortWriter {
            fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
                let count = bytes.len().min(257);
                self.0.extend_from_slice(&bytes[..count]);
                Ok(count)
            }

            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        let request = ClientSequence {
            client_id: u128::MAX - 17,
            sequence: 27,
        };
        let entries: Vec<_> = [
            Command::Noop,
            Command::Put(b"large".to_vec(), vec![9; MAX_COALESCED_APPEND_BYTES + 1]),
            Command::Delete(b"old".to_vec()),
            Command::Sequenced(request, Mutation::Put(b"new".to_vec(), b"value".to_vec())),
            Command::Sequenced(request, Mutation::Delete(b"stale".to_vec())),
            Command::Configuration {
                voters: Voters::new(vec![1, 2, 3])?,
                outgoing: Some(Voters::new(vec![1, 2, 4])?),
            },
        ]
        .into_iter()
        .map(|command| LogEntry { term: 5, command })
        .collect();
        let mut output = ShortWriter(Vec::new());
        write_append_frame(&mut output, [5, 2, 11, 4, 10], &entries)?;
        let bytes = output.0;
        assert_eq!(bytes[..4], frame_length(bytes.len() - 4)?);
        assert_eq!(
            decode_message(&bytes[4..])?,
            Message::AppendEntries {
                term: 5,
                leader_id: 2,
                previous_index: 11,
                previous_term: 4,
                leader_commit: 10,
                entries,
            },
        );
        Ok(())
    }

    #[test]
    fn append_frame_rejects_oversize_before_writing_and_discards_failed_buffer() {
        #[derive(Default)]
        struct BrokenWriter(usize);

        impl Write for BrokenWriter {
            fn write(&mut self, _bytes: &[u8]) -> io::Result<usize> {
                self.0 += 1;
                Err(io::ErrorKind::BrokenPipe.into())
            }

            fn flush(&mut self) -> io::Result<()> {
                Ok(())
            }
        }

        let mut writer = BrokenWriter::default();
        let oversized = [LogEntry {
            term: 1,
            command: Command::Put(b"k".to_vec(), vec![0; MAX_FRAME_BYTES]),
        }];
        let error = write_append_frame(&mut writer, [1, 2, 0, 0, 0], &oversized).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidInput);
        assert_eq!(writer.0, 0);

        let streamed = [LogEntry {
            term: 1,
            command: Command::Put(b"k".to_vec(), vec![0; MAX_COALESCED_APPEND_BYTES + 1]),
        }];
        let error = write_append_frame(&mut writer, [1, 2, 0, 0, 0], &streamed).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::BrokenPipe);
        assert_eq!(writer.0, 1);
    }
}
