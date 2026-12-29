use std::fmt;
use std::fs::{self, File};
use std::io;
use std::path::Path;
use std::sync::Arc;

use super::StateDecoder;
use crate::storage::codec::{crc32, invalid};

const BOOTSTRAP_MAGIC: &[u8; 8] = b"P3BOOT01";
const MAX_VOTERS: usize = 1024;
pub(super) const MAX_CONFIGURATION_BYTES: usize = 9 + 2 * 8 * MAX_VOTERS;

#[derive(Clone, Debug, PartialEq, Eq)]
pub struct Voters(Arc<[u64]>);

impl Voters {
    pub fn new(mut ids: Vec<u64>) -> io::Result<Self> {
        ids.sort_unstable();
        Self::from_sorted(ids)
    }

    fn from_sorted(ids: Vec<u64>) -> io::Result<Self> {
        if ids.is_empty()
            || ids.len() > MAX_VOTERS
            || ids.last() == Some(&u64::MAX)
            || ids.windows(2).any(|pair| pair[0] >= pair[1])
        {
            return Err(invalid(
                "voter IDs must be unique and non-reserved, with 1 to 1024 voters",
            ));
        }
        Ok(Self(ids.into()))
    }

    pub(super) fn contains(&self, id: u64) -> bool {
        self.0.binary_search(&id).is_ok()
    }

    pub(super) fn ids(&self) -> &[u64] {
        &self.0
    }

    fn has_quorum(&self, mut present: impl FnMut(u64) -> bool) -> bool {
        let required = self.0.len() / 2 + 1;
        self.0
            .iter()
            .copied()
            .filter(|id| present(*id))
            .take(required)
            .count()
            == required
    }

    fn quorum_index(&self, mut matched: impl FnMut(u64) -> u64) -> u64 {
        let len = self.0.len();
        let mut inline = [0; 8];
        let mut extra;
        let indices = if len <= inline.len() {
            &mut inline[..len]
        } else {
            extra = vec![0; len];
            extra.as_mut_slice()
        };
        for (index, &id) in indices.iter_mut().zip(self.ids()) {
            *index = matched(id);
        }
        let required = len / 2 + 1;
        *indices.select_nth_unstable(len - required).1
    }

    pub(super) fn encode(&self, bytes: &mut Vec<u8>) {
        bytes.extend_from_slice(&(self.0.len() as u32).to_be_bytes());
        for id in self.ids() {
            bytes.extend_from_slice(&id.to_be_bytes());
        }
    }

    pub(super) fn decode(decoder: &mut StateDecoder<'_>) -> io::Result<Self> {
        let count = decoder.u32()? as usize;
        if !(1..=MAX_VOTERS).contains(&count) {
            return Err(invalid("voter count is out of range"));
        }
        let ids = decoder
            .take(count * 8)?
            .chunks_exact(8)
            .map(|bytes| u64::from_be_bytes(bytes.try_into().unwrap()))
            .collect();
        Self::from_sorted(ids)
    }
}

pub(crate) fn configuration_size(voters: &Voters, outgoing: Option<&Voters>) -> usize {
    5 + voters.ids().len() * 8 + outgoing.map_or(0, |old| 4 + old.ids().len() * 8)
}

pub(crate) fn encode_configuration(voters: &Voters, outgoing: Option<&Voters>) -> Vec<u8> {
    let mut bytes = Vec::with_capacity(configuration_size(voters, outgoing));
    voters.encode(&mut bytes);
    bytes.push(u8::from(outgoing.is_some()));
    if let Some(old) = outgoing {
        old.encode(&mut bytes);
    }
    bytes
}

pub(crate) fn decode_configuration(bytes: &[u8]) -> io::Result<(Voters, Option<Voters>)> {
    let mut decoder = StateDecoder { bytes, position: 0 };
    let voters = Voters::decode(&mut decoder)?;
    let outgoing = match decoder.u8()? {
        0 => None,
        1 => Some(Voters::decode(&mut decoder)?),
        _ => return Err(invalid("invalid joint configuration marker")),
    };
    if decoder.position != bytes.len() || outgoing.as_ref() == Some(&voters) {
        return Err(invalid("invalid Raft voter configuration"));
    }
    Ok((voters, outgoing))
}

impl fmt::Display for Voters {
    fn fmt(&self, out: &mut fmt::Formatter<'_>) -> fmt::Result {
        for (index, id) in self.ids().iter().enumerate() {
            if index > 0 {
                out.write_str(",")?;
            }
            write!(out, "{id}")?;
        }
        Ok(())
    }
}

#[derive(Clone, Debug, PartialEq, Eq)]
pub(super) struct Membership {
    pub index: u64,
    pub voters: Voters,
    pub outgoing: Option<Voters>,
}

impl Membership {
    pub(super) fn stable(index: u64, voters: Voters) -> Self {
        Self {
            index,
            voters,
            outgoing: None,
        }
    }

    pub(super) fn contains(&self, id: u64) -> bool {
        self.voters.contains(id)
            || self
                .outgoing
                .as_ref()
                .is_some_and(|voters| voters.contains(id))
    }

    pub(super) fn has_quorum(&self, mut present: impl FnMut(u64) -> bool) -> bool {
        self.voters.has_quorum(&mut present)
            && self
                .outgoing
                .as_ref()
                .is_none_or(|voters| voters.has_quorum(present))
    }

    pub(super) fn quorum_index(&self, mut matched: impl FnMut(u64) -> u64) -> u64 {
        let incoming = self.voters.quorum_index(&mut matched);
        self.outgoing
            .as_ref()
            .map_or(incoming, |old| incoming.min(old.quorum_index(matched)))
    }
}

pub(super) fn check_addresses(
    voters: &Voters,
    outgoing: Option<&Voters>,
    mut known: impl FnMut(u64) -> bool,
) -> io::Result<()> {
    if voters
        .ids()
        .iter()
        .chain(outgoing.into_iter().flat_map(Voters::ids))
        .all(|&id| known(id))
    {
        Ok(())
    } else {
        Err(invalid("a Raft voter has no configured address"))
    }
}

pub(super) fn load_or_create_bootstrap(
    directory: &Path,
    supplied: Option<Voters>,
    default: impl FnOnce() -> io::Result<Voters>,
) -> io::Result<Voters> {
    let path = directory.join("raft.bootstrap");
    match File::open(&path) {
        Ok(mut file) => {
            use std::io::Read;
            let max_bytes = 8 + 4 + 8 * MAX_VOTERS + 4;
            let mut bytes = Vec::new();
            (&mut file)
                .take((max_bytes + 1) as u64)
                .read_to_end(&mut bytes)?;
            if bytes.len() < 16 || bytes.len() > max_bytes || &bytes[..8] != BOOTSTRAP_MAGIC {
                return Err(invalid("invalid Raft bootstrap configuration"));
            }
            let end = bytes.len() - 4;
            if crc32(&bytes[..end]) != u32::from_be_bytes(bytes[end..].try_into().unwrap()) {
                return Err(invalid("Raft bootstrap checksum mismatch"));
            }
            let mut decoder = StateDecoder {
                bytes: &bytes[..end],
                position: 8,
            };
            let voters = Voters::decode(&mut decoder)?;
            if decoder.position != end
                || supplied
                    .as_ref()
                    .is_some_and(|requested| *requested != voters)
            {
                return Err(invalid(
                    "Raft bootstrap voters differ from the stored configuration",
                ));
            }
            Ok(voters)
        }
        Err(error) if error.kind() == io::ErrorKind::NotFound => {
            let voters = match supplied {
                Some(voters) => voters,
                None => default()?,
            };
            let mut bytes = BOOTSTRAP_MAGIC.to_vec();
            voters.encode(&mut bytes);
            bytes.extend_from_slice(&crc32(&bytes).to_be_bytes());
            let temp = directory.join("raft.bootstrap.tmp");
            fs::write(&temp, bytes)?;
            File::open(&temp)?.sync_all()?;
            fs::rename(&temp, path)?;
            File::open(directory)?.sync_all()?;
            Ok(voters)
        }
        Err(error) => Err(error),
    }
}
