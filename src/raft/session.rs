use std::collections::BTreeMap;
use std::io;

use sha2::{Digest, Sha256};

use super::{ClientSequence, Mutation};

pub(super) const MAX_SESSIONS: usize = 65_536;
pub(super) const SESSION_BYTES: usize = 16 + 8 + 8 + 32;

pub(super) type Sessions = BTreeMap<u128, Session>;

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) struct Session {
    pub sequence: u64,
    pub index: u64,
    pub digest: [u8; 32],
}

impl Session {
    pub fn resolve(&self, sequence: u64, mutation: &Mutation) -> Option<Outcome> {
        match sequence.cmp(&self.sequence) {
            std::cmp::Ordering::Less => Some(Outcome::Stale),
            std::cmp::Ordering::Equal if fingerprint(mutation) == self.digest => {
                Some(Outcome::Committed(self.index))
            }
            std::cmp::Ordering::Equal => Some(Outcome::Conflicting),
            std::cmp::Ordering::Greater => None,
        }
    }
}

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub(super) enum Outcome {
    Committed(u64),
    Stale,
    Conflicting,
    Full,
}

impl Outcome {
    pub fn result(self) -> io::Result<u64> {
        match self {
            Self::Committed(index) => Ok(index),
            Self::Stale => Err(io::Error::other("client request sequence is stale")),
            Self::Conflicting => Err(io::Error::other(
                "client request sequence was used for a different mutation",
            )),
            Self::Full => Err(io::Error::other("client session limit reached")),
        }
    }
}

#[derive(Default)]
pub(super) struct SessionChanges {
    updates: Sessions,
    new_count: usize,
}

impl SessionChanges {
    pub fn record(
        &mut self,
        sessions: &Sessions,
        request: ClientSequence,
        mutation: &Mutation,
        index: u64,
    ) -> Outcome {
        let previous = self
            .updates
            .get(&request.client_id)
            .or_else(|| sessions.get(&request.client_id));
        if let Some(previous) = previous {
            if let Some(outcome) = previous.resolve(request.sequence, mutation) {
                return outcome;
            }
        } else {
            if sessions.len() + self.new_count >= MAX_SESSIONS {
                return Outcome::Full;
            }
            self.new_count += 1;
        }
        self.updates.insert(
            request.client_id,
            Session {
                sequence: request.sequence,
                index,
                digest: fingerprint(mutation),
            },
        );
        Outcome::Committed(index)
    }

    pub fn publish(self, sessions: &mut Sessions) {
        sessions.extend(self.updates);
    }
}

fn fingerprint(mutation: &Mutation) -> [u8; 32] {
    let mut digest = Sha256::new();
    let (key, value) = match mutation {
        Mutation::Put(key, value) => (key, Some(value)),
        Mutation::Delete(key) => (key, None),
    };
    digest.update([u8::from(value.is_some())]);
    digest.update((key.len() as u64).to_be_bytes());
    digest.update(key);
    if let Some(value) = value {
        digest.update(value);
    }
    digest.finalize().into()
}
