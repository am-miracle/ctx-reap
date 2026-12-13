use std::collections::HashSet;
use std::fmt;

use sha2::{Digest as _, Sha256};

use super::{Digest, Override, Owner, StoreError};

const REF_ID_LEN: usize = 16;

/// opaque reference to an archived output, scoped to its owner
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct RefId(pub [u8; REF_ID_LEN]);

impl RefId {
    /// derived from the source rather than the tool-call ID, which can recur across
    /// branches, sessions and replays
    pub fn derive(owner: &Owner, exchange: &Digest, position: usize, content: &str) -> Self {
        let content: [u8; 32] = Sha256::new()
            .chain_update(b"ctx-reap content v1\0")
            .chain_update(content)
            .finalize()
            .into();
        let digest = Sha256::new()
            .chain_update(b"ctx-reap ref v1\0")
            .chain_update(owner.0.0)
            .chain_update(exchange.0)
            .chain_update((position as u64).to_le_bytes())
            .chain_update(content)
            .finalize();
        let mut id = [0; REF_ID_LEN];
        id.copy_from_slice(&digest[..REF_ID_LEN]);
        Self(id)
    }

    pub fn parse(text: &str) -> Option<Self> {
        if text.len() != REF_ID_LEN * 2 {
            return None;
        }
        let mut id = [0; REF_ID_LEN];
        let (pairs, _) = text.as_bytes().as_chunks::<2>();
        for (byte, pair) in id.iter_mut().zip(pairs) {
            *byte = u8::from_str_radix(std::str::from_utf8(pair).ok()?, 16).ok()?;
        }
        Some(Self(id))
    }
}

impl fmt::Display for RefId {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        self.0.iter().try_for_each(|byte| write!(f, "{byte:02x}"))
    }
}

/// the exact original output an override's receipt replaces
#[derive(Clone, Debug, PartialEq)]
pub struct ArchiveEntry {
    pub ref_id: RefId,
    pub content: String,
}

/// what a branch can read back for a reference
#[derive(Clone, Debug, PartialEq)]
pub enum Recall {
    Original(String),
    /// purged, never archived, or outside the owner and branch
    Unavailable,
}

impl Recall {
    pub const UNAVAILABLE: &str =
        "[ctx-reap: this archived output is unavailable. Repeat the tool call if you need it.]";

    pub fn into_text(self) -> String {
        match self {
            Self::Original(content) => content,
            Self::Unavailable => Self::UNAVAILABLE.to_owned(),
        }
    }
}

/// digests of every history prefix; the entry at a call's position identifies its exchange
pub fn exchange_digests(chain: &[Digest]) -> Vec<Digest> {
    let mut previous = [0; 32];
    chain
        .iter()
        .map(|digest| {
            previous = Sha256::new()
                .chain_update(b"ctx-reap exchange v1\0")
                .chain_update(previous)
                .chain_update(digest.0)
                .finalize()
                .into();
            Digest(previous)
        })
        .collect()
}

/// requires `archive` to hold exactly the entries `overrides` reference, for store implementations
pub fn check_archive(overrides: &[Override], archive: &[ArchiveEntry]) -> Result<(), StoreError> {
    let entries: HashSet<_> = archive.iter().map(|entry| entry.ref_id).collect();
    let mut referenced = HashSet::new();
    for o in overrides {
        if let Some(ref_id) = o.archived
            && (!entries.contains(&ref_id) || !referenced.insert(ref_id))
        {
            return Err(StoreError::InvalidOverride {
                position: o.position,
            });
        }
    }
    if referenced.len() != archive.len() {
        return Err(StoreError::InvalidArchive);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn ref_id_depends_on_owner_exchange_position_and_content() {
        let owner = Owner(Digest([1; 32]));
        let exchange = Digest([2; 32]);
        let id = RefId::derive(&owner, &exchange, 3, "output");

        assert_eq!(id, RefId::derive(&owner, &exchange, 3, "output"));
        for other in [
            RefId::derive(&Owner(Digest([9; 32])), &exchange, 3, "output"),
            RefId::derive(&owner, &Digest([9; 32]), 3, "output"),
            RefId::derive(&owner, &exchange, 4, "output"),
            RefId::derive(&owner, &exchange, 3, "output!"),
        ] {
            assert_ne!(id, other);
        }
    }

    #[test]
    fn ref_id_round_trips_through_text() {
        let id = RefId::derive(&Owner(Digest([1; 32])), &Digest([2; 32]), 0, "x");
        let text = id.to_string();

        assert_eq!(text.len(), 32);
        assert_eq!(RefId::parse(&text), Some(id));
        assert_eq!(RefId::parse(&text[1..]), None);
        assert_eq!(RefId::parse(&"zz".repeat(16)), None);
    }

    #[test]
    fn exchange_digests_cover_the_whole_prefix() {
        let a = exchange_digests(&[Digest([1; 32]), Digest([2; 32])]);
        let b = exchange_digests(&[Digest([3; 32]), Digest([2; 32])]);

        assert_ne!(a[1], b[1]);
        assert_eq!(exchange_digests(&[Digest([1; 32])])[0], a[0]);
    }
}
