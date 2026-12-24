//! branch state for epoch-mode prompt projections

mod advance;
mod archive;
#[cfg(any(test, feature = "conformance"))]
pub mod conformance;
mod memory;
mod owner;
mod projector;
mod restore;

use std::collections::HashSet;
use std::fmt;
use std::time::{Duration, SystemTime};

use serde_json::Value;
use sha2::{Digest as _, Sha256};

use crate::Protocol;

pub use advance::{Advance, AdvanceInput, AdvancePolicy, Trigger};
pub use archive::{ArchiveEntry, Recall, RefId, check_archive, exchange_digests};
pub use memory::MemoryProjectionStore;
pub use owner::{OWNER_KEY_LEN, OwnerKey};
pub use projector::{EpochRequest, PendingAdvance, Projection, Projector, Warm, estimate_tokens};

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Digest(pub [u8; 32]);

impl Digest {
    /// object keys are hashed in sorted order, so reordering a client's keys keeps the branch
    pub fn of_message(message: &Value) -> Self {
        let mut hasher = Sha256::new();
        hasher.update(b"ctx-reap message v1\0");
        hash_value(&mut hasher, message);
        Self(hasher.finalize().into())
    }

    /// covers the request fields that precede messages in the provider's cached prefix
    pub fn of_definitions(request: &Value, protocol: Protocol) -> Self {
        let fields = match protocol {
            Protocol::ChatCompletions | Protocol::Responses => ["model", "instructions", "tools"],
            Protocol::Messages => ["model", "system", "tools"],
        };
        let mut hasher = Sha256::new();
        hasher.update(b"ctx-reap definitions v1\0");
        for field in fields {
            hash_value(&mut hasher, &request[field]);
        }
        Self(hasher.finalize().into())
    }
}

impl Digest {
    /// identifies an assistant message by its text and tool calls only, so the
    /// message a client rebuilds from a response or from stream deltas still matches
    pub fn of_turn(message: &Value) -> Self {
        let mut hasher = Sha256::new();
        hasher.update(b"ctx-reap turn v1\0");
        let mut text = String::new();
        match &message["content"] {
            Value::String(content) => text.push_str(content),
            Value::Array(parts) => parts
                .iter()
                .filter_map(|part| part["text"].as_str())
                .for_each(|part| text.push_str(part)),
            _ => {}
        }
        hash_value(&mut hasher, &Value::String(text));
        let calls: Vec<[&Value; 3]> = match message["tool_calls"].as_array() {
            Some(calls) => calls
                .iter()
                .map(|call| {
                    [
                        &call["id"],
                        &call["function"]["name"],
                        &call["function"]["arguments"],
                    ]
                })
                .collect(),
            // Messages carries its calls as tool_use blocks
            None => message["content"]
                .as_array()
                .into_iter()
                .flatten()
                .filter(|block| block["type"] == "tool_use")
                .map(|block| [&block["id"], &block["name"], &block["input"]])
                .collect(),
        };
        hasher.update((calls.len() as u64).to_le_bytes());
        for call in calls {
            for field in call {
                hash_value(&mut hasher, field);
            }
        }
        Self(hasher.finalize().into())
    }
}

pub fn digest_chain(messages: &[Value]) -> Vec<Digest> {
    messages.iter().map(Digest::of_message).collect()
}

fn hash_value(hasher: &mut Sha256, value: &Value) {
    fn tagged(hasher: &mut Sha256, tag: u8, len: usize) {
        hasher.update([tag]);
        hasher.update((len as u64).to_le_bytes());
    }
    fn text(hasher: &mut Sha256, tag: u8, data: &str) {
        tagged(hasher, tag, data.len());
        hasher.update(data);
    }

    match value {
        Value::Null => tagged(hasher, 0, 0),
        Value::Bool(b) => tagged(hasher, 1, usize::from(*b)),
        Value::Number(n) => text(hasher, 2, &n.to_string()),
        Value::String(s) => text(hasher, 3, s),
        Value::Array(items) => {
            tagged(hasher, 4, items.len());
            for item in items {
                hash_value(hasher, item);
            }
        }
        Value::Object(map) => {
            tagged(hasher, 5, map.len());
            let mut entries: Vec<_> = map.iter().collect();
            entries.sort_unstable_by_key(|(key, _)| key.as_str());
            for (key, item) in entries {
                text(hasher, 3, key);
                hash_value(hasher, item);
            }
        }
    }
}

/// derived by [`OwnerKey::owner`]
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash)]
pub struct Owner(pub Digest);

#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct BranchId(pub u64);

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq, Hash, PartialOrd, Ord)]
pub struct Epoch(pub u64);

impl Epoch {
    pub const ZERO: Self = Self(0);

    pub fn next(self) -> Self {
        Self(self.0 + 1)
    }
}

/// replaces the original message at `position` with `messages` in the projection
#[derive(Clone, Debug, PartialEq)]
pub struct Override {
    pub position: usize,
    pub original: Digest,
    pub messages: Vec<Value>,
    /// the archived original output the receipt in `messages` refers to
    pub archived: Option<RefId>,
}

/// replaces the message at `position`: a delivered assistant message with the turn the
/// provider produced, including the recall rounds the client never saw, or a user
/// message with the source it named restored; it applies only while the history
/// holds a message with `key` there
#[derive(Clone, Debug, PartialEq)]
pub struct Turn {
    pub position: usize,
    /// [`Digest::of_turn`] of the message in the history
    pub key: Digest,
    pub messages: Vec<Value>,
}

/// overrides committed when the branch entered `epoch`
#[derive(Clone, Debug, PartialEq)]
pub struct Boundary {
    pub epoch: Epoch,
    pub overrides: Vec<Override>,
    /// the branch's length when the boundary committed, or 0 if it overrode nothing;
    /// thinking blocks between its first override and this point predate the rewrite
    pub reach: usize,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Branch {
    pub id: BranchId,
    pub owner: Owner,
    pub chain: Vec<Digest>,
    pub epoch: Epoch,
    pub boundaries: Vec<Boundary>,
    /// ordered by position, then key
    pub turns: Vec<Turn>,
    pub definitions: Digest,
    pub last_used: SystemTime,
    /// provider prompt tokens per locally estimated token, once a response has reported usage
    pub calibration: Option<f64>,
}

impl Branch {
    pub fn idle(&self, now: SystemTime) -> Duration {
        now.duration_since(self.last_used).unwrap_or_default()
    }
}

/// a branch to create; a fork carries the boundaries it inherits and starts
/// in the epoch of the last one
#[derive(Clone, Debug, PartialEq)]
pub struct NewBranch {
    pub owner: Owner,
    pub chain: Vec<Digest>,
    pub boundaries: Vec<Boundary>,
    pub turns: Vec<Turn>,
    pub definitions: Digest,
    pub created: SystemTime,
    pub calibration: Option<f64>,
}

impl NewBranch {
    pub fn root(
        owner: Owner,
        chain: Vec<Digest>,
        definitions: Digest,
        created: SystemTime,
    ) -> Self {
        Self {
            owner,
            chain,
            boundaries: Vec::new(),
            turns: Vec::new(),
            definitions,
            created,
            calibration: None,
        }
    }
}

#[derive(Clone, Debug, PartialEq)]
pub struct Match {
    pub branch: Branch,
    /// length of the prefix the request shares with the branch chain
    pub shared: usize,
}

#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct Expired {
    pub branches: usize,
    pub records: usize,
}

#[derive(Debug)]
pub enum StoreError {
    UnknownBranch(BranchId),
    StaleChain { expected: usize, actual: usize },
    StaleEpoch { expected: Epoch, actual: Epoch },
    InvalidOverride { position: usize },
    InvalidBoundaries,
    InvalidArchive,
    Backend(Box<dyn std::error::Error + Send + Sync>),
}

impl fmt::Display for StoreError {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        match self {
            Self::UnknownBranch(id) => write!(f, "unknown branch {}", id.0),
            Self::StaleChain { expected, actual } => {
                write!(f, "expected chain length {expected}, found {actual}")
            }
            Self::StaleEpoch { expected, actual } => {
                write!(f, "expected epoch {}, found {}", expected.0, actual.0)
            }
            Self::InvalidOverride { position } => {
                write!(
                    f,
                    "override at position {position} does not match the chain"
                )
            }
            Self::InvalidBoundaries => {
                f.write_str("boundaries must number epochs from 1 and match the chain")
            }
            Self::InvalidArchive => f.write_str("archive entries must match the overrides"),
            Self::Backend(error) => write!(f, "projection store backend: {error}"),
        }
    }
}

impl std::error::Error for StoreError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Backend(error) => Some(error.as_ref()),
            _ => None,
        }
    }
}

/// Writes are compare-and-set against the chain length or epoch the caller
/// last read, so a request racing a committed change fails instead of
/// overwriting it.
pub trait ProjectionStore {
    /// the owner's branch sharing the longest prefix with `chain`; ties go to the
    /// shortest chain, then the oldest branch, so an exact match wins
    fn longest_match(&self, owner: &Owner, chain: &[Digest]) -> Result<Option<Match>, StoreError>;

    fn branch(&self, id: BranchId) -> Result<Branch, StoreError>;

    fn create(&self, branch: NewBranch) -> Result<BranchId, StoreError>;

    fn extend(
        &self,
        id: BranchId,
        expected_len: usize,
        digests: &[Digest],
    ) -> Result<(), StoreError>;

    /// commits `overrides` as the boundary into the next epoch together with the
    /// archive entries they reference, and returns the new epoch; archiving an
    /// entry the store already holds keeps the stored copy
    fn advance(
        &self,
        id: BranchId,
        expected: Epoch,
        overrides: Vec<Override>,
        archive: Vec<ArchiveEntry>,
    ) -> Result<Epoch, StoreError>;

    /// the archived output, if `owner` owns `branch` and one of its overrides refers to it
    fn archived(
        &self,
        owner: &Owner,
        branch: BranchId,
        ref_id: &RefId,
    ) -> Result<Option<String>, StoreError>;

    /// deletes the owner's archived output while receipts may still refer to it
    fn purge(&self, owner: &Owner, ref_id: &RefId) -> Result<bool, StoreError>;

    /// records a turn, replacing one with the same position and key
    fn record_turn(&self, id: BranchId, turn: Turn) -> Result<(), StoreError>;

    /// deletes the turns at these positions with these keys
    fn discard_turns(&self, id: BranchId, turns: &[(usize, Digest)]) -> Result<(), StoreError>;

    /// records the definitions and time of the latest request on the branch
    fn touch(&self, id: BranchId, definitions: Digest, at: SystemTime) -> Result<(), StoreError>;

    fn set_calibration(&self, id: BranchId, calibration: f64) -> Result<(), StoreError>;

    /// deletes branches last used before `unused_since`, then archived outputs no
    /// remaining override refers to
    fn expire(&self, unused_since: SystemTime) -> Result<Expired, StoreError>;
}

impl<S: ProjectionStore + ?Sized> ProjectionStore for Box<S> {
    fn longest_match(&self, owner: &Owner, chain: &[Digest]) -> Result<Option<Match>, StoreError> {
        (**self).longest_match(owner, chain)
    }

    fn branch(&self, id: BranchId) -> Result<Branch, StoreError> {
        (**self).branch(id)
    }

    fn create(&self, branch: NewBranch) -> Result<BranchId, StoreError> {
        (**self).create(branch)
    }

    fn extend(
        &self,
        id: BranchId,
        expected_len: usize,
        digests: &[Digest],
    ) -> Result<(), StoreError> {
        (**self).extend(id, expected_len, digests)
    }

    fn advance(
        &self,
        id: BranchId,
        expected: Epoch,
        overrides: Vec<Override>,
        archive: Vec<ArchiveEntry>,
    ) -> Result<Epoch, StoreError> {
        (**self).advance(id, expected, overrides, archive)
    }

    fn archived(
        &self,
        owner: &Owner,
        branch: BranchId,
        ref_id: &RefId,
    ) -> Result<Option<String>, StoreError> {
        (**self).archived(owner, branch, ref_id)
    }

    fn purge(&self, owner: &Owner, ref_id: &RefId) -> Result<bool, StoreError> {
        (**self).purge(owner, ref_id)
    }

    fn record_turn(&self, id: BranchId, turn: Turn) -> Result<(), StoreError> {
        (**self).record_turn(id, turn)
    }

    fn discard_turns(&self, id: BranchId, turns: &[(usize, Digest)]) -> Result<(), StoreError> {
        (**self).discard_turns(id, turns)
    }

    fn touch(&self, id: BranchId, definitions: Digest, at: SystemTime) -> Result<(), StoreError> {
        (**self).touch(id, definitions, at)
    }

    fn set_calibration(&self, id: BranchId, calibration: f64) -> Result<(), StoreError> {
        (**self).set_calibration(id, calibration)
    }

    fn expire(&self, unused_since: SystemTime) -> Result<Expired, StoreError> {
        (**self).expire(unused_since)
    }
}

/// rejects overrides that miss `chain` or repeat a position, for store implementations
pub fn check_overrides(chain: &[Digest], overrides: &[Override]) -> Result<(), StoreError> {
    let mut seen = HashSet::new();
    for o in overrides {
        if chain.get(o.position) != Some(&o.original) || !seen.insert(o.position) {
            return Err(StoreError::InvalidOverride {
                position: o.position,
            });
        }
    }
    Ok(())
}

/// the epoch a new branch starts in, if its boundaries are consistent
pub fn check_boundaries(branch: &NewBranch) -> Result<Epoch, StoreError> {
    let mut epoch = Epoch::ZERO;
    for boundary in &branch.boundaries {
        epoch = epoch.next();
        if boundary.epoch != epoch || check_overrides(&branch.chain, &boundary.overrides).is_err() {
            return Err(StoreError::InvalidBoundaries);
        }
    }
    Ok(epoch)
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    #[test]
    fn message_digest_ignores_key_order_but_not_content() {
        let message: Value =
            serde_json::from_str(r#"{"role": "tool", "tool_call_id": "a", "content": "x"}"#)
                .unwrap();
        let reordered: Value =
            serde_json::from_str(r#"{"content": "x", "tool_call_id": "a", "role": "tool"}"#)
                .unwrap();

        assert_eq!(Digest::of_message(&message), Digest::of_message(&reordered));
        for different in [
            json!({"role": "tool", "tool_call_id": "a", "content": "y"}),
            json!({"role": "tool", "tool_call_id": "a", "content": ["x"]}),
            json!({"role": "tool", "tool_call_id": "a", "content": "x", "name": null}),
        ] {
            assert_ne!(Digest::of_message(&message), Digest::of_message(&different));
        }
    }

    #[test]
    fn message_digest_keeps_number_text_and_string_boundaries() {
        let precise = |text| Digest::of_message(&serde_json::from_str(text).unwrap());

        assert_ne!(precise(r#"{"n": 1.0}"#), precise(r#"{"n": 1}"#));
        assert_ne!(
            Digest::of_message(&json!(["ab", "c"])),
            Digest::of_message(&json!(["a", "bc"]))
        );
    }

    #[test]
    fn definitions_digest_covers_model_instructions_and_tools_only() {
        let request = json!({"model": "m", "tools": [{"type": "function"}], "messages": [1]});
        let digest = Digest::of_definitions(&request, Protocol::Responses);

        assert_eq!(
            digest,
            Digest::of_definitions(
                &json!({"model": "m", "tools": [{"type": "function"}], "stream": true}),
                Protocol::Responses
            )
        );
        assert_ne!(
            digest,
            Digest::of_definitions(
                &json!({"model": "n", "tools": [{"type": "function"}]}),
                Protocol::Responses
            )
        );
        assert_ne!(
            digest,
            Digest::of_definitions(&json!({"model": "m", "tools": []}), Protocol::Responses)
        );
        assert_ne!(
            digest,
            Digest::of_definitions(
                &json!({"model": "m", "tools": [{"type": "function"}], "instructions": "i"}),
                Protocol::Responses
            )
        );
        assert_ne!(digest, Digest::of_message(&request));
    }

    #[test]
    fn messages_definitions_digest_covers_the_system_prompt() {
        let request = json!({"model": "m", "system": "s", "tools": [], "messages": [1]});
        let digest = Digest::of_definitions(&request, Protocol::Messages);

        assert_eq!(
            digest,
            Digest::of_definitions(
                &json!({"model": "m", "system": "s", "tools": [], "max_tokens": 9}),
                Protocol::Messages
            )
        );
        assert_ne!(
            digest,
            Digest::of_definitions(
                &json!({"model": "m", "system": "t", "tools": []}),
                Protocol::Messages
            )
        );
    }

    #[test]
    fn messages_turn_digest_covers_tool_use_blocks_but_not_thinking() {
        let delivered = json!({"role": "assistant", "content": [
            {"type": "thinking", "thinking": "hm", "signature": "a"},
            {"type": "text", "text": "Let me check."},
            {"type": "tool_use", "id": "t", "name": "shell", "input": {"command": "ls", "cwd": "/"}},
        ]});
        let rebuilt = json!({"role": "assistant", "content": [
            {"type": "text", "text": "Let me "},
            {"type": "text", "text": "check."},
            {"type": "tool_use", "id": "t", "name": "shell", "input": {"cwd": "/", "command": "ls"}},
        ]});
        let other_input = json!({"role": "assistant", "content": [
            {"type": "text", "text": "Let me check."},
            {"type": "tool_use", "id": "t", "name": "shell", "input": {"command": "pwd", "cwd": "/"}},
        ]});

        assert_eq!(Digest::of_turn(&delivered), Digest::of_turn(&rebuilt));
        assert_ne!(Digest::of_turn(&delivered), Digest::of_turn(&other_input));
    }

    #[test]
    fn turn_digest_ignores_fields_clients_drop_or_rebuild() {
        let delivered = json!({
            "role": "assistant",
            "content": "Let me check.",
            "refusal": null,
            "annotations": [],
            "tool_calls": [{"id": "a", "type": "function", "function": {"name": "shell", "arguments": "{}"}}]
        });
        let rebuilt = json!({
            "role": "assistant",
            "content": [{"type": "text", "text": "Let me "}, {"type": "text", "text": "check."}],
            "tool_calls": [{"id": "a", "function": {"arguments": "{}", "name": "shell"}}]
        });

        assert_eq!(Digest::of_turn(&delivered), Digest::of_turn(&rebuilt));
        for changed in [
            json!({"content": "Let me check!", "tool_calls": rebuilt["tool_calls"]}),
            json!({"content": "Let me check."}),
            json!({"content": "Let me check.", "tool_calls": [{"id": "b", "function": {"name": "shell", "arguments": "{}"}}]}),
        ] {
            assert_ne!(Digest::of_turn(&delivered), Digest::of_turn(&changed));
        }
    }
}
