use std::collections::HashMap;
use std::io;
use std::sync::{Mutex, PoisonError};
use std::time::SystemTime;

use serde_json::Value;

use super::{
    Advance, AdvanceInput, AdvancePolicy, ArchiveEntry, Boundary, Branch, BranchId, Digest, Epoch,
    Expired, NewBranch, Override, Owner, ProjectionStore, Recall, RefId, StoreError, Turn,
    digest_chain, exchange_digests,
};
use crate::recall::{self, RecallLimits};
use crate::{Policy, Protocol, closed_exchanges, compactable_output, receipt, with_receipt};

#[derive(Clone, Copy, Debug)]
pub struct EpochRequest<'a> {
    pub owner: Owner,
    pub protocol: Protocol,
    pub items: &'a [Value],
    pub definitions: Digest,
    /// estimated tokens of the request outside `items`, such as instructions and tools
    pub overhead_tokens: u64,
    /// epoch named by `x-ctx-reap-advance`
    pub requested: Option<Epoch>,
    pub now: SystemTime,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Projection {
    pub branch: BranchId,
    pub epoch: Epoch,
    /// the advance committed for this request
    pub advance: Option<Advance>,
    /// why an advance the policy chose was not committed; the projection stays on
    /// the current epoch and carries no receipt for it
    pub advance_error: Option<String>,
    pub items: Vec<Value>,
    /// overrides in effect, each replacing one original item
    pub receipts: usize,
    /// turns restored in place of delivered assistant messages
    pub restored: usize,
    pub omitted_bytes: usize,
    /// local estimate of the projected request; pass it to [`Projector::calibrate`]
    /// with the provider's reported prompt tokens
    pub estimated_tokens: u64,
    /// `estimated_tokens` scaled by the branch calibration
    pub calibrated_tokens: u64,
}

/// observed ratios outside this range indicate a mismatched response, not a tokenizer
const CALIBRATION_RANGE: (f64, f64) = (0.25, 4.0);
/// weight of the newest observation in the running calibration
const CALIBRATION_WEIGHT: f64 = 0.5;

pub struct Projector<S> {
    store: S,
    compaction: Policy,
    policy: AdvancePolicy,
    archive: bool,
    // resolving, evaluating and committing must not interleave between requests,
    // or two requests could advance the same branch from the same epoch
    lock: Mutex<()>,
}

struct Candidate {
    overrides: Vec<Override>,
    archive: Vec<ArchiveEntry>,
    saved_tokens: u64,
}

impl<S: ProjectionStore> Projector<S> {
    pub fn new(store: S, compaction: Policy, policy: AdvancePolicy) -> Self {
        Self {
            store,
            compaction,
            policy,
            archive: false,
            lock: Mutex::new(()),
        }
    }

    /// archives each output a new receipt replaces, in the same commit as the receipt
    pub fn archive_outputs(mut self, archive: bool) -> Self {
        self.archive = archive;
        self
    }

    pub fn store(&self) -> &S {
        &self.store
    }

    /// deletes branches last used before `unused_since`, and the archived outputs only
    /// they referred to, without racing a request
    pub fn expire(&self, unused_since: SystemTime) -> Result<Expired, StoreError> {
        let _guard = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        self.store.expire(unused_since)
    }

    pub fn recall(
        &self,
        owner: &Owner,
        branch: BranchId,
        ref_id: &RefId,
    ) -> Result<Recall, StoreError> {
        Ok(self
            .store
            .archived(owner, branch, ref_id)?
            .map_or(Recall::Unavailable, Recall::Original))
    }

    /// folds the provider's reported prompt tokens for a request estimated at
    /// `estimated_tokens` into the branch calibration and returns the new value
    pub fn calibrate(
        &self,
        id: BranchId,
        estimated_tokens: u64,
        prompt_tokens: u64,
    ) -> Result<Option<f64>, StoreError> {
        if estimated_tokens == 0 || prompt_tokens == 0 {
            return Ok(None);
        }
        let (low, high) = CALIBRATION_RANGE;
        let observed = (prompt_tokens as f64 / estimated_tokens as f64).clamp(low, high);
        let _guard = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        let calibration = self
            .store
            .branch(id)?
            .calibration
            .map_or(observed, |current| {
                current + (observed - current) * CALIBRATION_WEIGHT
            });
        self.store.set_calibration(id, calibration)?;
        Ok(Some(calibration))
    }

    /// answers a `ctx_reap_recall` call made in the `round`th recall round of a request
    /// on `branch`, as tool result text
    pub fn answer_recall(
        &self,
        owner: &Owner,
        branch: BranchId,
        arguments: &str,
        round: usize,
        limits: &RecallLimits,
    ) -> String {
        recall::answer(arguments, round, limits, |ref_id| {
            self.recall(owner, branch, ref_id)
        })
    }

    /// records that the assistant message `delivered` stands for `messages` once the
    /// client's history holds it at `position`
    pub fn record_turn(
        &self,
        branch: BranchId,
        position: usize,
        delivered: &Value,
        messages: Vec<Value>,
    ) -> Result<(), StoreError> {
        let _guard = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        self.store.record_turn(
            branch,
            Turn {
                position,
                key: Digest::of_turn(delivered),
                messages,
            },
        )
    }

    /// commits any advance before returning, so a retried request receives the same
    /// projection; an empty history has no branch and yields `None`
    pub fn project(&self, request: &EpochRequest) -> Result<Option<Projection>, StoreError> {
        if request.items.is_empty() {
            return Ok(None);
        }
        let chain = digest_chain(request.items);
        let _guard = self.lock.lock().unwrap_or_else(PoisonError::into_inner);

        let mut branch = self.resolve(request, &chain)?;
        let ratio = branch.calibration.unwrap_or(1.0);
        let calibrate = |tokens: u64| (tokens as f64 * ratio).round() as u64;
        let mut items = apply(request.items, &branch);
        let candidates = self.candidates(request, &branch, &chain);
        let savings: Vec<u64> = candidates
            .iter()
            .map(|c| calibrate(c.saved_tokens))
            .collect();
        let advance = self.policy.evaluate(&AdvanceInput {
            epoch: branch.epoch,
            estimated_tokens: calibrate(request.overhead_tokens + estimate_tokens(&items)),
            savings: &savings,
            idle: branch.idle(request.now),
            definitions_changed: branch.definitions != request.definitions,
            requested: request.requested,
        });
        let mut advance_error = None;
        let advance = match advance {
            Some(advance) => {
                let (mut overrides, mut archive) = (Vec::new(), Vec::new());
                for candidate in candidates.into_iter().take(advance.exchanges) {
                    overrides.extend(candidate.overrides);
                    archive.extend(candidate.archive);
                }
                match self
                    .store
                    .advance(branch.id, branch.epoch, overrides, archive)
                {
                    Ok(_) => {
                        branch = self.store.branch(branch.id)?;
                        items = apply(request.items, &branch);
                        Some(advance)
                    }
                    // another process sharing the store committed first; use its projection
                    Err(StoreError::StaleEpoch { .. }) => {
                        branch = self.store.branch(branch.id)?;
                        items = apply(request.items, &branch);
                        None
                    }
                    Err(error) => {
                        advance_error = Some(error.to_string());
                        None
                    }
                }
            }
            None => None,
        };
        self.store
            .touch(branch.id, request.definitions, request.now)?;

        let receipts = override_positions(&branch.boundaries).len();
        let restored = branch
            .turns
            .iter()
            .filter(|turn| {
                request
                    .items
                    .get(turn.position)
                    .is_some_and(|item| Digest::of_turn(item) == turn.key)
            })
            .count();
        let estimated_tokens = request.overhead_tokens + estimate_tokens(&items);
        Ok(Some(Projection {
            estimated_tokens,
            calibrated_tokens: calibrate(estimated_tokens),
            branch: branch.id,
            epoch: branch.epoch,
            advance,
            advance_error,
            omitted_bytes: serialized_len(request.items).saturating_sub(serialized_len(&items)),
            items,
            receipts,
            restored,
        }))
    }

    fn resolve(&self, request: &EpochRequest, chain: &[Digest]) -> Result<Branch, StoreError> {
        let id = match self.store.longest_match(&request.owner, chain)? {
            Some(found) if found.shared == found.branch.chain.len() => {
                if found.shared == chain.len() {
                    return Ok(found.branch);
                }
                self.store
                    .extend(found.branch.id, found.shared, &chain[found.shared..])?;
                found.branch.id
            }
            Some(found) => {
                let boundaries = found
                    .branch
                    .boundaries
                    .into_iter()
                    .take_while(|b| b.overrides.iter().all(|o| o.position < found.shared))
                    .collect();
                // the provider cached the shared prefix under the parent, so the fork
                // inherits its definitions and last use for cold-prefix detection
                self.store.create(NewBranch {
                    owner: request.owner,
                    chain: chain.to_vec(),
                    boundaries,
                    turns: found
                        .branch
                        .turns
                        .into_iter()
                        .filter(|turn| turn.position < found.shared)
                        .collect(),
                    definitions: found.branch.definitions,
                    created: found.branch.last_used,
                    calibration: found.branch.calibration,
                })?
            }
            None => self.store.create(NewBranch::root(
                request.owner,
                chain.to_vec(),
                request.definitions,
                request.now,
            ))?,
        };
        let branch = self.store.branch(id)?;
        // a delivered message the history now holds confirms its turn; any other
        // message at that position means a retry replaced it
        let stale: Vec<_> = branch
            .turns
            .iter()
            .filter(|turn| {
                request
                    .items
                    .get(turn.position)
                    .is_some_and(|item| Digest::of_turn(item) != turn.key)
            })
            .map(|turn| (turn.position, turn.key))
            .collect();
        if stale.is_empty() {
            return Ok(branch);
        }
        self.store.discard_turns(id, &stale)?;
        self.store.branch(id)
    }

    fn candidates(
        &self,
        request: &EpochRequest,
        branch: &Branch,
        chain: &[Digest],
    ) -> Vec<Candidate> {
        let overridden = override_positions(&branch.boundaries);
        let exchanges = closed_exchanges(request.items, request.protocol);
        let eligible = exchanges
            .len()
            .saturating_sub(self.compaction.retain_recent_exchanges);
        let sources = if self.archive && eligible > 0 {
            exchange_digests(chain)
        } else {
            Vec::new()
        };
        exchanges[..eligible]
            .iter()
            .filter_map(|exchange| {
                let mut omitted = 0;
                let mut archive = Vec::new();
                let overrides: Vec<_> = exchange
                    .outputs
                    .iter()
                    .filter(|position| !overridden.contains_key(position))
                    .filter_map(|&position| {
                        let item = &request.items[position];
                        let output = compactable_output(item, request.protocol, self.compaction)?;
                        let archived = sources
                            .get(exchange.start)
                            .map(|source| RefId::derive(&request.owner, source, position, output));
                        let (compacted, saved) = with_receipt(
                            item,
                            request.protocol,
                            output.len(),
                            receipt(output.len(), archived.as_ref()),
                        )?;
                        if let Some(ref_id) = archived {
                            archive.push(ArchiveEntry {
                                ref_id,
                                content: output.to_owned(),
                            });
                        }
                        omitted += saved;
                        Some(Override {
                            position,
                            original: chain[position],
                            messages: vec![compacted],
                            archived,
                        })
                    })
                    .collect();
                (!overrides.is_empty()).then_some(Candidate {
                    overrides,
                    archive,
                    saved_tokens: omitted as u64 / 4,
                })
            })
            .collect()
    }
}

/// roughly four bytes of serialized JSON per token
pub fn estimate_tokens(items: &[Value]) -> u64 {
    (serialized_len(items) as u64).div_ceil(4)
}

fn override_positions(boundaries: &[Boundary]) -> HashMap<usize, &[Value]> {
    boundaries
        .iter()
        .flat_map(|boundary| &boundary.overrides)
        .map(|o| (o.position, o.messages.as_slice()))
        .collect()
}

fn apply(items: &[Value], branch: &Branch) -> Vec<Value> {
    let overrides = override_positions(&branch.boundaries);
    let turns: HashMap<_, _> = branch
        .turns
        .iter()
        .map(|turn| ((turn.position, turn.key), turn.messages.as_slice()))
        .collect();
    let mut projected = Vec::with_capacity(items.len());
    for (position, item) in items.iter().enumerate() {
        let replacement = overrides.get(&position).copied().or_else(|| {
            (!turns.is_empty())
                .then(|| turns.get(&(position, Digest::of_turn(item))).copied())
                .flatten()
        });
        match replacement {
            Some(messages) => projected.extend_from_slice(messages),
            None => projected.push(item.clone()),
        }
    }
    projected
}

fn serialized_len(items: &[Value]) -> usize {
    struct Count(usize);
    impl io::Write for Count {
        fn write(&mut self, bytes: &[u8]) -> io::Result<usize> {
            self.0 += bytes.len();
            Ok(bytes.len())
        }
        fn flush(&mut self) -> io::Result<()> {
            Ok(())
        }
    }

    let mut count = Count(0);
    for item in items {
        serde_json::to_writer(&mut count, item).expect("counting cannot fail");
    }
    count.0
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::thread;
    use std::time::Duration;

    use serde_json::json;

    use super::*;
    use crate::projection::{MemoryProjectionStore, Trigger};

    const OWNER: Owner = Owner(Digest([1; 32]));
    const DEFINITIONS: Digest = Digest([2; 32]);

    fn projector(
        retain_recent_exchanges: usize,
        high_watermark: u64,
    ) -> Projector<MemoryProjectionStore> {
        Projector::new(
            MemoryProjectionStore::new(),
            Policy {
                min_output_bytes: 100,
                retain_recent_exchanges,
            },
            AdvancePolicy {
                high_watermark,
                low_watermark: 0,
                min_reduction: 10,
                cache_retention: Duration::from_secs(300),
            },
        )
    }

    fn history(exchanges: usize) -> Vec<Value> {
        (0..exchanges)
            .flat_map(|n| {
                let id = format!("call_{n}");
                [
                    json!({"role": "user", "content": format!("request {n}")}),
                    json!({"role": "assistant", "tool_calls": [{"id": id}]}),
                    json!({"role": "tool", "tool_call_id": id, "content": "tool result ".repeat(40)}),
                    json!({"role": "assistant", "content": format!("answer {n}")}),
                ]
            })
            .collect()
    }

    fn at(secs: u64) -> SystemTime {
        SystemTime::UNIX_EPOCH + Duration::from_secs(secs)
    }

    fn request(items: &[Value]) -> EpochRequest<'_> {
        EpochRequest {
            owner: OWNER,
            protocol: Protocol::ChatCompletions,
            items,
            definitions: DEFINITIONS,
            overhead_tokens: 0,
            requested: None,
            now: at(1_000),
        }
    }

    fn requested(items: &[Value], epoch: u64) -> EpochRequest<'_> {
        EpochRequest {
            requested: Some(Epoch(epoch)),
            ..request(items)
        }
    }

    fn project(projector: &Projector<MemoryProjectionStore>, request: EpochRequest) -> Projection {
        projector.project(&request).unwrap().unwrap()
    }

    fn is_receipt(item: &Value) -> bool {
        item["content"].as_str().unwrap().starts_with("[ctx-reap: ")
    }

    #[test]
    fn appends_within_an_epoch_without_rewriting() {
        let projector = projector(1, u64::MAX);
        let (first, second) = (history(3), history(4));

        let a = project(&projector, request(&first));
        let b = project(&projector, request(&second));

        assert_eq!((a.epoch, a.receipts, a.advance), (Epoch::ZERO, 0, None));
        assert_eq!(a.items, first);
        assert_eq!(b.branch, a.branch);
        assert_eq!(b.items, second);
    }

    #[test]
    fn explicit_advance_compacts_outside_the_retained_window_and_later_requests_append() {
        let projector = projector(1, u64::MAX);
        let (first, second) = (history(3), history(4));

        let advanced = project(&projector, requested(&first, 0));
        assert_eq!(advanced.epoch, Epoch(1));
        assert_eq!(advanced.advance.unwrap().trigger, Trigger::Request);
        assert_eq!(advanced.receipts, 2);
        assert!(is_receipt(&advanced.items[2]) && is_receipt(&advanced.items[6]));
        assert_eq!(advanced.items[10], first[10]);
        assert!(advanced.omitted_bytes > 0);

        let next = project(&projector, request(&second));
        assert_eq!(
            (next.branch, next.epoch, next.advance),
            (advanced.branch, Epoch(1), None)
        );
        assert_eq!(next.items[..first.len()], advanced.items[..]);
        assert_eq!(next.items[first.len()..], second[first.len()..]);
    }

    #[test]
    fn retry_after_advance_receives_the_same_projection() {
        let projector = projector(1, u64::MAX);
        let items = history(3);

        let first = project(&projector, requested(&items, 0));
        let retry = project(&projector, requested(&items, 0));

        assert_eq!(retry.advance, None);
        assert_eq!((retry.branch, retry.epoch), (first.branch, first.epoch));
        assert_eq!(retry.items, first.items);
    }

    #[test]
    fn stale_explicit_advance_leaves_the_branch_unchanged() {
        let projector = projector(1, u64::MAX);
        let items = history(3);

        let projection = project(&projector, requested(&items, 5));

        assert_eq!((projection.epoch, projection.advance), (Epoch::ZERO, None));
        assert_eq!(projection.items, items);
    }

    #[test]
    fn edit_forks_from_the_latest_epoch_inside_the_shared_prefix() {
        let projector = projector(1, u64::MAX);
        let items = history(3);
        let parent = project(&projector, requested(&items, 0));

        let mut late_edit = items.clone();
        late_edit[8] = json!({"role": "user", "content": "edited"});
        let late = project(&projector, request(&late_edit));
        assert_ne!(late.branch, parent.branch);
        assert_eq!((late.epoch, late.receipts), (Epoch(1), 2));
        assert_eq!(late.items[..8], parent.items[..8]);

        let mut early_edit = items.clone();
        early_edit[4] = json!({"role": "user", "content": "edited"});
        let early = project(&projector, request(&early_edit));
        assert_ne!(early.branch, parent.branch);
        assert_eq!((early.epoch, early.receipts), (Epoch::ZERO, 0));
        assert_eq!(early.items, early_edit);
    }

    #[test]
    fn pressure_advances_over_the_high_watermark() {
        let projector = projector(1, 100);

        let projection = project(&projector, request(&history(3)));

        assert_eq!(projection.advance.unwrap().trigger, Trigger::Pressure);
        assert_eq!(projection.receipts, 2);
    }

    #[test]
    fn changed_definitions_advance_once_as_a_cold_prefix() {
        let projector = projector(1, u64::MAX);
        project(&projector, request(&history(3)));
        let (soon, later) = (history(4), history(5));
        let changed = |items| EpochRequest {
            definitions: Digest([3; 32]),
            ..request(items)
        };

        let cold = project(&projector, changed(&soon));
        let warm = project(&projector, changed(&later));

        assert_eq!(cold.advance.unwrap().trigger, Trigger::ColdPrefix);
        assert_eq!(cold.epoch, Epoch(1));
        assert_eq!((warm.epoch, warm.advance), (Epoch(1), None));
    }

    #[test]
    fn idle_branch_advances_as_a_cold_prefix() {
        let projector = projector(1, u64::MAX);
        project(&projector, request(&history(3)));
        let (soon, later) = (history(4), history(5));

        let warm = project(
            &projector,
            EpochRequest {
                now: at(1_300),
                ..request(&soon)
            },
        );
        let cold = project(
            &projector,
            EpochRequest {
                now: at(1_601),
                ..request(&later)
            },
        );

        assert_eq!(warm.advance, None);
        assert_eq!(cold.advance.unwrap().trigger, Trigger::ColdPrefix);
    }

    #[test]
    fn owners_do_not_share_branches() {
        let projector = projector(1, u64::MAX);
        let items = history(3);
        let a = project(&projector, requested(&items, 0));

        let b = project(
            &projector,
            EpochRequest {
                owner: Owner(Digest([9; 32])),
                ..request(&items)
            },
        );

        assert_ne!(b.branch, a.branch);
        assert_eq!((b.epoch, b.items), (Epoch::ZERO, items));
    }

    #[test]
    fn compacts_parallel_tool_calls_together() {
        let projector = projector(0, u64::MAX);
        let output = "tool result ".repeat(40);
        let items = vec![
            json!({"role": "user", "content": "go"}),
            json!({"role": "assistant", "tool_calls": [{"id": "a"}, {"id": "b"}]}),
            json!({"role": "tool", "tool_call_id": "a", "content": output}),
            json!({"role": "tool", "tool_call_id": "b", "content": output}),
            json!({"role": "assistant", "content": "done"}),
        ];

        let projection = project(&projector, requested(&items, 0));

        assert_eq!(projection.advance.unwrap().exchanges, 1);
        assert_eq!(projection.receipts, 2);
        assert!(is_receipt(&projection.items[2]) && is_receipt(&projection.items[3]));
    }

    #[test]
    fn concurrent_requests_commit_one_advance_and_share_its_projection() {
        let projector = Arc::new(projector(1, u64::MAX));
        let items = Arc::new(history(3));

        let projections: Vec<_> = (0..8)
            .map(|_| {
                let (projector, items) = (Arc::clone(&projector), Arc::clone(&items));
                thread::spawn(move || project(&projector, requested(&items, 0)))
            })
            .collect::<Vec<_>>()
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect();

        assert_eq!(
            projections.iter().filter(|p| p.advance.is_some()).count(),
            1
        );
        assert!(
            projections
                .iter()
                .all(|p| p.items == projections[0].items && p.epoch == Epoch(1))
        );
    }

    #[test]
    fn calibration_scales_estimates_and_moves_halfway_to_each_observation() {
        let projector = projector(1, u64::MAX);
        let items = history(3);
        let first = project(
            &projector,
            EpochRequest {
                overhead_tokens: 100,
                ..request(&items)
            },
        );
        assert_eq!(first.estimated_tokens, 100 + estimate_tokens(&items));
        assert_eq!(first.calibrated_tokens, first.estimated_tokens);

        let estimated = first.estimated_tokens;
        assert_eq!(
            projector
                .calibrate(first.branch, estimated, estimated * 2)
                .unwrap(),
            Some(2.0)
        );
        assert_eq!(
            projector
                .calibrate(first.branch, estimated, estimated)
                .unwrap(),
            Some(1.5)
        );
        assert_eq!(
            projector
                .calibrate(first.branch, estimated, estimated * 100)
                .unwrap(),
            Some(2.75)
        );
        assert_eq!(projector.calibrate(first.branch, 0, 10).unwrap(), None);

        let next = project(&projector, request(&items));
        assert_eq!(
            next.calibrated_tokens,
            (next.estimated_tokens as f64 * 2.75).round() as u64
        );
    }

    #[test]
    fn calibration_can_trigger_pressure_and_forks_inherit_it() {
        let items = history(3);
        let raw = estimate_tokens(&items);
        let projector = projector(1, raw + raw / 2);
        let first = project(&projector, request(&items));
        assert_eq!(first.advance, None);

        projector.calibrate(first.branch, raw, raw * 2).unwrap();
        let mut edited = items.clone();
        edited[11] = json!({"role": "assistant", "content": "edited answer"});
        let fork = project(&projector, request(&edited));

        assert_ne!(fork.branch, first.branch);
        assert_eq!(fork.advance.unwrap().trigger, Trigger::Pressure);
        assert_eq!(
            projector.store().branch(fork.branch).unwrap().calibration,
            Some(2.0)
        );
    }

    fn ref_ids(projection: &Projection) -> Vec<RefId> {
        projection
            .items
            .iter()
            .filter_map(|item| {
                let text = item["content"].as_str()?;
                let start = text.find("ref_id ")? + "ref_id ".len();
                RefId::parse(text.get(start..start + 32)?)
            })
            .collect()
    }

    #[test]
    fn archived_receipts_name_refs_that_recall_the_exact_output() {
        let projector = projector(1, u64::MAX).archive_outputs(true);
        let mut items = history(3);
        items[2]["content"] = json!(format!("{}é\r\n🦀", "tool result ".repeat(40)));

        let first = project(&projector, requested(&items, 0));
        let refs = ref_ids(&first);
        assert_eq!(refs.len(), 2);
        assert_ne!(refs[0], refs[1]);
        for (ref_id, position) in refs.iter().zip([2, 6]) {
            assert_eq!(
                projector.recall(&OWNER, first.branch, ref_id).unwrap(),
                Recall::Original(items[position]["content"].as_str().unwrap().to_owned())
            );
        }

        let retry = project(&projector, requested(&items, 0));
        assert_eq!((retry.advance, retry.epoch), (None, Epoch(1)));
        assert_eq!(retry.items, first.items);

        let mut early_edit = items.clone();
        early_edit[4] = json!({"role": "user", "content": "edited"});
        let fork = project(&projector, request(&early_edit));
        let other = Owner(Digest([9; 32]));
        for (owner, branch) in [(OWNER, fork.branch), (other, first.branch)] {
            assert_eq!(
                projector.recall(&owner, branch, &refs[0]).unwrap(),
                Recall::Unavailable
            );
        }
    }

    #[test]
    fn answers_recall_calls_only_within_the_owning_branch() {
        let projector = projector(1, u64::MAX).archive_outputs(true);
        let mut items = history(3);
        items[2]["content"] = json!(format!(
            "{}\nneedle one\nNeedle two",
            "tool result ".repeat(40)
        ));
        let projection = project(&projector, requested(&items, 0));
        let call = json!({"ref_id": ref_ids(&projection)[0].to_string(), "grep_pattern": "needle"})
            .to_string();
        let limits = RecallLimits::default();

        assert_eq!(
            projector.answer_recall(&OWNER, projection.branch, &call, 1, &limits),
            "[ctx-reap recall: 1 matching line]\n2: needle one\n"
        );
        assert_eq!(
            projector.answer_recall(&OWNER, BranchId(99), &call, 1, &limits),
            Recall::UNAVAILABLE
        );
    }

    #[test]
    fn restores_a_turn_once_the_history_holds_its_delivered_message() {
        let projector = projector(1, u64::MAX);
        let mut items = history(1);
        items.push(json!({"role": "user", "content": "find it"}));
        let first = project(&projector, request(&items));
        let full = json!({"role": "assistant", "tool_calls": [
            {"id": "a", "function": {"name": "shell", "arguments": "{}"}},
            {"id": "r", "function": {"name": "ctx_reap_recall", "arguments": "{}"}}
        ]});
        let internal = vec![
            full,
            json!({"role": "tool", "tool_call_id": "r", "content": "recalled"}),
        ];
        let delivered = json!({"role": "assistant", "refusal": null, "tool_calls": [
            {"id": "a", "type": "function", "function": {"name": "shell", "arguments": "{}"}}
        ]});
        projector
            .record_turn(first.branch, items.len(), &delivered, internal.clone())
            .unwrap();

        let pending = project(&projector, request(&items));
        assert_eq!(pending.items, items);

        let mut answered = items.clone();
        answered.push(json!({"role": "assistant", "tool_calls": [
            {"id": "a", "type": "function", "function": {"name": "shell", "arguments": "{}"}}
        ]}));
        answered.push(json!({"role": "tool", "tool_call_id": "a", "content": "ok"}));
        let restored = project(&projector, request(&answered));
        assert_eq!(restored.branch, first.branch);
        assert_eq!(restored.items[..items.len()], items[..]);
        assert_eq!(restored.items[items.len()..items.len() + 2], internal[..]);
        assert_eq!(restored.items[items.len() + 2], answered[items.len() + 1]);

        let mut edited = answered.clone();
        edited[items.len() + 1]["content"] = json!("changed");
        let fork = project(&projector, request(&edited));
        assert_ne!(fork.branch, first.branch);
        assert_eq!(fork.items[items.len()..items.len() + 2], internal[..]);
    }

    #[test]
    fn a_retry_that_replaces_the_delivered_message_discards_its_turn() {
        let projector = projector(1, u64::MAX);
        let items = vec![json!({"role": "user", "content": "hi"})];
        let first = project(&projector, request(&items));
        let delivered = json!({"role": "assistant", "content": "first try"});
        projector
            .record_turn(
                first.branch,
                1,
                &delivered,
                vec![json!({"role": "assistant", "content": "internal"})],
            )
            .unwrap();

        let mut retried = items.clone();
        retried.push(json!({"role": "assistant", "content": "second try"}));
        retried.push(json!({"role": "user", "content": "next"}));
        let projection = project(&projector, request(&retried));

        assert_eq!(projection.items, retried);
        assert!(
            projector
                .store()
                .branch(first.branch)
                .unwrap()
                .turns
                .is_empty()
        );
    }

    #[test]
    fn receipts_without_an_archive_carry_no_ref() {
        let projector = projector(1, u64::MAX);

        let projection = project(&projector, requested(&history(3), 0));

        assert_eq!(projection.receipts, 2);
        assert!(ref_ids(&projection).is_empty());
        assert!(
            projection.items[2]["content"]
                .as_str()
                .unwrap()
                .contains("omitted")
        );
    }

    #[test]
    fn empty_history_has_no_branch() {
        assert_eq!(projector(1, u64::MAX).project(&request(&[])).unwrap(), None);
    }
}
