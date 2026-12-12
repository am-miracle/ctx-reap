use std::collections::HashMap;
use std::io;
use std::sync::{Mutex, PoisonError};
use std::time::SystemTime;

use serde_json::Value;

use super::{
    Advance, AdvanceInput, AdvancePolicy, Boundary, Branch, BranchId, Digest, Epoch, NewBranch,
    Override, Owner, ProjectionStore, StoreError, digest_chain,
};
use crate::{Policy, Protocol, closed_exchanges, compacted_output};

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
    pub advance: Option<Advance>,
    pub items: Vec<Value>,
    /// overrides in effect, each replacing one original item
    pub receipts: usize,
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
    // resolving, evaluating and committing must not interleave between requests,
    // or two requests could advance the same branch from the same epoch
    lock: Mutex<()>,
}

struct Candidate {
    overrides: Vec<Override>,
    saved_tokens: u64,
}

impl<S: ProjectionStore> Projector<S> {
    pub fn new(store: S, compaction: Policy, policy: AdvancePolicy) -> Self {
        Self {
            store,
            compaction,
            policy,
            lock: Mutex::new(()),
        }
    }

    pub fn store(&self) -> &S {
        &self.store
    }

    /// deletes branches last used before `unused_since` without racing a request
    pub fn expire(&self, unused_since: SystemTime) -> Result<usize, StoreError> {
        let _guard = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        self.store.expire(unused_since)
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
        let mut items = apply(request.items, &branch.boundaries);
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
        if let Some(advance) = advance {
            let overrides = candidates
                .into_iter()
                .take(advance.exchanges)
                .flat_map(|candidate| candidate.overrides)
                .collect();
            self.store.advance(branch.id, branch.epoch, overrides)?;
            branch = self.store.branch(branch.id)?;
            items = apply(request.items, &branch.boundaries);
        }
        self.store
            .touch(branch.id, request.definitions, request.now)?;

        let receipts = override_positions(&branch.boundaries).len();
        let estimated_tokens = request.overhead_tokens + estimate_tokens(&items);
        Ok(Some(Projection {
            estimated_tokens,
            calibrated_tokens: calibrate(estimated_tokens),
            branch: branch.id,
            epoch: branch.epoch,
            advance,
            omitted_bytes: serialized_len(request.items).saturating_sub(serialized_len(&items)),
            items,
            receipts,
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
        exchanges[..eligible]
            .iter()
            .filter_map(|positions| {
                let mut omitted = 0;
                let overrides: Vec<_> = positions
                    .iter()
                    .filter(|position| !overridden.contains_key(position))
                    .filter_map(|&position| {
                        let item = &request.items[position];
                        let (compacted, saved) =
                            compacted_output(item, request.protocol, self.compaction)?;
                        omitted += saved;
                        Some(Override {
                            position,
                            original: chain[position],
                            messages: vec![compacted],
                        })
                    })
                    .collect();
                (!overrides.is_empty()).then_some(Candidate {
                    overrides,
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

fn apply(items: &[Value], boundaries: &[Boundary]) -> Vec<Value> {
    let overrides = override_positions(boundaries);
    let mut projected = Vec::with_capacity(items.len());
    for (position, item) in items.iter().enumerate() {
        match overrides.get(&position) {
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

    #[test]
    fn empty_history_has_no_branch() {
        assert_eq!(projector(1, u64::MAX).project(&request(&[])).unwrap(), None);
    }
}
