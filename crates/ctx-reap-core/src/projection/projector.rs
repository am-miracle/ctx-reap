use std::collections::{HashMap, HashSet};
use std::io;
use std::ops::Range;
use std::sync::{Mutex, PoisonError};
use std::time::SystemTime;

use serde_json::Value;

use super::{
    Advance, AdvanceInput, AdvancePolicy, ArchiveEntry, Boundary, Branch, BranchId, Digest, Epoch,
    Expired, NewBranch, Override, Owner, ProjectionStore, Recall, RefId, StoreError, Trigger, Turn,
    digest_chain, exchange_digests, restore,
};
use crate::outline::{OutlineLimits, SourceLanguage, outline, source_path};
use crate::recall::{self, RecallLimits};
use crate::{
    Policy, Protocol, call_arguments, closed_exchanges, compactable_output, messages,
    outline_receipt, receipt, summary_receipt, with_receipt,
};
use ctx_reap_summarizer::{SummaryLimits, summarize};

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
    /// the request carries the proxy's recall tool, so new archived receipts may name it
    pub offers_recall: bool,
}

#[derive(Clone, Debug, PartialEq)]
pub struct Projection {
    pub branch: BranchId,
    pub epoch: Epoch,
    /// the advance committed for this request, or held back in `warm`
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
    /// a pressure advance held back so `items` keep the cached prefix
    pub warm: Option<Warm>,
    /// archived sources restored into this request's new user message
    pub restored_sources: usize,
    /// projected messages per request item, which joins split Messages items back
    pub(crate) spans: Vec<usize>,
    /// summaries among the receipts this request's advance committed; a deferred
    /// advance carries its own in [`PendingAdvance::summaries`]
    pub summaries: usize,
}

/// a deferred pressure advance: once the response to the cached projection succeeds,
/// [`Projector::commit`] it, then send `items` so the new prefix is cached before the
/// next request needs it. Dropping it leaves the branch on the cached projection.
#[derive(Clone, Debug, PartialEq)]
pub struct Warm {
    pub items: Vec<Value>,
    pub pending: PendingAdvance,
}

#[derive(Clone, Debug, PartialEq)]
pub struct PendingAdvance {
    branch: BranchId,
    from: Epoch,
    overrides: Vec<Override>,
    archive: Vec<ArchiveEntry>,
    summaries: usize,
}

impl PendingAdvance {
    pub fn summaries(&self) -> usize {
        self.summaries
    }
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
    outline: Option<OutlineLimits>,
    summarize: bool,
    warm: bool,
    restore_tokens: Option<usize>,
    // resolving, evaluating and committing must not interleave between requests,
    // or two requests could advance the same branch from the same epoch
    lock: Mutex<()>,
}

/// an archived source read whose path the new user message names
struct NamedSource<'a> {
    /// byte offset of the path in the user message, which orders the restorations
    mention: usize,
    /// history position of the archived read; the newest read of a path wins
    position: usize,
    language: SourceLanguage,
    path: String,
    ref_id: &'a RefId,
}

/// declared in the order they are kept when the budget runs short
#[derive(Clone, Copy, PartialEq, Eq, PartialOrd, Ord)]
enum Detail {
    Outline,
    Summary,
}

/// an override whose receipt was replaced by an outline or summary
struct Detailed {
    index: usize,
    extra_bytes: u64,
    receipt: Vec<Value>,
    detail: Detail,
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
            outline: None,
            summarize: false,
            warm: false,
            restore_tokens: None,
            lock: Mutex::new(()),
        }
    }

    /// archives each output a new receipt replaces, in the same commit as the receipt
    pub fn archive_outputs(mut self, archive: bool) -> Self {
        self.archive = archive;
        self
    }

    /// replaces archived outputs that are clearly Python, TypeScript or Rust source
    /// with an outline instead of a bare receipt
    pub fn outline_sources(mut self, limits: Option<OutlineLimits>) -> Self {
        self.outline = limits;
        self
    }

    /// replaces archived outputs that get no outline with a summary of their exact
    /// first, last and failure lines
    pub fn summarize_outputs(mut self, summarize: bool) -> Self {
        self.summarize = summarize;
        self
    }

    /// forwards a pressure advance's request on the previous projection and holds the
    /// advance in [`Projection::warm`] until the caller commits it, unless the estimate
    /// is past the policy's ceiling
    pub fn warm_advances(mut self, warm: bool) -> Self {
        self.warm = warm;
        self
    }

    /// appends archived source that a new user message names by path to that message,
    /// within `budget_tokens`, and keeps it there for the rest of the branch
    pub fn restore_named_sources(mut self, budget_tokens: Option<usize>) -> Self {
        self.restore_tokens = budget_tokens;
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

    /// commits a deferred advance; a stale epoch means another request advanced the
    /// branch first, and the pending advance is dropped
    pub fn commit(&self, pending: PendingAdvance) -> Result<Epoch, StoreError> {
        let _guard = self.lock.lock().unwrap_or_else(PoisonError::into_inner);
        self.store.advance(
            pending.branch,
            pending.from,
            pending.overrides,
            pending.archive,
        )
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
    ) -> recall::Answer {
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
        if request.protocol != Protocol::Messages {
            return self.project_items(request);
        }
        let (items, layout) = messages::split(request.items);
        let Some(mut projection) = self.project_items(&EpochRequest {
            items: &items,
            ..*request
        })?
        else {
            return Ok(None);
        };
        let spans = std::mem::take(&mut projection.spans);
        let Some(joined) = messages::join(projection.items, &spans, &layout) else {
            return Ok(None);
        };
        projection.items = joined;
        // a warm advance only adds overrides, each of one message, so the spans match
        if let Some(warm) = projection.warm.as_mut() {
            let Some(joined) = messages::join(std::mem::take(&mut warm.items), &spans, &layout)
            else {
                return Ok(None);
            };
            warm.items = joined;
        }
        Ok(Some(projection))
    }

    fn project_items(&self, request: &EpochRequest) -> Result<Option<Projection>, StoreError> {
        if request.items.is_empty() {
            return Ok(None);
        }
        let chain = digest_chain(request.items);
        let _guard = self.lock.lock().unwrap_or_else(PoisonError::into_inner);

        let (mut branch, seen) = self.resolve(request, &chain)?;
        let ratio = branch.calibration.unwrap_or(1.0);
        let calibrate = |tokens: u64| (tokens as f64 * ratio).round() as u64;
        let (mut items, mut spans) = apply(request.items, &branch);
        let candidates = self.candidates(request, &branch, &chain);
        let savings: Vec<u64> = candidates
            .iter()
            .map(|c| calibrate(c.saved_tokens))
            .collect();
        let estimated = calibrate(request.overhead_tokens + estimate_tokens(&items));
        // nothing from the oldest candidate on is overridden yet, so the projection
        // carries those original items unchanged
        let unchanged_tokens = candidates
            .first()
            .and_then(|c| c.overrides.first())
            .map_or(0, |o| {
                estimated.saturating_sub(calibrate(estimate_tokens(&request.items[o.position..])))
            });
        let input = AdvanceInput {
            epoch: branch.epoch,
            estimated_tokens: estimated,
            savings: &savings,
            unchanged_tokens,
            idle: branch.idle(request.now),
            definitions_changed: branch.definitions != request.definitions,
            requested: request.requested,
        };
        let advance = self.policy.evaluate(&input);
        let mut advance_error = None;
        let mut deferred = None;
        let mut summaries = 0;
        let mut epoch = branch.epoch;
        let advance = match advance {
            Some(mut advance) => {
                let (mut overrides, mut archive) = (Vec::new(), Vec::new());
                for candidate in candidates.into_iter().take(advance.exchanges) {
                    overrides.extend(candidate.overrides);
                    archive.extend(candidate.archive);
                }
                // parsing waits for a boundary, so requests within an epoch never pay for it
                if self.outline.is_some() || self.summarize {
                    // the policy chose this advance for what plain receipts save; outlines
                    // and summaries must not leave it short of the reduction it was meant to make
                    let required = self.policy.required_savings(&input, &advance);
                    let (cost, summarized) = self.detail_overrides(
                        request,
                        &mut overrides,
                        |bytes| calibrate(bytes.div_ceil(4)),
                        advance.saved_tokens.saturating_sub(required),
                    );
                    advance.saved_tokens -= cost;
                    summaries = summarized;
                }
                if self.warm
                    && advance.trigger == Trigger::Pressure
                    && estimated <= self.policy.ceiling()
                {
                    let mut advanced = branch.clone();
                    advanced.epoch = branch.epoch.next();
                    advanced.boundaries.push(Boundary {
                        epoch: advanced.epoch,
                        overrides: overrides.clone(),
                        reach: if overrides.is_empty() {
                            0
                        } else {
                            request.items.len()
                        },
                    });
                    epoch = advanced.epoch;
                    let pending = PendingAdvance {
                        branch: branch.id,
                        from: branch.epoch,
                        overrides,
                        archive,
                        summaries: std::mem::take(&mut summaries),
                    };
                    deferred = Some((advanced, pending));
                    Some(advance)
                } else {
                    match self
                        .store
                        .advance(branch.id, branch.epoch, overrides, archive)
                    {
                        Ok(_) => {
                            branch = self.store.branch(branch.id)?;
                            (items, spans) = apply(request.items, &branch);
                            epoch = branch.epoch;
                            Some(advance)
                        }
                        // another process sharing the store committed first; use its projection
                        Err(StoreError::StaleEpoch { .. }) => {
                            branch = self.store.branch(branch.id)?;
                            (items, spans) = apply(request.items, &branch);
                            epoch = branch.epoch;
                            summaries = 0;
                            None
                        }
                        Err(error) => {
                            advance_error = Some(error.to_string());
                            summaries = 0;
                            None
                        }
                    }
                }
            }
            None => None,
        };
        let mut warm = deferred.as_ref().map(|(advanced, pending)| Warm {
            items: apply(request.items, advanced).0,
            pending: pending.clone(),
        });
        let mut restored_sources = 0;
        if let Some(budget) = self.restore_tokens
            && !seen
            && let Some((turn, count)) = self.restoration(
                request,
                deferred.as_ref().map_or(&branch, |(advanced, _)| advanced),
                deferred.as_ref().map_or(&[][..], |(_, p)| &p.archive),
                budget,
            )?
        {
            let message = &turn.messages[0];
            let warm_items = warm.as_mut().map(|warm| &mut warm.items);
            for projected in [Some(&mut items), warm_items].into_iter().flatten() {
                *projected.last_mut().expect("the request has items") = message.clone();
            }
            self.store.record_turn(branch.id, turn)?;
            restored_sources = count;
        }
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
            epoch,
            advance,
            advance_error,
            omitted_bytes: serialized_len(request.items).saturating_sub(serialized_len(&items)),
            items,
            receipts,
            restored,
            warm,
            restored_sources,
            summaries,
            spans,
        }))
    }

    /// the turn that restores into the request's new user message the archived sources
    /// it names by path, unless the projection still holds a full copy of them;
    /// `pending` holds outputs archived by an advance not yet committed
    fn restoration(
        &self,
        request: &EpochRequest,
        branch: &Branch,
        pending: &[ArchiveEntry],
        budget_tokens: usize,
    ) -> Result<Option<(Turn, usize)>, StoreError> {
        let position = request.items.len() - 1;
        let last = &request.items[position];
        let Some(text) = restore::user_text(last, request.protocol) else {
            return Ok(None);
        };
        let key = Digest::of_turn(last);
        let path_at = |position| {
            call_arguments(request.items, request.protocol, position)
                .and_then(|arguments| source_path(&arguments))
        };
        let archived: Vec<_> = branch
            .boundaries
            .iter()
            .flat_map(|boundary| &boundary.overrides)
            .filter_map(|o| Some((o.position, o.archived.as_ref()?)))
            .collect();
        let mut named: Vec<NamedSource> = Vec::new();
        for &(position, ref_id) in &archived {
            let Some((language, path)) = path_at(position) else {
                continue;
            };
            let Some(mention) = text.find(path.trim_start_matches("./")) else {
                continue;
            };
            let source = NamedSource {
                mention,
                position,
                language,
                path,
                ref_id,
            };
            match named.iter_mut().find(|n| n.path == source.path) {
                Some(older) if older.position < source.position => *older = source,
                Some(_) => {}
                None => named.push(source),
            }
        }
        if named.is_empty() {
            return Ok(None);
        }
        let overridden: HashSet<usize> = archived.iter().map(|&(at, _)| at).collect();
        let present: HashSet<String> = (0..request.items.len())
            .filter(|at| !overridden.contains(at))
            .filter_map(|at| path_at(at).map(|(_, path)| path))
            .collect();
        let earlier: Vec<String> = branch
            .turns
            .iter()
            .flat_map(|turn| &turn.messages)
            .filter_map(|message| restore::user_text(message, request.protocol))
            .collect();
        named.retain(|n| {
            let header = restore::whole_header(&n.path, n.ref_id);
            !present.contains(&n.path) && !earlier.iter().any(|text| text.contains(&header))
        });
        named.sort_by_key(|n| n.mention);

        let mut sources = Vec::new();
        for n in &named {
            let source = match pending.iter().find(|entry| entry.ref_id == *n.ref_id) {
                Some(entry) => Some(entry.content.clone()),
                None => self.store.archived(&request.owner, branch.id, n.ref_id)?,
            };
            if let Some(source) = source {
                sources.push((n.path.as_str(), n.language, n.ref_id, source));
            }
        }
        let files: Vec<_> = sources
            .iter()
            .map(|(path, language, ref_id, source)| restore::Named {
                path,
                language: *language,
                ref_id,
                source,
            })
            .collect();
        let limits = self.outline.unwrap_or_default();
        let Some((restored, count)) =
            restore::restoration(&text, &files, &limits, budget_tokens.saturating_mul(4))
        else {
            return Ok(None);
        };
        Ok(
            restore::append_text(last, request.protocol, &restored).map(|message| {
                (
                    Turn {
                        position,
                        key,
                        messages: vec![message],
                    },
                    count,
                )
            }),
        )
    }

    /// the request's branch, and whether its newest item was already sent on a branch,
    /// so that item is not new to the provider
    fn resolve(
        &self,
        request: &EpochRequest,
        chain: &[Digest],
    ) -> Result<(Branch, bool), StoreError> {
        let found = self.store.longest_match(&request.owner, chain)?;
        let seen = found
            .as_ref()
            .is_some_and(|found| found.shared == chain.len());
        let id = match found {
            Some(found) if found.shared == found.branch.chain.len() => {
                if found.shared == chain.len() {
                    return Ok((found.branch, seen));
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
            return Ok((branch, seen));
        }
        self.store.discard_turns(id, &stale)?;
        Ok((self.store.branch(id)?, seen))
    }

    /// replaces receipts with outlines or summaries, then turns them back into
    /// receipts, summaries and then the costliest first, until their extra tokens fit
    /// `budget`; returns the extra tokens spent and how many summaries were kept
    fn detail_overrides(
        &self,
        request: &EpochRequest,
        overrides: &mut [Override],
        tokens: impl Fn(u64) -> u64,
        budget: u64,
    ) -> (u64, usize) {
        let mut detailed: Vec<Detailed> = overrides
            .iter_mut()
            .enumerate()
            .filter_map(|(index, o)| {
                let (messages, detail) = self.detailed_receipt(request, o)?;
                let extra = serialized_len(&messages).saturating_sub(serialized_len(&o.messages));
                Some(Detailed {
                    index,
                    extra_bytes: extra as u64,
                    receipt: std::mem::replace(&mut o.messages, messages),
                    detail,
                })
            })
            .collect();
        // ADR 0008: outlined source keeps its outline, so a summary never displaces one
        detailed.sort_by_key(|d| (d.detail, d.extra_bytes));
        let spent = |detailed: &[Detailed]| tokens(detailed.iter().map(|d| d.extra_bytes).sum());
        let mut cost = spent(&detailed);
        while cost > budget
            && let Some(dropped) = detailed.pop()
        {
            overrides[dropped.index].messages = dropped.receipt;
            cost = spent(&detailed);
        }
        let summaries = detailed
            .iter()
            .filter(|d| d.detail == Detail::Summary)
            .count();
        (cost, summaries)
    }

    /// the outline or summary that would replace this override's receipt: an outline
    /// if the output is clearly source that parses, otherwise a summary, unless either
    /// saves too little
    fn detailed_receipt(
        &self,
        request: &EpochRequest,
        o: &Override,
    ) -> Option<(Vec<Value>, Detail)> {
        let ref_id = o.archived.as_ref()?;
        let item = &request.items[o.position];
        let output = compactable_output(item, request.protocol, self.compaction)?;
        let output = output.as_ref();
        let outlined = self.outline.as_ref().and_then(|limits| {
            let (language, path) = call_arguments(request.items, request.protocol, o.position)
                .and_then(|arguments| source_path(&arguments))?;
            let outline = outline(output, language, limits)?;
            Some(outline_receipt(
                output,
                &path,
                language,
                &outline,
                ref_id,
                request.offers_recall,
            ))
        });
        let (text, detail) = match outlined {
            Some(text) => (text, Detail::Outline),
            None if self.summarize => {
                let summary = summarize(output, &SummaryLimits::default())?;
                (
                    summary_receipt(output, &summary, ref_id, request.offers_recall),
                    Detail::Summary,
                )
            }
            None => return None,
        };
        let (compacted, _) = with_receipt(item, request.protocol, output.len(), text)?;
        Some((vec![compacted], detail))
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
                        let output = output.as_ref();
                        let archived = sources
                            .get(exchange.start)
                            .map(|source| RefId::derive(&request.owner, source, position, output));
                        let (compacted, saved) = with_receipt(
                            item,
                            request.protocol,
                            output.len(),
                            receipt(output.len(), archived.as_ref(), request.offers_recall),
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

/// the messages that replace each item in the projection, if any
fn replacements<'a>(items: &[Value], branch: &'a Branch) -> Vec<Option<&'a [Value]>> {
    let overrides = override_positions(&branch.boundaries);
    let turns: HashMap<_, _> = branch
        .turns
        .iter()
        .map(|turn| ((turn.position, turn.key), turn.messages.as_slice()))
        .collect();
    items
        .iter()
        .enumerate()
        .map(|(position, item)| {
            overrides.get(&position).copied().or_else(|| {
                (!turns.is_empty())
                    .then(|| turns.get(&(position, Digest::of_turn(item))).copied())
                    .flatten()
            })
        })
        .collect()
}

/// positions whose thinking predates a boundary that rewrote an earlier item
fn stale_thinking(boundaries: &[Boundary]) -> Vec<Range<usize>> {
    boundaries
        .iter()
        .filter_map(|boundary| {
            let first = boundary.overrides.iter().map(|o| o.position).min()?;
            Some(first + 1..boundary.reach)
        })
        .collect()
}

/// the projected messages, and how many of them each item became; thinking blocks that
/// a boundary invalidated stay stripped on every later request
fn apply(items: &[Value], branch: &Branch) -> (Vec<Value>, Vec<usize>) {
    let stale = stale_thinking(&branch.boundaries);
    let mut projected = Vec::with_capacity(items.len());
    let mut spans = Vec::with_capacity(items.len());
    for (position, (item, replacement)) in items.iter().zip(replacements(items, branch)).enumerate()
    {
        let start = projected.len();
        match replacement {
            Some(messages) => projected.extend_from_slice(messages),
            None => projected.push(item.clone()),
        }
        if stale.iter().any(|range| range.contains(&position)) {
            projected[start..]
                .iter_mut()
                .for_each(messages::strip_thinking);
        }
        spans.push(replacement.map_or(1, <[Value]>::len));
    }
    (projected, spans)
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
    use crate::outline::OutlineLimits;
    use crate::outline::fixtures::{FIXTURES, assert_maps_back, crlf};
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
                cached_token_cost_percent: 100,
                payback_requests: 20,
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
            offers_recall: false,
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
    fn a_warmed_pressure_advance_keeps_the_cached_projection_for_its_own_request() {
        let items = history(3);
        let projector = projector(1, estimate_tokens(&items) - 1).warm_advances(true);

        let deferred = project(&projector, request(&items));
        let warm = deferred.warm.clone().unwrap();
        assert_eq!(projector.commit(warm.pending.clone()).unwrap(), Epoch(1));
        let next = project(&projector, request(&history(4)));

        assert_eq!(deferred.advance.unwrap().trigger, Trigger::Pressure);
        assert_eq!((deferred.epoch, deferred.receipts), (Epoch(1), 0));
        assert_eq!(deferred.items, items);
        assert!(is_receipt(&warm.items[2]) && is_receipt(&warm.items[6]));
        assert_eq!((next.epoch, next.warm), (Epoch(1), None));
        assert_eq!(next.items[..warm.items.len()], warm.items[..]);
        assert!(matches!(
            projector.commit(warm.pending),
            Err(StoreError::StaleEpoch { .. })
        ));
    }

    #[test]
    fn an_uncommitted_warm_advance_leaves_the_retry_on_the_cached_projection() {
        let items = history(3);
        let projector = projector(1, estimate_tokens(&items) - 1).warm_advances(true);

        let failed = project(&projector, request(&items));
        let retry = project(&projector, request(&items));

        assert_eq!(
            projector.store().branch(failed.branch).unwrap().epoch,
            Epoch::ZERO
        );
        assert_eq!((retry.items, retry.receipts), (items, 0));
        assert_eq!(retry.warm.unwrap().items, failed.warm.unwrap().items);
    }

    #[test]
    fn past_the_ceiling_a_pressure_advance_applies_to_its_own_request() {
        let projector = projector(1, 100).warm_advances(true);

        let projection = project(&projector, request(&history(3)));

        assert_eq!(projection.advance.unwrap().trigger, Trigger::Pressure);
        assert_eq!((projection.receipts, projection.warm), (2, None));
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
    fn receipts_name_the_recall_tool_only_where_the_proxy_answers_it() {
        let receipt = |projector: Projector<MemoryProjectionStore>, offers_recall| {
            let items = history(2);
            let request = EpochRequest {
                offers_recall,
                ..requested(&items, 0)
            };
            project(&projector, request).items[2]["content"]
                .as_str()
                .unwrap()
                .to_owned()
        };

        let hinted = receipt(projector(1, u64::MAX).archive_outputs(true), true);
        let plain = receipt(projector(1, u64::MAX).archive_outputs(true), false);
        let unarchived = receipt(projector(1, u64::MAX), true);

        assert!(
            hinted.contains("call ctx_reap_recall with this ref_id"),
            "{hinted}"
        );
        assert!(!plain.contains("ctx_reap_recall") && plain.contains("ref_id"));
        assert!(!unarchived.contains("ctx_reap_recall") && !unarchived.contains("ref_id"));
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
            projector
                .answer_recall(&OWNER, projection.branch, &call, 1, &limits)
                .content,
            "[ctx-reap recall: 1 matching line]\n2: needle one\n"
        );
        assert_eq!(
            projector
                .answer_recall(&OWNER, BranchId(99), &call, 1, &limits)
                .content,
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

    fn rust_source() -> String {
        (0..6)
            .map(|n| {
                format!(
                    "/// Adds {n}.\npub fn add_{n}(x: u64) -> u64 {{\n{}    x + {n}\n}}\n\n",
                    "    let _unused = x * 2;\n".repeat(8)
                )
            })
            .collect()
    }

    fn exchange(id: &str, name: &str, arguments: Value, output: &str) -> [Value; 4] {
        [
            json!({"role": "user", "content": format!("run {id}")}),
            json!({"role": "assistant", "tool_calls": [{"id": id, "type": "function",
                "function": {"name": name, "arguments": arguments.to_string()}}]}),
            json!({"role": "tool", "tool_call_id": id, "content": output}),
            json!({"role": "assistant", "content": format!("done {id}")}),
        ]
    }

    #[test]
    fn outlines_clearly_identified_source_and_archives_it_exactly() {
        let projector = projector(1, u64::MAX)
            .archive_outputs(true)
            .outline_sources(Some(OutlineLimits::default()));
        let source = rust_source();
        let log = "2025-01-01 INFO request served in 12ms\n".repeat(20);
        let items: Vec<Value> = [
            exchange("read", "read_file", json!({"path": "src/add.rs"}), &source),
            exchange(
                "logs",
                "shell",
                json!({"command": "tail -n 20 app.log"}),
                &log,
            ),
            exchange("again", "read_file", json!({"path": "src/add.rs"}), &source),
        ]
        .concat();

        let projection = project(
            &projector,
            EpochRequest {
                offers_recall: true,
                ..requested(&items, 0)
            },
        );

        let outlined = projection.items[2]["content"].as_str().unwrap();
        assert!(
            outlined.starts_with("[ctx-reap: abbreviated Rust source of src/add.rs, 78 lines and ")
        );
        assert!(
            outlined.contains("/// Adds 0.\npub fn add_0(x: u64) -> u64 { /* … lines 2-12 */ }")
        );
        assert!(!outlined.contains("_unused"));
        assert!(outlined.contains("To read a body, call ctx_reap_recall with this ref_id"));
        assert!(outlined.len() < source.len() / 2);
        let receipt = projection.items[6]["content"].as_str().unwrap();
        assert!(receipt.contains("archived as ref_id"));
        assert_eq!(projection.items[10]["content"], source);

        let refs = ref_ids(&projection);
        assert_eq!(refs.len(), 2);
        assert_eq!(
            projector
                .recall(&OWNER, projection.branch, &refs[0])
                .unwrap(),
            Recall::Original(source.clone())
        );
        assert_eq!(project(&projector, request(&items)).items, projection.items);
    }

    #[test]
    fn outline_line_ranges_map_back_onto_the_archived_bytes() {
        for fixture in &FIXTURES {
            let padded = fixture.padded();
            for source in [crlf(&padded), padded] {
                let projector = projector(1, u64::MAX)
                    .archive_outputs(true)
                    .outline_sources(Some(OutlineLimits {
                        max_ratio: 1.0,
                        ..OutlineLimits::default()
                    }));
                let log = "build step finished\n".repeat(1_000);
                let items = source_reads(&[(fixture.path, &source), ("build.log", &log)]);

                let projection = project(&projector, requested(&items, 0));

                let outlined = projection.items[2]["content"].as_str().unwrap();
                assert!(is_outline(&projection.items[2]), "{outlined}");
                let refs = ref_ids(&projection);
                assert_eq!(refs.len(), 2);
                let Recall::Original(archived) = projector
                    .recall(&OWNER, projection.branch, &refs[0])
                    .unwrap()
                else {
                    panic!("{} was not archived", fixture.path);
                };
                assert_eq!(archived, source);
                let (_, body) = outlined.split_once("]\n").unwrap();
                let elided = assert_maps_back(&archived, body, fixture.language);
                assert_eq!(elided[..fixture.elided.len()], *fixture.elided);
                assert_eq!(elided.len(), fixture.elided.len() + 1);
            }
        }
    }

    fn outlining(
        min_reduction: u64,
        high_watermark: u64,
        low_watermark: u64,
    ) -> Projector<MemoryProjectionStore> {
        Projector::new(
            MemoryProjectionStore::new(),
            Policy {
                min_output_bytes: 100,
                retain_recent_exchanges: 1,
            },
            AdvancePolicy {
                high_watermark,
                low_watermark,
                min_reduction,
                cache_retention: Duration::from_secs(300),
                cached_token_cost_percent: 100,
                payback_requests: 20,
            },
        )
        .archive_outputs(true)
        .outline_sources(Some(OutlineLimits::default()))
    }

    fn source_reads(outputs: &[(&str, &str)]) -> Vec<Value> {
        let mut items: Vec<Value> = outputs
            .iter()
            .enumerate()
            .flat_map(|(n, (path, output))| {
                exchange(
                    &format!("read{n}"),
                    "read_file",
                    json!({"path": path}),
                    output,
                )
            })
            .collect();
        items.extend(exchange(
            "last",
            "shell",
            json!({"command": "ls"}),
            "Cargo.toml",
        ));
        items
    }

    fn is_outline(item: &Value) -> bool {
        item["content"]
            .as_str()
            .is_some_and(|text| text.starts_with("[ctx-reap: abbreviated "))
    }

    #[test]
    fn outlines_are_built_only_at_an_epoch_boundary() {
        let projector = outlining(10, u64::MAX, 0);
        let source = rust_source();
        let items = source_reads(&[("src/add.rs", &source)]);

        let within = project(&projector, request(&items));
        assert_eq!(
            (within.advance, within.items.clone()),
            (None, items.clone())
        );

        let mut longer = items.clone();
        longer.extend(exchange("more", "shell", json!({"command": "ls"}), "src"));
        let advanced = project(&projector, requested(&longer, 0));
        assert!(is_outline(&advanced.items[2]));

        let mut later = longer.clone();
        later.push(json!({"role": "user", "content": "thanks"}));
        let next = project(&projector, request(&later));
        assert_eq!((next.advance, next.epoch), (None, Epoch(1)));
        assert_eq!(next.items[..longer.len()], advanced.items[..]);
    }

    #[test]
    fn restores_a_named_archived_source_into_the_new_user_message_and_keeps_it() {
        let projector = outlining(10, u64::MAX, 0).restore_named_sources(Some(2_000));
        let source = rust_source();
        let items = source_reads(&[("src/add.rs", &source)]);
        let advanced = project(&projector, requested(&items, 0));
        assert!(is_outline(&advanced.items[2]));

        let ask = "What does add_3 in src/add.rs return?";
        let mut question = items.clone();
        question.push(json!({"role": "user", "content": ask}));
        let answered = project(&projector, request(&question));

        assert_eq!(answered.restored_sources, 1);
        assert_eq!(answered.items[..items.len()], advanced.items[..]);
        let restored = answered.items.last().unwrap()["content"].as_str().unwrap();
        assert!(restored.starts_with(&format!(
            "{ask}\n\n[ctx-reap: exact source of src/add.rs, restored from ref_id "
        )));
        assert!(restored.ends_with(&source));

        let mut later = question.clone();
        later.extend([
            json!({"role": "assistant", "content": "It returns x + 3."}),
            json!({"role": "user", "content": "And add_4 in src/add.rs?"}),
        ]);
        let next = project(&projector, request(&later));
        assert_eq!(next.items[..question.len()], answered.items[..]);
        assert_eq!(next.restored_sources, 0);
        assert_eq!(next.items.last(), later.last());
    }

    const BREAKPOINT: &str = r#"{"type": "ephemeral"}"#;

    fn breakpoint() -> Value {
        serde_json::from_str(BREAKPOINT).unwrap()
    }

    /// one Messages exchange that reads a source file and runs a command in parallel,
    /// with a reminder the client appends after the results
    fn messages_exchange(n: usize, path: &str, source: &str) -> [Value; 4] {
        let (read, run) = (format!("read_{n}"), format!("run_{n}"));
        [
            json!({"role": "user", "content": format!("request {n}")}),
            json!({"role": "assistant", "content": [
                {"type": "thinking", "thinking": "Read and run.", "signature": "sig"},
                {"type": "tool_use", "id": read, "name": "read_file", "input": {"path": path}},
                {"type": "tool_use", "id": run, "name": "shell", "input": {"command": "cargo build"}},
            ]}),
            json!({"role": "user", "content": [
                {"type": "tool_result", "tool_use_id": read, "content": source},
                {"type": "tool_result", "tool_use_id": run, "content": [{"type": "text", "text": "Compiling add\n".repeat(20)}]},
                {"type": "text", "text": "<system-reminder>keep going</system-reminder>"},
            ]}),
            json!({"role": "assistant", "content": [{"type": "text", "text": format!("answer {n}")}]}),
        ]
    }

    fn messages_history(source: &str) -> Vec<Value> {
        let mut items = messages_exchange(0, "src/add.rs", source).to_vec();
        items.extend(messages_exchange(
            1,
            "src/sub.rs",
            &source.replace("add", "sub"),
        ));
        items
    }

    fn messages_request(items: &[Value]) -> EpochRequest<'_> {
        EpochRequest {
            protocol: Protocol::Messages,
            ..request(items)
        }
    }

    #[test]
    fn gives_each_parallel_messages_result_its_own_receipt() {
        let projector = outlining(10, u64::MAX, 0);
        let source = rust_source();
        let items: Vec<Value> = messages_history(&source);

        let projection = project(
            &projector,
            EpochRequest {
                requested: Some(Epoch(0)),
                ..messages_request(&items)
            },
        );

        assert_eq!(projection.epoch, Epoch(1));
        assert_eq!(projection.items.len(), items.len());
        assert_eq!(projection.items[1], items[1]);
        let results = projection.items[2]["content"].as_array().unwrap();
        assert_eq!(results.len(), 3);
        assert_eq!(results[2], items[2]["content"][2]);
        let outlined = results[0]["content"].as_str().unwrap();
        assert!(outlined.starts_with("[ctx-reap: abbreviated Rust source of src/add.rs"));
        let receipt = results[1]["content"].as_str().unwrap();
        assert!(receipt.contains("bytes of completed tool output archived as ref_id"));
        assert_eq!(results[1]["tool_use_id"], "run_0");
        let without_thinking = |items: &[Value]| {
            let mut items = items.to_vec();
            items.iter_mut().for_each(messages::strip_thinking);
            items
        };
        assert_ne!(without_thinking(&items[4..]), items[4..]);
        assert_eq!(projection.items[4..], without_thinking(&items[4..]));

        let ref_id = |text: &str| {
            let start = text.find("ref_id ").unwrap() + "ref_id ".len();
            RefId::parse(&text[start..start + 32]).unwrap()
        };
        let recall = |text| {
            projector
                .recall(&OWNER, projection.branch, &ref_id(text))
                .unwrap()
        };
        assert_eq!(recall(outlined), Recall::Original(source.clone()));
        assert_eq!(
            recall(receipt),
            Recall::Original("Compiling add\n".repeat(20))
        );

        let retried = project(&projector, messages_request(&items));
        assert_eq!(retried.items, projection.items);

        let fresh = json!({"role": "assistant", "content": [
            {"type": "thinking", "thinking": "After the receipts.", "signature": "new"},
            {"type": "text", "text": "answer 2"},
        ]});
        let mut later = items.clone();
        later.extend([fresh.clone(), json!({"role": "user", "content": "next"})]);
        let next = project(&projector, messages_request(&later));
        assert_eq!(next.items[..projection.items.len()], projection.items[..]);
        assert_eq!(next.items[items.len()], fresh);
    }

    #[test]
    fn a_moved_messages_breakpoint_neither_forks_nor_drops() {
        let projector = outlining(10, u64::MAX, 0);
        let source = rust_source();
        let mut items: Vec<Value> = messages_history(&source);
        items[2]["content"][1]["cache_control"] = breakpoint();
        items[7]["content"][0]["cache_control"] = breakpoint();
        let advanced = project(
            &projector,
            EpochRequest {
                requested: Some(Epoch(0)),
                ..messages_request(&items)
            },
        );
        assert!(is_receipt(
            &json!({"content": advanced.items[2]["content"][1]["content"]})
        ));
        assert_eq!(
            advanced.items[2]["content"][1]["cache_control"],
            breakpoint()
        );
        assert_eq!(advanced.items[7], items[7]);

        let mut next = items.clone();
        next[7]["content"][0]
            .as_object_mut()
            .unwrap()
            .remove("cache_control");
        next.push(json!({"role": "user", "content": [{"type": "text", "text": "and then?", "cache_control": breakpoint()}]}));
        let projection = project(&projector, messages_request(&next));

        assert_eq!(
            (projection.branch, projection.epoch, projection.advance),
            (advanced.branch, Epoch(1), None)
        );
        assert_eq!(projection.items[..7], advanced.items[..7]);
        assert_eq!(projection.items[7], next[7]);
        assert_eq!(projection.items[8], next[8]);
    }

    #[test]
    fn restores_named_source_into_a_messages_turn_and_keeps_its_breakpoint() {
        let projector = outlining(10, u64::MAX, 0).restore_named_sources(Some(2_000));
        let source = rust_source();
        let items: Vec<Value> = messages_history(&source);
        let advanced = project(
            &projector,
            EpochRequest {
                requested: Some(Epoch(0)),
                ..messages_request(&items)
            },
        );

        let ask = "What does add_3 in src/add.rs return?";
        let mut question = items.clone();
        question.push(json!({"role": "user", "content": [{"type": "text", "text": ask, "cache_control": breakpoint()}]}));
        let answered = project(&projector, messages_request(&question));

        assert_eq!(answered.restored_sources, 1);
        assert_eq!(answered.items[..items.len()], advanced.items[..]);
        let turn = answered.items.last().unwrap()["content"]
            .as_array()
            .unwrap();
        assert_eq!(turn[0], question.last().unwrap()["content"][0]);
        assert!(
            turn[1]["text"]
                .as_str()
                .unwrap()
                .starts_with("[ctx-reap: exact source of src/add.rs, restored from ref_id ")
        );
        assert_eq!(turn.len(), 2);
    }

    #[test]
    fn restores_nothing_into_a_messages_tool_result_turn() {
        let projector = outlining(10, u64::MAX, 0).restore_named_sources(Some(2_000));
        let source = rust_source();
        let mut items: Vec<Value> = messages_history(&source);
        project(
            &projector,
            EpochRequest {
                requested: Some(Epoch(0)),
                ..messages_request(&items)
            },
        );
        items.truncate(7);
        items[6]["content"][2]["text"] =
            json!("<system-reminder>src/add.rs changed</system-reminder>");

        let projection = project(&projector, messages_request(&items));

        assert_eq!(projection.restored_sources, 0);
        assert_eq!(projection.items[6], items[6]);
    }

    #[test]
    fn an_advancing_retry_leaves_the_user_message_it_already_sent() {
        let projector = outlining(10, u64::MAX, 0).restore_named_sources(Some(2_000));
        let source = rust_source();
        let mut question = source_reads(&[("src/add.rs", &source)]);
        question.push(json!({"role": "user", "content": "What does add_3 in src/add.rs return?"}));

        let sent = project(&projector, request(&question));
        let retried = project(&projector, requested(&question, 0));

        assert_eq!(sent.items, question);
        assert!(is_outline(&retried.items[2]));
        assert_eq!(retried.restored_sources, 0);
        assert_eq!(retried.items.last(), question.last());
    }

    #[test]
    fn restores_nothing_unnamed_or_still_in_full_in_the_projection() {
        let projector = outlining(10, u64::MAX, 0).restore_named_sources(Some(2_000));
        let source = rust_source();
        let items = source_reads(&[("src/add.rs", &source)]);
        project(&projector, requested(&items, 0));

        let mut unnamed = items.clone();
        unnamed.push(json!({"role": "user", "content": "What does add_3 return?"}));
        let mut reread = items.clone();
        reread.extend(exchange(
            "again",
            "read_file",
            json!({"path": "src/add.rs"}),
            &source,
        ));
        reread.push(json!({"role": "user", "content": "What does add_3 in src/add.rs return?"}));

        for history in [unnamed, reread] {
            let projection = project(&projector, request(&history));
            assert_eq!(projection.restored_sources, 0);
            assert_eq!(projection.items.last(), history.last());
        }
    }

    #[test]
    fn falls_back_to_a_receipt_when_parsing_is_unclear_or_the_outline_saves_too_little() {
        let projector = outlining(10, u64::MAX, 0);
        let source = rust_source();
        let broken = source.replacen(
            "pub fn add_3(x: u64) -> u64 {",
            "pub fn add_3(x: u64) -> u64",
            1,
        );
        let documented = "/// Docs that outweigh the body.\n".repeat(30)
            + "fn f() -> u64 {\n    let total = 40 + 2;\n    total\n}\n";
        let items = source_reads(&[
            ("src/broken.rs", &broken),
            ("src/documented.rs", &documented),
            ("notes/add.txt", &source),
            ("src/add.rs", &source),
        ]);

        let projection = project(&projector, requested(&items, 0));

        for position in [2, 6, 10] {
            let text = projection.items[position]["content"].as_str().unwrap();
            assert!(
                text.contains("bytes of completed tool output archived as ref_id"),
                "{text}"
            );
        }
        assert!(is_outline(&projection.items[14]));
        assert_eq!(ref_ids(&projection).len(), 4);
    }

    #[test]
    fn drops_outlines_that_would_leave_an_advance_short_of_its_reduction() {
        let source = rust_source();
        let items = source_reads(&[("src/add.rs", &source)]);
        let saved = |projector: Projector<MemoryProjectionStore>| {
            let projection = project(&projector, requested(&items, 0));
            (
                projection.advance.unwrap().saved_tokens,
                is_outline(&projection.items[2]),
            )
        };
        let (outlined, kept) = saved(outlining(10, u64::MAX, 0));
        let (plain, _) = saved(projector(1, u64::MAX).archive_outputs(true));
        assert!(kept && outlined < plain, "{outlined} vs {plain}");
        let between = (outlined + plain) / 2;

        assert_eq!(saved(outlining(between, u64::MAX, 0)), (plain, false));

        let estimated = estimate_tokens(&items);
        let pressured = outlining(10, 1, estimated - between);
        let projection = project(&pressured, request(&items));
        assert_eq!(projection.advance.unwrap().trigger, Trigger::Pressure);
        assert!(!is_outline(&projection.items[2]));
        assert!(projection.estimated_tokens <= estimated - between);
    }

    #[test]
    fn outlines_responses_function_call_outputs() {
        let projector = projector(0, u64::MAX)
            .archive_outputs(true)
            .outline_sources(Some(OutlineLimits::default()));
        let source: String = (0..5)
            .map(|n| {
                format!(
                    "def step_{n}(x):\n{}    return x\n\n\n",
                    "    x = x + 1\n".repeat(10)
                )
            })
            .collect();
        let items = vec![
            json!({"role": "user", "content": "read it"}),
            json!({"type": "function_call", "call_id": "c", "name": "read", "arguments": "{\"path\":\"app/steps.py\"}"}),
            json!({"type": "function_call_output", "call_id": "c", "output": source}),
            json!({"type": "message", "role": "assistant", "content": [{"type": "output_text", "text": "read"}]}),
        ];

        let projection = project(
            &projector,
            EpochRequest {
                protocol: Protocol::Responses,
                ..requested(&items, 0)
            },
        );

        let outlined = projection.items[2]["output"].as_str().unwrap();
        assert!(outlined.starts_with("[ctx-reap: abbreviated Python source of app/steps.py"));
        assert!(outlined.contains("def step_4(x):\n    ...  # lines 58-68\n"));
        assert!(!outlined.contains("ctx_reap_recall"));
    }

    fn test_log() -> String {
        let passing =
            |from: usize| (from..from + 40).map(|n| format!("tests/test_{n}.py::test_case PASSED"));
        std::iter::once("======= test session starts =======".to_owned())
            .chain(passing(0))
            .chain(["E   AssertionError: assert 4821 == 1234".to_owned()])
            .chain(passing(40))
            .chain(["======= 1 failed, 80 passed =======".to_owned()])
            .collect::<Vec<_>>()
            .join("\n")
    }

    fn log_run(log: &str) -> Vec<Value> {
        let mut items = exchange("tests", "shell", json!({"command": "pytest"}), log).to_vec();
        items.extend(exchange(
            "last",
            "shell",
            json!({"command": "ls"}),
            "Cargo.toml",
        ));
        items
    }

    fn source_and_log_run(log: &str) -> Vec<Value> {
        let mut items = exchange(
            "read",
            "read_file",
            json!({"path": "src/add.rs"}),
            &rust_source(),
        )
        .to_vec();
        items.extend(log_run(log));
        items
    }

    #[test]
    fn summarizes_archived_output_that_is_not_outlined_source() {
        let projector = outlining(10, u64::MAX, 0).summarize_outputs(true);
        let log = test_log();
        let items = source_and_log_run(&log);

        let projection = project(
            &projector,
            EpochRequest {
                offers_recall: true,
                ..requested(&items, 0)
            },
        );

        assert!(is_outline(&projection.items[2]));
        let summary = projection.items[6]["content"].as_str().unwrap();
        assert!(summary.starts_with(
            "[ctx-reap: partial excerpt of completed tool output: 13 of 83 lines, quoted exactly"
        ), "{summary}");
        assert!(summary.contains("call ctx_reap_recall with this ref_id"));
        assert!(summary.contains("\n42: E   AssertionError: assert 4821 == 1234\n"));
        assert!(summary.ends_with("\n83: ======= 1 failed, 80 passed =======\n"));
        assert_eq!(projection.summaries, 1);
        let refs = ref_ids(&projection);
        assert_eq!(
            projector
                .recall(&OWNER, projection.branch, &refs[1])
                .unwrap(),
            Recall::Original(log.clone())
        );

        let retried = project(&projector, requested(&items, 0));
        assert_eq!(retried.items, projection.items);

        let mut edited = items.clone();
        edited[8] = json!({"role": "user", "content": "edited"});
        let fork = project(&projector, request(&edited));
        assert_ne!(fork.branch, projection.branch);
        assert_eq!(fork.items[..8], projection.items[..8]);
    }

    #[test]
    fn a_summary_never_displaces_an_outline_that_fits() {
        let source: String = (0..40)
            .map(|n| {
                format!(
                    "def step_{n}(x):\n{}    return x\n\n\n",
                    "    x = x + 1\n".repeat(10)
                )
            })
            .collect();
        let mut items = exchange(
            "read",
            "read_file",
            json!({"path": "app/steps.py"}),
            &source,
        )
        .to_vec();
        items.extend(log_run(&test_log()));
        let outlined = project(&outlining(10, u64::MAX, 0), requested(&items, 0));
        let saved = outlined.advance.unwrap().saved_tokens;
        assert!(is_outline(&outlined.items[2]));

        let projector = outlining(saved, u64::MAX, 0).summarize_outputs(true);
        let projection = project(&projector, requested(&items, 0));

        assert_eq!(projection.items, outlined.items);
        assert_eq!(projection.summaries, 0);
    }

    #[test]
    fn a_deferred_advance_counts_its_summaries_when_committed() {
        let items = log_run(&test_log());
        let estimated = estimate_tokens(&items);
        let projector = outlining(10, estimated - 1, estimated - 3)
            .summarize_outputs(true)
            .warm_advances(true);

        let projection = project(&projector, request(&items));

        assert_eq!(projection.summaries, 0);
        assert_eq!(projection.warm.unwrap().pending.summaries(), 1);
    }

    #[test]
    fn a_summary_the_advance_cannot_afford_stays_a_plain_receipt() {
        let items = log_run(&test_log());
        let plain = project(&outlining(10, u64::MAX, 0), requested(&items, 0));
        let saved = plain.advance.unwrap().saved_tokens;

        let projector = outlining(saved - 1, u64::MAX, 0).summarize_outputs(true);
        let projection = project(&projector, requested(&items, 0));

        assert_eq!(projection.items, plain.items);
        assert_eq!(projection.summaries, 0);
        assert!(
            projection.items[2]["content"]
                .as_str()
                .unwrap()
                .contains("bytes of completed tool output archived as ref_id")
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
