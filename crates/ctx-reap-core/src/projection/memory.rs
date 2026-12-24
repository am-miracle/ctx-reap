use std::collections::{BTreeMap, HashMap, HashSet};
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::SystemTime;

use super::{
    ArchiveEntry, Boundary, Branch, BranchId, Digest, Epoch, Expired, Match, NewBranch, Override,
    Owner, ProjectionStore, RefId, StoreError, Turn, check_archive, check_boundaries,
    check_overrides,
};

#[derive(Debug, Default)]
pub struct MemoryProjectionStore {
    state: Mutex<State>,
}

#[derive(Debug, Default)]
struct State {
    next_id: u64,
    branches: BTreeMap<BranchId, Branch>,
    archive: HashMap<RefId, (Owner, String)>,
}

impl MemoryProjectionStore {
    pub fn new() -> Self {
        Self::default()
    }

    // writes validate before mutating, so a poisoned lock still guards consistent state
    fn state(&self) -> MutexGuard<'_, State> {
        self.state.lock().unwrap_or_else(PoisonError::into_inner)
    }
}

impl State {
    fn branch_mut(&mut self, id: BranchId) -> Result<&mut Branch, StoreError> {
        self.branches
            .get_mut(&id)
            .ok_or(StoreError::UnknownBranch(id))
    }
}

impl ProjectionStore for MemoryProjectionStore {
    fn longest_match(&self, owner: &Owner, chain: &[Digest]) -> Result<Option<Match>, StoreError> {
        let state = self.state();
        let mut best: Option<(&Branch, usize)> = None;
        for branch in state.branches.values().filter(|b| b.owner == *owner) {
            let shared = branch
                .chain
                .iter()
                .zip(chain)
                .take_while(|(a, b)| a == b)
                .count();
            let better = best.is_none_or(|(chosen, longest)| {
                (shared, std::cmp::Reverse(branch.chain.len()))
                    > (longest, std::cmp::Reverse(chosen.chain.len()))
            });
            if shared > 0 && better {
                best = Some((branch, shared));
            }
        }
        Ok(best.map(|(branch, shared)| Match {
            branch: branch.clone(),
            shared,
        }))
    }

    fn branch(&self, id: BranchId) -> Result<Branch, StoreError> {
        self.state()
            .branches
            .get(&id)
            .cloned()
            .ok_or(StoreError::UnknownBranch(id))
    }

    fn create(&self, branch: NewBranch) -> Result<BranchId, StoreError> {
        let epoch = check_boundaries(&branch)?;
        let mut state = self.state();
        let id = BranchId(state.next_id);
        state.next_id += 1;
        state.branches.insert(
            id,
            Branch {
                id,
                owner: branch.owner,
                chain: branch.chain,
                epoch,
                boundaries: branch.boundaries,
                turns: branch.turns,
                definitions: branch.definitions,
                last_used: branch.created,
                calibration: branch.calibration,
            },
        );
        Ok(id)
    }

    fn extend(
        &self,
        id: BranchId,
        expected_len: usize,
        digests: &[Digest],
    ) -> Result<(), StoreError> {
        let mut state = self.state();
        let branch = state.branch_mut(id)?;
        if branch.chain.len() != expected_len {
            return Err(StoreError::StaleChain {
                expected: expected_len,
                actual: branch.chain.len(),
            });
        }
        branch.chain.extend_from_slice(digests);
        Ok(())
    }

    fn advance(
        &self,
        id: BranchId,
        expected: Epoch,
        overrides: Vec<Override>,
        archive: Vec<ArchiveEntry>,
    ) -> Result<Epoch, StoreError> {
        let mut state = self.state();
        let branch = state.branch_mut(id)?;
        if branch.epoch != expected {
            return Err(StoreError::StaleEpoch {
                expected,
                actual: branch.epoch,
            });
        }
        check_overrides(&branch.chain, &overrides)?;
        check_archive(&overrides, &archive)?;
        branch.epoch = branch.epoch.next();
        let reach = if overrides.is_empty() {
            0
        } else {
            branch.chain.len()
        };
        branch.boundaries.push(Boundary {
            epoch: branch.epoch,
            overrides,
            reach,
        });
        let (epoch, owner) = (branch.epoch, branch.owner);
        for entry in archive {
            state
                .archive
                .entry(entry.ref_id)
                .or_insert((owner, entry.content));
        }
        Ok(epoch)
    }

    fn archived(
        &self,
        owner: &Owner,
        branch: BranchId,
        ref_id: &RefId,
    ) -> Result<Option<String>, StoreError> {
        let state = self.state();
        let reachable = state.branches.get(&branch).is_some_and(|b| {
            b.owner == *owner && referenced(b).any(|archived| archived == *ref_id)
        });
        Ok(state
            .archive
            .get(ref_id)
            .filter(|(stored, _)| reachable && stored == owner)
            .map(|(_, content)| content.clone()))
    }

    fn purge(&self, owner: &Owner, ref_id: &RefId) -> Result<bool, StoreError> {
        let mut state = self.state();
        if state
            .archive
            .get(ref_id)
            .is_some_and(|(stored, _)| stored == owner)
        {
            state.archive.remove(ref_id);
            return Ok(true);
        }
        Ok(false)
    }

    fn record_turn(&self, id: BranchId, turn: Turn) -> Result<(), StoreError> {
        let mut state = self.state();
        let turns = &mut state.branch_mut(id)?.turns;
        turns.retain(|t| (t.position, t.key) != (turn.position, turn.key));
        turns.push(turn);
        turns.sort_by_key(|t| (t.position, t.key));
        Ok(())
    }

    fn discard_turns(&self, id: BranchId, turns: &[(usize, Digest)]) -> Result<(), StoreError> {
        self.state()
            .branch_mut(id)?
            .turns
            .retain(|t| !turns.contains(&(t.position, t.key)));
        Ok(())
    }

    fn touch(&self, id: BranchId, definitions: Digest, at: SystemTime) -> Result<(), StoreError> {
        let mut state = self.state();
        let branch = state.branch_mut(id)?;
        branch.definitions = definitions;
        branch.last_used = branch.last_used.max(at);
        Ok(())
    }

    fn set_calibration(&self, id: BranchId, calibration: f64) -> Result<(), StoreError> {
        self.state().branch_mut(id)?.calibration = Some(calibration);
        Ok(())
    }

    fn expire(&self, unused_since: SystemTime) -> Result<Expired, StoreError> {
        let state = &mut *self.state();
        let (branches, records) = (state.branches.len(), state.archive.len());
        state
            .branches
            .retain(|_, branch| branch.last_used >= unused_since);
        let pinned: HashSet<_> = state.branches.values().flat_map(referenced).collect();
        state.archive.retain(|ref_id, _| pinned.contains(ref_id));
        Ok(Expired {
            branches: branches - state.branches.len(),
            records: records - state.archive.len(),
        })
    }
}

fn referenced(branch: &Branch) -> impl Iterator<Item = RefId> + '_ {
    branch
        .boundaries
        .iter()
        .flat_map(|boundary| &boundary.overrides)
        .filter_map(|o| o.archived)
}

#[cfg(test)]
mod tests {
    crate::projection_store_conformance!(super::MemoryProjectionStore::new());
}
