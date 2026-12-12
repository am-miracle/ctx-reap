use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::SystemTime;

use super::{
    Boundary, Branch, BranchId, Digest, Epoch, Match, NewBranch, Override, Owner, ProjectionStore,
    StoreError, check_boundaries, check_overrides,
};

#[derive(Debug, Default)]
pub struct MemoryProjectionStore {
    state: Mutex<State>,
}

#[derive(Debug, Default)]
struct State {
    next_id: u64,
    branches: BTreeMap<BranchId, Branch>,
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
        branch.epoch = branch.epoch.next();
        branch.boundaries.push(Boundary {
            epoch: branch.epoch,
            overrides,
        });
        Ok(branch.epoch)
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

    fn expire(&self, unused_since: SystemTime) -> Result<usize, StoreError> {
        let mut state = self.state();
        let before = state.branches.len();
        state
            .branches
            .retain(|_, branch| branch.last_used >= unused_since);
        Ok(before - state.branches.len())
    }
}

#[cfg(test)]
mod tests {
    crate::projection_store_conformance!(super::MemoryProjectionStore::new());
}
