use std::collections::BTreeMap;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::SystemTime;

use super::{
    Boundary, Branch, BranchId, Digest, Epoch, Match, NewBranch, Override, Owner, ProjectionStore,
    StoreError, boundaries_fit, overrides_fit,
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
            if shared > 0 && best.is_none_or(|(_, longest)| shared > longest) {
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
        let epoch = boundaries_fit(&branch)?;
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
        overrides_fit(&branch.chain, &overrides)?;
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
}

#[cfg(test)]
mod tests {
    use std::sync::Arc;
    use std::thread;
    use std::time::Duration;

    use serde_json::json;

    use super::*;

    fn digest(n: u8) -> Digest {
        Digest([n; 32])
    }

    fn chain(ns: &[u8]) -> Vec<Digest> {
        ns.iter().copied().map(digest).collect()
    }

    fn owner(n: u8) -> Owner {
        Owner(digest(n))
    }

    fn at(secs: u64) -> SystemTime {
        SystemTime::UNIX_EPOCH + Duration::from_secs(secs)
    }

    fn root(owner: Owner, chain: Vec<Digest>) -> NewBranch {
        NewBranch::root(owner, chain, digest(100), at(1_000))
    }

    fn receipt(position: usize, n: u8) -> Override {
        Override {
            position,
            original: digest(n),
            messages: vec![json!({"role": "tool", "content": "receipt"})],
        }
    }

    #[test]
    fn new_branch_starts_at_epoch_zero_and_matches_its_prefix() {
        let store = MemoryProjectionStore::new();
        let id = store.create(root(owner(0), chain(&[1, 2, 3]))).unwrap();

        let found = store
            .longest_match(&owner(0), &chain(&[1, 2, 3, 4]))
            .unwrap()
            .unwrap();
        assert_eq!(found.branch.id, id);
        assert_eq!(found.branch.epoch, Epoch::ZERO);
        assert_eq!(found.shared, 3);
        assert!(
            store
                .longest_match(&owner(0), &chain(&[9]))
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn selects_the_longest_shared_prefix_and_the_oldest_on_ties() {
        let store = MemoryProjectionStore::new();
        let a = store.create(root(owner(0), chain(&[1, 2, 3]))).unwrap();
        let b = store.create(root(owner(0), chain(&[1, 2, 4, 5]))).unwrap();
        store.create(root(owner(0), chain(&[1, 2, 6]))).unwrap();

        let found = store
            .longest_match(&owner(0), &chain(&[1, 2, 4]))
            .unwrap()
            .unwrap();
        assert_eq!((found.branch.id, found.shared), (b, 3));
        let found = store
            .longest_match(&owner(0), &chain(&[1, 2, 7]))
            .unwrap()
            .unwrap();
        assert_eq!((found.branch.id, found.shared), (a, 2));
    }

    #[test]
    fn isolates_owners() {
        let store = MemoryProjectionStore::new();
        store.create(root(owner(0), chain(&[1, 2]))).unwrap();

        assert!(
            store
                .longest_match(&owner(1), &chain(&[1, 2]))
                .unwrap()
                .is_none()
        );
    }

    #[test]
    fn extend_rejects_a_stale_chain_length() {
        let store = MemoryProjectionStore::new();
        let id = store.create(root(owner(0), chain(&[1]))).unwrap();

        store.extend(id, 1, &chain(&[2, 3])).unwrap();
        assert!(matches!(
            store.extend(id, 1, &chain(&[4])),
            Err(StoreError::StaleChain {
                expected: 1,
                actual: 3
            })
        ));
        assert_eq!(store.branch(id).unwrap().chain, chain(&[1, 2, 3]));
    }

    #[test]
    fn advance_commits_a_boundary_and_rejects_a_stale_epoch() {
        let store = MemoryProjectionStore::new();
        let id = store.create(root(owner(0), chain(&[1, 2, 3]))).unwrap();

        assert_eq!(
            store.advance(id, Epoch::ZERO, vec![receipt(1, 2)]).unwrap(),
            Epoch(1)
        );
        assert!(matches!(
            store.advance(id, Epoch::ZERO, vec![receipt(2, 3)]),
            Err(StoreError::StaleEpoch {
                actual: Epoch(1),
                ..
            })
        ));

        let branch = store.branch(id).unwrap();
        assert_eq!(branch.epoch, Epoch(1));
        assert_eq!(
            branch.boundaries,
            vec![Boundary {
                epoch: Epoch(1),
                overrides: vec![receipt(1, 2)],
            }]
        );
    }

    #[test]
    fn advance_rejects_overrides_that_miss_the_chain() {
        let store = MemoryProjectionStore::new();
        let id = store.create(root(owner(0), chain(&[1, 2]))).unwrap();

        for overrides in [
            vec![receipt(1, 9)],
            vec![receipt(5, 2)],
            vec![receipt(1, 2), receipt(1, 2)],
        ] {
            assert!(matches!(
                store.advance(id, Epoch::ZERO, overrides),
                Err(StoreError::InvalidOverride { .. })
            ));
        }
        assert_eq!(store.branch(id).unwrap().epoch, Epoch::ZERO);
    }

    #[test]
    fn fork_inherits_boundaries_and_resumes_their_epoch() {
        let store = MemoryProjectionStore::new();
        let parent = store.create(root(owner(0), chain(&[1, 2, 3]))).unwrap();
        store
            .advance(parent, Epoch::ZERO, vec![receipt(1, 2)])
            .unwrap();
        let inherited = store.branch(parent).unwrap().boundaries;

        let fork = store
            .create(NewBranch {
                boundaries: inherited.clone(),
                ..root(owner(0), chain(&[1, 2, 7]))
            })
            .unwrap();

        let branch = store.branch(fork).unwrap();
        assert_eq!(branch.epoch, Epoch(1));
        assert_eq!(branch.boundaries, inherited);
    }

    #[test]
    fn create_rejects_inconsistent_boundaries() {
        let store = MemoryProjectionStore::new();
        let boundary = |epoch, overrides| Boundary {
            epoch: Epoch(epoch),
            overrides,
        };

        for boundaries in [
            vec![boundary(2, vec![])],
            vec![boundary(1, vec![]), boundary(1, vec![])],
            vec![boundary(1, vec![receipt(0, 9)])],
        ] {
            assert!(matches!(
                store.create(NewBranch {
                    boundaries,
                    ..root(owner(0), chain(&[1]))
                }),
                Err(StoreError::InvalidBoundaries)
            ));
        }
    }

    #[test]
    fn concurrent_advances_commit_exactly_one_boundary() {
        let store = Arc::new(MemoryProjectionStore::new());
        let id = store.create(root(owner(0), chain(&[1, 2]))).unwrap();

        let committed = (0..8)
            .map(|_| {
                let store = Arc::clone(&store);
                thread::spawn(move || store.advance(id, Epoch::ZERO, vec![receipt(0, 1)]).is_ok())
            })
            .collect::<Vec<_>>()
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .filter(|ok| *ok)
            .count();

        assert_eq!(committed, 1);
        assert_eq!(store.branch(id).unwrap().boundaries.len(), 1);
    }

    #[test]
    fn touch_records_definitions_and_never_moves_last_used_back() {
        let store = MemoryProjectionStore::new();
        let id = store.create(root(owner(0), chain(&[1]))).unwrap();
        assert_eq!(
            store.branch(id).unwrap().idle(at(1_300)),
            Duration::from_secs(300)
        );

        store.touch(id, digest(101), at(2_000)).unwrap();
        store.touch(id, digest(102), at(1_500)).unwrap();

        let branch = store.branch(id).unwrap();
        assert_eq!(branch.definitions, digest(102));
        assert_eq!(branch.last_used, at(2_000));
        assert_eq!(branch.idle(at(1_900)), Duration::ZERO);
    }

    #[test]
    fn unknown_branch_is_an_error() {
        let store = MemoryProjectionStore::new();

        assert!(matches!(
            store.branch(BranchId(7)),
            Err(StoreError::UnknownBranch(BranchId(7)))
        ));
        assert!(matches!(
            store.extend(BranchId(7), 0, &[]),
            Err(StoreError::UnknownBranch(_))
        ));
    }
}
