//! behaviour every [`ProjectionStore`] must share; run it with
//! [`projection_store_conformance!`](crate::projection_store_conformance)

use std::thread;
use std::time::{Duration, SystemTime};

use serde_json::json;

use super::{
    Boundary, BranchId, Digest, Epoch, NewBranch, Override, Owner, ProjectionStore, StoreError,
};

/// generates one `#[test]` per conformance check, building a fresh store from `$make` each time
#[macro_export]
macro_rules! projection_store_conformance {
    ($make:expr) => {
        $crate::projection_store_conformance!(@tests $make;
            new_branch_starts_at_epoch_zero_and_matches_its_prefix,
            selects_the_longest_prefix_then_the_shortest_chain_then_the_oldest,
            isolates_owners,
            extend_rejects_a_stale_chain_length,
            advance_commits_a_boundary_and_rejects_a_stale_epoch,
            advance_rejects_overrides_that_miss_the_chain,
            fork_inherits_boundaries_and_resumes_their_epoch,
            create_rejects_inconsistent_boundaries,
            touch_records_definitions_and_never_moves_last_used_back,
            expire_deletes_only_branches_unused_since_the_cutoff,
            calibration_starts_unset_and_is_inherited_and_replaced,
            concurrent_advances_commit_exactly_one_boundary,
            unknown_branch_is_an_error,
        );
    };
    (@tests $make:expr; $($name:ident),* $(,)?) => {
        $(
            #[test]
            fn $name() {
                $crate::projection::conformance::$name($make);
            }
        )*
    };
}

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
        messages: vec![json!({"role": "tool", "content": "receipt", "n": 1.50})],
    }
}

fn matched(store: &impl ProjectionStore, owner: Owner, ns: &[u8]) -> Option<(BranchId, usize)> {
    store
        .longest_match(&owner, &chain(ns))
        .unwrap()
        .map(|found| (found.branch.id, found.shared))
}

pub fn new_branch_starts_at_epoch_zero_and_matches_its_prefix(store: impl ProjectionStore) {
    let id = store.create(root(owner(0), chain(&[1, 2, 3]))).unwrap();

    let found = store
        .longest_match(&owner(0), &chain(&[1, 2, 3, 4]))
        .unwrap()
        .unwrap();
    assert_eq!(found.shared, 3);
    assert_eq!(found.branch, store.branch(id).unwrap());
    assert_eq!(found.branch.epoch, Epoch::ZERO);
    assert_eq!(found.branch.chain, chain(&[1, 2, 3]));
    assert_eq!(found.branch.definitions, digest(100));
    assert_eq!(found.branch.last_used, at(1_000));
    assert_eq!(matched(&store, owner(0), &[9]), None);
    assert_eq!(matched(&store, owner(0), &[]), None);
}

pub fn selects_the_longest_prefix_then_the_shortest_chain_then_the_oldest(
    store: impl ProjectionStore,
) {
    let a = store.create(root(owner(0), chain(&[1, 2, 3]))).unwrap();
    let b = store.create(root(owner(0), chain(&[1, 2, 4, 5]))).unwrap();
    store.create(root(owner(0), chain(&[1, 2, 6]))).unwrap();

    assert_eq!(matched(&store, owner(0), &[1, 2, 4]), Some((b, 3)));
    assert_eq!(matched(&store, owner(0), &[1, 2, 7]), Some((a, 2)));

    let exact = store.create(root(owner(0), chain(&[1, 2]))).unwrap();
    assert_eq!(matched(&store, owner(0), &[1, 2]), Some((exact, 2)));
}

pub fn isolates_owners(store: impl ProjectionStore) {
    store.create(root(owner(0), chain(&[1, 2]))).unwrap();

    assert_eq!(matched(&store, owner(1), &[1, 2]), None);
}

pub fn extend_rejects_a_stale_chain_length(store: impl ProjectionStore) {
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
    assert_eq!(matched(&store, owner(0), &[1, 2, 3, 9]), Some((id, 3)));
}

pub fn advance_commits_a_boundary_and_rejects_a_stale_epoch(store: impl ProjectionStore) {
    let id = store.create(root(owner(0), chain(&[1, 2, 3]))).unwrap();

    assert_eq!(
        store.advance(id, Epoch::ZERO, vec![receipt(1, 2)]).unwrap(),
        Epoch(1)
    );
    assert_eq!(store.advance(id, Epoch(1), vec![]).unwrap(), Epoch(2));
    assert!(matches!(
        store.advance(id, Epoch::ZERO, vec![receipt(2, 3)]),
        Err(StoreError::StaleEpoch {
            actual: Epoch(2),
            ..
        })
    ));

    let branch = store.branch(id).unwrap();
    assert_eq!(branch.epoch, Epoch(2));
    assert_eq!(
        branch.boundaries,
        vec![
            Boundary {
                epoch: Epoch(1),
                overrides: vec![receipt(1, 2)],
            },
            Boundary {
                epoch: Epoch(2),
                overrides: vec![],
            },
        ]
    );
}

pub fn advance_rejects_overrides_that_miss_the_chain(store: impl ProjectionStore) {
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
    let branch = store.branch(id).unwrap();
    assert_eq!((branch.epoch, branch.boundaries), (Epoch::ZERO, vec![]));
}

pub fn fork_inherits_boundaries_and_resumes_their_epoch(store: impl ProjectionStore) {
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

pub fn create_rejects_inconsistent_boundaries(store: impl ProjectionStore) {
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
    assert_eq!(matched(&store, owner(0), &[1]), None);
}

pub fn touch_records_definitions_and_never_moves_last_used_back(store: impl ProjectionStore) {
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

pub fn expire_deletes_only_branches_unused_since_the_cutoff(store: impl ProjectionStore) {
    let stale = store.create(root(owner(0), chain(&[1, 2]))).unwrap();
    store
        .advance(stale, Epoch::ZERO, vec![receipt(0, 1)])
        .unwrap();
    let fresh = store.create(root(owner(0), chain(&[1, 3]))).unwrap();
    store.touch(fresh, digest(100), at(2_000)).unwrap();

    assert_eq!(store.expire(at(2_000)).unwrap(), 1);
    assert_eq!(store.expire(at(2_000)).unwrap(), 0);

    assert!(matches!(
        store.branch(stale),
        Err(StoreError::UnknownBranch(_))
    ));
    assert_eq!(matched(&store, owner(0), &[1, 2]), Some((fresh, 1)));
    assert_eq!(store.branch(fresh).unwrap().last_used, at(2_000));
}

pub fn calibration_starts_unset_and_is_inherited_and_replaced(store: impl ProjectionStore) {
    let id = store.create(root(owner(0), chain(&[1]))).unwrap();
    assert_eq!(store.branch(id).unwrap().calibration, None);

    store.set_calibration(id, 1.25).unwrap();
    store.set_calibration(id, 0.8125).unwrap();
    assert_eq!(store.branch(id).unwrap().calibration, Some(0.8125));

    let fork = store
        .create(NewBranch {
            calibration: Some(1.5),
            ..root(owner(0), chain(&[2]))
        })
        .unwrap();
    assert_eq!(store.branch(fork).unwrap().calibration, Some(1.5));
    assert!(matches!(
        store.set_calibration(BranchId(99), 1.0),
        Err(StoreError::UnknownBranch(_))
    ));
}

pub fn concurrent_advances_commit_exactly_one_boundary(store: impl ProjectionStore + Sync) {
    let id = store.create(root(owner(0), chain(&[1, 2]))).unwrap();

    let committed = thread::scope(|scope| {
        let handles: Vec<_> = (0..8)
            .map(|_| scope.spawn(|| store.advance(id, Epoch::ZERO, vec![receipt(0, 1)]).is_ok()))
            .collect();
        handles
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .filter(|ok| *ok)
            .count()
    });

    assert_eq!(committed, 1);
    assert_eq!(store.branch(id).unwrap().boundaries.len(), 1);
}

pub fn unknown_branch_is_an_error(store: impl ProjectionStore) {
    let missing = BranchId(7);

    assert!(matches!(
        store.branch(missing),
        Err(StoreError::UnknownBranch(BranchId(7)))
    ));
    assert!(matches!(
        store.extend(missing, 0, &[]),
        Err(StoreError::UnknownBranch(_))
    ));
    assert!(matches!(
        store.advance(missing, Epoch::ZERO, vec![]),
        Err(StoreError::UnknownBranch(_))
    ));
    assert!(matches!(
        store.touch(missing, digest(1), at(1)),
        Err(StoreError::UnknownBranch(_))
    ));
}
