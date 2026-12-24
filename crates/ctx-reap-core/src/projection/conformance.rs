//! behaviour every [`ProjectionStore`] must share; run it with
//! [`projection_store_conformance!`](crate::projection_store_conformance)

use std::thread;
use std::time::{Duration, SystemTime};

use serde_json::json;

use super::{
    ArchiveEntry, Boundary, BranchId, Digest, Epoch, Expired, NewBranch, Override, Owner,
    ProjectionStore, RefId, StoreError, Turn,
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
            archives_exact_content_for_referencing_branches_only,
            rejected_advances_write_no_archive_entries,
            archiving_an_entry_again_keeps_one_pinned_record,
            purged_records_read_as_missing,
            turns_are_recorded_replaced_discarded_and_inherited,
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
        archived: None,
    }
}

const CONTENT: &str = "line\r\n\0\ttab é 🦀 \u{7f} \"quoted\" \\ {\"json\": 1.50}";

fn archived(position: usize, n: u8, content: &str) -> (Override, ArchiveEntry) {
    let ref_id = RefId([n; 16]);
    (
        Override {
            archived: Some(ref_id),
            ..receipt(position, n)
        },
        ArchiveEntry {
            ref_id,
            content: content.to_owned(),
        },
    )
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
        store
            .advance(id, Epoch::ZERO, vec![receipt(1, 2)], vec![])
            .unwrap(),
        Epoch(1)
    );
    assert_eq!(
        store.advance(id, Epoch(1), vec![], vec![]).unwrap(),
        Epoch(2)
    );
    assert!(matches!(
        store.advance(id, Epoch::ZERO, vec![receipt(2, 3)], vec![]),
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
                reach: 3,
            },
            Boundary {
                epoch: Epoch(2),
                overrides: vec![],
                reach: 0,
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
            store.advance(id, Epoch::ZERO, overrides, vec![]),
            Err(StoreError::InvalidOverride { .. })
        ));
    }
    let branch = store.branch(id).unwrap();
    assert_eq!((branch.epoch, branch.boundaries), (Epoch::ZERO, vec![]));
}

pub fn fork_inherits_boundaries_and_resumes_their_epoch(store: impl ProjectionStore) {
    let parent = store.create(root(owner(0), chain(&[1, 2, 3]))).unwrap();
    store
        .advance(parent, Epoch::ZERO, vec![receipt(1, 2)], vec![])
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
        reach: 0,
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
        .advance(stale, Epoch::ZERO, vec![receipt(0, 1)], vec![])
        .unwrap();
    let fresh = store.create(root(owner(0), chain(&[1, 3]))).unwrap();
    store.touch(fresh, digest(100), at(2_000)).unwrap();

    assert_eq!(store.expire(at(2_000)).unwrap().branches, 1);
    assert_eq!(store.expire(at(2_000)).unwrap().branches, 0);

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
            .map(|_| {
                scope.spawn(|| {
                    store
                        .advance(id, Epoch::ZERO, vec![receipt(0, 1)], vec![])
                        .is_ok()
                })
            })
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
        store.advance(missing, Epoch::ZERO, vec![], vec![]),
        Err(StoreError::UnknownBranch(_))
    ));
    assert!(matches!(
        store.touch(missing, digest(1), at(1)),
        Err(StoreError::UnknownBranch(_))
    ));
}

pub fn archives_exact_content_for_referencing_branches_only(store: impl ProjectionStore) {
    let content = format!("{CONTENT}{}", "x".repeat(100_000));
    let (o, entry) = archived(1, 2, &content);
    let ref_id = entry.ref_id;
    let parent = store.create(root(owner(0), chain(&[1, 2, 3]))).unwrap();
    store
        .advance(parent, Epoch::ZERO, vec![o.clone()], vec![entry])
        .unwrap();
    let fork = store
        .create(NewBranch {
            boundaries: store.branch(parent).unwrap().boundaries,
            ..root(owner(0), chain(&[1, 2, 7]))
        })
        .unwrap();
    let unrelated = store.create(root(owner(0), chain(&[5]))).unwrap();
    let foreign = store.create(root(owner(1), chain(&[1, 2, 3]))).unwrap();

    assert_eq!(store.branch(parent).unwrap().boundaries[0].overrides, [o]);
    for branch in [parent, fork] {
        let read = store.archived(&owner(0), branch, &ref_id).unwrap().unwrap();
        assert_eq!(read.as_bytes(), content.as_bytes());
    }
    for (who, branch) in [
        (owner(0), unrelated),
        (owner(1), parent),
        (owner(1), foreign),
        (owner(0), BranchId(99)),
    ] {
        assert_eq!(store.archived(&who, branch, &ref_id).unwrap(), None);
    }
    assert_eq!(
        store.archived(&owner(0), parent, &RefId([9; 16])).unwrap(),
        None
    );
}

pub fn rejected_advances_write_no_archive_entries(store: impl ProjectionStore) {
    let id = store.create(root(owner(0), chain(&[1, 2]))).unwrap();
    let (o, entry) = archived(1, 2, CONTENT);
    let (_, unreferenced) = archived(0, 1, CONTENT);
    let invalid = |position| StoreError::InvalidOverride { position };

    for (overrides, archive, expected) in [
        (
            vec![Override {
                position: 5,
                ..o.clone()
            }],
            vec![entry.clone()],
            invalid(5),
        ),
        (vec![o.clone()], vec![], invalid(1)),
        (
            vec![
                o.clone(),
                Override {
                    position: 0,
                    original: digest(1),
                    ..o.clone()
                },
            ],
            vec![entry.clone()],
            invalid(0),
        ),
        (
            vec![o.clone()],
            vec![entry.clone(), unreferenced],
            StoreError::InvalidArchive,
        ),
    ] {
        let error = store
            .advance(id, Epoch::ZERO, overrides, archive)
            .unwrap_err();
        assert_eq!(error.to_string(), expected.to_string());
    }
    store.advance(id, Epoch::ZERO, vec![], vec![]).unwrap();
    assert!(matches!(
        store.advance(id, Epoch::ZERO, vec![o], vec![entry]),
        Err(StoreError::StaleEpoch { .. })
    ));

    let branch = store.branch(id).unwrap();
    assert_eq!(branch.epoch, Epoch(1));
    assert!(branch.boundaries[0].overrides.is_empty());
    assert_eq!(store.expire(at(0)).unwrap(), Expired::default());
}

pub fn archiving_an_entry_again_keeps_one_pinned_record(store: impl ProjectionStore) {
    let (o, entry) = archived(1, 2, CONTENT);
    let ref_id = entry.ref_id;
    let first = store.create(root(owner(0), chain(&[1, 2, 3]))).unwrap();
    let second = store.create(root(owner(0), chain(&[1, 2, 4]))).unwrap();
    store
        .advance(first, Epoch::ZERO, vec![o.clone()], vec![entry.clone()])
        .unwrap();
    store
        .advance(
            second,
            Epoch::ZERO,
            vec![o],
            vec![ArchiveEntry {
                content: "a replay never replaces the stored copy".into(),
                ..entry
            }],
        )
        .unwrap();
    store.touch(second, digest(100), at(3_000)).unwrap();

    assert_eq!(
        store.expire(at(2_000)).unwrap(),
        Expired {
            branches: 1,
            records: 0
        }
    );
    assert_eq!(
        store
            .archived(&owner(0), second, &ref_id)
            .unwrap()
            .as_deref(),
        Some(CONTENT)
    );
    assert_eq!(
        store.expire(at(4_000)).unwrap(),
        Expired {
            branches: 1,
            records: 1
        }
    );
}

pub fn purged_records_read_as_missing(store: impl ProjectionStore) {
    let (o, entry) = archived(1, 2, CONTENT);
    let ref_id = entry.ref_id;
    let id = store.create(root(owner(0), chain(&[1, 2]))).unwrap();
    store
        .advance(id, Epoch::ZERO, vec![o.clone()], vec![entry])
        .unwrap();

    assert!(!store.purge(&owner(1), &ref_id).unwrap());
    assert!(store.archived(&owner(0), id, &ref_id).unwrap().is_some());
    assert!(store.purge(&owner(0), &ref_id).unwrap());
    assert!(!store.purge(&owner(0), &ref_id).unwrap());

    assert_eq!(store.archived(&owner(0), id, &ref_id).unwrap(), None);
    assert_eq!(store.branch(id).unwrap().boundaries[0].overrides, [o]);
}

pub fn turns_are_recorded_replaced_discarded_and_inherited(store: impl ProjectionStore) {
    let turn = |position, key, text: &str| Turn {
        position,
        key: digest(key),
        messages: vec![json!({"role": "assistant", "content": text, "n": 1.50})],
    };
    let id = store.create(root(owner(0), chain(&[1, 2, 3]))).unwrap();

    for t in [
        turn(3, 2, "b"),
        turn(3, 1, "a"),
        turn(1, 1, "c"),
        turn(3, 1, "a2"),
    ] {
        store.record_turn(id, t).unwrap();
    }
    assert_eq!(
        store.branch(id).unwrap().turns,
        [turn(1, 1, "c"), turn(3, 1, "a2"), turn(3, 2, "b")]
    );

    store
        .discard_turns(id, &[(3, digest(1)), (9, digest(9))])
        .unwrap();
    let turns = store.branch(id).unwrap().turns;
    assert_eq!(turns, [turn(1, 1, "c"), turn(3, 2, "b")]);

    let fork = store
        .create(NewBranch {
            turns: turns[..1].to_vec(),
            ..root(owner(0), chain(&[1, 2, 7]))
        })
        .unwrap();
    assert_eq!(store.branch(fork).unwrap().turns, [turn(1, 1, "c")]);

    let missing = BranchId(99);
    assert!(matches!(
        store.record_turn(missing, turn(0, 0, "x")),
        Err(StoreError::UnknownBranch(_))
    ));
    assert!(matches!(
        store.discard_turns(missing, &[]),
        Err(StoreError::UnknownBranch(_))
    ));
}
