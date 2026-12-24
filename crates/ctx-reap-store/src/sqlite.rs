use std::fs;
use std::path::Path;
use std::sync::{Mutex, MutexGuard, PoisonError};
use std::time::{Duration, SystemTime};

use ctx_reap_core::projection::{
    ArchiveEntry, Boundary, Branch, BranchId, Digest, Epoch, Expired, Match, NewBranch, Override,
    Owner, ProjectionStore, RefId, StoreError, Turn, check_archive, check_boundaries,
    check_overrides,
};
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use sha2::{Digest as _, Sha256};

// `chain.prefix` hashes the owner and every digest up to its position, so one indexed
// lookup answers whether any of the owner's branches shares a prefix of that length
const SCHEMA_V1: &str = "
CREATE TABLE branches (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    owner BLOB NOT NULL,
    length INTEGER NOT NULL,
    epoch INTEGER NOT NULL,
    definitions BLOB NOT NULL,
    last_used INTEGER NOT NULL
);
CREATE INDEX branches_last_used ON branches (last_used);
CREATE TABLE chain (
    branch INTEGER NOT NULL REFERENCES branches (id) ON DELETE CASCADE,
    position INTEGER NOT NULL,
    digest BLOB NOT NULL,
    prefix BLOB NOT NULL,
    PRIMARY KEY (branch, position)
) WITHOUT ROWID;
CREATE INDEX chain_prefix ON chain (prefix);
CREATE TABLE overrides (
    branch INTEGER NOT NULL REFERENCES branches (id) ON DELETE CASCADE,
    epoch INTEGER NOT NULL,
    position INTEGER NOT NULL,
    original BLOB NOT NULL,
    messages TEXT NOT NULL,
    PRIMARY KEY (branch, epoch, position)
) WITHOUT ROWID;
";

// overrides pin the archived outputs they refer to; there is no foreign key, so a
// purged record leaves its receipts in place and reads as unavailable
const ARCHIVE: &str = "
CREATE TABLE archive (
    ref BLOB NOT NULL UNIQUE,
    owner BLOB NOT NULL,
    content BLOB NOT NULL
);
ALTER TABLE overrides ADD COLUMN archived BLOB;
CREATE INDEX overrides_archived ON overrides (archived) WHERE archived IS NOT NULL;
";

const TURNS: &str = "
CREATE TABLE turns (
    branch INTEGER NOT NULL REFERENCES branches (id) ON DELETE CASCADE,
    position INTEGER NOT NULL,
    key BLOB NOT NULL,
    messages TEXT NOT NULL,
    PRIMARY KEY (branch, position, key)
) WITHOUT ROWID;
";

/// the schema version is the number of migrations applied
const MIGRATIONS: &[&str] = &[
    SCHEMA_V1,
    "ALTER TABLE branches ADD COLUMN calibration REAL;",
    ARCHIVE,
    TURNS,
    "ALTER TABLE overrides ADD COLUMN reach INTEGER NOT NULL DEFAULT 0;",
];

pub struct SqliteProjectionStore {
    connection: Mutex<Connection>,
}

trait Sql<T> {
    fn sql(self) -> Result<T, StoreError>;
}

impl<T> Sql<T> for rusqlite::Result<T> {
    fn sql(self) -> Result<T, StoreError> {
        self.map_err(backend)
    }
}

fn backend(error: impl std::error::Error + Send + Sync + 'static) -> StoreError {
    StoreError::Backend(Box::new(error))
}

impl SqliteProjectionStore {
    pub fn open(path: &Path) -> Result<Self, StoreError> {
        if let Some(parent) = path
            .parent()
            .filter(|parent| !parent.as_os_str().is_empty())
        {
            fs::create_dir_all(parent).map_err(backend)?;
        }
        Self::init(Connection::open(path).sql()?)
    }

    pub fn open_in_memory() -> Result<Self, StoreError> {
        Self::init(Connection::open_in_memory().sql()?)
    }

    fn init(mut connection: Connection) -> Result<Self, StoreError> {
        connection.busy_timeout(Duration::from_secs(5)).sql()?;
        connection
            .pragma_update_and_check(None, "journal_mode", "WAL", |_| Ok(()))
            .sql()?;
        connection.pragma_update(None, "foreign_keys", true).sql()?;

        let tx = connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .sql()?;
        let version: i64 = tx
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .sql()?;
        let applied = usize::try_from(version)
            .ok()
            .filter(|&applied| applied <= MIGRATIONS.len())
            .ok_or_else(|| {
                StoreError::Backend(
                    format!("unsupported projection store schema version {version}").into(),
                )
            })?;
        for migration in &MIGRATIONS[applied..] {
            tx.execute_batch(migration).sql()?;
        }
        tx.pragma_update(None, "user_version", MIGRATIONS.len() as i64)
            .sql()?;
        tx.commit().sql()?;
        Ok(Self {
            connection: Mutex::new(connection),
        })
    }

    // a panic mid-transaction drops the transaction, which rolls it back
    fn connection(&self) -> MutexGuard<'_, Connection> {
        self.connection
            .lock()
            .unwrap_or_else(PoisonError::into_inner)
    }

    fn transaction<T>(
        &self,
        behavior: TransactionBehavior,
        work: impl FnOnce(&Transaction) -> Result<T, StoreError>,
    ) -> Result<T, StoreError> {
        let mut connection = self.connection();
        let tx = connection.transaction_with_behavior(behavior).sql()?;
        let value = work(&tx)?;
        tx.commit().sql()?;
        Ok(value)
    }
}

impl ProjectionStore for SqliteProjectionStore {
    fn longest_match(&self, owner: &Owner, chain: &[Digest]) -> Result<Option<Match>, StoreError> {
        let mut prefix = owner.0.0;
        let prefixes: Vec<_> = chain
            .iter()
            .map(|digest| {
                prefix = next_prefix(&prefix, digest);
                prefix
            })
            .collect();

        self.transaction(TransactionBehavior::Deferred, |tx| {
            let mut find = tx
                .prepare_cached(
                    "SELECT c.branch FROM chain c JOIN branches b ON b.id = c.branch
                     WHERE c.prefix = ?1 ORDER BY b.length, b.id LIMIT 1",
                )
                .sql()?;
            // a branch sharing k digests shares every shorter prefix too, so search for k
            let (mut shared, mut upper, mut best) = (0, prefixes.len(), None);
            while shared < upper {
                let length = (shared + upper).div_ceil(2);
                let found: Option<i64> = find
                    .query_row([&prefixes[length - 1][..]], |row| row.get(0))
                    .optional()
                    .sql()?;
                match found {
                    Some(id) => (shared, best) = (length, Some(id)),
                    None => upper = length - 1,
                }
            }
            best.map(|id| {
                Ok(Match {
                    branch: load_branch(tx, id)?,
                    shared,
                })
            })
            .transpose()
        })
    }

    fn branch(&self, id: BranchId) -> Result<Branch, StoreError> {
        self.transaction(TransactionBehavior::Deferred, |tx| {
            load_branch(tx, row_id(id))
        })
    }

    fn create(&self, branch: NewBranch) -> Result<BranchId, StoreError> {
        let epoch = check_boundaries(&branch)?;
        self.transaction(TransactionBehavior::Immediate, |tx| {
            tx.execute(
                "INSERT INTO branches (owner, length, epoch, definitions, last_used, calibration)
                 VALUES (?1, ?2, ?3, ?4, ?5, ?6)",
                params![
                    &branch.owner.0.0[..],
                    branch.chain.len() as i64,
                    epoch.0 as i64,
                    &branch.definitions.0[..],
                    nanos(branch.created),
                    branch.calibration,
                ],
            )
            .sql()?;
            let id = tx.last_insert_rowid();
            insert_chain(tx, id, branch.owner.0.0, 0, &branch.chain)?;
            for boundary in &branch.boundaries {
                insert_overrides(tx, id, boundary.epoch, &boundary.overrides, boundary.reach)?;
            }
            for turn in &branch.turns {
                insert_turn(tx, id, turn)?;
            }
            Ok(BranchId(id as u64))
        })
    }

    fn extend(
        &self,
        id: BranchId,
        expected_len: usize,
        digests: &[Digest],
    ) -> Result<(), StoreError> {
        self.transaction(TransactionBehavior::Immediate, |tx| {
            let (length, owner): (i64, Vec<u8>) = tx
                .query_row(
                    "SELECT length, owner FROM branches WHERE id = ?1",
                    [row_id(id)],
                    |row| Ok((row.get(0)?, row.get(1)?)),
                )
                .optional()
                .sql()?
                .ok_or(StoreError::UnknownBranch(id))?;
            let length = length as usize;
            if length != expected_len {
                return Err(StoreError::StaleChain {
                    expected: expected_len,
                    actual: length,
                });
            }
            let previous = if length == 0 {
                owner
            } else {
                tx.query_row(
                    "SELECT prefix FROM chain WHERE branch = ?1 AND position = ?2",
                    params![row_id(id), length as i64 - 1],
                    |row| row.get(0),
                )
                .sql()?
            };
            insert_chain(tx, row_id(id), bytes(previous)?, length, digests)?;
            tx.execute(
                "UPDATE branches SET length = ?2 WHERE id = ?1",
                params![row_id(id), (length + digests.len()) as i64],
            )
            .sql()?;
            Ok(())
        })
    }

    fn advance(
        &self,
        id: BranchId,
        expected: Epoch,
        overrides: Vec<Override>,
        archive: Vec<ArchiveEntry>,
    ) -> Result<Epoch, StoreError> {
        check_archive(&overrides, &archive)?;
        self.transaction(TransactionBehavior::Immediate, |tx| {
            let (epoch, owner, length): (i64, Vec<u8>, i64) = tx
                .query_row(
                    "SELECT epoch, owner, length FROM branches WHERE id = ?1",
                    [row_id(id)],
                    |row| Ok((row.get(0)?, row.get(1)?, row.get(2)?)),
                )
                .optional()
                .sql()?
                .ok_or(StoreError::UnknownBranch(id))?;
            let actual = Epoch(epoch as u64);
            if actual != expected {
                return Err(StoreError::StaleEpoch { expected, actual });
            }
            check_overrides(&load_chain(tx, row_id(id))?, &overrides)?;
            let mut insert = tx
                .prepare_cached(
                    "INSERT INTO archive (ref, owner, content) VALUES (?1, ?2, ?3)
                     ON CONFLICT (ref) DO NOTHING",
                )
                .sql()?;
            for entry in &archive {
                insert
                    .execute(params![
                        &entry.ref_id.0[..],
                        &owner,
                        entry.content.as_bytes()
                    ])
                    .sql()?;
            }
            let next = actual.next();
            insert_overrides(tx, row_id(id), next, &overrides, length as usize)?;
            tx.execute(
                "UPDATE branches SET epoch = ?2 WHERE id = ?1",
                params![row_id(id), next.0 as i64],
            )
            .sql()?;
            Ok(next)
        })
    }

    fn archived(
        &self,
        owner: &Owner,
        branch: BranchId,
        ref_id: &RefId,
    ) -> Result<Option<String>, StoreError> {
        self.transaction(TransactionBehavior::Deferred, |tx| {
            let content: Option<Vec<u8>> = tx
                .query_row(
                    "SELECT a.content FROM archive a
                     WHERE a.ref = ?1 AND a.owner = ?2 AND EXISTS (
                         SELECT 1 FROM overrides o JOIN branches b ON b.id = o.branch
                         WHERE o.archived = a.ref AND o.branch = ?3 AND b.owner = a.owner
                     )",
                    params![&ref_id.0[..], &owner.0.0[..], row_id(branch)],
                    |row| row.get(0),
                )
                .optional()
                .sql()?;
            content
                .map(|bytes| String::from_utf8(bytes).map_err(backend))
                .transpose()
        })
    }

    fn purge(&self, owner: &Owner, ref_id: &RefId) -> Result<bool, StoreError> {
        self.transaction(TransactionBehavior::Immediate, |tx| {
            let deleted = tx
                .execute(
                    "DELETE FROM archive WHERE ref = ?1 AND owner = ?2",
                    params![&ref_id.0[..], &owner.0.0[..]],
                )
                .sql()?;
            Ok(deleted > 0)
        })
    }

    fn record_turn(&self, id: BranchId, turn: Turn) -> Result<(), StoreError> {
        self.transaction(TransactionBehavior::Immediate, |tx| {
            require_branch(tx, id)?;
            insert_turn(tx, row_id(id), &turn)
        })
    }

    fn discard_turns(&self, id: BranchId, turns: &[(usize, Digest)]) -> Result<(), StoreError> {
        self.transaction(TransactionBehavior::Immediate, |tx| {
            require_branch(tx, id)?;
            let mut delete = tx
                .prepare_cached(
                    "DELETE FROM turns WHERE branch = ?1 AND position = ?2 AND key = ?3",
                )
                .sql()?;
            for (position, key) in turns {
                delete
                    .execute(params![row_id(id), *position as i64, &key.0[..]])
                    .sql()?;
            }
            Ok(())
        })
    }

    fn touch(&self, id: BranchId, definitions: Digest, at: SystemTime) -> Result<(), StoreError> {
        self.transaction(TransactionBehavior::Immediate, |tx| {
            let updated = tx
                .execute(
                    "UPDATE branches SET definitions = ?2, last_used = MAX(last_used, ?3)
                     WHERE id = ?1",
                    params![row_id(id), &definitions.0[..], nanos(at)],
                )
                .sql()?;
            if updated == 0 {
                return Err(StoreError::UnknownBranch(id));
            }
            Ok(())
        })
    }

    fn set_calibration(&self, id: BranchId, calibration: f64) -> Result<(), StoreError> {
        self.transaction(TransactionBehavior::Immediate, |tx| {
            let updated = tx
                .execute(
                    "UPDATE branches SET calibration = ?2 WHERE id = ?1",
                    params![row_id(id), calibration],
                )
                .sql()?;
            if updated == 0 {
                return Err(StoreError::UnknownBranch(id));
            }
            Ok(())
        })
    }

    fn expire(&self, unused_since: SystemTime) -> Result<Expired, StoreError> {
        self.transaction(TransactionBehavior::Immediate, |tx| {
            let branches = tx
                .execute(
                    "DELETE FROM branches WHERE last_used < ?1",
                    [nanos(unused_since)],
                )
                .sql()?;
            let records = tx
                .execute(
                    "DELETE FROM archive WHERE NOT EXISTS (
                         SELECT 1 FROM overrides WHERE archived = archive.ref
                     )",
                    [],
                )
                .sql()?;
            Ok(Expired { branches, records })
        })
    }
}

fn row_id(id: BranchId) -> i64 {
    id.0 as i64
}

fn nanos(time: SystemTime) -> i64 {
    time.duration_since(SystemTime::UNIX_EPOCH)
        .map_or(0, |since| {
            i64::try_from(since.as_nanos()).unwrap_or(i64::MAX)
        })
}

fn time(nanos: i64) -> SystemTime {
    SystemTime::UNIX_EPOCH + Duration::from_nanos(nanos.max(0) as u64)
}

fn bytes(value: Vec<u8>) -> Result<[u8; 32], StoreError> {
    value.try_into().map_err(|value: Vec<u8>| {
        StoreError::Backend(format!("stored digest has {} bytes, expected 32", value.len()).into())
    })
}

fn ref_id(value: Vec<u8>) -> Result<RefId, StoreError> {
    value.try_into().map(RefId).map_err(|value: Vec<u8>| {
        StoreError::Backend(format!("stored ref_id has {} bytes, expected 16", value.len()).into())
    })
}

fn next_prefix(previous: &[u8; 32], digest: &Digest) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(b"ctx-reap chain prefix v1\0");
    hasher.update(previous);
    hasher.update(digest.0);
    hasher.finalize().into()
}

fn insert_chain(
    tx: &Transaction,
    id: i64,
    mut prefix: [u8; 32],
    start: usize,
    digests: &[Digest],
) -> Result<(), StoreError> {
    let mut insert = tx
        .prepare_cached(
            "INSERT INTO chain (branch, position, digest, prefix) VALUES (?1, ?2, ?3, ?4)",
        )
        .sql()?;
    for (offset, digest) in digests.iter().enumerate() {
        prefix = next_prefix(&prefix, digest);
        insert
            .execute(params![
                id,
                (start + offset) as i64,
                &digest.0[..],
                &prefix[..]
            ])
            .sql()?;
    }
    Ok(())
}

fn insert_overrides(
    tx: &Transaction,
    id: i64,
    epoch: Epoch,
    overrides: &[Override],
    reach: usize,
) -> Result<(), StoreError> {
    let mut insert = tx
        .prepare_cached(
            "INSERT INTO overrides (branch, epoch, position, original, messages, archived, reach)
             VALUES (?1, ?2, ?3, ?4, ?5, ?6, ?7)",
        )
        .sql()?;
    for o in overrides {
        let messages = serde_json::to_string(&o.messages).map_err(backend)?;
        insert
            .execute(params![
                id,
                epoch.0 as i64,
                o.position as i64,
                &o.original.0[..],
                messages,
                o.archived.as_ref().map(|ref_id| &ref_id.0[..]),
                reach as i64
            ])
            .sql()?;
    }
    Ok(())
}

fn require_branch(tx: &Transaction, id: BranchId) -> Result<(), StoreError> {
    tx.query_row("SELECT 1 FROM branches WHERE id = ?1", [row_id(id)], |_| {
        Ok(())
    })
    .optional()
    .sql()?
    .ok_or(StoreError::UnknownBranch(id))
}

fn insert_turn(tx: &Transaction, id: i64, turn: &Turn) -> Result<(), StoreError> {
    let messages = serde_json::to_string(&turn.messages).map_err(backend)?;
    tx.prepare_cached(
        "INSERT OR REPLACE INTO turns (branch, position, key, messages) VALUES (?1, ?2, ?3, ?4)",
    )
    .sql()?
    .execute(params![id, turn.position as i64, &turn.key.0[..], messages])
    .sql()?;
    Ok(())
}

fn load_turns(tx: &Transaction, id: i64) -> Result<Vec<Turn>, StoreError> {
    let mut select = tx
        .prepare_cached(
            "SELECT position, key, messages FROM turns WHERE branch = ?1 ORDER BY position, key",
        )
        .sql()?;
    let rows = select
        .query_map([id], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, Vec<u8>>(1)?,
                row.get::<_, String>(2)?,
            ))
        })
        .sql()?;
    rows.map(|row| {
        let (position, key, messages) = row.sql()?;
        Ok(Turn {
            position: position as usize,
            key: Digest(bytes(key)?),
            messages: serde_json::from_str(&messages).map_err(backend)?,
        })
    })
    .collect()
}

fn load_chain(tx: &Transaction, id: i64) -> Result<Vec<Digest>, StoreError> {
    let mut select = tx
        .prepare_cached("SELECT digest FROM chain WHERE branch = ?1 ORDER BY position")
        .sql()?;
    let rows = select
        .query_map([id], |row| row.get::<_, Vec<u8>>(0))
        .sql()?;
    rows.map(|row| Ok(Digest(bytes(row.sql()?)?))).collect()
}

fn load_branch(tx: &Transaction, id: i64) -> Result<Branch, StoreError> {
    let (owner, epoch, definitions, last_used, calibration): (Vec<u8>, i64, Vec<u8>, i64, _) = tx
        .query_row(
            "SELECT owner, epoch, definitions, last_used, calibration FROM branches WHERE id = ?1",
            [id],
            |row| {
                Ok((
                    row.get(0)?,
                    row.get(1)?,
                    row.get(2)?,
                    row.get(3)?,
                    row.get(4)?,
                ))
            },
        )
        .optional()
        .sql()?
        .ok_or(StoreError::UnknownBranch(BranchId(id as u64)))?;

    let mut boundaries: Vec<_> = (1..=epoch as u64)
        .map(|epoch| Boundary {
            epoch: Epoch(epoch),
            overrides: Vec::new(),
            reach: 0,
        })
        .collect();
    let mut select = tx
        .prepare_cached(
            "SELECT epoch, position, original, messages, archived, reach FROM overrides
             WHERE branch = ?1 ORDER BY epoch, position",
        )
        .sql()?;
    let rows = select
        .query_map([id], |row| {
            Ok((
                row.get::<_, i64>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, Vec<u8>>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, Option<Vec<u8>>>(4)?,
                row.get::<_, i64>(5)?,
            ))
        })
        .sql()?;
    for row in rows {
        let (epoch, position, original, messages, archived, reach) = row.sql()?;
        let boundary = boundaries
            .get_mut((epoch as usize).wrapping_sub(1))
            .ok_or_else(|| StoreError::Backend("override beyond the branch epoch".into()))?;
        boundary.reach = reach as usize;
        boundary.overrides.push(Override {
            position: position as usize,
            original: Digest(bytes(original)?),
            messages: serde_json::from_str(&messages).map_err(backend)?,
            archived: archived.map(ref_id).transpose()?,
        });
    }

    Ok(Branch {
        id: BranchId(id as u64),
        owner: Owner(Digest(bytes(owner)?)),
        chain: load_chain(tx, id)?,
        epoch: Epoch(epoch as u64),
        boundaries,
        turns: load_turns(tx, id)?,
        definitions: Digest(bytes(definitions)?),
        last_used: time(last_used),
        calibration,
    })
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;
    use crate::test_dir::TempDir;

    mod conformance {
        ctx_reap_core::projection_store_conformance!(
            crate::SqliteProjectionStore::open_in_memory().unwrap()
        );
    }

    const CONTENT: &str = "line\r\n\0 é 🦀 \u{7f} {\"n\": 1.50}";

    fn at(secs: u64) -> SystemTime {
        SystemTime::UNIX_EPOCH + Duration::from_secs(secs)
    }

    #[test]
    fn branches_survive_reopening_the_database() {
        let dir = TempDir::new("sqlite-reopen");
        let path = dir.0.join("state/projections.sqlite3");
        let owner = Owner(Digest([1; 32]));
        let chain: Vec<_> = (0..5).map(|n| Digest([n; 32])).collect();

        let stored = {
            let store = SqliteProjectionStore::open(&path).unwrap();
            let id = store
                .create(NewBranch::root(
                    owner,
                    chain[..3].to_vec(),
                    Digest([9; 32]),
                    at(1),
                ))
                .unwrap();
            store.extend(id, 3, &chain[3..]).unwrap();
            let message: serde_json::Value =
                serde_json::from_str(r#"{"role":"tool","content":"receipt","n":1.50}"#).unwrap();
            store
                .advance(
                    id,
                    Epoch::ZERO,
                    vec![Override {
                        position: 2,
                        original: chain[2],
                        messages: vec![message, json!({"role": "assistant"})],
                        archived: Some(RefId([4; 16])),
                    }],
                    vec![ArchiveEntry {
                        ref_id: RefId([4; 16]),
                        content: CONTENT.to_owned(),
                    }],
                )
                .unwrap();
            store
                .touch(id, Digest([8; 32]), at(1) + Duration::from_nanos(7))
                .unwrap();
            store.branch(id).unwrap()
        };

        let store = SqliteProjectionStore::open(&path).unwrap();
        assert_eq!(store.branch(stored.id).unwrap(), stored);
        let content = store
            .archived(&owner, stored.id, &RefId([4; 16]))
            .unwrap()
            .unwrap();
        assert_eq!(content.as_bytes(), CONTENT.as_bytes());
        let found = store.longest_match(&owner, &chain).unwrap().unwrap();
        assert_eq!((found.branch.id, found.shared), (stored.id, 5));
        assert_eq!(
            serde_json::to_string(&stored.boundaries[0].overrides[0].messages[0]).unwrap(),
            r#"{"role":"tool","content":"receipt","n":1.50}"#
        );
    }

    #[test]
    fn expiry_removes_chain_and_override_rows() {
        let dir = TempDir::new("sqlite-expire");
        let path = dir.0.join("projections.sqlite3");
        let store = SqliteProjectionStore::open(&path).unwrap();
        let chain = vec![Digest([1; 32]), Digest([2; 32])];
        let id = store
            .create(NewBranch::root(
                Owner(Digest([0; 32])),
                chain.clone(),
                chain[0],
                at(1),
            ))
            .unwrap();
        store
            .advance(
                id,
                Epoch::ZERO,
                vec![Override {
                    position: 0,
                    original: chain[0],
                    messages: vec![],
                    archived: Some(RefId([1; 16])),
                }],
                vec![ArchiveEntry {
                    ref_id: RefId([1; 16]),
                    content: CONTENT.to_owned(),
                }],
            )
            .unwrap();

        store
            .record_turn(
                id,
                Turn {
                    position: 2,
                    key: chain[1],
                    messages: vec![json!({"role": "assistant"})],
                },
            )
            .unwrap();

        assert_eq!(
            store.expire(at(2)).unwrap(),
            Expired {
                branches: 1,
                records: 1
            }
        );

        let raw = Connection::open(&path).unwrap();
        for table in ["branches", "chain", "overrides", "archive", "turns"] {
            let rows: i64 = raw
                .query_row(&format!("SELECT COUNT(*) FROM {table}"), [], |row| {
                    row.get(0)
                })
                .unwrap();
            assert_eq!(rows, 0, "{table}");
        }
    }

    #[test]
    fn migrates_a_version_one_database() {
        let dir = TempDir::new("sqlite-migrate");
        let path = dir.0.join("projections.sqlite3");
        fs::create_dir_all(&dir.0).unwrap();
        {
            let raw = Connection::open(&path).unwrap();
            raw.execute_batch(SCHEMA_V1).unwrap();
            raw.pragma_update(None, "user_version", 1).unwrap();
            raw.execute_batch(
                "INSERT INTO branches (owner, length, epoch, definitions, last_used)
                 VALUES (zeroblob(32), 1, 1, zeroblob(32), 5);
                 INSERT INTO chain (branch, position, digest, prefix)
                 VALUES (1, 0, zeroblob(32), zeroblob(32));
                 INSERT INTO overrides (branch, epoch, position, original, messages)
                 VALUES (1, 1, 0, zeroblob(32), '[]');",
            )
            .unwrap();
        }

        let store = SqliteProjectionStore::open(&path).unwrap();
        let id = BranchId(1);
        assert_eq!(store.branch(id).unwrap().calibration, None);
        assert!(
            store.branch(id).unwrap().boundaries[0].overrides[0]
                .archived
                .is_none()
        );
        store.set_calibration(id, 1.2).unwrap();
        assert_eq!(store.branch(id).unwrap().calibration, Some(1.2));
        let version: i64 = Connection::open(&path)
            .unwrap()
            .pragma_query_value(None, "user_version", |row| row.get(0))
            .unwrap();
        assert_eq!(version, MIGRATIONS.len() as i64);
    }

    #[test]
    fn a_failed_archive_write_rolls_back_the_boundary() {
        let dir = TempDir::new("sqlite-archive-failure");
        let path = dir.0.join("projections.sqlite3");
        let store = SqliteProjectionStore::open(&path).unwrap();
        let chain = vec![Digest([1; 32]), Digest([2; 32])];
        let id = store
            .create(NewBranch::root(
                Owner(Digest([0; 32])),
                chain.clone(),
                chain[0],
                at(1),
            ))
            .unwrap();
        Connection::open(&path)
            .unwrap()
            .execute_batch(
                "CREATE TRIGGER fail_archive BEFORE INSERT ON archive
                 BEGIN SELECT RAISE(ABORT, 'disk full'); END;",
            )
            .unwrap();
        let advance = || {
            store.advance(
                id,
                Epoch::ZERO,
                vec![Override {
                    position: 1,
                    original: chain[1],
                    messages: vec![],
                    archived: Some(RefId([2; 16])),
                }],
                vec![ArchiveEntry {
                    ref_id: RefId([2; 16]),
                    content: CONTENT.to_owned(),
                }],
            )
        };

        assert!(matches!(advance(), Err(StoreError::Backend(_))));
        let branch = store.branch(id).unwrap();
        assert_eq!((branch.epoch, branch.boundaries), (Epoch::ZERO, vec![]));

        Connection::open(&path)
            .unwrap()
            .execute_batch("DROP TRIGGER fail_archive;")
            .unwrap();
        assert_eq!(advance().unwrap(), Epoch(1));
    }

    #[test]
    fn rejects_an_unknown_schema_version() {
        let dir = TempDir::new("sqlite-version");
        let path = dir.0.join("projections.sqlite3");
        drop(SqliteProjectionStore::open(&path).unwrap());
        Connection::open(&path)
            .unwrap()
            .pragma_update(None, "user_version", 99)
            .unwrap();

        assert!(matches!(
            SqliteProjectionStore::open(&path),
            Err(StoreError::Backend(_))
        ));
    }

    #[test]
    fn concurrent_handles_on_one_file_serialize_advances() {
        let dir = TempDir::new("sqlite-handles");
        let path = dir.0.join("projections.sqlite3");
        let chain = vec![Digest([1; 32])];
        let id = SqliteProjectionStore::open(&path)
            .unwrap()
            .create(NewBranch::root(
                Owner(Digest([0; 32])),
                chain.clone(),
                chain[0],
                at(1),
            ))
            .unwrap();

        let committed = std::thread::scope(|scope| {
            let handles: Vec<_> = (0..4)
                .map(|_| {
                    scope.spawn(|| {
                        let store = SqliteProjectionStore::open(&path).unwrap();
                        store.advance(id, Epoch::ZERO, vec![], vec![]).is_ok()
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
    }
}
