//! local proxy state; archived context in SQLite will follow

use std::fs::{self, OpenOptions};
use std::io::{self, Write};
use std::path::Path;

use ctx_reap_core::projection::{OWNER_KEY_LEN, OwnerKey};

/// reads the owner key at `path`, generating it on first run
pub fn load_or_create_owner_key(path: &Path) -> io::Result<OwnerKey> {
    match read_owner_key(path) {
        Err(error) if error.kind() == io::ErrorKind::NotFound => {}
        result => return result,
    }

    let mut bytes = [0; OWNER_KEY_LEN];
    getrandom::fill(&mut bytes).map_err(io::Error::other)?;
    if let Some(parent) = path
        .parent()
        .filter(|parent| !parent.as_os_str().is_empty())
    {
        fs::create_dir_all(parent)?;
    }
    let file_name = path.file_name().ok_or_else(|| {
        io::Error::new(
            io::ErrorKind::InvalidInput,
            "owner key path has no file name",
        )
    })?;
    let staging = path.with_file_name(format!(
        ".{}.{:016x}",
        file_name.to_string_lossy(),
        getrandom::u64().map_err(io::Error::other)?
    ));

    let written = write_private(&staging, &bytes);
    // the link refuses to replace an existing key, so processes starting together keep one
    let linked = written.and_then(|()| fs::hard_link(&staging, path));
    let _ = fs::remove_file(&staging);
    match linked {
        Ok(()) => Ok(OwnerKey::from_bytes(bytes)),
        Err(error) if error.kind() == io::ErrorKind::AlreadyExists => read_owner_key(path),
        Err(error) => Err(error),
    }
}

fn read_owner_key(path: &Path) -> io::Result<OwnerKey> {
    let bytes = fs::read(path)?;
    let bytes = bytes.try_into().map_err(|_| {
        io::Error::new(
            io::ErrorKind::InvalidData,
            format!("{} must hold exactly {OWNER_KEY_LEN} bytes", path.display()),
        )
    })?;
    Ok(OwnerKey::from_bytes(bytes))
}

fn write_private(path: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut options = OpenOptions::new();
    options.write(true).create_new(true);
    #[cfg(unix)]
    std::os::unix::fs::OpenOptionsExt::mode(&mut options, 0o600);
    let mut file = options.open(path)?;
    file.write_all(bytes)?;
    file.sync_all()
}

#[cfg(test)]
mod tests {
    use std::path::PathBuf;
    use std::sync::{Arc, Barrier};
    use std::thread;

    use super::*;

    struct TempDir(PathBuf);

    impl TempDir {
        fn new(name: &str) -> Self {
            let dir =
                std::env::temp_dir().join(format!("ctx-reap-store-{}-{name}", std::process::id()));
            let _ = fs::remove_dir_all(&dir);
            Self(dir)
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    fn creates_a_private_key_once_and_reloads_it() {
        let dir = TempDir::new("reload");
        let path = dir.0.join("state/owner.key");

        let created = load_or_create_owner_key(&path).unwrap();
        assert_eq!(load_or_create_owner_key(&path).unwrap(), created);
        assert_eq!(fs::read(&path).unwrap(), created.as_bytes());
        assert_eq!(fs::read_dir(path.parent().unwrap()).unwrap().count(), 1);
        #[cfg(unix)]
        {
            use std::os::unix::fs::PermissionsExt;
            assert_eq!(
                fs::metadata(&path).unwrap().permissions().mode() & 0o777,
                0o600
            );
        }
    }

    #[test]
    fn rejects_a_key_of_the_wrong_length() {
        let dir = TempDir::new("length");
        fs::create_dir_all(&dir.0).unwrap();
        let path = dir.0.join("owner.key");
        fs::write(&path, b"short").unwrap();

        let error = load_or_create_owner_key(&path).unwrap_err();
        assert_eq!(error.kind(), io::ErrorKind::InvalidData);
        assert_eq!(fs::read(&path).unwrap(), b"short");
    }

    #[test]
    fn concurrent_first_runs_agree_on_one_key() {
        let dir = TempDir::new("concurrent");
        let path = Arc::new(dir.0.join("owner.key"));
        let barrier = Arc::new(Barrier::new(8));

        let keys: Vec<_> = (0..8)
            .map(|_| {
                let (path, barrier) = (Arc::clone(&path), Arc::clone(&barrier));
                thread::spawn(move || {
                    barrier.wait();
                    load_or_create_owner_key(&path).unwrap()
                })
            })
            .collect::<Vec<_>>()
            .into_iter()
            .map(|handle| handle.join().unwrap())
            .collect();

        assert!(keys.iter().all(|key| *key == keys[0]));
        assert_eq!(fs::read_dir(&dir.0).unwrap().count(), 1);
    }
}
