use std::fs::{self, File};
use std::io::{ErrorKind, Write};
use std::path::{Path, PathBuf};
use std::time::{Duration, SystemTime};

use anyhow::{Context, Result, bail};
use tracing::{info, warn};
use uuid::Uuid;

use crate::archive::create_private;

const STALE_PARTIAL_AGE: Duration = Duration::from_secs(24 * 60 * 60);

// Every store file is written under a hidden partial name, synced, and renamed
// into place, then the directory is synced so the rename itself survives a
// power cut. A reader never sees half a file under a real name.
pub fn write_atomic(path: &Path, bytes: &[u8]) -> Result<()> {
    let directory = path
        .parent()
        .context("store file has no parent directory")?;
    fs::create_dir_all(directory)
        .with_context(|| format!("create directory {}", directory.display()))?;
    let name = path
        .file_name()
        .context("store file has no name")?
        .to_string_lossy();
    let partial = directory.join(format!(".{name}.{}.partial", Uuid::new_v4()));
    let written = (|| {
        let mut file = create_private(&partial)?;
        file.write_all(bytes)
            .with_context(|| format!("write {}", partial.display()))?;
        file.sync_all()
            .with_context(|| format!("sync {}", partial.display()))?;
        fs::rename(&partial, path).with_context(|| format!("publish {}", path.display()))?;
        sync_directory(directory)
    })();
    if written.is_err() {
        remove_if_present(&partial)?;
    }
    written
}

/// The bytes of every file under `path`, the space a store takes. A folder
/// that does not exist takes none. Symlinks are not followed.
pub fn folder_size(path: &Path) -> Result<u64> {
    let entries = match fs::read_dir(path) {
        Ok(entries) => entries,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(0),
        Err(error) => {
            return Err(error).with_context(|| format!("read directory {}", path.display()));
        }
    };
    let mut total = 0;
    for entry in entries {
        let entry = entry.with_context(|| format!("read directory {}", path.display()))?;
        let metadata = entry
            .metadata()
            .with_context(|| format!("read {}", entry.path().display()))?;
        if metadata.is_dir() {
            total += folder_size(&entry.path())?;
        } else if metadata.is_file() {
            total += metadata.len();
        }
    }
    Ok(total)
}

pub fn sync_directory(directory: &Path) -> Result<()> {
    File::open(directory)
        .and_then(|handle| handle.sync_all())
        .with_context(|| format!("sync directory {}", directory.display()))
}

pub fn remove_if_present(path: &Path) -> Result<()> {
    match fs::remove_file(path) {
        Ok(()) => Ok(()),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(()),
        Err(error) => Err(error).with_context(|| format!("remove {}", path.display())),
    }
}

pub fn read(path: &Path) -> Result<Vec<u8>> {
    fs::read(path).with_context(|| format!("read {}", path.display()))
}

/// Files in `directory` whose names end with `suffix`, ignoring hidden names,
/// which are partial writes.
pub fn list(directory: &Path, suffix: &str) -> Result<Vec<PathBuf>> {
    let entries = match fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => {
            return Err(error).with_context(|| format!("read directory {}", directory.display()));
        }
    };
    let mut found = Vec::new();
    for entry in entries {
        let entry = entry.with_context(|| format!("read directory {}", directory.display()))?;
        let name = entry.file_name().to_string_lossy().into_owned();
        if name.starts_with('.') || !name.ends_with(suffix) {
            continue;
        }
        found.push(entry.path());
    }
    found.sort();
    Ok(found)
}

/// Files whose names end with `suffix` in every direct subfolder of
/// `directory`, after stale partial writes there are swept.
pub fn nested_files(directory: &Path, suffix: &str) -> Result<Vec<PathBuf>> {
    let shards = match fs::read_dir(directory) {
        Ok(shards) => shards,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(Vec::new()),
        Err(error) => {
            return Err(error).with_context(|| format!("read directory {}", directory.display()));
        }
    };
    let mut found = Vec::new();
    for shard in shards {
        let shard = shard.with_context(|| format!("read directory {}", directory.display()))?;
        if !shard.file_type()?.is_dir() {
            continue;
        }
        sweep_stale_partials(&shard.path());
        found.extend(list(&shard.path(), suffix)?);
    }
    found.sort();
    Ok(found)
}

pub fn modified(path: &Path) -> Result<SystemTime> {
    fs::metadata(path)
        .and_then(|metadata| metadata.modified())
        .with_context(|| format!("read the age of {}", path.display()))
}

pub fn modified_before(path: &Path, cutoff: SystemTime) -> Result<bool> {
    Ok(modified(path)? < cutoff)
}

pub fn exists(path: &Path) -> Result<bool> {
    match fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == ErrorKind::NotFound => Ok(false),
        Err(error) => Err(error).with_context(|| format!("read {}", path.display())),
    }
}

/// Whether anything but empty folders lies below `path`. A missing folder
/// holds nothing.
pub fn holds_files(path: &Path) -> Result<bool> {
    let entries = match fs::read_dir(path) {
        Ok(entries) => entries,
        Err(error) if error.kind() == ErrorKind::NotFound => return Ok(false),
        Err(error) => return Err(error).with_context(|| format!("read {}", path.display())),
    };
    for entry in entries {
        let entry = entry.with_context(|| format!("read {}", path.display()))?;
        let kind = entry
            .file_type()
            .with_context(|| format!("read {}", entry.path().display()))?;
        if !kind.is_dir() || holds_files(&entry.path())? {
            return Ok(true);
        }
    }
    Ok(false)
}

fn remove_empty(path: &Path) -> Result<()> {
    for entry in fs::read_dir(path).with_context(|| format!("read {}", path.display()))? {
        let entry = entry.with_context(|| format!("read {}", path.display()))?;
        remove_empty(&entry.path())?;
    }
    fs::remove_dir(path).with_context(|| format!("remove the empty folder {}", path.display()))
}

/// Gives the folder `from` the name `to`, and reports whether it moved. A
/// folder already under the new name with nothing in it is replaced.
pub fn move_folder(from: &Path, to: &Path) -> Result<bool> {
    if from == to {
        return Ok(false);
    }
    if !exists(from)? {
        if exists(to)? {
            return Ok(false);
        }
        bail!("neither {} nor {} exists", from.display(), to.display());
    }
    if exists(to)? {
        // A store opened under the new name before the rename, by a listing for
        // example, leaves empty folders. Anything more is a store of its own.
        if holds_files(to)? {
            bail!(
                "{} and {} both hold files, a rename does not merge 2 stores",
                from.display(),
                to.display()
            );
        }
        remove_empty(to)?;
    }
    fs::rename(from, to)
        .with_context(|| format!("rename {} to {}", from.display(), to.display()))?;
    sync_directory(to.parent().context("a destination has no parent folder")?)?;
    Ok(true)
}

// A crashed run or a killed SSH connection leaves partial files behind, and a
// retry writes under a new name, so nothing else removes them. An active
// partial keeps a fresh modification time, so the age guard never removes a
// write that is still running.
pub fn sweep_stale_partials(directory: &Path) {
    let entries = match fs::read_dir(directory) {
        Ok(entries) => entries,
        Err(error) if error.kind() == ErrorKind::NotFound => return,
        Err(error) => {
            warn!(directory = %directory.display(), %error, "could not scan for stale partial files");
            return;
        }
    };
    let cutoff = SystemTime::now() - STALE_PARTIAL_AGE;
    for entry in entries {
        let entry = match entry {
            Ok(entry) => entry,
            Err(error) => {
                warn!(directory = %directory.display(), %error, "could not read a directory entry");
                continue;
            }
        };
        if !is_temporary_name(&entry.file_name().to_string_lossy()) {
            continue;
        }
        let path = entry.path();
        match modified_before(&path, cutoff) {
            Ok(false) => {}
            Ok(true) => match fs::remove_file(&path) {
                Ok(()) => info!(path = %path.display(), "removed stale partial file"),
                Err(error) => {
                    warn!(path = %path.display(), %error, "could not remove stale partial file");
                }
            },
            Err(error) => warn!(%error, "could not read the age of a partial file"),
        }
    }
}

fn is_temporary_name(name: &str) -> bool {
    (name.starts_with('.') && name.ends_with(".partial")) || name.starts_with(".backup-write-test-")
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::os::unix::fs::PermissionsExt;
    use std::time::{Duration, SystemTime};

    use tempfile::tempdir;

    use super::{folder_size, list, sweep_stale_partials, write_atomic};

    #[test]
    fn an_atomic_write_is_private_and_leaves_no_partial() {
        let temporary = tempdir().unwrap();
        let path = temporary.path().join("nested/file.bin");
        write_atomic(&path, b"payload").unwrap();
        assert_eq!(fs::read(&path).unwrap(), b"payload");
        let mode = fs::metadata(&path).unwrap().permissions().mode();
        assert_eq!(mode & 0o777, 0o600);
        assert_eq!(
            fs::read_dir(temporary.path().join("nested"))
                .unwrap()
                .count(),
            1
        );
    }

    #[test]
    fn a_folder_size_counts_every_file_below_it() {
        let temporary = tempdir().unwrap();
        let root = temporary.path().join("store");
        fs::create_dir_all(root.join("packs/ab")).unwrap();
        fs::write(root.join("packs/ab/one.pack"), vec![1u8; 1000]).unwrap();
        fs::write(root.join("recipes.recipe"), vec![2u8; 24]).unwrap();
        assert_eq!(folder_size(&root).unwrap(), 1024);
        assert_eq!(folder_size(&temporary.path().join("missing")).unwrap(), 0);
    }

    #[test]
    fn only_stale_temporary_files_are_swept() {
        let temporary = tempdir().unwrap();
        let directory = temporary.path();
        let stale = directory.join(".pack.partial");
        let probe = directory.join(".backup-write-test-x");
        let fresh = directory.join(".new.partial");
        let real = directory.join("real.pack");
        for path in [&stale, &probe, &fresh, &real] {
            fs::write(path, "x").unwrap();
        }
        let old = SystemTime::now() - Duration::from_secs(2 * 24 * 60 * 60);
        for path in [&stale, &probe, &real] {
            fs::File::open(path).unwrap().set_modified(old).unwrap();
        }

        sweep_stale_partials(directory);

        assert!(!stale.exists());
        assert!(!probe.exists());
        assert!(fresh.exists(), "a fresh partial was removed");
        assert!(real.exists(), "a real file was removed");
        assert_eq!(list(directory, ".pack").unwrap(), vec![real]);
    }
}
