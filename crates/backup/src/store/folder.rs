//! Where a store keeps its files. The store code reaches its files only
//! through this trait, so the same code runs on a local folder and, for an
//! encrypted destination, on a remote folder that the agent serves.

use std::fs;
use std::path::{Path, PathBuf};
use std::time::SystemTime;

use anyhow::{Context, Result, bail};

use super::files;

pub trait Folder: Send + Sync {
    /// Creates `root` when it is missing and checks that it is a folder.
    fn prepare(&self, root: &Path) -> Result<()>;
    fn read(&self, path: &Path) -> Result<Vec<u8>>;
    fn write_atomic(&self, path: &Path, bytes: &[u8]) -> Result<()>;
    /// Files in `directory` whose names end with `suffix`, hidden names left out.
    fn list(&self, directory: &Path, suffix: &str) -> Result<Vec<PathBuf>>;
    /// Like `list`, over every direct subfolder of `directory`.
    fn nested_files(&self, directory: &Path, suffix: &str) -> Result<Vec<PathBuf>>;
    fn exists(&self, path: &Path) -> Result<bool>;
    fn modified(&self, path: &Path) -> Result<SystemTime>;
    fn remove_if_present(&self, path: &Path) -> Result<()>;
    fn sweep_stale_partials(&self, directory: &Path) -> Result<()>;
    /// The bytes of every file below `path`.
    fn size(&self, path: &Path) -> Result<u64>;
    fn holds_files(&self, path: &Path) -> Result<bool>;
    fn move_folder(&self, from: &Path, to: &Path) -> Result<bool>;
}

pub struct LocalFolder;

impl Folder for LocalFolder {
    fn prepare(&self, root: &Path) -> Result<()> {
        fs::create_dir_all(root)
            .with_context(|| format!("create destination {}", root.display()))?;
        if !fs::metadata(root)?.is_dir() {
            bail!("destination {} is not a directory", root.display());
        }
        Ok(())
    }

    fn read(&self, path: &Path) -> Result<Vec<u8>> {
        files::read(path)
    }

    fn write_atomic(&self, path: &Path, bytes: &[u8]) -> Result<()> {
        files::write_atomic(path, bytes)
    }

    fn list(&self, directory: &Path, suffix: &str) -> Result<Vec<PathBuf>> {
        files::list(directory, suffix)
    }

    fn nested_files(&self, directory: &Path, suffix: &str) -> Result<Vec<PathBuf>> {
        files::nested_files(directory, suffix)
    }

    fn exists(&self, path: &Path) -> Result<bool> {
        files::exists(path)
    }

    fn modified(&self, path: &Path) -> Result<SystemTime> {
        files::modified(path)
    }

    fn remove_if_present(&self, path: &Path) -> Result<()> {
        files::remove_if_present(path)
    }

    fn sweep_stale_partials(&self, directory: &Path) -> Result<()> {
        files::sweep_stale_partials(directory);
        Ok(())
    }

    fn size(&self, path: &Path) -> Result<u64> {
        files::folder_size(path)
    }

    fn holds_files(&self, path: &Path) -> Result<bool> {
        files::holds_files(path)
    }

    fn move_folder(&self, from: &Path, to: &Path) -> Result<bool> {
        files::move_folder(from, to)
    }
}
