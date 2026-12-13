//! A key file holds the 32 random bytes that open every encrypted store whose
//! destination names it, written as 64 hex digits on one line, so the file can
//! also be kept in a password manager.

use std::fs::{self, OpenOptions};
use std::io::Write;
use std::os::unix::fs::{OpenOptionsExt, PermissionsExt};
use std::path::{Path, PathBuf};

use anyhow::{Context, Result, bail};
use zeroize::Zeroizing;

use super::{KEY_LEN, SecretKey, random_key};

const SLOT_CONTEXT: &str = "github.com/VladasZ/backup 2026-12-13 key file slot";

pub struct KeyFile {
    path: PathBuf,
    key: SecretKey,
}

impl KeyFile {
    pub fn load(path: &Path) -> Result<Self> {
        let metadata =
            fs::metadata(path).with_context(|| format!("read key file {}", path.display()))?;
        if metadata.permissions().mode() & 0o077 != 0 {
            bail!(
                "key file {} can be read by other users, make it private with chmod 600",
                path.display()
            );
        }
        let text = Zeroizing::new(
            fs::read_to_string(path)
                .with_context(|| format!("read key file {}", path.display()))?,
        );
        let mut key = Zeroizing::new([0; KEY_LEN]);
        hex::decode_to_slice(text.trim(), &mut *key)
            .with_context(|| format!("key file {} does not hold 64 hex digits", path.display()))?;
        Ok(Self {
            path: path.to_path_buf(),
            key,
        })
    }

    /// Writes a new random key to `path`, readable only by its owner. An
    /// existing file is never replaced, since it may be the only key of a store.
    pub fn generate(path: &Path) -> Result<Self> {
        let key = random_key()?;
        let mut text = Zeroizing::new(hex::encode(key.as_slice()));
        text.push('\n');
        let mut file = OpenOptions::new()
            .write(true)
            .create_new(true)
            .mode(0o600)
            .open(path)
            .with_context(|| format!("create key file {}", path.display()))?;
        file.write_all(text.as_bytes())
            .with_context(|| format!("write key file {}", path.display()))?;
        file.sync_all()
            .with_context(|| format!("sync key file {}", path.display()))?;
        Ok(Self {
            path: path.to_path_buf(),
            key,
        })
    }

    pub fn path(&self) -> &Path {
        &self.path
    }

    /// The key that locks this key file's slot in a keyring.
    pub fn slot_key(&self) -> SecretKey {
        Zeroizing::new(blake3::derive_key(SLOT_CONTEXT, &*self.key))
    }
}
