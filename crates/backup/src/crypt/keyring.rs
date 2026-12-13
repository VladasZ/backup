//! The keyring of an encrypted store holds its random master key, locked once
//! for each way to open the store: the key file the daemon uses, and a
//! passphrase for when the key file is lost. Either one alone opens the store.
//! Losing the keyring loses the store, so it is kept in 2 copies in the store
//! root, each sealed with parity, and a damaged copy is rewritten from the
//! other whenever it is read.

use std::path::Path;

use anyhow::{Context, Result, anyhow, bail};
use argon2::{Algorithm, Argon2, Params, Version};
use serde::{Deserialize, Serialize};
use tracing::warn;
use zeroize::Zeroizing;

use super::keyfile::KeyFile;
use super::{KEY_LEN, SecretKey, aead_for, lock, random_bytes, random_key, unlock};
use crate::store::folder::Folder;
use crate::store::seal::{seal, unseal};

pub const KEYRING: &str = "keyring";
pub const KEYRING_COPY: &str = "keyring.copy";
const VERSION: u32 = 1;
const SALT_LEN: usize = 16;

// Argon2id settings for a new passphrase slot. A slot stores its own
// settings, so they can grow later without breaking older keyrings. Unit
// tests use a small memory size to stay fast in a debug build.
#[cfg(not(test))]
const MEMORY_KIB: u32 = 64 * 1024;
#[cfg(test)]
const MEMORY_KIB: u32 = 1024;
const ITERATIONS: u32 = 3;
const LANES: u32 = 1;

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(deny_unknown_fields)]
pub struct Keyring {
    version: u32,
    slots: Vec<Slot>,
}

#[derive(Clone, Debug, Deserialize, PartialEq, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum Slot {
    KeyFile {
        locked: String,
    },
    Passphrase {
        salt: String,
        memory_kib: u32,
        iterations: u32,
        lanes: u32,
        locked: String,
    },
}

impl Keyring {
    /// A keyring for a new store, with a new master key that `key_file` opens.
    pub fn create(key_file: &KeyFile) -> Result<(Self, SecretKey)> {
        let master = random_key()?;
        let mut keyring = Self {
            version: VERSION,
            slots: Vec::new(),
        };
        keyring.add_key_file(&master, key_file)?;
        Ok((keyring, master))
    }

    pub fn unlock_with_key_file(&self, key_file: &KeyFile) -> Result<SecretKey> {
        let slot_key = key_file.slot_key();
        for slot in &self.slots {
            if let Slot::KeyFile { locked } = slot
                && let Ok(master) = open_slot(&slot_key, KEY_FILE_AAD, locked)
            {
                return Ok(master);
            }
        }
        bail!(
            "the key file {} does not open this store",
            key_file.path().display()
        )
    }

    pub fn unlock_with_passphrase(&self, passphrase: &str) -> Result<SecretKey> {
        let mut tried = false;
        for slot in &self.slots {
            if let Slot::Passphrase {
                salt,
                memory_kib,
                iterations,
                lanes,
                locked,
            } = slot
            {
                tried = true;
                let salt = hex::decode(salt).context("decode a passphrase salt")?;
                let slot_key = stretch(passphrase, &salt, *memory_kib, *iterations, *lanes)?;
                if let Ok(master) = open_slot(&slot_key, PASSPHRASE_AAD, locked) {
                    return Ok(master);
                }
            }
        }
        if !tried {
            bail!("this store has no passphrase");
        }
        bail!("the passphrase does not open this store")
    }

    pub fn has_passphrase(&self) -> bool {
        self.slots
            .iter()
            .any(|slot| matches!(slot, Slot::Passphrase { .. }))
    }

    /// Replaces the passphrase slot with one for `passphrase`.
    pub fn set_passphrase(&mut self, master: &SecretKey, passphrase: &str) -> Result<()> {
        let salt: [u8; SALT_LEN] = random_bytes()?;
        let slot_key = stretch(passphrase, &salt, MEMORY_KIB, ITERATIONS, LANES)?;
        let locked = lock_slot(&slot_key, PASSPHRASE_AAD, master)?;
        self.slots
            .retain(|slot| !matches!(slot, Slot::Passphrase { .. }));
        self.slots.push(Slot::Passphrase {
            salt: hex::encode(salt),
            memory_kib: MEMORY_KIB,
            iterations: ITERATIONS,
            lanes: LANES,
            locked,
        });
        Ok(())
    }

    /// Replaces every key file slot with one for `key_file`, for a key file
    /// that was lost. The passphrase slot stays.
    pub fn replace_key_files(&mut self, master: &SecretKey, key_file: &KeyFile) -> Result<()> {
        self.slots
            .retain(|slot| !matches!(slot, Slot::KeyFile { .. }));
        self.add_key_file(master, key_file)
    }

    fn add_key_file(&mut self, master: &SecretKey, key_file: &KeyFile) -> Result<()> {
        let locked = lock_slot(&key_file.slot_key(), KEY_FILE_AAD, master)?;
        self.slots.push(Slot::KeyFile { locked });
        Ok(())
    }

    /// The keyring of the store at `root`, or `None` for a store with no
    /// keyring, which is a plain store or a new one.
    pub fn load(folder: &dyn Folder, root: &Path) -> Result<Option<Self>> {
        let main = read_copy(folder, &root.join(KEYRING));
        let copy = read_copy(folder, &root.join(KEYRING_COPY));
        let (keyring, main_ok, copy_ok) = match (&main, &copy) {
            (Copy::Missing, Copy::Missing) => return Ok(None),
            (Copy::Good { keyring, healed }, other) => {
                let copy_ok =
                    matches!(other, Copy::Good { keyring: same, healed: false } if same == keyring);
                (keyring.clone(), !healed, copy_ok)
            }
            (_, Copy::Good { keyring, healed }) => (keyring.clone(), false, !healed),
            _ => bail!(
                "both copies of the keyring of {} are lost or damaged: {}; {}",
                root.display(),
                main.describe(),
                copy.describe()
            ),
        };
        if !main_ok {
            warn!(root = %root.display(), "rewriting the damaged or missing keyring of a store");
            keyring.write(folder, &root.join(KEYRING))?;
        }
        if !copy_ok {
            warn!(root = %root.display(), "rewriting the damaged, missing or old copy of a keyring");
            keyring.write(folder, &root.join(KEYRING_COPY))?;
        }
        Ok(Some(keyring))
    }

    /// Writes the keyring, then its copy, so a stop between the 2 leaves one
    /// whole keyring that the next load copies over the other.
    pub fn save(&self, folder: &dyn Folder, root: &Path) -> Result<()> {
        self.write(folder, &root.join(KEYRING))?;
        self.write(folder, &root.join(KEYRING_COPY))
    }

    fn write(&self, folder: &dyn Folder, path: &Path) -> Result<()> {
        let payload = serde_json::to_vec(self).context("encode the keyring")?;
        folder.write_atomic(path, &seal(&payload)?)
    }
}

/// Sets the passphrase of the store at `root`, which `key_file` opens. A store
/// with no keyring yet gets one, when its folder is still empty.
pub fn set_passphrase(
    folder: &dyn Folder,
    root: &Path,
    key_file: &KeyFile,
    passphrase: &str,
) -> Result<()> {
    let (mut keyring, master) = match Keyring::load(folder, root)? {
        Some(keyring) => {
            let master = keyring.unlock_with_key_file(key_file)?;
            (keyring, master)
        }
        None => {
            if folder.holds_files(root)? {
                bail!(
                    "{} holds files but no keyring, it is not an encrypted store",
                    root.display()
                );
            }
            Keyring::create(key_file)?
        }
    };
    keyring.set_passphrase(&master, passphrase)?;
    keyring.save(folder, root)
}

/// Opens the store at `root` with its passphrase and makes `key_file` its
/// only key file, for when the old one is lost.
pub fn replace_key_file(
    folder: &dyn Folder,
    root: &Path,
    passphrase: &str,
    key_file: &KeyFile,
) -> Result<()> {
    let mut keyring = Keyring::load(folder, root)?.with_context(|| {
        format!(
            "{} has no keyring, it is not an encrypted store",
            root.display()
        )
    })?;
    let master = keyring.unlock_with_passphrase(passphrase)?;
    keyring.replace_key_files(&master, key_file)?;
    keyring.save(folder, root)
}

const KEY_FILE_AAD: &[u8] = b"backup/1/slot/key_file";
const PASSPHRASE_AAD: &[u8] = b"backup/1/slot/passphrase";

fn lock_slot(slot_key: &SecretKey, aad: &[u8], master: &SecretKey) -> Result<String> {
    Ok(hex::encode(lock(&aead_for(slot_key), aad, &**master)?))
}

fn open_slot(slot_key: &SecretKey, aad: &[u8], locked: &str) -> Result<SecretKey> {
    let locked = hex::decode(locked).context("decode a keyring slot")?;
    let opened = Zeroizing::new(unlock(&aead_for(slot_key), aad, &locked)?);
    let mut master = Zeroizing::new([0; KEY_LEN]);
    if opened.len() != KEY_LEN {
        bail!("a keyring slot holds a key of the wrong length");
    }
    master.copy_from_slice(&opened);
    Ok(master)
}

fn stretch(
    passphrase: &str,
    salt: &[u8],
    memory_kib: u32,
    iterations: u32,
    lanes: u32,
) -> Result<SecretKey> {
    let params = Params::new(memory_kib, iterations, lanes, Some(KEY_LEN))
        .map_err(|error| anyhow!("invalid passphrase settings: {error}"))?;
    let mut key = Zeroizing::new([0; KEY_LEN]);
    Argon2::new(Algorithm::Argon2id, Version::V0x13, params)
        .hash_password_into(passphrase.as_bytes(), salt, &mut *key)
        .map_err(|error| anyhow!("stretch the passphrase: {error}"))?;
    Ok(key)
}

enum Copy {
    Missing,
    Damaged(String),
    Good { keyring: Keyring, healed: bool },
}

impl Copy {
    fn describe(&self) -> String {
        match self {
            Self::Missing => "missing".to_owned(),
            Self::Damaged(error) => error.clone(),
            Self::Good { .. } => "intact".to_owned(),
        }
    }
}

fn read_copy(folder: &dyn Folder, path: &Path) -> Copy {
    match folder.exists(path) {
        Ok(false) => return Copy::Missing,
        Ok(true) => {}
        Err(error) => return Copy::Damaged(format!("{error:#}")),
    }
    let parsed = folder
        .read(path)
        .and_then(|bytes| unseal(&bytes).with_context(|| format!("unseal {}", path.display())))
        .and_then(|unsealed| {
            let keyring: Keyring = serde_json::from_slice(&unsealed.payload)
                .with_context(|| format!("decode {}", path.display()))?;
            if keyring.version != VERSION {
                bail!(
                    "{} has keyring version {}, this build reads {VERSION}",
                    path.display(),
                    keyring.version
                );
            }
            Ok((keyring, unsealed.repaired > 0))
        });
    match parsed {
        Ok((keyring, healed)) => Copy::Good { keyring, healed },
        Err(error) => Copy::Damaged(format!("{error:#}")),
    }
}
