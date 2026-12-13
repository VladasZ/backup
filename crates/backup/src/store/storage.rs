//! The files of one store on its folder, plain or encrypted. Every pack, index
//! file and recipe goes through `seal` and `read`. An encrypted store
//! encrypts a payload before it seals it, so parity repair needs no key, and a
//! pack or index file is named by the hash of its encrypted bytes, so its name
//! can be checked without the key too.

use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex, PoisonError};

use anyhow::{Context, Result, bail};
use tracing::warn;

use super::digest::Digest;
use super::folder::Folder;
use super::seal::{seal, unseal};
use crate::crypt::keyfile::KeyFile;
use crate::crypt::keyring::Keyring;
use crate::crypt::{Cipher, Kind};

pub struct Storage {
    folder: Arc<dyn Folder>,
    vault: Option<Vault>,
}

struct Vault {
    root: PathBuf,
    cipher: Cipher,
    // The keyring of a new store is written only right before its first file,
    // so opening a store to list it never leaves a keyring behind.
    unsaved: Mutex<Option<Keyring>>,
}

pub struct Sealed {
    /// The hash of the stored payload, which names packs and index files.
    pub id: Digest,
    pub bytes: Vec<u8>,
}

impl Storage {
    pub fn plain(folder: Arc<dyn Folder>) -> Self {
        Self {
            folder,
            vault: None,
        }
    }

    /// The storage of the store at `root`. A store is encrypted exactly when
    /// its destination has a key, and any other mix is refused.
    pub fn open(folder: Arc<dyn Folder>, root: &Path, key: Option<&KeyFile>) -> Result<Self> {
        let keyring = Keyring::load(&*folder, root)?;
        let vault = match (key, keyring) {
            (None, None) => None,
            (None, Some(_)) => bail!(
                "{} is an encrypted store, its destination needs the key file",
                root.display()
            ),
            (Some(key), Some(keyring)) => {
                let master = keyring
                    .unlock_with_key_file(key)
                    .with_context(|| format!("open the encrypted store {}", root.display()))?;
                Some(Vault {
                    root: root.to_path_buf(),
                    cipher: Cipher::from_master(&master),
                    unsaved: Mutex::new(None),
                })
            }
            (Some(key), None) => {
                if folder.holds_files(root)? {
                    bail!(
                        "{} holds files but no keyring, an encrypted destination needs an empty folder",
                        root.display()
                    );
                }
                let (keyring, master) = Keyring::create(key)?;
                Some(Vault {
                    root: root.to_path_buf(),
                    cipher: Cipher::from_master(&master),
                    unsaved: Mutex::new(Some(keyring)),
                })
            }
        };
        Ok(Self { folder, vault })
    }

    pub fn folder(&self) -> &dyn Folder {
        &*self.folder
    }

    pub fn shared_folder(&self) -> Arc<dyn Folder> {
        Arc::clone(&self.folder)
    }

    /// The payload as it is stored, encrypted when the store is, and sealed.
    pub fn seal(&self, kind: Kind, name: &str, plain: &[u8]) -> Result<Sealed> {
        let stored = match &self.vault {
            Some(vault) => {
                vault.save_keyring(&*self.folder)?;
                vault.cipher.encrypt(kind, name, plain)?
            }
            None => plain.to_vec(),
        };
        Ok(Sealed {
            id: Digest::of(&stored),
            bytes: seal(&stored)?,
        })
    }

    /// The payload of the file at `path`. With `expected`, the stored bytes
    /// must hash to it. A file that needed parity repair is rewritten healed.
    pub fn read(
        &self,
        path: &Path,
        kind: Kind,
        name: &str,
        expected: Option<Digest>,
    ) -> Result<Vec<u8>> {
        let unsealed = unseal(&self.folder.read(path)?)
            .with_context(|| format!("unseal {}", path.display()))?;
        if let Some(expected) = expected
            && Digest::of(&unsealed.payload) != expected
        {
            bail!(
                "{} {} does not match its name",
                kind.label(),
                path.display()
            );
        }
        if unsealed.repaired > 0 {
            warn!(path = %path.display(), pieces = unsealed.repaired, "repaired a damaged {} from its parity", kind.label());
            self.folder.write_atomic(path, &seal(&unsealed.payload)?)?;
        }
        match &self.vault {
            Some(vault) => vault
                .cipher
                .decrypt(kind, name, &unsealed.payload)
                .with_context(|| format!("read {}", path.display())),
            None => Ok(unsealed.payload),
        }
    }
}

impl Vault {
    fn save_keyring(&self, folder: &dyn Folder) -> Result<()> {
        let mut unsaved = self.unsaved.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(keyring) = unsaved.as_ref() else {
            return Ok(());
        };
        if Keyring::load(folder, &self.root)?.is_some() {
            bail!(
                "another run created the keyring of {} meanwhile, run again",
                self.root.display()
            );
        }
        keyring.save(folder, &self.root)?;
        *unsaved = None;
        Ok(())
    }
}
