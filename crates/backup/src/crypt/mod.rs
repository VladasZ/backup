//! Encryption of the files of an encrypted store. Each file is encrypted as a
//! whole with XChaCha20-Poly1305 under a fresh random nonce, with its kind and
//! name bound in as associated data, so a host that holds the store cannot
//! read a file, change it, or swap one file for another unnoticed.

pub mod keyfile;
pub mod keyring;
pub mod passphrase;

#[cfg(test)]
mod tests;

use anyhow::{Context, Result, anyhow, bail};
use chacha20poly1305::aead::{Aead, Payload};
use chacha20poly1305::{Key, KeyInit, XChaCha20Poly1305, XNonce};
use zeroize::Zeroizing;

pub const KEY_LEN: usize = 32;
const NONCE_LEN: usize = 24;
const MAGIC: &[u8; 8] = b"BKCRYPT1";
const DATA_KEY_CONTEXT: &str = "github.com/VladasZ/backup 2026-12-13 store data key";

pub type SecretKey = Zeroizing<[u8; KEY_LEN]>;

#[derive(Clone, Copy, Debug)]
pub enum Kind {
    Pack,
    Index,
    Recipe,
}

impl Kind {
    pub fn label(self) -> &'static str {
        match self {
            Self::Pack => "pack",
            Self::Index => "index file",
            Self::Recipe => "recipe",
        }
    }

    fn tag(self) -> &'static str {
        match self {
            Self::Pack => "pack",
            Self::Index => "index",
            Self::Recipe => "recipe",
        }
    }
}

pub struct Cipher {
    aead: XChaCha20Poly1305,
}

impl Cipher {
    pub fn from_master(master: &SecretKey) -> Self {
        let data = Zeroizing::new(blake3::derive_key(DATA_KEY_CONTEXT, &**master));
        Self {
            aead: aead_for(&data),
        }
    }

    pub fn encrypt(&self, kind: Kind, name: &str, plain: &[u8]) -> Result<Vec<u8>> {
        lock(&self.aead, &file_aad(kind, name), plain)
    }

    pub fn decrypt(&self, kind: Kind, name: &str, stored: &[u8]) -> Result<Vec<u8>> {
        unlock(&self.aead, &file_aad(kind, name), stored)
            .with_context(|| format!("decrypt the {}", kind.label()))
    }
}

fn file_aad(kind: Kind, name: &str) -> Vec<u8> {
    format!("backup/1/{}/{name}", kind.tag()).into_bytes()
}

pub(crate) fn aead_for(key: &SecretKey) -> XChaCha20Poly1305 {
    XChaCha20Poly1305::new(&Key::from(**key))
}

pub fn random_key() -> Result<SecretKey> {
    let mut key = Zeroizing::new([0; KEY_LEN]);
    getrandom::fill(&mut *key).map_err(|error| anyhow!("read random bytes: {error}"))?;
    Ok(key)
}

pub(crate) fn random_bytes<const N: usize>() -> Result<[u8; N]> {
    let mut bytes = [0; N];
    getrandom::fill(&mut bytes).map_err(|error| anyhow!("read random bytes: {error}"))?;
    Ok(bytes)
}

/// The magic, the nonce, then the ciphertext with its tag.
pub(crate) fn lock(aead: &XChaCha20Poly1305, aad: &[u8], plain: &[u8]) -> Result<Vec<u8>> {
    let nonce: [u8; NONCE_LEN] = random_bytes()?;
    let ciphertext = aead
        .encrypt(&XNonce::from(nonce), Payload { msg: plain, aad })
        .map_err(|_| anyhow!("encryption failed"))?;
    let mut stored = Vec::with_capacity(MAGIC.len() + NONCE_LEN + ciphertext.len());
    stored.extend_from_slice(MAGIC);
    stored.extend_from_slice(&nonce);
    stored.extend_from_slice(&ciphertext);
    Ok(stored)
}

pub(crate) fn unlock(aead: &XChaCha20Poly1305, aad: &[u8], stored: &[u8]) -> Result<Vec<u8>> {
    let body = stored
        .strip_prefix(MAGIC.as_slice())
        .context("the bytes were not encrypted by this tool")?;
    if body.len() < NONCE_LEN {
        bail!("the encrypted bytes are cut short");
    }
    let (nonce, ciphertext) = body.split_at(NONCE_LEN);
    let nonce: [u8; NONCE_LEN] = nonce.try_into()?;
    aead.decrypt(
        &XNonce::from(nonce),
        Payload {
            msg: ciphertext,
            aad,
        },
    )
    .map_err(|_| anyhow!("the key does not open them, or they were changed"))
}
