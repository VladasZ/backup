//! The commands for the keys of encrypted destinations.

use std::fs;
use std::path::Path;

use anyhow::{Context, Result, bail};
use serde::Serialize;
use tracing::warn;

use crate::config::{Config, Destination};
use crate::crypt::keyfile::KeyFile;
use crate::crypt::keyring::{Keyring, replace_key_file, set_passphrase};
use crate::crypt::passphrase;
use crate::destination::folder;
use crate::location::Location;

#[derive(Debug, Serialize)]
pub struct KeyReport {
    pub key_file: String,
    pub destination: Option<String>,
}

pub fn new_key(path: &Path) -> Result<KeyReport> {
    KeyFile::generate(path)?;
    Ok(KeyReport {
        key_file: path.display().to_string(),
        destination: None,
    })
}

/// Sets the passphrase that opens an encrypted destination of `job` when its
/// key file is lost.
pub fn passphrase(config: &Config, job: &str, wanted: Option<&Location>) -> Result<KeyReport> {
    let (destination, key_path) = encrypted(config, job, wanted)?;
    let key = KeyFile::load(key_path)?;
    let passphrase = passphrase::read_new()?;
    let folder = folder(&destination.location)?;
    set_passphrase(&*folder, destination.location.path(), &key, &passphrase)?;
    Ok(KeyReport {
        key_file: key_path.display().to_string(),
        destination: Some(destination.to_string()),
    })
}

/// Writes a new key file for an encrypted destination of `job`, opened by its
/// passphrase, at the path its configuration names. Every other key file of
/// the destination stops opening it.
pub fn recover(config: &Config, job: &str, wanted: Option<&Location>) -> Result<KeyReport> {
    let (destination, key_path) = encrypted(config, job, wanted)?;
    if key_path.exists() {
        bail!(
            "{} already exists, move it away first, since recover writes the new key file there",
            key_path.display()
        );
    }
    let passphrase = passphrase::read_existing()?;
    let folder = folder(&destination.location)?;
    let root = destination.location.path();
    Keyring::load(&*folder, root)?
        .with_context(|| format!("{destination} has no keyring, it is not an encrypted store"))?
        .unlock_with_passphrase(&passphrase)?;
    let key = KeyFile::generate(key_path)?;
    if let Err(error) = replace_key_file(&*folder, root, &passphrase, &key) {
        if let Err(cleanup) = fs::remove_file(key_path) {
            warn!(path = %key_path.display(), %cleanup, "could not remove the unused new key file");
        }
        return Err(error);
    }
    Ok(KeyReport {
        key_file: key_path.display().to_string(),
        destination: Some(destination.to_string()),
    })
}

/// The encrypted destination of `job` at `wanted`, or its only one.
fn encrypted<'config>(
    config: &'config Config,
    job: &str,
    wanted: Option<&Location>,
) -> Result<(&'config Destination, &'config Path)> {
    let job = config.job(job)?;
    let encrypted: Vec<_> = job
        .destinations
        .iter()
        .filter_map(|destination| Some((destination, destination.key.as_deref()?)))
        .collect();
    match wanted {
        Some(location) => encrypted
            .into_iter()
            .find(|(destination, _)| destination.location == *location)
            .with_context(|| format!("job {:?} has no encrypted destination {location}", job.name)),
        None => match encrypted.as_slice() {
            [only] => Ok(*only),
            [] => bail!("job {:?} has no encrypted destination", job.name),
            several => bail!(
                "job {:?} has {} encrypted destinations, name one with --destination",
                job.name,
                several.len()
            ),
        },
    }
}
