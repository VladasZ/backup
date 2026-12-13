//! Operations on one destination. A plain remote destination runs the store
//! code inside its agent. Every other destination runs it here: a local one on
//! its folder, an encrypted remote one on a folder the agent only serves, so
//! the remote host never sees a key or a plain byte.

use std::collections::HashSet;
use std::io::Read;
use std::path::Path;
use std::sync::Arc;

use anyhow::{Context, Result, bail};

use crate::archive::verify_stream;
use crate::config::{BackupJob, Destination};
use crate::crypt::keyfile::KeyFile;
use crate::location::{Location, SshLocation};
use crate::ssh::{self, RemoteFolder, RemoteSource, SshRepair};
use crate::store::check::{StoreCheck, check_store, finish_repair, put_repaired};
use crate::store::digest::Digest;
use crate::store::files::folder_size;
use crate::store::folder::{Folder, LocalFolder};
use crate::store::gc::apply_retention;
use crate::store::import::{ImportReport, import_group, legacy_names};
use crate::store::recipe::{Recipe, RecipeInfo};
use crate::store::rename::{RenameReport, rename_job};
use crate::store::{Store, StoreWriter};
use crate::stream::{ChunkSource, RecipeStream, SourceRef};

/// Where the store code of a destination runs.
pub enum Target<'destination> {
    Agent(&'destination SshLocation),
    Here(Store),
}

pub fn target(destination: &Destination) -> Result<Target<'_>> {
    match (&destination.location, &destination.key) {
        (Location::Ssh(remote), None) => Ok(Target::Agent(remote)),
        (Location::Local(path), None) => Ok(Target::Here(Store::open(path)?)),
        (location, Some(key)) => Ok(Target::Here(open_encrypted(location, key)?)),
    }
}

/// The folder a destination's files live in, local or served by the agent.
pub fn folder(location: &Location) -> Result<Arc<dyn Folder>> {
    Ok(match location {
        Location::Local(_) => Arc::new(LocalFolder),
        Location::Ssh(remote) => Arc::new(RemoteFolder::connect(remote)?),
    })
}

fn open_encrypted(location: &Location, key: &Path) -> Result<Store> {
    let key = KeyFile::load(key)?;
    Store::open_in(folder(location)?, location.path(), Some(&key))
        .with_context(|| format!("open the encrypted destination {location}"))
}

pub fn list(destination: &Destination, job: Option<&str>) -> Result<Vec<RecipeInfo>> {
    match target(destination)? {
        Target::Here(mut store) => store.list_sized(job),
        Target::Agent(remote) => ssh::list(remote, job),
    }
}

pub fn chunk_ids(destination: &Destination) -> Result<HashSet<Digest>> {
    match target(destination)? {
        Target::Here(mut store) => store.chunk_ids(),
        Target::Agent(remote) => ssh::chunk_ids(remote),
    }
}

pub fn read_recipe(destination: &Destination, name: &str) -> Result<Recipe> {
    match target(destination)? {
        Target::Here(store) => store.read_recipe(name),
        Target::Agent(remote) => ssh::read_recipe(remote, name),
    }
}

/// A chunk source for a destination. A remote one streams `order` over one
/// connection when the chunks are then read in that order.
pub fn open_source(destination: &Destination, order: &[Digest]) -> Result<Box<dyn ChunkSource>> {
    match target(destination)? {
        Target::Here(store) => Ok(Box::new(store)),
        Target::Agent(remote) => {
            let mut source = RemoteSource::new(remote);
            source.prefetch(order)?;
            Ok(Box::new(source))
        }
    }
}

pub fn check(destination: &Destination) -> Result<StoreCheck> {
    match target(destination)? {
        Target::Here(mut store) => check_store(&mut store),
        Target::Agent(remote) => ssh::check(remote),
    }
}

/// Takes good copies of chunks a check found bad, then retires the damaged
/// packs and writes back lost recipes.
pub enum Repair {
    Local {
        writer: Box<StoreWriter>,
        damaged: Vec<Digest>,
        recipes: Vec<Recipe>,
    },
    Remote(SshRepair),
}

impl Repair {
    pub fn open(destination: &Destination, damaged: &[Digest], recipes: &[Recipe]) -> Result<Self> {
        Ok(match target(destination)? {
            Target::Here(store) => Self::Local {
                writer: Box::new(store.into_writer()),
                damaged: damaged.to_vec(),
                recipes: recipes.to_vec(),
            },
            Target::Agent(remote) => Self::Remote(SshRepair::open(remote, damaged, recipes)?),
        })
    }

    pub fn put(&mut self, id: &Digest, bytes: &[u8]) -> Result<()> {
        match self {
            Self::Local { writer, .. } => put_repaired(writer, id, bytes),
            Self::Remote(repair) => repair.put(id, bytes),
        }
    }

    pub fn finish(self) -> Result<()> {
        match self {
            Self::Local {
                writer,
                damaged,
                recipes,
            } => finish_repair((*writer).finish()?, &damaged, &recipes).map(drop),
            Self::Remote(repair) => repair.finish(),
        }
    }
}

/// Rebuilds one backup from this destination alone and reads it as a tar.
pub fn verify_archive(destination: &Destination, name: &str) -> Result<()> {
    match target(destination)? {
        Target::Here(mut store) => {
            let recipe = store.read_recipe(name)?;
            verify_local(&mut store, &recipe)
        }
        Target::Agent(remote) => ssh::verify_archive(remote, name),
    }
}

pub fn verify_local(store: &mut Store, recipe: &Recipe) -> Result<()> {
    let mut sources: [SourceRef<'_>; 1] = [store];
    let mut stream = RecipeStream::new(&mut sources, recipe);
    verify_stream(&mut stream as &mut dyn Read)
}

pub fn prune(destination: &Destination, job: &BackupJob) -> Result<()> {
    match target(destination)? {
        Target::Here(store) => apply_retention(store, job).map(drop),
        Target::Agent(remote) => ssh::prune(remote, job),
    }
}

/// Old one-file archives waiting for import. An encrypted store is always new,
/// so it never holds any.
pub fn legacy(destination: &Destination) -> Result<Vec<String>> {
    match (&destination.location, &destination.key) {
        (_, Some(_)) => Ok(Vec::new()),
        (Location::Local(path), None) => legacy_names(path),
        (Location::Ssh(remote), None) => ssh::legacy(remote),
    }
}

/// Imports one old archive into every plain destination that holds it. The
/// local ones share a single read of the archive. A remote one imports its own
/// copy inside its agent.
pub fn import(destinations: &[Destination], name: &str) -> Result<ImportReport> {
    let plain: Vec<_> = destinations
        .iter()
        .filter(|destination| destination.key.is_none())
        .collect();
    let local: Vec<_> = plain
        .iter()
        .filter_map(|destination| match &destination.location {
            Location::Local(path) => Some(path.clone()),
            Location::Ssh(_) => None,
        })
        .collect();
    let mut report = None;
    if !local.is_empty() {
        report = Some(import_group(&local, name)?);
    }
    for destination in plain {
        if let Location::Ssh(remote) = &destination.location {
            report = Some(ssh::import(remote, name)?);
        }
    }
    report.context("no destination to import into")
}

/// Moves the store of job `old` from `from` to `to` and gives its backups the
/// name `new`. Both folders are on one machine and share one key.
pub fn rename(from: &Destination, to: &Destination, old: &str, new: &str) -> Result<RenameReport> {
    let (from_path, to_path) = (from.location.path(), to.location.path());
    match (&from.location, &to.location, &to.key) {
        (Location::Local(_), Location::Local(_), None) => {
            rename_job(&LocalFolder, Store::open, from_path, to_path, old, new)
        }
        (Location::Ssh(source), Location::Ssh(remote), None) if source.same_host(remote) => {
            ssh::rename_job(remote, from_path, old, new)
        }
        (Location::Local(_), Location::Local(_), Some(key)) => {
            rename_encrypted(&to.location, key, from_path, to_path, old, new)
        }
        (Location::Ssh(source), Location::Ssh(remote), Some(key)) if source.same_host(remote) => {
            rename_encrypted(&to.location, key, from_path, to_path, old, new)
        }
        _ => bail!("{from} and {to} are not on one machine"),
    }
}

fn rename_encrypted(
    location: &Location,
    key: &Path,
    from: &Path,
    to: &Path,
    old: &str,
    new: &str,
) -> Result<RenameReport> {
    let key = KeyFile::load(key)?;
    let folder = folder(location)?;
    let opener = Arc::clone(&folder);
    rename_job(
        &*folder,
        |path| Store::open_in(opener, path, Some(&key)),
        from,
        to,
        old,
        new,
    )
}

/// The bytes the store at `destination` takes on its disk.
pub fn usage(destination: &Destination) -> Result<u64> {
    match (&destination.location, &destination.key) {
        (Location::Local(path), _) => folder_size(path),
        (Location::Ssh(remote), None) => ssh::usage(remote),
        (Location::Ssh(remote), Some(_)) => RemoteFolder::connect(remote)?.size(&remote.path),
    }
}
