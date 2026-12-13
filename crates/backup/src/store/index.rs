use std::collections::HashMap;
use std::path::{Path, PathBuf};

use anyhow::{Context, Result};
use serde::{Deserialize, Serialize};
use tracing::{info, warn};

use super::digest::Digest;
use super::folder::Folder;
use super::pack::{PackEntry, read_directory};
use super::storage::Storage;
use crate::crypt::Kind;

pub const PACKS: &str = "packs";
pub const INDEX: &str = "index";
const PACK_SUFFIX: &str = ".pack";
const INDEX_SUFFIX: &str = ".index";

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct IndexedPack {
    pub id: Digest,
    pub entries: Vec<PackEntry>,
}

/// Which pack holds which chunk. Index files are only a cache of the pack
/// directories: a pack that no index file lists is read and added on load, so
/// losing every index file loses nothing.
#[derive(Default)]
pub struct Index {
    packs: HashMap<Digest, Vec<PackEntry>>,
    chunks: HashMap<Digest, Vec<Digest>>,
    files: Vec<PathBuf>,
}

impl Index {
    pub fn load(storage: &Storage, root: &Path) -> Result<Self> {
        let folder = storage.folder();
        let mut index = Self::default();
        let directory = root.join(INDEX);
        folder.sweep_stale_partials(&directory)?;
        for path in folder.list(&directory, INDEX_SUFFIX)? {
            match read_index_file(storage, &path) {
                Ok(packs) => {
                    for pack in packs {
                        index.add(pack);
                    }
                }
                Err(error) => {
                    warn!(path = %path.display(), error = %format!("{error:#}"), "skipping a damaged index file; its packs are read directly");
                }
            }
            index.files.push(path);
        }
        let mut recovered = Vec::new();
        for (id, path) in pack_files(folder, root)? {
            if index.packs.contains_key(&id) {
                continue;
            }
            match read_pack(storage, &path, id) {
                Ok(payload) => {
                    let pack = IndexedPack {
                        id,
                        entries: read_directory(&payload)?,
                    };
                    recovered.push(pack.clone());
                    index.add(pack);
                }
                Err(error) => {
                    warn!(path = %path.display(), error = %format!("{error:#}"), "could not read a pack that no index lists");
                }
            }
        }
        if !recovered.is_empty() {
            info!(root = %root.display(), packs = recovered.len(), "indexed packs that no index file listed");
            let path = write_index(storage, root, &recovered)?;
            index.files.push(path);
        }
        Ok(index)
    }

    pub fn add(&mut self, pack: IndexedPack) {
        if self.packs.contains_key(&pack.id) {
            return;
        }
        for entry in &pack.entries {
            self.chunks.entry(entry.id).or_default().push(pack.id);
        }
        self.packs.insert(pack.id, pack.entries);
    }

    pub fn remove_pack(&mut self, id: &Digest) {
        let Some(entries) = self.packs.remove(id) else {
            return;
        };
        for entry in entries {
            if let Some(packs) = self.chunks.get_mut(&entry.id) {
                packs.retain(|pack| pack != id);
                if packs.is_empty() {
                    self.chunks.remove(&entry.id);
                }
            }
        }
    }

    pub fn contains(&self, chunk: &Digest) -> bool {
        self.chunks.contains_key(chunk)
    }

    pub fn packs_of(&self, chunk: &Digest) -> Vec<Digest> {
        self.chunks.get(chunk).cloned().unwrap_or_default()
    }

    pub fn entry(&self, pack: &Digest, chunk: &Digest) -> Option<&PackEntry> {
        self.packs
            .get(pack)?
            .iter()
            .find(|entry| entry.id == *chunk)
    }

    /// The bytes a chunk takes in its first pack, after compression.
    pub fn stored_size(&self, chunk: &Digest) -> Option<u32> {
        let pack = *self.chunks.get(chunk)?.first()?;
        self.entry(&pack, chunk).map(|entry| entry.stored)
    }

    pub fn entries(&self, pack: &Digest) -> Option<&[PackEntry]> {
        self.packs.get(pack).map(Vec::as_slice)
    }

    pub fn pack_ids(&self) -> Vec<Digest> {
        let mut ids: Vec<Digest> = self.packs.keys().copied().collect();
        ids.sort();
        ids
    }

    pub fn chunk_ids(&self) -> impl Iterator<Item = &Digest> {
        self.chunks.keys()
    }

    pub fn packs(&self) -> Vec<IndexedPack> {
        self.pack_ids()
            .into_iter()
            .filter_map(|id| {
                self.packs.get(&id).map(|entries| IndexedPack {
                    id,
                    entries: entries.clone(),
                })
            })
            .collect()
    }

    pub fn files(&self) -> &[PathBuf] {
        &self.files
    }

    pub fn add_file(&mut self, path: PathBuf) {
        if !self.files.contains(&path) {
            self.files.push(path);
        }
    }

    pub fn replace_files(&mut self, files: Vec<PathBuf>) {
        self.files = files;
    }
}

pub fn pack_path(root: &Path, id: &Digest) -> PathBuf {
    let hex = id.to_hex();
    root.join(PACKS)
        .join(&hex[..2])
        .join(format!("{hex}{PACK_SUFFIX}"))
}

pub fn write_index(storage: &Storage, root: &Path, packs: &[IndexedPack]) -> Result<PathBuf> {
    let payload = serde_json::to_vec(packs).context("encode index")?;
    let sealed = storage.seal(Kind::Index, "", &payload)?;
    let path = root
        .join(INDEX)
        .join(format!("{}{INDEX_SUFFIX}", sealed.id.to_hex()));
    storage.folder().write_atomic(&path, &sealed.bytes)?;
    Ok(path)
}

/// The pack payload, checked against the name it is stored under. A pack
/// that needed parity repair is rewritten healed.
pub fn read_pack(storage: &Storage, path: &Path, id: Digest) -> Result<Vec<u8>> {
    storage.read(path, Kind::Pack, "", Some(id))
}

fn read_index_file(storage: &Storage, path: &Path) -> Result<Vec<IndexedPack>> {
    let payload = storage.read(path, Kind::Index, "", None)?;
    serde_json::from_slice(&payload).with_context(|| format!("decode {}", path.display()))
}

pub fn pack_files(folder: &dyn Folder, root: &Path) -> Result<Vec<(Digest, PathBuf)>> {
    let mut found = Vec::new();
    for path in folder.nested_files(&root.join(PACKS), PACK_SUFFIX)? {
        let name = path
            .file_name()
            .and_then(|name| name.to_str())
            .and_then(|name| name.strip_suffix(PACK_SUFFIX))
            .map(str::to_owned);
        match name.as_deref().map(Digest::parse) {
            Some(Ok(id)) => found.push((id, path)),
            _ => warn!(path = %path.display(), "ignoring a pack file with an unexpected name"),
        }
    }
    found.sort();
    Ok(found)
}
