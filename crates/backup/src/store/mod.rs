//! A destination folder is a content-addressed store. Every backup is a recipe
//! of chunks, and each chunk is kept once in a pack however many backups use
//! it. Packs, index files and recipes are all sealed with parity, and in an
//! encrypted store each of them is encrypted before it is sealed.

pub mod check;
pub mod digest;
pub mod files;
pub mod folder;
pub mod gc;
pub mod import;
pub mod index;
pub mod pack;
pub mod recipe;
pub mod rename;
pub mod seal;
pub mod storage;

#[cfg(test)]
mod encrypted_tests;
#[cfg(test)]
mod tests;

use std::collections::HashSet;
use std::mem::take;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use anyhow::{Context, Result, bail};
use tracing::warn;

use crate::archive::parse_archive_name;
use crate::crypt::Kind;
use crate::crypt::keyfile::KeyFile;
use digest::Digest;
use folder::{Folder, LocalFolder};
use index::{Index, IndexedPack, pack_path, read_pack, write_index};
use pack::{PackBuilder, extract};
use recipe::{Recipe, RecipeInfo};
use storage::Storage;

pub const RECIPES: &str = "recipes";
const RECIPE_SUFFIX: &str = ".recipe";

pub struct Store {
    root: PathBuf,
    storage: Arc<Storage>,
    index: Option<Index>,
    cached: Option<(Digest, Vec<u8>)>,
}

impl Store {
    /// A plain store in a local folder.
    pub fn open(root: &Path) -> Result<Self> {
        Self::open_in(Arc::new(LocalFolder), root, None)
    }

    /// The store at `root` in `folder`, encrypted when `key` is given.
    pub fn open_in(folder: Arc<dyn Folder>, root: &Path, key: Option<&KeyFile>) -> Result<Self> {
        folder.prepare(root)?;
        folder.sweep_stale_partials(root)?;
        folder.sweep_stale_partials(&root.join(RECIPES))?;
        let storage = Storage::open(folder, root, key)?;
        Ok(Self {
            root: root.to_path_buf(),
            storage: Arc::new(storage),
            index: None,
            cached: None,
        })
    }

    pub fn root(&self) -> &Path {
        &self.root
    }

    pub fn shared_storage(&self) -> Arc<Storage> {
        Arc::clone(&self.storage)
    }

    /// The payload of a pack, checked against its name.
    pub fn read_pack(&self, id: Digest) -> Result<Vec<u8>> {
        read_pack(&self.storage, &pack_path(&self.root, &id), id)
    }

    pub fn index(&mut self) -> Result<&mut Index> {
        if self.index.is_none() {
            self.index = Some(Index::load(&self.storage, &self.root)?);
        }
        self.index.as_mut().context("index was not loaded")
    }

    pub fn contains(&mut self, chunk: &Digest) -> Result<bool> {
        Ok(self.index()?.contains(chunk))
    }

    pub fn chunk_ids(&mut self) -> Result<HashSet<Digest>> {
        Ok(self.index()?.chunk_ids().copied().collect())
    }

    /// The chunk bytes from the first pack that holds an intact copy.
    pub fn read_chunk(&mut self, chunk: &Digest) -> Result<Vec<u8>> {
        let packs = self.index()?.packs_of(chunk);
        if packs.is_empty() {
            bail!("chunk {chunk} is not in {}", self.root.display());
        }
        let mut failures = Vec::new();
        for pack in packs {
            match self.chunk_from(pack, chunk) {
                Ok(bytes) => return Ok(bytes),
                Err(error) => failures.push(format!("{error:#}")),
            }
        }
        bail!(
            "chunk {chunk} is damaged in {}: {}",
            self.root.display(),
            failures.join("; ")
        )
    }

    /// The chunk read from one given pack, checked against its hash.
    pub fn read_chunk_from(&mut self, pack: Option<Digest>, chunk: &Digest) -> Result<Vec<u8>> {
        let pack = pack.with_context(|| format!("no pack holds chunk {chunk}"))?;
        self.chunk_from(pack, chunk)
    }

    fn chunk_from(&mut self, pack: Digest, chunk: &Digest) -> Result<Vec<u8>> {
        if self.cached.as_ref().is_none_or(|(id, _)| *id != pack) {
            self.cached = None;
            let payload = self.read_pack(pack)?;
            self.cached = Some((pack, payload));
        }
        let entry = self
            .index()?
            .entry(&pack, chunk)
            .cloned()
            .with_context(|| format!("pack {pack} does not list chunk {chunk}"))?;
        let (_, payload) = self.cached.as_ref().context("pack cache is empty")?;
        extract(payload, &entry)
    }

    pub fn into_writer(self) -> StoreWriter {
        StoreWriter {
            store: self,
            builder: PackBuilder::default(),
            added: HashSet::new(),
            written: Vec::new(),
        }
    }

    pub fn recipe_path(&self, name: &str) -> PathBuf {
        self.root
            .join(RECIPES)
            .join(format!("{name}{RECIPE_SUFFIX}"))
    }

    pub fn has_recipe(&self, name: &str) -> Result<bool> {
        self.storage.folder().exists(&self.recipe_path(name))
    }

    /// Names of every recipe in the folder, whatever job wrote it.
    pub fn recipe_names(&self) -> Result<Vec<String>> {
        let mut names = Vec::new();
        for path in self
            .storage
            .folder()
            .list(&self.root.join(RECIPES), RECIPE_SUFFIX)?
        {
            let name = path
                .file_name()
                .and_then(|name| name.to_str())
                .and_then(|name| name.strip_suffix(RECIPE_SUFFIX))
                .filter(|name| parse_archive_name(name).is_some());
            match name {
                Some(name) => names.push(name.to_owned()),
                None => warn!(path = %path.display(), "ignoring a recipe with an unexpected name"),
            }
        }
        Ok(names)
    }

    /// Recipes of one job, or of all jobs, newest first.
    pub fn list_recipes(&self, job: Option<&str>) -> Result<Vec<RecipeInfo>> {
        let mut infos = Vec::new();
        for name in self.recipe_names()? {
            let belongs = parse_archive_name(&name)
                .is_some_and(|parsed| job.is_none_or(|job| parsed.job == job));
            if !belongs {
                continue;
            }
            infos.push(self.read_recipe(&name)?.info());
        }
        newest_first(&mut infos);
        Ok(infos)
    }

    /// Like `list_recipes`, with the data each backup added to this store
    /// compared with the backup of its job before it, raw and as stored. A
    /// chunk the index lacks leaves the stored size unknown.
    pub fn list_sized(&mut self, job: Option<&str>) -> Result<Vec<RecipeInfo>> {
        let mut recipes = Vec::new();
        for name in self.recipe_names()? {
            let belongs = parse_archive_name(&name)
                .is_some_and(|parsed| job.is_none_or(|job| parsed.job == job));
            if belongs {
                recipes.push(self.read_recipe(&name)?);
            }
        }
        recipes.sort_by(|left, right| {
            left.job
                .cmp(&right.job)
                .then_with(|| left.created.cmp(&right.created))
                .then_with(|| left.name.cmp(&right.name))
        });
        let index = self.index()?;
        let mut infos = Vec::with_capacity(recipes.len());
        let mut before: Option<(&str, HashSet<Digest>)> = None;
        for recipe in &recipes {
            let earlier = before
                .as_ref()
                .filter(|(job, _)| *job == recipe.job)
                .map(|(_, ids)| ids);
            let mut counted = HashSet::new();
            let mut new_size = 0u64;
            let mut new_stored = Some(0u64);
            for chunk in &recipe.chunks {
                if earlier.is_some_and(|ids| ids.contains(&chunk.id)) || !counted.insert(chunk.id) {
                    continue;
                }
                new_size += u64::from(chunk.size);
                new_stored = new_stored
                    .zip(index.stored_size(&chunk.id))
                    .map(|(sum, stored)| sum + u64::from(stored));
            }
            let mut info = recipe.info();
            info.new_size = Some(new_size);
            info.new_stored = new_stored;
            infos.push(info);
            before = Some((
                recipe.job.as_str(),
                recipe.chunks.iter().map(|chunk| chunk.id).collect(),
            ));
        }
        newest_first(&mut infos);
        Ok(infos)
    }

    pub fn read_recipe(&self, name: &str) -> Result<Recipe> {
        if parse_archive_name(name).is_none() {
            bail!("{name:?} is not an archive name");
        }
        let path = self.recipe_path(name);
        let payload = self.storage.read(&path, Kind::Recipe, name, None)?;
        let recipe: Recipe = serde_json::from_slice(&payload)
            .with_context(|| format!("decode {}", path.display()))?;
        if recipe.name != name {
            bail!("{} holds the recipe of {}", path.display(), recipe.name);
        }
        Ok(recipe)
    }

    pub fn write_recipe(&self, recipe: &Recipe) -> Result<()> {
        if parse_archive_name(&recipe.name).is_none_or(|parsed| parsed.job != recipe.job) {
            bail!(
                "recipe name {:?} does not belong to job {:?}",
                recipe.name,
                recipe.job
            );
        }
        let payload = serde_json::to_vec(recipe).context("encode recipe")?;
        let sealed = self.storage.seal(Kind::Recipe, &recipe.name, &payload)?;
        self.storage
            .folder()
            .write_atomic(&self.recipe_path(&recipe.name), &sealed.bytes)
    }

    pub fn remove_recipe(&self, name: &str) -> Result<()> {
        if parse_archive_name(name).is_none() {
            bail!("{name:?} is not an archive name");
        }
        self.storage
            .folder()
            .remove_if_present(&self.recipe_path(name))
    }

    /// Every recipe chunk is present, so writing the recipe cannot publish a
    /// backup that does not restore.
    pub fn ensure_complete(&mut self, recipe: &Recipe) -> Result<()> {
        let index = self.index()?;
        let missing = recipe
            .chunks
            .iter()
            .filter(|chunk| !index.contains(&chunk.id))
            .count();
        if missing > 0 {
            bail!(
                "{missing} chunk(s) of {} are missing from {}",
                recipe.name,
                self.root.display()
            );
        }
        Ok(())
    }
}

/// Adds chunks to a store in new packs. Nothing is visible to readers until
/// `finish` writes the index file for the new packs.
pub struct StoreWriter {
    store: Store,
    builder: PackBuilder,
    added: HashSet<Digest>,
    written: Vec<IndexedPack>,
}

impl StoreWriter {
    pub fn root(&self) -> &Path {
        self.store.root()
    }

    pub fn contains(&mut self, chunk: &Digest) -> Result<bool> {
        Ok(self.added.contains(chunk) || self.store.contains(chunk)?)
    }

    pub fn put(&mut self, chunk: &Digest, plain: &[u8]) -> Result<()> {
        if !self.added.insert(*chunk) {
            return Ok(());
        }
        self.builder.add(*chunk, plain)?;
        if self.builder.is_full() {
            self.flush()?;
        }
        Ok(())
    }

    fn flush(&mut self) -> Result<()> {
        if self.builder.is_empty() {
            return Ok(());
        }
        let pack = take(&mut self.builder).seal(&self.store.storage)?;
        self.store
            .storage
            .folder()
            .write_atomic(&pack_path(self.store.root(), &pack.id), &pack.bytes)?;
        self.written.push(IndexedPack {
            id: pack.id,
            entries: pack.entries,
        });
        Ok(())
    }

    pub fn finish(mut self) -> Result<Store> {
        self.flush()?;
        if !self.written.is_empty() {
            let file = write_index(&self.store.storage, self.store.root(), &self.written)?;
            let index = self.store.index()?;
            index.add_file(file);
            for pack in self.written {
                index.add(pack);
            }
        }
        Ok(self.store)
    }
}

fn newest_first(infos: &mut [RecipeInfo]) {
    infos.sort_by(|left, right| {
        right
            .created
            .cmp(&left.created)
            .then_with(|| right.name.cmp(&left.name))
    });
}
