//! Gives the backups of a job a new job name inside one destination. Packs and
//! index files do not know the job, only the recipes do, by their file name and
//! inside. Every step finds what an earlier, broken run already did, so a
//! rename that stopped halfway finishes when it runs again.

use std::path::Path;

use anyhow::Result;
use serde::{Deserialize, Serialize};

use super::Store;
use super::folder::Folder;
use crate::archive::rename_archive;

#[derive(Clone, Debug, Deserialize, Serialize)]
pub struct RenameReport {
    /// The folder got its new name in this run.
    pub moved: bool,
    /// Backups that got the new job name in this run.
    pub recipes: usize,
}

/// Moves the store at `from` to `to` and renames the backups of job `old` in
/// it to `new`. `from` and `to` are the same folder for a store that several
/// jobs share, then only the recipes change. `open` opens the moved store.
pub fn rename_job(
    folder: &dyn Folder,
    open: impl FnOnce(&Path) -> Result<Store>,
    from: &Path,
    to: &Path,
    old: &str,
    new: &str,
) -> Result<RenameReport> {
    let moved = folder.move_folder(from, to)?;
    let store = open(to)?;
    let mut recipes = 0;
    for name in store.recipe_names()? {
        let Some(renamed) = rename_archive(&name, old, new) else {
            continue;
        };
        let mut recipe = store.read_recipe(&name)?;
        recipe.name = renamed;
        recipe.job = new.to_owned();
        // The new recipe is written before the old one goes, so a stop between
        // the 2 leaves the backup under both names and never under none.
        store.write_recipe(&recipe)?;
        store.remove_recipe(&name)?;
        recipes += 1;
    }
    Ok(RenameReport { moved, recipes })
}
