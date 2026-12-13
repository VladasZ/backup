use std::fs;
use std::path::Path;
use std::sync::Arc;

use tempfile::tempdir;
use walkdir::WalkDir;

use super::Store;
use super::check::{check_store, finish_repair, put_repaired};
use super::folder::LocalFolder;
use super::gc::apply_retention;
use super::index::pack_files;
use super::seal::{seal, unseal};
use super::tests::{age_packs, backup, job, noise, restore, source_with};
use crate::crypt::keyfile::KeyFile;
use crate::crypt::keyring::{KEYRING, KEYRING_COPY, replace_key_file, set_passphrase};

const MARKER: &[u8] = b"a line of the source no host may read";

fn open(root: &Path, key: &KeyFile) -> Store {
    Store::open_in(Arc::new(LocalFolder), root, Some(key)).unwrap()
}

fn contains(haystack: &[u8], needle: &[u8]) -> bool {
    haystack
        .windows(needle.len())
        .any(|window| window == needle)
}

fn every_file_below(root: &Path) -> Vec<Vec<u8>> {
    WalkDir::new(root)
        .into_iter()
        .map(Result::unwrap)
        .filter(|entry| entry.file_type().is_file())
        .map(|entry| fs::read(entry.path()).unwrap())
        .collect()
}

#[test]
fn an_encrypted_backup_restores_and_no_stored_file_shows_the_source() {
    let temporary = tempdir().unwrap();
    let text = MARKER.repeat(2000);
    let source = source_with(
        temporary.path(),
        &[
            ("notes.md", text.clone()),
            ("big.bin", noise(3 * 1024 * 1024, 2)),
        ],
    );
    let key = KeyFile::generate(&temporary.path().join("store.key")).unwrap();
    let root = temporary.path().join("dest");
    let (mut store, recipe) = backup(open(&root, &key), &source, "docs");

    let files = every_file_below(&root);
    assert!(
        files.len() >= 4,
        "expected packs, an index, a recipe and the keyring"
    );
    let chunk = recipe.chunks[0].id.to_hex();
    for bytes in &files {
        assert!(
            !contains(bytes, MARKER),
            "a stored file holds the source text"
        );
        assert!(
            !contains(bytes, chunk.as_bytes()),
            "a stored file holds a chunk id"
        );
        assert!(
            !contains(bytes, b"notes.md"),
            "a stored file holds a file name"
        );
    }

    let target = temporary.path().join("restored");
    restore(&mut store, &recipe, &target);
    assert_eq!(fs::read(target.join("notes.md")).unwrap(), text);
}

#[test]
fn a_store_opens_only_in_its_own_mode() {
    let temporary = tempdir().unwrap();
    let source = source_with(temporary.path(), &[("a.txt", b"data".to_vec())]);
    let key = KeyFile::generate(&temporary.path().join("store.key")).unwrap();
    let other = KeyFile::generate(&temporary.path().join("other.key")).unwrap();

    let encrypted = temporary.path().join("encrypted");
    drop(backup(open(&encrypted, &key), &source, "docs"));
    let error = Store::open(&encrypted).err().unwrap();
    assert!(format!("{error:#}").contains("needs the key file"));
    let error = Store::open_in(Arc::new(LocalFolder), &encrypted, Some(&other))
        .err()
        .unwrap();
    assert!(format!("{error:#}").contains("does not open this store"));

    let plain = temporary.path().join("plain");
    drop(backup(Store::open(&plain).unwrap(), &source, "docs"));
    let error = Store::open_in(Arc::new(LocalFolder), &plain, Some(&key))
        .err()
        .unwrap();
    assert!(format!("{error:#}").contains("needs an empty folder"));
}

#[test]
fn opening_a_new_encrypted_store_writes_nothing_until_a_backup() {
    let temporary = tempdir().unwrap();
    let key = KeyFile::generate(&temporary.path().join("store.key")).unwrap();
    let root = temporary.path().join("dest");
    let mut store = open(&root, &key);
    assert!(store.list_sized(None).unwrap().is_empty());
    drop(store);
    assert!(!root.join(KEYRING).exists());
    assert!(every_file_below(&root).is_empty());
}

#[test]
fn a_changed_or_swapped_recipe_is_refused() {
    let temporary = tempdir().unwrap();
    let key = KeyFile::generate(&temporary.path().join("store.key")).unwrap();
    let root = temporary.path().join("dest");
    let first = source_with(temporary.path(), &[("a.txt", b"first".to_vec())]);
    let (store, one) = backup(open(&root, &key), &first, "docs");
    let (store, two) = backup(store, &first, "docs");
    drop(store);

    let path_one = open(&root, &key).recipe_path(&one.name);
    let path_two = open(&root, &key).recipe_path(&two.name);
    fs::copy(&path_one, &path_two).unwrap();
    assert!(open(&root, &key).read_recipe(&two.name).is_err());

    let mut stored = unseal(&fs::read(&path_one).unwrap()).unwrap().payload;
    let last = stored.len() - 1;
    stored[last] ^= 0x01;
    fs::write(&path_one, seal(&stored).unwrap()).unwrap();
    let error = open(&root, &key).read_recipe(&one.name).err().unwrap();
    assert!(format!("{error:#}").contains("decrypt the recipe"));
}

#[test]
fn a_lost_keyring_copy_is_rewritten_and_both_lost_is_an_error() {
    let temporary = tempdir().unwrap();
    let source = source_with(temporary.path(), &[("a.txt", b"data".to_vec())]);
    let key = KeyFile::generate(&temporary.path().join("store.key")).unwrap();
    let root = temporary.path().join("dest");
    let (store, recipe) = backup(open(&root, &key), &source, "docs");
    drop(store);

    fs::remove_file(root.join(KEYRING)).unwrap();
    let mut bytes = fs::read(root.join(KEYRING_COPY)).unwrap();
    bytes[0] ^= 0xff;
    fs::write(root.join(KEYRING_COPY), bytes).unwrap();
    let mut store = open(&root, &key);
    assert!(
        root.join(KEYRING).exists(),
        "the lost keyring was not rewritten"
    );
    restore(&mut store, &recipe, &temporary.path().join("restored"));

    fs::write(root.join(KEYRING), b"junk").unwrap();
    fs::write(root.join(KEYRING_COPY), b"junk").unwrap();
    let error = Store::open_in(Arc::new(LocalFolder), &root, Some(&key))
        .err()
        .unwrap();
    assert!(format!("{error:#}").contains("both copies of the keyring"));
}

#[test]
fn old_backups_restore_with_a_key_file_made_from_the_passphrase() {
    let temporary = tempdir().unwrap();
    let data = noise(1024 * 1024, 3);
    let source = source_with(temporary.path(), &[("a.bin", data.clone())]);
    let lost = KeyFile::generate(&temporary.path().join("lost.key")).unwrap();
    let root = temporary.path().join("dest");
    let (store, recipe) = backup(open(&root, &lost), &source, "docs");
    drop(store);
    set_passphrase(&LocalFolder, &root, &lost, "a long enough passphrase").unwrap();

    let new = KeyFile::generate(&temporary.path().join("new.key")).unwrap();
    replace_key_file(&LocalFolder, &root, "a long enough passphrase", &new).unwrap();
    assert!(Store::open_in(Arc::new(LocalFolder), &root, Some(&lost)).is_err());
    let target = temporary.path().join("restored");
    restore(&mut open(&root, &new), &recipe, &target);
    assert_eq!(fs::read(target.join("a.bin")).unwrap(), data);
}

#[test]
fn retention_and_cleanup_work_on_an_encrypted_store() {
    let temporary = tempdir().unwrap();
    let key = KeyFile::generate(&temporary.path().join("store.key")).unwrap();
    let root = temporary.path().join("dest");
    let first = source_with(temporary.path(), &[("a.bin", noise(2 * 1024 * 1024, 4))]);
    let (store, old) = backup(open(&root, &key), &first, "docs");
    fs::write(first.join("a.bin"), noise(2 * 1024 * 1024, 6)).unwrap();
    let (store, new) = backup(store, &first, "docs");
    drop(store);
    let before = pack_files(&LocalFolder, &root).unwrap().len();
    age_packs(&root);

    let store = apply_retention(open(&root, &key), &job("docs", Some(1))).unwrap();
    let names = store.recipe_names().unwrap();
    assert_eq!(names, vec![new.name.clone()]);
    assert!(!names.contains(&old.name));
    assert!(pack_files(&LocalFolder, &root).unwrap().len() < before);
    restore(
        &mut open(&root, &key),
        &new,
        &temporary.path().join("restored"),
    );
}

#[test]
fn damage_beyond_parity_is_found_and_repaired_from_a_plain_copy() {
    let temporary = tempdir().unwrap();
    let data = noise(2 * 1024 * 1024, 6);
    let source = source_with(temporary.path(), &[("a.bin", data.clone())]);
    let key = KeyFile::generate(&temporary.path().join("store.key")).unwrap();
    let root = temporary.path().join("dest");
    let (store, recipe) = backup(open(&root, &key), &source, "docs");
    drop(store);
    let (mut plain, _) = backup(
        Store::open(&temporary.path().join("plain")).unwrap(),
        &source,
        "docs",
    );

    let (_, pack) = pack_files(&LocalFolder, &root).unwrap().remove(0);
    let mut bytes = fs::read(&pack).unwrap();
    for offset in [3000, 400_000, 900_000, 1_500_000] {
        bytes[offset] ^= 0xff;
    }
    fs::write(&pack, &bytes).unwrap();

    let mut store = open(&root, &key);
    let check = check_store(&mut store).unwrap();
    assert!(!check.is_clean());
    let mut writer = store.into_writer();
    for id in &check.bad_chunks {
        put_repaired(&mut writer, id, &plain.read_chunk(id).unwrap()).unwrap();
    }
    let mut store = finish_repair(writer.finish().unwrap(), &check.damaged_packs, &[]).unwrap();
    assert!(check_store(&mut store).unwrap().is_clean());
    let target = temporary.path().join("restored");
    restore(&mut store, &recipe, &target);
    assert_eq!(fs::read(target.join("a.bin")).unwrap(), data);
}
