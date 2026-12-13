use std::fs;
use std::os::unix::fs::PermissionsExt;

use tempfile::tempdir;

use super::keyfile::KeyFile;
use super::keyring::{Keyring, replace_key_file, set_passphrase};
use super::{Cipher, Kind, random_key};
use crate::store::folder::LocalFolder;

const PASSPHRASE: &str = "correct horse battery staple";

#[test]
fn a_file_decrypts_only_under_its_own_kind_and_name() {
    let cipher = Cipher::from_master(&random_key().unwrap());
    let stored = cipher
        .encrypt(Kind::Recipe, "docs-1", b"secret text")
        .unwrap();
    assert!(
        !stored
            .windows(b"secret".len())
            .any(|window| window == b"secret")
    );
    assert_eq!(
        cipher.decrypt(Kind::Recipe, "docs-1", &stored).unwrap(),
        b"secret text"
    );
    assert!(cipher.decrypt(Kind::Recipe, "docs-2", &stored).is_err());
    assert!(cipher.decrypt(Kind::Index, "docs-1", &stored).is_err());
}

#[test]
fn a_flipped_bit_or_another_key_fails_to_decrypt() {
    let master = random_key().unwrap();
    let cipher = Cipher::from_master(&master);
    let stored = cipher.encrypt(Kind::Pack, "", b"payload").unwrap();
    for index in [0, 12, stored.len() - 1] {
        let mut changed = stored.clone();
        changed[index] ^= 0x01;
        assert!(cipher.decrypt(Kind::Pack, "", &changed).is_err());
    }
    let other = Cipher::from_master(&random_key().unwrap());
    assert!(other.decrypt(Kind::Pack, "", &stored).is_err());
}

#[test]
fn the_same_payload_encrypts_differently_each_time() {
    let cipher = Cipher::from_master(&random_key().unwrap());
    let first = cipher.encrypt(Kind::Pack, "", b"same").unwrap();
    let second = cipher.encrypt(Kind::Pack, "", b"same").unwrap();
    assert_ne!(first, second);
}

#[test]
fn a_key_file_is_private_and_never_replaced() {
    let temporary = tempdir().unwrap();
    let path = temporary.path().join("store.key");
    KeyFile::generate(&path).unwrap();
    let mode = fs::metadata(&path).unwrap().permissions().mode();
    assert_eq!(mode & 0o777, 0o600);
    assert_eq!(fs::read_to_string(&path).unwrap().trim().len(), 64);
    assert!(KeyFile::generate(&path).is_err());
    KeyFile::load(&path).unwrap();

    fs::set_permissions(&path, fs::Permissions::from_mode(0o644)).unwrap();
    let error = KeyFile::load(&path).err().unwrap();
    assert!(format!("{error:#}").contains("chmod 600"));
}

#[test]
fn either_slot_opens_the_keyring_alone() {
    let temporary = tempdir().unwrap();
    let key = KeyFile::generate(&temporary.path().join("a.key")).unwrap();
    let other = KeyFile::generate(&temporary.path().join("b.key")).unwrap();
    let (mut keyring, master) = Keyring::create(&key).unwrap();
    assert_eq!(*keyring.unlock_with_key_file(&key).unwrap(), *master);
    assert!(keyring.unlock_with_key_file(&other).is_err());
    assert!(keyring.unlock_with_passphrase(PASSPHRASE).is_err());

    keyring.set_passphrase(&master, PASSPHRASE).unwrap();
    assert!(keyring.has_passphrase());
    assert_eq!(
        *keyring.unlock_with_passphrase(PASSPHRASE).unwrap(),
        *master
    );
    assert!(
        keyring
            .unlock_with_passphrase("a wrong passphrase")
            .is_err()
    );
    assert_eq!(*keyring.unlock_with_key_file(&key).unwrap(), *master);
}

#[test]
fn a_lost_key_file_is_replaced_through_the_passphrase() {
    let temporary = tempdir().unwrap();
    let root = temporary.path().join("store");
    fs::create_dir_all(&root).unwrap();
    let lost = KeyFile::generate(&temporary.path().join("lost.key")).unwrap();
    set_passphrase(&LocalFolder, &root, &lost, PASSPHRASE).unwrap();
    let master = Keyring::load(&LocalFolder, &root)
        .unwrap()
        .unwrap()
        .unlock_with_key_file(&lost)
        .unwrap();

    let new = KeyFile::generate(&temporary.path().join("new.key")).unwrap();
    assert!(replace_key_file(&LocalFolder, &root, "a wrong passphrase", &new).is_err());
    replace_key_file(&LocalFolder, &root, PASSPHRASE, &new).unwrap();

    let keyring = Keyring::load(&LocalFolder, &root).unwrap().unwrap();
    assert_eq!(*keyring.unlock_with_key_file(&new).unwrap(), *master);
    assert!(keyring.unlock_with_key_file(&lost).is_err());
    assert_eq!(
        *keyring.unlock_with_passphrase(PASSPHRASE).unwrap(),
        *master
    );
}
