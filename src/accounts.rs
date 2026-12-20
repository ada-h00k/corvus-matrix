//! Where corvus-matrix keeps its accounts on disk.
//!
//! Each Matrix account owns one directory. The directory name is derived from
//! the account id, but never contains it: a Matrix id carries the homeserver
//! (`@alice:example.org`), and a path that repeats it would leak who the user
//! talks to into every backup and every directory listing. A short hash keeps
//! the names stable and collision-free; the real id lives in a file inside.

use std::ffi::OsString;
use std::fs;
use std::path::{Path, PathBuf};

use crate::secrets;

/// `<data>/corvus-matrix`, following the XDG base directory rules the Qt side
/// uses for its own history.
///
/// There is no fallback to a shared temporary directory: the account directory
/// holds the login and the recovery key, so a predictable path in `/tmp` could
/// let another local user place or redirect files.
pub fn root() -> Result<PathBuf, String> {
    root_from(std::env::var_os("XDG_DATA_HOME"), std::env::var_os("HOME"))
}

fn root_from(xdg: Option<OsString>, home: Option<OsString>) -> Result<PathBuf, String> {
    if let Some(data) = xdg {
        let path = PathBuf::from(data);
        if !path.as_os_str().is_empty() {
            return Ok(path.join("corvus-matrix"));
        }
    }
    if let Some(home) = home {
        if !home.is_empty() {
            return Ok(PathBuf::from(home).join(".local/share/corvus-matrix"));
        }
    }
    Err("cannot find the data directory; set XDG_DATA_HOME or HOME".to_owned())
}

/// A stable, opaque directory name for one account id.
pub fn directory_name(account: &str) -> String {
    // FNV-1a, 64 bit: short, dependency-free and stable across releases. The
    // account id itself is kept in `account` inside the directory.
    let mut hash: u64 = 0xcbf2_9ce4_8422_2325;
    for byte in account.as_bytes() {
        hash ^= u64::from(*byte);
        hash = hash.wrapping_mul(0x0000_0100_0000_01b3);
    }
    format!("{hash:016x}")
}

/// The directory of one account, whether or not it exists yet.
pub fn account_dir(account: &str) -> Result<PathBuf, String> {
    Ok(root()?.join("accounts").join(directory_name(account)))
}

fn account_dir_io(account: &str) -> std::io::Result<PathBuf> {
    account_dir(account)
        .map_err(|message| std::io::Error::new(std::io::ErrorKind::NotFound, message))
}

/// Creates the data directory with owner-only permissions, so the keyring and
/// the accounts stay private.
pub(crate) fn ensure_root() -> Result<PathBuf, String> {
    let root = root()?;
    create_private_dir(&root)
        .map_err(|error| format!("cannot create {}: {error}", root.display()))?;
    Ok(root)
}

/// Creates a directory and its parents with owner-only permissions. An
/// existing directory made by an older version may still be readable by
/// others; tighten it here as well.
#[cfg(unix)]
fn create_private_dir(dir: &Path) -> std::io::Result<()> {
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(dir)?;
    fs::set_permissions(dir, fs::Permissions::from_mode(0o700))
}

#[cfg(not(unix))]
fn create_private_dir(dir: &Path) -> std::io::Result<()> {
    fs::create_dir_all(dir)
}

/// Creates the account directory with owner-only permissions. The directory
/// holds the account id and its login, so other local users must not read it.
pub fn create_account_dir(account: &str) -> std::io::Result<()> {
    create_private_dir(&account_dir_io(account)?)
}

/// Writes a file through a temporary file in the same directory and renames it
/// into place. On Unix the temporary file is created owner-read-write only,
/// before any bytes are written, so the file is never readable by others.
#[cfg(unix)]
pub(crate) fn write_atomic(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    use std::io::Write;
    use std::os::unix::fs::OpenOptionsExt;
    let tmp = path.with_extension("tmp");
    match fs::remove_file(&tmp) {
        Ok(()) => {}
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
        Err(error) => return Err(error),
    }
    let mut file = fs::OpenOptions::new()
        .write(true)
        .create_new(true)
        .mode(0o600)
        .open(&tmp)?;
    file.write_all(bytes)?;
    file.sync_all()?;
    drop(file);
    fs::rename(&tmp, path)
}

#[cfg(not(unix))]
pub(crate) fn write_atomic(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let tmp = path.with_extension("tmp");
    let _ = fs::remove_file(&tmp);
    fs::write(&tmp, bytes)?;
    fs::rename(&tmp, path)
}

/// Remembers which account a directory belongs to and which homeserver it uses.
pub fn remember(account: &str, homeserver: &str) -> std::io::Result<()> {
    let dir = account_dir_io(account)?;
    create_account_dir(account)?;
    write_atomic(&dir.join("account"), account.as_bytes())?;
    write_atomic(&dir.join("homeserver"), homeserver.as_bytes())
}

/// The account id stored in one directory, if it is a corvus-matrix account.
pub fn account_of(dir: &Path) -> Option<String> {
    let text = fs::read_to_string(dir.join("account")).ok()?;
    let text = text.trim().to_owned();
    if text.is_empty() {
        None
    } else {
        Some(text)
    }
}

/// The homeserver recorded for one account.
pub fn homeserver_of(account: &str) -> Option<String> {
    let dir = account_dir(account).ok()?;
    let text = fs::read_to_string(dir.join("homeserver")).ok()?;
    let text = text.trim().to_owned();
    if text.is_empty() {
        None
    } else {
        Some(text)
    }
}

/// The saved login of one account, as the JSON the SDK wrote.
///
/// The file holds the access token, so it is sealed with the Corvus secret when
/// one is available and created owner-read-write only. Everything else about
/// the account (rooms, keys, messages) lives in the encrypted store next to it.
pub fn session_json(account: &str) -> Result<Option<String>, String> {
    let Some(bytes) = read_secret(account, "session.json", secrets::Purpose::Session)? else {
        return Ok(None);
    };
    let text = String::from_utf8(bytes)
        .map_err(|_| format!("the saved Matrix login of {account} is not valid UTF-8"))?;
    if text.trim().is_empty() {
        Ok(None)
    } else {
        Ok(Some(text))
    }
}

/// Saves the login of one account. Used once, right after a successful login.
pub fn set_session_json(account: &str, json: &str) -> Result<(), String> {
    write_secret(
        account,
        "session.json",
        secrets::Purpose::Session,
        json.as_bytes(),
    )
}

/// The recovery key of the key backup, if the user gave one. It unlocks the
/// room keys of the past, which is the only way to read older messages of an
/// encrypted room.
pub fn recovery_key_of(account: &str) -> Result<Option<String>, String> {
    let Some(bytes) = read_secret(account, "recovery-key", secrets::Purpose::Recovery)? else {
        return Ok(None);
    };
    let text = String::from_utf8(bytes)
        .map_err(|_| format!("the saved recovery key of {account} is not valid UTF-8"))?;
    let text = text.trim().to_owned();
    if text.is_empty() {
        Ok(None)
    } else {
        Ok(Some(text))
    }
}

/// Remembers the recovery key. It is as sensitive as the password, so the file
/// is sealed with the Corvus secret when one is available and readable by its
/// owner only.
pub fn set_recovery_key(account: &str, key: &str) -> Result<(), String> {
    write_secret(
        account,
        "recovery-key",
        secrets::Purpose::Recovery,
        key.trim().as_bytes(),
    )
}

fn read_secret(
    account: &str,
    file: &str,
    purpose: secrets::Purpose,
) -> Result<Option<Vec<u8>>, String> {
    let dir = account_dir(account)?;
    secrets::read_file(&dir.join(file), purpose, account, secrets::crypto()?)
}

fn write_secret(
    account: &str,
    file: &str,
    purpose: secrets::Purpose,
    bytes: &[u8],
) -> Result<(), String> {
    let dir = account_dir(account)?;
    create_account_dir(account)
        .map_err(|error| format!("cannot create {}: {error}", dir.display()))?;
    secrets::write_file(&dir.join(file), purpose, account, bytes, secrets::crypto()?)
}

/// Encrypts the saved login and recovery key of every account that are still
/// plaintext: older versions and a manual login from a terminal wrote them in
/// plaintext. Called once when the keyring is unlocked.
pub(crate) fn migrate_plaintext(crypto: &secrets::Crypto) -> Result<(), String> {
    let base = root()?.join("accounts");
    let Ok(entries) = fs::read_dir(&base) else {
        return Ok(());
    };
    for entry in entries.filter_map(Result::ok) {
        let dir = entry.path();
        if !dir.is_dir() {
            continue;
        }
        let Some(account) = account_of(&dir) else {
            continue;
        };
        for (file, purpose) in [
            ("session.json", secrets::Purpose::Session),
            ("recovery-key", secrets::Purpose::Recovery),
        ] {
            let path = dir.join(file);
            let data = match fs::read(&path) {
                Ok(data) => data,
                Err(error) if error.kind() == std::io::ErrorKind::NotFound => continue,
                Err(error) => return Err(format!("cannot read {}: {error}", path.display())),
            };
            if secrets::is_frame(&data) {
                continue;
            }
            let frame = crypto.seal(purpose, &account, &data)?;
            write_atomic(&path, &frame)
                .map_err(|error| format!("cannot encrypt {}: {error}", path.display()))?;
        }
    }
    Ok(())
}

/// Whether the store of an account was created without a passphrase.
///
/// A SQLite store cannot change its passphrase later: opening an unencrypted
/// store with the Corvus secret fails, and so does the reverse. The account
/// therefore remembers which one it is, so both a manual login from a terminal
/// and a start from Corvus open the same store.
pub fn store_is_plain(account: &str) -> bool {
    account_dir(account)
        .map(|dir| dir.join("store-plain").exists())
        .unwrap_or(false)
}

/// Records how the store was created. Called once, right after the login.
pub fn set_store_plain(account: &str, plain: bool) -> std::io::Result<()> {
    let dir = account_dir_io(account)?;
    create_account_dir(account)?;
    let path = dir.join("store-plain");
    if plain {
        fs::write(path, b"")?;
    } else {
        match fs::remove_file(path) {
            Ok(()) => {}
            Err(error) if error.kind() == std::io::ErrorKind::NotFound => {}
            Err(error) => return Err(error),
        }
    }
    Ok(())
}

/// Every account with a directory, newest first is not meaningful here, so the
/// order is the directory order (stable enough and cheap).
pub fn list() -> Result<Vec<String>, String> {
    let base = root()?.join("accounts");
    let Ok(entries) = fs::read_dir(&base) else {
        return Ok(Vec::new());
    };
    let mut accounts: Vec<String> = entries
        .filter_map(Result::ok)
        .filter(|entry| entry.path().is_dir())
        .filter_map(|entry| account_of(&entry.path()))
        .collect();
    accounts.sort();
    Ok(accounts)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_directory_name_hides_the_account_and_is_stable() {
        let a = directory_name("@alice:example.org");
        let b = directory_name("@alice:example.org");
        let c = directory_name("@bob:example.org");
        assert_eq!(a, b, "the same account always lands in the same directory");
        assert_ne!(a, c, "two accounts never share a directory");
        assert_eq!(a.len(), 16);
        assert!(!a.contains("alice") && !a.contains("example"));
    }

    #[test]
    fn a_missing_home_is_an_error_not_a_temporary_directory() {
        assert!(root_from(None, None).is_err());
        assert!(root_from(Some(OsString::new()), Some(OsString::new())).is_err());
        assert_eq!(
            root_from(Some(OsString::from("/data")), None).expect("a data root"),
            PathBuf::from("/data/corvus-matrix")
        );
        assert_eq!(
            root_from(None, Some(OsString::from("/home/user"))).expect("a home root"),
            PathBuf::from("/home/user/.local/share/corvus-matrix")
        );
    }
}
