//! Where corvus-matrix keeps its accounts on disk.
//!
//! Each Matrix account owns one directory. The directory name is derived from
//! the account id, but never contains it: a Matrix id carries the homeserver
//! (`@alice:example.org`), and a path that repeats it would leak who the user
//! talks to into every backup and every directory listing. A short hash keeps
//! the names stable and collision-free; the real id lives in a file inside.

use std::fs;
use std::path::{Path, PathBuf};

/// `<data>/corvus-matrix`, following the XDG base directory rules the Qt side
/// uses for its own history.
pub fn root() -> PathBuf {
    if let Some(data) = std::env::var_os("XDG_DATA_HOME") {
        let path = PathBuf::from(data);
        if !path.as_os_str().is_empty() {
            return path.join("corvus-matrix");
        }
    }
    if let Some(home) = std::env::var_os("HOME") {
        return PathBuf::from(home).join(".local/share/corvus-matrix");
    }
    std::env::temp_dir().join("corvus-matrix")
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
pub fn account_dir(account: &str) -> PathBuf {
    root().join("accounts").join(directory_name(account))
}

/// Creates the account directory with owner-only permissions. The directory
/// holds the account id and its login, so other local users must not read it.
#[cfg(unix)]
pub fn create_account_dir(account: &str) -> std::io::Result<()> {
    use std::os::unix::fs::{DirBuilderExt, PermissionsExt};
    let dir = account_dir(account);
    fs::DirBuilder::new()
        .recursive(true)
        .mode(0o700)
        .create(&dir)?;
    // An account directory made by an older version may still be readable by
    // others; tighten it here as well.
    fs::set_permissions(&dir, fs::Permissions::from_mode(0o700))
}

#[cfg(not(unix))]
pub fn create_account_dir(account: &str) -> std::io::Result<()> {
    fs::create_dir_all(account_dir(account))
}

/// Writes a file through a temporary file in the same directory and renames it
/// into place. On Unix the temporary file is created owner-read-write only,
/// before any bytes are written, so the file is never readable by others.
#[cfg(unix)]
fn write_atomic(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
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
fn write_atomic(path: &Path, bytes: &[u8]) -> std::io::Result<()> {
    let tmp = path.with_extension("tmp");
    let _ = fs::remove_file(&tmp);
    fs::write(&tmp, bytes)?;
    fs::rename(&tmp, path)
}

/// Remembers which account a directory belongs to and which homeserver it uses.
pub fn remember(account: &str, homeserver: &str) -> std::io::Result<()> {
    let dir = account_dir(account);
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
    let text = fs::read_to_string(account_dir(account).join("homeserver")).ok()?;
    let text = text.trim().to_owned();
    if text.is_empty() {
        None
    } else {
        Some(text)
    }
}

/// The saved login of one account, as the JSON the SDK wrote.
///
/// The file holds the access token, so it is created owner-read-write only.
/// Everything else about the account (rooms, keys, messages) lives in the
/// encrypted store next to it.
pub fn session_json(account: &str) -> Option<String> {
    let text = fs::read_to_string(account_dir(account).join("session.json")).ok()?;
    if text.trim().is_empty() {
        None
    } else {
        Some(text)
    }
}

/// Saves the login of one account. Used once, right after a successful login.
pub fn set_session_json(account: &str, json: &str) -> std::io::Result<()> {
    let dir = account_dir(account);
    create_account_dir(account)?;
    write_atomic(&dir.join("session.json"), json.as_bytes())
}

/// The recovery key of the key backup, if the user gave one. It unlocks the
/// room keys of the past, which is the only way to read older messages of an
/// encrypted room.
pub fn recovery_key_of(account: &str) -> Option<String> {
    let text = fs::read_to_string(account_dir(account).join("recovery-key")).ok()?;
    let text = text.trim().to_owned();
    if text.is_empty() {
        None
    } else {
        Some(text)
    }
}

/// Remembers the recovery key. It is as sensitive as the password, so the file
/// is readable by its owner only.
pub fn set_recovery_key(account: &str, key: &str) -> std::io::Result<()> {
    let dir = account_dir(account);
    create_account_dir(account)?;
    write_atomic(&dir.join("recovery-key"), key.trim().as_bytes())
}

/// Whether the store of an account was created without a passphrase.
///
/// A SQLite store cannot change its passphrase later: opening an unencrypted
/// store with the Corvus secret fails, and so does the reverse. The account
/// therefore remembers which one it is, so both a manual login from a terminal
/// and a start from Corvus open the same store.
pub fn store_is_plain(account: &str) -> bool {
    account_dir(account).join("store-plain").exists()
}

/// Records how the store was created. Called once, right after the login.
pub fn set_store_plain(account: &str, plain: bool) -> std::io::Result<()> {
    create_account_dir(account)?;
    let path = account_dir(account).join("store-plain");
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
pub fn list() -> Vec<String> {
    let base = root().join("accounts");
    let Ok(entries) = fs::read_dir(&base) else {
        return Vec::new();
    };
    let mut accounts: Vec<String> = entries
        .filter_map(Result::ok)
        .filter(|entry| entry.path().is_dir())
        .filter_map(|entry| account_of(&entry.path()))
        .collect();
    accounts.sort();
    accounts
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
}
