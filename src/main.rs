//! corvus-matrix: the Matrix backend for Corvus.
//!
//! Corvus drives its backends as separate programs over a line protocol, the
//! same way it drives `corvus-cli` for Signal. This program speaks that
//! protocol for Matrix, so Corvus gains Matrix support without growing a Matrix
//! client of its own.
//!
//! ```
//! corvus-matrix --version            # the version Corvus reads
//! corvus-matrix describe             # identity and capabilities, as JSON
//! corvus-matrix login --homeserver https://matrix.example.org --user @you:example.org
//! corvus-matrix -o json listAccounts # the linked accounts
//! corvus-matrix -a @you:example.org jsonRpc   # the session Corvus talks to
//! ```

mod accounts;
mod envelope;
mod identity;
mod matrix;
mod mentions;
mod protocol;
mod secrets;

use serde_json::json;

const NAME: &str = "corvus-matrix";
const VERSION: &str = env!("CARGO_PKG_VERSION");
/// The backend protocol this program implements. 1 is the version `corvus-cli`
/// speaks today.
const PROTOCOL_VERSION: u32 = 1;

/// Glibc grows one malloc arena per contending thread and keeps freed memory in
/// them. The process has only a few threads now, so two arenas are plenty and
/// the memory comes back to the system sooner. Only glibc has this knob.
#[cfg(target_env = "gnu")]
fn tune_allocator() {
    // M_ARENA_MAX from <malloc.h>.
    const M_ARENA_MAX: i32 = -8;
    unsafe extern "C" {
        fn mallopt(param: i32, value: i32) -> i32;
    }
    // Only caps how many arenas malloc may create, before much was allocated.
    unsafe {
        mallopt(M_ARENA_MAX, 2);
    }
}

#[cfg(not(target_env = "gnu"))]
fn tune_allocator() {}

fn main() {
    tune_allocator();
    secrets::init();
    let args: Vec<String> = std::env::args().skip(1).collect();
    if let Err(message) = run(&args) {
        // stderr is a log line for Corvus, not a dialog: the caller shows the
        // exit code and this text.
        eprintln!("{NAME}: {message}");
        std::process::exit(1);
    }
}

fn run(args: &[String]) -> Result<(), String> {
    let first = args.first().map(String::as_str).unwrap_or("");
    match first {
        "" | "--help" | "-h" => {
            help();
            Ok(())
        }
        // Corvus reads this line to decide which backend features exist.
        "--version" | "-v" => {
            println!("{NAME} {VERSION}");
            Ok(())
        }
        "describe" => {
            let described = describe()?;
            println!(
                "{}",
                serde_json::to_string_pretty(&described).expect("a JSON value")
            );
            Ok(())
        }
        "login" => matrix::login(&args[1..]),
        "logout" => matrix::logout(&args[1..]),
        "recover" => matrix::recover(&args[1..]),
        _ => {
            // The `corvus-cli` command shape: `-o json listAccounts`,
            // `-a <account> jsonRpc`.
            if args.iter().any(|arg| arg == "listAccounts") {
                return list_accounts();
            }
            if args.iter().any(|arg| arg == "jsonRpc") {
                let account = args
                    .iter()
                    .position(|arg| arg == "-a")
                    .and_then(|index| args.get(index + 1))
                    .cloned()
                    .ok_or("jsonRpc needs an account (-a <user id>)")?;
                return matrix::daemon(&account);
            }
            Err(format!(
                "unknown command \"{}\"; try --help",
                args.join(" ")
            ))
        }
    }
}

fn help() {
    println!(
        "{NAME} {VERSION} — the Matrix backend for Corvus\n\
         \n\
         usage:\n  \
         {NAME} --version\n  \
         {NAME} describe\n  \
         {NAME} login --homeserver <url> --user <user id> [--password <password>]\n    \
         [--recovery-key <key>]\n  \
         {NAME} recover -a <user id> --key <recovery key>\n  \
         {NAME} logout -a <user id>\n  \
         {NAME} -o json listAccounts\n  \
         {NAME} -a <user id> jsonRpc\n\
         \n\
         The password can also come from CORVUS_MATRIX_PASSWORD, or be typed when\n\
         it is missing. CORVUS_CLI_SECRET encrypts the local Matrix store, the\n\
         saved login and the recovery key; Corvus passes it automatically (the\n\
         replaced secret in CORVUS_CLI_SECRET_PREVIOUS after a passphrase change).\n\
         \n\
         The recovery key of the key backup (Element: Settings -> Encryption ->\n\
         Recovery key) unlocks the history of an encrypted account. It can be\n\
         given at the login or later with `recover`, and it also comes from\n\
         CORVUS_MATRIX_RECOVERY_KEY. Without it only new messages show up."
    );
}

/// The handshake Corvus uses to know what this backend can do.
fn describe() -> Result<serde_json::Value, String> {
    Ok(json!({
        "protocol": "corvus-backend",
        "version": PROTOCOL_VERSION,
        "id": "matrix",
        "name": "Matrix",
        "program": NAME,
        "programVersion": VERSION,
        "accounts": accounts::list()?,
        // A capability that is missing is off. These are the ones this version really
        // implements; everything else (polls, pins, stickers) is absent rather than
        // half-working.
        "capabilities": [
            "text",
            "attachments",
            "groups",
            "rooms",
            "verification",
            "avatars",
            "profiles",
            "contact_profiles",
            "receipts",
            "typing",
            "mentions",
            "reactions"
        ]
    }))
}

fn list_accounts() -> Result<(), String> {
    let accounts: Vec<serde_json::Value> = accounts::list()?
        .iter()
        .map(|account| json!({"number": account}))
        .collect();
    println!("{}", json!(accounts));
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn the_version_line_names_this_program() {
        // Corvus matches the program name to decide how to treat the backend.
        assert!(format!("{NAME} {VERSION}").starts_with("corvus-matrix "));
    }

    #[test]
    fn describe_declares_the_protocol_it_speaks() {
        let described = describe().expect("a description");
        assert_eq!(described["protocol"], json!("corvus-backend"));
        assert_eq!(described["version"], json!(PROTOCOL_VERSION));
        assert_eq!(described["id"], json!("matrix"));
        let capabilities = described["capabilities"].as_array().expect("a list");
        assert!(capabilities.iter().any(|capability| capability == "text"));
        assert!(capabilities
            .iter()
            .any(|capability| capability == "reactions"));
        assert!(capabilities
            .iter()
            .any(|capability| capability == "contact_profiles"));
    }

    #[test]
    fn jsonrpc_without_an_account_is_refused() {
        let args: Vec<String> = ["jsonRpc"].iter().map(|s| s.to_string()).collect();
        assert!(run(&args).is_err());
    }

    #[test]
    fn an_unknown_command_is_refused() {
        let args: Vec<String> = ["frobnicate"].iter().map(|s| s.to_string()).collect();
        assert!(run(&args).is_err());
    }
}
