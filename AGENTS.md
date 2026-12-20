# AGENTS.md

Instructions for AI coding agents (and a useful checklist for human contributors) working on corvus-matrix.

corvus-matrix is the Matrix backend of [Corvus](https://github.com/ada-h00k/Corvus), a desktop multi-messenger. It is a single Rust executable built on the [Matrix Rust SDK](https://github.com/matrix-org/matrix-rust-sdk). Corvus starts it as a separate process and talks to it over a JSON-RPC line protocol on stdin/stdout, the same protocol it uses for `corvus-cli` (Signal). Installing it is optional. Read [README.md](README.md) first.

## Hard rules

1. **Reuse what exists.** Before writing anything new, search this repository and the Matrix SDK for an existing implementation (helpers, conversions, protocol framing, account directory handling, timestamp mapping, test builders) and use or extend it. Do not add a second implementation of something that already exists, not even a slightly different one. If an existing piece almost fits, generalise it instead of copying it. Use what `matrix-sdk` already provides (room handling, encryption, verification, key backup, media) instead of reimplementing it. Before adding a dependency, check whether the standard library or a crate already in `Cargo.toml` does the job.
2. **Rust only.** All code in this repository is Rust. Do not add C or C++ sources, build scripts that compile foreign code, or a second language for tooling. Avoid `unsafe`; the one existing use (the glibc allocator setting in `src/main.rs`) is the exception, not a pattern. Native code reaches the program only through existing dependencies.
3. **Code comments are in English.** This covers source comments, doc comments, test names and descriptions, log and error messages, and developer docs.
4. **Commit messages must not name AI agents.** No `Co-Authored-By` trailers, no "Generated with …", no agent or vendor names in the author, committer or message. The `commit-msg` hook in `.githooks/` rejects such commits. Activate it with `git config core.hooksPath .githooks` and never bypass it with `--no-verify`. Write commit messages in English, in the imperative mood, describing what changed and why.

## What this program is

- A backend that speaks the `corvus-cli` protocol for Matrix: `--version`, `describe`, `login`, `logout`, `recover`, `-o json listAccounts` and `-a <user id> jsonRpc`.
- One account per process. Corvus starts one `jsonRpc` process per account.
- `stdout` of `jsonRpc` carries protocol lines only: one JSON object per line, written through `src/protocol.rs`. Logs and errors go to `stderr`. Never print anything else to `stdout` while the daemon runs.
- Corvus is the only intended client. The wire format is a contract with it (see below).

## Repository layout

| File | What it does |
|---|---|
| `src/main.rs` | Command line, `--version`, `describe`, allocator tuning, dispatch to the commands |
| `src/matrix.rs` | The Matrix client, login/logout/recover, the sync loop and every RPC method |
| `src/protocol.rs` | JSON-RPC line framing and the error shape Corvus reads |
| `src/envelope.rs` | Matrix events to the `receive` envelope Corvus parses (no network, unit tested) |
| `src/identity.rs` | The persisted map between Matrix event ids and Corvus' millisecond timestamps |
| `src/accounts.rs` | The on-disk account directories (hashed names, XDG data directory) |

Put new code in the module that already owns the topic. Create a new module only for a genuinely new area, with a header comment that says what it does. `matrix.rs` is large; when adding substantial new functionality, prefer a focused module with its own tests over making it larger, and keep pure mapping logic free of SDK and network access so it stays unit testable.

## The contract with Corvus

Corvus parses what this program prints, and it parses it with the same code it uses for `corvus-cli`. A change to a method name, parameter, field name, field type or notification shape can break the GUI without any compile error.

- The envelope shape is defined by Corvus' `crates/corvus-core/src/domain/envelope.rs`. Read it before changing `src/envelope.rs`, and map Matrix events onto that shape instead of inventing new fields.
- Do not rename, remove or retype existing fields or methods. Add fields instead; Corvus ignores what it does not know.
- Stay consistent with `corvus-cli` where both implement the same method (`send`, `listGroups`, `listContacts`, `getAvatar`, `sendReceipt`, `sendTyping`, `getProfile`, `updateProfile` and so on), so the GUI needs one code path, not one per backend.
- A method or feature the backend does not implement is answered with an error, never with a silent no-op, so the chat shows the failure instead of a message that never arrived.
- Do not fake a feature Matrix does not have. Signal concepts (safety numbers, View Once, disappearing messages, history import from a phone) do not exist here. `listIdentities` stays empty because a Matrix device is verified, not given a safety number.
- `describe` reports the identity and capabilities of this backend. It must list only what is really implemented. When a method is added or finished, update `describe` and the README table in the same change. Keep it in line with Corvus' `docs/MULTIMESSENGER.md`.
- Verification and trust are Matrix concepts (cross-signing, short-auth-string verification, key backup). Do not model them as Signal safety numbers.

## Security and data at rest

- Corvus passes the secret that unlocks its own history in `CORVUS_CLI_SECRET`. It is used as the passphrase of the SQLite store, so rooms, messages and crypto keys are encrypted at rest with the same unlock. Keep using it; do not invent a second secret or encryption scheme, and do not add plaintext copies of data, even temporarily.
- A store created without a secret stays unencrypted, because a SQLite store cannot change its passphrase later. Do not silently switch an existing store between modes.
- `session.json` and `recovery-key` are written owner-read-write only (mode 0600). Keep it that way for every new file that holds a token, key or password.
- Never log passwords, access tokens, recovery keys, room keys, message bodies or attachment contents. Never accept secrets through logged command lines beyond what exists now; prefer the existing environment variables (`CORVUS_MATRIX_PASSWORD`, `CORVUS_MATRIX_RECOVERY_KEY`) and the terminal prompt.
- Account directory names are hashes so a path never repeats who the account talks to. Do not put user ids, room ids or server names in file or directory names.
- End-to-end encryption stays on by default for rooms the backend creates. Do not add a way to send to an encrypted room in plaintext.
- Treat everything from the homeserver as untrusted input. Parse defensively, bound sizes, and sanitise file names before they touch the file system.
- Do not change the on-disk layout without a migration that is atomic, versioned and tested. An interrupted run must leave the old data intact. `logout` deletes local data; it does not revoke the device on the homeserver, and that behaviour must stay clearly documented.
- Tests must not contain real credentials, real user ids or real server names; use `example.org` style values.

## Resource use

This backend is meant to be small, because Corvus can run it next to other backends. The current limits are deliberate: two Tokio worker threads, a SQLite store with two connections and a small page cache, the SDK event cache off, and at most two glibc malloc arenas. Do not raise them, or add a second runtime or large caches, without measuring memory before and after and saying so in the commit message.

## Dependencies

- `matrix-sdk` is used with default features off and only the features in `Cargo.toml` (`e2e-encryption`, `sqlite`, `rustls-aws-lc-rs`, `bundled-sqlite`). Add a feature only when a new capability needs it. Do not enable a second TLS stack.
- Keep `Cargo.lock` committed and build with `--locked`. The SDK changes quickly: upgrade it deliberately, in its own change, and fix the adaptations in the same change.
- Respect `rust-version` in `Cargo.toml`.
- Do not add a dependency that introduces a known security advisory.

## Build and test

```sh
cargo build --release --locked   # target/release/corvus-matrix; the first build takes a few minutes
cargo test --locked
cargo fmt
cargo clippy --all-targets
```

- New behaviour needs a test in the module's `#[cfg(test)]` block. The existing tests cover the envelope shape, the timestamp map, the JSON-RPC framing and the account directory; extend those and reuse their helpers.
- Tests must be deterministic and offline. They must not contact a homeserver. A run against a real homeserver needs an account and is not part of `cargo test`.
- The release workflow builds the program (and smoke-tests `--version`) but does not run `cargo test`, so run the tests locally before you commit.
- The release builds for several operating systems. Keep platform-specific code behind `cfg` attributes the way the allocator tuning is.
- Keep `cargo fmt` and `cargo clippy` clean for the code you touch, and do not reformat unrelated code.

## Versioning and docs

- The version lives in `Cargo.toml` and is what `--version` prints. Corvus reads it, and a pinned release of this program is bundled in its AppImage and Flatpak; do not change the version line format without updating Corvus' parser. Keep the version strings in `README.md` and `describe` in line with `Cargo.toml`.
- Update `README.md` when behaviour, supported methods, the feature table, environment variables or build requirements change. The environment variables in use are `CORVUS_CLI_SECRET`, `CORVUS_CLI_SECRET_PREVIOUS`, `CORVUS_MATRIX_PASSWORD`, `CORVUS_MATRIX_RECOVERY_KEY` and `CORVUS_MATRIX_HOMESERVER`, plus `XDG_DATA_HOME` for the data directory.
- A release must keep the asset names the Corvus workflows expect.

## Working style

- Keep changes focused. Do not mix refactors with behaviour changes.
- corvus-matrix is licensed under AGPL-3.0. Do not add code or dependencies whose license is incompatible with it.
