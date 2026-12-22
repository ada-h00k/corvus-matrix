# corvus-matrix

The Matrix backend for [Corvus](https://github.com/ada-h00k/Corvus). It is a
separate program: Corvus
starts it, talks to it over the same line protocol it uses for `corvus-cli`, and
shows the Matrix chats next to the Signal chats. Installing it is optional — a
Corvus without `corvus-matrix` is a Signal client, exactly as before.

```
Corvus (Qt)  ──JSON-RPC over stdin/stdout──▶  corvus-cli     (Signal)
             └──────────────────────────────▶  corvus-matrix  (Matrix)
```

## What works in 1.4

| Area | State |
| --- | --- |
| Log in with a Matrix account, session survives restarts | yes |
| Encrypted rooms (Olm/Megolm through the Matrix Rust SDK) | yes |
| Direct chats and group rooms, inviting people into a group | yes |
| Text messages, replies (as quotes) | yes |
| Mentions in groups (`@name`, with `m.mentions` and HTML pill) | yes |
| Send and receive files, images, audio, video, also in encrypted rooms | yes |
| Avatars for people and rooms | yes |
| Read receipts and typing notices (sent and received) | yes |
| Editing and deleting messages for everyone | yes |
| Reactions (add, receive, remove, also with edits) | yes |
| Polls, pins, stickers | no |
| View Once, disappearing messages, safety numbers, history import | no — these do not exist in Matrix |
| Device verification (seven emojis, started from Corvus) | yes |
| Key backup | yes, with the recovery key |

A feature Corvus asks for that is not in the list above is answered with an
error, not with a silent no-op, so the chat shows the failure instead of a
message that never arrived.

## Build

```sh
cargo build --release
# -> target/release/corvus-matrix
```

Rust 1.85 or newer. The Matrix SDK is linked in, so the first build takes a few
minutes; the Qt program is not affected by that.

## Use

1. Put `corvus-matrix` somewhere on your `PATH`, or remember its full path.
2. Link an account:

   ```sh
   corvus-matrix login --homeserver https://matrix.example.org --user @you:example.org
   ```

   The password is asked on the terminal, or read from `CORVUS_MATRIX_PASSWORD`.
   The recovery key of the key backup is optional and goes in
   `CORVUS_MATRIX_RECOVERY_KEY` or `--recovery-key`.
3. In Corvus: **Settings → Advanced**, switch Matrix on and choose the program,
   then **Accounts → Matrix → Add account …**. The same page switches back to
   `corvus-cli`.

`corvus-matrix -o json listAccounts` shows the linked accounts, `logout -a
@you:example.org` removes one, its local data and revokes its access token on the
homeserver. `recover -a @you:example.org --key <recovery key>` restores the
history of an account that is already linked.

## History and the recovery key

A Matrix room is encrypted end to end, so the server holds messages this device
cannot read without the room keys. Two ways lead to the older messages:

- **Recovery key** (implemented): Element → Settings → Encryption → *Recovery
  key*. `corvus-matrix` imports the room keys from the key backup with it and
then replays the newest 40 messages of every room, so the chats are there on the
  first start. The key is kept in `recovery-key` (mode 0600; sealed with the
  Corvus secret when one is available).
- **Verification from another device**: the emoji comparison that Element
  offers. Corvus shows it under Accounts → Matrix → *Verify this device …*: pick
  the other device, compare the seven emojis there and confirm. A verified device
  also gets the room keys of the other device, so the history is readable.

Without either, new messages arrive normally, but the history stays empty.

## Where the data lives

```
$XDG_DATA_HOME/corvus-matrix/
  keyring.enc      wraps the master key with CORVUS_CLI_SECRET (mode 0600)
  accounts/<hash>/
    account          the Matrix user id
    homeserver       the homeserver URL
    store/           the SDK state store: rooms, members, crypto keys, message cache
    identity.json    timestamp ↔ event id, for quotes, edits, reactions and read receipts
    session.json     the login: user id, device id, access token (mode 0600)
    recovery-key     the key backup's recovery key, if one was given (mode 0600)
    store-plain      marker: this store has no passphrase (a login from a terminal)
```

The directory name is a hash, so the path does not repeat who the account talks
to. If neither `XDG_DATA_HOME` nor `HOME` is set, the program refuses to run
instead of using a shared temporary directory. When Corvus starts the backend it
passes the secret that unlocks its own history in `CORVUS_CLI_SECRET`;
`corvus-matrix` uses the same secret as the passphrase of the SQLite store and,
like `corvus-cli` and `corvus-irc`, to encrypt the saved login and the recovery
key. `keyring.enc` wraps a random master key with a key derived from the secret
by Argon2id, and the two files are XChaCha20-Poly1305 frames sealed with a
subkey of that master key; the purpose and the account id are bound into the
authentication. After a passphrase change Corvus also passes the replaced
secret in `CORVUS_CLI_SECRET_PREVIOUS`; the keyring is then re-wrapped under
the new secret and the files stay as they are.

Without Corvus (a manual `login` from a terminal, or manual commands without the
variable), the store stays unencrypted and the saved login and recovery key stay
plaintext with mode 0600, so the program still works without the variable. The
account keeps that store choice, because a SQLite store cannot change its
passphrase later. `logout` and a new `login` from inside Corvus (which passes
the secret) encrypt the store, and plaintext logins from before are sealed on
first use. A manual command on data that is already encrypted needs
`CORVUS_CLI_SECRET` set by hand; otherwise it fails with a clear error.

`session.json` holds the access token. With a secret it is encrypted like the
recovery key; without one it is written owner-read-write only (0600), which is
the same protection the other Matrix command line clients use. A token that
leaks can be made useless by revoking the device in the homeserver's own
account settings.

### Memory

The SDK is set up for a small backend, not for a full client. The store opens
two SQLite connections (the documented minimum: one reads, one writes) with a
500 KiB page cache instead of one connection per CPU core with 2 MiB, the event
cache is off because Corvus reads history and members directly and the cache
would keep a second copy of every received event, and the Tokio runtime uses
two worker threads instead of one per core. On Linux with glibc the allocator
keeps at most two arenas. Attachments are limited to 50 MiB in both directions,
and one protocol request line to 16 MiB. None of this changes what the backend
can do.

## The protocol

`corvus-matrix` implements the `corvus-cli` protocol as Corvus uses it today:

```
corvus-matrix --version                        # "corvus-matrix 1.5.0"
corvus-matrix describe                         # identity + capabilities as JSON
corvus-matrix -o json listAccounts             # [{"number": "@you:example.org"}]
corvus-matrix -a @you:example.org jsonRpc      # the session
```

In `jsonRpc`, one request per line:

```json
{"jsonrpc":"2.0","id":1,"method":"send","params":{"recipient":["@alice:example.org"],"message":"hi"}}
{"jsonrpc":"2.0","id":1,"result":{"timestamp":1700000000000}}
```

Incoming messages are pushed as notifications:

```json
{"jsonrpc":"2.0","method":"receive","params":{"envelope":{"sourceUuid":"@alice:example.org","sourceName":"Alice","timestamp":1700000000000,"dataMessage":{"message":"hi"}}}}
```

The envelope is the shape `crates/corvus-core/src/domain/envelope.rs` parses, so
Corvus needs no change for a new message. Implemented methods: `send`,
`listContacts`, `listGroups`, `getAvatar`, `getContactProfile`, `getAttachment`, `downloadAttachment`,
`sendReaction`, `sendReceipt`, `sendTyping`, `getProfile`, `updateProfile`, `createDirectRoom`,
`createRoom`, `joinRoom`, `listPublicRooms`, `listSpaces`, `spaceChildren`,
`invite`, `roomInfo`, `updateRoom`, `leaveRoom`, `cancelVerification`,
`listDevices`, `verifyDevice`, `confirmVerification`, `listIdentities` (always
empty: a Matrix device is verified, it has no safety number).

`createDirectRoom` reuses the direct room with a user and creates it when there
is none. `createRoom` makes a private, encrypted group with a name, an optional
topic and the user ids to invite. `joinRoom` takes a room id, an alias or a
`matrix.to` link. `invite` invites people into a group; a bare user name is
completed with the own server, so `alice` works as well as `@alice:example.org`.
`roomInfo` answers what the group settings dialog needs (name, topic, joined
members, invited people, and whether this account may change them), `updateRoom`
renames a room or changes its topic, and `leaveRoom` leaves it. All three take a
`roomId`; a `userId` instead finds the direct room with that person, so a normal
chat has the same settings and no room is created for them.

A space (`m.space`) holds rooms instead of messages, so it is no chat and
`listGroups` and the message stream leave it out. `listPublicRooms` searches the
public directory of the homeserver; `query` is the search text and `since` the
page token from the previous answer. `listSpaces` names the spaces the account
is in, and `spaceChildren` lists the rooms a space points at (`m.space.child`,
in the order the space gives). A room the account is not in is named through the
homeserver's room summary when the server allows it; otherwise it shows its room
id, which is enough to join it. `joinRoom` answers `isSpace`, so the client knows
whether it joined a chat or a space.

A group message carries the room name in `groupInfo.groupName`, so Corvus can
title a chat that only a message created. `listGroups` names a room by its
`m.room.name`, then by its joined members, and only then by its room id.

`sendReaction` adds an emoji reaction (`emoji`, `targetTimestamp`) to a message,
takes it back with `remove: true`, or replaces the account's previous reaction on
that message. Incoming `m.reaction` events and redactions arrive as Signal-shaped
reaction envelopes; a reaction to an edited message addresses the original
event through its Corvus timestamp.

`verifyDevice` starts a short-auth-string verification with another device of the
account. The progress is pushed as a `verification` notification (`requested`,
`compare` with the seven emojis, `done`, `cancelled`), and `confirmVerification`
takes the answer of the dialog.

`getContactProfile` takes a Matrix user id as `recipient` and returns what the
homeserver publishes for that account: `name`, `username`, `address` (the user
id) and `about` (a published status or bio text when the server exposes one).

`describe` is the handshake the plan in the Corvus repository
(`docs/MULTIMESSENGER.md`) describes. Corvus still decides version-gated features
from the version line: `corvus-matrix` reports `1.5.0` (Matrix reactions need
1.3.0 or newer) and an empty Signal version, which turns the Signal-only controls
off.

## Known limits

* One account per process, one backend at a time in Corvus. Several accounts at
  once is the next step (see the plan).
* The chat history of both backends is still one encrypted file
  (`history.corvus`). Signal and Matrix keys cannot collide (`+…`, `g:…` vs.
  `@…`, `!…`), so nothing is lost, but a switch shows both histories until the
  per-account store from the plan is in place.
* Verification works from Corvus with another device of the same account. An
  incoming request (the other device starts) is not answered yet.
* `logout` deletes the local data and revokes the access token on the
  homeserver. The device can stay in the account's device list; remove it in
  the account settings of the homeserver.

## Tests

```sh
cargo test
```

Unit tests cover the envelope shape (including reactions), the reaction tracking,
the timestamp map, the direct-room selection, the JSON-RPC framing and the
account directory. They do not cover the network: a run against a real
homeserver needs an account and is not part of `cargo test`.

## Working on the code

After a fresh clone, turn on the commit hook once:

```sh
chmod +x .githooks/commit-msg
git config core.hooksPath .githooks
```

It rejects a commit that names an AI coding agent as author, co-author or in the
message. Nothing else changes about how you commit.
