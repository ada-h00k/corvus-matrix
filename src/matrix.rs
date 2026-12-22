//! The Matrix side: one account, one process.
//!
//! Corvus starts this program as `corvus-matrix -a <user id> jsonRpc` and then
//! talks to it the same way it talks to `corvus-cli`. This module owns the
//! Matrix client, the sync loop and the method dispatch.

use std::collections::HashMap;
use std::io::{Read, Write};
use std::path::PathBuf;
use std::sync::{Arc, Mutex};
use std::time::Duration;

use base64::Engine as _;
use futures_util::StreamExt;
use matrix_sdk::attachment::AttachmentConfig;
use matrix_sdk::authentication::matrix::MatrixSession;
use matrix_sdk::config::SyncSettings;
use matrix_sdk::deserialized_responses::SyncOrStrippedState;
use matrix_sdk::encryption::verification::{
    SasState, SasVerification, VerificationRequest, VerificationRequestState,
};
use matrix_sdk::media::{MediaFormat, MediaRequestParameters};
use matrix_sdk::room::{IncludeRelations, MessagesOptions, RelationsOptions, Room};
use matrix_sdk::ruma::api::client::directory::get_public_rooms_filtered::v3::Request as PublicRoomsRequest;
use matrix_sdk::ruma::api::client::profile::DisplayName;
use matrix_sdk::ruma::api::client::receipt::create_receipt::v3::ReceiptType;
use matrix_sdk::ruma::api::client::room::create_room::v3::{
    Request as CreateRoomRequest, RoomPreset,
};
use matrix_sdk::ruma::api::Direction;
use matrix_sdk::ruma::directory::{Filter as DirectoryFilter, PublicRoomsChunk};
use matrix_sdk::ruma::events::reaction::ReactionEventContent;
use matrix_sdk::ruma::events::receipt::ReceiptThread;
use matrix_sdk::ruma::events::relation::{Annotation, InReplyTo, RelationType, Reply};
use matrix_sdk::ruma::events::room::encryption::RoomEncryptionEventContent;
use matrix_sdk::ruma::events::room::member::{
    MembershipState, OriginalSyncRoomMemberEvent, StrippedRoomMemberEvent,
};
use matrix_sdk::ruma::events::room::message::{
    MessageType, OriginalSyncRoomMessageEvent, Relation, ReplacementMetadata,
    RoomMessageEventContent,
};
use matrix_sdk::ruma::events::room::power_levels::RoomPowerLevels;
use matrix_sdk::ruma::events::room::redaction::OriginalSyncRoomRedactionEvent;
use matrix_sdk::ruma::events::room::MediaSource;
use matrix_sdk::ruma::events::space::child::SpaceChildEventContent;
use matrix_sdk::ruma::events::typing::SyncTypingEvent;
use matrix_sdk::ruma::events::SyncStateEvent;
use matrix_sdk::ruma::events::{
    AnySyncMessageLikeEvent, AnySyncTimelineEvent, InitialStateEvent, Mentions,
    OriginalSyncMessageLikeEvent,
};
use matrix_sdk::ruma::room::RoomType;
use matrix_sdk::ruma::{
    EventId, OwnedEventId, OwnedRoomOrAliasId, OwnedServerName, OwnedUserId, RoomId, RoomOrAliasId,
    ServerName, UInt, UserId,
};
use matrix_sdk::{Client, SqliteStoreConfig};
use serde_json::{json, Map, Value};
use tokio::io::{AsyncBufRead, AsyncBufReadExt, AsyncWriteExt, BufReader};
use tokio::sync::mpsc;

use crate::accounts;
use crate::envelope::{Attachment, Incoming, Reaction};
use crate::identity::Identity;
use crate::protocol::{self, Request};
use crate::secrets;

/// Largest attachment this backend lets through. Corvus shows files inline
/// and keeps them in memory, so one huge file must not exhaust the process.
const MAX_ATTACHMENT_BYTES: usize = 50 * 1024 * 1024;

/// Largest JSON-RPC request line this backend buffers. Corvus sends message
/// text, paths and ids; attachments travel as file paths, never inline.
const MAX_REQUEST_LINE_BYTES: usize = 16 * 1024 * 1024;

/// At most this many JSON-RPC calls run at once; further lines wait in the pipe.
const MAX_CONCURRENT_REQUESTS: usize = 64;

/// One tracked `m.reaction` event, so its redaction can become a remove
/// envelope for Corvus.
#[derive(Clone, Debug)]
struct ReactionRecord {
    room_id: String,
    target_event: String,
    target_ts: i64,
    target_author: String,
    emoji: String,
    sender: String,
}

/// The latest reaction event per room, target and reactor, plus the records
/// needed to resolve a redacted reaction event id. Bounded so a long-lived
/// process does not keep every reaction ever seen.
#[derive(Default)]
struct ReactionLog {
    records: HashMap<String, ReactionRecord>,
    active: HashMap<(String, String, String), String>,
}

const MAX_TRACKED_REACTIONS: usize = 4096;

impl ReactionLog {
    fn remember(&mut self, event_id: &str, record: ReactionRecord) {
        if self.records.len() >= MAX_TRACKED_REACTIONS && !self.records.contains_key(event_id) {
            if let Some(old_id) = self.records.keys().next().cloned() {
                if let Some(old) = self.records.remove(&old_id) {
                    let key = (old.room_id, old.target_event, old.sender);
                    if self.active.get(&key).map(String::as_str) == Some(old_id.as_str()) {
                        self.active.remove(&key);
                    }
                }
            }
        }
        let key = (
            record.room_id.clone(),
            record.target_event.clone(),
            record.sender.clone(),
        );
        self.active.insert(key, event_id.to_owned());
        self.records.insert(event_id.to_owned(), record);
    }

    /// Returns the record when this event is the newest reaction of its reactor
    /// on the target. An older reaction that was redacted after a newer one
    /// replaced it in Corvus must not clear the newer emoji.
    fn take_active(&mut self, event_id: &str) -> Option<ReactionRecord> {
        let record = self.records.remove(event_id)?;
        let key = (
            record.room_id.clone(),
            record.target_event.clone(),
            record.sender.clone(),
        );
        if self.active.get(&key).map(String::as_str) == Some(event_id) {
            self.active.remove(&key);
            Some(record)
        } else {
            None
        }
    }
}

/// The account (a Matrix user id) this process serves.
pub struct Session {
    client: Client,
    account: String,
    dir: PathBuf,
    identity: Arc<Mutex<Identity>>,
    /// The running verifications, by flow id, so the dialog can confirm them.
    verifications: Arc<Mutex<HashMap<String, SasVerification>>>,
    /// Where Corvus is: the writer channel of this session. A verification
    /// reports its progress through a notification on it.
    updates: Arc<Mutex<Option<mpsc::Sender<String>>>>,
    /// Direct rooms this session knows, by the other user's id. `create_dm`
    /// writes `m.direct` on the server, and the local copy only follows with
    /// the next sync; without this cache a typing notice and the message right
    /// after it would each open their own room.
    dms: Arc<Mutex<HashMap<String, String>>>,
    /// Serializes finding or opening a direct room, so two calls at once
    /// (typing and send) do not open two rooms.
    dm_lock: Arc<tokio::sync::Mutex<()>>,
    /// Who is typing in each room, by room id. A Matrix typing event carries
    /// the full list, so the previous list says who started and who stopped.
    typing: Arc<Mutex<HashMap<String, Vec<String>>>>,
    /// Recent reactions, so redacting one becomes a remove envelope.
    reactions: Arc<Mutex<ReactionLog>>,
}

impl Clone for Session {
    fn clone(&self) -> Self {
        Session {
            client: self.client.clone(),
            account: self.account.clone(),
            dir: self.dir.clone(),
            identity: Arc::clone(&self.identity),
            verifications: Arc::clone(&self.verifications),
            updates: Arc::clone(&self.updates),
            dms: Arc::clone(&self.dms),
            dm_lock: Arc::clone(&self.dm_lock),
            typing: Arc::clone(&self.typing),
            reactions: Arc::clone(&self.reactions),
        }
    }
}

fn fail(message: impl Into<String>) -> String {
    message.into()
}

/// The unlock secret Corvus already hands to its backends. It is the
/// passphrase of the Matrix store and unlocks the keyring of the saved login
/// and the recovery key, so everything is as protected as the chat history.
fn store_passphrase() -> Option<&'static str> {
    secrets::current_secret()
}

/// Opens the local store of an account and connects to its homeserver.
///
/// The SDK keeps rooms and crypto keys in the store; the login itself (user id,
/// device id, access token) is a separate small file, so it is restored here.
/// Nothing in this function talks to the network except the well-known lookup
/// `build` may do.
async fn connect(account: &str, homeserver: &str) -> Result<Client, String> {
    require_https_homeserver(homeserver)?;
    let dir = accounts::account_dir(account)?;
    accounts::create_account_dir(account)
        .map_err(|e| fail(format!("cannot create {}: {e}", dir.display())))?;
    // The passphrase of a store cannot change after it was created, so an account
    // that was logged in from a terminal (no Corvus secret) keeps its plain store.
    let passphrase: Option<&str> = if accounts::store_is_plain(account) {
        None
    } else {
        store_passphrase()
    };
    if accounts::store_is_plain(account) && store_passphrase().is_some() {
        eprintln!(
            "corvus-matrix: the store of {account} is not encrypted (it was created without the Corvus secret); \
             log out and in again from Corvus to encrypt it"
        );
    }
    // The SDK defaults open up to four SQLite connections per CPU core, each
    // with a 2 MiB page cache, for each of its four databases. One account with
    // a handful of calls needs far less: two connections are the documented
    // minimum (one reads, one writes), and 500 KiB of cache is what the SDK's
    // own low-memory preset uses.
    let store = SqliteStoreConfig::new(dir.join("store"))
        .passphrase(passphrase)
        .pool_max_size(2)
        .cache_size(500_000)
        .journal_size_limit(2_000_000);
    Client::builder()
        .homeserver_url(homeserver)
        .sqlite_store_with_config_and_cache_path(store, None::<&std::path::Path>)
        // Corvus reads the history and the members straight from the server and
        // never opens a timeline, so the event cache would only keep a second
        // copy of every received event in memory as well.
        .with_event_cache(false)
        .build()
        .await
        .map_err(|e| fail(format!("cannot open the Matrix store: {e}")))
}

/// A homeserver address must use HTTPS: the login sends the password and every
/// request carries the access token, so plain HTTP would expose both.
fn require_https_homeserver(homeserver: &str) -> Result<(), String> {
    let trimmed = homeserver.trim();
    let Some(rest) = trimmed.strip_prefix("https://") else {
        return Err(fail(format!(
            "the homeserver address must start with https:// (got {homeserver:?})"
        )));
    };
    let host = rest.split(['/', '?', '#']).next().unwrap_or("");
    if host.is_empty() || host.chars().any(char::is_whitespace) {
        return Err(fail(format!(
            "not a valid homeserver address: {homeserver:?}"
        )));
    }
    Ok(())
}

/// The Tokio runtime of a command: one sync loop and a few JSON-RPC calls do
/// not need a worker thread per CPU core. The default runtime starts that many,
/// and every thread brings its own stack and allocator arena.
fn runtime() -> Result<tokio::runtime::Runtime, String> {
    const WORKERS: usize = 2;
    tokio::runtime::Builder::new_multi_thread()
        .worker_threads(WORKERS)
        .enable_all()
        .build()
        .map_err(|e| fail(format!("cannot start the runtime: {e}")))
}

impl Session {
    /// Opens the store of an account and restores its saved login, so a running
    /// account needs no password.
    pub async fn open(account: &str) -> Result<Session, String> {
        let dir = accounts::account_dir(account)?;
        let homeserver = accounts::homeserver_of(account)
            .ok_or_else(|| fail(format!("{account} is not a corvus-matrix account")))?;
        let stored = accounts::session_json(account)?.ok_or_else(|| {
            fail(format!(
                "{account} is not logged in; run `corvus-matrix login`"
            ))
        })?;
        let session: MatrixSession = serde_json::from_str(&stored).map_err(|e| {
            fail(format!(
                "the saved Matrix login of {account} is unreadable ({e}); run `corvus-matrix login` again"
            ))
        })?;
        let client = connect(account, &homeserver).await?;
        client.restore_session(session).await.map_err(|e| {
            fail(format!(
                "cannot restore the Matrix session of {account}: {e}"
            ))
        })?;
        Ok(Session {
            client,
            account: account.to_owned(),
            identity: Arc::new(Mutex::new(Identity::load(&dir))),
            dir,
            verifications: Arc::new(Mutex::new(HashMap::new())),
            updates: Arc::new(Mutex::new(None)),
            dms: Arc::new(Mutex::new(HashMap::new())),
            dm_lock: Arc::new(tokio::sync::Mutex::new(())),
            typing: Arc::new(Mutex::new(HashMap::new())),
            reactions: Arc::new(Mutex::new(ReactionLog::default())),
        })
    }

    fn room_id_of(&self, params: &Map<String, Value>) -> Option<String> {
        // A room is named `groupId` (send) or `groupIds` (typing), always as the
        // bare room id, but a stray `g:` from a conversation key is tolerated.
        let raw = param(params, &["groupId", "groupIds"])?;
        Some(raw.strip_prefix("g:").unwrap_or(raw).to_owned())
    }

    /// The room a request is about: a room id for a group chat, the other person
    /// for a direct chat. A direct room is created on first use, like the
    /// official clients do when a chat is opened.
    async fn room_for(&self, params: &Map<String, Value>) -> Result<Room, String> {
        if let Some(room_id) = self.room_id_of(params) {
            let id =
                RoomId::parse(&room_id).map_err(|_| fail(format!("not a room id: {room_id}")))?;
            return self
                .client
                .get_room(&id)
                .ok_or_else(|| fail(format!("unknown room {room_id}")));
        }
        let recipient =
            param(params, &["recipient", "recipients"]).ok_or_else(|| fail("no recipient"))?;
        let user =
            UserId::parse(recipient).map_err(|_| fail(format!("not a user id: {recipient}")))?;
        self.direct_room_or_create(&user).await
    }

    fn remember_dm(&self, user: &str, room_id: &str) {
        if let Ok(mut dms) = self.dms.lock() {
            dms.insert(user.to_owned(), room_id.to_owned());
        }
    }

    fn cached_dm(&self, user: &str) -> Option<Room> {
        let room_id = self.dms.lock().ok()?.get(user).cloned()?;
        let id = RoomId::parse(&room_id).ok()?;
        self.client.get_room(&id)
    }

    fn cached_dm_peer(&self, room_id: &str) -> Option<String> {
        let dms = self.dms.lock().ok()?;
        dms.iter()
            .find(|(_, id)| id.as_str() == room_id)
            .map(|(user, _)| user.clone())
    }

    /// The existing direct room with `user`, or a new one. Only one call runs
    /// at a time, so a typing notice and the first message share one room.
    async fn direct_room_or_create(&self, user: &UserId) -> Result<Room, String> {
        let _guard = self.dm_lock.lock().await;
        if let Some(room) = self.direct_room_with(user).await {
            return Ok(room);
        }
        let room = self
            .client
            .create_dm(user)
            .await
            .map_err(|e| fail(format!("cannot start a chat with {user}: {e}")))?;
        self.remember_dm(user.as_str(), room.room_id().as_str());
        Ok(room)
    }

    async fn direct_room_with(&self, user: &UserId) -> Option<Room> {
        if let Some(room) = self.cached_dm(user.as_str()) {
            return Some(room);
        }
        // A room in `m.direct` is a direct chat even when it has a name or
        // another shape; an untagged room must match the same rule as
        // `is_group` (unnamed, two joined people). Prefer the tagged room, so
        // a two-person group cannot win depending on room iteration order.
        let mut untagged = None;
        for room in self.client.joined_rooms() {
            if room.state() != matrix_sdk::RoomState::Joined || room.is_space() {
                continue;
            }
            let targets = room.direct_targets();
            let has_targets = !targets.is_empty();
            let targets_user = targets
                .iter()
                .any(|target| target.as_str() == user.as_str());
            let has_name = room
                .name()
                .map(|name| !name.trim().is_empty())
                .unwrap_or(false);
            let priority = if has_targets {
                direct_room_priority(true, targets_user, has_name, 0, false)
            } else if has_name {
                0
            } else {
                match room
                    .members_no_sync(matrix_sdk::RoomMemberships::JOIN)
                    .await
                {
                    Ok(members) => direct_room_priority(
                        false,
                        false,
                        has_name,
                        members.len(),
                        members.iter().any(|member| member.user_id() == user),
                    ),
                    Err(_) => 0,
                }
            };
            if priority == 2 {
                self.remember_dm(user.as_str(), room.room_id().as_str());
                return Some(room);
            }
            if priority == 1 && untagged.is_none() {
                untagged = Some(room);
            }
        }
        if let Some(ref room) = untagged {
            self.remember_dm(user.as_str(), room.room_id().as_str());
        }
        untagged
    }

    /// The peer of a direct room, from our side.
    async fn peer_of(&self, room: &Room) -> Option<OwnedUserId> {
        let me = self.client.user_id()?;
        let members = room
            .members_no_sync(matrix_sdk::RoomMemberships::JOIN)
            .await
            .ok()?;
        members
            .iter()
            .map(|member| member.user_id().to_owned())
            .find(|user| user != me)
    }

    /// The name of a room for the chat list.
    ///
    /// `m.room.name` when it is set and not empty; otherwise the display names
    /// of the joined members, the way the official clients name a room nobody
    /// gave a name to. The room id is only the last resort.
    async fn room_title(&self, room: &Room) -> String {
        if let Some(name) = room
            .name()
            .map(|n| n.trim().to_owned())
            .filter(|n| !n.is_empty())
        {
            return name;
        }
        let me = self.client.user_id();
        let mut names: Vec<String> = Vec::new();
        if let Ok(members) = room
            .members_no_sync(matrix_sdk::RoomMemberships::JOIN)
            .await
        {
            for member in members.iter().filter(|member| Some(member.user_id()) != me) {
                let name = member.name().trim().to_owned();
                let label = if name.is_empty() {
                    member.user_id().localpart().to_owned()
                } else {
                    name
                };
                if !names.contains(&label) {
                    names.push(label);
                }
            }
        }
        match names.len() {
            0 => room.room_id().to_string(),
            1 => names.remove(0),
            2 => format!("{} and {}", names[0], names[1]),
            n => format!("{}, {} and {} others", names[0], names[1], n - 2),
        }
    }

    async fn is_group(&self, room: &Room) -> bool {
        // A space holds rooms; nobody chats in it, and list_groups() leaves it
        // out. Spaces have their own list (list_spaces).
        if room.is_space() {
            return false;
        }
        // A direct room this session opened: its `m.direct` entry may still be
        // on the way, but it is a direct chat from the start.
        if self.cached_dm_peer(room.room_id().as_str()).is_some() {
            return false;
        }
        // The account data (`m.direct`) is what official clients follow: a room it
        // lists is a direct chat.
        if !room.direct_targets().is_empty() {
            return false;
        }
        // A room with a name is a group, also when only the creator has joined so
        // far: counting members alone would hide a fresh group until someone
        // accepts the invitation, and Corvus would never show it. An empty name
        // (a redacted name event) is no name.
        let has_name = room
            .name()
            .map(|name| !name.trim().is_empty())
            .unwrap_or(false);
        if has_name {
            return true;
        }
        // A direct chat nobody tagged: two joined people, no name.
        match room
            .members_no_sync(matrix_sdk::RoomMemberships::JOIN)
            .await
        {
            Ok(members) => !untagged_room_is_direct(has_name, members.len()),
            // Without a member list there is no reason to call it a direct chat:
            // a group key always finds its room again, a direct key does not.
            Err(_) => true,
        }
    }

    // ---- receive -------------------------------------------------------

    /// Turns one room message into a Corvus notification line.
    async fn notification_for(
        &self,
        room: &Room,
        event: &OriginalSyncRoomMessageEvent,
    ) -> Option<String> {
        // A space is not a chat: a line there would open an empty chat.
        if room.is_space() {
            return None;
        }
        let me = self.client.user_id();
        let own = me == Some(&event.sender);
        let group = self.is_group(room).await;
        let member = room.get_member_no_sync(&event.sender).await.ok().flatten();
        let sender_name = member
            .as_ref()
            .map(|m| m.name().to_owned())
            .unwrap_or_else(|| event.sender.localpart().to_owned());
        let peer = if group {
            None
        } else if own {
            match self.cached_dm_peer(room.room_id().as_str()) {
                Some(user) => Some(user),
                None => self.peer_of(room).await.map(|user| user.to_string()),
            }
        } else {
            Some(event.sender.to_string())
        };

        // The chat list shows the room's name: a message can create the chat in
        // Corvus before the room list arrives, and it must not be called "Group".
        let group_name = if group {
            self.room_title(room).await
        } else {
            String::new()
        };

        let origin_ms = i64::try_from(u64::from(event.origin_server_ts.0)).unwrap_or(0);
        let room_id = room.room_id().to_string();

        // A Matrix edit is a message event with an `m.replace` relation and the
        // new content. Corvus expects it as an edit envelope that names the
        // original message by the timestamp it gave it.
        let (body, edit_of, formatted, mentioned_users) =
            if let Some(Relation::Replacement(replacement)) = &event.content.relates_to {
                // Matrix servers do not check that an edit comes from the author
                // of the original message. Without this check a room member could
                // change someone else's message on this device.
                if !edit_is_from_author(room, &replacement.event_id, &event.sender).await {
                    return None;
                }
                let target_ts = {
                    let mut identity = self.identity.lock().expect("identity lock");
                    identity.remember_edit(event.event_id.as_str(), replacement.event_id.as_str());
                    identity.timestamp_of(&room_id, event.event_id.as_str())
                };
                // An edit of a message that never reached this device has nothing
                // to apply to.
                let target_ts = target_ts?;
                let msgtype = &replacement.new_content.msgtype;
                (
                    body_of(msgtype),
                    Some(target_ts),
                    formatted_of(msgtype),
                    mention_ids(
                        replacement
                            .new_content
                            .mentions
                            .as_ref()
                            .or(event.content.mentions.as_ref()),
                    ),
                )
            } else {
                (
                    body_of(&event.content.msgtype),
                    None,
                    formatted_of(&event.content.msgtype),
                    mention_ids(event.content.mentions.as_ref()),
                )
            };
        let mentions = crate::mentions::incoming(&body, formatted, &mentioned_users);

        let ts = {
            let mut identity = self.identity.lock().expect("identity lock");
            identity.timestamp_for(&room_id, event.event_id.as_str(), origin_ms)
        };

        let attachments = if edit_of.is_some() {
            Vec::new()
        } else {
            attachment_of(&event.content.msgtype, &room_id, event.event_id.as_str())
                .into_iter()
                .collect()
        };
        let incoming = Incoming {
            room_id,
            group,
            group_name,
            peer,
            sender: event.sender.to_string(),
            sender_name,
            ts_ms: ts,
            body,
            attachments,
            own,
            edit_of,
            mentions,
        };
        let envelope = incoming.to_envelope()?;
        Some(protocol::notification("receive", json!({"envelope": envelope})).to_string())
    }

    /// The Matrix user id that sent the message a reaction targets.
    async fn target_author(&self, room: &Room, event_id: &str) -> String {
        let Ok(id) = EventId::parse(event_id) else {
            return String::new();
        };
        let Ok(event) = room.event(&id, None).await else {
            return String::new();
        };
        event
            .sender()
            .map(|user| user.to_string())
            .unwrap_or_default()
    }

    /// Turns one `m.reaction` event into a Corvus reaction notification.
    async fn reaction_notification(
        &self,
        room: &Room,
        event: &OriginalSyncMessageLikeEvent<ReactionEventContent>,
    ) -> Option<String> {
        if room.is_space() {
            return None;
        }
        let emoji = event.content.relates_to.key.trim();
        if emoji.is_empty() {
            return None;
        }
        let room_id = room.room_id().to_string();
        let target_event = event.content.relates_to.event_id.as_str();
        let target_ts = {
            let identity = self.identity.lock().expect("identity lock");
            identity.timestamp_of(&room_id, target_event)?
        };
        let target_author = self.target_author(room, target_event).await;
        let me = self.client.user_id().map(|user| user.to_owned());
        let own = me.as_ref().map(|user| user.as_str()) == Some(event.sender.as_str());
        let group = self.is_group(room).await;
        let member = room.get_member_no_sync(&event.sender).await.ok().flatten();
        let sender_name = member
            .as_ref()
            .map(|m| m.name().to_owned())
            .unwrap_or_else(|| event.sender.localpart().to_owned());
        let peer = if group {
            None
        } else if own {
            match self.cached_dm_peer(room.room_id().as_str()) {
                Some(user) => Some(user),
                None => self.peer_of(room).await.map(|user| user.to_string()),
            }
        } else {
            Some(event.sender.to_string())
        };
        let group_name = if group {
            self.room_title(room).await
        } else {
            String::new()
        };
        let origin_ms = i64::try_from(u64::from(event.origin_server_ts.0)).unwrap_or(0);
        let ts_ms = if origin_ms > 0 { origin_ms } else { now_ms() };
        let record = ReactionRecord {
            room_id: room_id.clone(),
            target_event: target_event.to_owned(),
            target_ts,
            target_author: target_author.clone(),
            emoji: emoji.to_owned(),
            sender: event.sender.to_string(),
        };
        self.reactions
            .lock()
            .expect("reactions lock")
            .remember(event.event_id.as_str(), record);
        let reaction = Reaction {
            room_id,
            group,
            group_name,
            peer,
            sender: event.sender.to_string(),
            sender_name,
            ts_ms,
            emoji: emoji.to_owned(),
            remove: false,
            target_ts,
            target_author,
            own,
        };
        Some(
            protocol::notification("receive", json!({"envelope": reaction.to_envelope()}))
                .to_string(),
        )
    }

    /// Turns a redaction of a tracked reaction into a Corvus reaction removal.
    async fn reaction_removed_notification(
        &self,
        room: &Room,
        event: &OriginalSyncRoomRedactionEvent,
        record: &ReactionRecord,
    ) -> Option<String> {
        if room.is_space() {
            return None;
        }
        let me = self.client.user_id().map(|user| user.to_owned());
        let own = me.as_ref().map(|user| user.as_str()) == Some(record.sender.as_str());
        let group = self.is_group(room).await;
        let reactor = UserId::parse(&record.sender).ok();
        let member = match &reactor {
            Some(user) => room.get_member_no_sync(user).await.ok().flatten(),
            None => None,
        };
        let sender_name = member
            .as_ref()
            .map(|m| m.name().trim().to_owned())
            .filter(|name| !name.is_empty())
            .unwrap_or_else(|| {
                reactor
                    .as_ref()
                    .map(|user| user.localpart().to_owned())
                    .unwrap_or_else(|| record.sender.clone())
            });
        let peer = if group {
            None
        } else if own {
            match self.cached_dm_peer(room.room_id().as_str()) {
                Some(user) => Some(user),
                None => self.peer_of(room).await.map(|user| user.to_string()),
            }
        } else {
            Some(record.sender.clone())
        };
        let group_name = if group {
            self.room_title(room).await
        } else {
            String::new()
        };
        let origin_ms = i64::try_from(u64::from(event.origin_server_ts.0)).unwrap_or(0);
        let ts_ms = if origin_ms > 0 { origin_ms } else { now_ms() };
        let reaction = Reaction {
            room_id: room.room_id().to_string(),
            group,
            group_name,
            peer,
            sender: record.sender.clone(),
            sender_name,
            ts_ms,
            emoji: record.emoji.clone(),
            remove: true,
            target_ts: record.target_ts,
            target_author: record.target_author.clone(),
            own,
        };
        Some(
            protocol::notification("receive", json!({"envelope": reaction.to_envelope()}))
                .to_string(),
        )
    }

    /// Turns a Matrix redaction into a Corvus delete notification.
    ///
    /// Corvus names a message by the timestamp it gave it, so the redacted
    /// event id goes through the identity map. A redaction of a reaction turns
    /// into a reaction removal instead. A redaction of an event this device
    /// never saw has no timestamp and is ignored.
    async fn redaction_notification(
        &self,
        room: &Room,
        event: &OriginalSyncRoomRedactionEvent,
    ) -> Option<String> {
        if room.is_space() {
            return None;
        }
        let redacted = event.redacts.as_ref().or(event.content.redacts.as_ref())?;
        let room_id = room.room_id().to_string();
        let removed_reaction = {
            let mut reactions = self.reactions.lock().expect("reactions lock");
            reactions.take_active(redacted.as_str())
        };
        if let Some(record) = removed_reaction {
            return self
                .reaction_removed_notification(room, event, &record)
                .await;
        }
        let target_ts = {
            let identity = self.identity.lock().expect("identity lock");
            identity.timestamp_of(&room_id, redacted.as_str())?
        };
        let me = self.client.user_id();
        let own = me == Some(&event.sender);
        let group = self.is_group(room).await;
        let member = room.get_member_no_sync(&event.sender).await.ok().flatten();
        let sender_name = member
            .as_ref()
            .map(|m| m.name().to_owned())
            .unwrap_or_else(|| event.sender.localpart().to_owned());
        let peer = if group {
            None
        } else if own {
            match self.cached_dm_peer(room.room_id().as_str()) {
                Some(user) => Some(user),
                None => self.peer_of(room).await.map(|user| user.to_string()),
            }
        } else {
            Some(event.sender.to_string())
        };
        let group_name = if group {
            self.room_title(room).await
        } else {
            String::new()
        };
        let origin_ms = i64::try_from(u64::from(event.origin_server_ts.0)).unwrap_or(0);
        let delete = json!({"remoteDelete": {"timestamp": target_ts}});

        let envelope = if own {
            let mut sent = json!({
                "destinationNumber": peer.unwrap_or_default(),
                "timestamp": origin_ms,
            });
            if group {
                sent["groupInfo"] = json!({"groupId": room_id, "groupName": group_name});
            }
            sent["remoteDelete"] = delete["remoteDelete"].clone();
            json!({
                "source": event.sender.to_string(),
                "sourceUuid": event.sender.to_string(),
                "sourceName": sender_name,
                "timestamp": origin_ms,
                "syncMessage": {"sentMessage": sent},
            })
        } else {
            let mut data = delete;
            if group {
                data["groupInfo"] = json!({"groupId": room_id, "groupName": group_name});
            }
            json!({
                "source": event.sender.to_string(),
                "sourceUuid": event.sender.to_string(),
                "sourceName": sender_name,
                "timestamp": origin_ms,
                "dataMessage": data,
            })
        };
        Some(protocol::notification("receive", json!({"envelope": envelope})).to_string())
    }

    /// Turns one `m.typing` event into Corvus notifications.
    ///
    /// Matrix does not send start and stop edges: every event carries the full
    /// list of people typing now, repeated while they type. Each event refreshes
    /// the people in it; whoever is missing from the new list has stopped.
    async fn typing_notifications(&self, room: &Room, event: &SyncTypingEvent) -> Vec<String> {
        if room.is_space() {
            return Vec::new();
        }
        let me = self.client.user_id().map(|user| user.to_owned());
        let active: Vec<OwnedUserId> = event
            .content
            .user_ids
            .iter()
            .filter(|user| Some(*user) != me.as_ref())
            .cloned()
            .collect();
        let room_id = room.room_id().to_string();
        let stopped: Vec<String> = {
            let mut typing = self.typing.lock().expect("typing lock");
            let before = typing.get(&room_id).cloned().unwrap_or_default();
            let names: Vec<String> = active.iter().map(ToString::to_string).collect();
            let stopped: Vec<String> = before
                .into_iter()
                .filter(|user| !names.contains(user))
                .collect();
            if names.is_empty() {
                typing.remove(&room_id);
            } else {
                typing.insert(room_id.clone(), names);
            }
            stopped
        };
        if active.is_empty() && stopped.is_empty() {
            return Vec::new();
        }
        let group = self.is_group(room).await;
        let mut lines = Vec::new();
        for user in &active {
            let name = match room.get_member_no_sync(user).await {
                Ok(Some(member)) if !member.name().trim().is_empty() => {
                    member.name().trim().to_owned()
                }
                _ => user.localpart().to_owned(),
            };
            lines.push(typing_notification(
                &room_id,
                group,
                user.as_str(),
                &name,
                true,
            ));
        }
        for user in stopped {
            let name = match UserId::parse(&user) {
                Ok(parsed) => match room.get_member_no_sync(&parsed).await {
                    Ok(Some(member)) if !member.name().trim().is_empty() => {
                        member.name().trim().to_owned()
                    }
                    _ => parsed.localpart().to_owned(),
                },
                Err(_) => user.clone(),
            };
            lines.push(typing_notification(&room_id, group, &user, &name, false));
        }
        lines
    }

    /// Imports the room keys from the key backup with the recovery key.
    ///
    /// A Matrix room is encrypted end to end: the server keeps the messages, but
    /// without the room keys they arrive as undecryptable events. The recovery
    /// key of the backup is what Element asks for in that situation, and it is
    /// the only way to read messages that were written before this device
    /// existed. Without a stored key nothing happens, and only new messages
    /// show up.
    pub async fn restore_history(&self) -> Result<(), String> {
        let Some(key) = accounts::recovery_key_of(&self.account)? else {
            return Ok(());
        };
        self.client
            .encryption()
            .recovery()
            .recover(&key)
            .await
            .map_err(|e| fail(format!("the recovery key did not unlock the backup: {e}")))
    }

    /// Replays the newest messages of every joined room once after the start.
    ///
    /// The chat list of Corvus is built from its own history: without this, a
    /// first start would show empty chats and a restart would lose what came in
    /// while Corvus was closed. The first sync deliberately runs before the
    /// handlers for the same reason the timestamps are stable: an event that was
    /// already shown gets the same timestamp again, so Corvus keeps one copy.
    async fn replay_recent(&self, out: mpsc::Sender<String>) {
        const PER_ROOM: u32 = 40;
        const TOTAL: usize = 1500;
        let mut sent = 0usize;
        // With a backup the room keys of the past are downloaded per room first,
        // otherwise the messages of an encrypted room arrive unreadable.
        let backups = self.client.encryption().backups().are_enabled().await;

        for room in self.client.joined_rooms() {
            if sent >= TOTAL {
                return;
            }
            if room.state() != matrix_sdk::RoomState::Joined {
                continue;
            }
            if backups {
                let _ = self
                    .client
                    .encryption()
                    .backups()
                    .download_room_keys_for_room(room.room_id())
                    .await;
            }
            let mut options = MessagesOptions::backward();
            options.limit = UInt::from(PER_ROOM);
            let Ok(messages) = room.messages(options).await else {
                continue;
            };

            // `dir=backward` answers newest first; Corvus reads a chat oldest first.
            let mut lines = Vec::new();
            for event in messages.chunk.iter().rev() {
                let Ok(seen) = event.kind.raw().deserialize() else {
                    continue;
                };
                let AnySyncTimelineEvent::MessageLike(kind) = seen else {
                    continue;
                };
                match kind {
                    AnySyncMessageLikeEvent::RoomMessage(message) => {
                        let Some(original) = message.as_original() else {
                            continue;
                        };
                        if let Some(line) = self.notification_for(&room, original).await {
                            lines.push(line);
                        }
                    }
                    AnySyncMessageLikeEvent::Reaction(reaction) => {
                        let Some(original) = reaction.as_original() else {
                            continue;
                        };
                        if let Some(line) = self.reaction_notification(&room, original).await {
                            lines.push(line);
                        }
                    }
                    _ => {}
                }
            }
            for line in lines {
                if sent >= TOTAL || out.send(line).await.is_err() {
                    return;
                }
                sent += 1;
            }
        }
    }

    /// Registers the handlers that push messages and typing state out. Called
    /// after the first sync, so an old history is not replayed as new messages.
    fn register_handlers(&self, out: mpsc::Sender<String>) {
        let session = self.clone();
        let messages = out.clone();
        self.client
            .add_event_handler(move |event: OriginalSyncRoomMessageEvent, room: Room| {
                let session = session.clone();
                let out = messages.clone();
                async move {
                    if let Some(line) = session.notification_for(&room, &event).await {
                        let _ = out.send(line).await;
                    }
                }
            });

        let session = self.clone();
        let redactions = out.clone();
        self.client
            .add_event_handler(move |event: OriginalSyncRoomRedactionEvent, room: Room| {
                let session = session.clone();
                let out = redactions.clone();
                async move {
                    if let Some(line) = session.redaction_notification(&room, &event).await {
                        let _ = out.send(line).await;
                    }
                }
            });

        let session = self.clone();
        let reactions = out.clone();
        self.client.add_event_handler(
            move |event: OriginalSyncMessageLikeEvent<ReactionEventContent>, room: Room| {
                let session = session.clone();
                let out = reactions.clone();
                async move {
                    if let Some(line) = session.reaction_notification(&room, &event).await {
                        let _ = out.send(line).await;
                    }
                }
            },
        );

        let session = self.clone();
        let typing = out.clone();
        self.client
            .add_event_handler(move |event: SyncTypingEvent, room: Room| {
                let session = session.clone();
                let out = typing.clone();
                async move {
                    for line in session.typing_notifications(&room, &event).await {
                        let _ = out.send(line).await;
                    }
                }
            });

        // A new invitation arrives as stripped state of an invited room. Corvus
        // shows it as a chat with Accept and Decline, so the room list has to be
        // read again.
        let invited = out.clone();
        self.client
            .add_event_handler(move |event: StrippedRoomMemberEvent| {
                let out = invited.clone();
                async move {
                    if matches!(event.content.membership, MembershipState::Invite) {
                        let notice = protocol::notification("roomsChanged", json!({}));
                        let _ = out.send(notice.to_string()).await;
                    }
                }
            });

        // An invitation accepted or declined on another device changes our own
        // membership in the room; the room list follows it.
        let me = self.client.user_id().map(|user| user.to_owned());
        let membership = out;
        self.client
            .add_event_handler(move |event: OriginalSyncRoomMemberEvent| {
                let out = membership.clone();
                let me = me.clone();
                async move {
                    if me.as_ref() != Some(&event.state_key) {
                        return;
                    }
                    if matches!(
                        event.content.membership,
                        MembershipState::Join | MembershipState::Leave
                    ) {
                        let notice = protocol::notification("roomsChanged", json!({}));
                        let _ = out.send(notice.to_string()).await;
                    }
                }
            });
    }

    // ---- the JSON-RPC methods -----------------------------------------

    pub async fn handle(&self, request: &Request) -> Value {
        let params = request.params.as_object().cloned().unwrap_or_default();
        let result = match request.method.as_str() {
            "send" => self.send(&params).await,
            "sendReaction" => self.send_reaction(&params).await,
            "listContacts" => self.list_contacts().await,
            "listGroups" => self.list_groups().await,
            "getAvatar" => self.get_avatar(&params).await,
            "getContactProfile" => self.get_contact_profile(&params).await,
            "getProfile" => self.get_profile().await,
            "updateProfile" => self.update_profile(&params).await,
            "createDirectRoom" => self.create_direct_room(&params).await,
            "listDevices" => self.list_devices().await,
            "verifyDevice" => self.verify_device(&params).await,
            "confirmVerification" => self.confirm_verification(&params).await,
            "cancelVerification" => self.cancel_verification(&params).await,
            "createRoom" => self.create_group(&params).await,
            "joinRoom" => self.join_group(&params).await,
            "listPublicRooms" => self.public_rooms(&params).await,
            "listSpaces" => self.list_spaces().await,
            "spaceChildren" => self.space_children(&params).await,
            "invite" => self.invite(&params).await,
            "roomInfo" => self.room_info(&params).await,
            "updateRoom" => self.update_room(&params).await,
            "leaveRoom" => self.leave_room(&params).await,
            "getAttachment" => self.get_attachment(&params).await,
            "sendReceipt" => self.send_receipt(&params).await,
            "sendTyping" => self.send_typing(&params).await,
            "remoteDelete" => self.remote_delete(&params).await,
            // Signal-specific: a Matrix device is verified, it has no safety
            // number that could be compared.
            "listIdentities" => Ok(json!([])),
            "downloadAttachment" => self.get_attachment(&params).await,
            other => Err(fail(format!(
                "corvus-matrix does not support \"{other}\" yet"
            ))),
        };
        match result {
            Ok(value) => protocol::response(&request.id, value),
            Err(message) => protocol::error(&request.id, message),
        }
    }

    async fn send(&self, params: &Map<String, Value>) -> Result<Value, String> {
        let room = self.room_for(params).await?;
        let text = params
            .get("message")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let room_id = room.room_id().to_string();
        let mut last_event: Option<OwnedEventId> = None;

        // An edit replaces the original event (Matrix `m.replace`); Corvus names
        // the message by its latest revision timestamp.
        if let Some(edit_ts) = params
            .get("editTimestamp")
            .and_then(Value::as_i64)
            .filter(|ts| *ts > 0)
        {
            if text.trim().is_empty() {
                return Err(fail("an edit needs text"));
            }
            let target = {
                let identity = self.identity.lock().expect("identity lock");
                identity
                    .target_event_for(&room_id, edit_ts)
                    .map(str::to_owned)
            };
            let Some(target) = target else {
                return Err(fail("the message to edit is not known"));
            };
            let target_id =
                EventId::parse(&target).map_err(|_| fail(format!("not an event id: {target}")))?;
            let content = message_content(&text, params)?
                .make_replacement(ReplacementMetadata::new(target_id, None));
            let answer = room
                .send(content)
                .await
                .map_err(|e| fail(format!("the edit was not sent: {e}")))?;
            let event_id = answer.response.event_id;
            let now = now_ms();
            let ts = {
                let mut identity = self.identity.lock().expect("identity lock");
                let ts = identity.timestamp_for(&room_id, event_id.as_str(), now);
                identity.remember_edit(event_id.as_str(), &target);
                ts
            };
            return Ok(json!({"timestamp": ts}));
        }

        if !text.trim().is_empty() {
            let mut content = message_content(&text, params)?;
            if let Some(reply_ts) = params.get("quoteTimestamp").and_then(Value::as_i64) {
                let target = {
                    let identity = self.identity.lock().expect("identity lock");
                    identity
                        .target_event_for(&room_id, reply_ts)
                        .map(str::to_owned)
                };
                if let Some(target) = target {
                    if let Ok(event_id) = EventId::parse(&target) {
                        content.relates_to =
                            Some(Relation::Reply(Reply::new(InReplyTo::new(event_id))));
                    }
                }
            }
            let answer = room
                .send(content)
                .await
                .map_err(|e| fail(format!("the message was not sent: {e}")))?;
            last_event = Some(answer.response.event_id);
        }

        if let Some(attachments) = params.get("attachments").and_then(Value::as_array) {
            for path in attachments.iter().filter_map(Value::as_str) {
                let name = std::path::Path::new(path)
                    .file_name()
                    .map(|n| n.to_string_lossy().into_owned())
                    .unwrap_or_else(|| "file".to_owned());
                let bytes = read_file_limited(std::path::Path::new(path), MAX_ATTACHMENT_BYTES)
                    .map_err(|e| fail(format!("cannot read {name}: {e}")))?;
                let content_type = mime_for(&name);
                let answer = room
                    .send_attachment(name, &content_type, bytes, AttachmentConfig::new())
                    .await
                    .map_err(|e| fail(format!("{path} was not sent: {e}")))?;
                last_event = Some(answer.event_id);
            }
        }

        let Some(event_id) = last_event else {
            return Err(fail("nothing to send"));
        };
        // Corvus refers to the message by a timestamp from now on; remember which
        // event that is, so a quote or a read receipt finds it later.
        let now = now_ms();
        let ts = {
            let mut identity = self.identity.lock().expect("identity lock");
            identity.timestamp_for(&room_id, event_id.as_str(), now)
        };
        Ok(json!({"timestamp": ts}))
    }

    async fn list_contacts(&self) -> Result<Value, String> {
        let me = self.client.user_id().map(|user| user.to_owned());
        let mut contacts = Vec::new();
        for room in self.client.joined_rooms() {
            if room.state() != matrix_sdk::RoomState::Joined || self.is_group(&room).await {
                continue;
            }
            let Ok(members) = room
                .members_no_sync(matrix_sdk::RoomMemberships::JOIN)
                .await
            else {
                continue;
            };
            for member in members {
                if Some(member.user_id()) == me.as_deref() {
                    continue;
                }
                let id = member.user_id().to_string();
                let name = member.name().to_owned();
                contacts.push(json!({
                    "number": "",
                    "uuid": id,
                    "name": name,
                    "profileName": name,
                    "isBlocked": false,
                    "isHidden": false,
                    "isArchived": false,
                    "isContact": true,
                    "messageExpirationTime": 0,
                }));
            }
        }
        Ok(Value::Array(contacts))
    }

    async fn list_groups(&self) -> Result<Value, String> {
        let mut groups = Vec::new();
        for room in self.client.joined_rooms() {
            if room.state() != matrix_sdk::RoomState::Joined || !self.is_group(&room).await {
                continue;
            }
            let id = room.room_id().to_string();
            let name = self.room_title(&room).await;
            groups.push(json!({
                "id": id,
                "name": name,
                "isMember": true,
                "isBlocked": false,
                "isArchived": false,
                "isAdmin": false,
                "messageExpirationTime": 0,
                "members": [],
            }));
        }
        // Open invitations are listed as well, marked `invited`. Corvus shows
        // them as a chat with Accept and Decline; joining or leaving the room
        // is what answers the invitation.
        for room in self.client.invited_rooms() {
            if room.is_space() {
                continue;
            }
            let id = room.room_id().to_string();
            let mut name = room
                .name()
                .map(|name| name.trim().to_owned())
                .unwrap_or_default();
            if name.is_empty() {
                if let Ok(invite) = room.invite_details().await {
                    if let Some(inviter) = invite.inviter {
                        let inviter_name = inviter.name().trim().to_owned();
                        if !inviter_name.is_empty() {
                            name = inviter_name;
                        }
                    }
                }
            }
            groups.push(json!({
                "id": id,
                "name": name,
                "isMember": false,
                "invited": true,
                "isBlocked": false,
                "isArchived": false,
                "isAdmin": false,
                "messageExpirationTime": 0,
                "members": [],
            }));
        }
        Ok(Value::Array(groups))
    }

    /// Starts the direct chat with one user.
    ///
    /// An existing direct room is reused, so a chat that already runs does not
    /// get a second room. The room is encrypted from the start, like every room
    /// this backend creates.
    async fn create_direct_room(&self, params: &Map<String, Value>) -> Result<Value, String> {
        let raw = param(params, &["userId", "recipient"]).ok_or_else(|| fail("no user id"))?;
        let user = UserId::parse(raw).map_err(|_| fail(format!("not a user id: {raw}")))?;
        if self.client.user_id() == Some(user.as_ref()) {
            return Err(fail("this is your own account"));
        }
        let room = self.direct_room_or_create(&user).await?;
        Ok(json!({"roomId": room.room_id().to_string()}))
    }

    /// Creates a group: a private and encrypted room, with the people invited.
    async fn create_group(&self, params: &Map<String, Value>) -> Result<Value, String> {
        let name = params
            .get("name")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|name| !name.is_empty())
            .ok_or_else(|| fail("the group needs a name"))?;
        let mut invite = Vec::new();
        if let Some(list) = params.get("invite").and_then(Value::as_array) {
            for raw in list.iter().filter_map(Value::as_str).map(str::trim) {
                if raw.is_empty() {
                    continue;
                }
                let user = UserId::parse(raw).map_err(|_| fail(format!("not a user id: {raw}")))?;
                invite.push(user);
            }
        }
        let mut request = CreateRoomRequest::new();
        request.name = Some(name.to_owned());
        request.topic = params
            .get("topic")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|topic| !topic.is_empty())
            .map(str::to_owned);
        request.invite = invite;
        request.preset = Some(RoomPreset::PrivateChat);
        // A room without encryption could never be made encrypted later, so
        // every group starts encrypted.
        request.initial_state = vec![InitialStateEvent::with_empty_state_key(
            RoomEncryptionEventContent::with_recommended_defaults(),
        )
        .to_raw_any()];
        let room = self
            .client
            .create_room(request)
            .await
            .map_err(|e| fail(format!("cannot create the group: {e}")))?;
        Ok(json!({"roomId": room.room_id().to_string()}))
    }

    /// Searches the public room directory of the homeserver. Both rooms and
    /// spaces are listed; an empty query lists what the server offers.
    async fn public_rooms(&self, params: &Map<String, Value>) -> Result<Value, String> {
        let mut request = PublicRoomsRequest::new();
        let mut filter = DirectoryFilter::new();
        if let Some(query) = params
            .get("query")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|query| !query.is_empty())
        {
            filter.generic_search_term = Some(query.to_owned());
        }
        request.filter = filter;
        request.since = params
            .get("since")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|since| !since.is_empty())
            .map(str::to_owned);
        if let Some(raw) = params
            .get("server")
            .and_then(Value::as_str)
            .map(str::trim)
            .filter(|server| !server.is_empty())
        {
            request.server = Some(
                ServerName::parse(raw).map_err(|_| fail(format!("not a server name: {raw}")))?,
            );
        }
        let limit = params
            .get("limit")
            .and_then(Value::as_u64)
            .unwrap_or(50)
            .clamp(1, 100) as u32;
        request.limit = Some(UInt::from(limit));
        let response = self
            .client
            .public_rooms_filtered(request)
            .await
            .map_err(|e| fail(format!("cannot read the public rooms: {e}")))?;
        let rooms: Vec<Value> = response
            .chunk
            .iter()
            .map(|room| self.directory_room(room))
            .collect();
        Ok(json!({
            "rooms": rooms,
            "nextBatch": response.next_batch,
            "total": response.total_room_count_estimate.map(u64::from),
        }))
    }

    /// One entry of the public directory, with what this account already has:
    /// a joined room is not joined a second time.
    fn directory_room(&self, room: &PublicRoomsChunk) -> Value {
        let (joined, invited) = match self.client.get_room(&room.room_id).map(|room| room.state()) {
            Some(matrix_sdk::RoomState::Joined) => (true, false),
            Some(matrix_sdk::RoomState::Invited) => (false, true),
            _ => (false, false),
        };
        json!({
            "roomId": room.room_id.to_string(),
            "name": room.name.clone().unwrap_or_default(),
            "topic": room.topic.clone().unwrap_or_default(),
            "alias": room.canonical_alias.as_ref().map(ToString::to_string).unwrap_or_default(),
            "members": u64::from(room.num_joined_members),
            "isSpace": room.room_type == Some(RoomType::Space),
            "joined": joined,
            "invited": invited,
        })
    }

    /// The spaces this account is in. A space is a room of type `m.space` that
    /// groups other rooms; it is not a chat, so the chat list does not show it.
    async fn list_spaces(&self) -> Result<Value, String> {
        let mut spaces = Vec::new();
        for room in self.client.joined_rooms() {
            if room.state() != matrix_sdk::RoomState::Joined || !room.is_space() {
                continue;
            }
            spaces.push(json!({
                "roomId": room.room_id().to_string(),
                "name": self.room_title(&room).await,
                "topic": room.topic().unwrap_or_default(),
            }));
        }
        Ok(Value::Array(spaces))
    }

    /// The rooms and sub-spaces a space lists (`m.space.child`), in the order
    /// the space gives them. A room this account is not in is named through the
    /// homeserver's room summary, so it can be recognised before joining.
    async fn space_children(&self, params: &Map<String, Value>) -> Result<Value, String> {
        let space = self.room_for_settings(params).await?;
        if !space.is_space() {
            return Err(fail(format!("{} is not a space", space.room_id())));
        }
        let events = space
            .get_state_events_static::<SpaceChildEventContent>()
            .await
            .map_err(|e| fail(format!("cannot read the rooms of the space: {e}")))?;
        // A redacted or invalid m.space.child is no child any more: that is how
        // a space removes a room from itself.
        let mut listed: Vec<(String, matrix_sdk::ruma::OwnedRoomId, Vec<OwnedServerName>)> =
            Vec::new();
        for raw in events {
            let Ok(event) = raw.deserialize() else {
                continue;
            };
            let (order, id, via) = match event {
                SyncOrStrippedState::Sync(SyncStateEvent::Original(e)) => (
                    e.content
                        .order
                        .map(|o| o.as_str().to_owned())
                        .unwrap_or_default(),
                    e.state_key,
                    e.content.via,
                ),
                SyncOrStrippedState::Sync(SyncStateEvent::Redacted(_)) => continue,
                SyncOrStrippedState::Stripped(e) => (
                    e.content
                        .order
                        .map(|o| o.as_str().to_owned())
                        .unwrap_or_default(),
                    e.state_key,
                    e.content.via.unwrap_or_default(),
                ),
            };
            listed.push((order, id, via));
        }
        // Rooms with an `order` come first, in that order; the rest keep the
        // order the state store gave them.
        listed.sort_by(|a, b| match (a.0.is_empty(), b.0.is_empty()) {
            (false, false) => a.0.cmp(&b.0),
            (true, true) => std::cmp::Ordering::Equal,
            (false, true) => std::cmp::Ordering::Less,
            (true, false) => std::cmp::Ordering::Greater,
        });
        let mut children = Vec::new();
        for (_order, id, via) in listed {
            if let Some(child) = self.client.get_room(&id) {
                let state = child.state();
                let joined = state == matrix_sdk::RoomState::Joined;
                let name = if joined {
                    self.room_title(&child).await
                } else {
                    child.name().unwrap_or_default()
                };
                let members = child
                    .members_no_sync(matrix_sdk::RoomMemberships::JOIN)
                    .await
                    .map(|list| list.len())
                    .unwrap_or(0);
                children.push(json!({
                    "roomId": id.to_string(),
                    "name": name,
                    "topic": child.topic().unwrap_or_default(),
                    "alias": child.canonical_alias().map(|a| a.to_string()).unwrap_or_default(),
                    "members": members,
                    "isSpace": child.is_space(),
                    "joined": joined,
                    "invited": state == matrix_sdk::RoomState::Invited,
                }));
                continue;
            }
            let target = OwnedRoomOrAliasId::from(id.clone());
            match self.client.get_room_preview(&target, via).await {
                Ok(preview) => children.push(json!({
                    "roomId": id.to_string(),
                    "name": preview.name.unwrap_or_default(),
                    "topic": preview.topic.unwrap_or_default(),
                    "alias": preview.canonical_alias.map(|a| a.to_string()).unwrap_or_default(),
                    "members": preview.num_joined_members,
                    "isSpace": preview.room_type == Some(RoomType::Space),
                    "joined": preview.state == Some(matrix_sdk::RoomState::Joined),
                    "invited": preview.state == Some(matrix_sdk::RoomState::Invited),
                })),
                // No summary (private room, server without the endpoint): the
                // room id is still enough to join it.
                Err(_) => children.push(json!({
                    "roomId": id.to_string(),
                    "name": "",
                    "topic": "",
                    "alias": "",
                    "members": 0,
                    "isSpace": false,
                    "joined": false,
                    "invited": false,
                })),
            }
        }
        Ok(json!({
            "roomId": space.room_id().to_string(),
            "name": self.room_title(&space).await,
            "children": children,
        }))
    }

    /// Joins a room the account was invited to, from an id, an alias or a link.
    async fn join_group(&self, params: &Map<String, Value>) -> Result<Value, String> {
        let raw = param(params, &["roomId", "identifier", "link"])
            .ok_or_else(|| fail("no room id, alias or link"))?
            .trim();
        let target = room_target(raw)
            .ok_or_else(|| fail("not a room id, a room alias or a matrix.to link"))?;
        let id =
            RoomOrAliasId::parse(&target).map_err(|_| fail(format!("not a room id: {target}")))?;
        // The server name of the target is what a federated room needs as `via`.
        let servers: Vec<OwnedServerName> = target
            .rsplit_once(':')
            .and_then(|(_, server)| ServerName::parse(server).ok())
            .map(|server| vec![server.to_owned()])
            .unwrap_or_default();
        let room = self
            .client
            .join_room_by_id_or_alias(&id, &servers)
            .await
            .map_err(|e| fail(format!("cannot join the group: {e}")))?;
        Ok(json!({"roomId": room.room_id().to_string(), "isSpace": room.is_space()}))
    }

    /// Invites people into a group: a bare user name is completed with our own
    /// server, so "alice" works as well as "@alice:example.org".
    async fn invite(&self, params: &Map<String, Value>) -> Result<Value, String> {
        let room_id = param(params, &["roomId", "groupId"]).ok_or_else(|| fail("no room id"))?;
        let id = RoomId::parse(room_id.trim().strip_prefix("g:").unwrap_or(room_id.trim()))
            .map_err(|_| fail(format!("not a room id: {room_id}")))?;
        let room = self
            .client
            .get_room(&id)
            .ok_or_else(|| fail(format!("unknown room {room_id}")))?;
        let me = self
            .client
            .user_id()
            .ok_or_else(|| fail("not logged in"))?
            .to_owned();
        let server = me.server_name().to_owned();
        let mut invited = Vec::new();
        let users = params
            .get("userIds")
            .and_then(Value::as_array)
            .cloned()
            .unwrap_or_default();
        for raw in users.iter().filter_map(Value::as_str).map(str::trim) {
            if raw.is_empty() {
                continue;
            }
            let full = if raw.starts_with('@') && raw.contains(':') {
                raw.to_owned()
            } else if let Some(name) = raw.strip_prefix('@') {
                format!("@{name}:{server}")
            } else {
                format!("@{raw}:{server}")
            };
            let user = UserId::parse(&full).map_err(|_| fail(format!("not a user id: {raw}")))?;
            if user.as_str() == me.as_str() {
                continue;
            }
            room.invite_user_by_id(&user)
                .await
                .map_err(|e| fail(format!("cannot invite {full}: {e}")))?;
            invited.push(full);
        }
        if invited.is_empty() {
            return Err(fail("nobody to invite"));
        }
        Ok(json!({"invited": invited}))
    }

    /// The room a settings request is about. A conversation key ("g:!room:server")
    /// is accepted like a bare room id. A direct chat is a room as well: a user id
    /// finds the room with that person, and no room is created for a settings
    /// request.
    async fn room_for_settings(&self, params: &Map<String, Value>) -> Result<Room, String> {
        if let Some(raw) = param(params, &["roomId", "groupId"]) {
            let id = RoomId::parse(raw.trim().strip_prefix("g:").unwrap_or(raw.trim()))
                .map_err(|_| fail(format!("not a room id: {raw}")))?;
            return self
                .client
                .get_room(&id)
                .ok_or_else(|| fail(format!("unknown room {raw}")));
        }
        let raw = param(params, &["userId", "recipient"]).ok_or_else(|| fail("no room id"))?;
        let user = UserId::parse(raw).map_err(|_| fail(format!("not a user id: {raw}")))?;
        self.direct_room_with(&user)
            .await
            .ok_or_else(|| fail(format!("there is no chat with {raw} yet")))
    }

    /// The settings of one room for the group settings dialog: name, topic, the
    /// people in the room and what this account may change.
    async fn room_info(&self, params: &Map<String, Value>) -> Result<Value, String> {
        let room = self.room_for_settings(params).await?;
        let me = self
            .client
            .user_id()
            .ok_or_else(|| fail("not logged in"))?
            .to_owned();
        let levels = room.power_levels_or_default().await;
        let mine = levels.for_user(&me);
        let mut members = Vec::new();
        if let Ok(list) = room
            .members_no_sync(matrix_sdk::RoomMemberships::JOIN)
            .await
        {
            for member in list {
                members.push(member_json(&member, &levels));
            }
        }
        let mut invited = Vec::new();
        if let Ok(list) = room
            .members_no_sync(matrix_sdk::RoomMemberships::INVITE)
            .await
        {
            for member in list {
                invited.push(member_json(&member, &levels));
            }
        }
        Ok(json!({
            "id": room.room_id().to_string(),
            // A direct chat is one room with two people; Corvus labels the
            // buttons of its settings with this.
            "isGroup": self.is_group(&room).await,
            "name": room.name().unwrap_or_default(),
            "topic": room.topic().unwrap_or_default(),
            // A name or a topic is a state event every member may write only
            // when the room allows it; the dialog disables the fields otherwise.
            "canEdit": mine >= levels.state_default,
            "canInvite": mine >= levels.invite,
            "members": members,
            "invited": invited,
        }))
    }

    /// Changes the name and the topic of a room. Only what differs is sent, so
    /// saving an unchanged dialog does nothing.
    async fn update_room(&self, params: &Map<String, Value>) -> Result<Value, String> {
        let room = self.room_for_settings(params).await?;
        let mut changed = false;
        if let Some(name) = params.get("name").and_then(Value::as_str).map(str::trim) {
            if name.is_empty() {
                return Err(fail("the group needs a name"));
            }
            if room.name().as_deref() != Some(name) {
                room.set_name(name.to_owned())
                    .await
                    .map_err(|e| fail(format!("cannot rename the group: {e}")))?;
                changed = true;
            }
        }
        if let Some(topic) = params.get("topic").and_then(Value::as_str).map(str::trim) {
            if room.topic().as_deref().unwrap_or("") != topic {
                room.set_room_topic(topic)
                    .await
                    .map_err(|e| fail(format!("cannot change the topic: {e}")))?;
                changed = true;
            }
        }
        Ok(json!({"changed": changed}))
    }

    /// Leaves a room. The server keeps the room; this account stops receiving it.
    async fn leave_room(&self, params: &Map<String, Value>) -> Result<Value, String> {
        let room = self.room_for_settings(params).await?;
        room.leave()
            .await
            .map_err(|e| fail(format!("cannot leave the group: {e}")))?;
        Ok(json!({"roomId": room.room_id().to_string()}))
    }

    // ---- device verification ------------------------------------------
    //
    // Corvus shows the seven emojis and asks whether both devices show the same
    // ones. The backend drives the flow and reports every step as a
    // `verification` notification (see `drive_verification`).

    async fn notify_verification(&self, update: Value) {
        let sender = self.updates.lock().expect("updates lock").clone();
        if let Some(sender) = sender {
            let _ = sender
                .send(protocol::notification("verification", update).to_string())
                .await;
        }
    }

    /// The devices of this account: the ones Corvus may verify this session with.
    async fn list_devices(&self) -> Result<Value, String> {
        let me = self
            .client
            .user_id()
            .ok_or_else(|| fail("not logged in"))?
            .to_owned();
        let own = self
            .client
            .device_id()
            .ok_or_else(|| fail("not logged in"))?
            .to_owned();
        let devices = self
            .client
            .encryption()
            .get_user_devices(&me)
            .await
            .map_err(|e| fail(format!("cannot read the devices: {e}")))?;
        let mut list = Vec::new();
        let mut own_verified = false;
        for device in devices.devices() {
            if device.device_id() == own {
                own_verified = device.is_verified();
                continue;
            }
            list.push(json!({
                "deviceId": device.device_id().to_string(),
                "displayName": device.display_name().unwrap_or(""),
                "verified": device.is_verified(),
            }));
        }
        Ok(json!({
            "ownDeviceId": own.to_string(),
            "ownVerified": own_verified,
            "devices": list,
        }))
    }

    /// Starts a verification with one device of this account. The answer is the
    /// flow id; the progress arrives as notifications.
    async fn verify_device(&self, params: &Map<String, Value>) -> Result<Value, String> {
        let raw = param(params, &["deviceId"]).ok_or_else(|| fail("no device id"))?;
        let me = self
            .client
            .user_id()
            .ok_or_else(|| fail("not logged in"))?
            .to_owned();
        let device_id = matrix_sdk::ruma::OwnedDeviceId::from(raw);
        let device = self
            .client
            .encryption()
            .get_device(&me, &device_id)
            .await
            .map_err(|e| fail(format!("cannot read the device: {e}")))?
            .ok_or_else(|| fail(format!("unknown device {raw}")))?;
        let request = device
            .request_verification()
            .await
            .map_err(|e| fail(format!("cannot start the verification: {e}")))?;
        let flow_id = request.flow_id().to_owned();
        let session = self.clone();
        let flow = flow_id.clone();
        tokio::spawn(async move { session.drive_verification(flow, request).await });
        Ok(json!({"flowId": flow_id}))
    }

    /// Opens the verification request and follows it until the SAS has run.
    async fn drive_verification(&self, flow_id: String, request: VerificationRequest) {
        self.notify_verification(json!({"flowId": flow_id, "state": "requested"}))
            .await;
        let mut changes = request.changes();
        while let Some(state) = changes.next().await {
            match state {
                VerificationRequestState::Ready { .. } => match request.start_sas().await {
                    Ok(Some(sas)) => {
                        self.watch_sas(flow_id, sas).await;
                        return;
                    }
                    // The other device started the short auth string itself: the
                    // request stays open, the emojis come from that side.
                    Ok(None) => {}
                    Err(e) => {
                        self.notify_verification(json!({
                            "flowId": flow_id,
                            "state": "failed",
                            "message": format!("cannot start the comparison: {e}"),
                        }))
                        .await;
                        return;
                    }
                },
                VerificationRequestState::Cancelled(info) => {
                    self.notify_verification(json!({
                        "flowId": flow_id,
                        "state": "cancelled",
                        "message": info.reason(),
                    }))
                    .await;
                    return;
                }
                _ => {}
            }
        }
    }

    /// Waits for the emojis and reports them. The confirmation from the dialog
    /// arrives through `confirm_verification`.
    async fn watch_sas(&self, flow_id: String, sas: SasVerification) {
        self.verifications
            .lock()
            .expect("verification lock")
            .insert(flow_id.clone(), sas.clone());
        let mut changes = sas.changes();
        while let Some(state) = changes.next().await {
            match state {
                SasState::KeysExchanged { emojis, decimals } => {
                    let list: Vec<Value> = emojis
                        .iter()
                        .flat_map(|short| short.emojis.iter())
                        .map(|emoji| json!({"symbol": emoji.symbol, "description": emoji.description}))
                        .collect();
                    let device = sas.other_device();
                    self.notify_verification(json!({
                        "flowId": flow_id,
                        "state": "compare",
                        "emoji": list,
                        "decimals": [decimals.0, decimals.1, decimals.2],
                        "device": device.display_name().unwrap_or_default(),
                    }))
                    .await;
                }
                SasState::Done { .. } => {
                    self.verifications
                        .lock()
                        .expect("verification lock")
                        .remove(&flow_id);
                    self.notify_verification(json!({"flowId": flow_id, "state": "done"}))
                        .await;
                    return;
                }
                SasState::Cancelled(info) => {
                    self.verifications
                        .lock()
                        .expect("verification lock")
                        .remove(&flow_id);
                    self.notify_verification(json!({
                        "flowId": flow_id,
                        "state": "cancelled",
                        "message": info.reason(),
                    }))
                    .await;
                    return;
                }
                _ => {}
            }
        }
    }

    /// The answer of the dialog: the emojis match, or they do not.
    async fn confirm_verification(&self, params: &Map<String, Value>) -> Result<Value, String> {
        let flow_id = param(params, &["flowId"]).ok_or_else(|| fail("no flow id"))?;
        let matches = verification_match(params)?;
        let sas = self
            .verifications
            .lock()
            .expect("verification lock")
            .get(flow_id)
            .cloned()
            .ok_or_else(|| fail("this verification is not running any more"))?;
        let result = if matches {
            sas.confirm().await
        } else {
            sas.mismatch().await
        };
        result.map_err(|e| fail(format!("cannot answer the verification: {e}")))?;
        Ok(json!({}))
    }

    /// The dialog was closed without an answer: the flow goes, nothing else.
    async fn cancel_verification(&self, params: &Map<String, Value>) -> Result<Value, String> {
        let flow_id = param(params, &["flowId"]).ok_or_else(|| fail("no flow id"))?;
        let sas = self
            .verifications
            .lock()
            .expect("verification lock")
            .remove(flow_id);
        if let Some(sas) = sas {
            sas.cancel()
                .await
                .map_err(|e| fail(format!("cannot cancel the verification: {e}")))?;
        }
        Ok(json!({}))
    }

    async fn get_avatar(&self, params: &Map<String, Value>) -> Result<Value, String> {
        if let Some(room_id) = self.room_id_of(params) {
            let id =
                RoomId::parse(&room_id).map_err(|_| fail(format!("not a room id: {room_id}")))?;
            let room = self
                .client
                .get_room(&id)
                .ok_or_else(|| fail("unknown room"))?;
            let Some(uri) = room.avatar_url() else {
                return Err(fail("no avatar"));
            };
            let bytes = self.download(uri.as_str()).await?;
            return Ok(json!({"data": base64::engine::general_purpose::STANDARD.encode(bytes)}));
        }
        let key = params
            .get("contact")
            .or_else(|| params.get("profile"))
            .and_then(Value::as_str)
            .ok_or_else(|| fail("no contact"))?;
        let user = UserId::parse(key).map_err(|_| fail(format!("not a user id: {key}")))?;
        let Some(room) = self.direct_room_with(&user).await else {
            return Err(fail("no avatar"));
        };
        let member = room.get_member_no_sync(&user).await.ok().flatten();
        let Some(uri) = member.and_then(|m| m.avatar_url().map(|uri| uri.to_string())) else {
            return Err(fail("no avatar"));
        };
        let bytes = self.download(&uri).await?;
        Ok(json!({"data": base64::engine::general_purpose::STANDARD.encode(bytes)}))
    }

    /// What a direct chat partner publishes in their Matrix profile: display
    /// name and, when the homeserver returns one, the status text. `recipient`
    /// is the Matrix user id.
    async fn get_contact_profile(&self, params: &Map<String, Value>) -> Result<Value, String> {
        let raw = param(params, &["recipient", "contact", "userId"])
            .ok_or_else(|| fail("no recipient"))?;
        let user = UserId::parse(raw).map_err(|_| fail(format!("not a user id: {raw}")))?;
        let profile = self
            .client
            .account()
            .fetch_user_profile_of(&user)
            .await
            .map_err(|e| fail(format!("cannot read the profile of {user}: {e}")))?;
        let display_name = profile
            .get_static::<DisplayName>()
            .ok()
            .flatten()
            .unwrap_or_default();
        let about = ["status", "bio", "about"]
            .iter()
            .find_map(|field| profile.get(field).and_then(Value::as_str))
            .unwrap_or_default();
        Ok(contact_profile_json(&user, &display_name, about))
    }

    /// Display name and avatar of the signed-in account. The GUI shows them in
    /// Accounts → Matrix → Profile ….
    async fn get_profile(&self) -> Result<Value, String> {
        let account = self.client.account();
        let display_name = account
            .get_display_name()
            .await
            .map_err(|e| fail(format!("cannot read the display name: {e}")))?
            .unwrap_or_default();
        let mut avatar = String::new();
        if let Ok(Some(uri)) = account.get_avatar_url().await {
            if let Ok(bytes) = self.download(uri.as_str()).await {
                avatar = base64::engine::general_purpose::STANDARD.encode(bytes);
            }
        }
        Ok(json!({"displayName": display_name, "avatar": avatar}))
    }

    /// Changes the profile of the signed-in account: display name, avatar, or
    /// both. `avatar` is a file path, `removeAvatar` clears the picture.
    async fn update_profile(&self, params: &Map<String, Value>) -> Result<Value, String> {
        let account = self.client.account();
        if let Some(name) = params.get("displayName").and_then(Value::as_str) {
            account
                .set_display_name(Some(name))
                .await
                .map_err(|e| fail(format!("cannot set the display name: {e}")))?;
        }
        if params
            .get("removeAvatar")
            .and_then(Value::as_bool)
            .unwrap_or(false)
        {
            account
                .set_avatar_url(None)
                .await
                .map_err(|e| fail(format!("cannot remove the avatar: {e}")))?;
        } else if let Some(path) = params.get("avatar").and_then(Value::as_str) {
            let bytes = read_file_limited(std::path::Path::new(path), MAX_ATTACHMENT_BYTES)
                .map_err(|e| fail(format!("cannot read {path}: {e}")))?;
            let content_type = mime_for(path);
            account
                .upload_avatar(&content_type, bytes)
                .await
                .map_err(|e| fail(format!("cannot upload the avatar: {e}")))?;
        }
        Ok(json!({}))
    }

    async fn get_attachment(&self, params: &Map<String, Value>) -> Result<Value, String> {
        let id = params
            .get("id")
            .or_else(|| params.get("attachmentId"))
            .and_then(Value::as_str)
            .ok_or_else(|| fail("no attachment id"))?;
        let bytes = self.download(id).await?;
        Ok(json!({"data": base64::engine::general_purpose::STANDARD.encode(bytes)}))
    }

    /// Downloads the bytes behind an attachment id.
    ///
    /// An id is either the plain `mxc://…` of an avatar or a `mx|<room>|<event>`
    /// reference to a message. The reference is needed because a file in an
    /// encrypted room is itself encrypted: its key is in the message, so the
    /// message has to be read again to decrypt the file.
    async fn download(&self, id: &str) -> Result<Vec<u8>, String> {
        let source = match id.strip_prefix("mx|") {
            Some(reference) => {
                let (room_id, event_id) = reference
                    .split_once('|')
                    .ok_or_else(|| fail(format!("bad attachment id {id}")))?;
                let (source, declared) = self.source_of_event(room_id, event_id).await?;
                if declared.is_some_and(|size| size > MAX_ATTACHMENT_BYTES as u64) {
                    return Err(fail(format!(
                        "the attachment is too large (limit {} MiB)",
                        MAX_ATTACHMENT_BYTES / (1024 * 1024)
                    )));
                }
                source
            }
            None => MediaSource::Plain(matrix_sdk::ruma::OwnedMxcUri::from(id)),
        };
        let bytes = self
            .client
            .media()
            .get_media_content(
                &MediaRequestParameters {
                    source,
                    format: MediaFormat::File,
                },
                false,
            )
            .await
            .map_err(|e| fail(format!("cannot download {id}: {e}")))?;
        if bytes.len() > MAX_ATTACHMENT_BYTES {
            return Err(fail(format!(
                "the attachment is too large ({:.1} MiB, limit {} MiB)",
                bytes.len() as f64 / (1024.0 * 1024.0),
                MAX_ATTACHMENT_BYTES / (1024 * 1024)
            )));
        }
        Ok(bytes)
    }

    /// The file source and declared size of one message, read from the room
    /// again. This works for a plain `mxc://` file and for an encrypted one,
    /// because the event content carries the key and hashes that decrypting
    /// needs.
    async fn source_of_event(
        &self,
        room_id: &str,
        event_id: &str,
    ) -> Result<(MediaSource, Option<u64>), String> {
        let room_id =
            RoomId::parse(room_id).map_err(|_| fail(format!("not a room id: {room_id}")))?;
        let room = self
            .client
            .get_room(&room_id)
            .ok_or_else(|| fail(format!("unknown room {room_id}")))?;
        let event_id =
            EventId::parse(event_id).map_err(|_| fail(format!("not an event id: {event_id}")))?;
        let event = room
            .event(&event_id, None)
            .await
            .map_err(|e| fail(format!("cannot read the message: {e}")))?;
        // The raw event is already decrypted when the server handed out the key.
        let seen: AnySyncTimelineEvent = event
            .kind
            .raw()
            .deserialize()
            .map_err(|e| fail(format!("cannot read the message: {e}")))?;
        let AnySyncTimelineEvent::MessageLike(AnySyncMessageLikeEvent::RoomMessage(message)) = seen
        else {
            return Err(fail("that event is not a message"));
        };
        let original = message
            .as_original()
            .ok_or_else(|| fail("that message is not available"))?;
        let msgtype = &original.content.msgtype;
        let source = source_of(msgtype)
            .cloned()
            .ok_or_else(|| fail("that message has no file"))?;
        Ok((source, declared_size(msgtype)))
    }

    async fn send_receipt(&self, params: &Map<String, Value>) -> Result<Value, String> {
        // Corvus names the author, not the room: a receipt marks the messages of
        // one person as read. The room comes from the timestamp map.
        let timestamps: Vec<i64> = param_array(params, &["targetTimestamps", "timestamps"]);
        for ts in timestamps {
            let located = {
                let identity = self.identity.lock().expect("identity lock");
                identity.locate(ts)
            };
            let Some((room_id, event)) = located else {
                continue;
            };
            let Ok(room_id) = RoomId::parse(&room_id) else {
                continue;
            };
            let Some(room) = self.client.get_room(&room_id) else {
                continue;
            };
            let Ok(event_id) = EventId::parse(&event) else {
                continue;
            };
            room.send_single_receipt(ReceiptType::Read, ReceiptThread::Unthreaded, event_id)
                .await
                .map_err(|e| fail(format!("cannot send the read receipt: {e}")))?;
        }
        Ok(json!({}))
    }

    async fn send_typing(&self, params: &Map<String, Value>) -> Result<Value, String> {
        let room = self.room_for(params).await?;
        // `stop` is the field Corvus sends; `typing` is accepted as well.
        let typing = match params.get("stop").and_then(Value::as_bool) {
            Some(stop) => !stop,
            None => params
                .get("typing")
                .and_then(Value::as_bool)
                .unwrap_or(true),
        };
        room.typing_notice(typing)
            .await
            .map_err(|e| fail(format!("cannot send the typing notice: {e}")))?;
        Ok(json!({}))
    }

    /// The account's own reaction events on a message, with their emoji keys.
    async fn own_reactions(
        &self,
        room: &Room,
        target: &EventId,
    ) -> Result<Vec<(OwnedEventId, String)>, String> {
        let mut events = Vec::new();
        let mut from: Option<String> = None;
        // The relations endpoint is paginated; ten pages of 100 cover every
        // realistic message and keep one call bounded.
        for _ in 0..10 {
            let options = RelationsOptions {
                from: from.clone(),
                dir: Direction::Backward,
                limit: Some(UInt::from(100u32)),
                include_relations: IncludeRelations::RelationsOfType(RelationType::Annotation),
                recurse: false,
            };
            let relations = room
                .relations(target.to_owned(), options)
                .await
                .map_err(|e| fail(format!("cannot read the reactions of the message: {e}")))?;
            for event in relations.chunk {
                let is_own = event
                    .sender()
                    .map(|sender| sender.as_str() == self.account.as_str())
                    .unwrap_or(false);
                if !is_own {
                    continue;
                }
                let Some(event_id) = event.event_id() else {
                    continue;
                };
                let Ok(value) = event.raw().deserialize_as_unchecked::<Value>() else {
                    continue;
                };
                let Some(relates) = value.pointer("/content/m.relates_to") else {
                    continue;
                };
                if relates.get("rel_type").and_then(Value::as_str) != Some("m.annotation") {
                    continue;
                }
                if relates.get("event_id").and_then(Value::as_str) != Some(target.as_str()) {
                    continue;
                }
                let key = relates
                    .get("key")
                    .and_then(Value::as_str)
                    .unwrap_or_default()
                    .to_owned();
                events.push((event_id.to_owned(), key));
            }
            match relations.next_batch_token {
                Some(token) if Some(&token) != from.as_ref() => from = Some(token),
                _ => break,
            }
        }
        Ok(events)
    }

    async fn send_reaction(&self, params: &Map<String, Value>) -> Result<Value, String> {
        let room = self.room_for(params).await?;
        let room_id = room.room_id().to_string();
        let target_ts = params
            .get("targetTimestamp")
            .and_then(Value::as_i64)
            .filter(|ts| *ts > 0)
            .ok_or_else(|| fail("no target message given"))?;
        let target = {
            let identity = self.identity.lock().expect("identity lock");
            identity
                .target_event_for(&room_id, target_ts)
                .map(str::to_owned)
        }
        .ok_or_else(|| fail("the message for this reaction was not known"))?;
        let target_id =
            EventId::parse(&target).map_err(|_| fail(format!("not an event id: {target}")))?;
        let remove = params
            .get("remove")
            .and_then(Value::as_bool)
            .unwrap_or(false);
        let emoji = params
            .get("emoji")
            .and_then(Value::as_str)
            .unwrap_or("")
            .trim()
            .to_owned();
        if !remove && emoji.is_empty() {
            return Err(fail("a reaction needs an emoji"));
        }
        let own_events = self.own_reactions(&room, &target_id).await?;
        if remove {
            for (event_id, _) in &own_events {
                room.redact(event_id, None, None)
                    .await
                    .map_err(|e| fail(format!("the reaction was not removed: {e}")))?;
            }
            return Ok(json!({}));
        }
        if own_events.iter().any(|(_, key)| key == &emoji) {
            return Ok(json!({}));
        }
        // Corvus shows one reaction per author and message; clear older own
        // reactions before adding the new emoji so other clients agree.
        for (event_id, _) in &own_events {
            room.redact(event_id, None, None)
                .await
                .map_err(|e| fail(format!("the old reaction was not removed: {e}")))?;
        }
        let content = ReactionEventContent::new(Annotation::new(target_id, emoji.clone()));
        let answer = room
            .send(content)
            .await
            .map_err(|e| fail(format!("the reaction was not sent: {e}")))?;
        let event_id = answer.response.event_id;
        let target_author = params
            .get("targetAuthor")
            .and_then(Value::as_str)
            .unwrap_or("")
            .to_owned();
        let record = ReactionRecord {
            room_id,
            target_event: target,
            target_ts,
            target_author,
            emoji,
            sender: self.account.clone(),
        };
        self.reactions
            .lock()
            .expect("reactions lock")
            .remember(event_id.as_str(), record);
        Ok(json!({}))
    }

    async fn remote_delete(&self, params: &Map<String, Value>) -> Result<Value, String> {
        let target_ts = params
            .get("targetTimestamp")
            .and_then(Value::as_i64)
            .filter(|ts| *ts > 0)
            .ok_or_else(|| fail("no target timestamp"))?;
        // The timestamp map knows the room and the original event, also when
        // the message was edited since it was sent.
        let located = {
            let identity = self.identity.lock().expect("identity lock");
            identity.locate(target_ts)
        };
        let (room_id, event) = located.ok_or_else(|| fail("unknown message"))?;
        let room_id =
            RoomId::parse(&room_id).map_err(|_| fail(format!("not a room id: {room_id}")))?;
        let room = self
            .client
            .get_room(&room_id)
            .ok_or_else(|| fail(format!("unknown room {room_id}")))?;
        let event_id =
            EventId::parse(&event).map_err(|_| fail(format!("not an event id: {event}")))?;
        room.redact(&event_id, None, None)
            .await
            .map_err(|e| fail(format!("cannot delete the message: {e}")))?;
        Ok(json!({}))
    }

    /// One JSON-RPC session: the stdin loop, the sync loop and the stdout
    /// writer. Runs until stdin is closed.
    pub async fn serve(self) -> Result<(), String> {
        let (out, mut writer_rx) = mpsc::channel::<String>(1024);
        *self.updates.lock().expect("updates lock") = Some(out.clone());
        let writer = tokio::spawn(async move {
            let mut stdout = tokio::io::stdout();
            while let Some(line) = writer_rx.recv().await {
                if stdout.write_all(line.as_bytes()).await.is_err() {
                    break;
                }
                if stdout.write_all(b"\n").await.is_err() {
                    break;
                }
                let _ = stdout.flush().await;
            }
        });

        // The key backup is restored first: the room keys have to be there
        // before the history is read, or the messages stay encrypted.
        if let Err(message) = self.restore_history().await {
            eprintln!("corvus-matrix: {message}");
        }

        // The first sync fills the room list and remembers where "now" is. It
        // runs before the handlers exist, so old messages are not replayed into
        // a chat that already has them.
        self.client
            .sync_once(SyncSettings::default())
            .await
            .map_err(|e| fail(format!("the first sync failed: {e}")))?;

        self.register_handlers(out.clone());

        // The history of every room, so the chats are there on the first start
        // and a message that arrived while Corvus was closed is not lost.
        let replay = self.clone();
        let replay_out = out.clone();
        tokio::spawn(async move { replay.replay_recent(replay_out).await });

        // Corvus ends the session by closing stdin. That has to stop the sync
        // loop too, or the process would outlive its parent.
        let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
        let stdin_session = self.clone();
        let stdin_out = out.clone();
        let slots = Arc::new(tokio::sync::Semaphore::new(MAX_CONCURRENT_REQUESTS));
        tokio::spawn(async move {
            let mut lines = BufReader::new(tokio::io::stdin());
            loop {
                match next_line_bounded(&mut lines, MAX_REQUEST_LINE_BYTES).await {
                    Ok(Some(Ok(line))) => {
                        if line.trim().is_empty() {
                            continue;
                        }
                        match protocol::parse_request(&line) {
                            Ok(request) => {
                                // Wait for a free slot before reading on, so a
                                // flood of lines cannot spawn tasks without bound.
                                let Ok(permit) = Arc::clone(&slots).acquire_owned().await else {
                                    break;
                                };
                                let session = stdin_session.clone();
                                let answer_out = stdin_out.clone();
                                // Each call runs on its own: a slow upload must
                                // not hold back a "typing" or a second message.
                                tokio::spawn(async move {
                                    let _permit = permit;
                                    let answer = session.handle(&request).await;
                                    let _ = answer_out.send(answer.to_string()).await;
                                });
                            }
                            Err(message) => {
                                let _ = stdin_out
                                    .send(protocol::error(&None, message).to_string())
                                    .await;
                            }
                        }
                    }
                    Ok(Some(Err(message))) => {
                        let _ = stdin_out
                            .send(protocol::error(&None, message).to_string())
                            .await;
                    }
                    Ok(None) => break,
                    Err(_) => break,
                }
            }
            let _ = stop_tx.send(());
        });

        let settings = SyncSettings::default().timeout(Duration::from_secs(30));
        tokio::select! {
            _ = stop_rx => {}
            result = self.client.sync(settings) => {
                if let Err(error) = result {
                    eprintln!("corvus-matrix: sync stopped: {error}");
                }
            }
        }
        // Releasing the client releases the event handlers, and with them the
        // last senders of the writer channel, so the writer can finish.
        drop(self);
        drop(out);
        let _ = tokio::time::timeout(Duration::from_secs(2), writer).await;
        Ok(())
    }
}

/// One typing notice for Corvus, in the envelope shape it parses.
fn typing_notification(
    room_id: &str,
    group: bool,
    user: &str,
    name: &str,
    started: bool,
) -> String {
    let mut typing = json!({"action": if started { "STARTED" } else { "STOPPED" }});
    if group {
        typing["groupId"] = json!(room_id);
    }
    let envelope = json!({
        "sourceUuid": user,
        "source": user,
        "sourceName": name,
        "timestamp": now_ms(),
        "typingMessage": typing,
    });
    protocol::notification("receive", json!({"envelope": envelope})).to_string()
}

/// Reads one request line with a size limit. A longer line is drained and
/// reported as an error instead of being buffered in memory.
async fn next_line_bounded<R: AsyncBufRead + Unpin>(
    reader: &mut R,
    limit: usize,
) -> std::io::Result<Option<Result<String, String>>> {
    let mut line: Vec<u8> = Vec::new();
    let mut too_long = false;
    loop {
        let (used, ended) = {
            let available = reader.fill_buf().await?;
            if available.is_empty() {
                if line.is_empty() && !too_long {
                    return Ok(None);
                }
                break;
            }
            let (chunk, used, ended) = match available.iter().position(|byte| *byte == b'\n') {
                Some(index) => (&available[..index], index + 1, true),
                None => (available, available.len(), false),
            };
            if !too_long {
                if line.len() + chunk.len() > limit {
                    too_long = true;
                    line.clear();
                } else {
                    line.extend_from_slice(chunk);
                }
            }
            (used, ended)
        };
        reader.consume(used);
        if ended {
            break;
        }
    }
    if too_long {
        return Ok(Some(Err(format!(
            "the request line is larger than {limit} bytes"
        ))));
    }
    match String::from_utf8(line) {
        Ok(line) => Ok(Some(Ok(line.trim_end_matches('\r').to_owned()))),
        Err(_) => Ok(Some(Err("the request line is not UTF-8".to_owned()))),
    }
}

/// Reads at most `limit` bytes from a reader. One extra byte is read to detect
/// a larger input, so a big file never lands in memory as a whole.
fn read_limited<R: Read>(reader: R, limit: usize) -> Result<Vec<u8>, String> {
    let mut bytes = Vec::new();
    reader
        .take(limit as u64 + 1)
        .read_to_end(&mut bytes)
        .map_err(|e| e.to_string())?;
    if bytes.len() > limit {
        return Err(format!(
            "the file is larger than {} MiB",
            limit / (1024 * 1024)
        ));
    }
    Ok(bytes)
}

fn read_file_limited(path: &std::path::Path, limit: usize) -> Result<Vec<u8>, String> {
    let file = std::fs::File::open(path).map_err(|e| e.to_string())?;
    read_limited(file, limit)
}

/// Whether an edit event's sender is the sender of the event it replaces.
///
/// The target event is fetched again because the sync event only carries the
/// new content. When the target cannot be read, the edit is refused rather than
/// trusted.
async fn edit_is_from_author(room: &Room, target: &EventId, sender: &UserId) -> bool {
    let Ok(event) = room.event(target, None).await else {
        return false;
    };
    let seen: AnySyncTimelineEvent = match event.kind.raw().deserialize() {
        Ok(seen) => seen,
        Err(_) => return false,
    };
    event_sender_matches(&seen, sender)
}

fn event_sender_matches(seen: &AnySyncTimelineEvent, sender: &UserId) -> bool {
    timeline_sender(seen) == Some(sender)
}

fn timeline_sender(seen: &AnySyncTimelineEvent) -> Option<&UserId> {
    match seen {
        AnySyncTimelineEvent::MessageLike(message) => Some(message.sender()),
        AnySyncTimelineEvent::State(_) => None,
    }
}

/// The answer of the verification dialog. A missing or malformed answer is an
/// error, never an implicit "they match".
fn verification_match(params: &Map<String, Value>) -> Result<bool, String> {
    params
        .get("match")
        .and_then(Value::as_bool)
        .ok_or_else(|| fail("confirmVerification needs a boolean \"match\""))
}

/// The text of a Matrix message, for the envelope's `message` field.
fn body_of(msgtype: &MessageType) -> String {
    match msgtype {
        MessageType::Text(text) => text.body.clone(),
        MessageType::Emote(text) => text.body.clone(),
        MessageType::Notice(text) => text.body.clone(),
        // A caption, or the file name when there is no caption: Corvus shows it
        // above the attachment row.
        other => other.body().to_owned(),
    }
}

fn formatted_of(msgtype: &MessageType) -> Option<&str> {
    match msgtype {
        MessageType::Text(text) => text.formatted.as_ref().map(|body| body.body.as_str()),
        MessageType::Emote(text) => text.formatted.as_ref().map(|body| body.body.as_str()),
        MessageType::Notice(text) => text.formatted.as_ref().map(|body| body.body.as_str()),
        _ => None,
    }
}

fn mention_ids(mentions: Option<&Mentions>) -> Vec<String> {
    mentions
        .map(|mentions| mentions.user_ids.iter().map(ToString::to_string).collect())
        .unwrap_or_default()
}

/// Builds the message content for an outgoing message, with Matrix mention
/// metadata and an HTML body when Corvus passed mention ranges.
fn message_content(
    text: &str,
    params: &Map<String, Value>,
) -> Result<RoomMessageEventContent, String> {
    let items: Vec<String> = match params.get("mention") {
        Some(Value::Array(values)) => values
            .iter()
            .filter_map(Value::as_str)
            .map(str::to_owned)
            .collect(),
        Some(Value::String(value)) => vec![value.clone()],
        _ => Vec::new(),
    };
    if items.is_empty() {
        return Ok(RoomMessageEventContent::text_plain(text));
    }
    let built = crate::mentions::outgoing(text, &items)?;
    let Some(built) = built else {
        return Ok(RoomMessageEventContent::text_plain(text));
    };
    let mut user_ids = Vec::new();
    for raw in &built.user_ids {
        let user = UserId::parse(raw).map_err(|_| fail(format!("not a user id: {raw}")))?;
        user_ids.push(user.to_owned());
    }
    let mut content = RoomMessageEventContent::text_html(&built.body, &built.formatted_body);
    content.mentions = Some(Mentions::with_user_ids(user_ids));
    Ok(content)
}

/// The file source of a message, for a plain or an encrypted file.
fn source_of(msgtype: &MessageType) -> Option<&MediaSource> {
    match msgtype {
        MessageType::Image(image) => Some(&image.source),
        MessageType::Audio(audio) => Some(&audio.source),
        MessageType::Video(video) => Some(&video.source),
        MessageType::File(file) => Some(&file.source),
        _ => None,
    }
}

/// The attachment of a Matrix message, in the envelope's shape.
///
/// The id is `mx|<room>|<event>`, not the plain `mxc://` uri: the download needs
/// the message, because the key of an encrypted file lives in it.
fn attachment_of(msgtype: &MessageType, room_id: &str, event_id: &str) -> Option<Attachment> {
    let (info_type, filename) = match msgtype {
        MessageType::Image(image) => (
            image.info.as_ref().and_then(|info| info.mimetype.clone()),
            Some(image.filename.clone().unwrap_or_else(|| image.body.clone())),
        ),
        MessageType::Audio(audio) => (
            audio.info.as_ref().and_then(|info| info.mimetype.clone()),
            Some(audio.body.clone()),
        ),
        MessageType::Video(video) => (
            video.info.as_ref().and_then(|info| info.mimetype.clone()),
            Some(video.filename.clone().unwrap_or_else(|| video.body.clone())),
        ),
        MessageType::File(file) => (
            file.info.as_ref().and_then(|info| info.mimetype.clone()),
            Some(file.filename.clone().unwrap_or_else(|| file.body.clone())),
        ),
        _ => return None,
    };
    source_of(msgtype)?;
    Some(Attachment {
        id: format!("mx|{room_id}|{event_id}"),
        content_type: info_type.unwrap_or_else(|| "application/octet-stream".to_owned()),
        filename: filename.unwrap_or_else(|| "file".to_owned()),
        size: declared_size(msgtype)
            .map(|size| i64::try_from(size).unwrap_or(i64::MAX))
            .unwrap_or(0),
    })
}

/// The size a message declares for its attachment, before it is downloaded.
fn declared_size(msgtype: &MessageType) -> Option<u64> {
    let size = match msgtype {
        MessageType::Image(image) => image.info.as_ref().and_then(|info| info.size),
        MessageType::Audio(audio) => audio.info.as_ref().and_then(|info| info.size),
        MessageType::Video(video) => video.info.as_ref().and_then(|info| info.size),
        MessageType::File(file) => file.info.as_ref().and_then(|info| info.size),
        _ => None,
    };
    size.map(u64::from)
}

/// The first name in a request that carries a string, either directly
/// (`"groupId": "!a:b"`) or as the first item of a list
/// (`"recipients": ["@a:b"]`).
/// One person in a room, as the group settings dialog shows them.
fn member_json(member: &matrix_sdk::BaseRoomMember, levels: &RoomPowerLevels) -> Value {
    let name = member.name().trim().to_owned();
    let label = if name.is_empty() {
        member.user_id().localpart().to_owned()
    } else {
        name
    };
    json!({
        "userId": member.user_id().to_string(),
        "name": label,
        // The kick threshold is what makes a moderator: who may remove people
        // may change the group as well.
        "admin": levels.for_user(member.user_id()) >= levels.kick,
    })
}

/// A room nobody tagged in `m.direct` is a direct chat only when it has no
/// name and exactly two joined members.
fn untagged_room_is_direct(has_name: bool, joined_members: usize) -> bool {
    !has_name && joined_members == 2
}

/// How suitable a room is as the direct chat with one user: 2 when `m.direct`
/// tags it for that user, 1 for an untagged two-person chat, 0 otherwise.
fn direct_room_priority(
    has_direct_targets: bool,
    targets_user: bool,
    has_name: bool,
    joined_members: usize,
    contains_user: bool,
) -> u8 {
    if has_direct_targets {
        return if targets_user { 2 } else { 0 };
    }
    if untagged_room_is_direct(has_name, joined_members) && contains_user {
        1
    } else {
        0
    }
}

fn param<'a>(params: &'a Map<String, Value>, names: &[&str]) -> Option<&'a str> {
    for name in names {
        match params.get(*name) {
            Some(Value::String(text)) if !text.is_empty() => return Some(text),
            Some(Value::Array(list)) => {
                if let Some(text) = list.first().and_then(Value::as_str) {
                    if !text.is_empty() {
                        return Some(text);
                    }
                }
            }
            _ => {}
        }
    }
    None
}

/// Every number in the first named list, or in the second one.
fn param_array(params: &Map<String, Value>, names: &[&str]) -> Vec<i64> {
    for name in names {
        if let Some(list) = params.get(*name).and_then(Value::as_array) {
            return list.iter().filter_map(Value::as_i64).collect();
        }
    }
    Vec::new()
}

fn now_ms() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|d| i64::try_from(d.as_millis()).unwrap_or(0))
        .unwrap_or(0)
}

/// The room id or alias inside what a user pastes.
///
/// Accepts a bare id (`!room:server.org`), an alias (`#room:server.org`), a
/// `matrix:` link and a `https://matrix.to/#/...` link, with or without the
/// `?via=...` part a link often carries.
fn room_target(input: &str) -> Option<String> {
    let mut text = input.trim();
    for prefix in ["https://matrix.to/#/", "http://matrix.to/#/", "matrix:"] {
        if let Some(rest) = text.strip_prefix(prefix) {
            text = rest;
            break;
        }
    }
    for prefix in ["roomid/", "r/"] {
        if let Some(rest) = text.strip_prefix(prefix) {
            text = rest;
            break;
        }
    }
    let text = text.split('?').next().unwrap_or(text).trim();
    if text.starts_with('!') || text.starts_with('#') {
        Some(text.to_owned())
    } else {
        None
    }
}

/// A content type from the file name. Matrix stores the type the sender chose,
/// so an unknown one falls back to a generic download rather than a wrong preview.
fn mime_for(name: &str) -> mime::Mime {
    let lower = name.to_ascii_lowercase();
    let extension = lower.rsplit('.').next().unwrap_or("");
    let known = match extension {
        "png" => "image/png",
        "jpg" | "jpeg" => "image/jpeg",
        "gif" => "image/gif",
        "webp" => "image/webp",
        "svg" => "image/svg+xml",
        "mp4" => "video/mp4",
        "webm" => "video/webm",
        "mov" => "video/quicktime",
        "mp3" => "audio/mpeg",
        "ogg" | "oga" => "audio/ogg",
        "opus" => "audio/opus",
        "m4a" => "audio/mp4",
        "wav" => "audio/wav",
        "pdf" => "application/pdf",
        "txt" => "text/plain",
        "zip" => "application/zip",
        _ => "application/octet-stream",
    };
    known.parse().unwrap_or(mime::APPLICATION_OCTET_STREAM)
}

/// `corvus-matrix login --homeserver <url> --user <id>`
pub fn login(args: &[String]) -> Result<(), String> {
    let homeserver = flag(args, "--homeserver")
        .or_else(|| std::env::var("CORVUS_MATRIX_HOMESERVER").ok())
        .ok_or("usage: corvus-matrix login --homeserver https://matrix.example.org --user @you:example.org")?;
    let homeserver = homeserver.trim().to_owned();
    require_https_homeserver(&homeserver)?;
    let account = flag(args, "--user").ok_or("login needs --user")?;
    let password = flag(args, "--password")
        .or_else(|| std::env::var("CORVUS_MATRIX_PASSWORD").ok())
        .or_else(ask_password);
    let recovery_key = flag(args, "--recovery-key").or_else(|| {
        std::env::var("CORVUS_MATRIX_RECOVERY_KEY")
            .ok()
            .filter(|key| !key.trim().is_empty())
    });

    let runtime = runtime()?;
    runtime.block_on(async move {
        if accounts::session_json(&account)?.is_some() {
            println!("{account} is already linked");
            return Ok(());
        }
        let password =
            password.ok_or("login needs a password (CORVUS_MATRIX_PASSWORD or --password)")?;
        let client = connect(&account, &homeserver).await?;
        let response = client
            .matrix_auth()
            .login_username(&account, &password)
            .initial_device_display_name("Corvus")
            .send()
            .await
            .map_err(|e| {
                let message = format!("login failed: {e}");
                match login_hint(&message) {
                    Some(hint) => format!("{message}\nhint: {hint}"),
                    None => message,
                }
            })?;
        // The SDK does not write the login into the store itself, so it is kept
        // next to it. Without this file every start would need the password.
        let session = client
            .matrix_auth()
            .session()
            .ok_or("the homeserver returned no session")?;
        let json = serde_json::to_string(&session)
            .map_err(|e| fail(format!("cannot encode the session: {e}")))?;
        accounts::remember(response.user_id.as_ref(), &homeserver)
            .map_err(|e| fail(format!("cannot record the account: {e}")))?;
        accounts::set_session_json(response.user_id.as_ref(), &json)
            .map_err(|e| fail(format!("cannot save the login: {e}")))?;
        accounts::set_store_plain(response.user_id.as_ref(), store_passphrase().is_none())
            .map_err(|e| fail(format!("cannot record the store type: {e}")))?;

        // The recovery key is optional: with it the messages that were written
        // before this device existed become readable.
        if let Some(key) = recovery_key {
            accounts::set_recovery_key(response.user_id.as_ref(), &key)
                .map_err(|e| fail(format!("cannot save the recovery key: {e}")))?;
            match client.encryption().recovery().recover(&key).await {
                Ok(()) => println!("restored the history with the recovery key"),
                Err(error) => eprintln!(
                    "corvus-matrix: the recovery key did not unlock the backup: {error}; \
                     only new messages will show up"
                ),
            }
        }

        // The first sync can take a while on a big account; it is not needed for
        // the login itself, so it is left to the first start.
        println!("linked {}", response.user_id);
        Ok(())
    })
}

/// Turns a login error into advice. The server's own words stay in the message;
/// the hint only says what usually causes it.
fn login_hint(message: &str) -> Option<&'static str> {
    let lower = message.to_lowercase();
    if lower.contains("non-json") || lower.contains("[404]") || lower.contains("[405]") {
        Some(
            "this address does not answer like a Matrix homeserver. Use the server address, for \
             example https://matrix.org, not a website page or a client URL",
        )
    } else if lower.contains("m_forbidden")
        || lower.contains("invalid username")
        || lower.contains("m_unauthorized")
    {
        Some(
            "the server does not know this user id with this password. The user id needs its \
              full form, @name:server",
        )
    } else if lower.contains("cannot open the matrix store") {
        Some(
            "the local store of this account cannot be opened. Unlock Corvus again, or log the \
              account out and in again",
        )
    } else {
        None
    }
}

/// Turns the terminal echo off while a password is typed, and restores the
/// previous terminal settings when it goes out of scope. Only Unix terminals
/// have `stty`; elsewhere the input stays visible.
#[cfg(unix)]
struct EchoGuard {
    saved: Option<String>,
}

#[cfg(unix)]
impl EchoGuard {
    fn hide() -> Self {
        use std::io::IsTerminal;
        use std::process::{Command, Stdio};
        if !std::io::stdin().is_terminal() {
            return EchoGuard { saved: None };
        }
        let saved = Command::new("stty")
            .arg("-g")
            .stdin(Stdio::inherit())
            .stderr(Stdio::null())
            .output()
            .ok()
            .filter(|out| out.status.success())
            .map(|out| String::from_utf8_lossy(&out.stdout).trim().to_owned())
            .filter(|state| !state.is_empty());
        let guard = EchoGuard { saved };
        if guard.saved.is_some() {
            let _ = Command::new("stty")
                .arg("-echo")
                .stdin(Stdio::inherit())
                .stderr(Stdio::null())
                .status();
        }
        guard
    }
}

#[cfg(unix)]
impl Drop for EchoGuard {
    fn drop(&mut self) {
        use std::process::{Command, Stdio};
        if let Some(saved) = &self.saved {
            let _ = Command::new("stty")
                .arg(saved)
                .stdin(Stdio::inherit())
                .stderr(Stdio::null())
                .status();
        }
    }
}

#[cfg(not(unix))]
struct EchoGuard;

#[cfg(not(unix))]
impl EchoGuard {
    fn hide() -> Self {
        EchoGuard
    }
}

fn ask_password() -> Option<String> {
    eprint!("Matrix password for this account: ");
    let _ = std::io::stderr().flush();
    let guard = EchoGuard::hide();
    let mut line = String::new();
    let read = std::io::stdin().read_line(&mut line);
    drop(guard);
    eprintln!();
    read.ok()?;
    let password = line.trim_end_matches(['\r', '\n']).to_owned();
    if password.is_empty() {
        None
    } else {
        Some(password)
    }
}

fn flag(args: &[String], name: &str) -> Option<String> {
    let index = args.iter().position(|arg| arg == name)?;
    args.get(index + 1).cloned()
}

/// `corvus-matrix recover -a <account> --key <recovery key>`
///
/// Restores the room keys of an account that is already linked, for a key that
/// was not given at the login.
pub fn recover(args: &[String]) -> Result<(), String> {
    let account = flag(args, "-a")
        .or_else(|| flag(args, "--user"))
        .ok_or("recover needs -a <account>")?;
    let key = flag(args, "--key")
        .or_else(|| flag(args, "--recovery-key"))
        .or_else(|| std::env::var("CORVUS_MATRIX_RECOVERY_KEY").ok())
        .ok_or("recover needs --key <recovery key>")?;
    if accounts::session_json(&account)?.is_none() {
        return Err(fail(format!("{account} is not linked")));
    }
    accounts::set_recovery_key(&account, &key)
        .map_err(|e| fail(format!("cannot save the recovery key: {e}")))?;
    let runtime = runtime()?;
    runtime.block_on(async move {
        let session = Session::open(&account).await?;
        session.restore_history().await?;
        println!("restored the history of {account}");
        Ok(())
    })
}

/// Revokes the saved access token on the homeserver. Returns an error when the
/// server cannot be reached; the caller still removes the local data.
fn revoke_session(account: &str) -> Result<(), String> {
    let homeserver =
        accounts::homeserver_of(account).ok_or_else(|| fail("the homeserver is not recorded"))?;
    let stored = accounts::session_json(account)?.ok_or_else(|| fail("no saved login"))?;
    let session: MatrixSession = serde_json::from_str(&stored)
        .map_err(|e| fail(format!("cannot read the saved login: {e}")))?;
    let runtime = runtime()?;
    runtime.block_on(async move {
        let client = connect(account, &homeserver).await?;
        client
            .restore_session(session)
            .await
            .map_err(|e| fail(format!("cannot restore the session: {e}")))?;
        tokio::time::timeout(Duration::from_secs(10), client.matrix_auth().logout())
            .await
            .map_err(|_| fail("the homeserver did not answer in time"))?
            .map_err(|e| fail(format!("the homeserver refused the logout: {e}")))?;
        Ok(())
    })
}

/// `corvus-matrix logout -a <account>`
pub fn logout(args: &[String]) -> Result<(), String> {
    let account = flag(args, "-a")
        .or_else(|| flag(args, "--user"))
        .ok_or("logout needs -a <account>")?;
    let dir = accounts::account_dir(&account)?;
    if !dir.exists() {
        return Err(fail(format!("{account} is not linked")));
    }
    // Revoke the token first, so a copy of the saved session that was left
    // behind cannot be used any more. Local data is removed either way.
    if let Err(message) = revoke_session(&account) {
        eprintln!("corvus-matrix: the session was not revoked on the server: {message}");
    }
    std::fs::remove_dir_all(&dir)
        .map_err(|e| fail(format!("cannot remove {}: {e}", dir.display())))?;
    println!("unlinked {account}");
    Ok(())
}

/// `corvus-matrix -a <account> jsonRpc`
pub fn daemon(account: &str) -> Result<(), String> {
    let runtime = runtime()?;
    runtime.block_on(async move {
        let session = Session::open(account).await?;
        session.serve().await
    })
}

fn contact_profile_json(user: &UserId, display_name: &str, about: &str) -> Value {
    json!({
        "name": display_name.trim(),
        "username": user.as_str(),
        "address": user.as_str(),
        "about": about.trim(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_contact_profile_names_the_user_and_keeps_the_status() {
        let user = UserId::parse("@alice:example.org").expect("user id");
        let profile = contact_profile_json(&user, "  Alice  ", "  Hi there  ");
        assert_eq!(profile["name"], json!("Alice"));
        assert_eq!(profile["username"], json!("@alice:example.org"));
        assert_eq!(profile["address"], json!("@alice:example.org"));
        assert_eq!(profile["about"], json!("Hi there"));
    }

    #[test]
    fn a_pasted_link_names_its_room() {
        assert_eq!(
            room_target("!abc:example.org").as_deref(),
            Some("!abc:example.org")
        );
        assert_eq!(
            room_target("  #room:example.org ").as_deref(),
            Some("#room:example.org")
        );
        assert_eq!(
            room_target("https://matrix.to/#/!abc:example.org?via=example.org").as_deref(),
            Some("!abc:example.org")
        );
        assert_eq!(
            room_target("matrix:roomid/!abc:example.org?via=example.org").as_deref(),
            Some("!abc:example.org")
        );
        // A user link is not a room: the join needs a room id or an alias.
        assert_eq!(room_target("https://matrix.to/#/@ada:example.org"), None);
        assert_eq!(room_target(""), None);
    }

    #[test]
    fn only_https_homeservers_are_accepted() {
        assert!(require_https_homeserver("https://matrix.example.org").is_ok());
        assert!(require_https_homeserver("https://matrix.example.org:8448/").is_ok());
        assert!(require_https_homeserver("http://matrix.example.org").is_err());
        assert!(require_https_homeserver("matrix.example.org").is_err());
        assert!(require_https_homeserver("https://").is_err());
        assert!(require_https_homeserver("https://exa mple.org").is_err());
    }

    #[test]
    fn a_404_names_the_likely_cause() {
        let hint = login_hint("login failed: the server returned an error: [404] <non-json bytes>")
            .unwrap_or_default();
        assert!(hint.contains("homeserver"));
        let hint = login_hint("login failed: the server returned an error: [403 / M_FORBIDDEN] Invalid username/password")
            .unwrap_or_default();
        assert!(hint.contains("@name:server"));
        assert!(login_hint("login failed: something else").is_none());
    }

    #[test]
    fn a_known_extension_gets_its_content_type() {
        assert_eq!(mime_for("photo.PNG").essence_str(), "image/png");
        assert_eq!(mime_for("song.mp3").essence_str(), "audio/mpeg");
        assert_eq!(
            mime_for("archive.unknown").essence_str(),
            "application/octet-stream"
        );
        assert_eq!(
            mime_for("no-extension").essence_str(),
            "application/octet-stream"
        );
    }

    #[test]
    fn text_messages_keep_their_body() {
        let content = RoomMessageEventContent::text_plain("hello");
        assert_eq!(body_of(&content.msgtype), "hello");
        assert!(attachment_of(&content.msgtype, "!r:s", "$e").is_none());
    }

    #[test]
    fn an_encrypted_image_gets_a_reference_that_carries_the_key_source() {
        // An encrypted file has no plain `mxc://` uri of its own, so the id has
        // to point at the message that holds the key.
        let event = json!({
            "msgtype": "m.image",
            "body": "photo.jpg",
            "file": {
                "url": "mxc://example.org/abc",
                "key": {
                    "kty": "oct",
                    "key_ops": ["encrypt", "decrypt"],
                    "alg": "A256CTR",
                    "k": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA",
                    "ext": true
                },
                "iv": "AAAAAAAAAAAAAAAAAAAAAA",
                "hashes": { "sha256": "AAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAAA" },
                "v": "v2"
            },
            "info": { "mimetype": "image/jpeg", "size": 1234 }
        });
        let content: RoomMessageEventContent =
            serde_json::from_value(event).expect("a valid encrypted image event");
        let attachment = attachment_of(&content.msgtype, "!room:example.org", "$event")
            .expect("the image is an attachment");
        assert_eq!(attachment.id, "mx|!room:example.org|$event");
        assert_eq!(attachment.content_type, "image/jpeg");
        assert_eq!(attachment.filename, "photo.jpg");
        assert_eq!(attachment.size, 1234);
    }

    #[test]
    fn a_direct_room_is_preferred_over_a_two_person_group() {
        assert_eq!(direct_room_priority(true, true, true, 2, true), 2);
        assert_eq!(direct_room_priority(true, false, false, 2, true), 0);
        assert_eq!(direct_room_priority(false, false, true, 2, true), 0);
        assert_eq!(direct_room_priority(false, false, false, 2, true), 1);
        assert_eq!(direct_room_priority(false, false, false, 2, false), 0);
        assert_eq!(direct_room_priority(false, false, false, 3, true), 0);
        assert!(untagged_room_is_direct(false, 2));
        assert!(!untagged_room_is_direct(true, 2));
        assert!(!untagged_room_is_direct(false, 3));
    }

    #[test]
    fn a_flag_reads_the_next_argument() {
        let args: Vec<String> = ["--user", "@a:b", "-a", "@c:d"]
            .iter()
            .map(|s| s.to_string())
            .collect();
        assert_eq!(flag(&args, "--user").as_deref(), Some("@a:b"));
        assert_eq!(flag(&args, "-a").as_deref(), Some("@c:d"));
        assert_eq!(flag(&args, "--missing"), None);
    }

    #[test]
    fn a_verification_needs_an_explicit_match_answer() {
        assert!(verification_match(&Map::new()).is_err());
        let text = json!({"match": "yes"})
            .as_object()
            .expect("an object")
            .clone();
        assert!(verification_match(&text).is_err());
        let yes = json!({"match": true})
            .as_object()
            .expect("an object")
            .clone();
        assert_eq!(verification_match(&yes), Ok(true));
        let no = json!({"match": false})
            .as_object()
            .expect("an object")
            .clone();
        assert_eq!(verification_match(&no), Ok(false));
    }

    #[test]
    fn only_the_sender_of_a_message_matches_its_edits() {
        let event: AnySyncTimelineEvent = serde_json::from_value(json!({
            "type": "m.room.message",
            "event_id": "$event:example.org",
            "sender": "@alice:example.org",
            "origin_server_ts": 1_700_000_000_000u64,
            "content": {"msgtype": "m.text", "body": "hi"}
        }))
        .expect("a room message event");
        let alice = UserId::parse("@alice:example.org").expect("a user id");
        let bob = UserId::parse("@bob:example.org").expect("a user id");
        assert!(event_sender_matches(&event, &alice));
        assert!(!event_sender_matches(&event, &bob));
    }

    #[test]
    fn a_file_above_the_limit_is_refused_not_buffered() {
        let data: &[u8] = b"12345";
        assert_eq!(read_limited(data, 5).expect("within the limit"), b"12345");
        assert!(read_limited(data, 4).is_err());
    }

    #[tokio::test]
    async fn a_request_line_longer_than_the_limit_is_refused() {
        let data: &[u8] = b"{\"method\":\"x\"}\nnext\n";
        let mut reader = BufReader::new(data);
        let line = next_line_bounded(&mut reader, 1024)
            .await
            .expect("read")
            .expect("a line")
            .expect("valid UTF-8");
        assert_eq!(line, "{\"method\":\"x\"}");
        let long: &[u8] = b"123456789\nok\n";
        let mut reader = BufReader::new(long);
        let first = next_line_bounded(&mut reader, 5).await.expect("read");
        assert!(first.expect("a line").is_err());
        let second = next_line_bounded(&mut reader, 5)
            .await
            .expect("read")
            .expect("a line")
            .expect("valid UTF-8");
        assert_eq!(second, "ok");
    }

    fn reaction_record(sender: &str, emoji: &str) -> ReactionRecord {
        ReactionRecord {
            room_id: "!room:example.org".into(),
            target_event: "$target".into(),
            target_ts: 1000,
            target_author: "@bob:example.org".into(),
            emoji: emoji.into(),
            sender: sender.into(),
        }
    }

    #[test]
    fn only_the_newest_reaction_from_a_reactor_is_removed() {
        let mut log = ReactionLog::default();
        log.remember("$old", reaction_record("@alice:example.org", "👍"));
        log.remember("$new", reaction_record("@alice:example.org", "❤️"));
        // Redacting the older Reaction after the newer one replaced it in
        // Corvus leaves the newer emoji alone.
        assert!(log.take_active("$old").is_none());
        let active = log.take_active("$new").expect("the active reaction");
        assert_eq!(active.emoji, "❤️");
        assert_eq!(active.target_ts, 1000);
        // A second redaction of the same event is ignored.
        assert!(log.take_active("$new").is_none());
    }

    #[test]
    fn reactions_of_different_reactors_keep_their_own_parent() {
        let mut log = ReactionLog::default();
        log.remember("$alice", reaction_record("@alice:example.org", "👍"));
        log.remember("$bob", reaction_record("@bob:example.org", "🎉"));
        let removed = log.take_active("$alice").expect("Alice's reaction");
        assert_eq!(removed.sender, "@alice:example.org");
        let remaining = log.take_active("$bob").expect("Bob's reaction");
        assert_eq!(remaining.emoji, "🎉");
    }
}
