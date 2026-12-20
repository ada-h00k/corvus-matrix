//! The numeric identity Corvus gives a message.
//!
//! Corvus identifies a message by a millisecond timestamp: quotes, edits,
//! reactions, receipts and the history records all refer to it that way. Matrix
//! identifies an event by an id (`$…`). This module is the bridge between the
//! two, and it is persisted, because a quote that arrives tomorrow must still
//! find the message that was written today.
//!
//! An edit is its own Matrix event that replaces the original. Corvus keeps the
//! original timestamp for the message and the timestamp of the newest revision
//! for anything that refers to it from now on, so an edit event is remembered
//! together with the event it replaces.
//!
//! The first choice is the event's own `origin_server_ts`. Two events can share
//! a millisecond (a slow homeserver, an import), so a taken value is moved up by
//! one until it is free in every room — the same way the Qt side resolves a
//! temporary timestamp for a local echo. Receipts and deletes name only the
//! timestamp, so a timestamp is only useful when it is unique across rooms.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

use serde::{Deserialize, Serialize};
use serde_json::Value;

use crate::accounts;

/// What `identity.json` holds: the timestamps of the messages and the edit
/// relations between events.
#[derive(Default, Serialize, Deserialize)]
struct Stored {
    #[serde(default)]
    rooms: BTreeMap<String, BTreeMap<i64, String>>,
    #[serde(default)]
    edits: BTreeMap<String, String>,
}

/// Per room: timestamp -> event id, plus edit event id -> original event id.
#[derive(Default)]
pub struct Identity {
    rooms: BTreeMap<String, BTreeMap<i64, String>>,
    edits: BTreeMap<String, String>,
    path: Option<PathBuf>,
}

impl Identity {
    pub fn load(dir: &Path) -> Identity {
        let path = dir.join("identity.json");
        let mut identity = Identity {
            path: Some(path.clone()),
            ..Identity::default()
        };
        let Ok(text) = fs::read_to_string(&path) else {
            return identity;
        };
        let Ok(value) = serde_json::from_str::<Value>(&text) else {
            return identity;
        };
        // Older files hold the room map alone; the current file names both maps.
        if value.get("rooms").is_some() || value.get("edits").is_some() {
            if let Ok(stored) = serde_json::from_value::<Stored>(value) {
                identity.rooms = stored.rooms;
                identity.edits = stored.edits;
            }
        } else if let Ok(rooms) =
            serde_json::from_value::<BTreeMap<String, BTreeMap<i64, String>>>(value)
        {
            identity.rooms = rooms;
        }
        identity
    }

    /// Writes the maps back. Called after a new mapping, not on every read.
    pub fn save(&self) {
        let Some(path) = &self.path else { return };
        let stored = Stored {
            rooms: self.rooms.clone(),
            edits: self.edits.clone(),
        };
        let Ok(text) = serde_json::to_string(&stored) else {
            return;
        };
        // A failed write costs one quote or one reaction later, never a message,
        // so it is not worth interrupting the conversation for.
        let _ = accounts::write_atomic(path, text.as_bytes());
    }

    /// The timestamp for an event, allocating one if the event is new. A new
    /// value is free in every room, because Corvus looks up receipts and
    /// deletes by the timestamp alone.
    pub fn timestamp_for(&mut self, room: &str, event_id: &str, preferred_ms: i64) -> i64 {
        // Already known (a redelivered event, a re-sync after a restart).
        if let Some(room_map) = self.rooms.get(room) {
            if let Some((ts, _)) = room_map.iter().find(|(_, id)| id.as_str() == event_id) {
                return *ts;
            }
        }
        let mut ts = preferred_ms.max(1);
        while self
            .rooms
            .values()
            .any(|room_map| room_map.contains_key(&ts))
        {
            ts = ts.checked_add(1).unwrap_or(1);
        }
        self.rooms
            .entry(room.to_owned())
            .or_default()
            .insert(ts, event_id.to_owned());
        self.save();
        ts
    }

    /// The event behind a timestamp, for a quote, an edit, a reaction or a read
    /// receipt that Corvus refers to by its own identity.
    pub fn event_for(&self, room: &str, ts: i64) -> Option<&str> {
        self.rooms.get(room)?.get(&ts).map(String::as_str)
    }

    /// The event Matrix has to be addressed for a Corvus timestamp: the original
    /// event, even when the timestamp belongs to an edit of it.
    pub fn target_event_for(&self, room: &str, ts: i64) -> Option<&str> {
        Some(self.original(self.event_for(room, ts)?))
    }

    /// The timestamp Corvus gave the message an event belongs to: an event is
    /// resolved through its edits to the original, whose timestamp Corvus keeps.
    pub fn timestamp_of(&self, room: &str, event_id: &str) -> Option<i64> {
        let original = self.original(event_id);
        self.rooms
            .get(room)?
            .iter()
            .find(|(_, id)| id.as_str() == original)
            .map(|(ts, _)| *ts)
    }

    /// Remembers that `edit_event` replaces `target_event` (or one of its own
    /// edits), so every later reference resolves to the original event.
    pub fn remember_edit(&mut self, edit_event: &str, target_event: &str) {
        let original = self.original(target_event).to_owned();
        if self.edits.get(edit_event).map(String::as_str) == Some(original.as_str()) {
            return;
        }
        self.edits.insert(edit_event.to_owned(), original);
        self.save();
    }

    /// The room and event behind a timestamp, when the room is not known.
    ///
    /// Corvus sends a read receipt with the message timestamp and the author but
    /// without the room, so the room has to be looked up here.
    pub fn locate(&self, ts: i64) -> Option<(String, String)> {
        let mut found = None;
        for (room, map) in &self.rooms {
            if let Some(event) = map.get(&ts) {
                // Two rooms with the same timestamp are ambiguous: refuse to
                // guess a room rather than touch the wrong message.
                if found.is_some() {
                    return None;
                }
                found = Some((room.clone(), self.original(event).to_owned()));
            }
        }
        found
    }

    /// Follows the edit chain of an event id to the event that was written first.
    fn original<'a>(&'a self, mut event_id: &'a str) -> &'a str {
        for _ in 0..64 {
            match self.edits.get(event_id) {
                Some(parent) if parent.as_str() != event_id => event_id = parent.as_str(),
                _ => break,
            }
        }
        event_id
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn a_timestamp_collision_is_moved_up_not_reused() {
        let mut identity = Identity::default();
        assert_eq!(identity.timestamp_for("!r:s", "$a", 1000), 1000);
        assert_eq!(identity.timestamp_for("!r:s", "$b", 1000), 1001);
        assert_eq!(identity.timestamp_for("!r:s", "$c", 1000), 1002);
        assert_eq!(identity.event_for("!r:s", 1001), Some("$b"));
    }

    #[test]
    fn the_same_event_keeps_its_timestamp() {
        let mut identity = Identity::default();
        let first = identity.timestamp_for("!r:s", "$a", 1000);
        assert_eq!(identity.timestamp_for("!r:s", "$a", 5000), first);
    }

    #[test]
    fn timestamps_do_not_collide_across_rooms() {
        let mut identity = Identity::default();
        assert_eq!(identity.timestamp_for("!one:s", "$a", 1000), 1000);
        assert_eq!(identity.timestamp_for("!two:s", "$b", 1000), 1001);
        assert_eq!(identity.event_for("!one:s", 1000), Some("$a"));
        assert_eq!(identity.event_for("!two:s", 1001), Some("$b"));
    }

    #[test]
    fn an_ambiguous_timestamp_has_no_location() {
        let mut identity = Identity::default();
        identity
            .rooms
            .entry("!one:s".to_owned())
            .or_default()
            .insert(1000, "$a".to_owned());
        identity
            .rooms
            .entry("!two:s".to_owned())
            .or_default()
            .insert(1000, "$b".to_owned());
        assert_eq!(identity.locate(1000), None);
    }

    #[test]
    fn an_unknown_timestamp_has_no_event() {
        let identity = Identity::default();
        assert_eq!(identity.event_for("!r:s", 42), None);
    }

    #[test]
    fn an_edit_resolves_to_the_original_event_and_timestamp() {
        let mut identity = Identity::default();
        let original_ts = identity.timestamp_for("!r:s", "$orig", 1000);
        let edit_ts = identity.timestamp_for("!r:s", "$edit", 2000);
        identity.remember_edit("$edit", "$orig");
        assert_eq!(identity.timestamp_of("!r:s", "$edit"), Some(original_ts));
        assert_eq!(identity.target_event_for("!r:s", edit_ts), Some("$orig"));
        // The edit keeps its own timestamp for anything that shows it.
        assert_eq!(identity.event_for("!r:s", edit_ts), Some("$edit"));

        // A second edit that replaces the first still names the original event.
        let second_ts = identity.timestamp_for("!r:s", "$edit2", 3000);
        identity.remember_edit("$edit2", "$edit");
        assert_eq!(identity.target_event_for("!r:s", second_ts), Some("$orig"));
        assert_eq!(identity.timestamp_of("!r:s", "$edit2"), Some(original_ts));
        assert_eq!(
            identity.locate(edit_ts),
            Some(("!r:s".into(), "$orig".into()))
        );
    }
}
