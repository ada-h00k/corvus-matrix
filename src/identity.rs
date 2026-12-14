//! The numeric identity Corvus gives a message.
//!
//! Corvus identifies a message by a millisecond timestamp: quotes, edits,
//! reactions, receipts and the history records all refer to it that way. Matrix
//! identifies an event by an id (`$…`). This module is the bridge between the
//! two, and it is persisted, because a quote that arrives tomorrow must still
//! find the message that was written today.
//!
//! The first choice is the event's own `origin_server_ts`. Two events can share
//! a millisecond (a slow homeserver, an import), so a taken value is moved up by
//! one until it is free — the same way the Qt side resolves a temporary
//! timestamp for a local echo.

use std::collections::BTreeMap;
use std::fs;
use std::path::{Path, PathBuf};

/// Per room: timestamp -> event id.
#[derive(Default)]
pub struct Identity {
    rooms: BTreeMap<String, BTreeMap<i64, String>>,
    path: Option<PathBuf>,
}

impl Identity {
    pub fn load(dir: &Path) -> Identity {
        let path = dir.join("identity.json");
        let rooms = fs::read_to_string(&path)
            .ok()
            .and_then(|text| serde_json::from_str(&text).ok())
            .unwrap_or_default();
        Identity { rooms, path: Some(path) }
    }

    /// Writes the map back. Called after a new mapping, not on every read.
    pub fn save(&self) {
        let Some(path) = &self.path else { return };
        let Ok(text) = serde_json::to_string(&self.rooms) else { return };
        let tmp = path.with_extension("tmp");
        // A failed write costs one quote or one reaction later, never a message,
        // so it is not worth interrupting the conversation for.
        if fs::write(&tmp, text).is_ok() {
            let _ = fs::rename(&tmp, path);
        }
    }

    /// The timestamp for an event, allocating one if the event is new.
    pub fn timestamp_for(&mut self, room: &str, event_id: &str, preferred_ms: i64) -> i64 {
        let room_map = self.rooms.entry(room.to_owned()).or_default();
        // Already known (a redelivered event, a re-sync after a restart).
        if let Some((ts, _)) = room_map.iter().find(|(_, id)| id.as_str() == event_id) {
            return *ts;
        }
        let mut ts = preferred_ms.max(1);
        while room_map.contains_key(&ts) {
            ts += 1;
        }
        room_map.insert(ts, event_id.to_owned());
        self.save();
        ts
    }

    /// The event behind a timestamp, for a quote, an edit, a reaction or a read
    /// receipt that Corvus refers to by its own identity.
    pub fn event_for(&self, room: &str, ts: i64) -> Option<&str> {
        self.rooms.get(room)?.get(&ts).map(String::as_str)
    }

    /// The room and event behind a timestamp, when the room is not known.
    ///
    /// Corvus sends a read receipt with the message timestamp and the author but
    /// without the room, so the room has to be looked up here.
    pub fn locate(&self, ts: i64) -> Option<(String, String)> {
        for (room, map) in &self.rooms {
            if let Some(event) = map.get(&ts) {
                return Some((room.clone(), event.clone()));
            }
        }
        None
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
    fn rooms_do_not_share_timestamps() {
        let mut identity = Identity::default();
        assert_eq!(identity.timestamp_for("!one:s", "$a", 1000), 1000);
        assert_eq!(identity.timestamp_for("!two:s", "$b", 1000), 1000);
        assert_eq!(identity.event_for("!one:s", 1000), Some("$a"));
        assert_eq!(identity.event_for("!two:s", 1000), Some("$b"));
    }

    #[test]
    fn an_unknown_timestamp_has_no_event() {
        let identity = Identity::default();
        assert_eq!(identity.event_for("!r:s", 42), None);
    }
}
