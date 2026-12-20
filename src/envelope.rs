//! The receive envelope.
//!
//! Corvus reads one envelope shape, defined by `corvus-core`'s
//! `domain/envelope.rs` and by `src/Envelope.cpp`: a `dataMessage` with a
//! `message`, an optional `groupInfo` and optional `attachments`, or a
//! `syncMessage.sentMessage` for a message our own other device sent.
//!
//! corvus-matrix writes the same shape from Matrix events. Reading the comments
//! in `crates/corvus-core/src/domain/envelope.rs` next to this file is the fastest
//! way to see what each field is for. Nothing here talks to the network or to
//! the SDK, so the mapping is unit tested without a homeserver.

use serde_json::{json, Value};

use crate::mentions::MentionRange;

/// One attachment, in the shape the envelope carries.
#[derive(Debug, Default, Clone)]
pub struct Attachment {
    /// For Matrix this is the `mxc://` uri the media is stored under.
    pub id: String,
    pub content_type: String,
    pub filename: String,
    pub size: i64,
}

/// A message that arrived (or that another device of ours sent).
#[derive(Debug, Default)]
pub struct Incoming {
    pub room_id: String,
    /// A group room. A direct room carries no `groupInfo` at all, which is what
    /// makes Corvus give it the peer's id as the conversation key.
    pub group: bool,
    /// The room's name, for a group. Corvus titles a chat that only a message
    /// brought into being with it, so a group never shows up as "Group".
    pub group_name: String,
    /// The other person, for a direct room. Only needed for our own messages:
    /// Corvus builds the key of an outgoing direct message from it.
    pub peer: Option<String>,
    pub sender: String,
    pub sender_name: String,
    pub ts_ms: i64,
    pub body: String,
    pub attachments: Vec<Attachment>,
    /// Sent by this account (another device, or a replay of our own send).
    pub own: bool,
    /// The timestamp of the original message this event edits, if it is an edit.
    pub edit_of: Option<i64>,
    /// Mention ranges in `body`, with Matrix user ids.
    pub mentions: Vec<MentionRange>,
}

fn add_mentions(data: &mut Value, mentions: &[MentionRange]) {
    if mentions.is_empty() {
        return;
    }
    data["mentions"] = Value::Array(
        mentions
            .iter()
            .map(|mention| {
                json!({
                    "start": mention.start,
                    "length": mention.length,
                    "uuid": mention.user_id,
                })
            })
            .collect(),
    );
}

impl Incoming {
    /// The envelope Corvus parses. An empty body with no attachment is not a
    /// message at all (a read marker, a key change), and returns `None`.
    pub fn to_envelope(&self) -> Option<Value> {
        if self.body.trim().is_empty() && self.attachments.is_empty() {
            return None;
        }

        if let Some(target_ts) = self.edit_of {
            // An edit names the original message by its timestamp and carries
            // the new text as a data message, like signal-cli's editMessage.
            if self.body.trim().is_empty() {
                return None;
            }
            let mut data = json!({
                "timestamp": self.ts_ms,
                "message": self.body,
                "expiresInSeconds": 0,
            });
            if self.group {
                data["groupInfo"] = json!({"groupId": self.room_id, "groupName": self.group_name});
            }
            add_mentions(&mut data, &self.mentions);
            let edit = json!({"targetSentTimestamp": target_ts, "dataMessage": data});
            if self.own {
                return Some(json!({
                    "sourceUuid": self.sender,
                    "source": self.sender,
                    "timestamp": self.ts_ms,
                    "syncMessage": {"sentMessage": {
                        "timestamp": self.ts_ms,
                        "destinationNumber": self.peer.clone().unwrap_or_default(),
                        "editMessage": edit,
                    }},
                }));
            }
            return Some(json!({
                "sourceUuid": self.sender,
                "source": self.sender,
                "sourceName": self.sender_name,
                "timestamp": self.ts_ms,
                "editMessage": edit,
            }));
        }

        let mut data = json!({
            "timestamp": self.ts_ms,
            "message": self.body,
            "expiresInSeconds": 0,
        });
        if self.group {
            data["groupInfo"] = json!({"groupId": self.room_id, "groupName": self.group_name});
        }
        add_mentions(&mut data, &self.mentions);
        if !self.attachments.is_empty() {
            data["attachments"] = Value::Array(
                self.attachments
                    .iter()
                    .map(|attachment| {
                        json!({
                            "id": attachment.id,
                            "contentType": attachment.content_type,
                            "filename": attachment.filename,
                            "size": attachment.size,
                            "width": 0,
                            "height": 0,
                        })
                    })
                    .collect(),
            );
        }

        if self.own {
            // Our own message, seen from another device: Corvus treats it like a
            // sent message and places it in the chat it was sent to.
            //
            // `sentMessage` carries the fields of the `dataMessage` itself, not a
            // nested `dataMessage`: that is the shape signal-cli sends and the
            // shape Corvus parses. A nested body would arrive with an empty text
            // and be dropped as "not a message".
            let mut sent = json!({
                "timestamp": self.ts_ms,
                "destinationNumber": self.peer.clone().unwrap_or_default(),
            });
            if let Some(fields) = data.as_object() {
                for (key, value) in fields {
                    sent[key] = value.clone();
                }
            }
            return Some(json!({
                "sourceUuid": self.sender,
                "source": self.sender,
                "timestamp": self.ts_ms,
                "syncMessage": {"sentMessage": sent},
            }));
        }

        Some(json!({
            "sourceUuid": self.sender,
            "source": self.sender,
            "sourceName": self.sender_name,
            "timestamp": self.ts_ms,
            "dataMessage": data,
        }))
    }
}

/// One reaction change, in the shape Corvus parses. `own` reactions use the
/// `syncMessage.sentMessage` form; reactions of others ride in a top-level
/// `dataMessage.reaction`. `emoji` is empty and `remove` is true when the
/// reaction was taken back.
#[derive(Debug, Default, Clone)]
pub struct Reaction {
    pub room_id: String,
    pub group: bool,
    pub group_name: String,
    /// The other person, for our own reaction in a direct room.
    pub peer: Option<String>,
    pub sender: String,
    pub sender_name: String,
    pub ts_ms: i64,
    pub emoji: String,
    pub remove: bool,
    pub target_ts: i64,
    pub target_author: String,
    pub own: bool,
}

impl Reaction {
    pub fn to_envelope(&self) -> Value {
        let reaction = json!({
            "emoji": if self.remove { "" } else { self.emoji.as_str() },
            "isRemove": self.remove,
            "targetAuthor": self.target_author.as_str(),
            "targetAuthorNumber": self.target_author.as_str(),
            "targetAuthorUuid": self.target_author.as_str(),
            "targetSentTimestamp": self.target_ts,
        });
        let mut data = json!({
            "timestamp": self.ts_ms,
            "reaction": reaction,
            "expiresInSeconds": 0,
        });
        if self.group {
            data["groupInfo"] = json!({"groupId": self.room_id, "groupName": self.group_name});
        }
        if self.own {
            data["destination"] = json!(if self.group {
                self.room_id.as_str()
            } else {
                self.peer.as_deref().unwrap_or("")
            });
            return json!({
                "source": self.sender,
                "sourceUuid": self.sender,
                "sourceName": "",
                "timestamp": self.ts_ms,
                "encrypted": false,
                "syncMessage": {"sentMessage": data},
            });
        }
        json!({
            "source": self.sender,
            "sourceUuid": self.sender,
            "sourceName": self.sender_name,
            "timestamp": self.ts_ms,
            "encrypted": false,
            "dataMessage": data,
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn direct() -> Incoming {
        Incoming {
            room_id: "!room:example.org".into(),
            group: false,
            group_name: String::new(),
            peer: None,
            sender: "@alice:example.org".into(),
            sender_name: "Alice".into(),
            ts_ms: 1_700_000_000_000,
            body: "hello".into(),
            attachments: Vec::new(),
            own: false,
            edit_of: None,
            mentions: Vec::new(),
        }
    }

    #[test]
    fn a_direct_message_has_no_group_and_keeps_the_sender() {
        let envelope = direct().to_envelope().expect("a message");
        assert_eq!(envelope["sourceUuid"], json!("@alice:example.org"));
        assert_eq!(envelope["sourceName"], json!("Alice"));
        assert_eq!(envelope["timestamp"], json!(1_700_000_000_000i64));
        assert_eq!(envelope["dataMessage"]["message"], json!("hello"));
        assert!(envelope["dataMessage"].get("groupInfo").is_none());
    }

    #[test]
    fn a_group_message_carries_the_room_id_and_its_name() {
        let mut message = direct();
        message.group = true;
        message.group_name = "Team".into();
        message.body = "hi all".into();
        let envelope = message.to_envelope().expect("a message");
        assert_eq!(
            envelope["dataMessage"]["groupInfo"]["groupId"],
            json!("!room:example.org")
        );
        assert_eq!(
            envelope["dataMessage"]["groupInfo"]["groupName"],
            json!("Team")
        );
    }

    #[test]
    fn an_attachment_only_message_is_kept() {
        let mut message = direct();
        message.body = String::new();
        message.attachments.push(Attachment {
            id: "mxc://example.org/abc".into(),
            content_type: "image/png".into(),
            filename: "cat.png".into(),
            size: 1234,
        });
        let envelope = message.to_envelope().expect("an image message");
        let attachment = &envelope["dataMessage"]["attachments"][0];
        assert_eq!(attachment["id"], json!("mxc://example.org/abc"));
        assert_eq!(attachment["contentType"], json!("image/png"));
        assert_eq!(attachment["size"], json!(1234));
    }

    #[test]
    fn an_empty_event_is_not_a_message() {
        let mut message = direct();
        message.body = "   ".into();
        assert!(message.to_envelope().is_none());
    }

    #[test]
    fn our_own_message_becomes_a_sent_message() {
        let mut message = direct();
        message.own = true;
        message.sender = "@me:example.org".into();
        message.peer = Some("@alice:example.org".into());
        let envelope = message.to_envelope().expect("a message");
        assert_eq!(
            envelope["syncMessage"]["sentMessage"]["destinationNumber"],
            json!("@alice:example.org")
        );
        // The body sits in the sentMessage itself, like in signal-cli's envelope.
        assert_eq!(
            envelope["syncMessage"]["sentMessage"]["message"],
            json!("hello")
        );
        assert_eq!(
            envelope["syncMessage"]["sentMessage"]["expiresInSeconds"],
            json!(0)
        );
        assert!(envelope["dataMessage"].is_null(), "not a plain dataMessage");
    }

    #[test]
    fn our_own_group_message_keeps_the_room() {
        let mut message = direct();
        message.own = true;
        message.group = true;
        let sent = &message.to_envelope().expect("a message")["syncMessage"]["sentMessage"];
        assert_eq!(sent["groupInfo"]["groupId"], json!("!room:example.org"));
    }

    #[test]
    fn an_incoming_edit_names_the_original_message() {
        let mut message = direct();
        message.body = "new text".into();
        message.edit_of = Some(1_700_000_000_000);
        let envelope = message.to_envelope().expect("an edit");
        assert_eq!(
            envelope["editMessage"]["targetSentTimestamp"],
            json!(1_700_000_000_000i64)
        );
        assert_eq!(
            envelope["editMessage"]["dataMessage"]["message"],
            json!("new text")
        );
        assert_eq!(
            envelope["editMessage"]["dataMessage"]["timestamp"],
            json!(1_700_000_000_000i64)
        );
        assert_eq!(envelope["sourceUuid"], json!("@alice:example.org"));
        assert!(envelope.get("dataMessage").is_none());
    }

    #[test]
    fn mention_metadata_is_written_into_the_data_message() {
        let mut message = direct();
        message.body = "@Alice hi".into();
        message.mentions.push(MentionRange {
            start: 0,
            length: 6,
            user_id: "@alice:example.org".into(),
        });
        let envelope = message.to_envelope().expect("a mention");
        assert_eq!(
            envelope["dataMessage"]["mentions"],
            json!([{"start": 0, "length": 6, "uuid": "@alice:example.org"}])
        );
    }

    #[test]
    fn our_own_edit_becomes_an_edit_of_a_sent_message() {
        let mut message = direct();
        message.body = "new text".into();
        message.own = true;
        message.peer = Some("@bob:example.org".into());
        message.edit_of = Some(1_700_000_000_000);
        let sent = &message.to_envelope().expect("an edit")["syncMessage"]["sentMessage"];
        assert_eq!(sent["destinationNumber"], json!("@bob:example.org"));
        assert_eq!(
            sent["editMessage"]["targetSentTimestamp"],
            json!(1_700_000_000_000i64)
        );
        assert_eq!(
            sent["editMessage"]["dataMessage"]["message"],
            json!("new text")
        );
    }

    #[test]
    fn a_reaction_targets_the_author_and_timestamp() {
        let reaction = Reaction {
            room_id: "!room:example.org".into(),
            group: true,
            group_name: "Team".into(),
            peer: None,
            sender: "@alice:example.org".into(),
            sender_name: "Alice".into(),
            ts_ms: 1_700_000_000_900,
            emoji: "👍".into(),
            remove: false,
            target_ts: 1_700_000_000_500,
            target_author: "@bob:example.org".into(),
            own: false,
        };
        let envelope = reaction.to_envelope();
        assert_eq!(envelope["source"], json!("@alice:example.org"));
        assert_eq!(envelope["sourceName"], json!("Alice"));
        assert_eq!(envelope["dataMessage"]["reaction"]["emoji"], json!("👍"));
        assert_eq!(
            envelope["dataMessage"]["reaction"]["isRemove"],
            json!(false)
        );
        assert_eq!(
            envelope["dataMessage"]["reaction"]["targetAuthor"],
            json!("@bob:example.org")
        );
        assert_eq!(
            envelope["dataMessage"]["reaction"]["targetSentTimestamp"],
            json!(1_700_000_000_500i64)
        );
        assert_eq!(
            envelope["dataMessage"]["groupInfo"]["groupId"],
            json!("!room:example.org")
        );
        assert!(envelope.get("syncMessage").is_none());
    }

    #[test]
    fn our_own_reaction_is_a_sent_message_and_a_removal_clears_it() {
        let mut reaction = Reaction {
            room_id: "!room:example.org".into(),
            peer: Some("@bob:example.org".into()),
            sender: "@me:example.org".into(),
            ts_ms: 1_700_000_000_900,
            emoji: "❤️".into(),
            target_ts: 1_700_000_000_500,
            target_author: "@bob:example.org".into(),
            own: true,
            ..Reaction::default()
        };
        let envelope = reaction.to_envelope();
        let sent = &envelope["syncMessage"]["sentMessage"];
        assert_eq!(sent["destination"], json!("@bob:example.org"));
        assert_eq!(sent["reaction"]["emoji"], json!("❤️"));
        assert!(envelope.get("dataMessage").is_none());

        reaction.remove = true;
        let envelope = reaction.to_envelope();
        let sent = &envelope["syncMessage"]["sentMessage"];
        assert_eq!(sent["reaction"]["emoji"], json!(""));
        assert_eq!(sent["reaction"]["isRemove"], json!(true));
    }

    #[test]
    fn our_own_group_reaction_carries_the_room_as_destination() {
        let reaction = Reaction {
            room_id: "!room:example.org".into(),
            group: true,
            group_name: "Team".into(),
            sender: "@me:example.org".into(),
            ts_ms: 1_700_000_000_900,
            emoji: "👍".into(),
            target_ts: 1_700_000_000_500,
            target_author: "@bob:example.org".into(),
            own: true,
            ..Reaction::default()
        };
        let sent = &reaction.to_envelope()["syncMessage"]["sentMessage"];
        assert_eq!(sent["destination"], json!("!room:example.org"));
        assert_eq!(sent["groupInfo"]["groupId"], json!("!room:example.org"));
    }
}
