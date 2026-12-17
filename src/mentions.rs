//! Converting between Corvus' mention ranges and Matrix mentions.
//!
//! Corvus sends mentions as `"start:length:ID"` strings where `start` and
//! `length` are UTF-16 code units in the plain text and the `@` is not part of
//! the range. Matrix needs a fallback `body` with `@name`, an HTML `formatted_body`
//! linking to `https://matrix.to/#/<user id>` and the mentioned user ids in
//! `m.mentions`. The reverse direction maps Matrix mentions back to the ranges
//! Corvus renders.

/// A mention range in a message body, in UTF-16 code units.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MentionRange {
    pub start: usize,
    pub length: usize,
    pub user_id: String,
}

/// One outgoing message with mentions, ready for a Matrix event.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OutgoingMentions {
    pub body: String,
    pub formatted_body: String,
    pub user_ids: Vec<String>,
}

/// Parses Corvus' `"start:length:ID"` mention parameters.
fn parse_specs(items: &[String]) -> Result<Vec<MentionRange>, String> {
    let mut specs = Vec::new();
    for item in items {
        let mut parts = item.splitn(3, ':');
        let (Some(start), Some(length), Some(id)) = (parts.next(), parts.next(), parts.next())
        else {
            return Err(format!("invalid mention '{item}'"));
        };
        let start: usize = start
            .parse()
            .map_err(|_| format!("invalid mention '{item}'"))?;
        let length: usize = length
            .parse()
            .map_err(|_| format!("invalid mention '{item}'"))?;
        if length == 0 || id.is_empty() {
            return Err(format!("invalid mention '{item}'"));
        }
        specs.push(MentionRange {
            start,
            length,
            user_id: id.to_owned(),
        });
    }
    Ok(specs)
}

/// UTF-16 code-unit length of `text`.
fn utf16_len(text: &str) -> usize {
    text.encode_utf16().count()
}

/// Byte offset for a UTF-16 offset; refuses offsets that split a surrogate pair.
fn byte_offset(text: &str, want: usize) -> Result<usize, String> {
    let mut units = 0usize;
    for (index, ch) in text.char_indices() {
        if units == want {
            return Ok(index);
        }
        if units > want {
            return Err(format!("mention offset {want} splits a character"));
        }
        units += ch.len_utf16();
    }
    if units == want {
        return Ok(text.len());
    }
    Err(format!("mention offset {want} is outside the message"))
}

fn escape_html(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    for ch in text.chars() {
        match ch {
            '&' => out.push_str("&amp;"),
            '<' => out.push_str("&lt;"),
            '>' => out.push_str("&gt;"),
            '"' => out.push_str("&quot;"),
            '\'' => out.push_str("&#39;"),
            _ => out.push(ch),
        }
    }
    out
}

fn unescape_html(text: &str) -> String {
    text.replace("&lt;", "<")
        .replace("&gt;", ">")
        .replace("&quot;", "\"")
        .replace("&#39;", "'")
        .replace("&amp;", "&")
}

fn percent_decode(text: &str) -> String {
    let bytes = text.as_bytes();
    let mut out = Vec::with_capacity(bytes.len());
    let mut i = 0;
    while i < bytes.len() {
        if bytes[i] == b'%' && i + 2 < bytes.len() {
            let hex = std::str::from_utf8(&bytes[i + 1..i + 3]).ok();
            if let Some(value) = hex.and_then(|h| u8::from_str_radix(h, 16).ok()) {
                out.push(value);
                i += 3;
                continue;
            }
        }
        out.push(bytes[i]);
        i += 1;
    }
    String::from_utf8_lossy(&out).into_owned()
}

/// Builds the plain body, HTML body and mentioned user ids for an outgoing
/// message. Returns `None` when the message has no mentions.
pub fn outgoing(text: &str, specs: &[String]) -> Result<Option<OutgoingMentions>, String> {
    if specs.is_empty() {
        return Ok(None);
    }
    let mut ranges = parse_specs(specs)?;
    ranges.sort_by_key(|range| range.start);

    let total_units = utf16_len(text);
    let mut bounds = Vec::with_capacity(ranges.len());
    let mut previous_end = 0usize;
    for range in &ranges {
        let end = range
            .start
            .checked_add(range.length)
            .ok_or("mention range overflows")?;
        if range.start < previous_end {
            return Err("mention ranges overlap".into());
        }
        if end > total_units {
            return Err("mention range is outside the message".into());
        }
        let from = byte_offset(text, range.start)?;
        let to = byte_offset(text, end)?;
        bounds.push((from, to));
        previous_end = end;
    }

    let mut body = String::with_capacity(text.len() + ranges.len());
    let mut formatted_body = String::with_capacity(text.len() + ranges.len() * 80);
    let mut user_ids: Vec<String> = Vec::new();
    let mut cursor = 0usize;
    for (range, (from, to)) in ranges.iter().zip(bounds.iter().copied()) {
        let name = &text[from..to];
        let label = if name.starts_with('@') {
            name.to_owned()
        } else {
            format!("@{name}")
        };
        body.push_str(&text[cursor..from]);
        body.push_str(&label);
        formatted_body.push_str(&escape_html(&text[cursor..from]));
        let href = format!("https://matrix.to/#/{}", range.user_id);
        formatted_body.push_str(&format!(
            "<a href=\"{}\">{}</a>",
            escape_html(&href),
            escape_html(&label)
        ));
        if !user_ids.contains(&range.user_id) {
            user_ids.push(range.user_id.clone());
        }
        cursor = to;
    }
    body.push_str(&text[cursor..]);
    formatted_body.push_str(&escape_html(&text[cursor..]));

    Ok(Some(OutgoingMentions {
        body,
        formatted_body,
        user_ids,
    }))
}

/// A Matrix mention anchor: the linked user id and the visible text.
fn parse_anchor(fragment: &str) -> Option<(String, String)> {
    let lower = fragment.to_ascii_lowercase();
    let href_at = lower.find("href=")? + 5;
    let quote = fragment[href_at..].chars().next()?;
    if quote != '"' && quote != '\'' {
        return None;
    }
    let start = href_at + quote.len_utf8();
    let rest = &fragment[start..];
    let end = rest.find(quote)?;
    let href = unescape_html(rest[..end].trim());
    let target = href
        .split("matrix.to/#/")
        .nth(1)?
        .split(['?', '#'])
        .next()
        .unwrap_or_default();
    let user_id = percent_decode(target);
    if !user_id.starts_with('@') || !user_id.contains(':') {
        return None;
    }
    let inner_start = fragment.find('>')? + 1;
    let inner_end = lower.rfind("</a>")?;
    if inner_end < inner_start {
        return None;
    }
    let inner = strip_tags(&fragment[inner_start..inner_end]);
    Some((user_id, unescape_html(inner.trim())))
}

fn strip_tags(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut in_tag = false;
    for ch in text.chars() {
        match ch {
            '<' => in_tag = true,
            '>' => in_tag = false,
            _ if !in_tag => out.push(ch),
            _ => {}
        }
    }
    out
}

/// Extracts all `<a href="https://matrix.to/#/@user:server">...</a>` anchors.
fn anchors(formatted_body: &str) -> Vec<(String, String)> {
    let lower = formatted_body.to_ascii_lowercase();
    let mut out = Vec::new();
    let mut cursor = 0usize;
    while let Some(rel) = lower[cursor..].find("<a") {
        let start = cursor + rel;
        let Some(end_rel) = lower[start..].find("</a>") else {
            break;
        };
        let end = start + end_rel + 4;
        if let Some(anchor) = parse_anchor(&formatted_body[start..end]) {
            out.push(anchor);
        }
        cursor = end;
    }
    out
}

fn find_range(body: &str, from_byte: usize, needle: &str) -> Option<(usize, usize)> {
    if needle.is_empty() {
        return None;
    }
    let relative = body.get(from_byte..)?.find(needle)?;
    let byte_start = from_byte + relative;
    let start = utf16_len(&body[..byte_start]);
    Some((start, byte_start + needle.len()))
}

/// Maps Matrix mentions back to Corvus ranges in the plain `body`.
///
/// The HTML anchors name the mentioned users and the visible mention text;
/// each is located in the plain body. Mentioned users that have no usable
/// anchor fall back to searching for `@localpart` or the full user id.
pub fn incoming(
    body: &str,
    formatted_body: Option<&str>,
    mentioned_users: &[String],
) -> Vec<MentionRange> {
    let mut ranges: Vec<MentionRange> = Vec::new();
    let mut search_from = 0usize;
    let mut matched_users: Vec<String> = Vec::new();
    if let Some(formatted) = formatted_body {
        for (user_id, label) in anchors(formatted) {
            if !mentioned_users.is_empty() && !mentioned_users.contains(&user_id) {
                continue;
            }
            let candidates = if label.starts_with('@') {
                vec![label.clone(), label.trim_start_matches('@').to_owned()]
            } else {
                vec![format!("@{label}"), label.clone()]
            };
            for candidate in candidates {
                if let Some((start, next)) = find_range(body, search_from, &candidate) {
                    ranges.push(MentionRange {
                        start,
                        length: utf16_len(&candidate),
                        user_id: user_id.clone(),
                    });
                    matched_users.push(user_id.clone());
                    search_from = next;
                    break;
                }
            }
        }
    }
    for user_id in mentioned_users {
        if matched_users.contains(user_id) {
            continue;
        }
        let localpart = user_id
            .split(':')
            .next()
            .unwrap_or(user_id)
            .trim_start_matches('@');
        let candidates = [
            format!("@{user_id}"),
            user_id.clone(),
            format!("@{localpart}"),
        ];
        for candidate in candidates {
            if let Some((start, next)) = find_range(body, search_from, &candidate) {
                ranges.push(MentionRange {
                    start,
                    length: utf16_len(&candidate),
                    user_id: user_id.clone(),
                });
                matched_users.push(user_id.clone());
                search_from = next;
                break;
            }
        }
    }
    ranges.sort_by_key(|range| range.start);
    ranges
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn outgoing_builds_plain_html_and_mentions() {
        let specs = vec!["0:5:@alice:example.org".to_owned()];
        let built = outgoing("Alice hello <all>", &specs).unwrap().unwrap();
        assert_eq!(built.body, "@Alice hello <all>");
        assert!(built
            .formatted_body
            .contains("<a href=\"https://matrix.to/#/@alice:example.org\">@Alice</a>"));
        assert!(built.formatted_body.contains("hello &lt;all&gt;"));
        assert_eq!(built.user_ids, vec!["@alice:example.org"]);
    }

    #[test]
    fn outgoing_accepts_utf16_offsets_before_an_emoji() {
        let specs = vec!["6:3:@bob:example.org".to_owned()];
        let built = outgoing("😀 hi Bob!", &specs).unwrap().unwrap();
        assert_eq!(built.body, "😀 hi @Bob!");
    }

    #[test]
    fn outgoing_rejects_overlapping_mentions() {
        let specs = vec![
            "0:4:@alice:example.org".to_owned(),
            "2:4:@bob:example.org".to_owned(),
        ];
        assert!(outgoing("Alice Bob", &specs).is_err());
    }

    #[test]
    fn incoming_maps_html_anchors_to_ranges() {
        let formatted = "<a href=\"https://matrix.to/#/@alice:example.org\">@Alice</a> hi";
        let ranges = incoming("@Alice hi", Some(formatted), &["@alice:example.org".into()]);
        assert_eq!(
            ranges,
            vec![MentionRange {
                start: 0,
                length: 6,
                user_id: "@alice:example.org".into()
            }]
        );
    }

    #[test]
    fn incoming_handles_plain_anchor_text_without_at() {
        let formatted = "<a href=\"https://matrix.to/#/@bob:example.org\">Bob</a>!";
        let ranges = incoming("Hi @Bob!", Some(formatted), &["@bob:example.org".into()]);
        assert_eq!(
            ranges,
            vec![MentionRange {
                start: 3,
                length: 4,
                user_id: "@bob:example.org".into()
            }]
        );
    }

    #[test]
    fn incoming_falls_back_to_localpart_without_formatted_body() {
        let ranges = incoming(
            "hi @alice:example.org",
            None,
            &["@alice:example.org".into()],
        );
        assert_eq!(ranges.len(), 1);
        assert_eq!(ranges[0].user_id, "@alice:example.org");
    }

    #[test]
    fn incoming_ignores_links_to_users_not_in_mentions() {
        let formatted = "<a href=\"https://matrix.to/#/@alice:example.org\">@Alice</a>";
        let ranges = incoming("@Alice", Some(formatted), &["@bob:example.org".into()]);
        assert!(ranges.is_empty());
    }
}
