//! The text of an archived turn as a reader of memory needs it (§11c.3).
//!
//! A task's archive holds its events: state changes, tool calls and their
//! results, and the agent's text. What the caller asked is the task's input,
//! which the events do not carry. [`turn_text`] puts the two together as the
//! lines of a conversation: what was asked, which tools ran, what was
//! answered. Tool results are left out: they are most of a transcript's bytes
//! and the answer says what came of them. A failed call keeps its error.

use serde_json::Value;

/// Most characters of a turn's input that are kept.
const MAX_INPUT_CHARS: usize = 16_000;
/// Most characters of one tool call's arguments or error that are kept.
const MAX_TOOL_CHARS: usize = 300;

/// One turn as lines: `user: …` (or `input (<by>): …` when a machine started
/// it), then `tool: …` and `assistant: …` in the order they happened.
///
/// `by` is the principal that started the turn, `input` the task's input and
/// `events` its archived `events.jsonl`. A line that is not an event, and an
/// event of a kind not named above, is skipped.
pub(crate) fn turn_text(by: &str, input: &Value, events: &str) -> String {
    let mut out = String::new();
    let asked = match input.get("prompt").and_then(Value::as_str) {
        Some(prompt) => prompt.to_owned(),
        None => input.to_string(),
    };
    if by.starts_with("user:") {
        out.push_str("user: ");
    } else {
        out.push_str(&format!("input ({by}): "));
    }
    out.push_str(&cut(&asked, MAX_INPUT_CHARS));
    out.push('\n');
    for line in events.lines() {
        let Ok(event) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        let Some(data) = event.get("data") else {
            continue;
        };
        match data.get("type").and_then(Value::as_str) {
            Some("text") => {
                if let Some(text) = data.get("text").and_then(Value::as_str)
                    && !text.trim().is_empty()
                {
                    out.push_str("assistant: ");
                    out.push_str(text.trim_end());
                    out.push('\n');
                }
            }
            Some("tool_call") => {
                let name = data.get("name").and_then(Value::as_str).unwrap_or("tool");
                let args = data.get("args").map(Value::to_string).unwrap_or_default();
                out.push_str(&format!("tool: {name} {}\n", cut(&args, MAX_TOOL_CHARS)));
            }
            Some("tool_result") if data.get("ok").and_then(Value::as_bool) == Some(false) => {
                let error = match data.get("summary").and_then(Value::as_str) {
                    Some(summary) => summary.to_owned(),
                    None => data.get("result").map(Value::to_string).unwrap_or_default(),
                };
                out.push_str(&format!("tool error: {}\n", cut(&error, MAX_TOOL_CHARS)));
            }
            _ => {}
        }
    }
    out
}

/// The last `max` bytes of `text`, starting on a line when one starts in
/// range, and whether anything was dropped. A conversation that is too long
/// keeps its newest part.
pub(crate) fn keep_tail(text: &str, max: usize) -> (&str, bool) {
    if text.len() <= max {
        return (text, false);
    }
    let mut start = text.len() - max;
    while !text.is_char_boundary(start) {
        start += 1;
    }
    let tail = &text[start..];
    match tail.find('\n') {
        Some(line) if line + 1 < tail.len() => (&tail[line + 1..], true),
        _ => (tail, true),
    }
}

/// `text` cut to `max` characters, with a mark when it was cut.
fn cut(text: &str, max: usize) -> String {
    match text.char_indices().nth(max) {
        Some((end, _)) => format!("{}…", &text[..end]),
        None => text.to_owned(),
    }
}

#[cfg(test)]
mod tests {
    use serde_json::json;

    use super::*;

    fn event(data: Value) -> String {
        json!({ "type": "daimyo.task.event.v1", "data": data }).to_string()
    }

    #[test]
    fn a_turn_reads_as_what_was_asked_what_ran_and_what_was_answered() {
        let events = [
            json!({ "type": "daimyo.task.state.v1", "data": { "state": "running" } }).to_string(),
            event(json!({ "type": "tool_call", "name": "read", "args": { "path": "a.md" } })),
            event(
                json!({ "type": "tool_result", "ok": true, "result": [{ "text": "a long file" }] }),
            ),
            event(json!({ "type": "tool_call", "name": "write", "args": {} })),
            event(
                json!({ "type": "tool_result", "ok": false, "summary": "error: path is required" }),
            ),
            event(json!({ "type": "text", "text": "The dentist visit is on the 4th.\n" })),
            "not json".to_owned(),
        ]
        .join("\n");
        let text = turn_text(
            "user:alice",
            &json!({ "prompt": "No, the dentist is on the 4th, not the 3rd." }),
            &events,
        );
        assert_eq!(
            text,
            "user: No, the dentist is on the 4th, not the 3rd.\n\
             tool: read {\"path\":\"a.md\"}\n\
             tool: write {}\n\
             tool error: error: path is required\n\
             assistant: The dentist visit is on the 4th.\n"
        );
    }

    #[test]
    fn a_turn_a_machine_started_names_who_and_shows_the_whole_input() {
        let text = turn_text(
            "schedule:qa/agent/feed/nightly",
            &json!({ "scheduledAt": "2026-11-23T04:00:00Z" }),
            "",
        );
        assert_eq!(
            text,
            "input (schedule:qa/agent/feed/nightly): {\"scheduledAt\":\"2026-11-23T04:00:00Z\"}\n"
        );
    }

    #[test]
    fn long_arguments_are_cut_and_marked() {
        let events = event(
            json!({ "type": "tool_call", "name": "write", "args": { "content": "é".repeat(1000) } }),
        );
        let text = turn_text("user:alice", &json!({ "prompt": "save it" }), &events);
        let line = text.lines().nth(1).expect("the tool line");
        assert!(line.ends_with('…'), "{line}");
        assert!(line.chars().count() < 330, "{line}");
    }

    #[test]
    fn a_long_conversation_keeps_its_newest_lines() {
        let text = "first line\nsecond line\nthird line\n";
        assert_eq!(keep_tail(text, 100), (text, false));
        assert_eq!(keep_tail(text, 16), ("third line\n", true));
    }
}
