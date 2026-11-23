//! The text of an archived turn as a reader of memory needs it (§11c.3).
//!
//! A task's archive holds its events: state changes, tool calls and their
//! results, and the agent's text. What the caller asked is the task's input,
//! which the events do not carry. [`turn_text`] puts the two together as the
//! lines of a conversation: what was asked, which tools ran and what came
//! back, what was answered.
//!
//! Nothing is left out. What was asked and what was answered are whole. A
//! tool call's arguments and result are most of a transcript's bytes, so the
//! conversation shows a short form of each and [`TurnText::tools`] holds every
//! one in full, for a file beside the conversation that the reader opens when
//! the short form leaves a doubt. An opening a turn's input shares with the
//! turn before it (an application's standing preamble) is shown once.

use std::collections::BTreeMap;

use serde_json::{Map, Value, json};

/// Most characters of a tool call's arguments, result or error that the
/// conversation shows; the tools file holds the rest.
const MAX_TOOL_CHARS: usize = 300;
/// The shortest shared opening worth leaving out of the later turn.
const MIN_SHARED_OPENING: usize = 200;
/// What stands in for an opening the turn before already showed.
const SAME_OPENING: &str = "[same opening as the turn before]\n";

/// One turn as a reader of memory sees it.
#[derive(Debug, PartialEq, Eq)]
pub(crate) struct TurnText {
    /// The turn as lines of a conversation.
    pub text: String,
    /// Every tool call of the turn in full, one JSON line each: `{turn, n,
    /// name, args, ok?, summary?, result?}`. Empty when the turn called no
    /// tool.
    pub tools: String,
}

/// What a turn asked: the input's `prompt`, or the whole input when it has
/// none.
pub(crate) fn asked(input: &Value) -> String {
    match input.get("prompt").and_then(Value::as_str) {
        Some(prompt) => prompt.to_owned(),
        None => input.to_string(),
    }
}

/// `asked` without the opening it shares, as whole lines, with `previous`,
/// the turn before it in the same conversation. A shared opening shorter
/// than [`MIN_SHARED_OPENING`] bytes is kept.
pub(crate) fn without_shared_opening(previous: &str, asked: &str) -> String {
    let mut shared = 0;
    for (ours, theirs) in asked
        .split_inclusive('\n')
        .zip(previous.split_inclusive('\n'))
    {
        if ours != theirs || !ours.ends_with('\n') {
            break;
        }
        shared += ours.len();
    }
    if shared < MIN_SHARED_OPENING {
        asked.to_owned()
    } else {
        format!("{SAME_OPENING}{}", &asked[shared..])
    }
}

/// One turn as lines: `user: …` (or `input (<by>): …` when a machine started
/// it), then `tool N: …`, `tool N result: …` or `tool N error: …`, and
/// `assistant: …`, in the order they happened.
///
/// `by` is the principal that started the turn, `asked` what it asked,
/// `events` the turn's archived `events.jsonl` and `turn` its number in the
/// conversation. A tool call is numbered from 1 within the turn, and
/// [`TurnText::tools`] holds one line per call with both numbers. When the
/// turn called a tool, the last line names `tools_file`, where the caller
/// puts the `tools` of every turn of the conversation. A line that is not an
/// event, and an event of a kind not named above, is skipped.
pub(crate) fn turn_text(
    by: &str,
    asked: &str,
    events: &str,
    turn: usize,
    tools_file: &str,
) -> TurnText {
    let mut text = String::new();
    if by.starts_with("user:") {
        text.push_str("user: ");
    } else {
        text.push_str(&format!("input ({by}): "));
    }
    text.push_str(asked);
    text.push('\n');
    // Call id -> its index in `calls`, so a result finds its call.
    let mut by_id: BTreeMap<String, usize> = BTreeMap::new();
    let mut calls: Vec<Map<String, Value>> = Vec::new();
    for line in events.lines() {
        let Ok(event) = serde_json::from_str::<Value>(line) else {
            continue;
        };
        let Some(data) = event.get("data").and_then(Value::as_object) else {
            continue;
        };
        match data.get("type").and_then(Value::as_str) {
            Some("text") => {
                if let Some(said) = data.get("text").and_then(Value::as_str)
                    && !said.trim().is_empty()
                {
                    text.push_str("assistant: ");
                    text.push_str(said.trim_end());
                    text.push('\n');
                }
            }
            Some("tool_call") => {
                let n = calls.len() + 1;
                let name = data.get("name").and_then(Value::as_str).unwrap_or("tool");
                let args = data.get("args").cloned().unwrap_or(Value::Null);
                text.push_str(&format!(
                    "tool {n}: {name} {}\n",
                    cut(&args.to_string(), MAX_TOOL_CHARS)
                ));
                if let Some(id) = data.get("id").and_then(Value::as_str) {
                    by_id.insert(id.to_owned(), calls.len());
                }
                let mut call = Map::new();
                call.insert("turn".to_owned(), json!(turn));
                call.insert("n".to_owned(), json!(n));
                call.insert("name".to_owned(), json!(name));
                call.insert("args".to_owned(), args);
                calls.push(call);
            }
            Some("tool_result") => {
                // A result without an id answers the newest call.
                let index = data
                    .get("id")
                    .and_then(Value::as_str)
                    .and_then(|id| by_id.get(id).copied())
                    .or(calls.len().checked_sub(1));
                let Some(index) = index else { continue };
                let ok = data.get("ok").and_then(Value::as_bool) != Some(false);
                let shown = match data.get("summary").and_then(Value::as_str) {
                    Some(summary) => summary.to_owned(),
                    None => data.get("result").map(Value::to_string).unwrap_or_default(),
                };
                let label = if ok { "result" } else { "error" };
                text.push_str(&format!(
                    "tool {} {label}: {}\n",
                    index + 1,
                    cut(shown.trim_end(), MAX_TOOL_CHARS)
                ));
                for (key, value) in data {
                    if !matches!(key.as_str(), "type" | "id") {
                        calls[index].insert(key.clone(), value.clone());
                    }
                }
            }
            _ => {}
        }
    }
    let mut tools = String::new();
    if !calls.is_empty() {
        text.push_str(&format!(
            "tools of this turn in full, one line each (\"turn\": {turn}): {tools_file}\n"
        ));
        for call in calls {
            tools.push_str(&Value::Object(call).to_string());
            tools.push('\n');
        }
    }
    TurnText { text, tools }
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
    use super::*;

    fn event(data: Value) -> String {
        json!({ "type": "daimyo.task.event.v1", "data": data }).to_string()
    }

    #[test]
    fn a_turn_reads_as_what_was_asked_what_ran_and_what_was_answered() {
        let events = [
            json!({ "type": "daimyo.task.state.v1", "data": { "state": "running" } }).to_string(),
            event(
                json!({ "type": "tool_call", "id": "a", "name": "read", "args": { "path": "a.md" } }),
            ),
            event(json!({ "type": "tool_call", "id": "b", "name": "write", "args": {} })),
            // Results arrive out of order and find their call by id.
            event(
                json!({ "type": "tool_result", "id": "b", "ok": false, "summary": "error: path is required" }),
            ),
            event(json!({
                "type": "tool_result", "id": "a", "ok": true, "summary": "a long file",
                "result": [{ "text": "a long file, all of it" }]
            })),
            event(json!({ "type": "text", "text": "The dentist visit is on the 4th.\n" })),
            "not json".to_owned(),
        ]
        .join("\n");
        let turn = turn_text(
            "user:alice",
            &asked(&json!({ "prompt": "No, the dentist is on the 4th, not the 3rd." })),
            &events,
            3,
            "c.tools.jsonl",
        );
        assert_eq!(
            turn.text,
            "user: No, the dentist is on the 4th, not the 3rd.\n\
             tool 1: read {\"path\":\"a.md\"}\n\
             tool 2: write {}\n\
             tool 2 error: error: path is required\n\
             tool 1 result: a long file\n\
             assistant: The dentist visit is on the 4th.\n\
             tools of this turn in full, one line each (\"turn\": 3): c.tools.jsonl\n"
        );
        let tools: Vec<Value> = turn
            .tools
            .lines()
            .map(|line| serde_json::from_str(line).expect("a JSON line"))
            .collect();
        assert_eq!(
            tools,
            vec![
                json!({
                    "turn": 3, "n": 1, "name": "read", "args": { "path": "a.md" }, "ok": true,
                    "summary": "a long file", "result": [{ "text": "a long file, all of it" }]
                }),
                json!({
                    "turn": 3, "n": 2, "name": "write", "args": {}, "ok": false,
                    "summary": "error: path is required"
                }),
            ]
        );
    }

    #[test]
    fn a_turn_a_machine_started_names_who_and_shows_the_whole_input() {
        let turn = turn_text(
            "schedule:qa/agent/feed/nightly",
            &asked(&json!({ "scheduledAt": "2026-11-23T04:00:00Z" })),
            "",
            1,
            "unused",
        );
        assert_eq!(
            turn.text,
            "input (schedule:qa/agent/feed/nightly): {\"scheduledAt\":\"2026-11-23T04:00:00Z\"}\n"
        );
        assert_eq!(turn.tools, "");
    }

    #[test]
    fn what_was_asked_and_answered_is_whole_and_tool_bytes_are_kept_beside_it() {
        let long = "é".repeat(40_000);
        let events = [
            event(
                json!({ "type": "tool_call", "id": "a", "name": "write", "args": { "content": long } }),
            ),
            event(json!({ "type": "text", "text": long })),
        ]
        .join("\n");
        let turn = turn_text("user:alice", &long, &events, 1, "t.jsonl");
        let lines: Vec<&str> = turn.text.lines().collect();
        assert_eq!(lines[0], format!("user: {long}"));
        assert!(lines[1].ends_with('…'), "the call is shortened");
        assert!(lines[1].chars().count() < 330, "{}", lines[1].len());
        assert_eq!(lines[2], format!("assistant: {long}"));
        let call: Value = serde_json::from_str(turn.tools.trim_end()).expect("a JSON line");
        assert_eq!(call["args"]["content"], json!(long));
    }

    #[test]
    fn an_opening_shared_with_the_turn_before_is_shown_once() {
        let preamble = format!("{}\n", "Skills you saved: a, b, c. ".repeat(12));
        let first = format!("{preamble}What is my pet's name?");
        let second = format!("{preamble}And my gym?");
        assert_eq!(
            without_shared_opening(&first, &second),
            "[same opening as the turn before]\nAnd my gym?"
        );
        // A short shared opening, or none, is left alone.
        assert_eq!(
            without_shared_opening("Hi\nthere", "Hi\nagain"),
            "Hi\nagain"
        );
        assert_eq!(without_shared_opening(&first, "Thanks."), "Thanks.");
        // A last line the two share is part of the question, not the opening.
        assert_eq!(
            without_shared_opening(&first, &first),
            SAME_OPENING.to_owned() + "What is my pet's name?"
        );
    }
}
