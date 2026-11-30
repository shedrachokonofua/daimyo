//! The built-in `ask_user` tool (Needs you, §1).
//!
//! `ask_user` is served by the built-in `daimyo` MCP server next to
//! `memory_search` and embedded natively by `daimyo-molecule`. It owns the
//! contract the model sees: the schema, argument limits, reply text,
//! canonical `AskDetails` extraction, and "one ask per turn".

use std::collections::HashSet;
use std::sync::{LazyLock, Mutex};
use std::time::Duration;

use daimyo_types::workload::Workload;
use serde_json::{Map, Value, json};

use crate::api::{self, ApiEndpoint};

/// The tool's name on the built-in `daimyo` server.
pub const TOOL: &str = "ask_user";

/// The reply to a recorded ask. The runner recognizes a successful ask by
/// this exact text.
pub const REPLY: &str =
    "Recorded. End your turn now; the user's answer arrives as the next message.";

/// The reply to a second ask in the same turn.
pub const REFUSED: &str = "already asked this turn";

const MAX_QUESTION_CHARS: usize = 500;
const MIN_CHOICES: usize = 2;
const MAX_CHOICES: usize = 5;
const MAX_CHOICE_CHARS: usize = 60;
const MAX_CONTEXT_CHARS: usize = 1000;

/// How long the turn lookup may take before the ask is answered as failed.
const TURN_LOOKUP_TIMEOUT: Duration = Duration::from_secs(10);

/// The `tools/list` entry of `ask_user`.
pub fn tool() -> Value {
    json!({
        "name": TOOL,
        "description": "Ends this turn by asking the person you work for a question. Call it only when you cannot usefully continue without them: the request is ambiguous, you must choose between accounts or options, information is missing, or you need confirmation before something irreversible. Never use it for offers, follow-up suggestions, or \"want me to...?\". One ask per turn. Once it answers `Recorded`, end your turn immediately; the answer arrives as the next message. Set `on_behalf_of` to the agent's name when you relay a question from an agent you delegated to.",
        "inputSchema": {
            "type": "object",
            "properties": {
                "question": { "type": "string", "minLength": 1, "maxLength": MAX_QUESTION_CHARS, "description": "The question, in one or two sentences." },
                "choices": {
                    "type": ["array", "null"],
                    "items": { "type": "string", "maxLength": MAX_CHOICE_CHARS },
                    "minItems": MIN_CHOICES,
                    "maxItems": MAX_CHOICES,
                    "description": "Answers the person can pick, when the question has a short list of them.",
                },
                "context": { "type": ["string", "null"], "maxLength": MAX_CONTEXT_CHARS, "description": "Why you are stuck." },
                "on_behalf_of": { "type": ["string", "null"], "description": "The delegated agent whose question this is, when you relay it." },
            },
            "required": ["question"],
            "additionalProperties": true,
        },
    })
}

/// Checks `arguments` against the schema. `null` is an absent optional
/// argument; lengths count Unicode characters.
pub fn validate(arguments: Option<&Value>) -> Result<(), String> {
    let Some(arguments) = arguments.and_then(Value::as_object) else {
        return Err(format!("'{TOOL}' needs an arguments object"));
    };
    let question = arguments
        .get("question")
        .and_then(Value::as_str)
        .ok_or_else(|| format!("'{TOOL}' needs a string 'question' argument"))?;
    let length = question.chars().count();
    if !(1..=MAX_QUESTION_CHARS).contains(&length) {
        return Err(format!(
            "'question' must be 1-{MAX_QUESTION_CHARS} characters, got {length}"
        ));
    }
    if let Some(choices) = given(arguments, "choices") {
        let Some(choices) = choices.as_array() else {
            return Err("'choices' must be an array of strings".to_owned());
        };
        if !(MIN_CHOICES..=MAX_CHOICES).contains(&choices.len()) {
            return Err(format!(
                "'choices' needs {MIN_CHOICES}-{MAX_CHOICES} entries, got {}",
                choices.len()
            ));
        }
        for choice in choices {
            let Some(choice) = choice.as_str() else {
                return Err("'choices' must be an array of strings".to_owned());
            };
            let length = choice.chars().count();
            if length > MAX_CHOICE_CHARS {
                return Err(format!(
                    "each choice must be at most {MAX_CHOICE_CHARS} characters, got {length}"
                ));
            }
        }
    }
    if let Some(context) = given(arguments, "context") {
        let Some(context) = context.as_str() else {
            return Err("'context' must be a string".to_owned());
        };
        let length = context.chars().count();
        if length > MAX_CONTEXT_CHARS {
            return Err(format!(
                "'context' must be at most {MAX_CONTEXT_CHARS} characters, got {length}"
            ));
        }
    }
    if given(arguments, "on_behalf_of").is_some_and(|value| !value.is_string()) {
        return Err("'on_behalf_of' must be a string".to_owned());
    }
    Ok(())
}

/// Extracts the canonical `AskDetails` shape (`{question, choices?, context?,
/// on_behalf_of?}`) from validated `ask_user` arguments.
pub fn extract_details(args: &Value) -> Value {
    let obj = args.as_object().expect("validated ask_user object");
    let mut out = Map::new();
    if let Some(q) = obj.get("question").and_then(Value::as_str) {
        out.insert("question".to_owned(), Value::String(q.to_owned()));
    }
    if let Some(choices) = obj.get("choices").and_then(Value::as_array) {
        out.insert("choices".to_owned(), Value::Array(choices.clone()));
    }
    if let Some(context) = obj.get("context").and_then(Value::as_str) {
        out.insert("context".to_owned(), Value::String(context.to_owned()));
    }
    if let Some(on_behalf_of) = obj.get("on_behalf_of").and_then(Value::as_str) {
        out.insert(
            "on_behalf_of".to_owned(),
            Value::String(on_behalf_of.to_owned()),
        );
    }
    Value::Object(out)
}

/// An argument that is present and not `null`.
fn given<'a>(arguments: &'a Map<String, Value>, key: &str) -> Option<&'a Value> {
    arguments.get(key).filter(|value| !value.is_null())
}

/// The turns that already asked, per workload.
#[derive(Default)]
pub struct AskState {
    asked: Mutex<HashSet<(Workload, String)>>,
}

impl AskState {
    /// Claims `turn`'s one ask; `false` when the turn already asked.
    ///
    /// Retain earlier claims because a delayed lookup can finish after a later
    /// turn's lookup; dropping them would permit a duplicate ask.
    pub fn claim(&self, workload: &Workload, turn: &str) -> bool {
        let mut asked = self
            .asked
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner);
        asked.insert((workload.clone(), turn.to_owned()))
    }
}

/// Answers one `tools/call` of `ask_user` against `endpoint`.
///
/// `Err` is an invalid-params message. `Ok((text, is_error))` is the tool's
/// result: [`REPLY`] when the ask is recorded, [`REFUSED`] for a second ask
/// in the turn, or a failure text when the turn could not be identified. Only a
/// recorded ask is claimed: an invalid call or a failed lookup leaves the
/// turn's ask unspent.
pub async fn call_with(
    state: &AskState,
    workload: &Workload,
    endpoint: &ApiEndpoint,
    arguments: Option<&Value>,
) -> Result<(String, bool), String> {
    validate(arguments)?;
    let turn = match api::active_turn(client(), endpoint).await {
        Ok(turn) => turn,
        Err(error) => {
            return Ok((format!("could not tell which turn this is: {error}"), true));
        }
    };
    if state.claim(workload, &turn) {
        Ok((REPLY.to_owned(), false))
    } else {
        Ok((REFUSED.to_owned(), true))
    }
}

/// Answers one `tools/call` of `ask_user` through the pod loopback API proxy.
pub async fn call(
    state: &AskState,
    workload: &Workload,
    arguments: Option<&Value>,
) -> Result<(String, bool), String> {
    call_with(state, workload, &ApiEndpoint::Loopback, arguments).await
}

/// Shared HTTP client for turn lookups (no proxy, 10s timeout).
fn client() -> &'static reqwest::Client {
    static CLIENT: LazyLock<reqwest::Client> = LazyLock::new(|| {
        reqwest::Client::builder()
            .no_proxy()
            .timeout(TURN_LOOKUP_TIMEOUT)
            .build()
            .expect("the turn-lookup client builds")
    });
    &CLIENT
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn minimal_and_maximal_arguments_are_accepted() {
        assert!(validate(Some(&json!({"question": "q"}))).is_ok());
        assert!(
            validate(Some(&json!({
                "question": "é".repeat(MAX_QUESTION_CHARS),
                "choices": ["x".repeat(MAX_CHOICE_CHARS), "b", "c", "d", "e"],
                "context": "c".repeat(MAX_CONTEXT_CHARS),
                "on_behalf_of": "researcher",
            })))
            .is_ok()
        );
        // `null` is an absent optional argument.
        assert!(
            validate(Some(&json!({
                "question": "q", "choices": null, "context": null, "on_behalf_of": null, "extra": 1,
            })))
            .is_ok()
        );
    }

    #[test]
    fn each_limit_is_enforced_one_past_its_edge() {
        let cases = [
            (json!(null), "arguments object"),
            (json!({}), "'question'"),
            (json!({"question": ""}), "1-500"),
            (json!({"question": "é".repeat(501)}), "1-500"),
            (json!({"question": "q", "choices": ["a"]}), "2-5"),
            (
                json!({"question": "q", "choices": ["a", "b", "c", "d", "e", "f"]}),
                "2-5",
            ),
            (
                json!({"question": "q", "choices": ["a", "x".repeat(61)]}),
                "at most 60",
            ),
            (
                json!({"question": "q", "choices": ["a", 2]}),
                "array of strings",
            ),
            (
                json!({"question": "q", "context": "c".repeat(1001)}),
                "at most 1000",
            ),
            (json!({"question": "q", "context": 1}), "'context'"),
            (
                json!({"question": "q", "on_behalf_of": ["x"]}),
                "'on_behalf_of'",
            ),
        ];
        for (arguments, wanted) in cases {
            let error = validate(Some(&arguments)).unwrap_err();
            assert!(error.contains(wanted), "{arguments}: {error}");
        }
        assert!(validate(None).is_err());
    }

    #[test]
    fn a_turn_asks_once_and_a_later_turn_of_the_workload_asks_again() {
        let state = AskState::default();
        let one = Workload::Session("01ARZ3NDEKTSV4RRFFQ69G5FAV".parse().unwrap());
        let other = Workload::Session("01ARZ3NDEKTSV4RRFFQ69G5FAW".parse().unwrap());
        assert!(state.claim(&one, "turn-1"));
        assert!(!state.claim(&one, "turn-1"));
        assert!(state.claim(&other, "turn-1"));
        assert!(state.claim(&one, "turn-2"));
        assert!(!state.claim(&one, "turn-1"));
        assert!(!state.claim(&one, "turn-2"));
        assert_eq!(state.asked.lock().unwrap().len(), 3);
    }

    #[test]
    fn the_listing_names_the_tool_and_requires_a_question() {
        let tool = tool();
        assert_eq!(tool["name"], TOOL);
        assert_eq!(tool["inputSchema"]["required"], json!(["question"]));
        assert_eq!(tool["inputSchema"]["additionalProperties"], true);
        assert_eq!(
            tool["inputSchema"]["properties"]["choices"]["type"],
            json!(["array", "null"])
        );
        assert_eq!(
            tool["inputSchema"]["properties"]["context"]["type"],
            json!(["string", "null"])
        );
        assert_eq!(
            tool["inputSchema"]["properties"]["on_behalf_of"]["type"],
            json!(["string", "null"])
        );
    }
}
