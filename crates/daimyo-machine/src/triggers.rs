//! Declarative external trigger subscriptions of a machine (INV-TRIG-1).
//!
//! A swarm or session machine names a NATS subject pattern under its org's
//! `daimyo.<org>.ext.` work queue and an optional CEL `filter` over `event`
//! (the CloudEvent) and its own `data` and `input`. The trigger consumer
//! delivers each matching event once per subscription into the machine's
//! inbox as an `external` item. Everything here is pure.

use daimyo_expr::{Expr, Scope};
use serde_json::{Value, json};

/// Most subscriptions one machine may hold.
pub const MAX_SUBSCRIPTIONS: usize = 32;

/// What is wrong with a subscription: its name is a short identifier, its
/// subject a NATS pattern under `prefix` (`daimyo.<org>.ext.`) whose `>`
/// is last, and its filter compiles.
pub fn validate(name: &str, subject: &str, filter: Option<&str>, prefix: &str) -> Vec<String> {
    let mut out = Vec::new();
    let ident = !name.is_empty()
        && name.len() <= 63
        && name.starts_with(|c: char| c.is_ascii_lowercase())
        && name
            .chars()
            .all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '-' || c == '_');
    if !ident {
        out.push("name: lowercase letters, digits, - and _, starting with a letter".to_owned());
    }
    let tokens: Vec<&str> = subject.split('.').collect();
    let well_formed = tokens.iter().all(|t| !t.is_empty())
        && tokens
            .iter()
            .enumerate()
            .all(|(i, t)| *t != ">" || i == tokens.len() - 1)
        && tokens
            .iter()
            .all(|t| matches!(*t, "*" | ">") || !t.contains(['*', '>']));
    if !well_formed || !subject.starts_with(prefix) || subject.len() <= prefix.len() {
        out.push(format!("subject: a NATS subject pattern under {prefix}"));
    }
    if let Some(filter) = filter
        && let Err(e) = Expr::compile(filter)
    {
        out.push(format!("filter: {e}"));
    }
    out
}

/// Validates a machine trigger subscription supporting either the legacy
/// `subject` shorthand or a typed [`daimyo_types::trigger_source::TriggerSource`].
pub fn validate_typed(
    name: &str,
    subject: Option<&str>,
    source: Option<&daimyo_types::trigger_source::TriggerSource>,
    filter: Option<&str>,
    policy: Option<&daimyo_types::trigger_source::HeartbeatPolicy>,
    prefix: &str,
) -> Vec<String> {
    let mut out = Vec::new();
    if let Err(err) = daimyo_types::trigger_source::validate_subscription_name(name) {
        out.push(format!("name: {err}"));
    }
    match daimyo_types::trigger_source::resolve_source(subject, source) {
        Err(err) => out.push(err),
        Ok(daimyo_types::trigger_source::TriggerSource::Nats { subject: pat }) => {
            let tokens: Vec<&str> = pat.split('.').collect();
            let well_formed = tokens.iter().all(|t| !t.is_empty())
                && tokens
                    .iter()
                    .enumerate()
                    .all(|(i, t)| *t != ">" || i == tokens.len() - 1)
                && tokens
                    .iter()
                    .all(|t| matches!(*t, "*" | ">") || !t.contains(['*', '>']));
            if !well_formed || !pat.starts_with(prefix) || pat.len() <= prefix.len() {
                out.push(format!("subject: a NATS subject pattern under {prefix}"));
            }
        }
        Ok(other) => {
            out.extend(daimyo_types::trigger_source::validate_source_syntax(&other));
            let mut cels = Vec::new();
            other.cel_expressions("source", &mut cels);
            for (path, expr) in cels {
                if let Err(err) = Expr::compile(&expr) {
                    out.push(format!("{path}: {err}"));
                }
            }
        }
    }
    if let Some(filter) = filter
        && let Err(e) = Expr::compile(filter)
    {
        out.push(format!("filter: {e}"));
    }
    if let Some(policy) = policy {
        if daimyo_types::trigger_source::resolve_source(subject, source)
            .is_ok_and(|s| s.nats_subject().is_some())
        {
            out.push(
                "policy: heartbeat policy is not supported on NATS machine triggers".to_owned(),
            );
        }
        out.extend(daimyo_types::trigger_source::validate_heartbeat_policy(
            policy,
        ));
        let mut cels = Vec::new();
        policy.cel_expressions("policy", &mut cels);
        for (path, expr) in cels {
            if let Err(err) = Expr::compile(&expr) {
                out.push(format!("{path}: {err}"));
            }
        }
    }
    out
}

/// Whether `event` passes `filter` for a machine whose `data` and `input`
/// are as given. No filter passes everything; a filter that does not
/// evaluate to a boolean is an error (the event is not delivered).
pub fn matches(
    filter: Option<&str>,
    event: &Value,
    data: &Value,
    input: &Value,
) -> Result<bool, String> {
    let Some(source) = filter else {
        return Ok(true);
    };
    let expr = Expr::compile(source).map_err(|e| e.to_string())?;
    let mut scope = Scope::new()
        .with_event(event.clone())
        .with_input(input.clone());
    scope.add("data", data.clone());
    expr.eval_bool(&scope, "trigger.filter")
        .map_err(|e| e.to_string())
}

/// NATS subject matching: `*` is one token, a final `>` one or more (the
/// trigger consumer matches every trigger, agent, workflow or machine, so).
pub fn subject_matches(pattern: &str, subject: &str) -> bool {
    let mut pattern = pattern.split('.').peekable();
    let mut subject = subject.split('.').peekable();
    loop {
        match (pattern.next(), subject.next()) {
            (Some(">"), _) => return true,
            (Some("*"), Some(_)) => {}
            (Some(want), Some(got)) if want == got => {}
            (None, None) => return true,
            (None, Some(_)) | (Some(_), None) => return false,
            (Some(_), Some(_)) => return false,
        }
        if pattern.peek().is_none() && subject.peek().is_some() {
            return false;
        }
    }
}

/// The inbox payload of a delivered event: which subscription, the NATS
/// subject it arrived on, and the CloudEvent.
pub fn payload(name: &str, subject: &str, event: &Value) -> Value {
    json!({"subscription": name, "subject": subject, "event": event})
}

/// The inbox dedupe key: one delivery per (subscription, CloudEvent id), so
/// a JetStream redelivery or a republished event lands once.
pub fn dedupe_key(name: &str, event_id: &str) -> String {
    format!("trigger:{name}:{event_id}")
}

#[cfg(test)]
mod tests {
    use super::*;

    const P: &str = "daimyo.acme.ext.";

    #[test]
    fn subscriptions_are_validated() {
        assert!(
            validate(
                "prs",
                "daimyo.acme.ext.github.>",
                Some("event.data.repo in data.repos"),
                P
            )
            .is_empty()
        );
        assert_eq!(validate("Bad Name", "daimyo.acme.ext.x", None, P).len(), 1);
        assert_eq!(
            validate("a", "daimyo.other.ext.x", None, P).len(),
            1,
            "another org"
        );
        assert_eq!(
            validate("a", "daimyo.acme.ext.>.x", None, P).len(),
            1,
            "> not last"
        );
        assert_eq!(
            validate("a", "daimyo.acme.ext.", None, P).len(),
            1,
            "nothing after prefix"
        );
        assert_eq!(
            validate("a", "daimyo.acme.ext.x", Some("event.("), P).len(),
            1
        );
    }

    #[test]
    fn filters_see_the_event_and_the_machines_data() {
        let event = json!({"id": "e1", "data": {"repo": "a"}});
        let data = json!({"repos": ["a", "b"]});
        let f = Some("event.data.repo in data.repos");
        assert_eq!(matches(f, &event, &data, &json!({})), Ok(true));
        assert_eq!(
            matches(f, &event, &json!({"repos": ["c"]}), &json!({})),
            Ok(false)
        );
        assert_eq!(matches(None, &event, &data, &json!({})), Ok(true));
        assert!(matches(Some("event.data.repo"), &event, &data, &json!({})).is_err());
        assert_eq!(dedupe_key("prs", "e1"), "trigger:prs:e1");
    }
}
