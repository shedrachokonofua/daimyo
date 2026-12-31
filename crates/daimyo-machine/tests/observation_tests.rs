//! Tests for supervised v2 read-only MCP probes, fixed-cadence `every`, and
//! typed trigger subscription validation.

use daimyo_machine::triggers::validate_typed;
use daimyo_machine::validate::validate;
use daimyo_types::crd::Duration;
use daimyo_types::machine::MachineDef;
use daimyo_types::trigger_source::{
    ActiveHours, HeartbeatPolicy, NativeEventKind, NativeEventSource, TriggerSource,
};
use serde_json::json;

fn v2_with_call(call: serde_json::Value) -> MachineDef {
    let raw = json!({
        "version": 2,
        "maxLifetime": "1d",
        "onError": "failed",
        "initial": "watch",
        "capabilities": {
            "grants": ["status"],
            "tools": ["status.get_state"]
        },
        "states": {
            "watch": {
                "enter": [{ "call": call }],
                "timeout": { "after": "1h", "to": "done" },
                "on": [{ "event": { "kind": "callEnded", "name": "status" }, "to": "done" }]
            },
            "done": { "terminal": true },
            "failed": { "terminal": true }
        }
    });
    serde_json::from_value(raw).expect("valid machine JSON")
}

#[test]
fn v2_admits_read_only_mcp_every_probe_and_rejects_unclassified_or_mutating_mcp() {
    let env = daimyo_machine::validate::Environment::default();

    let allowed = v2_with_call(json!({
        "grant": "status",
        "tool": "get_state",
        "readOnly": true,
        "every": { "after": "30s", "cap": "30s", "fixed": true }
    }));
    let issues = validate(&allowed, &env);
    assert!(issues.is_empty(), "unexpected issues: {issues:?}");

    let unclassified = v2_with_call(json!({
        "grant": "status",
        "tool": "get_state"
    }));
    assert!(!validate(&unclassified, &env).is_empty());

    let mutating_mcp = v2_with_call(json!({
        "grant": "status",
        "tool": "get_state",
        "readOnly": true,
        "mutation": {
            "kind": "deduplicated",
            "resource": "\"r1\"",
            "operation": "op",
            "inputs": "{}"
        }
    }));
    assert!(!validate(&mutating_mcp, &env).is_empty());

    let zero_every = v2_with_call(json!({
        "grant": "status",
        "tool": "get_state",
        "readOnly": true,
        "every": { "after": "0s", "cap": "30s", "fixed": true }
    }));
    assert!(!validate(&zero_every, &env).is_empty());
}

#[test]
fn validate_typed_accepts_native_and_rejects_competing_sources() {
    let prefix = "daimyo.acme.ext.";
    let native = TriggerSource::Native(NativeEventSource {
        event: NativeEventKind::ApprovalEvents,
        task_id: None,
        session_id: None,
        workflow_run_id: None,
        swarm_id: None,
        org: Some("acme".into()),
        assignee: Some("me".into()),
        name: None,
        finding_key: None,
    });
    let policy = HeartbeatPolicy {
        active_hours: Some(ActiveHours {
            timezone: "UTC".into(),
            days: vec![1, 2, 3, 4, 5],
            start: "09:00".into(),
            end: "17:00".into(),
        }),
        cooldown: Some(Duration::from_secs(60)),
        ..HeartbeatPolicy::default()
    };

    assert!(
        validate_typed(
            "approvals",
            None,
            Some(&native),
            Some("event.data.state == \"open\""),
            Some(&policy),
            prefix
        )
        .is_empty()
    );
    assert!(
        !validate_typed(
            "approvals",
            Some("daimyo.acme.ext.x"),
            Some(&native),
            None,
            None,
            prefix
        )
        .is_empty()
    );
    assert!(
        !validate_typed(
            "approvals",
            Some("daimyo.other.ext.x"),
            None,
            None,
            None,
            prefix
        )
        .is_empty()
    );
}
