//! Behavior of the machine kernel through the deterministic harness.
//!
//! The builder machine is the roadmap's P0 exit scenario: `studying`
//! (read-only) → `implementing` (branch write, steerable) → `waiting_ci`
//! (0-LLM dormant) → `diagnosing` (same session) and back.

use chrono::TimeDelta;
use daimyo_machine::caps;
use daimyo_machine::eval::{Arrival, Effect, HostContext, Settlement};
use daimyo_machine::testing::{Harness, item, race};
use daimyo_machine::validate::{Environment, Severity, validate};
use daimyo_types::crd::AgentTrust;
use daimyo_types::machine::{AuthorKind, Capabilities, ContextPolicy, EventKind, MachineDef};
use serde_json::{Value, json};

fn builder() -> MachineDef {
    serde_json::from_value(json!({
        "initial": "studying",
        "capabilities": {"grants": ["gitlab-read", "gitlab-write"], "operations": ["study", "implement", "diagnose"]},
        "data": {
            "schema": {"type": "object", "properties": {"ciFailures": {"type": "integer", "maximum": 3}}},
            "initial": {"ciFailures": "0", "branch": "input.branch"}
        },
        "states": {
            "studying": {
                "operation": "study",
                "capabilities": {"grants": ["gitlab-read"]},
                "on": [{"event": {"kind": "turnEnded", "name": "succeeded"}, "to": "implementing",
                        "actions": [{"runTurn": {"input": "{'plan': event.payload.result}"}}]}]
            },
            "implementing": {
                "operation": "implement",
                "busy": {"mode": "steer", "interruptFrom": [{"authorKind": "user", "sender": "owner"}]},
                "on": [
                    {"event": {"kind": "turnEnded", "name": "succeeded"}, "to": "waiting_ci"},
                    {"event": {"kind": "turnEnded", "name": "failed"}, "to": "failed"}
                ]
            },
            "waiting_ci": {
                "messages": "defer",
                "timeout": {"after": "1h", "to": "failed"},
                "on": [
                    {"event": {"kind": "signal", "name": "ci.*", "filter": "event.payload.status == 'passed'"}, "to": "done"},
                    {"event": {"kind": "signal", "name": "ci.*", "filter": "event.payload.status == 'failed'"},
                     "assign": {"ciFailures": "data.ciFailures + 1", "lastJob": "event.payload.job"},
                     "actions": [{"runTurn": {"input": "{'job': event.payload.job}"}}],
                     "to": "diagnosing"}
                ]
            },
            "diagnosing": {
                "operation": "diagnose",
                "context": "compact",
                "on": [{"event": {"kind": "turnEnded"}, "to": "waiting_ci"}]
            },
            "done": {"terminal": true},
            "failed": {"terminal": true}
        }
    }))
    .unwrap()
}

fn ci(status: &str, job: i64) -> daimyo_machine::InboxItem {
    let mut it = item(
        EventKind::Signal,
        Some("ci.pipeline"),
        json!({"status": status, "job": job}),
    );
    it.author_kind = AuthorKind::Service;
    it
}

fn run_turn_ops(h: &Harness) -> Vec<Option<String>> {
    h.turns()
        .iter()
        .map(|e| match e {
            Effect::RunTurn { operation, .. } => operation.clone(),
            _ => unreachable!(),
        })
        .collect()
}

#[test]
fn the_builder_runs_end_to_end_with_one_turn_per_state() {
    let mut h = Harness::start(builder(), json!({"branch": "feat/x"})).unwrap();
    assert_eq!(h.state(), "studying");
    assert_eq!(h.data(), &json!({"ciFailures": 0, "branch": "feat/x"}));

    // A user message in `studying` runs the state's operation, read-only.
    h.send(item(
        EventKind::Message,
        None,
        json!({"text": "fix the bug"}),
    ))
    .unwrap();
    let Effect::RunTurn {
        operation,
        capabilities,
        arrival,
        ..
    } = h.turns()[0].clone()
    else {
        unreachable!()
    };
    assert_eq!(operation.as_deref(), Some("study"));
    assert_eq!(arrival, Arrival::Queue);
    assert_eq!(capabilities.grants, Some(vec!["gitlab-read".to_owned()]));

    h.end_turn("succeeded", json!("plan A")).unwrap();
    assert_eq!(h.state(), "implementing");
    assert_eq!(
        run_turn_ops(&h),
        [Some("study".into()), Some("implement".into())]
    );

    h.end_turn("succeeded", Value::Null).unwrap();
    assert_eq!(h.state(), "waiting_ci");
    // Dormant: a message waits rather than launching compute.
    h.send(item(EventKind::Message, None, json!("status?")))
        .unwrap();
    assert_eq!(h.turns().len(), 2);
    assert_eq!(h.inbox.len(), 1);

    h.send(ci("failed", 41)).unwrap();
    assert_eq!(h.state(), "diagnosing");
    assert_eq!(h.data()["ciFailures"], 1);
    assert_eq!(h.data()["lastJob"], 41);
    let Effect::RunTurn {
        operation,
        input,
        context,
        ..
    } = h.turns()[2].clone()
    else {
        unreachable!()
    };
    assert_eq!(operation.as_deref(), Some("diagnose"));
    assert_eq!(input, json!({"job": 41}));
    assert_eq!(
        context,
        ContextPolicy::Compact,
        "entering diagnosing compacts once"
    );

    h.end_turn("succeeded", Value::Null).unwrap();
    assert_eq!(h.state(), "waiting_ci");
    h.send(ci("passed", 42)).unwrap();
    assert_eq!(h.state(), "done");
    assert!(h.snapshot.completed);
    assert!(
        h.effects
            .iter()
            .any(|e| matches!(e, Effect::Completed { state } if state == "done"))
    );
}

#[test]
fn busy_policy_steers_by_default_and_lets_the_owner_interrupt() {
    let mut h = Harness::start(builder(), json!({"branch": "b"})).unwrap();
    h.send(item(EventKind::Message, None, json!("go"))).unwrap();
    h.end_turn("succeeded", json!("plan")).unwrap();
    assert!(h.snapshot.turn_in_flight);

    let mut member = item(EventKind::Message, None, json!("also check docs"));
    member.author_kind = AuthorKind::Member;
    h.send(member).unwrap();
    let Effect::RunTurn { arrival, .. } = h.turns().last().copied().unwrap().clone() else {
        unreachable!()
    };
    assert_eq!(arrival, Arrival::Steer);

    let mut owner = item(EventKind::Message, None, json!("stop, wrong file"));
    owner.sender = Some("owner".into());
    h.send(owner).unwrap();
    let Effect::RunTurn { arrival, .. } = h.turns().last().copied().unwrap().clone() else {
        unreachable!()
    };
    assert_eq!(arrival, Arrival::Interrupt);
}

#[test]
fn data_that_violates_the_schema_voids_the_transition() {
    let mut h = Harness::start(builder(), json!({"branch": "b"})).unwrap();
    h.snapshot.state = "waiting_ci".into();
    h.snapshot.data["ciFailures"] = json!(3);
    h.send(ci("failed", 7)).unwrap();
    assert_eq!(h.state(), "waiting_ci", "maximum 3 rejects the 4th failure");
    let last = h.decisions.last().unwrap();
    assert_eq!(last.settled[0].status, Settlement::DeadLetter);
    assert!(
        last.settled[0]
            .reason
            .as_deref()
            .unwrap()
            .contains("ciFailures")
    );
    assert!(
        last.effects.is_empty(),
        "no effect of a voided win survives"
    );
    assert_eq!(h.data()["ciFailures"], 3);
}

#[test]
fn the_state_timeout_fires_only_for_its_own_visit() {
    let mut h = Harness::start(builder(), json!({"branch": "b"})).unwrap();
    h.send(item(EventKind::Message, None, json!("go"))).unwrap();
    h.end_turn("succeeded", json!("p")).unwrap();
    h.end_turn("succeeded", Value::Null).unwrap();
    assert_eq!(h.state(), "waiting_ci");
    h.advance(TimeDelta::minutes(59)).unwrap();
    assert_eq!(h.state(), "waiting_ci");
    h.advance(TimeDelta::minutes(2)).unwrap();
    assert_eq!(h.state(), "failed");
}

#[test]
fn signals_wait_for_a_state_that_handles_them() {
    let mut h = Harness::start(builder(), json!({"branch": "b"})).unwrap();
    // CI reports before the build is even started: the signal waits.
    h.send(ci("passed", 1)).unwrap();
    assert_eq!(h.inbox.len(), 1);
    h.send(item(EventKind::Message, None, json!("go"))).unwrap();
    h.end_turn("succeeded", json!("p")).unwrap();
    h.end_turn("succeeded", Value::Null).unwrap();
    assert_eq!(
        h.state(),
        "done",
        "the early signal is taken on entering waiting_ci"
    );
}

#[test]
fn a_burst_of_ci_results_settles_the_same_in_every_order() {
    let def: MachineDef = serde_json::from_value(json!({
        "initial": "waiting",
        "states": {
            "waiting": {"on": [{
                "event": {"kind": "signal", "name": "rev"},
                "consume": "latest", "orderBy": "event.payload.rev",
                "supersedeThrough": "data.seen",
                "assign": {"seen": "event.payload.rev"},
                "to": "waiting"
            }]}
        },
        "data": {"initial": {"seen": "0"}}
    }))
    .unwrap();
    let burst: Vec<_> = [3, 1, 2]
        .into_iter()
        .map(|rev| item(EventKind::Signal, Some("rev"), json!({"rev": rev})))
        .collect();
    let outcomes = race(&def, Value::Null, &burst).unwrap();
    assert_eq!(outcomes.len(), 1, "{outcomes:?}");
    assert_eq!(outcomes[0].1["seen"], 3);
}

#[test]
fn causal_hops_are_capped_across_machine_signals() {
    // A machine that signals itself forever is cut off at the hop cap.
    let def: MachineDef = serde_json::from_value(json!({
        "initial": "ping", "hopLimit": 3,
        "data": {"initial": {"n": "0"}},
        "states": {"ping": {"on": [{
            "event": {"kind": "signal", "name": "tick"},
            "assign": {"n": "data.n + 1"},
            "actions": [{"signal": {"to": "self", "name": "tick"}}]
        }]}}
    }))
    .unwrap();
    let mut h = Harness::start(def, Value::Null).unwrap();
    h.send(item(EventKind::Signal, Some("tick"), Value::Null))
        .unwrap();
    assert_eq!(h.data()["n"], 4, "hops 0..=3 run; hop 4 is dead-lettered");
    let dead = h
        .decisions
        .iter()
        .flat_map(|d| &d.settled)
        .find(|s| s.status == Settlement::DeadLetter)
        .unwrap();
    assert!(dead.reason.as_deref().unwrap().contains("hop 4"));
}

#[test]
fn the_transition_budget_diverts_to_on_limit() {
    let def: MachineDef = serde_json::from_value(json!({
        "initial": "a", "maxTransitions": 2, "onLimit": "stop",
        "states": {
            "a": {"on": [{"event": {"kind": "signal", "name": "go"}, "to": "b"}]},
            "b": {"on": [{"event": {"kind": "signal", "name": "go"}, "to": "a"}]},
            "stop": {"terminal": true}
        }
    }))
    .unwrap();
    let mut h = Harness::start(def, Value::Null).unwrap();
    for _ in 0..3 {
        h.send(item(EventKind::Signal, Some("go"), Value::Null))
            .unwrap();
    }
    assert_eq!(h.state(), "stop");
    assert_eq!(h.snapshot.transitions, 3);
}

#[test]
fn a_rejecting_state_refuses_messages_and_trace_says_why() {
    let def: MachineDef = serde_json::from_value(json!({
        "initial": "closed",
        "states": {"closed": {"messages": "reject"}}
    }))
    .unwrap();
    let mut h = Harness::start(def, Value::Null).unwrap();
    h.send(item(EventKind::Message, None, json!("hi"))).unwrap();
    let d = h.decisions.last().unwrap();
    assert_eq!(d.settled[0].status, Settlement::Rejected);
    assert_eq!(d.trace[0].outcome, "policy");
}

#[test]
fn provenance_filters_handlers_by_verified_sender() {
    let def: MachineDef = serde_json::from_value(json!({
        "initial": "idle",
        "states": {
            "idle": {"on": [{
                "event": {"kind": "signal", "name": "deploy", "from": {"authorKind": "user", "trust": "private"}},
                "to": "deploying"
            }]},
            "deploying": {"terminal": true}
        }
    }))
    .unwrap();
    let mut h = Harness::start(def, Value::Null).unwrap();
    let mut external = item(EventKind::Signal, Some("deploy"), Value::Null);
    external.trust = AgentTrust::External;
    h.send(external).unwrap();
    assert_eq!(h.state(), "idle");
    // Nothing progressed, so ask the kernel directly what it saw.
    let d = daimyo_machine::evaluate(&h.def, &h.snapshot, &h.inbox, &h.host).unwrap();
    let trace = &d.trace;
    assert!(trace.iter().any(|t| t.outcome == "from"), "{trace:?}");
    h.send(item(EventKind::Signal, Some("deploy"), Value::Null))
        .unwrap();
    assert_eq!(h.state(), "deploying");
}

#[test]
fn operations_and_targets_outside_the_state_are_refused_at_runtime() {
    let def: MachineDef = serde_json::from_value(json!({
        "initial": "locked",
        "states": {"locked": {
            "capabilities": {"operations": ["read"], "messageTargets": ["owner"]},
            "on": [
                {"event": {"kind": "signal", "name": "write"}, "actions": [{"runTurn": {"operation": "write"}}]},
                {"event": {"kind": "signal", "name": "leak"}, "actions": [{"signal": {"to": "stranger", "name": "x"}}]}
            ]
        }}
    }))
    .unwrap();
    let mut h = Harness::start(def, Value::Null).unwrap();
    h.send(item(EventKind::Signal, Some("write"), Value::Null))
        .unwrap();
    h.send(item(EventKind::Signal, Some("leak"), Value::Null))
        .unwrap();
    let reasons: Vec<_> = h
        .decisions
        .iter()
        .flat_map(|d| &d.settled)
        .filter_map(|s| s.reason.clone())
        .collect();
    assert!(
        reasons.iter().any(|r| r.contains("operation `write`")),
        "{reasons:?}"
    );
    assert!(
        reasons.iter().any(|r| r.contains("target `stranger`")),
        "{reasons:?}"
    );
    assert!(h.turns().is_empty());
}

#[test]
fn host_ceiling_bounds_every_state() {
    let host = HostContext {
        now: chrono::Utc::now(),
        ceiling: Capabilities {
            grants: Some(vec!["gitlab-read".into()]),
            ..Default::default()
        },
    };
    // The builder asks for gitlab-write, which this host does not have.
    let err = daimyo_machine::start(&builder(), json!({"branch": "b"}), &host).unwrap_err();
    assert!(err.contains("gitlab-write"), "{err}");
    let issues = validate(
        &builder(),
        &Environment {
            ceiling: host.ceiling.clone(),
            ..Default::default()
        },
    );
    assert!(
        issues
            .iter()
            .any(|i| i.path == "capabilities" && i.severity == Severity::Error)
    );
    assert!(caps::is_narrowing(
        &Capabilities {
            grants: Some(vec!["a".into(), "b".into()]),
            ..Default::default()
        },
        &Capabilities {
            grants: Some(vec!["a".into()]),
            ..Default::default()
        },
    ));
}

#[test]
fn validation_finds_every_static_mistake() {
    let def: MachineDef = serde_json::from_value(json!({
        "initial": "a",
        "data": {"schema": {"type": "object", "properties": {"n": {"type": "string"}}}, "initial": {"n": "1"}},
        "states": {
            "a": {
                "operation": "nope",
                "on": [
                    {"event": {"kind": "signal", "name": "x"}, "when": "data.n +", "to": "missing"},
                    {"event": {"kind": "signal", "name": "x"}, "to": "b"},
                    {"event": {"kind": "signal", "name": "y"},
                     "actions": [{"acquireLease": {"name": "l", "resource": "env:prod", "scope": "session"}}]}
                ]
            },
            "b": {"terminal": true},
            "orphan": {}
        }
    }))
    .unwrap();
    let env = Environment {
        operations: ["study".to_owned()].into(),
        ..Default::default()
    };
    let issues = validate(&def, &env);
    let errors: Vec<_> = issues
        .iter()
        .filter(|i| i.severity == Severity::Error)
        .map(|i| i.path.as_str())
        .collect();
    for expected in [
        "data.initial",
        "states.a.operation",
        "states.a.on[0].when",
        "states.a.on[0].to",
        "states.a.on[2].actions[0].acquireLease.scope",
        "states.orphan",
    ] {
        assert!(
            errors.contains(&expected),
            "missing {expected} in {errors:?}"
        );
    }
    // The second handler is reachable only because the first has a guard.
    assert!(!issues.iter().any(|i| i.path == "states.a.on[1]"));
    assert!(
        validate(&builder(), &Environment::default())
            .iter()
            .all(|i| i.severity != Severity::Error)
    );
}

#[test]
fn an_event_filter_reads_data_and_input_and_filters_instead_of_dead_lettering() {
    let def: MachineDef = serde_json::from_value(json!({
        "initial": "watching",
        "data": {"initial": {"threshold": "input.threshold"}},
        "states": {
            "watching": {
                "on": [{"event": {"kind": "signal", "name": "reading",
                                  "filter": "event.payload.v > data.threshold && event.payload.v < input.ceiling"},
                        "consume": "latest", "to": "alarmed"}]
            },
            "alarmed": {"terminal": true}
        }
    }))
    .unwrap();
    let mut h = Harness::start(def, json!({"threshold": 5, "ceiling": 100})).unwrap();
    let reading = |v: i64| {
        let mut it = item(EventKind::Signal, Some("reading"), json!({"v": v}));
        it.author_kind = AuthorKind::Service;
        it
    };
    h.send(reading(3)).unwrap();
    assert_eq!(h.state(), "watching", "below the threshold: filtered out");
    let dead: Vec<_> = h
        .decisions
        .iter()
        .flat_map(|d| d.settled.iter())
        .filter(|s| s.status == Settlement::DeadLetter)
        .collect();
    assert!(
        dead.is_empty(),
        "a filter over data is not an error: {dead:?}"
    );
    h.send(reading(9)).unwrap();
    assert_eq!(h.state(), "alarmed");
}

#[test]
fn a_turn_end_beaten_by_a_timeout_cannot_clear_the_next_states_turn() {
    let def: MachineDef = serde_json::from_value(json!({
        "initial": "working",
        "capabilities": {"operations": ["work", "retry"]},
        "states": {
            "working": {
                "operation": "work",
                "enter": [{"runTurn": {"input": "'go'"}}],
                "timeout": {"after": "1m", "to": "retrying"},
                "on": [{"event": {"kind": "turnEnded"}, "to": "done"}]
            },
            "retrying": {
                "operation": "retry",
                "enter": [{"runTurn": {"input": "'again'"}}],
                "on": [{"event": {"kind": "turnEnded"}, "to": "done"}]
            },
            "done": {"terminal": true}
        }
    }))
    .unwrap();
    let mut h = Harness::start(def, json!({})).unwrap();
    assert!(h.snapshot.turn_in_flight);
    // The first turn's end and the state timeout land in the same step; the
    // timeout wins and `retrying` starts a new turn.
    let visit = h.snapshot.visit;
    let mut timeout = item(
        EventKind::Timeout,
        None,
        json!({"state": "working", "visit": visit}),
    );
    timeout.author_kind = AuthorKind::Engine;
    let mut ended = item(
        EventKind::TurnEnded,
        Some("succeeded"),
        json!({"outcome": "succeeded"}),
    );
    ended.author_kind = AuthorKind::Engine;
    h.burst(vec![timeout, ended]).unwrap();
    assert_eq!(
        h.state(),
        "retrying",
        "the stale turn end does not finish the new turn"
    );
    assert!(h.snapshot.turn_in_flight, "the new turn is still in flight");
    assert!(
        h.inbox.iter().all(|i| i.kind != EventKind::TurnEnded),
        "the old turn end was settled"
    );
    h.end_turn("succeeded", json!(null)).unwrap();
    assert_eq!(h.state(), "done");
}

#[test]
fn hosts_refuse_db_profile_promises_they_cannot_keep() {
    // Context policies are enforced by the session host (D9).
    assert!(daimyo_machine::validate::host_gaps(&builder()).is_empty());
    let def: MachineDef = serde_json::from_value(json!({
        "initial": "a",
        "capabilities": {"dbProfiles": ["support"]},
        "states": {"a": {"capabilities": {"dbProfiles": ["support"]}, "terminal": true}}
    }))
    .unwrap();
    assert_eq!(daimyo_machine::validate::host_gaps(&def).len(), 2);
    let carry: MachineDef = serde_json::from_value(json!({
        "initial": "a", "states": {"a": {"terminal": true}}
    }))
    .unwrap();
    assert!(daimyo_machine::validate::host_gaps(&carry).is_empty());
}

// INV-CALL-1: the kernel decides the whole call (every expression
// evaluated, bounds clamped, the state's capabilities attached) and refuses
// one outside the state's grants or tools; the host only carries it out.
#[test]
fn a_call_is_decided_whole_within_the_states_capabilities() {
    let def = |grants: &str, tool: Option<&str>| -> MachineDef {
        let mut call = json!({"grant": "api", "method": "POST", "path": "'/v1/' + input.repo",
                              "headers": {"X-Repo": "input.repo"}, "body": "{'n': 1}",
                              "timeout": "600s", "retries": 9});
        if let Some(tool) = tool {
            call = json!({"grant": "tools", "tool": tool, "arguments": "{'q': input.repo}"});
        }
        serde_json::from_value(json!({"initial": "go", "states": {
            "go": {"capabilities": {"grants": [grants], "tools": ["tools.search"]},
                   "enter": [{"call": call}], "on": []}}}))
        .unwrap()
    };
    let host = HostContext {
        now: chrono::Utc::now(),
        ceiling: Capabilities::default(),
    };
    let input = json!({"repo": "daimyo"});
    let decision = daimyo_machine::eval::start(&def("api", None), input.clone(), &host).unwrap();
    let call = decision
        .effects
        .iter()
        .find(|e| matches!(e, Effect::Call { .. }))
        .expect("a call effect");
    let Effect::Call {
        fence: None,
        name,
        request,
        timeout_secs,
        attempts,
        idempotent: false,
        capabilities,
        ..
    } = call
    else {
        unreachable!()
    };
    assert_eq!(name, "api", "named after its grant by default");
    assert_eq!(
        *request,
        json!({"grant": "api", "method": "POST", "path": "/v1/daimyo",
               "headers": {"X-Repo": "daimyo"}, "body": {"n": 1}})
    );
    assert_eq!(*timeout_secs, daimyo_machine::eval::MAX_CALL_TIMEOUT_SECS);
    assert_eq!(*attempts, 1 + daimyo_machine::eval::MAX_CALL_RETRIES);
    assert_eq!(capabilities.grants, Some(vec!["api".to_owned()]));

    assert!(daimyo_machine::eval::start(&def("other", None), input.clone(), &host).is_err());
    assert!(
        daimyo_machine::eval::start(&def("tools", Some("search")), input.clone(), &host).is_ok()
    );
    assert!(
        daimyo_machine::eval::start(&def("tools", Some("delete")), input.clone(), &host).is_err(),
        "a tool outside the state's tools"
    );
    let issues = validate(&def("other", None), &Environment::default());
    assert!(
        issues
            .iter()
            .any(|i| i.severity == Severity::Error && i.path.contains("call.grant")),
        "{issues:?}"
    );
}

fn gated(request: Value) -> MachineDef {
    serde_json::from_value(json!({"initial": "asking",
        "data": {"initial": {"env": "'prod'"}},
        "states": {
        "asking": {
            "enter": [{"requestApproval": request}],
            "on": [
                {"event": {"kind": "approvalResolved", "name": "deploy:prod",
                           "filter": "event.payload.state == 'resolved'"},
                 "when": "event.payload.decision == 'approve'",
                 "assign": {"approvedBy": "event.payload.resolvedBy",
                            "reason": "event.payload.values.reason"},
                 "to": "deploying"},
                {"event": {"kind": "approvalResolved", "name": "deploy:prod"}, "to": "stopped"}
            ]},
        "deploying": {"terminal": true},
        "stopped": {"terminal": true}}}))
    .unwrap()
}

#[test]
fn withdraw_approval_has_only_a_scoped_request_key() {
    let make = |key: &str| -> MachineDef {
        serde_json::from_value(json!({"initial":"checking","states":{
            "checking":{"enter":[{"withdrawApproval":{"key":key, "name":"receipt"}}]}
        }}))
        .unwrap()
    };
    let def = make("='deploy:' + input.env");
    let h = Harness::start(def, json!({"env":"prod"})).unwrap();
    assert!(h.effects.iter().any(|e| matches!(e,
        Effect::WithdrawApproval { key, .. } if key == "deploy:prod")));
    for bad in ["", "bad key", "=input."] {
        let issues = validate(&make(bad), &Environment::default());
        assert!(
            issues
                .iter()
                .any(|i| i.severity == Severity::Error && i.path.contains("withdrawApproval.key")),
            "{bad}: {issues:?}"
        );
    }
    assert!(Harness::start(make("=input.key"), json!({"key":"bad key"})).is_err());
    assert!(
        serde_json::from_value::<daimyo_types::machine::Action>(json!({
            "withdrawApproval":{"key":"deploy","instance":"someone-else"}
        }))
        .is_err()
    );
}

// INV-APPROVAL-1: `requestApproval` is decided whole (key, title and message
// evaluated; decisions defaulted; deadline fixed from the clock), and its
// end arrives as `approvalResolved` named by the key.
#[test]
fn a_request_approval_is_decided_whole_and_its_end_is_an_event() {
    let def = gated(json!({
        "key": "='deploy:' + data.env", "title": "='Deploy to ' + data.env",
        "message": "'Ship ' + input.sha + '?'", "timeout": "1h",
        "form": {"type": "object", "properties": {"reason": {"type": "string"}}},
        "assignees": ["user:alice", "group:release"], "bind": "approval"}));
    assert!(
        validate(&def, &Environment::default())
            .iter()
            .all(|i| i.severity != Severity::Error)
    );
    let mut h = Harness::start(def.clone(), json!({"sha": "abc123"})).unwrap();
    let Some(Effect::RequestApproval {
        key,
        title,
        message,
        decisions,
        form,
        assignees,
        expires_at,
        bind,
        ..
    }) = h
        .effects
        .iter()
        .find(|e| matches!(e, Effect::RequestApproval { .. }))
        .cloned()
    else {
        panic!("no requestApproval effect: {:?}", h.effects)
    };
    assert_eq!(key, "deploy:prod");
    assert_eq!(title, "Deploy to prod");
    assert_eq!(message.as_deref(), Some("Ship abc123?"));
    assert_eq!(decisions, ["approve", "deny"], "the default decisions");
    assert_eq!(form["properties"]["reason"]["type"], "string");
    assert_eq!(assignees, ["user:alice", "group:release"]);
    assert_eq!(expires_at, Some(h.host.now + TimeDelta::hours(1)));
    assert_eq!(bind.as_deref(), Some("approval"));

    // Another key is left for other handlers; the right one moves it.
    let mut other = item(
        EventKind::ApprovalResolved,
        Some("deploy:staging"),
        json!({}),
    );
    other.author_kind = AuthorKind::User;
    h.send(other).unwrap();
    assert_eq!(h.state(), "asking");
    h.send(item(
        EventKind::ApprovalResolved,
        Some("deploy:prod"),
        json!({"approvalId": "01J", "key": "deploy:prod", "state": "resolved",
               "decision": "approve", "values": {"reason": "green"},
               "resolvedBy": "user:alice"}),
    ))
    .unwrap();
    assert_eq!(h.state(), "deploying");
    assert_eq!(h.data()["approvedBy"], "user:alice");
    assert_eq!(h.data()["reason"], "green");

    // An expiry (or a denial) takes the other edge.
    let mut h = Harness::start(def, json!({"sha": "abc123"})).unwrap();
    h.send(item(
        EventKind::ApprovalResolved,
        Some("deploy:prod"),
        json!({"state": "expired", "decision": null}),
    ))
    .unwrap();
    assert_eq!(h.state(), "stopped");
}

// A key or decision that cannot be stored fails the decision; static
// validation refuses what it can see: assignees from CEL (no event names
// its own approver), bad keys, duplicate decisions, a form that is not an
// object schema, a timeout past 30 days, a dotted bind.
#[test]
fn request_approval_validation_refuses_what_cannot_run() {
    let host = HostContext {
        now: chrono::Utc::now(),
        ceiling: Capabilities::default(),
    };
    let bad_key = gated(json!({"key": "='bad key ' + data.env", "title": "t"}));
    let err = daimyo_machine::eval::start(&bad_key, json!({}), &host).unwrap_err();
    assert!(err.contains("requestApproval.key"), "{err}");

    let errors = |request: Value| -> Vec<String> {
        validate(&gated(request), &Environment::default())
            .into_iter()
            .filter(|i| i.severity == Severity::Error)
            .map(|i| i.path)
            .collect()
    };
    for (request, path) in [
        (
            json!({"key": "has space", "title": "t"}),
            "requestApproval.key",
        ),
        (
            json!({"key": "=data.", "title": "t"}),
            "requestApproval.key",
        ),
        (json!({"key": "k", "title": " "}), "requestApproval.title"),
        (
            json!({"key": "k", "title": "t", "message": "'a' +"}),
            "requestApproval.message",
        ),
        (
            json!({"key": "k", "title": "t", "decisions": ["ok", "ok"]}),
            "requestApproval.decisions",
        ),
        (
            json!({"key": "k", "title": "t", "assignees": ["=event.payload.who"]}),
            "requestApproval.assignees[0]",
        ),
        (
            json!({"key": "k", "title": "t", "assignees": ["alice"]}),
            "requestApproval.assignees[0]",
        ),
        (
            json!({"key": "k", "title": "t", "form": {"type": "string"}}),
            "requestApproval.form",
        ),
        (
            json!({"key": "k", "title": "t", "form": {"type": 7}}),
            "requestApproval.form",
        ),
        (
            json!({"key": "k", "title": "t", "timeout": "800h"}),
            "requestApproval.timeout",
        ),
        (
            json!({"key": "k", "title": "t", "bind": "a.b"}),
            "requestApproval.bind",
        ),
    ] {
        let found = errors(request.clone());
        assert!(
            found.iter().any(|p| p.ends_with(path)),
            "{request} should fail at {path}: {found:?}"
        );
    }
    assert!(errors(json!({"key": "deploy:prod", "title": "Deploy"})).is_empty());
}

#[test]
fn call_fence_must_name_an_acquired_lease() {
    let def = |name: &str| {
        serde_json::from_value::<MachineDef>(json!({
            "initial":"run","states":{"run":{"enter":[
                {"acquireLease":{"name":"write","resource":"repo"}},
                {"call":{"grant":"api","path":"'/v1'","fence":name}}
            ]}}
        }))
        .unwrap()
    };
    let issues = |name| {
        validate(&def(name), &Environment::default())
            .into_iter()
            .any(|i| i.path == "call.fence")
    };
    assert!(issues("missing"));
    assert!(!issues("write"));
}

#[test]
fn outbox_receipts_capture_the_trigger_once_and_preserve_legacy_actions() {
    let def:MachineDef=serde_json::from_value(json!({"initial":"watch","states":{"watch":{"on":[{
        "event":{"kind":"signal","name":"start"},"actions":[
            {"requestBoard":{"title":"silent"}},
            {"requestBoard":{"title":"named","name":"issued","correlation":"event.payload.id"}},
            {"requestBoardMany":{"items":"[{'key':'a','title':'a'}]","name":"batch"}},
            {"settleBoard":{"item":"'item'","outcome":"done","name":"finished"}},
            {"cancelBoard":{"item":"'item'","name":"stopped"}},
            {"requestApproval":{"key":"k","title":"Approve","name":"opened"}},
            {"recruit":{"role":"dev","name":"joined"}},
            {"retire":{"name":"dev-1","completion":{"name":"left"}}},
            {"retire":{"name":"dev-2"}}
        ]},{"event":{"kind":"effectEnded","name":"issued"},"assign":{"seen":"event.payload.correlation"}}]}}})).unwrap();
    let mut h = Harness::start(def, json!({})).unwrap();
    let mut start = item(EventKind::Signal, Some("start"), json!({"id":{"wave":2}}));
    start.hop = 3;
    start.trust = AgentTrust::External;
    h.send(start).unwrap();
    let effects = serde_json::to_value(&h.effects).unwrap();
    let named: Vec<_> = effects
        .as_array()
        .unwrap()
        .iter()
        .filter_map(|e| e.get("completion"))
        .collect();
    assert_eq!(
        named
            .iter()
            .map(|n| n["name"].as_str().unwrap())
            .collect::<Vec<_>>(),
        [
            "issued", "batch", "finished", "stopped", "opened", "joined", "left"
        ]
    );
    assert_eq!(named[0]["correlation"], json!({"wave":2}));
    assert_eq!(named[0]["hop"], 4);
    assert_eq!(named[0]["trust"], "external");
    assert!(named[1]["correlation"].is_null());
    assert_eq!(
        serde_json::from_value::<Vec<Effect>>(effects).unwrap(),
        h.effects
    );
    h.send(item(
        EventKind::EffectEnded,
        Some("issued"),
        json!({"correlation":123}),
    ))
    .unwrap();
    assert_eq!(h.data()["seen"], 123);
}

#[test]
fn completion_validation_refuses_unroutable_or_lossy_correlations() {
    let machine = |request: Value| -> MachineDef {
        serde_json::from_value(json!({"initial":"watch","states":{"watch":{"enter":[{"requestBoard":request}],"on":[]}}})).unwrap()
    };
    for request in [
        json!({"title":"t","name":"bad key"}),
        json!({"title":"t","name":""}),
        json!({"title":"t","name":"issued","correlation":"data."}),
        json!({"title":"t","correlation":"'unroutable'"}),
    ] {
        assert!(
            validate(&machine(request), &Environment::default())
                .iter()
                .any(|i| i.severity == Severity::Error)
        );
    }
    let prefixed = machine(json!({"title":"t","name":"issued","correlation":"=input.id"}));
    assert!(
        validate(&prefixed, &Environment::default())
            .iter()
            .any(|i| i.severity == Severity::Error && i.path.ends_with(".correlation"))
    );
    assert!(Harness::start(prefixed, json!({"id":42})).is_err());
    let def = machine(json!({"title":"t","name":"issued","correlation":"input.id"}));
    for id in [json!("z".repeat(4097)), json!({"password":"private"})] {
        assert!(Harness::start(def.clone(), json!({"id":id})).is_err());
    }
}

#[test]
fn investigator_verifier_reviewer_dispatch_matches_literal_turns() {
    for ops in [
        ["investigate", "diagnose-ci"],
        ["verify-live", "measure-outcome"],
        ["review-security", "review-database"],
    ] {
        let mut def: MachineDef = serde_json::from_value(json!({
            "initial":"idle","states":{"idle":{"on":[{"event":{"kind":"board"},"to":"working",
            "actions":[{"runTurn":{"select":{"expr":"event.payload.item.input.op","allowed":ops},"input":"event.payload.item.input"}}]}]},
            "working":{"capabilities":{"operations":ops},"context":"isolated"}}})).unwrap();
        let event = |op: Value| {
            item(
                EventKind::Board,
                Some("assigned"),
                json!({"item":{"input":{"op":op}}}),
            )
        };
        let run = |def: MachineDef, op| {
            let mut h = Harness::start(def, Value::Null).unwrap();
            h.send(event(op))?;
            if h.decisions
                .last()
                .unwrap()
                .settled
                .iter()
                .any(|s| s.status == Settlement::DeadLetter)
            {
                assert!(
                    !h.effects
                        .iter()
                        .any(|e| matches!(e, Effect::RunTurn { .. }))
                );
                return Err("dead letter".into());
            }
            assert!(matches!(h.effects.last(), Some(Effect::RunTurn { .. })));
            Ok::<_, String>(h.effects)
        };
        for op in ops {
            let mut literal = def.clone();
            let turn = &mut literal.states.get_mut("idle").unwrap().on[0].actions[0];
            *turn = serde_json::from_value(
                json!({"runTurn":{"operation":op,"input":"event.payload.item.input"}}),
            )
            .unwrap();
            assert_eq!(
                run(def.clone(), json!(op)).unwrap(),
                run(literal, json!(op)).unwrap()
            );
        }
        for invalid in [json!("other"), Value::Null, json!(1)] {
            assert!(run(def.clone(), invalid).is_err());
        }
        let env = Environment {
            operations: [ops[0].to_owned()].into(),
            ..Default::default()
        };
        assert!(
            validate(&def, &env)
                .iter()
                .any(|i| i.message.contains("declares no operation"))
        );
        def.states.get_mut("working").unwrap().capabilities = Some(Capabilities {
            operations: Some(vec![ops[0].to_string()]),
            ..Default::default()
        });
        assert!(run(def, json!(ops[1])).is_err());
    }
}

#[test]
fn builder_and_intent_locals_capture_old_values_while_derived_reads_current_data() {
    let def:MachineDef=serde_json::from_value(json!({
        "initial":"work","data":{"initial":{"ciFailures":"0","ownerAsks":"[{'key':'q','owner':'lead'}]"}},
        "derived":{"count":"data.ciFailures","next":"derived('count') + 1","unused":"data.missing.field"},
        "states":{"work":{"on":[{"event":{"kind":"signal"},
        "let":[{"name":"next","value":"derived('next')"},{"name":"ask","value":"data.ownerAsks.filter(a,a.key == event.payload.key)[0]"},{"name":"who","value":"local.ask.owner"}],
        "when":"local.next == 1 && (true || derived('unused'))",
        "assign":{"ciFailures":"local.next","ownerAsks":"[]"},
        "actions":[{"runTurn":{"input":"[local.next, derived('next'),local.who]"}}]}]}}
    })).unwrap();
    assert!(
        validate(&def, &Environment::default())
            .iter()
            .all(|i| i.severity != Severity::Error)
    );
    let mut h = Harness::start(def, Value::Null).unwrap();
    h.send(item(EventKind::Signal, None, json!({"key":"q"})))
        .unwrap();
    assert_eq!(h.data(), &json!({"ciFailures":1,"ownerAsks":[]}));
    assert!(
        matches!(h.effects.last(),Some(Effect::RunTurn{input,..}) if input==&json!([1,2,"lead"]))
    );
}

#[test]
fn reject_binding_cycles_bad_scope_and_forward_references() {
    for source in [
        "event.payload",
        "local.x",
        "derived('b')",
        "derived('missing')",
        "derived(input.key)",
        "[1].map(x,event.payload)",
    ] {
        let mut def = builder();
        def.derived.insert("a".into(), source.into());
        def.derived.insert("b".into(), "derived('a')".into());
        assert!(
            validate(&def, &Environment::default())
                .iter()
                .any(|i| i.path.starts_with("derived") && i.severity == Severity::Error),
            "{source}"
        );
    }
    let mut def = builder();
    def.states.get_mut("studying").unwrap().on[0].bindings =
        serde_json::from_value(json!([{"name":"x","value":"local.y"},{"name":"y","value":"1"}]))
            .unwrap();
    assert!(
        validate(&def, &Environment::default())
            .iter()
            .any(|i| i.message.contains("local.y"))
    );
}

#[test]
fn launch_retry_policy_is_bounded_and_explicit() {
    let action = |attempts, on: Value| json!({"runTurn":{"retry":{"attempts":attempts,"on":on,"backoff":{"initial":"5s","max":"12s"}}}});
    for invalid in ["lost", "agent_error", "crash", "timeout", "canceled"] {
        assert!(
            serde_json::from_value::<daimyo_types::machine::Action>(action(2, json!([invalid])))
                .is_err()
        );
    }
    for attempts in [1, 17] {
        let mut def = builder();
        def.states.get_mut("studying").unwrap().enter =
            serde_json::from_value(json!([action(attempts, json!(["start"]))])).unwrap();
        assert!(Harness::start(def, json!({"branch":"b"})).is_err());
    }
    let policy: daimyo_types::machine::TurnRetry =
        serde_json::from_value(action(4, json!(["start"]))["runTurn"]["retry"].clone()).unwrap();
    assert_eq!(
        [1, 2, 3].map(|n| policy.backoff.delay_seconds(n)),
        [5, 10, 12]
    );
}

#[test]
fn lead_and_intent_groups_replay_as_inline_actions_with_private_locals() {
    let grouped = json!({"initial":"idle","actionGroups":{
        "dispatch":{"params":["op"],"actions":[{"runTurn":{"select":{"expr":"local.op","allowed":["plan","clarify"]},"input":"event.payload"}}]},
        "work":{"params":["id"],"actions":[{"use":{"group":"dispatch","args":{"op":"local.id"}}},
            {"requestBoard":{"title":"Follow up","name":"issued","correlation":"local.id"}}]}
    },"states":{"idle":{"on":[{"event":{"kind":"signal"},"to":"planning",
        "let":[{"name":"id","value":"event.payload.key"}],
        "actions":[{"use":{"group":"work","args":{"id":"'plan'"}}},{"cancelBoard":{"item":"local.id"}}]}]},
        "planning":{"capabilities":{"operations":["plan","clarify"]}}}});
    let run = |v: Value| {
        let def: MachineDef = serde_json::from_value(v).unwrap();
        assert!(
            daimyo_machine::validate::errors(&validate(&def, &Environment::default())).is_empty()
        );
        let mut h = Harness::start(def, Value::Null).unwrap();
        h.send(item(EventKind::Signal, None, json!({"key":"old"})))
            .unwrap();
        assert_eq!(h.state(), "planning");
        assert_eq!(h.turns().len(), 1);
        h.decisions
    };
    let mut inline = grouped.clone();
    inline["states"]["idle"]["on"][0]["actions"] = json!([
        {"runTurn":{"operation":"plan","input":"event.payload"}},
        {"requestBoard":{"title":"Follow up","name":"issued","correlation":"'plan'"}},
        {"cancelBoard":{"item":"'old'"}}]);
    let decisions = run(grouped.clone());
    assert_eq!(decisions, run(inline));
    assert_eq!(decisions, run(grouped));
}

#[test]
fn groups_cannot_hide_escalation_recursion_or_unbounded_expansion() {
    let call = json!({"use":{"group":"g"}});
    let mut v = json!({"initial":"a","states":{"a":{"enter":[call],"capabilities":{"operations":["read"]}}},
        "actionGroups":{"g":{"actions":[{"runTurn":{"operation":"write"}}]}}});
    let reject = |v: &Value, why: &str| {
        let def: MachineDef = serde_json::from_value(v.clone()).unwrap();
        let errors =
            daimyo_machine::validate::errors(&validate(&def, &Environment::default())).join(" ");
        assert!(
            errors.contains("states.a.enter[0].use(g)") && errors.contains(why),
            "{errors}"
        );
        assert!(Harness::start(def, Value::Null).is_err());
    };
    reject(&v, "capabilities");
    v["actionGroups"]["g"]["actions"] = json!([call]);
    reject(&v, "recursive");
    v["actionGroups"]["g"]["actions"] = json!(vec![json!({"runTurn":{"operation":"read"}}); 256]);
    reject(&v, "256");
    v["actionGroups"]["g"]["actions"] = json!([{"runTurn":{"input":"local.undeclared"}}]);
    reject(&v, "unknown local");
    v["actionGroups"]["g"]["actions"] = json!([{"use":{"group":"missing"}}]);
    reject(&v, "unknown action group");
}

#[test]
fn group_depth_and_atomicity_include_nested_calls() {
    let mut def = json!({"initial":"a","states":{"a":{"on":[{"event":{"kind":"signal"},
        "assign":{"n":"1"},"actions":[{"use":{"group":"g0"}}]}]}},"actionGroups":{}});
    for i in 0..8 {
        def["actionGroups"][format!("g{i}")] =
            json!({"actions":[{"use":{"group":format!("g{}",i+1)}}]});
    }
    def["actionGroups"]["g8"] = json!({"actions":[]});
    let machine: MachineDef = serde_json::from_value(def.clone()).unwrap();
    assert!(
        validate(&machine, &Environment::default())
            .iter()
            .any(|i| i.message.contains("deeper than 8"))
    );
    def["actionGroups"]["g7"] = json!({"actions":[{"requestBoard":{"title":"must roll back"}},{"runTurn":{"input":"data.unset"}}]});
    let mut h = Harness::start(serde_json::from_value(def).unwrap(), Value::Null).unwrap();
    let before = h.effects.clone();
    h.send(item(EventKind::Signal, None, json!({}))).unwrap();
    assert_eq!(h.effects, before);
    assert_eq!(h.data(), &json!({}));
    let reason = h.decisions.last().unwrap().settled[0]
        .reason
        .as_deref()
        .unwrap();
    assert!(reason.contains("on[0].actions[0].use(g0)") && reason.contains("use(g7)"));
}

#[test]
fn groups_expose_lease_requirements_to_host_scans() {
    let m:MachineDef=serde_json::from_value(json!({"initial":"idle",
        "actionGroups":{"lock":{"actions":[{"acquireLease":{"name":"branch","resource":"branch/main","grants":["write"]}}]}},
        "states":{"idle":{"enter":[{"use":{"group":"lock"}}]}}})).unwrap();
    assert_eq!(caps::withheld_grants(&m, &[]), vec!["write"]);
    assert!(caps::withheld_grants(&m, &["branch".into()]).is_empty());
}

#[test]
fn pending_context_survives_a_carry_transition_for_exactly_one_turn() {
    for (from, to, policy) in [
        ("idle", "studying", ContextPolicy::Isolated),
        ("dormant", "clarifying", ContextPolicy::Compact),
    ] {
        let def = serde_json::from_value(json!({
            "initial": from,
            "states": {
                (from): {"context": policy, "on": [
                    {"event":{"kind":"signal","name":"wake"}, "to":to, "actions":[{"runTurn":{}}]}
                ]},
                (to): {"on": [
                    {"event":{"kind":"turnEnded"}, "actions":[{"runTurn":{}}]}
                ]}
            }
        }))
        .unwrap();
        let mut h = Harness::start(def, Value::Null).unwrap();
        assert_eq!(h.snapshot.pending_context, Some(policy));
        h.send(item(EventKind::Signal, Some("wake"), Value::Null))
            .unwrap();
        assert_eq!(h.state(), to);
        assert!(
            matches!(h.turns().as_slice(), [Effect::RunTurn {context, ..}] if *context == policy)
        );
        assert_eq!(h.snapshot.pending_context, None);
        h.end_turn("succeeded", Value::Null).unwrap();
        assert!(matches!(
            h.turns().as_slice(),
            [
                _,
                Effect::RunTurn {
                    context: ContextPolicy::Carry,
                    ..
                }
            ]
        ));
    }
}

#[test]
fn pending_context_only_escalates_across_turnless_visits() {
    use ContextPolicy::{Carry, Compact, Isolated};
    let def = serde_json::from_value(json!({
        "initial":"carry",
        "states":{
            "carry":{"on":[{"event":{"kind":"signal","name":"next"},"to":"compact"}]},
            "compact":{"context":"compact","on":[{"event":{"kind":"signal","name":"next"},"to":"bridge"}]},
            "bridge":{"on":[{"event":{"kind":"signal","name":"next"},"to":"isolated"}]},
            "isolated":{"context":"isolated","on":[
                {"event":{"kind":"signal","name":"next"},"to":"carry"},
                {"event":{"kind":"signal","name":"weaker"},"to":"compact"}
            ]}
        }
    })).unwrap();
    let mut h = Harness::start(def, Value::Null).unwrap();
    assert_eq!(h.snapshot.pending_context, None);
    for (signal, state, expected) in [
        ("next", "compact", Compact),
        ("next", "bridge", Compact),
        ("next", "isolated", Isolated),
        ("next", "carry", Isolated),
        ("next", "compact", Isolated),
        ("next", "bridge", Isolated),
        ("next", "isolated", Isolated),
        ("weaker", "compact", Isolated),
    ] {
        h.send(item(EventKind::Signal, Some(signal), Value::Null))
            .unwrap();
        assert_eq!(h.state(), state);
        assert_eq!(h.snapshot.pending_context, Some(expected));
    }
    assert!(h.turns().is_empty());
    h.send(item(EventKind::Message, None, json!({"text":"continue"})))
        .unwrap();
    assert!(matches!(
        h.turns().as_slice(),
        [Effect::RunTurn {
            context: Isolated,
            ..
        }]
    ));
    assert_eq!(h.snapshot.pending_context, None);
    h.end_turn("succeeded", Value::Null).unwrap();
    h.send(item(EventKind::Message, None, json!({"text":"again"})))
        .unwrap();
    assert!(matches!(
        h.turns().as_slice(),
        [_, Effect::RunTurn { context: Carry, .. }]
    ));
}

#[test]
fn supervision_checks_workflow_wrappers_even_in_filters_and_pins_the_contract() {
    let mut graph = json!({"version":2,"maxLifetime":"1h","initial":"waiting","onError":"done",
        "workflowOutputs":{"work":{"type":"object","properties":{"outcome":{"type":"string"}}}},
        "states":{"waiting":{"timeout":{"after":"10m","to":"done"},
        "enter":[{"requestBoard":{"title":"Inspect"}}],
        "on":[{"event":{"kind":"board","filter":"event.payload.item.result.outcome == 'ok'"},"to":"done"}]},
        "done":{"terminal":true}}});
    let check = |value: &Value| {
        daimyo_machine::validate::errors(&validate(
            &serde_json::from_value(value.clone()).unwrap(),
            &Environment::default(),
        ))
    };
    for bad in [
        "event.payload.item.result.outcome",
        "event.payload.item.result['outcome']",
        "event.payload.item.result.work.outcome",
    ] {
        graph["states"]["waiting"]["on"][0]["event"]["filter"] = json!(format!("{bad} == 'ok'"));
        assert!(check(&graph).iter().any(|s| s.contains("outcome")), "{bad}");
    }
    graph["states"]["waiting"]["on"][0]["event"]["filter"] =
        json!("event.payload.item.result.work.output.outcome == 'ok'");
    assert_eq!(check(&graph), Vec::<String>::new());
    let mut wrong = graph.clone();
    wrong["states"]["waiting"]["on"][0]["event"]["filter"] =
        json!("event.payload.item.result.work.output.outcome == 3");
    assert!(!check(&wrong).is_empty());
    let h = Harness::start(serde_json::from_value(graph.clone()).unwrap(), json!({})).unwrap();
    assert!(h.effects.iter().any(|e|matches!(e,Effect::RequestBoard{result_schema:Some(s),..} if s["properties"]["work"]["properties"]["output"]["type"]=="object")));
    graph["states"]["waiting"]["timeout"] = Value::Null;
    assert!(!check(&graph).is_empty());
}

#[test]
fn supervision_chaos_poisoned_batch_cannot_commit_another_winner() {
    let def: MachineDef = serde_json::from_value(
        json!({"version":2,"maxLifetime":"1h","initial":"waiting","allowUntyped":true,
        "states":{"waiting":{"timeout":{"after":"5m","to":"done"},"on":[
            {"event":{"kind":"signal","filter":"event.payload.ok"},"to":"done"}]},
        "done":{"terminal":true}}}),
    )
    .unwrap();
    for order in
        daimyo_machine::testing::permutations(&[json!({"ok":true}), json!({}), json!({"ok":false})])
    {
        let h = Harness::start(def.clone(), json!({})).unwrap();
        let events: Vec<_> = order
            .into_iter()
            .enumerate()
            .map(|(i, v)| {
                let mut it = item(EventKind::Signal, Some("x"), v);
                it.id = i.to_string();
                it
            })
            .collect();
        let batch = daimyo_machine::settle(&def, &h.snapshot, &events, &h.host, 32).unwrap();
        assert_eq!(batch.len(), 1);
        assert!(batch[0].effects.is_empty());
        assert_eq!(batch[0].snapshot, h.snapshot);
        assert_eq!(batch[0].settled[0].status, Settlement::DeadLetter);
    }
}

fn supervised_errors(graph: &Value) -> Vec<String> {
    daimyo_machine::validate::errors(&validate(
        &serde_json::from_value(graph.clone()).unwrap(),
        &Environment::default(),
    ))
}

#[test]
fn supervision_projections_and_failure_handlers_are_checked_at_destination() {
    let mut graph = json!({"version":2,"maxLifetime":"2h","initial":"idle",
 "actionGroups":{"dispatch":{"actions":[{"call":{"grant":"api","name":"lookup","path":"'/x'"}}]}},
 "states":{"idle":{"timeout":{"after":"1h","to":"done"},"on":[
 {"event":{"kind":"signal"},"when":"board.groups.wave.quiescent && board.groups.wave.impossible == 0 && members['worker'].busy && memberList[0].alias == 'worker' && leases.build.token > 0 && sandboxes.dev.state == 'ready' && board.items[0].status == 'done' && board.counts.done > 0","to":"busy","actions":[{"use":{"group":"dispatch"}}]},
 {"event":{"kind":"callEnded"},"to":"done"}]},
 "busy":{"timeout":{"after":"1h","to":"done"},"on":[{"event":{"kind":"callEnded","name":"lookup"},"when":"!event.payload.ok","to":"done"}]},
 "done":{"terminal":true}}});
    assert_eq!(supervised_errors(&graph), Vec::<String>::new());
    for guard in [
        "board.groups.x.typo",
        "members.x.missing",
        "leases.a.token == 'text'",
        "memberList[0].unknown",
        "memberList.exists(m, m.busy == 1)",
        "board.items.exists(i, i.typo)",
        "sandboxes.x.unknown",
        "board.items[0].version == true",
    ] {
        let mut bad = graph.clone();
        bad["states"]["idle"]["on"][0]["when"] = json!(guard);
        assert!(!supervised_errors(&bad).is_empty(), "{guard}");
    }
    for guard in ["event.payload.ok", "event.payload.ok == true"] {
        graph["states"]["busy"]["on"][0]["when"] = json!(guard);
        assert!(
            supervised_errors(&graph)
                .iter()
                .any(|e| e.contains("failure handler in busy"))
        );
    }
}

#[test]
fn supervision_generation_is_decided_before_dispatch() {
    let mut graph = json!({"version":2,"initial":"write","onError":"done","maxLifetime":"1h",
 "data":{"schema":{"type":"object","properties":{"generation":{"type":"integer"}}},"initial":{"generation":"2"}},
 "derived":{"next":"data.generation + 1"},
 "states":{"write":{"timeout":{"after":"1m","to":"done"},"enter":[{"call":{"grant":"api","method":"POST","path":"'/write'","mutation":{"kind":"deduplicated","resource":"'doc'","operation":"save","inputs":"{'revision':2}","generation":"derived('next')"}}}]},
 "done":{"terminal":true}}});
    assert_eq!(supervised_errors(&graph), Vec::<String>::new());
    let h = Harness::start(serde_json::from_value(graph.clone()).unwrap(), json!({})).unwrap();
    assert!(h.effects.iter().any(
        |e| matches!(e,Effect::Call{mutation:Some(m),idempotent:true,..} if m["generation"]==3)
    ));
    for expr in ["event.payload.n", "visit", "board.total", "local.counter"] {
        graph["states"]["write"]["enter"][0]["call"]["mutation"]["generation"] = json!(expr);
        assert!(
            supervised_errors(&graph)
                .iter()
                .any(|e| e.contains("generation")),
            "{expr}"
        );
    }
    graph["states"]["write"]["enter"][0]["call"]["mutation"]["generation"] =
        json!("derived('next')");
    graph["derived"]["next"] = json!("board.total");
    assert!(
        supervised_errors(&graph)
            .iter()
            .any(|e| e.contains("generation"))
    );
}

#[test]
fn supervision_fanout_pins_each_workflow_independently() {
    let graph = json!({"version":2,"initial":"wait","onError":"done","maxLifetime":"1h",
 "workflowMemberOutputs":{"alpha":{"a":{"type":"string"}},"beta":{"b":{"type":"boolean"}}},
 "states":{"wait":{"timeout":{"after":"5m","to":"done"},"enter":[{"requestBoardMany":{"items":"[{'key':'a','title':'A','assignee':'alpha'}, {'key':'b','title':'B','assignee':'beta'}]"}}],
 "on":[{"event":{"kind":"board","filter":"event.payload.item.result.b.output"},"to":"done"}]},
 "done":{"terminal":true}}});
    assert_eq!(supervised_errors(&graph), Vec::<String>::new());
    let h = Harness::start(serde_json::from_value(graph).unwrap(), json!({})).unwrap();
    let items = h
        .effects
        .iter()
        .find_map(|e| {
            if let Effect::RequestBoardMany { items, .. } = e {
                Some(items)
            } else {
                None
            }
        })
        .unwrap();
    for (item, id) in items.iter().zip(["a", "b"]) {
        assert_eq!(
            item.result_schema.as_ref().unwrap()["required"],
            json!([id])
        );
    }
}

#[test]
fn supervision_approval_inside_group_is_a_visible_wait() {
    let graph = json!({"version":2,"initial":"ask","maxLifetime":"1h","onError":"done",
 "actionGroups":{"question":{"actions":[{"requestApproval":{"key":"decision","title":"Proceed?"}}]}},
 "states":{"ask":{"enter":[{"use":{"group":"question"}}],"on":[{"event":{"kind":"approvalResolved"},"when":"event.payload.state == 'resolved'","to":"done"}]},"done":{"terminal":true}}});
    assert_eq!(supervised_errors(&graph), Vec::<String>::new());
}

#[test]
fn supervision_handler_errors_settle_the_original_without_effects() {
    for broken in [
        json!({"let":[{"name":"x","value":"event.payload.missing.x"}]}),
        json!({"assign":{"x":"event.payload.missing.x"}}),
        json!({"actions":[{"emit":{"name":"early"}},{"emit":{"name":"bad","input":"event.payload.missing.x"}}]}),
    ] {
        let mut handler = broken;
        handler["event"] = json!({"kind":"signal"});
        handler["to"] = json!("done");
        let graph:MachineDef=serde_json::from_value(json!({"version":2,"initial":"wait","maxLifetime":"1h","allowUntyped":true,
            "states":{"wait":{"timeout":{"after":"5m","to":"done"},"on":[handler]},"done":{"terminal":true}}})).unwrap();
        let h = Harness::start(graph.clone(), Value::Null).unwrap();
        let event = item(EventKind::Signal, Some("start"), json!({}));
        let step =
            daimyo_machine::evaluate(&graph, &h.snapshot, std::slice::from_ref(&event), &h.host)
                .unwrap();
        assert_eq!(step.settled[0].status, Settlement::DeadLetter);
        assert_eq!(step.settled[0].id, event.id);
        assert_eq!(step.snapshot, h.snapshot);
        assert!(step.transition.is_none() && step.effects.is_empty());
    }
}

#[test]
fn timed_out_is_absent_until_fired_persists_overwrites_and_omits_turn_started_when_no_turn() {
    let def: MachineDef = serde_json::from_value(json!({
        "initial": "studying",
        "data": {"initial": {"seenBefore": "false", "afterFirst": "{}", "afterSecond": "{}"}},
        "states": {
            "studying": {
                "timeout": {"after": "3h", "to": "recovering"},
                "on": [
                    {"event": {"kind": "signal", "name": "check"},
                     "assign": {"seenBefore": "has(machine.timedOut)"}}
                ]
            },
            "recovering": {
                "timeout": {"after": "1h", "to": "done"},
                "on": [
                    {"event": {"kind": "signal", "name": "read"},
                     "assign": {"afterFirst": "machine.timedOut"}}
                ]
            },
            "done": {
                "on": [
                    {"event": {"kind": "signal", "name": "read"},
                     "assign": {"afterSecond": "machine.timedOut"}}
                ]
            }
        }
    }))
    .unwrap();

    let mut h = Harness::start(def.clone(), Value::Null).unwrap();
    assert!(!has_timed_out(&def, &h.snapshot));
    h.send(item(EventKind::Signal, Some("check"), json!({})))
        .unwrap();
    assert_eq!(h.data()["seenBefore"], json!(false));

    // Timeout fires with a started turn and excluded queue wait.
    h.send(item(
        EventKind::Timeout,
        None,
        json!({
            "state": "studying",
            "visit": 1,
            "queueWaitSecs": 12120,
            "turnStarted": true
        }),
    ))
    .unwrap();
    assert_eq!(h.state(), "recovering");
    h.send(item(EventKind::Signal, Some("read"), json!({})))
        .unwrap();
    assert_eq!(
        h.data()["afterFirst"],
        json!({
            "state": "studying",
            "afterSecs": 10800,
            "queueWaitSecs": 12120,
            "turnStarted": true
        })
    );

    // Second timeout in a visit with no turn overwrites timedOut and omits turnStarted.
    h.send(item(
        EventKind::Timeout,
        None,
        json!({"state": "recovering", "visit": 2, "queueWaitSecs": 0}),
    ))
    .unwrap();
    assert_eq!(h.state(), "done");
    h.send(item(EventKind::Signal, Some("read"), json!({})))
        .unwrap();
    assert_eq!(
        h.data()["afterSecond"],
        json!({
            "state": "recovering",
            "afterSecs": 3600,
            "queueWaitSecs": 0
        })
    );
    assert!(h.data()["afterSecond"].get("turnStarted").is_none());

    // Timeout with an unstarted turn records turnStarted: false.
    let mut h2 = Harness::start(def, Value::Null).unwrap();
    h2.send(item(
        EventKind::Timeout,
        None,
        json!({
            "state": "studying",
            "visit": 1,
            "queueWaitSecs": 600,
            "turnStarted": false
        }),
    ))
    .unwrap();
    assert_eq!(
        serde_json::to_value(h2.snapshot.timed_out.as_ref().unwrap()).unwrap(),
        json!({
            "state": "studying",
            "afterSecs": 10800,
            "queueWaitSecs": 600,
            "turnStarted": false
        })
    );
}

fn has_timed_out(def: &MachineDef, snap: &daimyo_machine::eval::Snapshot) -> bool {
    let scope = daimyo_machine::eval::scope_of(def, snap);
    daimyo_expr::Expr::compile("has(machine.timedOut)")
        .unwrap()
        .eval_bool(&scope, "test")
        .unwrap()
}

#[test]
fn old_snapshot_without_timed_out_loads() {
    let legacy = json!({
        "state": "studying",
        "data": {},
        "input": null,
        "visit": 1,
        "transitions": 0,
        "turnInFlight": false,
        "completed": false
    });
    let snap: daimyo_machine::eval::Snapshot = serde_json::from_value(legacy).unwrap();
    assert_eq!(snap.timed_out, None);
    let def: MachineDef = serde_json::from_value(json!({
        "initial": "studying",
        "states": {"studying": {}}
    }))
    .unwrap();
    assert!(!has_timed_out(&def, &snap));
}

#[test]
fn board_links_resolve_from_data_and_survive_retry_serialization() {
    use daimyo_machine::eval::awaited_item;
    let expr = "has(data.request) ? data.request : ''";
    assert_eq!(awaited_item(expr, &json!({})), None);
    assert_eq!(awaited_item("data.request", &json!({})), None);
    let def = serde_json::from_value(json!({
        "initial":"working", "data":{"initial":{"request":"input.id"}},
        "states":{"working":{"enter":[{"runTurn":{"item":"data.request"}}],
            "timeout":{"after":"8h","awaitsItem":expr,"to":"expired"}},
            "expired":{"terminal":true}}
    }))
    .unwrap();
    let h = Harness::start(def, json!({"id":"item-a"})).unwrap();
    assert_eq!(awaited_item(expr, h.data()).as_deref(), Some("item-a"));
    let mut pinned = serde_json::to_value(h.turns()[0]).unwrap();
    assert_eq!(pinned["item"], "item-a");
    assert_eq!(
        &serde_json::from_value::<Effect>(pinned.clone()).unwrap(),
        h.turns()[0]
    );
    pinned.as_object_mut().unwrap().remove("item");
    assert!(matches!(
        serde_json::from_value::<Effect>(pinned).unwrap(),
        Effect::RunTurn { item: None, .. }
    ));
}

#[test]
fn a_strict_handler_reads_the_fields_of_a_board_refusal() {
    let errors = |field: &str| {
        let def: MachineDef = serde_json::from_value(json!({
            "version": 2, "maxLifetime": "1h", "initial": "watch",
            "states": {"watch": {"timeout": {"after":"1m", "to":"watch"}, "on": [{
                "event": {"kind": "board", "name": "effectFailed"},
                "assign": {"last": format!("event.payload.refusal.{field}")}
            }]}}
        }))
        .unwrap();
        validate(&def, &Environment::default())
            .into_iter()
            .filter(|i| i.severity == Severity::Error)
            .map(|i| i.path)
            .collect::<Vec<_>>()
    };
    for field in ["category", "itemKey", "actualBytes", "limitBytes"] {
        assert_eq!(errors(field), Vec::<String>::new(), "{field}");
    }
    assert_eq!(errors("content"), ["states.watch.on[0].assign.last"]);
}

#[test]
fn prepare_sandbox_validates_evaluates_and_guards_turn_arrival() {
    let commit = "0123456789abcdef0123456789abcdef01234567";
    let def: MachineDef = serde_json::from_value(json!({
        "version": 2,
        "maxLifetime": "1h",
        "allowUntyped": true,
        "initial": "preparing",
        "onError": "failed",
        "data": {"initial": {"repo": "'org/app'", "commit": format!("'{commit}'"), "podUid": "''"}},
        "states": {
            "preparing": {
                "timeout": {"after": "15m", "to": "failed"},
                "enter": [{
                    "prepareSandbox": {
                        "name": "prep",
                        "timeout": "5m",
                        "checkout": {
                            "path": "'repo'",
                            "repo": "data.repo",
                            "commit": "data.commit"
                        },
                        "commands": "['true', 'echo ok']"
                    }
                }],
                "on": [
                    {
                        "event": {"kind": "sandboxPrepared", "name": "prep"},
                        "when": "event.payload.ok == true",
                        "to": "ready",
                        "assign": {"podUid": "event.payload.sandbox.podUid"},
                        "actions": [{
                            "runTurn": {
                                "input": "{}",
                                "requireSandbox": {"podUid": "event.payload.sandbox.podUid"}
                            }
                        }]
                    },
                    {
                        "event": {"kind": "sandboxPrepared", "name": "prep"},
                        "when": "event.payload.ok == false",
                        "to": "failed"
                    }
                ]
            },
            "ready": {
                "timeout": {"after": "15m", "to": "failed"},
                "busy": {"mode": "steer"},
                "on": [
                    {"event": {"kind": "turnEnded"}, "to": "done"}
                ]
            },
            "done": {"terminal": true},
            "failed": {"terminal": true}
        }
    }))
    .unwrap();
    let issues = validate(&def, &Environment::default());
    assert!(
        !issues.iter().any(|i| i.severity == Severity::Error),
        "{issues:?}"
    );
    let mut h = Harness::start(def, json!({})).unwrap();
    assert!(matches!(
        h.effects.as_slice(),
        [
            Effect::EnterState { .. },
            Effect::PrepareSandbox {
                name,
                timeout_secs: 300,
                path,
                repo,
                commit: c,
                commands,
            }
        ] if name == "prep"
            && path == "repo"
            && repo == "org/app"
            && c == commit
            && commands == &vec!["true".to_owned(), "echo ok".to_owned()]
    ));

    // Late completion from an earlier visit is ignored in supervised mode.
    let mut late = item(
        EventKind::SandboxPrepared,
        Some("prep"),
        json!({"ok": false, "sourceVisit": 99}),
    );
    late.author_kind = AuthorKind::Engine;
    h.send(late).unwrap();
    assert_eq!(h.state(), "preparing");

    // Ready event triggers a queued turn (never steered) guarded by podUid.
    h.send(item(
        EventKind::SandboxPrepared,
        Some("prep"),
        json!({
            "ok": true,
            "commit": commit,
            "head": commit,
            "sandbox": {
                "id": "sbx-1",
                "slot": 0,
                "image": "img@sha256:aa",
                "podUid": "pod-uid-1"
            },
            "sourceVisit": 1
        }),
    ))
    .unwrap();
    assert_eq!(h.state(), "ready");
    assert!(matches!(
        h.turns().last().unwrap(),
        Effect::RunTurn {
            arrival: Arrival::Queue,
            require_sandbox_pod_uid: Some(uid),
            ..
        } if uid == "pod-uid-1"
    ));

    // Empty commands list is valid and produces an empty vector.
    let empty_cmds: MachineDef = serde_json::from_value(json!({
        "initial": "preparing",
        "states": {
            "preparing": {
                "enter": [{
                    "prepareSandbox": {
                        "name": "empty",
                        "timeout": "1m",
                        "checkout": {
                            "path": "'app'",
                            "repo": "'org/app'",
                            "commit": format!("'{commit}'")
                        },
                        "commands": "[]"
                    }
                }]
            }
        }
    }))
    .unwrap();
    let h_empty = Harness::start(empty_cmds, json!({})).unwrap();
    assert!(matches!(
        h_empty.effects.as_slice(),
        [
            Effect::EnterState { .. },
            Effect::PrepareSandbox { commands, .. }
        ] if commands.is_empty()
    ));

    // Reject path traversal and non-40-hex commits at evaluation time.
    let bad_path: MachineDef = serde_json::from_value(json!({
        "initial": "p",
        "states": {"p": {"enter": [{"prepareSandbox": {
            "name": "bad", "timeout": "1m",
            "checkout": {
                "path": "'../escape'",
                "repo": "'org/app'",
                "commit": format!("'{commit}'")
            }
        }}]}}
    }))
    .unwrap();
    assert!(Harness::start(bad_path, json!({})).is_err());

    let bad_commit: MachineDef = serde_json::from_value(json!({
        "initial": "p",
        "states": {"p": {"enter": [{"prepareSandbox": {
            "name": "bad", "timeout": "1m",
            "checkout": {"path": "'app'", "repo": "'org/app'", "commit": "'not-a-sha'"}
        }}]}}
    }))
    .unwrap();
    assert!(Harness::start(bad_commit, json!({})).is_err());
}

#[test]
fn legacy_machine_definition_omits_sandbox_prepare_fields() {
    let def: MachineDef = serde_json::from_value(json!({
        "initial": "work",
        "states": {
            "work": {
                "enter": [{"runTurn": {"operation": "chat"}}]
            }
        }
    }))
    .unwrap();
    let serialized = serde_json::to_value(&def).unwrap();
    let run_turn = serialized["states"]["work"]["enter"][0]["runTurn"]
        .as_object()
        .unwrap();
    assert!(!run_turn.contains_key("requireSandbox"));
    let h = Harness::start(def, json!({})).unwrap();
    let effect_json = serde_json::to_value(h.turns()[0]).unwrap();
    assert!(
        !effect_json
            .as_object()
            .unwrap()
            .contains_key("requireSandboxPodUid")
    );
}
