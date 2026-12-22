//! Deterministic delivery faults at the boundary of the decision journal.
//! PG tests separately exercise claim loss and the remote commit window.
use chrono::TimeDelta;
use daimyo_machine::eval::{Effect, Settlement};
use daimyo_machine::testing::{Harness, item};
use daimyo_types::machine::{AuthorKind, EventKind, MachineDef};
use serde_json::json;

#[derive(Clone, Copy, Debug)]
enum Delivery {
    Normal,
    Drop,
    Late,
    Duplicate,
    Corrupt,
}

const CASES: [Delivery; 5] = [
    Delivery::Normal,
    Delivery::Drop,
    Delivery::Late,
    Delivery::Duplicate,
    Delivery::Corrupt,
];

fn restart(h: &mut Harness) {
    // Only host-owned inbox/timers and the serialized definition and
    // snapshot survive. World projections are deliberately absent.
    h.def = serde_json::from_slice(&serde_json::to_vec(&h.def).unwrap()).unwrap();
    h.snapshot = serde_json::from_slice(&serde_json::to_vec(&h.snapshot).unwrap()).unwrap();
}

fn send(h: &mut Harness, kind: EventKind, name: &str, delivery: Delivery) {
    let mut event = item(kind, Some(name), json!({"ok":true}));
    event.author_kind = AuthorKind::Engine;
    match delivery {
        Delivery::Drop => return,
        Delivery::Late => {
            h.advance(TimeDelta::minutes(2)).unwrap();
        }
        Delivery::Corrupt => event.payload = json!({"ok":"not a boolean"}),
        _ => {}
    }
    h.send(event.clone()).unwrap();
    restart(h);
    if matches!(delivery, Delivery::Duplicate) {
        h.send(event).unwrap();
    }
}

#[test]
fn control_and_receipt_delivery_faults_cannot_create_a_second_write() {
    let def:MachineDef=serde_json::from_value(json!({
        "version":2,"initial":"ready","maxLifetime":"10m","onError":"failed",
        "eventSchemas":{
            "signal/start":{"type":"object","required":["ok"],"properties":{"ok":{"type":"boolean"}}},
            "callEnded/update":{"type":"object","required":["ok"],"properties":{"ok":{"type":"boolean"}}}
        },
        "states":{
            "ready":{"timeout":{"after":"1m","to":"expired"},"on":[{"event":{"kind":"signal","name":"start","filter":"event.payload.ok"},"to":"sent"}]},
            "sent":{"timeout":{"after":"1m","to":"expired"},
                "enter":[{"call":{"grant":"target","name":"update","path":"'/object'","method":"POST",
                    "mutation":{"kind":"once","operation":"update","resource":"'doc'","inputs":"{'revision': 9}"}}}],
                "on":[{"event":{"kind":"callEnded","name":"update"},"when":"event.payload.ok","to":"complete"}]},
            "complete":{"terminal":true},"expired":{"terminal":true},"failed":{"terminal":true}
        }
    })).unwrap();
    let issues =
        daimyo_machine::validate::errors(&daimyo_machine::validate(&def, &Default::default()));
    assert!(issues.is_empty(), "{issues:?}");
    for start in CASES {
        for receipt in CASES {
            let mut h = Harness::start(def.clone(), json!({})).unwrap();
            restart(&mut h);
            send(&mut h, EventKind::Signal, "start", start);
            restart(&mut h);
            send(&mut h, EventKind::CallEnded, "update", receipt);
            restart(&mut h);
            h.advance(TimeDelta::minutes(5)).unwrap();
            let writes = h
                .effects
                .iter()
                .filter(|e| {
                    matches!(
                        e,
                        Effect::Call {
                            mutation: Some(_),
                            ..
                        }
                    )
                })
                .count();
            let held = h
                .decisions
                .iter()
                .any(|d| d.settled.iter().any(|s| s.status == Settlement::DeadLetter));
            assert!(
                h.snapshot.completed || held,
                "silent wait for {start:?} / {receipt:?}"
            );
            assert_eq!(
                writes,
                usize::from(matches!(start, Delivery::Normal | Delivery::Duplicate)),
                "{start:?} / {receipt:?}"
            );
        }
    }
}
