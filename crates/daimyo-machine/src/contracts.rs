//! CEL shapes of engine-owned projections. Opaque user values remain opaque.
use serde_json::{Value, json};
use std::collections::BTreeMap;

fn object(fields: &str) -> Value {
    let mut props = serde_json::Map::new();
    for field in fields.split_whitespace() {
        let (name, ty) = field.split_once(':').unwrap_or((field, "string"));
        let schema = match ty {
            "any" => json!({}),
            "strings" => json!({"type":"array","items":{"type":"string"}}),
            _ => json!({"type":ty}),
        };
        props.insert(name.into(), schema);
    }
    json!({"type":"object","properties":props})
}
fn map(value: Value) -> Value {
    json!({"type":"object","additionalProperties":value})
}
fn item() -> Value {
    object(
        "id title status assignee role version:integer dependencyState unsatisfiedBy:strings blockedBy:strings key group",
    )
}
pub fn world() -> BTreeMap<String, Value> {
    let member =
        object("kind session sessionState state status busy:boolean workflow activeRuns:integer");
    let mut listed = member.clone();
    listed["properties"]["alias"] = json!({"type":"string"});
    let group = object(
        "total:integer done:integer failed:integer canceled:integer pending:integer settled:boolean outcome running:integer runnable:integer waiting:integer impossible:integer quiescent:boolean",
    );
    let mut board = object("total:integer open:integer done:integer failed:integer");
    board["properties"]["groups"] = map(group);
    board["properties"]["counts"] = map(json!({"type":"integer"}));
    board["properties"]["items"] = json!({"type":"array","items":item()});
    BTreeMap::from([
        ("board".into(), board),
        ("members".into(), map(member)),
        ("memberList".into(), json!({"type":"array","items":listed})),
        (
            "leases".into(),
            map(object("resource status mode token:integer")),
        ),
        ("sandboxes".into(), map(object("id state members:strings"))),
    ])
}
pub fn envelope(kind: &str, name: Option<&str>) -> Option<Value> {
    Some(match kind {
        "callEnded" => {
            object("ok:boolean result:any error:any attempts:integer sourceVisit:integer")
        }
        "effectEnded" => object(
            "ok:boolean result:any error:any correlation:any sourceVisit:integer reportedByBoard:boolean",
        ),
        "turnEnded" => object("outcome result:any taskId error"),
        "approvalResolved" => {
            object("approvalId key state decision:any values:any resolvedBy title at")
        }
        "member" => object(
            "alias member state status reason kind detail:any sessionId instanceId hostId owner parent at",
        ),
        "lease" => object("name resource token:integer reason mode error status"),
        "store" => object("store collection id error version:integer key record:any"),
        "board" if name == Some("effectFailed") => {
            let mut failed = object(
                "effectId:integer effectKey effect itemId item attempts:integer reason sourceVisit:integer",
            );
            failed["properties"]["refusal"] =
                object("category itemKey actualBytes:integer limitBytes:integer");
            failed
        }
        "board" if name == Some("group_settled") => {
            let mut group = object(
                "group outcome total:integer done:integer failed:integer canceled:integer pending:integer",
            );
            group["properties"]["items"] = json!({"type":"array","items":object("id key status")});
            group
        }
        "board" => {
            let mut board = object("action result:any itemId status verdict");
            let mut i = item();
            i["properties"]["cancelReason"] = json!({"type":"string"});
            for key in ["result", "input", "metadata", "failure", "completion"] {
                i["properties"][key] = json!({});
            }
            board["properties"]["item"] = i;
            board
        }
        _ => return None,
    })
}

// A board handler can receive any producer's envelope. Never use this union
// for a runtime write: the item itself carries only its producer's contract.
pub fn results(def: &daimyo_types::machine::MachineDef) -> Option<Value> {
    def.workflow_result(None).or_else(|| {
        let choices: Vec<_> = def
            .workflow_member_outputs
            .keys()
            .filter_map(|alias| def.workflow_result(Some(alias)))
            .collect();
        (!choices.is_empty()).then(|| json!({"anyOf":choices}))
    })
}
/// Follow each candidate independently, including steps with the same
/// name and different output types. Never mix segments across producers.
pub fn accepts(schema: &Value, path: &[String], strict: bool, want: Option<&str>) -> bool {
    if let Some(choices) = schema["anyOf"].as_array() {
        return choices.iter().any(|s| accepts(s, path, strict, want));
    }
    let Some((key, tail)) = path.split_first() else {
        return match (schema["type"].as_str(), want) {
            (Some("integer"), Some("number")) => true,
            (Some(actual), Some(expected)) => actual == expected,
            _ => true,
        };
    };
    if key == "[]" && schema["type"] == "object" {
        // CEL iterates over the keys of a map.
        return tail.is_empty() && want.is_none_or(|ty| ty == "string");
    }
    let child = schema["properties"]
        .get(key)
        .or_else(|| schema.get("additionalProperties").filter(|v| v.is_object()))
        .or_else(|| {
            schema
                .get("items")
                .filter(|_| matches!(key.as_str(), "*" | "[]"))
        });
    match child {
        Some(s) => accepts(s, tail, strict, want),
        None => !strict && schema.get("type").is_none() && schema.get("properties").is_none(),
    }
}
