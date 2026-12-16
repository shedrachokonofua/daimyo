//! A run lock serializes receipt, snapshot selection and step settlement.
use crate::{
    engine::{self, StartError},
    error::{conflict, into_problem, invalid_input, not_found},
    graph,
};
use StartError::Step;
use daimyo_expr::Scope;
use daimyo_store::workflow_runs::{self, WorkflowRunRow};
use daimyo_types::{crd::WorkflowSpec, problem::Problem};
use serde_json::{Value, json};
use sqlx::PgConnection;
use std::cmp::Ordering;

pub fn validate(spec: &WorkflowSpec, name: &str, input: &Value) -> Result<(), String> {
    if name.trim().is_empty() {
        return Err("missing signal name".into());
    }
    if let Some(schema) = spec.signals.get(name) {
        let v = jsonschema::validator_for(schema.0.get("schema").unwrap_or(&schema.0))
            .map_err(|e| e.to_string())?;
        v.validate(input)
            .map_err(|e| format!("{}: {e}", e.instance_path()))?;
    }
    Ok(())
}

pub async fn deliver(
    c: &mut PgConnection,
    id: &str,
    sender: &str,
    key: Option<&str>,
    name: &str,
    input: &Value,
    trigger: bool,
) -> Result<Value, Problem> {
    let run = workflow_runs::get_for_update(c, id)
        .await
        .map_err(into_problem)?
        .ok_or_else(|| not_found("workflow run", id))?;
    if let Some((sid,seq,old,payload))=sqlx::query_as::<_,(String,i64,String,Value)>("SELECT id,seq,name,input FROM workflow_signals WHERE run_id=$1 AND sender=$2 AND receipt_key=$3").bind(id).bind(sender).bind(key).fetch_optional(&mut *c).await.map_err(into_problem)?{
 if old!=name || &payload!=input{return Err(conflict("signal idempotency key reused"));}
 return Ok(json!({"id":sid,"sequence":seq,"runId":id}));
 }
    if run.state.is_terminal() {
        return Err(conflict("workflow run is terminal"));
    }
    let spec = engine::load_spec_checked(c, &run)
        .await
        .map_err(|_| conflict("missing pinned workflow"))?;
    let error = validate(&spec, name, input).err();
    if let Some(e) = &error
        && !trigger
    {
        return Err(invalid_input("invalid signal", vec![e.clone()]));
    }
    if error.is_none()
        && sqlx::query_scalar::<_, i64>(
            "SELECT count(*) FROM workflow_signals WHERE run_id=$1 AND status='pending'",
        )
        .bind(id)
        .fetch_one(&mut *c)
        .await
        .map_err(into_problem)?
            >= 1024
    {
        return Err(conflict("signal inbox full"));
    }
    let sid = ulid::Ulid::generate().to_string();
    let seq=sqlx::query_scalar::<_,i64>("INSERT INTO workflow_signals(id,org_id,run_id,sender,receipt_key,name,input,status,detail) VALUES($1,$2,$3,$4,$5,$6,$7,$8,$9) RETURNING seq")
 .bind(&sid).bind(&run.org_id).bind(id).bind(sender).bind(key).bind(name).bind(input).bind(if error.is_some(){"dead_letter"}else{"pending"}).bind(json!({"error":error})).fetch_one(&mut *c).await.map_err(into_problem)?;
    workflow_runs::flag_for_advance(c, id)
        .await
        .map_err(into_problem)?;
    Ok(json!({"id":sid,"sequence":seq,"runId":id}))
}

fn compare(a: &Value, b: &Value) -> Option<Ordering> {
    match (a, b) {
        (Value::String(a), Value::String(b)) => Some(a.cmp(b)),
        (Value::Number(a), Value::Number(b)) => match (a.as_i64(), b.as_i64()) {
            (Some(x), Some(y)) => Some(x.cmp(&y)),
            _ => a.as_f64()?.partial_cmp(&b.as_f64()?),
        },
        _ => None,
    }
}

async fn mark(c: &mut PgConnection, s: &Value, status: &str, detail: Value) -> Result<(), Problem> {
    sqlx::query("UPDATE workflow_signals SET status=$2,detail=$3 WHERE id=$1 AND status='pending'")
        .bind(s["id"].as_str())
        .bind(status)
        .bind(detail)
        .execute(c)
        .await
        .map_err(into_problem)?;
    Ok(())
}

fn candidate(src: &Value, scope: &Scope, s: &Value) -> Result<Option<Value>, String> {
    let scope = scope.clone().with_signal(s.clone());
    if let Some(expr) = src["filter"].as_str() {
        let yes = daimyo_expr::Expr::compile(expr)
            .map_err(|e| e.to_string())?
            .eval_bool(&scope, "signal.filter")
            .map_err(|e| e.to_string())?;
        if !yes {
            return Ok(None);
        }
    }
    if let Some(expr) = src["orderBy"].as_str() {
        return graph::eval_input(expr, &scope, "signal.orderBy").map(Some);
    }
    Ok(Some(s["sequence"].clone()))
}

pub async fn select(
    c: &mut PgConnection,
    run: &WorkflowRunRow,
    path: &str,
    scope: &Scope,
    src: &Value,
    eligible: bool,
) -> Result<Option<Value>, StartError> {
    let rows=sqlx::query_scalar::<_,Value>("SELECT jsonb_build_object('id',id,'input',input,'name',name,'sequence',seq) FROM workflow_signals WHERE run_id=$1 AND name=$2 AND status='pending' ORDER BY seq FOR UPDATE").bind(&run.id).bind(src["name"].as_str()).fetch_all(&mut *c).await.map_err(into_problem)?;
    let mut matches = Vec::new();
    let mut best = None;
    let mut winner = 0;
    for s in rows {
        let order = match candidate(src, scope, &s) {
            Ok(Some(v)) => v,
            Ok(None) => continue,
            Err(e) => {
                if ["filter", "orderBy"].iter().any(|k| {
                    src[k].as_str().is_some_and(|x| {
                        !x.contains("signal.") && graph::eval_input(x, scope, k).is_err()
                    })
                }) {
                    return Err(Step(e));
                }
                mark(c, &s, "dead_letter", json!({"path":path,"error":e})).await?;
                continue;
            }
        };
        if !src["cutoff"].is_null() {
            match compare(&order, &src["cutoff"]) {
                Some(Ordering::Greater) => {}
                Some(_) => {
                    mark(
                        c,
                        &s,
                        "superseded",
                        json!({"path":path,"cutoff":src["cutoff"]}),
                    )
                    .await?;
                    continue;
                }
                None => {
                    mark(
                        c,
                        &s,
                        "dead_letter",
                        json!({"path":path,"error":"incomparable cutoff"}),
                    )
                    .await?;
                    continue;
                }
            }
        }
        if !eligible {
            continue;
        }
        if src["mode"] == "latest" {
            match compare(&order, best.as_ref().unwrap_or(&order)) {
                None => {
                    mark(
                        c,
                        &s,
                        "dead_letter",
                        json!({"path":path,"error":"incomparable orderBy"}),
                    )
                    .await?;
                    continue;
                }
                Some(Ordering::Less) => {}
                _ => {
                    best = Some(order);
                    winner = matches.len();
                }
            }
        }
        matches.push(s);
        if src["mode"] != "latest" && src["mode"] != "all" {
            break;
        }
    }
    if matches.is_empty() {
        return Ok(None);
    }
    let mut out = if src["mode"] == "all" {
        json!({"signals":matches})
    } else {
        matches[winner].clone()
    };
    out["kind"] = json!("signal");
    if out.to_string().len() > 1024 * 1024 {
        return Err(Step("signal output too large".into()));
    }
    for (i, s) in matches.iter().enumerate() {
        let status = if src["mode"] == "latest" && i != winner {
            "superseded"
        } else {
            "consumed"
        };
        mark(c, s, status, json!({"path":path,"winner":out["id"]})).await?;
    }
    Ok(Some(out))
}
