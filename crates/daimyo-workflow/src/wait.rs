//! Resolve selectors once at start. Reconciliation only consults persisted snapshots.
use crate::{engine::StartError, error::into_problem, graph};
use StartError::Step;
use chrono::{DateTime, Utc};
use daimyo_expr::Scope;
use daimyo_store::{board, swarms, workflow_runs::WorkflowRunRow};
use daimyo_types::crd::{SignalOptions, SignalSource, WorkflowTarget};
use daimyo_types::{
    crd::{ApprovalSource, AwaitSource, BoardOperation, BoardSelection, StepKind},
    ids::{SwarmId, SwarmItemId},
    swarm::SwarmState,
};
use serde_json::{Value, json};
use sqlx::PgConnection;

fn ids(scope: &Scope, one: Option<&str>, many: Option<&str>) -> Result<Vec<String>, String> {
    let mut values = match (one, many) {
        (Some(expr), None) => vec![graph::eval_string(expr, scope, "item")?],
        (None, Some(expr)) => {
            let list = graph::eval_input(expr, scope, "items")?;
            list.as_array()
                .ok_or("expected ID list")?
                .iter()
                .map(|v| {
                    // run.openHandles entries share an id field across all three kinds.
                    v.as_str()
                        .or_else(|| v.get("id")?.as_str())
                        .map(str::to_owned)
                        .ok_or_else(|| "expected an ID or open handle".to_owned())
                })
                .collect::<Result<Vec<_>, _>>()?
        }
        _ => return Err("expected one ID or a list".into()),
    };
    let mut seen = std::collections::HashSet::new();
    values.retain(|v| seen.insert(v.clone()));
    Ok(values)
}

async fn swarm(
    tasks: &dyn crate::TaskLauncher,
    write: bool,
    c: &mut PgConnection,
    run: &WorkflowRunRow,
    scope: &Scope,
    expr: &str,
) -> Result<SwarmId, StartError> {
    let id = SwarmId::new(graph::eval_string(expr, scope, "board.swarm").map_err(Step)?)
        .map_err(|e| Step(e.to_string()))?;
    let row = swarms::get(c, &id)
        .await
        .map_err(into_problem)?
        .filter(|s| s.org_id == run.org_id && s.project == run.project)
        .ok_or_else(|| Step("board unavailable".into()))?;
    tasks
        .authorize_board(&crate::engine::workflow_principal(run)?, &id, write)
        .await
        .map_err(crate::engine::admission_error)?;
    if write
        && (row.state != SwarmState::Open
            || !swarms::stays_open(c, &id).await.map_err(into_problem)?)
    {
        return Err(Step("swarm closed".into()));
    }
    Ok(id)
}

async fn selection(
    c: &mut PgConnection,
    scope: &Scope,
    swarm: &SwarmId,
    s: &BoardSelection,
) -> Result<Value, StartError> {
    let items = ids(scope, s.item.as_deref(), s.items.as_deref()).map_err(Step)?;
    for item in &items {
        let id = SwarmItemId::new(item.clone()).map_err(|e| Step(e.to_string()))?;
        swarms::get_item(c, swarm, &id)
            .await
            .map_err(into_problem)?
            .ok_or_else(|| Step(format!("unknown board item {item}")))?;
    }
    Ok(json!({"kind":"board","swarm":swarm,"ids":items,"single":s.item.is_some(),"mode":s.mode}))
}

pub(crate) async fn start(
    tasks: &dyn crate::TaskLauncher,
    c: &mut PgConnection,
    run: &WorkflowRunRow,
    scope: &Scope,
    kind: &StepKind,
) -> Result<Value, StartError> {
    let mut sources = vec![];
    match kind {
        StepKind::Board(b) => {
            let swarm = swarm(
                tasks,
                matches!(
                    b.operation,
                    BoardOperation::Request(_)
                        | BoardOperation::Cancel(_)
                        | BoardOperation::Accept(_)
                ),
                c,
                run,
                scope,
                &b.swarm,
            )
            .await?;
            match &b.operation {
                BoardOperation::Request(r) => {
                    if let Some(schema) = &r.result_schema {
                        jsonschema::validator_for(schema).map_err(|e| Step(e.to_string()))?;
                    }
                    let role = r.assignee.as_deref().and_then(|a| a.strip_prefix("role:"));
                    if let Some(role) = role {
                        daimyo_types::swarm::validate_swarm_alias(role)
                            .map_err(|e| Step(e.to_owned()))?;
                    }
                    let assignee = r.assignee.as_deref().filter(|_| role.is_none());
                    let metadata = match role {
                        Some(role) => json!({"role": role}),
                        None => json!({}),
                    };
                    let input = r
                        .input
                        .as_ref()
                        .map(|v| graph::eval_input(v, scope, "board.request.input"))
                        .transpose()
                        .map_err(Step)?;
                    let id = SwarmItemId::generate();
                    sqlx::query("INSERT INTO board_items(id,swarm_id,org_id,title,status,assignee,created_by,metadata,input,result_schema,max_attempts,owner_run_id,close_policy) VALUES($1,$2,$3,$4,'open',$5,'owner',$6,$7,$8,$9,$10,$11)")
 .bind(id.as_str()).bind(swarm.as_str()).bind(&run.org_id).bind(&*daimyo_store::jsonb::text(&r.title)).bind(daimyo_store::jsonb::text_opt(assignee).as_deref())
 .bind(&*daimyo_store::jsonb::value(&metadata).map_err(into_problem)?)
 .bind(daimyo_store::jsonb::value_opt(input.as_ref()).map_err(into_problem)?.as_deref())
 .bind(daimyo_store::jsonb::value_opt(r.result_schema.as_ref()).map_err(into_problem)?.as_deref()).bind(r.max_attempts.unwrap_or(1)).bind(&run.id).bind(json!(r.on_run_close).as_str().unwrap_or("abandon")).execute(&mut *c).await.map_err(into_problem)?;
                    if assignee.is_some() {
                        board::wake(c, id.as_str()).await.map_err(into_problem)?;
                    }
                    return Ok(json!({"immediate":{"id":id,"swarm":swarm}}));
                }
                BoardOperation::Accept(s) => {
                    // A ruling on members' finished work (INV-BOARD-9), e.g.
                    // after an approval step; memory upkeep learns from it.
                    let items = ids(scope, s.item.as_deref(), s.items.as_deref()).map_err(Step)?;
                    let acceptor = format!("workflow:{}", run.id);
                    for item in &items {
                        match board::accept(c, swarm.as_str(), item, &acceptor)
                            .await
                            .map_err(into_problem)?
                        {
                            None => return Err(Step(format!("unknown board item {item}"))),
                            Some(board::Acceptance::Refused) => {
                                return Err(Step(format!(
                                    "board item {item} is not acceptable: not done, or this run did the work"
                                )));
                            }
                            Some(board::Acceptance::Already(by)) if by != acceptor => {
                                return Err(Step(format!(
                                    "board item {item} was already accepted by {by}"
                                )));
                            }
                            Some(_) => {}
                        }
                    }
                    return Ok(json!({"immediate":{"accepted":items,"swarm":swarm}}));
                }
                BoardOperation::Await(s)
                | BoardOperation::Collect(s)
                | BoardOperation::Cancel(s) => {
                    let mut snap = selection(c, scope, &swarm, s).await?;
                    if matches!(b.operation, BoardOperation::Cancel(_)) {
                        let items: Vec<String> =
                            serde_json::from_value(snap["ids"].clone()).map_err(into_problem)?;
                        board::cancel_with_mode(
                            c,
                            &items,
                            s.reason.as_deref().unwrap_or("canceled"),
                            if s.mode.as_deref() == Some("wait") {
                                board::CancelMode::Wait
                            } else {
                                board::CancelMode::Try
                            },
                        )
                        .await
                        .map_err(into_problem)?;
                    }
                    snap["collect"] = json!(matches!(b.operation, BoardOperation::Collect(_)));
                    sources.push(snap);
                }
            }
        }
        StepKind::Await(a) => {
            for src in &a.any {
                match src {
                    AwaitSource::After(_) | AwaitSource::Until(_) => {
                        let at = match src {
                            AwaitSource::After(v) if v == "0s" => Utc::now(),
                            AwaitSource::After(v) => {
                                Utc::now()
                                    + daimyo_types::crd::Duration::parse(v)
                                        .map_err(Step)?
                                        .to_time_delta()
                            }
                            AwaitSource::Until(expr) => graph::eval_string(expr, scope, "until")
                                .map_err(Step)?
                                .parse::<DateTime<Utc>>()
                                .map_err(|e| Step(e.to_string()))?,
                            _ => unreachable!(),
                        };
                        crate::engine::schedule_deadline(c, run, "await", at).await?;
                        sources.push(json!({"kind":"timer","at":at}));
                    }
                    AwaitSource::Approval(sel) => {
                        let (one, many, mode) = match sel {
                            ApprovalSource::Id(expr) => (Some(expr.as_str()), None, None),
                            ApprovalSource::Selection(s) => {
                                (s.id.as_deref(), s.ids.as_deref(), s.mode.as_deref())
                            }
                        };
                        let ids = ids(scope, one, many).map_err(Step)?;
                        sources.push(
                            json!({"kind":"approval","ids":ids,"single":one.is_some(),"mode":mode}),
                        );
                    }
                    AwaitSource::Workflow(t) => {
                        let ids = ids(scope, t.run.as_deref(), t.runs.as_deref()).map_err(Step)?;
                        sources.push(json!({"kind":"workflow","ids":ids,"single":t.run.is_some(),"mode":t.mode}));
                    }
                    AwaitSource::Signal(sel) => {
                        let opts = match sel {
                            SignalSource::Name(name) => SignalOptions {
                                name: name.clone(),
                                ..Default::default()
                            },
                            SignalSource::Options(o) => o.clone(),
                        };
                        let mut snap = json!(opts);
                        snap["kind"] = json!("signal");
                        if let Some(expr) = opts.supersede_through {
                            snap["cutoff"] = graph::eval_input(&expr, scope, "supersedeThrough")
                                .map_err(Step)?;
                        }
                        sources.push(snap);
                    }
                    AwaitSource::Board {
                        swarm: expr,
                        selection: s,
                    } => {
                        let id = swarm(tasks, false, c, run, scope, expr).await?;
                        sources.push(selection(c, scope, &id, s).await?);
                    }
                }
            }
        }
        _ => unreachable!(),
    }
    Ok(json!({"any":sources}))
}

fn aggregate(src: &Value, results: Vec<Value>, pending: Vec<String>) -> Option<Value> {
    let ready = src["collect"] == true
        || if src["mode"] == "any" {
            !results.is_empty()
        } else {
            pending.is_empty()
        };
    if !ready {
        return None;
    }
    if src["single"] == true
        && let Some(mut result) = results.first().cloned()
    {
        result["kind"] = src["kind"].clone();
        return Some(result);
    }
    Some(json!({"kind":src["kind"],"results":results,"pendingIds":pending}))
}

async fn approval_owned(
    c: &mut PgConnection,
    run: &WorkflowRunRow,
    a: &daimyo_store::approvals::ApprovalRow,
) -> Result<bool, StartError> {
    if a.org_id != run.org_id {
        return Ok(false);
    }
    if a.workflow_run_id == run.id {
        return Ok(true);
    }
    if a.workflow_run_id.is_empty() {
        return Ok(false);
    }
    Ok(
        daimyo_store::workflow_runs::follow(c, &a.workflow_run_id, false)
            .await
            .map_err(into_problem)?
            .is_some_and(|head| head.id == run.id),
    )
}

async fn approval_result(
    c: &mut PgConnection,
    run: &WorkflowRunRow,
    id: &str,
) -> Result<Option<Value>, StartError> {
    use daimyo_store::approvals::{self, ApprovalState};

    let Some(mut a) = approvals::get(c, id).await.map_err(into_problem)? else {
        return Err(Step("unknown approval".into()));
    };
    if !approval_owned(c, run, &a).await? {
        return Err(Step("unknown approval".into()));
    }
    if a.state == ApprovalState::Open && a.expires_at.is_some_and(|at| at <= Utc::now()) {
        if approvals::expire(c, id).await.map_err(into_problem)? {
            crate::approvals::audit_terminal_approval(c, &a, "expired").await?;
            a.state = ApprovalState::Expired;
        } else {
            // A concurrent resolver won the conditional update.
            let Some(refreshed) = approvals::get(c, id).await.map_err(into_problem)? else {
                return Err(Step("unknown approval".into()));
            };
            if !approval_owned(c, run, &refreshed).await? {
                return Err(Step("unknown approval".into()));
            }
            a = refreshed;
        }
    }
    Ok((a.state != ApprovalState::Open).then(|| {
        json!({
            "approvalId":a.id,"outcome":a.state.as_str(),"decision":a.decision,
            "values":a.values,"resolvedBy":a.resolved_by,
        })
    }))
}

pub(crate) async fn check(
    run: &WorkflowRunRow,
    path: &str,
    scope: &Scope,
    c: &mut PgConnection,
    input: &Value,
) -> Result<Option<Value>, StartError> {
    if let Some(output) = input.get("immediate") {
        return Ok(Some(output.clone()));
    }
    // Retire obsolete revisions even when a preceding source wins.
    for src in input["any"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|s| !s["cutoff"].is_null())
    {
        crate::signals::select(c, run, path, scope, src, false).await?;
    }
    for src in input["any"]
        .as_array()
        .ok_or_else(|| Step("missing sources".into()))?
    {
        match src["kind"].as_str() {
            Some("timer") => {
                let at: DateTime<Utc> =
                    serde_json::from_value(src["at"].clone()).map_err(into_problem)?;
                if at <= Utc::now() {
                    return Ok(Some(
                        json!({"kind":"timer","outcome":"timed_out","deadline":at}),
                    ));
                }
                continue;
            }
            Some("signal") => {
                if let Some(output) = crate::signals::select(c, run, path, scope, src, true).await?
                {
                    return Ok(Some(output));
                }
                continue;
            }
            _ => {}
        }
        let mut results = vec![];
        let mut pending = vec![];
        // Runs already parked before approval lists shipped have a singular snapshot.
        let legacy;
        let src = if src["kind"] == "approval" && src["id"].is_string() {
            legacy = json!({"kind":"approval","ids":[src["id"]],"single":true});
            &legacy
        } else {
            src
        };
        for id in src["ids"]
            .as_array()
            .ok_or_else(|| Step("missing ids".into()))?
        {
            let id = id.as_str().ok_or_else(|| Step("invalid id".into()))?;
            if src["kind"] == "approval" {
                if let Some(result) = approval_result(c, run, id).await? {
                    results.push(result);
                } else {
                    pending.push(id.to_owned());
                }
                continue;
            }
            if src["kind"] == "workflow" {
                let child = target(c, run, id, TargetAccess::SamePrincipal).await?;
                if child.state.is_terminal() {
                    results.push(json!({"id":id,"runId":child.id,"outcome":child.state.as_str(),"output":child.output,"error":child.failure}));
                } else {
                    pending.push(id.to_owned());
                }
                continue;
            }
            let completion = sqlx::query_scalar::<_, Option<Value>>(
                "SELECT completion FROM board_items WHERE id=$1 AND swarm_id=$2",
            )
            .bind(id)
            .bind(src["swarm"].as_str())
            .fetch_one(&mut *c)
            .await
            .map_err(into_problem)?;
            if let Some(result) = completion {
                results.push(result);
            } else {
                pending.push(id.to_owned());
            }
        }
        if let Some(result) = aggregate(src, results, pending) {
            return Ok(Some(result));
        }
    }
    Ok(None)
}

#[derive(Clone, Copy)]
pub(crate) enum TargetAccess<'a> {
    SamePrincipal,
    Signal(&'a dyn crate::TaskLauncher),
}

async fn target(
    c: &mut PgConnection,
    parent: &WorkflowRunRow,
    id: &str,
    access: TargetAccess<'_>,
) -> Result<WorkflowRunRow, StartError> {
    let unavailable = || Step("unavailable workflow target".into());
    let row = daimyo_store::workflow_runs::follow(c, id, false)
        .await
        .map_err(into_problem)?
        .filter(|r| r.org_id == parent.org_id && r.project == parent.project && r.id != parent.id)
        .ok_or_else(unavailable)?;
    match access {
        TargetAccess::SamePrincipal if row.principal != parent.principal => {
            return Err(unavailable());
        }
        TargetAccess::SamePrincipal => {}
        TargetAccess::Signal(tasks) => {
            let principal = crate::engine::workflow_principal(parent)?;
            let project: daimyo_types::ids::ProjectName =
                row.project.parse().map_err(|_| unavailable())?;
            tasks
                .authorize_workflow_signal(
                    &principal,
                    principal.org(),
                    &project,
                    &row.workflow,
                    &row.id,
                    &row.principal,
                )
                .await
                .map_err(crate::engine::admission_error)?;
        }
    }
    Ok(row)
}

pub(crate) async fn targets(
    c: &mut PgConnection,
    parent: &WorkflowRunRow,
    scope: &Scope,
    t: &WorkflowTarget,
    access: TargetAccess<'_>,
) -> Result<Vec<String>, StartError> {
    let list = if let (Some(workflow), Some(expr)) = (&t.workflow, &t.key) {
        let key = graph::eval_string(expr, scope, "workflow.key").map_err(Step)?;
        vec![
            daimyo_store::workflow_trigger_keys::get(c, &parent.org_id, workflow, &key)
                .await
                .map_err(into_problem)?
                .and_then(|row| row.active_run_id)
                .ok_or_else(|| Step("no active workflow key".into()))?,
        ]
    } else {
        ids(scope, t.run.as_deref(), t.runs.as_deref()).map_err(Step)?
    };
    let mut targets = vec![];
    for id in list {
        targets.push(target(c, parent, &id, access).await?.id);
    }
    Ok(targets)
}

#[cfg(test)]
mod tests {
    use super::*;
    #[test]
    fn handle_lists_and_strings_share_stable_id_order() {
        let scope = Scope::new().with_input(json!(["b",{"id":"a","policy":"cancel"},"b"]));
        assert_eq!(ids(&scope, None, Some("input")).unwrap(), ["b", "a"]);
        let invalid = Scope::new().with_input(json!([{"name":"missing"}]));
        assert!(ids(&invalid, None, Some("input")).is_err());
    }

    #[test]
    fn empty_and_partial_sets() {
        for mode in ["any", "all", "wait"] {
            let src = json!({"kind":"board","mode":mode});
            assert_eq!(aggregate(&src, vec![], vec![]).is_some(), mode != "any");
            let result = aggregate(
                &src,
                vec![json!({"id":"a","outcome":"failed"})],
                vec!["b".into()],
            );
            assert_eq!(result.is_some(), mode == "any");
            if let Some(r) = result {
                assert_eq!(r["pendingIds"], json!(["b"]));
            }
        }
    }
}
