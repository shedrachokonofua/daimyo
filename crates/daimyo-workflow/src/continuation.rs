//! Explicit checkpoints execute while advance holds the predecessor row lock.
use crate::{admission::validate_input, error::into_problem, events::emit_run, graph, signals};
use chrono::Utc;
use daimyo_expr::Scope;
use daimyo_store::lease_groups::{self, Ranked};
use daimyo_store::{
    workflow_runs::{self, NewWorkflowRun, WorkflowRunRow},
    workflows,
};
use daimyo_types::{
    crd::{ContinuationVersion, StepKind, WorkflowSpec},
    problem::Problem,
};
use serde_json::{Value, json};
use sqlx::PgConnection;

const MAX_HANDOFFS: i32 = 100;

pub fn metadata(run: &WorkflowRunRow) -> Value {
    json!({"id":run.id,"openHandles":run.open_handles})
}

fn accepts(spec: &WorkflowSpec, input: &Value, path: &str, scope: &Scope) -> bool {
    if spec.validate().is_err() || validate_input(spec, input).is_err() {
        return false;
    }
    let Some(step) = graph::find_step(spec, path) else {
        return false;
    };
    matches!(&step.kind,StepKind::Machine(m) if graph::initial_visit(m,scope).is_ok())
}

pub async fn handoff(
    c: &mut PgConnection,
    run: &WorkflowRunRow,
    pinned: &WorkflowSpec,
    input: &Value,
    version: ContinuationVersion,
    path: &str,
) -> Result<Option<String>, Problem> {
    if let Some(id) = &run.successor_run_id {
        return Ok(Some(id.clone()));
    }
    if run.continuation_depth >= MAX_HANDOFFS || run.deadline.is_some_and(|at| at <= Utc::now()) {
        return Ok(None);
    }
    let id = ulid::Ulid::generate().to_string();
    let scope = Scope::new()
        .with_input(input.clone())
        .with_run(json!({"id":id,"openHandles":run.open_handles}));
    let mut selected = None;
    if version == ContinuationVersion::Latest
        && let Some((active, Some(hash))) =
            workflows::get_with_spec_hash(c, &run.org_id, &run.workflow)
                .await
                .map_err(into_problem)?
        && active.project == run.project
        && active.not_ready_reason.is_none()
        && let Ok(spec) = serde_json::from_value::<WorkflowSpec>(active.spec)
        && accepts(&spec, input, path, &scope)
    {
        selected = Some((spec, active.generation, hash));
    }
    let skipped = version == ContinuationVersion::Latest && selected.is_none();
    let (target, generation, hash) = if let Some(selected) = selected {
        selected
    } else {
        if !accepts(pinned, input, path, &scope) {
            return Ok(None);
        }
        let hash = workflow_runs::spec_hash(c, &run.id)
            .await
            .map_err(into_problem)?
            .ok_or_else(|| into_problem("missing pin"))?;
        (pinned.clone(), run.generation, hash)
    };
    let deadline = match (
        run.deadline,
        target.timeout.map(|d| Utc::now() + d.to_time_delta()),
    ) {
        (Some(a), Some(b)) => Some(a.min(b)),
        (a, b) => a.or(b),
    };
    workflow_runs::insert(
        c,
        &NewWorkflowRun {
            id: id.clone(),
            org: run.org_id.clone(),
            project: run.project.clone(),
            workflow: run.workflow.clone(),
            generation,
            input: input.clone(),
            deadline,
            trigger: run.trigger.clone(),
            principal: run.principal.clone(),
            act: run.act.clone(),
        },
    )
    .await
    .map_err(into_problem)?;
    lease_groups::inherit_run_rank(c, Ranked::Run(&run.id), &id)
        .await
        .map_err(into_problem)?;
    workflow_runs::set_spec_hash(c, &id, &hash)
        .await
        .map_err(into_problem)?;
    sqlx::query("UPDATE workflow_runs n SET parent_run_id=p.parent_run_id,parent_close_policy=p.parent_close_policy,continuation_depth=p.continuation_depth+1 FROM workflow_runs p WHERE p.id=$1 AND n.id=$2").bind(&run.id).bind(&id).execute(&mut *c).await.map_err(into_problem)?;
    // The release_workflow_leases trigger transfers chain grants to this
    // successor without deleting them, including during a rolling upgrade.
    sqlx::query("UPDATE workflow_runs SET state='continued',successor_run_id=$2,ended_at=now(),updated_at=now(),lease_owner=NULL,lease_expires_at=NULL,needs_advance=false,continuation_history=$3 WHERE id=$1")
 .bind(&run.id).bind(&id).bind(&*daimyo_store::jsonb::value(&json!({"version":version,"generation":generation,"skippedUpgrade":skipped,"path":path})).map_err(into_problem)?).execute(&mut *c).await.map_err(into_problem)?;
    sqlx::query("UPDATE workflow_trigger_keys SET active_run_id=$2 WHERE active_run_id=$1")
        .bind(&run.id)
        .bind(&id)
        .execute(&mut *c)
        .await
        .map_err(into_problem)?;
    sqlx::query("UPDATE workflow_runs SET parent_run_id=$2 WHERE parent_run_id=$1 AND state IN ('pending','running')").bind(&run.id).bind(&id).execute(&mut *c).await.map_err(into_problem)?;
    sqlx::query(
        "UPDATE board_items SET owner_run_id=$2 WHERE owner_run_id=$1 AND completion IS NULL",
    )
    .bind(&run.id)
    .bind(&id)
    .execute(&mut *c)
    .await
    .map_err(into_problem)?;
    // Transfer ownership and publish each swarm.state receipt atomically
    // with the successor. A continuation never closes the swarms.
    daimyo_store::swarm_ownership::transfer(c, &run.id, &id)
        .await
        .map_err(into_problem)?;
    let deadlines=sqlx::query_scalar::<_,Option<chrono::DateTime<Utc>>>("UPDATE approvals SET workflow_run_id=$2 WHERE workflow_run_id=$1 AND state='open' RETURNING expires_at").bind(&run.id).bind(&id).fetch_all(&mut *c).await.map_err(into_problem)?;
    for at in deadlines.into_iter().flatten() {
        daimyo_store::timers::insert(
            c,
            &ulid::Ulid::generate().to_string(),
            &run.org_id,
            at,
            daimyo_store::timers::KIND_WORKFLOW_STEP,
            &format!("{id}/approval"),
        )
        .await
        .map_err(into_problem)?;
    }
    let pending=sqlx::query_as::<_,(String,String,Value)>("UPDATE workflow_signals SET run_id=$2 WHERE run_id=$1 AND status='pending' RETURNING id,name,input").bind(&run.id).bind(&id).fetch_all(&mut *c).await.map_err(into_problem)?;
    for (sid, name, value) in pending {
        if let Err(error) = signals::validate(&target, &name, &value) {
            sqlx::query("UPDATE workflow_signals SET status='dead_letter',detail=$2 WHERE id=$1")
                .bind(sid)
                .bind(
                    &*daimyo_store::jsonb::value(&json!({"error":error,"on":"continuation"}))
                        .map_err(into_problem)?,
                )
                .execute(&mut *c)
                .await
                .map_err(into_problem)?;
        }
    }
    let org = run.org_id.parse().map_err(into_problem)?;
    let project = run.project.parse().map_err(into_problem)?;
    emit_run(c, &org, &project, &run.workflow, &id, "pending", None).await?;
    Ok(Some(id))
}
