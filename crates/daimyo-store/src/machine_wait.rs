//! Per-visit union of own and delegated admission waits. The instance lock
//! serializes credit. Never lock a parent from the task release trigger.
use crate::{
    error::Result,
    machines::{DueTimer, InstanceRow},
};
use chrono::{DateTime, Utc};
use sqlx::PgConnection;

/// Called inside the admission savepoint. Only the assigned session can
/// establish the link. Retries have distinct task ids.
pub async fn link_serving_turn(conn: &mut PgConnection, task: &str, item: &str) -> Result<bool> {
    Ok(sqlx::query("INSERT INTO machine_serving_turns(task_id, org_id, swarm_id, item_id)
        SELECT t.id, t.org_id, t.swarm_id, b.id FROM tasks t
        JOIN sessions s ON s.id=t.session_id AND s.org_id=t.org_id AND s.swarm_id=t.swarm_id
        JOIN board_items b ON b.org_id=t.org_id AND b.swarm_id=t.swarm_id AND b.assignee=s.swarm_alias
        WHERE t.id=$1 AND b.id=$2 AND b.completion IS NULL AND s.state <> 'closed' FOR SHARE OF b")
        .bind(task).bind(item).execute(conn).await?.rows_affected()==1)
}

/// Read-only turn projection.
pub async fn served_item(conn: &mut PgConnection, org: &str, task: &str) -> Result<Option<String>> {
    Ok(sqlx::query_scalar(
        "SELECT item_id FROM machine_serving_turns WHERE org_id=$1 AND task_id=$2",
    )
    .bind(org)
    .bind(task)
    .fetch_optional(conn)
    .await?)
}

/// Credit only previously uncovered time. The caller owns the instance row.
/// For a delegated wait the timer has already been taken in this transaction.
async fn credit(
    conn: &mut PgConnection,
    instance: &str,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    report: Option<&str>,
) -> Result<(i64, i64, bool)> {
    Ok(sqlx::query_as(
        "WITH span AS (
            SELECT id, org_id, (snapshot->>'visit')::bigint AS visit,
                   tstzmultirange(tstzrange(GREATEST(waiting_since,$2),GREATEST(waiting_since,$2,$3),'[)')) AS period
            FROM machine_instances WHERE id=$1
        ), delta AS (
            SELECT s.*, s.period - COALESCE(w.credited,'{}') AS fresh,
                   COALESCE(w.reported,'{}') AS prior
            FROM span s LEFT JOIN machine_visit_waits w ON w.instance_id=s.id AND w.visit=s.visit
        ), saved AS (
            INSERT INTO machine_visit_waits AS w(instance_id,org_id,visit,credited,reported)
            SELECT id,org_id,visit,period,CASE WHEN $4::text IS NULL OR $4=ANY(prior) THEN prior ELSE array_append(prior,$4) END
            FROM delta ON CONFLICT(instance_id) DO UPDATE SET visit=excluded.visit,
              credited=CASE WHEN w.visit=excluded.visit THEN w.credited + excluded.credited ELSE excluded.credited END,
              reported=excluded.reported RETURNING credited
        )
        SELECT COALESCE((SELECT sum(extract(epoch FROM upper(r)-lower(r))*1000000) FROM unnest(fresh) r),0)::bigint,
               COALESCE((SELECT floor(sum(extract(epoch FROM upper(r)-lower(r)))) FROM unnest(credited) r),0)::bigint,
               $4 IS NOT NULL AND NOT ($4=ANY(prior)) AND NOT isempty(period)
        FROM delta CROSS JOIN saved")
        .bind(instance).bind(start).bind(end).bind(report).fetch_one(conn).await?)
}

/// Apply a completed own-turn segment. Called for both started and withdrawn turns.
pub(crate) async fn own(
    conn: &mut PgConnection,
    instance: &str,
    start: DateTime<Utc>,
    end: DateTime<Utc>,
    started: bool,
) -> Result<crate::machines::MovedDeadline> {
    // Older replicas and definitions maintain only the accumulated seconds.
    // Do not replace that counter with a partial ledger during a rolling upgrade.
    let delegated: bool = sqlx::query_scalar(
        "SELECT (def->'states'->state->'timeout'->>'awaitsItem') IS NOT NULL
        FROM machine_instances WHERE id=$1",
    )
    .bind(instance)
    .fetch_one(&mut *conn)
    .await?;
    let (micros, total) = if delegated {
        let (micros, total, _) = credit(conn, instance, start, end, None).await?;
        (Some(micros), Some(total))
    } else {
        (None, None)
    };
    let (state, waited_secs, due_at) = sqlx::query_as(
        "WITH span AS (
            SELECT id, COALESCE($5::bigint * interval '1 microsecond',
                   GREATEST($3 - GREATEST($2, waiting_since), interval '0')) AS overlap
            FROM machine_instances WHERE id=$1
        ), shifted AS (
            UPDATE machine_timers t SET due_at=t.due_at+s.overlap
            FROM span s WHERE t.instance_id=s.id AND t.kind='timeout' RETURNING t.due_at
        )
        UPDATE machine_instances m SET
            visit_queue_wait_secs=COALESCE($6,m.visit_queue_wait_secs+floor(extract(epoch FROM s.overlap))::bigint),
            visit_turn_started=CASE WHEN $4 THEN true ELSE m.visit_turn_started END
        FROM span s WHERE m.id=s.id
        RETURNING m.state,floor(extract(epoch FROM s.overlap))::bigint,(SELECT due_at FROM shifted)")
        .bind(instance).bind(start).bind(end).bind(started).bind(micros).bind(total).fetch_one(conn).await?;
    Ok(crate::machines::MovedDeadline {
        state,
        waited_secs,
        due_at,
    })
}

/// Reconsider a claimed timeout under its instance lock. A single snapshot
/// sees either a waiting lease or its durable exit stamps, never a gap.
/// Process attempts in order: a later join cannot revive an expired visit.
pub async fn hold_for_item(
    conn: &mut PgConnection,
    instance: &InstanceRow,
    timer: &DueTimer,
    item: &str,
) -> Result<bool> {
    let waits = sqlx::query_as::<_, (String, DateTime<Utc>, DateTime<Utc>, bool)>(
        "SELECT t.id, GREATEST(i.waiting_since,COALESCE(l.created_at,t.queue_entered_at)) AS entered,
                CASE WHEN l.id IS NOT NULL AND l.begun_at IS NULL THEN statement_timestamp()
                     ELSE GREATEST(t.queue_left_at,t.queue_credited_at,l.begun_at) END AS left_at, l.id IS NOT NULL AND l.begun_at IS NULL AS waiting
         FROM machine_instances i
         JOIN machine_serving_turns a ON a.org_id=i.org_id AND a.item_id=$2
           AND a.swarm_id=CASE WHEN i.host_kind='swarm' THEN i.host_id ELSE
                (SELECT swarm_id FROM sessions WHERE id=i.host_id AND org_id=i.org_id) END
         JOIN tasks t ON t.id=a.task_id AND t.org_id=a.org_id AND t.swarm_id=a.swarm_id
         JOIN sessions s ON s.id=t.session_id AND s.org_id=a.org_id AND s.swarm_id=a.swarm_id
         JOIN board_items b ON b.id=a.item_id AND b.org_id=a.org_id AND b.swarm_id=a.swarm_id AND b.assignee=s.swarm_alias
         LEFT JOIN leases l ON l.holder_task_id=t.id AND l.scope_kind='group'
         WHERE i.id=$1 AND (l.id IS NOT NULL OR GREATEST(t.queue_left_at,t.queue_credited_at)>i.waiting_since)
         ORDER BY entered,t.id")
        .bind(&instance.id).bind(item).fetch_all(&mut *conn).await?;
    let mut due = timer.due_at;
    let mut total = None;
    let mut active = false;
    for (task, start, end, waiting) in waits {
        if start >= due || end <= start {
            continue;
        }
        active |= waiting;
        let (micros, secs, first) = credit(conn, &instance.id, start, end, Some(&task)).await?;
        due += chrono::TimeDelta::microseconds(micros);
        total = Some(secs);
        if first {
            tracing::info!(instance=%instance.id,state=%instance.state,item,task,"machine state deadline held for awaited item");
        }
    }
    if let Some(secs) = total {
        sqlx::query("UPDATE machine_instances SET visit_queue_wait_secs=$2 WHERE id=$1")
            .bind(&instance.id)
            .bind(secs)
            .execute(&mut *conn)
            .await?;
    }
    if !active && due <= Utc::now() {
        return Ok(false);
    }
    sqlx::query("INSERT INTO machine_timers(instance_id,name,org_id,kind,due_at,payload) VALUES ($1,$2,$3,'timeout',$4,$5)")
        .bind(&instance.id).bind(&timer.name).bind(&timer.org_id).bind(due).bind(&timer.payload).execute(conn).await?;
    Ok(true)
}

#[cfg(test)]
mod tests {
    use super::*;
    use sqlx::Connection;

    #[tokio::test]
    async fn visit_counts_overlapping_own_and_delegated_attempts_once() {
        let db = crate::TestDatabase::create(&std::env::var("DAIMYO_TEST_DATABASE_URL").unwrap())
            .await
            .unwrap();
        let mut conn = PgConnection::connect(&db.url).await.unwrap();
        let mut tx = conn.begin().await.unwrap();
        let entry: DateTime<Utc> = sqlx::query_scalar(r#"INSERT INTO machine_instances
            (id,org_id,project,host_kind,host_id,def,def_hash,snapshot,state,ceiling,principal,waiting_since)
            VALUES ('m','org','project','session','s','{"states":{"waiting":{"timeout":{"awaitsItem":"data.id"}}}}','h',
                    '{"visit":1}','waiting','{}','{}',now()-interval '1 hour') RETURNING waiting_since"#)
            .fetch_one(&mut *tx).await.unwrap();
        let at = |s| entry + chrono::TimeDelta::seconds(s);
        // Clip to entry. An own wait bridges two attempts. Replaying an
        // already charged interval neither moves the timer nor logs twice.
        assert_eq!(
            credit(&mut tx, "m", at(-20), at(40), Some("a"))
                .await
                .unwrap(),
            (40_000_000, 40, true)
        );
        assert_eq!(
            own(&mut tx, "m", at(20), at(60), true)
                .await
                .unwrap()
                .waited_secs,
            20
        );
        assert_eq!(
            credit(&mut tx, "m", at(50), at(80), Some("b"))
                .await
                .unwrap(),
            (20_000_000, 80, true)
        );
        assert_eq!(
            credit(&mut tx, "m", at(50), at(80), Some("b"))
                .await
                .unwrap(),
            (0, 80, false)
        );
        assert_eq!(
            credit(&mut tx, "m", at(90), at(100), Some("c"))
                .await
                .unwrap(),
            (10_000_000, 90, true)
        );
        sqlx::query(r#"UPDATE machine_instances SET snapshot='{"visit":2}' WHERE id='m'"#)
            .execute(&mut *tx)
            .await
            .unwrap();
        assert_eq!(
            credit(&mut tx, "m", at(90), at(100), Some("c"))
                .await
                .unwrap(),
            (10_000_000, 10, true)
        );
    }
}
