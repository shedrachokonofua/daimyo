//! Queries for durable command task metadata on `tasks` (§8.6).

use daimyo_types::command_task::CommandTaskSpec;
use daimyo_types::ids::TaskId;
use sqlx::Row;
use sqlx::postgres::PgConnection;

use crate::error::{Result, StoreError};

/// Marks `task_id` as `task_mode = 'command'` and stores its frozen `CommandTaskSpec`.
pub async fn set_command_spec(
    conn: &mut PgConnection,
    task_id: &TaskId,
    spec: &CommandTaskSpec,
) -> Result<()> {
    let encoded = serde_json::to_value(spec)
        .map_err(|err| StoreError::from(sqlx::Error::Decode(Box::new(err))))?;
    sqlx::query(
        "UPDATE tasks
         SET task_mode = 'command',
             command_spec = $2
         WHERE id = $1",
    )
    .bind(task_id.as_str())
    .bind(encoded)
    .execute(conn)
    .await?;
    Ok(())
}

/// Reads `(task_mode, command_spec)` for `task_id`.
pub async fn get_command_spec(
    conn: &mut PgConnection,
    task_id: &TaskId,
) -> Result<Option<(String, Option<CommandTaskSpec>)>> {
    let row = sqlx::query("SELECT task_mode, command_spec FROM tasks WHERE id = $1")
        .bind(task_id.as_str())
        .fetch_optional(conn)
        .await?;
    let Some(row) = row else {
        return Ok(None);
    };
    let mode: String = row.get("task_mode");
    let raw: Option<serde_json::Value> = row.get("command_spec");
    let spec = match raw {
        Some(val) => Some(
            serde_json::from_value(val)
                .map_err(|err| StoreError::from(sqlx::Error::Decode(Box::new(err))))?,
        ),
        None => None,
    };
    Ok(Some((mode, spec)))
}
