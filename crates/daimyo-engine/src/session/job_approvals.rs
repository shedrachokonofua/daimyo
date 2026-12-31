//! Approval cancellation shares the job stop transaction and event outbox.

use daimyo_store::approvals;
use daimyo_types::events::{APPROVAL_V1, CloudEvent, approval_resource, source, subject_token};
use daimyo_types::ids::{OrgName, ProjectName};
use serde_json::json;
use sqlx::PgConnection;

use crate::session::supervise::SupError;

pub(super) async fn cancel(
    conn: &mut PgConnection,
    job: &str,
    principal: &str,
) -> Result<(), SupError> {
    let canceled = approvals::cancel_for_job(conn, job).await?;
    for approval in canceled {
        let org: OrgName = approval
            .org_id
            .parse()
            .map_err(|err: daimyo_types::ids::IdError| SupError::Other(err.to_string()))?;
        let project: ProjectName = approval
            .project
            .parse()
            .map_err(|err: daimyo_types::ids::IdError| SupError::Other(err.to_string()))?;
        crate::audit::append_in(conn, &crate::audit::AuditRecord {
            org: org.clone(),
            principal: principal.to_owned(),
            act: None,
            action: "approval::cancel".into(),
            resource: format!("orgs/{org}/projects/{project}/approvals/{}", approval.id),
            decision: crate::audit::Decision::NotApplicable,
            policy_ids: Vec::new(),
            request_id: None,
            detail: json!({"approvalId": approval.id, "taskId": approval.task_id, "jobId": job, "cause": "job_stopped"}),
        }).await?;
        let sequence = approvals::next_sequence(conn, &approval.id).await?;
        let event = CloudEvent::new(
            source(&org, &project),
            approval_resource(&approval.id),
            APPROVAL_V1,
            sequence,
            json!({"id": approval.id, "kind": "tool", "taskId": approval.task_id, "server": approval.server,
                   "tool": approval.tool, "state": "canceled", "decision": null}),
        );
        let subject = format!(
            "daimyo.{}.approvals.{}",
            subject_token(org.as_str()),
            subject_token(&approval.id)
        );
        let event = daimyo_store::jsonb::encode(&event)?;
        daimyo_store::outbox::insert(conn, org.as_str(), &subject, &event).await?;
    }
    Ok(())
}
