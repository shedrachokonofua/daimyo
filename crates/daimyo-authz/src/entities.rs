//! Translation of principals, resources and context into Cedar entities.

use std::collections::HashSet;
use std::str::FromStr;

use cedar_policy::{
    Context, Entities, Entity, EntityId, EntityTypeName, EntityUid, Request, RestrictedExpression,
    Schema,
};
use daimyo_types::principal::Principal;
use daimyo_types::workload::WorkloadKind;
use serde_json::{Value, json};

use crate::action::Action;
use crate::resource::Resource;

/// Per-request facts the baseline policies read but no entity carries.
///
/// `calls`, `sandboxes` and the memory sets come from the revision a `Task`
/// principal pins (§7.4 rule 2): `calls` holds `agent.operation` strings,
/// `sandboxes` holds sandbox class names, and `memory` / `memory_write` hold
/// the names of the stores mounted read and write (§11c.3). Every field is
/// empty for user and service principals.
#[derive(Clone, Debug, Default, PartialEq, Eq)]
pub struct AuthzContext {
    /// Operations the task's revision allows it to invoke, as `agent.operation`.
    pub calls: Vec<String>,
    /// Sandbox classes the task's revision allows it to create.
    pub sandboxes: Vec<String>,
    /// Memory stores mounted in the task's revision, which it may read.
    pub memory: Vec<String>,
    /// The mounted stores the task may write; a `read` mount is absent.
    pub memory_write: Vec<String>,
    /// Data stores (StateStore, DocStore) attached to the workload (#24).
    pub stores: Vec<String>,
    /// The attached data stores it may write.
    pub stores_write: Vec<String>,
    /// Server-resolved running turn of an external session; never client input.
    pub external_own_task: Option<daimyo_types::ids::TaskId>,
}

/// One authorization request: who wants to do what to which resource.
#[derive(Clone, Debug, PartialEq, Eq)]
pub struct AuthzRequest {
    /// The authenticated principal.
    pub principal: Principal,
    /// The action being attempted.
    pub action: Action,
    /// The resource the action targets.
    pub resource: Resource,
    /// Revision-scoped facts for `Task` principals.
    pub context: AuthzContext,
}

/// The Cedar request and the entity slice it needs.
pub(crate) struct CompiledRequest {
    pub(crate) request: Request,
    pub(crate) entities: Entities,
}

pub(crate) fn compile(
    schema: &Schema,
    req: &AuthzRequest,
) -> Result<CompiledRequest, Box<cedar_policy::RequestValidationError>> {
    let action = action_uid(req.action);
    let context = Context::from_json_value(context_json(req), Some((schema, &action)))
        .expect("context matches the schema: calls and sandboxes are string sets");
    let (principal, mut entities) = principal_entities(&req.principal);
    entities.extend(resource_entities(&req.resource));
    let resource = resource_uid(&req.resource);
    let entities = Entities::from_entities(first_per_uid(entities), Some(schema))
        .expect("constructed entities conform to the schema");
    let request =
        Request::new(principal, action, resource, context, Some(schema)).map_err(Box::new)?;
    Ok(CompiledRequest { request, entities })
}

fn context_json(req: &AuthzRequest) -> Value {
    let context = &req.context;
    let same_org = match &req.resource {
        Resource::Task { org, .. } | Resource::Artifact { org, .. } => org == req.principal.org(),
        _ => false,
    };
    let own_task = if req.principal.is_external() && same_org {
        req.principal
            .task_id()
            .or(context.external_own_task.as_ref())
            .map(|id| id.as_str())
    } else {
        None
    };
    json!({
        "calls": context.calls,
        "sandboxes": context.sandboxes,
        "memory": context.memory,
        "memory_write": context.memory_write,
        "stores": context.stores,
        "stores_write": context.stores_write,
        "external_own_task": own_task.unwrap_or_default(),
    })
}

/// Keeps the first entity built for each uid: Cedar rejects an entity slice
/// that lists a uid twice with different contents (`Duplicate`).
///
/// The principal's entities come first, so when the resource is the
/// principal itself (a task reading its own record with its task token) the
/// principal's entity wins: its attributes come from the verified token, not
/// from the stored record. Shared ancestors such as the `Org` collapse the
/// same way.
fn first_per_uid(entities: Vec<Entity>) -> Vec<Entity> {
    let mut seen = HashSet::with_capacity(entities.len());
    entities
        .into_iter()
        .filter(|entity| seen.insert(entity.uid()))
        .collect()
}

fn principal_entities(principal: &Principal) -> (EntityUid, Vec<Entity>) {
    match principal {
        Principal::User { org, id, groups } => {
            let sub = format!("user:{id}");
            let uid = uid("User", &sub);
            let mut parents = parents_of(&[("Org", org.as_str())]);
            parents.extend(groups.iter().map(|group| self::uid("Group", group)));
            let entity = Entity::new(
                uid.clone(),
                named(
                    &sub,
                    org.as_str(),
                    &[
                        ("sub", str_expr(&sub)),
                        ("person", str_expr(id)),
                        ("groups", set_expr(groups)),
                    ],
                ),
                parents,
            )
            .expect("user attributes are restricted expressions");
            let mut entities = group_entities(org.as_str(), groups);
            entities.push(entity);
            entities.push(org_entity(org.as_str()));
            (uid, entities)
        }
        Principal::Service { org, id } => {
            let uid = uid("Service", id);
            let mut attrs = vec![("sub", str_expr(id)), ("person", str_expr(id))];
            if let Some(workflow) = schedule_workflow_name(id) {
                attrs.push(("workflow", str_expr(workflow)));
            }
            let entity = Entity::new(
                uid.clone(),
                named(id, org.as_str(), &attrs),
                parents_of(&[("Org", org.as_str())]),
            )
            .expect("service attributes are restricted expressions");
            (uid, vec![entity, org_entity(org.as_str())])
        }
        Principal::Workload {
            org,
            project: _,
            agent,
            workload,
            act,
            swarm,
            ..
        } => {
            let sub = principal.sub();
            // The caller the task acts for: the outermost link of its act
            // chain (§7.3), or the workload itself when it carries none.
            let caller = act
                .as_ref()
                .and_then(|actor| actor.chain().pop())
                .unwrap_or_else(|| sub.clone());
            // The entity type stays `Task` for both kinds: production policies
            // reference it, and `workload_kind` is what tells them apart.
            let uid = uid("Task", workload.as_str());
            let mut attrs = vec![
                ("sub", str_expr(&sub)),
                ("owner", str_expr(&sub)),
                ("caller", str_expr(&caller)),
                (
                    "caller_person",
                    str_expr(caller.strip_prefix("user:").unwrap_or(&caller)),
                ),
                ("agent_home", str_expr(&format!("agents/{}/home/", agent))),
                ("task_prefix", str_expr(&format!("tasks/{}/", workload))),
                ("workload_kind", str_expr(workload.kind().as_str())),
                (
                    "external",
                    RestrictedExpression::new_bool(principal.is_external()),
                ),
            ];
            if let Some(swarm) = swarm {
                attrs.push(("swarm", str_expr(swarm.id.as_str())));
                attrs.push(("swarm_alias", str_expr(&swarm.alias)));
            }
            let entity = Entity::new(
                uid.clone(),
                named(workload.as_str(), org.as_str(), &attrs),
                parents_of(&[("Org", org.as_str())]),
            )
            .expect("task attributes are restricted expressions");
            (uid, vec![entity, org_entity(org.as_str())])
        }
    }
}

fn group_entities(org: &str, groups: &[String]) -> Vec<Entity> {
    groups
        .iter()
        .map(|group| named_entity("Group", group, org, &[], &[("Org", org)]))
        .collect()
}

fn resource_entities(resource: &Resource) -> Vec<Entity> {
    match resource {
        Resource::Org { org } => vec![org_entity(org.as_str())],
        Resource::Project { org, project } => vec![
            org_entity(org.as_str()),
            child(
                "Project",
                project.as_str(),
                org.as_str(),
                "Org",
                org.as_str(),
            ),
        ],
        Resource::Agent {
            org,
            project,
            agent,
        } => vec![
            org_entity(org.as_str()),
            child(
                "Project",
                project.as_str(),
                org.as_str(),
                "Org",
                org.as_str(),
            ),
            child(
                "Agent",
                agent.as_str(),
                org.as_str(),
                "Project",
                project.as_str(),
            ),
        ],
        Resource::Operation {
            org,
            project,
            agent,
            operation,
        } => vec![
            org_entity(org.as_str()),
            child(
                "Project",
                project.as_str(),
                org.as_str(),
                "Org",
                org.as_str(),
            ),
            child(
                "Agent",
                agent.as_str(),
                org.as_str(),
                "Project",
                project.as_str(),
            ),
            operation_entity(org.as_str(), agent.as_str(), operation.as_str()),
        ],
        Resource::Task {
            org,
            project: _,
            agent,
            task,
            owner,
        } => vec![
            org_entity(org.as_str()),
            with_attrs(
                "Task",
                task.as_str(),
                &[
                    ("sub", str_expr(owner)),
                    ("owner", str_expr(owner)),
                    // A task resource acts for its owner; the file rules
                    // read `caller` off the principal, but every Task entity
                    // carries the same shape (§11c.2).
                    ("caller", str_expr(owner)),
                    (
                        "caller_person",
                        str_expr(owner.strip_prefix("user:").unwrap_or(owner)),
                    ),
                    ("agent_home", str_expr(&format!("agents/{}/home/", agent))),
                    ("task_prefix", str_expr(&format!("tasks/{}/", task))),
                    // A `Task` resource is a one-shot task's record: sessions
                    // are `Session` resources, so the only kind here is `task`.
                    ("workload_kind", str_expr(WorkloadKind::Task.as_str())),
                ],
                &[("Org", org.as_str())],
            ),
        ],
        Resource::Workflow {
            org,
            project,
            workflow,
        } => vec![
            org_entity(org.as_str()),
            child(
                "Project",
                project.as_str(),
                org.as_str(),
                "Org",
                org.as_str(),
            ),
            child(
                "Workflow",
                workflow,
                org.as_str(),
                "Project",
                project.as_str(),
            ),
        ],
        Resource::WorkflowRun {
            org,
            project,
            workflow,
            id,
            owner,
        } => vec![
            org_entity(org.as_str()),
            child(
                "Project",
                project.as_str(),
                org.as_str(),
                "Org",
                org.as_str(),
            ),
            child(
                "Workflow",
                workflow,
                org.as_str(),
                "Project",
                project.as_str(),
            ),
            with_attrs(
                "WorkflowRun",
                id,
                &[("owner", str_expr(owner))],
                &[("Org", org.as_str()), ("Workflow", workflow.as_str())],
            ),
        ],
        Resource::Approval {
            org,
            workflow_run,
            id,
            assignees,
        } => {
            let mut entities = vec![org_entity(org.as_str())];
            let mut parents = vec![uid("Org", org.as_str())];
            if let Some(workflow_run) = workflow_run {
                entities.push(with_attrs(
                    "WorkflowRun",
                    workflow_run,
                    &[("owner", str_expr(""))],
                    &[("Org", org.as_str())],
                ));
                parents.push(uid("WorkflowRun", workflow_run));
            }
            entities.push(
                Entity::new(
                    uid("Approval", id),
                    named(id, org.as_str(), &[("assignees", set_expr(assignees))]),
                    parents.into_iter().collect(),
                )
                .expect("approval attributes are restricted expressions"),
            );
            entities
        }
        Resource::Sandbox {
            org,
            id,
            owner,
            class,
            swarm,
            swarm_members,
        } => {
            let mut attrs = vec![("owner", str_expr(owner)), ("class", str_expr(class))];
            if let Some(swarm) = swarm {
                attrs.push(("swarm", str_expr(swarm)));
                attrs.push(("swarm_members", set_expr(swarm_members)));
            }
            vec![
                org_entity(org.as_str()),
                with_attrs("Sandbox", id, &attrs, &[("Org", org.as_str())]),
            ]
        }
        Resource::SandboxClass { org, class } => vec![
            org_entity(org.as_str()),
            child("SandboxClass", class, org.as_str(), "Org", org.as_str()),
        ],
        Resource::Artifact { org, id, task } => vec![
            org_entity(org.as_str()),
            with_attrs(
                "Artifact",
                id,
                &[("task", str_expr(task.as_str()))],
                &[("Org", org.as_str())],
            ),
        ],
        Resource::Dataset { org, name } => vec![
            org_entity(org.as_str()),
            child("Dataset", name, org.as_str(), "Org", org.as_str()),
        ],
        Resource::File {
            org,
            key,
            owner,
            project,
            prefix,
        } => vec![
            org_entity(org.as_str()),
            with_attrs(
                "File",
                key,
                &[
                    ("owner", str_expr(owner)),
                    ("project", str_expr(project)),
                    ("prefix", str_expr(prefix)),
                    ("prefixes", set_expr(&key_prefixes(key))),
                ],
                &[("Org", org.as_str())],
            ),
        ],
        Resource::DataStore {
            org,
            project,
            name,
            kind,
            owner,
            scope_kind,
            scope_id,
        } => vec![
            org_entity(org.as_str()),
            child(
                "Project",
                project.as_str(),
                org.as_str(),
                "Org",
                org.as_str(),
            ),
            with_attrs(
                "DataStore",
                name,
                &[
                    ("project", str_expr(project.as_str())),
                    ("kind", str_expr(kind)),
                    ("owner", str_expr(owner)),
                    ("scope_kind", str_expr(scope_kind)),
                    ("scope_id", str_expr(scope_id)),
                ],
                &[("Org", org.as_str()), ("Project", project.as_str())],
            ),
        ],
        Resource::MemoryStore {
            org,
            project,
            name,
            owner,
        } => vec![
            org_entity(org.as_str()),
            child(
                "Project",
                project.as_str(),
                org.as_str(),
                "Org",
                org.as_str(),
            ),
            named_entity(
                "MemoryStore",
                name,
                org.as_str(),
                &[
                    ("project", str_expr(project.as_str())),
                    ("owner", str_expr(owner)),
                ],
                &[("Org", org.as_str()), ("Project", project.as_str())],
            ),
        ],
        Resource::Session {
            org,
            project,
            agent,
            session,
            owner,
            call,
        } => vec![
            org_entity(org.as_str()),
            child(
                "Project",
                project.as_str(),
                org.as_str(),
                "Org",
                org.as_str(),
            ),
            child(
                "Agent",
                agent.as_str(),
                org.as_str(),
                "Project",
                project.as_str(),
            ),
            named_entity(
                "Session",
                session.as_str(),
                org.as_str(),
                &[
                    ("project", str_expr(project.as_str())),
                    ("agent", str_expr(agent.as_str())),
                    ("owner", str_expr(owner)),
                    ("call", str_expr(call)),
                ],
                &[("Org", org.as_str()), ("Agent", agent.as_str())],
            ),
        ],
        Resource::Schedule {
            org,
            project,
            kind,
            owner,
            name,
        } => {
            let id = schedule_id(org.as_str(), kind, owner, name);
            vec![
                org_entity(org.as_str()),
                child(
                    "Project",
                    project.as_str(),
                    org.as_str(),
                    "Org",
                    org.as_str(),
                ),
                Entity::new(
                    uid("Schedule", &id),
                    named(
                        name,
                        org.as_str(),
                        &[
                            ("project", str_expr(project.as_str())),
                            ("kind", str_expr(kind)),
                            ("owner", str_expr(owner)),
                        ],
                    ),
                    parents_of(&[("Project", project.as_str())]),
                )
                .expect("schedule attributes are restricted expressions"),
            ]
        }
        Resource::Bundle { org, bundle } => vec![
            org_entity(org.as_str()),
            child("Bundle", bundle, org.as_str(), "Org", org.as_str()),
        ],
        Resource::Swarm {
            org,
            project,
            swarm,
            owner,
            state,
        } => vec![
            org_entity(org.as_str()),
            child(
                "Project",
                project.as_str(),
                org.as_str(),
                "Org",
                org.as_str(),
            ),
            named_entity(
                "Swarm",
                swarm.as_str(),
                org.as_str(),
                &[
                    ("project", str_expr(project.as_str())),
                    ("owner", str_expr(owner)),
                    ("state", str_expr(state)),
                ],
                &[("Org", org.as_str()), ("Project", project.as_str())],
            ),
        ],
    }
}

fn resource_uid(resource: &Resource) -> EntityUid {
    match resource {
        Resource::Org { org } => uid("Org", org.as_str()),
        Resource::Project { project, .. } => uid("Project", project.as_str()),
        Resource::Agent { agent, .. } => uid("Agent", agent.as_str()),
        Resource::Operation { operation, .. } => uid("Operation", operation.as_str()),
        Resource::Task { task, .. } => uid("Task", task.as_str()),
        Resource::Workflow { workflow, .. } => uid("Workflow", workflow),
        Resource::WorkflowRun { id, .. } => uid("WorkflowRun", id),
        Resource::Approval { id, .. } => uid("Approval", id),
        Resource::Sandbox { id, .. } => uid("Sandbox", id),
        Resource::SandboxClass { class, .. } => uid("SandboxClass", class),
        Resource::Artifact { id, .. } => uid("Artifact", id),
        Resource::Dataset { name, .. } => uid("Dataset", name),
        Resource::File { key, .. } => uid("File", key),
        Resource::MemoryStore { name, .. } => uid("MemoryStore", name),
        Resource::DataStore { name, .. } => uid("DataStore", name),
        Resource::Session { session, .. } => uid("Session", session.as_str()),
        Resource::Schedule {
            org,
            kind,
            owner,
            name,
            ..
        } => uid("Schedule", &schedule_id(org.as_str(), kind, owner, name)),
        Resource::Bundle { bundle, .. } => uid("Bundle", bundle),
        Resource::Swarm { swarm, .. } => uid("Swarm", swarm.as_str()),
    }
}

// Length prefixes keep even delimiter-containing names distinct.
fn schedule_id(org: &str, kind: &str, owner: &str, name: &str) -> String {
    format!(
        "{}:{org}{}:{kind}{}:{owner}{}:{name}",
        org.len(),
        kind.len(),
        owner.len(),
        name.len()
    )
}

fn org_entity(org: &str) -> Entity {
    named_entity("Org", org, org, &[], &[])
}

fn operation_entity(org: &str, agent: &str, operation: &str) -> Entity {
    let call = format!("{agent}.{operation}");
    named_entity(
        "Operation",
        operation,
        org,
        &[("agent", str_expr(agent)), ("call", str_expr(&call))],
        &[("Agent", agent)],
    )
}
fn child(kind: &str, id: &str, org: &str, parent_kind: &str, parent_id: &str) -> Entity {
    named_entity(kind, id, org, &[], &[(parent_kind, parent_id)])
}

/// `org` may be empty when a parent is the `Org` entity; it is then copied
/// from that parent so every entity carries the organization it belongs to.
fn named_entity(
    kind: &str,
    id: &str,
    org: &str,
    extra: &[(&str, RestrictedExpression)],
    parents: &[(&str, &str)],
) -> Entity {
    let org = if org.is_empty() {
        parent_org(parents)
    } else {
        org
    };
    let parents = parents
        .iter()
        .filter(|(_, parent_id)| !parent_id.is_empty())
        .copied()
        .collect::<Vec<_>>();
    Entity::new(uid(kind, id), named(id, org, extra), parents_of(&parents))
        .expect("entity attributes are restricted expressions")
}

fn parent_org<'a>(parents: &[(&str, &'a str)]) -> &'a str {
    parents
        .iter()
        .find(|(kind, _)| *kind == "Org")
        .map(|(_, id)| *id)
        .unwrap_or("")
}

fn with_attrs(
    kind: &str,
    id: &str,
    attributes: &[(&str, RestrictedExpression)],
    parents: &[(&str, &str)],
) -> Entity {
    named_entity(kind, id, "", attributes, parents)
}

fn action_uid(action: Action) -> EntityUid {
    uid("Action", action.cedar_id())
}

/// Builds `kind::"id"` without parsing, so ids carrying quotes, backslashes or
/// any other characters from tokens and request paths stay plain ids.
fn uid(kind: &str, id: &str) -> EntityUid {
    let kind = EntityTypeName::from_str(kind)
        .unwrap_or_else(|err| panic!("entity type {kind} is a valid cedar name: {err}"));
    EntityUid::from_type_name_and_id(kind, EntityId::new(id))
}

fn parents_of(parents: &[(&str, &str)]) -> HashSet<EntityUid> {
    parents.iter().map(|(kind, id)| uid(kind, id)).collect()
}

fn attrs(
    attributes: &[(&str, RestrictedExpression)],
) -> std::collections::HashMap<String, RestrictedExpression> {
    attributes
        .iter()
        .map(|(name, value)| ((*name).to_owned(), value.clone()))
        .collect()
}

fn named(
    id: &str,
    org: &str,
    extra: &[(&str, RestrictedExpression)],
) -> std::collections::HashMap<String, RestrictedExpression> {
    let mut attributes = attrs(extra);
    attributes.insert("name".to_owned(), str_expr(id));
    attributes.insert("org".to_owned(), str_expr(org));
    attributes
}

fn str_expr(value: &str) -> RestrictedExpression {
    RestrictedExpression::new_string(value.to_owned())
}

fn set_expr(values: &[String]) -> RestrictedExpression {
    RestrictedExpression::new_set(values.iter().map(|value| str_expr(value)))
}

/// Every directory prefix of `key`, shortest first: `a/b/c` yields `a/`,
/// `a/b/`. Cedar has no string prefix match, so a File carries its prefixes
/// as a set and policies test membership (§11c.2).
fn key_prefixes(key: &str) -> Vec<String> {
    let mut out = Vec::new();
    let mut acc = String::new();
    for segment in key.split('/') {
        if !acc.is_empty() {
            out.push(acc.clone());
        }
        if segment.is_empty() {
            continue;
        }
        acc.push_str(segment);
        acc.push('/');
    }
    out
}

/// Extracts the workflow name from a workflow schedule principal id:
/// `schedule:<org>/workflow/<wf>/<name>` -> Some(<wf>).
fn schedule_workflow_name(id: &str) -> Option<&str> {
    let rest = id.strip_prefix("schedule:")?;
    let mut parts = rest.split('/');
    let _org = parts.next()?;
    let kind = parts.next()?;
    if kind != "workflow" {
        return None;
    }
    let wf = parts.next()?;
    let _sched_name = parts.next()?;
    if parts.next().is_some() {
        return None;
    }
    Some(wf)
}

#[cfg(test)]
mod tests {
    use super::schedule_id;

    #[test]
    fn schedule_identity_includes_org_kind_owner_and_name_without_delimiter_collisions() {
        let own = schedule_id("personal", "agent", "runner", "tick");
        for identity in [
            schedule_id("other", "agent", "runner", "tick"),
            schedule_id("personal", "workflow", "runner", "tick"),
            schedule_id("personal", "agent", "other", "tick"),
            schedule_id("personal", "agent", "runner", "other"),
        ] {
            assert_ne!(own, identity);
        }
        assert_ne!(
            schedule_id("personal", "agent", "runner/a", "b"),
            schedule_id("personal", "agent", "runner", "a/b")
        );
    }
}
