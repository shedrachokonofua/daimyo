// Baseline policies (spec §7.4). Always loaded, ahead of any org policy.
//
// A forbid anywhere denies the request, so the org-boundary forbid beats every
// default permit and every org permit. The task and approval forbids are
// scoped to `Task` principals and `approval::resolve` respectively, so they do
// not disturb the default permits for users and services.

// Rule 1: a principal may only act within the org whose issuer authenticated it.
@id("baseline-org-boundary")
forbid (
  principal,
  action,
  resource
)
unless {
  resource has org && principal has org && resource.org == principal.org
};

// The external-model trust boundary cannot be widened by an org permit.
@id("baseline-external-own-task")
forbid (principal is Task, action, resource)
when { principal has external && principal.external }
unless {
  context.external_own_task != "" && (
    (resource is Task && resource.name == context.external_own_task
      && action in [Action::"task::read", Action::"task::cancel"])
    || (resource is Artifact && resource.task == context.external_own_task
      && action in [Action::"artifact::read", Action::"artifact::write"])
  )
};

@id("baseline-external-task-lifecycle")
permit (principal is Task, action, resource is Task)
when {
  principal has external && principal.external
  && resource.name == context.external_own_task
  && action in [Action::"task::read", Action::"task::cancel"]
};

@id("baseline-external-task-artifacts")
permit (principal is Task, action, resource is Artifact)
when {
  principal has external && principal.external
  && resource.task == context.external_own_task
  && action in [Action::"artifact::read", Action::"artifact::write"]
};

// Configuration writes default to org admins only. Group entities carry the
// authenticated org; rule 1 still denies every cross-org request. Org policies
// may grant additional writers or forbid these default permits.
@id("baseline-default-project-admin-write")
permit (
  principal is User in Group::"admin",
  action in [Action::"project::create", Action::"project::delete"],
  resource is Project
);

@id("baseline-default-agent-admin-write")
permit (
  principal is User in Group::"admin",
  action in [Action::"agent::create", Action::"agent::update", Action::"agent::delete"],
  resource is Agent
);

@id("baseline-default-workflow-admin-write")
permit (
  principal is User in Group::"admin",
  action in [Action::"workflow::create", Action::"workflow::update", Action::"workflow::delete"],
  resource is Workflow
);

@id("baseline-default-bundle-admin-write")
permit (
  principal is User in Group::"admin",
  action in [Action::"bundle::create", Action::"bundle::update", Action::"bundle::delete"],
  resource is Bundle
);

// ConfigBundle summary reads mirror agent::read: org users and services may
// inspect bundle versions and skill listings inside their own org. Rule 1
// confines them to their own org and any org forbid overrides these permits.
@id("baseline-default-bundle-read")
permit (
  principal is User,
  action == Action::"bundle::read",
  resource is Bundle
);

@id("baseline-default-bundle-read-service")
permit (
  principal is Service,
  action == Action::"bundle::read",
  resource is Bundle
);

// Rule 2: a Task principal may invoke only operations listed in its revision's
// `calls` (context.calls holds "<agent>.<operation>").
@id("baseline-task-calls")
forbid (
  principal is Task,
  action == Action::"agent::invoke",
  resource is Operation
)
unless {
  context has calls && resource has call && context.calls.contains(resource.call)
};

// Rule 2: a Task principal may create only sandbox classes listed in its
// revision's `sandboxes`.
@id("baseline-task-sandboxes")
forbid (
  principal is Task,
  action == Action::"sandbox::create",
  resource is SandboxClass
)
unless {
  context has sandboxes && resource has name && context.sandboxes.contains(resource.name)
};

// Rule 2: a Task principal may use and delete only sandboxes it owns. A
// task-owned sandbox records the task id as its owner (the `sandboxes.owner`
// column, which task cleanup also keys on), and the task id is the Task
// principal's `name`; any other owner is a principal `sub`, never a bare id.
//
// A sandbox attached to a swarm (roadmap #17) is also usable, never
// deletable, by that swarm's members the attachment names (`*` for all):
// the principal's swarm membership is signed (SPEC-0005).
@id("baseline-task-sandbox-owner")
forbid (
  principal is Task,
  action in [Action::"sandbox::use", Action::"sandbox::delete"],
  resource is Sandbox
)
unless {
  (resource has owner && principal has name && resource.owner == principal.name) ||
  (action == Action::"sandbox::use" &&
   resource has swarm && resource has swarm_members &&
   principal has swarm && principal has swarm_alias &&
   resource.swarm == principal.swarm &&
   (resource.swarm_members.contains("*") ||
    resource.swarm_members.contains(principal.swarm_alias)))
};

// The attachment is the grant: a swarm member may use a sandbox its swarm's
// manager attached for it (roadmap #17), with no org permit of its own.
@id("baseline-swarm-sandbox-use")
permit (
  principal is Task,
  action == Action::"sandbox::use",
  resource is Sandbox
)
when {
  resource has swarm && resource has swarm_members &&
  principal has swarm && principal has swarm_alias &&
  resource.swarm == principal.swarm &&
  (resource.swarm_members.contains("*") ||
   resource.swarm_members.contains(principal.swarm_alias))
};

// Rule 2: a Task principal may write artifacts only for itself.
@id("baseline-task-artifacts")
forbid (
  principal is Task,
  action == Action::"artifact::write",
  resource is Artifact
)
unless {
  resource has task && principal has name && (resource.task == principal.name
    || (principal has external && principal.external && resource.task == context.external_own_task))
};

// Users and services that may read a task may attach artifacts to it (the
// owner rule of §7.4): the engine authorizes user writes through the same
// `task::read`-shaped check the reads use, so the artifact actions need
// default permits mirroring the task ones.
@id("baseline-default-artifact-write")
permit (
  principal is User,
  action == Action::"artifact::write",
  resource is Artifact
);

@id("baseline-default-artifact-write-service")
permit (
  principal is Service,
  action == Action::"artifact::write",
  resource is Artifact
);

@id("baseline-default-artifact-read")
permit (
  principal is User,
  action == Action::"artifact::read",
  resource is Artifact
);

@id("baseline-default-artifact-read-service")
permit (
  principal is Service,
  action == Action::"artifact::read",
  resource is Artifact
);

// Datasets (M5): org datasets upload through `dataset::write` and read back
// through `dataset::read`. Rule 1 still confines them to their own org, and
// tasks may read org datasets but never write them.
@id("baseline-default-dataset-read")
permit (
  principal is User,
  action == Action::"dataset::read",
  resource is Dataset
);

@id("baseline-default-dataset-read-service")
permit (
  principal is Service,
  action == Action::"dataset::read",
  resource is Dataset
);

@id("baseline-default-dataset-read-task")
permit (
  principal is Task,
  action == Action::"dataset::read",
  resource is Dataset
);

@id("baseline-default-dataset-write")
permit (
  principal is User,
  action == Action::"dataset::write",
  resource is Dataset
);

@id("baseline-default-dataset-write-service")
permit (
  principal is Service,
  action == Action::"dataset::write",
  resource is Dataset
);

// Files (§11c.2): a user or service may read, write and delete objects under
// its own `users/<person>/` prefix, where `<person>` is the principal's bare
// name (`person`, the `user:` prefix stripped), and objects under
// `projects/<project>/`. The owner and project a decision reads come from the
// key, so a registration is judged by the prefix it writes. A task may read
// any object its caller could read and may write only under its own agent home
// and its own task prefix. Anything else needs an org Policy.
@id("baseline-file-owner")
permit (
  principal is User,
  action in [Action::"file::read", Action::"file::write", Action::"file::delete"],
  resource is File
)
when { resource.owner == principal.person };

@id("baseline-file-owner-service")
permit (
  principal is Service,
  action in [Action::"file::read", Action::"file::write", Action::"file::delete"],
  resource is File
)
when { resource.owner == principal.person };

@id("baseline-file-project")
permit (
  principal is User,
  action in [Action::"file::read", Action::"file::write", Action::"file::delete"],
  resource is File
)
when { resource.prefix == "projects/" && resource.project != "" };

@id("baseline-file-project-service")
permit (
  principal is Service,
  action in [Action::"file::read", Action::"file::write", Action::"file::delete"],
  resource is File
)
when { resource.prefix == "projects/" && resource.project != "" };

@id("baseline-file-task-read")
permit (
  principal is Task,
  action == Action::"file::read",
  resource is File
)
when {
  resource.owner == principal.caller_person
  || (resource.prefix == "projects/" && resource.project != "")
  || resource.prefixes.contains(principal.agent_home)
  || resource.prefixes.contains(principal.task_prefix)
};

@id("baseline-file-task-write")
permit (
  principal is Task,
  action == Action::"file::write",
  resource is File
)
when {
  resource.prefixes.contains(principal.agent_home)
  || resource.prefixes.contains(principal.task_prefix)
};

// Rule 3: assigned approvals require a matching user id or group.
// Unassigned approvals are decided by org policies.
@id("baseline-approval-assignee")
forbid (
  principal,
  action == Action::"approval::resolve",
  resource is Approval
)
when {
  !(resource has assignees) || !resource.assignees.isEmpty()
}
unless {
  resource has assignees && (
    (principal is User && principal has name && resource.assignees.contains(principal.name))
    || (principal is User && principal has groups && principal.groups.containsAny(resource.assignees))
  )
};

// Approvals (§11.4): a user reads an approval it is an assignee of, directly or
// through one of its groups, the same test rule 3 applies to resolution. The
// approval list answers with the rows this permit covers (§15.2).
@id("baseline-approval-read-assignee")
permit (
  principal is User,
  action == Action::"approval::read",
  resource is Approval
)
when {
  resource.assignees.contains(principal.name)
  || principal.groups.containsAny(resource.assignees)
};

// Default permits: users and services of an org may invoke and read agents and
// read and cancel tasks within their org. Rule 1 still confines them to their
// own org, and any org `forbid` overrides these permits.
@id("baseline-default-agent-invoke")
permit (
  principal is User,
  action == Action::"agent::invoke",
  resource is Operation
);

@id("baseline-default-agent-invoke-service")
permit (
  principal is Service,
  action == Action::"agent::invoke",
  resource is Operation
);

@id("baseline-default-agent-read")
permit (
  principal is User,
  action == Action::"agent::read",
  resource is Agent
);

@id("baseline-default-agent-read-service")
permit (
  principal is Service,
  action == Action::"agent::read",
  resource is Agent
);

@id("baseline-default-task-read")
permit (
  principal is User,
  action == Action::"task::read",
  resource is Task
);

@id("baseline-default-task-read-service")
permit (
  principal is Service,
  action == Action::"task::read",
  resource is Task
);

@id("baseline-default-task-cancel")
permit (
  principal is User,
  action == Action::"task::cancel",
  resource is Task
);

@id("baseline-default-task-cancel-service")
permit (
  principal is Service,
  action == Action::"task::cancel",
  resource is Task
);

// Workload tokens may cancel only the child tasks they created. Their sub
// identifies the task or session, while the child's owner is that same sub.
@id("baseline-task-child-cancel")
permit (
  principal is Task,
  action == Action::"task::cancel",
  resource is Task
)
when {
  resource.owner == principal.sub
};

// Workflows (§11.5, §7.4): org users may read and start the workflows of their
// org, as they invoke agents. A run belongs to the principal that started it
// (`WorkflowRun.owner`), so its starter reads and cancels it. Rule 1 confines
// users to their org, and any org `forbid` overrides these permits. Ad-hoc
// `workflow-scripts:run` and `:save` authorize `workflow::start`, so they follow
// the same rule.
@id("baseline-default-workflow-start")
permit (
  principal is User,
  action == Action::"workflow::start",
  resource is Workflow
);

@id("baseline-default-workflow-read")
permit (
  principal is User,
  action == Action::"workflow::read",
  resource is Workflow
);

@id("baseline-workflow-run-owner-read")
permit (
  principal is User,
  action == Action::"workflow::read",
  resource is WorkflowRun
)
when {
  resource.owner == principal.sub
};

@id("baseline-workflow-run-owner-cancel")
permit (
  principal is User,
  action == Action::"workflow::cancel",
  resource is WorkflowRun
)
when {
  resource.owner == principal.sub
};

@id("baseline-workflow-run-owner-signal")
permit (
  principal is User,
  action == Action::"workflow::signal",
  resource is WorkflowRun
)
when {
  resource.owner == principal.sub
};

@id("baseline-workflow-run-owner-signal-service")
permit (
  principal is Service,
  action == Action::"workflow::signal",
  resource is WorkflowRun
)
when {
  resource.owner == principal.sub
};

// Attestations (M5): org users and services (CI) may post them; rule 1 still
// confines them to their own org, and any org `forbid` overrides these permits.
@id("baseline-default-attestation-write")
permit (
  principal is User,
  action == Action::"attestation::write",
  resource is Org
);

@id("baseline-default-attestation-write-service")
permit (
  principal is Service,
  action == Action::"attestation::write",
  resource is Org
);
// Sessions (§11a.5, X6). `session::create` is authorized against the turn
// `Operation`, exactly like `agent::invoke`: users and services of the org
// may create sessions, and a `Task` principal may create sessions only on
// operations listed in its revision's `calls` (the `Session.call`
// attribute carries the same `<agent>.<operation>` shape as
// `Operation.call`).
@id("baseline-task-session-create")
forbid (
  principal is Task,
  action == Action::"session::create",
  resource is Operation
)
unless {
  context has calls && resource has call && context.calls.contains(resource.call)
};

@id("baseline-default-session-create")
permit (
  principal is User,
  action == Action::"session::create",
  resource is Operation
);

@id("baseline-default-session-create-service")
permit (
  principal is Service,
  action == Action::"session::create",
  resource is Operation
);

// Baseline: only the creating principal may use, read, or close a session;
// org policies may widen this. The default-deny leaves every non-owner
// without a permit, so no forbid is needed to keep them out.
@id("baseline-default-session-owner")
permit (
  principal,
  action in [Action::"session::use", Action::"session::read", Action::"session::close", Action::"session::rewind"],
  resource is Session
)
when {
  resource has owner && principal has sub && resource.owner == principal.sub
};

// Org admins may read (never use, close or rewind) any session in their own
// org, so an operator can follow sessions owned by service principals such as
// swarm members, which inherit the swarm owner. Rule 1 already confines this
// to the admin's org; the condition restates it so the widening stands alone.
@id("baseline-session-admin-read")
permit (
  principal is User in Group::"admin",
  action == Action::"session::read",
  resource is Session
)
when {
  resource has org && principal has org && resource.org == principal.org
};

// Schedule definitions and controls default to org admins. Services receive
// scoped grants from org/project policy, never an implicit org-wide permit.
// Schedule -> Project -> Org ancestry also supports project-group policies.
@id("baseline-schedule-admin")
permit (
  principal is User in Group::"admin",
  action in [Action::"schedule::create", Action::"schedule::update", Action::"schedule::delete",
    Action::"schedule::read", Action::"schedule::pause", Action::"schedule::resume", Action::"schedule::run"],
  resource is Schedule
);
// Scheduled workflows (P-D1): a schedule's service principal may start and
// read exactly the workflow that owns the schedule, and read its own runs.
@id("baseline-workflow-schedule-start")
permit (
  principal is Service,
  action in [Action::"workflow::start", Action::"workflow::read"],
  resource is Workflow
)
when {
  principal has workflow && principal.workflow == resource.name
};
@id("baseline-workflow-schedule-run-read")
permit (
  principal is Service,
  action == Action::"workflow::read",
  resource is WorkflowRun
)
when {
  resource.owner == principal.sub
};

// Memory stores (§11c.3): a user or service of the org reads, writes and
// deletes memories and dreams a store. Rule 1 confines them to their own org,
// and a `MemoryStore` is a child of its `Project`, so an org or project
// `Policy` narrows these permits to one project. A task may read the stores
// its revision mounts and write only the ones mounted `access: write`: the
// mount is the grant, exactly as `calls` and `sandboxes` are for rule 2.
@id("baseline-memory-user")
permit (
  principal is User,
  action in [Action::"memory::read", Action::"memory::write", Action::"memory::delete", Action::"memory::dream", Action::"memory::attach"],
  resource is MemoryStore
);

@id("baseline-memory-service")
permit (
  principal is Service,
  action in [Action::"memory::read", Action::"memory::write", Action::"memory::delete", Action::"memory::dream", Action::"memory::attach"],
  resource is MemoryStore
);

@id("baseline-memory-task-read")
permit (
  principal is Task,
  action == Action::"memory::read",
  resource is MemoryStore
)
when { context.memory.contains(resource.name) };

@id("baseline-memory-task-write")
permit (
  principal is Task,
  action == Action::"memory::write",
  resource is MemoryStore
)
when { context.memory_write.contains(resource.name) };

// A task or session gives an agent it calls only stores it holds itself
// (SPEC-0004). The engine also holds the access to what the caller has.
@id("baseline-memory-task-attach")
permit (
  principal is Task,
  action == Action::"memory::attach",
  resource is MemoryStore
)
when { context.memory.contains(resource.name) };

// A task reviews the dreams of a store it mounts `access: write`: it lists,
// reads, approves and denies them. The engine confines it to the namespace
// its mount resolves for the caller it acts for, the one its sync writes, and
// lets no task start a dream (§11c.3).
@id("baseline-memory-task-dream")
permit (
  principal is Task,
  action == Action::"memory::dream",
  resource is MemoryStore
)
when { context.memory_write.contains(resource.name) };

// A store with an owner is that person's alone: a shared store (the empty
// owner) is everyone's, an owned one only the principal whose bare name
// (`person`, the `user:` prefix stripped) it names. This is the same name the
// files and the `users/<person>/` prefix use (§11c.2). The owner is a fact of
// the store, set when it is created (SPEC-0004). A task is not covered: it
// reaches only the stores attached to its workload, which the rules above
// read from `context.memory`.
@id("baseline-memory-namespace")
forbid (
  principal is User,
  action in [Action::"memory::read", Action::"memory::write", Action::"memory::delete", Action::"memory::dream", Action::"memory::attach"],
  resource is MemoryStore
)
unless { resource has owner && principal has person && (resource.owner == "" || resource.owner == principal.person) };

@id("baseline-memory-namespace-service")
forbid (
  principal is Service,
  action in [Action::"memory::read", Action::"memory::write", Action::"memory::delete", Action::"memory::dream", Action::"memory::attach"],
  resource is MemoryStore
)
unless { resource has owner && principal has person && (resource.owner == "" || resource.owner == principal.person) };

// A memory agent's task carries a namespace's memory: its input names the
// documents and its result is the documents it rewrote, the lines it kept or
// the notes it took (§11c.3). The rules above keep a per-user namespace to
// its person, and the default that lets every user of an org read every task
// would hand the same documents to all of them through the task. So such a
// task is read only by the principal it runs as: the person, the upkeep
// service, or the task itself. Anyone else reviews a dream through the dream
// routes, which `memory::dream` guards. Org `qa`, 2026-11-23: one person read
// another's dreamer task and got the twelve documents of its result, while
// the memory routes refused the same person that namespace.
@id("baseline-memory-agent-task")
forbid (
  principal,
  action == Action::"task::read",
  resource is Task
)
when {
  resource has agent_home
  && ["agents/dreamer/home/", "agents/memory-checker/home/", "agents/memory-observer/home/"].contains(resource.agent_home)
}
unless { principal has sub && resource has owner && resource.owner == principal.sub };

// Runtime swarms (SPEC-0005 §5.4): org users and services may create and list
// swarms inside a project. Only the swarm owner manages, closes, reads, or
// posts to a swarm by default; member workloads may read and post only to the
// swarm signed in their own token, never sibling sessions. External members
// remain confined by `baseline-external-own-task`.
@id("baseline-default-swarm-create")
permit (
  principal is User,
  action in [Action::"swarm::create", Action::"swarm::read"],
  resource is Project
);

@id("baseline-default-swarm-create-service")
permit (
  principal is Service,
  action in [Action::"swarm::create", Action::"swarm::read"],
  resource is Project
);

@id("baseline-default-swarm-owner")
permit (
  principal,
  action in [Action::"swarm::read", Action::"swarm::post", Action::"swarm::manage", Action::"swarm::close"],
  resource is Swarm
)
when {
  resource has owner && principal has sub && resource.owner == principal.sub
};

@id("baseline-swarm-member")
permit (
  principal is Task,
  action in [Action::"swarm::read", Action::"swarm::post"],
  resource is Swarm
)
when {
  principal has swarm && principal.swarm == resource.name
};

// Data stores (P1b, #22-#24): a user or service of the org creates stores
// and reads and writes them; rule 1 confines them to their own org, and a
// `DataStore` is a child of its `Project`, so a `Policy` narrows these to one
// project. A task reaches only stores attached to it: it reads every one and
// writes only those attached for write. The attachment is the grant; a
// spawned task inherits none. External tasks are refused by rule 0.
@id("baseline-data-store-user")
permit (
  principal is User,
  action in [Action::"store::create", Action::"store::delete", Action::"store::attach",
    Action::"state::read", Action::"state::list", Action::"state::create", Action::"state::update",
    Action::"state::delete", Action::"state::history", Action::"state::restore", Action::"state::delegate",
    Action::"doc::read", Action::"doc::write", Action::"doc::fork", Action::"doc::merge"],
  resource
);

@id("baseline-data-store-service")
permit (
  principal is Service,
  action in [Action::"store::create", Action::"store::delete", Action::"store::attach",
    Action::"state::read", Action::"state::list", Action::"state::create", Action::"state::update",
    Action::"state::delete", Action::"state::history", Action::"state::restore", Action::"state::delegate",
    Action::"doc::read", Action::"doc::write", Action::"doc::fork", Action::"doc::merge"],
  resource
);

@id("baseline-data-store-task-read")
permit (
  principal is Task,
  action in [Action::"state::read", Action::"state::list", Action::"state::history", Action::"doc::read"],
  resource is DataStore
)
when { context.stores.contains(resource.name) };

@id("baseline-data-store-task-write")
permit (
  principal is Task,
  action in [Action::"state::create", Action::"state::update", Action::"state::delete",
    Action::"state::restore", Action::"doc::write", Action::"doc::fork", Action::"doc::merge"],
  resource is DataStore
)
when { context.stores_write.contains(resource.name) };

// A task passes on only stores it holds for write (non-inheritance: nothing
// passes unless explicitly attached at the child's creation).
@id("baseline-data-store-task-delegate")
permit (
  principal is Task,
  action in [Action::"state::delegate", Action::"store::attach"],
  resource is DataStore
)
when { context.stores_write.contains(resource.name) };
