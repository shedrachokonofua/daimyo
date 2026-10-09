// Baseline policies (spec §7.4). Always loaded, ahead of any org policy.
//
// A forbid anywhere denies the request, so the org-boundary forbid beats every
// default permit and every org permit. The run and human-task forbids are
// scoped to `Run` principals and `humantask::resolve` respectively, so they do
// not disturb the default permits for users and services.

// Rule 1: a principal may only act within the org whose issuer authenticated it.
@id("baseline-org-boundary")
forbid (
  principal,
  action,
  resource
)
unless {
  resource.org == principal.org
};

// Rule 2: a Run principal may invoke only operations listed in its revision's
// `calls` (context.calls holds "<agent>.<operation>").
@id("baseline-run-calls")
forbid (
  principal is Run,
  action == Action::"agent::invoke",
  resource is Operation
)
unless {
  context.calls.contains(resource.call)
};

// Rule 2: a Run principal may create only sandbox classes listed in its
// revision's `sandboxes`.
@id("baseline-run-sandboxes")
forbid (
  principal is Run,
  action == Action::"sandbox::create",
  resource is SandboxClass
)
unless {
  context.sandboxes.contains(resource.name)
};

// Rule 2: a Run principal may use and delete only sandboxes it owns.
@id("baseline-run-sandbox-owner")
forbid (
  principal is Run,
  action in [Action::"sandbox::use", Action::"sandbox::delete"],
  resource is Sandbox
)
unless {
  resource.owner == principal.sub
};

// Rule 2: a Run principal may write artifacts only for itself.
@id("baseline-run-artifacts")
forbid (
  principal is Run,
  action == Action::"artifact::write",
  resource is Artifact
)
unless {
  resource.run == principal.name
};

// Users and services that may read a run may attach artifacts to it (the
// owner rule of §7.4): the engine authorizes user writes through the same
// `run::read`-shaped check the reads use, so the artifact actions need
// default permits mirroring the run ones.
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
// runs may read org datasets but never write them.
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

@id("baseline-default-dataset-read-run")
permit (
  principal is Run,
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

// Rule 3: humantask::resolve requires the principal to match an assignee,
// either by user id or by one of the user's groups.
@id("baseline-humantask-assignee")
forbid (
  principal,
  action == Action::"humantask::resolve",
  resource is HumanTask
)
unless {
  (principal is User && resource.assignees.contains(principal.name))
  || (principal is User && principal.groups.containsAny(resource.assignees))
};

// Default permits: users and services of an org may invoke and read agents and
// read and cancel runs within their org. Rule 1 still confines them to their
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

@id("baseline-default-run-read")
permit (
  principal is User,
  action == Action::"run::read",
  resource is Run
);

@id("baseline-default-run-read-service")
permit (
  principal is Service,
  action == Action::"run::read",
  resource is Run
);

@id("baseline-default-run-cancel")
permit (
  principal is User,
  action == Action::"run::cancel",
  resource is Run
);

@id("baseline-default-run-cancel-service")
permit (
  principal is Service,
  action == Action::"run::cancel",
  resource is Run
);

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
// may create sessions, and a `Run` principal may create sessions only on
// operations listed in its revision's `calls` (the `Session.call`
// attribute carries the same `<agent>.<operation>` shape as
// `Operation.call`).
@id("baseline-run-session-create")
forbid (
  principal is Run,
  action == Action::"session::create",
  resource is Operation
)
unless {
  context.calls.contains(resource.call)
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
  action in [Action::"session::use", Action::"session::read", Action::"session::close"],
  resource is Session
)
when {
  resource.owner == principal.sub
};
