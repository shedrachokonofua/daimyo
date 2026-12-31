//! Static machine validation at admission (roadmap #9).
//!
//! Rejects definitions that cannot run as written: unknown or unreachable
//! states, CEL that does not compile, a data schema that does not compile or
//! that the initial data violates, operations the agent does not declare,
//! and capabilities that widen their ceiling (D10). Warnings flag designs
//! that run but are likely mistakes.

use std::collections::{BTreeMap, BTreeSet, VecDeque};

use daimyo_expr::Expr;
use daimyo_types::machine::{Action, Capabilities, MachineDef};
use serde::{Deserialize, Serialize};

use crate::caps;
use crate::eval::check_data;

/// How bad an issue is.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum Severity {
    /// Admission refuses the definition.
    Error,
    /// Admitted, but probably not intended.
    Warning,
}

/// One finding.
#[derive(Clone, Debug, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct Issue {
    /// Severity.
    pub severity: Severity,
    /// Where: `states.<name>.on[<i>].when`, ...
    pub path: String,
    /// What is wrong.
    pub message: String,
}

/// What the host knows that the definition is checked against.
#[derive(Clone, Debug, Default)]
pub struct Environment {
    /// Operations the agent declares (empty: not checked).
    pub operations: BTreeSet<String>,
    /// The host's capability ceiling.
    pub ceiling: Capabilities,
}

#[derive(Default)]
struct Findings {
    contracts: BTreeMap<String, serde_json::Value>,
    strict: bool,
    issues: Vec<Issue>,
    derived: BTreeSet<String>,
    locals: BTreeSet<String>,
}

fn identifier(name: &str) -> bool {
    name.starts_with(|c: char| c.is_ascii_alphabetic() || c == '_')
        && name.chars().all(|c| c.is_ascii_alphanumeric() || c == '_')
}

fn definitions(f: &mut Findings, derived: &BTreeMap<String, String>) {
    f.derived = derived.keys().cloned().collect();
    if derived.len() > 64 {
        f.error("derived", "at most 64 definitions");
        return;
    }
    let mut edges = BTreeMap::new();
    for (name, source) in derived {
        let path = format!("derived.{name}");
        if !identifier(name) {
            f.error(&path, "invalid identifier")
        }
        if let Some(r) = f.references(&path, source) {
            for root in &r.roots {
                if !matches!(
                    root.as_str(),
                    "input" | "data" | "leases" | "board" | "members" | "memberList" | "sandboxes"
                ) {
                    f.error(&path, format!("derived cannot read {root}"));
                }
            }
            edges.insert(name.clone(), r.derived);
        }
    }
    for _ in 0..12 {
        let ready: BTreeSet<_> = edges
            .iter()
            .filter(|(_, deps)| deps.is_empty())
            .map(|(k, _)| k.clone())
            .collect();
        edges.retain(|k, deps| {
            deps.retain(|d| !ready.contains(d));
            !ready.contains(k)
        });
    }
    for name in edges.keys() {
        f.error(
            format!("derived.{name}"),
            "cycle, missing dependency or depth over 12",
        )
    }
}

impl Findings {
    fn error(&mut self, path: impl Into<String>, message: impl Into<String>) {
        self.issues.push(Issue {
            severity: Severity::Error,
            path: path.into(),
            message: message.into(),
        });
    }
    fn warn(&mut self, path: impl Into<String>, message: impl Into<String>) {
        self.issues.push(Issue {
            severity: Severity::Warning,
            path: path.into(),
            message: message.into(),
        });
    }
    fn cel(&mut self, path: &str, source: &str) {
        self.pure_cel(path, source.strip_prefix('=').unwrap_or(source));
    }
    fn pure_cel(&mut self, path: &str, source: &str) {
        self.references(path, source);
    }
    fn references(&mut self, path: &str, source: &str) -> Option<daimyo_expr::References> {
        match Expr::compile(source)
            .map_err(|e| format!("CEL does not compile: {e}"))
            .and_then(|e| e.binding_references())
        {
            Err(e) => {
                self.error(path, e);
                None
            }
            Ok(r) => {
                'fields: for fields in &r.paths {
                    let full = fields.join(".");
                    if self.contracts.contains_key(&full) {
                        continue;
                    }
                    let Some((prefix, schema)) = self
                        .contracts
                        .iter()
                        .rev()
                        .find(|(p, _)| full.starts_with(&format!("{p}.")))
                    else {
                        if self.strict
                            && (matches!(
                                fields[0].as_str(),
                                "data"
                                    | "input"
                                    | "board"
                                    | "members"
                                    | "leases"
                                    | "memberList"
                                    | "sandboxes"
                            ) || full.starts_with("event.payload."))
                        {
                            self.error(path,format!("untyped path {full}; declare a schema or explicitly allowUntyped"));
                        }
                        continue;
                    };
                    let tail = &fields[prefix.split('.').count()..];
                    if !crate::contracts::accepts(schema, tail, self.strict, None) {
                        self.error(path, format!("invalid schema path {full}"));
                        continue 'fields;
                    }
                    let boolean = r.selection.as_ref() == Some(fields)
                        && (path.ends_with(".when") || path.ends_with(".filter"));
                    let mut expected = r
                        .comparisons
                        .iter()
                        .filter(|(p, _)| p == fields)
                        .map(|(_, ty)| *ty)
                        .chain(boolean.then_some("boolean"));
                    if let Some(want) = expected
                        .find(|ty| !crate::contracts::accepts(schema, tail, self.strict, Some(ty)))
                    {
                        self.error(
                            path,
                            format!("incompatible type for {full}, expected {want}"),
                        );
                    }
                }
                for key in &r.locals {
                    if !self.locals.contains(key) {
                        self.error(path, format!("unknown local.{key}"))
                    }
                }
                for key in &r.derived {
                    if !self.derived.contains(key) {
                        self.error(path, format!("unknown derived {key}"))
                    }
                }
                Some(r)
            }
        }
    }
    /// A `=`-prefixed text field is CEL; anything else is a literal.
    fn text(&mut self, path: &str, source: &str) {
        if source.starts_with('=') {
            self.cel(path, source);
        }
    }
}

/// An explicit engine failure handler, shared by admission and receipt routing.
/// A complex predicate requires an unguarded fallback to prove coverage.
pub fn handles_failure(
    state: &daimyo_types::machine::StateDef,
    kind: &str,
    name: Option<&str>,
) -> bool {
    state.on.iter().any(|h| {
        h.event.kind.as_str() == kind
            && h.event
                .name
                .as_deref()
                .is_none_or(|pattern| name.is_some_and(|n| caps::covers(pattern, n)))
            && h.event.from.as_ref().is_none_or(|from| {
                from.author_kind
                    .is_none_or(|author| author == daimyo_types::machine::AuthorKind::Engine)
            })
            && h.event.filter.iter().chain(&h.when).all(|expr| {
                Expr::compile(expr).is_ok_and(|e| e.accepts_failure(kind == "turnEnded"))
            })
    })
}

fn failure_handled(action: &Action, state: &daimyo_types::machine::StateDef) -> bool {
    let handles = |kind, name| handles_failure(state, kind, name);
    let receipt = action.notification().and_then(|n| n.name.as_deref());
    match action {
        Action::Call(c) => handles("callEnded", Some(c.name.as_ref().unwrap_or(&c.grant))),
        Action::PrepareSandbox(a) => handles("sandboxPrepared", Some(&a.name)),
        Action::RunTurn(_) | Action::Interrupt(_) => handles("turnEnded", Some("failed")),
        Action::AcquireLease(_) => handles("lease", Some("refused")),
        Action::StoreWrite(_) => handles("store", Some("refused")),
        Action::RequestBoard(_)
        | Action::RequestBoardMany(_)
        | Action::SettleBoard(_)
        | Action::CancelBoard(_) => {
            handles("board", Some("effectFailed"))
                || receipt.is_some_and(|n| handles("effectEnded", Some(n)))
        }
        Action::RequestApproval(_) => handles("effectEnded", receipt.or(Some("requestApproval"))),
        Action::WithdrawApproval(_) => handles("effectEnded", receipt.or(Some("withdrawApproval"))),
        Action::Recruit(_) => handles("effectEnded", receipt.or(Some("recruit"))),
        Action::Retire(_) => handles("effectEnded", receipt.or(Some("retire"))),
        Action::Signal(_)
        | Action::Emit(_)
        | Action::Steer(_)
        | Action::Alarm(_)
        | Action::CancelAlarm(_)
        | Action::ReleaseLease(_)
        | Action::Use(_) => true,
    }
}

/// Validates `def`. Admission refuses it when any issue is an error.
pub fn validate(def: &MachineDef, env: &Environment) -> Vec<Issue> {
    let mut f = Findings::default();
    if !matches!(def.version, None | Some(1 | 2)) {
        f.error("version", "expected 1 or 2");
    }
    if def.supervised() {
        f.strict = !def.allow_untyped;
        if f.strict {
            f.contracts = crate::contracts::world();
        }
        if def.max_lifetime.is_none_or(|v| v.as_secs() > 315360000) {
            f.error("maxLifetime", "required, at most 3650d");
        }
        if def
            .on_error
            .as_ref()
            .is_some_and(|s| !def.states.contains_key(s))
        {
            f.error("onError", "unknown fallback state");
        }
        if let Some(input) = &def.input_schema {
            if let Err(e) = jsonschema::validator_for(&input.0) {
                f.error("inputSchema", e.to_string());
            }
            f.contracts.insert("input".into(), input.0.clone());
        }
        if let Some(schema) = def.data.as_ref().and_then(|d| d.schema.as_ref()) {
            f.contracts.insert("data".into(), schema.0.clone());
        }
        for (key, schema) in def
            .event_schemas
            .iter()
            .chain(&def.workflow_outputs)
            .chain(def.workflow_member_outputs.values().flatten())
        {
            if let Err(e) = jsonschema::validator_for(&schema.0) {
                f.error(key, e.to_string());
            }
        }
    } else if def.input_schema.is_some()
        || def.max_lifetime.is_some()
        || def.on_error.is_some()
        || !def.event_schemas.is_empty()
        || !def.workflow_outputs.is_empty()
        || !def.workflow_member_outputs.is_empty()
        || def.allow_untyped
    {
        f.error("version", "supervision requires version 2");
    }
    if def.states.is_empty() {
        f.error("states", "a machine needs at least one state");
        return f.issues;
    }
    if !def.states.contains_key(&def.initial) {
        f.error(
            "initial",
            format!("unknown initial state `{}`", def.initial),
        );
    }
    if def.max_transitions == 0 {
        f.error("maxTransitions", "must be positive");
    }
    if let Some(limit) = &def.on_limit {
        match def.states.get(limit) {
            None => f.error("onLimit", format!("unknown state `{limit}`")),
            Some(s) if !s.terminal => f.warn(
                "onLimit",
                format!("`{limit}` is not terminal; a machine at its limit can only leave it once"),
            ),
            _ => {}
        }
    }
    if def.hop_limit == Some(0) {
        f.error("hopLimit", "must be positive");
    }
    // Data: schema compiles and the initializers compile.
    if let Some(decl) = &def.data {
        if let Some(schema) = &decl.schema
            && let Err(e) = jsonschema::validator_for(&schema.0)
        {
            f.error("data.schema", format!("schema does not compile: {e}"));
        }
        for (key, expr) in &decl.initial {
            f.cel(&format!("data.initial.{key}"), expr);
        }
        // Initial data that only depends on literals must satisfy the schema.
        if decl.initial.values().all(|e| !e.contains("input"))
            && let Ok(data) = crate::eval::initial_data(def, &serde_json::Value::Null)
            && let Err(e) = check_data(def, &data)
        {
            f.error(
                "data.initial",
                format!("initial data violates the schema: {e}"),
            );
        }
    }
    // Capabilities narrow monotonically from the host down (D10).
    let machine_caps =
        match caps::narrow(&env.ceiling, &def.capabilities.clone().unwrap_or_default()) {
            Ok(c) => c,
            Err(e) => {
                f.error("capabilities", e);
                env.ceiling.clone()
            }
        };
    // A lease binds only grants the machine may hold at all (D7).
    for (lease, grants) in caps::lease_bound_grants(def) {
        for grant in grants {
            if !caps::allows(&machine_caps.grants, &grant) {
                f.error(
                    "capabilities",
                    format!(
                        "lease `{lease}` binds grant `{grant}`, which the machine does not hold"
                    ),
                );
            }
        }
    }
    // A fenced write or call names a lease the machine acquires somewhere.
    let leases: BTreeSet<&str> = caps::all_actions(def)
        .filter_map(|a| match a {
            Action::AcquireLease(l) => Some(l.name.as_str()),
            _ => None,
        })
        .collect();
    for action in caps::all_actions(def) {
        let (path, fence) = match action {
            Action::StoreWrite(w) => ("storeWrite.fence", &w.fence),
            Action::Call(c) => ("call.fence", &c.fence),
            _ => continue,
        };
        if let Some(fence) = fence
            && (fence.trim().is_empty() || !leases.contains(fence.as_str()))
        {
            f.error(
                path,
                format!("fence `{fence}` names no lease this machine acquires"),
            );
        }
    }
    let mut edges: BTreeMap<&str, BTreeSet<String>> = BTreeMap::new();
    definitions(&mut f, &def.derived);
    for (name, g) in &def.action_groups {
        let path = format!("actionGroups.{name}");
        f.locals = g.params.iter().cloned().collect();
        if !identifier(name)
            || g.params.len() > 32
            || f.locals.len() != g.params.len()
            || g.params.iter().any(|p| !identifier(p))
        {
            f.error(
                &path,
                "expected an identifier and up to 32 distinct parameter identifiers",
            );
        }
        check_actions(&mut f, def, &path, &g.actions, &machine_caps, env);
        f.locals.clear();
    }
    for (name, state) in &def.states {
        let at = format!("states.{name}");
        f.contracts.retain(|key, _| !key.starts_with("event."));
        let out = edges.entry(name.as_str()).or_default();
        if def.supervised() {
            if let Some(target) = &def.on_error {
                out.insert(target.clone());
            }
            let mut approval = false;
            for (entry, site, actions, target) in
                std::iter::once((true, format!("{at}.enter"), &state.enter, name)).chain(
                    state.on.iter().enumerate().map(|(i, h)| {
                        (
                            false,
                            format!("{at}.on[{i}].actions"),
                            &h.actions,
                            h.to.as_ref().unwrap_or(name),
                        )
                    }),
                )
            {
                for (path, step) in crate::groups::expand(def, actions, &site).unwrap_or_default() {
                    let crate::groups::Step::Action(action) = step else {
                        continue;
                    };
                    approval |= entry && matches!(action, Action::RequestApproval(_));
                    if def.on_error.is_none()
                        && let Some(receiver) = def.states.get(target)
                        && !failure_handled(action, receiver)
                    {
                        f.error(
                            path,
                            format!("action requires a failure handler in {target} or onError"),
                        );
                    }
                }
            }
            if !state.terminal && state.timeout.is_none() && !approval {
                f.error(&at, "waiting states require timeout or an entry approval");
            }
        }
        let caps_here = match caps::narrow(
            &machine_caps,
            &state.capabilities.clone().unwrap_or_default(),
        ) {
            Ok(c) => c,
            Err(e) => {
                f.error(format!("{at}.capabilities"), e);
                machine_caps.clone()
            }
        };
        if let Some(op) = &state.operation {
            if !env.operations.is_empty() && !env.operations.contains(op) {
                f.error(
                    format!("{at}.operation"),
                    format!("the agent declares no operation `{op}`"),
                );
            }
            if !caps::allows(&caps_here.operations, op) {
                f.error(
                    format!("{at}.operation"),
                    format!("operation `{op}` is outside the state's capabilities"),
                );
            }
        }
        if let Some(timeout) = &state.timeout {
            if let Some(expr) = &timeout.awaits_item {
                let path = format!("{at}.timeout.awaitsItem");
                if let Some(refs) = f.references(&path, expr)
                    && refs.roots.iter().any(|root| root != "data")
                {
                    f.error(path, "awaitsItem only has access to data");
                }
            }
            if def.states.contains_key(&timeout.to) {
                out.insert(timeout.to.clone());
            } else {
                f.error(
                    format!("{at}.timeout.to"),
                    format!("unknown state `{}`", timeout.to),
                );
            }
        }
        if state.terminal && (!state.on.is_empty() || state.timeout.is_some()) {
            f.warn(
                at.clone(),
                "a terminal state's handlers and timeout never run",
            );
        }
        check_actions(
            &mut f,
            def,
            &format!("{at}.enter"),
            &state.enter,
            &caps_here,
            env,
        );
        for (i, handler) in state.on.iter().enumerate() {
            let hp = format!("{at}.on[{i}]");
            if def.supervised() {
                f.contracts.retain(|key, _| !key.starts_with("event."));
                let kind = handler.event.kind.as_str();
                let key = format!("{kind}/{}", handler.event.name.as_deref().unwrap_or(""));
                if let Some(schema) = def
                    .event_schemas
                    .get(&key)
                    .or_else(|| def.event_schemas.get(kind))
                {
                    f.contracts.insert("event.payload".into(), schema.0.clone());
                }
                if f.strict
                    && let Some(schema) =
                        crate::contracts::envelope(kind, handler.event.name.as_deref())
                {
                    f.contracts.entry("event.payload".into()).or_insert(schema);
                }
                if kind == "board"
                    && let Some(result) = crate::contracts::results(def)
                {
                    for prefix in ["event.payload.result", "event.payload.item.result"] {
                        f.contracts.insert(prefix.into(), result.clone());
                    }
                    f.contracts.entry("event.payload".into()).or_insert_with(
                        || serde_json::json!({"properties":{"item":{},"result":{}}}),
                    );
                }
            }
            if let Some(filter) = &handler.event.filter {
                f.cel(&format!("{hp}.event.filter"), filter);
            }
            if let Some(name) = &handler.event.name
                && name.contains('*')
                && !name.ends_with('*')
            {
                f.error(
                    format!("{hp}.event.name"),
                    "`*` may only end a name pattern",
                );
            }
            for (key, expr) in [
                ("orderBy", &handler.order_by),
                ("supersedeThrough", &handler.supersede_through),
            ] {
                if let Some(expr) = expr {
                    f.cel(&format!("{hp}.{key}"), expr);
                }
            }
            if handler.supersede_through.is_some() && handler.order_by.is_none() {
                f.warn(
                    format!("{hp}.supersedeThrough"),
                    "without orderBy the cutoff compares inbox sequence numbers",
                );
            }
            check_bindings(&mut f, &hp, &handler.bindings);
            if let Some(expr) = &handler.when {
                f.cel(&format!("{hp}.when"), expr)
            }
            for (path, expr) in &handler.assign {
                if path.split('.').any(str::is_empty) {
                    f.error(format!("{hp}.assign.{path}"), "empty path segment");
                }
                f.cel(&format!("{hp}.assign.{path}"), expr);
            }
            let target_caps = handler
                .to
                .as_ref()
                .and_then(|t| def.states.get(t))
                .and_then(|t| {
                    caps::narrow(&machine_caps, &t.capabilities.clone().unwrap_or_default()).ok()
                })
                .unwrap_or_else(|| caps_here.clone());
            check_actions(
                &mut f,
                def,
                &format!("{hp}.actions"),
                &handler.actions,
                &target_caps,
                env,
            );
            f.locals.clear();
            if let Some(to) = &handler.to {
                if def.states.contains_key(to) {
                    out.insert(to.clone());
                } else {
                    f.error(format!("{hp}.to"), format!("unknown state `{to}`"));
                }
            }
            // A later handler with the same matcher and no guard is shadowed.
            if handler.when.is_none() && handler.event.filter.is_none() {
                for (k, later) in state.on.iter().enumerate().skip(i + 1) {
                    if later.event == handler.event {
                        f.warn(
                            format!("{at}.on[{k}]"),
                            format!("never wins: on[{i}] takes the same events unconditionally"),
                        );
                    }
                }
            }
        }
    }
    if let Some(limit) = &def.on_limit {
        // Any state may divert to onLimit.
        for out in edges.values_mut() {
            out.insert(limit.clone());
        }
    }
    // Reachability from `initial`.
    let mut seen = BTreeSet::new();
    let mut queue = VecDeque::from([def.initial.clone()]);
    while let Some(s) = queue.pop_front() {
        if !seen.insert(s.clone()) {
            continue;
        }
        for next in edges.get(s.as_str()).into_iter().flatten() {
            queue.push_back(next.clone());
        }
    }
    for name in def.states.keys() {
        if !seen.contains(name) {
            f.error(
                format!("states.{name}"),
                "unreachable from the initial state",
            );
        }
    }
    f.issues
}

fn check_actions(
    f: &mut Findings,
    def: &MachineDef,
    at: &str,
    actions: &[Action],
    caps: &Capabilities,
    env: &Environment,
) {
    use crate::groups::{Step, expand};
    let plan = match expand(def, actions, at) {
        Ok(p) => p,
        Err(e) => {
            f.error(at, e);
            return;
        }
    };
    let mut stack = vec![];
    for (site, step) in plan {
        match step {
            Step::Push(call) => {
                for (key, expr) in &call.args {
                    f.pure_cel(&format!("{site}.args.{key}"), expr)
                }
                stack.push(std::mem::replace(
                    &mut f.locals,
                    call.args.keys().cloned().collect(),
                ));
            }
            Step::Pop => f.locals = stack.pop().expect("balanced group plan"),
            Step::Action(a) => check_action(f, def, &site, a, caps, env),
        }
    }
}

fn check_action(
    f: &mut Findings,
    def: &MachineDef,
    at: &str,
    action: &Action,
    caps_here: &Capabilities,
    env: &Environment,
) {
    if let Some(n) = action.notification() {
        if let Some(name) = &n.name
            && !daimyo_kernel::fanout::valid_key(name)
        {
            f.error(format!("{at}.name"), "must be 1-128 of A-Z a-z 0-9 _ . : -");
        }
        if let Some(source) = &n.correlation {
            if n.name.is_none() {
                f.error(
                    format!("{at}.correlation"),
                    "correlation requires an effect name",
                );
            }
            f.pure_cel(&format!("{at}.correlation"), source);
        }
    }
    match action {
        Action::Use(_) => unreachable!("groups expanded before validation"),
        Action::RunTurn(a) => {
            if let Some(expr) = &a.item {
                f.pure_cel(&format!("{at}.runTurn.item"), expr);
            }
            if let Some(guard) = &a.require_sandbox {
                f.pure_cel(
                    &format!("{at}.runTurn.requireSandbox.podUid"),
                    &guard.pod_uid,
                );
            }
            if a.retry.as_ref().is_some_and(|p| !p.valid()) {
                f.error(
                    format!("{at}.runTurn.retry"),
                    "expected 2..16 attempts, a nonempty on list and initial <= max <= 1d",
                );
            }
            if let Some(input) = &a.input {
                f.cel(&format!("{at}.runTurn.input"), input);
            }
            let mut choices = a.operation.iter().collect::<Vec<_>>();
            if let Some(select) = &a.select {
                if a.operation.is_some() || !select.valid_choices() {
                    f.error(
                        format!("{at}.runTurn.select"),
                        "expected distinct exact operation choices and no literal operation",
                    );
                }
                f.pure_cel(&format!("{at}.runTurn.select.expr"), &select.expr);
                choices.extend(&select.allowed);
            }
            for op in choices {
                if !env.operations.is_empty() && !env.operations.contains(op) {
                    f.error(
                        format!("{at}.runTurn.operation"),
                        format!("the agent declares no operation `{op}`"),
                    );
                }
                if !caps::allows(&caps_here.operations, op) {
                    f.error(
                        format!("{at}.runTurn.operation"),
                        format!("operation `{op}` is outside the state's capabilities"),
                    );
                }
            }
        }
        Action::Steer(a) | Action::Interrupt(a) => f.cel(&format!("{at}.input"), &a.input),
        Action::Signal(a) | Action::Emit(a) => {
            f.text(&format!("{at}.name"), &a.name);
            if let Some(to) = &a.to {
                f.text(&format!("{at}.to"), to);
                if !to.starts_with('=')
                    && to != "self"
                    && !caps::allows(&caps_here.message_targets, to)
                {
                    f.error(
                        format!("{at}.to"),
                        format!("message target `{to}` is outside the state's capabilities"),
                    );
                }
            }
            if let Some(input) = &a.input {
                f.cel(&format!("{at}.input"), input);
            }
        }
        Action::Alarm(a) => {
            f.text(&format!("{at}.alarm.name"), &a.name);
            match (&a.after, &a.at) {
                (None, None) => f.error(format!("{at}.alarm"), "needs `after` or `at`"),
                (Some(_), Some(_)) => {
                    f.error(format!("{at}.alarm"), "give `after` or `at`, not both")
                }
                (None, Some(expr)) => f.cel(&format!("{at}.alarm.at"), expr),
                _ => {}
            }
        }
        Action::Retire(a) => f.text(&format!("{at}.retire.name"), &a.name),
        Action::CancelAlarm(a) | Action::ReleaseLease(a) => f.text(&format!("{at}.name"), &a.name),
        Action::CancelBoard(a) => {
            f.cel(&format!("{at}.cancelBoard.item"), &a.item);
            if let Some(reason) = &a.reason {
                f.text(&format!("{at}.cancelBoard.reason"), reason);
            }
        }
        Action::SettleBoard(a) => {
            f.cel(&format!("{at}.settleBoard.item"), &a.item);
            if !["done", "failed", "accepted"].contains(&a.outcome.as_str()) {
                f.error(
                    format!("{at}.settleBoard.outcome"),
                    "must be done, failed or accepted",
                );
            }
            if let Some(r) = &a.result {
                f.cel(&format!("{at}.settleBoard.result"), r);
            }
        }
        Action::RequestBoard(a) => {
            f.text(&format!("{at}.requestBoard.title"), &a.title);
            if let Some(i) = &a.input {
                f.cel(&format!("{at}.requestBoard.input"), i);
            }
            if let Some(b) = &a.blocked_by {
                f.cel(&format!("{at}.requestBoard.blockedBy"), b);
            }
            if let Some(schema) = &a.result_schema
                && let Err(e) = jsonschema::validator_for(&schema.0)
            {
                f.error(
                    format!("{at}.requestBoard.resultSchema"),
                    format!("schema does not compile: {e}"),
                );
            }
        }
        Action::Call(a) => {
            f.text(&format!("{at}.call.grant"), &a.grant);
            if a.grant.is_empty() {
                f.error(format!("{at}.call.grant"), "names a grant");
            } else if !caps::allows(&caps_here.grants, &a.grant) {
                f.error(
                    format!("{at}.call.grant"),
                    format!("grant `{}` is outside the state's capabilities", a.grant),
                );
            }
            if let Some(tool) = &a.tool
                && !caps::allows(&caps_here.tools, &format!("{}.{tool}", a.grant))
            {
                f.error(
                    format!("{at}.call.tool"),
                    format!(
                        "tool `{}.{tool}` is outside the state's capabilities",
                        a.grant
                    ),
                );
            }
            let http_read = a.tool.is_none()
                && matches!(
                    a.method
                        .as_deref()
                        .unwrap_or("GET")
                        .to_ascii_uppercase()
                        .as_str(),
                    "GET" | "HEAD" | "OPTIONS"
                );
            let mcp_read = a.tool.is_some() && a.read_only && a.mutation.is_none();
            let read = http_read || mcp_read;
            if !def.supervised() && (a.mutation.is_some() || a.every.is_some()) {
                f.error(at, "mutation and every require version 2");
            }
            if def.supervised() && (read == a.mutation.is_some() || (a.tool.is_some() && !mcp_read))
            {
                f.error(
                    at,
                    "version 2 supports HTTP reads, explicitly readOnly MCP calls, and explicitly classified HTTP mutations",
                );
            }
            if let Some(rule) = &a.every
                && (!read
                    || !at.contains(".enter[")
                    || rule.after.as_secs() == 0
                    || rule.after.as_secs() > rule.cap.as_secs()
                    || rule.cap.as_secs() > 86400)
            {
                f.error(
                    at,
                    "every requires an entry read with 0 < after <= cap <= 1d",
                );
            }
            if let Some(m) = &a.mutation {
                f.cel(at, &m.resource);
                f.cel(at, &m.inputs);
                if let daimyo_types::machine::OperationGeneration::Expression(source) =
                    &m.generation
                {
                    let path = format!("{at}.mutation.generation");
                    check_generation(f, def, &path, source);
                }
                if m.operation.trim().is_empty() || m.operation.len() > 128 {
                    f.error(at, "invalid operation name");
                }
                if m.kind == daimyo_types::machine::MutationKind::Ensure
                    && !a.headers.keys().any(|k| k.eq_ignore_ascii_case("if-match"))
                {
                    f.error(at, "ensure requires If-Match");
                }
            }
            for (role, expr) in [
                ("path", &a.path),
                ("body", &a.body),
                ("arguments", &a.arguments),
            ] {
                if let Some(expr) = expr {
                    f.cel(&format!("{at}.call.{role}"), expr);
                }
            }
            for (name, expr) in &a.headers {
                f.cel(&format!("{at}.call.headers.{name}"), expr);
            }
            if a.timeout
                .is_some_and(|t| t.as_secs() > crate::eval::MAX_CALL_TIMEOUT_SECS)
            {
                f.error(format!("{at}.call.timeout"), "is at most 5m");
            }
            if a.retries.is_some_and(|r| r > crate::eval::MAX_CALL_RETRIES) {
                f.error(format!("{at}.call.retries"), "is at most 5");
            }
        }
        Action::PrepareSandbox(a) => {
            if a.name.trim().is_empty()
                || a.name.len() > 128
                || !a
                    .name
                    .chars()
                    .all(|c| c.is_ascii_alphanumeric() || matches!(c, '_' | '.' | ':' | '-'))
            {
                f.error(
                    format!("{at}.prepareSandbox.name"),
                    "expected 1-128 letters, digits, _, ., : or -",
                );
            }
            let secs = a.timeout.as_secs();
            if secs == 0 || secs > crate::eval::MAX_PREPARE_TIMEOUT_SECS {
                f.error(
                    format!("{at}.prepareSandbox.timeout"),
                    format!(
                        "expected duration between 1s and {}s",
                        crate::eval::MAX_PREPARE_TIMEOUT_SECS
                    ),
                );
            }
            f.pure_cel(
                &format!("{at}.prepareSandbox.checkout.path"),
                &a.checkout.path,
            );
            f.pure_cel(
                &format!("{at}.prepareSandbox.checkout.repo"),
                &a.checkout.repo,
            );
            f.pure_cel(
                &format!("{at}.prepareSandbox.checkout.commit"),
                &a.checkout.commit,
            );
            if let Some(commands) = &a.commands {
                f.pure_cel(&format!("{at}.prepareSandbox.commands"), commands);
            }
        }
        Action::RequestApproval(a) => check_request_approval(f, at, a),
        Action::WithdrawApproval(a) => {
            check_approval_key(f, &format!("{at}.withdrawApproval"), &a.key)
        }
        Action::RequestBoardMany(a) => {
            f.cel(&format!("{at}.requestBoardMany.items"), &a.items);
            if let Some(g) = &a.group
                && !daimyo_kernel::fanout::valid_key(g)
            {
                f.error(
                    format!("{at}.requestBoardMany.group"),
                    "must be 1-128 of A-Z a-z 0-9 _ . : -",
                );
            }
            if let Some(schema) = &a.result_schema
                && let Err(e) = jsonschema::validator_for(&schema.0)
            {
                f.error(
                    format!("{at}.requestBoardMany.resultSchema"),
                    format!("schema does not compile: {e}"),
                );
            }
        }
        Action::AcquireLease(a) => {
            f.text(&format!("{at}.acquireLease.resource"), &a.resource);
            let mode = a.mode.as_deref().unwrap_or("exclusive");
            if !["exclusive", "shared", "capacity"].contains(&mode) {
                f.error(
                    format!("{at}.acquireLease.mode"),
                    "must be exclusive, shared or capacity",
                );
            }
            if mode == "capacity" && a.capacity.unwrap_or(0) == 0 {
                f.error(
                    format!("{at}.acquireLease.capacity"),
                    "capacity mode needs a positive capacity",
                );
            }
            if let Some(scope) = &a.scope
                && !["org", "project", "swarm"].contains(&scope.as_str())
            {
                f.error(
                    format!("{at}.acquireLease.scope"),
                    "must be org, project or swarm (D7)",
                );
            }
            if let Some(r) = &a.release_on
                && !["turn", "state", "run"].contains(&r.as_str())
            {
                f.error(
                    format!("{at}.acquireLease.releaseOn"),
                    "must be turn, state or run",
                );
            }
        }
        Action::Recruit(a) => {
            if let Some(alias) = &a.alias {
                f.text(&format!("{at}.recruit.alias"), alias);
            }
        }
        Action::StoreWrite(a) => {
            f.cel(&format!("{at}.storeWrite.key"), &a.key);
            match a.op.as_deref().unwrap_or("put") {
                "put" | "patch" => f.cel(&format!("{at}.storeWrite.value"), &a.value),
                "delete" => {}
                "inc" | "dec" => {
                    if a.field.as_deref().is_none_or(str::is_empty) {
                        f.error(format!("{at}.storeWrite.field"), "inc and dec need field");
                    }
                    if let Some(by) = &a.by {
                        f.cel(&format!("{at}.storeWrite.by"), by);
                    }
                    if let (Some(min), Some(max)) = (a.min, a.max)
                        && min > max
                    {
                        f.error(format!("{at}.storeWrite.min"), "min is above max");
                    }
                }
                _ => f.error(
                    format!("{at}.storeWrite.op"),
                    "must be put, patch, delete, inc or dec",
                ),
            }
        }
    }
}

// Inspect transitive references as well: a derived name must not hide
// a world projection or event-dependent generation.
fn check_generation(f: &mut Findings, def: &MachineDef, path: &str, source: &str) {
    let mut seen = BTreeSet::new();
    let mut todo = vec![source];
    while let Some(expr) = todo.pop() {
        let Some(refs) = f.references(path, expr) else {
            continue;
        };
        if !refs.locals.is_empty()
            || refs
                .roots
                .iter()
                .any(|s| !matches!(s.as_str(), "data" | "input"))
        {
            f.error(
                path,
                "generation may depend only on data, input and derived expressions over them",
            );
            return;
        }
        for name in refs.derived {
            if let Some(next) = def.derived.get(&name)
                && seen.insert(name)
            {
                todo.push(next);
            }
        }
    }
}

fn check_approval_key(f: &mut Findings, at: &str, key: &str) {
    if key.starts_with('=') {
        f.cel(&format!("{at}.key"), key);
    } else if !daimyo_kernel::approval::valid_key(key) {
        f.error(
            format!("{at}.key"),
            "must be 1-128 of A-Z a-z 0-9 _ . : - (or CEL after `=`)",
        );
    }
}

fn check_request_approval(
    f: &mut Findings,
    at: &str,
    a: &daimyo_types::machine::RequestApprovalAction,
) {
    use daimyo_kernel::approval;
    let at = format!("{at}.requestApproval");
    check_approval_key(f, &at, &a.key);
    if a.title.trim().is_empty() {
        f.error(format!("{at}.title"), "names the approval");
    }
    f.text(&format!("{at}.title"), &a.title);
    if let Some(message) = &a.message {
        f.cel(&format!("{at}.message"), message);
    }
    if !a.decisions.is_empty() {
        let refs: Vec<&str> = a.decisions.iter().map(String::as_str).collect();
        if !approval::valid_decisions(&refs) {
            f.error(
                format!("{at}.decisions"),
                "must be 1-16 distinct, non-empty names",
            );
        }
    }
    if a.assignees.len() > approval::MAX_ASSIGNEES {
        f.error(format!("{at}.assignees"), "at most 32 assignees");
    }
    for (i, assignee) in a.assignees.iter().enumerate() {
        if !approval::valid_assignee(assignee) {
            f.error(
                format!("{at}.assignees[{i}]"),
                "must be a literal user:<id> or group:<id> (never CEL: no event picks its approver)",
            );
        }
    }
    if let Some(form) = &a.form {
        match jsonschema::validator_for(&form.0) {
            Err(e) => f.error(
                format!("{at}.form"),
                format!("schema does not compile: {e}"),
            ),
            Ok(_) if form.0.get("type").is_some_and(|t| t != "object") => f.error(
                format!("{at}.form"),
                "the resolution's values are an object: the form's type is `object`",
            ),
            Ok(_) => {}
        }
    }
    if let Some(timeout) = &a.timeout {
        if timeout.as_secs() == 0 {
            f.error(format!("{at}.timeout"), "must be positive");
        } else if timeout.as_secs() > approval::MAX_TIMEOUT_SECS {
            f.error(format!("{at}.timeout"), "is at most 30 days");
        }
    }
    if let Some(bind) = &a.bind
        && (bind.is_empty() || bind.contains('.'))
    {
        f.error(format!("{at}.bind"), "names one top-level data key");
    }
}

/// Declarations the kernel accepts but no host enforces yet. A host refuses
/// a machine that uses them at admission instead of running it with a
/// capability or context promise it would silently not keep.
///
/// - `capabilities.dbProfiles`: pg_cedar disclosure profiles are not bound
///   to turn assertions; disclosure is set per attachment (`fields`).
pub fn host_gaps(def: &MachineDef) -> Vec<String> {
    let mut gaps = Vec::new();
    let profiles = |caps: &Option<daimyo_types::machine::Capabilities>| {
        caps.as_ref().is_some_and(|c| c.db_profiles.is_some())
    };
    if profiles(&def.capabilities) {
        gaps.push(
            "capabilities.dbProfiles: not enforced by this host; narrow store disclosure with \
             attachment fields instead"
                .to_owned(),
        );
    }
    for (name, state) in &def.states {
        if profiles(&state.capabilities) {
            gaps.push(format!(
                "states.{name}.capabilities.dbProfiles: not enforced by this host"
            ));
        }
    }
    gaps
}

/// The errors only, joined for a problem detail.
pub fn errors(issues: &[Issue]) -> Vec<String> {
    issues
        .iter()
        .filter(|i| i.severity == Severity::Error)
        .map(|i| format!("{}: {}", i.path, i.message))
        .collect()
}

fn check_bindings(f: &mut Findings, hp: &str, bindings: &[daimyo_types::machine::Binding]) {
    if bindings.len() > 32 {
        f.error(hp, "at most 32 local bindings")
    }
    for (j, b) in bindings.iter().enumerate() {
        let path = format!("{hp}.let[{j}]");
        f.pure_cel(&path, &b.value);
        if !identifier(&b.name) || !f.locals.insert(b.name.clone()) {
            f.error(path, "invalid or duplicate local")
        }
    }
}

/// Check workflow machine edges, including nested graphs and compensations.
pub fn workflow_bindings(steps: &[daimyo_types::crd::WorkflowStep]) -> Vec<Issue> {
    use daimyo_types::crd::StepKind;
    let mut issues = vec![];
    for step in steps {
        match &step.kind {
            StepKind::Machine(m) => {
                let mut f = Findings::default();
                definitions(&mut f, &m.derived);
                for (name, state) in &m.states {
                    issues.extend(workflow_bindings(&state.enter));
                    for expr in state
                        .r#return
                        .iter()
                        .chain(state.r#continue.iter().map(|c| &c.input))
                    {
                        f.cel(name, expr);
                    }
                    for (i, t) in state
                        .transitions
                        .iter()
                        .chain(&state.on_failure)
                        .enumerate()
                    {
                        let path = format!("{name}.edge[{i}]");
                        check_bindings(&mut f, &path, &t.bindings);
                        for expr in t.when.iter().chain(&t.with) {
                            f.cel(&path, expr)
                        }
                        f.locals.clear();
                    }
                }
                for mut issue in f.issues {
                    issue.path = format!("{}.machine.{}", step.id, issue.path);
                    issues.push(issue)
                }
            }
            StepKind::Condition { then, r#else, .. } => {
                issues.extend(workflow_bindings(then));
                issues.extend(workflow_bindings(r#else));
            }
            StepKind::Parallel(p) => {
                for branch in &p.branches {
                    issues.extend(workflow_bindings(branch))
                }
            }
            StepKind::Map(m) => issues.extend(workflow_bindings(&m.steps)),
            StepKind::Loop(l) => issues.extend(workflow_bindings(&l.steps)),
            _ => {}
        }
        if let Some(c) = step.on_failure.as_deref() {
            issues.extend(workflow_bindings(std::slice::from_ref(c)))
        }
    }
    issues
}
