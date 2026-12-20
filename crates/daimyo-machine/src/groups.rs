//! One static expansion for admission, host capability scans and evaluation.
//! Scope markers occupy no position in the durable effect sequence.
use daimyo_types::machine::{Action, MachineDef, UseAction};

pub(crate) enum Step<'a> {
    Push(&'a UseAction),
    Pop,
    Action(&'a Action),
}

pub(crate) fn expand<'a>(
    def: &'a MachineDef,
    actions: &'a [Action],
    path: &str,
) -> Result<Vec<(String, Step<'a>)>, String> {
    let mut plan = Vec::new();
    let mut remaining = 256;
    walk(def, actions, path, &mut vec![], &mut remaining, &mut plan)?;
    Ok(plan)
}

fn walk<'a>(
    def: &'a MachineDef,
    actions: &'a [Action],
    path: &str,
    stack: &mut Vec<&'a str>,
    remaining: &mut usize,
    plan: &mut Vec<(String, Step<'a>)>,
) -> Result<(), String> {
    for (i, action) in actions.iter().enumerate() {
        let site = format!("{path}[{i}]");
        // Charge calls too, including calls to empty groups. Legacy lists
        // without composition retain their previous semantics.
        if !stack.is_empty() || matches!(action, Action::Use(_)) {
            *remaining = remaining
                .checked_sub(1)
                .ok_or_else(|| format!("{site}: group expansion exceeds 256 actions"))?;
        }
        let Action::Use(call) = action else {
            plan.push((site, Step::Action(action)));
            continue;
        };
        let site = format!("{site}.use({})", call.group);
        let group = def
            .action_groups
            .get(&call.group)
            .ok_or_else(|| format!("{site}: unknown action group"))?;
        if stack.contains(&call.group.as_str()) || stack.len() >= 8 {
            return Err(format!("{site}: recursive use or expansion deeper than 8"));
        }
        if group.params.len() != call.args.len()
            || !group.params.iter().all(|p| call.args.contains_key(p))
        {
            return Err(format!("{site}: arguments must match {:?}", group.params));
        }
        stack.push(&call.group);
        plan.push((site.clone(), Step::Push(call)));
        walk(def, &group.actions, &site, stack, remaining, plan)?;
        plan.push((site, Step::Pop));
        stack.pop();
    }
    Ok(())
}
