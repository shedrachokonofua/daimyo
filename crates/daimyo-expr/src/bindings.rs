//! Static references and snapshot-local CEL functions.
use super::*;
use cel::common::ast::{EntryExpr, Expr as Node, IdedExpr, LiteralValue};
use std::collections::{BTreeMap, BTreeSet};
use std::sync::Mutex;

/// Free variables, statically selected local fields, and calls to derived().
#[derive(Default)]
pub struct References {
    /// Scalar types implied by comparisons with literals.
    pub comparisons: Vec<(Vec<String>, &'static str)>,
    /// A bare selection used as the entire expression.
    pub selection: Option<Vec<String>>,
    /// Static field paths rooted at free variables, including literal string indexes.
    pub paths: BTreeSet<Vec<String>>,
    /// Unbound identifiers, excluding comprehension variables.
    pub roots: BTreeSet<String>,
    /// Names passed to derived.
    pub derived: BTreeSet<String>,
    /// Immutable local fields.
    pub locals: BTreeSet<String>,
}

impl Expr {
    /// Prove a simple receipt guard accepts a failed outcome. Complex
    /// predicates require a fallback rather than assuming coverage.
    pub fn accepts_failure(&self, turn: bool) -> bool {
        let root = &self.program.expression().expr;
        if let Node::Literal(LiteralValue::Boolean(b)) = root {
            return *b.inner();
        }
        let Node::Call(c) = root else { return false };
        let field = |e: &IdedExpr| {
            path_of(e)
                .is_some_and(|p| p == ["event", "payload", if turn { "outcome" } else { "ok" }])
        };
        match (c.func_name.as_str(), c.args.as_slice()) {
            ("!_", [arg]) => !turn && field(arg),
            (op @ ("_==_" | "_!=_"), [left, right]) => {
                [(left, right), (right, left)].iter().any(|(a, b)| {
                    field(a)
                        && match &b.expr {
                            Node::Literal(LiteralValue::Boolean(v)) if !turn => {
                                *v.inner() == (op == "_!=_")
                            }
                            Node::Literal(LiteralValue::String(v)) if turn => {
                                op == "_==_" && v.inner() == "failed"
                            }
                            _ => false,
                        }
                })
            }
            _ => false,
        }
    }

    /// Inspect parsed CEL, including macro bodies, without rewriting source.
    pub fn binding_references(&self) -> Result<References, String> {
        let mut refs = References {
            selection: path_of(self.program.expression()),
            ..Default::default()
        };
        refs.walk(self.program.expression(), &[])?;
        Ok(refs)
    }
}

// Resolve a selection on a comprehension variable back to its list.
type Bound<'a> = (&'a str, Option<Vec<String>>);
fn selection(e: &IdedExpr, bound: &[Bound<'_>]) -> Option<Vec<String>> {
    let mut path = path_of(e)?;
    if let Some((_, origin)) = bound.iter().rev().find(|(n, _)| *n == path[0]) {
        let mut source = origin.clone()?;
        source.push("[]".into());
        source.extend(path.drain(1..));
        return Some(source);
    }
    Some(path)
}

impl References {
    fn walk(&mut self, e: &IdedExpr, bound: &[Bound<'_>]) -> Result<(), String> {
        if let Some(path) = selection(e, bound)
            && path.len() > 1
        {
            self.paths.insert(path);
        }
        match &e.expr {
            Node::Ident(n) if !bound.iter().any(|(v, _)| *v == n) => {
                if n == "local" || n == "derived" {
                    return Err(format!("use local.field or derived('name'), got {n}"));
                }
                self.roots.insert(n.clone());
            }
            Node::Select(s) if matches!(&s.operand.expr,Node::Ident(n) if n=="local" && !bound.iter().any(|(v,_)|*v=="local")) =>
            {
                self.locals.insert(s.field.clone());
            }
            Node::Select(s) => self.walk(&s.operand, bound)?,
            Node::Call(c) if c.func_name == "derived" => {
                if let [arg] = c.args.as_slice()
                    && c.target.is_none()
                    && let Node::Literal(LiteralValue::String(name)) = &arg.expr
                {
                    self.derived.insert(name.inner().to_owned());
                } else {
                    return Err("derived requires one literal name".into());
                }
            }
            Node::Call(c) => {
                if matches!(
                    c.func_name.as_str(),
                    "_==_" | "_!=_" | "_<_" | "_>_" | "_<=_" | "_>=_"
                ) && let [lhs, rhs] = c.args.as_slice()
                {
                    for (field, value) in [(lhs, rhs), (rhs, lhs)] {
                        if let Some(path) = selection(field, bound)
                            && let Node::Literal(literal) = &value.expr
                        {
                            let kind = match literal {
                                LiteralValue::Boolean(_) => "boolean",
                                LiteralValue::Int(_)
                                | LiteralValue::UInt(_)
                                | LiteralValue::Double(_) => "number",
                                LiteralValue::String(_) => "string",
                                _ => continue,
                            };
                            self.comparisons.push((path, kind));
                        }
                    }
                }
                if let Some(target) = &c.target {
                    self.walk(target, bound)?
                }
                for a in &c.args {
                    self.walk(a, bound)?
                }
            }
            Node::List(l) => {
                for a in &l.elements {
                    self.walk(a, bound)?
                }
            }
            Node::Map(_) | Node::Struct(_) => {
                let entries = match &e.expr {
                    Node::Map(m) => &m.entries,
                    Node::Struct(s) => &s.entries,
                    _ => unreachable!(),
                };
                for a in entries {
                    match &a.expr {
                        EntryExpr::MapEntry(m) => {
                            self.walk(&m.key, bound)?;
                            self.walk(&m.value, bound)?
                        }
                        EntryExpr::StructField(s) => self.walk(&s.value, bound)?,
                    }
                }
            }
            Node::Comprehension(c) => {
                self.walk(&c.iter_range, bound)?;
                self.walk(&c.accu_init, bound)?;
                let mut inner = bound.to_vec();
                inner.push((&c.accu_var, None));
                self.walk(&c.result, &inner)?;
                let origin = selection(&c.iter_range, bound);
                inner.push((&c.iter_var, origin));
                if let Some(v) = &c.iter_var2 {
                    inner.push((v, None))
                }
                self.walk(&c.loop_cond, &inner)?;
                self.walk(&c.loop_step, &inner)?;
            }
            _ => {}
        }
        Ok(())
    }
}

pub(super) type Memo = Arc<Mutex<BTreeMap<String, Option<Value>>>>;

impl Scope {
    /// Lazy expressions evaluated in the input and projection scope. Each
    /// evaluation gets a new cache, so changing data cannot stale a value.
    pub fn with_derived(mut self, definitions: &BTreeMap<String, String>) -> Self {
        self.derived = definitions.clone();
        self
    }

    pub(super) fn install_derived(
        &self,
        context: &mut Context<'static, 'static>,
        memo: Memo,
        depth: usize,
    ) {
        if self.derived.is_empty() {
            return;
        }
        let mut base = Self::new().with_derived(&self.derived);
        base.input = self.input.clone();
        base.extra = self
            .extra
            .iter()
            .filter(|(k, _)| k != "local" && k != "events")
            .cloned()
            .collect();
        context
            .add_function("derived", move |key: Arc<String>| {
                let resolve = || -> Result<CelValue, String> {
                    let source = base
                        .derived
                        .get(key.as_str())
                        .ok_or("unknown derived name")?;
                    {
                        let mut values = memo.lock().unwrap();
                        if let Some(value) = values.get(key.as_str()) {
                            return json_to_cel(
                                value.as_ref().ok_or("recursive derived reference")?,
                            );
                        }
                        if depth >= 12 || values.len() >= 64 {
                            return Err("derived budget exceeded".into());
                        }
                        values.insert(key.to_string(), None);
                    }
                    let nested = base
                        .context_with(memo.clone(), depth + 1)
                        .map_err(|e| e.to_string())?;
                    let expr = Expr::compile(source).map_err(|e| e.to_string())?;
                    let value = expr.execute(&nested, &key).map_err(|e| e.to_string())?;
                    let json = cel_to_json(&value)?;
                    if json_size(&json) > MAX_RESULT_BYTES {
                        return Err("derived result too large".into());
                    }
                    let result = json_to_cel(&json)?;
                    memo.lock().unwrap().insert(key.to_string(), Some(json));
                    Ok(result)
                };
                resolve().map_err(|e| cel::ExecutionError::function_error("derived", e))
            })
            .expect("derived is reserved");
    }
}

fn path_of(e: &IdedExpr) -> Option<Vec<String>> {
    let (base, field) = match &e.expr {
        Node::Ident(n) => return Some(vec![n.clone()]),
        // `has(a.b)` lowers to `Select { test: true }` and returns a bool, not `a.b`.
        Node::Select(s) if !s.test => (&*s.operand, s.field.clone()),
        Node::Call(c) if c.func_name == "_[_]" => {
            let [base, key] = c.args.as_slice() else {
                return None;
            };
            let field = match &key.expr {
                Node::Literal(LiteralValue::String(s)) => s.inner().to_owned(),
                _ => "*".to_owned(),
            };
            (base, field)
        }
        _ => return None,
    };
    let mut p = path_of(base)?;
    p.push(field);
    Some(p)
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn has_presence_test_is_not_a_value_selection() {
        let expr = Expr::compile("has(event.payload.result.answer.verdict)").unwrap();
        let present = Scope::new().with_event(json!({
            "payload": {"result": {"answer": {"verdict": "approve"}}}
        }));
        let absent = Scope::new().with_event(json!({
            "payload": {"result": {"answer": {}}}
        }));
        assert!(expr.eval_bool(&present, "when").unwrap());
        assert!(!expr.eval_bool(&absent, "when").unwrap());

        let refs = expr.binding_references().unwrap();
        assert_eq!(refs.selection, None);
        assert!(refs.comparisons.is_empty());
        assert!(refs.roots.contains("event"));
        assert!(
            !refs.paths.contains(
                &["event", "payload", "result", "answer", "verdict"].map(String::from)[..]
            )
        );
        assert!(
            refs.paths
                .contains(&["event", "payload", "result", "answer"].map(String::from)[..])
        );

        let compared = Expr::compile("has(event.payload.result.answer.verdict) == true").unwrap();
        let compared_refs = compared.binding_references().unwrap();
        assert_eq!(compared_refs.selection, None);
        assert!(compared_refs.comparisons.is_empty());

        let negated = Expr::compile("!has(event.payload.ok)").unwrap();
        assert!(!negated.accepts_failure(false));

        let bare = Expr::compile("event.payload.result.answer.verdict").unwrap();
        assert_eq!(
            bare.binding_references().unwrap().selection,
            Some(vec![
                "event".into(),
                "payload".into(),
                "result".into(),
                "answer".into(),
                "verdict".into(),
            ])
        );
    }
}
