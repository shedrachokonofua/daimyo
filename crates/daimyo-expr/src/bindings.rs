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

impl References {
    fn walk(&mut self, e: &IdedExpr, bound: &[&str]) -> Result<(), String> {
        if let Some(path) = path_of(e)
            && path.len() > 1
            && !bound.contains(&path[0].as_str())
        {
            self.paths.insert(path);
        }
        match &e.expr {
            Node::Ident(n) if !bound.contains(&n.as_str()) => {
                if n == "local" || n == "derived" {
                    return Err(format!("use local.field or derived('name'), got {n}"));
                }
                self.roots.insert(n.clone());
            }
            Node::Select(s) if matches!(&s.operand.expr,Node::Ident(n) if n=="local" && !bound.contains(&"local")) =>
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
                        if let Some(path) = path_of(field)
                            && !bound.contains(&path[0].as_str())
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
                inner.push(&c.accu_var);
                self.walk(&c.result, &inner)?;
                inner.push(&c.iter_var);
                if let Some(v) = &c.iter_var2 {
                    inner.push(v)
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
        Node::Select(s) => (&*s.operand, s.field.clone()),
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
