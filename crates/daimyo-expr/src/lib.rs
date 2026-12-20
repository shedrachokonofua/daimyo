//! CEL compilation and evaluation for workflow expressions (§11, D10, W1).
//!
//! [`Expr`] wraps a parsed CEL program: the controller compiles every CEL
//! expression once and a compile error becomes a `Ready=False` condition with
//! reason `CelInvalid`. [`Scope`] carries the §11.1 variables (`input`,
//! `steps`, `item`, `index`, `iteration`, `event`); evaluation enforces a
//! result size cap and reports evaluation failures with the expression's
//! role attached.
//!
//! Expressions are user input (CRD fields), so a panic inside the parser or
//! the interpreter is caught here and reported as a compile or evaluation
//! error for that expression: it must never take down the controller or
//! engine task that asked.

use std::panic::{AssertUnwindSafe, catch_unwind};
use std::sync::Arc;
use std::time::{Duration, Instant};

mod bindings;
pub use bindings::References;
use cel::{Context, Program, Value as CelValue};
use daimyo_supervise::panic_message;
use serde_json::Value;
use sha2::{Digest, Sha256};
use thiserror::Error;

/// Reason written on the `Ready=False` condition when a CEL expression does
/// not compile (W1).
pub const CEL_INVALID_REASON: &str = "CelInvalid";

/// Maximum serialized bytes an evaluation result may hold (W1).
pub const MAX_RESULT_BYTES: usize = 1024 * 1024;

/// Why an expression could not be compiled or evaluated.
#[derive(Debug, Error, Clone, PartialEq)]
#[non_exhaustive]
pub enum ExprError {
    /// The expression did not parse.
    #[error("CEL expression is invalid: {message}")]
    Compile {
        /// The underlying parser diagnostics.
        message: String,
    },
    /// Evaluation failed: an undeclared variable, a type error, a missing key.
    #[error("CEL evaluation of {role} failed: {message}")]
    Eval {
        /// Which expression failed (e.g. `filter`, `condition`, `input`).
        role: String,
        /// The interpreter's error text.
        message: String,
    },
    /// A scope value could not be represented as CEL.
    #[error("CEL scope value for {name} is not representable: {message}")]
    Scope {
        /// The variable that could not be converted.
        name: String,
        /// The conversion error text.
        message: String,
    },
    /// The evaluation result exceeds [`MAX_RESULT_BYTES`].
    #[error("CEL evaluation of {role} exceeded the 1 MiB result cap")]
    TooLarge {
        /// Which expression produced the oversized result.
        role: String,
    },
}

/// A compiled CEL expression: parse once, evaluate many times (W1).
#[derive(Debug)]
pub struct Expr {
    source: String,
    program: Program,
}

impl Expr {
    /// Compiles `source`, returning [`ExprError::Compile`] with the parser
    /// diagnostics when it does not parse.
    ///
    /// A parser panic is caught and reported as a compile error naming the
    /// expression, the same as a syntax error.
    pub fn compile(source: &str) -> Result<Self, ExprError> {
        let program = catch_unwind(|| Program::compile(source))
            .map_err(|payload| ExprError::Compile {
                message: format!(
                    "the CEL parser failed on {source:?}: {}",
                    panic_message(payload.as_ref())
                ),
            })?
            .map_err(|err| ExprError::Compile {
                message: err.to_string(),
            })?;
        Ok(Self {
            source: source.to_owned(),
            program,
        })
    }

    /// The source text this expression was compiled from.
    pub fn source(&self) -> &str {
        &self.source
    }

    /// Evaluates against `scope`, returning the result as JSON (W1).
    ///
    /// `role` names the expression's place in the workflow (e.g. `filter`,
    /// `condition`, `input`) and is attached to evaluation errors so a
    /// workflow run can report where it failed.
    pub fn eval(&self, scope: &Scope, role: impl Into<String>) -> Result<Value, ExprError> {
        let role = role.into();
        let context = scope.context().map_err(|err| match err {
            ExprError::Scope { name, message } => ExprError::Scope { name, message },
            other => other,
        })?;
        let value = self.execute(&context, &role)?;
        let json = cel_to_json(&value).map_err(|message| ExprError::Eval {
            role: role.clone(),
            message,
        })?;
        if json_size(&json) > MAX_RESULT_BYTES {
            return Err(ExprError::TooLarge { role });
        }
        Ok(json)
    }

    /// Evaluates and coerces the result to a boolean (W1).
    ///
    /// Only a CEL `bool` counts; any other result type is an evaluation
    /// error naming `role`.
    pub fn eval_bool(&self, scope: &Scope, role: impl Into<String>) -> Result<bool, ExprError> {
        let role = role.into();
        let context = scope.context()?;
        let value = self.execute(&context, &role)?;
        match value {
            CelValue::Bool(flag) => Ok(flag),
            other => Err(ExprError::Eval {
                role,
                message: format!("expected bool, got {}", other.type_of()),
            }),
        }
    }

    /// Runs the program, reporting an interpreter error or panic as
    /// [`ExprError::Eval`] naming `role`.
    fn execute(&self, context: &Context<'_, '_>, role: &str) -> Result<CelValue, ExprError> {
        // Nothing observes `self.program` or `context` after a panic: the
        // error is returned and the context dropped, so no broken invariant
        // can leak out of the unwind.
        catch_unwind(AssertUnwindSafe(|| self.program.execute(context)))
            .map_err(|payload| ExprError::Eval {
                role: role.to_owned(),
                message: format!(
                    "the CEL interpreter failed on {:?}: {}",
                    self.source,
                    panic_message(payload.as_ref())
                ),
            })?
            .map_err(|err| ExprError::Eval {
                role: role.to_owned(),
                message: err.to_string(),
            })
    }
}

/// The §11.1 variables an expression evaluates against.
///
/// Each field maps to one CEL variable; `None` means the variable is absent
/// and referencing it fails evaluation. `steps` is the map of completed step
/// outputs keyed by step id, each of the form
/// `{"output": ..., "state": ...}`.
#[derive(Clone, Debug, Default, PartialEq)]
pub struct Scope {
    /// The workflow run's input.
    pub input: Option<Value>,
    /// Completed step outputs keyed by step id.
    pub steps: Option<Value>,
    /// The current element inside `map` (§11.1).
    pub item: Option<Value>,
    /// The current element's index inside `map` (§11.1).
    pub index: Option<Value>,
    /// The current iteration inside `loop` (§11.1).
    pub iteration: Option<Value>,
    /// The triggering event inside triggers and `waitEvent` filters (§11.1).
    pub event: Option<Value>,
    /// The current machine state (`{"name", "input", "visit"}`).
    pub state: Option<Value>,
    /// Machine metadata (`{"transitions", "maxTransitions", "nextState"}`).
    pub machine: Option<Value>,
    /// Workflow run metadata (`{"id", "openHandles": {"children", "boardItems", "approvals"}}`).
    pub run: Option<Value>,
    /// Structured step failure bound inside `onFailure` (`{"code", "message", "path", ...}`).
    pub error: Option<Value>,
    /// Candidate signal bound inside `await.signal` `filter` and `orderBy`.
    pub signal: Option<Value>,
    /// Variables a caller adds beyond the workflow set (§12.6).
    derived: std::collections::BTreeMap<String, String>,
    extra: Vec<(String, Value)>,
}

impl Scope {
    /// An empty scope: every variable reference fails evaluation.
    pub fn new() -> Self {
        Self::default()
    }

    /// Sets the workflow input, builder style.
    pub fn with_input(mut self, input: Value) -> Self {
        self.input = Some(input);
        self
    }

    /// Sets the completed step outputs, builder style.
    pub fn with_steps(mut self, steps: Value) -> Self {
        self.steps = Some(steps);
        self
    }

    /// Sets the current `map` element, builder style.
    pub fn with_item(mut self, item: Value) -> Self {
        self.item = Some(item);
        self
    }

    /// Sets the current `map` index, builder style.
    pub fn with_index(mut self, index: i64) -> Self {
        self.index = Some(Value::from(index));
        self
    }

    /// Sets the current `loop` iteration, builder style.
    pub fn with_iteration(mut self, iteration: i64) -> Self {
        self.iteration = Some(Value::from(iteration));
        self
    }

    /// Sets the triggering event, builder style.
    pub fn with_event(mut self, event: Value) -> Self {
        self.event = Some(event);
        self
    }

    /// Sets the current machine state (`state.name`, `state.input`, `state.visit`).
    pub fn with_state(mut self, state: Value) -> Self {
        self.state = Some(state);
        self
    }

    /// Sets the current machine metadata (`machine.transitions`, `machine.maxTransitions`, `machine.nextState`).
    pub fn with_machine(mut self, machine: Value) -> Self {
        self.machine = Some(machine);
        self
    }

    /// Sets workflow run metadata (`run.id`, `run.openHandles`).
    pub fn with_run(mut self, run: Value) -> Self {
        self.run = Some(run);
        self
    }

    /// Sets the structured failure object bound inside `onFailure`.
    pub fn with_error(mut self, error: Value) -> Self {
        self.error = Some(error);
        self
    }

    /// Sets the candidate signal bound inside `await.signal` `filter` and `orderBy`.
    pub fn with_signal(mut self, signal: Value) -> Self {
        self.signal = Some(signal);
        self
    }

    /// Adds one variable, for an expression that names something outside the
    /// workflow set. A schedule input evaluates scheduledAt (section 12.6).
    pub fn add(&mut self, name: impl Into<String>, value: Value) {
        let name = name.into();
        if let Some((_, old)) = self.extra.iter_mut().find(|(key, _)| *key == name) {
            *old = value
        } else {
            self.extra.push((name, value))
        }
    }

    /// Builds the interpreter context, converting each present value to CEL.
    fn context(&self) -> Result<Context<'static, 'static>, ExprError> {
        self.context_with(Default::default(), 0)
    }

    fn context_with(
        &self,
        memo: bindings::Memo,
        depth: usize,
    ) -> Result<Context<'static, 'static>, ExprError> {
        let mut context = Context::default();
        self.install_derived(&mut context, memo, depth);
        context
            .add_function("sanitize_markdown", |text: Arc<String>| {
                sanitize_markdown(text.as_str())
            })
            .expect("sanitize_markdown does not conflict with CEL builtins");
        context
            .add_function("sha256", |text: Arc<String>| sha256_hex(text.as_str()))
            .expect("sha256 does not conflict with CEL builtins");
        context
            .add_function("slug", |text: Arc<String>| slug(text.as_str()))
            .expect("slug does not conflict with CEL builtins");
        for (name, value) in [
            ("input", &self.input),
            ("steps", &self.steps),
            ("item", &self.item),
            ("index", &self.index),
            ("iteration", &self.iteration),
            ("event", &self.event),
            ("state", &self.state),
            ("machine", &self.machine),
            ("run", &self.run),
            ("error", &self.error),
            ("signal", &self.signal),
        ] {
            if let Some(value) = value {
                let cel = json_to_cel(value).map_err(|message| ExprError::Scope {
                    name: name.to_owned(),
                    message,
                })?;
                context.add_variable_from_value(name, cel);
            }
        }
        for (name, value) in &self.extra {
            let cel = json_to_cel(value).map_err(|message| ExprError::Scope {
                name: name.clone(),
                message,
            })?;
            context.add_variable_from_value(name, cel);
        }
        Ok(context)
    }
}

/// How long an evaluation ran and how large its serialized result is.
#[derive(Clone, Copy, Debug, PartialEq, Eq)]
pub struct BudgetReport {
    /// Wall time spent evaluating.
    pub elapsed: Duration,
    /// Serialized bytes of the result.
    pub result_bytes: usize,
}

/// Evaluates `expr` against `scope`, additionally reporting wall time and
/// result size so callers can enforce the W1 time budget.
///
/// The 10 ms budget is advisory — this crate has no way to preempt the
/// interpreter — so the elapsed time is reported and the caller decides.
pub fn eval_with_budget(
    expr: &Expr,
    scope: &Scope,
    role: impl Into<String>,
) -> Result<(Value, BudgetReport), ExprError> {
    let started = Instant::now();
    let value = expr.eval(scope, role)?;
    let elapsed = started.elapsed();
    let result_bytes = json_size(&value);
    Ok((
        value,
        BudgetReport {
            elapsed,
            result_bytes,
        },
    ))
}

/// Converts a CEL value to JSON.
fn cel_to_json(value: &CelValue) -> Result<Value, String> {
    match value {
        CelValue::Bool(flag) => Ok(Value::Bool(*flag)),
        CelValue::Int(n) => Ok(Value::from(*n)),
        CelValue::UInt(n) => Ok(Value::from(*n)),
        CelValue::Float(f) => Ok(Value::from(*f)),
        CelValue::String(s) => Ok(Value::String(s.to_string())),
        CelValue::Bytes(bytes) => Ok(Value::String(base64_encode(bytes))),
        CelValue::Null => Ok(Value::Null),
        CelValue::List(items) => items
            .iter()
            .map(cel_to_json)
            .collect::<Result<Vec<_>, _>>()
            .map(Value::Array),
        CelValue::Map(map) => {
            let mut object = serde_json::Map::new();
            for (key, item) in map.map.iter() {
                object.insert(key.to_string(), cel_to_json(item)?);
            }
            Ok(Value::Object(object))
        }
        other => Err(format!(
            "value of type {} has no JSON form",
            other.type_of()
        )),
    }
}

/// Converts JSON to a CEL value.
///
/// JSON integers that fit in `i64` map to `CelValue::Int` (matching CEL integer
/// literals like `1` so `state.input.round + 1` works without explicit `int()`
/// casts); only integers above `i64::MAX` use `CelValue::UInt`. Non-finite
/// floats have no CEL form and are rejected.
fn json_to_cel(value: &Value) -> Result<CelValue, String> {
    match value {
        Value::Null => Ok(CelValue::Null),
        Value::Bool(flag) => Ok(CelValue::Bool(*flag)),
        Value::Number(num) => {
            if let Some(i) = num.as_i64() {
                Ok(CelValue::Int(i))
            } else if let Some(u) = num.as_u64() {
                Ok(CelValue::UInt(u))
            } else if let Some(f) = num.as_f64() {
                if f.is_finite() {
                    Ok(CelValue::Float(f))
                } else {
                    Err("non-finite float has no CEL form".to_owned())
                }
            } else {
                Err(format!("JSON number {num} has no CEL form"))
            }
        }
        Value::String(s) => Ok(CelValue::String(std::sync::Arc::new(s.clone()))),
        Value::Array(items) => {
            let mut out = Vec::with_capacity(items.len());
            for item in items {
                out.push(json_to_cel(item)?);
            }
            Ok(CelValue::List(std::sync::Arc::new(out)))
        }
        Value::Object(map) => {
            let mut out = std::collections::HashMap::with_capacity(map.len());
            for (key, item) in map {
                out.insert(
                    cel::objects::Key::String(std::sync::Arc::new(key.clone())),
                    json_to_cel(item)?,
                );
            }
            Ok(CelValue::Map(cel::objects::Map {
                map: std::sync::Arc::new(out),
            }))
        }
    }
}

/// Serialized bytes of `value`, used for the W1 result cap.
fn json_size(value: &Value) -> usize {
    serde_json::to_vec(value)
        .map(|bytes| bytes.len())
        .unwrap_or(usize::MAX)
}

/// Sanitizes untrusted text before embedding it in Markdown (such as GitLab
/// issues or comments):
///
/// 1. Strips raw HTML `<script...>` blocks and `<img...>` tags (case-insensitive,
///    iterated to a fixpoint to prevent nested tag smuggling).
/// 2. Defangs external Markdown images `![alt](http...)` / `![alt](//...)` to
///    `[image: alt]` (or `[image]` when alt text is empty).
/// 3. Neutralizes lines starting with optional whitespace + `/` (GitLab quick
///    actions such as `/close`, `/label`, `/assign`) by inserting a backslash
///    escape (`\/...`) so no line starts with `/`.
pub fn sanitize_markdown(text: &str) -> String {
    let without_html = strip_dangerous_html(text);
    let defanged = defang_external_images(&without_html);
    neutralize_quick_actions(&defanged)
}

/// Strips `<script...>...</script>`, stray `</script...>`, and `<img...>` tags,
/// repeating to a fixpoint so nested tag smuggling cannot survive.
fn strip_dangerous_html(input: &str) -> String {
    let mut current = input.to_owned();
    for _ in 0..8 {
        let next = strip_dangerous_html_once(&current, false);
        if next == current {
            break;
        }
        current = next;
    }
    // Final pass removes any stray `</script>` or unclosed `<script...` tails.
    strip_dangerous_html_once(&current, true)
}

fn strip_dangerous_html_once(input: &str, strip_unmatched: bool) -> String {
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut i = 0;
    while i < bytes.len() {
        let Some(rel) = input[i..].find('<') else {
            out.push_str(&input[i..]);
            break;
        };
        let tag_start = i + rel;
        out.push_str(&input[i..tag_start]);
        let rest = &input[tag_start..];

        if starts_with_tag(rest, "<script") {
            match find_tag_end(rest) {
                Some((end_idx, self_closing)) => {
                    let after_open = tag_start + end_idx + 1;
                    if self_closing {
                        i = after_open;
                    } else if let Some(close_end) = find_closing_script(&input[after_open..]) {
                        i = after_open + close_end;
                    } else if strip_unmatched {
                        // Unclosed <script>: drop the remainder.
                        i = bytes.len();
                    } else {
                        out.push('<');
                        i = tag_start + 1;
                    }
                }
                None if strip_unmatched => {
                    i = bytes.len();
                }
                None => {
                    out.push('<');
                    i = tag_start + 1;
                }
            }
        } else if strip_unmatched && starts_with_tag(rest, "</script") {
            match find_tag_end(rest) {
                Some((end_idx, _)) => i = tag_start + end_idx + 1,
                None => i = bytes.len(),
            }
        } else if starts_with_tag(rest, "<img") {
            match find_tag_end(rest) {
                Some((end_idx, _)) => i = tag_start + end_idx + 1,
                None if strip_unmatched => i = bytes.len(),
                None => {
                    out.push('<');
                    i = tag_start + 1;
                }
            }
        } else {
            out.push('<');
            i = tag_start + 1;
        }
    }
    out
}

/// Checks whether `s` starts with ASCII `tag` followed by a tag boundary
/// (whitespace, `/`, `>`, or end of input).
fn starts_with_tag(s: &str, tag: &str) -> bool {
    if s.len() < tag.len() {
        return false;
    }
    if !s.as_bytes()[..tag.len()].eq_ignore_ascii_case(tag.as_bytes()) {
        return false;
    }
    match s.as_bytes().get(tag.len()) {
        None => true,
        Some(b) => b.is_ascii_whitespace() || *b == b'/' || *b == b'>',
    }
}

/// Finds the byte index of the closing `>` of an HTML tag starting at index 0
/// of `s`, respecting quoted attribute values. Also returns whether the tag is
/// self-closing (`/>`).
fn find_tag_end(s: &str) -> Option<(usize, bool)> {
    let bytes = s.as_bytes();
    let mut quote: Option<u8> = None;
    let mut i = 1;
    while i < bytes.len() {
        let b = bytes[i];
        match quote {
            Some(q) => {
                if b == q {
                    quote = None;
                }
            }
            None => match b {
                b'"' | b'\'' => quote = Some(b),
                b'>' => {
                    let mut j = i;
                    while j > 1 && bytes[j - 1].is_ascii_whitespace() {
                        j -= 1;
                    }
                    let self_closing = j > 1 && bytes[j - 1] == b'/';
                    return Some((i, self_closing));
                }
                _ => {}
            },
        }
        i += 1;
    }
    None
}

/// Finds the byte offset immediately past a closing `</script ...>` tag.
fn find_closing_script(s: &str) -> Option<usize> {
    let mut i = 0;
    while i < s.len() {
        let rel = s[i..].find('<')?;
        let start = i + rel;
        let rest = &s[start..];
        if starts_with_tag(rest, "</script") {
            let (end_idx, _) = find_tag_end(rest)?;
            return Some(start + end_idx + 1);
        }
        i = start + 1;
    }
    None
}

/// Defangs external Markdown images `![alt](http...)` / `![alt](//...)` to
/// `[image: alt]` (or `[image]` if alt is empty).
fn defang_external_images(input: &str) -> String {
    let bytes = input.as_bytes();
    let mut out = String::with_capacity(input.len());
    let mut i = 0;
    while i < bytes.len() {
        let Some(rel) = input[i..].find("![") else {
            out.push_str(&input[i..]);
            break;
        };
        let start = i + rel;
        out.push_str(&input[i..start]);

        // Locate matching `]` for alt text.
        let alt_start = start + 2;
        let mut j = alt_start;
        let mut bracket_depth: usize = 0;
        let mut alt_end = None;
        while j < bytes.len() {
            match bytes[j] {
                b'\\' if j + 1 < bytes.len() => j += 2,
                b'[' => {
                    bracket_depth += 1;
                    j += 1;
                }
                b']' => {
                    if bracket_depth == 0 {
                        alt_end = Some(j);
                        break;
                    }
                    bracket_depth -= 1;
                    j += 1;
                }
                _ => j += 1,
            }
        }
        let Some(alt_end) = alt_end else {
            out.push_str("![");
            i = alt_start;
            continue;
        };
        if bytes.get(alt_end + 1) != Some(&b'(') {
            out.push_str("![");
            i = alt_start;
            continue;
        }

        // Locate matching `)` for URL destination (allowing balanced parens).
        let url_start = alt_end + 2;
        let mut k = url_start;
        let mut paren_depth: usize = 0;
        let mut url_end = None;
        while k < bytes.len() {
            match bytes[k] {
                b'\\' if k + 1 < bytes.len() => k += 2,
                b'(' => {
                    paren_depth += 1;
                    k += 1;
                }
                b')' => {
                    if paren_depth == 0 {
                        url_end = Some(k);
                        break;
                    }
                    paren_depth -= 1;
                    k += 1;
                }
                _ => k += 1,
            }
        }
        let Some(url_end) = url_end else {
            out.push_str("![");
            i = alt_start;
            continue;
        };

        let alt = &input[alt_start..alt_end];
        let dest = input[url_start..url_end]
            .trim_start()
            .strip_prefix('<')
            .unwrap_or_else(|| input[url_start..url_end].trim_start());
        let is_external = dest.len() >= 7 && dest.as_bytes()[..7].eq_ignore_ascii_case(b"http://")
            || dest.len() >= 8 && dest.as_bytes()[..8].eq_ignore_ascii_case(b"https://")
            || dest.starts_with("//");

        if is_external {
            if alt.is_empty() {
                out.push_str("[image]");
            } else {
                out.push_str("[image: ");
                out.push_str(alt);
                out.push(']');
            }
            i = url_end + 1;
        } else {
            out.push_str("![");
            i = alt_start;
        }
    }
    out
}

/// Neutralizes any line beginning with optional whitespace followed by `/`
/// (GitLab quick actions) by escaping the leading `/` with `\`.
fn neutralize_quick_actions(input: &str) -> String {
    let mut out = String::with_capacity(input.len());
    for segment in input.split_inclusive('\n') {
        let (line, ending) = match segment.strip_suffix('\n') {
            Some(rest) => (rest, "\n"),
            None => (segment, ""),
        };
        let (line_body, cr) = match line.strip_suffix('\r') {
            Some(rest) => (rest, "\r"),
            None => (line, ""),
        };
        // Also split any bare CR inside a line so `foo\r/close` cannot smuggle a line start.
        for (idx, part) in line_body.split('\r').enumerate() {
            if idx > 0 {
                out.push('\r');
            }
            let trimmed = part.trim_start();
            if trimmed.starts_with('/') {
                let ws_len = part.len() - trimmed.len();
                out.push_str(&part[..ws_len]);
                out.push('\\');
                out.push_str(trimmed);
            } else {
                out.push_str(part);
            }
        }
        out.push_str(cr);
        out.push_str(ending);
    }
    out
}

/// Base64-encodes bytes without pulling in another dependency surface.
fn base64_encode(bytes: &[u8]) -> String {
    const ALPHABET: &[u8; 64] = b"ABCDEFGHIJKLMNOPQRSTUVWXYZabcdefghijklmnopqrstuvwxyz0123456789+/";
    let mut out = String::with_capacity(bytes.len().div_ceil(3) * 4);
    for chunk in bytes.chunks(3) {
        let lane = match chunk.len() {
            3 => [chunk[0], chunk[1], chunk[2]],
            2 => [chunk[0], chunk[1], 0],
            _ => [chunk[0], 0, 0],
        };
        let bits = ((lane[0] as u32) << 16) | ((lane[1] as u32) << 8) | lane[2] as u32;
        out.push(ALPHABET[((bits >> 18) & 63) as usize] as char);
        out.push(ALPHABET[((bits >> 12) & 63) as usize] as char);
        out.push(if chunk.len() > 1 {
            ALPHABET[((bits >> 6) & 63) as usize] as char
        } else {
            '='
        });
        out.push(if chunk.len() > 2 {
            ALPHABET[(bits & 63) as usize] as char
        } else {
            '='
        });
    }
    out
}

/// Computes the lowercase 64-character hex SHA-256 digest of `input`.
///
/// Exposed in CEL as `sha256(string)` so arbitrary strings (such as Grafana
/// `groupKey`s containing spaces or braces) can be turned into valid,
/// collision-resistant session/swarm/trigger keys.
pub fn sha256_hex(input: &str) -> String {
    let digest = Sha256::digest(input.as_bytes());
    let mut out = String::with_capacity(64);
    for byte in digest {
        use std::fmt::Write;
        let _ = write!(&mut out, "{byte:02x}");
    }
    out
}

/// Converts `input` into a lowercase ASCII key-safe slug (`[a-z0-9-]`, max 96 chars).
///
/// Collapses any contiguous run of non-alphanumeric characters into a single `-`,
/// trims leading/trailing `-`, and truncates to at most 96 bytes without leaving
/// a trailing `-`. Exposed in CEL as `slug(string)`.
pub fn slug(input: &str) -> String {
    const MAX_LEN: usize = 96;
    let mut out = String::with_capacity(input.len().min(MAX_LEN));
    let mut pending_dash = false;
    for ch in input.chars() {
        if ch.is_ascii_alphanumeric() {
            if pending_dash && !out.is_empty() {
                if out.len() + 2 > MAX_LEN {
                    break;
                }
                out.push('-');
            } else if out.len() + 1 > MAX_LEN {
                break;
            }
            out.push(ch.to_ascii_lowercase());
            pending_dash = false;
        } else if !out.is_empty() {
            pending_dash = true;
        }
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    fn scope() -> Scope {
        Scope::new()
            .with_input(json!({"stagingUrl": "https://staging.example", "product": "brink"}))
            .with_steps(json!({
                "attack": {"output": {"findings": [{"title": "xss"}]}, "state": "succeeded"},
                "review": {"output": {"decision": "accept", "values": {"notes": "ship it"}}},
            }))
            .with_item(json!({"title": "xss"}))
            .with_index(2)
            .with_iteration(1)
            .with_event(json!({"data": {"status": "smoke_passed"}}))
    }

    #[test]
    fn input_variable_reads_workflow_input() {
        let expr = Expr::compile("input.stagingUrl").unwrap();
        assert_eq!(
            expr.eval(&scope(), "input").unwrap(),
            json!("https://staging.example")
        );
    }

    #[test]
    fn steps_variable_reads_step_outputs() {
        let expr = Expr::compile("steps.attack.output.findings[0].title").unwrap();
        assert_eq!(expr.eval(&scope(), "input").unwrap(), json!("xss"));
        let state = Expr::compile("steps.attack.state").unwrap();
        assert_eq!(state.eval(&scope(), "state").unwrap(), json!("succeeded"));
    }

    #[test]
    fn map_and_loop_variables_are_visible() {
        let title = Expr::compile("item.title").unwrap();
        assert_eq!(title.eval(&scope(), "items").unwrap(), json!("xss"));
        let index = Expr::compile("index == 2u").unwrap();
        assert!(index.eval_bool(&scope(), "items").unwrap());
        let again = Expr::compile("iteration < 3").unwrap();
        assert!(again.eval_bool(&scope(), "condition").unwrap());
    }

    #[test]
    fn event_variable_reads_trigger_payloads() {
        let filter = Expr::compile("event.data.status == \"smoke_passed\"").unwrap();
        assert!(filter.eval_bool(&scope(), "filter").unwrap());
    }

    #[test]
    fn missing_variable_fails_with_the_role_attached() {
        let expr = Expr::compile("input.missing.deep.key").unwrap();
        let err = expr
            .eval(&Scope::new().with_input(json!({})), "input")
            .unwrap_err();
        assert!(matches!(err, ExprError::Eval { .. }), "{err:?}");
        assert!(err.to_string().contains("input"), "{err}");
    }

    #[test]
    fn undeclared_top_level_variable_is_an_error() {
        let expr = Expr::compile("bogus == 1").unwrap();
        let err = expr.eval(&Scope::new(), "filter").unwrap_err();
        assert!(err.to_string().contains("filter"), "{err}");
    }

    #[test]
    fn compile_error_names_the_problem() {
        let err = Expr::compile("event.data.").unwrap_err();
        assert!(matches!(err, ExprError::Compile { .. }), "{err:?}");
        assert!(!err.to_string().is_empty());
    }

    /// Each of these panicked `cel-interpreter` 0.10's parser ("entered
    /// unreachable code" in antlr4rust 0.3); `input.(( +` in an Agent's
    /// `promptTemplate` crash-looped the server.
    #[test]
    fn malformed_expressions_that_panicked_the_parser_are_compile_errors() {
        for source in ["input.(( +", "(", ")", "+", "!", ".", "1 + (", "\"x"] {
            let err = Expr::compile(source).unwrap_err();
            assert!(
                matches!(err, ExprError::Compile { .. }),
                "{source}: {err:?}"
            );
        }
    }

    #[test]
    fn non_bool_condition_is_an_error() {
        let expr = Expr::compile("input.product").unwrap();
        let err = expr.eval_bool(&scope(), "condition").unwrap_err();
        assert!(err.to_string().contains("condition"), "{err}");
        assert!(err.to_string().contains("bool"), "{err}");
    }

    #[test]
    fn oversized_results_are_rejected() {
        // A string just over 1 MiB serializes past the cap.
        let big = "a".repeat(MAX_RESULT_BYTES + 1);
        let scope = Scope::new().with_input(json!({"big": big}));
        let expr = Expr::compile("input.big").unwrap();
        assert!(matches!(
            expr.eval(&scope, "input").unwrap_err(),
            ExprError::TooLarge { .. }
        ));
    }

    #[test]
    fn budget_report_measures_time_and_size() {
        let expr = Expr::compile("input.product").unwrap();
        let (value, report) = eval_with_budget(&expr, &scope(), "input").unwrap();
        assert_eq!(value, json!("brink"));
        assert!(report.result_bytes >= value.to_string().len());
        assert!(report.elapsed < Duration::from_secs(10));
    }

    #[test]
    fn sanitize_markdown_neutralizes_quick_actions_images_and_html() {
        // GitLab quick actions with and without leading whitespace.
        let input = "/close\n  /label ~sev1\n\t/assign @admin\nnormal /path/inside/line\n- /bullet";
        let sanitized = sanitize_markdown(input);
        for line in sanitized.lines() {
            assert!(
                !line.trim_start().starts_with('/'),
                "line still starts with slash: {line:?}"
            );
        }
        assert_eq!(
            sanitized,
            "\\/close\n  \\/label ~sev1\n\t\\/assign @admin\nnormal /path/inside/line\n- /bullet"
        );

        // External Markdown images (http, https, protocol-relative, mixed case, balanced parens).
        assert_eq!(
            sanitize_markdown("See ![latency chart](https://evil.example/a_(1).png \"t\") now"),
            "See [image: latency chart] now"
        );
        assert_eq!(
            sanitize_markdown("![](http://tracker.example/pixel.gif)"),
            "[image]"
        );
        assert_eq!(
            sanitize_markdown("![proto](//cdn.example/x.png)"),
            "[image: proto]"
        );
        // Relative images are left intact.
        assert_eq!(
            sanitize_markdown("![diagram](assets/arch.png)"),
            "![diagram](assets/arch.png)"
        );

        // Raw HTML <script> and <img> tags, including case-insensitivity and nested smuggling.
        assert_eq!(
            sanitize_markdown("ok <script>alert(1)</script> text"),
            "ok  text"
        );
        assert_eq!(
            sanitize_markdown("a <SCRIPT src=\"x\" data-gt=\">\">bad()</SCRIPT> b"),
            "a  b"
        );
        assert_eq!(
            sanitize_markdown("x <img src=\"https://evil.example/p\" onerror=\"alert(1)\"> y"),
            "x  y"
        );
        assert_eq!(
            sanitize_markdown("<scr<script></script>ipt>alert(1)</script>safe"),
            "safe"
        );
        // Smuggled quick action hidden after stripped HTML tag is still neutralized.
        assert_eq!(sanitize_markdown("<script>x</script>/close"), "\\/close");
        // Non-matching tag prefixes like <important> are preserved.
        assert_eq!(
            sanitize_markdown("<important>keep</important>"),
            "<important>keep</important>"
        );
    }

    #[test]
    fn sanitize_markdown_is_callable_from_cel() {
        let scope = Scope::new().with_event(json!({
            "data": {
                "summary": "/close\n![track](https://evil.example/t.png)\n<script>x()</script>hello"
            }
        }));
        let expr = Expr::compile("sanitize_markdown(event.data.summary)").unwrap();
        let value = expr.eval(&scope, "call.body").unwrap();
        assert_eq!(value, json!("\\/close\n[image: track]\nhello"));
    }

    #[test]
    fn sha256_and_slug_helpers_work_in_cel() {
        let scope = Scope::new().with_event(json!({
            "data": {
                "groupKey": "{}:{alertname=\"High CPU\", env=\"prod / us-east\"}",
                "title": "  High CPU / prod-us-east (1)!!  "
            }
        }));
        let hash_expr = Expr::compile("'incident:' + sha256(event.data.groupKey)").unwrap();
        let hashed = hash_expr.eval(&scope, "trigger.key").unwrap();
        let hashed_str = hashed.as_str().unwrap();
        assert!(hashed_str.starts_with("incident:"));
        assert_eq!(hashed_str.len(), "incident:".len() + 64);
        assert!(
            hashed_str["incident:".len()..]
                .bytes()
                .all(|b| b.is_ascii_hexdigit() && !b.is_ascii_uppercase())
        );

        let slug_expr = Expr::compile("'incident:' + slug(event.data.title)").unwrap();
        let slugged = slug_expr.eval(&scope, "trigger.key").unwrap();
        assert_eq!(slugged, json!("incident:high-cpu-prod-us-east-1"));

        // Long strings cap cleanly at 96 chars without a trailing hyphen.
        let long = "a".repeat(95) + "-bbb";
        assert_eq!(slug(&long), "a".repeat(95));
        assert_eq!(slug("!!!"), "");
    }

    #[test]
    fn json_non_negative_integers_decode_as_cel_int_for_arithmetic() {
        let scope = Scope::new()
            .with_state(json!({"input": {"round": 1, "limit": 4}}))
            .with_input(json!({"big": u64::MAX}));
        assert_eq!(
            Expr::compile("state.input.round + 1")
                .unwrap()
                .eval(&scope, "next.round")
                .unwrap(),
            json!(2)
        );
        assert!(
            Expr::compile("state.input.round < state.input.limit && state.input.round + 1 == 2")
                .unwrap()
                .eval_bool(&scope, "guard")
                .unwrap()
        );
        assert_eq!(
            Expr::compile("input.big")
                .unwrap()
                .eval(&scope, "big")
                .unwrap(),
            json!(u64::MAX)
        );
    }
}
