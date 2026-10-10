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
use std::time::{Duration, Instant};

use cel::{Context, Program, Value as CelValue};
use daimyo_supervise::panic_message;
use serde_json::Value;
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
    /// Variables a caller adds beyond the workflow set (§12.6).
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

    /// Adds one variable, for an expression that names something outside the
    /// workflow set. A schedule input evaluates scheduledAt (section 12.6).
    pub fn add(&mut self, name: impl Into<String>, value: Value) {
        self.extra.push((name.into(), value));
    }

    /// Builds the interpreter context, converting each present value to CEL.
    fn context(&self) -> Result<Context<'static, 'static>, ExprError> {
        let mut context = Context::default();
        for (name, value) in [
            ("input", &self.input),
            ("steps", &self.steps),
            ("item", &self.item),
            ("index", &self.index),
            ("iteration", &self.iteration),
            ("event", &self.event),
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

/// Converts JSON to a CEL value; `f64` values that are not finite have no CEL
/// form and are rejected.
fn json_to_cel(value: &Value) -> Result<CelValue, String> {
    cel::to_value(value.clone()).map_err(|err| err.to_string())
}

/// Serialized bytes of `value`, used for the W1 result cap.
fn json_size(value: &Value) -> usize {
    serde_json::to_vec(value)
        .map(|bytes| bytes.len())
        .unwrap_or(usize::MAX)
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
}
