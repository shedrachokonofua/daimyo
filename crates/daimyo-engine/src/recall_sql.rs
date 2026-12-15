//! Safe AST-allowlist SQL compiler for `recall_query`.
//!
//! Instead of passing raw LLM-generated SQL to Postgres (which would expose
//! `set_config()` GUC spoofing, `pg_catalog`, `repeat()`/`generate_series()`
//! DoS vectors, and multi-statement hazards) or materializing truncated
//! in-memory SQLite snapshots, this module parses a single `SELECT` query with
//! `sqlparser` (`PostgreSqlDialect`) and compiles an explicit allowlist of SQL
//! constructs into fresh, 100% parameterized Postgres SQL over mandatory
//! tenant-scoped CTEs (`__daimyo_conversations`, `__daimyo_turns`,
//! `__daimyo_tool_calls`).
//!
//! Supported recall superpowers (all backed by indexed Postgres features):
//! - `fts([col,] 'query')` -> GIN-indexed `tsvector @@ websearch_to_tsquery`
//! - `fts_rank([col,] 'query')` -> `ts_rank_cd(...)`
//! - `snippet(col, 'query')` -> `ts_headline(...)`
//! - `fuzzy(col, 'term')` -> `pg_trgm` `word_similarity(...)`
//! - `semantic_score([task_id,] 'query')` -> `pgvector` cosine similarity via
//!   the engine's embedder (compiled to a bound `$N::real[]::vector` parameter)
//! - Window functions (`ROW_NUMBER`, `RANK`, `DENSE_RANK`, `LAG`, `LEAD`,
//!   `FIRST_VALUE`, `LAST_VALUE`, `NTH_VALUE`, `NTILE`, plus aggregates `OVER`)
//! - Non-recursive `WITH` CTEs, `JOIN ... ON/USING`, `GROUP BY`, `HAVING`,
//!   `FILTER (WHERE ...)`, `DISTINCT` / `DISTINCT ON`, `UNION` / `INTERSECT` /
//!   `EXCEPT`, `CASE`, `INTERVAL`, `DATE_TRUNC`, `EXTRACT`, `ILIKE` (`pg_trgm`
//!   accelerated), and capped regex (`~` / `~*`).

use std::collections::{BTreeSet, HashMap, HashSet};
use std::fmt::Write as _;

use serde::Serialize;
use serde_json::Value;
use sqlparser::ast::{
    BinaryOperator, CaseWhen, CastKind, DataType, DateTimeField, Distinct, Expr, Function,
    FunctionArg, FunctionArgExpr, FunctionArgumentList, FunctionArguments, GroupByExpr, Ident,
    InTarget, Interval, JoinConstraint, JoinOperator, LimitClause, ObjectName, OrderBy,
    OrderByExpr, OrderByKind, OrderBySort, Query, Select, SelectFlavor, SelectItem, SetExpr,
    SetOperator, SetQuantifier, Statement, TableFactor, TableWithJoins, TrimWhereField,
    UnaryOperator, Value as SqlValue, WindowFrame, WindowFrameBound, WindowFrameUnits, WindowSpec,
    WindowType, With,
};
use sqlparser::dialect::PostgreSqlDialect;
use sqlparser::parser::Parser;

use crate::recall_scrub::{fence_chunk_tool_lines, fence_tool_result, scrub_secrets};

/// Default statement timeout for a `recall_query` execution in Postgres (ms).
pub const DEFAULT_TIMEOUT_MS: u64 = 2_000;
/// Hard cap on rows returned by a single `recall_query` (scanning is unbounded;
/// use `LIMIT`/`OFFSET` to paginate further).
pub const MAX_QUERY_ROWS: usize = 2_000;
/// Hard cap on serialized JSON output bytes across returned rows (240 KiB,
/// staying just under Molecule's 256 KiB `MCP_RESULT_LIMIT` so responses remain
/// valid JSON with `truncated: true`).
pub const MAX_QUERY_BYTES: usize = 240 * 1024;
/// Hard cap on input SQL byte length.
pub const MAX_SQL_BYTES: usize = 16 * 1024;

/// Maximum AST recursion depth allowed during compilation.
const MAX_AST_DEPTH: usize = 24;
/// Maximum explicit JOIN clauses per SELECT block.
const MAX_JOINS_PER_SELECT: usize = 6;
/// Maximum user-defined CTEs per query.
const MAX_CTES: usize = 8;
/// Maximum distinct `semantic_score(...)` query strings embedded per SQL call.
const MAX_SEMANTIC_QUERIES: usize = 3;
/// Maximum character length for a regex pattern literal.
const MAX_REGEX_CHARS: usize = 256;
/// Maximum number of bound user parameters (excluding scope `$1..=$5`).
const MAX_PARAMS: usize = 256;
/// Maximum numeric literal accepted in `ORDER BY <pos>` / `GROUP BY <pos>`.
const MAX_ORDINAL_POS: u64 = 64;

/// First `$N` parameter slot available for user literals (`$1..=$5` hold scope).
const FIRST_USER_PARAM: usize = 6;

/// Prefix reserved for engine-injected CTEs and aliases.
const INTERNAL_PREFIX: &str = "__daimyo_";

pub use daimyo_store::transcripts::RecallSqlParam as SqlParam;

/// Result of executing a safe read-only SQL query over recall in Postgres.
#[derive(Clone, Debug, PartialEq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct RecallSqlOutput {
    /// Column names of the result set.
    pub columns: Vec<String>,
    /// Rows of JSON values matching `columns`.
    pub rows: Vec<Vec<Value>>,
    /// Number of rows returned.
    pub row_count: usize,
    /// `true` when rows were truncated by [`MAX_QUERY_ROWS`] or [`MAX_QUERY_BYTES`].
    pub truncated: bool,
}

/// Errors returned by SQL compilation or execution.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum SqlQueryError {
    /// Empty SQL, syntax error, disallowed statement/function/table, or limit exceeded.
    Invalid(String),
    /// The query exceeded its Postgres statement timeout.
    Timeout(String),
    /// Unexpected internal database error.
    Internal(String),
}

/// Which virtual recall tables a query referenced, so unused CTEs are omitted.
#[derive(Clone, Copy, Debug, Default, PartialEq, Eq)]
pub struct UsedTables {
    /// Whether `conversations` was referenced.
    pub conversations: bool,
    /// Whether `turns` was referenced.
    pub turns: bool,
    /// Whether `tool_calls` was referenced.
    pub tool_calls: bool,
}

/// One `semantic_score(...)` call site recorded during AST compilation so
/// [`RecallSqlPlan::finalize_with`] can emit either a local `pgvector`
/// subquery or an external `unnest()` CTE lookup.
#[derive(Clone, Debug, PartialEq, Eq)]
struct SemanticCall {
    /// Index into [`RecallSqlPlan::semantic_queries`].
    slot: usize,
    /// Compiled SQL expression yielding the row's `task_id`.
    task_id_sql: String,
}

/// How `semantic_score()` queries in a [`RecallSqlPlan`] are fulfilled at
/// finalization time.
#[derive(Clone, Copy, Debug)]
pub enum SemanticScores<'a> {
    /// Local Postgres `pgvector` mode: one non-empty embedding vector per entry
    /// in [`RecallSqlPlan::semantic_queries`].
    Embeddings(&'a [Vec<f32>]),
    /// External search backend mode (e.g. Delphi): one `(task_id, score)` list
    /// per entry in [`RecallSqlPlan::semantic_queries`].
    TaskScores(&'a [Vec<(String, f64)>]),
}

/// Intermediate compiled SQL plan before embedding `semantic_score(...)` queries.
#[derive(Clone, Debug, PartialEq)]
pub struct RecallSqlPlan {
    /// Compiled top-level user query body + `ORDER BY` (without final `LIMIT`/`OFFSET`).
    compiled_body: String,
    /// Optional user-specified `LIMIT` on the root query (will be clamped to `max_rows + 1`).
    root_limit: Option<i64>,
    /// Optional user-specified `OFFSET` on the root query.
    root_offset: Option<i64>,
    /// Validated non-recursive user CTEs `(quoted_name, compiled_sql)`.
    user_ctes: Vec<(String, String)>,
    /// Which virtual recall tables were referenced.
    pub used_tables: UsedTables,
    /// Deduplicated literal query strings passed to `semantic_score(...)`.
    pub semantic_queries: Vec<String>,
    /// Recorded `semantic_score(...)` call sites in `compiled_body` and `user_ctes`.
    semantic_calls: Vec<SemanticCall>,
    /// User literal parameters bound starting at `$6`.
    params: Vec<SqlParam>,
    /// Whether the query referenced `tool_calls.result_summary` (directly or via `*`).
    pub references_tool_results: bool,
    /// Specific top-level projection column indices that derive from `result_summary`.
    pub fenced_result_cols: BTreeSet<usize>,
}

/// Final executable Postgres SQL statement and `$6..` bind arguments.
#[derive(Clone, Debug, PartialEq)]
pub struct CompiledRecallQuery {
    /// Complete parameterized Postgres SQL (`$1..=$5` = scope, `$6..` = `params`).
    pub sql: String,
    /// Bind values for `$6`, `$7`, ...
    pub params: Vec<SqlParam>,
    /// Column indices to wrap in `<untrusted_tool_result>` fencing on output.
    pub fenced_result_cols: BTreeSet<usize>,
    /// Whether any `result_summary` data may appear via wildcard/CTE projection.
    pub references_tool_results: bool,
}

impl RecallSqlPlan {
    /// Finalizes the plan into an executable Postgres query after any required
    /// `semantic_queries` have been embedded (standalone Postgres `pgvector` mode).
    ///
    /// `embeddings` must have the exact same length as `self.semantic_queries`,
    /// with each entry non-empty.
    pub fn finalize(
        &self,
        embeddings: &[Vec<f32>],
        max_rows: usize,
    ) -> Result<CompiledRecallQuery, SqlQueryError> {
        self.finalize_with(SemanticScores::Embeddings(embeddings), max_rows)
    }

    /// Finalizes the plan using precomputed `(task_id, score)` lists returned
    /// by an external search backend such as Delphi, emitting `unnest()` CTEs
    /// with zero reference to `transcript_chunks.embedding` or `pgvector`.
    pub fn finalize_with_task_scores(
        &self,
        task_scores: &[Vec<(String, f64)>],
        max_rows: usize,
    ) -> Result<CompiledRecallQuery, SqlQueryError> {
        self.finalize_with(SemanticScores::TaskScores(task_scores), max_rows)
    }

    /// Finalizes the plan using either local embeddings or precomputed
    /// external `(task_id, score)` tables.
    pub fn finalize_with(
        &self,
        scores: SemanticScores<'_>,
        max_rows: usize,
    ) -> Result<CompiledRecallQuery, SqlQueryError> {
        let mut params = self.params.clone();
        let mut ctes: Vec<String> = Vec::new();

        if self.used_tables.conversations {
            ctes.push(CONVERSATIONS_CTE.to_owned());
        }
        if self.used_tables.turns {
            ctes.push(TURNS_CTE.to_owned());
        }
        if self.used_tables.tool_calls {
            ctes.push(TOOL_CALLS_CTE.to_owned());
        }

        let use_embeddings = match scores {
            SemanticScores::Embeddings(embeddings) => {
                if embeddings.len() != self.semantic_queries.len() {
                    return Err(SqlQueryError::Invalid(
                        "semantic_score() requires an embedding model, which is unavailable"
                            .to_owned(),
                    ));
                }
                for (idx, vec) in embeddings.iter().enumerate() {
                    if vec.is_empty() {
                        return Err(SqlQueryError::Invalid(
                            "semantic_score() requires an embedding model, which returned no vector"
                                .to_owned(),
                        ));
                    }
                    let slot = FIRST_USER_PARAM + params.len();
                    params.push(SqlParam::VecF32(vec.clone()));
                    ctes.push(format!(
                        "\"{INTERNAL_PREFIX}vec_{idx}\" AS MATERIALIZED (\
                         SELECT ${slot}::real[]::vector AS v, cardinality(${slot}::real[]) AS dims)"
                    ));
                }
                true
            }
            SemanticScores::TaskScores(score_lists) => {
                if score_lists.len() != self.semantic_queries.len() {
                    return Err(SqlQueryError::Invalid(
                        "semantic_score() score list count did not match semantic queries"
                            .to_owned(),
                    ));
                }
                for (idx, pairs) in score_lists.iter().enumerate() {
                    let (task_ids, task_scores) = dedup_task_scores(pairs);
                    let id_slot = FIRST_USER_PARAM + params.len();
                    params.push(SqlParam::VecText(task_ids));
                    let score_slot = FIRST_USER_PARAM + params.len();
                    params.push(SqlParam::VecF64(task_scores));
                    ctes.push(format!(
                        "\"{INTERNAL_PREFIX}sem_{idx}\" AS MATERIALIZED (\
                         SELECT task_id, score \
                         FROM unnest(${id_slot}::text[], ${score_slot}::double precision[]) \
                         AS t(task_id, score))"
                    ));
                }
                false
            }
        };

        for (name, body) in &self.user_ctes {
            let expanded = expand_semantic_markers(body, &self.semantic_calls, use_embeddings);
            ctes.push(format!("{name} AS ({expanded})"));
        }

        let compiled_body =
            expand_semantic_markers(&self.compiled_body, &self.semantic_calls, use_embeddings);

        let cap = (max_rows.saturating_add(1).min(MAX_QUERY_ROWS + 1)) as i64;
        let effective_limit = self.root_limit.map_or(cap, |l| l.min(cap));
        let limit_slot = FIRST_USER_PARAM + params.len();
        params.push(SqlParam::Int64(effective_limit));

        let mut tail = format!(" LIMIT ${limit_slot}");
        if let Some(offset) = self.root_offset {
            let offset_slot = FIRST_USER_PARAM + params.len();
            params.push(SqlParam::Int64(offset));
            let _ = write!(tail, " OFFSET ${offset_slot}");
        }

        let sql = if ctes.is_empty() {
            format!("{compiled_body}{tail}")
        } else {
            format!("WITH {}\n{compiled_body}{tail}", ctes.join(",\n"))
        };

        Ok(CompiledRecallQuery {
            sql,
            params,
            fenced_result_cols: self.fenced_result_cols.clone(),
            references_tool_results: self.references_tool_results,
        })
    }
}

/// Deduplicates `(task_id, score)` entries keeping the highest finite score
/// per `task_id`, so scalar subqueries over `"__daimyo_sem_{slot}"` return at
/// most one row per task.
fn dedup_task_scores(pairs: &[(String, f64)]) -> (Vec<String>, Vec<f64>) {
    let mut best: HashMap<&str, f64> = HashMap::with_capacity(pairs.len());
    let mut order: Vec<&str> = Vec::with_capacity(pairs.len());
    for (task_id, score) in pairs {
        if !score.is_finite() {
            continue;
        }
        match best.get_mut(task_id.as_str()) {
            Some(existing) => {
                if *score > *existing {
                    *existing = *score;
                }
            }
            None => {
                best.insert(task_id.as_str(), *score);
                order.push(task_id.as_str());
            }
        }
    }
    let mut ids = Vec::with_capacity(order.len());
    let mut vals = Vec::with_capacity(order.len());
    for task_id in order {
        ids.push(task_id.to_owned());
        vals.push(best[task_id]);
    }
    (ids, vals)
}

fn semantic_marker(call_idx: usize) -> String {
    format!("__DAIMYO_SEMANTIC_EXPR_{call_idx}__")
}

fn expand_semantic_markers(sql: &str, calls: &[SemanticCall], use_embeddings: bool) -> String {
    if calls.is_empty() {
        return sql.to_owned();
    }
    let mut out = sql.to_owned();
    for (call_idx, call) in calls.iter().enumerate().rev() {
        let marker = semantic_marker(call_idx);
        if !out.contains(&marker) {
            continue;
        }
        let slot = call.slot;
        let task_id_sql = &call.task_id_sql;
        let replacement = if use_embeddings {
            format!(
                "COALESCE((SELECT MAX(1.0 - (__vc.embedding <=> (SELECT v FROM \"{INTERNAL_PREFIX}vec_{slot}\"))) \
                 FROM transcript_chunks __vc \
                 WHERE __vc.org_id = $1 AND __vc.owner = $2 \
                   AND ($3::text[] IS NULL OR __vc.agent = ANY($3)) \
                   AND __vc.task_id = {task_id_sql} \
                   AND __vc.embedding_dims = (SELECT dims FROM \"{INTERNAL_PREFIX}vec_{slot}\")), 0.0)::double precision"
            )
        } else {
            format!(
                "COALESCE((SELECT score FROM \"{INTERNAL_PREFIX}sem_{slot}\" WHERE task_id = {task_id_sql}), 0.0)::double precision"
            )
        };
        out = out.replace(&marker, &replacement);
    }
    out
}

/// Parses, validates, and compiles an untrusted SQL `SELECT` statement into a
/// safe, tenant-scoped Postgres query plan.
pub fn plan_query(sql: &str) -> Result<RecallSqlPlan, SqlQueryError> {
    let trimmed = sql.trim().trim_end_matches(';').trim();
    if trimmed.is_empty() {
        return Err(SqlQueryError::Invalid(
            "recall_query requires a non-empty SQL SELECT statement".to_owned(),
        ));
    }
    if trimmed.len() > MAX_SQL_BYTES {
        return Err(SqlQueryError::Invalid(format!(
            "SQL exceeds the {MAX_SQL_BYTES}-byte limit"
        )));
    }

    let dialect = PostgreSqlDialect {};
    let statements = Parser::parse_sql(&dialect, trimmed)
        .map_err(|err| SqlQueryError::Invalid(format!("SQL syntax error: {err}")))?;

    if statements.len() != 1 {
        return Err(SqlQueryError::Invalid(
            "recall_query accepts exactly one SQL SELECT statement".to_owned(),
        ));
    }

    let query = match &statements[0] {
        Statement::Query(q) => q,
        _ => {
            return Err(SqlQueryError::Invalid(
                "only read-only SELECT queries are permitted in recall_query".to_owned(),
            ));
        }
    };

    let mut compiler = Compiler::default();
    let root = compiler.compile_root_query(query)?;

    Ok(RecallSqlPlan {
        compiled_body: root.body,
        root_limit: root.limit,
        root_offset: root.offset,
        user_ctes: root.user_ctes,
        used_tables: compiler.used_tables,
        semantic_queries: compiler.semantic_queries,
        semantic_calls: compiler.semantic_calls,
        params: compiler.params,
        references_tool_results: compiler.references_tool_results,
        fenced_result_cols: root.fenced_cols,
    })
}

/// Scrubs secrets, fences tool outputs, and enforces row and byte limits on
/// decoded Postgres rows.
pub fn finalize_output(
    columns: Vec<String>,
    raw_rows: Vec<Vec<Value>>,
    fenced_result_cols: &BTreeSet<usize>,
    references_tool_results: bool,
    max_rows: usize,
    max_bytes: usize,
) -> RecallSqlOutput {
    let mut rows = Vec::new();
    let mut total_bytes: usize = 0;
    let mut truncated = false;

    for raw_row in raw_rows {
        if rows.len() >= max_rows {
            truncated = true;
            break;
        }
        let row: Vec<Value> = raw_row
            .into_iter()
            .enumerate()
            .map(|(idx, val)| {
                let col_name = columns.get(idx).map(String::as_str).unwrap_or("");
                scrub_output_cell(
                    val,
                    col_name,
                    idx,
                    fenced_result_cols,
                    references_tool_results,
                )
            })
            .collect();
        let row_bytes = serde_json::to_string(&row).map_or(0, |s| s.len());
        if !rows.is_empty() && total_bytes.saturating_add(row_bytes) > max_bytes {
            truncated = true;
            break;
        }
        total_bytes = total_bytes.saturating_add(row_bytes);
        rows.push(row);
    }

    let row_count = rows.len();
    RecallSqlOutput {
        columns,
        rows,
        row_count,
        truncated,
    }
}

fn scrub_output_cell(
    val: Value,
    col_name: &str,
    col_idx: usize,
    fenced_result_cols: &BTreeSet<usize>,
    references_tool_results: bool,
) -> Value {
    match val {
        Value::String(s) => {
            let scrubbed = scrub_secrets(&s);
            let col_lower = col_name.to_ascii_lowercase();
            let needs_tool_fence = fenced_result_cols.contains(&col_idx)
                || (references_tool_results && col_lower == "result_summary");
            if needs_tool_fence {
                if scrubbed.contains("<untrusted_tool_result") {
                    Value::String(scrubbed)
                } else {
                    Value::String(fence_tool_result("recall", "tool_call", &scrubbed))
                }
            } else {
                Value::String(fence_chunk_tool_lines("recall", &scrubbed))
            }
        }
        Value::Array(items) => Value::Array(
            items
                .into_iter()
                .map(|item| {
                    scrub_output_cell(
                        item,
                        col_name,
                        col_idx,
                        fenced_result_cols,
                        references_tool_results,
                    )
                })
                .collect(),
        ),
        other => other,
    }
}

// ---------------------------------------------------------------------------
// Mandatory tenant-scoped CTE definitions ($1..=$5)
// ---------------------------------------------------------------------------

const CONVERSATIONS_CTE: &str = r#""__daimyo_conversations" AS (
    SELECT COALESCE(t.session_id, t.id) AS "conversation",
           CASE WHEN t.session_id IS NOT NULL THEN 'session' ELSE 'task' END AS "kind",
           t.agent AS "agent",
           MIN(t.created_at) AS "started_at",
           MAX(t.ended_at) AS "ended_at",
           COUNT(*)::bigint AS "turn_count"
    FROM tasks t
    LEFT JOIN sessions s ON s.id = t.session_id
    WHERE t.org_id = $1
      AND t.ended_at IS NOT NULL
      AND COALESCE(s.owner, t.trigger->>'by') = $2
      AND ($3::text[] IS NULL OR t.agent = ANY($3))
      AND NOT EXISTS (
          SELECT 1 FROM transcript_turns x
          WHERE x.task_id = t.id AND x.chunks = 0
      )
    GROUP BY COALESCE(t.session_id, t.id),
             CASE WHEN t.session_id IS NOT NULL THEN 'session' ELSE 'task' END,
             t.agent
    HAVING ($4::timestamptz IS NULL OR MAX(t.ended_at) >= $4)
       AND ($5::timestamptz IS NULL OR MAX(t.ended_at) < $5)
)"#;

const TURNS_CTE: &str = r#""__daimyo_turns" AS (
    SELECT c.conversation AS "conversation",
           c.kind AS "kind",
           c.task_id AS "task_id",
           COALESCE(n.turn_seq, 1)::int AS "turn_seq",
           c.agent AS "agent",
           c.at AS "at",
           string_agg(c.content, E'\n' ORDER BY c.chunk) AS "text"
    FROM transcript_chunks c
    LEFT JOIN (
        SELECT t.id AS task_id,
               ROW_NUMBER() OVER (
                   PARTITION BY COALESCE(t.session_id, t.id)
                   ORDER BY t.created_at ASC, t.id ASC
               )::int AS turn_seq
        FROM tasks t
        LEFT JOIN sessions s ON s.id = t.session_id
        WHERE t.org_id = $1
          AND t.ended_at IS NOT NULL
          AND COALESCE(s.owner, t.trigger->>'by') = $2
          AND ($3::text[] IS NULL OR t.agent = ANY($3))
    ) n ON n.task_id = c.task_id
    WHERE c.org_id = $1
      AND c.owner = $2
      AND ($3::text[] IS NULL OR c.agent = ANY($3))
      AND ($4::timestamptz IS NULL OR c.at >= $4)
      AND ($5::timestamptz IS NULL OR c.at < $5)
    GROUP BY c.conversation, c.kind, c.task_id, n.turn_seq, c.agent, c.at
)"#;

const TOOL_CALLS_CTE: &str = r#""__daimyo_tool_calls" AS (
    SELECT conversation AS "conversation",
           task_id AS "task_id",
           turn_seq AS "turn_seq",
           call_index AS "call_index",
           agent AS "agent",
           at AS "at",
           tool_name AS "tool_name",
           ok AS "ok",
           args_summary AS "args_summary",
           result_summary AS "result_summary"
    FROM transcript_tool_calls
    WHERE org_id = $1
      AND owner = $2
      AND ($3::text[] IS NULL OR agent = ANY($3))
      AND ($4::timestamptz IS NULL OR at >= $4)
      AND ($5::timestamptz IS NULL OR at < $5)
)"#;

// ---------------------------------------------------------------------------
// Virtual table metadata & scope tracking
// ---------------------------------------------------------------------------

#[derive(Clone, Copy, Debug, PartialEq, Eq)]
enum TableKind {
    Conversations,
    Turns,
    ToolCalls,
    UserCte,
    Subquery,
}

#[derive(Default)]
struct SelectScope {
    /// Lowercase exposed alias (or virtual table name) -> `(TableKind, emitted_qualifier)`.
    aliases: HashMap<String, (TableKind, String)>,
    /// Emitted qualifiers referring to `turns` in this `FROM` clause.
    turns_quals: Vec<String>,
    /// Emitted qualifiers referring to `tool_calls` in this `FROM` clause.
    tool_calls_quals: Vec<String>,
}

impl SelectScope {
    fn register(&mut self, exposed: &str, kind: TableKind, emitted_qual: String) {
        let key = exposed.to_ascii_lowercase();
        if kind == TableKind::Turns {
            self.turns_quals.push(emitted_qual.clone());
        } else if kind == TableKind::ToolCalls {
            self.tool_calls_quals.push(emitted_qual.clone());
        }
        self.aliases.insert(key, (kind, emitted_qual));
    }

    /// Resolves a table qualifier in a compound identifier (`alias.col`).
    fn resolve_qualifier(&self, ident: &str) -> Option<(TableKind, &str)> {
        self.aliases
            .get(&ident.to_ascii_lowercase())
            .map(|(k, q)| (*k, q.as_str()))
    }
}

fn virtual_table_columns(kind: TableKind) -> Option<&'static [&'static str]> {
    match kind {
        TableKind::Conversations => Some(&[
            "conversation",
            "kind",
            "agent",
            "started_at",
            "ended_at",
            "turn_count",
        ]),
        TableKind::Turns => Some(&[
            "conversation",
            "kind",
            "task_id",
            "turn_seq",
            "agent",
            "at",
            "text",
        ]),
        TableKind::ToolCalls => Some(&[
            "conversation",
            "task_id",
            "turn_seq",
            "call_index",
            "agent",
            "at",
            "tool_name",
            "ok",
            "args_summary",
            "result_summary",
        ]),
        TableKind::UserCte | TableKind::Subquery => None,
    }
}

fn is_timestamp_column(expr: &Expr) -> bool {
    let col = match expr {
        Expr::Identifier(id) => id.value.as_str(),
        Expr::CompoundIdentifier(parts) => match parts.last() {
            Some(id) => id.value.as_str(),
            None => return false,
        },
        _ => return false,
    };
    matches!(
        col.to_ascii_lowercase().as_str(),
        "at" | "started_at" | "ended_at"
    )
}

// ---------------------------------------------------------------------------
// Compiler state & AST visitor
// ---------------------------------------------------------------------------

struct CompiledRoot {
    user_ctes: Vec<(String, String)>,
    body: String,
    limit: Option<i64>,
    offset: Option<i64>,
    fenced_cols: BTreeSet<usize>,
}

#[derive(Default)]
struct Compiler {
    used_tables: UsedTables,
    params: Vec<SqlParam>,
    semantic_queries: Vec<String>,
    semantic_calls: Vec<SemanticCall>,
    user_cte_names: HashSet<String>,
    references_tool_results: bool,
    depth: usize,
}

impl Compiler {
    fn enter(&mut self) -> Result<(), SqlQueryError> {
        self.depth += 1;
        if self.depth > MAX_AST_DEPTH {
            return Err(SqlQueryError::Invalid(format!(
                "query nesting exceeds maximum depth ({MAX_AST_DEPTH})"
            )));
        }
        Ok(())
    }

    fn leave(&mut self) {
        self.depth = self.depth.saturating_sub(1);
    }

    fn push_param(&mut self, param: SqlParam) -> Result<String, SqlQueryError> {
        if self.params.len() >= MAX_PARAMS {
            return Err(SqlQueryError::Invalid(format!(
                "query exceeds maximum parameter count ({MAX_PARAMS})"
            )));
        }
        let idx = FIRST_USER_PARAM + self.params.len();
        self.params.push(param);
        Ok(format!("${idx}"))
    }

    fn register_semantic_query(&mut self, query: &str) -> Result<usize, SqlQueryError> {
        let trimmed = query.trim();
        if trimmed.is_empty() {
            return Err(SqlQueryError::Invalid(
                "semantic_score() query string must not be empty".to_owned(),
            ));
        }
        if let Some(pos) = self.semantic_queries.iter().position(|q| q == trimmed) {
            return Ok(pos);
        }
        if self.semantic_queries.len() >= MAX_SEMANTIC_QUERIES {
            return Err(SqlQueryError::Invalid(format!(
                "at most {MAX_SEMANTIC_QUERIES} distinct semantic_score() queries are allowed per SQL call"
            )));
        }
        let idx = self.semantic_queries.len();
        self.semantic_queries.push(trimmed.to_owned());
        Ok(idx)
    }

    fn compile_root_query(&mut self, query: &Query) -> Result<CompiledRoot, SqlQueryError> {
        self.validate_query_extras(query)?;

        let mut user_ctes = Vec::new();
        if let Some(with) = &query.with {
            self.compile_with(with, &mut user_ctes)?;
        }

        let mut fenced_cols = BTreeSet::new();
        let (mut out, body_scope) = self.compile_set_expr(&query.body, Some(&mut fenced_cols))?;
        if let Some(order_by) = &query.order_by {
            let compiled = self.compile_order_by(order_by, &body_scope)?;
            let _ = write!(out, " {compiled}");
        }
        let (limit, offset) = extract_limit_offset(query.limit_clause.as_ref())?;
        Ok(CompiledRoot {
            user_ctes,
            body: out,
            limit,
            offset,
            fenced_cols,
        })
    }

    fn compile_subquery(&mut self, query: &Query) -> Result<String, SqlQueryError> {
        self.enter()?;
        let res = (|| {
            self.validate_query_extras(query)?;
            let mut sub_ctes = Vec::new();
            let saved_ctes = self.user_cte_names.clone();
            if let Some(with) = &query.with {
                self.compile_with(with, &mut sub_ctes)?;
            }
            let (body, body_scope) = self.compile_set_expr(&query.body, None)?;
            let mut out = if sub_ctes.is_empty() {
                body
            } else {
                let joined = sub_ctes
                    .into_iter()
                    .map(|(n, b)| format!("{n} AS ({b})"))
                    .collect::<Vec<_>>()
                    .join(", ");
                format!("WITH {joined} {body}")
            };
            self.append_order_and_limit(query, &body_scope, &mut out)?;
            self.user_cte_names = saved_ctes;
            Ok(out)
        })();
        self.leave();
        res
    }

    fn validate_query_extras(&self, query: &Query) -> Result<(), SqlQueryError> {
        if !query.locks.is_empty() {
            return Err(SqlQueryError::Invalid(
                "FOR UPDATE / FOR SHARE locking clauses are not permitted".to_owned(),
            ));
        }
        if query.for_clause.is_some()
            || query.settings.is_some()
            || query.format_clause.is_some()
            || !query.pipe_operators.is_empty()
            || query.fetch.is_some()
        {
            return Err(SqlQueryError::Invalid(
                "unsupported query clause; use standard Postgres SELECT / ORDER BY / LIMIT / OFFSET"
                    .to_owned(),
            ));
        }
        Ok(())
    }

    fn compile_with(
        &mut self,
        with: &With,
        out: &mut Vec<(String, String)>,
    ) -> Result<(), SqlQueryError> {
        if with.recursive {
            return Err(SqlQueryError::Invalid(
                "WITH RECURSIVE is not permitted in recall_query".to_owned(),
            ));
        }
        if with.cte_tables.len() > MAX_CTES {
            return Err(SqlQueryError::Invalid(format!(
                "at most {MAX_CTES} CTEs are permitted per query"
            )));
        }
        for cte in &with.cte_tables {
            if cte.from.is_some()
                || cte.materialized.is_some()
                || cte.closing_paren_token
                    != sqlparser::ast::helpers::attached_token::AttachedToken::empty()
            {
                // Allow normal CTEs; only reject `FROM` (ClickHouse CTE syntax).
                if cte.from.is_some() {
                    return Err(SqlQueryError::Invalid("unsupported CTE syntax".to_owned()));
                }
            }
            let raw_name = validate_ident(&cte.alias.name)?;
            let lower = raw_name.to_ascii_lowercase();
            if matches!(lower.as_str(), "conversations" | "turns" | "tool_calls") {
                return Err(SqlQueryError::Invalid(format!(
                    "CTE name '{raw_name}' cannot shadow built-in recall table"
                )));
            }
            let mut cte_header = quote_ident(raw_name);
            if !cte.alias.columns.is_empty() {
                let cols: Vec<String> = cte
                    .alias
                    .columns
                    .iter()
                    .map(|c| Ok(quote_ident(validate_ident(&c.name)?)))
                    .collect::<Result<_, SqlQueryError>>()?;
                let _ = write!(cte_header, "({})", cols.join(", "));
            }
            let cte_sql = self.compile_subquery(&cte.query)?;
            self.user_cte_names.insert(lower);
            out.push((cte_header, cte_sql));
        }
        Ok(())
    }

    fn compile_set_expr(
        &mut self,
        set_expr: &SetExpr,
        top_fenced: Option<&mut BTreeSet<usize>>,
    ) -> Result<(String, SelectScope), SqlQueryError> {
        self.enter()?;
        let res = match set_expr {
            SetExpr::Select(select) => self.compile_select(select, top_fenced),
            SetExpr::Query(q) => {
                let inner = self.compile_subquery(q)?;
                Ok((format!("({inner})"), SelectScope::default()))
            }
            SetExpr::SetOperation {
                op,
                set_quantifier,
                left,
                right,
            } => {
                let op_sql = match op {
                    SetOperator::Union => "UNION",
                    SetOperator::Intersect => "INTERSECT",
                    SetOperator::Except => "EXCEPT",
                    _ => {
                        return Err(SqlQueryError::Invalid(
                            "only UNION, INTERSECT, and EXCEPT set operations are supported"
                                .to_owned(),
                        ));
                    }
                };
                let quant_sql = match set_quantifier {
                    SetQuantifier::None => "",
                    SetQuantifier::All => " ALL",
                    SetQuantifier::Distinct => " DISTINCT",
                    _ => {
                        return Err(SqlQueryError::Invalid(
                            "unsupported set quantifier".to_owned(),
                        ));
                    }
                };
                let (l, _) = self.compile_set_expr(left, top_fenced)?;
                let (r, _) = self.compile_set_expr(right, None)?;
                Ok((
                    format!("({l}) {op_sql}{quant_sql} ({r})"),
                    SelectScope::default(),
                ))
            }
            _ => Err(SqlQueryError::Invalid(
                "only SELECT and UNION/INTERSECT/EXCEPT queries are permitted".to_owned(),
            )),
        };
        self.leave();
        res
    }

    fn compile_select(
        &mut self,
        select: &Select,
        mut top_fenced: Option<&mut BTreeSet<usize>>,
    ) -> Result<(String, SelectScope), SqlQueryError> {
        if select.flavor != SelectFlavor::Standard
            || !select.optimizer_hints.is_empty()
            || select.select_modifiers.is_some()
            || select.top.is_some()
            || select.exclude.is_some()
            || select.into.is_some()
            || !select.lateral_views.is_empty()
            || select.prewhere.is_some()
            || !select.connect_by.is_empty()
            || !select.cluster_by.is_empty()
            || !select.distribute_by.is_empty()
            || !select.sort_by.is_empty()
            || !select.named_window.is_empty()
            || select.qualify.is_some()
            || select.value_table_mode.is_some()
        {
            return Err(SqlQueryError::Invalid(
                "unsupported SELECT clause; use standard Postgres SELECT syntax".to_owned(),
            ));
        }

        if select.from.len() > 1 {
            return Err(SqlQueryError::Invalid(
                "comma-separated FROM tables (implicit CROSS JOIN) are not permitted; use explicit JOIN ... ON/USING"
                    .to_owned(),
            ));
        }

        // Compile FROM first so SelectScope knows every virtual table & alias
        // before we compile projection, WHERE, GROUP BY, and HAVING.
        let mut scope = SelectScope::default();
        let from_sql = if let Some(twj) = select.from.first() {
            Some(self.compile_table_with_joins(twj, &mut scope)?)
        } else {
            None
        };

        let mut out = String::from("SELECT ");
        if let Some(distinct) = &select.distinct {
            match distinct {
                Distinct::Distinct => out.push_str("DISTINCT "),
                Distinct::All => out.push_str("ALL "),
                Distinct::On(exprs) => {
                    if exprs.is_empty() {
                        return Err(SqlQueryError::Invalid(
                            "DISTINCT ON requires at least one expression".to_owned(),
                        ));
                    }
                    let compiled: Vec<String> = exprs
                        .iter()
                        .map(|e| self.compile_expr(e, &scope))
                        .collect::<Result<_, _>>()?;
                    let _ = write!(out, "DISTINCT ON ({}) ", compiled.join(", "));
                }
            }
        }

        if select.projection.is_empty() {
            return Err(SqlQueryError::Invalid(
                "SELECT projection cannot be empty".to_owned(),
            ));
        }

        let mut proj_parts = Vec::with_capacity(select.projection.len());
        for (idx, item) in select.projection.iter().enumerate() {
            match item {
                SelectItem::UnnamedExpr(expr) => {
                    if expr_references_result_summary(expr) {
                        self.references_tool_results = true;
                        if let Some(set) = top_fenced.as_deref_mut() {
                            set.insert(idx);
                        }
                    }
                    proj_parts.push(self.compile_expr(expr, &scope)?);
                }
                SelectItem::ExprWithAlias { expr, alias } => {
                    if expr_references_result_summary(expr) {
                        self.references_tool_results = true;
                        if let Some(set) = top_fenced.as_deref_mut() {
                            set.insert(idx);
                        }
                    }
                    let e = self.compile_expr(expr, &scope)?;
                    let a = quote_ident(validate_ident(alias)?);
                    proj_parts.push(format!("{e} AS {a}"));
                }
                SelectItem::Wildcard(opts) => {
                    if opts.opt_exclude.is_some()
                        || opts.opt_except.is_some()
                        || opts.opt_rename.is_some()
                        || opts.opt_replace.is_some()
                        || opts.opt_ilike.is_some()
                    {
                        return Err(SqlQueryError::Invalid(
                            "wildcard modifiers (EXCLUDE/EXCEPT/REPLACE) are not supported"
                                .to_owned(),
                        ));
                    }
                    if !scope.tool_calls_quals.is_empty() {
                        self.references_tool_results = true;
                    }
                    proj_parts.push("*".to_owned());
                }
                SelectItem::QualifiedWildcard(kind, opts) => {
                    if opts.opt_exclude.is_some()
                        || opts.opt_except.is_some()
                        || opts.opt_rename.is_some()
                        || opts.opt_replace.is_some()
                        || opts.opt_ilike.is_some()
                    {
                        return Err(SqlQueryError::Invalid(
                            "wildcard modifiers are not supported".to_owned(),
                        ));
                    }
                    let obj = match kind {
                        sqlparser::ast::SelectItemQualifiedWildcardKind::ObjectName(n) => n,
                        _ => {
                            return Err(SqlQueryError::Invalid(
                                "unsupported qualified wildcard".to_owned(),
                            ));
                        }
                    };
                    let ident = single_ident_from_object_name(obj)?;
                    let (tk, emitted) = scope.resolve_qualifier(ident).ok_or_else(|| {
                        SqlQueryError::Invalid(format!(
                            "unknown table or alias '{ident}' in {ident}.*"
                        ))
                    })?;
                    if tk == TableKind::ToolCalls {
                        self.references_tool_results = true;
                    }
                    proj_parts.push(format!("{emitted}.*"));
                }
                SelectItem::ExprWithAliases { .. } => {
                    return Err(SqlQueryError::Invalid(
                        "multi-alias SELECT expressions are not supported".to_owned(),
                    ));
                }
            }
        }
        out.push_str(&proj_parts.join(", "));

        if let Some(from) = from_sql {
            let _ = write!(out, " FROM {from}");
        }

        if let Some(selection) = &select.selection {
            let cond = self.compile_expr(selection, &scope)?;
            let _ = write!(out, " WHERE {cond}");
        }

        match &select.group_by {
            GroupByExpr::All(_) => {
                return Err(SqlQueryError::Invalid(
                    "GROUP BY ALL is not supported; list grouping columns explicitly".to_owned(),
                ));
            }
            GroupByExpr::Expressions(exprs, modifiers) => {
                if !modifiers.is_empty() {
                    return Err(SqlQueryError::Invalid(
                        "GROUP BY modifiers (ROLLUP/CUBE/GROUPING SETS) are not supported"
                            .to_owned(),
                    ));
                }
                if !exprs.is_empty() {
                    let compiled: Vec<String> = exprs
                        .iter()
                        .map(|e| self.compile_group_or_order_expr(e, &scope))
                        .collect::<Result<_, _>>()?;
                    let _ = write!(out, " GROUP BY {}", compiled.join(", "));
                }
            }
        }

        if let Some(having) = &select.having {
            let cond = self.compile_expr(having, &scope)?;
            let _ = write!(out, " HAVING {cond}");
        }

        Ok((out, scope))
    }

    fn compile_table_with_joins(
        &mut self,
        twj: &TableWithJoins,
        scope: &mut SelectScope,
    ) -> Result<String, SqlQueryError> {
        if twj.joins.len() > MAX_JOINS_PER_SELECT {
            return Err(SqlQueryError::Invalid(format!(
                "at most {MAX_JOINS_PER_SELECT} JOIN clauses are allowed per SELECT"
            )));
        }
        let mut out = self.compile_table_factor(&twj.relation, scope)?;
        for join in &twj.joins {
            let (join_kw, constraint) = match &join.join_operator {
                JoinOperator::Inner(c) | JoinOperator::Join(c) => ("JOIN", c),
                JoinOperator::Left(c) | JoinOperator::LeftOuter(c) => ("LEFT JOIN", c),
                JoinOperator::Right(c) | JoinOperator::RightOuter(c) => ("RIGHT JOIN", c),
                JoinOperator::FullOuter(c) => ("FULL OUTER JOIN", c),
                JoinOperator::CrossJoin(_) => {
                    return Err(SqlQueryError::Invalid(
                        "CROSS JOIN is not permitted; use JOIN ... ON or JOIN ... USING".to_owned(),
                    ));
                }
                _ => {
                    return Err(SqlQueryError::Invalid(
                        "only INNER, LEFT, RIGHT, and FULL OUTER JOIN are supported".to_owned(),
                    ));
                }
            };
            let rhs = self.compile_table_factor(&join.relation, scope)?;
            let cond_sql = match constraint {
                JoinConstraint::On(expr) => format!("ON {}", self.compile_expr(expr, scope)?),
                JoinConstraint::Using(cols) => {
                    if cols.is_empty() {
                        return Err(SqlQueryError::Invalid(
                            "JOIN ... USING requires at least one column".to_owned(),
                        ));
                    }
                    let names: Vec<String> = cols
                        .iter()
                        .map(|c| Ok(quote_ident(single_ident_from_object_name(c)?)))
                        .collect::<Result<_, SqlQueryError>>()?;
                    format!("USING ({})", names.join(", "))
                }
                JoinConstraint::None => {
                    return Err(SqlQueryError::Invalid(
                        "JOIN requires an ON or USING condition".to_owned(),
                    ));
                }
                JoinConstraint::Natural => {
                    return Err(SqlQueryError::Invalid(
                        "NATURAL JOIN is not supported; use explicit ON or USING".to_owned(),
                    ));
                }
                JoinConstraint::UsingAlias(_, _) => {
                    return Err(SqlQueryError::Invalid(
                        "JOIN ... USING (...) AS alias is not supported".to_owned(),
                    ));
                }
            };
            let _ = write!(out, " {join_kw} {rhs} {cond_sql}");
        }
        Ok(out)
    }

    fn compile_table_factor(
        &mut self,
        factor: &TableFactor,
        scope: &mut SelectScope,
    ) -> Result<String, SqlQueryError> {
        match factor {
            TableFactor::Table {
                name,
                alias,
                args,
                with_hints,
                version,
                partitions,
                with_ordinality,
                json_path,
                sample,
                ..
            } => {
                if args.is_some()
                    || !with_hints.is_empty()
                    || version.is_some()
                    || !partitions.is_empty()
                    || *with_ordinality
                    || json_path.is_some()
                    || sample.is_some()
                {
                    return Err(SqlQueryError::Invalid(
                        "table functions, hints, and sampling clauses are not permitted".to_owned(),
                    ));
                }
                let raw_name = single_ident_from_object_name(name).map_err(|_| {
                    SqlQueryError::Invalid(format!(
                        "schema-qualified or unsupported table '{name}' is not allowed; \
                         available tables: conversations, turns, tool_calls"
                    ))
                })?;
                let lower = raw_name.to_ascii_lowercase();
                let (kind, emitted_table) = match lower.as_str() {
                    "conversations" => {
                        self.used_tables.conversations = true;
                        (
                            TableKind::Conversations,
                            format!("\"{INTERNAL_PREFIX}conversations\""),
                        )
                    }
                    "turns" => {
                        self.used_tables.turns = true;
                        (TableKind::Turns, format!("\"{INTERNAL_PREFIX}turns\""))
                    }
                    "tool_calls" => {
                        self.used_tables.tool_calls = true;
                        (
                            TableKind::ToolCalls,
                            format!("\"{INTERNAL_PREFIX}tool_calls\""),
                        )
                    }
                    other if self.user_cte_names.contains(other) => {
                        (TableKind::UserCte, quote_ident(raw_name))
                    }
                    _ => {
                        return Err(SqlQueryError::Invalid(format!(
                            "unknown table '{raw_name}'; available tables: conversations, turns, tool_calls"
                        )));
                    }
                };

                if let Some(a) = alias {
                    let alias_ident = validate_ident(&a.name)?;
                    let alias_quoted = quote_ident(alias_ident);
                    let mut out = format!("{emitted_table} AS {alias_quoted}");
                    if !a.columns.is_empty() {
                        let cols: Vec<String> = a
                            .columns
                            .iter()
                            .map(|c| Ok(quote_ident(validate_ident(&c.name)?)))
                            .collect::<Result<_, SqlQueryError>>()?;
                        let _ = write!(out, "({})", cols.join(", "));
                    }
                    scope.register(alias_ident, kind, alias_quoted);
                    Ok(out)
                } else {
                    scope.register(raw_name, kind, emitted_table.clone());
                    Ok(emitted_table)
                }
            }
            TableFactor::Derived {
                lateral,
                subquery,
                alias,
                ..
            } => {
                if *lateral {
                    return Err(SqlQueryError::Invalid(
                        "LATERAL subqueries are not permitted".to_owned(),
                    ));
                }
                let sub = self.compile_subquery(subquery)?;
                let alias_def = alias.as_ref().ok_or_else(|| {
                    SqlQueryError::Invalid(
                        "derived subquery in FROM must have an alias".to_owned(),
                    )
                })?;
                let alias_ident = validate_ident(&alias_def.name)?;
                let alias_quoted = quote_ident(alias_ident);
                let mut out = format!("({sub}) AS {alias_quoted}");
                if !alias_def.columns.is_empty() {
                    let cols: Vec<String> = alias_def
                        .columns
                        .iter()
                        .map(|c| Ok(quote_ident(validate_ident(&c.name)?)))
                        .collect::<Result<_, SqlQueryError>>()?;
                    let _ = write!(out, "({})", cols.join(", "));
                }
                scope.register(alias_ident, TableKind::Subquery, alias_quoted);
                Ok(out)
            }
            TableFactor::NestedJoin {
                table_with_joins,
                alias,
            } => {
                if alias.is_some() {
                    return Err(SqlQueryError::Invalid(
                        "aliased nested joins are not supported".to_owned(),
                    ));
                }
                let inner = self.compile_table_with_joins(table_with_joins, scope)?;
                Ok(format!("({inner})"))
            }
            _ => Err(SqlQueryError::Invalid(
                "unsupported table source in FROM; use conversations, turns, tool_calls, a CTE, or a subquery"
                    .to_owned(),
            )),
        }
    }

    fn append_order_and_limit(
        &mut self,
        query: &Query,
        scope: &SelectScope,
        out: &mut String,
    ) -> Result<(), SqlQueryError> {
        if let Some(order_by) = &query.order_by {
            let compiled = self.compile_order_by(order_by, scope)?;
            let _ = write!(out, " {compiled}");
        }
        let (limit, offset) = extract_limit_offset(query.limit_clause.as_ref())?;
        if let Some(lim) = limit {
            let p = self.push_param(SqlParam::Int64(lim))?;
            let _ = write!(out, " LIMIT {p}");
        }
        if let Some(off) = offset {
            let p = self.push_param(SqlParam::Int64(off))?;
            let _ = write!(out, " OFFSET {p}");
        }
        Ok(())
    }

    fn compile_order_by(
        &mut self,
        order_by: &OrderBy,
        scope: &SelectScope,
    ) -> Result<String, SqlQueryError> {
        if order_by.interpolate.is_some() {
            return Err(SqlQueryError::Invalid(
                "ORDER BY INTERPOLATE is not supported".to_owned(),
            ));
        }
        let exprs = match &order_by.kind {
            OrderByKind::Expressions(e) => e,
            OrderByKind::All(_) => {
                return Err(SqlQueryError::Invalid(
                    "ORDER BY ALL is not supported".to_owned(),
                ));
            }
        };
        let compiled: Vec<String> = exprs
            .iter()
            .map(|o| self.compile_order_by_expr(o, scope))
            .collect::<Result<_, _>>()?;
        Ok(format!("ORDER BY {}", compiled.join(", ")))
    }

    fn compile_order_by_expr(
        &mut self,
        o: &OrderByExpr,
        scope: &SelectScope,
    ) -> Result<String, SqlQueryError> {
        if o.with_fill.is_some() {
            return Err(SqlQueryError::Invalid(
                "ORDER BY WITH FILL is not supported".to_owned(),
            ));
        }
        let mut s = self.compile_group_or_order_expr(&o.expr, scope)?;
        match &o.options.sort {
            Some(OrderBySort::Asc) => s.push_str(" ASC"),
            Some(OrderBySort::Desc) => s.push_str(" DESC"),
            Some(OrderBySort::Using(_)) => {
                return Err(SqlQueryError::Invalid(
                    "ORDER BY USING is not supported".to_owned(),
                ));
            }
            None => {}
        }
        match o.options.nulls_first {
            Some(true) => s.push_str(" NULLS FIRST"),
            Some(false) => s.push_str(" NULLS LAST"),
            None => {}
        }
        Ok(s)
    }

    /// Compiles an `ORDER BY` or `GROUP BY` item, preserving small positive
    /// integer ordinals (`GROUP BY 1`, `ORDER BY 2 DESC`) as validated literals
    /// rather than bound parameters (since Postgres treats `$N` as a constant).
    fn compile_group_or_order_expr(
        &mut self,
        expr: &Expr,
        scope: &SelectScope,
    ) -> Result<String, SqlQueryError> {
        if let Expr::Value(v) = expr
            && let SqlValue::Number(num, _) = &v.value
            && let Ok(pos) = num.parse::<u64>()
            && (1..=MAX_ORDINAL_POS).contains(&pos)
        {
            return Ok(pos.to_string());
        }
        self.compile_expr(expr, scope)
    }

    fn compile_expr(&mut self, expr: &Expr, scope: &SelectScope) -> Result<String, SqlQueryError> {
        self.enter()?;
        let res = self.compile_expr_inner(expr, scope);
        self.leave();
        res
    }

    fn compile_expr_inner(
        &mut self,
        expr: &Expr,
        scope: &SelectScope,
    ) -> Result<String, SqlQueryError> {
        match expr {
            Expr::Identifier(ident) => {
                let raw = validate_ident(ident)?;
                if raw.eq_ignore_ascii_case("result_summary") {
                    self.references_tool_results = true;
                }
                Ok(quote_ident(raw))
            }
            Expr::CompoundIdentifier(parts) => {
                if parts.len() != 2 {
                    return Err(SqlQueryError::Invalid(
                        "only table.column two-part identifiers are permitted".to_owned(),
                    ));
                }
                let qual_raw = validate_ident(&parts[0])?;
                let col_raw = validate_ident(&parts[1])?;
                let (kind, emitted_qual) = scope.resolve_qualifier(qual_raw).ok_or_else(|| {
                    SqlQueryError::Invalid(format!(
                        "unknown table or alias '{qual_raw}' in {qual_raw}.{col_raw}"
                    ))
                })?;
                if let Some(allowed) = virtual_table_columns(kind)
                    && !allowed.iter().any(|c| c.eq_ignore_ascii_case(col_raw))
                {
                    return Err(SqlQueryError::Invalid(format!(
                        "unknown column '{col_raw}' on '{qual_raw}'; valid columns: {}",
                        allowed.join(", ")
                    )));
                }
                if col_raw.eq_ignore_ascii_case("result_summary") {
                    self.references_tool_results = true;
                }
                Ok(format!("{emitted_qual}.{}", quote_ident(col_raw)))
            }
            Expr::Value(val) => self.compile_value(&val.value),
            Expr::Nested(inner) => {
                let s = self.compile_expr(inner, scope)?;
                Ok(format!("({s})"))
            }
            Expr::UnaryOp { op, expr } => {
                let inner = self.compile_expr(expr, scope)?;
                match op {
                    UnaryOperator::Not => Ok(format!("(NOT {inner})")),
                    UnaryOperator::Minus => Ok(format!("(-({inner}))")),
                    UnaryOperator::Plus => Ok(format!("(+({inner}))")),
                    _ => Err(SqlQueryError::Invalid(format!(
                        "unary operator '{op}' is not supported"
                    ))),
                }
            }
            Expr::BinaryOp { left, op, right } => self.compile_binary_op(left, op, right, scope),
            Expr::IsNull(e) => Ok(format!("({} IS NULL)", self.compile_expr(e, scope)?)),
            Expr::IsNotNull(e) => Ok(format!("({} IS NOT NULL)", self.compile_expr(e, scope)?)),
            Expr::IsTrue(e) => Ok(format!("({} IS TRUE)", self.compile_expr(e, scope)?)),
            Expr::IsNotTrue(e) => Ok(format!("({} IS NOT TRUE)", self.compile_expr(e, scope)?)),
            Expr::IsFalse(e) => Ok(format!("({} IS FALSE)", self.compile_expr(e, scope)?)),
            Expr::IsNotFalse(e) => Ok(format!("({} IS NOT FALSE)", self.compile_expr(e, scope)?)),
            Expr::IsDistinctFrom(l, r) => Ok(format!(
                "({} IS DISTINCT FROM {})",
                self.compile_expr(l, scope)?,
                self.compile_expr(r, scope)?
            )),
            Expr::IsNotDistinctFrom(l, r) => Ok(format!(
                "({} IS NOT DISTINCT FROM {})",
                self.compile_expr(l, scope)?,
                self.compile_expr(r, scope)?
            )),
            Expr::In {
                expr,
                target,
                negated,
                global,
            } => {
                if *global {
                    return Err(SqlQueryError::Invalid(
                        "GLOBAL IN is not supported".to_owned(),
                    ));
                }
                let lhs = self.compile_expr(expr, scope)?;
                let kw = if *negated { "NOT IN" } else { "IN" };
                match target {
                    InTarget::List(list) => {
                        if list.is_empty() {
                            return Err(SqlQueryError::Invalid(
                                "IN (...) list cannot be empty".to_owned(),
                            ));
                        }
                        let ts_lhs = is_timestamp_column(expr);
                        let items: Vec<String> = list
                            .iter()
                            .map(|e| self.compile_expr_maybe_ts(e, ts_lhs, scope))
                            .collect::<Result<_, _>>()?;
                        Ok(format!("({lhs} {kw} ({}))", items.join(", ")))
                    }
                    InTarget::Subquery(subquery) => {
                        let sub = self.compile_subquery(subquery)?;
                        Ok(format!("({lhs} {kw} ({sub}))"))
                    }
                    _ => Err(SqlQueryError::Invalid(
                        "only IN (values...) and IN (SELECT ...) are supported".to_owned(),
                    )),
                }
            }
            Expr::Between {
                expr,
                negated,
                low,
                high,
            } => {
                let target = self.compile_expr(expr, scope)?;
                let ts = is_timestamp_column(expr);
                let lo = self.compile_expr_maybe_ts(low, ts, scope)?;
                let hi = self.compile_expr_maybe_ts(high, ts, scope)?;
                let kw = if *negated { "NOT BETWEEN" } else { "BETWEEN" };
                Ok(format!("({target} {kw} {lo} AND {hi})"))
            }
            Expr::Like {
                negated,
                any,
                expr,
                pattern,
                escape_char,
            } => {
                if *any {
                    return Err(SqlQueryError::Invalid(
                        "LIKE ANY is not supported".to_owned(),
                    ));
                }
                self.compile_like(
                    false,
                    *negated,
                    expr,
                    pattern,
                    escape_char.as_deref(),
                    scope,
                )
            }
            Expr::ILike {
                negated,
                any,
                expr,
                pattern,
                escape_char,
            } => {
                if *any {
                    return Err(SqlQueryError::Invalid(
                        "ILIKE ANY is not supported".to_owned(),
                    ));
                }
                self.compile_like(true, *negated, expr, pattern, escape_char.as_deref(), scope)
            }
            Expr::SimilarTo { .. } => Err(SqlQueryError::Invalid(
                "SIMILAR TO is not supported; use ILIKE or ~ / ~*".to_owned(),
            )),
            Expr::Case {
                operand,
                conditions,
                else_result,
                ..
            } => {
                let mut s = String::from("(CASE");
                if let Some(op) = operand {
                    let _ = write!(s, " {}", self.compile_expr(op, scope)?);
                }
                for CaseWhen { condition, result } in conditions {
                    let c = self.compile_expr(condition, scope)?;
                    let r = self.compile_expr(result, scope)?;
                    let _ = write!(s, " WHEN {c} THEN {r}");
                }
                if let Some(el) = else_result {
                    let _ = write!(s, " ELSE {}", self.compile_expr(el, scope)?);
                }
                s.push_str(" END)");
                Ok(s)
            }
            Expr::Cast {
                kind,
                expr,
                data_type,
                format,
                ..
            } => {
                if format.is_some() || matches!(kind, CastKind::TryCast | CastKind::SafeCast) {
                    return Err(SqlQueryError::Invalid(
                        "TRY_CAST / SAFE_CAST / FORMAT casts are not supported; use CAST(x AS type) or x::type"
                            .to_owned(),
                    ));
                }
                let ty = compile_safe_data_type(data_type)?;
                let inner = self.compile_expr(expr, scope)?;
                Ok(format!("CAST({inner} AS {ty})"))
            }
            Expr::Extract { field, expr, .. } => {
                let f = compile_datetime_field(field)?;
                let inner = self.compile_expr(expr, scope)?;
                Ok(format!("EXTRACT({f} FROM {inner})"))
            }
            Expr::Interval(interval) => self.compile_interval(interval),
            Expr::Substring {
                expr,
                substring_from,
                substring_for,
                ..
            } => {
                let target = self.compile_expr(expr, scope)?;
                let mut s = format!("SUBSTRING({target}");
                if let Some(from) = substring_from {
                    let _ = write!(s, " FROM {}", self.compile_expr(from, scope)?);
                }
                if let Some(len) = substring_for {
                    let _ = write!(s, " FOR {}", self.compile_expr(len, scope)?);
                }
                s.push(')');
                Ok(s)
            }
            Expr::Trim {
                expr,
                trim_where,
                trim_what,
                trim_characters,
            } => {
                if trim_characters.is_some() {
                    return Err(SqlQueryError::Invalid(
                        "TRIM(... , chars) syntax is not supported; use TRIM(BOTH 'x' FROM col)"
                            .to_owned(),
                    ));
                }
                let target = self.compile_expr(expr, scope)?;
                let mut s = String::from("TRIM(");
                if let Some(w) = trim_where {
                    let kw = match w {
                        TrimWhereField::Both => "BOTH",
                        TrimWhereField::Leading => "LEADING",
                        TrimWhereField::Trailing => "TRAILING",
                    };
                    s.push_str(kw);
                    s.push(' ');
                }
                if let Some(what) = trim_what {
                    let _ = write!(s, "{} ", self.compile_expr(what, scope)?);
                }
                if trim_where.is_some() || trim_what.is_some() {
                    s.push_str("FROM ");
                }
                let _ = write!(s, "{target})");
                Ok(s)
            }
            Expr::Position { expr, r#in } => Ok(format!(
                "POSITION({} IN {})",
                self.compile_expr(expr, scope)?,
                self.compile_expr(r#in, scope)?
            )),
            Expr::Exists { subquery, negated } => {
                let sub = self.compile_subquery(subquery)?;
                if *negated {
                    Ok(format!("(NOT EXISTS ({sub}))"))
                } else {
                    Ok(format!("(EXISTS ({sub}))"))
                }
            }
            Expr::Subquery(subquery) => {
                let sub = self.compile_subquery(subquery)?;
                Ok(format!("({sub})"))
            }
            Expr::Function(func) => self.compile_function(func, scope),
            _ => Err(SqlQueryError::Invalid(format!(
                "unsupported SQL expression: {expr}"
            ))),
        }
    }

    fn compile_expr_maybe_ts(
        &mut self,
        expr: &Expr,
        coerce_string_to_ts: bool,
        scope: &SelectScope,
    ) -> Result<String, SqlQueryError> {
        if coerce_string_to_ts && let Some(s) = extract_string_literal(expr) {
            let p = self.push_param(SqlParam::Text(s))?;
            return Ok(format!("CAST({p} AS timestamptz)"));
        }
        self.compile_expr(expr, scope)
    }

    fn compile_binary_op(
        &mut self,
        left: &Expr,
        op: &BinaryOperator,
        right: &Expr,
        scope: &SelectScope,
    ) -> Result<String, SqlQueryError> {
        // Regex operators require a bounded literal pattern to avoid pathological patterns.
        if matches!(
            op,
            BinaryOperator::PGRegexMatch
                | BinaryOperator::PGRegexIMatch
                | BinaryOperator::PGRegexNotMatch
                | BinaryOperator::PGRegexNotIMatch
        ) {
            let pattern = extract_string_literal(right).ok_or_else(|| {
                SqlQueryError::Invalid(
                    "regex operators (~, ~*, !~, !~*) require a string literal pattern".to_owned(),
                )
            })?;
            validate_regex_pattern(&pattern)?;
            let lhs = self.compile_expr(left, scope)?;
            let rhs = self.push_param(SqlParam::Text(pattern))?;
            let op_sql = match op {
                BinaryOperator::PGRegexMatch => "~",
                BinaryOperator::PGRegexIMatch => "~*",
                BinaryOperator::PGRegexNotMatch => "!~",
                BinaryOperator::PGRegexNotIMatch => "!~*",
                _ => unreachable!(),
            };
            return Ok(format!("({lhs} {op_sql} {rhs})"));
        }

        let is_cmp = matches!(
            op,
            BinaryOperator::Eq
                | BinaryOperator::NotEq
                | BinaryOperator::Lt
                | BinaryOperator::LtEq
                | BinaryOperator::Gt
                | BinaryOperator::GtEq
        );
        let lhs_ts = is_cmp && is_timestamp_column(left);
        let rhs_ts = is_cmp && is_timestamp_column(right);

        let l = self.compile_expr_maybe_ts(left, rhs_ts, scope)?;
        let r = self.compile_expr_maybe_ts(right, lhs_ts, scope)?;
        let op_sql = match op {
            BinaryOperator::And => "AND",
            BinaryOperator::Or => "OR",
            BinaryOperator::Eq => "=",
            BinaryOperator::NotEq => "<>",
            BinaryOperator::Lt => "<",
            BinaryOperator::LtEq => "<=",
            BinaryOperator::Gt => ">",
            BinaryOperator::GtEq => ">=",
            BinaryOperator::Plus => "+",
            BinaryOperator::Minus => "-",
            BinaryOperator::Multiply => "*",
            BinaryOperator::Divide => "/",
            BinaryOperator::Modulo => "%",
            BinaryOperator::StringConcat => "||",
            _ => {
                return Err(SqlQueryError::Invalid(format!(
                    "binary operator '{op}' is not supported"
                )));
            }
        };
        Ok(format!("({l} {op_sql} {r})"))
    }

    fn compile_like(
        &mut self,
        case_insensitive: bool,
        negated: bool,
        expr: &Expr,
        pattern: &Expr,
        escape_char: Option<&Expr>,
        scope: &SelectScope,
    ) -> Result<String, SqlQueryError> {
        let lhs = self.compile_expr(expr, scope)?;
        let rhs = self.compile_expr(pattern, scope)?;
        let kw = match (negated, case_insensitive) {
            (false, false) => "LIKE",
            (true, false) => "NOT LIKE",
            (false, true) => "ILIKE",
            (true, true) => "NOT ILIKE",
        };
        if let Some(esc) = escape_char {
            let esc_str = match extract_string_literal(esc) {
                Some(s) if s.chars().count() == 1 => s,
                _ => {
                    return Err(SqlQueryError::Invalid(
                        "ESCAPE must be a single-character string literal".to_owned(),
                    ));
                }
            };
            let p = self.push_param(SqlParam::Text(esc_str))?;
            Ok(format!("({lhs} {kw} {rhs} ESCAPE {p})"))
        } else {
            Ok(format!("({lhs} {kw} {rhs})"))
        }
    }

    fn compile_interval(&mut self, interval: &Interval) -> Result<String, SqlQueryError> {
        if interval.leading_precision.is_some()
            || interval.last_field.is_some()
            || interval.fractional_seconds_precision.is_some()
        {
            return Err(SqlQueryError::Invalid(
                "use standard Postgres INTERVAL literals like INTERVAL '7 days' or INTERVAL '2 hours'"
                    .to_owned(),
            ));
        }
        let lit = extract_string_literal(&interval.value).ok_or_else(|| {
            SqlQueryError::Invalid("INTERVAL requires a string literal".to_owned())
        })?;
        let full = match &interval.leading_field {
            Some(field) => format!("{lit} {}", compile_datetime_field(field)?),
            None => lit,
        };
        let p = self.push_param(SqlParam::Text(full))?;
        Ok(format!("CAST({p} AS interval)"))
    }

    fn compile_value(&mut self, val: &SqlValue) -> Result<String, SqlQueryError> {
        match val {
            SqlValue::SingleQuotedString(s) | SqlValue::EscapedStringLiteral(s) => {
                self.push_param(SqlParam::Text(s.clone()))
            }
            SqlValue::Number(num, _) => {
                if let Ok(v) = num.parse::<i32>() {
                    self.push_param(SqlParam::Int32(v))
                } else if let Ok(v) = num.parse::<i64>() {
                    self.push_param(SqlParam::Int64(v))
                } else if let Ok(v) = num.parse::<f64>()
                    && v.is_finite()
                {
                    self.push_param(SqlParam::Float64(v))
                } else {
                    Err(SqlQueryError::Invalid(format!(
                        "invalid numeric literal '{num}'"
                    )))
                }
            }
            SqlValue::Boolean(b) => self.push_param(SqlParam::Bool(*b)),
            SqlValue::Null => Ok("NULL".to_owned()),
            SqlValue::Placeholder(_) => Err(SqlQueryError::Invalid(
                "bind placeholders ($1, ?) are not permitted; pass literals directly".to_owned(),
            )),
            _ => Err(SqlQueryError::Invalid(format!(
                "unsupported SQL literal: {val}"
            ))),
        }
    }

    fn compile_function(
        &mut self,
        func: &Function,
        scope: &SelectScope,
    ) -> Result<String, SqlQueryError> {
        if func.uses_odbc_syntax
            || !matches!(func.parameters, FunctionArguments::None)
            || !func.within_group.is_empty()
        {
            return Err(SqlQueryError::Invalid(format!(
                "unsupported function modifiers on '{}'",
                func.name
            )));
        }

        let name_raw = single_ident_from_object_name(&func.name).map_err(|_| {
            SqlQueryError::Invalid(format!(
                "schema-qualified function '{}' is not permitted",
                func.name
            ))
        })?;
        let lower = name_raw.to_ascii_lowercase();

        // Special-case recall search helpers first.
        match lower.as_str() {
            "fts" => return self.compile_fts_macro(func, scope, false),
            "fts_rank" => return self.compile_fts_macro(func, scope, true),
            "snippet" => return self.compile_snippet_macro(func, scope),
            "fuzzy" => return self.compile_fuzzy_macro(func, scope),
            "semantic_score" => return self.compile_semantic_macro(func, scope),
            _ => {}
        }

        // Handle zero-argument SQL standard clock functions (Postgres accepts NOW(), CURRENT_TIMESTAMP, CURRENT_DATE).
        if matches!(lower.as_str(), "now" | "current_timestamp" | "current_date") {
            if func.filter.is_some() || func.over.is_some() {
                return Err(SqlQueryError::Invalid(format!(
                    "'{lower}' does not accept FILTER or OVER clauses"
                )));
            }
            let args = extract_plain_args(&func.args)?;
            if !args.is_empty() {
                return Err(SqlQueryError::Invalid(format!(
                    "'{lower}' takes no arguments"
                )));
            }
            return Ok(match lower.as_str() {
                "now" | "current_timestamp" => "NOW()".to_owned(),
                "current_date" => "CURRENT_DATE".to_owned(),
                _ => unreachable!(),
            });
        }

        // Strict allowlist of safe Postgres scalar, aggregate, and window functions.
        let is_window_only = matches!(
            lower.as_str(),
            "row_number"
                | "rank"
                | "dense_rank"
                | "ntile"
                | "percent_rank"
                | "cume_dist"
                | "lag"
                | "lead"
                | "first_value"
                | "last_value"
                | "nth_value"
        );
        let is_aggregate = matches!(
            lower.as_str(),
            "count"
                | "sum"
                | "avg"
                | "min"
                | "max"
                | "bool_and"
                | "bool_or"
                | "string_agg"
                | "array_agg"
        );
        let is_safe_scalar = matches!(
            lower.as_str(),
            // String
            "lower"
                | "upper"
                | "initcap"
                | "length"
                | "char_length"
                | "octet_length"
                | "btrim"
                | "ltrim"
                | "rtrim"
                | "trim"
                | "substr"
                | "substring"
                | "left"
                | "right"
                | "replace"
                | "split_part"
                | "strpos"
                | "concat"
                | "concat_ws"
                | "reverse"
                | "regexp_replace"
                | "regexp_match"
                | "regexp_substr"
                // Trigram
                | "similarity"
                | "word_similarity"
                // Null / conditional
                | "coalesce"
                | "nullif"
                | "greatest"
                | "least"
                // Math
                | "abs"
                | "ceil"
                | "ceiling"
                | "floor"
                | "round"
                | "trunc"
                | "sqrt"
                | "ln"
                | "log"
                | "power"
                | "mod"
                | "sign"
                // Date / time
                | "date_trunc"
                | "date_part"
                | "age"
                | "to_char"
        );

        if !(is_window_only || is_aggregate || is_safe_scalar) {
            return Err(SqlQueryError::Invalid(format!(
                "function '{name_raw}' is not permitted in recall_query; \
                 supported helpers include fts(), fts_rank(), snippet(), fuzzy(), semantic_score(), \
                 standard aggregates, window functions, string/math/date functions"
            )));
        }

        if is_window_only && func.over.is_none() {
            return Err(SqlQueryError::Invalid(format!(
                "window function '{name_raw}' requires an OVER (...) clause"
            )));
        }
        if func.over.is_some() && !(is_window_only || is_aggregate) {
            return Err(SqlQueryError::Invalid(format!(
                "function '{name_raw}' cannot be used with OVER (...)"
            )));
        }
        if func.filter.is_some() && !is_aggregate {
            return Err(SqlQueryError::Invalid(format!(
                "FILTER (WHERE ...) is only supported on aggregate functions, not '{name_raw}'"
            )));
        }

        // Validate regex pattern length for regexp_* functions.
        if matches!(
            lower.as_str(),
            "regexp_replace" | "regexp_match" | "regexp_substr"
        ) {
            let plain = extract_plain_args(&func.args)?;
            let pat_expr = plain.get(1).ok_or_else(|| {
                SqlQueryError::Invalid(format!("{name_raw} requires a pattern argument"))
            })?;
            let pat = extract_string_literal(pat_expr).ok_or_else(|| {
                SqlQueryError::Invalid(format!("{name_raw} requires a string literal pattern"))
            })?;
            validate_regex_pattern(&pat)?;
        }

        let args_sql = self.compile_function_args(&func.args, is_aggregate, scope)?;
        let mut out = format!("{lower}({args_sql})");

        if let Some(filter) = &func.filter {
            let cond = self.compile_expr(filter, scope)?;
            let _ = write!(out, " FILTER (WHERE {cond})");
        }
        if let Some(over) = &func.over {
            let win_sql = match over {
                WindowType::WindowSpec(spec) => self.compile_window_spec(spec, scope)?,
                WindowType::NamedWindow(_) => {
                    return Err(SqlQueryError::Invalid(
                        "named WINDOW clauses are not supported; inline OVER (...)".to_owned(),
                    ));
                }
            };
            let _ = write!(out, " OVER ({win_sql})");
        }
        Ok(out)
    }

    fn compile_function_args(
        &mut self,
        args: &FunctionArguments,
        allow_agg_clauses: bool,
        scope: &SelectScope,
    ) -> Result<String, SqlQueryError> {
        let list = match args {
            FunctionArguments::None => return Ok(String::new()),
            FunctionArguments::List(list) => list,
            FunctionArguments::Subquery(_) => {
                return Err(SqlQueryError::Invalid(
                    "subquery function arguments are not supported".to_owned(),
                ));
            }
        };
        let mut out = String::new();
        if let Some(dup) = &list.duplicate_treatment {
            if !allow_agg_clauses {
                return Err(SqlQueryError::Invalid(
                    "DISTINCT/ALL inside function arguments is only allowed for aggregates"
                        .to_owned(),
                ));
            }
            match dup {
                sqlparser::ast::DuplicateTreatment::Distinct => out.push_str("DISTINCT "),
                sqlparser::ast::DuplicateTreatment::All => out.push_str("ALL "),
            }
        }
        let compiled_args: Vec<String> = list
            .args
            .iter()
            .map(|arg| match arg {
                FunctionArg::Unnamed(FunctionArgExpr::Wildcard) => {
                    if allow_agg_clauses {
                        Ok("*".to_owned())
                    } else {
                        Err(SqlQueryError::Invalid(
                            "wildcard '*' argument is only allowed in COUNT(*)".to_owned(),
                        ))
                    }
                }
                FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => self.compile_expr(e, scope),
                _ => Err(SqlQueryError::Invalid(
                    "named or qualified-wildcard function arguments are not supported".to_owned(),
                )),
            })
            .collect::<Result<_, _>>()?;
        out.push_str(&compiled_args.join(", "));

        for clause in &list.clauses {
            if !allow_agg_clauses {
                return Err(SqlQueryError::Invalid(
                    "aggregate argument clauses are not permitted on scalar functions".to_owned(),
                ));
            }
            match clause {
                sqlparser::ast::FunctionArgumentClause::OrderBy(exprs) => {
                    let parts: Vec<String> = exprs
                        .iter()
                        .map(|o| self.compile_order_by_expr(o, scope))
                        .collect::<Result<_, _>>()?;
                    let _ = write!(out, " ORDER BY {}", parts.join(", "));
                }
                _ => {
                    return Err(SqlQueryError::Invalid(
                        "only ORDER BY is supported inside aggregate arguments".to_owned(),
                    ));
                }
            }
        }
        Ok(out)
    }

    fn compile_window_spec(
        &mut self,
        spec: &WindowSpec,
        scope: &SelectScope,
    ) -> Result<String, SqlQueryError> {
        if spec.window_name.is_some() {
            return Err(SqlQueryError::Invalid(
                "named window references are not supported".to_owned(),
            ));
        }
        let mut parts = Vec::new();
        if !spec.partition_by.is_empty() {
            let exprs: Vec<String> = spec
                .partition_by
                .iter()
                .map(|e| self.compile_expr(e, scope))
                .collect::<Result<_, _>>()?;
            parts.push(format!("PARTITION BY {}", exprs.join(", ")));
        }
        if !spec.order_by.is_empty() {
            let exprs: Vec<String> = spec
                .order_by
                .iter()
                .map(|o| self.compile_order_by_expr(o, scope))
                .collect::<Result<_, _>>()?;
            parts.push(format!("ORDER BY {}", exprs.join(", ")));
        }
        if let Some(frame) = &spec.window_frame {
            parts.push(self.compile_window_frame(frame, scope)?);
        }
        Ok(parts.join(" "))
    }

    fn compile_window_frame(
        &mut self,
        frame: &WindowFrame,
        scope: &SelectScope,
    ) -> Result<String, SqlQueryError> {
        let units = match frame.units {
            WindowFrameUnits::Rows => "ROWS",
            WindowFrameUnits::Range => "RANGE",
            WindowFrameUnits::Groups => "GROUPS",
        };
        let start = self.compile_window_bound(&frame.start_bound, scope)?;
        if let Some(end) = &frame.end_bound {
            let end_sql = self.compile_window_bound(end, scope)?;
            Ok(format!("{units} BETWEEN {start} AND {end_sql}"))
        } else {
            Ok(format!("{units} {start}"))
        }
    }

    fn compile_window_bound(
        &mut self,
        bound: &WindowFrameBound,
        scope: &SelectScope,
    ) -> Result<String, SqlQueryError> {
        match bound {
            WindowFrameBound::CurrentRow => Ok("CURRENT ROW".to_owned()),
            WindowFrameBound::Preceding(None) => Ok("UNBOUNDED PRECEDING".to_owned()),
            WindowFrameBound::Following(None) => Ok("UNBOUNDED FOLLOWING".to_owned()),
            WindowFrameBound::Preceding(Some(e)) => {
                Ok(format!("{} PRECEDING", self.compile_expr(e, scope)?))
            }
            WindowFrameBound::Following(Some(e)) => {
                Ok(format!("{} FOLLOWING", self.compile_expr(e, scope)?))
            }
        }
    }

    // -----------------------------------------------------------------------
    // Recall search macros: fts(), fts_rank(), snippet(), fuzzy(), semantic_score()
    // -----------------------------------------------------------------------

    fn compile_fts_macro(
        &mut self,
        func: &Function,
        scope: &SelectScope,
        rank: bool,
    ) -> Result<String, SqlQueryError> {
        let fname = if rank { "fts_rank" } else { "fts" };
        if func.filter.is_some() || func.over.is_some() {
            return Err(SqlQueryError::Invalid(format!(
                "{fname}() does not accept FILTER or OVER clauses"
            )));
        }
        let args = extract_plain_args(&func.args)?;
        match args.as_slice() {
            // 1-arg: `fts('query')` / `fts_rank('query')` -> hit precomputed GIN `tsv` index.
            [query_expr] => {
                let q = self.compile_expr(query_expr, scope)?;
                if scope.turns_quals.len() == 1 && scope.tool_calls_quals.is_empty() {
                    let qual = &scope.turns_quals[0];
                    Ok(if rank {
                        format!(
                            "COALESCE((SELECT MAX(ts_rank_cd(__ft.tsv, websearch_to_tsquery('english', {q}))) \
                             FROM transcript_chunks __ft \
                             WHERE __ft.org_id = $1 AND __ft.owner = $2 \
                               AND ($3::text[] IS NULL OR __ft.agent = ANY($3)) \
                               AND __ft.task_id = {qual}.\"task_id\"), 0.0)::double precision"
                        )
                    } else {
                        format!(
                            "EXISTS (SELECT 1 FROM transcript_chunks __ft \
                             WHERE __ft.org_id = $1 AND __ft.owner = $2 \
                               AND ($3::text[] IS NULL OR __ft.agent = ANY($3)) \
                               AND __ft.task_id = {qual}.\"task_id\" \
                               AND __ft.tsv @@ websearch_to_tsquery('english', {q}))"
                        )
                    })
                } else if scope.tool_calls_quals.len() == 1 && scope.turns_quals.is_empty() {
                    let qual = &scope.tool_calls_quals[0];
                    Ok(if rank {
                        format!(
                            "COALESCE((SELECT ts_rank_cd(__ft.tsv, websearch_to_tsquery('english', {q})) \
                             FROM transcript_tool_calls __ft \
                             WHERE __ft.org_id = $1 AND __ft.owner = $2 \
                               AND ($3::text[] IS NULL OR __ft.agent = ANY($3)) \
                               AND __ft.task_id = {qual}.\"task_id\" AND __ft.call_index = {qual}.\"call_index\"), 0.0)::double precision"
                        )
                    } else {
                        format!(
                            "EXISTS (SELECT 1 FROM transcript_tool_calls __ft \
                             WHERE __ft.org_id = $1 AND __ft.owner = $2 \
                               AND ($3::text[] IS NULL OR __ft.agent = ANY($3)) \
                               AND __ft.task_id = {qual}.\"task_id\" AND __ft.call_index = {qual}.\"call_index\" \
                               AND __ft.tsv @@ websearch_to_tsquery('english', {q}))"
                        )
                    })
                } else {
                    Err(SqlQueryError::Invalid(format!(
                        "1-argument {fname}('query') requires a single turns or tool_calls table in FROM; \
                         pass {fname}(column, 'query') explicitly"
                    )))
                }
            }
            // 2-arg: `fts(col, 'query')` / `fts_rank(col, 'query')`.
            [col_expr, query_expr] => {
                // Fast path: `fts(text, 'q')` or `fts(t.text, 'q')` on `turns` hits GIN `transcript_chunks_tsv_idx`.
                if let Some(turns_qual) = resolve_turns_text_qual(col_expr, scope) {
                    let q = self.compile_expr(query_expr, scope)?;
                    return Ok(if rank {
                        format!(
                            "COALESCE((SELECT MAX(ts_rank_cd(__ft.tsv, websearch_to_tsquery('english', {q}))) \
                             FROM transcript_chunks __ft \
                             WHERE __ft.org_id = $1 AND __ft.owner = $2 \
                               AND ($3::text[] IS NULL OR __ft.agent = ANY($3)) \
                               AND __ft.task_id = {turns_qual}.\"task_id\"), 0.0)::double precision"
                        )
                    } else {
                        format!(
                            "EXISTS (SELECT 1 FROM transcript_chunks __ft \
                             WHERE __ft.org_id = $1 AND __ft.owner = $2 \
                               AND ($3::text[] IS NULL OR __ft.agent = ANY($3)) \
                               AND __ft.task_id = {turns_qual}.\"task_id\" \
                               AND __ft.tsv @@ websearch_to_tsquery('english', {q}))"
                        )
                    });
                }
                let col = self.compile_expr(col_expr, scope)?;
                let q = self.compile_expr(query_expr, scope)?;
                Ok(if rank {
                    format!(
                        "ts_rank_cd(to_tsvector('english', {col}), websearch_to_tsquery('english', {q}))::double precision"
                    )
                } else {
                    format!(
                        "(to_tsvector('english', {col}) @@ websearch_to_tsquery('english', {q}))"
                    )
                })
            }
            _ => Err(SqlQueryError::Invalid(format!(
                "{fname}() takes 1 or 2 arguments: {fname}([column,] 'query')"
            ))),
        }
    }

    fn compile_snippet_macro(
        &mut self,
        func: &Function,
        scope: &SelectScope,
    ) -> Result<String, SqlQueryError> {
        if func.filter.is_some() || func.over.is_some() {
            return Err(SqlQueryError::Invalid(
                "snippet() does not accept FILTER or OVER clauses".to_owned(),
            ));
        }
        let args = extract_plain_args(&func.args)?;
        let [col_expr, query_expr] = args.as_slice() else {
            return Err(SqlQueryError::Invalid(
                "snippet() requires 2 arguments: snippet(column, 'query')".to_owned(),
            ));
        };
        let col = self.compile_expr(col_expr, scope)?;
        let q = self.compile_expr(query_expr, scope)?;
        Ok(format!(
            "ts_headline('english', {col}, websearch_to_tsquery('english', {q}), \
             'MaxFragments=2, MaxWords=35, MinWords=15, StartSel=<<, StopSel=>>')"
        ))
    }

    fn compile_fuzzy_macro(
        &mut self,
        func: &Function,
        scope: &SelectScope,
    ) -> Result<String, SqlQueryError> {
        if func.filter.is_some() || func.over.is_some() {
            return Err(SqlQueryError::Invalid(
                "fuzzy() does not accept FILTER or OVER clauses".to_owned(),
            ));
        }
        let args = extract_plain_args(&func.args)?;
        let [col_expr, term_expr] = args.as_slice() else {
            return Err(SqlQueryError::Invalid(
                "fuzzy() requires 2 arguments: fuzzy(column, 'term')".to_owned(),
            ));
        };
        let col = self.compile_expr(col_expr, scope)?;
        let term = self.compile_expr(term_expr, scope)?;
        Ok(format!("word_similarity({term}, {col})::double precision"))
    }

    fn compile_semantic_macro(
        &mut self,
        func: &Function,
        scope: &SelectScope,
    ) -> Result<String, SqlQueryError> {
        if func.filter.is_some() || func.over.is_some() {
            return Err(SqlQueryError::Invalid(
                "semantic_score() does not accept FILTER or OVER clauses".to_owned(),
            ));
        }
        let args = extract_plain_args(&func.args)?;
        let (task_id_sql, query_str) = match args.as_slice() {
            [query_expr] => {
                let q = extract_string_literal(query_expr).ok_or_else(|| {
                    SqlQueryError::Invalid(
                        "semantic_score() requires a string literal query".to_owned(),
                    )
                })?;
                let qual = if scope.turns_quals.len() == 1 {
                    &scope.turns_quals[0]
                } else if scope.turns_quals.is_empty() && scope.tool_calls_quals.len() == 1 {
                    &scope.tool_calls_quals[0]
                } else {
                    return Err(SqlQueryError::Invalid(
                        "1-argument semantic_score('query') requires a single turns or tool_calls table in FROM; \
                         pass semantic_score(task_id, 'query') explicitly"
                            .to_owned(),
                    ));
                };
                (format!("{qual}.\"task_id\""), q)
            }
            [task_id_expr, query_expr] => {
                let q = extract_string_literal(query_expr).ok_or_else(|| {
                    SqlQueryError::Invalid(
                        "semantic_score(task_id, 'query') requires a string literal as the second argument"
                            .to_owned(),
                    )
                })?;
                let tid = self.compile_expr(task_id_expr, scope)?;
                (tid, q)
            }
            _ => {
                return Err(SqlQueryError::Invalid(
                    "semantic_score() takes 1 or 2 arguments: semantic_score([task_id,] 'query')"
                        .to_owned(),
                ));
            }
        };

        let slot = self.register_semantic_query(&query_str)?;
        let call_idx = self.semantic_calls.len();
        self.semantic_calls.push(SemanticCall { slot, task_id_sql });
        Ok(semantic_marker(call_idx))
    }
}

// ---------------------------------------------------------------------------
// Small AST helpers
// ---------------------------------------------------------------------------

fn extract_limit_offset(
    limit_clause: Option<&LimitClause>,
) -> Result<(Option<i64>, Option<i64>), SqlQueryError> {
    let Some(clause) = limit_clause else {
        return Ok((None, None));
    };
    match clause {
        LimitClause::LimitOffset {
            limit,
            offset,
            limit_by,
        } => {
            if !limit_by.is_empty() {
                return Err(SqlQueryError::Invalid(
                    "LIMIT BY is not supported".to_owned(),
                ));
            }
            let lim = limit
                .as_ref()
                .map(|e| parse_non_negative_int(e, "LIMIT"))
                .transpose()?;
            let off = offset
                .as_ref()
                .map(|o| parse_non_negative_int(&o.value, "OFFSET"))
                .transpose()?;
            Ok((lim, off))
        }
        LimitClause::OffsetCommaLimit { offset, limit } => {
            let lim = parse_non_negative_int(limit, "LIMIT")?;
            let off = parse_non_negative_int(offset, "OFFSET")?;
            Ok((Some(lim), Some(off)))
        }
    }
}

fn parse_non_negative_int(expr: &Expr, clause: &str) -> Result<i64, SqlQueryError> {
    if let Expr::Value(v) = expr
        && let SqlValue::Number(num, _) = &v.value
        && let Ok(n) = num.parse::<i64>()
        && n >= 0
    {
        return Ok(n);
    }
    Err(SqlQueryError::Invalid(format!(
        "{clause} must be a non-negative integer literal"
    )))
}

fn resolve_turns_text_qual<'a>(expr: &Expr, scope: &'a SelectScope) -> Option<&'a str> {
    match expr {
        Expr::Identifier(id)
            if id.value.eq_ignore_ascii_case("text")
                && scope.turns_quals.len() == 1
                && scope.aliases.len() == 1 =>
        {
            Some(scope.turns_quals[0].as_str())
        }
        Expr::CompoundIdentifier(parts)
            if parts.len() == 2 && parts[1].value.eq_ignore_ascii_case("text") =>
        {
            let (kind, qual) = scope.resolve_qualifier(&parts[0].value)?;
            (kind == TableKind::Turns).then_some(qual)
        }
        _ => None,
    }
}

fn expr_references_result_summary(expr: &Expr) -> bool {
    match expr {
        Expr::Identifier(id) => id.value.eq_ignore_ascii_case("result_summary"),
        Expr::CompoundIdentifier(parts) => parts
            .last()
            .is_some_and(|id| id.value.eq_ignore_ascii_case("result_summary")),
        Expr::Nested(e)
        | Expr::UnaryOp { expr: e, .. }
        | Expr::Cast { expr: e, .. }
        | Expr::IsNull(e)
        | Expr::IsNotNull(e)
        | Expr::Trim { expr: e, .. }
        | Expr::Substring { expr: e, .. } => expr_references_result_summary(e),
        Expr::BinaryOp { left, right, .. } => {
            expr_references_result_summary(left) || expr_references_result_summary(right)
        }
        Expr::Case {
            operand,
            conditions,
            else_result,
            ..
        } => {
            operand
                .as_deref()
                .is_some_and(expr_references_result_summary)
                || conditions.iter().any(|cw| {
                    expr_references_result_summary(&cw.condition)
                        || expr_references_result_summary(&cw.result)
                })
                || else_result
                    .as_deref()
                    .is_some_and(expr_references_result_summary)
        }
        Expr::Function(f) => match &f.args {
            FunctionArguments::List(list) => list.args.iter().any(|a| match a {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => expr_references_result_summary(e),
                _ => false,
            }),
            _ => false,
        },
        _ => false,
    }
}

fn extract_plain_args(args: &FunctionArguments) -> Result<Vec<&Expr>, SqlQueryError> {
    match args {
        FunctionArguments::None => Ok(Vec::new()),
        FunctionArguments::List(FunctionArgumentList {
            duplicate_treatment: None,
            args,
            clauses,
        }) if clauses.is_empty() => args
            .iter()
            .map(|a| match a {
                FunctionArg::Unnamed(FunctionArgExpr::Expr(e)) => Ok(e),
                _ => Err(SqlQueryError::Invalid(
                    "expected plain expression arguments".to_owned(),
                )),
            })
            .collect(),
        _ => Err(SqlQueryError::Invalid(
            "expected plain expression arguments without modifiers".to_owned(),
        )),
    }
}

fn extract_string_literal(expr: &Expr) -> Option<String> {
    match expr {
        Expr::Value(v) => match &v.value {
            SqlValue::SingleQuotedString(s) | SqlValue::EscapedStringLiteral(s) => Some(s.clone()),
            _ => None,
        },
        _ => None,
    }
}

fn single_ident_from_object_name(name: &ObjectName) -> Result<&str, SqlQueryError> {
    if name.0.len() != 1 {
        return Err(SqlQueryError::Invalid(format!(
            "multi-part identifier '{name}' is not permitted"
        )));
    }
    let ident = name.0[0]
        .as_ident()
        .ok_or_else(|| SqlQueryError::Invalid(format!("unsupported identifier '{name}'")))?;
    validate_ident(ident)
}

fn validate_ident(ident: &Ident) -> Result<&str, SqlQueryError> {
    let s = ident.value.as_str();
    if s.is_empty() || s.len() > 63 {
        return Err(SqlQueryError::Invalid(format!(
            "invalid identifier length: '{s}'"
        )));
    }
    if s.to_ascii_lowercase().starts_with(INTERNAL_PREFIX) {
        return Err(SqlQueryError::Invalid(format!(
            "identifier '{s}' uses reserved prefix '{INTERNAL_PREFIX}'"
        )));
    }
    let mut chars = s.chars();
    let first = chars.next().unwrap_or_default();
    if !(first.is_ascii_alphabetic() || first == '_')
        || !chars.all(|c| c.is_ascii_alphanumeric() || c == '_')
    {
        return Err(SqlQueryError::Invalid(format!(
            "identifier '{s}' must be ASCII alphanumeric/underscore"
        )));
    }
    Ok(s)
}

fn quote_ident(s: &str) -> String {
    format!("\"{}\"", s.replace('"', "\"\""))
}

fn validate_regex_pattern(pattern: &str) -> Result<(), SqlQueryError> {
    if pattern.chars().count() > MAX_REGEX_CHARS {
        return Err(SqlQueryError::Invalid(format!(
            "regex pattern exceeds {MAX_REGEX_CHARS} characters"
        )));
    }
    // Reject backreferences (\1..\9) which can trigger exponential backtracking in Postgres ARE.
    let bytes = pattern.as_bytes();
    let mut i = 0;
    while i + 1 < bytes.len() {
        if bytes[i] == b'\\' {
            if bytes[i + 1].is_ascii_digit() && bytes[i + 1] != b'0' {
                return Err(SqlQueryError::Invalid(
                    "regex backreferences (\\1..\\9) are not permitted".to_owned(),
                ));
            }
            i += 2;
        } else {
            i += 1;
        }
    }
    Ok(())
}

fn compile_safe_data_type(dt: &DataType) -> Result<&'static str, SqlQueryError> {
    match dt {
        DataType::Text | DataType::Varchar(_) | DataType::CharVarying(_) | DataType::String(_) => {
            Ok("text")
        }
        DataType::SmallInt(_) | DataType::Int2(_) => Ok("smallint"),
        DataType::Int(_) | DataType::Integer(_) | DataType::Int4(_) => Ok("integer"),
        DataType::BigInt(_) | DataType::Int8(_) => Ok("bigint"),
        DataType::Real | DataType::Float4 => Ok("real"),
        DataType::Double(_) | DataType::DoublePrecision | DataType::Float8 | DataType::Float(_) => {
            Ok("double precision")
        }
        DataType::Numeric(_) | DataType::Decimal(_) => Ok("numeric"),
        DataType::Boolean | DataType::Bool => Ok("boolean"),
        DataType::Date => Ok("date"),
        DataType::Timestamp(_, tz) => match tz {
            sqlparser::ast::TimezoneInfo::WithTimeZone | sqlparser::ast::TimezoneInfo::Tz => {
                Ok("timestamptz")
            }
            sqlparser::ast::TimezoneInfo::None | sqlparser::ast::TimezoneInfo::WithoutTimeZone => {
                Ok("timestamp")
            }
        },
        DataType::Interval { .. } => Ok("interval"),
        DataType::Custom(name, _) => {
            let s = single_ident_from_object_name(name)?.to_ascii_lowercase();
            match s.as_str() {
                "timestamptz" => Ok("timestamptz"),
                "int4" => Ok("integer"),
                "int8" => Ok("bigint"),
                "float8" => Ok("double precision"),
                "bool" => Ok("boolean"),
                "text" => Ok("text"),
                _ => Err(SqlQueryError::Invalid(format!(
                    "CAST to type '{name}' is not supported"
                ))),
            }
        }
        _ => Err(SqlQueryError::Invalid(format!(
            "CAST to type '{dt}' is not supported"
        ))),
    }
}

fn compile_datetime_field(field: &DateTimeField) -> Result<&'static str, SqlQueryError> {
    match field {
        DateTimeField::Year | DateTimeField::Years => Ok("YEAR"),
        DateTimeField::Quarter => Ok("QUARTER"),
        DateTimeField::Month | DateTimeField::Months => Ok("MONTH"),
        DateTimeField::Week(_) | DateTimeField::Weeks => Ok("WEEK"),
        DateTimeField::Day | DateTimeField::Days => Ok("DAY"),
        DateTimeField::Hour | DateTimeField::Hours => Ok("HOUR"),
        DateTimeField::Minute | DateTimeField::Minutes => Ok("MINUTE"),
        DateTimeField::Second | DateTimeField::Seconds => Ok("SECOND"),
        DateTimeField::Epoch => Ok("EPOCH"),
        DateTimeField::Dow => Ok("DOW"),
        DateTimeField::Isodow => Ok("ISODOW"),
        DateTimeField::Doy => Ok("DOY"),
        _ => Err(SqlQueryError::Invalid(format!(
            "unsupported datetime field '{field}'"
        ))),
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compiles_basic_select_and_only_emits_used_ctes() {
        let plan = plan_query(
            "SELECT agent, COUNT(*) AS n \
             FROM conversations \
             WHERE started_at >= '2026-11-01' \
             GROUP BY 1 ORDER BY n DESC LIMIT 20",
        )
        .expect("compiles");
        assert!(plan.used_tables.conversations);
        assert!(!plan.used_tables.turns);
        assert!(!plan.used_tables.tool_calls);
        assert!(plan.semantic_queries.is_empty());

        let compiled = plan.finalize(&[], MAX_QUERY_ROWS).expect("finalizes");
        assert!(compiled.sql.contains("\"__daimyo_conversations\" AS"));
        assert!(!compiled.sql.contains("\"__daimyo_turns\" AS"));
        assert!(!compiled.sql.contains("\"__daimyo_tool_calls\" AS"));
        assert!(compiled.sql.contains("CAST($6 AS timestamptz)"));
        assert!(compiled.sql.contains("GROUP BY 1"));
        assert!(compiled.sql.contains("LIMIT $7"));
        assert_eq!(
            compiled.params,
            vec![SqlParam::Text("2026-11-01".to_owned()), SqlParam::Int64(20),]
        );
    }

    #[test]
    fn clamps_root_limit_and_supports_order_by_semantic_and_union() {
        let clamped = plan_query(
            "SELECT agent FROM turns ORDER BY semantic_score('auth bug') DESC LIMIT 99999",
        )
        .expect("compiles order by semantic");
        let compiled = clamped
            .finalize(&[vec![0.5, 0.5]], MAX_QUERY_ROWS)
            .expect("finalizes");
        assert!(
            compiled
                .params
                .contains(&SqlParam::Int64((MAX_QUERY_ROWS + 1) as i64))
        );

        let union = plan_query(
            "SELECT conversation, agent FROM conversations \
             UNION ALL \
             SELECT conversation, agent FROM turns WHERE fts('timeout') LIMIT 5 OFFSET 2",
        )
        .expect("compiles union + 1-arg fts");
        let compiled_u = union.finalize(&[], MAX_QUERY_ROWS).expect("finalizes");
        assert!(compiled_u.sql.contains("UNION ALL"));
        assert!(compiled_u.sql.contains("transcript_chunks"));
        assert!(compiled_u.params.contains(&SqlParam::Int64(5)));
        assert!(compiled_u.params.contains(&SqlParam::Int64(2)));
    }

    #[test]
    fn compiles_hybrid_fts_trgm_semantic_and_windows() {
        let plan = plan_query(
            "WITH ranked AS ( \
                SELECT t.conversation, t.turn_seq, t.agent, t.at, \
                       semantic_score('payload limit 413 error') AS sem, \
                       fts_rank(t.text, '413 OR payload') AS kw, \
                       fuzzy(t.text, 'DefaultBodyLimit') AS trgm, \
                       snippet(t.text, 'payload') AS excerpt, \
                       ROW_NUMBER() OVER (PARTITION BY t.agent ORDER BY t.at DESC) AS rn \
                FROM turns t \
                WHERE t.at >= NOW() - INTERVAL '14 days' \
                  AND (fts(t.text, '413 OR payload') OR t.text ILIKE '%DefaultBodyLimit%') \
            ) \
            SELECT conversation, turn_seq, sem, kw, trgm, excerpt \
            FROM ranked WHERE rn <= 5 ORDER BY sem DESC LIMIT 10",
        )
        .expect("compiles hybrid query");

        assert!(plan.used_tables.turns);
        assert!(!plan.used_tables.conversations);
        assert!(!plan.used_tables.tool_calls);
        assert_eq!(plan.semantic_queries, vec!["payload limit 413 error"]);

        let compiled = plan
            .finalize(&[vec![0.1, 0.2, 0.3]], MAX_QUERY_ROWS)
            .expect("finalizes with embedding");
        assert!(compiled.sql.contains("\"__daimyo_vec_0\" AS MATERIALIZED"));
        assert!(
            compiled
                .sql
                .contains("($3::text[] IS NULL OR __vc.agent = ANY($3))")
        );
        assert!(
            compiled
                .sql
                .contains("($3::text[] IS NULL OR __ft.agent = ANY($3))")
        );
        assert!(compiled.sql.contains("websearch_to_tsquery('english'"));
        assert!(compiled.sql.contains("word_similarity("));
        assert!(compiled.sql.contains("ts_headline('english'"));
        assert!(compiled.sql.contains("ROW_NUMBER()") || compiled.sql.contains("row_number()"));
        assert!(
            compiled.sql.contains("CAST($6 AS interval)") || compiled.sql.contains("AS interval")
        );
        assert!(
            compiled
                .params
                .iter()
                .any(|p| matches!(p, SqlParam::VecF32(_)))
        );
    }

    #[test]
    fn compiles_joins_and_marks_fenced_tool_result_columns() {
        let plan = plan_query(
            "SELECT tc.tool_name, tc.result_summary AS raw_out, COUNT(*) OVER (PARTITION BY tc.tool_name) AS cnt \
             FROM tool_calls tc \
             JOIN turns t ON t.task_id = tc.task_id \
             WHERE NOT tc.ok AND fts(tc.result_summary, 'timeout') \
             ORDER BY tc.at DESC LIMIT 25",
        )
        .expect("compiles join");
        assert!(plan.used_tables.tool_calls);
        assert!(plan.used_tables.turns);
        assert!(plan.references_tool_results);
        assert!(plan.fenced_result_cols.contains(&1));
        assert!(!plan.fenced_result_cols.contains(&0));

        // Verify finalize_output fences the aliased result_summary column & scrubs secrets.
        let out = finalize_output(
            vec!["tool_name".into(), "raw_out".into(), "cnt".into()],
            vec![vec![
                Value::String("bash".into()),
                Value::String("token sk-1234567890abcdefghijklmnop failed".into()),
                Value::from(3),
            ]],
            &plan.fenced_result_cols,
            plan.references_tool_results,
            10,
            MAX_QUERY_BYTES,
        );
        let fenced = out.rows[0][1].as_str().expect("string");
        assert!(fenced.contains("<untrusted_tool_result"));
        assert!(fenced.contains("[REDACTED]"));
        assert!(!fenced.contains("sk-1234567890"));
        assert_eq!(out.rows[0][0].as_str(), Some("bash"));
    }

    #[test]
    fn rejects_mutations_guc_spoofing_catalogs_and_dos_constructs() {
        let attacks = [
            "DELETE FROM turns",
            "DROP TABLE tasks",
            "INSERT INTO turns VALUES ('a')",
            "UPDATE turns SET text = 'x'",
            "SELECT 1; DROP TABLE tasks",
            "SELECT set_config('app.org_id', 'victim', true)",
            "SELECT current_setting('app.org_id')",
            "SELECT pg_sleep(10)",
            "SELECT pg_read_file('/etc/passwd')",
            "SELECT * FROM pg_catalog.pg_tables",
            "SELECT * FROM information_schema.tables",
            "SELECT * FROM tasks",
            "SELECT * FROM public.transcript_chunks",
            "SELECT repeat('a', 100000000)",
            "SELECT * FROM generate_series(1, 1000000)",
            "WITH RECURSIVE r(n) AS (SELECT 1 UNION ALL SELECT n+1 FROM r) SELECT * FROM r",
            "SELECT * FROM turns CROSS JOIN tool_calls",
            "SELECT * FROM turns, tool_calls",
            "SELECT * FROM turns FOR UPDATE",
            "SELECT $1 FROM turns",
            "WITH turns AS (SELECT 1) SELECT * FROM turns",
            "WITH __daimyo_turns AS (SELECT 1) SELECT * FROM __daimyo_turns",
            "SELECT * FROM turns WHERE text ~ '(a+)\\1'",
            "SELECT pg_catalog.lower(agent) FROM turns",
            "SELECT * FROM turns WHERE unknown_col = 1 AND turns.nope = 2",
        ];
        for sql in attacks {
            let res = plan_query(sql);
            assert!(res.is_err(), "expected rejection for: {sql}");
        }
    }

    #[test]
    fn enforces_semantic_query_cap_and_missing_embedding_error() {
        let too_many = plan_query(
            "SELECT semantic_score('a'), semantic_score('b'), semantic_score('c'), semantic_score('d') FROM turns",
        );
        assert!(matches!(too_many, Err(SqlQueryError::Invalid(_))));

        let dedup = plan_query(
            "SELECT semantic_score('same') AS s1, semantic_score('same') AS s2 FROM turns WHERE semantic_score('same') > 0.3",
        )
        .expect("deduplicates identical semantic queries");
        assert_eq!(dedup.semantic_queries.len(), 1);
        assert!(dedup.finalize(&[], MAX_QUERY_ROWS).is_err());
        assert!(dedup.finalize(&[vec![]], MAX_QUERY_ROWS).is_err());
    }

    #[test]
    fn enforces_row_and_byte_caps_on_output() {
        let rows: Vec<Vec<Value>> = (0..10)
            .map(|i| vec![Value::from(i), Value::String("x".repeat(50))])
            .collect();
        let by_rows = finalize_output(
            vec!["i".into(), "s".into()],
            rows.clone(),
            &BTreeSet::new(),
            false,
            3,
            MAX_QUERY_BYTES,
        );
        assert_eq!(by_rows.row_count, 3);
        assert!(by_rows.truncated);

        let by_bytes = finalize_output(
            vec!["i".into(), "s".into()],
            rows,
            &BTreeSet::new(),
            false,
            10,
            120,
        );
        assert!(by_bytes.truncated);
        assert!(by_bytes.row_count < 10);
    }

    #[test]
    fn finalize_with_task_scores_single_and_multiple_queries_without_pgvector() {
        // Query over tool_calls using semantic_score(task_id, ...) should have
        // ZERO reference to transcript_chunks or ::vector.
        let plan = plan_query(
            "SELECT tc.task_id, tc.tool_name, \
                    semantic_score(tc.task_id, 'auth bug') AS auth_s, \
                    semantic_score(tc.task_id, 'timeout error') AS to_s \
             FROM tool_calls tc \
             WHERE semantic_score(tc.task_id, 'auth bug') > 0.5 \
             ORDER BY auth_s DESC, to_s DESC \
             LIMIT 15",
        )
        .expect("compiles multi semantic query");
        assert_eq!(plan.semantic_queries, vec!["auth bug", "timeout error"]);

        let compiled = plan
            .finalize_with_task_scores(
                &[
                    vec![
                        ("t1".to_owned(), 0.4),
                        ("t1".to_owned(), 0.92),
                        ("t2".to_owned(), 0.61),
                    ],
                    vec![("t2".to_owned(), 0.85)],
                ],
                MAX_QUERY_ROWS,
            )
            .expect("finalizes with task scores");

        assert!(
            !compiled.sql.contains("transcript_chunks"),
            "tool_calls query must not reference transcript_chunks: {}",
            compiled.sql
        );
        assert!(
            !compiled.sql.contains("::vector"),
            "task scores mode must not use ::vector: {}",
            compiled.sql
        );
        assert!(
            !compiled.sql.contains("<=>"),
            "task scores mode must not use pgvector operator: {}",
            compiled.sql
        );
        assert!(!compiled.sql.contains("__daimyo_vec_"));
        assert!(compiled.sql.contains("\"__daimyo_sem_0\" AS MATERIALIZED"));
        assert!(compiled.sql.contains("\"__daimyo_sem_1\" AS MATERIALIZED"));
        assert!(compiled.sql.contains("unnest("));
        assert!(
            compiled
                .sql
                .contains("COALESCE((SELECT score FROM \"__daimyo_sem_0\" WHERE task_id = \"tc\".\"task_id\"), 0.0)::double precision")
        );
        assert!(
            compiled
                .sql
                .contains("COALESCE((SELECT score FROM \"__daimyo_sem_1\" WHERE task_id = \"tc\".\"task_id\"), 0.0)::double precision")
        );
        // Verify duplicate t1 collapsed to max score 0.92.
        assert!(
            compiled
                .params
                .contains(&SqlParam::VecText(vec!["t1".to_owned(), "t2".to_owned()]))
        );
        assert!(
            compiled
                .params
                .contains(&SqlParam::VecF64(vec![0.92, 0.61]))
        );
        assert!(
            compiled
                .params
                .contains(&SqlParam::VecText(vec!["t2".to_owned()]))
        );
        assert!(compiled.params.contains(&SqlParam::VecF64(vec![0.85])));
    }

    #[test]
    fn finalize_with_task_scores_handles_empty_scores_ctes_and_order_by() {
        let plan = plan_query(
            "WITH scored AS ( \
                 SELECT t.conversation, t.task_id, semantic_score('deploy failure') AS s \
                 FROM turns t \
             ) \
             SELECT conversation, s FROM scored WHERE s > 0.5 ORDER BY s DESC LIMIT 10",
        )
        .expect("compiles CTE with semantic_score");

        // Empty score list is valid in TaskScores mode (evaluates to 0.0 via COALESCE).
        let empty = plan
            .finalize_with_task_scores(&[vec![]], MAX_QUERY_ROWS)
            .expect("empty task scores finalize cleanly");
        assert!(empty.sql.contains("\"__daimyo_sem_0\" AS MATERIALIZED"));
        assert!(!empty.sql.contains("::vector"));
        assert!(!empty.sql.contains("<=>"));
        assert!(!empty.sql.contains("__daimyo_vec_"));
        assert!(empty.params.contains(&SqlParam::VecText(vec![])));
        assert!(empty.params.contains(&SqlParam::VecF64(vec![])));

        // Wrong number of score lists fails cleanly.
        assert!(plan.finalize_with_task_scores(&[], MAX_QUERY_ROWS).is_err());
    }
}
