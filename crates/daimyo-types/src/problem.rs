//! RFC 9457 problem details with the status and type mapping of §16.

use std::fmt;

use serde::{Deserialize, Serialize};
use serde_json::{Map, Value};

/// The base URI every problem `type` is built from (§16).
pub const PROBLEM_TYPE_BASE: &str = "https://daimyo.home.shdr.ch/errors/";

/// The problem kinds Daimyo can return (§16).
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub enum ProblemKind {
    /// 401: the request carries no valid bearer token.
    Unauthenticated,
    /// 403: Cedar denied the action.
    PolicyDenied,
    /// 404: no such resource.
    NotFound,
    /// 422: the input failed schema validation.
    InvalidInput,
    /// 400: a sandbox create named an image its class does not allow: a
    /// repository class without an image, an image from another repository,
    /// an image that is not a `<repository>@sha256:<64 hex>` digest, or any
    /// image for a fixed-image class (§10.1).
    ImageNotAllowed,
    /// 413: the request body is larger than the route's cap.
    PayloadTooLarge,
    /// 422: the `Idempotency-Key` was already used by this principal for a
    /// different request (another target, body or deadline).
    IdempotencyKeyReused,
    /// 409: the resolved revision is not ready.
    RevisionNotReady,
    /// 409: the resource is in a conflicting state.
    Conflict,
    /// 412: an optimistic-concurrency or period precondition failed.
    PreconditionFailed,
    /// 410: the referenced cursor or resource is no longer retained.
    Gone,
    /// 429: a quota was exceeded.
    ///
    /// The `limit` extension member says which quota fired: the numeric
    /// concurrent-task cap (with `scope` set to `org`, `project` or `agent`),
    /// or the string `"sessions"` for the concurrent-hot-session cap
    /// (§11a.5, `Org.spec.quotas.concurrentSessions`).
    QuotaExceeded,
    /// 402: the budget remainder is too small.
    BudgetExceeded,
    /// 503: Daimyo cannot serve the request right now.
    Unavailable,
    /// 500: the server failed while handling the request (a handler panic).
    Internal,
}

impl ProblemKind {
    /// The URL slug of this kind, as used in the `type` URI.
    pub fn slug(self) -> &'static str {
        match self {
            ProblemKind::Unauthenticated => "unauthenticated",
            ProblemKind::PolicyDenied => "policy-denied",
            ProblemKind::NotFound => "not-found",
            ProblemKind::InvalidInput => "invalid-input",
            ProblemKind::ImageNotAllowed => "image-not-allowed",
            ProblemKind::PayloadTooLarge => "payload-too-large",
            ProblemKind::IdempotencyKeyReused => "idempotency-key-reused",
            ProblemKind::RevisionNotReady => "revision-not-ready",
            ProblemKind::Conflict => "conflict",
            ProblemKind::PreconditionFailed => "precondition-failed",
            ProblemKind::Gone => "gone",
            ProblemKind::QuotaExceeded => "quota-exceeded",
            ProblemKind::BudgetExceeded => "budget-exceeded",
            ProblemKind::Unavailable => "unavailable",
            ProblemKind::Internal => "internal",
        }
    }

    /// The HTTP status code for this kind (§16).
    pub fn status(self) -> u16 {
        match self {
            ProblemKind::Unauthenticated => 401,
            ProblemKind::PolicyDenied => 403,
            ProblemKind::NotFound => 404,
            ProblemKind::InvalidInput | ProblemKind::IdempotencyKeyReused => 422,
            ProblemKind::ImageNotAllowed => 400,
            ProblemKind::PayloadTooLarge => 413,
            ProblemKind::RevisionNotReady | ProblemKind::Conflict => 409,
            ProblemKind::Gone => 410,
            ProblemKind::PreconditionFailed => 412,
            ProblemKind::QuotaExceeded => 429,
            ProblemKind::BudgetExceeded => 402,
            ProblemKind::Unavailable => 503,
            ProblemKind::Internal => 500,
        }
    }

    /// The default human-readable title for this kind.
    pub fn title(self) -> &'static str {
        match self {
            ProblemKind::Unauthenticated => "Unauthenticated",
            ProblemKind::PolicyDenied => "Policy denied",
            ProblemKind::NotFound => "Not found",
            ProblemKind::InvalidInput => "Invalid input",
            ProblemKind::ImageNotAllowed => "Image not allowed",
            ProblemKind::PayloadTooLarge => "Payload too large",
            ProblemKind::IdempotencyKeyReused => "Idempotency key reused",
            ProblemKind::RevisionNotReady => "Revision not ready",
            ProblemKind::Conflict => "Conflict",
            ProblemKind::PreconditionFailed => "Precondition failed",
            ProblemKind::Gone => "Gone",
            ProblemKind::QuotaExceeded => "Quota exceeded",
            ProblemKind::BudgetExceeded => "Budget exceeded",
            ProblemKind::Unavailable => "Unavailable",
            ProblemKind::Internal => "Internal error",
        }
    }
}

impl fmt::Display for ProblemKind {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        f.write_str(self.slug())
    }
}

/// An RFC 9457 problem document.
#[derive(Clone, Debug, PartialEq, Serialize, Deserialize)]
pub struct Problem {
    /// The kind, which fixes `status` and `type`.
    pub kind: ProblemKind,
    /// Short human-readable summary.
    pub title: String,
    /// Human-readable explanation of this occurrence.
    pub detail: Option<String>,
    /// Kind-specific extension members (`errors`, `policies`, `limit`, …).
    pub extra: Map<String, Value>,
}

impl Problem {
    /// Builds a problem with the kind's default title.
    pub fn new(kind: ProblemKind) -> Self {
        Self {
            kind,
            title: kind.title().to_owned(),
            detail: None,
            extra: Map::new(),
        }
    }

    /// Sets the human-readable detail.
    pub fn with_detail(mut self, detail: impl Into<String>) -> Self {
        self.detail = Some(detail.into());
        self
    }

    /// Adds one extension member.
    pub fn with_extra(mut self, key: &str, value: Value) -> Self {
        self.extra.insert(key.to_owned(), value);
        self
    }

    /// Adds several extension members from an iterator of pairs.
    pub fn with_extras<I, K>(mut self, extras: I) -> Self
    where
        I: IntoIterator<Item = (K, Value)>,
        K: Into<String>,
    {
        for (key, value) in extras {
            self.extra.insert(key.into(), value);
        }
        self
    }

    /// The HTTP status code for this problem (§16).
    pub fn status(&self) -> u16 {
        self.kind.status()
    }

    /// The problem type URI for this problem (§16).
    pub fn type_uri(&self) -> String {
        format!("{PROBLEM_TYPE_BASE}{}", self.kind.slug())
    }

    /// The problem as a JSON object.
    pub fn to_json(&self) -> Value {
        let mut out = Map::new();
        out.insert("type".to_owned(), Value::String(self.type_uri()));
        out.insert("title".to_owned(), Value::String(self.title.clone()));
        out.insert("status".to_owned(), Value::Number(self.status().into()));
        if let Some(detail) = &self.detail {
            out.insert("detail".to_owned(), Value::String(detail.clone()));
        }
        for (key, value) in &self.extra {
            out.insert(key.clone(), value.clone());
        }
        Value::Object(out)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use serde_json::json;

    #[test]
    fn every_kind_maps_to_its_status_and_type() {
        let expected: &[(ProblemKind, u16, &str)] = &[
            (ProblemKind::Unauthenticated, 401, "unauthenticated"),
            (ProblemKind::PolicyDenied, 403, "policy-denied"),
            (ProblemKind::NotFound, 404, "not-found"),
            (ProblemKind::InvalidInput, 422, "invalid-input"),
            (ProblemKind::PayloadTooLarge, 413, "payload-too-large"),
            (
                ProblemKind::IdempotencyKeyReused,
                422,
                "idempotency-key-reused",
            ),
            (ProblemKind::RevisionNotReady, 409, "revision-not-ready"),
            (ProblemKind::Conflict, 409, "conflict"),
            (ProblemKind::QuotaExceeded, 429, "quota-exceeded"),
            (ProblemKind::BudgetExceeded, 402, "budget-exceeded"),
            (ProblemKind::Unavailable, 503, "unavailable"),
            (ProblemKind::Internal, 500, "internal"),
        ];
        for (kind, status, slug) in expected {
            assert_eq!(kind.status(), *status);
            assert_eq!(kind.slug(), *slug);
            assert_eq!(
                Problem::new(*kind).type_uri(),
                format!("https://daimyo.home.shdr.ch/errors/{slug}")
            );
        }
    }

    #[test]
    fn to_json_carries_extras() {
        let problem = Problem::new(ProblemKind::InvalidInput)
            .with_detail("input failed schema validation")
            .with_extra("errors", json!([{"path": "/name"}]));
        let json = problem.to_json();
        assert_eq!(
            json["type"],
            "https://daimyo.home.shdr.ch/errors/invalid-input"
        );
        assert_eq!(json["status"], 422);
        assert_eq!(json["title"], "Invalid input");
        assert_eq!(json["detail"], "input failed schema validation");
        assert_eq!(json["errors"][0]["path"], "/name");
    }
}
