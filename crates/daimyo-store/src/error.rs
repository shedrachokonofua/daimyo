//! Errors returned by the store.

use daimyo_types::ids::IdError;

/// Every failure the store can report.
#[derive(Debug, thiserror::Error)]
pub enum StoreError {
    /// A query or connection failed.
    #[error("database error: {0}")]
    Sql(#[from] sqlx::Error),
    /// Replacing U+0000 in a `jsonb` object's keys made two of them equal.
    /// The message names neither: they are stored content.
    #[error("replacing NUL characters made two object keys collide")]
    JsonbKeyCollision,
    /// A migration failed.
    #[error("migration error: {0}")]
    Migrate(#[from] sqlx::migrate::MigrateError),
    /// A conditional update matched no row because the state moved on.
    #[error("task is no longer in the expected state")]
    StaleState,
    /// The requested row does not exist.
    #[error("{entity} {id} not found")]
    NotFound {
        /// Entity family, e.g. `task`.
        entity: &'static str,
        /// Identifier that was looked up.
        id: String,
    },
    /// A text column held a value outside the domain type's domain.
    #[error("invalid {entity} value {value:?}")]
    InvalidValue {
        /// Entity family, e.g. `task state`.
        entity: &'static str,
        /// The offending value.
        value: String,
    },
    /// An identifier read from the database did not parse.
    #[error("invalid {entity} id {id:?}: {source}")]
    InvalidId {
        /// Entity family, e.g. `task`.
        entity: &'static str,
        /// Identifier that failed to parse.
        id: String,
        /// Why it failed.
        source: IdError,
    },
    /// A spec schedule and a standalone resource claim the same name.
    #[error("schedule {name} is already used by the other source")]
    ScheduleConflict {
        /// The colliding schedule name.
        name: String,
    },
}

/// A deterministic data error that fails identically on every retry with the
/// same input. Carries no database message, detail, context, or content.
#[derive(Clone, Debug, PartialEq, Eq)]
pub enum DataError {
    /// A PostgreSQL data exception (SQLSTATE class `22`).
    SqlState(String),
    /// Replacing U+0000 in a `jsonb` object's keys made two of them equal.
    JsonbKeyCollision,
}

impl DataError {
    /// Fixed, content-free text suitable for failure records, events, and logs.
    pub fn safe_message(&self) -> String {
        match self {
            Self::SqlState(code) => {
                format!("the database rejected session data (SQLSTATE {code})")
            }
            Self::JsonbKeyCollision => {
                "replacing NUL characters made two object keys collide".to_owned()
            }
        }
    }

    /// The sanitized SQLSTATE code when this is a class `22` data exception.
    pub fn sqlstate(&self) -> Option<&str> {
        match self {
            Self::SqlState(code) => Some(code.as_str()),
            Self::JsonbKeyCollision => None,
        }
    }
}

impl std::fmt::Display for DataError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str(&self.safe_message())
    }
}

impl StoreError {
    /// Builds an [`StoreError::InvalidId`] for `entity` and `id`.
    pub fn invalid_id(entity: &'static str, id: String, source: IdError) -> Self {
        Self::InvalidId { entity, id, source }
    }

    /// Returns a typed [`DataError`] if this error is a PostgreSQL class `22`
    /// data exception or [`StoreError::JsonbKeyCollision`].
    ///
    /// Classifies only by error variant and SQLSTATE code, never by message text.
    pub fn data_error(&self) -> Option<DataError> {
        match self {
            Self::Sql(sqlx::Error::Database(err)) => {
                let code = err.code()?;
                if code.starts_with("22") {
                    let clean: String = code
                        .chars()
                        .filter(|c| c.is_ascii_alphanumeric())
                        .take(10)
                        .collect();
                    Some(DataError::SqlState(clean))
                } else {
                    None
                }
            }
            Self::JsonbKeyCollision => Some(DataError::JsonbKeyCollision),
            _ => None,
        }
    }

    /// Whether this error is a deterministic data error (SQLSTATE class `22`
    /// or [`StoreError::JsonbKeyCollision`]).
    pub fn is_data_exception(&self) -> bool {
        self.data_error().is_some()
    }
}

/// The store's result alias.
pub type Result<T, E = StoreError> = std::result::Result<T, E>;

#[cfg(test)]
mod tests {
    use super::{DataError, StoreError};

    #[test]
    fn classifies_jsonb_key_collision_with_fixed_message_without_code() {
        let err = StoreError::JsonbKeyCollision;
        let data = err.data_error().expect("key collision is a data error");
        assert_eq!(data, DataError::JsonbKeyCollision);
        assert!(err.is_data_exception());
        assert_eq!(data.sqlstate(), None);
        assert_eq!(
            data.safe_message(),
            "replacing NUL characters made two object keys collide"
        );
    }

    #[test]
    fn non_database_store_errors_are_not_data_errors() {
        for err in [
            StoreError::StaleState,
            StoreError::NotFound {
                entity: "task",
                id: "t1".to_owned(),
            },
            StoreError::Sql(sqlx::Error::PoolTimedOut),
            StoreError::Sql(sqlx::Error::RowNotFound),
        ] {
            assert!(!err.is_data_exception(), "unexpectedly classified {err:?}");
            assert!(err.data_error().is_none());
        }
    }
}
