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

impl StoreError {
    /// Builds an [`StoreError::InvalidId`] for `entity` and `id`.
    pub fn invalid_id(entity: &'static str, id: String, source: IdError) -> Self {
        Self::InvalidId { entity, id, source }
    }
}

/// The store's result alias.
pub type Result<T, E = StoreError> = std::result::Result<T, E>;
