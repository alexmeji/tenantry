//! Error type.

use tenantry::TenancyError;

/// Errors returned by `tenantry-sqlx`.
#[derive(Debug, thiserror::Error)]
#[non_exhaustive]
pub enum Error {
    /// No tenant in scope, or the tenant context lacks what this operation needs.
    #[error(transparent)]
    Tenancy(#[from] TenancyError),

    /// The global connection budget stayed full for the whole acquire timeout: every pool is in
    /// use. This is back-pressure, not a bug; retry later or raise the budget.
    #[error("connection budget exhausted: every tenant pool is in use")]
    Exhausted,

    /// The tenant already held its maximum number of connections on a shared pool
    /// (`max_connections_per_tenant`) for the whole acquire timeout. Back-pressure on one tenant,
    /// so the others keep their share of the pool.
    #[error("the tenant is using all the connections it may hold")]
    TenantBusy,

    /// A database, schema, file or prefix name is not safe to use.
    #[error(transparent)]
    InvalidName(#[from] tenantry::database::InvalidName),

    /// The tenant's database is being dropped; new connections are refused.
    #[error("the tenant database is being dropped")]
    Draining,

    /// The tenant's pool stayed in use for the whole drain timeout, so it couldn't be closed.
    #[error("the tenant database is still in use")]
    Busy,

    /// The database or schema to create already exists.
    #[error("`{0}` already exists")]
    AlreadyExists(String),

    /// The tenant's schema doesn't exist (schema-per-tenant mode). Provision the tenant first.
    #[error("schema `{0}` does not exist")]
    SchemaMissing(String),

    /// The connection budget, times the number of replicas, exceeds what the server allows.
    #[error(
        "connection budget too large: {required} connections needed, the server allows {available}"
    )]
    BudgetTooLarge {
        /// Connections needed in the worst case.
        required: u32,
        /// Connections the server accepts from non-superusers.
        available: u32,
    },

    /// The role used for row-level tenancy ignores Row-Level Security (a superuser or a role with
    /// `BYPASSRLS`), so every tenant would see every row.
    #[error("the database role bypasses row-level security; connect as a role without BYPASSRLS")]
    RlsBypass,

    /// `acquire` was called on a shared pool configured for a transaction-mode pooler (such as
    /// PgBouncer with `pool_mode = transaction`). There, a setting on a bare connection can reach
    /// another tenant's statements; use `begin`, whose setting is scoped to the transaction.
    #[error("behind a transaction-mode pooler, tenant work must run in a transaction: use begin()")]
    TransactionRequired,

    /// The operation doesn't apply to this isolation strategy.
    #[error("not supported with {0} isolation")]
    Unsupported(&'static str),

    /// A configuration value is invalid.
    #[error("invalid configuration: {0}")]
    Config(&'static str),

    /// A connection is open to a different database than the tenant's. This should never happen;
    /// it means a misconfiguration (a proxy or connection string pointing elsewhere).
    #[error("connected to database `{actual}`, expected `{expected}`")]
    WrongDatabase {
        /// The tenant's database.
        expected: String,
        /// The database the connection is actually open on.
        actual: String,
    },

    /// A database error.
    #[error(transparent)]
    Sqlx(#[from] sqlx::Error),

    /// A migration failed.
    #[error(transparent)]
    Migrate(#[from] sqlx::migrate::MigrateError),
}

/// Shorthand for `Result<T, tenantry_sqlx::Error>`.
pub type Result<T, E = Error> = std::result::Result<T, E>;
