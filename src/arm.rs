//! What differs by engine, behind one seam, so the loop and its policy stay
//! one copy for both engines (stage BCP).
//!
//! An arm supplies how to read the cutoff, how to open a batch's transaction
//! at READ COMMITTED, how a test hook raises an injected error, and how an
//! error is named in a log line. Everything else — the stop rule,
//! the retry policy, the metrics, the logs and the hooks — is in `pass` and
//! `sweep_loop`, generic over the arm.

use std::future::Future;

use sqlx::Database;

use crate::BatchFuture;

/// One engine's arm.
pub(crate) trait Arm: Send + Sync + 'static {
    type Db: Database;
    type Cutoff: Send + Sync;

    /// The cutoff, read once per pass from the engine's clock.
    fn read_cutoff(
        conn: &mut <Self::Db as Database>::Connection,
        retention_days: u32,
    ) -> impl Future<Output = Result<Self::Cutoff, sqlx::Error>> + Send;

    /// Run on the batch's connection before `BEGIN`. MariaDB sets READ
    /// COMMITTED for the next transaction only here (ADR-0513). On an error
    /// the pass closes the connection rather than return it to the pool.
    fn before_begin(
        conn: &mut <Self::Db as Database>::Connection,
    ) -> impl Future<Output = Result<(), sqlx::Error>> + Send;

    /// The statement that opens the batch's transaction, or `None` for the
    /// driver's own `BEGIN`. PostgreSQL names READ COMMITTED here, so the level
    /// binds this transaction only and no session state is set.
    fn begin_statement() -> Option<&'static str>;

    /// Raise `inject` as a real engine error inside the open transaction.
    #[cfg(feature = "test-support")]
    fn inject(
        conn: &mut <Self::Db as Database>::Connection,
        inject: crate::Inject,
    ) -> impl Future<Output = Result<(), sqlx::Error>> + Send;

    /// The error's class for a log line: never its message, which can quote
    /// row content.
    fn error_class(error: &sqlx::Error) -> String;
}

/// The owner's batch, as the generic pass calls it. Each arm's public `Batch`
/// trait gets this through a blanket impl.
pub(crate) trait ArmBatch<A: Arm>: Send + Sync {
    fn run_batch<'a>(
        &'a self,
        conn: &'a mut <A::Db as Database>::Connection,
        cutoff: &'a A::Cutoff,
        limit: u32,
    ) -> BatchFuture<'a>;
}

/// The engine-neutral part of an error's class.
pub(crate) fn transport_class(error: &sqlx::Error) -> String {
    match error {
        sqlx::Error::PoolTimedOut => "pool timed out".to_string(),
        sqlx::Error::PoolClosed => "pool closed".to_string(),
        sqlx::Error::Io(_) => "io".to_string(),
        sqlx::Error::Tls(_) => "tls".to_string(),
        sqlx::Error::Protocol(_) => "protocol".to_string(),
        _ => "other".to_string(),
    }
}
