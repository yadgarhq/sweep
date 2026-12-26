//! One pass: the cutoff, the batches, the stop rule and the error policy.

use sqlx::mysql::MySqlDatabaseError;
use sqlx::{Connection, MySqlPool};
use yadgar_store::sqlstate::{classify, Contention};

use crate::{Batch, Cutoff, SweepSpec};

/// 1213 is tried at most this many times IN ALL per batch; the last 1213
/// stops the pass and the next tick tries again. A sweep answers no RPC, so
/// this is the sweep's own policy, not ADR-1616's retry budget.
const DEADLOCK_ATTEMPTS: u32 = 3; // ADR-0569-EXCEPTION(CB): plan BC's policy, not a tunable.

/// How a pass ended. The names are the `outcome` label's values.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Outcome {
    /// A batch deleted fewer than `batch_size` units: nothing old is left.
    Ok,
    /// The pass ran `batch_cap` batches, or the shutdown signal came between
    /// batches. The next pass resumes.
    Capped,
    /// 1213 on the last allowed attempt of a batch, or 1205 once.
    Deadlock,
    /// Any other error: the store unreachable, the pool timed out, or an
    /// engine error that is not lock contention.
    Unavailable,
}

impl Outcome {
    /// The `outcome` label's value.
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Ok => "ok",
            Self::Capped => "capped",
            Self::Deadlock => "deadlock",
            Self::Unavailable => "unavailable",
        }
    }
}

/// What one pass did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PassReport {
    pub outcome: Outcome,
    /// Units the committed batches deleted.
    pub deleted: u64,
    /// Batches that committed.
    pub batches: u32,
    /// Batch attempts, refused ones included.
    pub attempts: u32,
}

/// Run one pass now. The loop ([`crate::spawn`]) calls this on boot and then
/// every `interval`; a test or an admin path may call it directly.
pub async fn run_pass<B: Batch + ?Sized>(
    pool: &MySqlPool,
    spec: &SweepSpec,
    batch: &B,
) -> PassReport {
    run_pass_until(pool, spec, batch, &|| false).await
}

/// [`run_pass`], checking `stop` before each batch.
pub(crate) async fn run_pass_until<B: Batch + ?Sized>(
    pool: &MySqlPool,
    spec: &SweepSpec,
    batch: &B,
    stop: &(dyn Fn() -> bool + Sync),
) -> PassReport {
    let mut report = PassReport {
        outcome: Outcome::Ok,
        deleted: 0,
        batches: 0,
        attempts: 0,
    };
    report.outcome = sweep(pool, spec, batch, stop, &mut report).await;
    crate::metrics::record(spec, &report);
    tracing::info!(
        module = %spec.module,
        kind = %spec.kind,
        outcome = report.outcome.as_str(),
        deleted = report.deleted,
        batches = report.batches,
        attempts = report.attempts,
        "sweep pass ended"
    );
    #[cfg(feature = "test-support")]
    if let Some(hooks) = &spec.hooks {
        hooks.pass_end_hook(&report);
    }
    report
}

async fn sweep<B: Batch + ?Sized>(
    pool: &MySqlPool,
    spec: &SweepSpec,
    batch: &B,
    stop: &(dyn Fn() -> bool + Sync),
    report: &mut PassReport,
) -> Outcome {
    let cutoff = match read_cutoff(pool, spec.retention_days).await {
        Ok(cutoff) => cutoff,
        Err(error) => {
            warn(spec, "cutoff", &error);
            return Outcome::Unavailable;
        }
    };
    loop {
        if report.batches >= spec.batch_cap || stop() {
            return Outcome::Capped;
        }
        let deleted = match with_retries(pool, spec, batch, &cutoff, report).await {
            Ok(deleted) => deleted,
            Err(outcome) => return outcome,
        };
        report.batches += 1;
        report.deleted += deleted;
        #[cfg(feature = "test-support")]
        if let Some(hooks) = &spec.hooks {
            hooks.after_batch_hook().await;
        }
        if deleted < u64::from(spec.batch_size) {
            return Outcome::Ok;
        }
    }
}

async fn read_cutoff(pool: &MySqlPool, retention_days: u32) -> Result<Cutoff, sqlx::Error> {
    let mut conn = pool.acquire().await?;
    Cutoff::read(&mut conn, retention_days).await
}

/// One batch, with the error policy: 1213 up to [`DEADLOCK_ATTEMPTS`] times
/// in all, 1205 once, anything else once.
async fn with_retries<B: Batch + ?Sized>(
    pool: &MySqlPool,
    spec: &SweepSpec,
    batch: &B,
    cutoff: &Cutoff,
    report: &mut PassReport,
) -> Result<u64, Outcome> {
    let mut deadlocks = 0;
    loop {
        report.attempts += 1;
        let error = match attempt(pool, spec, batch, cutoff).await {
            Ok(deleted) => return Ok(deleted),
            Err(error) => error,
        };
        warn(spec, "batch", &error);
        match classify(&error) {
            Some(Contention::Deadlock) => {
                deadlocks += 1;
                if deadlocks >= DEADLOCK_ATTEMPTS {
                    return Err(Outcome::Deadlock);
                }
            }
            Some(Contention::LockTimeout) => return Err(Outcome::Deadlock),
            _ => return Err(Outcome::Unavailable),
        }
    }
}

/// One transaction: acquire, READ COMMITTED for the next transaction only
/// (ADR-0513, never `SESSION`), begin, the owner's batch, commit. An error
/// drops the transaction, which rolls it back whole.
async fn attempt<B: Batch + ?Sized>(
    pool: &MySqlPool,
    spec: &SweepSpec,
    batch: &B,
    cutoff: &Cutoff,
) -> Result<u64, sqlx::Error> {
    let mut conn = pool.acquire().await?;
    if let Err(error) = sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
        .execute(&mut *conn)
        .await
    {
        // The one-shot level may be pending on this connection; do not hand
        // it to the next borrower.
        conn.close_on_drop();
        return Err(error);
    }
    let failed = match Connection::begin(&mut *conn).await {
        Ok(tx) => return in_transaction(tx, spec, batch, cutoff).await,
        Err(error) => error,
    };
    conn.close_on_drop();
    Err(failed)
}

/// The owner's batch inside the open transaction, then the commit.
async fn in_transaction<B: Batch + ?Sized>(
    mut tx: sqlx::Transaction<'_, sqlx::MySql>,
    spec: &SweepSpec,
    batch: &B,
    cutoff: &Cutoff,
) -> Result<u64, sqlx::Error> {
    #[cfg(feature = "test-support")]
    if let Some(hooks) = &spec.hooks {
        hooks.run_injected(&mut tx).await?;
    }
    let deleted = batch.run(&mut tx, cutoff, spec.batch_size).await?;
    #[cfg(feature = "test-support")]
    if let Some(hooks) = &spec.hooks {
        hooks.after_statement_hook().await;
    }
    tx.commit().await?;
    Ok(deleted)
}

/// Log an error by its class only. An engine's message can quote row content
/// (a duplicate entry names its key), so it is never logged.
fn warn(spec: &SweepSpec, stage: &'static str, error: &sqlx::Error) {
    tracing::warn!(
        module = %spec.module,
        kind = %spec.kind,
        stage,
        error = %error_class(error),
        "sweep step failed"
    );
}

fn error_class(error: &sqlx::Error) -> String {
    match error {
        sqlx::Error::Database(db) => match db.try_downcast_ref::<MySqlDatabaseError>() {
            Some(my) => format!("engine error {}", my.number()),
            None => "engine error".to_string(),
        },
        sqlx::Error::PoolTimedOut => "pool timed out".to_string(),
        sqlx::Error::PoolClosed => "pool closed".to_string(),
        sqlx::Error::Io(_) => "io".to_string(),
        sqlx::Error::Tls(_) => "tls".to_string(),
        sqlx::Error::Protocol(_) => "protocol".to_string(),
        _ => "other".to_string(),
    }
}
