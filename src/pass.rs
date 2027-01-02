//! One pass: the cutoff, the batches, the stop rule and the error policy.

use std::future::Future;
use std::pin::Pin;

use sqlx::pool::PoolConnection;
use sqlx::{Connection, MySqlPool, Pool};
use yadgar_store::sqlstate::{classify, Contention};

use crate::arm::{Arm, ArmBatch};
use crate::mariadb::MariaDb;
use crate::{Batch, SweepSpec};

/// A deadlock (MariaDB 1213, PostgreSQL 40P01) is tried at most this many
/// times IN ALL per batch; the last one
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
    /// batches or before a deadlock retry. The next pass resumes.
    Capped,
    /// A deadlock (1213, 40P01) on the last allowed attempt of a batch, or a
    /// lock wait (1205, 55P03) once.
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
    run_pass_until::<MariaDb, B>(pool, spec, batch, &|| false).await
}

/// [`run_pass`] on either arm, checking `stop` before each batch.
pub(crate) async fn run_pass_until<A: Arm, B: ArmBatch<A> + ?Sized>(
    pool: &Pool<A::Db>,
    spec: &SweepSpec,
    batch: &B,
    stop: &(dyn Fn() -> bool + Sync),
) -> PassReport {
    // D67's job envelope (yaadgaar 910): one `KIND_JOB` wide event per pass,
    // its clock started before the cutoff read. `service` is the owner's
    // module and `tool` is `<kind>_sweep`, the names its metrics carry.
    let job = yadgar_telemetry::job::Job::start(&spec.module, &format!("{}_sweep", spec.kind));
    let mut report = PassReport {
        outcome: Outcome::Ok,
        deleted: 0,
        batches: 0,
        attempts: 0,
    };
    // Boxed as `Send` here, where every lifetime is concrete: left to the
    // caller, rustc cannot prove the generic future `Send` for all lifetimes
    // and `tokio::spawn(run_pass(..))` fails to compile.
    let pass: Pin<Box<dyn Future<Output = Outcome> + Send + '_>> =
        Box::pin(sweep::<A, B>(pool, spec, batch, stop, &mut report));
    report.outcome = pass.await;
    crate::metrics::record(spec, &report);
    job.finish(report.outcome.as_str(), report.deleted);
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

async fn sweep<A: Arm, B: ArmBatch<A> + ?Sized>(
    pool: &Pool<A::Db>,
    spec: &SweepSpec,
    batch: &B,
    stop: &(dyn Fn() -> bool + Sync),
    report: &mut PassReport,
) -> Outcome {
    let cutoff = match read_cutoff::<A>(pool, spec.retention_days).await {
        Ok(cutoff) => cutoff,
        Err(error) => {
            warn::<A>(spec, "cutoff", &error);
            return Outcome::Unavailable;
        }
    };
    loop {
        if report.batches >= spec.batch_cap || stop() {
            return Outcome::Capped;
        }
        let deleted = match with_retries::<A, B>(pool, spec, batch, &cutoff, stop, report).await {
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

async fn read_cutoff<A: Arm>(
    pool: &Pool<A::Db>,
    retention_days: u32,
) -> Result<A::Cutoff, sqlx::Error> {
    let mut conn = pool.acquire().await?;
    A::read_cutoff(&mut conn, retention_days).await
}

/// One batch, with the error policy: a deadlock up to [`DEADLOCK_ATTEMPTS`]
/// times in all, a lock wait once, anything else once. A deadlock is not
/// retried once `stop` is set: the pass ends `capped` and the next pass, after
/// the restart, tries again.
async fn with_retries<A: Arm, B: ArmBatch<A> + ?Sized>(
    pool: &Pool<A::Db>,
    spec: &SweepSpec,
    batch: &B,
    cutoff: &A::Cutoff,
    stop: &(dyn Fn() -> bool + Sync),
    report: &mut PassReport,
) -> Result<u64, Outcome> {
    let mut deadlocks = 0;
    loop {
        report.attempts += 1;
        let error = match attempt::<A, B>(pool, spec, batch, cutoff).await {
            Ok(deleted) => return Ok(deleted),
            Err(error) => error,
        };
        warn::<A>(spec, "batch", &error);
        match classify(&error) {
            Some(Contention::Deadlock) => {
                deadlocks += 1;
                if deadlocks >= DEADLOCK_ATTEMPTS {
                    return Err(Outcome::Deadlock);
                }
                if stop() {
                    return Err(Outcome::Capped);
                }
            }
            Some(Contention::LockTimeout) => return Err(Outcome::Deadlock),
            _ => return Err(Outcome::Unavailable),
        }
    }
}

/// One transaction: acquire, the arm's step before `BEGIN`, begin at READ
/// COMMITTED without session state, the owner's batch, commit. An error drops
/// the transaction, which rolls it back whole.
async fn attempt<A: Arm, B: ArmBatch<A> + ?Sized>(
    pool: &Pool<A::Db>,
    spec: &SweepSpec,
    batch: &B,
    cutoff: &A::Cutoff,
) -> Result<u64, sqlx::Error> {
    let mut conn = pool.acquire().await?;
    if let Err(error) = A::before_begin(&mut conn).await {
        // A one-shot level may be pending on this connection; do not hand it
        // to the next borrower.
        conn.close_on_drop();
        return Err(error);
    }
    let failed = match begin::<A>(&mut conn).await {
        Ok(tx) => return in_transaction::<A, B>(tx, spec, batch, cutoff).await,
        Err(error) => error,
    };
    conn.close_on_drop();
    Err(failed)
}

/// `BEGIN`, with the arm's statement when it names one.
async fn begin<A: Arm>(
    conn: &mut PoolConnection<A::Db>,
) -> Result<sqlx::Transaction<'_, A::Db>, sqlx::Error> {
    match A::begin_statement() {
        Some(statement) => Connection::begin_with(&mut **conn, statement).await,
        None => Connection::begin(&mut **conn).await,
    }
}

/// The owner's batch inside the open transaction, then the commit.
async fn in_transaction<A: Arm, B: ArmBatch<A> + ?Sized>(
    mut tx: sqlx::Transaction<'_, A::Db>,
    spec: &SweepSpec,
    batch: &B,
    cutoff: &A::Cutoff,
) -> Result<u64, sqlx::Error> {
    #[cfg(feature = "test-support")]
    if let Some(hooks) = &spec.hooks {
        hooks.run_injected::<A>(&mut tx).await?;
    }
    let deleted = batch.run_batch(&mut tx, cutoff, spec.batch_size).await?;
    #[cfg(feature = "test-support")]
    if let Some(hooks) = &spec.hooks {
        hooks.after_statement_hook().await;
    }
    tx.commit().await?;
    Ok(deleted)
}

/// Log an error by its class only. An engine's message can quote row content
/// (a duplicate entry names its key), so it is never logged.
fn warn<A: Arm>(spec: &SweepSpec, stage: &'static str, error: &sqlx::Error) {
    tracing::warn!(
        module = %spec.module,
        kind = %spec.kind,
        stage,
        error = %A::error_class(error),
        "sweep step failed"
    );
}
