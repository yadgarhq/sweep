//! The PostgreSQL arm (stage BCP; ADR-1638), behind the `postgres` feature.
//!
//! memory-db and wiki-db run PostgreSQL 17. This arm runs the crate's one
//! loop and policy against a [`PgPool`] (for example from
//! `yadgar_store::pool::pg::connect`). Only these differ from the MariaDB arm:
//!
//! - the cutoff is `now() - make_interval(days => $1)`, read once per pass
//!   and bound as a `timestamptz` ([`Cutoff`]);
//! - SQLSTATE `40P01` (`deadlock_detected`) is the deadlock class and
//!   `55P03` (`lock_not_available`) the lock-wait class, both told apart by
//!   `yadgar_store::sqlstate::classify`;
//! - each batch's transaction opens with
//!   `BEGIN ISOLATION LEVEL READ COMMITTED`. PostgreSQL's default is READ
//!   COMMITTED already; naming it keeps the level when a server or role sets
//!   another default, and it binds that transaction only, so the crate sets
//!   no session state.
//!
//! A batch shape that suits several replicas at once is `DELETE FROM t WHERE
//! ctid IN (SELECT ctid FROM t WHERE created_at < $1 ORDER BY created_at
//! LIMIT $2 FOR UPDATE SKIP LOCKED)`. With `SKIP LOCKED` a batch can come back
//! short while a peer holds old rows; the peer deletes them, and if it rolls
//! back, the next pass does. The lock holder can be any transaction, not only
//! a peer sweep: an application `UPDATE` on an expired row skips it the same
//! way. So "nothing old is left" means nothing old that the batch can lock. A
//! row another transaction holds waits at most one interval, and the pass
//! still ends `ok`: the crate gets only a count, so it cannot tell a skipped
//! row from an empty table.

mod cutoff;

pub use cutoff::Cutoff;

use std::future::Future;

use sqlx::postgres::{PgDatabaseError, Postgres};
use sqlx::{PgConnection, PgPool};
use tokio::task::JoinHandle;

use crate::arm::{transport_class, Arm, ArmBatch};
use crate::pass::run_pass_until;
use crate::sweep_loop::spawn_arm;
use crate::{BatchFuture, PassReport, SweepSpec};

/// One batch of the owner's sweep on PostgreSQL. The contract is
/// [`crate::Batch`]'s: delete at most `limit` units older than `cutoff`,
/// return how many, and return fewer than `limit` only when nothing older than
/// `cutoff` is left that the batch can lock (see the module notes on `SKIP
/// LOCKED`). `run` must not commit, roll back or change the isolation.
pub trait Batch: Send + Sync {
    /// Run one batch inside the transaction the crate opened on `conn`.
    fn run<'a>(
        &'a self,
        conn: &'a mut PgConnection,
        cutoff: &'a Cutoff,
        limit: u32,
    ) -> BatchFuture<'a>;
}

/// Run one pass now, on PostgreSQL. See [`crate::run_pass`].
pub async fn run_pass<B: Batch + ?Sized>(pool: &PgPool, spec: &SweepSpec, batch: &B) -> PassReport {
    run_pass_until::<Pg, B>(pool, spec, batch, &|| false).await
}

/// Spawn the owner's sweep loop, on PostgreSQL. See [`crate::spawn`].
pub fn spawn<B, S>(pool: PgPool, spec: SweepSpec, batch: B, shutdown: S) -> JoinHandle<()>
where
    B: Batch + 'static,
    S: Future<Output = ()> + Send + 'static,
{
    spawn_arm::<Pg, B, S>(pool, spec, batch, shutdown)
}

pub(crate) struct Pg;

impl Arm for Pg {
    type Db = Postgres;
    type Cutoff = Cutoff;

    async fn read_cutoff(
        conn: &mut PgConnection,
        retention_days: u32,
    ) -> Result<Cutoff, sqlx::Error> {
        Cutoff::read(conn, retention_days).await
    }

    async fn before_begin(_conn: &mut PgConnection) -> Result<(), sqlx::Error> {
        Ok(())
    }

    fn begin_statement() -> Option<&'static str> {
        Some("BEGIN ISOLATION LEVEL READ COMMITTED")
    }

    #[cfg(feature = "test-support")]
    async fn inject(conn: &mut PgConnection, inject: crate::Inject) -> Result<(), sqlx::Error> {
        let sql = match inject {
            crate::Inject::Deadlock => {
                "DO $$ BEGIN RAISE EXCEPTION USING ERRCODE = '40P01', \
                 MESSAGE = 'injected deadlock'; END $$"
            }
            crate::Inject::LockWaitTimeout => {
                "DO $$ BEGIN RAISE EXCEPTION USING ERRCODE = '55P03', \
                 MESSAGE = 'injected lock not available'; END $$"
            }
        };
        sqlx::raw_sql(sql).execute(conn).await.map(|_| ())
    }

    /// The SQLSTATE only: PostgreSQL's message and DETAIL can quote a key.
    fn error_class(error: &sqlx::Error) -> String {
        match error {
            sqlx::Error::Database(db) => match db.try_downcast_ref::<PgDatabaseError>() {
                Some(pg) => format!("engine error {}", pg.code()),
                None => "engine error".to_string(),
            },
            other => transport_class(other),
        }
    }
}

impl<B: Batch + ?Sized> ArmBatch<Pg> for B {
    fn run_batch<'a>(
        &'a self,
        conn: &'a mut PgConnection,
        cutoff: &'a Cutoff,
        limit: u32,
    ) -> BatchFuture<'a> {
        self.run(conn, cutoff, limit)
    }
}
