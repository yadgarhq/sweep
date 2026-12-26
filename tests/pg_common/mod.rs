//! Shared setup for the PostgreSQL suites (stage BCP).
//!
//! **No engine, no run**, as the MariaDB half: these panic rather than skip.
//! The PostgreSQL DSN is its own variable, `YADGAR_TEST_PG_DSN`, beside
//! `YADGAR_TEST_DSN`, so one CI run proves both engines (yadgarhq/actions
//! v1.73.0 and later start PostgreSQL 17 for every Rust repository).
//!
//! Every test makes its own database, named with the `sweep_` prefix, so the
//! suites can run in parallel on one engine.

#![allow(dead_code)]

use std::str::FromStr;
use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use sqlx::postgres::{PgConnectOptions, PgPoolOptions};
use sqlx::{Connection, PgConnection, PgPool};
use yadgar_sweep::pg::{Batch, Cutoff};
use yadgar_sweep::{BatchFuture, SweepSpec};

pub fn dsn() -> String {
    let Ok(value) = std::env::var("YADGAR_TEST_PG_DSN") else {
        panic!(
            "YADGAR_TEST_PG_DSN is unset. These tests assert what a real \
             PostgreSQL 17 does; running them without one reports success \
             while proving nothing. Example: \
             postgres://postgres:ci@127.0.0.1:5432/ci"
        )
    };
    value
}

pub fn options(db: &str) -> PgConnectOptions {
    PgConnectOptions::from_str(&dsn())
        .expect("YADGAR_TEST_PG_DSN parses")
        .database(db)
}

async fn root_exec(stmt: String) {
    let mut root = PgConnection::connect(&dsn()).await.expect("connect");
    // AUDIT: every caller builds `stmt` from a literal in the calling test.
    sqlx::raw_sql(sqlx::AssertSqlSafe(stmt))
        .execute(&mut root)
        .await
        .expect("ddl");
    let _ = root.close().await;
}

/// An empty database `sweep_<name>`, dropped first so a rerun starts clean.
/// `WITH (FORCE)` ends any session a failed earlier run left on it.
pub async fn scratch(name: &str) -> String {
    let db = format!("sweep_{name}");
    root_exec(format!("DROP DATABASE IF EXISTS {db} WITH (FORCE)")).await;
    root_exec(format!("CREATE DATABASE {db}")).await;
    db
}

/// A pool onto `db` with `max` connections, built directly with sqlx so a test
/// can choose a size `yadgar_store::pool::pg::connect` refuses (one).
pub async fn pool(db: &str, max: u32) -> PgPool {
    pool_options(max)
        .connect_with(options(db))
        .await
        .expect("pool")
}

pub fn pool_options(max: u32) -> PgPoolOptions {
    PgPoolOptions::new()
        .max_connections(max)
        .acquire_timeout(Duration::from_secs(20))
}

/// A connection to `db` outside every pool.
pub async fn conn(db: &str) -> PgConnection {
    PgConnection::connect_with(&options(db))
        .await
        .expect("connect")
}

/// `BC`'s table `t` in PostgreSQL types.
pub async fn create_t(db: &str) {
    let mut c = conn(db).await;
    sqlx::raw_sql(
        "CREATE TABLE t (k VARCHAR(64) PRIMARY KEY, created_at TIMESTAMPTZ NOT NULL); \
         CREATE INDEX ix_t_created ON t (created_at)",
    )
    .execute(&mut c)
    .await
    .expect("create t");
}

/// `n` rows in `t` created `days` days before the engine's `now()`, keyed
/// `<prefix><i>`, in one statement.
pub async fn insert_t(db: &str, prefix: &str, n: i64, days: i32) {
    let mut c = conn(db).await;
    sqlx::query(
        "INSERT INTO t (k, created_at) \
         SELECT $1 || g, now() - make_interval(days => $2) FROM generate_series(1, $3) AS g",
    )
    .bind(prefix)
    .bind(days)
    .bind(n)
    .execute(&mut c)
    .await
    .expect("insert t");
}

pub async fn count_t(db: &str) -> i64 {
    let mut c = conn(db).await;
    let (n,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM t")
        .fetch_one(&mut c)
        .await
        .expect("count");
    n
}

/// The engine's `now() - make_interval(days => days)`, as epoch seconds.
pub async fn engine_cutoff(db: &str, days: i32) -> i64 {
    let mut c = conn(db).await;
    let (n,): (i64,) = sqlx::query_as(
        "SELECT floor(extract(epoch FROM now() - make_interval(days => $1)))::bigint",
    )
    .bind(days)
    .fetch_one(&mut c)
    .await
    .expect("now");
    n
}

/// `BC`'s inputs: AU5's batch, cap and interval and a 30-day window.
pub fn au5_spec() -> SweepSpec {
    SweepSpec::new("sweeptest", "row", 30, 1000, 100, Duration::from_secs(3600)).expect("spec")
}

/// The plan's PostgreSQL test batch over `t`, recording every call and the
/// cutoff each received.
#[derive(Clone, Default)]
pub struct TBatch {
    pub calls: Arc<AtomicU32>,
    pub cutoffs: Arc<Mutex<Vec<i64>>>,
}

impl TBatch {
    pub fn calls(&self) -> u32 {
        self.calls.load(Ordering::SeqCst)
    }
}

impl Batch for TBatch {
    fn run<'a>(
        &'a self,
        conn: &'a mut PgConnection,
        cutoff: &'a Cutoff,
        limit: u32,
    ) -> BatchFuture<'a> {
        Box::pin(async move {
            self.calls.fetch_add(1, Ordering::SeqCst);
            self.cutoffs
                .lock()
                .expect("cutoffs")
                .push(cutoff.epoch_seconds());
            let done = sqlx::query(
                "DELETE FROM t WHERE ctid IN (SELECT ctid FROM t WHERE created_at < $1 \
                 ORDER BY created_at LIMIT $2 FOR UPDATE SKIP LOCKED)",
            )
            .bind(cutoff)
            .bind(i64::from(limit))
            .execute(conn)
            .await?;
            Ok(done.rows_affected())
        })
    }
}
