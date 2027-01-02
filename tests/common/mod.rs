//! Shared setup for the engine-backed suites.
//!
//! **No engine, no run.** These panic rather than skip: a suite that passes
//! with nothing to talk to proves nothing (D69).
//!
//! Every test makes its own database, named with the `sweep_` prefix
//! (`.fleet-test-db.json`), so the suites can run in parallel on one engine.

#![allow(dead_code)]

pub mod proxy;

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use sqlx::mysql::{MySqlConnectOptions, MySqlPoolOptions};
use sqlx::{Connection, Executor, MySqlConnection, MySqlPool};
use yadgar_sweep::{Batch, BatchFuture, Cutoff, SweepSpec};

pub fn dsn() -> String {
    let Ok(value) = std::env::var("YADGAR_TEST_DSN") else {
        panic!(
            "YADGAR_TEST_DSN is unset. These tests assert what a real MariaDB \
             does; running them without one reports success while proving \
             nothing. Example: mysql://root:ci@127.0.0.1:3306/ci"
        )
    };
    value
}

/// Host, port, user and password of the test engine, parsed from the DSN.
pub struct Engine {
    pub host: String,
    pub port: u16,
    pub user: String,
    pub password: String,
}

pub fn engine() -> Engine {
    let url = dsn();
    let rest = url.trim_start_matches("mysql://");
    let (creds, hostpart) = rest.split_once('@').expect("dsn needs user:pass@host");
    let (user, password) = creds.split_once(':').expect("dsn needs a password");
    let hostport = hostpart.split('/').next().expect("dsn needs a host");
    let (host, port) = hostport.split_once(':').expect("dsn needs a port");
    Engine {
        host: host.to_string(),
        port: port.parse().expect("port"),
        user: user.to_string(),
        password: password.to_string(),
    }
}

pub fn options(db: &str) -> MySqlConnectOptions {
    let e = engine();
    MySqlConnectOptions::new()
        .host(&e.host)
        .port(e.port)
        .username(&e.user)
        .password(&e.password)
        .database(db)
}

pub async fn root() -> MySqlConnection {
    MySqlConnection::connect(&dsn()).await.expect("connect")
}

/// An empty database `sweep_<name>`, dropped first so a rerun starts clean.
pub async fn scratch(name: &str) -> String {
    let db = format!("sweep_{name}");
    let mut root = root().await;
    for stmt in [
        format!("DROP DATABASE IF EXISTS {db}"),
        format!("CREATE DATABASE {db}"),
    ] {
        // AUDIT: `db` is a literal in the calling test, not input.
        sqlx::raw_sql(sqlx::AssertSqlSafe(stmt))
            .execute(&mut root)
            .await
            .expect("ddl");
    }
    db
}

/// A pool onto `db` with `max` connections, built directly with sqlx so a test
/// can choose a size `yadgar_store::pool::connect` refuses (one) and session
/// settings for its own connections only.
pub async fn pool(db: &str, max: u32) -> MySqlPool {
    MySqlPoolOptions::new()
        .max_connections(max)
        .acquire_timeout(Duration::from_secs(20))
        .connect_with(options(db))
        .await
        .expect("pool")
}

/// A connection to `db` outside every pool.
pub async fn conn(db: &str) -> MySqlConnection {
    MySqlConnection::connect_with(&options(db))
        .await
        .expect("connect")
}

/// The plan's test table `t`.
pub async fn create_t(db: &str) {
    let mut c = conn(db).await;
    c.execute(
        "CREATE TABLE t (k VARCHAR(64) PRIMARY KEY, \
         created_at TIMESTAMP NOT NULL, KEY ix_t_created (created_at))",
    )
    .await
    .expect("create t");
}

/// `n` rows in `t` created `days` days before the engine's `NOW()`, keyed
/// `<prefix><i>`. Uses the sequence engine, so 150,000 rows is one statement.
pub async fn insert_t(db: &str, prefix: &str, n: u64, days: u32) {
    let mut c = conn(db).await;
    // AUDIT: `n` is a number and `prefix` a literal in the calling test.
    let sql = format!(
        "INSERT INTO t (k, created_at) SELECT CONCAT(?, seq), NOW() - INTERVAL ? DAY \
         FROM seq_1_to_{n}"
    );
    sqlx::query(sqlx::AssertSqlSafe(sql))
        .bind(prefix)
        .bind(days)
        .execute(&mut c)
        .await
        .expect("insert t");
}

pub async fn count(db: &str, sql: &'static str) -> i64 {
    let mut c = conn(db).await;
    let (n,): (i64,) = sqlx::query_as(sql).fetch_one(&mut c).await.expect("count");
    n
}

pub async fn count_t(db: &str) -> i64 {
    count(db, "SELECT COUNT(*) FROM t").await
}

/// The engine's `NOW() - INTERVAL days DAY`, as epoch seconds.
pub async fn engine_cutoff(db: &str, days: u32) -> i64 {
    let mut c = conn(db).await;
    let (n,): (i64,) =
        sqlx::query_as("SELECT CAST(UNIX_TIMESTAMP(NOW() - INTERVAL ? DAY) AS SIGNED)")
            .bind(days)
            .fetch_one(&mut c)
            .await
            .expect("now");
    n
}

/// The spec the plan's first criterion uses: AU5's batch, cap and interval
/// and a 30-day window.
pub fn au5_spec() -> SweepSpec {
    SweepSpec::new("sweeptest", "row", 30, 1000, 100, Duration::from_secs(3600)).expect("spec")
}

/// The plan's test batch over `t`, recording every call and the cutoff each
/// received.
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
        conn: &'a mut MySqlConnection,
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
                "DELETE FROM t FORCE INDEX (ix_t_created) WHERE created_at < ? \
                 ORDER BY created_at LIMIT ?",
            )
            .bind(cutoff)
            .bind(limit)
            .execute(conn)
            .await?;
            Ok(done.rows_affected())
        })
    }
}

/// A telemetry sink that keeps what the pass emitted (yaadgaar 910).
#[derive(Default)]
pub struct Capture(Mutex<Vec<String>>);

impl yadgar_telemetry::record::Sink for Capture {
    fn write_record(&self, line: &str) -> std::io::Result<()> {
        self.0.lock().expect("capture").push(line.to_string());
        Ok(())
    }
}

impl Capture {
    pub fn lines(&self) -> Vec<String> {
        self.0.lock().expect("capture").clone()
    }
}
