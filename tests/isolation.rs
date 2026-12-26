//! The isolation: each batch runs at READ COMMITTED, and the pooled connection
//! carries nothing to its next borrower, because the crate never sets
//! `SESSION` (ADR-0513; plan BC, criterion 5).
//!
//! PROVED BY BEHAVIOUR, NOT BY `@@tx_isolation`. Measured on MariaDB 11.8.9:
//! `SET TRANSACTION ISOLATION LEVEL READ COMMITTED` (no `SESSION`) leaves
//! `@@tx_isolation` reading `REPEATABLE-READ` inside the transaction it
//! governs, so the variable cannot show the level ADR-0513's mechanism sets.
//! `INNODB_TRX.trx_isolation_level` is right inside the transaction but stays
//! stale on the next one on the same connection. So both halves read what
//! the level does: a row another connection commits mid-transaction is seen
//! at READ COMMITTED and not seen at REPEATABLE READ.

mod common;

use std::sync::Mutex;

use sqlx::{Connection, Executor, MySqlConnection};
use yadgar_sweep::{run_pass, Batch, BatchFuture, Cutoff, Outcome};

/// What a probe saw inside one transaction.
#[derive(Debug, Default, Clone)]
struct Seen {
    connection_id: u64,
    before: i64,
    after: i64,
    innodb_level: String,
}

/// Count `probe`, commit a row into it from another connection, count again.
async fn probe(conn: &mut MySqlConnection, db: &str, key: &str) -> Seen {
    let (connection_id,): (u64,) = sqlx::query_as("SELECT CONNECTION_ID()")
        .fetch_one(&mut *conn)
        .await
        .expect("connection id");
    let (before,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM probe")
        .fetch_one(&mut *conn)
        .await
        .expect("count before");
    let mut other = common::conn(db).await;
    sqlx::query("INSERT INTO probe (k) VALUES (?)")
        .bind(key)
        .execute(&mut other)
        .await
        .expect("insert from another connection");
    let (after,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM probe")
        .fetch_one(&mut *conn)
        .await
        .expect("count after");
    let level: Option<(String,)> = sqlx::query_as(
        "SELECT trx_isolation_level FROM information_schema.INNODB_TRX \
         WHERE trx_mysql_thread_id = CONNECTION_ID()",
    )
    .fetch_optional(&mut *conn)
    .await
    .expect("innodb_trx");
    Seen {
        connection_id,
        before,
        after,
        innodb_level: level.map(|l| l.0).unwrap_or_default(),
    }
}

struct Probe {
    db: String,
    seen: Mutex<Option<Seen>>,
}

impl Batch for Probe {
    fn run<'a>(
        &'a self,
        conn: &'a mut MySqlConnection,
        _cutoff: &'a Cutoff,
        _limit: u32,
    ) -> BatchFuture<'a> {
        Box::pin(async move {
            let seen = probe(conn, &self.db, "inside").await;
            *self.seen.lock().expect("seen") = Some(seen);
            Ok(0)
        })
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_batch_runs_at_read_committed_and_the_connection_reverts() {
    let db = common::scratch("isolation").await;
    let mut c = common::conn(&db).await;
    c.execute("CREATE TABLE probe (k VARCHAR(16) PRIMARY KEY)")
        .await
        .expect("probe");
    // ONE connection, so the transaction after the pass is on the connection
    // the batch used. `yadgar_store::pool::connect` refuses a pool of one.
    let pool = common::pool(&db, 1).await;
    let batch = Probe {
        db: db.clone(),
        seen: Mutex::new(None),
    };

    let report = run_pass(&pool, &common::au5_spec(), &batch).await;
    assert_eq!(report.outcome, Outcome::Ok);

    let inside = batch
        .seen
        .lock()
        .expect("seen")
        .clone()
        .expect("the batch ran");
    assert_eq!(
        inside.after,
        inside.before + 1,
        "a batch saw no row committed mid-transaction, so it ran at REPEATABLE READ: {inside:?}"
    );
    assert_eq!(inside.innodb_level, "READ COMMITTED");

    let mut pooled = pool.acquire().await.expect("acquire");
    let mut tx = Connection::begin(&mut *pooled).await.expect("begin");
    let next = probe(&mut tx, &db, "next").await;
    tx.rollback().await.expect("rollback");
    assert_eq!(
        next.connection_id, inside.connection_id,
        "the same pooled connection"
    );
    assert_eq!(
        next.after, next.before,
        "the next transaction saw a row committed mid-transaction, so READ COMMITTED leaked \
         to the next borrower: {next:?}"
    );
    let (session,): (String,) = sqlx::query_as("SELECT @@tx_isolation")
        .fetch_one(&mut *pooled)
        .await
        .expect("session level");
    assert_eq!(session, "REPEATABLE-READ");
}
