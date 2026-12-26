//! The PostgreSQL arm's pass: the stop rule, one cutoff per pass read from
//! `now() - make_interval(days => $1)`, and no session state (plan BCP,
//! criteria 1, 2 and 4).

mod pg_common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use sqlx::{Connection, Executor, PgConnection};
use yadgar_sweep::pg::{run_pass, Batch, Cutoff};
use yadgar_sweep::{BatchFuture, Hooks, Outcome};

#[tokio::test(flavor = "multi_thread")]
async fn a_pass_deletes_the_old_rows_in_three_batches_and_keeps_the_new() {
    let db = pg_common::scratch("pg_pass_three").await;
    pg_common::create_t(&db).await;
    pg_common::insert_t(&db, "old-", 2500, 31).await;
    pg_common::insert_t(&db, "new-", 3, 1).await;
    let pool = pg_common::pool(&db, 4).await;
    let batch = pg_common::TBatch::default();

    let report = run_pass(&pool, &pg_common::au5_spec(), &batch).await;

    assert_eq!(report.outcome, Outcome::Ok, "{report:?}");
    assert_eq!(report.deleted, 2500);
    assert_eq!(report.batches, 3);
    assert_eq!(batch.calls(), 3);
    assert_eq!(pg_common::count_t(&db).await, 3);
}

#[tokio::test(flavor = "multi_thread")]
async fn every_batch_of_a_pass_gets_the_cutoff_read_at_its_start() {
    let db = pg_common::scratch("pg_pass_cutoff").await;
    pg_common::create_t(&db).await;
    pg_common::insert_t(&db, "old-", 2500, 31).await;
    let pool = pg_common::pool(&db, 4).await;
    let batch = pg_common::TBatch::default();
    let hooks = Hooks::new().after_batch(Arc::new(|| {
        Box::pin(async { tokio::time::sleep(Duration::from_secs(2)).await })
    }));
    let spec = pg_common::au5_spec().with_hooks(hooks);

    let expected = pg_common::engine_cutoff(&db, 30).await;
    let report = run_pass(&pool, &spec, &batch).await;

    assert_eq!(report.batches, 3, "{report:?}");
    let cutoffs = batch.cutoffs.lock().expect("cutoffs").clone();
    assert_eq!(cutoffs.len(), 3);
    assert!(cutoffs.iter().all(|c| *c == cutoffs[0]), "{cutoffs:?}");
    assert!(
        (cutoffs[0] - expected).abs() <= 1,
        "cutoff {} against the engine's {expected}",
        cutoffs[0]
    );
}

/// What the batch observed inside its own transaction.
#[derive(Clone, Default)]
struct Seen {
    level: Arc<Mutex<Option<String>>>,
    counts: Arc<Mutex<Vec<i64>>>,
}

/// A batch that reports its transaction's level, and reads `t` before and
/// after another connection commits a row.
struct ObservingBatch {
    db: String,
    seen: Seen,
}

async fn show_level(conn: &mut PgConnection) -> Result<String, sqlx::Error> {
    let (level,): (String,) = sqlx::query_as("SHOW transaction_isolation")
        .fetch_one(conn)
        .await?;
    Ok(level)
}

async fn count(conn: &mut PgConnection) -> Result<i64, sqlx::Error> {
    let (n,): (i64,) = sqlx::query_as("SELECT COUNT(*) FROM t")
        .fetch_one(conn)
        .await?;
    Ok(n)
}

async fn commit_row_elsewhere(db: &str, k: &str) {
    let mut other = pg_common::conn(db).await;
    sqlx::query("INSERT INTO t (k, created_at) VALUES ($1, now())")
        .bind(k)
        .execute(&mut other)
        .await
        .expect("insert elsewhere");
    let _ = other.close().await;
}

impl Batch for ObservingBatch {
    fn run<'a>(
        &'a self,
        conn: &'a mut PgConnection,
        _cutoff: &'a Cutoff,
        _limit: u32,
    ) -> BatchFuture<'a> {
        Box::pin(async move {
            *self.seen.level.lock().expect("level") = Some(show_level(conn).await?);
            let before = count(conn).await?;
            commit_row_elsewhere(&self.db, "during-batch").await;
            let after = count(conn).await?;
            self.seen
                .counts
                .lock()
                .expect("counts")
                .extend([before, after]);
            Ok(0)
        })
    }
}

/// The pool's default here is REPEATABLE READ, set on each of its own
/// connections, so the crate's READ COMMITTED differs from it and a level
/// the crate leaked into the session would show on the next transaction.
#[tokio::test(flavor = "multi_thread")]
async fn a_batch_runs_at_read_committed_and_leaves_no_session_state() {
    let db = pg_common::scratch("pg_pass_isolation").await;
    pg_common::create_t(&db).await;
    let pool = pg_common::pool_options(1)
        .after_connect(|conn, _| {
            Box::pin(async move {
                conn.execute("SET SESSION default_transaction_isolation = 'repeatable read'")
                    .await
                    .map(|_| ())
            })
        })
        .connect_with(pg_common::options(&db))
        .await
        .expect("pool");
    let seen = Seen::default();
    let batch = ObservingBatch {
        db: db.clone(),
        seen: seen.clone(),
    };

    let report = run_pass(&pool, &pg_common::au5_spec(), &batch).await;
    assert_eq!(report.outcome, Outcome::Ok, "{report:?}");

    // Inside the batch: READ COMMITTED, by what it reports and what it sees.
    let level = seen.level.lock().expect("level").clone();
    assert_eq!(level.as_deref(), Some("read committed"));
    assert_eq!(*seen.counts.lock().expect("counts"), vec![0, 1]);

    // The next transaction on the same pooled connection: the pool's default.
    let mut conn = pool.acquire().await.expect("the one pooled connection");
    let mut tx = Connection::begin(&mut *conn).await.expect("begin");
    assert_eq!(show_level(&mut tx).await.expect("show"), "repeatable read");
    let before = count(&mut tx).await.expect("count");
    commit_row_elsewhere(&db, "after-pass").await;
    let after = count(&mut tx).await.expect("count");
    assert_eq!((before, after), (1, 1), "a REPEATABLE READ snapshot");
    tx.rollback().await.expect("rollback");
}
