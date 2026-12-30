//! The error policy: 1213 tried at most 3 times in all per batch, 1205 stops
//! the pass at once, and an unreachable store stops the pass without ending
//! the loop (plan BC, criteria 6 to 8).

mod common;

use std::sync::{Arc, Mutex};
use std::time::Duration;

use sqlx::mysql::MySqlPoolOptions;
use tokio::sync::mpsc;
use yadgar_sweep::{run_pass, spawn, Hooks, Inject, Outcome, PassReport, SweepSpec};

#[tokio::test(flavor = "multi_thread")]
async fn two_deadlocks_then_success_ends_the_pass_ok() {
    let db = common::scratch("err_deadlock_twice").await;
    common::create_t(&db).await;
    common::insert_t(&db, "old-", 2500, 31).await;
    let pool = common::pool(&db, 4).await;
    let batch = common::TBatch::default();
    let hooks = Hooks::new().inject([Inject::Deadlock, Inject::Deadlock]);
    let spec = common::au5_spec().with_hooks(hooks);

    let report = run_pass(&pool, &spec, &batch).await;

    assert_eq!(report.outcome, Outcome::Ok);
    assert_eq!(report.deleted, 2500);
    assert_eq!(report.attempts, 5, "2 refused attempts, then 3 batches");
    assert_eq!(common::count_t(&db).await, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_third_deadlock_stops_the_pass_and_the_next_pass_deletes() {
    let db = common::scratch("err_deadlock_thrice").await;
    common::create_t(&db).await;
    common::insert_t(&db, "old-", 2500, 31).await;
    let pool = common::pool(&db, 4).await;
    let batch = common::TBatch::default();
    let hooks = Hooks::new().inject([Inject::Deadlock, Inject::Deadlock, Inject::Deadlock]);
    let spec = common::au5_spec().with_hooks(hooks);

    let first = run_pass(&pool, &spec, &batch).await;
    assert_eq!(first.outcome, Outcome::Deadlock);
    assert_eq!(first.attempts, 3, "exactly 3 attempts in all");
    assert_eq!(first.deleted, 0);
    assert_eq!(common::count_t(&db).await, 2500);

    let second = run_pass(&pool, &spec, &batch).await;
    assert_eq!(second.outcome, Outcome::Ok);
    assert_eq!(second.deleted, 2500);
    assert_eq!(common::count_t(&db).await, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lock_wait_timeout_stops_the_pass_at_once() {
    let db = common::scratch("err_lock_wait").await;
    common::create_t(&db).await;
    common::insert_t(&db, "old-", 2500, 31).await;
    let pool = common::pool(&db, 4).await;
    let batch = common::TBatch::default();
    let hooks = Hooks::new().inject([Inject::LockWaitTimeout]);
    let spec = common::au5_spec().with_hooks(hooks);

    let report = run_pass(&pool, &spec, &batch).await;

    assert_eq!(report.outcome, Outcome::Deadlock);
    assert_eq!(report.attempts, 1, "no further attempt after 1205");
    assert_eq!(batch.calls(), 0);
    assert_eq!(common::count_t(&db).await, 2500);
}

async fn next(rx: &mut mpsc::UnboundedReceiver<Outcome>) -> Outcome {
    tokio::time::timeout(Duration::from_secs(30), rx.recv())
        .await
        .expect("a pass ended in time")
        .expect("the loop is alive")
}

#[tokio::test(flavor = "multi_thread")]
async fn an_unreachable_store_stops_the_pass_and_the_loop_lives_on() {
    let db = common::scratch("err_unreachable").await;
    common::create_t(&db).await;
    let mut proxy = common::proxy::Proxy::start().await;
    let pool = MySqlPoolOptions::new()
        .max_connections(2)
        .acquire_timeout(Duration::from_secs(1))
        .connect_with(common::options(&db).host("127.0.0.1").port(proxy.port()))
        .await
        .expect("pool through the proxy");
    let (tx, mut rx) = mpsc::unbounded_channel::<Outcome>();
    let tx = Arc::new(Mutex::new(tx));
    let hooks = Hooks::new().on_pass_end(Arc::new(move |r: &PassReport| {
        let _ = tx.lock().expect("tx").send(r.outcome);
    }));
    let spec = SweepSpec::new("sweeptest", "row", 30, 1000, 100, Duration::from_secs(1))
        .expect("spec")
        .with_hooks(hooks);
    let (stop_tx, stop_rx) = tokio::sync::oneshot::channel::<()>();
    let handle = spawn(pool, spec, common::TBatch::default(), async move {
        let _ = stop_rx.await;
    });

    assert_eq!(next(&mut rx).await, Outcome::Ok);

    proxy.down().await;
    let mut seen = next(&mut rx).await;
    while seen == Outcome::Ok {
        seen = next(&mut rx).await;
    }
    assert_eq!(seen, Outcome::Unavailable);
    assert!(
        !handle.is_finished(),
        "the loop must outlive an unreachable store"
    );

    proxy.up().await;
    let mut back = next(&mut rx).await;
    while back == Outcome::Unavailable {
        back = next(&mut rx).await;
    }
    assert_eq!(back, Outcome::Ok);

    let _ = stop_tx.send(());
    tokio::time::timeout(Duration::from_secs(10), handle)
        .await
        .expect("the loop ends on the signal")
        .expect("the loop task did not panic");
}

/// MariaDB 1020 (`ER_CHECKREAD`, a snapshot conflict) is the 1213 class in
/// `yadgar_store::sqlstate::classify` from store v0.9.3. This raises a REAL
/// 1020 (a locking read of a row another transaction changed after this
/// transaction's snapshot, `innodb_snapshot_isolation` ON by default from
/// MariaDB 11.6) and checks the class the sweep's retry policy keys on.
#[tokio::test(flavor = "multi_thread")]
async fn a_real_snapshot_conflict_1020_classifies_as_the_deadlock_class() {
    use sqlx::Executor;
    use yadgar_store::sqlstate::{classify, Contention};

    let db = common::scratch("err_snapshot_conflict").await;
    common::create_t(&db).await;
    common::insert_t(&db, "row-", 1, 0).await;
    let mut reader = common::conn(&db).await;
    let mut writer = common::conn(&db).await;

    reader
        .execute("SET TRANSACTION ISOLATION LEVEL REPEATABLE READ")
        .await
        .expect("level");
    reader.execute("BEGIN").await.expect("begin");
    reader
        .execute("SELECT k FROM t WHERE k = 'row-1'")
        .await
        .expect("plain read opens the snapshot");
    writer
        .execute("UPDATE t SET created_at = created_at - INTERVAL 1 DAY WHERE k = 'row-1'")
        .await
        .expect("another transaction changes the row");

    let error = reader
        .execute("SELECT k FROM t WHERE k = 'row-1' FOR UPDATE")
        .await
        .expect_err("the locking read of a changed row raises 1020");

    assert_eq!(classify(&error), Some(Contention::Deadlock), "{error}");
}
