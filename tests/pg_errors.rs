//! The PostgreSQL arm's error policy: SQLSTATE 40P01 tried at most 3 times
//! in all per batch, and 55P03 stops the pass at once (plan BCP, criterion
//! 3). The injected errors are real engine errors, raised in the batch's
//! transaction, so `yadgar_store::sqlstate::classify` takes its production
//! path.

mod pg_common;

use yadgar_sweep::pg::run_pass;
use yadgar_sweep::{Hooks, Inject, Outcome};

#[tokio::test(flavor = "multi_thread")]
async fn two_deadlocks_then_success_ends_the_pass_ok() {
    let db = pg_common::scratch("pg_err_deadlock_twice").await;
    pg_common::create_t(&db).await;
    pg_common::insert_t(&db, "old-", 2500, 31).await;
    let pool = pg_common::pool(&db, 4).await;
    let batch = pg_common::TBatch::default();
    let hooks = Hooks::new().inject([Inject::Deadlock, Inject::Deadlock]);
    let spec = pg_common::au5_spec().with_hooks(hooks);

    let report = run_pass(&pool, &spec, &batch).await;

    assert_eq!(report.outcome, Outcome::Ok, "{report:?}");
    assert_eq!(report.deleted, 2500);
    assert_eq!(report.attempts, 5, "2 refused attempts, then 3 batches");
    assert_eq!(pg_common::count_t(&db).await, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_third_deadlock_stops_the_pass_and_the_next_pass_deletes() {
    let db = pg_common::scratch("pg_err_deadlock_thrice").await;
    pg_common::create_t(&db).await;
    pg_common::insert_t(&db, "old-", 2500, 31).await;
    let pool = pg_common::pool(&db, 4).await;
    let batch = pg_common::TBatch::default();
    let hooks = Hooks::new().inject([Inject::Deadlock, Inject::Deadlock, Inject::Deadlock]);
    let spec = pg_common::au5_spec().with_hooks(hooks);

    let first = run_pass(&pool, &spec, &batch).await;
    assert_eq!(first.outcome, Outcome::Deadlock, "{first:?}");
    assert_eq!(first.attempts, 3, "exactly 3 attempts in all");
    assert_eq!(first.deleted, 0);
    assert_eq!(batch.calls(), 0);
    assert_eq!(pg_common::count_t(&db).await, 2500);

    let second = run_pass(&pool, &spec, &batch).await;
    assert_eq!(second.outcome, Outcome::Ok, "{second:?}");
    assert_eq!(second.deleted, 2500);
    assert_eq!(pg_common::count_t(&db).await, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn a_lock_not_available_stops_the_pass_at_once() {
    let db = pg_common::scratch("pg_err_lock_not_available").await;
    pg_common::create_t(&db).await;
    pg_common::insert_t(&db, "old-", 2500, 31).await;
    let pool = pg_common::pool(&db, 4).await;
    let batch = pg_common::TBatch::default();
    let hooks = Hooks::new().inject([Inject::LockWaitTimeout]);
    let spec = pg_common::au5_spec().with_hooks(hooks);

    let report = run_pass(&pool, &spec, &batch).await;

    assert_eq!(report.outcome, Outcome::Deadlock, "{report:?}");
    assert_eq!(report.attempts, 1, "no further attempt after 55P03");
    assert_eq!(batch.calls(), 0);
    assert_eq!(pg_common::count_t(&db).await, 2500);
}
