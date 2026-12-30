//! The loop: a pass on boot and then every interval, and a shutdown that lets
//! the batch in flight finish whole and starts no other (plan BC, criteria 11
//! and 12).

mod common;

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use sqlx::MySqlConnection;
use tokio::sync::{oneshot, Notify};
use yadgar_sweep::{spawn, Batch, BatchFuture, Cutoff, Hooks, Outcome, PassReport, SweepSpec};

/// Records when each batch starts.
#[derive(Clone, Default)]
struct Clock {
    starts: Arc<Mutex<Vec<Instant>>>,
}

impl Batch for Clock {
    fn run<'a>(
        &'a self,
        _conn: &'a mut MySqlConnection,
        _cutoff: &'a Cutoff,
        _limit: u32,
    ) -> BatchFuture<'a> {
        Box::pin(async move {
            self.starts.lock().expect("starts").push(Instant::now());
            Ok(0)
        })
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn the_first_pass_runs_on_boot_and_the_next_after_the_interval() {
    let db = common::scratch("loop_interval").await;
    let pool = common::pool(&db, 2).await;
    let ends = Arc::new(Mutex::new(Vec::<Instant>::new()));
    let ends_hook = ends.clone();
    let hooks = Hooks::new().on_pass_end(Arc::new(move |_: &PassReport| {
        ends_hook.lock().expect("ends").push(Instant::now());
    }));
    let spec = SweepSpec::new("sweeptest", "row", 30, 1000, 100, Duration::from_secs(2))
        .expect("spec")
        .with_hooks(hooks);
    let clock = Clock::default();
    let (stop_tx, stop_rx) = oneshot::channel::<()>();

    let spawned = Instant::now();
    let handle = spawn(pool, spec, clock.clone(), async move {
        let _ = stop_rx.await;
    });
    tokio::time::sleep(Duration::from_millis(3500)).await;
    let _ = stop_tx.send(());
    tokio::time::timeout(Duration::from_secs(5), handle)
        .await
        .expect("the loop ends on the signal")
        .expect("no panic");

    let starts = clock.starts.lock().expect("starts").clone();
    let ends = ends.lock().expect("ends").clone();
    assert!(starts.len() >= 2, "two passes in 3.5 s: {starts:?}");
    let first = starts[0].duration_since(spawned);
    assert!(
        first < Duration::from_secs(1),
        "the pass on boot started after {first:?}"
    );
    let gap = starts[1].duration_since(ends[0]);
    assert!(
        gap >= Duration::from_millis(1900) && gap <= Duration::from_millis(2600),
        "the second pass started {gap:?} after the first ended"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn shutdown_lets_the_batch_in_flight_finish_and_starts_no_other() {
    let db = common::scratch("loop_shutdown").await;
    common::create_t(&db).await;
    common::insert_t(&db, "old-", 2500, 31).await;
    let pool = common::pool(&db, 2).await;
    let held = Arc::new(Notify::new());
    let release = Arc::new(Notify::new());
    let holds = Arc::new(AtomicU32::new(0));
    let (held_hook, release_hook, holds_hook) = (held.clone(), release.clone(), holds.clone());
    let hooks = Hooks::new().after_statement(Arc::new(move || {
        let (held, release, holds) = (held_hook.clone(), release_hook.clone(), holds_hook.clone());
        Box::pin(async move {
            holds.fetch_add(1, Ordering::SeqCst);
            held.notify_one();
            release.notified().await;
        })
    }));
    let spec = common::au5_spec().with_hooks(hooks);
    let batch = common::TBatch::default();
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let handle = spawn(pool, spec, batch.clone(), async move {
        let _ = stop_rx.await;
    });

    tokio::time::timeout(Duration::from_secs(10), held.notified())
        .await
        .expect("the first batch reached the hold");
    let before = common::count_t(&db).await;
    let _ = stop_tx.send(());
    tokio::time::sleep(Duration::from_millis(200)).await;
    release.notify_one();
    let released = Instant::now();
    tokio::time::timeout(Duration::from_secs(1), handle)
        .await
        .expect("the loop ended within 1 s of the release")
        .expect("no panic");
    let ended = released.elapsed();

    let after = common::count_t(&db).await;
    assert!(
        after == before || after == before - 1000,
        "the batch in flight was not whole: {before} before, {after} after"
    );
    assert_eq!(batch.calls(), 1, "no batch starts after the signal");
    assert_eq!(holds.load(Ordering::SeqCst), 1);
    assert!(ended < Duration::from_secs(1));
}

/// Holds its first call, then fails it with a real 1213; every later call
/// deletes as `TBatch` does. It counts the calls.
#[derive(Clone)]
struct DeadlockOnce {
    inner: common::TBatch,
    held: Arc<Notify>,
    release: Arc<Notify>,
}

impl Batch for DeadlockOnce {
    fn run<'a>(
        &'a self,
        conn: &'a mut MySqlConnection,
        cutoff: &'a Cutoff,
        limit: u32,
    ) -> BatchFuture<'a> {
        Box::pin(async move {
            if self.inner.calls.load(Ordering::SeqCst) == 0 {
                self.inner.calls.fetch_add(1, Ordering::SeqCst);
                self.held.notify_one();
                self.release.notified().await;
                sqlx::raw_sql(
                    "SIGNAL SQLSTATE '40001' SET MYSQL_ERRNO = 1213, \
                     MESSAGE_TEXT = 'injected deadlock'",
                )
                .execute(&mut *conn)
                .await?;
            }
            self.inner.run(conn, cutoff, limit).await
        })
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_shutdown_before_a_deadlock_retry_starts_no_retry() {
    let db = common::scratch("loop_stop_before_retry").await;
    common::create_t(&db).await;
    common::insert_t(&db, "old-", 2500, 31).await;
    let pool = common::pool(&db, 2).await;
    let report = Arc::new(Mutex::new(None::<PassReport>));
    let report_hook = report.clone();
    let hooks = Hooks::new().on_pass_end(Arc::new(move |r: &PassReport| {
        *report_hook.lock().expect("report") = Some(r.clone());
    }));
    let spec = common::au5_spec().with_hooks(hooks);
    let batch = DeadlockOnce {
        inner: common::TBatch::default(),
        held: Arc::new(Notify::new()),
        release: Arc::new(Notify::new()),
    };
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let handle = spawn(pool, spec, batch.clone(), async move {
        let _ = stop_rx.await;
    });

    tokio::time::timeout(Duration::from_secs(10), batch.held.notified())
        .await
        .expect("the first attempt reached the hold");
    let _ = stop_tx.send(());
    tokio::time::sleep(Duration::from_millis(200)).await;
    batch.release.notify_one();
    tokio::time::timeout(Duration::from_secs(2), handle)
        .await
        .expect("the loop ended within 2 s of the release")
        .expect("no panic");

    let report = report
        .lock()
        .expect("report")
        .clone()
        .expect("a pass ended");
    assert_eq!(report.outcome, Outcome::Capped, "{report:?}");
    assert_eq!(
        report.attempts, 1,
        "no attempt after the signal: {report:?}"
    );
    assert_eq!(report.deleted, 0);
    assert_eq!(
        batch.inner.calls(),
        1,
        "the batch ran again after the signal"
    );
    assert_eq!(common::count_t(&db).await, 2500);
}
