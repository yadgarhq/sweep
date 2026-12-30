//! The PostgreSQL loop: a shutdown lets the batch in flight finish whole and
//! starts no other (yaadgaar 1206, item 7; mirrors `tests/loop.rs`). The stop
//! rule is shared generic code, but `pg::spawn` is its own entry point, so
//! this proves it is wired to the same signal.

mod pg_common;

use std::sync::atomic::{AtomicU32, Ordering};
use std::sync::Arc;
use std::time::{Duration, Instant};

use tokio::sync::{oneshot, Notify};
use yadgar_sweep::pg::spawn;
use yadgar_sweep::Hooks;

#[tokio::test(flavor = "multi_thread")]
async fn shutdown_lets_the_batch_in_flight_finish_and_starts_no_other() {
    let db = pg_common::scratch("pg_loop_shutdown").await;
    pg_common::create_t(&db).await;
    pg_common::insert_t(&db, "old-", 2500, 31).await;
    let pool = pg_common::pool(&db, 2).await;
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
    let spec = pg_common::au5_spec().with_hooks(hooks);
    let batch = pg_common::TBatch::default();
    let (stop_tx, stop_rx) = oneshot::channel::<()>();
    let handle = spawn(pool, spec, batch.clone(), async move {
        let _ = stop_rx.await;
    });

    tokio::time::timeout(Duration::from_secs(10), held.notified())
        .await
        .expect("the first batch reached the hold");
    let before = pg_common::count_t(&db).await;
    let _ = stop_tx.send(());
    tokio::time::sleep(Duration::from_millis(200)).await;
    release.notify_one();
    let released = Instant::now();
    tokio::time::timeout(Duration::from_secs(1), handle)
        .await
        .expect("the loop ended within 1 s of the release")
        .expect("no panic");
    let ended = released.elapsed();

    let after = pg_common::count_t(&db).await;
    assert!(
        after == before || after == before - 1000,
        "the batch in flight was not whole: {before} before, {after} after"
    );
    assert_eq!(batch.calls(), 1, "no batch starts after the signal");
    assert_eq!(holds.load(Ordering::SeqCst), 1);
    assert!(ended < Duration::from_secs(1));
}
