//! Every replica sweeps with no lease (ADR-1722 BGQ10): four passes at once
//! over the same rows end with nothing old left, every pass `ok`, and no row
//! counted twice (plan BC, criterion 10).

mod common;

use std::sync::Arc;
use std::time::Duration;

use sqlx::mysql::MySqlPoolOptions;
use sqlx::Executor;
use tokio::sync::Barrier;
use yadgar_sweep::{run_pass, Outcome};

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn four_concurrent_passes_delete_each_row_once() {
    let db = common::scratch("race").await;
    common::create_t(&db).await;
    // `innodb_lock_wait_timeout` 2 at SESSION level on this pool's own
    // connections only: the other suites share the engine.
    let pool = MySqlPoolOptions::new()
        .max_connections(8)
        .acquire_timeout(Duration::from_secs(20))
        .after_connect(|conn, _| {
            Box::pin(async move {
                conn.execute("SET SESSION innodb_lock_wait_timeout = 2")
                    .await
                    .map(|_| ())
            })
        })
        .connect_with(common::options(&db))
        .await
        .expect("pool");
    let spec = common::au5_spec();

    for round in 0..6 {
        common::insert_t(&db, &format!("r{round}-"), 5000, 31).await;
        let barrier = Arc::new(Barrier::new(4));
        let mut tasks = Vec::new();
        for _ in 0..4 {
            let pool = pool.clone();
            let spec = spec.clone();
            let barrier = barrier.clone();
            tasks.push(tokio::spawn(async move {
                barrier.wait().await;
                run_pass(&pool, &spec, &common::TBatch::default()).await
            }));
        }
        let mut deleted = 0;
        for task in tasks {
            let report = task.await.expect("pass task");
            assert_eq!(report.outcome, Outcome::Ok, "round {round}: {report:?}");
            deleted += report.deleted;
        }
        assert_eq!(common::count_t(&db).await, 0, "round {round}");
        assert_eq!(deleted, 5000, "round {round}");
    }
}
