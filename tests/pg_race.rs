//! Every replica sweeps with no lease (ADR-1722 BGQ10), on PostgreSQL too:
//! four passes at once over the same rows end with nothing old left, every
//! pass `ok`, and no row counted twice (plan BCP, criterion 5).

mod pg_common;

use std::sync::Arc;

use sqlx::Executor;
use tokio::sync::Barrier;
use yadgar_sweep::pg::run_pass;
use yadgar_sweep::Outcome;

#[tokio::test(flavor = "multi_thread", worker_threads = 4)]
async fn four_concurrent_passes_delete_each_row_once() {
    let db = pg_common::scratch("pg_race").await;
    pg_common::create_t(&db).await;
    // `lock_timeout` 2 s on this pool's own connections only, as BC sets
    // `innodb_lock_wait_timeout` 2: a pass that waited on a peer's lock would
    // fail with 55P03 rather than hang the suite.
    let pool = pg_common::pool_options(8)
        .after_connect(|conn, _| {
            Box::pin(async move { conn.execute("SET lock_timeout = '2s'").await.map(|_| ()) })
        })
        .connect_with(pg_common::options(&db))
        .await
        .expect("pool");
    let spec = pg_common::au5_spec();

    for round in 0..6 {
        pg_common::insert_t(&db, &format!("r{round}-"), 5000, 31).await;
        let barrier = Arc::new(Barrier::new(4));
        let mut tasks = Vec::new();
        for _ in 0..4 {
            let pool = pool.clone();
            let spec = spec.clone();
            let barrier = barrier.clone();
            tasks.push(tokio::spawn(async move {
                barrier.wait().await;
                run_pass(&pool, &spec, &pg_common::TBatch::default()).await
            }));
        }
        let mut deleted = 0;
        for task in tasks {
            let report = task.await.expect("pass task");
            assert_eq!(report.outcome, Outcome::Ok, "round {round}: {report:?}");
            deleted += report.deleted;
        }
        assert_eq!(pg_common::count_t(&db).await, 0, "round {round}");
        assert_eq!(deleted, 5000, "round {round}");
    }
}
