//! The pass: the stop rule, the cap, one cutoff per pass, and a children-first
//! erase over two tables (plan BC, criteria 1 to 4).

mod common;

use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::Arc;
use std::time::Duration;

use sqlx::{Executor, MySqlConnection};
use yadgar_sweep::{run_pass, Batch, BatchFuture, Cutoff, Hooks, Outcome, SweepSpec};

#[tokio::test(flavor = "multi_thread")]
async fn a_pass_deletes_every_old_row_in_three_batches_and_keeps_the_new() {
    let db = common::scratch("pass_basic").await;
    common::create_t(&db).await;
    common::insert_t(&db, "old-", 2500, 31).await;
    common::insert_t(&db, "new-", 3, 1).await;
    let pool = common::pool(&db, 4).await;
    let batch = common::TBatch::default();

    let report = run_pass(&pool, &common::au5_spec(), &batch).await;

    assert_eq!(report.outcome, Outcome::Ok);
    assert_eq!(report.deleted, 2500);
    assert_eq!(report.batches, 3);
    assert_eq!(batch.calls(), 3);
    assert_eq!(common::count_t(&db).await, 3);
    assert_eq!(
        common::count(&db, "SELECT COUNT(*) FROM t WHERE k LIKE 'new-%'").await,
        3
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_capped_pass_stops_at_the_cap_and_the_next_pass_finishes() {
    let db = common::scratch("pass_capped").await;
    common::create_t(&db).await;
    common::insert_t(&db, "old-", 150_000, 31).await;
    let pool = common::pool(&db, 4).await;
    let batch = common::TBatch::default();
    let spec = common::au5_spec();

    let first = run_pass(&pool, &spec, &batch).await;
    assert_eq!(first.outcome, Outcome::Capped);
    assert_eq!(first.batches, 100);
    assert_eq!(first.deleted, 100_000);
    assert_eq!(common::count_t(&db).await, 50_000);

    let second = run_pass(&pool, &spec, &batch).await;
    assert_eq!(second.outcome, Outcome::Ok);
    assert_eq!(second.deleted, 50_000);
    assert_eq!(common::count_t(&db).await, 0);
}

#[tokio::test(flavor = "multi_thread")]
async fn every_batch_of_a_pass_gets_the_cutoff_read_at_its_start() {
    let db = common::scratch("pass_cutoff").await;
    common::create_t(&db).await;
    common::insert_t(&db, "old-", 2500, 31).await;
    let pool = common::pool(&db, 4).await;
    let batch = common::TBatch::default();
    let hooks = Hooks::new().after_batch(Arc::new(|| {
        Box::pin(async { tokio::time::sleep(Duration::from_secs(2)).await })
    }));
    let spec = common::au5_spec().with_hooks(hooks);

    let expected = common::engine_cutoff(&db, 30).await;
    let report = run_pass(&pool, &spec, &batch).await;

    assert_eq!(report.outcome, Outcome::Ok);
    let cutoffs = batch.cutoffs.lock().expect("cutoffs").clone();
    assert_eq!(cutoffs.len(), 3);
    assert!(cutoffs.iter().all(|c| *c == cutoffs[0]), "{cutoffs:?}");
    assert!(
        (cutoffs[0] - expected).abs() <= 1,
        "cutoff {} against the engine's {expected}",
        cutoffs[0]
    );
}

/// Deletes up to `limit` units, children first: the child rows of the oldest
/// expired parent, then that parent once it has no child left, then the next
/// parent (wiki W11, agent-prompt AP8). It fills the batch, so a short batch
/// means nothing old is left, which is what the crate's stop rule reads.
#[derive(Default)]
struct ParentChild {
    /// The units each call returned, in order.
    returned: std::sync::Mutex<Vec<u64>>,
}

impl Batch for ParentChild {
    fn run<'a>(
        &'a self,
        conn: &'a mut MySqlConnection,
        cutoff: &'a Cutoff,
        limit: u32,
    ) -> BatchFuture<'a> {
        Box::pin(async move {
            let units = self.erase(conn, cutoff, limit).await?;
            self.returned.lock().expect("returned").push(units);
            Ok(units)
        })
    }
}

impl ParentChild {
    async fn erase(
        &self,
        conn: &mut MySqlConnection,
        cutoff: &Cutoff,
        limit: u32,
    ) -> Result<u64, sqlx::Error> {
        let mut units: u64 = 0;
        while units < u64::from(limit) {
            let parent: Option<(i64,)> = sqlx::query_as(
                "SELECT id FROM p WHERE deleted_at < ? ORDER BY deleted_at, id LIMIT 1",
            )
            .bind(cutoff)
            .fetch_optional(&mut *conn)
            .await?;
            let Some((id,)) = parent else {
                break;
            };
            let room = u64::from(limit) - units;
            let children = sqlx::query("DELETE FROM c WHERE p_id = ? LIMIT ?")
                .bind(id)
                .bind(room)
                .execute(&mut *conn)
                .await?
                .rows_affected();
            units += children;
            if children == room {
                break;
            }
            units += sqlx::query("DELETE FROM p WHERE id = ?")
                .bind(id)
                .execute(&mut *conn)
                .await?
                .rows_affected();
        }
        Ok(units)
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_children_first_erase_never_leaves_an_orphan() {
    let db = common::scratch("pass_parent_child").await;
    let mut c = common::conn(&db).await;
    c.execute(
        "CREATE TABLE p (id BIGINT PRIMARY KEY, deleted_at TIMESTAMP NULL, \
         KEY ix_p_deleted (deleted_at))",
    )
    .await
    .expect("p");
    c.execute("CREATE TABLE c (p_id BIGINT NOT NULL, n INT NOT NULL, PRIMARY KEY (p_id, n))")
        .await
        .expect("c");
    c.execute("INSERT INTO p SELECT seq, NOW() - INTERVAL 31 DAY FROM seq_1_to_3")
        .await
        .expect("parents");
    c.execute("INSERT INTO c SELECT p.id, s.seq FROM p JOIN seq_1_to_2500 s")
        .await
        .expect("children");

    let orphaned = Arc::new(AtomicBool::new(false));
    let seen = orphaned.clone();
    let db_hook = db.clone();
    let hooks = Hooks::new().after_batch(Arc::new(move || {
        let seen = seen.clone();
        let db = db_hook.clone();
        Box::pin(async move {
            let n = common::count(
                &db,
                "SELECT COUNT(*) FROM c LEFT JOIN p ON p.id = c.p_id WHERE p.id IS NULL",
            )
            .await;
            if n > 0 {
                seen.store(true, Ordering::SeqCst);
            }
        })
    }));
    let spec = SweepSpec::new(
        "sweeptest",
        "page",
        30,
        1000,
        100,
        Duration::from_secs(3600),
    )
    .expect("spec")
    .with_hooks(hooks);
    let pool = common::pool(&db, 4).await;

    let erase = ParentChild::default();
    let report = run_pass(&pool, &spec, &erase).await;

    assert_eq!(report.outcome, Outcome::Ok);
    // Criterion 2 (amended, docs#288): 3 parents of 2,500 children are 7,503
    // units, so the batch runs 8 times: 7 full ones of 1,000 and a last of 503.
    assert_eq!(report.batches, 8, "{report:?}");
    assert_eq!(report.deleted, 7503);
    let returned = erase.returned.lock().expect("returned").clone();
    let mut expected = vec![1000_u64; 7];
    expected.push(503);
    assert_eq!(returned, expected, "units each batch returned");
    assert_eq!(common::count(&db, "SELECT COUNT(*) FROM c").await, 0);
    assert_eq!(common::count(&db, "SELECT COUNT(*) FROM p").await, 0);
    assert!(
        !orphaned.load(Ordering::SeqCst),
        "a parent was gone while a child row of it remained"
    );
}

/// D67's job envelope (yaadgaar 910): the pass's one `KIND_JOB` event carries
/// the units it deleted as `rows_touched`. `current_thread`, so the pass runs
/// on this thread and the thread-local sink sees its event.
///
/// Catches: `rows_touched` fed from `batches` or `attempts`, not `deleted`.
#[tokio::test(flavor = "current_thread")]
async fn a_pass_emits_one_job_event_with_the_rows_it_deleted() {
    let db = common::scratch("pass_job_event").await;
    common::create_t(&db).await;
    common::insert_t(&db, "old-", 2500, 31).await;
    let pool = common::pool(&db, 4).await;
    let capture = Arc::new(common::Capture::default());
    let _guard = yadgar_telemetry::record::set_sink(capture.clone());

    let report = run_pass(&pool, &common::au5_spec(), &common::TBatch::default()).await;
    assert_eq!(report.outcome, Outcome::Ok);

    let lines = capture.lines();
    assert_eq!(lines.len(), 1, "one pass is one event, got: {lines:?}");
    let event: serde_json::Value = serde_json::from_str(&lines[0]).expect("JSON");
    assert_eq!(event["kind"], 4);
    assert_eq!(event["outcome"], "ok");
    assert_eq!(event["rows_touched"], 2500);
}
