//! The metrics, named from the owner's `module` and `kind` (plan BC,
//! criterion 9). Its own test binary, so a global debugging recorder sees the
//! counters whatever thread the pass runs on.

mod common;

use std::sync::OnceLock;
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use metrics::{SharedString, Unit};
use metrics_util::debugging::{DebugValue, DebuggingRecorder, Snapshotter};
use metrics_util::{CompositeKey, MetricKind};
use yadgar_sweep::{run_pass, Outcome, SweepSpec};

fn now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_secs_f64()
}

/// The one recorder of this binary, installed on first use. The two tests
/// share it and its reset-on-read snapshots, so they run one at a time.
fn snapshotter() -> &'static Snapshotter {
    static SNAP: OnceLock<Snapshotter> = OnceLock::new();
    SNAP.get_or_init(|| {
        let recorder = DebuggingRecorder::new();
        let snap = recorder.snapshotter();
        recorder
            .install()
            .expect("the only recorder in this binary");
        snap
    })
}

static ONE_AT_A_TIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

type Row = (CompositeKey, Option<Unit>, Option<SharedString>, DebugValue);

/// The value of one metric in `rows`. A snapshot RESETS counters and gauges,
/// so a test reads all three from one snapshot.
fn value<'r>(
    rows: &'r [Row],
    kind: MetricKind,
    name: &str,
    labels: &[(&str, &str)],
) -> Option<&'r DebugValue> {
    rows.iter()
        .find(|(key, _, _, _)| {
            key.kind() == kind
                && key.key().name() == name
                && labels
                    .iter()
                    .all(|(k, v)| key.key().labels().any(|l| l.key() == *k && l.value() == *v))
        })
        .map(|(_, _, _, v)| v)
}

fn counter(rows: &[Row], name: &str, labels: &[(&str, &str)]) -> u64 {
    match value(rows, MetricKind::Counter, name, labels) {
        Some(DebugValue::Counter(n)) => *n,
        _ => 0,
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_pass_moves_the_three_metrics_named_from_module_and_kind() {
    let _one = ONE_AT_A_TIME.lock().await;
    let snap = snapshotter();

    let db = common::scratch("metrics").await;
    common::create_t(&db).await;
    common::insert_t(&db, "old-", 3, 31).await;
    let pool = common::pool(&db, 2).await;
    let spec =
        SweepSpec::new("taskdb", "claim", 30, 1000, 100, Duration::from_secs(3600)).expect("spec");

    // Zero every counter: a snapshot resets what it reads.
    let _ = snap.snapshot();
    let started = now();
    let report = run_pass(&pool, &spec, &common::TBatch::default()).await;
    let ended = now();

    assert_eq!(report.outcome, Outcome::Ok);
    let rows = snap.snapshot().into_vec();
    assert_eq!(counter(&rows, "yadgar_taskdb_claims_deleted_total", &[]), 3);
    assert_eq!(
        counter(
            &rows,
            "yadgar_taskdb_claim_sweep_total",
            &[("outcome", "ok")]
        ),
        1
    );
    let Some(DebugValue::Gauge(last)) = value(
        &rows,
        MetricKind::Gauge,
        "yadgar_taskdb_claim_sweep_last_success_timestamp_seconds",
        &[],
    ) else {
        panic!("no last-success gauge");
    };
    let last = last.into_inner();

    assert!(
        last >= started.floor() && last <= ended.ceil(),
        "last success {last} is not the pass's end ({started}..{ended})"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_capped_pass_counts_its_deletes_and_leaves_the_last_success_gauge_alone() {
    let _one = ONE_AT_A_TIME.lock().await;
    let snap = snapshotter();

    let db = common::scratch("metrics_capped").await;
    common::create_t(&db).await;
    common::insert_t(&db, "old-", 2500, 31).await;
    let pool = common::pool(&db, 2).await;
    // A cap of one batch against 2,500 old rows: the pass ends `capped`.
    let spec =
        SweepSpec::new("walldb", "page", 30, 1000, 1, Duration::from_secs(3600)).expect("spec");

    // Zero every metric: a snapshot resets what it reads.
    let _ = snap.snapshot();
    let report = run_pass(&pool, &spec, &common::TBatch::default()).await;

    assert_eq!(report.outcome, Outcome::Capped, "{report:?}");
    assert_eq!(report.deleted, 1000);
    let rows = snap.snapshot().into_vec();
    assert_eq!(
        counter(&rows, "yadgar_walldb_pages_deleted_total", &[]),
        1000
    );
    assert_eq!(
        counter(
            &rows,
            "yadgar_walldb_page_sweep_total",
            &[("outcome", "capped")]
        ),
        1
    );
    assert_eq!(
        counter(
            &rows,
            "yadgar_walldb_page_sweep_total",
            &[("outcome", "ok")]
        ),
        0
    );
    // Only an `ok` pass is a success: a capped one left old rows behind, so
    // the staleness alert must keep counting from the last `ok`. The gauge is
    // either absent or still at the zero the snapshot above reset it to.
    match value(
        &rows,
        MetricKind::Gauge,
        "yadgar_walldb_page_sweep_last_success_timestamp_seconds",
        &[],
    ) {
        None => {}
        Some(DebugValue::Gauge(last)) => assert_eq!(
            last.into_inner(),
            0.0,
            "a capped pass moved the last-success gauge"
        ),
        Some(other) => panic!("the last-success metric is not a gauge: {other:?}"),
    }
}
