//! The metrics, named from the owner's `module` and `kind` (plan BC,
//! criterion 9). Its own test binary, so a global debugging recorder sees the
//! counters whatever thread the pass runs on.

mod common;

use std::time::{Duration, SystemTime, UNIX_EPOCH};

use metrics::{SharedString, Unit};
use metrics_util::debugging::{DebugValue, DebuggingRecorder};
use metrics_util::{CompositeKey, MetricKind};
use yadgar_sweep::{run_pass, Outcome, SweepSpec};

fn now() -> f64 {
    SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .expect("clock")
        .as_secs_f64()
}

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
    let recorder = DebuggingRecorder::new();
    let snap = recorder.snapshotter();
    recorder
        .install()
        .expect("the only recorder in this binary");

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
