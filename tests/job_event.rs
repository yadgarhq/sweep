//! D67's job envelope: every pass emits one `KIND_JOB` wide event through
//! `yadgar-telemetry`, with the pass's outcome label and the units it deleted
//! as `rows_touched` (yaadgaar 910).
//!
//! NO ENGINE: the store here is a closed port, so the pass ends `unavailable`
//! at its cutoff read. The engine-backed half, a pass that deletes rows, is in
//! `tests/pass.rs`.
//!
//! `current_thread` on purpose: the capture sink is thread-local, and the pass
//! is awaited inline on this thread.

mod common;

use std::sync::Arc;
use std::time::Duration;

use sqlx::mysql::{MySqlConnectOptions, MySqlPoolOptions};
use yadgar_sweep::{run_pass, BatchFuture, Cutoff, Outcome, SweepSpec};
use yadgar_telemetry::record::set_sink;

/// A batch the pass never reaches: the cutoff read fails first.
struct Unreached;

impl yadgar_sweep::Batch for Unreached {
    fn run<'a>(
        &'a self,
        _tx: &'a mut sqlx::MySqlConnection,
        _cutoff: &'a Cutoff,
        _limit: u32,
    ) -> BatchFuture<'a> {
        Box::pin(async { panic!("no batch runs when the store is unreachable") })
    }
}

/// Catches: the pass emitting no event (no `Job`), the job never finished
/// (`UNRECORDED`), or `module` and `kind` in the wrong columns.
#[tokio::test(flavor = "current_thread")]
async fn an_unreachable_pass_emits_one_job_event_with_its_outcome() {
    let capture = Arc::new(common::Capture::default());
    let _guard = set_sink(capture.clone());

    // Port 1 on loopback: nothing listens, so every connect is refused.
    let pool = MySqlPoolOptions::new()
        .max_connections(1)
        .acquire_timeout(Duration::from_secs(1))
        .connect_lazy_with(MySqlConnectOptions::new().host("127.0.0.1").port(1));
    let spec =
        SweepSpec::new("sweeptest", "row", 30, 1000, 100, Duration::from_secs(3600)).expect("spec");

    let report = run_pass(&pool, &spec, &Unreached).await;
    assert_eq!(report.outcome, Outcome::Unavailable);

    let lines = capture.lines();
    assert_eq!(lines.len(), 1, "one pass is one event, got: {lines:?}");
    let event: serde_json::Value = serde_json::from_str(&lines[0]).expect("JSON");
    assert_eq!(event["kind"], 4, "KIND_JOB = 4");
    assert_eq!(event["service"], "sweeptest");
    assert_eq!(event["tool"], "row_sweep");
    assert_eq!(event["outcome"], "unavailable");
    assert_eq!(event["rows_touched"], 0);
}
