//! The sweep's metrics reach the exporter a service actually serves
//! (yaadgaar 1221).
//!
//! A service's `/metrics` is the recorder `yadgar_telemetry::metrics::
//! install_prometheus` installs: a `metrics-exporter-prometheus` 0.19 recorder,
//! set on the `metrics` 0.25 global. Two semver-incompatible `metrics` crates
//! keep two separate globals, so a sweep built on another facade records into a
//! global with no recorder, and every series is silently absent from the
//! scrape. cargo-deny does not flag that.
//!
//! So this test installs the SAME exporter, at the version telemetry v0.3.0
//! uses, and asserts the three series in its render. It names no `metrics` type
//! of its own, so it compiles against whichever facade the crate links and
//! fails at run time when the two differ.
//!
//! Its own test binary: the global recorder can be set once per process.

mod common;

use std::time::Duration;

use metrics_exporter_prometheus::PrometheusBuilder;
use yadgar_sweep::{run_pass, Outcome, SweepSpec};

#[tokio::test(flavor = "multi_thread")]
async fn a_pass_reaches_the_exporter_telemetry_installs() {
    let handle = PrometheusBuilder::new()
        .install_recorder()
        .expect("the only recorder in this binary");

    let db = common::scratch("exporter").await;
    common::create_t(&db).await;
    common::insert_t(&db, "old-", 3, 31).await;
    let pool = common::pool(&db, 2).await;
    let spec =
        SweepSpec::new("taskdb", "claim", 30, 1000, 100, Duration::from_secs(3600)).expect("spec");

    let report = run_pass(&pool, &spec, &common::TBatch::default()).await;
    assert_eq!(report.outcome, Outcome::Ok);

    let out = handle.render();
    for line in [
        "yadgar_taskdb_claims_deleted_total 3",
        "yadgar_taskdb_claim_sweep_total{outcome=\"ok\"} 1",
    ] {
        assert!(
            out.lines().any(|l| l == line),
            "{line:?} is not on the exporter's scrape:\n{out}"
        );
    }
    assert!(
        out.lines()
            .any(|l| l.starts_with("yadgar_taskdb_claim_sweep_last_success_timestamp_seconds ")),
        "no last-success gauge on the exporter's scrape:\n{out}"
    );
}
