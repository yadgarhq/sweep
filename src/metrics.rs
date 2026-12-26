//! The three metrics, named from the owner's `module` and `kind`.

use std::time::{SystemTime, UNIX_EPOCH};

use crate::{Outcome, PassReport, SweepSpec};

/// Record one finished pass.
pub(crate) fn record(spec: &SweepSpec, report: &PassReport) {
    let (module, kind) = (&spec.module, &spec.kind);
    metrics::counter!(format!("yadgar_{module}_{kind}s_deleted_total")).increment(report.deleted);
    metrics::counter!(
        format!("yadgar_{module}_{kind}_sweep_total"),
        "outcome" => report.outcome.as_str()
    )
    .increment(1);
    if report.outcome == Outcome::Ok {
        let now = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|d| d.as_secs_f64())
            .unwrap_or_default();
        metrics::gauge!(format!(
            "yadgar_{module}_{kind}_sweep_last_success_timestamp_seconds"
        ))
        .set(now);
    }
}
