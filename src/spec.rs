//! What the owner supplies besides its batch function.

use std::time::Duration;

/// A refusal from [`SweepSpec::new`]. Each names the field.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
#[non_exhaustive]
pub enum SpecError {
    #[error("SweepSpec field `{field}` is 0; a sweep needs at least 1")]
    Zero { field: &'static str },

    #[error(
        "SweepSpec field `{field}` is {value:?}; it names the sweep's metrics, so it \
         must be 1 or more of a-z, 0-9 and _, starting with a letter"
    )]
    NotAMetricName { field: &'static str, value: String },
}

/// The owner's sweep: who it is and how much one pass may do.
///
/// `module` and `kind` name the metrics: `yadgar_<module>_<kind>s_deleted_total`,
/// `yadgar_<module>_<kind>_sweep_total{outcome}` and
/// `yadgar_<module>_<kind>_sweep_last_success_timestamp_seconds`.
/// `retention_days` is always the owner's knob; `batch_size`, `batch_cap` and
/// `interval` are the owner's contract constants or knobs.
#[derive(Clone)]
pub struct SweepSpec {
    pub(crate) module: String,
    pub(crate) kind: String,
    pub(crate) retention_days: u32,
    pub(crate) batch_size: u32,
    pub(crate) batch_cap: u32,
    pub(crate) interval: Duration,
    #[cfg(feature = "test-support")]
    pub(crate) hooks: Option<std::sync::Arc<crate::Hooks>>,
}

impl std::fmt::Debug for SweepSpec {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("SweepSpec")
            .field("module", &self.module)
            .field("kind", &self.kind)
            .field("retention_days", &self.retention_days)
            .field("batch_size", &self.batch_size)
            .field("batch_cap", &self.batch_cap)
            .field("interval", &self.interval)
            .finish()
    }
}

fn metric_name(field: &'static str, value: &str) -> Result<String, SpecError> {
    let mut chars = value.chars();
    let starts = chars.next().is_some_and(|c| c.is_ascii_lowercase());
    let rest = chars.all(|c| c.is_ascii_lowercase() || c.is_ascii_digit() || c == '_');
    if starts && rest {
        Ok(value.to_string())
    } else {
        Err(SpecError::NotAMetricName {
            field,
            value: value.to_string(),
        })
    }
}

fn nonzero(field: &'static str, value: u32) -> Result<u32, SpecError> {
    if value == 0 {
        Err(SpecError::Zero { field })
    } else {
        Ok(value)
    }
}

impl SweepSpec {
    /// Check and build a spec. A zero in any number, or a `module` or `kind`
    /// that cannot name a metric, is refused with the field's name.
    pub fn new(
        module: &str,
        kind: &str,
        retention_days: u32,
        batch_size: u32,
        batch_cap: u32,
        interval: Duration,
    ) -> Result<Self, SpecError> {
        if interval.is_zero() {
            return Err(SpecError::Zero { field: "interval" });
        }
        Ok(Self {
            module: metric_name("module", module)?,
            kind: metric_name("kind", kind)?,
            retention_days: nonzero("retention_days", retention_days)?,
            batch_size: nonzero("batch_size", batch_size)?,
            batch_cap: nonzero("batch_cap", batch_cap)?,
            interval,
            #[cfg(feature = "test-support")]
            hooks: None,
        })
    }

    /// The same spec with test hooks (`test-support` only).
    #[cfg(feature = "test-support")]
    pub fn with_hooks(mut self, hooks: crate::Hooks) -> Self {
        self.hooks = Some(std::sync::Arc::new(hooks));
        self
    }

    pub fn module(&self) -> &str {
        &self.module
    }

    pub fn kind(&self) -> &str {
        &self.kind
    }

    pub fn retention_days(&self) -> u32 {
        self.retention_days
    }

    pub fn batch_size(&self) -> u32 {
        self.batch_size
    }

    pub fn batch_cap(&self) -> u32 {
        self.batch_cap
    }

    pub fn interval(&self) -> Duration {
        self.interval
    }
}
