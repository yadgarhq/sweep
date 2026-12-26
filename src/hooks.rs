//! Test hooks (`test-support` only; no service enables the feature).
//!
//! They let a suite hold a batch open after its statement, run after each
//! committed batch, make an attempt answer 1213 or 1205, and observe each
//! pass's end. An injected error is a real engine error raised inside the
//! batch's transaction (a `SIGNAL` with the error number on MariaDB, a
//! `RAISE` with the SQLSTATE on PostgreSQL), so the classification path under
//! test is the one production takes.

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use crate::PassReport;

/// An async hook with no arguments.
pub type HookFn = Arc<dyn Fn() -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

/// A hook that observes a finished pass.
pub type PassHookFn = Arc<dyn Fn(&PassReport) + Send + Sync>;

/// An engine error the next attempt answers before the owner's batch runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Inject {
    /// MariaDB 1213, `ER_LOCK_DEADLOCK`; PostgreSQL SQLSTATE 40P01,
    /// `deadlock_detected`.
    Deadlock,
    /// MariaDB 1205, `ER_LOCK_WAIT_TIMEOUT`; PostgreSQL SQLSTATE 55P03,
    /// `lock_not_available`.
    LockWaitTimeout,
}

/// The hooks one spec carries. Build with [`Hooks::new`] and the setters.
#[derive(Default)]
pub struct Hooks {
    inject: Mutex<VecDeque<Inject>>,
    after_statement: Option<HookFn>,
    after_batch: Option<HookFn>,
    on_pass_end: Option<PassHookFn>,
}

impl Hooks {
    pub fn new() -> Self {
        Self::default()
    }

    /// The next attempts answer these errors, one per attempt, in order.
    pub fn inject(self, errors: impl IntoIterator<Item = Inject>) -> Self {
        self.inject.lock().expect("hooks").extend(errors);
        self
    }

    /// Runs after the owner's batch returns and before the commit.
    pub fn after_statement(mut self, hook: HookFn) -> Self {
        self.after_statement = Some(hook);
        self
    }

    /// Runs after each committed batch, before the next one.
    pub fn after_batch(mut self, hook: HookFn) -> Self {
        self.after_batch = Some(hook);
        self
    }

    /// Runs when a pass ends, with its report.
    pub fn on_pass_end(mut self, hook: PassHookFn) -> Self {
        self.on_pass_end = Some(hook);
        self
    }

    pub(crate) async fn run_injected<A: crate::arm::Arm>(
        &self,
        conn: &mut <A::Db as sqlx::Database>::Connection,
    ) -> Result<(), sqlx::Error> {
        let next = self.inject.lock().expect("hooks").pop_front();
        match next {
            None => Ok(()),
            Some(inject) => A::inject(conn, inject).await,
        }
    }

    pub(crate) async fn after_statement_hook(&self) {
        if let Some(hook) = &self.after_statement {
            hook().await;
        }
    }

    pub(crate) async fn after_batch_hook(&self) {
        if let Some(hook) = &self.after_batch {
            hook().await;
        }
    }

    pub(crate) fn pass_end_hook(&self, report: &PassReport) {
        if let Some(hook) = &self.on_pass_end {
            hook(report);
        }
    }
}
