//! Test hooks (`test-support` only; no service enables the feature).
//!
//! They let a suite hold a batch open after its statement, run after each
//! committed batch, make an attempt answer 1213 or 1205, and observe each
//! pass's end. An injected error is a real engine error: the crate runs a
//! `SIGNAL` with that error number inside the batch's transaction, so the
//! classification path under test is the one production takes.

use std::collections::VecDeque;
use std::future::Future;
use std::pin::Pin;
use std::sync::{Arc, Mutex};

use sqlx::MySqlConnection;

use crate::PassReport;

/// An async hook with no arguments.
pub type HookFn = Arc<dyn Fn() -> Pin<Box<dyn Future<Output = ()> + Send>> + Send + Sync>;

/// A hook that observes a finished pass.
pub type PassHookFn = Arc<dyn Fn(&PassReport) + Send + Sync>;

/// An engine error the next attempt answers before the owner's batch runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
#[non_exhaustive]
pub enum Inject {
    /// MariaDB 1213, `ER_LOCK_DEADLOCK`.
    Deadlock,
    /// MariaDB 1205, `ER_LOCK_WAIT_TIMEOUT`.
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

    pub(crate) async fn run_injected(&self, conn: &mut MySqlConnection) -> Result<(), sqlx::Error> {
        let next = self.inject.lock().expect("hooks").pop_front();
        let sql = match next {
            None => return Ok(()),
            Some(Inject::Deadlock) => {
                "SIGNAL SQLSTATE '40001' SET MYSQL_ERRNO = 1213, MESSAGE_TEXT = 'injected deadlock'"
            }
            Some(Inject::LockWaitTimeout) => {
                "SIGNAL SQLSTATE 'HY000' SET MYSQL_ERRNO = 1205, MESSAGE_TEXT = 'injected lock wait timeout'"
            }
        };
        sqlx::raw_sql(sql).execute(conn).await.map(|_| ())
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
