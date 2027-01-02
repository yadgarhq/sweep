//! `yadgar-sweep`: the shared retention-sweep loop for every `-db` (ADR-1721).
//!
//! The crate owns the loop and its policy once, for every consumer:
//!
//! - a pass on boot (the owner spawns the loop after its migrations), then a
//!   pass every `interval` after the previous one ends;
//! - one cutoff per pass, read from the engine's clock
//!   (`SELECT NOW() - INTERVAL ? DAY`), so every batch of a pass uses it;
//! - one transaction per batch at READ COMMITTED, set as ADR-0513 sets it:
//!   `SET TRANSACTION ISOLATION LEVEL READ COMMITTED` without `SESSION`, on a
//!   connection from `acquire`, before `begin`;
//! - the stop rule: a batch that deletes fewer than `batch_size` units, or
//!   `batch_cap` batches, ends the pass;
//! - the error policy: 1213 is tried at most 3 times in all per batch, 1205
//!   stops the pass at once, and an unreachable store stops the pass; none of
//!   them ends the loop or the process;
//! - the metrics, named from the owner's `module` and `kind`;
//! - one `KIND_JOB` wide event per pass (D67's job envelope), through
//!   `yadgar-telemetry`'s `job::Job`: `service` is the `module`, `tool` is
//!   `<kind>_sweep`, the outcome is the metrics' `outcome` label, and
//!   `rows_touched` is the units the pass deleted;
//! - shutdown: the batch in flight commits or rolls back whole, and no batch
//!   starts after the signal;
//! - logs of the module, the kind, the outcome and the counts only.
//!
//! It knows no table: the owner supplies a [`SweepSpec`] and one [`Batch`]
//! function that runs the owner's statement. It builds no gRPC client
//! (ADR-1619).
//!
//! Two arms share that loop and policy. The MariaDB arm (stage BC) is the
//! crate root: [`run_pass`], [`spawn`], [`Batch`] and [`Cutoff`]. The
//! PostgreSQL arm (stage BCP, for memory-db and wiki-db on PostgreSQL 17,
//! ADR-1638) is [`pg`], behind the `postgres` feature, with the same four
//! names. On PostgreSQL the cutoff is `now() - make_interval(days => $1)`,
//! SQLSTATE `40P01` is the deadlock class and `55P03` the lock-wait class, and
//! the batch's transaction opens with `BEGIN ISOLATION LEVEL READ COMMITTED`,
//! which binds that transaction only and sets no session state.

#![forbid(unsafe_code)]

mod arm;
mod batch;
mod cutoff;
#[cfg(feature = "test-support")]
mod hooks;
mod mariadb;
mod metrics;
mod pass;
#[cfg(feature = "postgres")]
pub mod pg;
mod spec;
mod sweep_loop;

pub use batch::{Batch, BatchFuture};
pub use cutoff::Cutoff;
#[cfg(feature = "test-support")]
pub use hooks::{HookFn, Hooks, Inject, PassHookFn};
pub use pass::{run_pass, Outcome, PassReport};
pub use spec::{SpecError, SweepSpec};
pub use sweep_loop::spawn;
