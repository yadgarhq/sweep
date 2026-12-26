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
//! - shutdown: the batch in flight commits or rolls back whole, and no batch
//!   starts after the signal;
//! - logs of the module, the kind, the outcome and the counts only.
//!
//! It knows no table: the owner supplies a [`SweepSpec`] and one [`Batch`]
//! function that runs the owner's statement. It builds no gRPC client
//! (ADR-1619). This is the MariaDB arm (stage BC); the PostgreSQL arm is
//! stage BCP.

#![forbid(unsafe_code)]

mod batch;
mod cutoff;
#[cfg(feature = "test-support")]
mod hooks;
mod metrics;
mod pass;
mod spec;
mod sweep_loop;

pub use batch::{Batch, BatchFuture};
pub use cutoff::Cutoff;
#[cfg(feature = "test-support")]
pub use hooks::{HookFn, Hooks, Inject, PassHookFn};
pub use pass::{run_pass, Outcome, PassReport};
pub use spec::{SpecError, SweepSpec};
pub use sweep_loop::spawn;
