//! The owner's batch function.

use std::future::Future;
use std::pin::Pin;

use sqlx::MySqlConnection;

use crate::Cutoff;

/// The future a [`Batch`] returns: the units it deleted, or the engine's error.
pub type BatchFuture<'a> = Pin<Box<dyn Future<Output = Result<u64, sqlx::Error>> + Send + 'a>>;

/// One batch of the owner's sweep.
///
/// The crate opens the transaction at READ COMMITTED and hands its connection
/// here; it commits after `run` returns `Ok`, and rolls back on `Err`. `run`
/// must not commit, roll back or change the isolation itself.
///
/// `run` deletes at most `limit` units older than `cutoff` and returns how
/// many it deleted. A unit is what the owner counts: a row for a range
/// `DELETE`, or a child row or a parent for a children-first erase, which may
/// run several statements here. **Return fewer than `limit` only when nothing
/// older than `cutoff` is left**: a short batch ends the pass.
pub trait Batch: Send + Sync {
    /// Run one batch inside the transaction the crate opened on `conn`.
    fn run<'a>(
        &'a self,
        conn: &'a mut MySqlConnection,
        cutoff: &'a Cutoff,
        limit: u32,
    ) -> BatchFuture<'a>;
}
