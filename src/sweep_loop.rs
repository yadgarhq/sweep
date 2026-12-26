//! The loop: a pass on boot, then a pass every `interval` after the last one
//! ends, until the shutdown signal.

use std::future::Future;

use sqlx::MySqlPool;
use tokio::sync::watch;
use tokio::task::JoinHandle;

use crate::pass::run_pass_until;
use crate::{Batch, SweepSpec};

/// Spawn the owner's sweep loop. Call it after the owner's migrations: the
/// first pass starts at once.
///
/// When `shutdown` completes, a batch in flight commits or rolls back whole,
/// no batch starts after it, and the task ends. No error ends the loop: a
/// failed pass is logged and counted, and the next tick runs.
pub fn spawn<B, S>(pool: MySqlPool, spec: SweepSpec, batch: B, shutdown: S) -> JoinHandle<()>
where
    B: Batch + 'static,
    S: Future<Output = ()> + Send + 'static,
{
    tokio::spawn(async move {
        let (tx, rx) = watch::channel(false);
        let watcher = tokio::spawn(async move {
            shutdown.await;
            let _ = tx.send(true);
        });
        run_loop(&pool, &spec, &batch, rx).await;
        watcher.abort();
    })
}

async fn run_loop<B: Batch>(
    pool: &MySqlPool,
    spec: &SweepSpec,
    batch: &B,
    mut rx: watch::Receiver<bool>,
) {
    loop {
        if *rx.borrow() {
            return;
        }
        let flag = rx.clone();
        let stop = move || *flag.borrow();
        run_pass_until(pool, spec, batch, &stop).await;
        tokio::select! {
            _ = rx.wait_for(|stopped| *stopped) => return,
            () = tokio::time::sleep(spec.interval) => {}
        }
    }
}
