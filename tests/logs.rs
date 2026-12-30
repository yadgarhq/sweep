//! No key in any log: the crate logs the module, the kind, the outcome and the
//! counts only (plan BC, criterion 13). Its own test binary, so the captured
//! subscriber, with `log` bridged, sees every line the pass emits on any
//! thread.

mod common;

use std::io::Write;
use std::sync::{Arc, Mutex, OnceLock};

use sqlx::MySqlConnection;
use yadgar_sweep::{run_pass, Batch, BatchFuture, Cutoff, Hooks, Inject, Outcome};

/// The two tests share one global subscriber and one buffer, so they run one
/// at a time.
static ONE_AT_A_TIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

#[derive(Clone, Default)]
struct Captured(Arc<Mutex<Vec<u8>>>);

impl Write for Captured {
    fn write(&mut self, buf: &[u8]) -> std::io::Result<usize> {
        self.0.lock().expect("captured").extend_from_slice(buf);
        Ok(buf.len())
    }
    fn flush(&mut self) -> std::io::Result<()> {
        Ok(())
    }
}

fn captured() -> &'static Captured {
    static CAPTURED: OnceLock<Captured> = OnceLock::new();
    CAPTURED.get_or_init(|| {
        let captured = Captured::default();
        let writer = captured.clone();
        tracing_log::LogTracer::init().expect("bridge log into tracing");
        let subscriber = tracing_subscriber::fmt()
            .with_max_level(tracing::Level::TRACE)
            .with_ansi(false)
            .with_writer(move || writer.clone())
            .finish();
        tracing::subscriber::set_global_default(subscriber).expect("the only subscriber");
        captured
    })
}

#[tokio::test(flavor = "multi_thread")]
async fn no_log_line_or_span_field_names_a_key() {
    let _one = ONE_AT_A_TIME.lock().await;
    let out = captured();
    let db = common::scratch("logs").await;
    common::create_t(&db).await;
    common::insert_t(&db, "secret-key-", 2500, 31).await;
    let pool = common::pool(&db, 2).await;
    out.0.lock().expect("captured").clear();

    // A refused attempt too, so the error path's lines are read as well.
    let spec = common::au5_spec().with_hooks(Hooks::new().inject([Inject::Deadlock]));
    let report = run_pass(&pool, &spec, &common::TBatch::default()).await;
    assert_eq!(report.outcome, Outcome::Ok);
    assert_eq!(report.deleted, 2500);

    let text = String::from_utf8(out.0.lock().expect("captured").clone()).expect("utf8");
    assert!(
        !text.is_empty(),
        "the capture saw nothing, so it proves nothing"
    );
    assert!(
        text.contains("sweeptest"),
        "the pass line names the module: {text}"
    );
    assert!(
        !text.contains("secret-key-"),
        "a key reached a log line:\n{text}"
    );
}

/// A batch whose statement fails with a real 1062 on a seeded key (it copies one). The engine's
/// message for it is `Duplicate entry 'secret-key-1' for key 'PRIMARY'`: it
/// quotes the key, which is what the crate must never log (yaadgaar 1206,
/// item 1). The injected SIGNAL message of the other test names no key, so
/// only a real engine error can catch a log of the message.
struct DuplicateKey;

impl Batch for DuplicateKey {
    fn run<'a>(
        &'a self,
        conn: &'a mut MySqlConnection,
        _cutoff: &'a Cutoff,
        _limit: u32,
    ) -> BatchFuture<'a> {
        Box::pin(async move {
            // The statement text holds no key: sqlx logs it, and that is not
            // the line under test.
            sqlx::query("INSERT INTO t (k, created_at) SELECT k, NOW() FROM t LIMIT 1")
                .execute(conn)
                .await?;
            Ok(1)
        })
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn an_engine_error_that_quotes_a_key_logs_its_number_and_not_the_key() {
    let _one = ONE_AT_A_TIME.lock().await;
    let out = captured();
    let db = common::scratch("logs_dup_key").await;
    common::create_t(&db).await;
    common::insert_t(&db, "secret-key-", 5, 31).await;
    let pool = common::pool(&db, 2).await;
    out.0.lock().expect("captured").clear();

    let report = run_pass(&pool, &common::au5_spec(), &DuplicateKey).await;
    assert_eq!(report.outcome, Outcome::Unavailable, "{report:?}");
    assert_eq!(report.attempts, 1);

    let text = String::from_utf8(out.0.lock().expect("captured").clone()).expect("utf8");
    assert!(
        text.contains("engine error 1062"),
        "the failed batch was not logged by its class:\n{text}"
    );
    assert!(
        !text.contains("secret-key-"),
        "an engine message that quotes a key reached a log line:\n{text}"
    );
}
