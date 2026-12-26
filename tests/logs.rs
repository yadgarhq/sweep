//! No key in any log: the crate logs the module, the kind, the outcome and the
//! counts only (plan BC, criterion 13). Its own test binary, so the captured
//! subscriber, with `log` bridged, sees every line the pass emits on any
//! thread.

mod common;

use std::io::Write;
use std::sync::{Arc, Mutex, OnceLock};

use yadgar_sweep::{run_pass, Hooks, Inject, Outcome};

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
