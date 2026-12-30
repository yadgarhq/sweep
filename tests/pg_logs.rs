//! No key in any log on PostgreSQL either: the pg arm logs the SQLSTATE and
//! never the message or the DETAIL, which can quote a key (yaadgaar 1206,
//! item 6; plan BCP, mirroring `tests/logs.rs`). Its own test binary, so the
//! captured subscriber, with `log` bridged, sees every line on any thread.

mod pg_common;

use std::io::Write;
use std::sync::{Arc, Mutex, OnceLock};

use sqlx::PgConnection;
use yadgar_sweep::pg::{run_pass, Batch, Cutoff};
use yadgar_sweep::{BatchFuture, Outcome};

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

/// The two tests share one global subscriber and one buffer, so they run one
/// at a time.
static ONE_AT_A_TIME: tokio::sync::Mutex<()> = tokio::sync::Mutex::const_new(());

/// A batch that raises SQLSTATE `XX000` with a key in the MESSAGE and another
/// in the DETAIL: both fields PostgreSQL sends to the client.
struct RaiseWithKeys;

impl Batch for RaiseWithKeys {
    fn run<'a>(
        &'a self,
        conn: &'a mut PgConnection,
        _cutoff: &'a Cutoff,
        _limit: u32,
    ) -> BatchFuture<'a> {
        Box::pin(async move {
            // The keys come from the table, so the statement text, which sqlx
            // logs, holds none.
            sqlx::raw_sql(
                "DO $$ BEGIN RAISE EXCEPTION USING ERRCODE = 'XX000', \
                 MESSAGE = 'boom ' || (SELECT min(k) FROM t), \
                 DETAIL = 'dup ' || (SELECT max(k) FROM t); END $$",
            )
            .execute(conn)
            .await?;
            Ok(1)
        })
    }
}

/// A batch whose statement fails with a real 23505 on a seeded key.
struct DuplicateKey;

impl Batch for DuplicateKey {
    fn run<'a>(
        &'a self,
        conn: &'a mut PgConnection,
        _cutoff: &'a Cutoff,
        _limit: u32,
    ) -> BatchFuture<'a> {
        Box::pin(async move {
            // The statement text holds no key: sqlx logs it, and that is not
            // the line under test.
            sqlx::query("INSERT INTO t (k, created_at) SELECT k, now() FROM t LIMIT 1")
                .execute(conn)
                .await?;
            Ok(1)
        })
    }
}

#[tokio::test(flavor = "multi_thread")]
async fn a_raised_message_and_detail_that_quote_keys_never_reach_a_log_line() {
    let _one = ONE_AT_A_TIME.lock().await;
    let out = captured();
    let db = pg_common::scratch("pg_logs_raise").await;
    pg_common::create_t(&db).await;
    pg_common::insert_t(&db, "secret-key-", 5, 31).await;
    let pool = pg_common::pool(&db, 2).await;
    out.0.lock().expect("captured").clear();

    let report = run_pass(&pool, &pg_common::au5_spec(), &RaiseWithKeys).await;
    assert_eq!(report.outcome, Outcome::Unavailable, "{report:?}");

    let text = String::from_utf8(out.0.lock().expect("captured").clone()).expect("utf8");
    assert!(
        text.contains("engine error XX000"),
        "the failed batch was not logged by its SQLSTATE:\n{text}"
    );
    assert!(
        !text.contains("secret-key-"),
        "a PostgreSQL message or detail reached a log line:\n{text}"
    );
}

#[tokio::test(flavor = "multi_thread")]
async fn a_duplicate_key_on_a_seeded_key_logs_its_sqlstate_and_not_the_key() {
    let _one = ONE_AT_A_TIME.lock().await;
    let out = captured();
    let db = pg_common::scratch("pg_logs_dup").await;
    pg_common::create_t(&db).await;
    pg_common::insert_t(&db, "secret-key-", 5, 31).await;
    let pool = pg_common::pool(&db, 2).await;
    out.0.lock().expect("captured").clear();

    let report = run_pass(&pool, &pg_common::au5_spec(), &DuplicateKey).await;
    assert_eq!(report.outcome, Outcome::Unavailable, "{report:?}");

    let text = String::from_utf8(out.0.lock().expect("captured").clone()).expect("utf8");
    assert!(
        text.contains("engine error 23505"),
        "the failed batch was not logged by its SQLSTATE:\n{text}"
    );
    assert!(
        !text.contains("secret-key-"),
        "a key reached a log line:\n{text}"
    );
}
