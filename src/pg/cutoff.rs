//! The PostgreSQL cutoff of one pass, read once from the engine's clock.
//!
//! sqlx sends PostgreSQL parameters in binary with a declared type, so a
//! text cutoff against a `timestamptz` column fails with "operator does not
//! exist". The cutoff is bound as a `timestamptz` instead, at the engine's
//! own microsecond precision. It still offers the engine's text and epoch
//! seconds, as the MariaDB [`crate::Cutoff`] does.

use sqlx::encode::IsNull;
use sqlx::error::BoxDynError;
use sqlx::postgres::types::Oid;
use sqlx::postgres::{PgArgumentBuffer, PgTypeInfo, Postgres};
use sqlx::PgConnection;

/// PostgreSQL's built-in `timestamptz` type.
const TIMESTAMPTZ: Oid = Oid(1184); // ADR-0569-EXCEPTION(CC): a catalog constant of the engine.

/// Microseconds from the Unix epoch to PostgreSQL's, 2000-01-01 00:00:00 UTC,
/// which is where a binary `timestamptz` counts from.
const PG_EPOCH_MICROS: i64 = 946_684_800_000_000; // ADR-0569-EXCEPTION(CC): a wire-format constant.

/// `now() - make_interval(days => retention_days)`, read once per pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cutoff {
    text: String,
    epoch_seconds: i64,
    epoch_micros: i64,
}

impl Cutoff {
    /// Read the cutoff from the engine's clock. `retention_days` crosses as
    /// a `bigint` and is cast by the engine, so a value past `integer` is
    /// the engine's own range error.
    pub(crate) async fn read(
        conn: &mut PgConnection,
        retention_days: u32,
    ) -> Result<Self, sqlx::Error> {
        let (text, epoch_seconds, epoch_micros): (String, i64, i64) = sqlx::query_as(
            "SELECT to_char(c, 'YYYY-MM-DD HH24:MI:SS'), \
             floor(extract(epoch FROM c))::bigint, \
             (extract(epoch FROM c) * 1000000)::bigint \
             FROM (SELECT now() - make_interval(days => $1::integer) AS c) AS cutoff",
        )
        .bind(i64::from(retention_days))
        .fetch_one(conn)
        .await?;
        Ok(Self {
            text,
            epoch_seconds,
            epoch_micros,
        })
    }

    /// The engine's text, `YYYY-MM-DD hh:mm:ss`, in the session time zone.
    pub fn as_str(&self) -> &str {
        &self.text
    }

    /// The same instant as whole epoch seconds (the floor).
    pub fn epoch_seconds(&self) -> i64 {
        self.epoch_seconds
    }

    /// The same instant as epoch microseconds, the precision the cutoff is
    /// bound at.
    pub fn epoch_micros(&self) -> i64 {
        self.epoch_micros
    }
}

impl sqlx::Type<Postgres> for Cutoff {
    fn type_info() -> PgTypeInfo {
        PgTypeInfo::with_oid(TIMESTAMPTZ)
    }
}

impl sqlx::Encode<'_, Postgres> for Cutoff {
    fn encode_by_ref(&self, buf: &mut PgArgumentBuffer) -> Result<IsNull, BoxDynError> {
        let since_pg_epoch = self.epoch_micros - PG_EPOCH_MICROS;
        <i64 as sqlx::Encode<'_, Postgres>>::encode_by_ref(&since_pg_epoch, buf)
    }
}
