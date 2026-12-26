//! The cutoff of one pass, read once from the engine's clock.
//!
//! sqlx here has neither `chrono` nor `time`, as in every consumer, so no
//! Rust type decodes a MariaDB `DATETIME`. The cutoff crosses as the engine's
//! own text (`YYYY-MM-DD hh:mm:ss`) and as epoch seconds. Bound with
//! `.bind(&cutoff)`, it is the text, which MariaDB converts to the column's
//! temporal type for `created_at < ?`, in the session time zone `NOW()` was
//! read in.

use sqlx::encode::IsNull;
use sqlx::error::BoxDynError;
use sqlx::mysql::{MySql, MySqlTypeInfo};
use sqlx::MySqlConnection;

/// `NOW() - INTERVAL retention_days DAY`, read once per pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Cutoff {
    text: String,
    epoch_seconds: i64,
}

impl Cutoff {
    /// Read the cutoff from the engine's clock.
    pub(crate) async fn read(
        conn: &mut MySqlConnection,
        retention_days: u32,
    ) -> Result<Self, sqlx::Error> {
        let (text, epoch_seconds): (String, i64) = sqlx::query_as(
            "SELECT DATE_FORMAT(c, '%Y-%m-%d %H:%i:%s'), CAST(UNIX_TIMESTAMP(c) AS SIGNED) \
             FROM (SELECT NOW() - INTERVAL ? DAY AS c) AS cutoff",
        )
        .bind(retention_days)
        .fetch_one(conn)
        .await?;
        Ok(Self {
            text,
            epoch_seconds,
        })
    }

    /// The engine's text, `YYYY-MM-DD hh:mm:ss`, in the session time zone.
    pub fn as_str(&self) -> &str {
        &self.text
    }

    /// The same instant as epoch seconds, for an owner whose column holds
    /// them (`FROM_UNIXTIME(?)` is the other way to compare).
    pub fn epoch_seconds(&self) -> i64 {
        self.epoch_seconds
    }
}

impl sqlx::Type<MySql> for Cutoff {
    fn type_info() -> MySqlTypeInfo {
        <str as sqlx::Type<MySql>>::type_info()
    }

    fn compatible(ty: &MySqlTypeInfo) -> bool {
        <str as sqlx::Type<MySql>>::compatible(ty)
    }
}

impl<'q> sqlx::Encode<'q, MySql> for Cutoff {
    fn encode_by_ref(&self, buf: &mut Vec<u8>) -> Result<IsNull, BoxDynError> {
        <&str as sqlx::Encode<'q, MySql>>::encode(self.text.as_str(), buf)
    }
}
