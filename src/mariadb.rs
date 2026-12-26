//! The MariaDB arm (stage BC).

use sqlx::mysql::{MySql, MySqlDatabaseError};
use sqlx::MySqlConnection;

use crate::arm::{transport_class, Arm, ArmBatch};
use crate::{Batch, BatchFuture, Cutoff};

pub(crate) struct MariaDb;

impl Arm for MariaDb {
    type Db = MySql;
    type Cutoff = Cutoff;

    async fn read_cutoff(
        conn: &mut MySqlConnection,
        retention_days: u32,
    ) -> Result<Cutoff, sqlx::Error> {
        Cutoff::read(conn, retention_days).await
    }

    /// READ COMMITTED for the next transaction only (ADR-0513, never
    /// `SESSION`). If this fails, the one-shot level may be pending, so the
    /// pass closes the connection.
    async fn before_begin(conn: &mut MySqlConnection) -> Result<(), sqlx::Error> {
        sqlx::query("SET TRANSACTION ISOLATION LEVEL READ COMMITTED")
            .execute(conn)
            .await
            .map(|_| ())
    }

    fn begin_statement() -> Option<&'static str> {
        None
    }

    #[cfg(feature = "test-support")]
    async fn inject(conn: &mut MySqlConnection, inject: crate::Inject) -> Result<(), sqlx::Error> {
        let sql = match inject {
            crate::Inject::Deadlock => {
                "SIGNAL SQLSTATE '40001' SET MYSQL_ERRNO = 1213, MESSAGE_TEXT = 'injected deadlock'"
            }
            crate::Inject::LockWaitTimeout => {
                "SIGNAL SQLSTATE 'HY000' SET MYSQL_ERRNO = 1205, MESSAGE_TEXT = 'injected lock wait timeout'"
            }
        };
        sqlx::raw_sql(sql).execute(conn).await.map(|_| ())
    }

    fn error_class(error: &sqlx::Error) -> String {
        match error {
            sqlx::Error::Database(db) => match db.try_downcast_ref::<MySqlDatabaseError>() {
                Some(my) => format!("engine error {}", my.number()),
                None => "engine error".to_string(),
            },
            other => transport_class(other),
        }
    }
}

impl<B: Batch + ?Sized> ArmBatch<MariaDb> for B {
    fn run_batch<'a>(
        &'a self,
        conn: &'a mut MySqlConnection,
        cutoff: &'a Cutoff,
        limit: u32,
    ) -> BatchFuture<'a> {
        self.run(conn, cutoff, limit)
    }
}
