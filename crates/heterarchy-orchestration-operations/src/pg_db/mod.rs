//! Native PostgreSQL storage engine for `OperationsCatalog`.
//!
//! Hosts a synchronous `postgres::Client` on a dedicated non-Tokio OS thread,
//! provides lifetime-scoped transactions (`BEGIN` / `COMMIT` / `ROLLBACK`),
//! prepared-statement caching with OID-matched parameter binding, and
//! lexer-aware SQL/DDL/trigger translation.

mod connection;
mod error;
pub(crate) mod registry;
pub(crate) mod translate;
mod translate_ddl;
mod value;
mod worker;

pub use connection::{Connection, MappedRows, Rows, Statement, Transaction, TransactionBehavior};
pub use error::{Error, ErrorCode, OptionalExtension, PgDatabaseError};
pub use value::{
    FromPgCell, Params, ParamsFromIter, PgCell, PgParam, Row, RowIndex, ToPgParam,
    params_from_iter, types,
};

/// Re-exported `params!` macro matching `rusqlite::params!`.
pub use crate::pg_params as params;

/// Result alias for `pg_db` operations.
pub type Result<T, E = Error> = std::result::Result<T, E>;

#[cfg(test)]
mod schema_tests {
    use super::*;

    #[test]
    fn all_canonical_schema_objects_execute_cleanly_on_postgres()
    -> std::result::Result<(), Box<dyn std::error::Error>> {
        let mut conn = Connection::open_in_memory()?;
        let objects = crate::catalog::canonical_schema_objects();
        let mut tables = 0_usize;
        let mut indexes = 0_usize;
        let mut triggers = 0_usize;

        let tx = conn.transaction_with_behavior(TransactionBehavior::Immediate)?;
        for (kind, name, sql) in &objects {
            if let Err(error) = tx.execute_batch(sql) {
                return Err(format!(
                    "failed executing {kind} {name}: {error}\ntranslated: {:?}",
                    translate::translate_batch(sql)
                )
                .into());
            }
            match *kind {
                "table" => tables += 1,
                "index" => indexes += 1,
                "trigger" => triggers += 1,
                _ => {}
            }
        }
        tx.commit()?;
        assert_eq!(tables, 164);
        assert!(indexes > 0);
        assert!(triggers > 0);

        let pg_table_count: i64 = conn.query_row(
            "SELECT COUNT(*) FROM sqlite_schema WHERE type='table' AND name LIKE 'ops_%'",
            [],
            |row| row.get(0),
        )?;
        assert_eq!(usize::try_from(pg_table_count)?, tables);
        Ok(())
    }
}
