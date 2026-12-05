//! Canonical PostgreSQL schema management for logical Session acceptance pins.

use postgres::GenericClient;

use super::HomeAcceptanceSessionError;
use crate::catalog::sql::{HOME_ACCEPTANCE_DDL_STATEMENTS, HOME_ACCEPTANCE_PINS_TABLE_EXISTS_SQL};

pub(in crate::catalog) fn create_schema(
    client: &mut impl GenericClient,
) -> Result<(), HomeAcceptanceSessionError> {
    for sql in HOME_ACCEPTANCE_DDL_STATEMENTS {
        client.batch_execute(sql).map_err(|error| {
            HomeAcceptanceSessionError::Postgres(crate::pg_worker::redact_pg_error(
                "session home acceptance schema",
                &error,
            ))
        })?;
    }
    Ok(())
}

pub(in crate::catalog) fn validate_schema(
    client: &mut impl GenericClient,
) -> Result<(), HomeAcceptanceSessionError> {
    let exists: bool = client
        .query_one(HOME_ACCEPTANCE_PINS_TABLE_EXISTS_SQL, &[])
        .map_err(|error| {
            HomeAcceptanceSessionError::Postgres(crate::pg_worker::redact_pg_error(
                "session home acceptance schema",
                &error,
            ))
        })?
        .get(0);
    if !exists {
        return Err(HomeAcceptanceSessionError::Schema(
            "home_acceptance_session_pins",
        ));
    }
    Ok(())
}
