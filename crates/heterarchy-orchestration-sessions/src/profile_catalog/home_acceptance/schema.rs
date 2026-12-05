//! PostgreSQL schema management for immutable recipient Profile holds.

use postgres::GenericClient;

use super::HomeAcceptanceProfileError;
use super::sql::{DDL_STATEMENTS, PINS_TABLE_EXISTS_SQL};

pub(in crate::profile_catalog) fn create_schema(
    client: &mut impl GenericClient,
) -> Result<(), HomeAcceptanceProfileError> {
    for sql in DDL_STATEMENTS {
        client.batch_execute(sql).map_err(|error| {
            HomeAcceptanceProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile home acceptance schema",
                &error,
            ))
        })?;
    }
    Ok(())
}

pub(in crate::profile_catalog) fn validate_schema(
    client: &mut impl GenericClient,
) -> Result<(), HomeAcceptanceProfileError> {
    let exists: bool = client
        .query_one(PINS_TABLE_EXISTS_SQL, &[])
        .map_err(|error| {
            HomeAcceptanceProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile home acceptance schema",
                &error,
            ))
        })?
        .get(0);
    if !exists {
        return Err(HomeAcceptanceProfileError::Schema(
            "agent_profile_home_acceptance_pins",
        ));
    }
    Ok(())
}
