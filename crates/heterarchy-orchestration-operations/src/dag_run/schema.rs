//! Schema registration hooks for the DAG-run tables, indexes, and triggers.

use crate::OperationsError;
use crate::pg_db::Transaction;

use super::sql::{
    DAG_RUN_ACCEPTANCE_CRITERIA_IF_NOT_EXISTS_SQL, DAG_RUN_ACCEPTANCE_CRITERIA_SQL,
    DAG_RUN_CRITERION_OBSERVATIONS_IF_NOT_EXISTS_SQL, DAG_RUN_CRITERION_OBSERVATIONS_SQL,
    DAG_RUN_EVENTS_SQL, DAG_RUN_EVENTS_WORKSPACE_IDX_SQL, DAG_RUN_EXCLUDED_MODELS_SQL,
    DAG_RUN_EXECUTION_PLANS_SQL, DAG_RUN_MEMBERS_COORDINATOR_IDX_SQL,
    DAG_RUN_MEMBERS_PARENT_IDX_SQL, DAG_RUN_MEMBERS_SQL, DAG_RUN_MEMBERS_STATE_IDX_SQL,
    DAG_RUN_ORGANIZATION_BINDINGS_IF_NOT_EXISTS_SQL, DAG_RUN_ORGANIZATION_BINDINGS_SQL,
    DAG_RUN_VERDICTS_NO_DELETE_SQL, DAG_RUN_VERDICTS_NO_UPDATE_SQL, DAG_RUN_VERDICTS_PANEL_IDX_SQL,
    DAG_RUN_VERDICTS_SQL, DAG_RUN_VERIFICATION_PANEL_SEATS_SQL,
    DAG_RUN_VERIFICATION_PANELS_RUN_IDX_SQL, DAG_RUN_VERIFICATION_PANELS_SQL, DAG_RUNS_SQL,
    DAG_RUNS_WORKSPACE_IDX_SQL,
};

pub(crate) const fn schema_objects() -> &'static [(&'static str, &'static str, &'static str)] {
    &[
        ("table", "ops_dag_runs", DAG_RUNS_SQL),
        (
            "table",
            "ops_dag_run_excluded_models",
            DAG_RUN_EXCLUDED_MODELS_SQL,
        ),
        (
            "table",
            "ops_dag_run_execution_plans",
            DAG_RUN_EXECUTION_PLANS_SQL,
        ),
        (
            "table",
            "ops_dag_run_organization_bindings",
            DAG_RUN_ORGANIZATION_BINDINGS_SQL,
        ),
        (
            "index",
            "ops_dag_runs_workspace_idx",
            DAG_RUNS_WORKSPACE_IDX_SQL,
        ),
        ("table", "ops_dag_run_members", DAG_RUN_MEMBERS_SQL),
        (
            "index",
            "ops_dag_run_members_coordinator_idx",
            DAG_RUN_MEMBERS_COORDINATOR_IDX_SQL,
        ),
        (
            "index",
            "ops_dag_run_members_state_idx",
            DAG_RUN_MEMBERS_STATE_IDX_SQL,
        ),
        (
            "index",
            "ops_dag_run_members_parent_idx",
            DAG_RUN_MEMBERS_PARENT_IDX_SQL,
        ),
        ("table", "ops_dag_run_events", DAG_RUN_EVENTS_SQL),
        (
            "index",
            "ops_dag_run_events_workspace_idx",
            DAG_RUN_EVENTS_WORKSPACE_IDX_SQL,
        ),
        (
            "table",
            "ops_dag_run_verification_panels",
            DAG_RUN_VERIFICATION_PANELS_SQL,
        ),
        (
            "index",
            "ops_dag_run_verification_panels_run_idx",
            DAG_RUN_VERIFICATION_PANELS_RUN_IDX_SQL,
        ),
        (
            "table",
            "ops_dag_run_verification_panel_seats",
            DAG_RUN_VERIFICATION_PANEL_SEATS_SQL,
        ),
        ("table", "ops_dag_run_verdicts", DAG_RUN_VERDICTS_SQL),
        (
            "index",
            "ops_dag_run_verdicts_panel_idx",
            DAG_RUN_VERDICTS_PANEL_IDX_SQL,
        ),
        (
            "trigger",
            "ops_dag_run_verdicts_no_update",
            DAG_RUN_VERDICTS_NO_UPDATE_SQL,
        ),
        (
            "trigger",
            "ops_dag_run_verdicts_no_delete",
            DAG_RUN_VERDICTS_NO_DELETE_SQL,
        ),
        // Rollback note: the schema inventory is exact, so a binary that predates run
        // acceptance criteria refuses a database holding these two tables. Rolling back to such
        // a binary requires dropping `ops_dag_run_acceptance_criteria` and
        // `ops_dag_run_criterion_observations` first (their rows are lost).
        (
            "table",
            "ops_dag_run_acceptance_criteria",
            DAG_RUN_ACCEPTANCE_CRITERIA_SQL,
        ),
        (
            "table",
            "ops_dag_run_criterion_observations",
            DAG_RUN_CRITERION_OBSERVATIONS_SQL,
        ),
    ]
}

pub(crate) fn create_schema(transaction: &Transaction<'_>) -> Result<(), OperationsError> {
    for &(_, _, sql) in schema_objects() {
        transaction.execute_batch(sql)?;
    }
    Ok(())
}

pub(crate) fn ensure_pg_sidecar_tables(
    transaction: &Transaction<'_>,
) -> Result<(), OperationsError> {
    transaction.execute_batch(DAG_RUN_ORGANIZATION_BINDINGS_IF_NOT_EXISTS_SQL)?;
    transaction.execute_batch(DAG_RUN_ACCEPTANCE_CRITERIA_IF_NOT_EXISTS_SQL)?;
    transaction.execute_batch(DAG_RUN_CRITERION_OBSERVATIONS_IF_NOT_EXISTS_SQL)?;
    Ok(())
}
