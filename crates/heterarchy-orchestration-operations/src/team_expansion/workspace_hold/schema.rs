//! Versioned Workspace capacity hold objects added alongside Team approval.

use crate::pg_db::Transaction;

use crate::OperationsError;

const MANIFESTS: &str = "CREATE TABLE ops_team_expansion_workspace_hold_manifests(decision_id BLOB PRIMARY KEY NOT NULL CHECK(length(decision_id)=16 AND decision_id!=zeroblob(16)),request_id BLOB NOT NULL CHECK(length(request_id)=16 AND request_id!=zeroblob(16)),workspace_id BLOB NOT NULL CHECK(length(workspace_id)=16),team_id BLOB NOT NULL CHECK(length(team_id)=16 AND team_id!=zeroblob(16)),plan_version INTEGER NOT NULL CHECK(plan_version=1),slot_count INTEGER NOT NULL CHECK(slot_count BETWEEN 1 AND 8),recorded_at_ms INTEGER NOT NULL CHECK(recorded_at_ms>=0),UNIQUE(workspace_id,team_id,decision_id),UNIQUE(workspace_id,team_id,decision_id,request_id),FOREIGN KEY(workspace_id,team_id,decision_id,request_id) REFERENCES ops_team_expansion_decisions(workspace_id,team_id,decision_id,request_id))";
const MANIFESTS_NO_UPDATE: &str = "CREATE TRIGGER ops_team_expansion_workspace_hold_manifests_no_update BEFORE UPDATE ON ops_team_expansion_workspace_hold_manifests BEGIN SELECT RAISE(ABORT,'Team expansion Workspace hold manifests are immutable'); END";
const MANIFESTS_NO_DELETE: &str = "CREATE TRIGGER ops_team_expansion_workspace_hold_manifests_no_delete BEFORE DELETE ON ops_team_expansion_workspace_hold_manifests BEGIN SELECT RAISE(ABORT,'Team expansion Workspace hold manifests are immutable'); END";

const PLANS: &str = "CREATE TABLE ops_team_expansion_workspace_hold_plans(decision_id BLOB NOT NULL CHECK(length(decision_id)=16 AND decision_id!=zeroblob(16)),ordinal INTEGER NOT NULL CHECK(ordinal BETWEEN 0 AND 7),workspace_id BLOB NOT NULL CHECK(length(workspace_id)=16),team_id BLOB NOT NULL CHECK(length(team_id)=16 AND team_id!=zeroblob(16)),target_kind INTEGER NOT NULL CHECK(target_kind IN(0,1,2)),target_profile_id BLOB CHECK(target_profile_id IS NULL OR (length(target_profile_id)=16 AND target_profile_id!=zeroblob(16))),target_participation_id BLOB CHECK(target_participation_id IS NULL OR (length(target_participation_id)=16 AND target_participation_id!=zeroblob(16))),PRIMARY KEY(decision_id,ordinal),UNIQUE(workspace_id,decision_id,ordinal),UNIQUE(workspace_id,team_id,decision_id,ordinal),FOREIGN KEY(workspace_id,team_id,decision_id) REFERENCES ops_team_expansion_workspace_hold_manifests(workspace_id,team_id,decision_id),FOREIGN KEY(workspace_id,team_id,decision_id,ordinal) REFERENCES ops_team_expansion_slots(workspace_id,team_id,decision_id,ordinal),CHECK((target_kind=0 AND target_profile_id IS NOT NULL AND target_participation_id IS NOT NULL) OR (target_kind=1 AND target_profile_id IS NOT NULL AND target_participation_id IS NULL) OR (target_kind=2 AND target_profile_id IS NULL AND target_participation_id IS NULL)))";
const PLANS_NO_UPDATE: &str = "CREATE TRIGGER ops_team_expansion_workspace_hold_plans_no_update BEFORE UPDATE ON ops_team_expansion_workspace_hold_plans BEGIN SELECT RAISE(ABORT,'Team expansion Workspace hold plans are immutable'); END";
const PLANS_NO_DELETE: &str = "CREATE TRIGGER ops_team_expansion_workspace_hold_plans_no_delete BEFORE DELETE ON ops_team_expansion_workspace_hold_plans BEGIN SELECT RAISE(ABORT,'Team expansion Workspace hold plans are immutable'); END";

const HOLD_PROFILE_INDEX: &str = "CREATE INDEX ops_team_expansion_workspace_hold_profile_idx ON ops_team_expansion_workspace_hold_plans(workspace_id,target_profile_id)";

pub(crate) const fn schema_objects() -> &'static [(&'static str, &'static str, &'static str)] {
    &[
        (
            "table",
            "ops_team_expansion_workspace_hold_manifests",
            MANIFESTS,
        ),
        (
            "trigger",
            "ops_team_expansion_workspace_hold_manifests_no_update",
            MANIFESTS_NO_UPDATE,
        ),
        (
            "trigger",
            "ops_team_expansion_workspace_hold_manifests_no_delete",
            MANIFESTS_NO_DELETE,
        ),
        ("table", "ops_team_expansion_workspace_hold_plans", PLANS),
        (
            "index",
            "ops_team_expansion_workspace_hold_profile_idx",
            HOLD_PROFILE_INDEX,
        ),
        (
            "trigger",
            "ops_team_expansion_workspace_hold_plans_no_update",
            PLANS_NO_UPDATE,
        ),
        (
            "trigger",
            "ops_team_expansion_workspace_hold_plans_no_delete",
            PLANS_NO_DELETE,
        ),
    ]
}

/// Add the new hold objects to the schema version that owns this module.
/// Existing Team expansion approvals are not backfilled or certified here.
pub(crate) fn create_schema(transaction: &Transaction<'_>) -> Result<(), OperationsError> {
    for &(_, _, sql) in schema_objects() {
        transaction.execute_batch(sql)?;
    }
    Ok(())
}
