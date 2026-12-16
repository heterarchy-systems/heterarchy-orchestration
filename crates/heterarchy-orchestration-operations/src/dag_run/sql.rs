//! Domain SQL definitions for DAG runs, flat `(dag_run_id, seq)` structured events,
//! members, two-phase watermarks, and lineage-separated adversarial verifier panels.

use crate::static_sql::StaticSql;

pub(super) const DAG_RUNS_SQL: &str = StaticSql::ddl(
    "CREATE TABLE ops_dag_runs (dag_run_id BLOB PRIMARY KEY NOT NULL CHECK(length(dag_run_id)=16 AND dag_run_id!=zeroblob(16)), workspace_id BLOB NOT NULL CHECK(length(workspace_id)=16 AND workspace_id!=zeroblob(16)), request_id BLOB NOT NULL UNIQUE CHECK(length(request_id)=16 AND request_id!=zeroblob(16)), payload_digest BLOB NOT NULL CHECK(length(payload_digest)=32 AND payload_digest!=zeroblob(32)), title TEXT NOT NULL CHECK(length(trim(title))>=1 AND length(CAST(title AS BLOB)) BETWEEN 1 AND 256), state TEXT NOT NULL CHECK(state IN('ACTIVE','CONVERGING','CANDIDATE_READY','SETTLED','ABORTED')), max_members INTEGER NOT NULL CHECK(max_members BETWEEN 1 AND 256), max_spawn_depth INTEGER NOT NULL CHECK(max_spawn_depth BETWEEN 0 AND 4), max_total_turns INTEGER NOT NULL CHECK(max_total_turns BETWEEN 1 AND 100000), total_turns_used INTEGER NOT NULL DEFAULT 0 CHECK(total_turns_used>=0 AND total_turns_used<=max_total_turns), required_verifier_quorum INTEGER NOT NULL CHECK(required_verifier_quorum BETWEEN 1 AND 16 AND required_verifier_quorum<=max_members), baseline_commit_oid TEXT NOT NULL CHECK(length(CAST(baseline_commit_oid AS BLOB)) BETWEEN 40 AND 64), baseline_tree_blake3 BLOB NOT NULL CHECK(length(baseline_tree_blake3)=32 AND baseline_tree_blake3!=zeroblob(32)), converged_commit_oid TEXT CHECK(converged_commit_oid IS NULL OR length(CAST(converged_commit_oid AS BLOB)) BETWEEN 40 AND 64), converged_tree_blake3 BLOB CHECK(converged_tree_blake3 IS NULL OR (length(converged_tree_blake3)=32 AND converged_tree_blake3!=zeroblob(32))), converged_diff_digest BLOB CHECK(converged_diff_digest IS NULL OR (length(converged_diff_digest)=32 AND converged_diff_digest!=zeroblob(32))), settlement_request_id BLOB CHECK(settlement_request_id IS NULL OR (length(settlement_request_id)=16 AND settlement_request_id!=zeroblob(16))), revision INTEGER NOT NULL CHECK(revision>=1), created_at_ms INTEGER NOT NULL CHECK(created_at_ms>=0), updated_at_ms INTEGER NOT NULL CHECK(updated_at_ms>=created_at_ms), CHECK((converged_commit_oid IS NULL AND converged_tree_blake3 IS NULL AND converged_diff_digest IS NULL) OR (converged_commit_oid IS NOT NULL AND converged_tree_blake3 IS NOT NULL AND converged_diff_digest IS NOT NULL)), CHECK((state IN('ACTIVE','CONVERGING') AND converged_commit_oid IS NULL) OR (state IN('CANDIDATE_READY','SETTLED') AND converged_commit_oid IS NOT NULL) OR state='ABORTED'), CHECK((state='SETTLED' AND settlement_request_id IS NOT NULL) OR (state!='SETTLED' AND settlement_request_id IS NULL)))",
)
.as_str();

pub(super) const DAG_RUNS_WORKSPACE_IDX_SQL: &str = StaticSql::ddl(
    "CREATE INDEX ops_dag_runs_workspace_idx ON ops_dag_runs(workspace_id,state,created_at_ms,dag_run_id)",
)
.as_str();

pub(super) const DAG_RUN_EXCLUDED_MODELS_SQL: &str = StaticSql::ddl(
    "CREATE TABLE ops_dag_run_excluded_models (dag_run_id BLOB NOT NULL REFERENCES ops_dag_runs(dag_run_id), model_id TEXT NOT NULL CHECK(length(trim(model_id)) BETWEEN 1 AND 256 AND instr(model_id,char(0))=0), PRIMARY KEY(dag_run_id,model_id))",
)
.as_str();

pub(super) const DAG_RUN_EXECUTION_PLANS_SQL: &str = StaticSql::ddl(
    "CREATE TABLE ops_dag_run_execution_plans (dag_run_id BLOB PRIMARY KEY NOT NULL REFERENCES ops_dag_runs(dag_run_id) CHECK(length(dag_run_id)=16 AND dag_run_id!=zeroblob(16)), execution_plan TEXT NOT NULL CHECK(execution_plan IN('GRAPH')), staffing_policy TEXT NOT NULL CHECK(staffing_policy IN('AUTO','MANUAL')), created_at_ms INTEGER NOT NULL CHECK(created_at_ms>=0))",
)
.as_str();

pub(super) const DAG_RUN_ORGANIZATION_BINDINGS_SQL: &str = StaticSql::ddl(
    "CREATE TABLE ops_dag_run_organization_bindings (dag_run_id BLOB PRIMARY KEY NOT NULL REFERENCES ops_dag_runs(dag_run_id) CHECK(length(dag_run_id)=16 AND dag_run_id!=zeroblob(16)), workspace_id BLOB NOT NULL CHECK(length(workspace_id)=16 AND workspace_id!=zeroblob(16)), team_id BLOB NOT NULL CHECK(length(team_id)=16 AND team_id!=zeroblob(16)), leader_participant_id BLOB NOT NULL CHECK(length(leader_participant_id)=16 AND leader_participant_id!=zeroblob(16)), leadership_revision INTEGER NOT NULL CHECK(leadership_revision>=1), bound_at_ms INTEGER NOT NULL CHECK(bound_at_ms>=0))",
)
.as_str();

pub(super) const DAG_RUN_ORGANIZATION_BINDINGS_IF_NOT_EXISTS_SQL: &str = StaticSql::ddl(
    "CREATE TABLE IF NOT EXISTS ops_dag_run_organization_bindings (dag_run_id BLOB PRIMARY KEY NOT NULL REFERENCES ops_dag_runs(dag_run_id) CHECK(length(dag_run_id)=16 AND dag_run_id!=zeroblob(16)), workspace_id BLOB NOT NULL CHECK(length(workspace_id)=16 AND workspace_id!=zeroblob(16)), team_id BLOB NOT NULL CHECK(length(team_id)=16 AND team_id!=zeroblob(16)), leader_participant_id BLOB NOT NULL CHECK(length(leader_participant_id)=16 AND leader_participant_id!=zeroblob(16)), leadership_revision INTEGER NOT NULL CHECK(leadership_revision>=1), bound_at_ms INTEGER NOT NULL CHECK(bound_at_ms>=0))",
)
.as_str();

pub(super) const DAG_RUN_ACCEPTANCE_CRITERIA_SQL: &str = StaticSql::ddl(
    "CREATE TABLE ops_dag_run_acceptance_criteria (dag_run_id BLOB NOT NULL REFERENCES ops_dag_runs(dag_run_id) CHECK(length(dag_run_id)=16 AND dag_run_id!=zeroblob(16)), criterion_id TEXT NOT NULL CHECK(length(CAST(criterion_id AS BLOB)) BETWEEN 1 AND 32), ordinal INTEGER NOT NULL CHECK(ordinal BETWEEN 0 AND 11), criterion_text TEXT NOT NULL CHECK(length(trim(criterion_text))>=1 AND length(CAST(criterion_text AS BLOB)) BETWEEN 1 AND 1600), source TEXT NOT NULL CHECK(source IN('REQUEST','COORDINATOR')), declared_at_ms INTEGER NOT NULL CHECK(declared_at_ms>=0), PRIMARY KEY(dag_run_id,criterion_id), UNIQUE(dag_run_id,ordinal))",
)
.as_str();

pub(super) const DAG_RUN_ACCEPTANCE_CRITERIA_IF_NOT_EXISTS_SQL: &str = StaticSql::ddl(
    "CREATE TABLE IF NOT EXISTS ops_dag_run_acceptance_criteria (dag_run_id BLOB NOT NULL REFERENCES ops_dag_runs(dag_run_id) CHECK(length(dag_run_id)=16 AND dag_run_id!=zeroblob(16)), criterion_id TEXT NOT NULL CHECK(length(CAST(criterion_id AS BLOB)) BETWEEN 1 AND 32), ordinal INTEGER NOT NULL CHECK(ordinal BETWEEN 0 AND 11), criterion_text TEXT NOT NULL CHECK(length(trim(criterion_text))>=1 AND length(CAST(criterion_text AS BLOB)) BETWEEN 1 AND 1600), source TEXT NOT NULL CHECK(source IN('REQUEST','COORDINATOR')), declared_at_ms INTEGER NOT NULL CHECK(declared_at_ms>=0), PRIMARY KEY(dag_run_id,criterion_id), UNIQUE(dag_run_id,ordinal))",
)
.as_str();

pub(super) const DAG_RUN_CRITERION_OBSERVATIONS_SQL: &str = StaticSql::ddl(
    "CREATE TABLE ops_dag_run_criterion_observations (dag_run_id BLOB NOT NULL CHECK(length(dag_run_id)=16 AND dag_run_id!=zeroblob(16)), observation_seq INTEGER NOT NULL CHECK(observation_seq>=1), criterion_id TEXT NOT NULL, verifier_member_id BLOB NOT NULL CHECK(length(verifier_member_id)=16 AND verifier_member_id!=zeroblob(16)), attempt_token TEXT NOT NULL CHECK(length(CAST(attempt_token AS BLOB))=6), status TEXT NOT NULL CHECK(status IN('MET','UNMET','UNOBSERVED')), evidence TEXT NOT NULL CHECK(length(CAST(evidence AS BLOB))<=512), recorded_at_ms INTEGER NOT NULL CHECK(recorded_at_ms>=0), PRIMARY KEY(dag_run_id,observation_seq), FOREIGN KEY(dag_run_id,criterion_id) REFERENCES ops_dag_run_acceptance_criteria(dag_run_id,criterion_id), FOREIGN KEY(dag_run_id,verifier_member_id) REFERENCES ops_dag_run_members(dag_run_id,member_id))",
)
.as_str();

pub(super) const DAG_RUN_CRITERION_OBSERVATIONS_IF_NOT_EXISTS_SQL: &str = StaticSql::ddl(
    "CREATE TABLE IF NOT EXISTS ops_dag_run_criterion_observations (dag_run_id BLOB NOT NULL CHECK(length(dag_run_id)=16 AND dag_run_id!=zeroblob(16)), observation_seq INTEGER NOT NULL CHECK(observation_seq>=1), criterion_id TEXT NOT NULL, verifier_member_id BLOB NOT NULL CHECK(length(verifier_member_id)=16 AND verifier_member_id!=zeroblob(16)), attempt_token TEXT NOT NULL CHECK(length(CAST(attempt_token AS BLOB))=6), status TEXT NOT NULL CHECK(status IN('MET','UNMET','UNOBSERVED')), evidence TEXT NOT NULL CHECK(length(CAST(evidence AS BLOB))<=512), recorded_at_ms INTEGER NOT NULL CHECK(recorded_at_ms>=0), PRIMARY KEY(dag_run_id,observation_seq), FOREIGN KEY(dag_run_id,criterion_id) REFERENCES ops_dag_run_acceptance_criteria(dag_run_id,criterion_id), FOREIGN KEY(dag_run_id,verifier_member_id) REFERENCES ops_dag_run_members(dag_run_id,member_id))",
)
.as_str();

pub(super) const INSERT_DAG_RUN_EXECUTION_PLAN_SQL: &str = StaticSql::dml(
    "INSERT INTO ops_dag_run_execution_plans(dag_run_id,execution_plan,staffing_policy,created_at_ms) VALUES(?1,?2,?3,?4)",
)
.as_str();

pub(super) const INSERT_DAG_RUN_EXCLUDED_MODEL_SQL: &str =
    StaticSql::dml("INSERT INTO ops_dag_run_excluded_models(dag_run_id,model_id) VALUES(?1,?2)")
        .as_str();

pub(super) const SELECT_DAG_RUN_EXCLUDED_MODELS_SQL: &str = StaticSql::dml(
    "SELECT model_id FROM ops_dag_run_excluded_models WHERE dag_run_id=?1 ORDER BY model_id ASC",
)
.as_str();

pub(super) const DAG_RUN_MEMBERS_SQL: &str = StaticSql::ddl(
    "CREATE TABLE ops_dag_run_members (member_id BLOB PRIMARY KEY NOT NULL CHECK(length(member_id)=16 AND member_id!=zeroblob(16)), dag_run_id BLOB NOT NULL REFERENCES ops_dag_runs(dag_run_id) CHECK(length(dag_run_id)=16 AND dag_run_id!=zeroblob(16)), workspace_id BLOB NOT NULL CHECK(length(workspace_id)=16 AND workspace_id!=zeroblob(16)), roster_name TEXT NOT NULL CHECK(length(trim(roster_name))>=1 AND length(CAST(roster_name AS BLOB)) BETWEEN 1 AND 128), role_kind TEXT NOT NULL CHECK(role_kind IN('COORDINATOR','WORKER','HELPER','VERIFIER','MONITOR','RESEARCHER','REVIEWER','SYNTHESIZER')), parent_member_id BLOB CHECK(parent_member_id IS NULL OR (length(parent_member_id)=16 AND parent_member_id!=zeroblob(16))), spawn_depth INTEGER NOT NULL CHECK(spawn_depth BETWEEN 0 AND 4), workspace_mode TEXT NOT NULL CHECK(workspace_mode IN('INHERIT','SHARE','BRANCH')), worktree_path TEXT CHECK(worktree_path IS NULL OR (length(worktree_path) BETWEEN 2 AND 4096 AND length(CAST(worktree_path AS BLOB)) BETWEEN 2 AND 4096 AND substr(worktree_path,1,1)='/' AND ((substr(worktree_path,1,27)!='/Volumes/256.SSD/RustBuild/' AND worktree_path!='/Volumes/256.SSD/RustBuild') OR (substr(worktree_path,1,37)='/Volumes/256.SSD/RustBuild/worktrees/' AND length(worktree_path)=147)))), member_state TEXT NOT NULL CHECK(member_state IN('WAITING','WAKE_QUEUED','WORKING','SUSPENDED_QUOTA','STOPPED','KILLED')), profile_id BLOB NOT NULL CHECK(length(profile_id)=16 AND profile_id!=zeroblob(16)), participant_id BLOB NOT NULL CHECK(length(participant_id)=16 AND participant_id!=zeroblob(16)), principal_kind INTEGER NOT NULL CHECK(principal_kind IN(0,1,2)), principal_id BLOB CHECK((principal_kind=0 AND principal_id IS NULL) OR (principal_kind IN(1,2) AND principal_id IS NOT NULL AND length(principal_id)=16 AND principal_id!=zeroblob(16))), committed_seen_seq INTEGER NOT NULL DEFAULT 0 CHECK(committed_seen_seq>=0), inflight_target_seq INTEGER NOT NULL DEFAULT 0 CHECK(inflight_target_seq>=committed_seen_seq), queued_wake_seq INTEGER NOT NULL DEFAULT 0 CHECK(queued_wake_seq>=0), active_snapshot_id BLOB CHECK(active_snapshot_id IS NULL OR (length(active_snapshot_id)=16 AND active_snapshot_id!=zeroblob(16))), attempt_epoch INTEGER NOT NULL DEFAULT 0 CHECK(attempt_epoch>=0), turns_used INTEGER NOT NULL DEFAULT 0 CHECK(turns_used>=0), last_output_commit_oid TEXT CHECK(last_output_commit_oid IS NULL OR length(CAST(last_output_commit_oid AS BLOB)) BETWEEN 40 AND 64), last_output_tree_blake3 BLOB CHECK(last_output_tree_blake3 IS NULL OR (length(last_output_tree_blake3)=32 AND last_output_tree_blake3!=zeroblob(32))), created_at_ms INTEGER NOT NULL CHECK(created_at_ms>=0), updated_at_ms INTEGER NOT NULL CHECK(updated_at_ms>=created_at_ms), UNIQUE(dag_run_id,roster_name), UNIQUE(dag_run_id,member_id), FOREIGN KEY(dag_run_id,parent_member_id) REFERENCES ops_dag_run_members(dag_run_id,member_id), CHECK((parent_member_id IS NULL AND spawn_depth=0) OR (parent_member_id IS NOT NULL AND spawn_depth BETWEEN 1 AND 4)), CHECK(role_kind!='COORDINATOR' OR (parent_member_id IS NULL AND spawn_depth=0)), CHECK(role_kind NOT IN('VERIFIER','RESEARCHER','REVIEWER','SYNTHESIZER') OR workspace_mode='INHERIT'), CHECK((member_state='WORKING' AND active_snapshot_id IS NOT NULL AND inflight_target_seq>committed_seen_seq) OR (member_state!='WORKING' AND active_snapshot_id IS NULL AND inflight_target_seq=committed_seen_seq)), CHECK(workspace_mode!='INHERIT' OR (last_output_commit_oid IS NULL AND last_output_tree_blake3 IS NULL)), CHECK((last_output_commit_oid IS NULL AND last_output_tree_blake3 IS NULL) OR (last_output_commit_oid IS NOT NULL AND last_output_tree_blake3 IS NOT NULL)))",
)
.as_str();

pub(super) const DAG_RUN_MEMBERS_COORDINATOR_IDX_SQL: &str = StaticSql::ddl(
    "CREATE UNIQUE INDEX ops_dag_run_members_coordinator_idx ON ops_dag_run_members(dag_run_id) WHERE role_kind='COORDINATOR'",
)
.as_str();

pub(super) const DAG_RUN_MEMBERS_STATE_IDX_SQL: &str = StaticSql::ddl(
    "CREATE INDEX ops_dag_run_members_state_idx ON ops_dag_run_members(dag_run_id,member_state,member_id)",
)
.as_str();

pub(super) const DAG_RUN_MEMBERS_PARENT_IDX_SQL: &str = StaticSql::ddl(
    "CREATE INDEX ops_dag_run_members_parent_idx ON ops_dag_run_members(dag_run_id,parent_member_id)",
)
.as_str();

pub(super) const DAG_RUN_EVENTS_SQL: &str = StaticSql::ddl(
    "CREATE TABLE ops_dag_run_events (dag_run_id BLOB NOT NULL REFERENCES ops_dag_runs(dag_run_id) CHECK(length(dag_run_id)=16 AND dag_run_id!=zeroblob(16)), seq INTEGER NOT NULL CHECK(seq>=1), event_id BLOB NOT NULL UNIQUE CHECK(length(event_id)=16 AND event_id!=zeroblob(16)), workspace_id BLOB NOT NULL CHECK(length(workspace_id)=16 AND workspace_id!=zeroblob(16)), author_kind TEXT NOT NULL CHECK(author_kind IN('MEMBER','SYSTEM')), author_member_id BLOB CHECK(author_member_id IS NULL OR (length(author_member_id)=16 AND author_member_id!=zeroblob(16))), author_name TEXT NOT NULL CHECK(length(trim(author_name))>=1 AND length(CAST(author_name AS BLOB)) BETWEEN 1 AND 128), author_epoch INTEGER CHECK(author_epoch IS NULL OR author_epoch>=0), body TEXT NOT NULL CHECK(length(trim(body))>=1 AND length(CAST(body AS BLOB)) BETWEEN 1 AND 16384), created_at_ms INTEGER NOT NULL CHECK(created_at_ms>=0), PRIMARY KEY(dag_run_id,seq), FOREIGN KEY(dag_run_id,author_member_id) REFERENCES ops_dag_run_members(dag_run_id,member_id), CHECK((author_kind='SYSTEM' AND author_member_id IS NULL AND author_epoch IS NULL) OR (author_kind='MEMBER' AND author_member_id IS NOT NULL AND author_epoch IS NOT NULL)))",
)
.as_str();

pub(super) const DAG_RUN_EVENTS_WORKSPACE_IDX_SQL: &str = StaticSql::ddl(
    "CREATE INDEX ops_dag_run_events_workspace_idx ON ops_dag_run_events(workspace_id,dag_run_id,seq)",
)
.as_str();

pub(super) const DAG_RUN_VERIFICATION_PANELS_SQL: &str = StaticSql::ddl(
    "CREATE TABLE ops_dag_run_verification_panels (panel_id BLOB PRIMARY KEY NOT NULL CHECK(length(panel_id)=16 AND panel_id!=zeroblob(16)), request_id BLOB NOT NULL UNIQUE CHECK(length(request_id)=16 AND request_id!=zeroblob(16)), payload_digest BLOB NOT NULL CHECK(length(payload_digest)=32 AND payload_digest!=zeroblob(32)), dag_run_id BLOB NOT NULL REFERENCES ops_dag_runs(dag_run_id) CHECK(length(dag_run_id)=16 AND dag_run_id!=zeroblob(16)), workspace_id BLOB NOT NULL CHECK(length(workspace_id)=16 AND workspace_id!=zeroblob(16)), required_quorum INTEGER NOT NULL CHECK(required_quorum BETWEEN 1 AND 16), auto_created INTEGER NOT NULL CHECK(auto_created IN(0,1)), created_at_ms INTEGER NOT NULL CHECK(created_at_ms>=0), UNIQUE(dag_run_id,panel_id))",
)
.as_str();

pub(super) const DAG_RUN_VERIFICATION_PANELS_RUN_IDX_SQL: &str = StaticSql::ddl(
    "CREATE INDEX ops_dag_run_verification_panels_run_idx ON ops_dag_run_verification_panels(dag_run_id,created_at_ms,panel_id)",
)
.as_str();

pub(super) const DAG_RUN_VERIFICATION_PANEL_SEATS_SQL: &str = StaticSql::ddl(
    "CREATE TABLE ops_dag_run_verification_panel_seats (panel_id BLOB NOT NULL CHECK(length(panel_id)=16 AND panel_id!=zeroblob(16)), dag_run_id BLOB NOT NULL CHECK(length(dag_run_id)=16 AND dag_run_id!=zeroblob(16)), member_id BLOB NOT NULL CHECK(length(member_id)=16 AND member_id!=zeroblob(16)), seat_kind TEXT NOT NULL CHECK(seat_kind IN('AUTHOR','VERIFIER')), assigned_at_ms INTEGER NOT NULL CHECK(assigned_at_ms>=0), PRIMARY KEY(panel_id,seat_kind,member_id), FOREIGN KEY(dag_run_id,panel_id) REFERENCES ops_dag_run_verification_panels(dag_run_id,panel_id), FOREIGN KEY(dag_run_id,member_id) REFERENCES ops_dag_run_members(dag_run_id,member_id))",
)
.as_str();

pub(super) const DAG_RUN_VERDICTS_SQL: &str = StaticSql::ddl(
    "CREATE TABLE ops_dag_run_verdicts (verdict_id BLOB PRIMARY KEY NOT NULL CHECK(length(verdict_id)=16 AND verdict_id!=zeroblob(16)), request_id BLOB NOT NULL UNIQUE CHECK(length(request_id)=16 AND request_id!=zeroblob(16)), payload_digest BLOB NOT NULL CHECK(length(payload_digest)=32 AND payload_digest!=zeroblob(32)), panel_id BLOB NOT NULL CHECK(length(panel_id)=16 AND panel_id!=zeroblob(16)), dag_run_id BLOB NOT NULL CHECK(length(dag_run_id)=16 AND dag_run_id!=zeroblob(16)), verifier_member_id BLOB NOT NULL CHECK(length(verifier_member_id)=16 AND verifier_member_id!=zeroblob(16)), outcome TEXT NOT NULL CHECK(outcome IN('ACCEPTED','REJECTED','NEEDS_CHANGES')), reviewed_diff_digest BLOB NOT NULL CHECK(length(reviewed_diff_digest)=32 AND reviewed_diff_digest!=zeroblob(32)), rationale TEXT NOT NULL CHECK(length(trim(rationale))>=1 AND length(CAST(rationale AS BLOB)) BETWEEN 1 AND 8192), recorded_at_ms INTEGER NOT NULL CHECK(recorded_at_ms>=0), UNIQUE(panel_id,verifier_member_id,reviewed_diff_digest), FOREIGN KEY(dag_run_id,panel_id) REFERENCES ops_dag_run_verification_panels(dag_run_id,panel_id), FOREIGN KEY(dag_run_id,verifier_member_id) REFERENCES ops_dag_run_members(dag_run_id,member_id))",
)
.as_str();

pub(super) const DAG_RUN_VERDICTS_PANEL_IDX_SQL: &str = StaticSql::ddl(
    "CREATE INDEX ops_dag_run_verdicts_panel_idx ON ops_dag_run_verdicts(panel_id,recorded_at_ms,verdict_id)",
)
.as_str();

pub(super) const DAG_RUN_VERDICTS_NO_UPDATE_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_dag_run_verdicts_no_update BEFORE UPDATE ON ops_dag_run_verdicts BEGIN SELECT RAISE(ABORT,'dag_run verdicts are immutable'); END",
)
.as_str();

pub(super) const DAG_RUN_VERDICTS_NO_DELETE_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_dag_run_verdicts_no_delete BEFORE DELETE ON ops_dag_run_verdicts BEGIN SELECT RAISE(ABORT,'dag_run verdicts are immutable'); END",
)
.as_str();

// --- DML: DAG Runs ---

pub(super) const INSERT_DAG_RUN_SQL: &str = StaticSql::dml(
    "INSERT INTO ops_dag_runs(dag_run_id,workspace_id,request_id,payload_digest,title,state,max_members,max_spawn_depth,max_total_turns,total_turns_used,required_verifier_quorum,baseline_commit_oid,baseline_tree_blake3,converged_commit_oid,converged_tree_blake3,converged_diff_digest,settlement_request_id,revision,created_at_ms,updated_at_ms) VALUES(?1,?2,?3,?4,?5,'ACTIVE',?6,?7,?8,0,?9,?10,?11,NULL,NULL,NULL,NULL,1,?12,?12)",
)
.as_str();

pub(super) const SELECT_DAG_RUN_BY_ID_SQL: &str = StaticSql::dml(
    "SELECT substr(r.dag_run_id,1,17),substr(r.workspace_id,1,17),substr(r.request_id,1,17),substr(r.payload_digest,1,33),substr(CAST(r.title AS BLOB),1,257),r.state,r.max_members,r.max_spawn_depth,r.max_total_turns,r.total_turns_used,r.required_verifier_quorum,substr(CAST(r.baseline_commit_oid AS BLOB),1,65),substr(r.baseline_tree_blake3,1,33),substr(CAST(r.converged_commit_oid AS BLOB),1,65),substr(r.converged_tree_blake3,1,33),substr(r.converged_diff_digest,1,33),substr(r.settlement_request_id,1,17),r.revision,r.created_at_ms,r.updated_at_ms,p.execution_plan,p.staffing_policy FROM ops_dag_runs r LEFT JOIN ops_dag_run_execution_plans p ON p.dag_run_id=r.dag_run_id WHERE r.workspace_id=?1 AND r.dag_run_id=?2",
)
.as_str();

pub(super) const SELECT_DAG_RUN_BY_REQUEST_ID_SQL: &str = StaticSql::dml(
    "SELECT substr(r.dag_run_id,1,17),substr(r.workspace_id,1,17),substr(r.request_id,1,17),substr(r.payload_digest,1,33),substr(CAST(r.title AS BLOB),1,257),r.state,r.max_members,r.max_spawn_depth,r.max_total_turns,r.total_turns_used,r.required_verifier_quorum,substr(CAST(r.baseline_commit_oid AS BLOB),1,65),substr(r.baseline_tree_blake3,1,33),substr(CAST(r.converged_commit_oid AS BLOB),1,65),substr(r.converged_tree_blake3,1,33),substr(r.converged_diff_digest,1,33),substr(r.settlement_request_id,1,17),r.revision,r.created_at_ms,r.updated_at_ms,p.execution_plan,p.staffing_policy FROM ops_dag_runs r LEFT JOIN ops_dag_run_execution_plans p ON p.dag_run_id=r.dag_run_id WHERE r.request_id=?1",
)
.as_str();

pub(super) const SELECT_DAG_RUNS_BY_WORKSPACE_SQL: &str = StaticSql::dml(
    "SELECT substr(r.dag_run_id,1,17),substr(r.workspace_id,1,17),substr(r.request_id,1,17),substr(r.payload_digest,1,33),substr(CAST(r.title AS BLOB),1,257),r.state,r.max_members,r.max_spawn_depth,r.max_total_turns,r.total_turns_used,r.required_verifier_quorum,substr(CAST(r.baseline_commit_oid AS BLOB),1,65),substr(r.baseline_tree_blake3,1,33),substr(CAST(r.converged_commit_oid AS BLOB),1,65),substr(r.converged_tree_blake3,1,33),substr(r.converged_diff_digest,1,33),substr(r.settlement_request_id,1,17),r.revision,r.created_at_ms,r.updated_at_ms,p.execution_plan,p.staffing_policy FROM ops_dag_runs r LEFT JOIN ops_dag_run_execution_plans p ON p.dag_run_id=r.dag_run_id WHERE r.workspace_id=?1 ORDER BY r.created_at_ms DESC, r.dag_run_id ASC LIMIT ?2",
)
.as_str();

pub(super) const UPDATE_DAG_RUN_CONVERGING_SQL: &str = StaticSql::dml(
    "UPDATE ops_dag_runs SET state='CONVERGING',revision=revision+1,updated_at_ms=?3 WHERE workspace_id=?1 AND dag_run_id=?2 AND state='ACTIVE' AND revision=?4",
)
.as_str();

pub(super) const UPDATE_DAG_RUN_CANDIDATE_READY_SQL: &str = StaticSql::dml(
    "UPDATE ops_dag_runs SET state='CANDIDATE_READY',converged_commit_oid=?3,converged_tree_blake3=?4,converged_diff_digest=?5,revision=revision+1,updated_at_ms=?6 WHERE workspace_id=?1 AND dag_run_id=?2 AND state IN('ACTIVE','CONVERGING','CANDIDATE_READY') AND revision=?7",
)
.as_str();

pub(super) const UPDATE_DAG_RUN_SETTLED_SQL: &str = StaticSql::dml(
    "UPDATE ops_dag_runs SET state='SETTLED',settlement_request_id=?3,revision=revision+1,updated_at_ms=?4 WHERE workspace_id=?1 AND dag_run_id=?2 AND state='CANDIDATE_READY' AND revision=?5",
)
.as_str();

pub(super) const UPDATE_DAG_RUN_ABORTED_SQL: &str = StaticSql::dml(
    "UPDATE ops_dag_runs SET state='ABORTED',revision=revision+1,updated_at_ms=?3 WHERE workspace_id=?1 AND dag_run_id=?2 AND state IN('ACTIVE','CONVERGING','CANDIDATE_READY') AND revision=?4",
)
.as_str();

pub(super) const EXISTS_ORPHANED_EXECUTIONS_FOR_BOOT_SWEEP_SQL: &str = StaticSql::dml(
    "SELECT EXISTS(SELECT 1 FROM ops_org_collab_sessions WHERE state IN('PLANNING','ACTIVE') UNION ALL SELECT 1 FROM ops_dag_runs r WHERE r.state IN('ACTIVE','CONVERGING') AND (EXISTS(SELECT 1 FROM ops_org_collab_team_runs tr JOIN ops_org_collab_sessions s ON s.collab_session_id=tr.collab_session_id WHERE tr.dag_run_id=r.dag_run_id AND s.state NOT IN('PLANNING','ACTIVE')) OR r.state='CONVERGING' OR (r.state='ACTIVE' AND EXISTS(SELECT 1 FROM ops_dag_run_members m WHERE m.dag_run_id=r.dag_run_id AND m.member_state IN('WORKING','WAKE_QUEUED')))))",
)
.as_str();

pub(super) const ABORT_ORPHANED_ORG_COLLAB_SESSIONS_SQL: &str = StaticSql::dml(
    "UPDATE ops_org_collab_sessions SET state='ABORTED',updated_at_ms=MAX(updated_at_ms,?1) WHERE state IN('PLANNING','ACTIVE')",
)
.as_str();

pub(super) const SELECT_ORPHANED_DAG_RUNS_FOR_BOOT_SWEEP_SQL: &str = StaticSql::dml(
    "SELECT substr(r.dag_run_id,1,17),substr(r.workspace_id,1,17),substr(r.request_id,1,17),substr(r.payload_digest,1,33),substr(CAST(r.title AS BLOB),1,257),r.state,r.max_members,r.max_spawn_depth,r.max_total_turns,r.total_turns_used,r.required_verifier_quorum,substr(CAST(r.baseline_commit_oid AS BLOB),1,65),substr(r.baseline_tree_blake3,1,33),substr(CAST(r.converged_commit_oid AS BLOB),1,65),substr(r.converged_tree_blake3,1,33),substr(r.converged_diff_digest,1,33),substr(r.settlement_request_id,1,17),r.revision,r.created_at_ms,r.updated_at_ms,p.execution_plan,p.staffing_policy FROM ops_dag_runs r LEFT JOIN ops_dag_run_execution_plans p ON p.dag_run_id=r.dag_run_id WHERE r.state IN('ACTIVE','CONVERGING') AND (EXISTS(SELECT 1 FROM ops_org_collab_team_runs tr JOIN ops_org_collab_sessions s ON s.collab_session_id=tr.collab_session_id WHERE tr.dag_run_id=r.dag_run_id AND s.state NOT IN('PLANNING','ACTIVE')) OR r.state='CONVERGING' OR (r.state='ACTIVE' AND EXISTS(SELECT 1 FROM ops_dag_run_members m WHERE m.dag_run_id=r.dag_run_id AND m.member_state IN('WORKING','WAKE_QUEUED')))) ORDER BY r.created_at_ms ASC, r.dag_run_id ASC",
)
.as_str();

pub(super) const INCREMENT_DAG_RUN_TURNS_SQL: &str = StaticSql::dml(
    "UPDATE ops_dag_runs SET total_turns_used=total_turns_used+1,revision=revision+1,updated_at_ms=?3 WHERE workspace_id=?1 AND dag_run_id=?2 AND total_turns_used<max_total_turns",
)
.as_str();

// --- DML: DAG-Run Members & Two-Phase Watermarks ---

pub(super) const COUNT_ACTIVE_DAG_RUN_MEMBERS_SQL: &str = StaticSql::dml(
    "SELECT COUNT(*) FROM ops_dag_run_members WHERE dag_run_id=?1 AND member_state!='KILLED'",
)
.as_str();

pub(super) const COUNT_TOTAL_DAG_RUN_MEMBERS_SQL: &str =
    StaticSql::dml("SELECT COUNT(*) FROM ops_dag_run_members WHERE dag_run_id=?1").as_str();

pub(super) const COUNT_WORKING_DAG_RUN_MEMBERS_SQL: &str = StaticSql::dml(
    "SELECT COUNT(*) FROM ops_dag_run_members WHERE dag_run_id=?1 AND member_state='WORKING'",
)
.as_str();

pub(super) const INSERT_DAG_RUN_MEMBER_SQL: &str = StaticSql::dml(
    "INSERT INTO ops_dag_run_members(member_id,dag_run_id,workspace_id,roster_name,role_kind,parent_member_id,spawn_depth,workspace_mode,worktree_path,member_state,profile_id,participant_id,principal_kind,principal_id,committed_seen_seq,inflight_target_seq,queued_wake_seq,active_snapshot_id,attempt_epoch,turns_used,last_output_commit_oid,last_output_tree_blake3,created_at_ms,updated_at_ms) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,'WAITING',?10,?11,?12,?13,0,0,0,NULL,0,0,NULL,NULL,?14,?14)",
)
.as_str();

pub(super) const SELECT_DAG_RUN_MEMBER_BY_ID_SQL: &str = StaticSql::dml(
    "SELECT substr(member_id,1,17),substr(dag_run_id,1,17),substr(workspace_id,1,17),substr(CAST(roster_name AS BLOB),1,129),role_kind,substr(parent_member_id,1,17),spawn_depth,workspace_mode,substr(CAST(worktree_path AS BLOB),1,4097),member_state,substr(profile_id,1,17),substr(participant_id,1,17),principal_kind,substr(principal_id,1,17),committed_seen_seq,inflight_target_seq,queued_wake_seq,substr(active_snapshot_id,1,17),attempt_epoch,turns_used,substr(CAST(last_output_commit_oid AS BLOB),1,65),substr(last_output_tree_blake3,1,33),created_at_ms,updated_at_ms FROM ops_dag_run_members WHERE dag_run_id=?1 AND member_id=?2",
)
.as_str();

pub(super) const SELECT_DAG_RUN_MEMBER_BY_ROSTER_SQL: &str = StaticSql::dml(
    "SELECT substr(member_id,1,17),substr(dag_run_id,1,17),substr(workspace_id,1,17),substr(CAST(roster_name AS BLOB),1,129),role_kind,substr(parent_member_id,1,17),spawn_depth,workspace_mode,substr(CAST(worktree_path AS BLOB),1,4097),member_state,substr(profile_id,1,17),substr(participant_id,1,17),principal_kind,substr(principal_id,1,17),committed_seen_seq,inflight_target_seq,queued_wake_seq,substr(active_snapshot_id,1,17),attempt_epoch,turns_used,substr(CAST(last_output_commit_oid AS BLOB),1,65),substr(last_output_tree_blake3,1,33),created_at_ms,updated_at_ms FROM ops_dag_run_members WHERE dag_run_id=?1 AND roster_name=?2",
)
.as_str();

pub(super) const SELECT_DAG_RUN_MEMBERS_BY_RUN_SQL: &str = StaticSql::dml(
    "SELECT substr(member_id,1,17),substr(dag_run_id,1,17),substr(workspace_id,1,17),substr(CAST(roster_name AS BLOB),1,129),role_kind,substr(parent_member_id,1,17),spawn_depth,workspace_mode,substr(CAST(worktree_path AS BLOB),1,4097),member_state,substr(profile_id,1,17),substr(participant_id,1,17),principal_kind,substr(principal_id,1,17),committed_seen_seq,inflight_target_seq,queued_wake_seq,substr(active_snapshot_id,1,17),attempt_epoch,turns_used,substr(CAST(last_output_commit_oid AS BLOB),1,65),substr(last_output_tree_blake3,1,33),created_at_ms,updated_at_ms FROM ops_dag_run_members WHERE dag_run_id=?1 ORDER BY spawn_depth ASC, created_at_ms ASC, member_id ASC LIMIT ?2",
)
.as_str();

pub(super) const SELECT_WAKE_QUEUED_DAG_RUN_MEMBERS_SQL: &str = StaticSql::dml(
    "SELECT substr(member_id,1,17),substr(dag_run_id,1,17),substr(workspace_id,1,17),substr(CAST(roster_name AS BLOB),1,129),role_kind,substr(parent_member_id,1,17),spawn_depth,workspace_mode,substr(CAST(worktree_path AS BLOB),1,4097),member_state,substr(profile_id,1,17),substr(participant_id,1,17),principal_kind,substr(principal_id,1,17),committed_seen_seq,inflight_target_seq,queued_wake_seq,substr(active_snapshot_id,1,17),attempt_epoch,turns_used,substr(CAST(last_output_commit_oid AS BLOB),1,65),substr(last_output_tree_blake3,1,33),created_at_ms,updated_at_ms FROM ops_dag_run_members WHERE dag_run_id=?1 AND member_state='WAKE_QUEUED' ORDER BY spawn_depth DESC, updated_at_ms ASC, member_id ASC LIMIT ?2",
)
.as_str();

pub(super) const UPDATE_DAG_RUN_MEMBER_ADVANCE_QUEUED_WAKE_SEQ_SQL: &str = StaticSql::dml(
    "UPDATE ops_dag_run_members SET queued_wake_seq=MAX(queued_wake_seq,?3),updated_at_ms=MAX(updated_at_ms,?4) WHERE dag_run_id=?1 AND member_id=?2 AND member_state!='KILLED'",
)
.as_str();

pub(super) const UPDATE_DAG_RUN_MEMBER_WAKE_QUEUED_SQL: &str = StaticSql::dml(
    "UPDATE ops_dag_run_members SET member_state='WAKE_QUEUED',updated_at_ms=?3 WHERE dag_run_id=?1 AND member_id=?2 AND member_state='WAITING'",
)
.as_str();

pub(super) const QUIESCE_DAG_RUN_WAKE_QUEUED_MEMBERS_SQL: &str = StaticSql::dml(
    "UPDATE ops_dag_run_members SET member_state='WAITING',inflight_target_seq=committed_seen_seq,queued_wake_seq=committed_seen_seq,active_snapshot_id=NULL,updated_at_ms=MAX(updated_at_ms,?2) WHERE dag_run_id=?1 AND member_state='WAKE_QUEUED' AND active_snapshot_id IS NULL",
)
.as_str();

pub(super) const UPDATE_DAG_RUN_MEMBER_CLAIM_WORKING_SQL: &str = StaticSql::dml(
    "UPDATE ops_dag_run_members SET member_state='WORKING',active_snapshot_id=?3,inflight_target_seq=?4,attempt_epoch=attempt_epoch+1,updated_at_ms=?5 WHERE dag_run_id=?1 AND member_id=?2 AND member_state='WAKE_QUEUED' AND active_snapshot_id IS NULL",
)
.as_str();

pub(super) const UPDATE_DAG_RUN_MEMBER_COMPLETE_TURN_SQL: &str = StaticSql::dml(
    "UPDATE ops_dag_run_members SET member_state=?4,committed_seen_seq=?5,inflight_target_seq=?5,queued_wake_seq=MAX(queued_wake_seq,?5),active_snapshot_id=NULL,turns_used=turns_used+1,last_output_commit_oid=?6,last_output_tree_blake3=?7,updated_at_ms=?8 WHERE dag_run_id=?1 AND member_id=?2 AND member_state='WORKING' AND active_snapshot_id=?3",
)
.as_str();

pub(super) const UPDATE_DAG_RUN_MEMBER_FAIL_OR_SUSPEND_SQL: &str = StaticSql::dml(
    "UPDATE ops_dag_run_members SET member_state=?4,inflight_target_seq=committed_seen_seq,active_snapshot_id=NULL,turns_used=turns_used+?5,updated_at_ms=?6 WHERE dag_run_id=?1 AND member_id=?2 AND member_state='WORKING' AND active_snapshot_id=?3",
)
.as_str();

pub(super) const UPDATE_DAG_RUN_MEMBER_PROFILE_REQUEUE_SQL: &str = StaticSql::dml(
    "UPDATE ops_dag_run_members SET profile_id=?3,member_state=?4,attempt_epoch=attempt_epoch+1,updated_at_ms=?5 WHERE dag_run_id=?1 AND member_id=?2 AND member_state='SUSPENDED_QUOTA' AND profile_id=?6",
)
.as_str();

pub(super) const UPDATE_DAG_RUN_MEMBER_KILL_SQL: &str = StaticSql::dml(
    "UPDATE ops_dag_run_members SET member_state='KILLED',inflight_target_seq=committed_seen_seq,active_snapshot_id=NULL,updated_at_ms=?3 WHERE dag_run_id=?1 AND member_id=?2 AND member_state!='KILLED'",
)
.as_str();

// --- DML: DAG-Run Events ---

pub(super) const SELECT_NEXT_DAG_RUN_EVENT_SEQ_SQL: &str =
    StaticSql::dml("SELECT COALESCE(MAX(seq),0) FROM ops_dag_run_events WHERE dag_run_id=?1")
        .as_str();

pub(super) const INSERT_DAG_RUN_EVENT_SQL: &str = StaticSql::dml(
    "INSERT INTO ops_dag_run_events(dag_run_id,seq,event_id,workspace_id,author_kind,author_member_id,author_name,author_epoch,body,created_at_ms) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
)
.as_str();

pub(super) const SELECT_DAG_RUN_EVENT_BY_ID_SQL: &str = StaticSql::dml(
    "SELECT substr(event_id,1,17),substr(workspace_id,1,17),substr(dag_run_id,1,17),seq,author_kind,substr(author_member_id,1,17),substr(CAST(author_name AS BLOB),1,129),author_epoch,substr(CAST(body AS BLOB),1,16385),created_at_ms FROM ops_dag_run_events WHERE event_id=?1",
)
.as_str();

pub(super) const SELECT_DAG_RUN_EVENTS_SINCE_SQL: &str = StaticSql::dml(
    "SELECT substr(event_id,1,17),substr(workspace_id,1,17),substr(dag_run_id,1,17),seq,author_kind,substr(author_member_id,1,17),substr(CAST(author_name AS BLOB),1,129),author_epoch,substr(CAST(body AS BLOB),1,16385),created_at_ms FROM ops_dag_run_events WHERE workspace_id=?1 AND dag_run_id=?2 AND seq>?3 ORDER BY seq ASC LIMIT ?4",
)
.as_str();

pub(super) const SELECT_DAG_RUN_EVENTS_RECENT_SQL: &str = StaticSql::dml(
    "SELECT substr(event_id,1,17),substr(workspace_id,1,17),substr(dag_run_id,1,17),seq,author_kind,substr(author_member_id,1,17),substr(CAST(author_name AS BLOB),1,129),author_epoch,substr(CAST(body AS BLOB),1,16385),created_at_ms FROM ops_dag_run_events WHERE workspace_id=?1 AND dag_run_id=?2 ORDER BY seq DESC LIMIT ?3",
)
.as_str();

pub(super) const SELECT_DAG_RUN_TURN_CLAIM_EVENTS_SQL: &str = StaticSql::dml(
    "SELECT substr(event_id,1,17),substr(workspace_id,1,17),substr(dag_run_id,1,17),seq,author_kind,substr(author_member_id,1,17),substr(CAST(author_name AS BLOB),1,129),author_epoch,substr(CAST(body AS BLOB),1,16385),created_at_ms FROM ops_dag_run_events WHERE dag_run_id=?1 AND seq>?2 ORDER BY seq ASC LIMIT ?3",
)
.as_str();

// --- DML: Verification Panels & Verdicts ---

pub(super) const INSERT_DAG_RUN_VERIFICATION_PANEL_SQL: &str = StaticSql::dml(
    "INSERT INTO ops_dag_run_verification_panels(panel_id,request_id,payload_digest,dag_run_id,workspace_id,required_quorum,auto_created,created_at_ms) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
)
.as_str();

pub(super) const INSERT_DAG_RUN_PANEL_SEAT_SQL: &str = StaticSql::dml(
    "INSERT OR IGNORE INTO ops_dag_run_verification_panel_seats(panel_id,dag_run_id,member_id,seat_kind,assigned_at_ms) VALUES(?1,?2,?3,?4,?5)",
)
.as_str();

pub(super) const SELECT_DAG_RUN_PANEL_BY_ID_SQL: &str = StaticSql::dml(
    "SELECT substr(panel_id,1,17),substr(request_id,1,17),substr(payload_digest,1,33),substr(dag_run_id,1,17),substr(workspace_id,1,17),required_quorum,auto_created,created_at_ms FROM ops_dag_run_verification_panels WHERE dag_run_id=?1 AND panel_id=?2",
)
.as_str();

pub(super) const SELECT_DAG_RUN_PANEL_BY_REQUEST_ID_SQL: &str = StaticSql::dml(
    "SELECT substr(panel_id,1,17),substr(request_id,1,17),substr(payload_digest,1,33),substr(dag_run_id,1,17),substr(workspace_id,1,17),required_quorum,auto_created,created_at_ms FROM ops_dag_run_verification_panels WHERE request_id=?1",
)
.as_str();

pub(super) const SELECT_LATEST_DAG_RUN_PANEL_BY_RUN_SQL: &str = StaticSql::dml(
    "SELECT substr(panel_id,1,17),substr(request_id,1,17),substr(payload_digest,1,33),substr(dag_run_id,1,17),substr(workspace_id,1,17),required_quorum,auto_created,created_at_ms FROM ops_dag_run_verification_panels WHERE dag_run_id=?1 ORDER BY created_at_ms DESC, panel_id DESC LIMIT 1",
)
.as_str();

pub(super) const SELECT_DAG_RUN_PANEL_SEATS_SQL: &str = StaticSql::dml(
    "SELECT substr(member_id,1,17),seat_kind,assigned_at_ms FROM ops_dag_run_verification_panel_seats WHERE panel_id=?1 ORDER BY seat_kind ASC, assigned_at_ms ASC, member_id ASC LIMIT ?2",
)
.as_str();

pub(super) const INSERT_DAG_RUN_VERDICT_SQL: &str = StaticSql::dml(
    "INSERT INTO ops_dag_run_verdicts(verdict_id,request_id,payload_digest,panel_id,dag_run_id,verifier_member_id,outcome,reviewed_diff_digest,rationale,recorded_at_ms) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10)",
)
.as_str();

pub(super) const SELECT_DAG_RUN_VERDICT_BY_REQUEST_ID_SQL: &str = StaticSql::dml(
    "SELECT substr(verdict_id,1,17),substr(request_id,1,17),substr(payload_digest,1,33),substr(panel_id,1,17),substr(dag_run_id,1,17),substr(verifier_member_id,1,17),outcome,substr(reviewed_diff_digest,1,33),substr(CAST(rationale AS BLOB),1,8193),recorded_at_ms FROM ops_dag_run_verdicts WHERE request_id=?1",
)
.as_str();

pub(super) const SELECT_DAG_RUN_VERDICTS_BY_PANEL_SQL: &str = StaticSql::dml(
    "SELECT substr(verdict_id,1,17),substr(request_id,1,17),substr(payload_digest,1,33),substr(panel_id,1,17),substr(dag_run_id,1,17),substr(verifier_member_id,1,17),outcome,substr(reviewed_diff_digest,1,33),substr(CAST(rationale AS BLOB),1,8193),recorded_at_ms FROM ops_dag_run_verdicts WHERE panel_id=?1 ORDER BY recorded_at_ms ASC, verdict_id ASC LIMIT ?2",
)
.as_str();

// --- DML: Run Acceptance Criteria & Verifier Observation Ledger ---

pub(super) const INSERT_DAG_RUN_ACCEPTANCE_CRITERION_SQL: &str = StaticSql::dml(
    "INSERT INTO ops_dag_run_acceptance_criteria(dag_run_id,criterion_id,ordinal,criterion_text,source,declared_at_ms) VALUES(?1,?2,?3,?4,?5,?6)",
)
.as_str();

pub(super) const SELECT_DAG_RUN_ACCEPTANCE_CRITERIA_SQL: &str = StaticSql::dml(
    "SELECT criterion_id,ordinal,criterion_text,source,declared_at_ms FROM ops_dag_run_acceptance_criteria WHERE dag_run_id=?1 ORDER BY ordinal ASC LIMIT ?2",
)
.as_str();

pub(super) const SELECT_NEXT_CRITERION_OBSERVATION_SEQ_SQL: &str = StaticSql::dml(
    "SELECT COALESCE(MAX(observation_seq),0) FROM ops_dag_run_criterion_observations WHERE dag_run_id=?1",
)
.as_str();

pub(super) const INSERT_DAG_RUN_CRITERION_OBSERVATION_SQL: &str = StaticSql::dml(
    "INSERT INTO ops_dag_run_criterion_observations(dag_run_id,observation_seq,criterion_id,verifier_member_id,attempt_token,status,evidence,recorded_at_ms) VALUES(?1,?2,?3,?4,?5,?6,?7,?8)",
)
.as_str();

pub(super) const SELECT_DAG_RUN_CRITERION_OBSERVATIONS_SQL: &str = StaticSql::dml(
    "SELECT criterion_id,observation_seq,verifier_member_id,attempt_token,status,evidence,recorded_at_ms FROM ops_dag_run_criterion_observations WHERE dag_run_id=?1 ORDER BY observation_seq ASC LIMIT ?2",
)
.as_str();

// --- DML: Organization Team Bindings & Settlement WorkCredit ---

pub(super) const SELECT_DAG_RUN_STATE_SQL: &str =
    StaticSql::dml("SELECT state FROM ops_dag_runs WHERE workspace_id=?1 AND dag_run_id=?2")
        .as_str();

pub(super) const SELECT_TEAM_EXISTS_IN_WORKSPACE_SQL: &str =
    StaticSql::dml("SELECT EXISTS(SELECT 1 FROM ops_teams WHERE workspace_id=?1 AND team_id=?2)")
        .as_str();

pub(super) const INSERT_DAG_RUN_ORGANIZATION_BINDING_SQL: &str = StaticSql::dml(
    "INSERT INTO ops_dag_run_organization_bindings(dag_run_id,workspace_id,team_id,leader_participant_id,leadership_revision,bound_at_ms) VALUES(?1,?2,?3,?4,?5,?6)",
)
.as_str();

pub(super) const SELECT_DAG_RUN_ORGANIZATION_BINDING_SQL: &str = StaticSql::dml(
    "SELECT substr(dag_run_id,1,17),substr(workspace_id,1,17),substr(team_id,1,17),substr(leader_participant_id,1,17),leadership_revision,bound_at_ms FROM ops_dag_run_organization_bindings WHERE workspace_id=?1 AND dag_run_id=?2",
)
.as_str();

pub(super) const SELECT_DAG_RUN_SETTLED_CREDIT_MEMBERS_SQL: &str = StaticSql::dml(
    "SELECT substr(member_id,1,17),role_kind,substr(participant_id,1,17) FROM ops_dag_run_members WHERE workspace_id=?1 AND dag_run_id=?2 AND member_state!='KILLED' AND turns_used>0 ORDER BY member_id ASC",
)
.as_str();

pub(super) const EXISTS_REGISTERED_WORKSPACE_PARTICIPANT_SQL: &str = StaticSql::dml(
    "SELECT EXISTS(SELECT 1 FROM ops_workspace_participation_mappings WHERE workspace_id=?1 AND participant_id=?2 UNION ALL SELECT 1 FROM ops_logical_members WHERE workspace_id=?1 AND participant_id=?2)",
)
.as_str();

pub(super) const INSERT_DAG_RUN_WORK_CREDIT_ENTRY_SQL: &str = StaticSql::dml(
    "INSERT INTO ops_work_credit_entries(credit_id,workspace_id,assignment_id,participant_id,agent_id,activity_id,goal_id,node_id,budget,award_source_sequence,evidence_execution_id,awarded_at_ms,created_digest) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12,?13) ON CONFLICT(workspace_id,assignment_id) DO NOTHING",
)
.as_str();

// --- DDL & DML: G4 Bounded Convergence Ledger & Immutable #seq Prompt Receipts ---

pub(super) const DAG_CONVERGENCE_SPECS_IF_NOT_EXISTS_SQL: &str = StaticSql::ddl(
    "CREATE TABLE IF NOT EXISTS dag_convergence_specs (dag_run_id BLOB PRIMARY KEY NOT NULL REFERENCES ops_dag_runs(dag_run_id) CHECK(length(dag_run_id)=16 AND dag_run_id!=zeroblob(16)), workspace_id BLOB NOT NULL CHECK(length(workspace_id)=16 AND workspace_id!=zeroblob(16)), max_rounds INTEGER NOT NULL CHECK(max_rounds BETWEEN 1 AND 12), require_reviewer_gate INTEGER NOT NULL CHECK(require_reviewer_gate IN(0,1)), created_at_ms INTEGER NOT NULL CHECK(created_at_ms>=0))",
)
.as_str();

pub(super) const DAG_CONVERGENCE_ROUNDS_IF_NOT_EXISTS_SQL: &str = StaticSql::ddl(
    "CREATE TABLE IF NOT EXISTS dag_convergence_rounds (dag_run_id BLOB NOT NULL REFERENCES ops_dag_runs(dag_run_id) CHECK(length(dag_run_id)=16 AND dag_run_id!=zeroblob(16)), round_ordinal INTEGER NOT NULL CHECK(round_ordinal BETWEEN 1 AND 64), workspace_id BLOB NOT NULL CHECK(length(workspace_id)=16 AND workspace_id!=zeroblob(16)), worker_attempt INTEGER NOT NULL CHECK(worker_attempt BETWEEN 1 AND 64), reviewer_verdict TEXT CHECK(reviewer_verdict IS NULL OR reviewer_verdict IN('PENDING','APPROVED','REJECTED','SKIPPED')), verifier_outcome TEXT CHECK(verifier_outcome IS NULL OR verifier_outcome IN('PENDING','SKIPPED_FAST_FAIL','PASSED','FAILED','UNOBSERVED')), circuit_tripped_kind TEXT CHECK(circuit_tripped_kind IS NULL OR circuit_tripped_kind IN('NONE','MAX_ROUNDS_EXCEEDED','OSCILLATION_DETECTED','SPIN_DETECTED','BUDGET_EXHAUSTED')), candidate_tree_blake3_hex TEXT CHECK(candidate_tree_blake3_hex IS NULL OR length(CAST(candidate_tree_blake3_hex AS BLOB)) BETWEEN 1 AND 128), diff_digest_hex TEXT CHECK(diff_digest_hex IS NULL OR length(CAST(diff_digest_hex AS BLOB)) BETWEEN 1 AND 128), verifier_skipped INTEGER NOT NULL CHECK(verifier_skipped IN(0,1)), rejection_summary TEXT CHECK(rejection_summary IS NULL OR length(CAST(rejection_summary AS BLOB))<=4000), recorded_at_ms INTEGER NOT NULL CHECK(recorded_at_ms>=0), PRIMARY KEY(dag_run_id,round_ordinal))",
)
.as_str();

pub(super) const DAG_EDGE_PROMPT_RECEIPTS_IF_NOT_EXISTS_SQL: &str = StaticSql::ddl(
    "CREATE TABLE IF NOT EXISTS dag_edge_prompt_receipts (dag_run_id BLOB NOT NULL REFERENCES ops_dag_runs(dag_run_id) CHECK(length(dag_run_id)=16 AND dag_run_id!=zeroblob(16)), event_seq INTEGER NOT NULL CHECK(event_seq>=1), workspace_id BLOB NOT NULL CHECK(length(workspace_id)=16 AND workspace_id!=zeroblob(16)), from_node_id TEXT NOT NULL CHECK(length(trim(from_node_id))>=1 AND length(CAST(from_node_id AS BLOB))<=128), to_node_id TEXT NOT NULL CHECK(length(trim(to_node_id))>=1 AND length(CAST(to_node_id AS BLOB))<=128), sender_turn_summary TEXT NOT NULL CHECK(length(CAST(sender_turn_summary AS BLOB))<=32768), structured_handoff_packet_json TEXT NOT NULL CHECK(length(CAST(structured_handoff_packet_json AS BLOB))<=65536), assembled_cli_prompt TEXT NOT NULL CHECK(length(trim(assembled_cli_prompt))>=1 AND length(CAST(assembled_cli_prompt AS BLOB))<=262144), dispatched_prompt_sha256 TEXT NOT NULL CHECK(length(CAST(dispatched_prompt_sha256 AS BLOB))=64), round_ordinal INTEGER NOT NULL CHECK(round_ordinal BETWEEN 1 AND 64), attempt_ordinal INTEGER NOT NULL CHECK(attempt_ordinal BETWEEN 1 AND 64), recorded_at_ms INTEGER NOT NULL CHECK(recorded_at_ms>=0), PRIMARY KEY(dag_run_id,event_seq))",
)
.as_str();

pub(super) const INSERT_DAG_CONVERGENCE_SPEC_SQL: &str = StaticSql::dml(
    "INSERT INTO dag_convergence_specs(dag_run_id,workspace_id,max_rounds,require_reviewer_gate,created_at_ms) VALUES(?1,?2,?3,?4,?5)",
)
.as_str();

pub(super) const SELECT_DAG_CONVERGENCE_SPEC_SQL: &str = StaticSql::dml(
    "SELECT max_rounds,require_reviewer_gate FROM dag_convergence_specs WHERE workspace_id=?1 AND dag_run_id=?2",
)
.as_str();

pub(super) const SELECT_MAX_DAG_CONVERGENCE_ROUND_ORDINAL_SQL: &str = StaticSql::dml(
    "SELECT COALESCE(MAX(round_ordinal),0) FROM dag_convergence_rounds WHERE dag_run_id=?1",
)
.as_str();

pub(super) const INSERT_DAG_CONVERGENCE_ROUND_SQL: &str = StaticSql::dml(
    "INSERT INTO dag_convergence_rounds(dag_run_id,round_ordinal,workspace_id,worker_attempt,reviewer_verdict,verifier_outcome,circuit_tripped_kind,candidate_tree_blake3_hex,diff_digest_hex,verifier_skipped,rejection_summary,recorded_at_ms) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)",
)
.as_str();

pub(super) const SELECT_DAG_CONVERGENCE_ROUNDS_SQL: &str = StaticSql::dml(
    "SELECT round_ordinal,worker_attempt,reviewer_verdict,verifier_outcome,circuit_tripped_kind,candidate_tree_blake3_hex,diff_digest_hex,verifier_skipped,rejection_summary FROM dag_convergence_rounds WHERE workspace_id=?1 AND dag_run_id=?2 ORDER BY round_ordinal ASC LIMIT ?3",
)
.as_str();

pub(super) const INSERT_DAG_EDGE_PROMPT_RECEIPT_SQL: &str = StaticSql::dml(
    "INSERT INTO dag_edge_prompt_receipts(dag_run_id,event_seq,workspace_id,from_node_id,to_node_id,sender_turn_summary,structured_handoff_packet_json,assembled_cli_prompt,dispatched_prompt_sha256,round_ordinal,attempt_ordinal,recorded_at_ms) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,?11,?12)",
)
.as_str();

pub(super) const SELECT_DAG_EDGE_PROMPT_RECEIPTS_SQL: &str = StaticSql::dml(
    "SELECT event_seq,from_node_id,to_node_id,sender_turn_summary,structured_handoff_packet_json,assembled_cli_prompt,dispatched_prompt_sha256,round_ordinal,attempt_ordinal FROM dag_edge_prompt_receipts WHERE workspace_id=?1 AND dag_run_id=?2 ORDER BY event_seq ASC LIMIT ?3",
)
.as_str();

pub(super) const SELECT_DAG_EDGE_PROMPT_RECEIPT_BY_SEQ_SQL: &str = StaticSql::dml(
    "SELECT event_seq,from_node_id,to_node_id,sender_turn_summary,structured_handoff_packet_json,assembled_cli_prompt,dispatched_prompt_sha256,round_ordinal,attempt_ordinal FROM dag_edge_prompt_receipts WHERE workspace_id=?1 AND dag_run_id=?2 AND event_seq=?3",
)
.as_str();
