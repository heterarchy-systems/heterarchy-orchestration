//! Schema of Organization Missions: missions, evaluation plans with sealed
//! immutable versions, append-only facts, dispositions with member snapshots,
//! and the merit guard on the slice-1 Team leadership table.
//!
//! Every table is canonical and is also created `IF NOT EXISTS` for existing
//! version-7 catalogs. Trigger DDL is idempotent on PostgreSQL (the
//! translation replaces the function and the trigger), so the same text
//! serves both paths. Triggers follow every table they reference.

use crate::OperationsError;
use crate::pg_db::{Connection, OptionalExtension, Transaction};
use crate::static_sql::StaticSql;

/// One table DDL in both its canonical and its existing-catalog form.
macro_rules! mission_table {
    ($canonical:ident, $sidecar:ident, $body:literal) => {
        const $canonical: &str = StaticSql::ddl(concat!("CREATE TABLE ", $body)).as_str();
        const $sidecar: &str =
            StaticSql::ddl(concat!("CREATE TABLE IF NOT EXISTS ", $body)).as_str();
    };
}

mission_table!(
    MISSIONS_SQL,
    MISSIONS_IF_NOT_EXISTS_SQL,
    "ops_org_missions (mission_id BLOB PRIMARY KEY NOT NULL CHECK(length(mission_id)=16 AND mission_id!=zeroblob(16)), organization_id BLOB NOT NULL REFERENCES ops_org_registry(organization_id) CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), team_id BLOB NOT NULL CHECK(length(team_id)=16 AND team_id!=zeroblob(16)), purpose TEXT NOT NULL CHECK(length(CAST(purpose AS BLOB)) BETWEEN 1 AND 1024 AND length(trim(purpose))>0), state TEXT NOT NULL CHECK(state IN('OPEN','CLOSED')), close_reason TEXT CHECK(close_reason IS NULL OR close_reason IN('ABANDONED_BEFORE_START','TEAM_RETIRED','PLAN_DECIDED','PLAN_REPLANNED')), revision INTEGER NOT NULL CHECK(revision IN(1,2)), create_request_id BLOB NOT NULL UNIQUE CHECK(length(create_request_id)=16 AND create_request_id!=zeroblob(16)), created_at_ms INTEGER NOT NULL CHECK(created_at_ms>=0), closed_at_ms INTEGER CHECK(closed_at_ms IS NULL OR closed_at_ms>=created_at_ms), CHECK((state='OPEN' AND close_reason IS NULL AND closed_at_ms IS NULL AND revision=1) OR (state='CLOSED' AND close_reason IS NOT NULL AND closed_at_ms IS NOT NULL AND revision=2)), UNIQUE(organization_id,team_id,mission_id), FOREIGN KEY(organization_id,team_id) REFERENCES ops_org_team_settings(organization_id,team_id))"
);

mission_table!(
    PLANS_SQL,
    PLANS_IF_NOT_EXISTS_SQL,
    "ops_org_mission_plans (plan_id BLOB PRIMARY KEY NOT NULL CHECK(length(plan_id)=16 AND plan_id!=zeroblob(16)), mission_id BLOB NOT NULL UNIQUE CHECK(length(mission_id)=16 AND mission_id!=zeroblob(16)), organization_id BLOB NOT NULL CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), team_id BLOB NOT NULL CHECK(length(team_id)=16 AND team_id!=zeroblob(16)), state TEXT NOT NULL CHECK(state IN('DRAFT','STARTED','DECIDED','REPLANNED')), head_revision INTEGER NOT NULL CHECK(head_revision>=1), started_at_ms INTEGER CHECK(started_at_ms IS NULL OR started_at_ms>=0), start_request_id BLOB UNIQUE CHECK(start_request_id IS NULL OR (length(start_request_id)=16 AND start_request_id!=zeroblob(16))), fact_revision INTEGER NOT NULL CHECK(fact_revision>=0), CHECK((state='DRAFT' AND started_at_ms IS NULL AND start_request_id IS NULL AND fact_revision=0) OR (state!='DRAFT' AND started_at_ms IS NOT NULL AND start_request_id IS NOT NULL AND fact_revision>=1)), UNIQUE(plan_id,organization_id,mission_id), FOREIGN KEY(organization_id,team_id,mission_id) REFERENCES ops_org_missions(organization_id,team_id,mission_id))"
);

mission_table!(
    PLAN_VERSIONS_SQL,
    PLAN_VERSIONS_IF_NOT_EXISTS_SQL,
    "ops_org_mission_plan_versions (plan_id BLOB NOT NULL CHECK(length(plan_id)=16 AND plan_id!=zeroblob(16)), revision INTEGER NOT NULL CHECK(revision>=1), organization_id BLOB NOT NULL CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), mission_id BLOB NOT NULL CHECK(length(mission_id)=16 AND mission_id!=zeroblob(16)), publish_request_id BLOB NOT NULL UNIQUE CHECK(length(publish_request_id)=16 AND publish_request_id!=zeroblob(16)), t0_commit_at_ms INTEGER NOT NULL CHECK(t0_commit_at_ms>=0), t1_submission_cutoff_ms INTEGER NOT NULL CHECK(t1_submission_cutoff_ms>t0_commit_at_ms), t2_checkpoint_ms INTEGER NOT NULL CHECK(t2_checkpoint_ms>=t1_submission_cutoff_ms), obligation_count INTEGER NOT NULL CHECK(obligation_count BETWEEN 1 AND 32), candidate_count INTEGER NOT NULL CHECK(candidate_count BETWEEN 0 AND 8), sealed INTEGER NOT NULL CHECK(sealed IN(0,1)), PRIMARY KEY(plan_id,revision), UNIQUE(plan_id,revision,organization_id), FOREIGN KEY(plan_id,organization_id,mission_id) REFERENCES ops_org_mission_plans(plan_id,organization_id,mission_id))"
);

mission_table!(
    OBLIGATIONS_SQL,
    OBLIGATIONS_IF_NOT_EXISTS_SQL,
    "ops_org_mission_obligations (plan_id BLOB NOT NULL CHECK(length(plan_id)=16 AND plan_id!=zeroblob(16)), revision INTEGER NOT NULL CHECK(revision>=1), obligation_id BLOB NOT NULL CHECK(length(obligation_id)=16 AND obligation_id!=zeroblob(16)), organization_id BLOB NOT NULL CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), assignee_participation_id BLOB NOT NULL CHECK(length(assignee_participation_id)=16 AND assignee_participation_id!=zeroblob(16)), weight INTEGER NOT NULL CHECK(weight BETWEEN 1 AND 1000000), acceptance_criteria TEXT NOT NULL CHECK(length(CAST(acceptance_criteria AS BLOB)) BETWEEN 1 AND 2048 AND length(trim(acceptance_criteria))>0), PRIMARY KEY(plan_id,revision,obligation_id), FOREIGN KEY(plan_id,revision,organization_id) REFERENCES ops_org_mission_plan_versions(plan_id,revision,organization_id), FOREIGN KEY(organization_id,assignee_participation_id) REFERENCES ops_workspace_participations(workspace_id,participation_id))"
);

mission_table!(
    CANDIDATES_SQL,
    CANDIDATES_IF_NOT_EXISTS_SQL,
    "ops_org_mission_candidates (plan_id BLOB NOT NULL CHECK(length(plan_id)=16 AND plan_id!=zeroblob(16)), revision INTEGER NOT NULL CHECK(revision>=1), participation_id BLOB NOT NULL CHECK(length(participation_id)=16 AND participation_id!=zeroblob(16)), organization_id BLOB NOT NULL CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), PRIMARY KEY(plan_id,revision,participation_id), FOREIGN KEY(plan_id,revision,organization_id) REFERENCES ops_org_mission_plan_versions(plan_id,revision,organization_id), FOREIGN KEY(organization_id,participation_id) REFERENCES ops_workspace_participations(workspace_id,participation_id))"
);

mission_table!(
    SUBMISSIONS_SQL,
    SUBMISSIONS_IF_NOT_EXISTS_SQL,
    "ops_org_mission_submissions (submission_id BLOB PRIMARY KEY NOT NULL CHECK(length(submission_id)=16 AND submission_id!=zeroblob(16)), request_id BLOB NOT NULL UNIQUE CHECK(length(request_id)=16 AND request_id!=zeroblob(16)), plan_id BLOB NOT NULL CHECK(length(plan_id)=16 AND plan_id!=zeroblob(16)), revision INTEGER NOT NULL CHECK(revision>=1), obligation_id BLOB NOT NULL CHECK(length(obligation_id)=16 AND obligation_id!=zeroblob(16)), summary TEXT NOT NULL CHECK(length(CAST(summary AS BLOB)) BETWEEN 1 AND 1024 AND length(trim(summary))>0), dag_run_id BLOB REFERENCES ops_org_dag_run_staffing(dag_run_id) CHECK(dag_run_id IS NULL OR (length(dag_run_id)=16 AND dag_run_id!=zeroblob(16))), submitted_at_ms INTEGER NOT NULL CHECK(submitted_at_ms>=0), fact_revision INTEGER NOT NULL CHECK(fact_revision>=2), UNIQUE(submission_id,plan_id,obligation_id), FOREIGN KEY(plan_id,revision,obligation_id) REFERENCES ops_org_mission_obligations(plan_id,revision,obligation_id))"
);

mission_table!(
    VERDICTS_SQL,
    VERDICTS_IF_NOT_EXISTS_SQL,
    "ops_org_mission_verdicts (verdict_id BLOB PRIMARY KEY NOT NULL CHECK(length(verdict_id)=16 AND verdict_id!=zeroblob(16)), request_id BLOB NOT NULL UNIQUE CHECK(length(request_id)=16 AND request_id!=zeroblob(16)), plan_id BLOB NOT NULL CHECK(length(plan_id)=16 AND plan_id!=zeroblob(16)), revision INTEGER NOT NULL CHECK(revision>=1), obligation_id BLOB NOT NULL CHECK(length(obligation_id)=16 AND obligation_id!=zeroblob(16)), sequence INTEGER NOT NULL CHECK(sequence>=1), verdict TEXT NOT NULL CHECK(verdict IN('ACCEPTED','CONFIRMED_UNFULFILLED')), submission_id BLOB CHECK(submission_id IS NULL OR (length(submission_id)=16 AND submission_id!=zeroblob(16))), organization_id BLOB NOT NULL CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), verifier_participation_id BLOB NOT NULL CHECK(length(verifier_participation_id)=16 AND verifier_participation_id!=zeroblob(16)), rationale TEXT NOT NULL CHECK(length(CAST(rationale AS BLOB)) BETWEEN 1 AND 1024 AND length(trim(rationale))>0), recorded_at_ms INTEGER NOT NULL CHECK(recorded_at_ms>=0), fact_revision INTEGER NOT NULL CHECK(fact_revision>=2), CHECK((verdict='ACCEPTED' AND submission_id IS NOT NULL) OR (verdict='CONFIRMED_UNFULFILLED' AND submission_id IS NULL)), UNIQUE(plan_id,obligation_id,sequence), FOREIGN KEY(plan_id,revision,obligation_id) REFERENCES ops_org_mission_obligations(plan_id,revision,obligation_id), FOREIGN KEY(submission_id,plan_id,obligation_id) REFERENCES ops_org_mission_submissions(submission_id,plan_id,obligation_id), FOREIGN KEY(organization_id,verifier_participation_id) REFERENCES ops_workspace_participations(workspace_id,participation_id))"
);

mission_table!(
    CANDIDATE_RESPONSES_SQL,
    CANDIDATE_RESPONSES_IF_NOT_EXISTS_SQL,
    "ops_org_mission_candidate_responses (plan_id BLOB NOT NULL CHECK(length(plan_id)=16 AND plan_id!=zeroblob(16)), revision INTEGER NOT NULL CHECK(revision>=1), participation_id BLOB NOT NULL CHECK(length(participation_id)=16 AND participation_id!=zeroblob(16)), sequence INTEGER NOT NULL CHECK(sequence>=1), request_id BLOB NOT NULL UNIQUE CHECK(length(request_id)=16 AND request_id!=zeroblob(16)), response TEXT NOT NULL CHECK(response IN('ACCEPTED','DECLINED','UNAVAILABLE')), recorded_at_ms INTEGER NOT NULL CHECK(recorded_at_ms>=0), fact_revision INTEGER NOT NULL CHECK(fact_revision>=2), PRIMARY KEY(plan_id,participation_id,sequence), FOREIGN KEY(plan_id,revision,participation_id) REFERENCES ops_org_mission_candidates(plan_id,revision,participation_id))"
);

mission_table!(
    CANDIDATE_EVIDENCE_SQL,
    CANDIDATE_EVIDENCE_IF_NOT_EXISTS_SQL,
    "ops_org_mission_candidate_evidence (evidence_id BLOB PRIMARY KEY NOT NULL CHECK(length(evidence_id)=16 AND evidence_id!=zeroblob(16)), request_id BLOB NOT NULL UNIQUE CHECK(length(request_id)=16 AND request_id!=zeroblob(16)), plan_id BLOB NOT NULL CHECK(length(plan_id)=16 AND plan_id!=zeroblob(16)), revision INTEGER NOT NULL CHECK(revision>=1), participation_id BLOB NOT NULL CHECK(length(participation_id)=16 AND participation_id!=zeroblob(16)), kind TEXT NOT NULL CHECK(kind IN('SUBSTANTIVE_WORK','QUALIFICATION')), summary TEXT NOT NULL CHECK(length(CAST(summary AS BLOB)) BETWEEN 1 AND 1024 AND length(trim(summary))>0), submission_id BLOB REFERENCES ops_org_mission_submissions(submission_id) CHECK(submission_id IS NULL OR (length(submission_id)=16 AND submission_id!=zeroblob(16))), dag_run_id BLOB REFERENCES ops_org_dag_run_staffing(dag_run_id) CHECK(dag_run_id IS NULL OR (length(dag_run_id)=16 AND dag_run_id!=zeroblob(16))), recorded_at_ms INTEGER NOT NULL CHECK(recorded_at_ms>=0), fact_revision INTEGER NOT NULL CHECK(fact_revision>=2), FOREIGN KEY(plan_id,revision,participation_id) REFERENCES ops_org_mission_candidates(plan_id,revision,participation_id))"
);

mission_table!(
    DISPOSITIONS_SQL,
    DISPOSITIONS_IF_NOT_EXISTS_SQL,
    "ops_org_mission_dispositions (disposition_id BLOB PRIMARY KEY NOT NULL CHECK(length(disposition_id)=16 AND disposition_id!=zeroblob(16)), request_id BLOB NOT NULL UNIQUE CHECK(length(request_id)=16 AND request_id!=zeroblob(16)), organization_id BLOB NOT NULL CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), team_id BLOB NOT NULL CHECK(length(team_id)=16 AND team_id!=zeroblob(16)), mission_id BLOB NOT NULL CHECK(length(mission_id)=16 AND mission_id!=zeroblob(16)), plan_id BLOB NOT NULL CHECK(length(plan_id)=16 AND plan_id!=zeroblob(16)), plan_revision INTEGER NOT NULL CHECK(plan_revision>=1), sequence INTEGER NOT NULL CHECK(sequence>=1), kind TEXT NOT NULL CHECK(kind IN('PENDING_REVIEW','HOLD','DECIDED','REPLAN')), fact_revision INTEGER NOT NULL CHECK(fact_revision>=1), leadership_revision_before INTEGER NOT NULL CHECK(leadership_revision_before>=1), leadership_revision_after INTEGER CHECK(leadership_revision_after IS NULL OR leadership_revision_after>=2), merit_outcome TEXT CHECK(merit_outcome IS NULL OR merit_outcome IN('SELECTED','LEADERLESS','HOLD')), selected_participation_id BLOB CHECK(selected_participation_id IS NULL OR (length(selected_participation_id)=16 AND selected_participation_id!=zeroblob(16))), hold_reason TEXT CHECK(hold_reason IS NULL OR hold_reason IN('REVALIDATION_REQUIRED','MISSING_SUBSTANTIVE_WORK_EVIDENCE','MISSING_QUALIFICATION_EVIDENCE','MISSING_PERFORMANCE_EVALUATION','PERFORMANCE_NOT_FINAL','TOP_CANDIDATE_UNAVAILABLE','TOP_CANDIDATE_NO_RESPONSE')), hold_candidate_participation_id BLOB CHECK(hold_candidate_participation_id IS NULL OR (length(hold_candidate_participation_id)=16 AND hold_candidate_participation_id!=zeroblob(16))), leaderless_reason TEXT CHECK(leaderless_reason IS NULL OR leaderless_reason IN('NO_ELIGIBLE_CANDIDATE','EXACT_TIE')), revalidated INTEGER NOT NULL CHECK(revalidated IN(0,1)), reason TEXT CHECK(reason IS NULL OR (length(CAST(reason AS BLOB)) BETWEEN 1 AND 1024 AND length(trim(reason))>0)), recorded_at_ms INTEGER NOT NULL CHECK(recorded_at_ms>=0), UNIQUE(plan_id,sequence), CHECK((kind='REPLAN')=(reason IS NOT NULL)), CHECK(kind!='REPLAN' OR (merit_outcome IS NULL AND revalidated=0)), CHECK(kind!='PENDING_REVIEW' OR (merit_outcome IS NULL AND revalidated=0)), CHECK((COALESCE(merit_outcome,'')='SELECTED')=(selected_participation_id IS NOT NULL)), CHECK((selected_participation_id IS NOT NULL)=(leadership_revision_after IS NOT NULL)), CHECK(leadership_revision_after IS NULL OR leadership_revision_after=leadership_revision_before+1), CHECK(COALESCE(merit_outcome,'HOLD')='HOLD' OR kind='DECIDED'), CHECK((COALESCE(merit_outcome,'')='HOLD')=(kind='HOLD')), CHECK((kind='HOLD')=(hold_reason IS NOT NULL)), CHECK((COALESCE(merit_outcome,'')='LEADERLESS')=(leaderless_reason IS NOT NULL)), CHECK((COALESCE(hold_reason,'REVALIDATION_REQUIRED')='REVALIDATION_REQUIRED')=(hold_candidate_participation_id IS NULL)), FOREIGN KEY(organization_id,team_id,mission_id) REFERENCES ops_org_missions(organization_id,team_id,mission_id), FOREIGN KEY(plan_id,organization_id,mission_id) REFERENCES ops_org_mission_plans(plan_id,organization_id,mission_id), FOREIGN KEY(organization_id,selected_participation_id) REFERENCES ops_workspace_participations(workspace_id,participation_id), FOREIGN KEY(organization_id,hold_candidate_participation_id) REFERENCES ops_workspace_participations(workspace_id,participation_id))"
);

mission_table!(
    DISPOSITION_MEMBERS_SQL,
    DISPOSITION_MEMBERS_IF_NOT_EXISTS_SQL,
    "ops_org_mission_disposition_members (disposition_id BLOB NOT NULL REFERENCES ops_org_mission_dispositions(disposition_id) CHECK(length(disposition_id)=16 AND disposition_id!=zeroblob(16)), participation_id BLOB NOT NULL CHECK(length(participation_id)=16 AND participation_id!=zeroblob(16)), candidate INTEGER NOT NULL CHECK(candidate IN(0,1)), joined INTEGER NOT NULL CHECK(joined IN(0,1)), effective_response TEXT CHECK(effective_response IS NULL OR effective_response IN('ACCEPTED','DECLINED','UNAVAILABLE','NO_RESPONSE')), substantive_work_evidence_id BLOB CHECK(substantive_work_evidence_id IS NULL OR (length(substantive_work_evidence_id)=16 AND substantive_work_evidence_id!=zeroblob(16))), qualification_evidence_id BLOB CHECK(qualification_evidence_id IS NULL OR (length(qualification_evidence_id)=16 AND qualification_evidence_id!=zeroblob(16))), accepted_weight INTEGER NOT NULL CHECK(accepted_weight>=0), obligation_weight INTEGER NOT NULL CHECK(obligation_weight>=0), pending_weight INTEGER NOT NULL CHECK(pending_weight>=0), performance_state TEXT NOT NULL CHECK(performance_state IN('NOT_EVALUABLE','PENDING','FINAL')), tied INTEGER NOT NULL CHECK(tied IN(0,1)), PRIMARY KEY(disposition_id,participation_id), CHECK((candidate=1)=(effective_response IS NOT NULL)), CHECK(candidate=1 OR (substantive_work_evidence_id IS NULL AND qualification_evidence_id IS NULL AND tied=0)), CHECK(accepted_weight+pending_weight<=obligation_weight), CHECK(performance_state!='FINAL' OR (pending_weight=0 AND obligation_weight>0)), CHECK(performance_state!='PENDING' OR pending_weight>0), CHECK(performance_state!='NOT_EVALUABLE' OR (obligation_weight=0 AND accepted_weight=0 AND pending_weight=0)))"
);

const OPEN_MISSION_INDEX_SQL: &str = StaticSql::ddl(
    "CREATE UNIQUE INDEX ops_org_missions_open_team_idx ON ops_org_missions(organization_id,team_id) WHERE state='OPEN'",
)
.as_str();
const OPEN_MISSION_INDEX_IF_NOT_EXISTS_SQL: &str = StaticSql::ddl(
    "CREATE UNIQUE INDEX IF NOT EXISTS ops_org_missions_open_team_idx ON ops_org_missions(organization_id,team_id) WHERE state='OPEN'",
)
.as_str();

/// Missions move only OPEN to CLOSED, with a close reason that matches the
/// plan or Team state; every other column is fixed.
const MISSIONS_TRANSITION_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_missions_transition BEFORE UPDATE ON ops_org_missions WHEN OLD.state!='OPEN' OR NEW.state!='CLOSED' OR NEW.revision!=2 OR NEW.mission_id!=OLD.mission_id OR NEW.organization_id!=OLD.organization_id OR NEW.team_id!=OLD.team_id OR NEW.purpose!=OLD.purpose OR NEW.create_request_id!=OLD.create_request_id OR NEW.created_at_ms!=OLD.created_at_ms OR (NEW.close_reason='ABANDONED_BEFORE_START' AND EXISTS(SELECT 1 FROM ops_org_mission_plans p WHERE p.mission_id=OLD.mission_id AND p.state!='DRAFT')) OR (NEW.close_reason='TEAM_RETIRED' AND NOT EXISTS(SELECT 1 FROM ops_teams t WHERE t.workspace_id=OLD.organization_id AND t.team_id=OLD.team_id AND t.state='RETIRED')) OR (NEW.close_reason='PLAN_DECIDED' AND NOT EXISTS(SELECT 1 FROM ops_org_mission_plans p WHERE p.mission_id=OLD.mission_id AND p.state='DECIDED')) OR (NEW.close_reason='PLAN_REPLANNED' AND NOT EXISTS(SELECT 1 FROM ops_org_mission_plans p WHERE p.mission_id=OLD.mission_id AND p.state='REPLANNED')) BEGIN SELECT RAISE(ABORT,'organization mission transition'); END",
)
.as_str();
const MISSIONS_IMMUTABLE_DELETE_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_missions_immutable_delete BEFORE DELETE ON ops_org_missions BEGIN SELECT RAISE(ABORT,'immutable organization mission'); END",
)
.as_str();

const PLANS_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_mission_plans_insert_guard BEFORE INSERT ON ops_org_mission_plans WHEN NEW.state!='DRAFT' OR NEW.head_revision!=1 OR NOT EXISTS(SELECT 1 FROM ops_org_missions m WHERE m.mission_id=NEW.mission_id AND m.organization_id=NEW.organization_id AND m.team_id=NEW.team_id AND m.state='OPEN') BEGIN SELECT RAISE(ABORT,'organization mission plan insert'); END",
)
.as_str();
/// DRAFT advances its head only onto a sealed version; DRAFT to STARTED pins
/// the head; STARTED advances its fact revision by one; STARTED ends only with
/// a matching terminal disposition; terminal rows are immutable.
const PLANS_TRANSITION_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_mission_plans_transition BEFORE UPDATE ON ops_org_mission_plans WHEN NEW.plan_id!=OLD.plan_id OR NEW.mission_id!=OLD.mission_id OR NEW.organization_id!=OLD.organization_id OR NEW.team_id!=OLD.team_id OR NOT ((OLD.state='DRAFT' AND NEW.state='DRAFT' AND NEW.head_revision=OLD.head_revision+1 AND EXISTS(SELECT 1 FROM ops_org_mission_plan_versions v WHERE v.plan_id=OLD.plan_id AND v.revision=NEW.head_revision AND v.sealed=1)) OR (OLD.state='DRAFT' AND NEW.state='STARTED' AND NEW.head_revision=OLD.head_revision AND NEW.fact_revision=1 AND EXISTS(SELECT 1 FROM ops_org_mission_plan_versions v WHERE v.plan_id=OLD.plan_id AND v.revision=OLD.head_revision AND v.sealed=1) AND EXISTS(SELECT 1 FROM ops_org_missions m WHERE m.mission_id=OLD.mission_id AND m.state='OPEN')) OR (OLD.state='STARTED' AND NEW.state='STARTED' AND NEW.head_revision=OLD.head_revision AND NEW.started_at_ms=OLD.started_at_ms AND NEW.start_request_id=OLD.start_request_id AND NEW.fact_revision=OLD.fact_revision+1) OR (OLD.state='STARTED' AND NEW.state='DECIDED' AND NEW.head_revision=OLD.head_revision AND NEW.started_at_ms=OLD.started_at_ms AND NEW.start_request_id=OLD.start_request_id AND NEW.fact_revision=OLD.fact_revision AND EXISTS(SELECT 1 FROM ops_org_mission_dispositions d WHERE d.plan_id=OLD.plan_id AND d.kind='DECIDED' AND d.fact_revision=OLD.fact_revision)) OR (OLD.state='STARTED' AND NEW.state='REPLANNED' AND NEW.head_revision=OLD.head_revision AND NEW.started_at_ms=OLD.started_at_ms AND NEW.start_request_id=OLD.start_request_id AND NEW.fact_revision=OLD.fact_revision AND EXISTS(SELECT 1 FROM ops_org_mission_dispositions d WHERE d.plan_id=OLD.plan_id AND d.kind='REPLAN' AND d.fact_revision=OLD.fact_revision))) BEGIN SELECT RAISE(ABORT,'organization mission plan transition'); END",
)
.as_str();
const PLANS_IMMUTABLE_DELETE_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_mission_plans_immutable_delete BEFORE DELETE ON ops_org_mission_plans BEGIN SELECT RAISE(ABORT,'immutable organization mission plan'); END",
)
.as_str();

/// A version is inserted unsealed as the next revision of a DRAFT plan (or
/// the first revision of a plan created in the same transaction).
const PLAN_VERSIONS_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_mission_plan_versions_insert_guard BEFORE INSERT ON ops_org_mission_plan_versions WHEN NEW.sealed!=0 OR NOT EXISTS(SELECT 1 FROM ops_org_mission_plans p WHERE p.plan_id=NEW.plan_id AND p.organization_id=NEW.organization_id AND p.mission_id=NEW.mission_id AND p.state='DRAFT' AND (NEW.revision=p.head_revision+1 OR (NEW.revision=1 AND p.head_revision=1 AND NOT EXISTS(SELECT 1 FROM ops_org_mission_plan_versions v WHERE v.plan_id=NEW.plan_id)))) BEGIN SELECT RAISE(ABORT,'organization mission plan version head'); END",
)
.as_str();
/// The legacy seal pattern: the only update seals an unsealed version whose
/// obligation and candidate rows match its declared counts.
const PLAN_VERSIONS_SEAL_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_mission_plan_versions_seal BEFORE UPDATE ON ops_org_mission_plan_versions WHEN OLD.sealed!=0 OR NEW.sealed!=1 OR NEW.plan_id!=OLD.plan_id OR NEW.revision!=OLD.revision OR NEW.organization_id!=OLD.organization_id OR NEW.mission_id!=OLD.mission_id OR NEW.publish_request_id!=OLD.publish_request_id OR NEW.t0_commit_at_ms!=OLD.t0_commit_at_ms OR NEW.t1_submission_cutoff_ms!=OLD.t1_submission_cutoff_ms OR NEW.t2_checkpoint_ms!=OLD.t2_checkpoint_ms OR NEW.obligation_count!=OLD.obligation_count OR NEW.candidate_count!=OLD.candidate_count OR (SELECT COUNT(*) FROM ops_org_mission_obligations o WHERE o.plan_id=NEW.plan_id AND o.revision=NEW.revision)!=NEW.obligation_count OR (SELECT COUNT(*) FROM ops_org_mission_candidates c WHERE c.plan_id=NEW.plan_id AND c.revision=NEW.revision)!=NEW.candidate_count BEGIN SELECT RAISE(ABORT,'organization mission plan version seal'); END",
)
.as_str();
const PLAN_VERSIONS_IMMUTABLE_DELETE_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_mission_plan_versions_immutable_delete BEFORE DELETE ON ops_org_mission_plan_versions BEGIN SELECT RAISE(ABORT,'immutable organization mission plan version'); END",
)
.as_str();

const OBLIGATIONS_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_mission_obligations_insert_guard BEFORE INSERT ON ops_org_mission_obligations WHEN NOT EXISTS(SELECT 1 FROM ops_org_mission_plan_versions v WHERE v.plan_id=NEW.plan_id AND v.revision=NEW.revision AND v.sealed=0) BEGIN SELECT RAISE(ABORT,'organization mission obligation outside an unsealed version'); END",
)
.as_str();
const CANDIDATES_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_mission_candidates_insert_guard BEFORE INSERT ON ops_org_mission_candidates WHEN NOT EXISTS(SELECT 1 FROM ops_org_mission_plan_versions v WHERE v.plan_id=NEW.plan_id AND v.revision=NEW.revision AND v.sealed=0) OR NOT EXISTS(SELECT 1 FROM ops_org_mission_obligations o WHERE o.plan_id=NEW.plan_id AND o.revision=NEW.revision AND o.assignee_participation_id=NEW.participation_id) BEGIN SELECT RAISE(ABORT,'organization mission candidate without an obligation'); END",
)
.as_str();

/// Facts append to a STARTED plan of an OPEN mission at the next fact
/// revision.
const SUBMISSIONS_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_mission_submissions_insert_guard BEFORE INSERT ON ops_org_mission_submissions WHEN NOT EXISTS(SELECT 1 FROM ops_org_mission_plans p JOIN ops_org_missions m ON m.mission_id=p.mission_id WHERE p.plan_id=NEW.plan_id AND p.state='STARTED' AND m.state='OPEN' AND p.head_revision=NEW.revision AND p.fact_revision+1=NEW.fact_revision AND NEW.submitted_at_ms>=p.started_at_ms AND (NEW.dag_run_id IS NULL OR EXISTS(SELECT 1 FROM ops_org_dag_run_staffing s WHERE s.dag_run_id=NEW.dag_run_id AND s.organization_id=p.organization_id AND s.team_id=p.team_id))) BEGIN SELECT RAISE(ABORT,'organization mission submission'); END",
)
.as_str();
const VERDICTS_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_mission_verdicts_insert_guard BEFORE INSERT ON ops_org_mission_verdicts WHEN NOT EXISTS(SELECT 1 FROM ops_org_mission_plans p JOIN ops_org_missions m ON m.mission_id=p.mission_id JOIN ops_org_mission_plan_versions v ON v.plan_id=p.plan_id AND v.revision=p.head_revision JOIN ops_org_mission_obligations o ON o.plan_id=p.plan_id AND o.revision=p.head_revision AND o.obligation_id=NEW.obligation_id WHERE p.plan_id=NEW.plan_id AND p.state='STARTED' AND m.state='OPEN' AND p.head_revision=NEW.revision AND p.organization_id=NEW.organization_id AND p.fact_revision+1=NEW.fact_revision AND o.assignee_participation_id!=NEW.verifier_participation_id AND NEW.sequence=(SELECT COALESCE(MAX(w.sequence),0) FROM ops_org_mission_verdicts w WHERE w.plan_id=NEW.plan_id AND w.obligation_id=NEW.obligation_id)+1 AND ((NEW.verdict='ACCEPTED' AND EXISTS(SELECT 1 FROM ops_org_mission_submissions s WHERE s.submission_id=NEW.submission_id AND s.plan_id=NEW.plan_id AND s.obligation_id=NEW.obligation_id AND s.submitted_at_ms<=v.t1_submission_cutoff_ms)) OR (NEW.verdict='CONFIRMED_UNFULFILLED' AND NEW.recorded_at_ms>v.t1_submission_cutoff_ms))) BEGIN SELECT RAISE(ABORT,'organization mission verdict'); END",
)
.as_str();
const CANDIDATE_RESPONSES_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_mission_candidate_responses_insert_guard BEFORE INSERT ON ops_org_mission_candidate_responses WHEN NOT EXISTS(SELECT 1 FROM ops_org_mission_plans p JOIN ops_org_missions m ON m.mission_id=p.mission_id WHERE p.plan_id=NEW.plan_id AND p.state='STARTED' AND m.state='OPEN' AND p.head_revision=NEW.revision AND p.fact_revision+1=NEW.fact_revision AND NEW.sequence=(SELECT COALESCE(MAX(r.sequence),0) FROM ops_org_mission_candidate_responses r WHERE r.plan_id=NEW.plan_id AND r.participation_id=NEW.participation_id)+1) BEGIN SELECT RAISE(ABORT,'organization mission candidate response'); END",
)
.as_str();
const CANDIDATE_EVIDENCE_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_mission_candidate_evidence_insert_guard BEFORE INSERT ON ops_org_mission_candidate_evidence WHEN NOT EXISTS(SELECT 1 FROM ops_org_mission_plans p JOIN ops_org_missions m ON m.mission_id=p.mission_id WHERE p.plan_id=NEW.plan_id AND p.state='STARTED' AND m.state='OPEN' AND p.head_revision=NEW.revision AND p.fact_revision+1=NEW.fact_revision AND (NEW.submission_id IS NULL OR EXISTS(SELECT 1 FROM ops_org_mission_submissions s JOIN ops_org_mission_obligations o ON o.plan_id=s.plan_id AND o.revision=s.revision AND o.obligation_id=s.obligation_id WHERE s.submission_id=NEW.submission_id AND s.plan_id=NEW.plan_id AND o.assignee_participation_id=NEW.participation_id)) AND (NEW.dag_run_id IS NULL OR EXISTS(SELECT 1 FROM ops_org_dag_run_staffing s WHERE s.dag_run_id=NEW.dag_run_id AND s.organization_id=p.organization_id AND s.team_id=p.team_id))) BEGIN SELECT RAISE(ABORT,'organization mission candidate evidence'); END",
)
.as_str();

/// A disposition is the next one of a STARTED plan of an OPEN mission, at
/// the current fact and leadership revisions, at or after T2.
const DISPOSITIONS_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_mission_dispositions_insert_guard BEFORE INSERT ON ops_org_mission_dispositions WHEN NOT EXISTS(SELECT 1 FROM ops_org_mission_plans p JOIN ops_org_missions m ON m.mission_id=p.mission_id JOIN ops_org_mission_plan_versions v ON v.plan_id=p.plan_id AND v.revision=p.head_revision JOIN ops_org_team_leadership l ON l.organization_id=p.organization_id AND l.team_id=p.team_id WHERE p.plan_id=NEW.plan_id AND p.organization_id=NEW.organization_id AND p.team_id=NEW.team_id AND p.mission_id=NEW.mission_id AND p.state='STARTED' AND m.state='OPEN' AND p.head_revision=NEW.plan_revision AND p.fact_revision=NEW.fact_revision AND l.revision=NEW.leadership_revision_before AND NEW.recorded_at_ms>=v.t2_checkpoint_ms AND NEW.sequence=(SELECT COALESCE(MAX(d.sequence),0) FROM ops_org_mission_dispositions d WHERE d.plan_id=NEW.plan_id)+1 AND (NEW.selected_participation_id IS NULL OR EXISTS(SELECT 1 FROM ops_org_mission_candidates c WHERE c.plan_id=NEW.plan_id AND c.revision=NEW.plan_revision AND c.participation_id=NEW.selected_participation_id))) BEGIN SELECT RAISE(ABORT,'organization mission disposition'); END",
)
.as_str();
/// Member snapshots belong to the latest non-REPLAN disposition of a plan
/// that is still STARTED, so they are written with it and never later.
const DISPOSITION_MEMBERS_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_mission_disposition_members_insert_guard BEFORE INSERT ON ops_org_mission_disposition_members WHEN NOT EXISTS(SELECT 1 FROM ops_org_mission_dispositions d JOIN ops_org_mission_plans p ON p.plan_id=d.plan_id WHERE d.disposition_id=NEW.disposition_id AND d.kind!='REPLAN' AND p.state='STARTED' AND d.sequence=(SELECT MAX(x.sequence) FROM ops_org_mission_dispositions x WHERE x.plan_id=d.plan_id)) BEGIN SELECT RAISE(ABORT,'organization mission disposition member'); END",
)
.as_str();

/// `MERIT_SELECTED` is writable only as the exact effect of a `SELECTED`
/// disposition of the same Team on a LEADERLESS/CREATED leadership row, and
/// only for a leader who is a JOINED member of that Team.
const LEADERSHIP_MERIT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_team_leadership_merit_guard BEFORE UPDATE ON ops_org_team_leadership WHEN NEW.basis='MERIT_SELECTED' AND (OLD.state!='LEADERLESS' OR OLD.basis!='CREATED' OR NEW.state!='ACTIVE' OR NOT EXISTS(SELECT 1 FROM ops_org_mission_dispositions d WHERE d.disposition_id=NEW.basis_ref AND d.organization_id=NEW.organization_id AND d.team_id=NEW.team_id AND d.merit_outcome='SELECTED' AND d.selected_participation_id=NEW.leader_participation_id AND d.leadership_revision_before=OLD.revision AND d.leadership_revision_after=NEW.revision) OR NOT EXISTS(SELECT 1 FROM ops_team_members m WHERE m.workspace_id=NEW.organization_id AND m.team_id=NEW.team_id AND m.participation_id=NEW.leader_participation_id AND m.state='JOINED')) BEGIN SELECT RAISE(ABORT,'merit selected leadership without a matching disposition'); END",
)
.as_str();
const LEADERSHIP_MERIT_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_team_leadership_merit_insert_guard BEFORE INSERT ON ops_org_team_leadership WHEN NEW.basis='MERIT_SELECTED' BEGIN SELECT RAISE(ABORT,'merit selected leadership without a matching disposition'); END",
)
.as_str();

/// Append-only rows: one immutable-update and one immutable-delete trigger.
macro_rules! immutable_triggers {
    ($update:ident, $delete:ident, $table:literal) => {
        const $update: &str = StaticSql::ddl(concat!(
            "CREATE TRIGGER ",
            $table,
            "_immutable_update BEFORE UPDATE ON ",
            $table,
            " BEGIN SELECT RAISE(ABORT,'immutable ",
            $table,
            "'); END"
        ))
        .as_str();
        const $delete: &str = StaticSql::ddl(concat!(
            "CREATE TRIGGER ",
            $table,
            "_immutable_delete BEFORE DELETE ON ",
            $table,
            " BEGIN SELECT RAISE(ABORT,'immutable ",
            $table,
            "'); END"
        ))
        .as_str();
    };
}

immutable_triggers!(
    OBLIGATIONS_IMMUTABLE_UPDATE_SQL,
    OBLIGATIONS_IMMUTABLE_DELETE_SQL,
    "ops_org_mission_obligations"
);
immutable_triggers!(
    CANDIDATES_IMMUTABLE_UPDATE_SQL,
    CANDIDATES_IMMUTABLE_DELETE_SQL,
    "ops_org_mission_candidates"
);
immutable_triggers!(
    SUBMISSIONS_IMMUTABLE_UPDATE_SQL,
    SUBMISSIONS_IMMUTABLE_DELETE_SQL,
    "ops_org_mission_submissions"
);
immutable_triggers!(
    VERDICTS_IMMUTABLE_UPDATE_SQL,
    VERDICTS_IMMUTABLE_DELETE_SQL,
    "ops_org_mission_verdicts"
);
immutable_triggers!(
    CANDIDATE_RESPONSES_IMMUTABLE_UPDATE_SQL,
    CANDIDATE_RESPONSES_IMMUTABLE_DELETE_SQL,
    "ops_org_mission_candidate_responses"
);
immutable_triggers!(
    CANDIDATE_EVIDENCE_IMMUTABLE_UPDATE_SQL,
    CANDIDATE_EVIDENCE_IMMUTABLE_DELETE_SQL,
    "ops_org_mission_candidate_evidence"
);
immutable_triggers!(
    DISPOSITIONS_IMMUTABLE_UPDATE_SQL,
    DISPOSITIONS_IMMUTABLE_DELETE_SQL,
    "ops_org_mission_dispositions"
);
immutable_triggers!(
    DISPOSITION_MEMBERS_IMMUTABLE_UPDATE_SQL,
    DISPOSITION_MEMBERS_IMMUTABLE_DELETE_SQL,
    "ops_org_mission_disposition_members"
);

/// Canonical Mission tables in foreign-key order, then the index and the
/// triggers. They follow the slice-1 Organization tables they reference.
const OBJECTS: &[(&str, &str, &str)] = &[
    ("table", "ops_org_missions", MISSIONS_SQL),
    ("table", "ops_org_mission_plans", PLANS_SQL),
    ("table", "ops_org_mission_plan_versions", PLAN_VERSIONS_SQL),
    ("table", "ops_org_mission_obligations", OBLIGATIONS_SQL),
    ("table", "ops_org_mission_candidates", CANDIDATES_SQL),
    ("table", "ops_org_mission_submissions", SUBMISSIONS_SQL),
    ("table", "ops_org_mission_verdicts", VERDICTS_SQL),
    (
        "table",
        "ops_org_mission_candidate_responses",
        CANDIDATE_RESPONSES_SQL,
    ),
    (
        "table",
        "ops_org_mission_candidate_evidence",
        CANDIDATE_EVIDENCE_SQL,
    ),
    ("table", "ops_org_mission_dispositions", DISPOSITIONS_SQL),
    (
        "table",
        "ops_org_mission_disposition_members",
        DISPOSITION_MEMBERS_SQL,
    ),
    (
        "index",
        "ops_org_missions_open_team_idx",
        OPEN_MISSION_INDEX_SQL,
    ),
    (
        "trigger",
        "ops_org_missions_transition",
        MISSIONS_TRANSITION_SQL,
    ),
    (
        "trigger",
        "ops_org_missions_immutable_delete",
        MISSIONS_IMMUTABLE_DELETE_SQL,
    ),
    (
        "trigger",
        "ops_org_mission_plans_insert_guard",
        PLANS_INSERT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_mission_plans_transition",
        PLANS_TRANSITION_SQL,
    ),
    (
        "trigger",
        "ops_org_mission_plans_immutable_delete",
        PLANS_IMMUTABLE_DELETE_SQL,
    ),
    (
        "trigger",
        "ops_org_mission_plan_versions_insert_guard",
        PLAN_VERSIONS_INSERT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_mission_plan_versions_seal",
        PLAN_VERSIONS_SEAL_SQL,
    ),
    (
        "trigger",
        "ops_org_mission_plan_versions_immutable_delete",
        PLAN_VERSIONS_IMMUTABLE_DELETE_SQL,
    ),
    (
        "trigger",
        "ops_org_mission_obligations_insert_guard",
        OBLIGATIONS_INSERT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_mission_obligations_immutable_update",
        OBLIGATIONS_IMMUTABLE_UPDATE_SQL,
    ),
    (
        "trigger",
        "ops_org_mission_obligations_immutable_delete",
        OBLIGATIONS_IMMUTABLE_DELETE_SQL,
    ),
    (
        "trigger",
        "ops_org_mission_candidates_insert_guard",
        CANDIDATES_INSERT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_mission_candidates_immutable_update",
        CANDIDATES_IMMUTABLE_UPDATE_SQL,
    ),
    (
        "trigger",
        "ops_org_mission_candidates_immutable_delete",
        CANDIDATES_IMMUTABLE_DELETE_SQL,
    ),
    (
        "trigger",
        "ops_org_mission_submissions_insert_guard",
        SUBMISSIONS_INSERT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_mission_submissions_immutable_update",
        SUBMISSIONS_IMMUTABLE_UPDATE_SQL,
    ),
    (
        "trigger",
        "ops_org_mission_submissions_immutable_delete",
        SUBMISSIONS_IMMUTABLE_DELETE_SQL,
    ),
    (
        "trigger",
        "ops_org_mission_verdicts_insert_guard",
        VERDICTS_INSERT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_mission_verdicts_immutable_update",
        VERDICTS_IMMUTABLE_UPDATE_SQL,
    ),
    (
        "trigger",
        "ops_org_mission_verdicts_immutable_delete",
        VERDICTS_IMMUTABLE_DELETE_SQL,
    ),
    (
        "trigger",
        "ops_org_mission_candidate_responses_insert_guard",
        CANDIDATE_RESPONSES_INSERT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_mission_candidate_responses_immutable_update",
        CANDIDATE_RESPONSES_IMMUTABLE_UPDATE_SQL,
    ),
    (
        "trigger",
        "ops_org_mission_candidate_responses_immutable_delete",
        CANDIDATE_RESPONSES_IMMUTABLE_DELETE_SQL,
    ),
    (
        "trigger",
        "ops_org_mission_candidate_evidence_insert_guard",
        CANDIDATE_EVIDENCE_INSERT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_mission_candidate_evidence_immutable_update",
        CANDIDATE_EVIDENCE_IMMUTABLE_UPDATE_SQL,
    ),
    (
        "trigger",
        "ops_org_mission_candidate_evidence_immutable_delete",
        CANDIDATE_EVIDENCE_IMMUTABLE_DELETE_SQL,
    ),
    (
        "trigger",
        "ops_org_mission_dispositions_insert_guard",
        DISPOSITIONS_INSERT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_mission_dispositions_immutable_update",
        DISPOSITIONS_IMMUTABLE_UPDATE_SQL,
    ),
    (
        "trigger",
        "ops_org_mission_dispositions_immutable_delete",
        DISPOSITIONS_IMMUTABLE_DELETE_SQL,
    ),
    (
        "trigger",
        "ops_org_mission_disposition_members_insert_guard",
        DISPOSITION_MEMBERS_INSERT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_mission_disposition_members_immutable_update",
        DISPOSITION_MEMBERS_IMMUTABLE_UPDATE_SQL,
    ),
    (
        "trigger",
        "ops_org_mission_disposition_members_immutable_delete",
        DISPOSITION_MEMBERS_IMMUTABLE_DELETE_SQL,
    ),
    (
        "trigger",
        "ops_org_team_leadership_merit_guard",
        LEADERSHIP_MERIT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_team_leadership_merit_insert_guard",
        LEADERSHIP_MERIT_INSERT_GUARD_SQL,
    ),
];

/// Tables in the same order, for existing catalogs.
const SIDECAR_TABLES: &[&str] = &[
    MISSIONS_IF_NOT_EXISTS_SQL,
    PLANS_IF_NOT_EXISTS_SQL,
    PLAN_VERSIONS_IF_NOT_EXISTS_SQL,
    OBLIGATIONS_IF_NOT_EXISTS_SQL,
    CANDIDATES_IF_NOT_EXISTS_SQL,
    SUBMISSIONS_IF_NOT_EXISTS_SQL,
    VERDICTS_IF_NOT_EXISTS_SQL,
    CANDIDATE_RESPONSES_IF_NOT_EXISTS_SQL,
    CANDIDATE_EVIDENCE_IF_NOT_EXISTS_SQL,
    DISPOSITIONS_IF_NOT_EXISTS_SQL,
    DISPOSITION_MEMBERS_IF_NOT_EXISTS_SQL,
    OPEN_MISSION_INDEX_IF_NOT_EXISTS_SQL,
];

pub(in crate::organization) const fn schema_objects()
-> &'static [(&'static str, &'static str, &'static str)] {
    OBJECTS
}

pub(in crate::organization) fn create_schema(
    transaction: &Transaction<'_>,
) -> Result<(), OperationsError> {
    for &(_, _, sql) in OBJECTS {
        transaction.execute_batch(sql)?;
    }
    Ok(())
}

/// The installed function body of one named trigger in the current schema.
const TRIGGER_SOURCE_SQL: &str = "SELECT p.prosrc FROM pg_catalog.pg_trigger tg JOIN pg_catalog.pg_class c ON c.oid=tg.tgrelid JOIN pg_catalog.pg_namespace n ON n.oid=c.relnamespace JOIN pg_catalog.pg_proc p ON p.oid=tg.tgfoid WHERE n.nspname=current_schema() AND tg.tgname=$1 AND NOT tg.tgisinternal";
const TRIGGER_BODY_QUOTE: &str = "$ops_trig$";

/// The PL/pgSQL body the translated trigger DDL installs, if the translation
/// has the expected dollar-quoted form.
fn expected_trigger_source(sql: &str) -> Option<String> {
    let translated = crate::pg_db::translate::translate_statement(sql);
    let (_, rest) = translated.split_once(TRIGGER_BODY_QUOTE)?;
    let (body, _) = rest.split_once(TRIGGER_BODY_QUOTE)?;
    Some(body.to_owned())
}

/// Create the Mission tables and index in an existing version-7 catalog and
/// bring every Mission trigger to its current text. A trigger whose
/// installed body already matches is left untouched, so a second start is a
/// no-op; a missing or different one is re-created (`CREATE OR REPLACE
/// FUNCTION`, `DROP TRIGGER IF EXISTS`, `CREATE TRIGGER`) in this
/// transaction. Rows are never rewritten.
pub(in crate::organization) fn ensure_pg_sidecar_objects(
    transaction: &Transaction<'_>,
) -> Result<(), OperationsError> {
    for sql in SIDECAR_TABLES {
        transaction.execute_batch(sql)?;
    }
    for sql in stale_triggers(transaction)?.into_iter().map(|(_, sql)| sql) {
        transaction.execute_batch(sql)?;
    }
    Ok(())
}

/// Mission triggers that are missing or whose installed body differs from
/// the current translated DDL, with that DDL.
pub(super) fn stale_triggers(
    connection: &Connection,
) -> Result<Vec<(&'static str, &'static str)>, OperationsError> {
    let mut stale = Vec::new();
    for &(kind, name, sql) in OBJECTS {
        if kind != "trigger" {
            continue;
        }
        let installed: Option<String> = connection
            .query_row_raw(TRIGGER_SOURCE_SQL, crate::pg_db::params![name], |row| {
                row.get(0)
            })
            .optional()?;
        let current = expected_trigger_source(sql);
        if installed.is_none() || current.is_none() || installed != current {
            stale.push((name, sql));
        }
    }
    Ok(stale)
}
