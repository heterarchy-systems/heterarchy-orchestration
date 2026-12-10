//! Schema of Team governance: recall motions with the roster frozen at open
//! and immutable ballots (the motion tables also keep the legacy closed
//! successor elections readable), the successor selection tables
//! (`succession::schema`), the agent-performed recall tables
//! (`recall::schema`), the Orchestrator replacement tables
//! (`orchestrator::schema`), and the guards that make the RECALLED and
//! SUCCESSOR leadership bases writable only as the effect of a matching
//! closed recall or selection and every leadership update the next revision
//! of an allowed transition.
//!
//! Tables are canonical and also created `IF NOT EXISTS` for existing
//! version-7 catalogs; triggers are brought to their current body through
//! the shared installed-body comparison, scoped to the current schema.

use crate::OperationsError;
use crate::pg_db::Transaction;
use crate::static_sql::StaticSql;

use super::orchestrator::schema as orchestrator;
use super::recall::schema as recall;
use super::succession::schema as succession;

type SchemaObject = (&'static str, &'static str, &'static str);

governance_table!(
    MOTIONS_SQL,
    MOTIONS_IF_NOT_EXISTS_SQL,
    "ops_org_motions (motion_id BLOB PRIMARY KEY NOT NULL CHECK(length(motion_id)=16 AND motion_id!=zeroblob(16)), organization_id BLOB NOT NULL REFERENCES ops_org_registry(organization_id) CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), team_id BLOB NOT NULL CHECK(length(team_id)=16 AND team_id!=zeroblob(16)), kind TEXT NOT NULL CHECK(kind IN('RECALL','SUCCESSOR_ELECTION')), state TEXT NOT NULL CHECK(state IN('OPEN','CLOSED')), revision INTEGER NOT NULL CHECK(revision IN(1,2)), open_request_id BLOB NOT NULL UNIQUE CHECK(length(open_request_id)=16 AND open_request_id!=zeroblob(16)), close_request_id BLOB UNIQUE CHECK(close_request_id IS NULL OR (length(close_request_id)=16 AND close_request_id!=zeroblob(16))), leadership_revision_at_open INTEGER NOT NULL CHECK(leadership_revision_at_open>=1), leadership_basis_at_open TEXT NOT NULL CHECK(leadership_basis_at_open IN('CREATED','MERIT_SELECTED','RECALLED','SUCCESSOR','VACATED')), incumbent_participation_id BLOB CHECK(incumbent_participation_id IS NULL OR (length(incumbent_participation_id)=16 AND incumbent_participation_id!=zeroblob(16))), nominee_participation_id BLOB CHECK(nominee_participation_id IS NULL OR (length(nominee_participation_id)=16 AND nominee_participation_id!=zeroblob(16))), registered_member_count INTEGER NOT NULL CHECK(registered_member_count BETWEEN 1 AND 8), incumbent_included INTEGER NOT NULL CHECK(incumbent_included IN(0,1)), electorate_count INTEGER NOT NULL CHECK(electorate_count BETWEEN 2 AND 8 AND electorate_count<=registered_member_count), required_quorum INTEGER NOT NULL CHECK(required_quorum BETWEEN 1 AND electorate_count), minimum_yes_votes INTEGER NOT NULL CHECK(minimum_yes_votes BETWEEN 2 AND electorate_count), opened_at_ms INTEGER NOT NULL CHECK(opened_at_ms>=0), deadline_at_ms INTEGER NOT NULL CHECK(deadline_at_ms>opened_at_ms), closed_at_ms INTEGER CHECK(closed_at_ms IS NULL OR closed_at_ms>=opened_at_ms), outcome TEXT CHECK(outcome IS NULL OR outcome IN('RECALLED','RETAINED','INVALIDATED','ELECTED','NOT_ELECTED','NO_QUORUM','VOIDED')), void_reason TEXT CHECK(void_reason IS NULL OR void_reason IN('LEADERSHIP_CHANGED','NOMINEE_LEFT','TEAM_RETIRED')), yes_count INTEGER CHECK(yes_count IS NULL OR yes_count>=0), no_count INTEGER CHECK(no_count IS NULL OR no_count>=0), abstain_count INTEGER CHECK(abstain_count IS NULL OR abstain_count>=0), absent_count INTEGER CHECK(absent_count IS NULL OR absent_count>=0), lockout_until_ms INTEGER CHECK(lockout_until_ms IS NULL OR lockout_until_ms>deadline_at_ms), leadership_revision_after INTEGER CHECK(leadership_revision_after IS NULL OR leadership_revision_after=leadership_revision_at_open+1), CHECK((kind='RECALL' AND incumbent_participation_id IS NOT NULL AND nominee_participation_id IS NULL) OR (kind='SUCCESSOR_ELECTION' AND nominee_participation_id IS NOT NULL AND incumbent_participation_id IS NULL)), CHECK(incumbent_included=0 OR (kind='RECALL' AND registered_member_count=4)), CHECK((state='OPEN' AND revision=1 AND outcome IS NULL AND closed_at_ms IS NULL AND close_request_id IS NULL) OR (state='CLOSED' AND revision=2 AND outcome IS NOT NULL AND closed_at_ms IS NOT NULL AND close_request_id IS NOT NULL)), CHECK(outcome IS NULL OR outcome='VOIDED' OR (kind='RECALL' AND outcome IN('RECALLED','RETAINED','INVALIDATED')) OR (kind='SUCCESSOR_ELECTION' AND outcome IN('ELECTED','NOT_ELECTED','NO_QUORUM'))), CHECK((COALESCE(outcome,'')='VOIDED')=(void_reason IS NOT NULL)), CHECK(COALESCE(void_reason,'')!='NOMINEE_LEFT' OR kind='SUCCESSOR_ELECTION'), CHECK((state='CLOSED' AND COALESCE(outcome,'')!='VOIDED')=(yes_count IS NOT NULL)), CHECK((yes_count IS NULL AND no_count IS NULL AND abstain_count IS NULL AND absent_count IS NULL) OR (yes_count IS NOT NULL AND no_count IS NOT NULL AND abstain_count IS NOT NULL AND absent_count IS NOT NULL AND yes_count+no_count+abstain_count+absent_count=electorate_count)), CHECK((COALESCE(outcome,'')='INVALIDATED')=(lockout_until_ms IS NOT NULL)), CHECK((COALESCE(outcome,'') IN('RECALLED','ELECTED'))=(leadership_revision_after IS NOT NULL)), CHECK(COALESCE(outcome,'VOIDED')='VOIDED' OR closed_at_ms>=deadline_at_ms), FOREIGN KEY(organization_id,team_id) REFERENCES ops_org_team_settings(organization_id,team_id), FOREIGN KEY(organization_id,incumbent_participation_id) REFERENCES ops_workspace_participations(workspace_id,participation_id), FOREIGN KEY(organization_id,nominee_participation_id) REFERENCES ops_workspace_participations(workspace_id,participation_id))"
);

governance_table!(
    ELECTORATE_SQL,
    ELECTORATE_IF_NOT_EXISTS_SQL,
    "ops_org_motion_electorate (motion_id BLOB NOT NULL REFERENCES ops_org_motions(motion_id) CHECK(length(motion_id)=16 AND motion_id!=zeroblob(16)), participation_id BLOB NOT NULL CHECK(length(participation_id)=16 AND participation_id!=zeroblob(16)), organization_id BLOB NOT NULL CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), joined_at_ms INTEGER NOT NULL CHECK(joined_at_ms>=0), position TEXT NOT NULL CHECK(position IN('INCUMBENT','NOMINEE','MEMBER')), eligibility TEXT NOT NULL CHECK(eligibility IN('TENURE','FINALIZED_PERFORMANCE','INELIGIBLE','EXCLUDED_INCUMBENT')), performance_disposition_id BLOB CHECK(performance_disposition_id IS NULL OR (length(performance_disposition_id)=16 AND performance_disposition_id!=zeroblob(16))), accepted_weight INTEGER CHECK(accepted_weight IS NULL OR accepted_weight>=0), obligation_weight INTEGER CHECK(obligation_weight IS NULL OR obligation_weight>0), PRIMARY KEY(motion_id,participation_id), CHECK((performance_disposition_id IS NULL AND accepted_weight IS NULL AND obligation_weight IS NULL) OR (performance_disposition_id IS NOT NULL AND accepted_weight IS NOT NULL AND obligation_weight IS NOT NULL AND accepted_weight<=obligation_weight)), CHECK(eligibility!='FINALIZED_PERFORMANCE' OR performance_disposition_id IS NOT NULL), CHECK(eligibility!='EXCLUDED_INCUMBENT' OR position='INCUMBENT'), FOREIGN KEY(performance_disposition_id,participation_id) REFERENCES ops_org_mission_disposition_members(disposition_id,participation_id), FOREIGN KEY(organization_id,participation_id) REFERENCES ops_workspace_participations(workspace_id,participation_id))"
);

governance_table!(
    BALLOTS_SQL,
    BALLOTS_IF_NOT_EXISTS_SQL,
    "ops_org_motion_ballots (motion_id BLOB NOT NULL CHECK(length(motion_id)=16 AND motion_id!=zeroblob(16)), voter_participation_id BLOB NOT NULL CHECK(length(voter_participation_id)=16 AND voter_participation_id!=zeroblob(16)), request_id BLOB NOT NULL UNIQUE CHECK(length(request_id)=16 AND request_id!=zeroblob(16)), sequence INTEGER NOT NULL CHECK(sequence>=1), choice TEXT NOT NULL CHECK(choice IN('YES','NO','ABSTAIN')), recorded_at_ms INTEGER NOT NULL CHECK(recorded_at_ms>=0), PRIMARY KEY(motion_id,voter_participation_id), UNIQUE(motion_id,sequence), FOREIGN KEY(motion_id,voter_participation_id) REFERENCES ops_org_motion_electorate(motion_id,participation_id))"
);

const OPEN_MOTION_INDEX_SQL: &str = StaticSql::ddl(
    "CREATE UNIQUE INDEX ops_org_motions_open_team_idx ON ops_org_motions(organization_id,team_id) WHERE state='OPEN'",
)
.as_str();
const OPEN_MOTION_INDEX_IF_NOT_EXISTS_SQL: &str = StaticSql::ddl(
    "CREATE UNIQUE INDEX IF NOT EXISTS ops_org_motions_open_team_idx ON ops_org_motions(organization_id,team_id) WHERE state='OPEN'",
)
.as_str();
const TEAM_MOTIONS_INDEX_SQL: &str = StaticSql::ddl(
    "CREATE INDEX ops_org_motions_team_idx ON ops_org_motions(organization_id,team_id,opened_at_ms)",
)
.as_str();
const TEAM_MOTIONS_INDEX_IF_NOT_EXISTS_SQL: &str = StaticSql::ddl(
    "CREATE INDEX IF NOT EXISTS ops_org_motions_team_idx ON ops_org_motions(organization_id,team_id,opened_at_ms)",
)
.as_str();

/// A motion opens against the current leadership row: a recall names the
/// ACTIVE leader, never includes it as an elector, and never opens beside
/// an OPEN successor selection. Successor
/// elections were replaced by the merit-based
/// successor selection; a legacy closed election stays readable, and no new
/// one can be recorded.
const MOTIONS_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_motions_insert_guard BEFORE INSERT ON ops_org_motions WHEN NEW.state!='OPEN' OR NEW.revision!=1 OR NEW.kind!='RECALL' OR NOT EXISTS(SELECT 1 FROM ops_org_team_leadership l WHERE l.organization_id=NEW.organization_id AND l.team_id=NEW.team_id AND l.revision=NEW.leadership_revision_at_open AND l.basis=NEW.leadership_basis_at_open AND l.state='ACTIVE' AND l.leader_participation_id=NEW.incumbent_participation_id) OR NEW.incumbent_included!=0 OR EXISTS(SELECT 1 FROM ops_org_successor_selections s WHERE s.organization_id=NEW.organization_id AND s.team_id=NEW.team_id AND s.state='OPEN') BEGIN SELECT RAISE(ABORT,'organization motion open'); END",
)
.as_str();
/// Motions move only OPEN to CLOSED, with every frozen column fixed and the
/// stored counts equal to the ballots of the frozen electorate.
const MOTIONS_TRANSITION_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_motions_transition BEFORE UPDATE ON ops_org_motions WHEN OLD.state!='OPEN' OR NEW.state!='CLOSED' OR NEW.revision!=2 OR NEW.motion_id!=OLD.motion_id OR NEW.organization_id!=OLD.organization_id OR NEW.team_id!=OLD.team_id OR NEW.kind!=OLD.kind OR NEW.open_request_id!=OLD.open_request_id OR NEW.leadership_revision_at_open!=OLD.leadership_revision_at_open OR NEW.leadership_basis_at_open!=OLD.leadership_basis_at_open OR NEW.incumbent_participation_id IS NOT OLD.incumbent_participation_id OR NEW.nominee_participation_id IS NOT OLD.nominee_participation_id OR NEW.registered_member_count!=OLD.registered_member_count OR NEW.incumbent_included!=OLD.incumbent_included OR NEW.electorate_count!=OLD.electorate_count OR NEW.required_quorum!=OLD.required_quorum OR NEW.minimum_yes_votes!=OLD.minimum_yes_votes OR NEW.opened_at_ms!=OLD.opened_at_ms OR NEW.deadline_at_ms!=OLD.deadline_at_ms OR (NEW.outcome!='VOIDED' AND (NEW.yes_count!=(SELECT COUNT(*) FROM ops_org_motion_ballots b WHERE b.motion_id=OLD.motion_id AND b.choice='YES') OR NEW.no_count!=(SELECT COUNT(*) FROM ops_org_motion_ballots b WHERE b.motion_id=OLD.motion_id AND b.choice='NO') OR NEW.abstain_count!=(SELECT COUNT(*) FROM ops_org_motion_ballots b WHERE b.motion_id=OLD.motion_id AND b.choice='ABSTAIN'))) BEGIN SELECT RAISE(ABORT,'organization motion transition'); END",
)
.as_str();
const MOTIONS_IMMUTABLE_DELETE_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_motions_immutable_delete BEFORE DELETE ON ops_org_motions BEGIN SELECT RAISE(ABORT,'immutable organization motion'); END",
)
.as_str();

/// The roster is written with its OPEN motion, before any ballot, and never
/// beyond the registered member count; the incumbent under recall is on it
/// only as `EXCLUDED_INCUMBENT`, never an elector of its own recall.
const ELECTORATE_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_motion_electorate_insert_guard BEFORE INSERT ON ops_org_motion_electorate WHEN NOT EXISTS(SELECT 1 FROM ops_org_motions m WHERE m.motion_id=NEW.motion_id AND m.organization_id=NEW.organization_id AND m.state='OPEN' AND (SELECT COUNT(*) FROM ops_org_motion_electorate e WHERE e.motion_id=NEW.motion_id)<m.registered_member_count AND (NEW.participation_id=m.incumbent_participation_id)=(NEW.position='INCUMBENT') AND (NEW.position!='INCUMBENT' OR NEW.eligibility='EXCLUDED_INCUMBENT')) OR EXISTS(SELECT 1 FROM ops_org_motion_ballots b WHERE b.motion_id=NEW.motion_id) BEGIN SELECT RAISE(ABORT,'organization motion electorate'); END",
)
.as_str();
/// A ballot is the next one of an OPEN motion. On an agent-driven recall it
/// is the vote of the ballot act recorded with it (request id = turn id);
/// on a legacy motion, from a voter of the frozen electorate inside
/// `[opened, deadline)`.
const BALLOTS_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_motion_ballots_insert_guard BEFORE INSERT ON ops_org_motion_ballots WHEN (NOT EXISTS(SELECT 1 FROM ops_org_proceedings p WHERE p.motion_id=NEW.motion_id) AND NOT EXISTS(SELECT 1 FROM ops_org_motions m JOIN ops_org_motion_electorate e ON e.motion_id=m.motion_id WHERE m.motion_id=NEW.motion_id AND m.state='OPEN' AND e.participation_id=NEW.voter_participation_id AND e.eligibility IN('TENURE','FINALIZED_PERFORMANCE') AND NEW.recorded_at_ms>=m.opened_at_ms AND NEW.recorded_at_ms<m.deadline_at_ms)) OR (EXISTS(SELECT 1 FROM ops_org_proceedings p WHERE p.motion_id=NEW.motion_id) AND NOT EXISTS(SELECT 1 FROM ops_org_proceeding_ballot_acts a JOIN ops_org_motions m ON m.motion_id=a.subject_id WHERE a.subject_id=NEW.motion_id AND a.participation_id=NEW.voter_participation_id AND a.turn_id=NEW.request_id AND a.kind=NEW.choice AND a.recorded_at_ms=NEW.recorded_at_ms AND m.state='OPEN')) OR NEW.sequence!=(SELECT COALESCE(MAX(b.sequence),0) FROM ops_org_motion_ballots b WHERE b.motion_id=NEW.motion_id)+1 BEGIN SELECT RAISE(ABORT,'organization motion ballot'); END",
)
.as_str();

/// RECALLED is writable only as the exact effect of a CLOSED, RECALLED
/// recall of the same Team against the leader it removes, or of the
/// owner's REPLACE answer to a recall review of that leader and revision.
const LEADERSHIP_RECALL_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_team_leadership_recall_guard BEFORE UPDATE ON ops_org_team_leadership WHEN NEW.basis='RECALLED' AND (OLD.state!='ACTIVE' OR NEW.state!='LEADERLESS' OR NOT (EXISTS(SELECT 1 FROM ops_org_motions m WHERE m.motion_id=NEW.basis_ref AND m.organization_id=NEW.organization_id AND m.team_id=NEW.team_id AND m.kind='RECALL' AND m.state='CLOSED' AND m.outcome='RECALLED' AND m.incumbent_participation_id=OLD.leader_participation_id AND m.leadership_revision_at_open=OLD.revision AND m.leadership_revision_after=NEW.revision) OR EXISTS(SELECT 1 FROM ops_org_owner_decisions d JOIN ops_org_recall_reviews r ON r.decision_id=d.decision_id WHERE d.decision_id=NEW.basis_ref AND d.organization_id=NEW.organization_id AND d.team_id=NEW.team_id AND d.kind='RECALL_REVIEW' AND d.state='RESOLVED' AND d.resolution='REPLACE' AND r.leader_participation_id=OLD.leader_participation_id AND r.leadership_revision=OLD.revision))) BEGIN SELECT RAISE(ABORT,'recalled leadership without a matching recall'); END",
)
.as_str();
/// SUCCESSOR is writable only as the exact effect of a CLOSED, SELECTED
/// successor selection on a recalled or vacated LEADERLESS row, for the
/// selected participation, a JOINED member of that Team. A legacy SUCCESSOR
/// row keeps every later transition: this guard only judges writes of the
/// SUCCESSOR basis.
const LEADERSHIP_SUCCESSOR_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_team_leadership_successor_guard BEFORE UPDATE ON ops_org_team_leadership WHEN NEW.basis='SUCCESSOR' AND (OLD.state!='LEADERLESS' OR OLD.basis NOT IN('RECALLED','VACATED') OR NEW.state!='ACTIVE' OR NOT EXISTS(SELECT 1 FROM ops_org_successor_selections s WHERE s.selection_id=NEW.basis_ref AND s.organization_id=NEW.organization_id AND s.team_id=NEW.team_id AND s.state='CLOSED' AND s.outcome='SELECTED' AND s.selected_participation_id=NEW.leader_participation_id AND s.leadership_revision_at_open=OLD.revision AND s.leadership_revision_after=NEW.revision) OR NOT EXISTS(SELECT 1 FROM ops_team_members t WHERE t.workspace_id=NEW.organization_id AND t.team_id=NEW.team_id AND t.participation_id=NEW.leader_participation_id AND t.state='JOINED')) BEGIN SELECT RAISE(ABORT,'successor leadership without a matching selection'); END",
)
.as_str();

/// Every leadership update is the next revision; CREATED is never written
/// again, and VACATED only removes an ACTIVE leader. With the merit, recall
/// and successor guards, every basis an update writes is accounted for.
const LEADERSHIP_TRANSITION_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_team_leadership_transition_guard BEFORE UPDATE ON ops_org_team_leadership WHEN NEW.revision!=OLD.revision+1 OR NEW.basis='CREATED' OR (NEW.basis='VACATED' AND (OLD.state!='ACTIVE' OR NEW.state!='LEADERLESS')) BEGIN SELECT RAISE(ABORT,'organization leadership transition'); END",
)
.as_str();
const LEADERSHIP_MOTION_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_team_leadership_motion_insert_guard BEFORE INSERT ON ops_org_team_leadership WHEN NEW.basis IN('RECALLED','SUCCESSOR') BEGIN SELECT RAISE(ABORT,'motion leadership without a matching motion'); END",
)
.as_str();

immutable_triggers!(
    ELECTORATE_IMMUTABLE_UPDATE_SQL,
    ELECTORATE_IMMUTABLE_DELETE_SQL,
    "ops_org_motion_electorate"
);
immutable_triggers!(
    BALLOTS_IMMUTABLE_UPDATE_SQL,
    BALLOTS_IMMUTABLE_DELETE_SQL,
    "ops_org_motion_ballots"
);

const MOTION_TABLES: &[SchemaObject] = &[
    ("table", "ops_org_motions", MOTIONS_SQL),
    ("table", "ops_org_motion_electorate", ELECTORATE_SQL),
    ("table", "ops_org_motion_ballots", BALLOTS_SQL),
];

const MOTION_INDEXES: &[SchemaObject] = &[
    (
        "index",
        "ops_org_motions_open_team_idx",
        OPEN_MOTION_INDEX_SQL,
    ),
    ("index", "ops_org_motions_team_idx", TEAM_MOTIONS_INDEX_SQL),
];

const MOTION_TRIGGERS: &[SchemaObject] = &[
    (
        "trigger",
        "ops_org_motions_insert_guard",
        MOTIONS_INSERT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_motions_transition",
        MOTIONS_TRANSITION_SQL,
    ),
    (
        "trigger",
        "ops_org_motions_immutable_delete",
        MOTIONS_IMMUTABLE_DELETE_SQL,
    ),
    (
        "trigger",
        "ops_org_motion_electorate_insert_guard",
        ELECTORATE_INSERT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_motion_electorate_immutable_update",
        ELECTORATE_IMMUTABLE_UPDATE_SQL,
    ),
    (
        "trigger",
        "ops_org_motion_electorate_immutable_delete",
        ELECTORATE_IMMUTABLE_DELETE_SQL,
    ),
    (
        "trigger",
        "ops_org_motion_ballots_insert_guard",
        BALLOTS_INSERT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_motion_ballots_immutable_update",
        BALLOTS_IMMUTABLE_UPDATE_SQL,
    ),
    (
        "trigger",
        "ops_org_motion_ballots_immutable_delete",
        BALLOTS_IMMUTABLE_DELETE_SQL,
    ),
    (
        "trigger",
        "ops_org_team_leadership_recall_guard",
        LEADERSHIP_RECALL_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_team_leadership_successor_guard",
        LEADERSHIP_SUCCESSOR_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_team_leadership_transition_guard",
        LEADERSHIP_TRANSITION_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_team_leadership_motion_insert_guard",
        LEADERSHIP_MOTION_INSERT_GUARD_SQL,
    ),
];

/// The parts of [`OBJECTS`], in order: every table in foreign-key order,
/// then the indexes, then the triggers.
const PARTS: [&[SchemaObject]; 12] = [
    MOTION_TABLES,
    succession::TABLES,
    recall::TABLES,
    orchestrator::TABLES,
    MOTION_INDEXES,
    succession::INDEXES,
    recall::INDEXES,
    orchestrator::INDEXES,
    MOTION_TRIGGERS,
    succession::TRIGGERS,
    recall::TRIGGERS,
    orchestrator::TRIGGERS,
];

const OBJECT_COUNT: usize = MOTION_TABLES.len()
    + succession::TABLES.len()
    + recall::TABLES.len()
    + orchestrator::TABLES.len()
    + MOTION_INDEXES.len()
    + succession::INDEXES.len()
    + recall::INDEXES.len()
    + orchestrator::INDEXES.len()
    + MOTION_TRIGGERS.len()
    + succession::TRIGGERS.len()
    + recall::TRIGGERS.len()
    + orchestrator::TRIGGERS.len();

const fn concat(parts: [&[SchemaObject]; 12]) -> [SchemaObject; OBJECT_COUNT] {
    let mut objects = [("", "", ""); OBJECT_COUNT];
    let mut next = 0;
    let mut part = 0;
    while part < parts.len() {
        let mut item = 0;
        while item < parts[part].len() {
            objects[next] = parts[part][item];
            next += 1;
            item += 1;
        }
        part += 1;
    }
    objects
}

/// Canonical governance objects. They follow the Mission tables they
/// reference.
const OBJECTS: [SchemaObject; OBJECT_COUNT] = concat(PARTS);

/// Motion tables and indexes, for existing catalogs.
const SIDECAR_TABLES: &[&str] = &[
    MOTIONS_IF_NOT_EXISTS_SQL,
    ELECTORATE_IF_NOT_EXISTS_SQL,
    BALLOTS_IF_NOT_EXISTS_SQL,
    OPEN_MOTION_INDEX_IF_NOT_EXISTS_SQL,
    TEAM_MOTIONS_INDEX_IF_NOT_EXISTS_SQL,
];

pub(in crate::organization) const fn schema_objects() -> &'static [SchemaObject] {
    &OBJECTS
}

pub(in crate::organization) fn create_schema(
    transaction: &Transaction<'_>,
) -> Result<(), OperationsError> {
    for &(_, _, sql) in &OBJECTS {
        transaction.execute_batch(sql)?;
    }
    Ok(())
}

/// Create the governance tables and indexes in an existing version-7
/// catalog; the Organization sidecar brings the triggers current.
pub(in crate::organization) fn ensure_pg_sidecar_tables(
    transaction: &Transaction<'_>,
) -> Result<(), OperationsError> {
    for sql in SIDECAR_TABLES
        .iter()
        .chain(succession::SIDECAR)
        .chain(recall::SIDECAR)
        .chain(orchestrator::SIDECAR)
    {
        transaction.execute_batch(sql)?;
    }
    Ok(())
}
