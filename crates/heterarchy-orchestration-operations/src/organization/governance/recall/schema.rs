//! Tables, indexes and guards of the agent-performed recall: the signals
//! that open it and their epoch, the proceedings with their opinions,
//! ballot acts and exclusions, and the owner's recall review. Lists that
//! later slices extend (signal kinds and states, origins, phases, act
//! kinds, invalid codes, exclusion reasons, review causes) are enforced by
//! trigger bodies, never by table checks. Every act is guarded by the
//! DISPATCHED turn that names its actor and subject, in the right phase,
//! before the proceedings' real deadline.
//!
//! Proceedings are keyed by their subject, not by a motion, so that a vote
//! whose subject is no `ops_org_motions` row can share them: `scope`
//! `TEAM_RECALL` is an agent-driven RECALL motion (`motion_id` =
//! `subject_id`), `ORCHESTRATOR` the Organization's Orchestrator
//! replacement (no motion). Electorate membership, the subject's state and
//! the acting turn are checked per scope in the insert guards.

use crate::static_sql::StaticSql;

governance_table!(
    SIGNALS_SQL,
    SIGNALS_IF_NOT_EXISTS_SQL,
    "ops_org_recall_signals (signal_id BLOB PRIMARY KEY NOT NULL CHECK(length(signal_id)=16 AND signal_id!=zeroblob(16)), organization_id BLOB NOT NULL REFERENCES ops_org_registry(organization_id) CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), team_id BLOB NOT NULL CHECK(length(team_id)=16 AND team_id!=zeroblob(16)), kind TEXT NOT NULL CHECK(length(kind) BETWEEN 1 AND 64), grounds_key BLOB NOT NULL CHECK(length(grounds_key)=16 AND grounds_key!=zeroblob(16)), leader_participation_id BLOB NOT NULL CHECK(length(leader_participation_id)=16 AND leader_participation_id!=zeroblob(16)), leadership_revision INTEGER NOT NULL CHECK(leadership_revision>=1), facts_json TEXT NOT NULL CHECK(length(facts_json) BETWEEN 2 AND 4096), detected_at_ms INTEGER NOT NULL CHECK(detected_at_ms>=0), state TEXT NOT NULL CHECK(length(state) BETWEEN 1 AND 32), motion_id BLOB REFERENCES ops_org_motions(motion_id) CHECK(motion_id IS NULL OR (length(motion_id)=16 AND motion_id!=zeroblob(16))), decision_id BLOB REFERENCES ops_org_owner_decisions(decision_id) CHECK(decision_id IS NULL OR (length(decision_id)=16 AND decision_id!=zeroblob(16))), close_reason TEXT CHECK(close_reason IS NULL OR (length(close_reason) BETWEEN 1 AND 64 AND ltrim(close_reason,'ABCDEFGHIJKLMNOPQRSTUVWXYZ_')='')), retry_after_ms INTEGER CHECK(retry_after_ms IS NULL OR retry_after_ms>=0), closed_at_ms INTEGER CHECK(closed_at_ms IS NULL OR closed_at_ms>=detected_at_ms), UNIQUE(organization_id,team_id,kind,grounds_key), CHECK((closed_at_ms IS NULL)=(close_reason IS NULL)), FOREIGN KEY(organization_id,team_id) REFERENCES ops_org_team_settings(organization_id,team_id), FOREIGN KEY(organization_id,leader_participation_id) REFERENCES ops_workspace_participations(workspace_id,participation_id))"
);

governance_table!(
    PROCEEDINGS_SQL,
    PROCEEDINGS_IF_NOT_EXISTS_SQL,
    "ops_org_proceedings (subject_id BLOB PRIMARY KEY NOT NULL CHECK(length(subject_id)=16 AND subject_id!=zeroblob(16)), organization_id BLOB NOT NULL REFERENCES ops_org_registry(organization_id) CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), scope TEXT NOT NULL CHECK(scope IN('TEAM_RECALL','ORCHESTRATOR')), motion_id BLOB UNIQUE REFERENCES ops_org_motions(motion_id) CHECK(motion_id IS NULL OR (length(motion_id)=16 AND motion_id!=zeroblob(16))), origin TEXT NOT NULL CHECK(length(origin) BETWEEN 1 AND 32), signal_id BLOB CHECK(signal_id IS NULL OR (length(signal_id)=16 AND signal_id!=zeroblob(16))), owner_grounds TEXT CHECK(owner_grounds IS NULL OR (length(owner_grounds) BETWEEN 1 AND 1000 AND length(trim(owner_grounds))>0)), phase TEXT NOT NULL CHECK(length(phase) BETWEEN 1 AND 32), opinions_deadline_ms INTEGER NOT NULL CHECK(opinions_deadline_ms>=0), ballots_deadline_ms INTEGER NOT NULL CHECK(ballots_deadline_ms>opinions_deadline_ms), ballots_started_at_ms INTEGER CHECK(ballots_started_at_ms IS NULL OR ballots_started_at_ms>=0), void_cause TEXT CHECK(void_cause IS NULL OR (length(void_cause) BETWEEN 1 AND 32 AND ltrim(void_cause,'ABCDEFGHIJKLMNOPQRSTUVWXYZ_')='')), CHECK(signal_id IS NULL OR owner_grounds IS NULL), CHECK((scope='TEAM_RECALL' AND motion_id IS NOT NULL AND motion_id=subject_id) OR (scope='ORCHESTRATOR' AND motion_id IS NULL)))"
);

governance_table!(
    OPINIONS_SQL,
    OPINIONS_IF_NOT_EXISTS_SQL,
    "ops_org_proceeding_opinions (subject_id BLOB NOT NULL REFERENCES ops_org_proceedings(subject_id) CHECK(length(subject_id)=16 AND subject_id!=zeroblob(16)), participation_id BLOB NOT NULL CHECK(length(participation_id)=16 AND participation_id!=zeroblob(16)), organization_id BLOB NOT NULL CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), turn_id BLOB NOT NULL UNIQUE REFERENCES ops_org_governance_turns(turn_id) CHECK(length(turn_id)=16 AND turn_id!=zeroblob(16)), opinion TEXT NOT NULL CHECK(length(opinion) BETWEEN 1 AND 600 AND length(trim(opinion))>0), recorded_at_ms INTEGER NOT NULL CHECK(recorded_at_ms>=0), PRIMARY KEY(subject_id,participation_id), FOREIGN KEY(organization_id,participation_id) REFERENCES ops_workspace_participations(workspace_id,participation_id))"
);

governance_table!(
    BALLOT_ACTS_SQL,
    BALLOT_ACTS_IF_NOT_EXISTS_SQL,
    "ops_org_proceeding_ballot_acts (subject_id BLOB NOT NULL REFERENCES ops_org_proceedings(subject_id) CHECK(length(subject_id)=16 AND subject_id!=zeroblob(16)), participation_id BLOB NOT NULL CHECK(length(participation_id)=16 AND participation_id!=zeroblob(16)), organization_id BLOB NOT NULL CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), turn_id BLOB UNIQUE REFERENCES ops_org_governance_turns(turn_id) CHECK(turn_id IS NULL OR (length(turn_id)=16 AND turn_id!=zeroblob(16))), kind TEXT NOT NULL CHECK(length(kind) BETWEEN 1 AND 16), reason TEXT CHECK(reason IS NULL OR (length(reason) BETWEEN 1 AND 300 AND length(trim(reason))>0)), invalid_code TEXT CHECK(invalid_code IS NULL OR (length(invalid_code) BETWEEN 1 AND 48 AND ltrim(invalid_code,'ABCDEFGHIJKLMNOPQRSTUVWXYZ_')='')), recorded_at_ms INTEGER NOT NULL CHECK(recorded_at_ms>=0), PRIMARY KEY(subject_id,participation_id), CHECK((turn_id IS NULL)=(invalid_code IS NOT NULL)), FOREIGN KEY(organization_id,participation_id) REFERENCES ops_workspace_participations(workspace_id,participation_id))"
);

governance_table!(
    EXCLUSIONS_SQL,
    EXCLUSIONS_IF_NOT_EXISTS_SQL,
    "ops_org_proceeding_exclusions (subject_id BLOB NOT NULL REFERENCES ops_org_proceedings(subject_id) CHECK(length(subject_id)=16 AND subject_id!=zeroblob(16)), participation_id BLOB NOT NULL CHECK(length(participation_id)=16 AND participation_id!=zeroblob(16)), organization_id BLOB NOT NULL CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), reason TEXT NOT NULL CHECK(length(reason) BETWEEN 1 AND 32), PRIMARY KEY(subject_id,participation_id), FOREIGN KEY(organization_id,participation_id) REFERENCES ops_workspace_participations(workspace_id,participation_id))"
);

governance_table!(
    EPOCHS_SQL,
    EPOCHS_IF_NOT_EXISTS_SQL,
    "ops_org_recall_signal_epochs (organization_id BLOB PRIMARY KEY NOT NULL REFERENCES ops_org_registry(organization_id) CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), enabled_at_ms INTEGER NOT NULL CHECK(enabled_at_ms>=0), scanned_through_ms INTEGER NOT NULL CHECK(scanned_through_ms>=enabled_at_ms))"
);

governance_table!(
    REVIEWS_SQL,
    REVIEWS_IF_NOT_EXISTS_SQL,
    "ops_org_recall_reviews (decision_id BLOB PRIMARY KEY NOT NULL REFERENCES ops_org_owner_decisions(decision_id) CHECK(length(decision_id)=16 AND decision_id!=zeroblob(16)), organization_id BLOB NOT NULL CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), signal_id BLOB NOT NULL UNIQUE REFERENCES ops_org_recall_signals(signal_id) CHECK(length(signal_id)=16 AND signal_id!=zeroblob(16)), cause TEXT NOT NULL CHECK(length(cause) BETWEEN 1 AND 32), leader_participation_id BLOB NOT NULL CHECK(length(leader_participation_id)=16 AND leader_participation_id!=zeroblob(16)), leadership_revision INTEGER NOT NULL CHECK(leadership_revision>=1), prior_motion_id BLOB REFERENCES ops_org_motions(motion_id) CHECK(prior_motion_id IS NULL OR (length(prior_motion_id)=16 AND prior_motion_id!=zeroblob(16))), prior_decision_id BLOB REFERENCES ops_org_owner_decisions(decision_id) CHECK(prior_decision_id IS NULL OR (length(prior_decision_id)=16 AND prior_decision_id!=zeroblob(16))), CHECK(prior_motion_id IS NULL OR prior_decision_id IS NULL), FOREIGN KEY(organization_id,leader_participation_id) REFERENCES ops_workspace_participations(workspace_id,participation_id))"
);

governance_index!(
    MOTION_TURNS_INDEX_SQL,
    MOTION_TURNS_INDEX_IF_NOT_EXISTS_SQL,
    "INDEX",
    "ops_org_governance_turns_motion_idx ON ops_org_governance_turns(motion_id,subject_kind,state)"
);
governance_index!(
    TEAM_SIGNALS_INDEX_SQL,
    TEAM_SIGNALS_INDEX_IF_NOT_EXISTS_SQL,
    "INDEX",
    "ops_org_recall_signals_team_idx ON ops_org_recall_signals(organization_id,team_id,state)"
);

/// A signal is recorded PENDING, once per grounds, after its
/// Organization's epoch, against the ACTIVE leader it is about.
const SIGNALS_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_recall_signals_insert_guard BEFORE INSERT ON ops_org_recall_signals WHEN NEW.kind NOT IN('POOR_MISSION_RESULT') OR NEW.state!='PENDING' OR NEW.motion_id IS NOT NULL OR NEW.decision_id IS NOT NULL OR NEW.closed_at_ms IS NOT NULL OR NEW.retry_after_ms IS NOT NULL OR NOT EXISTS(SELECT 1 FROM ops_org_recall_signal_epochs e WHERE e.organization_id=NEW.organization_id AND e.enabled_at_ms<=NEW.detected_at_ms) OR NOT EXISTS(SELECT 1 FROM ops_org_team_leadership l WHERE l.organization_id=NEW.organization_id AND l.team_id=NEW.team_id AND l.state='ACTIVE' AND l.revision=NEW.leadership_revision AND l.leader_participation_id=NEW.leader_participation_id) BEGIN SELECT RAISE(ABORT,'organization recall signal'); END",
)
.as_str();
/// Identity and facts never move; a closed signal is final. OPENED names a
/// recall it opened, ESCALATED a review it opened; an OPENED signal goes
/// back to PENDING only when its recall could not run.
const SIGNALS_TRANSITION_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_recall_signals_transition BEFORE UPDATE ON ops_org_recall_signals WHEN OLD.closed_at_ms IS NOT NULL OR NEW.signal_id!=OLD.signal_id OR NEW.organization_id!=OLD.organization_id OR NEW.team_id!=OLD.team_id OR NEW.kind!=OLD.kind OR NEW.grounds_key!=OLD.grounds_key OR NEW.leader_participation_id!=OLD.leader_participation_id OR NEW.leadership_revision!=OLD.leadership_revision OR NEW.facts_json!=OLD.facts_json OR NEW.detected_at_ms!=OLD.detected_at_ms OR NEW.state NOT IN('PENDING','OPENED','ESCALATED','COVERED','DISMISSED') OR (NEW.state IN('COVERED','DISMISSED') AND NEW.closed_at_ms IS NULL) OR (NEW.state='PENDING' AND NEW.closed_at_ms IS NOT NULL) OR (OLD.state='ESCALATED' AND NEW.state NOT IN('ESCALATED','DISMISSED')) OR (OLD.state='OPENED' AND NEW.state NOT IN('OPENED','PENDING','DISMISSED')) OR (NEW.state='OPENED' AND NOT EXISTS(SELECT 1 FROM ops_org_proceedings p WHERE p.scope='TEAM_RECALL' AND p.motion_id=NEW.motion_id AND p.signal_id=NEW.signal_id)) OR (NEW.state='ESCALATED' AND NOT EXISTS(SELECT 1 FROM ops_org_recall_reviews r WHERE r.decision_id=NEW.decision_id AND r.signal_id=NEW.signal_id)) OR (OLD.state='OPENED' AND NEW.state='PENDING' AND NOT EXISTS(SELECT 1 FROM ops_org_proceedings p WHERE p.scope='TEAM_RECALL' AND p.motion_id=OLD.motion_id AND p.void_cause='NOT_RUN')) OR (OLD.state='PENDING' AND NEW.state='PENDING' AND NEW.motion_id IS NOT OLD.motion_id) BEGIN SELECT RAISE(ABORT,'organization recall signal transition'); END",
)
.as_str();
const SIGNALS_IMMUTABLE_DELETE_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_recall_signals_immutable_delete BEFORE DELETE ON ops_org_recall_signals BEGIN SELECT RAISE(ABORT,'immutable ops_org_recall_signals'); END",
)
.as_str();

/// Proceedings start in OPINIONS, before any of their turns. `TEAM_RECALL`:
/// with an agent-driven OPEN recall (nominal deadline one millisecond after
/// its open); a SIGNAL proceeding names the PENDING signal of the same
/// leadership revision (`signal_id` carries no foreign key: its table is
/// the scope's). `ORCHESTRATOR`: with an OPEN Orchestrator vote; a SIGNAL
/// proceeding names a PENDING Organization signal of the vote's seat.
const PROCEEDINGS_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_proceedings_insert_guard BEFORE INSERT ON ops_org_proceedings WHEN NEW.phase!='OPINIONS' OR NEW.ballots_started_at_ms IS NOT NULL OR NEW.void_cause IS NOT NULL OR NOT ((NEW.scope='TEAM_RECALL' AND NEW.origin IN('SIGNAL','OWNER_REQUEST') AND (NEW.origin='SIGNAL')=(NEW.signal_id IS NOT NULL) AND EXISTS(SELECT 1 FROM ops_org_motions m WHERE m.motion_id=NEW.motion_id AND m.organization_id=NEW.organization_id AND m.kind='RECALL' AND m.state='OPEN' AND m.deadline_at_ms=m.opened_at_ms+1 AND NEW.opinions_deadline_ms>m.opened_at_ms AND (NEW.signal_id IS NULL OR EXISTS(SELECT 1 FROM ops_org_recall_signals s WHERE s.signal_id=NEW.signal_id AND s.organization_id=m.organization_id AND s.team_id=m.team_id AND s.state='PENDING' AND s.leadership_revision=m.leadership_revision_at_open))) AND NOT EXISTS(SELECT 1 FROM ops_org_governance_turns g WHERE g.motion_id=NEW.motion_id)) OR (NEW.scope='ORCHESTRATOR' AND NEW.origin IN('SIGNAL','OWNER_REQUEST') AND (NEW.origin='SIGNAL')=(NEW.signal_id IS NOT NULL) AND EXISTS(SELECT 1 FROM ops_org_orchestrator_motions om WHERE om.motion_id=NEW.subject_id AND om.organization_id=NEW.organization_id AND om.state='OPEN' AND NEW.opinions_deadline_ms>om.opened_at_ms AND (NEW.signal_id IS NULL OR EXISTS(SELECT 1 FROM ops_org_orchestrator_signals os WHERE os.signal_id=NEW.signal_id AND os.organization_id=om.organization_id AND os.state='PENDING' AND os.seat_revision=om.seat_revision))) AND NOT EXISTS(SELECT 1 FROM ops_org_governance_turns g WHERE g.subject_id=NEW.subject_id))) BEGIN SELECT RAISE(ABORT,'organization proceedings'); END",
)
.as_str();
/// Identity never moves, and only two moves exist: OPINIONS to BALLOTS
/// while the subject is OPEN and no opinion turn waits, and the `NOT_RUN`
/// cause of a VOIDED subject, per scope.
const PROCEEDINGS_TRANSITION_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_proceedings_transition BEFORE UPDATE ON ops_org_proceedings WHEN NEW.subject_id!=OLD.subject_id OR NEW.scope!=OLD.scope OR NEW.motion_id IS NOT OLD.motion_id OR NEW.organization_id!=OLD.organization_id OR NEW.origin!=OLD.origin OR NEW.signal_id IS NOT OLD.signal_id OR NEW.owner_grounds IS NOT OLD.owner_grounds OR NEW.opinions_deadline_ms!=OLD.opinions_deadline_ms OR NEW.ballots_deadline_ms!=OLD.ballots_deadline_ms OR OLD.void_cause IS NOT NULL OR NOT ((OLD.scope='TEAM_RECALL' AND OLD.phase='OPINIONS' AND NEW.phase='BALLOTS' AND OLD.ballots_started_at_ms IS NULL AND NEW.ballots_started_at_ms IS NOT NULL AND NEW.void_cause IS NULL AND EXISTS(SELECT 1 FROM ops_org_motions m WHERE m.motion_id=OLD.motion_id AND m.state='OPEN') AND NOT EXISTS(SELECT 1 FROM ops_org_governance_turns g WHERE g.motion_id=OLD.motion_id AND g.subject_kind='RECALL_OPINION' AND g.state IN('PENDING','DISPATCHED'))) OR (OLD.scope='TEAM_RECALL' AND NEW.phase=OLD.phase AND NEW.ballots_started_at_ms IS OLD.ballots_started_at_ms AND NEW.void_cause='NOT_RUN' AND EXISTS(SELECT 1 FROM ops_org_motions m WHERE m.motion_id=OLD.motion_id AND m.state='CLOSED' AND m.outcome='VOIDED')) OR (OLD.scope='ORCHESTRATOR' AND OLD.phase='OPINIONS' AND NEW.phase='BALLOTS' AND OLD.ballots_started_at_ms IS NULL AND NEW.ballots_started_at_ms IS NOT NULL AND NEW.void_cause IS NULL AND EXISTS(SELECT 1 FROM ops_org_orchestrator_motions om WHERE om.motion_id=OLD.subject_id AND om.state='OPEN') AND NOT EXISTS(SELECT 1 FROM ops_org_governance_turns g WHERE g.subject_id=OLD.subject_id AND g.subject_kind='ORCHESTRATOR_OPINION' AND g.state IN('PENDING','DISPATCHED'))) OR (OLD.scope='ORCHESTRATOR' AND NEW.phase=OLD.phase AND NEW.ballots_started_at_ms IS OLD.ballots_started_at_ms AND NEW.void_cause='NOT_RUN' AND EXISTS(SELECT 1 FROM ops_org_orchestrator_motions om WHERE om.motion_id=OLD.subject_id AND om.state='CLOSED' AND om.void_reason='NOT_RUN'))) BEGIN SELECT RAISE(ABORT,'organization proceedings transition'); END",
)
.as_str();
const PROCEEDINGS_IMMUTABLE_DELETE_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_proceedings_immutable_delete BEFORE DELETE ON ops_org_proceedings BEGIN SELECT RAISE(ABORT,'immutable ops_org_proceedings'); END",
)
.as_str();

/// An opinion is the act of the DISPATCHED opinion turn of its author, in
/// the opinions phase, before the opinions deadline. `TEAM_RECALL`: the
/// recall is OPEN and the author is on its frozen roster. `ORCHESTRATOR`:
/// the vote is OPEN and the author is on its frozen electorate.
const OPINIONS_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_proceeding_opinions_insert_guard BEFORE INSERT ON ops_org_proceeding_opinions WHEN NOT EXISTS(SELECT 1 FROM ops_org_proceedings p JOIN ops_org_governance_turns g ON g.turn_id=NEW.turn_id WHERE p.subject_id=NEW.subject_id AND p.organization_id=NEW.organization_id AND p.phase='OPINIONS' AND NEW.recorded_at_ms<p.opinions_deadline_ms AND g.state='DISPATCHED' AND g.actor_participation_id=NEW.participation_id AND ((p.scope='TEAM_RECALL' AND g.subject_kind='RECALL_OPINION' AND g.motion_id=p.motion_id AND g.subject_id=p.motion_id AND EXISTS(SELECT 1 FROM ops_org_motions m JOIN ops_org_motion_electorate e ON e.motion_id=m.motion_id WHERE m.motion_id=p.motion_id AND m.organization_id=NEW.organization_id AND m.state='OPEN' AND e.participation_id=NEW.participation_id)) OR (p.scope='ORCHESTRATOR' AND g.subject_kind='ORCHESTRATOR_OPINION' AND g.subject_id=p.subject_id AND EXISTS(SELECT 1 FROM ops_org_orchestrator_motions om JOIN ops_org_orchestrator_electorate oe ON oe.motion_id=om.motion_id WHERE om.motion_id=p.subject_id AND om.organization_id=NEW.organization_id AND om.state='OPEN' AND oe.participation_id=NEW.participation_id)))) BEGIN SELECT RAISE(ABORT,'organization proceeding opinion'); END",
)
.as_str();
/// A ballot act belongs to a counted elector in the ballots phase: a vote
/// is the act of that elector's DISPATCHED ballot turn before the ballots
/// deadline, a NO or ABSTAIN with its reason; an INVALID act is the
/// system's, with its code and without a turn, and only for an elector
/// whose ballot turn really ran to an agent-side end (never one the boot
/// sweep LOST) or was SKIPPED. `TEAM_RECALL`: the recall is OPEN and the
/// elector is counted on its frozen roster. `ORCHESTRATOR`: the vote is
/// OPEN and the elector COUNTED on its frozen electorate.
const BALLOT_ACTS_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_proceeding_ballot_acts_insert_guard BEFORE INSERT ON ops_org_proceeding_ballot_acts WHEN NEW.kind NOT IN('YES','NO','ABSTAIN','INVALID') OR NOT (EXISTS(SELECT 1 FROM ops_org_proceedings p JOIN ops_org_motions m ON m.motion_id=p.motion_id JOIN ops_org_motion_electorate e ON e.motion_id=m.motion_id WHERE p.subject_id=NEW.subject_id AND p.organization_id=NEW.organization_id AND p.scope='TEAM_RECALL' AND m.organization_id=NEW.organization_id AND m.state='OPEN' AND p.phase='BALLOTS' AND e.participation_id=NEW.participation_id AND e.eligibility IN('TENURE','FINALIZED_PERFORMANCE') AND ((NEW.kind='INVALID' AND NEW.turn_id IS NULL AND NEW.reason IS NULL AND EXISTS(SELECT 1 FROM ops_org_governance_turns g WHERE g.motion_id=p.motion_id AND g.subject_kind='RECALL_BALLOT' AND g.subject_id=p.motion_id AND g.actor_participation_id=NEW.participation_id AND ((NEW.invalid_code='ACTOR_SKIPPED' AND g.state='SKIPPED') OR (NEW.invalid_code='MALFORMED_REPLY' AND g.state='MALFORMED') OR (NEW.invalid_code='NO_REPLY' AND g.run_id IS NOT NULL AND g.state IN('FAILED','LOST','CANCELLED') AND NOT EXISTS(SELECT 1 FROM ops_org_governance_turn_sweeps w WHERE w.turn_id=g.turn_id))))) OR (NEW.kind!='INVALID' AND NEW.invalid_code IS NULL AND (NEW.kind='YES' OR NEW.reason IS NOT NULL) AND NEW.recorded_at_ms<p.ballots_deadline_ms AND EXISTS(SELECT 1 FROM ops_org_governance_turns g WHERE g.turn_id=NEW.turn_id AND g.state='DISPATCHED' AND g.subject_kind='RECALL_BALLOT' AND g.subject_id=p.motion_id AND g.actor_participation_id=NEW.participation_id)))) OR EXISTS(SELECT 1 FROM ops_org_proceedings p JOIN ops_org_orchestrator_motions om ON om.motion_id=p.subject_id JOIN ops_org_orchestrator_electorate oe ON oe.motion_id=om.motion_id WHERE p.subject_id=NEW.subject_id AND p.organization_id=NEW.organization_id AND p.scope='ORCHESTRATOR' AND om.organization_id=NEW.organization_id AND om.state='OPEN' AND p.phase='BALLOTS' AND oe.participation_id=NEW.participation_id AND oe.standing='COUNTED' AND ((NEW.kind='INVALID' AND NEW.turn_id IS NULL AND NEW.reason IS NULL AND EXISTS(SELECT 1 FROM ops_org_governance_turns g WHERE g.subject_kind='ORCHESTRATOR_BALLOT' AND g.subject_id=p.subject_id AND g.actor_participation_id=NEW.participation_id AND ((NEW.invalid_code='ACTOR_SKIPPED' AND g.state='SKIPPED') OR (NEW.invalid_code='MALFORMED_REPLY' AND g.state='MALFORMED') OR (NEW.invalid_code='NO_REPLY' AND g.run_id IS NOT NULL AND g.state IN('FAILED','LOST','CANCELLED') AND NOT EXISTS(SELECT 1 FROM ops_org_governance_turn_sweeps w WHERE w.turn_id=g.turn_id))))) OR (NEW.kind!='INVALID' AND NEW.invalid_code IS NULL AND (NEW.kind='YES' OR NEW.reason IS NOT NULL) AND NEW.recorded_at_ms<p.ballots_deadline_ms AND EXISTS(SELECT 1 FROM ops_org_governance_turns g WHERE g.turn_id=NEW.turn_id AND g.state='DISPATCHED' AND g.subject_kind='ORCHESTRATOR_BALLOT' AND g.subject_id=p.subject_id AND g.actor_participation_id=NEW.participation_id))))) BEGIN SELECT RAISE(ABORT,'organization proceeding ballot act'); END",
)
.as_str();
/// An exclusion marks an INELIGIBLE roster entry before any turn of the
/// subject. `TEAM_RECALL`: of an OPEN recall. `ORCHESTRATOR`: an
/// UNRESPONSIVE elector of an OPEN vote.
const EXCLUSIONS_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_proceeding_exclusions_insert_guard BEFORE INSERT ON ops_org_proceeding_exclusions WHEN NEW.reason NOT IN('UNRESPONSIVE') OR NOT (EXISTS(SELECT 1 FROM ops_org_proceedings p JOIN ops_org_motions m ON m.motion_id=p.motion_id JOIN ops_org_motion_electorate e ON e.motion_id=m.motion_id WHERE p.subject_id=NEW.subject_id AND p.organization_id=NEW.organization_id AND p.scope='TEAM_RECALL' AND m.organization_id=NEW.organization_id AND m.state='OPEN' AND e.participation_id=NEW.participation_id AND e.eligibility='INELIGIBLE' AND NOT EXISTS(SELECT 1 FROM ops_org_governance_turns g WHERE g.motion_id=p.motion_id)) OR EXISTS(SELECT 1 FROM ops_org_proceedings p JOIN ops_org_orchestrator_motions om ON om.motion_id=p.subject_id JOIN ops_org_orchestrator_electorate oe ON oe.motion_id=om.motion_id WHERE p.subject_id=NEW.subject_id AND p.organization_id=NEW.organization_id AND p.scope='ORCHESTRATOR' AND om.state='OPEN' AND oe.participation_id=NEW.participation_id AND oe.standing='UNRESPONSIVE' AND NOT EXISTS(SELECT 1 FROM ops_org_governance_turns g WHERE g.subject_id=p.subject_id))) BEGIN SELECT RAISE(ABORT,'organization proceeding exclusion'); END",
)
.as_str();
/// A review carries the cause of an OPEN `RECALL_REVIEW` decision against
/// the ACTIVE leader of the PENDING signal it escalates; a retained-before
/// review names an earlier retention that exists: a SIGNAL recall closed
/// RETAINED, or the owner's KEEP of a review, of the same Team, leader and
/// leadership revision.
const REVIEWS_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_recall_reviews_insert_guard BEFORE INSERT ON ops_org_recall_reviews WHEN NEW.cause NOT IN('RETAINED_BEFORE','TEAM_TOO_SMALL') OR (NEW.cause='RETAINED_BEFORE')!=(NEW.prior_motion_id IS NOT NULL OR NEW.prior_decision_id IS NOT NULL) OR NOT EXISTS(SELECT 1 FROM ops_org_owner_decisions d JOIN ops_org_recall_signals s ON s.signal_id=NEW.signal_id JOIN ops_org_team_leadership l ON l.organization_id=d.organization_id AND l.team_id=d.team_id WHERE d.decision_id=NEW.decision_id AND d.organization_id=NEW.organization_id AND d.kind='RECALL_REVIEW' AND d.state='OPEN' AND d.leadership_revision_at_open=NEW.leadership_revision AND s.organization_id=d.organization_id AND s.team_id=d.team_id AND s.state='PENDING' AND s.leadership_revision=NEW.leadership_revision AND s.leader_participation_id=NEW.leader_participation_id AND l.state='ACTIVE' AND l.revision=NEW.leadership_revision AND l.leader_participation_id=NEW.leader_participation_id AND (NEW.cause!='RETAINED_BEFORE' OR EXISTS(SELECT 1 FROM ops_org_motions pm JOIN ops_org_proceedings pp ON pp.motion_id=pm.motion_id WHERE pm.motion_id=NEW.prior_motion_id AND pm.organization_id=d.organization_id AND pm.team_id=d.team_id AND pm.kind='RECALL' AND pp.origin='SIGNAL' AND pm.state='CLOSED' AND pm.outcome='RETAINED' AND pm.leadership_revision_at_open=NEW.leadership_revision AND pm.incumbent_participation_id=NEW.leader_participation_id) OR EXISTS(SELECT 1 FROM ops_org_owner_decisions pd JOIN ops_org_recall_reviews pr ON pr.decision_id=pd.decision_id WHERE pd.decision_id=NEW.prior_decision_id AND pd.organization_id=d.organization_id AND pd.team_id=d.team_id AND pd.kind='RECALL_REVIEW' AND pd.state='RESOLVED' AND pd.resolution='KEEP' AND pd.leadership_revision_at_open=NEW.leadership_revision AND pr.leader_participation_id=NEW.leader_participation_id))) BEGIN SELECT RAISE(ABORT,'organization recall review'); END",
)
.as_str();

immutable_triggers!(
    OPINIONS_IMMUTABLE_UPDATE_SQL,
    OPINIONS_IMMUTABLE_DELETE_SQL,
    "ops_org_proceeding_opinions"
);
immutable_triggers!(
    BALLOT_ACTS_IMMUTABLE_UPDATE_SQL,
    BALLOT_ACTS_IMMUTABLE_DELETE_SQL,
    "ops_org_proceeding_ballot_acts"
);
immutable_triggers!(
    EXCLUSIONS_IMMUTABLE_UPDATE_SQL,
    EXCLUSIONS_IMMUTABLE_DELETE_SQL,
    "ops_org_proceeding_exclusions"
);
/// An epoch starts with its scan mark at the epoch; only the mark moves,
/// and only forward.
const EPOCHS_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_recall_signal_epochs_insert_guard BEFORE INSERT ON ops_org_recall_signal_epochs WHEN NEW.scanned_through_ms!=NEW.enabled_at_ms BEGIN SELECT RAISE(ABORT,'organization recall signal epoch'); END",
)
.as_str();
const EPOCHS_TRANSITION_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_recall_signal_epochs_transition BEFORE UPDATE ON ops_org_recall_signal_epochs WHEN NEW.organization_id!=OLD.organization_id OR NEW.enabled_at_ms!=OLD.enabled_at_ms OR NEW.scanned_through_ms<OLD.scanned_through_ms BEGIN SELECT RAISE(ABORT,'organization recall signal epoch transition'); END",
)
.as_str();
const EPOCHS_IMMUTABLE_DELETE_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_recall_signal_epochs_immutable_delete BEFORE DELETE ON ops_org_recall_signal_epochs BEGIN SELECT RAISE(ABORT,'immutable ops_org_recall_signal_epochs'); END",
)
.as_str();
immutable_triggers!(
    REVIEWS_IMMUTABLE_UPDATE_SQL,
    REVIEWS_IMMUTABLE_DELETE_SQL,
    "ops_org_recall_reviews"
);

/// Tables in foreign-key order, after the successor tables.
pub(in crate::organization::governance) const TABLES: &[(&str, &str, &str)] = &[
    ("table", "ops_org_recall_signals", SIGNALS_SQL),
    ("table", "ops_org_proceedings", PROCEEDINGS_SQL),
    ("table", "ops_org_proceeding_opinions", OPINIONS_SQL),
    ("table", "ops_org_proceeding_ballot_acts", BALLOT_ACTS_SQL),
    ("table", "ops_org_proceeding_exclusions", EXCLUSIONS_SQL),
    ("table", "ops_org_recall_signal_epochs", EPOCHS_SQL),
    ("table", "ops_org_recall_reviews", REVIEWS_SQL),
];

pub(in crate::organization::governance) const INDEXES: &[(&str, &str, &str)] = &[
    (
        "index",
        "ops_org_governance_turns_motion_idx",
        MOTION_TURNS_INDEX_SQL,
    ),
    (
        "index",
        "ops_org_recall_signals_team_idx",
        TEAM_SIGNALS_INDEX_SQL,
    ),
];

pub(in crate::organization::governance) const TRIGGERS: &[(&str, &str, &str)] = &[
    (
        "trigger",
        "ops_org_recall_signals_insert_guard",
        SIGNALS_INSERT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_recall_signals_transition",
        SIGNALS_TRANSITION_SQL,
    ),
    (
        "trigger",
        "ops_org_recall_signals_immutable_delete",
        SIGNALS_IMMUTABLE_DELETE_SQL,
    ),
    (
        "trigger",
        "ops_org_proceedings_insert_guard",
        PROCEEDINGS_INSERT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_proceedings_transition",
        PROCEEDINGS_TRANSITION_SQL,
    ),
    (
        "trigger",
        "ops_org_proceedings_immutable_delete",
        PROCEEDINGS_IMMUTABLE_DELETE_SQL,
    ),
    (
        "trigger",
        "ops_org_proceeding_opinions_insert_guard",
        OPINIONS_INSERT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_proceeding_opinions_immutable_update",
        OPINIONS_IMMUTABLE_UPDATE_SQL,
    ),
    (
        "trigger",
        "ops_org_proceeding_opinions_immutable_delete",
        OPINIONS_IMMUTABLE_DELETE_SQL,
    ),
    (
        "trigger",
        "ops_org_proceeding_ballot_acts_insert_guard",
        BALLOT_ACTS_INSERT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_proceeding_ballot_acts_immutable_update",
        BALLOT_ACTS_IMMUTABLE_UPDATE_SQL,
    ),
    (
        "trigger",
        "ops_org_proceeding_ballot_acts_immutable_delete",
        BALLOT_ACTS_IMMUTABLE_DELETE_SQL,
    ),
    (
        "trigger",
        "ops_org_proceeding_exclusions_insert_guard",
        EXCLUSIONS_INSERT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_proceeding_exclusions_immutable_update",
        EXCLUSIONS_IMMUTABLE_UPDATE_SQL,
    ),
    (
        "trigger",
        "ops_org_proceeding_exclusions_immutable_delete",
        EXCLUSIONS_IMMUTABLE_DELETE_SQL,
    ),
    (
        "trigger",
        "ops_org_recall_signal_epochs_insert_guard",
        EPOCHS_INSERT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_recall_signal_epochs_transition",
        EPOCHS_TRANSITION_SQL,
    ),
    (
        "trigger",
        "ops_org_recall_signal_epochs_immutable_delete",
        EPOCHS_IMMUTABLE_DELETE_SQL,
    ),
    (
        "trigger",
        "ops_org_recall_reviews_insert_guard",
        REVIEWS_INSERT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_recall_reviews_immutable_update",
        REVIEWS_IMMUTABLE_UPDATE_SQL,
    ),
    (
        "trigger",
        "ops_org_recall_reviews_immutable_delete",
        REVIEWS_IMMUTABLE_DELETE_SQL,
    ),
];

/// Tables and indexes `IF NOT EXISTS`, for existing catalogs.
pub(in crate::organization::governance) const SIDECAR: &[&str] = &[
    SIGNALS_IF_NOT_EXISTS_SQL,
    PROCEEDINGS_IF_NOT_EXISTS_SQL,
    OPINIONS_IF_NOT_EXISTS_SQL,
    BALLOT_ACTS_IF_NOT_EXISTS_SQL,
    EXCLUSIONS_IF_NOT_EXISTS_SQL,
    EPOCHS_IF_NOT_EXISTS_SQL,
    REVIEWS_IF_NOT_EXISTS_SQL,
    MOTION_TURNS_INDEX_IF_NOT_EXISTS_SQL,
    TEAM_SIGNALS_INDEX_IF_NOT_EXISTS_SQL,
];
