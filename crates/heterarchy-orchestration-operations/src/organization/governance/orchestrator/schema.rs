//! Tables, indexes and guards of the Orchestrator's replacement: ended
//! seats, the votes and their frozen electorate (their proceedings are the
//! shared `ops_org_proceedings` rows of scope `ORCHESTRATOR`), the
//! replacements, the selection rounds with their members, statements and
//! judgments (twins of the successor tables, whose foreign keys name a
//! Team), the owner decisions and the signals; plus the guards that keep
//! the seat consistent: the registry's seat moves only to the winner of a
//! SEATED replacement, and the Orchestrator is never a JOINED Team member.
//!
//! One Organization-level subject at a time: an OPEN vote, an OPEN round
//! and an OPEN decision exclude each other, and no vote or review opens
//! while a replacement is PENDING.

use crate::static_sql::StaticSql;

governance_table!(
    SEATS_SQL,
    SEATS_IF_NOT_EXISTS_SQL,
    "ops_org_orchestrator_seats (organization_id BLOB NOT NULL REFERENCES ops_org_registry(organization_id) CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), seat_revision INTEGER NOT NULL CHECK(seat_revision>=1), participation_id BLOB NOT NULL CHECK(length(participation_id)=16 AND participation_id!=zeroblob(16)), seated_at_ms INTEGER NOT NULL CHECK(seated_at_ms>=0), ended_at_ms INTEGER NOT NULL CHECK(ended_at_ms>=seated_at_ms), basis TEXT NOT NULL CHECK(basis IN('CREATED','SELECTED','OWNER_APPOINTED')), basis_ref BLOB CHECK(basis_ref IS NULL OR (length(basis_ref)=16 AND basis_ref!=zeroblob(16))), PRIMARY KEY(organization_id,seat_revision), CHECK((basis='CREATED')=(basis_ref IS NULL)), FOREIGN KEY(organization_id,participation_id) REFERENCES ops_workspace_participations(workspace_id,participation_id))"
);

governance_table!(
    MOTIONS_SQL,
    MOTIONS_IF_NOT_EXISTS_SQL,
    "ops_org_orchestrator_motions (motion_id BLOB PRIMARY KEY NOT NULL CHECK(length(motion_id)=16 AND motion_id!=zeroblob(16)), organization_id BLOB NOT NULL REFERENCES ops_org_registry(organization_id) CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), seat_revision INTEGER NOT NULL CHECK(seat_revision>=1), subject_participation_id BLOB NOT NULL CHECK(length(subject_participation_id)=16 AND subject_participation_id!=zeroblob(16)), state TEXT NOT NULL CHECK(state IN('OPEN','CLOSED')), electorate_count INTEGER NOT NULL CHECK(electorate_count BETWEEN 2 AND 256), required_quorum INTEGER NOT NULL CHECK(required_quorum BETWEEN 1 AND electorate_count), minimum_yes_votes INTEGER NOT NULL CHECK(minimum_yes_votes BETWEEN 2 AND electorate_count), opened_at_ms INTEGER NOT NULL CHECK(opened_at_ms>=0), closed_at_ms INTEGER CHECK(closed_at_ms IS NULL OR closed_at_ms>=opened_at_ms), outcome TEXT CHECK(outcome IS NULL OR outcome IN('REPLACE','RETAINED','VOIDED')), void_reason TEXT CHECK(void_reason IS NULL OR void_reason IN('NOT_RUN','ORGANIZATION_ARCHIVED')), yes_count INTEGER CHECK(yes_count IS NULL OR yes_count>=0), no_count INTEGER CHECK(no_count IS NULL OR no_count>=0), abstain_count INTEGER CHECK(abstain_count IS NULL OR abstain_count>=0), absent_count INTEGER CHECK(absent_count IS NULL OR absent_count>=0), CHECK((state='OPEN')=(closed_at_ms IS NULL) AND (state='OPEN')=(outcome IS NULL)), CHECK((COALESCE(outcome,'')='VOIDED')=(void_reason IS NOT NULL)), CHECK((state='CLOSED' AND COALESCE(outcome,'')!='VOIDED')=(yes_count IS NOT NULL)), CHECK((yes_count IS NULL AND no_count IS NULL AND abstain_count IS NULL AND absent_count IS NULL) OR (yes_count IS NOT NULL AND no_count IS NOT NULL AND abstain_count IS NOT NULL AND absent_count IS NOT NULL AND yes_count+no_count+abstain_count+absent_count=electorate_count)), FOREIGN KEY(organization_id,subject_participation_id) REFERENCES ops_workspace_participations(workspace_id,participation_id))"
);

governance_table!(
    ELECTORATE_SQL,
    ELECTORATE_IF_NOT_EXISTS_SQL,
    "ops_org_orchestrator_electorate (motion_id BLOB NOT NULL REFERENCES ops_org_orchestrator_motions(motion_id) CHECK(length(motion_id)=16 AND motion_id!=zeroblob(16)), participation_id BLOB NOT NULL CHECK(length(participation_id)=16 AND participation_id!=zeroblob(16)), organization_id BLOB NOT NULL CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), team_id BLOB NOT NULL CHECK(length(team_id)=16 AND team_id!=zeroblob(16)), leadership_revision_at_open INTEGER NOT NULL CHECK(leadership_revision_at_open>=1), standing TEXT NOT NULL CHECK(standing IN('COUNTED','UNRESPONSIVE')), PRIMARY KEY(motion_id,participation_id), UNIQUE(motion_id,team_id), FOREIGN KEY(organization_id,team_id) REFERENCES ops_org_team_settings(organization_id,team_id), FOREIGN KEY(organization_id,participation_id) REFERENCES ops_workspace_participations(workspace_id,participation_id))"
);

governance_table!(
    REPLACEMENTS_SQL,
    REPLACEMENTS_IF_NOT_EXISTS_SQL,
    "ops_org_orchestrator_replacements (replacement_id BLOB PRIMARY KEY NOT NULL CHECK(length(replacement_id)=16 AND replacement_id!=zeroblob(16)), organization_id BLOB NOT NULL REFERENCES ops_org_registry(organization_id) CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), seat_revision INTEGER NOT NULL CHECK(seat_revision>=1), state TEXT NOT NULL CHECK(state IN('PENDING','SEATED','KEPT')), cause_kind TEXT NOT NULL CHECK(cause_kind IN('MOTION','OWNER_DECISION')), cause_id BLOB NOT NULL UNIQUE CHECK(length(cause_id)=16 AND cause_id!=zeroblob(16)), opened_at_ms INTEGER NOT NULL CHECK(opened_at_ms>=0), closed_at_ms INTEGER CHECK(closed_at_ms IS NULL OR closed_at_ms>=opened_at_ms), closed_by_kind TEXT CHECK(closed_by_kind IS NULL OR closed_by_kind IN('SELECTION','OWNER_DECISION')), closed_by_id BLOB CHECK(closed_by_id IS NULL OR (length(closed_by_id)=16 AND closed_by_id!=zeroblob(16))), CHECK((state='PENDING')=(closed_at_ms IS NULL)), CHECK((state='PENDING')=(closed_by_kind IS NULL) AND (closed_by_kind IS NULL)=(closed_by_id IS NULL)), CHECK(state!='KEPT' OR closed_by_kind='OWNER_DECISION'))"
);

governance_table!(
    SELECTIONS_SQL,
    SELECTIONS_IF_NOT_EXISTS_SQL,
    "ops_org_orchestrator_selections (selection_id BLOB PRIMARY KEY NOT NULL CHECK(length(selection_id)=16 AND selection_id!=zeroblob(16)), organization_id BLOB NOT NULL REFERENCES ops_org_registry(organization_id) CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), replacement_id BLOB NOT NULL REFERENCES ops_org_orchestrator_replacements(replacement_id) CHECK(length(replacement_id)=16 AND replacement_id!=zeroblob(16)), seat_revision INTEGER NOT NULL CHECK(seat_revision>=1), round INTEGER NOT NULL CHECK(round>=1), state TEXT NOT NULL CHECK(state IN('OPEN','CLOSED')), phase TEXT NOT NULL CHECK(phase IN('STATEMENTS','VERIFICATION')), verifier_participation_id BLOB CHECK(verifier_participation_id IS NULL OR (length(verifier_participation_id)=16 AND verifier_participation_id!=zeroblob(16))), opened_at_ms INTEGER NOT NULL CHECK(opened_at_ms>=0), statements_deadline_ms INTEGER NOT NULL CHECK(statements_deadline_ms>opened_at_ms), verification_deadline_ms INTEGER NOT NULL CHECK(verification_deadline_ms>statements_deadline_ms), verification_started_at_ms INTEGER CHECK(verification_started_at_ms IS NULL OR verification_started_at_ms>=opened_at_ms), closed_at_ms INTEGER CHECK(closed_at_ms IS NULL OR closed_at_ms>=opened_at_ms), outcome TEXT CHECK(outcome IS NULL OR outcome IN('SELECTED','NOT_SELECTED','VOIDED')), not_selected_reason TEXT CHECK(not_selected_reason IS NULL OR not_selected_reason IN('NO_STANDING_CANDIDATE','NO_ACCEPTED_CANDIDATE','EXACT_TIE','CANDIDATES_DROPPED','REFERRED_TO_OWNER')), void_reason TEXT CHECK(void_reason IS NULL OR void_reason IN('NOT_RUN','ORGANIZATION_ARCHIVED')), selected_participation_id BLOB CHECK(selected_participation_id IS NULL OR (length(selected_participation_id)=16 AND selected_participation_id!=zeroblob(16))), counts_as_failed_round INTEGER CHECK(counts_as_failed_round IS NULL OR counts_as_failed_round IN(0,1)), UNIQUE(replacement_id,round), CHECK((state='OPEN' AND outcome IS NULL AND closed_at_ms IS NULL) OR (state='CLOSED' AND outcome IS NOT NULL AND closed_at_ms IS NOT NULL)), CHECK((state='CLOSED')=(counts_as_failed_round IS NOT NULL)), CHECK((COALESCE(outcome,'')='NOT_SELECTED')=(not_selected_reason IS NOT NULL)), CHECK((COALESCE(outcome,'')='VOIDED')=(void_reason IS NOT NULL)), CHECK((COALESCE(outcome,'')='SELECTED')=(selected_participation_id IS NOT NULL)), CHECK(COALESCE(counts_as_failed_round,0)=0 OR not_selected_reason IN('NO_STANDING_CANDIDATE','NO_ACCEPTED_CANDIDATE','EXACT_TIE')), CHECK((phase='VERIFICATION')=(verifier_participation_id IS NOT NULL) AND (phase='VERIFICATION')=(verification_started_at_ms IS NOT NULL)), FOREIGN KEY(organization_id,verifier_participation_id) REFERENCES ops_workspace_participations(workspace_id,participation_id), FOREIGN KEY(organization_id,selected_participation_id) REFERENCES ops_workspace_participations(workspace_id,participation_id))"
);

governance_table!(
    MEMBERS_SQL,
    MEMBERS_IF_NOT_EXISTS_SQL,
    "ops_org_orchestrator_selection_members (selection_id BLOB NOT NULL REFERENCES ops_org_orchestrator_selections(selection_id) CHECK(length(selection_id)=16 AND selection_id!=zeroblob(16)), participation_id BLOB NOT NULL CHECK(length(participation_id)=16 AND participation_id!=zeroblob(16)), organization_id BLOB NOT NULL CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), team_id BLOB NOT NULL CHECK(length(team_id)=16 AND team_id!=zeroblob(16)), leadership_revision_at_open INTEGER NOT NULL CHECK(leadership_revision_at_open>=1), joined_at_ms INTEGER NOT NULL CHECK(joined_at_ms>=0), accepted_count INTEGER NOT NULL CHECK(accepted_count>=0), high_difficulty_accepted_count INTEGER NOT NULL CHECK(high_difficulty_accepted_count BETWEEN 0 AND accepted_count), accepted_weight INTEGER NOT NULL CHECK(accepted_weight>=accepted_count), assigned_weight INTEGER NOT NULL CHECK(assigned_weight>=accepted_weight), disqualified_reason TEXT CHECK(disqualified_reason IS NULL OR disqualified_reason IN('NOT_EVALUABLE','BELOW_MINIMUM_WORK','NO_HIGH_DIFFICULTY_WORK','BELOW_MINIMUM_RATE')), eligibility TEXT NOT NULL CHECK(eligibility IN('ELIGIBLE','OPEN_RECALL','OPEN_RECALL_REVIEW','UNRESPONSIVE')), fixed_role TEXT CHECK(fixed_role IS NULL OR fixed_role IN('DECLINED_EARLIER','VERIFIED_EARLIER')), may_verify INTEGER CHECK(may_verify IS NULL OR may_verify IN(0,1)), result TEXT CHECK(result IS NULL OR result IN('ACCEPTED','NOT_ACCEPTED','DROPPED')), rank INTEGER CHECK(rank IS NULL OR rank>=1), tied INTEGER NOT NULL CHECK(tied IN(0,1)), selected INTEGER NOT NULL CHECK(selected IN(0,1)), PRIMARY KEY(selection_id,participation_id), UNIQUE(selection_id,team_id), CHECK(selected=0 OR (result='ACCEPTED' AND tied=0)), FOREIGN KEY(organization_id,team_id) REFERENCES ops_org_team_settings(organization_id,team_id), FOREIGN KEY(organization_id,participation_id) REFERENCES ops_workspace_participations(workspace_id,participation_id))"
);

governance_table!(
    STATEMENTS_SQL,
    STATEMENTS_IF_NOT_EXISTS_SQL,
    "ops_org_orchestrator_statements (selection_id BLOB NOT NULL REFERENCES ops_org_orchestrator_selections(selection_id) CHECK(length(selection_id)=16 AND selection_id!=zeroblob(16)), participation_id BLOB NOT NULL CHECK(length(participation_id)=16 AND participation_id!=zeroblob(16)), organization_id BLOB NOT NULL CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), turn_id BLOB NOT NULL UNIQUE REFERENCES ops_org_governance_turns(turn_id) CHECK(length(turn_id)=16 AND turn_id!=zeroblob(16)), state TEXT NOT NULL CHECK(state IN('DECLINED','INVALID','VALID')), invalid_reason TEXT CHECK(invalid_reason IS NULL OR invalid_reason IN('MISSING_SECTION','SECTION_OUT_OF_BOUNDS','BAD_CITATION','DECLINE_REASON_MISSING','MALFORMED_REPLY')), decline_reason TEXT CHECK(decline_reason IS NULL OR (length(decline_reason) BETWEEN 1 AND 600 AND length(trim(decline_reason))>0)), goal TEXT CHECK(goal IS NULL OR (length(goal) BETWEEN 1 AND 600 AND length(trim(goal))>0)), plan TEXT CHECK(plan IS NULL OR (length(plan) BETWEEN 1 AND 600 AND length(trim(plan))>0)), risks TEXT CHECK(risks IS NULL OR (length(risks) BETWEEN 1 AND 600 AND length(trim(risks))>0)), handover TEXT CHECK(handover IS NULL OR (length(handover) BETWEEN 1 AND 600 AND length(trim(handover))>0)), citations TEXT CHECK(citations IS NULL OR length(citations) BETWEEN 36 AND 591), recorded_at_ms INTEGER NOT NULL CHECK(recorded_at_ms>=0), PRIMARY KEY(selection_id,participation_id), CHECK((state='INVALID')=(invalid_reason IS NOT NULL)), CHECK((state='DECLINED')=(decline_reason IS NOT NULL)), CHECK((state='VALID')=(goal IS NOT NULL) AND (state='VALID')=(plan IS NOT NULL) AND (state='VALID')=(risks IS NOT NULL) AND (state='VALID')=(handover IS NOT NULL) AND (state='VALID')=(citations IS NOT NULL)), FOREIGN KEY(organization_id,participation_id) REFERENCES ops_workspace_participations(workspace_id,participation_id))"
);

governance_table!(
    JUDGMENTS_SQL,
    JUDGMENTS_IF_NOT_EXISTS_SQL,
    "ops_org_orchestrator_judgments (statement_turn_id BLOB NOT NULL REFERENCES ops_org_orchestrator_statements(turn_id) CHECK(length(statement_turn_id)=16 AND statement_turn_id!=zeroblob(16)), criterion TEXT NOT NULL CHECK(criterion IN('GOAL','PLAN','RISKS','HANDOVER')), selection_id BLOB NOT NULL REFERENCES ops_org_orchestrator_selections(selection_id) CHECK(length(selection_id)=16 AND selection_id!=zeroblob(16)), organization_id BLOB NOT NULL CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), verdict_turn_id BLOB NOT NULL REFERENCES ops_org_governance_turns(turn_id) CHECK(length(verdict_turn_id)=16 AND verdict_turn_id!=zeroblob(16)), verifier_participation_id BLOB NOT NULL CHECK(length(verifier_participation_id)=16 AND verifier_participation_id!=zeroblob(16)), judgment TEXT NOT NULL CHECK(judgment IN('MET','UNMET','UNOBSERVED')), evidence TEXT CHECK(evidence IS NULL OR (length(evidence) BETWEEN 1 AND 600 AND length(trim(evidence))>0)), recorded_at_ms INTEGER NOT NULL CHECK(recorded_at_ms>=0), PRIMARY KEY(statement_turn_id,criterion), CHECK(judgment!='MET' OR evidence IS NOT NULL), CHECK(judgment!='UNOBSERVED' OR evidence IS NULL), FOREIGN KEY(organization_id,verifier_participation_id) REFERENCES ops_workspace_participations(workspace_id,participation_id))"
);

governance_table!(
    DECISIONS_SQL,
    DECISIONS_IF_NOT_EXISTS_SQL,
    "ops_org_orchestrator_decisions (decision_id BLOB PRIMARY KEY NOT NULL CHECK(length(decision_id)=16 AND decision_id!=zeroblob(16)), organization_id BLOB NOT NULL REFERENCES ops_org_registry(organization_id) CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), kind TEXT NOT NULL CHECK(kind IN('ORCHESTRATOR_REVIEW','ORCHESTRATOR_APPOINTMENT','ORCHESTRATOR_SELECTION_STALLED')), cause TEXT NOT NULL CHECK(cause IN('RETAINED_BEFORE','TOO_FEW_LEADERS','NO_DISINTERESTED_VERIFIER','FAILED_ROUNDS','NO_CANDIDATE')), sequence INTEGER NOT NULL CHECK(sequence>=1), state TEXT NOT NULL CHECK(state IN('OPEN','RESOLVED','SUPERSEDED')), seat_revision INTEGER NOT NULL CHECK(seat_revision>=1), replacement_id BLOB REFERENCES ops_org_orchestrator_replacements(replacement_id) CHECK(replacement_id IS NULL OR (length(replacement_id)=16 AND replacement_id!=zeroblob(16))), signal_id BLOB CHECK(signal_id IS NULL OR (length(signal_id)=16 AND signal_id!=zeroblob(16))), owner_grounds TEXT CHECK(owner_grounds IS NULL OR (length(owner_grounds) BETWEEN 1 AND 1000 AND length(trim(owner_grounds))>0)), prior_motion_id BLOB REFERENCES ops_org_orchestrator_motions(motion_id) CHECK(prior_motion_id IS NULL OR (length(prior_motion_id)=16 AND prior_motion_id!=zeroblob(16))), prior_decision_id BLOB CHECK(prior_decision_id IS NULL OR (length(prior_decision_id)=16 AND prior_decision_id!=zeroblob(16))), selection_id BLOB REFERENCES ops_org_orchestrator_selections(selection_id) CHECK(selection_id IS NULL OR (length(selection_id)=16 AND selection_id!=zeroblob(16))), failed_rounds INTEGER CHECK(failed_rounds IS NULL OR failed_rounds>=0), opened_at_ms INTEGER NOT NULL CHECK(opened_at_ms>=0), closed_at_ms INTEGER CHECK(closed_at_ms IS NULL OR closed_at_ms>=opened_at_ms), resolution TEXT CHECK(resolution IS NULL OR resolution IN('KEEP','REPLACE','APPOINT','KEEP_CURRENT','RETRY')), resolve_request_id BLOB UNIQUE CHECK(resolve_request_id IS NULL OR (length(resolve_request_id)=16 AND resolve_request_id!=zeroblob(16))), appointed_participation_id BLOB CHECK(appointed_participation_id IS NULL OR (length(appointed_participation_id)=16 AND appointed_participation_id!=zeroblob(16))), UNIQUE(organization_id,sequence), CHECK((kind='ORCHESTRATOR_REVIEW' AND cause IN('RETAINED_BEFORE','TOO_FEW_LEADERS') AND replacement_id IS NULL AND selection_id IS NULL AND failed_rounds IS NULL AND COALESCE(resolution,'KEEP') IN('KEEP','REPLACE')) OR (kind='ORCHESTRATOR_APPOINTMENT' AND cause='NO_DISINTERESTED_VERIFIER' AND replacement_id IS NOT NULL AND selection_id IS NOT NULL AND failed_rounds IS NULL AND COALESCE(resolution,'APPOINT') IN('APPOINT','KEEP_CURRENT')) OR (kind='ORCHESTRATOR_SELECTION_STALLED' AND cause IN('FAILED_ROUNDS','NO_CANDIDATE') AND replacement_id IS NOT NULL AND failed_rounds IS NOT NULL AND COALESCE(resolution,'RETRY') IN('RETRY','KEEP_CURRENT'))), CHECK(kind='ORCHESTRATOR_REVIEW' OR (signal_id IS NULL AND owner_grounds IS NULL)), CHECK(signal_id IS NULL OR owner_grounds IS NULL), CHECK((cause='RETAINED_BEFORE')=(prior_motion_id IS NOT NULL OR prior_decision_id IS NOT NULL)), CHECK(prior_motion_id IS NULL OR prior_decision_id IS NULL), CHECK((state='OPEN')=(closed_at_ms IS NULL)), CHECK((state='RESOLVED')=(resolution IS NOT NULL)), CHECK((resolution IS NULL)=(resolve_request_id IS NULL)), CHECK((COALESCE(resolution,'')='APPOINT')=(appointed_participation_id IS NOT NULL)), FOREIGN KEY(organization_id,appointed_participation_id) REFERENCES ops_workspace_participations(workspace_id,participation_id))"
);

governance_table!(
    SIGNALS_SQL,
    SIGNALS_IF_NOT_EXISTS_SQL,
    "ops_org_orchestrator_signals (signal_id BLOB PRIMARY KEY NOT NULL CHECK(length(signal_id)=16 AND signal_id!=zeroblob(16)), organization_id BLOB NOT NULL REFERENCES ops_org_registry(organization_id) CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), kind TEXT NOT NULL CHECK(kind IN('POOR_DIRECT_RESULT','VERIFIER_STANDING_LOST')), grounds_key BLOB NOT NULL CHECK(length(grounds_key)=16 AND grounds_key!=zeroblob(16)), seat_revision INTEGER NOT NULL CHECK(seat_revision>=1), orchestrator_participation_id BLOB NOT NULL CHECK(length(orchestrator_participation_id)=16 AND orchestrator_participation_id!=zeroblob(16)), facts_json TEXT NOT NULL CHECK(length(facts_json) BETWEEN 2 AND 8192), detected_at_ms INTEGER NOT NULL CHECK(detected_at_ms>=0), state TEXT NOT NULL CHECK(state IN('PENDING','OPENED','ESCALATED','COVERED','DISMISSED')), motion_id BLOB REFERENCES ops_org_orchestrator_motions(motion_id) CHECK(motion_id IS NULL OR (length(motion_id)=16 AND motion_id!=zeroblob(16))), decision_id BLOB REFERENCES ops_org_orchestrator_decisions(decision_id) CHECK(decision_id IS NULL OR (length(decision_id)=16 AND decision_id!=zeroblob(16))), close_reason TEXT CHECK(close_reason IS NULL OR close_reason IN('REPLACED','RETAINED','KEPT','COVERED_BY_OPEN_VOTE','COVERED_BY_RETENTION','COVERED_BY_REPLACEMENT','SEAT_CHANGED','ORGANIZATION_ARCHIVED')), retry_after_ms INTEGER CHECK(retry_after_ms IS NULL OR retry_after_ms>=0), closed_at_ms INTEGER CHECK(closed_at_ms IS NULL OR closed_at_ms>=detected_at_ms), UNIQUE(organization_id,kind,grounds_key), CHECK((closed_at_ms IS NULL)=(close_reason IS NULL)), FOREIGN KEY(organization_id,orchestrator_participation_id) REFERENCES ops_workspace_participations(workspace_id,participation_id))"
);

governance_index!(
    OPEN_MOTION_INDEX_SQL,
    OPEN_MOTION_INDEX_IF_NOT_EXISTS_SQL,
    "UNIQUE INDEX",
    "ops_org_orchestrator_motions_open_idx ON ops_org_orchestrator_motions(organization_id) WHERE state='OPEN'"
);
governance_index!(
    PENDING_REPLACEMENT_INDEX_SQL,
    PENDING_REPLACEMENT_INDEX_IF_NOT_EXISTS_SQL,
    "UNIQUE INDEX",
    "ops_org_orchestrator_replacements_pending_idx ON ops_org_orchestrator_replacements(organization_id) WHERE state='PENDING'"
);
governance_index!(
    OPEN_SELECTION_INDEX_SQL,
    OPEN_SELECTION_INDEX_IF_NOT_EXISTS_SQL,
    "UNIQUE INDEX",
    "ops_org_orchestrator_selections_open_idx ON ops_org_orchestrator_selections(organization_id) WHERE state='OPEN'"
);
governance_index!(
    OPEN_DECISION_INDEX_SQL,
    OPEN_DECISION_INDEX_IF_NOT_EXISTS_SQL,
    "UNIQUE INDEX",
    "ops_org_orchestrator_decisions_open_idx ON ops_org_orchestrator_decisions(organization_id) WHERE state='OPEN'"
);
governance_index!(
    SIGNALS_INDEX_SQL,
    SIGNALS_INDEX_IF_NOT_EXISTS_SQL,
    "INDEX",
    "ops_org_orchestrator_signals_state_idx ON ops_org_orchestrator_signals(organization_id,state)"
);
governance_index!(
    SUBJECT_TURNS_INDEX_SQL,
    SUBJECT_TURNS_INDEX_IF_NOT_EXISTS_SQL,
    "INDEX",
    "ops_org_governance_turns_subject_idx ON ops_org_governance_turns(subject_id,subject_kind,state)"
);

/// No Organization-level vote, round or decision is OPEN (a PENDING
/// replacement is not checked here).
macro_rules! nothing_open {
    () => {
        "NOT EXISTS(SELECT 1 FROM ops_org_orchestrator_motions om WHERE om.organization_id=NEW.organization_id AND om.state='OPEN') AND NOT EXISTS(SELECT 1 FROM ops_org_orchestrator_selections os WHERE os.organization_id=NEW.organization_id AND os.state='OPEN') AND NOT EXISTS(SELECT 1 FROM ops_org_orchestrator_decisions od WHERE od.organization_id=NEW.organization_id AND od.state='OPEN')"
    };
}

/// The current seat: the registry row is ACTIVE at this revision.
macro_rules! current_seat {
    ($participation:literal) => {
        concat!(
            "EXISTS(SELECT 1 FROM ops_org_registry r WHERE r.organization_id=NEW.organization_id AND r.state='ACTIVE' AND r.revision=NEW.seat_revision AND r.orchestrator_participation_id=",
            $participation,
            ")"
        )
    };
}

/// An ended seat is the registry's seat at the moment the seating
/// transaction ends it: its SEATED replacement exists, it began when the
/// previous seat ended (or at creation), and its basis is the previous
/// replacement's winner.
const SEATS_INSERT_GUARD_SQL: &str = StaticSql::ddl(concat!(
    "CREATE TRIGGER ops_org_orchestrator_seats_insert_guard BEFORE INSERT ON ops_org_orchestrator_seats WHEN NOT (",
    current_seat!("NEW.participation_id"),
    " AND EXISTS(SELECT 1 FROM ops_org_orchestrator_replacements x WHERE x.organization_id=NEW.organization_id AND x.seat_revision=NEW.seat_revision AND x.state='SEATED') AND NEW.seated_at_ms=COALESCE((SELECT MAX(s.ended_at_ms) FROM ops_org_orchestrator_seats s WHERE s.organization_id=NEW.organization_id),(SELECT r.created_at_ms FROM ops_org_registry r WHERE r.organization_id=NEW.organization_id)) AND ((NEW.seat_revision=1 AND NEW.basis='CREATED') OR (NEW.seat_revision>1 AND EXISTS(SELECT 1 FROM ops_org_orchestrator_replacements p WHERE p.organization_id=NEW.organization_id AND p.seat_revision=NEW.seat_revision-1 AND p.state='SEATED' AND p.closed_by_id=NEW.basis_ref AND p.closed_by_kind=CASE NEW.basis WHEN 'SELECTED' THEN 'SELECTION' ELSE 'OWNER_DECISION' END)))) BEGIN SELECT RAISE(ABORT,'organization orchestrator seat'); END"
))
.as_str();

/// A vote opens OPEN against the current seat, with nothing else
/// Organization-level open and no replacement pending.
const MOTIONS_INSERT_GUARD_SQL: &str = StaticSql::ddl(concat!(
    "CREATE TRIGGER ops_org_orchestrator_motions_insert_guard BEFORE INSERT ON ops_org_orchestrator_motions WHEN NEW.state!='OPEN' OR NEW.yes_count IS NOT NULL OR NOT (",
    current_seat!("NEW.subject_participation_id"),
    " AND ",
    nothing_open!(),
    " AND NOT EXISTS(SELECT 1 FROM ops_org_orchestrator_replacements x WHERE x.organization_id=NEW.organization_id AND x.state='PENDING')) BEGIN SELECT RAISE(ABORT,'organization orchestrator motion'); END"
))
.as_str();
/// A vote only closes, with its frozen columns fixed, once no turn of it
/// waits; a tallied close carries exactly its recorded ballot acts.
const MOTIONS_TRANSITION_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_orchestrator_motions_transition BEFORE UPDATE ON ops_org_orchestrator_motions WHEN OLD.state!='OPEN' OR NEW.state!='CLOSED' OR NEW.motion_id!=OLD.motion_id OR NEW.organization_id!=OLD.organization_id OR NEW.seat_revision!=OLD.seat_revision OR NEW.subject_participation_id!=OLD.subject_participation_id OR NEW.electorate_count!=OLD.electorate_count OR NEW.required_quorum!=OLD.required_quorum OR NEW.minimum_yes_votes!=OLD.minimum_yes_votes OR NEW.opened_at_ms!=OLD.opened_at_ms OR EXISTS(SELECT 1 FROM ops_org_governance_turns g WHERE g.subject_id=OLD.motion_id AND g.subject_kind IN('ORCHESTRATOR_OPINION','ORCHESTRATOR_BALLOT') AND g.state IN('PENDING','DISPATCHED')) OR (NEW.yes_count IS NOT NULL AND (NEW.yes_count!=(SELECT COUNT(*) FROM ops_org_proceeding_ballot_acts a WHERE a.subject_id=OLD.motion_id AND a.kind='YES') OR NEW.no_count!=(SELECT COUNT(*) FROM ops_org_proceeding_ballot_acts a WHERE a.subject_id=OLD.motion_id AND a.kind='NO') OR NEW.abstain_count!=(SELECT COUNT(*) FROM ops_org_proceeding_ballot_acts a WHERE a.subject_id=OLD.motion_id AND a.kind='ABSTAIN'))) BEGIN SELECT RAISE(ABORT,'organization orchestrator motion transition'); END",
)
.as_str();

/// An elector is the ACTIVE leader of an ACTIVE Team at its revision,
/// written with its OPEN vote before any turn; the Orchestrator under the
/// vote is never one.
const ELECTORATE_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_orchestrator_electorate_insert_guard BEFORE INSERT ON ops_org_orchestrator_electorate WHEN NOT EXISTS(SELECT 1 FROM ops_org_orchestrator_motions m JOIN ops_org_team_leadership l ON l.organization_id=m.organization_id JOIN ops_teams t ON t.workspace_id=l.organization_id AND t.team_id=l.team_id WHERE m.motion_id=NEW.motion_id AND m.organization_id=NEW.organization_id AND m.state='OPEN' AND m.subject_participation_id!=NEW.participation_id AND l.team_id=NEW.team_id AND l.state='ACTIVE' AND l.revision=NEW.leadership_revision_at_open AND l.leader_participation_id=NEW.participation_id AND t.state='ACTIVE') OR EXISTS(SELECT 1 FROM ops_org_governance_turns g WHERE g.subject_id=NEW.motion_id) BEGIN SELECT RAISE(ABORT,'organization orchestrator elector'); END",
)
.as_str();

/// A replacement opens PENDING for the current seat as the effect of a
/// vote closed REPLACE or the owner's REPLACE answer to a review, of that
/// seat.
const REPLACEMENTS_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_orchestrator_replacements_insert_guard BEFORE INSERT ON ops_org_orchestrator_replacements WHEN NEW.state!='PENDING' OR NOT EXISTS(SELECT 1 FROM ops_org_registry r WHERE r.organization_id=NEW.organization_id AND r.state='ACTIVE' AND r.revision=NEW.seat_revision) OR NOT ((NEW.cause_kind='MOTION' AND EXISTS(SELECT 1 FROM ops_org_orchestrator_motions m WHERE m.motion_id=NEW.cause_id AND m.organization_id=NEW.organization_id AND m.seat_revision=NEW.seat_revision AND m.state='CLOSED' AND m.outcome='REPLACE')) OR (NEW.cause_kind='OWNER_DECISION' AND EXISTS(SELECT 1 FROM ops_org_orchestrator_decisions d WHERE d.decision_id=NEW.cause_id AND d.organization_id=NEW.organization_id AND d.seat_revision=NEW.seat_revision AND d.kind='ORCHESTRATOR_REVIEW' AND d.state='RESOLVED' AND d.resolution='REPLACE'))) BEGIN SELECT RAISE(ABORT,'organization orchestrator replacement'); END",
)
.as_str();
/// A PENDING replacement ends once: SEATED by its round's SELECTED close or
/// the owner's APPOINT, or KEPT by the owner's `KEEP_CURRENT`.
const REPLACEMENTS_TRANSITION_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_orchestrator_replacements_transition BEFORE UPDATE ON ops_org_orchestrator_replacements WHEN OLD.state!='PENDING' OR NEW.replacement_id!=OLD.replacement_id OR NEW.organization_id!=OLD.organization_id OR NEW.seat_revision!=OLD.seat_revision OR NEW.cause_kind!=OLD.cause_kind OR NEW.cause_id!=OLD.cause_id OR NEW.opened_at_ms!=OLD.opened_at_ms OR NOT ((NEW.state='SEATED' AND NEW.closed_by_kind='SELECTION' AND EXISTS(SELECT 1 FROM ops_org_orchestrator_selections s WHERE s.selection_id=NEW.closed_by_id AND s.replacement_id=OLD.replacement_id AND s.state='CLOSED' AND s.outcome='SELECTED')) OR (NEW.state='SEATED' AND NEW.closed_by_kind='OWNER_DECISION' AND EXISTS(SELECT 1 FROM ops_org_orchestrator_decisions d WHERE d.decision_id=NEW.closed_by_id AND d.replacement_id=OLD.replacement_id AND d.state='RESOLVED' AND d.resolution='APPOINT')) OR (NEW.state='KEPT' AND EXISTS(SELECT 1 FROM ops_org_orchestrator_decisions d WHERE d.decision_id=NEW.closed_by_id AND d.replacement_id=OLD.replacement_id AND d.state='RESOLVED' AND d.resolution='KEEP_CURRENT'))) BEGIN SELECT RAISE(ABORT,'organization orchestrator replacement transition'); END",
)
.as_str();

/// A round opens in STATEMENTS without a verifier, as the next round of
/// its PENDING replacement of the current seat, with nothing else
/// Organization-level open.
const SELECTIONS_INSERT_GUARD_SQL: &str = StaticSql::ddl(concat!(
    "CREATE TRIGGER ops_org_orchestrator_selections_insert_guard BEFORE INSERT ON ops_org_orchestrator_selections WHEN NEW.state!='OPEN' OR NEW.phase!='STATEMENTS' OR NOT EXISTS(SELECT 1 FROM ops_org_orchestrator_replacements x JOIN ops_org_registry r ON r.organization_id=x.organization_id WHERE x.replacement_id=NEW.replacement_id AND x.organization_id=NEW.organization_id AND x.state='PENDING' AND x.seat_revision=NEW.seat_revision AND r.revision=NEW.seat_revision AND r.state='ACTIVE') OR NEW.round!=(SELECT COALESCE(MAX(p.round),0) FROM ops_org_orchestrator_selections p WHERE p.replacement_id=NEW.replacement_id)+1 OR NOT (",
    nothing_open!(),
    ") BEGIN SELECT RAISE(ABORT,'organization orchestrator selection open'); END"
))
.as_str();
/// Frozen columns never move. An OPEN round moves to VERIFICATION once no
/// statement turn waits, naming a verifier from its pool that is no
/// standing candidate; it closes once no turn waits, a SELECTED close for
/// the member it selected.
const SELECTIONS_TRANSITION_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_orchestrator_selections_transition BEFORE UPDATE ON ops_org_orchestrator_selections WHEN OLD.state!='OPEN' OR NEW.selection_id!=OLD.selection_id OR NEW.organization_id!=OLD.organization_id OR NEW.replacement_id!=OLD.replacement_id OR NEW.seat_revision!=OLD.seat_revision OR NEW.round!=OLD.round OR NEW.opened_at_ms!=OLD.opened_at_ms OR NEW.statements_deadline_ms!=OLD.statements_deadline_ms OR NEW.verification_deadline_ms!=OLD.verification_deadline_ms OR (OLD.verifier_participation_id IS NOT NULL AND NEW.verifier_participation_id IS NOT OLD.verifier_participation_id) OR (OLD.verification_started_at_ms IS NOT NULL AND NEW.verification_started_at_ms IS NOT OLD.verification_started_at_ms) OR (NEW.state='OPEN' AND (OLD.phase!='STATEMENTS' OR NEW.phase!='VERIFICATION' OR EXISTS(SELECT 1 FROM ops_org_governance_turns g WHERE g.subject_id=OLD.selection_id AND g.subject_kind='ORCHESTRATOR_STATEMENT' AND g.state IN('PENDING','DISPATCHED')) OR NOT EXISTS(SELECT 1 FROM ops_org_orchestrator_selection_members sm WHERE sm.selection_id=OLD.selection_id AND sm.participation_id=NEW.verifier_participation_id AND sm.may_verify=1 AND sm.eligibility='ELIGIBLE') OR EXISTS(SELECT 1 FROM ops_org_orchestrator_statements st WHERE st.selection_id=OLD.selection_id AND st.participation_id=NEW.verifier_participation_id AND st.state!='DECLINED'))) OR (NEW.state='CLOSED' AND (NEW.phase!=OLD.phase OR EXISTS(SELECT 1 FROM ops_org_governance_turns g WHERE g.state IN('PENDING','DISPATCHED') AND ((g.subject_id=OLD.selection_id AND g.subject_kind='ORCHESTRATOR_STATEMENT') OR (g.subject_kind='ORCHESTRATOR_VERDICT' AND g.subject_id IN(SELECT st.turn_id FROM ops_org_orchestrator_statements st WHERE st.selection_id=OLD.selection_id)))) OR (NEW.outcome='SELECTED' AND NOT EXISTS(SELECT 1 FROM ops_org_orchestrator_selection_members sm WHERE sm.selection_id=OLD.selection_id AND sm.participation_id=NEW.selected_participation_id AND sm.selected=1)))) BEGIN SELECT RAISE(ABORT,'organization orchestrator selection transition'); END",
)
.as_str();

/// A member is frozen with its OPEN round before any turn: the ACTIVE
/// leader of an ACTIVE Team at its revision, never the Orchestrator.
const MEMBERS_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_orchestrator_selection_members_insert_guard BEFORE INSERT ON ops_org_orchestrator_selection_members WHEN NEW.may_verify IS NOT NULL OR NEW.result IS NOT NULL OR NEW.rank IS NOT NULL OR NEW.tied!=0 OR NEW.selected!=0 OR NOT EXISTS(SELECT 1 FROM ops_org_orchestrator_selections s JOIN ops_org_registry r ON r.organization_id=s.organization_id JOIN ops_org_team_leadership l ON l.organization_id=s.organization_id JOIN ops_teams t ON t.workspace_id=l.organization_id AND t.team_id=l.team_id WHERE s.selection_id=NEW.selection_id AND s.organization_id=NEW.organization_id AND s.state='OPEN' AND s.phase='STATEMENTS' AND r.orchestrator_participation_id!=NEW.participation_id AND l.team_id=NEW.team_id AND l.state='ACTIVE' AND l.revision=NEW.leadership_revision_at_open AND l.leader_participation_id=NEW.participation_id AND t.state='ACTIVE') OR EXISTS(SELECT 1 FROM ops_org_governance_turns g WHERE g.subject_id=NEW.selection_id) BEGIN SELECT RAISE(ABORT,'organization orchestrator selection member'); END",
)
.as_str();
/// The frozen facts never move; while its round is OPEN a member gains its
/// verifier standing, result, rank and tie once, and an ACCEPTED result
/// may only become DROPPED.
const MEMBERS_TRANSITION_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_orchestrator_selection_members_transition BEFORE UPDATE ON ops_org_orchestrator_selection_members WHEN NEW.selection_id!=OLD.selection_id OR NEW.participation_id!=OLD.participation_id OR NEW.organization_id!=OLD.organization_id OR NEW.team_id!=OLD.team_id OR NEW.leadership_revision_at_open!=OLD.leadership_revision_at_open OR NEW.joined_at_ms!=OLD.joined_at_ms OR NEW.accepted_count!=OLD.accepted_count OR NEW.high_difficulty_accepted_count!=OLD.high_difficulty_accepted_count OR NEW.accepted_weight!=OLD.accepted_weight OR NEW.assigned_weight!=OLD.assigned_weight OR NEW.disqualified_reason IS NOT OLD.disqualified_reason OR NEW.eligibility!=OLD.eligibility OR NEW.fixed_role IS NOT OLD.fixed_role OR (OLD.may_verify IS NOT NULL AND NEW.may_verify IS NOT OLD.may_verify) OR (OLD.rank IS NOT NULL AND NEW.rank IS NOT OLD.rank) OR (OLD.result IS NOT NULL AND NEW.result IS NOT OLD.result AND NOT (OLD.result='ACCEPTED' AND NEW.result='DROPPED')) OR NOT EXISTS(SELECT 1 FROM ops_org_orchestrator_selections s WHERE s.selection_id=OLD.selection_id AND s.state='OPEN') BEGIN SELECT RAISE(ABORT,'organization orchestrator selection member transition'); END",
)
.as_str();

/// A statement is the act of the DISPATCHED statement turn of its member
/// in the statements phase of an OPEN round, before its deadline.
const STATEMENTS_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_orchestrator_statements_insert_guard BEFORE INSERT ON ops_org_orchestrator_statements WHEN NOT EXISTS(SELECT 1 FROM ops_org_governance_turns g JOIN ops_org_orchestrator_selections s ON s.selection_id=g.subject_id WHERE g.turn_id=NEW.turn_id AND g.state='DISPATCHED' AND g.subject_kind='ORCHESTRATOR_STATEMENT' AND g.subject_id=NEW.selection_id AND g.actor_participation_id=NEW.participation_id AND s.organization_id=NEW.organization_id AND s.state='OPEN' AND s.phase='STATEMENTS' AND NEW.recorded_at_ms<s.statements_deadline_ms) BEGIN SELECT RAISE(ABORT,'organization orchestrator statement'); END",
)
.as_str();
/// A judgment is the act of the DISPATCHED verifier turn of the round's
/// verifier on a VALID statement whose turn COMPLETED, in the
/// verification phase of an OPEN round, before its deadline.
const JUDGMENTS_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_orchestrator_judgments_insert_guard BEFORE INSERT ON ops_org_orchestrator_judgments WHEN NOT EXISTS(SELECT 1 FROM ops_org_governance_turns g JOIN ops_org_orchestrator_statements st ON st.turn_id=g.subject_id JOIN ops_org_orchestrator_selections s ON s.selection_id=st.selection_id JOIN ops_org_governance_turns sg ON sg.turn_id=st.turn_id WHERE g.turn_id=NEW.verdict_turn_id AND g.state='DISPATCHED' AND g.subject_kind='ORCHESTRATOR_VERDICT' AND g.subject_id=NEW.statement_turn_id AND g.actor_participation_id=NEW.verifier_participation_id AND s.verifier_participation_id=NEW.verifier_participation_id AND s.selection_id=NEW.selection_id AND s.organization_id=NEW.organization_id AND s.state='OPEN' AND s.phase='VERIFICATION' AND st.state='VALID' AND sg.state='COMPLETED' AND NEW.recorded_at_ms<s.verification_deadline_ms) BEGIN SELECT RAISE(ABORT,'organization orchestrator judgment'); END",
)
.as_str();

/// A decision opens OPEN for the current seat with nothing else
/// Organization-level open: a review while no replacement is PENDING
/// (a retained-before review names a counting retention of this seat), an
/// appointment or a stall for the PENDING replacement of this seat.
const DECISIONS_INSERT_GUARD_SQL: &str = StaticSql::ddl(concat!(
    "CREATE TRIGGER ops_org_orchestrator_decisions_insert_guard BEFORE INSERT ON ops_org_orchestrator_decisions WHEN NEW.state!='OPEN' OR NEW.sequence!=(SELECT COALESCE(MAX(p.sequence),0) FROM ops_org_orchestrator_decisions p WHERE p.organization_id=NEW.organization_id)+1 OR NOT EXISTS(SELECT 1 FROM ops_org_registry r WHERE r.organization_id=NEW.organization_id AND r.state='ACTIVE' AND r.revision=NEW.seat_revision) OR NOT (",
    nothing_open!(),
    ") OR (NEW.kind='ORCHESTRATOR_REVIEW' AND EXISTS(SELECT 1 FROM ops_org_orchestrator_replacements x WHERE x.organization_id=NEW.organization_id AND x.state='PENDING')) OR (NEW.kind!='ORCHESTRATOR_REVIEW' AND NOT EXISTS(SELECT 1 FROM ops_org_orchestrator_replacements x WHERE x.replacement_id=NEW.replacement_id AND x.organization_id=NEW.organization_id AND x.state='PENDING' AND x.seat_revision=NEW.seat_revision)) OR (NEW.signal_id IS NOT NULL AND NOT EXISTS(SELECT 1 FROM ops_org_orchestrator_signals sg WHERE sg.signal_id=NEW.signal_id AND sg.organization_id=NEW.organization_id AND sg.seat_revision=NEW.seat_revision AND sg.state='PENDING')) OR (NEW.prior_motion_id IS NOT NULL AND NOT EXISTS(SELECT 1 FROM ops_org_orchestrator_motions pm JOIN ops_org_proceedings pp ON pp.subject_id=pm.motion_id WHERE pm.motion_id=NEW.prior_motion_id AND pm.organization_id=NEW.organization_id AND pm.seat_revision=NEW.seat_revision AND pm.outcome='RETAINED' AND pp.origin='SIGNAL')) OR (NEW.prior_decision_id IS NOT NULL AND NOT EXISTS(SELECT 1 FROM ops_org_orchestrator_decisions pd WHERE pd.decision_id=NEW.prior_decision_id AND pd.organization_id=NEW.organization_id AND pd.seat_revision=NEW.seat_revision AND pd.state='RESOLVED' AND ((pd.resolution='KEEP' AND pd.cause!='TOO_FEW_LEADERS') OR pd.resolution='KEEP_CURRENT'))) BEGIN SELECT RAISE(ABORT,'organization orchestrator decision'); END"
))
.as_str();
/// A decision's facts never move; an OPEN one is RESOLVED or SUPERSEDED
/// once.
const DECISIONS_TRANSITION_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_orchestrator_decisions_transition BEFORE UPDATE ON ops_org_orchestrator_decisions WHEN OLD.state!='OPEN' OR NEW.state='OPEN' OR NEW.decision_id!=OLD.decision_id OR NEW.organization_id!=OLD.organization_id OR NEW.kind!=OLD.kind OR NEW.cause!=OLD.cause OR NEW.sequence!=OLD.sequence OR NEW.seat_revision!=OLD.seat_revision OR NEW.replacement_id IS NOT OLD.replacement_id OR NEW.signal_id IS NOT OLD.signal_id OR NEW.owner_grounds IS NOT OLD.owner_grounds OR NEW.prior_motion_id IS NOT OLD.prior_motion_id OR NEW.prior_decision_id IS NOT OLD.prior_decision_id OR NEW.selection_id IS NOT OLD.selection_id OR NEW.failed_rounds IS NOT OLD.failed_rounds OR NEW.opened_at_ms!=OLD.opened_at_ms BEGIN SELECT RAISE(ABORT,'organization orchestrator decision transition'); END",
)
.as_str();

/// A signal is recorded PENDING, once per grounds, after its
/// Organization's epoch, against the current seat.
const SIGNALS_INSERT_GUARD_SQL: &str = StaticSql::ddl(concat!(
    "CREATE TRIGGER ops_org_orchestrator_signals_insert_guard BEFORE INSERT ON ops_org_orchestrator_signals WHEN NEW.state!='PENDING' OR NEW.motion_id IS NOT NULL OR NEW.decision_id IS NOT NULL OR NEW.closed_at_ms IS NOT NULL OR NEW.retry_after_ms IS NOT NULL OR NOT EXISTS(SELECT 1 FROM ops_org_recall_signal_epochs e WHERE e.organization_id=NEW.organization_id AND e.enabled_at_ms<=NEW.detected_at_ms) OR NOT ",
    current_seat!("NEW.orchestrator_participation_id"),
    " BEGIN SELECT RAISE(ABORT,'organization orchestrator signal'); END"
))
.as_str();
/// Identity and facts never move; a closed signal is final. OPENED names
/// the vote it opened, ESCALATED the review it opened; an OPENED signal
/// goes back to PENDING only when its vote could not run.
const SIGNALS_TRANSITION_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_orchestrator_signals_transition BEFORE UPDATE ON ops_org_orchestrator_signals WHEN OLD.closed_at_ms IS NOT NULL OR NEW.signal_id!=OLD.signal_id OR NEW.organization_id!=OLD.organization_id OR NEW.kind!=OLD.kind OR NEW.grounds_key!=OLD.grounds_key OR NEW.seat_revision!=OLD.seat_revision OR NEW.orchestrator_participation_id!=OLD.orchestrator_participation_id OR NEW.facts_json!=OLD.facts_json OR NEW.detected_at_ms!=OLD.detected_at_ms OR (NEW.state IN('COVERED','DISMISSED') AND NEW.closed_at_ms IS NULL) OR (NEW.state='PENDING' AND NEW.closed_at_ms IS NOT NULL) OR (OLD.state='ESCALATED' AND NEW.state NOT IN('ESCALATED','DISMISSED')) OR (OLD.state='OPENED' AND NEW.state NOT IN('OPENED','PENDING','DISMISSED')) OR (NEW.state='OPENED' AND NOT EXISTS(SELECT 1 FROM ops_org_proceedings p WHERE p.scope='ORCHESTRATOR' AND p.subject_id=NEW.motion_id AND p.signal_id=NEW.signal_id)) OR (NEW.state='ESCALATED' AND NOT EXISTS(SELECT 1 FROM ops_org_orchestrator_decisions d WHERE d.decision_id=NEW.decision_id AND d.signal_id=NEW.signal_id)) OR (OLD.state='OPENED' AND NEW.state='PENDING' AND NOT EXISTS(SELECT 1 FROM ops_org_proceedings p WHERE p.scope='ORCHESTRATOR' AND p.subject_id=OLD.motion_id AND p.void_cause='NOT_RUN')) OR (OLD.state='PENDING' AND NEW.state='PENDING' AND NEW.motion_id IS NOT OLD.motion_id) BEGIN SELECT RAISE(ABORT,'organization orchestrator signal transition'); END",
)
.as_str();

/// The registry's seat and revision move together, once per seating: the
/// next revision, for the winner of the SEATED replacement of the ended
/// seat (its round's selected member or the owner's appointee), never a
/// JOINED Team member. An update of anything else (the archive's state and
/// time) leaves both alone.
const REGISTRY_SEAT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_registry_seat_guard BEFORE UPDATE ON ops_org_registry WHEN (NEW.orchestrator_participation_id!=OLD.orchestrator_participation_id OR NEW.revision!=OLD.revision) AND NOT (NEW.revision=OLD.revision+1 AND NEW.orchestrator_participation_id!=OLD.orchestrator_participation_id AND OLD.state='ACTIVE' AND NEW.state='ACTIVE' AND NEW.organization_id=OLD.organization_id AND EXISTS(SELECT 1 FROM ops_org_orchestrator_seats e WHERE e.organization_id=OLD.organization_id AND e.seat_revision=OLD.revision AND e.participation_id=OLD.orchestrator_participation_id) AND EXISTS(SELECT 1 FROM ops_org_orchestrator_replacements x WHERE x.organization_id=OLD.organization_id AND x.seat_revision=OLD.revision AND x.state='SEATED' AND ((x.closed_by_kind='SELECTION' AND EXISTS(SELECT 1 FROM ops_org_orchestrator_selections s WHERE s.selection_id=x.closed_by_id AND s.outcome='SELECTED' AND s.selected_participation_id=NEW.orchestrator_participation_id)) OR (x.closed_by_kind='OWNER_DECISION' AND EXISTS(SELECT 1 FROM ops_org_orchestrator_decisions d WHERE d.decision_id=x.closed_by_id AND d.resolution='APPOINT' AND d.appointed_participation_id=NEW.orchestrator_participation_id)))) AND NOT EXISTS(SELECT 1 FROM ops_team_members m WHERE m.workspace_id=OLD.organization_id AND m.participation_id=NEW.orchestrator_participation_id AND m.state='JOINED')) BEGIN SELECT RAISE(ABORT,'organization orchestrator seat'); END",
)
.as_str();
/// The Orchestrator is never a JOINED member of a Team of its
/// Organization: a row becoming JOINED is refused for it.
const MEMBERS_JOIN_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_team_members_orchestrator_insert_guard BEFORE INSERT ON ops_team_members WHEN NEW.state='JOINED' AND EXISTS(SELECT 1 FROM ops_org_registry r WHERE r.organization_id=NEW.workspace_id AND r.orchestrator_participation_id=NEW.participation_id) BEGIN SELECT RAISE(ABORT,'organization orchestrator team member'); END",
)
.as_str();
const MEMBERS_JOIN_UPDATE_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_team_members_orchestrator_update_guard BEFORE UPDATE ON ops_team_members WHEN NEW.state='JOINED' AND OLD.state!='JOINED' AND EXISTS(SELECT 1 FROM ops_org_registry r WHERE r.organization_id=NEW.workspace_id AND r.orchestrator_participation_id=NEW.participation_id) BEGIN SELECT RAISE(ABORT,'organization orchestrator team member'); END",
)
.as_str();

immutable_triggers!(
    SEATS_IMMUTABLE_UPDATE_SQL,
    SEATS_IMMUTABLE_DELETE_SQL,
    "ops_org_orchestrator_seats"
);
immutable_triggers!(
    ELECTORATE_IMMUTABLE_UPDATE_SQL,
    ELECTORATE_IMMUTABLE_DELETE_SQL,
    "ops_org_orchestrator_electorate"
);
immutable_triggers!(
    STATEMENTS_IMMUTABLE_UPDATE_SQL,
    STATEMENTS_IMMUTABLE_DELETE_SQL,
    "ops_org_orchestrator_statements"
);
immutable_triggers!(
    JUDGMENTS_IMMUTABLE_UPDATE_SQL,
    JUDGMENTS_IMMUTABLE_DELETE_SQL,
    "ops_org_orchestrator_judgments"
);

/// Append-only: deletes are refused.
macro_rules! no_delete {
    ($name:ident, $table:literal) => {
        const $name: &str = StaticSql::ddl(concat!(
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
no_delete!(MOTIONS_IMMUTABLE_DELETE_SQL, "ops_org_orchestrator_motions");
no_delete!(
    REPLACEMENTS_IMMUTABLE_DELETE_SQL,
    "ops_org_orchestrator_replacements"
);
no_delete!(
    SELECTIONS_IMMUTABLE_DELETE_SQL,
    "ops_org_orchestrator_selections"
);
no_delete!(
    MEMBERS_IMMUTABLE_DELETE_SQL,
    "ops_org_orchestrator_selection_members"
);
no_delete!(
    DECISIONS_IMMUTABLE_DELETE_SQL,
    "ops_org_orchestrator_decisions"
);
no_delete!(SIGNALS_IMMUTABLE_DELETE_SQL, "ops_org_orchestrator_signals");

/// Tables in foreign-key order, after the recall tables.
pub(in crate::organization::governance) const TABLES: &[(&str, &str, &str)] = &[
    ("table", "ops_org_orchestrator_seats", SEATS_SQL),
    ("table", "ops_org_orchestrator_motions", MOTIONS_SQL),
    ("table", "ops_org_orchestrator_electorate", ELECTORATE_SQL),
    (
        "table",
        "ops_org_orchestrator_replacements",
        REPLACEMENTS_SQL,
    ),
    ("table", "ops_org_orchestrator_selections", SELECTIONS_SQL),
    (
        "table",
        "ops_org_orchestrator_selection_members",
        MEMBERS_SQL,
    ),
    ("table", "ops_org_orchestrator_statements", STATEMENTS_SQL),
    ("table", "ops_org_orchestrator_judgments", JUDGMENTS_SQL),
    ("table", "ops_org_orchestrator_decisions", DECISIONS_SQL),
    ("table", "ops_org_orchestrator_signals", SIGNALS_SQL),
];

pub(in crate::organization::governance) const INDEXES: &[(&str, &str, &str)] = &[
    (
        "index",
        "ops_org_orchestrator_motions_open_idx",
        OPEN_MOTION_INDEX_SQL,
    ),
    (
        "index",
        "ops_org_orchestrator_replacements_pending_idx",
        PENDING_REPLACEMENT_INDEX_SQL,
    ),
    (
        "index",
        "ops_org_orchestrator_selections_open_idx",
        OPEN_SELECTION_INDEX_SQL,
    ),
    (
        "index",
        "ops_org_orchestrator_decisions_open_idx",
        OPEN_DECISION_INDEX_SQL,
    ),
    (
        "index",
        "ops_org_orchestrator_signals_state_idx",
        SIGNALS_INDEX_SQL,
    ),
    (
        "index",
        "ops_org_governance_turns_subject_idx",
        SUBJECT_TURNS_INDEX_SQL,
    ),
];

pub(in crate::organization::governance) const TRIGGERS: &[(&str, &str, &str)] = &[
    (
        "trigger",
        "ops_org_orchestrator_seats_insert_guard",
        SEATS_INSERT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_orchestrator_seats_immutable_update",
        SEATS_IMMUTABLE_UPDATE_SQL,
    ),
    (
        "trigger",
        "ops_org_orchestrator_seats_immutable_delete",
        SEATS_IMMUTABLE_DELETE_SQL,
    ),
    (
        "trigger",
        "ops_org_orchestrator_motions_insert_guard",
        MOTIONS_INSERT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_orchestrator_motions_transition",
        MOTIONS_TRANSITION_SQL,
    ),
    (
        "trigger",
        "ops_org_orchestrator_motions_immutable_delete",
        MOTIONS_IMMUTABLE_DELETE_SQL,
    ),
    (
        "trigger",
        "ops_org_orchestrator_electorate_insert_guard",
        ELECTORATE_INSERT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_orchestrator_electorate_immutable_update",
        ELECTORATE_IMMUTABLE_UPDATE_SQL,
    ),
    (
        "trigger",
        "ops_org_orchestrator_electorate_immutable_delete",
        ELECTORATE_IMMUTABLE_DELETE_SQL,
    ),
    (
        "trigger",
        "ops_org_orchestrator_replacements_insert_guard",
        REPLACEMENTS_INSERT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_orchestrator_replacements_transition",
        REPLACEMENTS_TRANSITION_SQL,
    ),
    (
        "trigger",
        "ops_org_orchestrator_replacements_immutable_delete",
        REPLACEMENTS_IMMUTABLE_DELETE_SQL,
    ),
    (
        "trigger",
        "ops_org_orchestrator_selections_insert_guard",
        SELECTIONS_INSERT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_orchestrator_selections_transition",
        SELECTIONS_TRANSITION_SQL,
    ),
    (
        "trigger",
        "ops_org_orchestrator_selections_immutable_delete",
        SELECTIONS_IMMUTABLE_DELETE_SQL,
    ),
    (
        "trigger",
        "ops_org_orchestrator_selection_members_insert_guard",
        MEMBERS_INSERT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_orchestrator_selection_members_transition",
        MEMBERS_TRANSITION_SQL,
    ),
    (
        "trigger",
        "ops_org_orchestrator_selection_members_immutable_delete",
        MEMBERS_IMMUTABLE_DELETE_SQL,
    ),
    (
        "trigger",
        "ops_org_orchestrator_statements_insert_guard",
        STATEMENTS_INSERT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_orchestrator_statements_immutable_update",
        STATEMENTS_IMMUTABLE_UPDATE_SQL,
    ),
    (
        "trigger",
        "ops_org_orchestrator_statements_immutable_delete",
        STATEMENTS_IMMUTABLE_DELETE_SQL,
    ),
    (
        "trigger",
        "ops_org_orchestrator_judgments_insert_guard",
        JUDGMENTS_INSERT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_orchestrator_judgments_immutable_update",
        JUDGMENTS_IMMUTABLE_UPDATE_SQL,
    ),
    (
        "trigger",
        "ops_org_orchestrator_judgments_immutable_delete",
        JUDGMENTS_IMMUTABLE_DELETE_SQL,
    ),
    (
        "trigger",
        "ops_org_orchestrator_decisions_insert_guard",
        DECISIONS_INSERT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_orchestrator_decisions_transition",
        DECISIONS_TRANSITION_SQL,
    ),
    (
        "trigger",
        "ops_org_orchestrator_decisions_immutable_delete",
        DECISIONS_IMMUTABLE_DELETE_SQL,
    ),
    (
        "trigger",
        "ops_org_orchestrator_signals_insert_guard",
        SIGNALS_INSERT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_orchestrator_signals_transition",
        SIGNALS_TRANSITION_SQL,
    ),
    (
        "trigger",
        "ops_org_orchestrator_signals_immutable_delete",
        SIGNALS_IMMUTABLE_DELETE_SQL,
    ),
    (
        "trigger",
        "ops_org_registry_seat_guard",
        REGISTRY_SEAT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_team_members_orchestrator_insert_guard",
        MEMBERS_JOIN_INSERT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_team_members_orchestrator_update_guard",
        MEMBERS_JOIN_UPDATE_GUARD_SQL,
    ),
];

/// Tables and indexes `IF NOT EXISTS`, for existing catalogs.
pub(in crate::organization::governance) const SIDECAR: &[&str] = &[
    SEATS_IF_NOT_EXISTS_SQL,
    MOTIONS_IF_NOT_EXISTS_SQL,
    ELECTORATE_IF_NOT_EXISTS_SQL,
    REPLACEMENTS_IF_NOT_EXISTS_SQL,
    SELECTIONS_IF_NOT_EXISTS_SQL,
    MEMBERS_IF_NOT_EXISTS_SQL,
    STATEMENTS_IF_NOT_EXISTS_SQL,
    JUDGMENTS_IF_NOT_EXISTS_SQL,
    DECISIONS_IF_NOT_EXISTS_SQL,
    SIGNALS_IF_NOT_EXISTS_SQL,
    OPEN_MOTION_INDEX_IF_NOT_EXISTS_SQL,
    PENDING_REPLACEMENT_INDEX_IF_NOT_EXISTS_SQL,
    OPEN_SELECTION_INDEX_IF_NOT_EXISTS_SQL,
    OPEN_DECISION_INDEX_IF_NOT_EXISTS_SQL,
    SIGNALS_INDEX_IF_NOT_EXISTS_SQL,
    SUBJECT_TURNS_INDEX_IF_NOT_EXISTS_SQL,
];
