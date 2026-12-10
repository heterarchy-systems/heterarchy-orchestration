//! Tables, indexes and guards of the successor selection, its governance
//! turns and the owner decisions. Every row a turn produces is guarded by
//! the DISPATCHED turn that names its actor and subject; a turn reaches
//! COMPLETED or MALFORMED only once its act exists. Lists that later slices
//! extend (selection phases, turn subject kinds, owner decision kinds and
//! resolutions) are enforced by trigger bodies, which an existing catalog
//! upgrades in place, never by table checks; a governance turn carries a
//! nullable selection and motion reference so later subject kinds fit the
//! same table.

use crate::static_sql::StaticSql;

governance_table!(
    SELECTIONS_SQL,
    SELECTIONS_IF_NOT_EXISTS_SQL,
    "ops_org_successor_selections (selection_id BLOB PRIMARY KEY NOT NULL CHECK(length(selection_id)=16 AND selection_id!=zeroblob(16)), organization_id BLOB NOT NULL REFERENCES ops_org_registry(organization_id) CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), team_id BLOB NOT NULL CHECK(length(team_id)=16 AND team_id!=zeroblob(16)), round INTEGER NOT NULL CHECK(round>=1), state TEXT NOT NULL CHECK(state IN('OPEN','CLOSED')), phase TEXT NOT NULL CHECK(length(phase) BETWEEN 1 AND 32), leadership_revision_at_open INTEGER NOT NULL CHECK(leadership_revision_at_open>=1), leadership_basis_at_open TEXT NOT NULL CHECK(leadership_basis_at_open IN('RECALLED','VACATED')), excluded_participation_id BLOB CHECK(excluded_participation_id IS NULL OR (length(excluded_participation_id)=16 AND excluded_participation_id!=zeroblob(16))), verifier_participation_id BLOB NOT NULL CHECK(length(verifier_participation_id)=16 AND verifier_participation_id!=zeroblob(16)), inputs_member_revisions INTEGER NOT NULL CHECK(inputs_member_revisions>=0), inputs_decided_count INTEGER NOT NULL CHECK(inputs_decided_count>=0), opened_at_ms INTEGER NOT NULL CHECK(opened_at_ms>=0), statements_deadline_ms INTEGER NOT NULL CHECK(statements_deadline_ms>opened_at_ms), verification_deadline_ms INTEGER NOT NULL CHECK(verification_deadline_ms>statements_deadline_ms), verification_started_at_ms INTEGER CHECK(verification_started_at_ms IS NULL OR verification_started_at_ms>=opened_at_ms), closed_at_ms INTEGER CHECK(closed_at_ms IS NULL OR closed_at_ms>=opened_at_ms), outcome TEXT CHECK(outcome IS NULL OR outcome IN('SELECTED','NOT_SELECTED','VOIDED')), not_selected_reason TEXT CHECK(not_selected_reason IS NULL OR not_selected_reason IN('NO_ACCEPTED_CANDIDATE','EXACT_TIE')), void_reason TEXT CHECK(void_reason IS NULL OR void_reason IN('LEADERSHIP_CHANGED','TEAM_RETIRED')), selected_participation_id BLOB CHECK(selected_participation_id IS NULL OR (length(selected_participation_id)=16 AND selected_participation_id!=zeroblob(16))), leadership_revision_after INTEGER CHECK(leadership_revision_after IS NULL OR leadership_revision_after=leadership_revision_at_open+1), UNIQUE(organization_id,team_id,leadership_revision_at_open,round), CHECK((leadership_basis_at_open='RECALLED')=(excluded_participation_id IS NOT NULL)), CHECK((state='OPEN' AND outcome IS NULL AND closed_at_ms IS NULL) OR (state='CLOSED' AND outcome IS NOT NULL AND closed_at_ms IS NOT NULL)), CHECK((COALESCE(outcome,'')='NOT_SELECTED')=(not_selected_reason IS NOT NULL)), CHECK((COALESCE(outcome,'')='VOIDED')=(void_reason IS NOT NULL)), CHECK((COALESCE(outcome,'')='SELECTED')=(selected_participation_id IS NOT NULL)), CHECK((selected_participation_id IS NOT NULL)=(leadership_revision_after IS NOT NULL)), FOREIGN KEY(organization_id,team_id) REFERENCES ops_org_team_settings(organization_id,team_id), FOREIGN KEY(organization_id,excluded_participation_id) REFERENCES ops_workspace_participations(workspace_id,participation_id), FOREIGN KEY(organization_id,verifier_participation_id) REFERENCES ops_workspace_participations(workspace_id,participation_id), FOREIGN KEY(organization_id,selected_participation_id) REFERENCES ops_workspace_participations(workspace_id,participation_id))"
);

governance_table!(
    MEMBERS_SQL,
    MEMBERS_IF_NOT_EXISTS_SQL,
    "ops_org_successor_selection_members (selection_id BLOB NOT NULL REFERENCES ops_org_successor_selections(selection_id) CHECK(length(selection_id)=16 AND selection_id!=zeroblob(16)), participation_id BLOB NOT NULL CHECK(length(participation_id)=16 AND participation_id!=zeroblob(16)), organization_id BLOB NOT NULL CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), joined_at_ms INTEGER NOT NULL CHECK(joined_at_ms>=0), excluded INTEGER NOT NULL CHECK(excluded IN(0,1)), accepted_count INTEGER NOT NULL CHECK(accepted_count>=0), high_difficulty_accepted_count INTEGER NOT NULL CHECK(high_difficulty_accepted_count BETWEEN 0 AND accepted_count), accepted_weight INTEGER NOT NULL CHECK(accepted_weight>=accepted_count), assigned_weight INTEGER NOT NULL CHECK(assigned_weight>=accepted_weight), disqualified_reason TEXT CHECK(disqualified_reason IS NULL OR disqualified_reason IN('EXCLUDED_INCUMBENT','NOT_EVALUABLE','BELOW_MINIMUM_WORK','NO_HIGH_DIFFICULTY_WORK','BELOW_MINIMUM_RATE')), standing TEXT CHECK(standing IS NULL OR standing IN('NOT_JOINED','NOT_QUALIFIED','DECLINED','INVALID','NO_STATEMENT','NOT_ACCEPTED','ACCEPTED')), tied INTEGER NOT NULL CHECK(tied IN(0,1)), selected INTEGER NOT NULL CHECK(selected IN(0,1)), PRIMARY KEY(selection_id,participation_id), CHECK((excluded=1)=(COALESCE(disqualified_reason,'')='EXCLUDED_INCUMBENT')), CHECK(COALESCE(standing,'')!='NOT_QUALIFIED' OR disqualified_reason IS NOT NULL), CHECK(disqualified_reason IS NULL OR COALESCE(standing,'NOT_QUALIFIED') IN('NOT_QUALIFIED','NOT_JOINED')), CHECK((tied=0 AND selected=0) OR (standing='ACCEPTED' AND tied+selected=1)), FOREIGN KEY(organization_id,participation_id) REFERENCES ops_workspace_participations(workspace_id,participation_id))"
);

governance_table!(
    TURNS_SQL,
    TURNS_IF_NOT_EXISTS_SQL,
    "ops_org_governance_turns (turn_id BLOB PRIMARY KEY NOT NULL CHECK(length(turn_id)=16 AND turn_id!=zeroblob(16)), organization_id BLOB NOT NULL REFERENCES ops_org_registry(organization_id) CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), team_id BLOB NOT NULL CHECK(length(team_id)=16 AND team_id!=zeroblob(16)), selection_id BLOB REFERENCES ops_org_successor_selections(selection_id) CHECK(selection_id IS NULL OR (length(selection_id)=16 AND selection_id!=zeroblob(16))), motion_id BLOB REFERENCES ops_org_motions(motion_id) CHECK(motion_id IS NULL OR (length(motion_id)=16 AND motion_id!=zeroblob(16))), subject_kind TEXT NOT NULL CHECK(length(subject_kind) BETWEEN 1 AND 64), subject_id BLOB NOT NULL CHECK(length(subject_id)=16 AND subject_id!=zeroblob(16)), actor_participation_id BLOB NOT NULL CHECK(length(actor_participation_id)=16 AND actor_participation_id!=zeroblob(16)), actor_profile_id BLOB NOT NULL CHECK(length(actor_profile_id)=16 AND actor_profile_id!=zeroblob(16)), attempt INTEGER NOT NULL CHECK(attempt BETWEEN 1 AND 2), state TEXT NOT NULL CHECK(state IN('PENDING','DISPATCHED','COMPLETED','MALFORMED','FAILED','SKIPPED','LOST','CANCELLED')), profile_revision INTEGER CHECK(profile_revision IS NULL OR profile_revision>=1), engine TEXT CHECK(engine IS NULL OR (length(engine) BETWEEN 1 AND 64 AND length(trim(engine))>0)), model TEXT CHECK(model IS NULL OR (length(model) BETWEEN 1 AND 128 AND length(trim(model))>0)), run_id BLOB UNIQUE CHECK(run_id IS NULL OR (length(run_id)=16 AND run_id!=zeroblob(16))), token TEXT CHECK(token IS NULL OR (length(token)=32 AND ltrim(token,'0123456789abcdef')='')), prompt_digest BLOB CHECK(prompt_digest IS NULL OR (length(prompt_digest)=32 AND prompt_digest!=zeroblob(32))), reply_digest BLOB CHECK(reply_digest IS NULL OR (length(reply_digest)=32 AND reply_digest!=zeroblob(32))), failure_code TEXT CHECK(failure_code IS NULL OR (length(failure_code) BETWEEN 1 AND 48 AND ltrim(failure_code,'ABCDEFGHIJKLMNOPQRSTUVWXYZ_')='')), created_at_ms INTEGER NOT NULL CHECK(created_at_ms>=0), dispatched_at_ms INTEGER CHECK(dispatched_at_ms IS NULL OR dispatched_at_ms>=created_at_ms), finished_at_ms INTEGER CHECK(finished_at_ms IS NULL OR finished_at_ms>=created_at_ms), release_count INTEGER NOT NULL DEFAULT 0 CHECK(release_count>=0), last_release_code TEXT CHECK(last_release_code IS NULL OR (length(last_release_code) BETWEEN 1 AND 48 AND ltrim(last_release_code,'ABCDEFGHIJKLMNOPQRSTUVWXYZ_')='')), last_released_at_ms INTEGER CHECK(last_released_at_ms IS NULL OR last_released_at_ms>=created_at_ms), UNIQUE(subject_kind,subject_id,actor_participation_id,attempt), CHECK((release_count=0)=(last_release_code IS NULL) AND (last_release_code IS NULL)=(last_released_at_ms IS NULL)), CHECK((profile_revision IS NULL)=(run_id IS NULL) AND (engine IS NULL)=(run_id IS NULL) AND (token IS NULL)=(run_id IS NULL) AND (prompt_digest IS NULL)=(run_id IS NULL) AND (dispatched_at_ms IS NULL)=(run_id IS NULL) AND (model IS NULL OR run_id IS NOT NULL)), CHECK(state NOT IN('DISPATCHED','COMPLETED','MALFORMED','FAILED','LOST') OR run_id IS NOT NULL), CHECK(state NOT IN('PENDING','SKIPPED') OR run_id IS NULL), CHECK((reply_digest IS NOT NULL)=(state IN('COMPLETED','MALFORMED'))), CHECK((failure_code IS NOT NULL)=(state IN('MALFORMED','FAILED','SKIPPED'))), CHECK((finished_at_ms IS NULL)=(state IN('PENDING','DISPATCHED'))), CHECK(subject_kind!='SUCCESSOR_STATEMENT' OR subject_id=selection_id), FOREIGN KEY(organization_id,actor_participation_id) REFERENCES ops_workspace_participations(workspace_id,participation_id))"
);

governance_table!(
    STATEMENTS_SQL,
    STATEMENTS_IF_NOT_EXISTS_SQL,
    "ops_org_successor_statements (selection_id BLOB NOT NULL REFERENCES ops_org_successor_selections(selection_id) CHECK(length(selection_id)=16 AND selection_id!=zeroblob(16)), participation_id BLOB NOT NULL CHECK(length(participation_id)=16 AND participation_id!=zeroblob(16)), organization_id BLOB NOT NULL CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), turn_id BLOB NOT NULL UNIQUE REFERENCES ops_org_governance_turns(turn_id) CHECK(length(turn_id)=16 AND turn_id!=zeroblob(16)), state TEXT NOT NULL CHECK(state IN('DECLINED','INVALID','VALID')), invalid_reason TEXT CHECK(invalid_reason IS NULL OR invalid_reason IN('MISSING_SECTION','SECTION_OUT_OF_BOUNDS','BAD_CITATION','DECLINE_REASON_MISSING','MALFORMED_REPLY')), decline_reason TEXT CHECK(decline_reason IS NULL OR (length(decline_reason) BETWEEN 1 AND 600 AND length(trim(decline_reason))>0)), goal TEXT CHECK(goal IS NULL OR (length(goal) BETWEEN 1 AND 600 AND length(trim(goal))>0)), plan TEXT CHECK(plan IS NULL OR (length(plan) BETWEEN 1 AND 600 AND length(trim(plan))>0)), risks TEXT CHECK(risks IS NULL OR (length(risks) BETWEEN 1 AND 600 AND length(trim(risks))>0)), handover TEXT CHECK(handover IS NULL OR (length(handover) BETWEEN 1 AND 600 AND length(trim(handover))>0)), citations TEXT CHECK(citations IS NULL OR length(citations) BETWEEN 36 AND 591), recorded_at_ms INTEGER NOT NULL CHECK(recorded_at_ms>=0), PRIMARY KEY(selection_id,participation_id), CHECK((state='INVALID')=(invalid_reason IS NOT NULL)), CHECK((state='DECLINED')=(decline_reason IS NOT NULL)), CHECK((state='VALID')=(goal IS NOT NULL) AND (state='VALID')=(plan IS NOT NULL) AND (state='VALID')=(risks IS NOT NULL) AND (state='VALID')=(handover IS NOT NULL) AND (state='VALID')=(citations IS NOT NULL)), FOREIGN KEY(organization_id,participation_id) REFERENCES ops_workspace_participations(workspace_id,participation_id))"
);

governance_table!(
    JUDGMENTS_SQL,
    JUDGMENTS_IF_NOT_EXISTS_SQL,
    "ops_org_successor_judgments (statement_turn_id BLOB NOT NULL REFERENCES ops_org_successor_statements(turn_id) CHECK(length(statement_turn_id)=16 AND statement_turn_id!=zeroblob(16)), criterion TEXT NOT NULL CHECK(criterion IN('GOAL','PLAN','RISKS','HANDOVER')), selection_id BLOB NOT NULL REFERENCES ops_org_successor_selections(selection_id) CHECK(length(selection_id)=16 AND selection_id!=zeroblob(16)), organization_id BLOB NOT NULL CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), verdict_turn_id BLOB NOT NULL REFERENCES ops_org_governance_turns(turn_id) CHECK(length(verdict_turn_id)=16 AND verdict_turn_id!=zeroblob(16)), verifier_participation_id BLOB NOT NULL CHECK(length(verifier_participation_id)=16 AND verifier_participation_id!=zeroblob(16)), judgment TEXT NOT NULL CHECK(judgment IN('MET','UNMET','UNOBSERVED')), evidence TEXT CHECK(evidence IS NULL OR (length(evidence) BETWEEN 1 AND 600 AND length(trim(evidence))>0)), recorded_at_ms INTEGER NOT NULL CHECK(recorded_at_ms>=0), PRIMARY KEY(statement_turn_id,criterion), CHECK(judgment!='MET' OR evidence IS NOT NULL), CHECK(judgment!='UNOBSERVED' OR evidence IS NULL), FOREIGN KEY(organization_id,verifier_participation_id) REFERENCES ops_workspace_participations(workspace_id,participation_id))"
);

governance_table!(
    OWNER_DECISIONS_SQL,
    OWNER_DECISIONS_IF_NOT_EXISTS_SQL,
    "ops_org_owner_decisions (decision_id BLOB PRIMARY KEY NOT NULL CHECK(length(decision_id)=16 AND decision_id!=zeroblob(16)), organization_id BLOB NOT NULL REFERENCES ops_org_registry(organization_id) CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), team_id BLOB NOT NULL CHECK(length(team_id)=16 AND team_id!=zeroblob(16)), kind TEXT NOT NULL CHECK(length(kind) BETWEEN 1 AND 64), sequence INTEGER NOT NULL CHECK(sequence>=1), state TEXT NOT NULL CHECK(state IN('OPEN','RESOLVED','SUPERSEDED')), leadership_revision_at_open INTEGER NOT NULL CHECK(leadership_revision_at_open>=1), opening_selection_id BLOB REFERENCES ops_org_successor_selections(selection_id) CHECK(opening_selection_id IS NULL OR (length(opening_selection_id)=16 AND opening_selection_id!=zeroblob(16))), opened_at_ms INTEGER NOT NULL CHECK(opened_at_ms>=0), resolution TEXT CHECK(resolution IS NULL OR length(resolution) BETWEEN 1 AND 64), resolve_request_id BLOB UNIQUE CHECK(resolve_request_id IS NULL OR (length(resolve_request_id)=16 AND resolve_request_id!=zeroblob(16))), closed_at_ms INTEGER CHECK(closed_at_ms IS NULL OR closed_at_ms>=opened_at_ms), inputs_member_revisions_at_close INTEGER CHECK(inputs_member_revisions_at_close IS NULL OR inputs_member_revisions_at_close>=0), inputs_decided_count_at_close INTEGER CHECK(inputs_decided_count_at_close IS NULL OR inputs_decided_count_at_close>=0), UNIQUE(organization_id,team_id,kind,sequence), CHECK((state='OPEN')=(closed_at_ms IS NULL)), CHECK((state='RESOLVED')=(resolution IS NOT NULL)), CHECK((resolution IS NULL)=(resolve_request_id IS NULL)), CHECK((resolution IS NULL)=(inputs_member_revisions_at_close IS NULL) AND (resolution IS NULL)=(inputs_decided_count_at_close IS NULL)), FOREIGN KEY(organization_id,team_id) REFERENCES ops_org_team_settings(organization_id,team_id))"
);

governance_table!(
    TURN_SWEEPS_SQL,
    TURN_SWEEPS_IF_NOT_EXISTS_SQL,
    "ops_org_governance_turn_sweeps (turn_id BLOB PRIMARY KEY NOT NULL REFERENCES ops_org_governance_turns(turn_id) CHECK(length(turn_id)=16 AND turn_id!=zeroblob(16)), organization_id BLOB NOT NULL CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), swept_at_ms INTEGER NOT NULL CHECK(swept_at_ms>=0))"
);
governance_table!(
    SELECTION_VOID_CAUSES_SQL,
    SELECTION_VOID_CAUSES_IF_NOT_EXISTS_SQL,
    "ops_org_successor_selection_void_causes (selection_id BLOB PRIMARY KEY NOT NULL REFERENCES ops_org_successor_selections(selection_id) CHECK(length(selection_id)=16 AND selection_id!=zeroblob(16)), organization_id BLOB NOT NULL CHECK(length(organization_id)=16 AND organization_id!=zeroblob(16)), cause TEXT NOT NULL CHECK(length(cause) BETWEEN 1 AND 32 AND ltrim(cause,'ABCDEFGHIJKLMNOPQRSTUVWXYZ_')=''))"
);

governance_index!(
    OPEN_SELECTION_INDEX_SQL,
    OPEN_SELECTION_INDEX_IF_NOT_EXISTS_SQL,
    "UNIQUE INDEX",
    "ops_org_successor_selections_open_team_idx ON ops_org_successor_selections(organization_id,team_id) WHERE state='OPEN'"
);
governance_index!(
    TEAM_SELECTIONS_INDEX_SQL,
    TEAM_SELECTIONS_INDEX_IF_NOT_EXISTS_SQL,
    "INDEX",
    "ops_org_successor_selections_team_idx ON ops_org_successor_selections(organization_id,team_id,opened_at_ms)"
);
governance_index!(
    SELECTION_TURNS_INDEX_SQL,
    SELECTION_TURNS_INDEX_IF_NOT_EXISTS_SQL,
    "INDEX",
    "ops_org_governance_turns_selection_idx ON ops_org_governance_turns(selection_id,subject_kind,state)"
);
governance_index!(
    TURN_STATE_INDEX_SQL,
    TURN_STATE_INDEX_IF_NOT_EXISTS_SQL,
    "INDEX",
    "ops_org_governance_turns_state_idx ON ops_org_governance_turns(state,created_at_ms)"
);
governance_index!(
    OPEN_DECISION_INDEX_SQL,
    OPEN_DECISION_INDEX_IF_NOT_EXISTS_SQL,
    "UNIQUE INDEX",
    "ops_org_owner_decisions_open_team_idx ON ops_org_owner_decisions(organization_id,team_id) WHERE state='OPEN'"
);

/// A selection opens in its first phase against the current LEADERLESS
/// row as the next round of that leadership revision, never beside an OPEN
/// motion; after a recall (a RECALLED vote or the owner's REPLACE of a
/// recall review) it excludes exactly the removed incumbent. Its verifier is the
/// Orchestrator or the ACTIVE leader of another ACTIVE Team who is not a
/// JOINED member of this one.
const SELECTIONS_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_successor_selections_insert_guard BEFORE INSERT ON ops_org_successor_selections WHEN NEW.state!='OPEN' OR NEW.phase!='STATEMENTS' OR NEW.verification_started_at_ms IS NOT NULL OR NEW.round!=(SELECT COALESCE(MAX(x.round),0) FROM ops_org_successor_selections x WHERE x.organization_id=NEW.organization_id AND x.team_id=NEW.team_id AND x.leadership_revision_at_open=NEW.leadership_revision_at_open)+1 OR NOT EXISTS(SELECT 1 FROM ops_org_team_leadership l WHERE l.organization_id=NEW.organization_id AND l.team_id=NEW.team_id AND l.state='LEADERLESS' AND l.revision=NEW.leadership_revision_at_open AND l.basis=NEW.leadership_basis_at_open AND (l.basis='VACATED' OR EXISTS(SELECT 1 FROM ops_org_motions m WHERE m.motion_id=l.basis_ref AND m.kind='RECALL' AND m.incumbent_participation_id=NEW.excluded_participation_id) OR EXISTS(SELECT 1 FROM ops_org_recall_reviews r WHERE r.decision_id=l.basis_ref AND r.leader_participation_id=NEW.excluded_participation_id))) OR EXISTS(SELECT 1 FROM ops_org_motions om WHERE om.organization_id=NEW.organization_id AND om.team_id=NEW.team_id AND om.state='OPEN') OR NOT (EXISTS(SELECT 1 FROM ops_org_registry r WHERE r.organization_id=NEW.organization_id AND r.orchestrator_participation_id=NEW.verifier_participation_id) OR (EXISTS(SELECT 1 FROM ops_org_team_leadership ol JOIN ops_teams ot ON ot.workspace_id=ol.organization_id AND ot.team_id=ol.team_id WHERE ol.organization_id=NEW.organization_id AND ol.team_id!=NEW.team_id AND ol.state='ACTIVE' AND ol.leader_participation_id=NEW.verifier_participation_id AND ot.state='ACTIVE') AND NOT EXISTS(SELECT 1 FROM ops_team_members t WHERE t.workspace_id=NEW.organization_id AND t.team_id=NEW.team_id AND t.participation_id=NEW.verifier_participation_id AND t.state='JOINED'))) BEGIN SELECT RAISE(ABORT,'organization successor selection open'); END",
)
.as_str();
/// Frozen columns never move. An OPEN selection only advances to the next
/// phase once no statement turn is waiting; it closes once no turn is
/// waiting, a decided close after every member's standing is final, and a
/// SELECTED close for the member its snapshot selected.
const SELECTIONS_TRANSITION_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_successor_selections_transition BEFORE UPDATE ON ops_org_successor_selections WHEN OLD.state!='OPEN' OR NEW.selection_id!=OLD.selection_id OR NEW.organization_id!=OLD.organization_id OR NEW.team_id!=OLD.team_id OR NEW.round!=OLD.round OR NEW.leadership_revision_at_open!=OLD.leadership_revision_at_open OR NEW.leadership_basis_at_open!=OLD.leadership_basis_at_open OR NEW.excluded_participation_id IS NOT OLD.excluded_participation_id OR NEW.verifier_participation_id!=OLD.verifier_participation_id OR NEW.inputs_member_revisions!=OLD.inputs_member_revisions OR NEW.inputs_decided_count!=OLD.inputs_decided_count OR NEW.opened_at_ms!=OLD.opened_at_ms OR NEW.statements_deadline_ms!=OLD.statements_deadline_ms OR NEW.verification_deadline_ms!=OLD.verification_deadline_ms OR (OLD.verification_started_at_ms IS NOT NULL AND NEW.verification_started_at_ms IS NOT OLD.verification_started_at_ms) OR (NEW.state='OPEN' AND (OLD.phase!='STATEMENTS' OR NEW.phase!='VERIFICATION' OR NEW.verification_started_at_ms IS NULL OR EXISTS(SELECT 1 FROM ops_org_governance_turns g WHERE g.selection_id=OLD.selection_id AND g.state IN('PENDING','DISPATCHED')))) OR (NEW.state='CLOSED' AND (NEW.phase!=OLD.phase OR EXISTS(SELECT 1 FROM ops_org_governance_turns g WHERE g.selection_id=OLD.selection_id AND g.state IN('PENDING','DISPATCHED')) OR (NEW.outcome!='VOIDED' AND EXISTS(SELECT 1 FROM ops_org_successor_selection_members sm WHERE sm.selection_id=OLD.selection_id AND sm.standing IS NULL)) OR (NEW.outcome='SELECTED' AND NOT EXISTS(SELECT 1 FROM ops_org_successor_selection_members sm WHERE sm.selection_id=OLD.selection_id AND sm.participation_id=NEW.selected_participation_id AND sm.selected=1)))) BEGIN SELECT RAISE(ABORT,'organization successor selection transition'); END",
)
.as_str();
const SELECTIONS_IMMUTABLE_DELETE_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_successor_selections_immutable_delete BEFORE DELETE ON ops_org_successor_selections BEGIN SELECT RAISE(ABORT,'immutable organization successor selection'); END",
)
.as_str();

/// The qualification snapshot is written with its selection, before any
/// turn, for a JOINED member of the Team; only the recalled incumbent is
/// excluded.
const MEMBERS_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_successor_selection_members_insert_guard BEFORE INSERT ON ops_org_successor_selection_members WHEN NOT EXISTS(SELECT 1 FROM ops_org_successor_selections s JOIN ops_team_members t ON t.workspace_id=s.organization_id AND t.team_id=s.team_id WHERE s.selection_id=NEW.selection_id AND s.organization_id=NEW.organization_id AND s.state='OPEN' AND s.phase='STATEMENTS' AND t.participation_id=NEW.participation_id AND t.state='JOINED' AND t.joined_at_ms=NEW.joined_at_ms AND (NEW.excluded=1)=(NEW.participation_id IS s.excluded_participation_id)) OR EXISTS(SELECT 1 FROM ops_org_governance_turns g WHERE g.selection_id=NEW.selection_id) BEGIN SELECT RAISE(ABORT,'organization successor selection member'); END",
)
.as_str();
/// The final standing is written once, while the selection is still OPEN;
/// the qualification snapshot never moves.
const MEMBERS_TRANSITION_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_successor_selection_members_transition BEFORE UPDATE ON ops_org_successor_selection_members WHEN OLD.standing IS NOT NULL OR NEW.standing IS NULL OR NEW.selection_id!=OLD.selection_id OR NEW.participation_id!=OLD.participation_id OR NEW.organization_id!=OLD.organization_id OR NEW.joined_at_ms!=OLD.joined_at_ms OR NEW.excluded!=OLD.excluded OR NEW.accepted_count!=OLD.accepted_count OR NEW.high_difficulty_accepted_count!=OLD.high_difficulty_accepted_count OR NEW.accepted_weight!=OLD.accepted_weight OR NEW.assigned_weight!=OLD.assigned_weight OR NEW.disqualified_reason IS NOT OLD.disqualified_reason OR NOT EXISTS(SELECT 1 FROM ops_org_successor_selections s WHERE s.selection_id=OLD.selection_id AND s.state='OPEN') BEGIN SELECT RAISE(ABORT,'organization successor selection member'); END",
)
.as_str();
const MEMBERS_IMMUTABLE_DELETE_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_successor_selection_members_immutable_delete BEFORE DELETE ON ops_org_successor_selection_members BEGIN SELECT RAISE(ABORT,'immutable ops_org_successor_selection_members'); END",
)
.as_str();

/// A turn is planned PENDING with exactly the reference its subject kind
/// needs. Successor kinds name the selection, never a motion, in the phase
/// of an OPEN selection: a statement turn for a qualified member, a
/// verifier turn by the frozen verifier for a VALID statement whose turn
/// COMPLETED. Recall kinds name the motion as subject, never a selection,
/// in the phase of an OPEN agent-driven recall: an opinion turn for a
/// counted elector or an excluded member, a ballot turn for a counted
/// elector. Orchestrator kinds name neither a selection nor a motion, and
/// carry the Team their actor leads: opinion and ballot turns for the
/// frozen electorate of an OPEN vote in its phase, a statement turn for an
/// eligible, qualified member without a fixed role of an OPEN round, a
/// verifier turn by the round's verifier for a VALID statement whose turn
/// COMPLETED. The second attempt follows only a FAILED or LOST first one, or
/// for a ballot turn also a MALFORMED one.
const TURNS_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_governance_turns_insert_guard BEFORE INSERT ON ops_org_governance_turns WHEN NEW.state!='PENDING' OR NEW.release_count!=0 OR NEW.subject_kind NOT IN('SUCCESSOR_STATEMENT','SUCCESSOR_VERDICT','RECALL_OPINION','RECALL_BALLOT','ORCHESTRATOR_OPINION','ORCHESTRATOR_BALLOT','ORCHESTRATOR_STATEMENT','ORCHESTRATOR_VERDICT') OR NOT EXISTS(SELECT 1 FROM ops_workspace_participations p WHERE p.workspace_id=NEW.organization_id AND p.participation_id=NEW.actor_participation_id AND p.agent_profile_id=NEW.actor_profile_id) OR (NEW.subject_kind IN('SUCCESSOR_STATEMENT','SUCCESSOR_VERDICT') AND (NEW.selection_id IS NULL OR NEW.motion_id IS NOT NULL OR NOT EXISTS(SELECT 1 FROM ops_org_successor_selections s WHERE s.selection_id=NEW.selection_id AND s.organization_id=NEW.organization_id AND s.team_id=NEW.team_id AND s.state='OPEN' AND ((NEW.subject_kind='SUCCESSOR_STATEMENT' AND s.phase='STATEMENTS' AND EXISTS(SELECT 1 FROM ops_org_successor_selection_members sm WHERE sm.selection_id=s.selection_id AND sm.participation_id=NEW.actor_participation_id AND sm.disqualified_reason IS NULL)) OR (NEW.subject_kind='SUCCESSOR_VERDICT' AND s.phase='VERIFICATION' AND s.verifier_participation_id=NEW.actor_participation_id AND EXISTS(SELECT 1 FROM ops_org_successor_statements st JOIN ops_org_governance_turns sg ON sg.turn_id=st.turn_id WHERE st.turn_id=NEW.subject_id AND st.selection_id=s.selection_id AND st.state='VALID' AND sg.state='COMPLETED')))))) OR (NEW.subject_kind IN('RECALL_OPINION','RECALL_BALLOT') AND (NEW.selection_id IS NOT NULL OR NEW.motion_id IS NULL OR NEW.subject_id!=NEW.motion_id OR NOT EXISTS(SELECT 1 FROM ops_org_motions m JOIN ops_org_proceedings rp ON rp.motion_id=m.motion_id JOIN ops_org_motion_electorate e ON e.motion_id=m.motion_id WHERE m.motion_id=NEW.motion_id AND m.organization_id=NEW.organization_id AND m.team_id=NEW.team_id AND m.state='OPEN' AND e.participation_id=NEW.actor_participation_id AND ((NEW.subject_kind='RECALL_OPINION' AND rp.phase='OPINIONS' AND (e.eligibility IN('TENURE','FINALIZED_PERFORMANCE') OR EXISTS(SELECT 1 FROM ops_org_proceeding_exclusions x WHERE x.subject_id=m.motion_id AND x.participation_id=e.participation_id))) OR (NEW.subject_kind='RECALL_BALLOT' AND rp.phase='BALLOTS' AND e.eligibility IN('TENURE','FINALIZED_PERFORMANCE')))))) OR (NEW.subject_kind IN('ORCHESTRATOR_OPINION','ORCHESTRATOR_BALLOT') AND (NEW.selection_id IS NOT NULL OR NEW.motion_id IS NOT NULL OR NOT EXISTS(SELECT 1 FROM ops_org_orchestrator_motions om JOIN ops_org_proceedings op ON op.subject_id=om.motion_id JOIN ops_org_orchestrator_electorate oe ON oe.motion_id=om.motion_id WHERE om.motion_id=NEW.subject_id AND om.organization_id=NEW.organization_id AND om.state='OPEN' AND oe.participation_id=NEW.actor_participation_id AND oe.team_id=NEW.team_id AND ((NEW.subject_kind='ORCHESTRATOR_OPINION' AND op.phase='OPINIONS') OR (NEW.subject_kind='ORCHESTRATOR_BALLOT' AND op.phase='BALLOTS' AND oe.standing='COUNTED'))))) OR (NEW.subject_kind='ORCHESTRATOR_STATEMENT' AND (NEW.selection_id IS NOT NULL OR NEW.motion_id IS NOT NULL OR NOT EXISTS(SELECT 1 FROM ops_org_orchestrator_selections os JOIN ops_org_orchestrator_selection_members osm ON osm.selection_id=os.selection_id WHERE os.selection_id=NEW.subject_id AND os.organization_id=NEW.organization_id AND os.state='OPEN' AND os.phase='STATEMENTS' AND osm.participation_id=NEW.actor_participation_id AND osm.team_id=NEW.team_id AND osm.eligibility='ELIGIBLE' AND osm.disqualified_reason IS NULL AND osm.fixed_role IS NULL))) OR (NEW.subject_kind='ORCHESTRATOR_VERDICT' AND (NEW.selection_id IS NOT NULL OR NEW.motion_id IS NOT NULL OR NOT EXISTS(SELECT 1 FROM ops_org_orchestrator_statements ost JOIN ops_org_governance_turns osg ON osg.turn_id=ost.turn_id JOIN ops_org_orchestrator_selections os ON os.selection_id=ost.selection_id JOIN ops_org_orchestrator_selection_members osm ON osm.selection_id=os.selection_id AND osm.participation_id=os.verifier_participation_id WHERE ost.turn_id=NEW.subject_id AND os.organization_id=NEW.organization_id AND os.state='OPEN' AND os.phase='VERIFICATION' AND os.verifier_participation_id=NEW.actor_participation_id AND osm.team_id=NEW.team_id AND ost.state='VALID' AND osg.state='COMPLETED'))) OR (NEW.attempt=2 AND NOT EXISTS(SELECT 1 FROM ops_org_governance_turns f WHERE f.subject_kind=NEW.subject_kind AND f.subject_id=NEW.subject_id AND f.actor_participation_id=NEW.actor_participation_id AND f.attempt=1 AND (f.state IN('FAILED','LOST') OR (f.state='MALFORMED' AND NEW.subject_kind IN('RECALL_BALLOT','ORCHESTRATOR_BALLOT'))))) BEGIN SELECT RAISE(ABORT,'organization governance turn'); END",
)
.as_str();
/// Identity never moves. PENDING is dispatched (only in the phase of its
/// OPEN selection or recall), skipped or cancelled; DISPATCHED fails, is
/// lost, is cancelled, or completes only with its act recorded (a
/// successor turn's MALFORMED also needs its act; a recall turn's records
/// none), or
/// is released back to PENDING (same attempt, dispatch cleared) when its
/// run never started: only that move changes the release columns, and it
/// raises the count by one with a code.
const TURNS_TRANSITION_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_governance_turns_transition BEFORE UPDATE ON ops_org_governance_turns WHEN NEW.turn_id!=OLD.turn_id OR NEW.organization_id!=OLD.organization_id OR NEW.team_id!=OLD.team_id OR NEW.selection_id IS NOT OLD.selection_id OR NEW.motion_id IS NOT OLD.motion_id OR NEW.subject_kind!=OLD.subject_kind OR NEW.subject_id!=OLD.subject_id OR NEW.actor_participation_id!=OLD.actor_participation_id OR NEW.actor_profile_id!=OLD.actor_profile_id OR NEW.attempt!=OLD.attempt OR NEW.created_at_ms!=OLD.created_at_ms OR (NOT (OLD.state='DISPATCHED' AND NEW.state='PENDING') AND (NEW.release_count!=OLD.release_count OR NEW.last_release_code IS NOT OLD.last_release_code OR NEW.last_released_at_ms IS NOT OLD.last_released_at_ms)) OR (OLD.state='DISPATCHED' AND NEW.state='PENDING' AND (NEW.release_count!=OLD.release_count+1 OR NEW.last_release_code IS NULL OR NEW.last_released_at_ms IS NULL OR NEW.last_released_at_ms<OLD.dispatched_at_ms)) OR (NOT (OLD.state='PENDING' AND NEW.state='DISPATCHED') AND NOT (OLD.state='DISPATCHED' AND NEW.state='PENDING') AND (NEW.run_id IS NOT OLD.run_id OR NEW.token IS NOT OLD.token OR NEW.prompt_digest IS NOT OLD.prompt_digest OR NEW.profile_revision IS NOT OLD.profile_revision OR NEW.engine IS NOT OLD.engine OR NEW.model IS NOT OLD.model OR NEW.dispatched_at_ms IS NOT OLD.dispatched_at_ms)) OR NOT ((OLD.state='PENDING' AND NEW.state='DISPATCHED' AND (EXISTS(SELECT 1 FROM ops_org_successor_selections s WHERE s.selection_id=OLD.selection_id AND s.state='OPEN' AND s.phase=CASE OLD.subject_kind WHEN 'SUCCESSOR_STATEMENT' THEN 'STATEMENTS' ELSE 'VERIFICATION' END) OR EXISTS(SELECT 1 FROM ops_org_motions m JOIN ops_org_proceedings rp ON rp.motion_id=m.motion_id WHERE m.motion_id=OLD.motion_id AND m.state='OPEN' AND rp.phase=CASE OLD.subject_kind WHEN 'RECALL_OPINION' THEN 'OPINIONS' ELSE 'BALLOTS' END) OR EXISTS(SELECT 1 FROM ops_org_orchestrator_motions om JOIN ops_org_proceedings op ON op.subject_id=om.motion_id WHERE OLD.subject_kind IN('ORCHESTRATOR_OPINION','ORCHESTRATOR_BALLOT') AND om.motion_id=OLD.subject_id AND om.state='OPEN' AND op.phase=CASE OLD.subject_kind WHEN 'ORCHESTRATOR_OPINION' THEN 'OPINIONS' ELSE 'BALLOTS' END) OR EXISTS(SELECT 1 FROM ops_org_orchestrator_selections os WHERE os.state='OPEN' AND ((OLD.subject_kind='ORCHESTRATOR_STATEMENT' AND os.selection_id=OLD.subject_id AND os.phase='STATEMENTS') OR (OLD.subject_kind='ORCHESTRATOR_VERDICT' AND os.phase='VERIFICATION' AND os.selection_id=(SELECT ost.selection_id FROM ops_org_orchestrator_statements ost WHERE ost.turn_id=OLD.subject_id)))))) OR (OLD.state='PENDING' AND NEW.state IN('SKIPPED','CANCELLED')) OR (OLD.state='DISPATCHED' AND NEW.state='PENDING' AND (EXISTS(SELECT 1 FROM ops_org_successor_selections s WHERE s.selection_id=OLD.selection_id AND s.state='OPEN' AND s.phase=CASE OLD.subject_kind WHEN 'SUCCESSOR_STATEMENT' THEN 'STATEMENTS' ELSE 'VERIFICATION' END) OR EXISTS(SELECT 1 FROM ops_org_motions m JOIN ops_org_proceedings rp ON rp.motion_id=m.motion_id WHERE m.motion_id=OLD.motion_id AND m.state='OPEN' AND rp.phase=CASE OLD.subject_kind WHEN 'RECALL_OPINION' THEN 'OPINIONS' ELSE 'BALLOTS' END) OR EXISTS(SELECT 1 FROM ops_org_orchestrator_motions om JOIN ops_org_proceedings op ON op.subject_id=om.motion_id WHERE OLD.subject_kind IN('ORCHESTRATOR_OPINION','ORCHESTRATOR_BALLOT') AND om.motion_id=OLD.subject_id AND om.state='OPEN' AND op.phase=CASE OLD.subject_kind WHEN 'ORCHESTRATOR_OPINION' THEN 'OPINIONS' ELSE 'BALLOTS' END) OR EXISTS(SELECT 1 FROM ops_org_orchestrator_selections os WHERE os.state='OPEN' AND ((OLD.subject_kind='ORCHESTRATOR_STATEMENT' AND os.selection_id=OLD.subject_id AND os.phase='STATEMENTS') OR (OLD.subject_kind='ORCHESTRATOR_VERDICT' AND os.phase='VERIFICATION' AND os.selection_id=(SELECT ost.selection_id FROM ops_org_orchestrator_statements ost WHERE ost.turn_id=OLD.subject_id)))))) OR (OLD.state='DISPATCHED' AND NEW.state IN('FAILED','LOST','CANCELLED')) OR (OLD.state='DISPATCHED' AND NEW.state IN('COMPLETED','MALFORMED') AND ((OLD.subject_kind='SUCCESSOR_STATEMENT' AND EXISTS(SELECT 1 FROM ops_org_successor_statements st WHERE st.turn_id=OLD.turn_id)) OR (OLD.subject_kind='SUCCESSOR_VERDICT' AND (SELECT COUNT(*) FROM ops_org_successor_judgments j WHERE j.verdict_turn_id=OLD.turn_id)=4) OR (OLD.subject_kind='RECALL_OPINION' AND (NEW.state='MALFORMED' OR EXISTS(SELECT 1 FROM ops_org_proceeding_opinions o WHERE o.turn_id=OLD.turn_id))) OR (OLD.subject_kind='RECALL_BALLOT' AND (NEW.state='MALFORMED' OR EXISTS(SELECT 1 FROM ops_org_proceeding_ballot_acts a WHERE a.turn_id=OLD.turn_id))) OR (OLD.subject_kind='ORCHESTRATOR_STATEMENT' AND EXISTS(SELECT 1 FROM ops_org_orchestrator_statements ost WHERE ost.turn_id=OLD.turn_id)) OR (OLD.subject_kind='ORCHESTRATOR_VERDICT' AND (SELECT COUNT(*) FROM ops_org_orchestrator_judgments j WHERE j.verdict_turn_id=OLD.turn_id)=4) OR (OLD.subject_kind='ORCHESTRATOR_OPINION' AND (NEW.state='MALFORMED' OR EXISTS(SELECT 1 FROM ops_org_proceeding_opinions o WHERE o.turn_id=OLD.turn_id))) OR (OLD.subject_kind='ORCHESTRATOR_BALLOT' AND (NEW.state='MALFORMED' OR EXISTS(SELECT 1 FROM ops_org_proceeding_ballot_acts a WHERE a.turn_id=OLD.turn_id)))))) BEGIN SELECT RAISE(ABORT,'organization governance turn transition'); END",
)
.as_str();
const TURNS_IMMUTABLE_DELETE_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_governance_turns_immutable_delete BEFORE DELETE ON ops_org_governance_turns BEGIN SELECT RAISE(ABORT,'immutable ops_org_governance_turns'); END",
)
.as_str();

/// A statement is the act of the DISPATCHED statement turn of its member
/// in the statements phase of an OPEN selection, before its deadline.
const STATEMENTS_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_successor_statements_insert_guard BEFORE INSERT ON ops_org_successor_statements WHEN NOT EXISTS(SELECT 1 FROM ops_org_governance_turns g JOIN ops_org_successor_selections s ON s.selection_id=g.selection_id WHERE g.turn_id=NEW.turn_id AND g.state='DISPATCHED' AND g.subject_kind='SUCCESSOR_STATEMENT' AND g.subject_id=NEW.selection_id AND g.actor_participation_id=NEW.participation_id AND s.organization_id=NEW.organization_id AND s.state='OPEN' AND s.phase='STATEMENTS' AND NEW.recorded_at_ms<s.statements_deadline_ms) BEGIN SELECT RAISE(ABORT,'organization successor statement'); END",
)
.as_str();
/// A judgment is the act of the DISPATCHED verifier turn on a VALID
/// statement whose turn COMPLETED, in the verification phase of an OPEN
/// selection, before its deadline.
const JUDGMENTS_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_successor_judgments_insert_guard BEFORE INSERT ON ops_org_successor_judgments WHEN NOT EXISTS(SELECT 1 FROM ops_org_governance_turns g JOIN ops_org_successor_selections s ON s.selection_id=g.selection_id JOIN ops_org_successor_statements st ON st.turn_id=g.subject_id JOIN ops_org_governance_turns sg ON sg.turn_id=st.turn_id WHERE g.turn_id=NEW.verdict_turn_id AND g.state='DISPATCHED' AND g.subject_kind='SUCCESSOR_VERDICT' AND g.subject_id=NEW.statement_turn_id AND g.actor_participation_id=NEW.verifier_participation_id AND s.selection_id=NEW.selection_id AND s.organization_id=NEW.organization_id AND s.state='OPEN' AND s.phase='VERIFICATION' AND st.selection_id=s.selection_id AND st.state='VALID' AND sg.state='COMPLETED' AND NEW.recorded_at_ms<s.verification_deadline_ms) BEGIN SELECT RAISE(ABORT,'organization successor judgment'); END",
)
.as_str();

/// An owner decision of a known kind opens against the current leadership
/// row: a `RECALL_REVIEW` against the `ACTIVE` one, any other kind against
/// the `LEADERLESS` one; exactly a stalled selection decision names a
/// `NOT_SELECTED` round of that revision. Kinds are listed here, not in a
/// table check, so a later kind is a trigger upgrade.
const OWNER_DECISIONS_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_owner_decisions_insert_guard BEFORE INSERT ON ops_org_owner_decisions WHEN NEW.state!='OPEN' OR NEW.kind NOT IN('SUCCESSOR_SELECTION_STALLED','VERIFIER_UNAVAILABLE','RECALL_REVIEW') OR (NEW.kind='SUCCESSOR_SELECTION_STALLED')!=(NEW.opening_selection_id IS NOT NULL) OR NEW.sequence!=(SELECT COALESCE(MAX(x.sequence),0) FROM ops_org_owner_decisions x WHERE x.organization_id=NEW.organization_id AND x.team_id=NEW.team_id AND x.kind=NEW.kind)+1 OR NOT EXISTS(SELECT 1 FROM ops_org_team_leadership l WHERE l.organization_id=NEW.organization_id AND l.team_id=NEW.team_id AND l.state=CASE WHEN NEW.kind='RECALL_REVIEW' THEN 'ACTIVE' ELSE 'LEADERLESS' END AND l.revision=NEW.leadership_revision_at_open) OR (NEW.opening_selection_id IS NOT NULL AND NOT EXISTS(SELECT 1 FROM ops_org_successor_selections s WHERE s.selection_id=NEW.opening_selection_id AND s.organization_id=NEW.organization_id AND s.team_id=NEW.team_id AND s.outcome='NOT_SELECTED' AND s.leadership_revision_at_open=NEW.leadership_revision_at_open)) BEGIN SELECT RAISE(ABORT,'organization owner decision open'); END",
)
.as_str();
/// An OPEN decision is resolved, with a resolution its kind allows, or
/// superseded, once; nothing else moves.
const OWNER_DECISIONS_TRANSITION_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_owner_decisions_transition BEFORE UPDATE ON ops_org_owner_decisions WHEN OLD.state!='OPEN' OR NEW.state NOT IN('RESOLVED','SUPERSEDED') OR NEW.decision_id!=OLD.decision_id OR NEW.organization_id!=OLD.organization_id OR NEW.team_id!=OLD.team_id OR NEW.kind!=OLD.kind OR NEW.sequence!=OLD.sequence OR NEW.leadership_revision_at_open!=OLD.leadership_revision_at_open OR NEW.opening_selection_id IS NOT OLD.opening_selection_id OR NEW.opened_at_ms!=OLD.opened_at_ms OR (NEW.state='RESOLVED' AND NOT ((NEW.kind='SUCCESSOR_SELECTION_STALLED' AND NEW.resolution IN('RETRY','KEEP_ORCHESTRATOR')) OR (NEW.kind='VERIFIER_UNAVAILABLE' AND NEW.resolution IN('REINSTATE_VERIFIER','KEEP_ORCHESTRATOR')) OR (NEW.kind='RECALL_REVIEW' AND NEW.resolution IN('KEEP','REPLACE')))) BEGIN SELECT RAISE(ABORT,'organization owner decision transition'); END",
)
.as_str();
const OWNER_DECISIONS_IMMUTABLE_DELETE_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_owner_decisions_immutable_delete BEFORE DELETE ON ops_org_owner_decisions BEGIN SELECT RAISE(ABORT,'immutable ops_org_owner_decisions'); END",
)
.as_str();

/// A boot sweep is recorded for exactly the DISPATCHED turns it is about
/// to mark LOST, so a restart is never read as the actor's non-answer.
const TURN_SWEEPS_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_governance_turn_sweeps_insert_guard BEFORE INSERT ON ops_org_governance_turn_sweeps WHEN NOT EXISTS(SELECT 1 FROM ops_org_governance_turns g WHERE g.turn_id=NEW.turn_id AND g.organization_id=NEW.organization_id AND g.state='DISPATCHED' AND g.dispatched_at_ms<=NEW.swept_at_ms) BEGIN SELECT RAISE(ABORT,'organization governance turn sweep'); END",
)
.as_str();
/// The real cause of a selection the deployed column can only call
/// `LEADERSHIP_CHANGED`: `TEAM_TOO_SMALL` when the Team fell below the
/// leader line, written with the VOIDED close of a selection of the
/// unchanged leadership revision.
const SELECTION_VOID_CAUSES_INSERT_GUARD_SQL: &str = StaticSql::ddl(
    "CREATE TRIGGER ops_org_successor_selection_void_causes_insert_guard BEFORE INSERT ON ops_org_successor_selection_void_causes WHEN NEW.cause NOT IN('TEAM_TOO_SMALL') OR NOT EXISTS(SELECT 1 FROM ops_org_successor_selections s JOIN ops_org_team_leadership l ON l.organization_id=s.organization_id AND l.team_id=s.team_id WHERE s.selection_id=NEW.selection_id AND s.organization_id=NEW.organization_id AND s.state='CLOSED' AND s.outcome='VOIDED' AND s.void_reason='LEADERSHIP_CHANGED' AND l.revision=s.leadership_revision_at_open) BEGIN SELECT RAISE(ABORT,'organization successor selection void cause'); END",
)
.as_str();

immutable_triggers!(
    TURN_SWEEPS_IMMUTABLE_UPDATE_SQL,
    TURN_SWEEPS_IMMUTABLE_DELETE_SQL,
    "ops_org_governance_turn_sweeps"
);
immutable_triggers!(
    SELECTION_VOID_CAUSES_IMMUTABLE_UPDATE_SQL,
    SELECTION_VOID_CAUSES_IMMUTABLE_DELETE_SQL,
    "ops_org_successor_selection_void_causes"
);
immutable_triggers!(
    STATEMENTS_IMMUTABLE_UPDATE_SQL,
    STATEMENTS_IMMUTABLE_DELETE_SQL,
    "ops_org_successor_statements"
);
immutable_triggers!(
    JUDGMENTS_IMMUTABLE_UPDATE_SQL,
    JUDGMENTS_IMMUTABLE_DELETE_SQL,
    "ops_org_successor_judgments"
);

/// Tables in foreign-key order.
pub(in crate::organization::governance) const TABLES: &[(&str, &str, &str)] = &[
    ("table", "ops_org_successor_selections", SELECTIONS_SQL),
    ("table", "ops_org_successor_selection_members", MEMBERS_SQL),
    ("table", "ops_org_governance_turns", TURNS_SQL),
    ("table", "ops_org_successor_statements", STATEMENTS_SQL),
    ("table", "ops_org_successor_judgments", JUDGMENTS_SQL),
    ("table", "ops_org_owner_decisions", OWNER_DECISIONS_SQL),
    ("table", "ops_org_governance_turn_sweeps", TURN_SWEEPS_SQL),
    (
        "table",
        "ops_org_successor_selection_void_causes",
        SELECTION_VOID_CAUSES_SQL,
    ),
];

pub(in crate::organization::governance) const INDEXES: &[(&str, &str, &str)] = &[
    (
        "index",
        "ops_org_successor_selections_open_team_idx",
        OPEN_SELECTION_INDEX_SQL,
    ),
    (
        "index",
        "ops_org_successor_selections_team_idx",
        TEAM_SELECTIONS_INDEX_SQL,
    ),
    (
        "index",
        "ops_org_governance_turns_selection_idx",
        SELECTION_TURNS_INDEX_SQL,
    ),
    (
        "index",
        "ops_org_governance_turns_state_idx",
        TURN_STATE_INDEX_SQL,
    ),
    (
        "index",
        "ops_org_owner_decisions_open_team_idx",
        OPEN_DECISION_INDEX_SQL,
    ),
];

pub(in crate::organization::governance) const TRIGGERS: &[(&str, &str, &str)] = &[
    (
        "trigger",
        "ops_org_successor_selections_insert_guard",
        SELECTIONS_INSERT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_successor_selections_transition",
        SELECTIONS_TRANSITION_SQL,
    ),
    (
        "trigger",
        "ops_org_successor_selections_immutable_delete",
        SELECTIONS_IMMUTABLE_DELETE_SQL,
    ),
    (
        "trigger",
        "ops_org_successor_selection_members_insert_guard",
        MEMBERS_INSERT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_successor_selection_members_transition",
        MEMBERS_TRANSITION_SQL,
    ),
    (
        "trigger",
        "ops_org_successor_selection_members_immutable_delete",
        MEMBERS_IMMUTABLE_DELETE_SQL,
    ),
    (
        "trigger",
        "ops_org_governance_turns_insert_guard",
        TURNS_INSERT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_governance_turns_transition",
        TURNS_TRANSITION_SQL,
    ),
    (
        "trigger",
        "ops_org_governance_turns_immutable_delete",
        TURNS_IMMUTABLE_DELETE_SQL,
    ),
    (
        "trigger",
        "ops_org_successor_statements_insert_guard",
        STATEMENTS_INSERT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_successor_statements_immutable_update",
        STATEMENTS_IMMUTABLE_UPDATE_SQL,
    ),
    (
        "trigger",
        "ops_org_successor_statements_immutable_delete",
        STATEMENTS_IMMUTABLE_DELETE_SQL,
    ),
    (
        "trigger",
        "ops_org_successor_judgments_insert_guard",
        JUDGMENTS_INSERT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_successor_judgments_immutable_update",
        JUDGMENTS_IMMUTABLE_UPDATE_SQL,
    ),
    (
        "trigger",
        "ops_org_successor_judgments_immutable_delete",
        JUDGMENTS_IMMUTABLE_DELETE_SQL,
    ),
    (
        "trigger",
        "ops_org_owner_decisions_insert_guard",
        OWNER_DECISIONS_INSERT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_owner_decisions_transition",
        OWNER_DECISIONS_TRANSITION_SQL,
    ),
    (
        "trigger",
        "ops_org_owner_decisions_immutable_delete",
        OWNER_DECISIONS_IMMUTABLE_DELETE_SQL,
    ),
    (
        "trigger",
        "ops_org_governance_turn_sweeps_insert_guard",
        TURN_SWEEPS_INSERT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_governance_turn_sweeps_immutable_update",
        TURN_SWEEPS_IMMUTABLE_UPDATE_SQL,
    ),
    (
        "trigger",
        "ops_org_governance_turn_sweeps_immutable_delete",
        TURN_SWEEPS_IMMUTABLE_DELETE_SQL,
    ),
    (
        "trigger",
        "ops_org_successor_selection_void_causes_insert_guard",
        SELECTION_VOID_CAUSES_INSERT_GUARD_SQL,
    ),
    (
        "trigger",
        "ops_org_successor_selection_void_causes_immutable_update",
        SELECTION_VOID_CAUSES_IMMUTABLE_UPDATE_SQL,
    ),
    (
        "trigger",
        "ops_org_successor_selection_void_causes_immutable_delete",
        SELECTION_VOID_CAUSES_IMMUTABLE_DELETE_SQL,
    ),
];

/// Tables and indexes `IF NOT EXISTS`, for existing catalogs.
pub(in crate::organization::governance) const SIDECAR: &[&str] = &[
    SELECTIONS_IF_NOT_EXISTS_SQL,
    MEMBERS_IF_NOT_EXISTS_SQL,
    TURNS_IF_NOT_EXISTS_SQL,
    STATEMENTS_IF_NOT_EXISTS_SQL,
    JUDGMENTS_IF_NOT_EXISTS_SQL,
    OWNER_DECISIONS_IF_NOT_EXISTS_SQL,
    TURN_SWEEPS_IF_NOT_EXISTS_SQL,
    SELECTION_VOID_CAUSES_IF_NOT_EXISTS_SQL,
    OPEN_SELECTION_INDEX_IF_NOT_EXISTS_SQL,
    TEAM_SELECTIONS_INDEX_IF_NOT_EXISTS_SQL,
    SELECTION_TURNS_INDEX_IF_NOT_EXISTS_SQL,
    TURN_STATE_INDEX_IF_NOT_EXISTS_SQL,
    OPEN_DECISION_INDEX_IF_NOT_EXISTS_SQL,
];
