//! Run-level acceptance criteria, the append-only Verifier observation ledger, and the
//! settlement gate that refuses `SETTLED` while any declared criterion is not observed as met.
//!
//! Criteria are declared once per run (from the launch request or, when the request declared
//! none, from the Coordinator). Observations are only ever appended; the latest combined state
//! of a criterion is derived from the observations of its most recent acceptance pass, so the
//! ledger, the inspection projection, and the settlement gate share one rule.

use std::collections::{BTreeMap, BTreeSet};

use forge_domain::WorkspaceId;
use uuid::Uuid;

use super::codecs::{require_member_by_id, require_run_by_id};
use super::sql::{
    INSERT_DAG_RUN_ACCEPTANCE_CRITERION_SQL, INSERT_DAG_RUN_CRITERION_OBSERVATION_SQL,
    SELECT_DAG_RUN_ACCEPTANCE_CRITERIA_SQL, SELECT_DAG_RUN_CRITERION_OBSERVATIONS_SQL,
    SELECT_NEXT_CRITERION_OBSERVATION_SEQ_SQL,
};
use super::types::{DagRunRecord, DagRunRoleKind};
use super::{
    DagRunError, check_timestamp_non_negative, map_sqlite_conflict, validate_non_nil_uuid,
    validate_workspace_id,
};
use crate::pg_db::{Connection, TransactionBehavior, params};
use crate::{OperationsCatalog, OperationsError, wire};

/// Maximum acceptance criteria declared on one DAG run.
pub const MAX_DAG_RUN_ACCEPTANCE_CRITERIA: usize = 12;
/// Maximum ASCII length of an acceptance criterion id.
pub const MAX_ACCEPTANCE_CRITERION_ID_BYTES: usize = 32;
/// Maximum characters of an acceptance criterion text (after trimming).
pub const MAX_ACCEPTANCE_CRITERION_TEXT_CHARS: usize = 400;
/// Maximum UTF-8 bytes persisted as the evidence of one criterion observation.
pub const MAX_CRITERION_EVIDENCE_BYTES: usize = 512;
/// Exact length of a server-generated acceptance pass attempt token (lowercase hex).
pub const ACCEPTANCE_ATTEMPT_TOKEN_LEN: usize = 6;
/// Upper bound on persisted observations per run; replan and re-ask budgets keep real runs far
/// below it, so reaching it indicates a runaway loop and fails closed. Reaching it is terminal
/// for the run's acceptance: no further pass can be recorded, so the driver holds the run for
/// human review and no new all-`MET` pass can unblock settlement.
const MAX_CRITERION_OBSERVATIONS_PER_RUN: usize = 4_096;

/// Validation failure for a declared acceptance criterion list.
#[derive(Debug, Clone, Copy, PartialEq, Eq, thiserror::Error)]
pub enum AcceptanceCriterionError {
    #[error("acceptance criterion id must match ^[a-z0-9][a-z0-9-]{{0,31}}$")]
    InvalidId,
    #[error("acceptance criterion text must be a single line of 1..=400 characters")]
    InvalidText,
    #[error("acceptance criterion ids must be unique")]
    DuplicateId,
    #[error("at most 12 acceptance criteria may be declared")]
    TooMany,
}

/// Returns `true` when `raw` matches `^[a-z0-9][a-z0-9-]{0,31}$`.
#[must_use]
pub fn is_valid_acceptance_criterion_id(raw: &str) -> bool {
    let bytes = raw.as_bytes();
    let Some((&first, rest)) = bytes.split_first() else {
        return false;
    };
    bytes.len() <= MAX_ACCEPTANCE_CRITERION_ID_BYTES
        && (first.is_ascii_lowercase() || first.is_ascii_digit())
        && rest
            .iter()
            .all(|&byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || byte == b'-')
}

/// One validated run-level acceptance criterion (`id` + single-line trimmed `text`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DagRunAcceptanceCriterion {
    id: String,
    text: String,
}

impl DagRunAcceptanceCriterion {
    /// Validate one criterion. The text is trimmed before its bounds are checked.
    ///
    /// # Errors
    /// Rejects ids outside `^[a-z0-9][a-z0-9-]{0,31}$` and texts that are empty, longer than
    /// 400 characters, or span more than one line.
    pub fn try_new(id: &str, text: &str) -> Result<Self, AcceptanceCriterionError> {
        if !is_valid_acceptance_criterion_id(id) {
            return Err(AcceptanceCriterionError::InvalidId);
        }
        let trimmed = text.trim();
        let chars = trimmed.chars().count();
        if chars == 0
            || chars > MAX_ACCEPTANCE_CRITERION_TEXT_CHARS
            || trimmed.contains(['\n', '\r', '\0'])
        {
            return Err(AcceptanceCriterionError::InvalidText);
        }
        Ok(Self {
            id: id.to_owned(),
            text: trimmed.to_owned(),
        })
    }

    #[must_use]
    pub fn id(&self) -> &str {
        &self.id
    }

    #[must_use]
    pub fn text(&self) -> &str {
        &self.text
    }
}

/// Validate list-level invariants: at most 12 criteria with unique ids.
///
/// # Errors
/// Rejects oversized lists and duplicate ids.
pub fn validate_acceptance_criteria_list(
    criteria: &[DagRunAcceptanceCriterion],
) -> Result<(), AcceptanceCriterionError> {
    if criteria.len() > MAX_DAG_RUN_ACCEPTANCE_CRITERIA {
        return Err(AcceptanceCriterionError::TooMany);
    }
    let mut seen = BTreeSet::new();
    if criteria.iter().all(|criterion| seen.insert(criterion.id())) {
        Ok(())
    } else {
        Err(AcceptanceCriterionError::DuplicateId)
    }
}

/// Origin of a run's acceptance criteria.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum DagRunAcceptanceCriterionSource {
    Request,
    Coordinator,
}

impl DagRunAcceptanceCriterionSource {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Request => "REQUEST",
            Self::Coordinator => "COORDINATOR",
        }
    }

    fn parse(raw: &str) -> Result<Self, OperationsError> {
        match raw {
            "REQUEST" => Ok(Self::Request),
            "COORDINATOR" => Ok(Self::Coordinator),
            _ => Err(OperationsError::Corrupt(
                "dag_run acceptance criterion source",
            )),
        }
    }
}

/// Status of one criterion as reported by one Verifier, or combined across Verifiers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum DagRunCriterionStatus {
    Met,
    Unmet,
    Unobserved,
}

impl DagRunCriterionStatus {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Met => "MET",
            Self::Unmet => "UNMET",
            Self::Unobserved => "UNOBSERVED",
        }
    }

    fn parse(raw: &str) -> Result<Self, OperationsError> {
        match raw {
            "MET" => Ok(Self::Met),
            "UNMET" => Ok(Self::Unmet),
            "UNOBSERVED" => Ok(Self::Unobserved),
            _ => Err(OperationsError::Corrupt("dag_run criterion status")),
        }
    }
}

/// Combine per-Verifier statuses for one criterion within one acceptance pass:
/// `UNMET` if any Verifier says unmet; `MET` iff at least `required_quorum` (minimum 1)
/// Verifiers say met; otherwise `UNOBSERVED`.
#[must_use]
pub fn combine_criterion_statuses<I>(statuses: I, required_quorum: u32) -> DagRunCriterionStatus
where
    I: IntoIterator<Item = DagRunCriterionStatus>,
{
    let mut met = 0_u32;
    for status in statuses {
        match status {
            DagRunCriterionStatus::Unmet => return DagRunCriterionStatus::Unmet,
            DagRunCriterionStatus::Met => met = met.saturating_add(1),
            DagRunCriterionStatus::Unobserved => {}
        }
    }
    if met >= required_quorum.max(1) {
        DagRunCriterionStatus::Met
    } else {
        DagRunCriterionStatus::Unobserved
    }
}

/// Trim `raw` and truncate it to [`MAX_CRITERION_EVIDENCE_BYTES`] on a char boundary.
#[must_use]
pub fn bound_criterion_evidence(raw: &str) -> String {
    let trimmed = raw.trim();
    let mut end = trimmed.len().min(MAX_CRITERION_EVIDENCE_BYTES);
    while !trimmed.is_char_boundary(end) {
        end -= 1;
    }
    trimmed[..end].trim_end().to_owned()
}

/// Durable acceptance criterion row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DagRunAcceptanceCriterionRecord {
    criterion_id: String,
    ordinal: u32,
    text: String,
    source: DagRunAcceptanceCriterionSource,
    declared_at_ms: i64,
}

impl DagRunAcceptanceCriterionRecord {
    #[must_use]
    pub fn criterion_id(&self) -> &str {
        &self.criterion_id
    }

    #[must_use]
    pub const fn ordinal(&self) -> u32 {
        self.ordinal
    }

    #[must_use]
    pub fn text(&self) -> &str {
        &self.text
    }

    #[must_use]
    pub const fn source(&self) -> DagRunAcceptanceCriterionSource {
        self.source
    }

    #[must_use]
    pub const fn declared_at_ms(&self) -> i64 {
        self.declared_at_ms
    }
}

/// Command declaring a run's acceptance criteria. Applies only when the run has none yet.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DeclareDagRunAcceptanceCriteriaCommand {
    pub workspace_id: WorkspaceId,
    pub dag_run_id: Uuid,
    pub source: DagRunAcceptanceCriterionSource,
    pub criteria: Vec<DagRunAcceptanceCriterion>,
    pub declared_at_ms: i64,
}

/// Outcome of a declaration: the run's effective criteria and whether this command set them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DagRunAcceptanceDeclaration {
    criteria: Vec<DagRunAcceptanceCriterionRecord>,
    applied: bool,
}

impl DagRunAcceptanceDeclaration {
    #[must_use]
    pub fn criteria(&self) -> &[DagRunAcceptanceCriterionRecord] {
        &self.criteria
    }

    #[must_use]
    pub const fn applied(&self) -> bool {
        self.applied
    }
}

/// One Verifier's observation of one criterion in one acceptance pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DagRunCriterionObservationInput {
    pub criterion_id: String,
    pub verifier_member_id: Uuid,
    pub status: DagRunCriterionStatus,
    pub evidence: String,
}

/// Command appending all observations of one acceptance pass under its attempt token.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RecordDagRunCriterionObservationsCommand {
    pub workspace_id: WorkspaceId,
    pub dag_run_id: Uuid,
    pub attempt_token: String,
    pub observations: Vec<DagRunCriterionObservationInput>,
    pub recorded_at_ms: i64,
}

/// Durable, append-only criterion observation row.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DagRunCriterionObservationRecord {
    criterion_id: String,
    observation_seq: u64,
    verifier_member_id: Uuid,
    attempt_token: String,
    status: DagRunCriterionStatus,
    evidence: String,
    recorded_at_ms: i64,
}

impl DagRunCriterionObservationRecord {
    #[must_use]
    pub fn criterion_id(&self) -> &str {
        &self.criterion_id
    }

    #[must_use]
    pub const fn observation_seq(&self) -> u64 {
        self.observation_seq
    }

    #[must_use]
    pub const fn verifier_member_id(&self) -> Uuid {
        self.verifier_member_id
    }

    #[must_use]
    pub fn attempt_token(&self) -> &str {
        &self.attempt_token
    }

    #[must_use]
    pub const fn status(&self) -> DagRunCriterionStatus {
        self.status
    }

    #[must_use]
    pub fn evidence(&self) -> &str {
        &self.evidence
    }

    #[must_use]
    pub const fn recorded_at_ms(&self) -> i64 {
        self.recorded_at_ms
    }
}

/// Latest combined verdict of one criterion, derived from its most recent acceptance pass.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DagRunCriterionVerdict {
    status: DagRunCriterionStatus,
    evidence: Option<String>,
    attempt_token: String,
}

impl DagRunCriterionVerdict {
    #[must_use]
    pub const fn status(&self) -> DagRunCriterionStatus {
        self.status
    }

    #[must_use]
    pub fn evidence(&self) -> Option<&str> {
        self.evidence.as_deref()
    }

    #[must_use]
    pub fn attempt_token(&self) -> &str {
        &self.attempt_token
    }
}

/// One criterion with its latest combined verdict (`None` while no observation exists).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DagRunAcceptanceCriterionState {
    criterion: DagRunAcceptanceCriterionRecord,
    latest: Option<DagRunCriterionVerdict>,
}

impl DagRunAcceptanceCriterionState {
    #[must_use]
    pub const fn criterion(&self) -> &DagRunAcceptanceCriterionRecord {
        &self.criterion
    }

    #[must_use]
    pub const fn latest(&self) -> Option<&DagRunCriterionVerdict> {
        self.latest.as_ref()
    }
}

impl OperationsCatalog {
    /// Declare a run's acceptance criteria. When the run already has criteria the existing set
    /// is returned unchanged with `applied == false`, so a later Coordinator declaration never
    /// overrides request criteria and a repeated declaration is idempotent.
    ///
    /// # Errors
    /// Rejects invalid lists, terminal or unknown runs, and storage failures.
    pub fn declare_dag_run_acceptance_criteria(
        &mut self,
        command: &DeclareDagRunAcceptanceCriteriaCommand,
    ) -> Result<DagRunAcceptanceDeclaration, DagRunError> {
        validate_workspace_id(command.workspace_id)?;
        validate_non_nil_uuid(command.dag_run_id, "dag_run_id")?;
        check_timestamp_non_negative(command.declared_at_ms, "dag_run criteria declared_at_ms")?;
        validate_acceptance_criteria_list(&command.criteria)
            .map_err(|_| OperationsError::Bounds("dag_run acceptance criteria"))?;

        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(OperationsError::from)?;
        let run = require_run_by_id(&tx, command.workspace_id, command.dag_run_id)?;
        let existing = load_acceptance_criteria(&tx, run.dag_run_id)?;
        if !existing.is_empty() || command.criteria.is_empty() {
            tx.commit().map_err(OperationsError::from)?;
            return Ok(DagRunAcceptanceDeclaration {
                criteria: existing,
                applied: false,
            });
        }
        if run.state.is_terminal() {
            return Err(DagRunError::InvalidStateTransition(
                "cannot declare acceptance criteria on a terminal DAG run",
            ));
        }
        for (ordinal, criterion) in command.criteria.iter().enumerate() {
            let ordinal = i64::try_from(ordinal)
                .map_err(|_| OperationsError::Bounds("dag_run acceptance criterion ordinal"))?;
            tx.execute(
                INSERT_DAG_RUN_ACCEPTANCE_CRITERION_SQL,
                params![
                    run.dag_run_id.as_bytes(),
                    criterion.id(),
                    ordinal,
                    criterion.text(),
                    command.source.as_str(),
                    command.declared_at_ms,
                ],
            )
            .map_err(|err| map_sqlite_conflict(err, "dag_run acceptance criterion insert"))?;
        }
        let stored = load_acceptance_criteria(&tx, run.dag_run_id)?;
        tx.commit().map_err(OperationsError::from)?;
        Ok(DagRunAcceptanceDeclaration {
            criteria: stored,
            applied: true,
        })
    }

    /// List a run's acceptance criteria in declaration order.
    ///
    /// # Errors
    /// Rejects unknown runs or corrupt rows.
    pub fn list_dag_run_acceptance_criteria(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
    ) -> Result<Vec<DagRunAcceptanceCriterionRecord>, DagRunError> {
        validate_workspace_id(workspace_id)?;
        validate_non_nil_uuid(dag_run_id, "dag_run_id")?;
        let tx = self
            .connection
            .unchecked_transaction()
            .map_err(OperationsError::from)?;
        let run = require_run_by_id(&tx, workspace_id, dag_run_id)?;
        let criteria = load_acceptance_criteria(&tx, run.dag_run_id)?;
        crate::catalog::commit_read(tx, self.destination)?;
        Ok(criteria)
    }

    /// Append every observation of one acceptance pass under a single attempt token.
    ///
    /// # Errors
    /// Rejects malformed tokens, unknown criteria, non-Verifier observers, terminal runs,
    /// oversized evidence, ledger overflow, and storage failures.
    pub fn record_dag_run_criterion_observations(
        &mut self,
        command: &RecordDagRunCriterionObservationsCommand,
    ) -> Result<Vec<DagRunCriterionObservationRecord>, DagRunError> {
        validate_workspace_id(command.workspace_id)?;
        validate_non_nil_uuid(command.dag_run_id, "dag_run_id")?;
        check_timestamp_non_negative(command.recorded_at_ms, "dag_run observation recorded_at_ms")?;
        if !is_valid_attempt_token(&command.attempt_token) {
            return Err(OperationsError::Bounds("dag_run acceptance attempt token").into());
        }
        if command.observations.is_empty() {
            return Err(OperationsError::Bounds("dag_run criterion observations").into());
        }

        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(OperationsError::from)?;
        let run = require_run_by_id(&tx, command.workspace_id, command.dag_run_id)?;
        if run.state.is_terminal() {
            return Err(DagRunError::InvalidStateTransition(
                "cannot record acceptance observations on a terminal DAG run",
            ));
        }
        let declared: BTreeSet<String> = load_acceptance_criteria(&tx, run.dag_run_id)?
            .into_iter()
            .map(|criterion| criterion.criterion_id)
            .collect();
        let mut verified_observers = BTreeSet::new();
        for observation in &command.observations {
            if !declared.contains(&observation.criterion_id) {
                return Err(DagRunError::NotFound("dag_run acceptance criterion"));
            }
            if observation.evidence.len() > MAX_CRITERION_EVIDENCE_BYTES
                || observation.evidence.contains('\0')
            {
                return Err(OperationsError::Bounds("dag_run criterion evidence").into());
            }
            if verified_observers.insert(observation.verifier_member_id) {
                let member =
                    require_member_by_id(&tx, run.dag_run_id, observation.verifier_member_id)?;
                if member.role_kind() != DagRunRoleKind::Verifier {
                    return Err(DagRunError::SybilLineageViolation {
                        reason: "only Verifier members may observe acceptance criteria",
                    });
                }
            }
        }

        let current_seq: i64 = tx
            .query_row(
                SELECT_NEXT_CRITERION_OBSERVATION_SEQ_SQL,
                params![run.dag_run_id.as_bytes()],
                |row| row.get(0),
            )
            .map_err(OperationsError::from)?;
        let current_seq = u64::try_from(current_seq)
            .map_err(|_| OperationsError::Corrupt("dag_run observation seq"))?;
        let projected = usize::try_from(current_seq)
            .unwrap_or(usize::MAX)
            .saturating_add(command.observations.len());
        if projected > MAX_CRITERION_OBSERVATIONS_PER_RUN {
            return Err(OperationsError::Bounds("dag_run criterion observation ledger").into());
        }

        let mut inserted = Vec::with_capacity(command.observations.len());
        for (offset, observation) in command.observations.iter().enumerate() {
            let seq = current_seq
                .saturating_add(u64::try_from(offset).unwrap_or(u64::MAX))
                .saturating_add(1);
            tx.execute(
                INSERT_DAG_RUN_CRITERION_OBSERVATION_SQL,
                params![
                    run.dag_run_id.as_bytes(),
                    crate::catalog::signed(seq)?,
                    observation.criterion_id.as_str(),
                    observation.verifier_member_id.as_bytes(),
                    command.attempt_token.as_str(),
                    observation.status.as_str(),
                    observation.evidence.as_str(),
                    command.recorded_at_ms,
                ],
            )
            .map_err(|err| map_sqlite_conflict(err, "dag_run criterion observation insert"))?;
            inserted.push(DagRunCriterionObservationRecord {
                criterion_id: observation.criterion_id.clone(),
                observation_seq: seq,
                verifier_member_id: observation.verifier_member_id,
                attempt_token: command.attempt_token.clone(),
                status: observation.status,
                evidence: observation.evidence.clone(),
                recorded_at_ms: command.recorded_at_ms,
            });
        }
        tx.commit().map_err(OperationsError::from)?;
        Ok(inserted)
    }

    /// Read each criterion with its latest combined verdict, combined under the run's
    /// `required_verifier_quorum`.
    ///
    /// # Errors
    /// Rejects unknown runs or corrupt rows.
    pub fn get_dag_run_acceptance_ledger(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
    ) -> Result<Vec<DagRunAcceptanceCriterionState>, DagRunError> {
        validate_workspace_id(workspace_id)?;
        validate_non_nil_uuid(dag_run_id, "dag_run_id")?;
        let tx = self
            .connection
            .unchecked_transaction()
            .map_err(OperationsError::from)?;
        let run = require_run_by_id(&tx, workspace_id, dag_run_id)?;
        let ledger = load_acceptance_ledger(&tx, &run)?;
        crate::catalog::commit_read(tx, self.destination)?;
        Ok(ledger)
    }

    /// Read-only form of the settlement acceptance gate. A caller that performs an
    /// irreversible effect before [`OperationsCatalog::settle_dag_run`] checks this first, so it
    /// refuses with the same error the settle gate would produce instead of half-settling.
    ///
    /// # Errors
    /// Fails with [`DagRunError::InvalidStateTransition`] while any declared criterion's latest
    /// combined verdict is not `MET`; rejects unknown runs or corrupt rows.
    pub fn verify_dag_run_acceptance_criteria_met(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
    ) -> Result<(), DagRunError> {
        validate_workspace_id(workspace_id)?;
        validate_non_nil_uuid(dag_run_id, "dag_run_id")?;
        let tx = self
            .connection
            .unchecked_transaction()
            .map_err(OperationsError::from)?;
        let run = require_run_by_id(&tx, workspace_id, dag_run_id)?;
        ensure_acceptance_criteria_met(&tx, &run)?;
        crate::catalog::commit_read(tx, self.destination)?;
        Ok(())
    }

    /// Every attempt token already recorded for the run. The latest pass is selected by token,
    /// so a new pass must never reuse any of these.
    ///
    /// # Errors
    /// Rejects unknown runs or corrupt rows.
    pub fn list_dag_run_acceptance_attempt_tokens(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
    ) -> Result<BTreeSet<String>, DagRunError> {
        validate_workspace_id(workspace_id)?;
        validate_non_nil_uuid(dag_run_id, "dag_run_id")?;
        let tx = self
            .connection
            .unchecked_transaction()
            .map_err(OperationsError::from)?;
        let run = require_run_by_id(&tx, workspace_id, dag_run_id)?;
        let tokens = load_criterion_observations(&tx, run.dag_run_id)?
            .into_iter()
            .map(|observation| observation.attempt_token)
            .collect();
        crate::catalog::commit_read(tx, self.destination)?;
        Ok(tokens)
    }
}

/// Settlement gate: every declared criterion must have a latest combined verdict of `MET`.
pub(super) fn ensure_acceptance_criteria_met(
    connection: &Connection,
    run: &DagRunRecord,
) -> Result<(), DagRunError> {
    let ledger = load_acceptance_ledger(connection, run)?;
    let all_met = ledger.iter().all(|state| {
        state
            .latest
            .as_ref()
            .is_some_and(|verdict| verdict.status == DagRunCriterionStatus::Met)
    });
    if all_met {
        Ok(())
    } else {
        Err(DagRunError::InvalidStateTransition(
            "DAG run acceptance criteria are not all observed as MET",
        ))
    }
}

fn is_valid_attempt_token(raw: &str) -> bool {
    raw.len() == ACCEPTANCE_ATTEMPT_TOKEN_LEN
        && raw
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn load_acceptance_criteria(
    connection: &Connection,
    dag_run_id: Uuid,
) -> Result<Vec<DagRunAcceptanceCriterionRecord>, OperationsError> {
    let limit = i64::try_from(MAX_DAG_RUN_ACCEPTANCE_CRITERIA + 1)
        .map_err(|_| OperationsError::Bounds("dag_run acceptance criteria limit"))?;
    let mut statement = connection.prepare(SELECT_DAG_RUN_ACCEPTANCE_CRITERIA_SQL)?;
    let rows = statement
        .query_map(params![dag_run_id.as_bytes(), limit], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, String>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, i64>(4)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    if rows.len() > MAX_DAG_RUN_ACCEPTANCE_CRITERIA {
        return Err(OperationsError::Corrupt(
            "dag_run acceptance criteria count",
        ));
    }
    rows.into_iter()
        .map(|(criterion_id, ordinal, text, source, declared_at_ms)| {
            let valid = DagRunAcceptanceCriterion::try_new(&criterion_id, &text)
                .is_ok_and(|parsed| parsed.text() == text);
            let ordinal = u32::try_from(ordinal)
                .map_err(|_| OperationsError::Corrupt("dag_run acceptance criterion ordinal"))?;
            if !valid || declared_at_ms < 0 {
                return Err(OperationsError::Corrupt("dag_run acceptance criterion row"));
            }
            Ok(DagRunAcceptanceCriterionRecord {
                criterion_id,
                ordinal,
                text,
                source: DagRunAcceptanceCriterionSource::parse(&source)?,
                declared_at_ms,
            })
        })
        .collect()
}

fn load_criterion_observations(
    connection: &Connection,
    dag_run_id: Uuid,
) -> Result<Vec<DagRunCriterionObservationRecord>, OperationsError> {
    let limit = i64::try_from(MAX_CRITERION_OBSERVATIONS_PER_RUN)
        .map_err(|_| OperationsError::Bounds("dag_run observation limit"))?;
    let mut statement = connection.prepare(SELECT_DAG_RUN_CRITERION_OBSERVATIONS_SQL)?;
    let rows = statement
        .query_map(params![dag_run_id.as_bytes(), limit], |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, Vec<u8>>(2)?,
                row.get::<_, String>(3)?,
                row.get::<_, String>(4)?,
                row.get::<_, String>(5)?,
                row.get::<_, i64>(6)?,
            ))
        })?
        .collect::<Result<Vec<_>, _>>()?;
    rows.into_iter()
        .map(
            |(criterion_id, seq, verifier, attempt_token, status, evidence, recorded_at_ms)| {
                if !is_valid_attempt_token(&attempt_token)
                    || evidence.len() > MAX_CRITERION_EVIDENCE_BYTES
                    || recorded_at_ms < 0
                {
                    return Err(OperationsError::Corrupt(
                        "dag_run criterion observation row",
                    ));
                }
                Ok(DagRunCriterionObservationRecord {
                    criterion_id,
                    observation_seq: u64::try_from(seq)
                        .map_err(|_| OperationsError::Corrupt("dag_run observation seq"))?,
                    verifier_member_id: Uuid::from_bytes(wire::id(verifier)?),
                    attempt_token,
                    status: DagRunCriterionStatus::parse(&status)?,
                    evidence,
                    recorded_at_ms,
                })
            },
        )
        .collect()
}

fn load_acceptance_ledger(
    connection: &Connection,
    run: &DagRunRecord,
) -> Result<Vec<DagRunAcceptanceCriterionState>, OperationsError> {
    let criteria = load_acceptance_criteria(connection, run.dag_run_id)?;
    if criteria.is_empty() {
        return Ok(Vec::new());
    }
    let observations = load_criterion_observations(connection, run.dag_run_id)?;
    let mut by_criterion: BTreeMap<&str, Vec<&DagRunCriterionObservationRecord>> = BTreeMap::new();
    for observation in &observations {
        by_criterion
            .entry(observation.criterion_id.as_str())
            .or_default()
            .push(observation);
    }
    Ok(criteria
        .into_iter()
        .map(|criterion| {
            let latest = by_criterion
                .get(criterion.criterion_id.as_str())
                .and_then(|rows| latest_pass_verdict(rows, run.required_verifier_quorum));
            DagRunAcceptanceCriterionState { criterion, latest }
        })
        .collect())
}

/// Combine the observations of the most recent pass (the attempt token of the highest
/// `observation_seq`) for one criterion; rows are in ascending `observation_seq` order.
fn latest_pass_verdict(
    rows: &[&DagRunCriterionObservationRecord],
    required_quorum: u32,
) -> Option<DagRunCriterionVerdict> {
    let latest_token = rows.last()?.attempt_token.as_str();
    let pass: Vec<&DagRunCriterionObservationRecord> = rows
        .iter()
        .copied()
        .filter(|row| row.attempt_token == latest_token)
        .collect();
    let status = combine_criterion_statuses(pass.iter().map(|row| row.status), required_quorum);
    let evidence = pass
        .iter()
        .find(|row| row.status == status && !row.evidence.is_empty())
        .map(|row| row.evidence.clone());
    Some(DagRunCriterionVerdict {
        status,
        evidence,
        attempt_token: latest_token.to_owned(),
    })
}

#[cfg(test)]
mod tests {
    use super::*;

    use DagRunCriterionStatus::{Met, Unmet, Unobserved};

    #[test]
    fn combine_requires_quorum_of_met_and_any_unmet_wins() {
        assert_eq!(combine_criterion_statuses([Met, Unobserved], 2), Unobserved);
        assert_eq!(combine_criterion_statuses([Met, Met], 2), Met);
        assert_eq!(combine_criterion_statuses([Met, Met, Unmet], 1), Unmet);
        // A quorum of zero is clamped to one: no met observation never combines to MET.
        assert_eq!(combine_criterion_statuses([Unobserved], 0), Unobserved);
        assert_eq!(combine_criterion_statuses([], 1), Unobserved);
    }

    #[test]
    fn criterion_validation_rejects_contract_violations() {
        assert_eq!(
            DagRunAcceptanceCriterion::try_new("-lead", "x"),
            Err(AcceptanceCriterionError::InvalidId)
        );
        assert_eq!(
            DagRunAcceptanceCriterion::try_new("Upper", "x"),
            Err(AcceptanceCriterionError::InvalidId)
        );
        assert_eq!(
            DagRunAcceptanceCriterion::try_new(&"a".repeat(33), "x"),
            Err(AcceptanceCriterionError::InvalidId)
        );
        assert_eq!(
            DagRunAcceptanceCriterion::try_new("ok", "   "),
            Err(AcceptanceCriterionError::InvalidText)
        );
        assert_eq!(
            DagRunAcceptanceCriterion::try_new("ok", "line one\nline two"),
            Err(AcceptanceCriterionError::InvalidText)
        );
        assert_eq!(
            DagRunAcceptanceCriterion::try_new("ok", &"é".repeat(401)),
            Err(AcceptanceCriterionError::InvalidText)
        );
        let accepted = DagRunAcceptanceCriterion::try_new(&"a".repeat(32), &"é".repeat(400));
        assert!(accepted.is_ok());

        let one = |id: &str| DagRunAcceptanceCriterion::try_new(id, "text");
        let duplicate = vec![one("a").ok(), one("a").ok()]
            .into_iter()
            .flatten()
            .collect::<Vec<_>>();
        assert_eq!(
            validate_acceptance_criteria_list(&duplicate),
            Err(AcceptanceCriterionError::DuplicateId)
        );
        let too_many = (0..13)
            .filter_map(|idx| one(&format!("c{idx}")).ok())
            .collect::<Vec<_>>();
        assert_eq!(
            validate_acceptance_criteria_list(&too_many),
            Err(AcceptanceCriterionError::TooMany)
        );
    }

    #[test]
    fn evidence_is_bounded_on_a_char_boundary() {
        let bounded = bound_criterion_evidence(&"가".repeat(400));
        assert!(bounded.len() <= MAX_CRITERION_EVIDENCE_BYTES);
        assert!(bounded.chars().all(|ch| ch == '가'));
    }
}
