//! Two-step idempotent `HandoffIntent` journal (`Prepared -> Committed | Rejected`)
//! ensuring Forge commit mutations are prepared before invocation and replayed
//! idempotently without double-applying mutations across retries or crashes.

use std::collections::BTreeMap;
use std::future::Future;
use std::path::Path;
use std::sync::{Arc, Mutex};

use heterarchy_contracts::{
    ContractError, validate_baseline_commit_oid, validate_baseline_tree_blake3,
};
use heterarchy_execution_substrate::QuiescenceTracker;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

use crate::paths::{CandidatePathChange, PreMergeWriteScopeAuditor, WriteScopeAuditError};

/// Canonical rejection prefix persisted in [`HandoffIntentPhase::Rejected`] when
/// [`PreMergeWriteScopeAuditor`] rejects an out-of-scope candidate delta or symlink escape.
pub const OUT_OF_DECLARED_WRITE_SCOPE_PREFIX: &str = "OutOfDeclaredWriteScope";

/// Domain-separated `UUIDv5` namespace for deterministic `HandoffIntent` identities.
const HANDOFF_INTENT_NAMESPACE: Uuid = Uuid::from_u128(0x7c3e_91a4_2d0f_4b86_9e5a_11f2_6c84_3d01);

/// Canonical idempotency tuple uniquely identifying one candidate handoff attempt.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
pub struct HandoffIntentKey {
    #[serde(with = "crate::uuid_serde")]
    pub run_id: Uuid,
    pub dag_revision: u64,
    #[serde(with = "crate::uuid_serde")]
    pub node_id: Uuid,
    pub attempt_ordinal: u32,
}

impl HandoffIntentKey {
    /// Derive the deterministic `UUIDv5` `intent_id` over
    /// `(run_id, dag_revision, node_id, attempt_ordinal)`.
    #[must_use]
    pub fn deterministic_intent_id(&self) -> Uuid {
        let mut payload = [0_u8; 44];
        payload[0..16].copy_from_slice(self.run_id.as_bytes());
        payload[16..24].copy_from_slice(&self.dag_revision.to_be_bytes());
        payload[24..40].copy_from_slice(self.node_id.as_bytes());
        payload[40..44].copy_from_slice(&self.attempt_ordinal.to_be_bytes());
        Uuid::new_v5(&HANDOFF_INTENT_NAMESPACE, &payload)
    }
}

/// Lifecycle phase of a durable [`HandoffIntentRecord`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "phase", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum HandoffIntentPhase {
    Prepared,
    Committed { forge_commit_oid: String },
    Rejected { reason: String },
}

/// Durable journal record persisted prior to committing a verified candidate into Forge.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HandoffIntentRecord {
    #[serde(with = "crate::uuid_serde")]
    pub intent_id: Uuid,
    #[serde(with = "crate::uuid_serde")]
    pub run_id: Uuid,
    pub dag_revision: u64,
    #[serde(with = "crate::uuid_serde")]
    pub node_id: Uuid,
    pub attempt_ordinal: u32,
    pub candidate_tree_blake3: [u8; 32],
    pub phase: HandoffIntentPhase,
}

/// Reply returned by [`HandoffCommitPort::commit_candidate`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HandoffCommitReply {
    Committed { forge_commit_oid: String },
    Rejected { reason: String },
}

/// Outcome of [`execute_handoff_intent`], distinguishing fresh commits from idempotent replays.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum HandoffOutcome {
    Committed(HandoffIntentRecord),
    Rejected(HandoffIntentRecord),
    ReplayedCommitted(HandoffIntentRecord),
    ReplayedRejected(HandoffIntentRecord),
    ReconciledCommitted(HandoffIntentRecord),
}

impl HandoffOutcome {
    #[must_use]
    pub const fn record(&self) -> &HandoffIntentRecord {
        match self {
            Self::Committed(record)
            | Self::Rejected(record)
            | Self::ReplayedCommitted(record)
            | Self::ReplayedRejected(record)
            | Self::ReconciledCommitted(record) => record,
        }
    }

    #[must_use]
    pub const fn is_committed(&self) -> bool {
        matches!(
            self,
            Self::Committed(_) | Self::ReplayedCommitted(_) | Self::ReconciledCommitted(_)
        )
    }

    #[must_use]
    pub const fn was_replayed_or_reconciled(&self) -> bool {
        matches!(
            self,
            Self::ReplayedCommitted(_) | Self::ReplayedRejected(_) | Self::ReconciledCommitted(_)
        )
    }

    /// Returns `true` when this handoff was rejected (freshly or replayed) due to
    /// an [`OUT_OF_DECLARED_WRITE_SCOPE_PREFIX`] mechanical write-scope violation.
    #[must_use]
    pub fn is_out_of_declared_write_scope(&self) -> bool {
        matches!(
            &self.record().phase,
            HandoffIntentPhase::Rejected { reason }
                if reason.starts_with(OUT_OF_DECLARED_WRITE_SCOPE_PREFIX)
        )
    }
}

/// Mechanical pre-merge write-scope audit input evaluated strictly between `Prepared`
/// and `Committed` in [`execute_handoff_intent_with_write_scope_audit`].
pub enum HandoffWriteScopeAudit<'a> {
    /// Pure audit against already-extracted candidate path deltas.
    Changes {
        auditor: &'a PreMergeWriteScopeAuditor,
        changes: &'a [CandidatePathChange],
    },
    /// Real Git worktree audit against `baseline_commit_oid` (tracked diffs, renames,
    /// untracked files, and filesystem symlink-escape verification).
    GitWorktree {
        auditor: &'a PreMergeWriteScopeAuditor,
        worktree_root: &'a Path,
        baseline_commit_oid: &'a str,
    },
}

impl HandoffWriteScopeAudit<'_> {
    async fn verify_async(&self) -> Result<(), WriteScopeAuditError> {
        match self {
            Self::Changes { auditor, changes } => auditor.audit_changes(changes).map(|_| ()),
            Self::GitWorktree {
                auditor,
                worktree_root,
                baseline_commit_oid,
            } => {
                let auditor = (*auditor).clone();
                let root = (*worktree_root).to_path_buf();
                let oid = (*baseline_commit_oid).to_owned();
                tokio::task::spawn_blocking(move || auditor.audit_git_worktree(&root, &oid))
                    .await
                    .map_err(|err| WriteScopeAuditError::WorktreeInspection {
                        detail: format!("write-scope audit worker task failed: {err}"),
                    })?
                    .map(|_| ())
            }
        }
    }
}

/// Fail-closed errors returned during two-step idempotent handoff execution.
#[derive(Debug, Error)]
pub enum HandoffError<JE, CE> {
    #[error("attempt_ordinal must be >= 1")]
    InvalidAttemptOrdinal,
    #[error("candidate tree BLAKE3 digest is invalid or a placeholder sentinel: {0}")]
    InvalidCandidateTreeDigest(#[source] ContractError),
    #[error("Forge commit OID is invalid or a placeholder sentinel: {0}")]
    InvalidCommitOid(#[source] ContractError),
    #[error(
        "handoff intent {intent_id} already exists with a different candidate_tree_blake3 digest"
    )]
    CandidateDigestMismatch {
        intent_id: Uuid,
        expected: [u8; 32],
        actual: [u8; 32],
    },
    #[error("handoff intent journal error: {0}")]
    Journal(#[source] JE),
    #[error("handoff commit port error: {0}")]
    CommitPort(#[source] CE),
    #[error("handoff pre-merge write-scope inspection error: {0}")]
    WriteScopeInspection(#[source] WriteScopeAuditError),
}

/// Durable storage port for `HandoffIntentRecord` entries.
pub trait HandoffIntentJournal: Send + Sync {
    type Error: std::error::Error + Send + Sync + 'static;

    fn load(
        &self,
        intent_id: Uuid,
    ) -> impl Future<Output = Result<Option<HandoffIntentRecord>, Self::Error>> + Send;

    /// Persist a `Prepared` record if absent, or return the already-persisted record.
    fn prepare(
        &self,
        record: HandoffIntentRecord,
    ) -> impl Future<Output = Result<HandoffIntentRecord, Self::Error>> + Send;

    fn mark_committed(
        &self,
        intent_id: Uuid,
        forge_commit_oid: String,
    ) -> impl Future<Output = Result<HandoffIntentRecord, Self::Error>> + Send;

    fn mark_rejected(
        &self,
        intent_id: Uuid,
        reason: String,
    ) -> impl Future<Output = Result<HandoffIntentRecord, Self::Error>> + Send;
}

/// Forge-transport-decoupled commit port invoked strictly after `HandoffIntent` is prepared.
pub trait HandoffCommitPort: Send + Sync {
    type Error: std::error::Error + Send + Sync + 'static;

    /// Read back an already-committed Forge commit OID for `intent_id` after an unknown
    /// outcome (e.g. crash between prepare and journal commit update).
    fn read_committed_by_intent(
        &self,
        intent_id: Uuid,
    ) -> impl Future<Output = Result<Option<String>, Self::Error>> + Send;

    /// Apply and commit the prepared candidate mutation into Forge under `intent.intent_id`.
    fn commit_candidate(
        &self,
        intent: &HandoffIntentRecord,
    ) -> impl Future<Output = Result<HandoffCommitReply, Self::Error>> + Send;
}

/// Error returned by [`InMemoryHandoffIntentJournal`].
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum InMemoryJournalError {
    #[error("handoff intent journal lock poisoned")]
    LockPoisoned,
    #[error("handoff intent {intent_id} not found in journal")]
    NotFound { intent_id: Uuid },
}

/// Thread-safe in-memory [`HandoffIntentJournal`] implementation for tests and local engines.
#[derive(Debug, Clone, Default)]
pub struct InMemoryHandoffIntentJournal {
    records: Arc<Mutex<BTreeMap<Uuid, HandoffIntentRecord>>>,
}

impl InMemoryHandoffIntentJournal {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Snapshot all recorded intents ordered deterministically by `intent_id`.
    ///
    /// # Errors
    /// Returns [`InMemoryJournalError::LockPoisoned`] if the internal mutex is poisoned.
    pub fn snapshot(&self) -> Result<Vec<HandoffIntentRecord>, InMemoryJournalError> {
        let guard = self
            .records
            .lock()
            .map_err(|_| InMemoryJournalError::LockPoisoned)?;
        Ok(guard.values().cloned().collect())
    }
}

impl HandoffIntentJournal for InMemoryHandoffIntentJournal {
    type Error = InMemoryJournalError;

    fn load(
        &self,
        intent_id: Uuid,
    ) -> impl Future<Output = Result<Option<HandoffIntentRecord>, InMemoryJournalError>> + Send
    {
        let result = self
            .records
            .lock()
            .map_err(|_| InMemoryJournalError::LockPoisoned)
            .map(|guard| guard.get(&intent_id).cloned());
        std::future::ready(result)
    }

    fn prepare(
        &self,
        record: HandoffIntentRecord,
    ) -> impl Future<Output = Result<HandoffIntentRecord, InMemoryJournalError>> + Send {
        let result = self
            .records
            .lock()
            .map_err(|_| InMemoryJournalError::LockPoisoned)
            .map(|mut guard| guard.entry(record.intent_id).or_insert(record).clone());
        std::future::ready(result)
    }

    fn mark_committed(
        &self,
        intent_id: Uuid,
        forge_commit_oid: String,
    ) -> impl Future<Output = Result<HandoffIntentRecord, InMemoryJournalError>> + Send {
        let result = (|| {
            let mut guard = self
                .records
                .lock()
                .map_err(|_| InMemoryJournalError::LockPoisoned)?;
            let record = guard
                .get_mut(&intent_id)
                .ok_or(InMemoryJournalError::NotFound { intent_id })?;
            record.phase = HandoffIntentPhase::Committed { forge_commit_oid };
            Ok(record.clone())
        })();
        std::future::ready(result)
    }

    fn mark_rejected(
        &self,
        intent_id: Uuid,
        reason: String,
    ) -> impl Future<Output = Result<HandoffIntentRecord, InMemoryJournalError>> + Send {
        let result = (|| {
            let mut guard = self
                .records
                .lock()
                .map_err(|_| InMemoryJournalError::LockPoisoned)?;
            let record = guard
                .get_mut(&intent_id)
                .ok_or(InMemoryJournalError::NotFound { intent_id })?;
            record.phase = HandoffIntentPhase::Rejected { reason };
            Ok(record.clone())
        })();
        std::future::ready(result)
    }
}

/// Execute a two-step idempotent handoff commit:
/// 1. Track an `uncommitted_intents` RAII guard on `quiescence`.
/// 2. Prepare (or load) the deterministic `UUIDv5` `HandoffIntentRecord` in `journal`.
/// 3. If already committed/rejected, replay immediately without re-invoking `commit_port`.
/// 4. If previously prepared (crash recovery), read back durable commit state before committing.
/// 5. Otherwise commit via `commit_port` and persist the terminal phase in `journal`.
///
/// # Errors
/// Fails closed on invalid attempt ordinal, placeholder tree digest or commit OID,
/// candidate digest mismatch across replays, or journal/commit-port failures.
pub async fn execute_handoff_intent<J, C>(
    key: HandoffIntentKey,
    candidate_tree_blake3: [u8; 32],
    journal: &J,
    commit_port: &C,
    quiescence: &QuiescenceTracker,
) -> Result<HandoffOutcome, HandoffError<J::Error, C::Error>>
where
    J: HandoffIntentJournal,
    C: HandoffCommitPort,
{
    execute_handoff_intent_inner(
        key,
        candidate_tree_blake3,
        None,
        journal,
        commit_port,
        quiescence,
    )
    .await
}

/// Execute a two-step idempotent handoff commit gated mechanically by
/// [`PreMergeWriteScopeAuditor`] strictly between `Prepared` and `Committed`.
///
/// Any candidate diff, untracked file, rename, or symlink escape touching paths outside
/// the node's declared `write_files` manifest transitions the prepared intent directly to
/// `Rejected("OutOfDeclaredWriteScope: ...")` without ever invoking `commit_port`.
///
/// # Errors
/// Fails closed on invalid attempt ordinal, placeholder tree digest or commit OID,
/// candidate digest mismatch across replays, or journal/commit-port failures.
pub async fn execute_handoff_intent_with_write_scope_audit<J, C>(
    key: HandoffIntentKey,
    candidate_tree_blake3: [u8; 32],
    write_scope_audit: HandoffWriteScopeAudit<'_>,
    journal: &J,
    commit_port: &C,
    quiescence: &QuiescenceTracker,
) -> Result<HandoffOutcome, HandoffError<J::Error, C::Error>>
where
    J: HandoffIntentJournal,
    C: HandoffCommitPort,
{
    execute_handoff_intent_inner(
        key,
        candidate_tree_blake3,
        Some(write_scope_audit),
        journal,
        commit_port,
        quiescence,
    )
    .await
}

enum PreparedOrResolved {
    Prepared(HandoffIntentRecord),
    Resolved(HandoffOutcome),
}

async fn prepare_or_reconcile_handoff_intent<J, C>(
    key: HandoffIntentKey,
    intent_id: Uuid,
    candidate_tree_blake3: [u8; 32],
    journal: &J,
    commit_port: &C,
) -> Result<PreparedOrResolved, HandoffError<J::Error, C::Error>>
where
    J: HandoffIntentJournal,
    C: HandoffCommitPort,
{
    if let Some(existing) = journal
        .load(intent_id)
        .await
        .map_err(HandoffError::Journal)?
    {
        if existing.candidate_tree_blake3 != candidate_tree_blake3 {
            return Err(HandoffError::CandidateDigestMismatch {
                intent_id,
                expected: existing.candidate_tree_blake3,
                actual: candidate_tree_blake3,
            });
        }
        return match &existing.phase {
            HandoffIntentPhase::Committed { .. } => Ok(PreparedOrResolved::Resolved(
                HandoffOutcome::ReplayedCommitted(existing),
            )),
            HandoffIntentPhase::Rejected { .. } => Ok(PreparedOrResolved::Resolved(
                HandoffOutcome::ReplayedRejected(existing),
            )),
            HandoffIntentPhase::Prepared => {
                if let Some(existing_oid) = commit_port
                    .read_committed_by_intent(intent_id)
                    .await
                    .map_err(HandoffError::CommitPort)?
                {
                    let normalized = normalize_commit_oid(&existing_oid)?;
                    let reconciled = journal
                        .mark_committed(intent_id, normalized)
                        .await
                        .map_err(HandoffError::Journal)?;
                    return Ok(PreparedOrResolved::Resolved(
                        HandoffOutcome::ReconciledCommitted(reconciled),
                    ));
                }
                Ok(PreparedOrResolved::Prepared(existing))
            }
        };
    }

    let fresh = HandoffIntentRecord {
        intent_id,
        run_id: key.run_id,
        dag_revision: key.dag_revision,
        node_id: key.node_id,
        attempt_ordinal: key.attempt_ordinal,
        candidate_tree_blake3,
        phase: HandoffIntentPhase::Prepared,
    };
    let persisted = journal
        .prepare(fresh)
        .await
        .map_err(HandoffError::Journal)?;
    if persisted.candidate_tree_blake3 != candidate_tree_blake3 {
        return Err(HandoffError::CandidateDigestMismatch {
            intent_id,
            expected: persisted.candidate_tree_blake3,
            actual: candidate_tree_blake3,
        });
    }
    match &persisted.phase {
        HandoffIntentPhase::Committed { .. } => Ok(PreparedOrResolved::Resolved(
            HandoffOutcome::ReplayedCommitted(persisted),
        )),
        HandoffIntentPhase::Rejected { .. } => Ok(PreparedOrResolved::Resolved(
            HandoffOutcome::ReplayedRejected(persisted),
        )),
        HandoffIntentPhase::Prepared => Ok(PreparedOrResolved::Prepared(persisted)),
    }
}

async fn execute_handoff_intent_inner<J, C>(
    key: HandoffIntentKey,
    candidate_tree_blake3: [u8; 32],
    write_scope_audit: Option<HandoffWriteScopeAudit<'_>>,
    journal: &J,
    commit_port: &C,
    quiescence: &QuiescenceTracker,
) -> Result<HandoffOutcome, HandoffError<J::Error, C::Error>>
where
    J: HandoffIntentJournal,
    C: HandoffCommitPort,
{
    if key.attempt_ordinal == 0 {
        return Err(HandoffError::InvalidAttemptOrdinal);
    }
    validate_baseline_tree_blake3(&candidate_tree_blake3)
        .map_err(HandoffError::InvalidCandidateTreeDigest)?;

    let _uncommitted_guard = quiescence.track_uncommitted_intent();
    let intent_id = key.deterministic_intent_id();

    let prepared = match prepare_or_reconcile_handoff_intent(
        key,
        intent_id,
        candidate_tree_blake3,
        journal,
        commit_port,
    )
    .await?
    {
        PreparedOrResolved::Resolved(outcome) => return Ok(outcome),
        PreparedOrResolved::Prepared(record) => record,
    };

    if let Some(audit) = write_scope_audit
        && let Err(audit_err) = audit.verify_async().await
    {
        let reason = match audit_err {
            WriteScopeAuditError::OutOfDeclaredWriteScope {
                violations_summary, ..
            } => format!("{OUT_OF_DECLARED_WRITE_SCOPE_PREFIX}: {violations_summary}"),
            invalid @ WriteScopeAuditError::InvalidDeclaredWritePath(_) => {
                format!("{OUT_OF_DECLARED_WRITE_SCOPE_PREFIX}: {invalid}")
            }
            inspection @ WriteScopeAuditError::WorktreeInspection { .. } => {
                return Err(HandoffError::WriteScopeInspection(inspection));
            }
        };
        let rejected = journal
            .mark_rejected(intent_id, reason)
            .await
            .map_err(HandoffError::Journal)?;
        return Ok(HandoffOutcome::Rejected(rejected));
    }

    match commit_port
        .commit_candidate(&prepared)
        .await
        .map_err(HandoffError::CommitPort)?
    {
        HandoffCommitReply::Committed { forge_commit_oid } => {
            let normalized = normalize_commit_oid(&forge_commit_oid)?;
            let committed = journal
                .mark_committed(intent_id, normalized)
                .await
                .map_err(HandoffError::Journal)?;
            Ok(HandoffOutcome::Committed(committed))
        }
        HandoffCommitReply::Rejected { reason } => {
            let rejected = journal
                .mark_rejected(intent_id, reason)
                .await
                .map_err(HandoffError::Journal)?;
            Ok(HandoffOutcome::Rejected(rejected))
        }
    }
}

fn normalize_commit_oid<JE, CE>(raw: &str) -> Result<String, HandoffError<JE, CE>> {
    validate_baseline_commit_oid(raw).map_err(HandoffError::InvalidCommitOid)?;
    Ok(raw.trim().to_ascii_lowercase())
}
