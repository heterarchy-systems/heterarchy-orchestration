//! Typed wire projection for the exact Forge DAG node-receipt read.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use super::super::leadership::WorkspaceQueryScope;

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagNodeReceiptIdentityWire {
    pub scope: WorkspaceQueryScope,
    pub activity_id: Uuid,
    pub goal_id: Uuid,
    pub expected_goal_created_at_ms: i64,
    pub expected_goal_revision: i64,
    pub dag_revision: i64,
    pub node_id: Uuid,
    pub expected_node_revision: i64,
    pub completion_request_id: Uuid,
    #[serde(deserialize_with = "deserialize_required_option")]
    pub execution_id: Option<Uuid>,
    #[serde(deserialize_with = "deserialize_required_option")]
    pub provider_snapshot_id: Option<Uuid>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagNodeReceiptQueryResponse {
    pub schema_version: u32,
    pub identity: DagNodeReceiptIdentityWire,
    pub receipt: DagNodeReceiptWire,
    pub node_state: DagNodeReceiptNodeStateWire,
    pub attempt: DagNodeReceiptAttemptWire,
    pub execution: ExecutionReadbackWire,
    pub handoff: DagNodeReceiptHandoffWire,
    pub node_acceptance: DagNodeAcceptanceWire,
    pub goal_settlement: DagGoalSettlementWire,
    pub provider_observation: ProviderModelObservationWire,
    pub node_progress: DagNodeProgressProjectionWire,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum DagNodeReceiptWire {
    Absent,
    Found {
        state: DagNodeReceiptStateWire,
        request_digest: String,
        observed_at_ms: i64,
        #[serde(deserialize_with = "deserialize_required_option")]
        completed_node_revision: Option<i64>,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DagNodeReceiptStateWire {
    Pending,
    Sealed,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum DagNodeReceiptNodeStateWire {
    Unknown { reason: String },
    Found { node: DagNodeStateWire },
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagNodeStateWire {
    pub node_id: Uuid,
    pub state: String,
    pub goal_id: Uuid,
    pub dag_revision: i64,
    pub node_revision: i64,
    pub lifecycle: DagNodeLifecycleWire,
    #[serde(deserialize_with = "deserialize_required_option")]
    pub lifecycle_reason: Option<String>,
    pub updated_at_ms: i64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DagNodeLifecycleWire {
    Pending,
    Active,
    Blocked,
    Completed,
    Failed,
    Skipped,
    Cancelled,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum DagNodeReceiptAttemptWire {
    Unknown {
        reason: String,
        provider_snapshot: ProviderSnapshotWire,
    },
    ForgeExecution {
        execution_id: Uuid,
        provider_snapshot: ProviderSnapshotWire,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ProviderSnapshotWire {
    Absent,
    CallerCorrelation {
        snapshot_id: Uuid,
        trust: ProviderSnapshotTrustWire,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderSnapshotTrustWire {
    Unverified,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
#[allow(clippy::large_enum_variant)]
pub enum ExecutionReadbackWire {
    Absent,
    Unknown {
        reason: String,
    },
    Found {
        record: ExecutionRecordWire,
        stdout_capture: StdoutCaptureWire,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ExecutionRecordWire {
    pub execution_id: Uuid,
    pub workspace_id: Uuid,
    pub activity_id: Uuid,
    pub mode: ExecutionModeWire,
    #[serde(deserialize_with = "deserialize_required_option")]
    pub cwd_base64: Option<String>,
    pub timeout_ms: u64,
    pub output_limit: u64,
    pub permissions: ExecutionPermissionsWire,
    pub state: ForgeExecutionStateWire,
    pub revision: i64,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    pub terminal: bool,
    pub request_digest: String,
    #[serde(deserialize_with = "deserialize_required_option")]
    pub failure_code: Option<ExecutionFailureCodeWire>,
    #[serde(deserialize_with = "deserialize_required_option")]
    pub outcome: Option<ExecutionOutcomeWire>,
    #[serde(deserialize_with = "deserialize_required_option")]
    pub provenance: Option<ExecutionProvenanceWire>,
    #[serde(deserialize_with = "deserialize_required_option")]
    pub verification: Option<VerificationEvidenceWire>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionModeWire {
    Shell,
    Structured,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ForgeExecutionStateWire {
    Starting,
    Running,
    Completed,
    Failed,
    TimedOut,
    Cancelled,
    Interrupted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionFailureCodeWire {
    Admission,
    SandboxUnavailable,
    InvalidWorkingDirectory,
    ProcessSpawn,
    Supervision,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ExecutionPermissionsWire {
    pub workspace_read: bool,
    pub workspace_write: bool,
    pub network: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ExecutionOutcomeWire {
    pub status: ExecutionCompletionWire,
    #[serde(deserialize_with = "deserialize_required_option")]
    pub exit_code: Option<i32>,
    #[serde(deserialize_with = "deserialize_required_option")]
    pub signal: Option<i32>,
    pub duration_ms: u64,
    pub stdout: ExecutionOutputSummaryWire,
    pub stderr: ExecutionOutputSummaryWire,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ExecutionCompletionWire {
    Exited,
    TimedOut,
    Cancelled,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ExecutionOutputSummaryWire {
    pub retained_bytes: u64,
    pub total_bytes: u64,
    pub truncated: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ExecutionProvenanceWire {
    #[serde(deserialize_with = "deserialize_required_option")]
    pub session_id: Option<Uuid>,
    pub agent_id: Uuid,
    pub agent_revision: i64,
    pub principal: ExecutionPrincipalWire,
    pub goal_id: Uuid,
    pub goal_revision: i64,
    pub dag_revision: i64,
    pub node_id: Uuid,
    pub node_revision: i64,
    pub command_id: String,
    #[serde(deserialize_with = "deserialize_required_option")]
    pub project_command: Option<DagProjectCommandWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ExecutionPrincipalWire {
    TrustedStdio,
    DirectToken { token_id: Uuid },
    OAuthGrant { grant_id: Uuid },
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagProjectCommandWire {
    pub class: DagProjectCommandClassWire,
    pub catalog_fingerprint: String,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DagProjectCommandClassWire {
    Verify,
    GeneratedPackage,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum StdoutCaptureWire {
    Unknown {
        reason: String,
    },
    Complete {
        digest_algorithm: DigestAlgorithmWire,
        digest: String,
        captured_bytes: u64,
        total_bytes: u64,
        truncated: bool,
    },
    CapturedPrefix {
        digest_algorithm: DigestAlgorithmWire,
        digest: String,
        captured_bytes: u64,
        total_bytes: u64,
        truncated: bool,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DigestAlgorithmWire {
    Blake3,
    Sha256,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct VerificationEvidenceWire {
    pub execution_id: Uuid,
    pub workspace_id: Uuid,
    pub revision: i64,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
    pub state: VerificationStateWire,
    #[serde(deserialize_with = "deserialize_required_option")]
    pub disposition: Option<VerificationDispositionWire>,
    #[serde(deserialize_with = "deserialize_required_option")]
    pub output_integrity: Option<VerificationOutputIntegrityWire>,
    #[serde(deserialize_with = "deserialize_required_option")]
    pub output_fingerprint: Option<String>,
    #[serde(deserialize_with = "deserialize_required_option")]
    pub catalog_fingerprint: Option<String>,
    pub input: VerificationInputWire,
    pub requirements: Vec<VerificationRequirementWire>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VerificationStateWire {
    Starting,
    Terminal,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VerificationDispositionWire {
    Accepted,
    Rejected,
    Incomplete,
    RecoveryRequired,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum VerificationOutputIntegrityWire {
    Complete,
    Gapped,
    Truncated,
    GappedAndTruncated,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct VerificationInputWire {
    pub input_id: Uuid,
    pub fingerprint: String,
    pub policy: u32,
    pub file_count: u64,
    pub total_bytes: u64,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct VerificationRequirementWire {
    pub execution_id: Uuid,
    pub goal_id: Uuid,
    pub goal_revision: i64,
    pub requirement_index: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum DagNodeReceiptHandoffWire {
    Pending,
    Unknown {
        reason: String,
    },
    Found {
        preimage_source: PreimageSourceWire,
        preimage_is_live_write_authority: bool,
        input_manifest: DagTreeManifestWire,
        output_manifest: DagOutputManifestWire,
        upserted_paths: DagChangedPathsWire,
        deleted_paths: DagChangedPathsWire,
        live_application_binding: LiveApplicationBindingWire,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum PreimageSourceWire {
    NodeWorkspaceInputManifest,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagTreeManifestWire {
    pub commit_oid: String,
    pub tree_blake3: String,
    pub file_count: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagOutputManifestWire {
    pub commit_oid: String,
    pub tree_blake3: String,
    pub file_count: u64,
    pub completed_at_ms: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagChangedPathsWire {
    pub encoding: DagChangedPathEncodingWire,
    pub entries: Vec<DagChangedPathEntryWire>,
    pub count: u64,
    pub truncated: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DagChangedPathEncodingWire {
    Base64Utf8Path,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagChangedPathEntryWire {
    pub path_base64: String,
    pub before: DagManifestFileStateWire,
    pub after: DagManifestFileStateWire,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum DagManifestFileStateWire {
    Absent,
    File { content_blake3: String, mode: u32 },
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LiveApplicationBindingWire {
    pub kind: LiveApplicationBindingKindWire,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum LiveApplicationBindingKindWire {
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum DagNodeAcceptanceWire {
    Unknown {
        reason: String,
    },
    Pending {
        reason: String,
        candidate_commit_oid: String,
        candidate_tree_blake3: String,
        candidate_file_count: u64,
        gate_command_id: String,
        catalog_fingerprint: String,
    },
    Rejected {
        reason: String,
        candidate_commit_oid: String,
        candidate_tree_blake3: String,
        candidate_file_count: u64,
        gate_command_id: String,
        catalog_fingerprint: String,
        #[serde(deserialize_with = "deserialize_required_option")]
        execution_id: Option<Uuid>,
        #[serde(deserialize_with = "deserialize_required_option")]
        violation_path: Option<String>,
    },
    Verified {
        declaration_version: u8,
        gate_command_id: String,
        catalog_fingerprint: String,
        execution_id: Uuid,
        verification_input_id: Uuid,
        verification_input_fingerprint: String,
        input_commit_oid: String,
        input_tree_blake3: String,
        candidate_commit_oid: String,
        candidate_tree_blake3: String,
        candidate_file_count: u64,
        declared_write_paths: Vec<String>,
        accepted_at_ms: i64,
    },
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum DagGoalSettlementWire {
    Absent {
        scope: DagGoalSettlementScopeWire,
        attempt_proof: bool,
    },
    Found {
        scope: DagGoalSettlementScopeWire,
        attempt_proof: bool,
        settlement_id: Uuid,
        state: String,
        settled_at_ms: i64,
        terminal_sink_node_ids: Vec<Uuid>,
        requested_node_is_terminal_sink: bool,
        settled_tree_blake3: String,
        settled_file_count: u64,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DagGoalSettlementScopeWire {
    GoalDagRevision,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
pub enum ProviderModelObservationWire {
    NotRequested,
    Unbound {
        snapshot_id: Uuid,
    },
    Missing {
        snapshot_id: Uuid,
    },
    Mismatch {
        snapshot_id: Uuid,
    },
    Unknown {
        snapshot_id: Uuid,
        attempt_key: ProviderAttemptKeyWire,
        requested_model: String,
        process_state: ProviderProcessStateWire,
        exit_code: Option<i32>,
        capture_closed: bool,
        capture_truncated: bool,
        #[serde(deserialize_with = "deserialize_required_option")]
        observed_model: Option<String>,
        reason: ProviderObservationUnknownReasonWire,
    },
    Found {
        snapshot_id: Uuid,
        attempt_key: ProviderAttemptKeyWire,
        requested_model: String,
        model_mismatch: bool,
        process_state: ProviderProcessStateWire,
        exit_code: Option<i32>,
        capture_closed: bool,
        capture_truncated: bool,
        observed_model: String,
    },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderObservationUnknownReasonWire {
    ProcessNotTerminal,
    CaptureOpen,
    CaptureTruncated,
    RequestedModelMissing,
    ModelMissing,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ProviderAttemptKeyWire {
    pub workspace_id: Uuid,
    pub goal_id: Uuid,
    pub dag_revision: i64,
    pub node_id: Uuid,
    pub assignment_id: Uuid,
    pub attempt: u32,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum ProviderProcessStateWire {
    Prepared,
    NotStarted,
    Spawned,
    Exited,
    Unknown,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DagNodeProgressStateWire {
    Pending,
    Running,
    Stopped,
    Verified,
    Failed,
    Unknown,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagNodeProgressProjectionWire {
    pub state: DagNodeProgressStateWire,
    pub missing_evidence: Vec<DagNodeSettlementMissingEvidenceWire>,
    pub diagnostics: Vec<DagNodeProgressDiagnosticWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DagNodeProgressDiagnosticWire {
    SourceUnknown {
        surface: DagNodeReceiptSurfaceWire,
        reason: String,
    },
    SourceReceiptAbsent,
    SourceReceiptPending,
    GoalGenerationUnavailable,
    AttemptIdentityUnknown,
    ProviderSnapshotUnbound,
    ProviderObservationMissing,
    ProviderAttemptMismatch,
    ProviderProcessSpawnedLastObserved,
    ProviderProcessExitUnknown,
    ProviderCaptureOpen,
    ProviderCaptureTruncated,
    RequestedModelMissing,
    ObservedModelMissing,
    ModelMismatch,
    ProviderProcessFailed,
    ExecutionRecordMissing,
    ExecutionFailed,
    ExecutionProvenanceMissing,
    VerificationMissing,
    VerificationRejected,
    VerificationIncomplete,
    NodeAcceptanceMissing,
    NodeAcceptanceFailed,
    ChangedPathsTruncated,
    NodeVerificationProjectionIncomplete,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DagNodeReceiptSurfaceWire {
    NodeState,
    Attempt,
    Execution,
    Handoff,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Deserialize, Serialize)]
#[serde(rename_all = "snake_case")]
pub enum DagNodeSettlementMissingEvidenceWire {
    ForgeReceipt,
    AttemptIdentity,
    ProviderSnapshotBinding,
    ProviderObservation,
    ProviderModel,
    ProviderModelMismatch,
    ProviderAttemptMismatch,
    RequestedModelBinding,
    ProviderProcessSuccess,
    ProviderProcessClosure,
    ExecutionRecord,
    ExecutionProvenance,
    ExecutionSuccess,
    Verification,
    VerificationAccepted,
    NodeAcceptance,
    CompleteChangedPaths,
    PreimageManifest,
    IsolatedPostManifest,
    DeclaredWriteFootprint,
}

fn deserialize_required_option<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(deserializer)
}
