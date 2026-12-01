//! Exact, read-only Forge DAG node-completion receipt observation.
//!
//! This read never treats goal settlement as node-attempt evidence. A missing
//! receipt remains an absent legacy/unsealed observation; only a found record
//! with an exact echoed selector can be projected further by the host.

use forge_backend::ops::{CommandOp, ScopeDto};
use std::collections::BTreeSet;

use base64::Engine as _;
use base64::engine::general_purpose::STANDARD as BASE64_STANDARD;
use forge_domain::{
    DagNodeRevision, DagRevisionNumber, GoalRevision, MAX_DAG_NODES, TimestampMillis,
};
use serde::Deserialize;
use serde_json::{Value, json};
use uuid::Uuid;

use super::super::{ForgeSourceError, ForgeSourceHttpClient, canonical_uuid, map_command_error};

const MAX_RECEIPT_PATHS: usize = 4_096;
const MAX_RECEIPT_REASON_BYTES: usize = 256;

/// Exact correlation tuple used for `dag.node_receipt.get`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DagNodeReceiptGetRequest {
    pub scope: ScopeDto,
    pub activity_id: Uuid,
    pub goal_id: Uuid,
    pub expected_goal_created_at_ms: i64,
    pub expected_goal_revision: i64,
    pub dag_revision: i64,
    pub node_id: Uuid,
    pub expected_node_revision: i64,
    pub completion_request_id: Uuid,
    pub execution_id: Option<Uuid>,
    pub provider_snapshot_id: Option<Uuid>,
}

/// Bounded Forge observation with all selector axes checked against the exact
/// request. It is data only and grants no completion, membership, lease, or
/// runtime authority.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DagNodeReceiptReadback {
    identity: DagNodeReceiptIdentity,
    receipt: DagNodeReceiptState,
    node_state: DagNodeReceiptNodeState,
    attempt: DagNodeReceiptAttempt,
    execution: DagExecutionReadback,
    handoff: DagNodeReceiptHandoff,
    node_acceptance: DagNodeAcceptance,
    goal_settlement: DagGoalSettlement,
}

impl DagNodeReceiptReadback {
    #[must_use]
    pub const fn identity(&self) -> &DagNodeReceiptIdentity {
        &self.identity
    }

    #[must_use]
    pub const fn receipt(&self) -> &DagNodeReceiptState {
        &self.receipt
    }

    #[must_use]
    pub const fn node_state(&self) -> &DagNodeReceiptNodeState {
        &self.node_state
    }

    #[must_use]
    pub const fn attempt(&self) -> &DagNodeReceiptAttempt {
        &self.attempt
    }

    #[must_use]
    pub const fn execution(&self) -> &DagExecutionReadback {
        &self.execution
    }

    #[must_use]
    pub const fn handoff(&self) -> &DagNodeReceiptHandoff {
        &self.handoff
    }

    #[must_use]
    pub const fn node_acceptance(&self) -> &DagNodeAcceptance {
        &self.node_acceptance
    }

    #[must_use]
    pub const fn goal_settlement(&self) -> &DagGoalSettlement {
        &self.goal_settlement
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DagNodeReceiptIdentity {
    scope: ScopeDto,
    activity_id: Uuid,
    goal_id: Uuid,
    expected_goal_created_at_ms: i64,
    expected_goal_revision: i64,
    dag_revision: i64,
    node_id: Uuid,
    expected_node_revision: i64,
    completion_request_id: Uuid,
    execution_id: Option<Uuid>,
    provider_snapshot_id: Option<Uuid>,
}

impl DagNodeReceiptIdentity {
    pub const fn scope(&self) -> &ScopeDto {
        &self.scope
    }
    #[must_use]
    pub const fn activity_id(&self) -> Uuid {
        self.activity_id
    }
    #[must_use]
    pub const fn goal_id(&self) -> Uuid {
        self.goal_id
    }
    #[must_use]
    pub const fn expected_goal_created_at_ms(&self) -> i64 {
        self.expected_goal_created_at_ms
    }
    #[must_use]
    pub const fn expected_goal_revision(&self) -> i64 {
        self.expected_goal_revision
    }
    #[must_use]
    pub const fn dag_revision(&self) -> i64 {
        self.dag_revision
    }
    #[must_use]
    pub const fn node_id(&self) -> Uuid {
        self.node_id
    }
    #[must_use]
    pub const fn expected_node_revision(&self) -> i64 {
        self.expected_node_revision
    }
    #[must_use]
    pub const fn completion_request_id(&self) -> Uuid {
        self.completion_request_id
    }
    #[must_use]
    pub const fn execution_id(&self) -> Option<Uuid> {
        self.execution_id
    }
    #[must_use]
    pub const fn provider_snapshot_id(&self) -> Option<Uuid> {
        self.provider_snapshot_id
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DagNodeReceiptState {
    Absent,
    Pending {
        request_digest: String,
        observed_at_ms: i64,
        goal_lifetime_current: bool,
    },
    Sealed {
        request_digest: String,
        observed_at_ms: i64,
        completed_node_revision: i64,
        goal_lifetime_current: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DagNodeReceiptAttempt {
    Unknown {
        reason: String,
        provider_snapshot_id: Option<Uuid>,
    },
    ForgeExecution {
        execution_id: Uuid,
        provider_snapshot_id: Option<Uuid>,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(clippy::large_enum_variant)]
pub enum DagExecutionReadback {
    Absent,
    Unknown {
        reason: String,
    },
    Found {
        record: DagExecutionRecord,
        stdout_capture: DagStdoutCapture,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DagStdoutCapture {
    Unknown {
        reason: String,
    },
    Captured {
        kind: DagStdoutCaptureKind,
        digest_algorithm: DagDigestAlgorithm,
        digest: String,
        captured_bytes: u64,
        total_bytes: u64,
        truncated: bool,
    },
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DagDigestAlgorithm {
    Blake3,
    Sha256,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DagStdoutCaptureKind {
    Complete,
    CapturedPrefix,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DagNodeReceiptNodeState {
    Unknown { reason: String },
    Found(DagNodeState),
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DagNodeState {
    node_id: Uuid,
    goal_id: Uuid,
    dag_revision: i64,
    node_revision: i64,
    state: String,
    lifecycle: ForgeDagNodeLifecycle,
    lifecycle_reason: Option<String>,
    updated_at_ms: i64,
}
impl DagNodeState {
    #[must_use]
    pub const fn node_id(&self) -> Uuid {
        self.node_id
    }
    #[must_use]
    pub const fn goal_id(&self) -> Uuid {
        self.goal_id
    }
    #[must_use]
    pub const fn dag_revision(&self) -> i64 {
        self.dag_revision
    }
    #[must_use]
    pub const fn node_revision(&self) -> i64 {
        self.node_revision
    }
    #[must_use]
    pub fn state(&self) -> &str {
        &self.state
    }
    #[must_use]
    pub const fn lifecycle(&self) -> ForgeDagNodeLifecycle {
        self.lifecycle
    }
    #[must_use]
    pub fn lifecycle_reason(&self) -> Option<&str> {
        self.lifecycle_reason.as_deref()
    }
    #[must_use]
    pub const fn updated_at_ms(&self) -> i64 {
        self.updated_at_ms
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForgeDagNodeLifecycle {
    Pending,
    Active,
    Blocked,
    Completed,
    Failed,
    Skipped,
    Cancelled,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DagNodeAcceptance {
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
        execution_id: Option<Uuid>,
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
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DagGoalSettlement {
    kind: DagGoalSettlementState,
    attempt_proof: bool,
    settlement_id: Option<Uuid>,
    state: Option<String>,
    settled_at_ms: Option<i64>,
    terminal_sink_node_ids: Vec<Uuid>,
    requested_node_is_terminal_sink: Option<bool>,
    settled_tree_blake3: Option<String>,
    settled_file_count: Option<u64>,
}
impl DagGoalSettlement {
    #[must_use]
    pub const fn kind(&self) -> DagGoalSettlementState {
        self.kind
    }
    #[must_use]
    pub const fn attempt_proof(&self) -> bool {
        self.attempt_proof
    }
    #[must_use]
    pub const fn settlement_id(&self) -> Option<Uuid> {
        self.settlement_id
    }
    #[must_use]
    pub fn state(&self) -> Option<&str> {
        self.state.as_deref()
    }
    #[must_use]
    pub const fn settled_at_ms(&self) -> Option<i64> {
        self.settled_at_ms
    }
    #[must_use]
    pub fn terminal_sink_node_ids(&self) -> &[Uuid] {
        &self.terminal_sink_node_ids
    }
    #[must_use]
    pub const fn requested_node_is_terminal_sink(&self) -> Option<bool> {
        self.requested_node_is_terminal_sink
    }
    #[must_use]
    pub fn settled_tree_blake3(&self) -> Option<&str> {
        self.settled_tree_blake3.as_deref()
    }
    #[must_use]
    pub const fn settled_file_count(&self) -> Option<u64> {
        self.settled_file_count
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DagExecutionRecord {
    execution_id: Uuid,
    workspace_id: Uuid,
    activity_id: Uuid,
    mode: ForgeExecutionMode,
    cwd_base64: Option<String>,
    timeout_ms: u64,
    output_limit: u64,
    permissions: ForgeExecutionPermissions,
    state: ForgeExecutionState,
    revision: i64,
    created_at_ms: i64,
    updated_at_ms: i64,
    terminal: bool,
    request_digest: String,
    failure_code: Option<ForgeExecutionFailureCode>,
    outcome: Option<ForgeExecutionOutcome>,
    provenance: Option<ForgeExecutionProvenance>,
    verification: Option<ForgeVerificationEvidence>,
}

impl DagExecutionRecord {
    #[must_use]
    pub const fn execution_id(&self) -> Uuid {
        self.execution_id
    }
    #[must_use]
    pub const fn workspace_id(&self) -> Uuid {
        self.workspace_id
    }
    #[must_use]
    pub const fn activity_id(&self) -> Uuid {
        self.activity_id
    }
    #[must_use]
    pub const fn mode(&self) -> ForgeExecutionMode {
        self.mode
    }
    #[must_use]
    pub fn cwd_base64(&self) -> Option<&str> {
        self.cwd_base64.as_deref()
    }
    #[must_use]
    pub const fn timeout_ms(&self) -> u64 {
        self.timeout_ms
    }
    #[must_use]
    pub const fn output_limit(&self) -> u64 {
        self.output_limit
    }
    #[must_use]
    pub const fn permissions(&self) -> &ForgeExecutionPermissions {
        &self.permissions
    }
    #[must_use]
    pub const fn state(&self) -> ForgeExecutionState {
        self.state
    }
    #[must_use]
    pub const fn revision(&self) -> i64 {
        self.revision
    }
    #[must_use]
    pub const fn created_at_ms(&self) -> i64 {
        self.created_at_ms
    }
    #[must_use]
    pub const fn updated_at_ms(&self) -> i64 {
        self.updated_at_ms
    }
    #[must_use]
    pub const fn terminal(&self) -> bool {
        self.terminal
    }
    #[must_use]
    pub fn request_digest(&self) -> &str {
        &self.request_digest
    }
    #[must_use]
    pub const fn failure_code(&self) -> Option<ForgeExecutionFailureCode> {
        self.failure_code
    }
    #[must_use]
    pub const fn outcome(&self) -> Option<&ForgeExecutionOutcome> {
        self.outcome.as_ref()
    }
    #[must_use]
    pub const fn provenance(&self) -> Option<&ForgeExecutionProvenance> {
        self.provenance.as_ref()
    }
    #[must_use]
    pub const fn verification(&self) -> Option<&ForgeVerificationEvidence> {
        self.verification.as_ref()
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForgeExecutionState {
    Starting,
    Running,
    Completed,
    Failed,
    TimedOut,
    Cancelled,
    Interrupted,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForgeExecutionMode {
    Shell,
    Structured,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForgeExecutionFailureCode {
    Admission,
    SandboxUnavailable,
    InvalidWorkingDirectory,
    ProcessSpawn,
    Supervision,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ForgeExecutionPermissions {
    workspace_read: bool,
    workspace_write: bool,
    network: bool,
}
impl ForgeExecutionPermissions {
    #[must_use]
    pub const fn workspace_read(&self) -> bool {
        self.workspace_read
    }
    #[must_use]
    pub const fn workspace_write(&self) -> bool {
        self.workspace_write
    }
    #[must_use]
    pub const fn network(&self) -> bool {
        self.network
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForgeExecutionOutcome {
    status: ForgeExecutionCompletion,
    exit_code: Option<i32>,
    signal: Option<i32>,
    duration_ms: u64,
    stdout: ForgeExecutionOutputSummary,
    stderr: ForgeExecutionOutputSummary,
}

impl ForgeExecutionOutcome {
    #[must_use]
    pub const fn status(&self) -> ForgeExecutionCompletion {
        self.status
    }
    #[must_use]
    pub const fn exit_code(&self) -> Option<i32> {
        self.exit_code
    }
    #[must_use]
    pub const fn signal(&self) -> Option<i32> {
        self.signal
    }
    #[must_use]
    pub const fn duration_ms(&self) -> u64 {
        self.duration_ms
    }
    #[must_use]
    pub const fn stdout(&self) -> &ForgeExecutionOutputSummary {
        &self.stdout
    }
    #[must_use]
    pub const fn stderr(&self) -> &ForgeExecutionOutputSummary {
        &self.stderr
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ForgeExecutionOutputSummary {
    retained_bytes: u64,
    total_bytes: u64,
    truncated: bool,
}
impl ForgeExecutionOutputSummary {
    #[must_use]
    pub const fn retained_bytes(&self) -> u64 {
        self.retained_bytes
    }
    #[must_use]
    pub const fn total_bytes(&self) -> u64 {
        self.total_bytes
    }
    #[must_use]
    pub const fn truncated(&self) -> bool {
        self.truncated
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForgeExecutionCompletion {
    Exited,
    TimedOut,
    Cancelled,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForgeExecutionProvenance {
    session_id: Option<Uuid>,
    agent_id: Uuid,
    agent_revision: i64,
    principal: ForgeExecutionPrincipal,
    goal_id: Uuid,
    goal_revision: i64,
    dag_revision: i64,
    node_id: Uuid,
    node_revision: i64,
    command_id: String,
    project_command: Option<ForgeProjectCommand>,
}

impl ForgeExecutionProvenance {
    #[must_use]
    pub const fn session_id(&self) -> Option<Uuid> {
        self.session_id
    }
    #[must_use]
    pub const fn agent_id(&self) -> Uuid {
        self.agent_id
    }
    #[must_use]
    pub const fn agent_revision(&self) -> i64 {
        self.agent_revision
    }
    #[must_use]
    pub const fn principal(&self) -> &ForgeExecutionPrincipal {
        &self.principal
    }
    #[must_use]
    pub const fn goal_id(&self) -> Uuid {
        self.goal_id
    }
    #[must_use]
    pub const fn goal_revision(&self) -> i64 {
        self.goal_revision
    }
    #[must_use]
    pub const fn dag_revision(&self) -> i64 {
        self.dag_revision
    }
    #[must_use]
    pub const fn node_id(&self) -> Uuid {
        self.node_id
    }
    #[must_use]
    pub const fn node_revision(&self) -> i64 {
        self.node_revision
    }
    #[must_use]
    pub fn command_id(&self) -> &str {
        &self.command_id
    }
    #[must_use]
    pub const fn project_command(&self) -> Option<&ForgeProjectCommand> {
        self.project_command.as_ref()
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ForgeExecutionPrincipal {
    TrustedStdio,
    DirectToken { token_id: Uuid },
    OAuthGrant { grant_id: Uuid },
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForgeProjectCommandClass {
    Verify,
    GeneratedPackage,
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForgeProjectCommand {
    class: ForgeProjectCommandClass,
    catalog_fingerprint: String,
}
impl ForgeProjectCommand {
    #[must_use]
    pub const fn class(&self) -> ForgeProjectCommandClass {
        self.class
    }
    #[must_use]
    pub fn catalog_fingerprint(&self) -> &str {
        &self.catalog_fingerprint
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForgeVerificationEvidence {
    execution_id: Uuid,
    workspace_id: Uuid,
    revision: i64,
    created_at_ms: i64,
    updated_at_ms: i64,
    state: ForgeVerificationState,
    disposition: Option<ForgeVerificationDisposition>,
    output_integrity: Option<ForgeVerificationOutputIntegrity>,
    output_fingerprint: Option<String>,
    catalog_fingerprint: Option<String>,
    input: ForgeVerificationInput,
    requirements: Vec<ForgeVerificationRequirement>,
}

impl ForgeVerificationEvidence {
    #[must_use]
    pub const fn execution_id(&self) -> Uuid {
        self.execution_id
    }
    #[must_use]
    pub const fn workspace_id(&self) -> Uuid {
        self.workspace_id
    }
    #[must_use]
    pub const fn revision(&self) -> i64 {
        self.revision
    }
    #[must_use]
    pub const fn created_at_ms(&self) -> i64 {
        self.created_at_ms
    }
    #[must_use]
    pub const fn updated_at_ms(&self) -> i64 {
        self.updated_at_ms
    }
    #[must_use]
    pub const fn state(&self) -> ForgeVerificationState {
        self.state
    }
    #[must_use]
    pub const fn disposition(&self) -> Option<ForgeVerificationDisposition> {
        self.disposition
    }
    #[must_use]
    pub const fn output_integrity(&self) -> Option<ForgeVerificationOutputIntegrity> {
        self.output_integrity
    }
    #[must_use]
    pub fn output_fingerprint(&self) -> Option<&str> {
        self.output_fingerprint.as_deref()
    }
    #[must_use]
    pub fn catalog_fingerprint(&self) -> Option<&str> {
        self.catalog_fingerprint.as_deref()
    }
    #[must_use]
    pub const fn input(&self) -> &ForgeVerificationInput {
        &self.input
    }
    #[must_use]
    pub fn requirements(&self) -> &[ForgeVerificationRequirement] {
        &self.requirements
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ForgeVerificationInput {
    input_id: Uuid,
    fingerprint: String,
    policy: u32,
    file_count: u64,
    total_bytes: u64,
}
impl ForgeVerificationInput {
    #[must_use]
    pub const fn input_id(&self) -> Uuid {
        self.input_id
    }
    #[must_use]
    pub fn fingerprint(&self) -> &str {
        &self.fingerprint
    }
    #[must_use]
    pub const fn policy(&self) -> u32 {
        self.policy
    }
    #[must_use]
    pub const fn file_count(&self) -> u64 {
        self.file_count
    }
    #[must_use]
    pub const fn total_bytes(&self) -> u64 {
        self.total_bytes
    }
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ForgeVerificationRequirement {
    execution_id: Uuid,
    goal_id: Uuid,
    goal_revision: i64,
    requirement_index: u64,
}
impl ForgeVerificationRequirement {
    #[must_use]
    pub const fn execution_id(&self) -> Uuid {
        self.execution_id
    }
    #[must_use]
    pub const fn goal_id(&self) -> Uuid {
        self.goal_id
    }
    #[must_use]
    pub const fn goal_revision(&self) -> i64 {
        self.goal_revision
    }
    #[must_use]
    pub const fn requirement_index(&self) -> u64 {
        self.requirement_index
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForgeVerificationState {
    Starting,
    Terminal,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForgeVerificationDisposition {
    Accepted,
    Rejected,
    Incomplete,
    RecoveryRequired,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ForgeVerificationOutputIntegrity {
    Complete,
    Gapped,
    Truncated,
    GappedAndTruncated,
}

#[derive(Debug, Clone, PartialEq, Eq)]
#[allow(clippy::large_enum_variant)]
pub enum DagNodeReceiptHandoff {
    Pending,
    Unknown {
        reason: String,
    },
    Found {
        preimage_source: String,
        preimage_is_live_write_authority: bool,
        input: DagTreeManifest,
        output: DagTreeManifest,
        completed_at_ms: i64,
        upserted_paths: DagChangedPaths,
        deleted_paths: DagChangedPaths,
        live_application_binding_unknown: bool,
    },
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DagTreeManifest {
    commit_oid: String,
    tree_blake3: String,
    file_count: u64,
    completed_at_ms: Option<i64>,
}

impl DagTreeManifest {
    #[must_use]
    pub fn commit_oid(&self) -> &str {
        &self.commit_oid
    }
    #[must_use]
    pub fn tree_blake3(&self) -> &str {
        &self.tree_blake3
    }
    #[must_use]
    pub const fn file_count(&self) -> u64 {
        self.file_count
    }
    #[must_use]
    pub const fn completed_at_ms(&self) -> Option<i64> {
        self.completed_at_ms
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DagChangedPaths {
    entries: Vec<DagManifestFileChange>,
    count: u64,
    truncated: bool,
}

impl DagChangedPaths {
    #[must_use]
    pub fn entries(&self) -> &[DagManifestFileChange] {
        &self.entries
    }
    #[must_use]
    pub const fn count(&self) -> u64 {
        self.count
    }
    #[must_use]
    pub const fn truncated(&self) -> bool {
        self.truncated
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DagManifestFileChange {
    path_base64: String,
    before: DagManifestFileState,
    after: DagManifestFileState,
}
impl DagManifestFileChange {
    #[must_use]
    pub fn path_base64(&self) -> &str {
        &self.path_base64
    }
    #[must_use]
    pub const fn before(&self) -> &DagManifestFileState {
        &self.before
    }
    #[must_use]
    pub const fn after(&self) -> &DagManifestFileState {
        &self.after
    }
}
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DagManifestFileState {
    Absent,
    File { content_blake3: String, mode: u32 },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DagGoalSettlementState {
    Absent,
    Found,
}

impl ForgeSourceHttpClient {
    /// Read the exact durable node completion receipt (`dag.node_receipt.get`).
    ///
    /// The source transport is one-shot and performs no retry. A found receipt
    /// is returned only when every requested identity is echoed exactly.
    ///
    /// # Errors
    /// Returns invalid identity, denied, unavailable, stale, or protocol error.
    pub async fn dag_node_receipt_get(
        &self,
        request: &DagNodeReceiptGetRequest,
    ) -> Result<DagNodeReceiptReadback, ForgeSourceError> {
        validate_request(request)?;
        let result = self
            .commands()
            .command(
                CommandOp::DagNodeReceiptGet,
                json!({
                    "schema_version": 1,
                    "scope": scope_json(&request.scope),
                    "activity_id": request.activity_id,
                    "goal_id": request.goal_id,
                "expected_goal_created_at_ms": request.expected_goal_created_at_ms,
                    "expected_goal_revision": request.expected_goal_revision,
                    "dag_revision": request.dag_revision,
                    "node_id": request.node_id,
                    "expected_node_revision": request.expected_node_revision,
                    "completion_request_id": request.completion_request_id,
                    "execution_id": request.execution_id,
                    "provider_snapshot_id": request.provider_snapshot_id,
                }),
            )
            .await
            .map_err(map_command_error)?;
        parse_readback(result, request)
    }
}

fn validate_request(request: &DagNodeReceiptGetRequest) -> Result<(), ForgeSourceError> {
    if request.activity_id.is_nil()
        || request.goal_id.is_nil()
        || TimestampMillis::new(request.expected_goal_created_at_ms).is_err()
        || request.node_id.is_nil()
        || request.completion_request_id.is_nil()
        || request.execution_id.is_some_and(|id| id.is_nil())
        || request.provider_snapshot_id.is_some_and(|id| id.is_nil())
        || GoalRevision::new(request.expected_goal_revision).is_err()
        || DagRevisionNumber::new(request.dag_revision).is_err()
        || DagNodeRevision::new(request.expected_node_revision).is_err()
    {
        return Err(ForgeSourceError::InvalidScope);
    }
    Ok(())
}

fn scope_json(scope: &ScopeDto) -> Value {
    json!({
        "workspace_id": scope.workspace_id,
        "workspace_revision": scope.workspace_revision,
        "locator": {
            "location_id": scope.locator.location_id,
            "expected_revision": scope.locator.expected_revision,
            "relative_root": scope.locator.relative_root,
        },
    })
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ReadbackDto {
    schema_version: u32,
    identity: IdentityDto,
    receipt: ReceiptDto,
    node_state: NodeStateDto,
    attempt: AttemptDto,
    execution: ExecutionDto,
    handoff: HandoffDto,
    node_acceptance: NodeAcceptanceDto,
    goal_settlement: GoalSettlementDto,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct IdentityDto {
    scope: ScopeDto,
    activity_id: String,
    goal_id: String,
    expected_goal_created_at_ms: i64,
    expected_goal_revision: i64,
    dag_revision: i64,
    node_id: String,
    expected_node_revision: i64,
    completion_request_id: String,
    #[serde(deserialize_with = "deserialize_required_option")]
    execution_id: Option<String>,
    #[serde(deserialize_with = "deserialize_required_option")]
    provider_snapshot_id: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum ReceiptDto {
    Absent,
    Found {
        state: ReceiptStateDto,
        #[serde(default)]
        goal_created_at_ms: Option<i64>,
        #[serde(default)]
        goal_lifetime_current: Option<bool>,
        request_digest: String,
        observed_at_ms: i64,
        #[serde(deserialize_with = "deserialize_required_option")]
        completed_node_revision: Option<i64>,
    },
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ReceiptStateDto {
    Pending,
    Sealed,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum AttemptDto {
    Unknown {
        reason: String,
        #[serde(default)]
        provider_snapshot: Option<ProviderSnapshotDto>,
    },
    ForgeExecution {
        execution_id: String,
        provider_snapshot: ProviderSnapshotDto,
    },
}

#[derive(Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum ProviderSnapshotDto {
    Absent,
    CallerCorrelation {
        snapshot_id: String,
        trust: ProviderSnapshotTrustDto,
    },
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ProviderSnapshotTrustDto {
    Unverified,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum NodeStateDto {
    Unknown { reason: String },
    Found { node: NodeLifecycleDto },
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct NodeLifecycleDto {
    node_id: String,
    state: String,
    goal_id: String,
    dag_revision: i64,
    node_revision: i64,
    lifecycle: DagLifecycleDto,
    #[serde(deserialize_with = "deserialize_required_option")]
    lifecycle_reason: Option<String>,
    updated_at_ms: i64,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum DagLifecycleDto {
    Pending,
    Active,
    Blocked,
    Completed,
    Failed,
    Skipped,
    Cancelled,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum NodeAcceptanceDto {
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
        execution_id: Option<String>,
        #[serde(deserialize_with = "deserialize_required_option")]
        violation_path: Option<String>,
    },
    Verified {
        declaration_version: u8,
        gate_command_id: String,
        catalog_fingerprint: String,
        execution_id: String,
        verification_input_id: String,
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

#[derive(Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
#[allow(clippy::large_enum_variant)]
enum ExecutionDto {
    Absent,
    Unknown {
        reason: String,
    },
    Found {
        record: ExecutionRecordDto,
        stdout_capture: StdoutCaptureDto,
    },
}

#[derive(Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum StdoutCaptureDto {
    Unknown {
        reason: String,
    },
    Complete {
        digest_algorithm: DigestAlgorithmDto,
        digest: String,
        captured_bytes: u64,
        total_bytes: u64,
        truncated: bool,
    },
    CapturedPrefix {
        digest_algorithm: DigestAlgorithmDto,
        digest: String,
        captured_bytes: u64,
        total_bytes: u64,
        truncated: bool,
    },
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum DigestAlgorithmDto {
    Blake3,
    Sha256,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ExecutionRecordDto {
    execution_id: String,
    workspace_id: String,
    activity_id: String,
    mode: ExecutionModeDto,
    #[serde(deserialize_with = "deserialize_required_option")]
    cwd_base64: Option<String>,
    timeout_ms: u64,
    output_limit: u64,
    permissions: ExecutionPermissionsDto,
    state: ExecutionStateDto,
    revision: i64,
    created_at_ms: i64,
    updated_at_ms: i64,
    terminal: bool,
    request_digest: String,
    #[serde(deserialize_with = "deserialize_required_option")]
    failure_code: Option<ExecutionFailureCodeDto>,
    #[serde(deserialize_with = "deserialize_required_option")]
    outcome: Option<ExecutionOutcomeDto>,
    #[serde(deserialize_with = "deserialize_required_option")]
    provenance: Option<ExecutionProvenanceDto>,
    #[serde(deserialize_with = "deserialize_required_option")]
    verification: Option<VerificationEvidenceDto>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ExecutionModeDto {
    Shell,
    Structured,
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ExecutionPermissionsDto {
    workspace_read: bool,
    workspace_write: bool,
    network: bool,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ExecutionFailureCodeDto {
    Admission,
    SandboxUnavailable,
    InvalidWorkingDirectory,
    ProcessSpawn,
    Supervision,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ExecutionStateDto {
    Starting,
    Running,
    Completed,
    Failed,
    TimedOut,
    Cancelled,
    Interrupted,
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(deny_unknown_fields)]
struct ExecutionOutcomeDto {
    status: ExecutionCompletionDto,
    #[serde(deserialize_with = "deserialize_required_option")]
    exit_code: Option<i32>,
    #[serde(deserialize_with = "deserialize_required_option")]
    signal: Option<i32>,
    duration_ms: u64,
    stdout: ExecutionOutputSummaryDto,
    stderr: ExecutionOutputSummaryDto,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
struct ExecutionOutputSummaryDto {
    retained_bytes: u64,
    total_bytes: u64,
    truncated: bool,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ExecutionCompletionDto {
    Exited,
    TimedOut,
    Cancelled,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ExecutionProvenanceDto {
    #[serde(deserialize_with = "deserialize_required_option")]
    session_id: Option<String>,
    agent_id: String,
    agent_revision: i64,
    principal: ExecutionPrincipalDto,
    goal_id: String,
    goal_revision: i64,
    dag_revision: i64,
    node_id: String,
    node_revision: i64,
    command_id: String,
    #[serde(deserialize_with = "deserialize_required_option")]
    project_command: Option<ProjectCommandDto>,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum ExecutionPrincipalDto {
    TrustedStdio,
    DirectToken { token_id: String },
    OAuthGrant { grant_id: String },
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ProjectCommandDto {
    class: ProjectCommandClassDto,
    catalog_fingerprint: String,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ProjectCommandClassDto {
    Verify,
    GeneratedPackage,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct VerificationEvidenceDto {
    execution_id: String,
    workspace_id: String,
    revision: i64,
    created_at_ms: i64,
    updated_at_ms: i64,
    state: VerificationStateDto,
    #[serde(deserialize_with = "deserialize_required_option")]
    disposition: Option<VerificationDispositionDto>,
    #[serde(deserialize_with = "deserialize_required_option")]
    output_integrity: Option<VerificationOutputIntegrityDto>,
    #[serde(deserialize_with = "deserialize_required_option")]
    output_fingerprint: Option<String>,
    #[serde(deserialize_with = "deserialize_required_option")]
    catalog_fingerprint: Option<String>,
    input: VerificationInputDto,
    requirements: Vec<VerificationRequirementDto>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum VerificationStateDto {
    Starting,
    Terminal,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum VerificationDispositionDto {
    Accepted,
    Rejected,
    Incomplete,
    RecoveryRequired,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum VerificationOutputIntegrityDto {
    Complete,
    Gapped,
    Truncated,
    GappedAndTruncated,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct VerificationInputDto {
    input_id: String,
    fingerprint: String,
    policy: u32,
    file_count: u64,
    total_bytes: u64,
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct VerificationRequirementDto {
    execution_id: String,
    goal_id: String,
    goal_revision: i64,
    requirement_index: u64,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum HandoffDto {
    Pending,
    Unknown {
        reason: String,
    },
    Found {
        preimage_source: PreimageSourceDto,
        preimage_is_live_write_authority: bool,
        input_manifest: TreeManifestDto,
        output_manifest: OutputManifestDto,
        upserted_paths: ChangedPathsDto,
        deleted_paths: ChangedPathsDto,
        live_application_binding: LiveApplicationBindingDto,
    },
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct TreeManifestDto {
    commit_oid: String,
    tree_blake3: String,
    file_count: u64,
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct OutputManifestDto {
    commit_oid: String,
    tree_blake3: String,
    file_count: u64,
    completed_at_ms: i64,
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ChangedPathsDto {
    encoding: ChangedPathEncodingDto,
    entries: Vec<ChangedPathEntryDto>,
    count: u64,
    truncated: bool,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum ChangedPathEncodingDto {
    Base64Utf8Path,
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct ChangedPathEntryDto {
    path_base64: String,
    before: FileStateDto,
    after: FileStateDto,
}
#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum FileStateDto {
    Absent,
    File { content_blake3: String, mode: u32 },
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum PreimageSourceDto {
    NodeWorkspaceInputManifest,
}
#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct LiveApplicationBindingDto {
    kind: LiveApplicationBindingKindDto,
}
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum LiveApplicationBindingKindDto {
    Unknown,
}

#[derive(Debug, Deserialize)]
#[serde(tag = "kind", rename_all = "snake_case", deny_unknown_fields)]
enum GoalSettlementDto {
    Absent {
        scope: GoalSettlementScopeDto,
        attempt_proof: bool,
    },
    Unknown {
        scope: GoalSettlementScopeDto,
        attempt_proof: bool,
        reason: String,
    },
    Found {
        scope: GoalSettlementScopeDto,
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
#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "snake_case")]
enum GoalSettlementScopeDto {
    GoalDagRevision,
}

fn deserialize_required_option<'de, D, T>(deserializer: D) -> Result<Option<T>, D::Error>
where
    D: serde::Deserializer<'de>,
    T: Deserialize<'de>,
{
    Option::<T>::deserialize(deserializer)
}

fn parse_readback(
    value: Value,
    request: &DagNodeReceiptGetRequest,
) -> Result<DagNodeReceiptReadback, ForgeSourceError> {
    let dto: ReadbackDto = serde_json::from_value(value).map_err(|_| ForgeSourceError::Protocol)?;
    if dto.schema_version != 1 {
        return Err(ForgeSourceError::Protocol);
    }
    let identity = parse_identity(dto.identity, request)?;
    let receipt = parse_receipt(dto.receipt, request)?;
    let node_state = parse_node_state(dto.node_state, request, &receipt)?;
    let has_receipt = !matches!(&receipt, DagNodeReceiptState::Absent);
    let attempt = parse_attempt(dto.attempt, request, has_receipt)?;
    let execution = parse_execution(dto.execution, request)?;
    let handoff = parse_handoff(dto.handoff)?;
    let node_acceptance = parse_node_acceptance(dto.node_acceptance, request, &receipt)?;
    let goal_settlement = parse_goal_settlement(dto.goal_settlement, request)?;
    if matches!(&receipt, DagNodeReceiptState::Absent)
        && (!matches!(&node_state, DagNodeReceiptNodeState::Unknown { .. })
            || !matches!(&attempt, DagNodeReceiptAttempt::Unknown { .. })
            || !matches!(&execution, DagExecutionReadback::Unknown { .. })
            || !matches!(&handoff, DagNodeReceiptHandoff::Unknown { .. })
            || !matches!(
                &goal_settlement,
                DagGoalSettlement {
                    kind: DagGoalSettlementState::Absent,
                    attempt_proof: false,
                    ..
                }
            ))
    {
        return Err(ForgeSourceError::Protocol);
    }
    match (&receipt, &handoff) {
        (
            DagNodeReceiptState::Pending { .. },
            DagNodeReceiptHandoff::Pending
            | DagNodeReceiptHandoff::Found { .. }
            | DagNodeReceiptHandoff::Unknown { .. },
        )
        | (DagNodeReceiptState::Sealed { .. }, DagNodeReceiptHandoff::Found { .. })
        | (DagNodeReceiptState::Sealed { .. }, DagNodeReceiptHandoff::Unknown { .. })
        | (DagNodeReceiptState::Absent, DagNodeReceiptHandoff::Unknown { .. }) => {}
        _ => return Err(ForgeSourceError::Protocol),
    }
    if goal_settlement.attempt_proof() {
        return Err(ForgeSourceError::Protocol);
    }
    Ok(DagNodeReceiptReadback {
        identity,
        receipt,
        node_state,
        attempt,
        execution,
        handoff,
        node_acceptance,
        goal_settlement,
    })
}

fn parse_identity(
    dto: IdentityDto,
    request: &DagNodeReceiptGetRequest,
) -> Result<DagNodeReceiptIdentity, ForgeSourceError> {
    let activity_id = canonical_uuid(&dto.activity_id)?;
    let goal_id = canonical_uuid(&dto.goal_id)?;
    let node_id = canonical_uuid(&dto.node_id)?;
    let completion_request_id = canonical_uuid(&dto.completion_request_id)?;
    let execution_id = dto
        .execution_id
        .as_deref()
        .map(canonical_uuid)
        .transpose()?;
    let provider_snapshot_id = dto
        .provider_snapshot_id
        .as_deref()
        .map(canonical_uuid)
        .transpose()?;
    if dto.scope != request.scope
        || activity_id != request.activity_id
        || goal_id != request.goal_id
        || dto.expected_goal_created_at_ms != request.expected_goal_created_at_ms
        || dto.expected_goal_revision != request.expected_goal_revision
        || dto.dag_revision != request.dag_revision
        || node_id != request.node_id
        || dto.expected_node_revision != request.expected_node_revision
        || completion_request_id != request.completion_request_id
        || execution_id != request.execution_id
        || provider_snapshot_id != request.provider_snapshot_id
    {
        return Err(ForgeSourceError::Protocol);
    }
    Ok(DagNodeReceiptIdentity {
        scope: dto.scope,
        activity_id,
        goal_id,
        expected_goal_created_at_ms: dto.expected_goal_created_at_ms,
        expected_goal_revision: dto.expected_goal_revision,
        dag_revision: dto.dag_revision,
        node_id,
        expected_node_revision: dto.expected_node_revision,
        completion_request_id,
        execution_id,
        provider_snapshot_id,
    })
}

fn parse_receipt(
    dto: ReceiptDto,
    request: &DagNodeReceiptGetRequest,
) -> Result<DagNodeReceiptState, ForgeSourceError> {
    match dto {
        ReceiptDto::Absent => Ok(DagNodeReceiptState::Absent),
        ReceiptDto::Found {
            state,
            goal_created_at_ms,
            goal_lifetime_current,
            request_digest,
            observed_at_ms,
            completed_node_revision,
        } => {
            if !is_digest(&request_digest)
                || TimestampMillis::new(observed_at_ms).is_err()
                || goal_created_at_ms
                    .is_some_and(|created_at| created_at != request.expected_goal_created_at_ms)
            {
                return Err(ForgeSourceError::Protocol);
            }
            let goal_lifetime_current = goal_lifetime_current.unwrap_or(true);
            match (state, completed_node_revision) {
                (ReceiptStateDto::Pending, None) => Ok(DagNodeReceiptState::Pending {
                    request_digest,
                    observed_at_ms,
                    goal_lifetime_current,
                }),
                (ReceiptStateDto::Sealed, Some(revision))
                    if DagNodeRevision::new(revision).is_ok() =>
                {
                    Ok(DagNodeReceiptState::Sealed {
                        request_digest,
                        observed_at_ms,
                        completed_node_revision: revision,
                        goal_lifetime_current,
                    })
                }
                _ => Err(ForgeSourceError::Protocol),
            }
        }
    }
}

#[allow(clippy::too_many_lines)]
fn parse_node_acceptance(
    dto: NodeAcceptanceDto,
    request: &DagNodeReceiptGetRequest,
    receipt: &DagNodeReceiptState,
) -> Result<DagNodeAcceptance, ForgeSourceError> {
    match dto {
        NodeAcceptanceDto::Unknown { reason } => {
            validate_reason(&reason)?;
            Ok(DagNodeAcceptance::Unknown { reason })
        }
        NodeAcceptanceDto::Pending {
            reason,
            candidate_commit_oid,
            candidate_tree_blake3,
            candidate_file_count,
            gate_command_id,
            catalog_fingerprint,
        } => {
            validate_reason(&reason)?;
            validate_manifest(&candidate_commit_oid, &candidate_tree_blake3)?;
            if !valid_command_id(&gate_command_id)
                || !is_prefixed_or_hex_digest(&catalog_fingerprint)
                || !matches!(receipt, DagNodeReceiptState::Pending { .. })
            {
                return Err(ForgeSourceError::Protocol);
            }
            Ok(DagNodeAcceptance::Pending {
                reason,
                candidate_commit_oid,
                candidate_tree_blake3,
                candidate_file_count,
                gate_command_id,
                catalog_fingerprint,
            })
        }
        NodeAcceptanceDto::Rejected {
            reason,
            candidate_commit_oid,
            candidate_tree_blake3,
            candidate_file_count,
            gate_command_id,
            catalog_fingerprint,
            execution_id,
            violation_path,
        } => {
            validate_reason(&reason)?;
            validate_manifest(&candidate_commit_oid, &candidate_tree_blake3)?;
            let execution_id = execution_id.as_deref().map(canonical_uuid).transpose()?;
            if !valid_command_id(&gate_command_id)
                || !is_prefixed_or_hex_digest(&catalog_fingerprint)
                || violation_path.as_deref().is_some_and(|path| {
                    path.is_empty() || path.len() > 4096 || path.chars().any(char::is_control)
                })
                || matches!(receipt, DagNodeReceiptState::Absent)
            {
                return Err(ForgeSourceError::Protocol);
            }
            Ok(DagNodeAcceptance::Rejected {
                reason,
                candidate_commit_oid,
                candidate_tree_blake3,
                candidate_file_count,
                gate_command_id,
                catalog_fingerprint,
                execution_id,
                violation_path,
            })
        }
        NodeAcceptanceDto::Verified {
            declaration_version,
            gate_command_id,
            catalog_fingerprint,
            execution_id,
            verification_input_id,
            verification_input_fingerprint,
            input_commit_oid,
            input_tree_blake3,
            candidate_commit_oid,
            candidate_tree_blake3,
            candidate_file_count,
            declared_write_paths,
            accepted_at_ms,
        } => {
            let execution_id = canonical_uuid(&execution_id)?;
            let verification_input_id = canonical_uuid(&verification_input_id)?;
            validate_manifest(&input_commit_oid, &input_tree_blake3)?;
            validate_manifest(&candidate_commit_oid, &candidate_tree_blake3)?;
            if declaration_version == 0
                || !valid_command_id(&gate_command_id)
                || !is_prefixed_or_hex_digest(&catalog_fingerprint)
                || !is_prefixed_or_hex_digest(&verification_input_fingerprint)
                || Some(execution_id) != request.execution_id
                || TimestampMillis::new(accepted_at_ms).is_err()
                || declared_write_paths.len() > MAX_RECEIPT_PATHS
                || !matches!(
                    receipt,
                    DagNodeReceiptState::Sealed {
                        goal_lifetime_current: true,
                        ..
                    }
                )
            {
                return Err(ForgeSourceError::Protocol);
            }
            let mut seen_paths = BTreeSet::new();
            for path in &declared_write_paths {
                if !heterarchy_orchestration_operations::is_safe_relative_repo_path(path)
                    || !seen_paths.insert(path.as_str())
                {
                    return Err(ForgeSourceError::Protocol);
                }
            }
            Ok(DagNodeAcceptance::Verified {
                declaration_version,
                gate_command_id,
                catalog_fingerprint,
                execution_id,
                verification_input_id,
                verification_input_fingerprint,
                input_commit_oid,
                input_tree_blake3,
                candidate_commit_oid,
                candidate_tree_blake3,
                candidate_file_count,
                declared_write_paths,
                accepted_at_ms,
            })
        }
    }
}

fn valid_command_id(value: &str) -> bool {
    !value.is_empty() && value.len() <= 512 && !value.chars().any(char::is_control)
}

fn parse_node_state(
    dto: NodeStateDto,
    request: &DagNodeReceiptGetRequest,
    receipt: &DagNodeReceiptState,
) -> Result<DagNodeReceiptNodeState, ForgeSourceError> {
    match dto {
        NodeStateDto::Unknown { reason } => {
            validate_reason(&reason)?;
            Ok(DagNodeReceiptNodeState::Unknown { reason })
        }
        NodeStateDto::Found { node } => {
            let node_id = canonical_uuid(&node.node_id)?;
            let goal_id = canonical_uuid(&node.goal_id)?;
            let expected_revision = match receipt {
                DagNodeReceiptState::Pending { .. } => request.expected_node_revision,
                DagNodeReceiptState::Sealed {
                    completed_node_revision,
                    ..
                } => *completed_node_revision,
                DagNodeReceiptState::Absent => return Err(ForgeSourceError::Protocol),
            };
            if node_id != request.node_id
                || goal_id != request.goal_id
                || node.dag_revision != request.dag_revision
                || node.node_revision != expected_revision
                || TimestampMillis::new(node.updated_at_ms).is_err()
                || node.state.trim().is_empty()
                || node.state.len() > 512
                || node.lifecycle_reason.as_ref().is_some_and(|reason| {
                    reason.len() > 512 || reason.chars().any(char::is_control)
                })
            {
                return Err(ForgeSourceError::Protocol);
            }
            Ok(DagNodeReceiptNodeState::Found(DagNodeState {
                node_id,
                goal_id,
                dag_revision: node.dag_revision,
                node_revision: node.node_revision,
                state: node.state,
                lifecycle: node.lifecycle.into(),
                lifecycle_reason: node.lifecycle_reason,
                updated_at_ms: node.updated_at_ms,
            }))
        }
    }
}

fn parse_provider_snapshot(
    dto: ProviderSnapshotDto,
    expected: Option<Uuid>,
) -> Result<Option<Uuid>, ForgeSourceError> {
    let observed = match dto {
        ProviderSnapshotDto::Absent => None,
        ProviderSnapshotDto::CallerCorrelation {
            snapshot_id,
            trust: ProviderSnapshotTrustDto::Unverified,
        } => Some(canonical_uuid(&snapshot_id)?),
    };
    if observed != expected {
        return Err(ForgeSourceError::Protocol);
    }
    Ok(observed)
}

fn parse_attempt(
    dto: AttemptDto,
    request: &DagNodeReceiptGetRequest,
    has_receipt: bool,
) -> Result<DagNodeReceiptAttempt, ForgeSourceError> {
    match dto {
        AttemptDto::Unknown {
            reason,
            provider_snapshot,
        } => {
            validate_reason(&reason)?;
            let provider_snapshot_id = match (
                has_receipt,
                reason.as_str(),
                provider_snapshot,
                request.execution_id,
            ) {
                (false, _, None, _) => None,
                (true, "forge_execution_id_absent", Some(snapshot), None) => {
                    parse_provider_snapshot(snapshot, request.provider_snapshot_id)?
                }
                _ => return Err(ForgeSourceError::Protocol),
            };
            Ok(DagNodeReceiptAttempt::Unknown {
                reason,
                provider_snapshot_id,
            })
        }
        AttemptDto::ForgeExecution {
            execution_id,
            provider_snapshot,
        } => {
            if !has_receipt {
                return Err(ForgeSourceError::Protocol);
            }
            let execution_id = canonical_uuid(&execution_id)?;
            if Some(execution_id) != request.execution_id {
                return Err(ForgeSourceError::Protocol);
            }
            let provider_snapshot_id =
                parse_provider_snapshot(provider_snapshot, request.provider_snapshot_id)?;
            Ok(DagNodeReceiptAttempt::ForgeExecution {
                execution_id,
                provider_snapshot_id,
            })
        }
    }
}

fn parse_execution(
    dto: ExecutionDto,
    request: &DagNodeReceiptGetRequest,
) -> Result<DagExecutionReadback, ForgeSourceError> {
    match dto {
        ExecutionDto::Absent => {
            if request.execution_id.is_some() {
                return Err(ForgeSourceError::Protocol);
            }
            Ok(DagExecutionReadback::Absent)
        }
        ExecutionDto::Unknown { reason } => {
            validate_reason(&reason)?;
            Ok(DagExecutionReadback::Unknown { reason })
        }
        ExecutionDto::Found {
            record,
            stdout_capture,
        } => {
            let Some(expected_execution_id) = request.execution_id else {
                return Err(ForgeSourceError::Protocol);
            };
            let record = parse_execution_record(record, request, expected_execution_id)?;
            let stdout_capture = parse_stdout_capture(stdout_capture)?;
            Ok(DagExecutionReadback::Found {
                record,
                stdout_capture,
            })
        }
    }
}

fn parse_execution_record(
    dto: ExecutionRecordDto,
    request: &DagNodeReceiptGetRequest,
    expected_execution_id: Uuid,
) -> Result<DagExecutionRecord, ForgeSourceError> {
    let execution_id = canonical_uuid(&dto.execution_id)?;
    let workspace_id = canonical_uuid(&dto.workspace_id)?;
    let activity_id = canonical_uuid(&dto.activity_id)?;
    let created_at =
        TimestampMillis::new(dto.created_at_ms).map_err(|_| ForgeSourceError::Protocol)?;
    let updated_at =
        TimestampMillis::new(dto.updated_at_ms).map_err(|_| ForgeSourceError::Protocol)?;
    if execution_id != expected_execution_id
        || workspace_id != request.scope.workspace_id
        || activity_id != request.activity_id
        || !is_digest(&dto.request_digest)
        || dto.revision <= 0
        || dto.timeout_ms == 0
        || dto.output_limit == 0
        || updated_at < created_at
        || dto
            .cwd_base64
            .as_ref()
            .is_some_and(|path| path.len() > 8192 || path.chars().any(char::is_control))
    {
        return Err(ForgeSourceError::Protocol);
    }
    if let Some(cwd) = dto.cwd_base64.as_deref() {
        let decoded = BASE64_STANDARD
            .decode(cwd)
            .map_err(|_| ForgeSourceError::Protocol)?;
        if BASE64_STANDARD.encode(&decoded) != cwd {
            return Err(ForgeSourceError::Protocol);
        }
    }
    let expected_terminal = matches!(
        dto.state,
        ExecutionStateDto::Completed
            | ExecutionStateDto::Failed
            | ExecutionStateDto::TimedOut
            | ExecutionStateDto::Cancelled
            | ExecutionStateDto::Interrupted
    );
    if dto.terminal != expected_terminal || dto.terminal != dto.outcome.is_some() {
        return Err(ForgeSourceError::Protocol);
    }
    let provenance = dto
        .provenance
        .map(|value| parse_provenance(value, request))
        .transpose()?;
    let verification = dto
        .verification
        .map(|value| parse_verification(value, request, execution_id))
        .transpose()?;
    Ok(DagExecutionRecord {
        execution_id,
        workspace_id,
        activity_id,
        mode: dto.mode.into(),
        cwd_base64: dto.cwd_base64,
        timeout_ms: dto.timeout_ms,
        output_limit: dto.output_limit,
        permissions: ForgeExecutionPermissions {
            workspace_read: dto.permissions.workspace_read,
            workspace_write: dto.permissions.workspace_write,
            network: dto.permissions.network,
        },
        state: dto.state.into(),
        revision: dto.revision,
        created_at_ms: dto.created_at_ms,
        updated_at_ms: dto.updated_at_ms,
        terminal: dto.terminal,
        request_digest: dto.request_digest,
        failure_code: dto.failure_code.map(Into::into),
        outcome: dto.outcome.map(parse_execution_outcome).transpose()?,
        provenance,
        verification,
    })
}

fn parse_execution_outcome(
    dto: ExecutionOutcomeDto,
) -> Result<ForgeExecutionOutcome, ForgeSourceError> {
    let stdout = parse_output_summary(dto.stdout)?;
    let stderr = parse_output_summary(dto.stderr)?;
    Ok(ForgeExecutionOutcome {
        status: dto.status.into(),
        exit_code: dto.exit_code,
        signal: dto.signal,
        duration_ms: dto.duration_ms,
        stdout,
        stderr,
    })
}

fn parse_output_summary(
    dto: ExecutionOutputSummaryDto,
) -> Result<ForgeExecutionOutputSummary, ForgeSourceError> {
    if dto.retained_bytes > dto.total_bytes {
        return Err(ForgeSourceError::Protocol);
    }
    Ok(ForgeExecutionOutputSummary {
        retained_bytes: dto.retained_bytes,
        total_bytes: dto.total_bytes,
        truncated: dto.truncated,
    })
}

fn parse_provenance(
    dto: ExecutionProvenanceDto,
    request: &DagNodeReceiptGetRequest,
) -> Result<ForgeExecutionProvenance, ForgeSourceError> {
    let session_id = dto.session_id.as_deref().map(canonical_uuid).transpose()?;
    let agent_id = canonical_uuid(&dto.agent_id)?;
    let goal_id = canonical_uuid(&dto.goal_id)?;
    let node_id = canonical_uuid(&dto.node_id)?;
    if agent_id.is_nil()
        || dto.agent_revision <= 0
        || goal_id != request.goal_id
        || dto.goal_revision != request.expected_goal_revision
        || dto.dag_revision != request.dag_revision
        || node_id != request.node_id
        || dto.node_revision != request.expected_node_revision
        || dto.command_id.is_empty()
        || dto.command_id.len() > 512
        || dto.command_id.chars().any(char::is_control)
    {
        return Err(ForgeSourceError::Protocol);
    }
    let principal = match dto.principal {
        ExecutionPrincipalDto::TrustedStdio => ForgeExecutionPrincipal::TrustedStdio,
        ExecutionPrincipalDto::DirectToken { token_id } => ForgeExecutionPrincipal::DirectToken {
            token_id: canonical_uuid(&token_id)?,
        },
        ExecutionPrincipalDto::OAuthGrant { grant_id } => ForgeExecutionPrincipal::OAuthGrant {
            grant_id: canonical_uuid(&grant_id)?,
        },
    };
    let project_command = dto
        .project_command
        .map(|command| {
            if command.catalog_fingerprint.is_empty()
                || command.catalog_fingerprint.len() > 256
                || command.catalog_fingerprint.chars().any(char::is_control)
            {
                return Err(ForgeSourceError::Protocol);
            }
            Ok(ForgeProjectCommand {
                class: command.class.into(),
                catalog_fingerprint: command.catalog_fingerprint,
            })
        })
        .transpose()?;
    Ok(ForgeExecutionProvenance {
        session_id,
        agent_id,
        agent_revision: dto.agent_revision,
        principal,
        goal_id,
        goal_revision: dto.goal_revision,
        dag_revision: dto.dag_revision,
        node_id,
        node_revision: dto.node_revision,
        command_id: dto.command_id,
        project_command,
    })
}

fn parse_verification(
    dto: VerificationEvidenceDto,
    request: &DagNodeReceiptGetRequest,
    execution_id: Uuid,
) -> Result<ForgeVerificationEvidence, ForgeSourceError> {
    let verification_execution_id = canonical_uuid(&dto.execution_id)?;
    let workspace_id = canonical_uuid(&dto.workspace_id)?;
    let input_id = canonical_uuid(&dto.input.input_id)?;
    let created =
        TimestampMillis::new(dto.created_at_ms).map_err(|_| ForgeSourceError::Protocol)?;
    let updated =
        TimestampMillis::new(dto.updated_at_ms).map_err(|_| ForgeSourceError::Protocol)?;
    if verification_execution_id != execution_id
        || workspace_id != request.scope.workspace_id
        || dto.revision <= 0
        || input_id.is_nil()
        || !is_prefixed_or_hex_digest(&dto.input.fingerprint)
        || updated < created
        || dto
            .output_fingerprint
            .as_ref()
            .is_some_and(|value| !is_prefixed_or_hex_digest(value))
        || dto
            .catalog_fingerprint
            .as_ref()
            .is_some_and(|value| value.is_empty() || value.len() > 256)
        || dto.requirements.len() > MAX_DAG_NODES
    {
        return Err(ForgeSourceError::Protocol);
    }
    let mut requirement_indices = BTreeSet::new();
    let mut requirements = Vec::with_capacity(dto.requirements.len());
    for requirement in dto.requirements {
        let requirement_execution_id = canonical_uuid(&requirement.execution_id)?;
        let goal_id = canonical_uuid(&requirement.goal_id)?;
        if requirement_execution_id != execution_id
            || goal_id != request.goal_id
            || requirement.goal_revision != request.expected_goal_revision
            || !requirement_indices.insert(requirement.requirement_index)
        {
            return Err(ForgeSourceError::Protocol);
        }
        requirements.push(ForgeVerificationRequirement {
            execution_id: requirement_execution_id,
            goal_id,
            goal_revision: requirement.goal_revision,
            requirement_index: requirement.requirement_index,
        });
    }
    Ok(ForgeVerificationEvidence {
        execution_id,
        workspace_id,
        revision: dto.revision,
        created_at_ms: dto.created_at_ms,
        updated_at_ms: dto.updated_at_ms,
        state: dto.state.into(),
        disposition: dto.disposition.map(Into::into),
        output_integrity: dto.output_integrity.map(Into::into),
        output_fingerprint: dto.output_fingerprint,
        catalog_fingerprint: dto.catalog_fingerprint,
        input: ForgeVerificationInput {
            input_id,
            fingerprint: dto.input.fingerprint,
            policy: dto.input.policy,
            file_count: dto.input.file_count,
            total_bytes: dto.input.total_bytes,
        },
        requirements,
    })
}

fn parse_stdout_capture(dto: StdoutCaptureDto) -> Result<DagStdoutCapture, ForgeSourceError> {
    match dto {
        StdoutCaptureDto::Unknown { reason } => {
            validate_reason(&reason)?;
            Ok(DagStdoutCapture::Unknown { reason })
        }
        StdoutCaptureDto::Complete {
            digest_algorithm,
            digest,
            captured_bytes,
            total_bytes,
            truncated,
        } => parse_stdout_summary(
            DagStdoutCaptureKind::Complete,
            digest_algorithm.into(),
            digest,
            captured_bytes,
            total_bytes,
            truncated,
        ),
        StdoutCaptureDto::CapturedPrefix {
            digest_algorithm,
            digest,
            captured_bytes,
            total_bytes,
            truncated,
        } => parse_stdout_summary(
            DagStdoutCaptureKind::CapturedPrefix,
            digest_algorithm.into(),
            digest,
            captured_bytes,
            total_bytes,
            truncated,
        ),
    }
}

fn parse_stdout_summary(
    kind: DagStdoutCaptureKind,
    digest_algorithm: DagDigestAlgorithm,
    digest: String,
    captured_bytes: u64,
    total_bytes: u64,
    truncated: bool,
) -> Result<DagStdoutCapture, ForgeSourceError> {
    let prefix = kind == DagStdoutCaptureKind::CapturedPrefix;
    if !is_digest(&digest)
        || captured_bytes > total_bytes
        || truncated != prefix
        || (prefix && captured_bytes == total_bytes)
        || (!prefix && captured_bytes != total_bytes)
    {
        return Err(ForgeSourceError::Protocol);
    }
    Ok(DagStdoutCapture::Captured {
        kind,
        digest_algorithm,
        digest,
        captured_bytes,
        total_bytes,
        truncated,
    })
}

fn parse_handoff(dto: HandoffDto) -> Result<DagNodeReceiptHandoff, ForgeSourceError> {
    match dto {
        HandoffDto::Pending => Ok(DagNodeReceiptHandoff::Pending),
        HandoffDto::Unknown { reason } => {
            validate_reason(&reason)?;
            Ok(DagNodeReceiptHandoff::Unknown { reason })
        }
        HandoffDto::Found {
            preimage_source,
            preimage_is_live_write_authority,
            input_manifest,
            output_manifest,
            upserted_paths,
            deleted_paths,
            live_application_binding,
        } => {
            if preimage_source != PreimageSourceDto::NodeWorkspaceInputManifest
                || preimage_is_live_write_authority
                || live_application_binding.kind != LiveApplicationBindingKindDto::Unknown
            {
                return Err(ForgeSourceError::Protocol);
            }
            let input = parse_tree_manifest(input_manifest, None)?;
            let (output, completed_at_ms) = parse_output_manifest(output_manifest)?;
            let upserted_paths = parse_changed_paths(upserted_paths, false)?;
            let deleted_paths = parse_changed_paths(deleted_paths, true)?;
            let mut paths = BTreeSet::new();
            for entry in upserted_paths
                .entries()
                .iter()
                .chain(deleted_paths.entries())
            {
                let decoded = decode_receipt_path(entry.path_base64())?;
                if !paths.insert(decoded) {
                    return Err(ForgeSourceError::Protocol);
                }
            }
            Ok(DagNodeReceiptHandoff::Found {
                preimage_source: "node_workspace_input_manifest".to_owned(),
                preimage_is_live_write_authority,
                input,
                output,
                completed_at_ms,
                upserted_paths,
                deleted_paths,
                live_application_binding_unknown: true,
            })
        }
    }
}

fn parse_tree_manifest(
    dto: TreeManifestDto,
    completed_at_ms: Option<i64>,
) -> Result<DagTreeManifest, ForgeSourceError> {
    validate_manifest(&dto.commit_oid, &dto.tree_blake3)?;
    Ok(DagTreeManifest {
        commit_oid: dto.commit_oid,
        tree_blake3: dto.tree_blake3,
        file_count: dto.file_count,
        completed_at_ms,
    })
}
fn parse_output_manifest(
    dto: OutputManifestDto,
) -> Result<(DagTreeManifest, i64), ForgeSourceError> {
    if TimestampMillis::new(dto.completed_at_ms).is_err() {
        return Err(ForgeSourceError::Protocol);
    }
    let completed_at_ms = dto.completed_at_ms;
    let manifest = parse_tree_manifest(
        TreeManifestDto {
            commit_oid: dto.commit_oid,
            tree_blake3: dto.tree_blake3,
            file_count: dto.file_count,
        },
        None,
    )?;
    Ok((manifest, completed_at_ms))
}
fn validate_manifest(commit_oid: &str, digest: &str) -> Result<(), ForgeSourceError> {
    if commit_oid.is_empty()
        || commit_oid.len() > 128
        || commit_oid.chars().any(char::is_control)
        || !is_digest(digest)
    {
        return Err(ForgeSourceError::Protocol);
    }
    Ok(())
}
fn parse_changed_paths(
    dto: ChangedPathsDto,
    deleted: bool,
) -> Result<DagChangedPaths, ForgeSourceError> {
    if dto.encoding != ChangedPathEncodingDto::Base64Utf8Path
        || dto.entries.len() > MAX_RECEIPT_PATHS
        || dto.count < dto.entries.len() as u64
        || dto.truncated != (dto.count > dto.entries.len() as u64)
    {
        return Err(ForgeSourceError::Protocol);
    }
    let mut seen = BTreeSet::new();
    let mut entries = Vec::with_capacity(dto.entries.len());
    for entry in dto.entries {
        let path = decode_receipt_path(&entry.path_base64)?;
        if !seen.insert(path) || entry.before == entry.after {
            return Err(ForgeSourceError::Protocol);
        }
        let before = parse_file_state(entry.before)?;
        let after = parse_file_state(entry.after)?;
        if deleted != matches!(after, DagManifestFileState::Absent) {
            return Err(ForgeSourceError::Protocol);
        }
        entries.push(DagManifestFileChange {
            path_base64: entry.path_base64,
            before,
            after,
        });
    }
    Ok(DagChangedPaths {
        entries,
        count: dto.count,
        truncated: dto.truncated,
    })
}
fn parse_file_state(dto: FileStateDto) -> Result<DagManifestFileState, ForgeSourceError> {
    match dto {
        FileStateDto::Absent => Ok(DagManifestFileState::Absent),
        FileStateDto::File {
            content_blake3,
            mode,
        } => {
            if !is_digest(&content_blake3) || mode > 0o7777 {
                return Err(ForgeSourceError::Protocol);
            }
            Ok(DagManifestFileState::File {
                content_blake3,
                mode,
            })
        }
    }
}
fn decode_receipt_path(encoded: &str) -> Result<String, ForgeSourceError> {
    if encoded.is_empty() || encoded.len() > 8192 {
        return Err(ForgeSourceError::Protocol);
    }
    let bytes = BASE64_STANDARD
        .decode(encoded)
        .map_err(|_| ForgeSourceError::Protocol)?;
    if BASE64_STANDARD.encode(&bytes) != encoded {
        return Err(ForgeSourceError::Protocol);
    }
    let path = String::from_utf8(bytes).map_err(|_| ForgeSourceError::Protocol)?;
    if !heterarchy_orchestration_operations::is_safe_relative_repo_path(&path) {
        return Err(ForgeSourceError::Protocol);
    }
    Ok(path)
}

fn parse_goal_settlement(
    dto: GoalSettlementDto,
    request: &DagNodeReceiptGetRequest,
) -> Result<DagGoalSettlement, ForgeSourceError> {
    match dto {
        GoalSettlementDto::Absent {
            scope: GoalSettlementScopeDto::GoalDagRevision,
            attempt_proof,
        } => {
            if attempt_proof {
                return Err(ForgeSourceError::Protocol);
            }
            Ok(DagGoalSettlement {
                kind: DagGoalSettlementState::Absent,
                attempt_proof,
                settlement_id: None,
                state: None,
                settled_at_ms: None,
                terminal_sink_node_ids: Vec::new(),
                requested_node_is_terminal_sink: None,
                settled_tree_blake3: None,
                settled_file_count: None,
            })
        }
        GoalSettlementDto::Unknown {
            scope: GoalSettlementScopeDto::GoalDagRevision,
            attempt_proof,
            reason,
        } => {
            validate_reason(&reason)?;
            if attempt_proof {
                return Err(ForgeSourceError::Protocol);
            }
            Ok(DagGoalSettlement {
                kind: DagGoalSettlementState::Absent,
                attempt_proof,
                settlement_id: None,
                state: None,
                settled_at_ms: None,
                terminal_sink_node_ids: Vec::new(),
                requested_node_is_terminal_sink: None,
                settled_tree_blake3: None,
                settled_file_count: None,
            })
        }
        GoalSettlementDto::Found {
            scope: GoalSettlementScopeDto::GoalDagRevision,
            attempt_proof,
            settlement_id,
            state,
            settled_at_ms,
            terminal_sink_node_ids,
            requested_node_is_terminal_sink,
            settled_tree_blake3,
            settled_file_count,
        } => {
            let sink_count = terminal_sink_node_ids.len();
            let sinks = terminal_sink_node_ids.into_iter().collect::<BTreeSet<_>>();
            if attempt_proof
                || settlement_id.is_nil()
                || state.is_empty()
                || state.len() > 128
                || state.chars().any(char::is_control)
                || TimestampMillis::new(settled_at_ms).is_err()
                || sinks.len() != sink_count
                || sinks.len() > MAX_DAG_NODES
                || requested_node_is_terminal_sink != sinks.contains(&request.node_id)
                || !is_digest(&settled_tree_blake3)
            {
                return Err(ForgeSourceError::Protocol);
            }
            Ok(DagGoalSettlement {
                kind: DagGoalSettlementState::Found,
                attempt_proof,
                settlement_id: Some(settlement_id),
                state: Some(state),
                settled_at_ms: Some(settled_at_ms),
                terminal_sink_node_ids: sinks.into_iter().collect(),
                requested_node_is_terminal_sink: Some(requested_node_is_terminal_sink),
                settled_tree_blake3: Some(settled_tree_blake3),
                settled_file_count: Some(settled_file_count),
            })
        }
    }
}
fn validate_reason(reason: &str) -> Result<(), ForgeSourceError> {
    if reason.is_empty()
        || reason.len() > MAX_RECEIPT_REASON_BYTES
        || reason.chars().any(char::is_control)
    {
        return Err(ForgeSourceError::Protocol);
    }
    Ok(())
}

impl From<ExecutionStateDto> for ForgeExecutionState {
    fn from(value: ExecutionStateDto) -> Self {
        match value {
            ExecutionStateDto::Starting => Self::Starting,
            ExecutionStateDto::Running => Self::Running,
            ExecutionStateDto::Completed => Self::Completed,
            ExecutionStateDto::Failed => Self::Failed,
            ExecutionStateDto::TimedOut => Self::TimedOut,
            ExecutionStateDto::Cancelled => Self::Cancelled,
            ExecutionStateDto::Interrupted => Self::Interrupted,
        }
    }
}
impl From<ExecutionCompletionDto> for ForgeExecutionCompletion {
    fn from(value: ExecutionCompletionDto) -> Self {
        match value {
            ExecutionCompletionDto::Exited => Self::Exited,
            ExecutionCompletionDto::TimedOut => Self::TimedOut,
            ExecutionCompletionDto::Cancelled => Self::Cancelled,
        }
    }
}
impl From<ExecutionModeDto> for ForgeExecutionMode {
    fn from(value: ExecutionModeDto) -> Self {
        match value {
            ExecutionModeDto::Shell => Self::Shell,
            ExecutionModeDto::Structured => Self::Structured,
        }
    }
}
impl From<ExecutionFailureCodeDto> for ForgeExecutionFailureCode {
    fn from(value: ExecutionFailureCodeDto) -> Self {
        match value {
            ExecutionFailureCodeDto::Admission => Self::Admission,
            ExecutionFailureCodeDto::SandboxUnavailable => Self::SandboxUnavailable,
            ExecutionFailureCodeDto::InvalidWorkingDirectory => Self::InvalidWorkingDirectory,
            ExecutionFailureCodeDto::ProcessSpawn => Self::ProcessSpawn,
            ExecutionFailureCodeDto::Supervision => Self::Supervision,
        }
    }
}
impl From<ProjectCommandClassDto> for ForgeProjectCommandClass {
    fn from(value: ProjectCommandClassDto) -> Self {
        match value {
            ProjectCommandClassDto::Verify => Self::Verify,
            ProjectCommandClassDto::GeneratedPackage => Self::GeneratedPackage,
        }
    }
}
impl From<DagLifecycleDto> for ForgeDagNodeLifecycle {
    fn from(value: DagLifecycleDto) -> Self {
        match value {
            DagLifecycleDto::Pending => Self::Pending,
            DagLifecycleDto::Active => Self::Active,
            DagLifecycleDto::Blocked => Self::Blocked,
            DagLifecycleDto::Completed => Self::Completed,
            DagLifecycleDto::Failed => Self::Failed,
            DagLifecycleDto::Skipped => Self::Skipped,
            DagLifecycleDto::Cancelled => Self::Cancelled,
        }
    }
}
impl From<VerificationStateDto> for ForgeVerificationState {
    fn from(value: VerificationStateDto) -> Self {
        match value {
            VerificationStateDto::Starting => Self::Starting,
            VerificationStateDto::Terminal => Self::Terminal,
        }
    }
}
impl From<VerificationDispositionDto> for ForgeVerificationDisposition {
    fn from(value: VerificationDispositionDto) -> Self {
        match value {
            VerificationDispositionDto::Accepted => Self::Accepted,
            VerificationDispositionDto::Rejected => Self::Rejected,
            VerificationDispositionDto::Incomplete => Self::Incomplete,
            VerificationDispositionDto::RecoveryRequired => Self::RecoveryRequired,
        }
    }
}
impl From<VerificationOutputIntegrityDto> for ForgeVerificationOutputIntegrity {
    fn from(value: VerificationOutputIntegrityDto) -> Self {
        match value {
            VerificationOutputIntegrityDto::Complete => Self::Complete,
            VerificationOutputIntegrityDto::Gapped => Self::Gapped,
            VerificationOutputIntegrityDto::Truncated => Self::Truncated,
            VerificationOutputIntegrityDto::GappedAndTruncated => Self::GappedAndTruncated,
        }
    }
}

impl From<DigestAlgorithmDto> for DagDigestAlgorithm {
    fn from(value: DigestAlgorithmDto) -> Self {
        match value {
            DigestAlgorithmDto::Blake3 => Self::Blake3,
            DigestAlgorithmDto::Sha256 => Self::Sha256,
        }
    }
}

fn is_digest(value: &str) -> bool {
    value.len() == 64
        && value
            .bytes()
            .all(|byte| byte.is_ascii_digit() || (b'a'..=b'f').contains(&byte))
}

fn is_prefixed_or_hex_digest(value: &str) -> bool {
    is_digest(value) || value.strip_prefix("blake3-256:").is_some_and(is_digest)
}

#[cfg(test)]
mod tests {
    use super::*;
    use forge_backend::ops::{LocatorDto, ScopeDto};

    fn request() -> DagNodeReceiptGetRequest {
        DagNodeReceiptGetRequest {
            scope: ScopeDto {
                workspace_id: Uuid::from_u128(0xa801),
                workspace_revision: 8,
                locator: LocatorDto {
                    location_id: Uuid::from_u128(0xa802),
                    expected_revision: 5,
                    relative_root: "demo".to_owned(),
                },
            },
            activity_id: Uuid::from_u128(0xa803),
            goal_id: Uuid::from_u128(0xa804),
            expected_goal_created_at_ms: 9,
            expected_goal_revision: 2,
            dag_revision: 4,
            node_id: Uuid::from_u128(0xa805),
            expected_node_revision: 3,
            completion_request_id: Uuid::from_u128(0xa806),
            execution_id: None,
            provider_snapshot_id: None,
        }
    }

    fn receipt_request() -> DagNodeReceiptGetRequest {
        let mut request = request();
        request.execution_id = Some(Uuid::from_u128(0xa807));
        request.provider_snapshot_id = Some(Uuid::from_u128(0xa808));
        request
    }

    fn identity(request: &DagNodeReceiptGetRequest) -> Value {
        json!({
            "scope": scope_json(&request.scope),
            "activity_id": request.activity_id,
            "goal_id": request.goal_id,
            "expected_goal_created_at_ms": request.expected_goal_created_at_ms,
            "expected_goal_revision": request.expected_goal_revision,
            "dag_revision": request.dag_revision,
            "node_id": request.node_id,
            "expected_node_revision": request.expected_node_revision,
            "completion_request_id": request.completion_request_id,
            "execution_id": request.execution_id,
            "provider_snapshot_id": request.provider_snapshot_id
        })
    }

    fn no_node() -> Value {
        json!({"kind":"unknown","reason":"no_forge_receipt"})
    }

    fn no_goal_settlement() -> Value {
        json!({"kind":"absent","scope":"goal_dag_revision","attempt_proof":false})
    }

    fn no_acceptance() -> Value {
        json!({"kind":"unknown","reason":"no_node_scoped_gate_receipt"})
    }

    fn absent_readback(request: &DagNodeReceiptGetRequest) -> Value {
        json!({
            "schema_version":1,
            "identity":identity(request),
            "receipt":{"kind":"absent"},
            "node_state":no_node(),
            "attempt":{"kind":"unknown","reason":"no_forge_receipt"},
            "execution":{"kind":"unknown","reason":"no_forge_receipt"},
            "handoff":{"kind":"unknown","reason":"no_forge_receipt"},
            "node_acceptance":no_acceptance(),
            "goal_settlement":no_goal_settlement()
        })
    }

    fn node_state(request: &DagNodeReceiptGetRequest, revision: i64, lifecycle: &str) -> Value {
        json!({"kind":"found","node":{
            "node_id":request.node_id,
            "state":"Completed",
            "goal_id":request.goal_id,
            "dag_revision":request.dag_revision,
            "node_revision":revision,
            "lifecycle":lifecycle,
            "lifecycle_reason":null,
            "updated_at_ms":30
        }})
    }

    fn execution_record(request: &DagNodeReceiptGetRequest) -> Result<Value, &'static str> {
        let execution_id = request.execution_id.ok_or("execution selector")?;
        Ok(json!({
            "execution_id":execution_id,
            "workspace_id":request.scope.workspace_id,
            "activity_id":request.activity_id,
            "mode":"structured",
            "request_digest":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "cwd_base64":null,
            "timeout_ms":1000,
            "output_limit":4096,
            "permissions":{"workspace_read":true,"workspace_write":true,"network":false},
            "state":"completed",
            "revision":2,
            "created_at_ms":10,
            "updated_at_ms":20,
            "terminal":true,
            "failure_code":null,
            "outcome":{"status":"exited","exit_code":0,"signal":null,"duration_ms":10,
                "stdout":{"retained_bytes":1,"total_bytes":1,"truncated":false},
                "stderr":{"retained_bytes":0,"total_bytes":0,"truncated":false}},
            "provenance":{"session_id":null,"agent_id":Uuid::from_u128(0xa809),"agent_revision":1,
                "principal":{"kind":"trusted_stdio"},"goal_id":request.goal_id,"goal_revision":request.expected_goal_revision,
                "dag_revision":request.dag_revision,"node_id":request.node_id,"node_revision":request.expected_node_revision,
                "command_id":"verify","project_command":null},
            "verification":{"execution_id":execution_id,"workspace_id":request.scope.workspace_id,"revision":1,
                "created_at_ms":11,"updated_at_ms":19,"state":"terminal","disposition":"accepted",
                "output_integrity":"complete","output_fingerprint":"bbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbbb",
                "catalog_fingerprint":null,
                "input":{"input_id":Uuid::from_u128(0xa80a),"fingerprint":"cccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccccc",
                    "policy":1,"file_count":1,"total_bytes":4},
                "requirements":[{"execution_id":execution_id,"goal_id":request.goal_id,
                    "goal_revision":request.expected_goal_revision,"requirement_index":0}]}
        }))
    }

    fn sealed_readback(request: &DagNodeReceiptGetRequest) -> Result<Value, &'static str> {
        let execution_id = request.execution_id.ok_or("execution selector")?;
        let snapshot_id = request.provider_snapshot_id.ok_or("snapshot selector")?;
        let digest = "dddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddddd";
        Ok(json!({
            "schema_version":1,
            "identity":identity(request),
            "receipt":{"kind":"found","state":"sealed","request_digest":digest,"observed_at_ms":31,
                "completed_node_revision":4},
            "node_state":node_state(request,4,"completed"),
            "attempt":{"kind":"forge_execution","execution_id":execution_id,"provider_snapshot":{
                "kind":"caller_correlation","snapshot_id":snapshot_id,"trust":"unverified"}},
            "execution":{"kind":"found","record":execution_record(request)?,"stdout_capture":{
                "kind":"complete","digest_algorithm":"blake3",
                "digest":"eeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeeee",
                "captured_bytes":1,"total_bytes":1,"truncated":false}},
            "handoff":{"kind":"found","preimage_source":"node_workspace_input_manifest",
                "preimage_is_live_write_authority":false,
                "input_manifest":{"commit_oid":"input-oid","tree_blake3":digest,"file_count":1},
                "output_manifest":{"commit_oid":"output-oid","tree_blake3":digest,"file_count":1,"completed_at_ms":32},
                "upserted_paths":{"encoding":"base64_utf8_path","entries":[{
                    "path_base64":"c3JjL2ZpbGUucnM=",
                    "before":{"kind":"absent"},
                    "after":{"kind":"file","content_blake3":digest,"mode":420}
                }],"count":1,"truncated":false},
                "deleted_paths":{"encoding":"base64_utf8_path","entries":[{
                    "path_base64":"c3JjL2RlbGV0ZWQucnM=",
                    "before":{"kind":"file","content_blake3":digest,"mode":420},
                    "after":{"kind":"absent"}
                }],"count":1,"truncated":false},
                "live_application_binding":{"kind":"unknown"}},
            "node_acceptance":no_acceptance(),
            "goal_settlement":{"kind":"found","scope":"goal_dag_revision","attempt_proof":false,
                "settlement_id":Uuid::from_u128(0xa80b),"state":"settled","settled_at_ms":40,
                "terminal_sink_node_ids":[request.node_id],"requested_node_is_terminal_sink":true,
                "settled_tree_blake3":digest,"settled_file_count":1}
        }))
    }

    #[test]
    fn staged_absent_and_pending_shapes_remain_unsealed() -> Result<(), Box<dyn std::error::Error>>
    {
        let request = request();
        let absent = parse_readback(absent_readback(&request), &request)?;
        assert!(matches!(absent.receipt(), DagNodeReceiptState::Absent));
        assert!(
            matches!(absent.attempt(), DagNodeReceiptAttempt::Unknown { reason, provider_snapshot_id: None } if reason == "no_forge_receipt")
        );
        assert!(
            matches!(absent.execution(), DagExecutionReadback::Unknown { reason } if reason == "no_forge_receipt")
        );
        assert_eq!(
            absent.goal_settlement().kind(),
            DagGoalSettlementState::Absent
        );
        assert!(!absent.goal_settlement().attempt_proof());

        let mut pending_request = request.clone();
        pending_request.provider_snapshot_id = None;
        let mut pending = absent_readback(&pending_request);
        pending["receipt"] = json!({"kind":"found","state":"pending",
            "request_digest":"aaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaaa",
            "observed_at_ms":10,"completed_node_revision":null});
        pending["node_state"] = node_state(
            &pending_request,
            pending_request.expected_node_revision,
            "active",
        );
        pending["attempt"] = json!({"kind":"unknown","reason":"forge_execution_id_absent","provider_snapshot":{"kind":"absent"}});
        pending["execution"] = json!({"kind":"absent"});
        pending["handoff"] = json!({"kind":"pending"});
        let pending = parse_readback(pending, &pending_request)?;
        assert!(matches!(
            pending.receipt(),
            DagNodeReceiptState::Pending { .. }
        ));
        assert!(matches!(pending.handoff(), DagNodeReceiptHandoff::Pending));
        Ok(())
    }

    #[test]
    fn source_absence_matches_the_composed_http_scope_generation_and_selectors()
    -> Result<(), Box<dyn std::error::Error>> {
        let mut request = request();
        request.scope.locator.relative_root = "demo-ws".to_owned();
        request.activity_id = Uuid::from_u128(0xa803);
        request.goal_id = Uuid::from_u128(0xa804);
        request.expected_goal_created_at_ms = 11;
        request.expected_goal_revision = 2;
        request.dag_revision = 4;
        request.node_id = Uuid::from_u128(0xa80c);
        request.expected_node_revision = 3;
        request.completion_request_id = Uuid::from_u128(0xa80b);
        let readback = parse_readback(absent_readback(&request), &request)?;
        assert!(matches!(readback.receipt(), DagNodeReceiptState::Absent));
        assert_eq!(readback.identity().expected_goal_created_at_ms(), 11);
        Ok(())
    }

    #[test]
    fn staged_sealed_sample_checks_provider_execution_provenance_and_manifest_axes()
    -> Result<(), Box<dyn std::error::Error>> {
        let request = receipt_request();
        let readback = parse_readback(sealed_readback(&request)?, &request)?;
        assert!(matches!(
            readback.receipt(),
            DagNodeReceiptState::Sealed {
                completed_node_revision: 4,
                ..
            }
        ));
        assert!(
            matches!(readback.attempt(), DagNodeReceiptAttempt::ForgeExecution { execution_id, provider_snapshot_id: Some(snapshot) }
            if Some(*execution_id) == request.execution_id && Some(*snapshot) == request.provider_snapshot_id)
        );
        assert!(
            matches!(readback.execution(), DagExecutionReadback::Found { record, stdout_capture: DagStdoutCapture::Captured { kind: DagStdoutCaptureKind::Complete, .. } }
            if record.provenance().is_some_and(|value| value.node_id() == request.node_id)
                && record.verification().is_some_and(|value| value.disposition() == Some(ForgeVerificationDisposition::Accepted)))
        );
        assert!(
            matches!(readback.handoff(), DagNodeReceiptHandoff::Found { upserted_paths, deleted_paths, .. }
            if upserted_paths.count() == 1 && deleted_paths.count() == 1)
        );
        assert_eq!(
            readback.goal_settlement().kind(),
            DagGoalSettlementState::Found
        );
        assert!(!readback.goal_settlement().attempt_proof());

        let mut wrong_goal = sealed_readback(&request)?;
        wrong_goal["identity"]["goal_id"] = json!(Uuid::from_u128(0xa899));
        assert_eq!(
            parse_readback(wrong_goal, &request),
            Err(ForgeSourceError::Protocol)
        );

        let mut wrong_goal_generation = sealed_readback(&request)?;
        wrong_goal_generation["identity"]["expected_goal_created_at_ms"] = json!(10);
        assert_eq!(
            parse_readback(wrong_goal_generation, &request),
            Err(ForgeSourceError::Protocol)
        );

        for (field, invalid) in [
            ("activity_id", json!(Uuid::from_u128(0xa899))),
            ("expected_goal_revision", json!(99)),
            ("dag_revision", json!(99)),
            ("node_id", json!(Uuid::from_u128(0xa899))),
            ("expected_node_revision", json!(99)),
            ("completion_request_id", json!(Uuid::from_u128(0xa899))),
            ("execution_id", json!(Uuid::from_u128(0xa899))),
            ("provider_snapshot_id", json!(Uuid::from_u128(0xa899))),
        ] {
            let mut mismatched = sealed_readback(&request)?;
            mismatched["identity"][field] = invalid;
            assert_eq!(
                parse_readback(mismatched, &request),
                Err(ForgeSourceError::Protocol),
                "mismatched identity field {field} must fail closed"
            );
        }

        let mut wrong_provider = sealed_readback(&request)?;
        wrong_provider["attempt"]["provider_snapshot"]["snapshot_id"] =
            json!(Uuid::from_u128(0xa899));
        assert_eq!(
            parse_readback(wrong_provider, &request),
            Err(ForgeSourceError::Protocol)
        );

        let mut wrong_provenance = sealed_readback(&request)?;
        wrong_provenance["execution"]["record"]["provenance"]["node_id"] =
            json!(Uuid::from_u128(0xa899));
        assert_eq!(
            parse_readback(wrong_provenance, &request),
            Err(ForgeSourceError::Protocol)
        );

        let mut attempt_proof = sealed_readback(&request)?;
        attempt_proof["goal_settlement"]["attempt_proof"] = json!(true);
        assert_eq!(
            parse_readback(attempt_proof, &request),
            Err(ForgeSourceError::Protocol)
        );
        Ok(())
    }
}
