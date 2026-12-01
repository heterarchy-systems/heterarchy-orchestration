//! `oh-my-hermes` -> `hcodex` (`DAG-ULW++`) deterministic DAG harness contracts:
//! topological wave compilation, WAW/RAW/WAR/cycle/symbol hazard detection,
//! preimage SHA-256/BLAKE3 manifest verification, `STOPPED` vs gate-verified `SETTLED`
//! transition evaluation, and bounded `NodeHandoff` records (`system_facts` separated
//! from untrusted `agent_report`).

use std::collections::{BTreeMap, BTreeSet};

use heterarchy_orchestration_policy::organization_governance::is_model_excluded_in_set;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

/// Maximum nodes permitted in a single compiled DAG wave schedule.
pub const MAX_DAG_HARNESS_NODES: usize = 512;
/// Maximum serialized byte budget for a single [`BoundedNodeHandoff`] record (`32 KiB`).
pub const MAX_NODE_HANDOFF_RECORD_BYTES: usize = 32 * 1024;
/// Maximum UTF-8 byte budget for untrusted prose inside [`UntrustedAgentReport`] (`2 KiB`).
pub const MAX_AGENT_REPORT_BYTES: usize = 2 * 1024;
/// Maximum decision or caveat items retained in [`UntrustedAgentReport`].
pub const MAX_AGENT_REPORT_ITEMS: usize = 32;
/// Maximum parent handoff references permitted per node.
pub const MAX_PARENT_HANDOFF_REFS: usize = 8;

/// Classification of a data hazard between two DAG nodes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DagHazardKind {
    /// Write-After-Write (or concurrent symbol footprint write collision).
    Waw,
    /// Read-After-Write between unordered nodes.
    Raw,
    /// Write-After-Read between unordered nodes.
    War,
}

/// Detected file or symbol data hazard between two DAG nodes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagFileHazard {
    pub kind: DagHazardKind,
    pub left_node_id: String,
    pub right_node_id: String,
    pub conflict_target: String,
    pub same_wave: bool,
}

/// Execution-ready standalone DAG node contract absorbed from `oh-my-hermes` / `hcodex`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagHarnessNode {
    pub node_id: String,
    pub title: String,
    #[serde(default)]
    pub dependencies: Vec<String>,
    #[serde(default)]
    pub read_files: Vec<String>,
    #[serde(default)]
    pub write_files: Vec<String>,
    #[serde(default)]
    pub symbols: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reasoning_effort: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub role: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub verify_command: Option<String>,
}

/// Compiled topological wave schedule and transitive ancestor map.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagWaveSchedule {
    pub waves: Vec<Vec<String>>,
    pub ordered_node_ids: Vec<String>,
    pub wave_by_node: BTreeMap<String, usize>,
    pub ancestors_by_node: BTreeMap<String, BTreeSet<String>>,
}

/// Pre-write state of one file.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum FilePreimageState {
    /// The patch target did not exist when its preimage was observed.
    Absent,
    /// The patch target existed and has one or both supported digests.
    Present {
        sha256: Option<[u8; 32]>,
        blake3: Option<[u8; 32]>,
    },
}

/// Expected preimage state for a declared patch target.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreimageFileExpectation {
    pub path: String,
    pub expected: FilePreimageState,
}

/// Observed pre-write workspace manifest entry.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ObservedFilePreimage {
    pub path: String,
    pub actual: FilePreimageState,
}

/// Preimage evidence tied to one node and the exact paths reported as changed.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedWritePreimages {
    node_id: String,
    file_preimages: BTreeMap<String, FilePreimageState>,
    manifest_digest_sha256: [u8; 32],
}

impl VerifiedWritePreimages {
    /// The node identity this evidence was verified for.
    #[must_use]
    pub fn node_id(&self) -> &str {
        &self.node_id
    }

    /// The exact paths whose preimages were verified.
    pub fn file_paths(&self) -> impl Iterator<Item = &str> {
        self.file_preimages.keys().map(String::as_str)
    }

    /// SHA-256 digest of the complete observed pre-write manifest.
    #[must_use]
    pub const fn manifest_digest_sha256(&self) -> [u8; 32] {
        self.manifest_digest_sha256
    }
}

/// Execution lifecycle state distinguishing subprocess exit (`Stopped`) from gate-verified `Verified`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum DagNodeLifecycleState {
    Pending,
    Running,
    Stopped,
    Verified,
    RejectedDirtyRead,
    Failed,
}

/// Machine-verified verification gate receipt required to transition `Stopped -> Verified`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagGateProof {
    pub executed: bool,
    pub exit_code: Option<i32>,
    pub stdout_digest_sha256: Option<[u8; 32]>,
    /// Canonical command identity from the trusted gate-run receipt.
    pub command_id: String,
    /// Forge node-tree BLAKE3 of the immutable input consumed by this gate.
    pub verified_input_tree_blake3: Option<[u8; 32]>,
}

impl DagGateProof {
    /// Returns `true` only when the gate command was executed, exited with `0`,
    /// and produced a non-zero stdout digest.
    #[must_use]
    pub fn passed(&self) -> bool {
        self.executed
            && !self.command_id.trim().is_empty()
            && self.exit_code == Some(0)
            && self
                .stdout_digest_sha256
                .is_some_and(|digest| digest != [0_u8; 32])
    }
}

/// Subprocess execution receipt evaluated at the `Stopped -> Verified` gate boundary.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DagNodeExecutionReceipt {
    pub node_id: String,
    pub requested_model: String,
    pub actual_model: String,
    pub model_mismatch: bool,
    pub status_succeeded: bool,
    pub owned_processes_closed: bool,
    pub changed_files: Vec<String>,
    pub pre_manifest_digest_sha256: [u8; 32],
    /// Forge node-tree BLAKE3 of the host-sealed isolated candidate.
    pub isolated_post_tree_blake3: [u8; 32],
}

impl DagNodeExecutionReceipt {
    /// Returns `true` when the subprocess terminated cleanly, all child processes in its
    /// process group are closed, and the actual model receipt matches the requested model.
    #[must_use]
    pub fn terminal_and_closed(&self) -> bool {
        self.status_succeeded
            && self.owned_processes_closed
            && !self.model_mismatch
            && crate::provider_models_match(&self.requested_model, &self.actual_model)
    }
}

/// Trusted machine-computed facts inside a [`BoundedNodeHandoff`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct HandoffSystemFacts {
    actual_model: String,
    changed_files: Vec<String>,
    pre_manifest_digest: [u8; 32],
    post_manifest_digest: [u8; 32],
    gate: DagGateProof,
}

impl HandoffSystemFacts {
    /// The observed model selected for the verified node.
    #[must_use]
    pub fn actual_model(&self) -> &str {
        &self.actual_model
    }

    /// Files included in the verified execution receipt.
    #[must_use]
    pub fn changed_files(&self) -> &[String] {
        &self.changed_files
    }

    /// SHA-256 digest of the pre-write manifest.
    #[must_use]
    pub const fn pre_manifest_digest(&self) -> [u8; 32] {
        self.pre_manifest_digest
    }

    /// Forge node-tree BLAKE3 of the verified isolated output.
    #[must_use]
    pub const fn post_manifest_digest(&self) -> [u8; 32] {
        self.post_manifest_digest
    }

    /// Host verification gate over this exact isolated output.
    #[must_use]
    pub const fn gate(&self) -> &DagGateProof {
        &self.gate
    }
}

/// Evidence returned only after a node passes its stopped-to-verified checks.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct VerifiedNodeEvidence {
    node_id: String,
    system_facts: HandoffSystemFacts,
}

impl VerifiedNodeEvidence {
    /// The verified node identity.
    #[must_use]
    pub fn node_id(&self) -> &str {
        &self.node_id
    }

    /// The verified isolated-node state.
    #[must_use]
    pub const fn state(&self) -> DagNodeLifecycleState {
        DagNodeLifecycleState::Verified
    }

    /// Host-computed facts from the accepted execution receipt.
    #[must_use]
    pub const fn system_facts(&self) -> &HandoffSystemFacts {
        &self.system_facts
    }
}

/// Untrusted size-capped agent prose report separated from [`HandoffSystemFacts`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase")]
pub struct UntrustedAgentReport {
    summary: String,
    decisions: Vec<String>,
    caveats: Vec<String>,
    truncated: bool,
}

impl UntrustedAgentReport {
    /// Construct a size-capped [`UntrustedAgentReport`], truncating items to
    /// [`MAX_AGENT_REPORT_ITEMS`] and total UTF-8 prose bytes to [`MAX_AGENT_REPORT_BYTES`].
    #[must_use]
    pub fn new_bounded(
        summary: impl Into<String>,
        decisions: Vec<String>,
        caveats: Vec<String>,
    ) -> Self {
        let mut truncated = false;
        let mut remaining_bytes = MAX_AGENT_REPORT_BYTES;

        let raw_summary = summary.into();
        let (clean_summary, summary_trunc) = truncate_utf8(&raw_summary, remaining_bytes);
        truncated |= summary_trunc;
        remaining_bytes = remaining_bytes.saturating_sub(clean_summary.len());

        let mut remaining_items = MAX_AGENT_REPORT_ITEMS;
        let mut bounded_decisions = Vec::new();
        for item in decisions {
            if remaining_items == 0 || remaining_bytes == 0 {
                truncated = true;
                break;
            }
            remaining_items -= 1;
            let (slice, item_trunc) = truncate_utf8(&item, remaining_bytes);
            truncated |= item_trunc;
            remaining_bytes = remaining_bytes.saturating_sub(slice.len());
            if !slice.is_empty() {
                bounded_decisions.push(slice);
            }
        }

        let mut bounded_caveats = Vec::new();
        for item in caveats {
            if remaining_items == 0 || remaining_bytes == 0 {
                truncated = true;
                break;
            }
            remaining_items -= 1;
            let (slice, item_trunc) = truncate_utf8(&item, remaining_bytes);
            truncated |= item_trunc;
            remaining_bytes = remaining_bytes.saturating_sub(slice.len());
            if !slice.is_empty() {
                bounded_caveats.push(slice);
            }
        }

        Self {
            summary: clean_summary,
            decisions: bounded_decisions,
            caveats: bounded_caveats,
            truncated,
        }
    }

    /// The bounded summary text.
    #[must_use]
    pub fn summary(&self) -> &str {
        &self.summary
    }

    /// The bounded decision notes.
    #[must_use]
    pub fn decisions(&self) -> &[String] {
        &self.decisions
    }

    /// The bounded caveat notes.
    #[must_use]
    pub fn caveats(&self) -> &[String] {
        &self.caveats
    }

    /// Whether any text or item was truncated.
    #[must_use]
    pub const fn truncated(&self) -> bool {
        self.truncated
    }

    fn validate_bounds(&self) -> Result<(), DagHarnessError> {
        let item_count = self.decisions.len().saturating_add(self.caveats.len());
        if item_count > MAX_AGENT_REPORT_ITEMS {
            return Err(DagHarnessError::TooManyAgentReportItems {
                count: item_count,
                max: MAX_AGENT_REPORT_ITEMS,
            });
        }
        let byte_count = std::iter::once(&self.summary)
            .chain(&self.decisions)
            .chain(&self.caveats)
            .map(String::len)
            .sum::<usize>();
        if byte_count > MAX_AGENT_REPORT_BYTES {
            return Err(DagHarnessError::AgentReportTooLarge {
                bytes: byte_count,
                max_bytes: MAX_AGENT_REPORT_BYTES,
            });
        }
        Ok(())
    }
}

/// Host-resolved bounded handoff record (`schema_version = 2`, `<= 32 KiB`) separating
/// machine-verified [`HandoffSystemFacts`] from [`UntrustedAgentReport`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BoundedNodeHandoff {
    schema_version: u32,
    node_id: String,
    parent_node_ids: Vec<String>,
    system_facts: HandoffSystemFacts,
    agent_report: UntrustedAgentReport,
    content_digest_sha256: [u8; 32],
}

impl BoundedNodeHandoff {
    /// Build and validate a [`BoundedNodeHandoff`] record.
    ///
    /// # Errors
    /// Rejects invalid parent references, more than [`MAX_PARENT_HANDOFF_REFS`] parents, or
    /// serialized records exceeding [`MAX_NODE_HANDOFF_RECORD_BYTES`].
    pub fn build(
        evidence: VerifiedNodeEvidence,
        parent_node_ids: Vec<String>,
        agent_report: UntrustedAgentReport,
    ) -> Result<Self, DagHarnessError> {
        let node_id = evidence.node_id;
        if parent_node_ids.len() > MAX_PARENT_HANDOFF_REFS {
            return Err(DagHarnessError::TooManyParentRefs {
                count: parent_node_ids.len(),
                max: MAX_PARENT_HANDOFF_REFS,
            });
        }
        let mut parent_ids = BTreeSet::new();
        for parent_id in &parent_node_ids {
            if parent_id.trim().is_empty()
                || parent_id == &node_id
                || !parent_ids.insert(parent_id.as_str())
            {
                return Err(DagHarnessError::InvalidHandoffParent);
            }
        }
        agent_report.validate_bounds()?;
        let mut record = Self {
            schema_version: 2,
            node_id,
            parent_node_ids,
            system_facts: evidence.system_facts,
            agent_report,
            content_digest_sha256: [0_u8; 32],
        };
        let digest = compute_handoff_digest(&record);
        record.content_digest_sha256 = digest;
        record.validate()?;
        Ok(record)
    }

    /// The record schema version.
    #[must_use]
    pub const fn schema_version(&self) -> u32 {
        self.schema_version
    }

    /// The verified node identity.
    #[must_use]
    pub fn node_id(&self) -> &str {
        &self.node_id
    }

    /// Parent node references in stable order.
    #[must_use]
    pub fn parent_node_ids(&self) -> &[String] {
        &self.parent_node_ids
    }

    /// Host-computed execution and verification facts.
    #[must_use]
    pub const fn system_facts(&self) -> &HandoffSystemFacts {
        &self.system_facts
    }

    /// Untrusted agent-authored notes.
    #[must_use]
    pub const fn agent_report(&self) -> &UntrustedAgentReport {
        &self.agent_report
    }

    /// SHA-256 digest over the complete handoff content.
    #[must_use]
    pub const fn content_digest_sha256(&self) -> [u8; 32] {
        self.content_digest_sha256
    }

    fn validate(&self) -> Result<(), DagHarnessError> {
        if self.schema_version != 2 {
            return Err(DagHarnessError::UnsupportedHandoffVersion {
                version: self.schema_version,
            });
        }
        if self.node_id.trim().is_empty() {
            return Err(DagHarnessError::EmptyNodeId);
        }
        if self.parent_node_ids.len() > MAX_PARENT_HANDOFF_REFS {
            return Err(DagHarnessError::TooManyParentRefs {
                count: self.parent_node_ids.len(),
                max: MAX_PARENT_HANDOFF_REFS,
            });
        }
        let mut parent_ids = BTreeSet::new();
        if self.parent_node_ids.iter().any(|id| {
            id.trim().is_empty() || id == &self.node_id || !parent_ids.insert(id.as_str())
        }) {
            return Err(DagHarnessError::InvalidHandoffParent);
        }
        if self.system_facts.actual_model.trim().is_empty()
            || !self.system_facts.gate.passed()
            || self.system_facts.pre_manifest_digest == [0; 32]
            || self.system_facts.post_manifest_digest == [0; 32]
            || self.system_facts.gate.verified_input_tree_blake3
                != Some(self.system_facts.post_manifest_digest)
        {
            return Err(DagHarnessError::InvalidHandoffFacts);
        }
        let mut changed_files = BTreeSet::new();
        for path in &self.system_facts.changed_files {
            if !is_safe_relative_repo_path(path) {
                return Err(DagHarnessError::UnsafePath {
                    node_id: self.node_id.clone(),
                    path: path.clone(),
                });
            }
            if !changed_files.insert(path.as_str()) {
                return Err(DagHarnessError::DuplicateHandoffChangedFile { path: path.clone() });
            }
        }
        self.agent_report.validate_bounds()?;
        if compute_handoff_digest(self) != self.content_digest_sha256 {
            return Err(DagHarnessError::HandoffDigestMismatch);
        }
        let encoded =
            serde_json::to_vec(self).map_err(|_| DagHarnessError::HandoffSerializationFailed)?;
        if encoded.len() > MAX_NODE_HANDOFF_RECORD_BYTES {
            return Err(DagHarnessError::HandoffRecordTooLarge {
                bytes: encoded.len(),
                max_bytes: MAX_NODE_HANDOFF_RECORD_BYTES,
            });
        }
        Ok(())
    }
}

/// Fail-closed validation and settlement errors for the DAG harness.
#[derive(Debug, Clone, PartialEq, Eq, thiserror::Error)]
pub enum DagHarnessError {
    #[error("DAG plan must contain at least one node")]
    EmptyGraph,
    #[error("DAG node_id cannot be empty")]
    EmptyNodeId,
    #[error("DAG node count {count} exceeds limit {max}")]
    TooManyNodes { count: usize, max: usize },
    #[error("duplicate DAG node_id '{node_id}'")]
    DuplicateNode { node_id: String },
    #[error("DAG node '{node_id}' cannot depend on itself")]
    SelfDependency { node_id: String },
    #[error("DAG node '{node_id}' references unknown dependency '{dependency_id}'")]
    UnknownDependency {
        node_id: String,
        dependency_id: String,
    },
    #[error("DAG dependency cycle detected involving nodes: {involved_nodes:?}")]
    Cycle { involved_nodes: Vec<String> },
    #[error("DAG node '{node_id}' declares unsafe relative repository path '{path}'")]
    UnsafePath { node_id: String, path: String },
    #[error("DAG node '{node_id}' selects excluded model '{model}'")]
    ExcludedModel { node_id: String, model: String },
    #[error("DAG file/symbol hazards detected ({} hazard(s))", .hazards.len())]
    HazardsDetected { hazards: Vec<DagFileHazard> },
    #[error("DAG node '{node_id}' modified out-of-scope file '{path}'")]
    OutOfScopeWrite { node_id: String, path: String },
    #[error("DAG node '{node_id}' preimage digest mismatch on '{path}'")]
    PreimageMismatch { node_id: String, path: String },
    #[error("DAG node '{node_id}' preimage entry for '{path}' lacks a SHA-256 or BLAKE3 digest")]
    MissingPreimageDigest { node_id: String, path: String },
    #[error("DAG node '{node_id}' patch target '{path}' has no preimage expectation")]
    MissingPreimageExpectation { node_id: String, path: String },
    #[error("DAG node '{node_id}' has an unexpected preimage expectation for '{path}'")]
    UnexpectedPreimageExpectation { node_id: String, path: String },
    #[error("DAG node '{node_id}' read files drifted before dispatch: {dirty_files:?}")]
    DirtyReadRejected {
        node_id: String,
        dirty_files: Vec<String>,
    },
    #[error("DAG node '{node_id}' Stopped but cannot transition to Verified: {reason}")]
    VerificationRejected {
        node_id: String,
        reason: &'static str,
    },
    #[error("DAG node '{node_id}' execution receipt does not match verified preimage paths")]
    PreimageProofMismatch { node_id: String },
    #[error("DAG handoff parent count {count} exceeds limit {max}")]
    TooManyParentRefs { count: usize, max: usize },
    #[error("DAG handoff record size {bytes} exceeds {max_bytes} byte cap")]
    HandoffRecordTooLarge { bytes: usize, max_bytes: usize },
    #[error("DAG handoff record serialization failed")]
    HandoffSerializationFailed,
    #[error("DAG handoff schema version {version} is not supported")]
    UnsupportedHandoffVersion { version: u32 },
    #[error("DAG handoff parent references are empty or duplicated")]
    InvalidHandoffParent,
    #[error("DAG handoff host facts are invalid")]
    InvalidHandoffFacts,
    #[error("DAG handoff changed file '{path}' is duplicated")]
    DuplicateHandoffChangedFile { path: String },
    #[error("DAG agent report item count {count} exceeds limit {max}")]
    TooManyAgentReportItems { count: usize, max: usize },
    #[error("DAG agent report size {bytes} exceeds {max_bytes} byte cap")]
    AgentReportTooLarge { bytes: usize, max_bytes: usize },
    #[error("DAG handoff content digest does not match its fields")]
    HandoffDigestMismatch,
    #[error("DAG preimage manifest has duplicate entries for '{path}'")]
    DuplicatePreimageEntry { path: String },
    #[error("DAG node '{node_id}' is {state:?}; verification requires STOPPED")]
    SettlementRequiresStopped {
        node_id: String,
        state: DagNodeLifecycleState,
    },
}

/// Validate that `path` is a safe repo-relative path (non-empty, relative, no `..` or `.`,
/// no backslashes or control chars, and not inside `.git`).
#[must_use]
pub fn is_safe_relative_repo_path(path: &str) -> bool {
    if path.is_empty()
        || path.starts_with('/')
        || path.contains('\\')
        || path.chars().any(char::is_control)
    {
        return false;
    }
    let mut segments = path.split('/');
    let Some(first) = segments.next() else {
        return false;
    };
    let bytes = first.as_bytes();
    if bytes.len() >= 2 && bytes[0].is_ascii_alphabetic() && bytes[1] == b':' {
        return false;
    }
    for seg in std::iter::once(first).chain(segments) {
        if seg.is_empty() || seg == "." || seg == ".." || seg.eq_ignore_ascii_case(".git") {
            return false;
        }
    }
    true
}

/// Compile a slice of [`DagHarnessNode`]s into topological waves, verifying acyclicity,
/// safe repo-relative paths, `excluded_models` compliance, and zero WAW/RAW/WAR/symbol hazards.
///
/// # Errors
/// Fails closed with [`DagHarnessError`] on cycles, unknown/duplicate nodes, unsafe paths,
/// excluded models, or WAW/RAW/WAR hazards.
pub fn compile_dag_wave_schedule(
    nodes: &[DagHarnessNode],
    excluded_models: &BTreeSet<String>,
) -> Result<DagWaveSchedule, DagHarnessError> {
    let node_indexes = validate_dag_harness_nodes(nodes, excluded_models)?;
    let dependencies = build_dependency_indexes(nodes, &node_indexes)?;
    let (schedule, ancestors) = partition_dag_waves(nodes, dependencies)?;
    let hazards = detect_all_hazards(nodes, &schedule.wave_by_node, &ancestors);
    if !hazards.is_empty() {
        return Err(DagHarnessError::HazardsDetected { hazards });
    }
    Ok(schedule)
}

fn validate_dag_harness_nodes(
    nodes: &[DagHarnessNode],
    excluded_models: &BTreeSet<String>,
) -> Result<BTreeMap<String, usize>, DagHarnessError> {
    if nodes.is_empty() {
        return Err(DagHarnessError::EmptyGraph);
    }
    if nodes.len() > MAX_DAG_HARNESS_NODES {
        return Err(DagHarnessError::TooManyNodes {
            count: nodes.len(),
            max: MAX_DAG_HARNESS_NODES,
        });
    }

    let mut index_by_id: BTreeMap<String, usize> = BTreeMap::new();
    for (idx, node) in nodes.iter().enumerate() {
        let id = node.node_id.trim();
        if id.is_empty() {
            return Err(DagHarnessError::EmptyNodeId);
        }
        if index_by_id.insert(id.to_owned(), idx).is_some() {
            return Err(DagHarnessError::DuplicateNode {
                node_id: id.to_owned(),
            });
        }
        if let Some(model) = &node.model
            && is_model_excluded_in_set(model, excluded_models)
        {
            return Err(DagHarnessError::ExcludedModel {
                node_id: id.to_owned(),
                model: model.trim().to_owned(),
            });
        }
        for path in node.read_files.iter().chain(node.write_files.iter()) {
            if !is_safe_relative_repo_path(path) {
                return Err(DagHarnessError::UnsafePath {
                    node_id: id.to_owned(),
                    path: path.clone(),
                });
            }
        }
    }

    Ok(index_by_id)
}

struct DagDependencyIndexes {
    indegrees: Vec<usize>,
    dependents: Vec<Vec<usize>>,
    direct_parents: Vec<Vec<usize>>,
}

fn build_dependency_indexes(
    nodes: &[DagHarnessNode],
    index_by_id: &BTreeMap<String, usize>,
) -> Result<DagDependencyIndexes, DagHarnessError> {
    let count = nodes.len();
    let mut indexes = DagDependencyIndexes {
        indegrees: vec![0; count],
        dependents: vec![Vec::new(); count],
        direct_parents: vec![Vec::new(); count],
    };
    for (idx, node) in nodes.iter().enumerate() {
        let node_id = node.node_id.trim();
        let mut seen_deps = BTreeSet::new();
        for dep in &node.dependencies {
            let dep_id = dep.trim();
            if dep_id == node_id {
                return Err(DagHarnessError::SelfDependency {
                    node_id: node_id.to_owned(),
                });
            }
            let Some(&dep_idx) = index_by_id.get(dep_id) else {
                return Err(DagHarnessError::UnknownDependency {
                    node_id: node_id.to_owned(),
                    dependency_id: dep_id.to_owned(),
                });
            };
            if seen_deps.insert(dep_idx) {
                indexes.indegrees[idx] += 1;
                indexes.dependents[dep_idx].push(idx);
                indexes.direct_parents[idx].push(dep_idx);
            }
        }
    }
    Ok(indexes)
}

fn partition_dag_waves(
    nodes: &[DagHarnessNode],
    mut dependencies: DagDependencyIndexes,
) -> Result<(DagWaveSchedule, Vec<BTreeSet<usize>>), DagHarnessError> {
    let count = nodes.len();
    let mut current_wave: Vec<usize> = (0..count)
        .filter(|&i| dependencies.indegrees[i] == 0)
        .collect();
    let mut waves: Vec<Vec<String>> = Vec::new();
    let mut ordered_node_ids: Vec<String> = Vec::with_capacity(count);
    let mut wave_by_node: BTreeMap<String, usize> = BTreeMap::new();
    let mut ancestors_by_idx: Vec<BTreeSet<usize>> = vec![BTreeSet::new(); count];

    while !current_wave.is_empty() {
        current_wave.sort_by(|&a, &b| nodes[a].node_id.cmp(&nodes[b].node_id));
        let wave_number = waves.len();
        let mut wave_node_ids = Vec::with_capacity(current_wave.len());
        let mut next_wave = Vec::new();

        for &idx in &current_wave {
            let id = nodes[idx].node_id.trim().to_owned();
            wave_by_node.insert(id.clone(), wave_number);
            ordered_node_ids.push(id.clone());
            wave_node_ids.push(id);

            for &parent_idx in &dependencies.direct_parents[idx] {
                let parent_ancestors = ancestors_by_idx[parent_idx].clone();
                ancestors_by_idx[idx].insert(parent_idx);
                ancestors_by_idx[idx].extend(parent_ancestors);
            }

            for &child_idx in &dependencies.dependents[idx] {
                dependencies.indegrees[child_idx] -= 1;
                if dependencies.indegrees[child_idx] == 0 {
                    next_wave.push(child_idx);
                }
            }
        }
        waves.push(wave_node_ids);
        current_wave = next_wave;
    }

    if ordered_node_ids.len() != count {
        let involved_nodes: Vec<String> = (0..count)
            .filter(|&i| dependencies.indegrees[i] > 0)
            .map(|i| nodes[i].node_id.trim().to_owned())
            .collect();
        return Err(DagHarnessError::Cycle { involved_nodes });
    }

    let mut ancestors_by_node = BTreeMap::new();
    for (idx, anc_set) in ancestors_by_idx.iter().enumerate() {
        let id = nodes[idx].node_id.trim().to_owned();
        let mapped = anc_set
            .iter()
            .map(|&anc_idx| nodes[anc_idx].node_id.trim().to_owned())
            .collect();
        ancestors_by_node.insert(id, mapped);
    }

    Ok((
        DagWaveSchedule {
            waves,
            ordered_node_ids,
            wave_by_node,
            ancestors_by_node,
        },
        ancestors_by_idx,
    ))
}

fn detect_all_hazards(
    nodes: &[DagHarnessNode],
    wave_by_node: &BTreeMap<String, usize>,
    ancestors_by_idx: &[BTreeSet<usize>],
) -> Vec<DagFileHazard> {
    let mut hazards = Vec::new();
    for i in 0..nodes.len() {
        for j in (i + 1)..nodes.len() {
            let left = &nodes[i];
            let right = &nodes[j];
            let left_id = left.node_id.trim();
            let right_id = right.node_id.trim();
            let ordered = ancestors_by_idx[i].contains(&j) || ancestors_by_idx[j].contains(&i);
            let same_wave = wave_by_node.get(left_id) == wave_by_node.get(right_id);

            let left_writes: BTreeSet<&str> = left.write_files.iter().map(String::as_str).collect();
            let right_writes: BTreeSet<&str> =
                right.write_files.iter().map(String::as_str).collect();
            let left_reads: BTreeSet<&str> = left.read_files.iter().map(String::as_str).collect();
            let right_reads: BTreeSet<&str> = right.read_files.iter().map(String::as_str).collect();

            if same_wave || !ordered {
                for &conflict in left_writes.intersection(&right_writes) {
                    hazards.push(DagFileHazard {
                        kind: DagHazardKind::Waw,
                        left_node_id: left_id.to_owned(),
                        right_node_id: right_id.to_owned(),
                        conflict_target: conflict.to_owned(),
                        same_wave,
                    });
                }
                if !left_writes.is_empty() && !right_writes.is_empty() {
                    let left_syms: BTreeSet<&str> =
                        left.symbols.iter().map(String::as_str).collect();
                    let right_syms: BTreeSet<&str> =
                        right.symbols.iter().map(String::as_str).collect();
                    for &sym in left_syms.intersection(&right_syms) {
                        hazards.push(DagFileHazard {
                            kind: DagHazardKind::Waw,
                            left_node_id: left_id.to_owned(),
                            right_node_id: right_id.to_owned(),
                            conflict_target: format!("symbol:{sym}"),
                            same_wave,
                        });
                    }
                }
            }

            if !ordered {
                for &conflict in left_writes.intersection(&right_reads) {
                    hazards.push(DagFileHazard {
                        kind: DagHazardKind::Raw,
                        left_node_id: left_id.to_owned(),
                        right_node_id: right_id.to_owned(),
                        conflict_target: conflict.to_owned(),
                        same_wave,
                    });
                }
                for &conflict in left_reads.intersection(&right_writes) {
                    hazards.push(DagFileHazard {
                        kind: DagHazardKind::War,
                        left_node_id: left_id.to_owned(),
                        right_node_id: right_id.to_owned(),
                        conflict_target: conflict.to_owned(),
                        same_wave,
                    });
                }
            }
        }
    }
    hazards
}

/// Verify the exact patch targets against their pre-write manifest entries.
///
/// The declared write set is an allowlist. `patch_file_paths` names the concrete patch,
/// so each target must have one expectation and one observed preimage entry. The observed
/// manifest may also contain unrelated workspace files.
///
/// # Errors
/// Rejects unsafe or out-of-scope paths, missing or duplicate evidence, and digest mismatches.
pub fn verify_scoped_write_preimages(
    node_id: &str,
    declared_write_files: &[String],
    patch_file_paths: &[String],
    expectations: &[PreimageFileExpectation],
    observed_manifest: &[ObservedFilePreimage],
) -> Result<VerifiedWritePreimages, DagHarnessError> {
    let declared_set = validate_declared_write_paths(node_id, declared_write_files)?;
    let patch_set = validate_patch_paths(node_id, &declared_set, patch_file_paths)?;
    let observed_by_path = index_observed_manifest(node_id, observed_manifest)?;
    let expected_by_path =
        index_preimage_expectations(node_id, &declared_set, &patch_set, expectations)?;
    let verified_file_preimages =
        verify_patch_preimages(node_id, &patch_set, &expected_by_path, &observed_by_path)?;
    let manifest_digest_sha256 = compute_preimage_manifest_digest(&observed_by_path);
    Ok(VerifiedWritePreimages {
        node_id: node_id.to_owned(),
        file_preimages: verified_file_preimages,
        manifest_digest_sha256,
    })
}

fn validate_declared_write_paths<'a>(
    node_id: &str,
    paths: &'a [String],
) -> Result<BTreeSet<&'a str>, DagHarnessError> {
    let mut declared_set = BTreeSet::new();
    for path in paths {
        if !is_safe_relative_repo_path(path) {
            return Err(DagHarnessError::UnsafePath {
                node_id: node_id.to_owned(),
                path: path.clone(),
            });
        }
        declared_set.insert(path.as_str());
    }
    Ok(declared_set)
}

fn validate_patch_paths<'a>(
    node_id: &str,
    declared_paths: &BTreeSet<&str>,
    patch_file_paths: &'a [String],
) -> Result<BTreeSet<&'a str>, DagHarnessError> {
    let mut patch_set = BTreeSet::new();
    for path in patch_file_paths {
        if !is_safe_relative_repo_path(path) {
            return Err(DagHarnessError::UnsafePath {
                node_id: node_id.to_owned(),
                path: path.clone(),
            });
        }
        if !declared_paths.contains(path.as_str()) {
            return Err(DagHarnessError::OutOfScopeWrite {
                node_id: node_id.to_owned(),
                path: path.clone(),
            });
        }
        if !patch_set.insert(path.as_str()) {
            return Err(DagHarnessError::DuplicatePreimageEntry { path: path.clone() });
        }
    }
    if patch_set.is_empty()
        && let Some(path) = declared_paths.iter().next()
    {
        return Err(DagHarnessError::MissingPreimageExpectation {
            node_id: node_id.to_owned(),
            path: (*path).to_owned(),
        });
    }
    Ok(patch_set)
}

fn index_observed_manifest<'a>(
    node_id: &str,
    observed_manifest: &'a [ObservedFilePreimage],
) -> Result<BTreeMap<&'a str, &'a ObservedFilePreimage>, DagHarnessError> {
    let mut observed_by_path = BTreeMap::new();
    for entry in observed_manifest {
        if !is_safe_relative_repo_path(&entry.path) {
            return Err(DagHarnessError::UnsafePath {
                node_id: node_id.to_owned(),
                path: entry.path.clone(),
            });
        }
        validate_preimage_state(node_id, &entry.path, entry.actual)?;
        if observed_by_path
            .insert(entry.path.as_str(), entry)
            .is_some()
        {
            return Err(DagHarnessError::DuplicatePreimageEntry {
                path: entry.path.clone(),
            });
        }
    }
    Ok(observed_by_path)
}

fn index_preimage_expectations<'a>(
    node_id: &str,
    declared_paths: &BTreeSet<&str>,
    patch_paths: &BTreeSet<&str>,
    expectations: &'a [PreimageFileExpectation],
) -> Result<BTreeMap<&'a str, &'a PreimageFileExpectation>, DagHarnessError> {
    let mut expected_by_path = BTreeMap::new();
    for exp in expectations {
        if !is_safe_relative_repo_path(&exp.path) {
            return Err(DagHarnessError::UnsafePath {
                node_id: node_id.to_owned(),
                path: exp.path.clone(),
            });
        }
        if !declared_paths.contains(exp.path.as_str()) {
            return Err(DagHarnessError::OutOfScopeWrite {
                node_id: node_id.to_owned(),
                path: exp.path.clone(),
            });
        }
        if !patch_paths.contains(exp.path.as_str()) {
            return Err(DagHarnessError::UnexpectedPreimageExpectation {
                node_id: node_id.to_owned(),
                path: exp.path.clone(),
            });
        }
        if expected_by_path.insert(exp.path.as_str(), exp).is_some() {
            return Err(DagHarnessError::DuplicatePreimageEntry {
                path: exp.path.clone(),
            });
        }
        validate_preimage_state(node_id, &exp.path, exp.expected)?;
    }
    Ok(expected_by_path)
}

fn verify_patch_preimages(
    node_id: &str,
    patch_paths: &BTreeSet<&str>,
    expectations: &BTreeMap<&str, &PreimageFileExpectation>,
    observed_manifest: &BTreeMap<&str, &ObservedFilePreimage>,
) -> Result<BTreeMap<String, FilePreimageState>, DagHarnessError> {
    let mut verified_file_preimages = BTreeMap::new();
    for path in patch_paths {
        let Some(expectation) = expectations.get(path) else {
            return Err(DagHarnessError::MissingPreimageExpectation {
                node_id: node_id.to_owned(),
                path: (*path).to_owned(),
            });
        };
        let Some(observed) = observed_manifest.get(path) else {
            return Err(DagHarnessError::PreimageMismatch {
                node_id: node_id.to_owned(),
                path: (*path).to_owned(),
            });
        };
        if !preimage_states_match(expectation.expected, observed.actual) {
            return Err(DagHarnessError::PreimageMismatch {
                node_id: node_id.to_owned(),
                path: (*path).to_owned(),
            });
        }
        verified_file_preimages.insert((*path).to_owned(), observed.actual);
    }
    Ok(verified_file_preimages)
}

fn compute_preimage_manifest_digest(
    observed_by_path: &BTreeMap<&str, &ObservedFilePreimage>,
) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(b"heterarchy.orchestration.dag_preimage_manifest.v1\0");
    hasher.update((observed_by_path.len() as u64).to_le_bytes());
    for entry in observed_by_path.values() {
        hash_handoff_string(&mut hasher, &entry.path);
        match entry.actual {
            FilePreimageState::Absent => hasher.update([0]),
            FilePreimageState::Present { sha256, blake3 } => {
                hasher.update([1]);
                hash_optional_digest(&mut hasher, sha256);
                hash_optional_digest(&mut hasher, blake3);
            }
        }
    }
    hasher.finalize().into()
}

fn hash_optional_digest(hasher: &mut Sha256, digest: Option<[u8; 32]>) {
    match digest {
        Some(digest) => {
            hasher.update([1]);
            hasher.update(digest);
        }
        None => hasher.update([0]),
    }
}

fn validate_preimage_state(
    node_id: &str,
    path: &str,
    state: FilePreimageState,
) -> Result<(), DagHarnessError> {
    if matches!(
        state,
        FilePreimageState::Present {
            sha256: None,
            blake3: None
        }
    ) {
        return Err(DagHarnessError::MissingPreimageDigest {
            node_id: node_id.to_owned(),
            path: path.to_owned(),
        });
    }
    Ok(())
}

fn preimage_states_match(expected: FilePreimageState, actual: FilePreimageState) -> bool {
    match (expected, actual) {
        (FilePreimageState::Absent, FilePreimageState::Absent) => true,
        (
            FilePreimageState::Present {
                sha256: expected_sha256,
                blake3: expected_blake3,
            },
            FilePreimageState::Present {
                sha256: actual_sha256,
                blake3: actual_blake3,
            },
        ) => {
            expected_sha256.is_none_or(|digest| actual_sha256 == Some(digest))
                && expected_blake3.is_none_or(|digest| actual_blake3 == Some(digest))
        }
        _ => false,
    }
}

/// Return typed verification evidence only after a stopped node passes every gate and manifest check.
///
/// # Errors
/// Fails closed if the node is not `Stopped`, its execution receipt does not match, preimage
/// evidence does not match the receipt's manifest and changed files, the model is excluded, the
/// process group did not close, dirty reads or out-of-scope writes exist, the gate fails, or the
/// canonical and isolated post-manifest digests diverge.
pub fn evaluate_dag_node_verification(
    node: &DagHarnessNode,
    current_state: DagNodeLifecycleState,
    receipt: &DagNodeExecutionReceipt,
    preimage_proof: &VerifiedWritePreimages,
    gate: &DagGateProof,
    dirty_read_files: &[String],
    excluded_models: &BTreeSet<String>,
) -> Result<VerifiedNodeEvidence, DagHarnessError> {
    let node_id = node.node_id.trim();
    if node_id.is_empty() {
        return Err(DagHarnessError::EmptyNodeId);
    }
    if current_state != DagNodeLifecycleState::Stopped {
        return Err(DagHarnessError::SettlementRequiresStopped {
            node_id: node_id.to_owned(),
            state: current_state,
        });
    }
    validate_verification_execution(
        node_id,
        node,
        receipt,
        preimage_proof,
        dirty_read_files,
        excluded_models,
    )?;
    validate_verification_file_changes(node_id, node, receipt, preimage_proof)?;
    validate_gate_input(node, receipt, gate)?;
    Ok(verified_node_evidence(node_id, receipt, gate))
}

fn validate_verification_execution(
    node_id: &str,
    node: &DagHarnessNode,
    receipt: &DagNodeExecutionReceipt,
    preimage_proof: &VerifiedWritePreimages,
    dirty_read_files: &[String],
    excluded_models: &BTreeSet<String>,
) -> Result<(), DagHarnessError> {
    if node
        .model
        .as_deref()
        .is_some_and(|model| !crate::provider_models_match(model, &receipt.requested_model))
    {
        return Err(DagHarnessError::VerificationRejected {
            node_id: node_id.to_owned(),
            reason: "execution receipt does not match the node's requested model",
        });
    }
    if is_model_excluded_in_set(&receipt.actual_model, excluded_models)
        || is_model_excluded_in_set(&receipt.requested_model, excluded_models)
    {
        return Err(DagHarnessError::ExcludedModel {
            node_id: node_id.to_owned(),
            model: receipt.actual_model.clone(),
        });
    }
    if receipt.node_id.trim() != node_id {
        return Err(DagHarnessError::VerificationRejected {
            node_id: node_id.to_owned(),
            reason: "execution receipt belongs to a different node",
        });
    }
    if preimage_proof.node_id != node_id {
        return Err(DagHarnessError::PreimageProofMismatch {
            node_id: node_id.to_owned(),
        });
    }
    if receipt.pre_manifest_digest_sha256 != preimage_proof.manifest_digest_sha256 {
        return Err(DagHarnessError::PreimageProofMismatch {
            node_id: node_id.to_owned(),
        });
    }
    if !dirty_read_files.is_empty() {
        return Err(DagHarnessError::DirtyReadRejected {
            node_id: node_id.to_owned(),
            dirty_files: dirty_read_files.to_vec(),
        });
    }
    if !receipt.terminal_and_closed() {
        return Err(DagHarnessError::VerificationRejected {
            node_id: node_id.to_owned(),
            reason: "node is STOPPED without terminal closed process group or matching model receipt",
        });
    }
    Ok(())
}

fn validate_verification_file_changes(
    node_id: &str,
    node: &DagHarnessNode,
    receipt: &DagNodeExecutionReceipt,
    preimage_proof: &VerifiedWritePreimages,
) -> Result<(), DagHarnessError> {
    for path in node.read_files.iter().chain(node.write_files.iter()) {
        if !is_safe_relative_repo_path(path) {
            return Err(DagHarnessError::UnsafePath {
                node_id: node_id.to_owned(),
                path: path.clone(),
            });
        }
    }
    let declared_writes: BTreeSet<&str> = node.write_files.iter().map(String::as_str).collect();
    let mut changed_files = BTreeSet::new();
    for changed in &receipt.changed_files {
        if !is_safe_relative_repo_path(changed) {
            return Err(DagHarnessError::UnsafePath {
                node_id: node_id.to_owned(),
                path: changed.clone(),
            });
        }
        if !declared_writes.contains(changed.as_str()) {
            return Err(DagHarnessError::OutOfScopeWrite {
                node_id: node_id.to_owned(),
                path: changed.clone(),
            });
        }
        if !changed_files.insert(changed.as_str()) {
            return Err(DagHarnessError::VerificationRejected {
                node_id: node_id.to_owned(),
                reason: "execution receipt contains duplicate changed_files",
            });
        }
    }
    let verified_preimage_files = preimage_proof
        .file_preimages
        .keys()
        .map(String::as_str)
        .collect::<BTreeSet<_>>();
    if verified_preimage_files != changed_files {
        return Err(DagHarnessError::PreimageProofMismatch {
            node_id: node_id.to_owned(),
        });
    }
    if !declared_writes.is_empty() && receipt.changed_files.is_empty() {
        return Err(DagHarnessError::VerificationRejected {
            node_id: node_id.to_owned(),
            reason: "node declared write_files but produced zero changed_files",
        });
    }
    Ok(())
}

fn validate_gate_input(
    node: &DagHarnessNode,
    receipt: &DagNodeExecutionReceipt,
    gate: &DagGateProof,
) -> Result<(), DagHarnessError> {
    let node_id = node.node_id.as_str();
    if node.verify_command.as_deref() != Some(gate.command_id.as_str()) {
        return Err(DagHarnessError::VerificationRejected {
            node_id: node_id.to_owned(),
            reason: "gate command differs from the command declared for the node",
        });
    }
    if !gate.passed() {
        return Err(DagHarnessError::VerificationRejected {
            node_id: node_id.to_owned(),
            reason: "verification gate command was not executed or did not pass with exit code 0",
        });
    }
    if receipt.isolated_post_tree_blake3 == [0_u8; 32]
        || gate.verified_input_tree_blake3 != Some(receipt.isolated_post_tree_blake3)
    {
        return Err(DagHarnessError::VerificationRejected {
            node_id: node_id.to_owned(),
            reason: "verified input does not match the sealed isolated worktree",
        });
    }
    Ok(())
}

fn verified_node_evidence(
    node_id: &str,
    receipt: &DagNodeExecutionReceipt,
    gate: &DagGateProof,
) -> VerifiedNodeEvidence {
    VerifiedNodeEvidence {
        node_id: node_id.to_owned(),
        system_facts: HandoffSystemFacts {
            actual_model: receipt.actual_model.clone(),
            changed_files: receipt.changed_files.clone(),
            pre_manifest_digest: receipt.pre_manifest_digest_sha256,
            post_manifest_digest: receipt.isolated_post_tree_blake3,
            gate: gate.clone(),
        },
    }
}

fn truncate_utf8(input: &str, max_bytes: usize) -> (String, bool) {
    if input.len() <= max_bytes {
        return (input.to_owned(), false);
    }
    let mut end = max_bytes;
    while end > 0 && !input.is_char_boundary(end) {
        end -= 1;
    }
    (input[..end].to_owned(), true)
}

fn compute_handoff_digest(record: &BoundedNodeHandoff) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(b"heterarchy.orchestration.dag_node_handoff.v2\0");
    hasher.update(record.schema_version.to_le_bytes());
    hash_handoff_string(&mut hasher, &record.node_id);
    hasher.update((record.parent_node_ids.len() as u64).to_le_bytes());
    for parent in &record.parent_node_ids {
        hash_handoff_string(&mut hasher, parent);
    }
    hash_handoff_string(&mut hasher, &record.system_facts.actual_model);
    hasher.update((record.system_facts.changed_files.len() as u64).to_le_bytes());
    for file in &record.system_facts.changed_files {
        hash_handoff_string(&mut hasher, file);
    }
    hasher.update(record.system_facts.pre_manifest_digest);
    hasher.update(record.system_facts.post_manifest_digest);
    hash_handoff_string(&mut hasher, &record.system_facts.gate.command_id);
    hasher.update([u8::from(record.system_facts.gate.executed)]);
    if let Some(code) = record.system_facts.gate.exit_code {
        hasher.update([1]);
        hasher.update(code.to_le_bytes());
    } else {
        hasher.update([0]);
    }
    if let Some(stdout_digest) = record.system_facts.gate.stdout_digest_sha256 {
        hasher.update([1]);
        hasher.update(stdout_digest);
    } else {
        hasher.update([0]);
    }
    hash_optional_digest(
        &mut hasher,
        record.system_facts.gate.verified_input_tree_blake3,
    );
    hash_handoff_string(&mut hasher, &record.agent_report.summary);
    hasher.update((record.agent_report.decisions.len() as u64).to_le_bytes());
    for decision in &record.agent_report.decisions {
        hash_handoff_string(&mut hasher, decision);
    }
    hasher.update((record.agent_report.caveats.len() as u64).to_le_bytes());
    for caveat in &record.agent_report.caveats {
        hash_handoff_string(&mut hasher, caveat);
    }
    hasher.update([u8::from(record.agent_report.truncated)]);
    hasher.finalize().into()
}

fn hash_handoff_string(hasher: &mut Sha256, value: &str) {
    hasher.update((value.len() as u64).to_le_bytes());
    hasher.update(value.as_bytes());
}

#[cfg(test)]
mod tests {
    use super::*;

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    fn hazards_from(result: Result<DagWaveSchedule, DagHarnessError>) -> Vec<DagFileHazard> {
        assert!(matches!(
            &result,
            Err(DagHarnessError::HazardsDetected { .. })
        ));
        match result {
            Err(DagHarnessError::HazardsDetected { hazards }) => hazards,
            _ => Vec::new(),
        }
    }

    fn sample_node(
        id: &str,
        deps: &[&str],
        reads: &[&str],
        writes: &[&str],
        symbols: &[&str],
        model: Option<&str>,
    ) -> DagHarnessNode {
        DagHarnessNode {
            node_id: id.to_owned(),
            title: format!("Node {id}"),
            dependencies: deps.iter().map(|s| (*s).to_owned()).collect(),
            read_files: reads.iter().map(|s| (*s).to_owned()).collect(),
            write_files: writes.iter().map(|s| (*s).to_owned()).collect(),
            symbols: symbols.iter().map(|s| (*s).to_owned()).collect(),
            model: model.map(str::to_owned),
            reasoning_effort: Some("high".to_owned()),
            role: Some("MainCoder".to_owned()),
            verify_command: Some("cargo test".to_owned()),
        }
    }

    #[test]
    fn compiler_partitions_waves_and_allows_ordered_write_then_read_chain() -> TestResult {
        let nodes = vec![
            sample_node(
                "n1",
                &[],
                &["src/config.rs"],
                &["src/schema.rs"],
                &["Schema"],
                Some("gemini-4-argon"),
            ),
            sample_node(
                "n2",
                &["n1"],
                &["src/schema.rs"],
                &["src/service.rs"],
                &["Service"],
                Some("gpt-6-astra"),
            ),
            sample_node(
                "n3",
                &["n2"],
                &["src/service.rs"],
                &["tests/service_test.rs"],
                &["test_service"],
                Some("gemini-4-carbon"),
            ),
        ];
        let schedule = compile_dag_wave_schedule(&nodes, &BTreeSet::new())?;
        assert_eq!(schedule.waves, vec![vec!["n1"], vec!["n2"], vec!["n3"]]);
        assert!(schedule.ancestors_by_node["n3"].contains("n1"));
        assert!(schedule.ancestors_by_node["n3"].contains("n2"));
        Ok(())
    }

    #[test]
    fn compiler_detects_waw_raw_war_symbol_hazards_cycles_and_excluded_models() {
        // 1. Same-wave WAW hazard
        let waw_nodes = vec![
            sample_node("a", &[], &[], &["src/shared.rs"], &[], None),
            sample_node("b", &[], &[], &["src/shared.rs"], &[], None),
        ];
        assert!(matches!(
            compile_dag_wave_schedule(&waw_nodes, &BTreeSet::new()),
            Err(DagHarnessError::HazardsDetected { hazards })
                if hazards.len() == 1 && hazards[0].kind == DagHazardKind::Waw
        ));

        // 2. Unordered RAW & WAR hazards
        let raw_nodes = vec![
            sample_node("writer", &[], &[], &["src/api.rs"], &[], None),
            sample_node("reader", &[], &["src/api.rs"], &["src/other.rs"], &[], None),
        ];
        assert!(matches!(
            compile_dag_wave_schedule(&raw_nodes, &BTreeSet::new()),
            Err(DagHarnessError::HazardsDetected { hazards })
                if hazards.iter().any(|h| h.kind == DagHazardKind::Raw)
        ));

        // 3. Same-wave symbol WAW hazard across distinct files
        let sym_nodes = vec![
            sample_node(
                "w1",
                &[],
                &[],
                &["src/a.rs"],
                &[" execution_supervisor "],
                None,
            ),
            sample_node(
                "w2",
                &[],
                &[],
                &["src/b.rs"],
                &[" execution_supervisor "],
                None,
            ),
        ];
        assert!(matches!(
            compile_dag_wave_schedule(&sym_nodes, &BTreeSet::new()),
            Err(DagHarnessError::HazardsDetected { hazards })
                if hazards.iter().any(|h| h.kind == DagHazardKind::Waw && h.conflict_target.starts_with("symbol:"))
        ));

        // 4. Cycle detection
        let cycle_nodes = vec![
            sample_node("c1", &["c2"], &[], &["src/c1.rs"], &[], None),
            sample_node("c2", &["c1"], &[], &["src/c2.rs"], &[], None),
        ];
        assert!(matches!(
            compile_dag_wave_schedule(&cycle_nodes, &BTreeSet::new()),
            Err(DagHarnessError::Cycle { .. })
        ));

        // 5. Excluded model rejection in DAG plan
        let mut excluded = BTreeSet::new();
        excluded.insert("claude-sonnet-4-6".to_owned());
        let excluded_nodes = vec![sample_node(
            "n1",
            &[],
            &[],
            &["src/a.rs"],
            &[],
            Some("claude-sonnet-4-6-high"),
        )];
        assert!(matches!(
            compile_dag_wave_schedule(&excluded_nodes, &excluded),
            Err(DagHarnessError::ExcludedModel { node_id, .. }) if node_id == "n1"
        ));
    }

    #[test]
    fn compiler_rejects_unknown_dependencies_and_unsafe_repository_paths() {
        let unknown_dependency = vec![sample_node(
            "worker",
            &["missing"],
            &[],
            &["src/worker.rs"],
            &[],
            None,
        )];
        assert!(matches!(
            compile_dag_wave_schedule(&unknown_dependency, &BTreeSet::new()),
            Err(DagHarnessError::UnknownDependency { .. })
        ));

        for path in [
            "../outside.rs",
            ".git/config",
            "src/.git/config",
            "C:/outside.rs",
        ] {
            let nodes = vec![sample_node("worker", &[], &[path], &[], &[], None)];
            assert!(
                matches!(
                    compile_dag_wave_schedule(&nodes, &BTreeSet::new()),
                    Err(DagHarnessError::UnsafePath { .. })
                ),
                "path should be rejected: {path}"
            );
        }
    }

    #[test]
    fn compiler_detects_raw_and_war_hazards_without_relying_on_node_order() {
        let nodes = vec![
            sample_node("first", &[], &["src/war.rs"], &["src/raw.rs"], &[], None),
            sample_node("second", &[], &["src/raw.rs"], &["src/war.rs"], &[], None),
        ];
        let hazards = hazards_from(compile_dag_wave_schedule(&nodes, &BTreeSet::new()));
        assert!(hazards.iter().any(|hazard| {
            hazard.kind == DagHazardKind::Raw && hazard.conflict_target == "src/raw.rs"
        }));
        assert!(hazards.iter().any(|hazard| {
            hazard.kind == DagHazardKind::War && hazard.conflict_target == "src/war.rs"
        }));
    }

    #[test]
    fn compiler_detects_unordered_waw_across_different_waves() {
        let nodes = vec![
            sample_node(
                "later-writer",
                &["root"],
                &[],
                &["src/shared.rs"],
                &[],
                None,
            ),
            sample_node("root", &[], &[], &[], &[], None),
            sample_node(
                "independent-writer",
                &[],
                &[],
                &["src/shared.rs"],
                &[],
                None,
            ),
        ];
        let hazards = hazards_from(compile_dag_wave_schedule(&nodes, &BTreeSet::new()));
        assert!(hazards.iter().any(|hazard| {
            hazard.kind == DagHazardKind::Waw
                && hazard.conflict_target == "src/shared.rs"
                && !hazard.same_wave
        }));
    }

    fn one_file_proof(
        node: &DagHarnessNode,
        path: &str,
        state: FilePreimageState,
    ) -> Result<VerifiedWritePreimages, DagHarnessError> {
        verify_scoped_write_preimages(
            &node.node_id,
            &node.write_files,
            &[path.to_owned()],
            &[PreimageFileExpectation {
                path: path.to_owned(),
                expected: state,
            }],
            &[ObservedFilePreimage {
                path: path.to_owned(),
                actual: state,
            }],
        )
    }

    fn passing_gate() -> DagGateProof {
        DagGateProof {
            executed: true,
            exit_code: Some(0),
            stdout_digest_sha256: Some([0x22; 32]),
            command_id: "cargo test".to_owned(),
            verified_input_tree_blake3: Some([0x55; 32]),
        }
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn stopped_node_requires_gate_and_manifest_checks_before_verification() -> TestResult {
        let node = sample_node(
            "n1",
            &[],
            &["src/lib.rs"],
            &["src/feature.rs"],
            &[],
            Some("gpt-6-astra"),
        );
        let preimage_state = FilePreimageState::Present {
            sha256: Some([0x33; 32]),
            blake3: Some([0x44; 32]),
        };
        let preimage_proof = one_file_proof(&node, "src/feature.rs", preimage_state)?;
        let receipt = DagNodeExecutionReceipt {
            node_id: "n1".to_owned(),
            requested_model: "gpt-6-astra".to_owned(),
            actual_model: "gpt-6-astra".to_owned(),
            model_mismatch: false,
            status_succeeded: true,
            owned_processes_closed: true,
            changed_files: vec!["src/feature.rs".to_owned()],
            pre_manifest_digest_sha256: preimage_proof.manifest_digest_sha256(),
            isolated_post_tree_blake3: [0x55; 32],
        };
        let failing_gate = DagGateProof {
            executed: true,
            exit_code: Some(1),
            stdout_digest_sha256: Some([0x11; 32]),
            command_id: "cargo test".to_owned(),
            verified_input_tree_blake3: None,
        };
        let gate = passing_gate();
        assert!(matches!(
            evaluate_dag_node_verification(
                &node,
                DagNodeLifecycleState::Pending,
                &receipt,
                &preimage_proof,
                &gate,
                &[],
                &BTreeSet::new(),
            ),
            Err(DagHarnessError::SettlementRequiresStopped { .. })
        ));
        assert!(matches!(
            evaluate_dag_node_verification(
                &node,
                DagNodeLifecycleState::Stopped,
                &receipt,
                &preimage_proof,
                &failing_gate,
                &[],
                &BTreeSet::new(),
            ),
            Err(DagHarnessError::VerificationRejected { .. })
        ));

        let mut different_command = passing_gate();
        different_command.command_id = "different command".to_owned();
        assert!(
            evaluate_dag_node_verification(
                &node,
                DagNodeLifecycleState::Stopped,
                &receipt,
                &preimage_proof,
                &different_command,
                &[],
                &BTreeSet::new(),
            )
            .is_err()
        );

        let mut different_input = passing_gate();
        different_input.verified_input_tree_blake3 = Some([0xAA; 32]);
        assert!(
            evaluate_dag_node_verification(
                &node,
                DagNodeLifecycleState::Stopped,
                &receipt,
                &preimage_proof,
                &different_input,
                &[],
                &BTreeSet::new(),
            )
            .is_err()
        );
        let evidence = evaluate_dag_node_verification(
            &node,
            DagNodeLifecycleState::Stopped,
            &receipt,
            &preimage_proof,
            &gate,
            &[],
            &BTreeSet::new(),
        )?;
        assert_eq!(evidence.state(), DagNodeLifecycleState::Verified);

        let mut wrong_manifest_receipt = receipt;
        wrong_manifest_receipt.pre_manifest_digest_sha256 = [0x77; 32];
        assert!(matches!(
            evaluate_dag_node_verification(
                &node,
                DagNodeLifecycleState::Stopped,
                &wrong_manifest_receipt,
                &preimage_proof,
                &gate,
                &[],
                &BTreeSet::new(),
            ),
            Err(DagHarnessError::PreimageProofMismatch { .. })
        ));
        Ok(())
    }

    #[test]
    fn settlement_requires_preimages_for_exact_changed_files() -> TestResult {
        let node = sample_node(
            "n1",
            &[],
            &[],
            &["src/feature.rs", "src/other.rs"],
            &[],
            Some("gpt-6-astra"),
        );
        let preimage_state = FilePreimageState::Present {
            sha256: Some([0x66; 32]),
            blake3: None,
        };
        let proof = one_file_proof(&node, "src/other.rs", preimage_state)?;
        let receipt = DagNodeExecutionReceipt {
            node_id: "n1".to_owned(),
            requested_model: "gpt-6-astra".to_owned(),
            actual_model: "gpt-6-astra".to_owned(),
            model_mismatch: false,
            status_succeeded: true,
            owned_processes_closed: true,
            changed_files: vec!["src/feature.rs".to_owned()],
            pre_manifest_digest_sha256: proof.manifest_digest_sha256(),
            isolated_post_tree_blake3: [0x55; 32],
        };
        assert!(matches!(
            evaluate_dag_node_verification(
                &node,
                DagNodeLifecycleState::Stopped,
                &receipt,
                &proof,
                &passing_gate(),
                &[],
                &BTreeSet::new(),
            ),
            Err(DagHarnessError::PreimageProofMismatch { .. })
        ));
        Ok(())
    }

    #[test]
    fn agent_report_limits_total_bytes_and_items() {
        let oversized_summary = "x".repeat(MAX_AGENT_REPORT_BYTES + 500);
        let report = UntrustedAgentReport::new_bounded(
            oversized_summary,
            vec!["decision-1".to_owned()],
            vec!["caveat-1".to_owned()],
        );
        assert!(report.truncated);
        assert_eq!(report.summary.len(), MAX_AGENT_REPORT_BYTES);

        let excessive_items = UntrustedAgentReport::new_bounded(
            "summary",
            (0..MAX_AGENT_REPORT_ITEMS)
                .map(|index| index.to_string())
                .collect(),
            vec!["one more than the combined item budget".to_owned()],
        );
        assert!(excessive_items.truncated);
        assert_eq!(
            excessive_items.decisions.len() + excessive_items.caveats.len(),
            MAX_AGENT_REPORT_ITEMS
        );
    }

    #[test]
    fn preimage_manifest_verifies_both_digests_and_full_workspace_entries() -> TestResult {
        let bytes = b"preimage fixture";
        let sha256: [u8; 32] = Sha256::digest(bytes).into();
        let blake3: [u8; 32] = *blake3::hash(bytes).as_bytes();
        let declared = vec!["src/lib.rs".to_owned()];
        let patch_paths = vec!["src/lib.rs".to_owned()];
        let expected = FilePreimageState::Present {
            sha256: Some(sha256),
            blake3: Some(blake3),
        };
        let expectations = vec![PreimageFileExpectation {
            path: "src/lib.rs".to_owned(),
            expected,
        }];
        let observed = vec![
            ObservedFilePreimage {
                path: "README.md".to_owned(),
                actual: FilePreimageState::Present {
                    sha256: Some([0x44; 32]),
                    blake3: Some([0x55; 32]),
                },
            },
            ObservedFilePreimage {
                path: "src/lib.rs".to_owned(),
                actual: expected,
            },
        ];
        let proof =
            verify_scoped_write_preimages("n1", &declared, &patch_paths, &expectations, &observed)?;
        assert_eq!(proof.file_paths().collect::<Vec<_>>(), ["src/lib.rs"]);

        let mut wrong_blake3 = blake3;
        wrong_blake3[0] ^= 1;
        let wrong_observed = vec![ObservedFilePreimage {
            path: "src/lib.rs".to_owned(),
            actual: FilePreimageState::Present {
                sha256: Some(sha256),
                blake3: Some(wrong_blake3),
            },
        }];
        assert!(matches!(
            verify_scoped_write_preimages(
                "n1",
                &declared,
                &patch_paths,
                &expectations,
                &wrong_observed,
            ),
            Err(DagHarnessError::PreimageMismatch { .. })
        ));

        Ok(())
    }

    #[test]
    fn preimage_manifest_rejects_missing_and_out_of_scope_evidence() {
        let declared = vec!["src/lib.rs".to_owned()];
        let patch_paths = vec!["src/lib.rs".to_owned()];
        let expectation = PreimageFileExpectation {
            path: "src/lib.rs".to_owned(),
            expected: FilePreimageState::Present {
                sha256: Some([0x22; 32]),
                blake3: None,
            },
        };
        let observed = vec![ObservedFilePreimage {
            path: "src/lib.rs".to_owned(),
            actual: expectation.expected,
        }];
        assert!(matches!(
            verify_scoped_write_preimages("n1", &declared, &patch_paths, &[], &observed),
            Err(DagHarnessError::MissingPreimageExpectation { .. })
        ));
        assert!(matches!(
            verify_scoped_write_preimages("n1", &declared, &[], &[], &observed),
            Err(DagHarnessError::MissingPreimageExpectation { .. })
        ));
        assert!(matches!(
            verify_scoped_write_preimages(
                "n1",
                &declared,
                &patch_paths,
                std::slice::from_ref(&expectation),
                &[],
            ),
            Err(DagHarnessError::PreimageMismatch { .. })
        ));
        assert!(matches!(
            verify_scoped_write_preimages("n1", &["../outside.rs".to_owned()], &[], &[], &[]),
            Err(DagHarnessError::UnsafePath { .. })
        ));

        let out_of_scope = vec![PreimageFileExpectation {
            path: "src/other.rs".to_owned(),
            expected: expectation.expected,
        }];
        assert!(matches!(
            verify_scoped_write_preimages(
                "n1",
                &declared,
                &["src/other.rs".to_owned()],
                &out_of_scope,
                &observed,
            ),
            Err(DagHarnessError::OutOfScopeWrite { .. })
        ));
    }

    #[test]
    fn preimage_manifest_distinguishes_absent_files_from_missing_observations() -> TestResult {
        let path = "src/new.rs".to_owned();
        let expectations = vec![PreimageFileExpectation {
            path: path.clone(),
            expected: FilePreimageState::Absent,
        }];
        let observations = vec![ObservedFilePreimage {
            path: path.clone(),
            actual: FilePreimageState::Absent,
        }];
        let proof = verify_scoped_write_preimages(
            "n1",
            std::slice::from_ref(&path),
            std::slice::from_ref(&path),
            &expectations,
            &observations,
        )?;
        assert_eq!(proof.file_paths().collect::<Vec<_>>(), [path.as_str()]);
        assert!(matches!(
            verify_scoped_write_preimages(
                "n1",
                std::slice::from_ref(&path),
                std::slice::from_ref(&path),
                &expectations,
                &[],
            ),
            Err(DagHarnessError::PreimageMismatch { .. })
        ));
        Ok(())
    }

    #[test]
    fn settlement_rejects_receipt_for_a_different_node() -> TestResult {
        let node = sample_node("n1", &[], &[], &[], &[], Some("gpt-6-astra"));
        let preimage_proof = verify_scoped_write_preimages("n1", &[], &[], &[], &[])?;
        let receipt = DagNodeExecutionReceipt {
            node_id: "other".to_owned(),
            requested_model: "gpt-6-astra".to_owned(),
            actual_model: "gpt-6-astra".to_owned(),
            model_mismatch: false,
            status_succeeded: true,
            owned_processes_closed: true,
            changed_files: Vec::new(),
            pre_manifest_digest_sha256: preimage_proof.manifest_digest_sha256(),
            isolated_post_tree_blake3: [0x55; 32],
        };
        let gate = DagGateProof {
            executed: true,
            exit_code: Some(0),
            stdout_digest_sha256: Some([0x22; 32]),
            command_id: "cargo test".to_owned(),
            verified_input_tree_blake3: Some([0x55; 32]),
        };
        assert!(matches!(
            evaluate_dag_node_verification(
                &node,
                DagNodeLifecycleState::Stopped,
                &receipt,
                &preimage_proof,
                &gate,
                &[],
                &BTreeSet::new(),
            ),
            Err(DagHarnessError::VerificationRejected { .. })
        ));
        Ok(())
    }

    #[test]
    fn handoff_digest_covers_the_complete_agent_report() -> TestResult {
        let node = sample_node("n1", &[], &[], &[], &[], Some("gpt-6-astra"));
        let proof = verify_scoped_write_preimages("n1", &[], &[], &[], &[])?;
        let gate = DagGateProof {
            executed: true,
            exit_code: Some(0),
            stdout_digest_sha256: Some([0x22; 32]),
            command_id: "cargo test".to_owned(),
            verified_input_tree_blake3: Some([0x55; 32]),
        };
        let receipt = DagNodeExecutionReceipt {
            node_id: "n1".to_owned(),
            requested_model: "gpt-6-astra".to_owned(),
            actual_model: "gpt-6-astra".to_owned(),
            model_mismatch: false,
            status_succeeded: true,
            owned_processes_closed: true,
            changed_files: Vec::new(),
            pre_manifest_digest_sha256: proof.manifest_digest_sha256(),
            isolated_post_tree_blake3: [0x55; 32],
        };
        let evidence = evaluate_dag_node_verification(
            &node,
            DagNodeLifecycleState::Stopped,
            &receipt,
            &proof,
            &gate,
            &[],
            &BTreeSet::new(),
        )?;
        let first = BoundedNodeHandoff::build(
            evidence.clone(),
            Vec::new(),
            UntrustedAgentReport::new_bounded(
                "same summary",
                vec!["decision-a".to_owned()],
                vec!["caveat-a".to_owned()],
            ),
        )?;
        let second = BoundedNodeHandoff::build(
            evidence,
            Vec::new(),
            UntrustedAgentReport::new_bounded(
                "same summary",
                vec!["decision-b".to_owned()],
                vec!["caveat-a".to_owned()],
            ),
        )?;
        assert_ne!(first.content_digest_sha256, second.content_digest_sha256);

        let encoded = serde_json::to_vec(&first)?;
        assert!(encoded.len() <= MAX_NODE_HANDOFF_RECORD_BYTES);
        assert_eq!(
            first.content_digest_sha256(),
            compute_handoff_digest(&first)
        );

        let mut tampered = first;
        tampered.agent_report.summary.push('!');
        assert_eq!(
            tampered.validate(),
            Err(DagHarnessError::HandoffDigestMismatch)
        );

        let oversized_evidence = VerifiedNodeEvidence {
            node_id: "n1".to_owned(),
            system_facts: HandoffSystemFacts {
                actual_model: "gpt-6-astra".to_owned(),
                changed_files: vec![format!(
                    "src/{}.rs",
                    "x".repeat(MAX_NODE_HANDOFF_RECORD_BYTES)
                )],
                pre_manifest_digest: [0x10; 32],
                post_manifest_digest: [0x55; 32],
                gate: gate.clone(),
            },
        };
        assert!(matches!(
            BoundedNodeHandoff::build(
                oversized_evidence,
                Vec::new(),
                UntrustedAgentReport::new_bounded("", Vec::new(), Vec::new()),
            ),
            Err(DagHarnessError::HandoffRecordTooLarge { .. })
        ));
        Ok(())
    }
}
