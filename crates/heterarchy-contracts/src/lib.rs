//! Canonical lightweight contract types, runtime policy bounds, roster budget
//! validation, and baseline anchor invariants shared across Orchestration crates.

use std::fmt;
use std::str::FromStr;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use thiserror::Error;

/// Fail-closed validation errors for Orchestration contract types.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ContractError {
    #[error("invalid execution plan kind: '{0}'")]
    InvalidExecutionPlanKind(String),
    #[error("invalid staffing policy kind: '{0}'")]
    InvalidStaffingPolicyKind(String),
    #[error("invalid orchestration run status: '{0}'")]
    InvalidRunStatus(String),
    #[error(
        "invalid lease policy (ttl_ms={ttl_ms}, heartbeat_ms={heartbeat_ms}): ttl_ms must be within 10000..=600000 and heartbeat_ms * 2 <= ttl_ms"
    )]
    InvalidLeasePolicy { ttl_ms: u64, heartbeat_ms: u64 },
    #[error("invalid runtime policy: {0}")]
    InvalidRuntimePolicy(&'static str),
    #[error("requested roster count {requested} is outside allowed bounds {min}..={max}")]
    RosterCountOutOfBounds { requested: u32, min: u32, max: u32 },
    #[error("baseline commit OID must be 40..=64 ASCII hex characters")]
    InvalidBaselineCommitOid,
    #[error("placeholder repeated-character baseline commit OID is forbidden")]
    PlaceholderBaselineCommitOid,
    #[error("all-zero or repeated-byte placeholder baseline tree BLAKE3 digest is forbidden")]
    PlaceholderBaselineTreeDigest,
}

/// Top-level execution plan structure persisted for a DAG/Orchestration run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ExecutionPlanKind {
    Graph,
}

impl ExecutionPlanKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Graph => "GRAPH",
        }
    }
}

impl fmt::Display for ExecutionPlanKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl FromStr for ExecutionPlanKind {
    type Err = ContractError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw.trim() {
            "GRAPH" => Ok(Self::Graph),
            other => Err(ContractError::InvalidExecutionPlanKind(other.to_owned())),
        }
    }
}

/// Staffing policy governing whether the Coordinator recruits specialists autonomously
/// or executes a caller-supplied manual roster.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum StaffingPolicyKind {
    Auto,
    Manual,
}

impl StaffingPolicyKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Auto => "AUTO",
            Self::Manual => "MANUAL",
        }
    }
}

impl fmt::Display for StaffingPolicyKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl FromStr for StaffingPolicyKind {
    type Err = ContractError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw.trim() {
            "AUTO" => Ok(Self::Auto),
            "MANUAL" => Ok(Self::Manual),
            other => Err(ContractError::InvalidStaffingPolicyKind(other.to_owned())),
        }
    }
}

/// Canonical lifecycle status vocabulary for Orchestration runs.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum OrchestrationRunStatus {
    Active,
    Converging,
    CandidateReady,
    ReplanRequested,
    HumanReview,
    Settled,
    Aborted,
}

impl OrchestrationRunStatus {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Active => "ACTIVE",
            Self::Converging => "CONVERGING",
            Self::CandidateReady => "CANDIDATE_READY",
            Self::ReplanRequested => "REPLAN_REQUESTED",
            Self::HumanReview => "HUMAN_REVIEW",
            Self::Settled => "SETTLED",
            Self::Aborted => "ABORTED",
        }
    }
}

impl fmt::Display for OrchestrationRunStatus {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl FromStr for OrchestrationRunStatus {
    type Err = ContractError;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw.trim() {
            "ACTIVE" => Ok(Self::Active),
            "CONVERGING" => Ok(Self::Converging),
            "CANDIDATE_READY" => Ok(Self::CandidateReady),
            "REPLAN_REQUESTED" => Ok(Self::ReplanRequested),
            "HUMAN_REVIEW" => Ok(Self::HumanReview),
            "SETTLED" => Ok(Self::Settled),
            "ABORTED" => Ok(Self::Aborted),
            other => Err(ContractError::InvalidRunStatus(other.to_owned())),
        }
    }
}

/// Canonical RPC method names shared between Orchestration, Forge, and Gateway boundaries.
pub struct CanonicalRpcMethod;

impl CanonicalRpcMethod {
    pub const LOCATION_LIST: &'static str = "location.list";
    pub const WORKSPACE_SCOPE_SNAPSHOT: &'static str = "workspace.scope_snapshot";
    pub const WORKSPACE_INVENTORY: &'static str = "workspace.inventory";
    pub const WORKSPACE_LIST_LEGACY: &'static str = "workspace.list";
}

/// Bounded liveness lease policy for active DAG/Orchestration drivers.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeasePolicy {
    pub ttl_ms: u64,
    pub heartbeat_ms: u64,
}

impl LeasePolicy {
    pub const MIN_TTL_MS: u64 = 10_000;
    pub const MAX_TTL_MS: u64 = 600_000;
    pub const DEFAULT_TTL_MS: u64 = 90_000;
    pub const DEFAULT_HEARTBEAT_MS: u64 = 20_000;

    /// Construct and validate a [`LeasePolicy`].
    ///
    /// # Errors
    /// Rejects `ttl_ms` outside `10_000..=600_000`, zero `heartbeat_ms`, or
    /// `heartbeat_ms * 2 > ttl_ms`.
    pub fn try_new(ttl_ms: u64, heartbeat_ms: u64) -> Result<Self, ContractError> {
        let policy = Self {
            ttl_ms,
            heartbeat_ms,
        };
        policy.validate()?;
        Ok(policy)
    }

    /// Validate that `ttl_ms` and `heartbeat_ms` satisfy fail-fast liveness bounds.
    ///
    /// # Errors
    /// Returns [`ContractError::InvalidLeasePolicy`] on any out-of-range configuration.
    pub fn validate(&self) -> Result<(), ContractError> {
        let valid_ttl = (Self::MIN_TTL_MS..=Self::MAX_TTL_MS).contains(&self.ttl_ms);
        let valid_heartbeat = self.heartbeat_ms > 0
            && self
                .heartbeat_ms
                .checked_mul(2)
                .is_some_and(|twice| twice <= self.ttl_ms);
        if !valid_ttl || !valid_heartbeat {
            return Err(ContractError::InvalidLeasePolicy {
                ttl_ms: self.ttl_ms,
                heartbeat_ms: self.heartbeat_ms,
            });
        }
        Ok(())
    }

    /// Return `ttl_ms` as `i64` for millisecond-epoch lease expiration arithmetic.
    #[must_use]
    pub const fn ttl_ms_i64(self) -> i64 {
        #[allow(clippy::cast_possible_wrap)]
        let value = self.ttl_ms as i64;
        value
    }

    /// Return `heartbeat_ms` as a [`Duration`].
    #[must_use]
    pub const fn heartbeat_duration(self) -> Duration {
        Duration::from_millis(self.heartbeat_ms)
    }
}

impl Default for LeasePolicy {
    fn default() -> Self {
        Self {
            ttl_ms: Self::DEFAULT_TTL_MS,
            heartbeat_ms: Self::DEFAULT_HEARTBEAT_MS,
        }
    }
}

/// Canonical runtime policy constants and fail-fast bounds for Orchestration execution.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RuntimePolicy {
    pub lease: LeasePolicy,
    pub max_launch_agents: u32,
    pub max_replans_per_run: u32,
    pub max_attempts_per_node: u32,
    pub quiescence_term_grace_ms: u64,
    pub quiescence_reap_wait_ms: u64,
    pub autonomous_dag_max_spawn_depth: u8,
}

impl RuntimePolicy {
    /// Validate all nested lease and runtime execution bounds.
    ///
    /// # Errors
    /// Fails closed on out-of-range lease policy or runtime limits.
    pub fn validate(&self) -> Result<(), ContractError> {
        self.lease.validate()?;
        if !(1..=256).contains(&self.max_launch_agents) {
            return Err(ContractError::InvalidRuntimePolicy(
                "max_launch_agents must be in 1..=256",
            ));
        }
        if self.max_attempts_per_node == 0 {
            return Err(ContractError::InvalidRuntimePolicy(
                "max_attempts_per_node must be >= 1",
            ));
        }
        if self.quiescence_term_grace_ms == 0 || self.quiescence_reap_wait_ms == 0 {
            return Err(ContractError::InvalidRuntimePolicy(
                "quiescence wait durations must be > 0",
            ));
        }
        if self.autonomous_dag_max_spawn_depth > 4 {
            return Err(ContractError::InvalidRuntimePolicy(
                "autonomous spawn depth must be <= 4",
            ));
        }
        Ok(())
    }
}

impl Default for RuntimePolicy {
    fn default() -> Self {
        Self {
            lease: LeasePolicy::default(),
            max_launch_agents: 12,
            max_replans_per_run: 2,
            max_attempts_per_node: 3,
            quiescence_term_grace_ms: 10_000,
            quiescence_reap_wait_ms: 5_000,
            autonomous_dag_max_spawn_depth: 2,
        }
    }
}

/// Validated roster headcount budget that rejects out-of-bounds member counts
/// instead of silently mutating caller-requested member counts.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct RosterBudget {
    max_members: u32,
}

impl RosterBudget {
    /// Validate `requested_count` against the default [`RuntimePolicy`].
    ///
    /// # Errors
    /// Rejects counts outside `1..=12`.
    pub fn try_new(requested_count: u32) -> Result<Self, ContractError> {
        Self::try_new_with_policy(requested_count, &RuntimePolicy::default())
    }

    /// Validate `requested_count` against an explicit [`RuntimePolicy`].
    ///
    /// # Errors
    /// Fails closed if `policy` is invalid or `requested_count` is out of bounds.
    pub fn try_new_with_policy(
        requested_count: u32,
        policy: &RuntimePolicy,
    ) -> Result<Self, ContractError> {
        policy.validate()?;
        if requested_count < 1 || requested_count > policy.max_launch_agents {
            return Err(ContractError::RosterCountOutOfBounds {
                requested: requested_count,
                min: 1,
                max: policy.max_launch_agents,
            });
        }
        Ok(Self {
            max_members: requested_count,
        })
    }

    #[must_use]
    pub const fn max_members(self) -> u32 {
        self.max_members
    }
}

/// Cryptographic baseline anchor for an Orchestration/DAG run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(tag = "kind", rename_all = "SCREAMING_SNAKE_CASE")]
pub enum RunAnchor {
    ReadOnly,
    MutableGitSealed {
        baseline_commit_oid: String,
        baseline_tree_blake3: [u8; 32],
    },
}

impl RunAnchor {
    /// Construct and validate a [`RunAnchor::MutableGitSealed`] anchor, rejecting
    /// malformed OIDs, repeated-single-char placeholder OIDs (such as `"aaaa...aa"`),
    /// and all-zero or repeated-single-byte placeholder tree digests (such as `[0xbb; 32]`).
    ///
    /// # Errors
    /// Fails closed with [`ContractError`] when commit OID or tree digest is invalid
    /// or a placeholder sentinel.
    pub fn mutable_git_sealed(
        baseline_commit_oid: impl Into<String>,
        baseline_tree_blake3: [u8; 32],
    ) -> Result<Self, ContractError> {
        let normalized_oid = baseline_commit_oid.into().trim().to_ascii_lowercase();
        let anchor = Self::MutableGitSealed {
            baseline_commit_oid: normalized_oid,
            baseline_tree_blake3,
        };
        anchor.validate()?;
        Ok(anchor)
    }

    /// Validate that this anchor carries real non-placeholder cryptographic identifiers.
    ///
    /// # Errors
    /// Returns [`ContractError`] on invalid or placeholder commit OID / tree BLAKE3 digest.
    pub fn validate(&self) -> Result<(), ContractError> {
        let Self::MutableGitSealed {
            baseline_commit_oid,
            baseline_tree_blake3,
        } = self
        else {
            return Ok(());
        };
        validate_baseline_commit_oid(baseline_commit_oid)?;
        validate_baseline_tree_blake3(baseline_tree_blake3)?;
        Ok(())
    }
}

/// Validate a baseline commit OID (`40..=64` ASCII hex chars, non-placeholder).
///
/// # Errors
/// Rejects invalid lengths/characters and repeated-single-char sentinel OIDs.
pub fn validate_baseline_commit_oid(oid: &str) -> Result<(), ContractError> {
    let trimmed = oid.trim();
    if !(40..=64).contains(&trimmed.len()) || !trimmed.bytes().all(|byte| byte.is_ascii_hexdigit())
    {
        return Err(ContractError::InvalidBaselineCommitOid);
    }
    let bytes = trimmed.as_bytes();
    if bytes
        .iter()
        .all(|&byte| byte.eq_ignore_ascii_case(&bytes[0]))
    {
        return Err(ContractError::PlaceholderBaselineCommitOid);
    }
    Ok(())
}

/// Validate a baseline tree BLAKE3 digest (rejects all-zero and repeated-single-byte sentinels).
///
/// # Errors
/// Returns [`ContractError::PlaceholderBaselineTreeDigest`] if all 32 bytes are identical.
pub fn validate_baseline_tree_blake3(digest: &[u8; 32]) -> Result<(), ContractError> {
    if digest.iter().all(|&byte| byte == digest[0]) {
        return Err(ContractError::PlaceholderBaselineTreeDigest);
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn enum_str_and_from_str_round_trips_and_rejects_unknown_tokens() -> Result<(), ContractError> {
        assert_eq!(ExecutionPlanKind::Graph.as_str(), "GRAPH");
        assert_eq!(
            "GRAPH".parse::<ExecutionPlanKind>()?,
            ExecutionPlanKind::Graph
        );
        assert!("BOARD".parse::<ExecutionPlanKind>().is_err());
        assert!("DAG".parse::<ExecutionPlanKind>().is_err());

        assert_eq!(StaffingPolicyKind::Auto.as_str(), "AUTO");
        assert_eq!(StaffingPolicyKind::Manual.as_str(), "MANUAL");
        assert_eq!(
            "AUTO".parse::<StaffingPolicyKind>()?,
            StaffingPolicyKind::Auto
        );
        assert_eq!(
            "MANUAL".parse::<StaffingPolicyKind>()?,
            StaffingPolicyKind::Manual
        );
        assert!("DYNAMIC".parse::<StaffingPolicyKind>().is_err());

        assert_eq!(
            OrchestrationRunStatus::ReplanRequested.as_str(),
            "REPLAN_REQUESTED"
        );
        assert_eq!(OrchestrationRunStatus::HumanReview.as_str(), "HUMAN_REVIEW");
        assert_eq!(
            "REPLAN_REQUESTED".parse::<OrchestrationRunStatus>()?,
            OrchestrationRunStatus::ReplanRequested
        );
        assert_eq!(
            "HUMAN_REVIEW".parse::<OrchestrationRunStatus>()?,
            OrchestrationRunStatus::HumanReview
        );
        assert!("UNKNOWN".parse::<OrchestrationRunStatus>().is_err());

        assert_eq!(CanonicalRpcMethod::LOCATION_LIST, "location.list");
        assert_eq!(
            CanonicalRpcMethod::WORKSPACE_SCOPE_SNAPSHOT,
            "workspace.scope_snapshot"
        );
        assert_eq!(
            CanonicalRpcMethod::WORKSPACE_INVENTORY,
            "workspace.inventory"
        );
        assert_eq!(CanonicalRpcMethod::WORKSPACE_LIST_LEGACY, "workspace.list");
        Ok(())
    }

    #[test]
    fn lease_policy_rejects_out_of_range_ttl_and_insufficient_heartbeat_margin() {
        let default_policy = RuntimePolicy::default();
        assert_eq!(default_policy.validate(), Ok(()));
        assert_eq!(default_policy.lease.ttl_ms, 90_000);
        assert_eq!(default_policy.lease.heartbeat_ms, 20_000);

        assert!(LeasePolicy::try_new(9_999, 4_000).is_err());
        assert!(LeasePolicy::try_new(600_001, 20_000).is_err());
        assert!(LeasePolicy::try_new(90_000, 0).is_err());
        assert!(LeasePolicy::try_new(90_000, 45_001).is_err());
        assert_eq!(
            LeasePolicy::try_new(90_000, 45_000),
            Ok(LeasePolicy {
                ttl_ms: 90_000,
                heartbeat_ms: 45_000,
            })
        );
    }

    #[test]
    fn roster_budget_enforces_bounds_without_mutation() -> Result<(), ContractError> {
        assert!(matches!(
            RosterBudget::try_new(0),
            Err(ContractError::RosterCountOutOfBounds {
                requested: 0,
                min: 1,
                max: 12
            })
        ));
        assert!(matches!(
            RosterBudget::try_new(13),
            Err(ContractError::RosterCountOutOfBounds {
                requested: 13,
                min: 1,
                max: 12
            })
        ));
        assert_eq!(RosterBudget::try_new(1)?.max_members(), 1);
        assert_eq!(RosterBudget::try_new(2)?.max_members(), 2);
        assert_eq!(RosterBudget::try_new(12)?.max_members(), 12);
        Ok(())
    }

    #[test]
    fn run_anchor_rejects_placeholder_oids_and_repeated_byte_digests() -> Result<(), ContractError>
    {
        let mut real_tree = [0x11_u8; 32];
        real_tree[0] = 0x22;
        let real_oid = "0123456789abcdef0123456789abcdef01234567";

        assert_eq!(
            RunAnchor::mutable_git_sealed("a".repeat(40), real_tree),
            Err(ContractError::PlaceholderBaselineCommitOid)
        );
        assert_eq!(
            RunAnchor::mutable_git_sealed("0".repeat(64), real_tree),
            Err(ContractError::PlaceholderBaselineCommitOid)
        );
        assert_eq!(
            RunAnchor::mutable_git_sealed("short", real_tree),
            Err(ContractError::InvalidBaselineCommitOid)
        );
        assert_eq!(
            RunAnchor::mutable_git_sealed(real_oid, [0x00; 32]),
            Err(ContractError::PlaceholderBaselineTreeDigest)
        );
        assert_eq!(
            RunAnchor::mutable_git_sealed(real_oid, [0xbb; 32]),
            Err(ContractError::PlaceholderBaselineTreeDigest)
        );

        let sealed = RunAnchor::mutable_git_sealed(real_oid, real_tree)?;
        assert_eq!(sealed.validate(), Ok(()));
        assert_eq!(RunAnchor::ReadOnly.validate(), Ok(()));
        Ok(())
    }
}
