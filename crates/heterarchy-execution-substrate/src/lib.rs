//! Standalone execution substrate owning:
//! 1. `ExecutionPlanKind x StaffingPolicyKind` launch & resume classification
//! 2. Workspace-keyed serial `VerificationQueue` (`Semaphore(1)`)
//! 3. Per-node attempt and per-run replan budget counters (`max_attempts_per_node = 3`,
//!    `max_replans_per_run = 2`)
//! 4. Full quiescence barrier (`QuiescenceTracker`, `QuiescenceSnapshot`,
//!    `await_full_quiescence`) for safe `REPLAN_REQUESTED` transitions.

mod quiescence;

use std::collections::BTreeMap;
use std::sync::{Arc, Mutex};

use heterarchy_contracts::{
    ContractError, ExecutionPlanKind, RosterBudget, RuntimePolicy, StaffingPolicyKind,
};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::{OwnedSemaphorePermit, Semaphore};
use uuid::Uuid;

pub use quiescence::{
    DEFAULT_QUIESCENCE_TIMEOUT, QuiescenceCounterKind, QuiescenceGuard, QuiescenceSnapshot,
    QuiescenceTimeoutError, QuiescenceTracker, await_full_quiescence,
    default_quiescence_timeout_from_policy,
};

const MAX_TRACKED_VERIFICATION_WORKSPACES: usize = 256;

/// Launch style token mapped onto the canonical `ExecutionPlanKind::Graph x StaffingPolicyKind` matrix.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ExecutionLaunchStyle {
    Autonomous,
    StagedDagWaves,
    ManualRoster,
}

/// Canonical Graph execution classification of a DAG run's execution plan and staffing policy.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
pub struct ExecutionSubstrateMode {
    pub execution_plan: ExecutionPlanKind,
    pub staffing_policy: StaffingPolicyKind,
}

impl ExecutionSubstrateMode {
    #[must_use]
    pub const fn new(
        execution_plan: ExecutionPlanKind,
        staffing_policy: StaffingPolicyKind,
    ) -> Self {
        Self {
            execution_plan,
            staffing_policy,
        }
    }

    /// Classify a launch request from a canonical [`ExecutionLaunchStyle`] and whether
    /// the caller requested autonomous coordinator-led DAG staffing.
    #[must_use]
    pub const fn classify_launch_style(
        execution_style: ExecutionLaunchStyle,
        is_autonomous_dag: bool,
    ) -> Self {
        match execution_style {
            ExecutionLaunchStyle::Autonomous => {
                Self::new(ExecutionPlanKind::Graph, StaffingPolicyKind::Auto)
            }
            ExecutionLaunchStyle::StagedDagWaves if is_autonomous_dag => {
                Self::new(ExecutionPlanKind::Graph, StaffingPolicyKind::Auto)
            }
            ExecutionLaunchStyle::StagedDagWaves | ExecutionLaunchStyle::ManualRoster => {
                Self::new(ExecutionPlanKind::Graph, StaffingPolicyKind::Manual)
            }
        }
    }

    /// Classify a launch request from any wire execution style convertible into
    /// [`ExecutionLaunchStyle`] and whether the caller requested autonomous DAG staffing.
    #[must_use]
    pub fn classify_launch(
        execution_style: impl Into<ExecutionLaunchStyle>,
        is_autonomous_dag: bool,
    ) -> Self {
        Self::classify_launch_style(execution_style.into(), is_autonomous_dag)
    }

    #[must_use]
    pub const fn is_auto_staffed(self) -> bool {
        matches!(self.staffing_policy, StaffingPolicyKind::Auto)
    }

    #[must_use]
    pub const fn is_autonomous_dag(self) -> bool {
        matches!(
            (self.execution_plan, self.staffing_policy),
            (ExecutionPlanKind::Graph, StaffingPolicyKind::Auto)
        )
    }

    /// Validate requested roster headcount against canonical contract bounds
    /// without mutating the count.
    ///
    /// # Errors
    /// Propagates [`ContractError`] on out-of-range counts.
    pub fn validate_roster_budget(
        self,
        requested_count: u32,
    ) -> Result<RosterBudget, ContractError> {
        RosterBudget::try_new(requested_count)
    }

    #[must_use]
    pub const fn autonomous_max_spawn_depth(self, policy: &RuntimePolicy) -> u8 {
        match self.execution_plan {
            ExecutionPlanKind::Graph => policy.autonomous_dag_max_spawn_depth,
        }
    }
}

/// Deterministic resume driver dispatch target derived strictly from persisted
/// `(ExecutionPlanKind::Graph, StaffingPolicyKind)` and coordinator progress — never prompt text.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SubstrateResumeRoute {
    AutonomousDagFresh,
    StagedDagWavesRemaining,
}

#[must_use]
pub const fn classify_resume_route(
    mode: ExecutionSubstrateMode,
    is_fresh_coordinator_turn: bool,
) -> SubstrateResumeRoute {
    match (mode.execution_plan, mode.staffing_policy) {
        (ExecutionPlanKind::Graph, StaffingPolicyKind::Auto) if is_fresh_coordinator_turn => {
            SubstrateResumeRoute::AutonomousDagFresh
        }
        (ExecutionPlanKind::Graph, StaffingPolicyKind::Auto | StaffingPolicyKind::Manual) => {
            SubstrateResumeRoute::StagedDagWavesRemaining
        }
    }
}

/// Workspace-keyed serial verification gate (`Semaphore(1)` per workspace).
///
/// Guarantees at most one verification/convergence phase runs at a time per workspace
/// without holding any mutex across `.await`.
#[derive(Debug)]
pub struct VerificationQueue<K = Uuid> {
    slots: Arc<Mutex<BTreeMap<K, Arc<Semaphore>>>>,
}

impl<K> Clone for VerificationQueue<K> {
    fn clone(&self) -> Self {
        Self {
            slots: Arc::clone(&self.slots),
        }
    }
}

impl<K> Default for VerificationQueue<K> {
    fn default() -> Self {
        Self {
            slots: Arc::new(Mutex::new(BTreeMap::new())),
        }
    }
}

impl<K: Ord> VerificationQueue<K> {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    /// Acquire the exclusive serial verification permit for `workspace_id`.
    ///
    /// # Errors
    /// Returns an error if the internal lock is poisoned or the semaphore is closed.
    pub async fn acquire_workspace_permit(
        &self,
        workspace_id: K,
    ) -> Result<OwnedSemaphorePermit, &'static str> {
        let semaphore = {
            let mut guard = self
                .slots
                .lock()
                .map_err(|_| "verification queue lock poisoned")?;
            if !guard.contains_key(&workspace_id)
                && guard.len() >= MAX_TRACKED_VERIFICATION_WORKSPACES
            {
                guard.retain(|_, sem| Arc::strong_count(sem) > 1 || sem.available_permits() == 0);
            }
            Arc::clone(
                guard
                    .entry(workspace_id)
                    .or_insert_with(|| Arc::new(Semaphore::new(1))),
            )
        };
        semaphore
            .acquire_owned()
            .await
            .map_err(|_| "verification queue semaphore closed")
    }
}

/// Exhaustion reason for execution substrate attempt or replan budgets.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum BudgetExhausted {
    #[error("node {node_id} exhausted max attempts ({max_attempts})")]
    NodeAttempts { node_id: Uuid, max_attempts: u32 },
    #[error("run exhausted max replans ({max_replans})")]
    RunReplans { max_replans: u32 },
}

/// Per-run tracker enforcing canonical `max_attempts_per_node` (`3`) and
/// `max_replans_per_run` (`2`) counters from [`RuntimePolicy`].
#[derive(Debug, Clone)]
pub struct ExecutionBudgetTracker {
    max_attempts_per_node: u32,
    max_replans_per_run: u32,
    node_attempts: BTreeMap<Uuid, u32>,
    replans_used: u32,
}

impl ExecutionBudgetTracker {
    #[must_use]
    pub fn from_policy(policy: &RuntimePolicy) -> Self {
        Self {
            max_attempts_per_node: policy.max_attempts_per_node,
            max_replans_per_run: policy.max_replans_per_run,
            node_attempts: BTreeMap::new(),
            replans_used: 0,
        }
    }

    #[must_use]
    pub const fn max_attempts_per_node(&self) -> u32 {
        self.max_attempts_per_node
    }

    #[must_use]
    pub const fn max_replans_per_run(&self) -> u32 {
        self.max_replans_per_run
    }

    #[must_use]
    pub const fn replans_used(&self) -> u32 {
        self.replans_used
    }

    #[must_use]
    pub const fn remaining_replans(&self) -> u32 {
        self.max_replans_per_run.saturating_sub(self.replans_used)
    }

    #[must_use]
    pub fn node_attempts(&self, node_id: Uuid) -> u32 {
        self.node_attempts.get(&node_id).copied().unwrap_or(0)
    }

    #[must_use]
    pub fn remaining_node_attempts(&self, node_id: Uuid) -> u32 {
        self.max_attempts_per_node
            .saturating_sub(self.node_attempts(node_id))
    }

    /// Record one execution attempt for `node_id`, returning the 1-based attempt number
    /// or failing closed once `max_attempts_per_node` is exceeded.
    ///
    /// # Errors
    /// Returns [`BudgetExhausted::NodeAttempts`] when `node_id` has exhausted its attempts.
    pub fn record_node_attempt(&mut self, node_id: Uuid) -> Result<u32, BudgetExhausted> {
        let count = self.node_attempts.entry(node_id).or_insert(0);
        if *count >= self.max_attempts_per_node {
            return Err(BudgetExhausted::NodeAttempts {
                node_id,
                max_attempts: self.max_attempts_per_node,
            });
        }
        *count = count.saturating_add(1);
        Ok(*count)
    }

    /// Record one run-level replan/repair cycle, failing closed once
    /// `max_replans_per_run` is exceeded.
    ///
    /// # Errors
    /// Returns [`BudgetExhausted::RunReplans`] when the replan budget is exhausted.
    pub fn record_replan(&mut self) -> Result<u32, BudgetExhausted> {
        if self.replans_used >= self.max_replans_per_run {
            return Err(BudgetExhausted::RunReplans {
                max_replans: self.max_replans_per_run,
            });
        }
        self.replans_used = self.replans_used.saturating_add(1);
        Ok(self.replans_used)
    }
}

impl Default for ExecutionBudgetTracker {
    fn default() -> Self {
        Self::from_policy(&RuntimePolicy::default())
    }
}

#[cfg(test)]
mod tests {
    use std::time::Duration;

    use super::*;

    #[test]
    fn launch_and_resume_classification_covers_graph_modes_without_prompt_sniffing() {
        let autonomous =
            ExecutionSubstrateMode::classify_launch(ExecutionLaunchStyle::Autonomous, false);
        assert_eq!(
            autonomous,
            ExecutionSubstrateMode::new(ExecutionPlanKind::Graph, StaffingPolicyKind::Auto)
        );
        assert_eq!(
            classify_resume_route(autonomous, true),
            SubstrateResumeRoute::AutonomousDagFresh
        );
        assert_eq!(
            classify_resume_route(autonomous, false),
            SubstrateResumeRoute::StagedDagWavesRemaining
        );

        let graph_auto =
            ExecutionSubstrateMode::classify_launch(ExecutionLaunchStyle::StagedDagWaves, true);
        assert_eq!(
            graph_auto,
            ExecutionSubstrateMode::new(ExecutionPlanKind::Graph, StaffingPolicyKind::Auto)
        );
        assert_eq!(
            classify_resume_route(graph_auto, true),
            SubstrateResumeRoute::AutonomousDagFresh
        );
        assert_eq!(
            classify_resume_route(graph_auto, false),
            SubstrateResumeRoute::StagedDagWavesRemaining
        );

        let graph_manual =
            ExecutionSubstrateMode::classify_launch(ExecutionLaunchStyle::StagedDagWaves, false);
        assert_eq!(
            graph_manual,
            ExecutionSubstrateMode::new(ExecutionPlanKind::Graph, StaffingPolicyKind::Manual)
        );
        assert_eq!(
            classify_resume_route(graph_manual, true),
            SubstrateResumeRoute::StagedDagWavesRemaining
        );

        let manual_roster =
            ExecutionSubstrateMode::classify_launch(ExecutionLaunchStyle::ManualRoster, false);
        assert_eq!(
            manual_roster,
            ExecutionSubstrateMode::new(ExecutionPlanKind::Graph, StaffingPolicyKind::Manual)
        );
        assert_eq!(
            classify_resume_route(manual_roster, false),
            SubstrateResumeRoute::StagedDagWavesRemaining
        );
    }

    #[test]
    fn budget_tracker_enforces_max_attempts_and_max_replans() {
        let mut tracker = ExecutionBudgetTracker::default();
        assert_eq!(tracker.max_attempts_per_node(), 3);
        assert_eq!(tracker.max_replans_per_run(), 2);

        let node_id = Uuid::from_u128(0xABCD);
        assert_eq!(tracker.record_node_attempt(node_id), Ok(1));
        assert_eq!(tracker.record_node_attempt(node_id), Ok(2));
        assert_eq!(tracker.record_node_attempt(node_id), Ok(3));
        assert_eq!(
            tracker.record_node_attempt(node_id),
            Err(BudgetExhausted::NodeAttempts {
                node_id,
                max_attempts: 3,
            })
        );

        assert_eq!(tracker.record_replan(), Ok(1));
        assert_eq!(tracker.record_replan(), Ok(2));
        assert_eq!(
            tracker.record_replan(),
            Err(BudgetExhausted::RunReplans { max_replans: 2 })
        );
    }

    #[tokio::test]
    async fn verification_queue_serializes_same_workspace_and_allows_disjoint_workspaces()
    -> Result<(), &'static str> {
        let queue: VerificationQueue = VerificationQueue::new();
        let ws_a = Uuid::from_u128(0x101);
        let ws_b = Uuid::from_u128(0x102);

        let permit_a = queue.acquire_workspace_permit(ws_a).await?;
        let permit_b = queue.acquire_workspace_permit(ws_b).await?;
        drop(permit_b);

        let acquired_second = tokio::time::timeout(
            Duration::from_millis(25),
            queue.acquire_workspace_permit(ws_a),
        )
        .await;
        assert!(
            acquired_second.is_err(),
            "same workspace verification must wait while permit is held"
        );

        drop(permit_a);
        let next_a = queue.acquire_workspace_permit(ws_a).await?;
        drop(next_a);
        Ok(())
    }

    #[tokio::test]
    async fn quiescence_barrier_waits_for_all_four_counters_and_times_out_with_exact_snapshot()
    -> Result<(), QuiescenceTimeoutError> {
        assert_eq!(
            default_quiescence_timeout_from_policy(&RuntimePolicy::default()),
            DEFAULT_QUIESCENCE_TIMEOUT
        );
        assert_eq!(DEFAULT_QUIESCENCE_TIMEOUT, Duration::from_secs(15));

        let tracker = QuiescenceTracker::new();
        assert!(tracker.is_quiescent());

        let turn_guard = tracker.track_in_flight_turn();
        let claim_guard = tracker.track_pending_claim();
        let pid_guard = tracker.track_active_child_pid();
        let intent_guard = tracker.track_uncommitted_intent();
        assert!(!tracker.is_quiescent());

        // Dropping three guards still leaves uncommitted_intents == 1 -> must fail closed on timeout.
        drop(turn_guard);
        claim_guard.release();
        drop(pid_guard);

        let err = tracker
            .await_quiescence(Duration::from_millis(30))
            .await
            .err();
        assert_eq!(
            err,
            Some(QuiescenceTimeoutError {
                timeout_ms: 30,
                snapshot: QuiescenceSnapshot {
                    in_flight_turns: 0,
                    pending_claims: 0,
                    active_child_pids: 0,
                    uncommitted_intents: 1,
                },
            })
        );

        // Concurrent drain wakes the waiting barrier cleanly.
        let waiter_tracker = tracker.clone();
        let releaser = tokio::spawn(async move {
            tokio::time::sleep(Duration::from_millis(20)).await;
            drop(intent_guard);
        });
        await_full_quiescence(&waiter_tracker, Duration::from_secs(1)).await?;
        let _ = releaser.await;
        assert!(tracker.is_quiescent());
        Ok(())
    }

    #[test]
    fn quiescence_raii_guard_decrements_cleanly_on_unwind() {
        let tracker = QuiescenceTracker::new();
        let unwind_tracker = tracker.clone();
        let outcome = std::panic::catch_unwind(std::panic::AssertUnwindSafe(move || {
            let _turn = unwind_tracker.track_in_flight_turn();
            let _pid = unwind_tracker.track_active_child_pid();
            assert_eq!(
                unwind_tracker.snapshot(),
                QuiescenceSnapshot {
                    in_flight_turns: 1,
                    pending_claims: 0,
                    active_child_pids: 1,
                    uncommitted_intents: 0,
                }
            );
            std::panic::resume_unwind(Box::new("simulated worker abort"));
        }));
        assert!(outcome.is_err());
        assert!(tracker.is_quiescent());
    }
}
