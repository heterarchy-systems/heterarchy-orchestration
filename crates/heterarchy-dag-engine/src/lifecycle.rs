//! Run lifecycle transitions integrating `ExecutionBudgetTracker`
//! (`max_attempts_per_node = 3`, `max_replans_per_run = 2`) and `QuiescenceTracker`
//! (`15s` barrier before `REPLAN_REQUESTED`; budget exhaustion or timeout -> `HUMAN_REVIEW`).

use std::time::Duration;

use heterarchy_contracts::{ContractError, OrchestrationRunStatus, RuntimePolicy};
use heterarchy_execution_substrate::{
    BudgetExhausted, ExecutionBudgetTracker, QuiescenceTimeoutError, QuiescenceTracker,
    default_quiescence_timeout_from_policy,
};
use uuid::Uuid;

/// Why a run escalated fail-closed to [`OrchestrationRunStatus::HumanReview`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum HumanReviewReason {
    NodeAttemptBudgetExhausted { node_id: Uuid, max_attempts: u32 },
    ReplanBudgetExhausted { max_replans: u32 },
    QuiescenceTimeout(QuiescenceTimeoutError),
}

/// Decision produced when requesting one execution attempt for a DAG node.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum NodeAttemptDecision {
    Admitted {
        attempt_ordinal: u32,
    },
    EscalatedToHumanReview {
        reason: HumanReviewReason,
        next_status: OrchestrationRunStatus,
    },
}

/// Outcome of requesting a `REPLAN_REQUESTED` lifecycle transition.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ReplanTransitionOutcome {
    ReplanAdmitted {
        replan_ordinal: u32,
        next_status: OrchestrationRunStatus,
    },
    EscalatedToHumanReview {
        reason: HumanReviewReason,
        next_status: OrchestrationRunStatus,
    },
}

/// Controller enforcing retry budgets, replan budgets, and full quiescence barriers
/// across a `Graph` run's lifecycle.
#[derive(Debug, Clone)]
pub struct DagRunLifecycleController {
    policy: RuntimePolicy,
    budgets: ExecutionBudgetTracker,
    quiescence: QuiescenceTracker,
    status: OrchestrationRunStatus,
    quiescence_timeout: Duration,
}

impl DagRunLifecycleController {
    /// Construct a lifecycle controller starting in [`OrchestrationRunStatus::Active`].
    ///
    /// # Errors
    /// Propagates [`ContractError`] if `policy` fails validation.
    pub fn new(policy: RuntimePolicy) -> Result<Self, ContractError> {
        policy.validate()?;
        let quiescence_timeout = default_quiescence_timeout_from_policy(&policy);
        Ok(Self {
            budgets: ExecutionBudgetTracker::from_policy(&policy),
            quiescence: QuiescenceTracker::new(),
            status: OrchestrationRunStatus::Active,
            quiescence_timeout,
            policy,
        })
    }

    /// Override the quiescence wait timeout (defaults to `15s` from [`RuntimePolicy`]).
    #[must_use]
    pub const fn with_quiescence_timeout(mut self, timeout: Duration) -> Self {
        self.quiescence_timeout = timeout;
        self
    }

    #[must_use]
    pub const fn policy(&self) -> &RuntimePolicy {
        &self.policy
    }

    #[must_use]
    pub const fn status(&self) -> OrchestrationRunStatus {
        self.status
    }

    #[must_use]
    pub const fn quiescence_timeout(&self) -> Duration {
        self.quiescence_timeout
    }

    #[must_use]
    pub const fn budgets(&self) -> &ExecutionBudgetTracker {
        &self.budgets
    }

    #[must_use]
    pub const fn quiescence(&self) -> &QuiescenceTracker {
        &self.quiescence
    }

    /// Attempt to admit one execution attempt for `node_id`.
    ///
    /// If `node_id` exceeds `max_attempts_per_node`, transitions run status to
    /// [`OrchestrationRunStatus::HumanReview`] fail-closed.
    pub fn admit_node_attempt(&mut self, node_id: Uuid) -> NodeAttemptDecision {
        match self.budgets.record_node_attempt(node_id) {
            Ok(attempt_ordinal) => NodeAttemptDecision::Admitted { attempt_ordinal },
            Err(BudgetExhausted::NodeAttempts {
                node_id,
                max_attempts,
            }) => {
                self.status = OrchestrationRunStatus::HumanReview;
                NodeAttemptDecision::EscalatedToHumanReview {
                    reason: HumanReviewReason::NodeAttemptBudgetExhausted {
                        node_id,
                        max_attempts,
                    },
                    next_status: OrchestrationRunStatus::HumanReview,
                }
            }
            Err(BudgetExhausted::RunReplans { max_replans }) => {
                self.status = OrchestrationRunStatus::HumanReview;
                NodeAttemptDecision::EscalatedToHumanReview {
                    reason: HumanReviewReason::ReplanBudgetExhausted { max_replans },
                    next_status: OrchestrationRunStatus::HumanReview,
                }
            }
        }
    }

    /// Request transition into [`OrchestrationRunStatus::ReplanRequested`].
    ///
    /// 1. Fails closed directly to [`OrchestrationRunStatus::HumanReview`] if the run has
    ///    already exhausted `max_replans_per_run`.
    /// 2. Awaits full quiescence across all four counters (`in_flight_turns`,
    ///    `pending_claims`, `active_child_pids`, `uncommitted_intents`) up to
    ///    `quiescence_timeout` (default `15s`).
    /// 3. If quiescence times out, leaves the replan counter unconsumed and transitions
    ///    fail-closed to [`OrchestrationRunStatus::HumanReview`] carrying the exact
    ///    non-zero [`QuiescenceTimeoutError`].
    /// 4. Once quiescent, consumes 1 replan budget unit and transitions to
    ///    [`OrchestrationRunStatus::ReplanRequested`].
    pub async fn request_replan(&mut self) -> ReplanTransitionOutcome {
        if self.budgets.remaining_replans() == 0 {
            self.status = OrchestrationRunStatus::HumanReview;
            return ReplanTransitionOutcome::EscalatedToHumanReview {
                reason: HumanReviewReason::ReplanBudgetExhausted {
                    max_replans: self.budgets.max_replans_per_run(),
                },
                next_status: OrchestrationRunStatus::HumanReview,
            };
        }

        if let Err(timeout_error) = self
            .quiescence
            .await_quiescence(self.quiescence_timeout)
            .await
        {
            self.status = OrchestrationRunStatus::HumanReview;
            return ReplanTransitionOutcome::EscalatedToHumanReview {
                reason: HumanReviewReason::QuiescenceTimeout(timeout_error),
                next_status: OrchestrationRunStatus::HumanReview,
            };
        }

        match self.budgets.record_replan() {
            Ok(replan_ordinal) => {
                self.status = OrchestrationRunStatus::ReplanRequested;
                ReplanTransitionOutcome::ReplanAdmitted {
                    replan_ordinal,
                    next_status: OrchestrationRunStatus::ReplanRequested,
                }
            }
            Err(BudgetExhausted::RunReplans { max_replans }) => {
                self.status = OrchestrationRunStatus::HumanReview;
                ReplanTransitionOutcome::EscalatedToHumanReview {
                    reason: HumanReviewReason::ReplanBudgetExhausted { max_replans },
                    next_status: OrchestrationRunStatus::HumanReview,
                }
            }
            Err(BudgetExhausted::NodeAttempts {
                node_id,
                max_attempts,
            }) => {
                self.status = OrchestrationRunStatus::HumanReview;
                ReplanTransitionOutcome::EscalatedToHumanReview {
                    reason: HumanReviewReason::NodeAttemptBudgetExhausted {
                        node_id,
                        max_attempts,
                    },
                    next_status: OrchestrationRunStatus::HumanReview,
                }
            }
        }
    }

    pub const fn mark_active(&mut self) {
        self.status = OrchestrationRunStatus::Active;
    }

    pub const fn mark_converging(&mut self) {
        self.status = OrchestrationRunStatus::Converging;
    }

    pub const fn mark_candidate_ready(&mut self) {
        self.status = OrchestrationRunStatus::CandidateReady;
    }

    pub const fn mark_settled(&mut self) {
        self.status = OrchestrationRunStatus::Settled;
    }

    pub const fn mark_aborted(&mut self) {
        self.status = OrchestrationRunStatus::Aborted;
    }
}

impl Default for DagRunLifecycleController {
    fn default() -> Self {
        let policy = RuntimePolicy::default();
        let quiescence_timeout = default_quiescence_timeout_from_policy(&policy);
        Self {
            budgets: ExecutionBudgetTracker::from_policy(&policy),
            quiescence: QuiescenceTracker::new(),
            status: OrchestrationRunStatus::Active,
            quiescence_timeout,
            policy,
        }
    }
}
