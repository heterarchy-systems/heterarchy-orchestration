//! Pure, deterministic, Forge-transport-decoupled `ExecutionPlanKind::Graph` engine.
//!
//! Owns:
//! 1. Topological ready-wave and disjoint write-set planning (`DagPlan`, `WriteConflictPolicy`)
//! 2. Optimistic batch + sequential cumulative fallback verification (`verify_wave_with_fallback`,
//!    bounded strictly by `P_max <= 2W`)
//! 3. Two-step idempotent `HandoffIntent` journal (`execute_handoff_intent`)
//! 4. Retry / replan / full-quiescence -> `REPLAN_REQUESTED` / `HUMAN_REVIEW` lifecycle transitions.

mod handoff;
mod lifecycle;
mod paths;
mod planner;
mod uuid_serde;
mod verification;

pub use handoff::{
    HandoffCommitPort, HandoffCommitReply, HandoffError, HandoffIntentJournal, HandoffIntentKey,
    HandoffIntentPhase, HandoffIntentRecord, HandoffOutcome, InMemoryHandoffIntentJournal,
    InMemoryJournalError, execute_handoff_intent,
};
pub use lifecycle::{
    DagRunLifecycleController, HumanReviewReason, NodeAttemptDecision, ReplanTransitionOutcome,
};
pub use paths::{
    NormalizedRelativePath, WritePathError, find_write_set_overlap,
    is_reserved_root_write_component, paths_overlap,
};
pub use planner::{
    DagNodeSpec, DagPlan, DagPlanError, PlannedWave, ValidatedDagNode, WriteConflictPolicy,
};
pub use verification::{
    BatchPassVerdict, BatchVerificationPort, NodeCandidate, NodeVerificationOutcome,
    NodeVerificationStatus, RejectedNodeCandidate, VerificationFailure, WaveVerificationError,
    WaveVerificationReport, verify_wave_with_fallback,
};

#[cfg(test)]
mod tests {
    use std::collections::BTreeSet;
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use heterarchy_contracts::{OrchestrationRunStatus, RuntimePolicy};
    use heterarchy_execution_substrate::{
        DEFAULT_QUIESCENCE_TIMEOUT, QuiescenceSnapshot, QuiescenceTimeoutError, QuiescenceTracker,
        VerificationQueue,
    };
    use thiserror::Error;
    use uuid::Uuid;

    use super::*;

    #[derive(Debug, Error)]
    #[error("test double error: {0}")]
    struct StubPortError(&'static str);

    #[derive(Debug, Default)]
    struct StubVerificationState {
        pass_history: Vec<Vec<Uuid>>,
        rollback_baseline_calls: usize,
        rollback_prefix_history: Vec<Vec<Uuid>>,
        current_applied: Vec<Uuid>,
    }

    struct StubVerificationPort {
        failing_nodes: BTreeSet<Uuid>,
        state: Arc<Mutex<StubVerificationState>>,
    }

    impl StubVerificationPort {
        fn new(failing_nodes: impl IntoIterator<Item = Uuid>) -> Self {
            Self {
                failing_nodes: failing_nodes.into_iter().collect(),
                state: Arc::new(Mutex::new(StubVerificationState::default())),
            }
        }
    }

    impl BatchVerificationPort for StubVerificationPort {
        type Error = StubPortError;

        fn rollback_to_baseline(
            &self,
        ) -> impl std::future::Future<Output = Result<(), StubPortError>> + Send {
            let result = self
                .state
                .lock()
                .map_err(|_| StubPortError("lock poisoned"))
                .map(|mut guard| {
                    guard.rollback_baseline_calls += 1;
                    guard.current_applied.clear();
                });
            std::future::ready(result)
        }

        fn rollback_to_prefix(
            &self,
            accepted_prefix: &[NodeCandidate],
        ) -> impl std::future::Future<Output = Result<(), StubPortError>> + Send {
            let prefix_ids: Vec<Uuid> = accepted_prefix.iter().map(|c| c.node_id).collect();
            let result = self
                .state
                .lock()
                .map_err(|_| StubPortError("lock poisoned"))
                .map(|mut guard| {
                    guard.rollback_prefix_history.push(prefix_ids.clone());
                    guard.current_applied = prefix_ids;
                });
            std::future::ready(result)
        }

        fn apply_and_verify(
            &self,
            candidates: &[NodeCandidate],
        ) -> impl std::future::Future<Output = Result<BatchPassVerdict, StubPortError>> + Send
        {
            let ids: Vec<Uuid> = candidates.iter().map(|c| c.node_id).collect();
            let result = (|| {
                let mut guard = self
                    .state
                    .lock()
                    .map_err(|_| StubPortError("lock poisoned"))?;
                guard.pass_history.push(ids.clone());
                guard.current_applied = ids;

                if let Some(bad) = candidates
                    .iter()
                    .find(|c| self.failing_nodes.contains(&c.node_id))
                {
                    return Ok(BatchPassVerdict::Failed(VerificationFailure {
                        summary: format!("node {} broke tests", bad.node_id),
                        exit_code: Some(1),
                    }));
                }

                let mut hasher = blake3::Hasher::new();
                hasher.update(b"verified-wave.v1\0");
                for candidate in candidates {
                    hasher.update(candidate.node_id.as_bytes());
                    hasher.update(&candidate.candidate_tree_blake3);
                }
                Ok(BatchPassVerdict::Passed {
                    verified_tree_blake3: *hasher.finalize().as_bytes(),
                })
            })();
            std::future::ready(result)
        }
    }

    fn candidate(id: u128, seed: u8) -> NodeCandidate {
        let mut digest = [seed; 32];
        digest[0] = seed.wrapping_add(1);
        NodeCandidate {
            node_id: Uuid::from_u128(id),
            attempt_ordinal: 1,
            candidate_tree_blake3: digest,
            written_paths: vec![format!("src/node_{id}.rs")],
        }
    }

    #[test]
    fn planner_rejects_cycles_missing_deps_and_reserved_roots() {
        let n1 = Uuid::from_u128(0x1);
        let n2 = Uuid::from_u128(0x2);
        let missing = Uuid::from_u128(0x99);

        assert_eq!(
            DagPlan::try_new(
                vec![DagNodeSpec {
                    node_id: n1,
                    label: "n1".to_owned(),
                    dependencies: vec![missing],
                    write_paths: vec!["src/a.rs".to_owned()],
                    max_attempts: None,
                }],
                WriteConflictPolicy::Reject,
            ),
            Err(DagPlanError::MissingDependency {
                node_id: n1,
                dependency_id: missing,
            })
        );

        assert!(matches!(
            DagPlan::try_new(
                vec![
                    DagNodeSpec {
                        node_id: n1,
                        label: "n1".to_owned(),
                        dependencies: vec![n2],
                        write_paths: vec!["src/a.rs".to_owned()],
                        max_attempts: None,
                    },
                    DagNodeSpec {
                        node_id: n2,
                        label: "n2".to_owned(),
                        dependencies: vec![n1],
                        write_paths: vec!["src/b.rs".to_owned()],
                        max_attempts: None,
                    },
                ],
                WriteConflictPolicy::Reject,
            ),
            Err(DagPlanError::CycleDetected { .. })
        ));

        for forbidden in [
            "target/debug/out",
            ".git/HEAD",
            ".heterarchy-forge/state.db",
            ".heterarchy-forge.init.123/tmp",
        ] {
            let err = DagPlan::try_new(
                vec![DagNodeSpec {
                    node_id: n1,
                    label: "bad".to_owned(),
                    dependencies: Vec::new(),
                    write_paths: vec![forbidden.to_owned()],
                    max_attempts: None,
                }],
                WriteConflictPolicy::Reject,
            );
            assert!(
                matches!(
                    err,
                    Err(DagPlanError::InvalidWritePath {
                        source: WritePathError::ReservedRootComponent { .. },
                        ..
                    })
                ),
                "expected reserved root rejection for {forbidden}"
            );
        }
    }

    #[test]
    fn planner_enforces_write_path_overlap_rejection_and_serialization() -> Result<(), DagPlanError>
    {
        let n1 = Uuid::from_u128(0x1);
        let n2 = Uuid::from_u128(0x2);

        let overlapping_specs = vec![
            DagNodeSpec {
                node_id: n1,
                label: "api-dir".to_owned(),
                dependencies: Vec::new(),
                write_paths: vec!["src/api".to_owned()],
                max_attempts: None,
            },
            DagNodeSpec {
                node_id: n2,
                label: "api-routes".to_owned(),
                dependencies: Vec::new(),
                write_paths: vec!["src/api/routes.rs".to_owned()],
                max_attempts: None,
            },
        ];
        assert_eq!(
            DagPlan::try_new(overlapping_specs.clone(), WriteConflictPolicy::Reject),
            Err(DagPlanError::OverlappingWritePaths {
                first_node_id: n1,
                second_node_id: n2,
                first_path: "src/api".to_owned(),
                second_path: "src/api/routes.rs".to_owned(),
            })
        );

        let serialized =
            DagPlan::try_new(overlapping_specs, WriteConflictPolicy::SerializeSubBatches)?;
        assert_eq!(serialized.waves().len(), 2);
        assert_eq!(serialized.waves()[0].node_ids, vec![n1]);
        assert_eq!(serialized.waves()[1].node_ids, vec![n2]);

        let disjoint = DagPlan::try_new(
            vec![
                DagNodeSpec {
                    node_id: n1,
                    label: "foo".to_owned(),
                    dependencies: Vec::new(),
                    write_paths: vec!["src/foo".to_owned()],
                    max_attempts: None,
                },
                DagNodeSpec {
                    node_id: n2,
                    label: "foobar".to_owned(),
                    dependencies: Vec::new(),
                    write_paths: vec!["src/foobar".to_owned()],
                    max_attempts: None,
                },
            ],
            WriteConflictPolicy::Reject,
        )?;
        assert_eq!(disjoint.waves().len(), 1);
        assert_eq!(disjoint.waves()[0].node_ids, vec![n1, n2]);
        Ok(())
    }

    #[tokio::test]
    async fn wave_of_three_healthy_nodes_passes_in_single_optimistic_pass()
    -> Result<(), WaveVerificationError<StubPortError>> {
        let queue: VerificationQueue = VerificationQueue::new();
        let workspace_id = Uuid::from_u128(0xAA01);
        let port = StubVerificationPort::new([]);
        let candidates = vec![candidate(1, 0x10), candidate(2, 0x20), candidate(3, 0x30)];

        let report = verify_wave_with_fallback(workspace_id, &queue, &port, &candidates).await?;
        assert_eq!(report.wave_size, 3);
        assert_eq!(report.passes_executed, 1);
        assert!(!report.used_fallback);
        assert_eq!(report.accepted.len(), 3);
        assert!(report.rejected.is_empty());
        assert!(report.final_verified_tree_blake3.is_some());

        let state = port
            .state
            .lock()
            .map_err(|_| WaveVerificationError::QueueUnavailable("test lock poisoned"))?;
        assert_eq!(state.pass_history.len(), 1);
        assert_eq!(state.rollback_baseline_calls, 0);
        assert!(state.rollback_prefix_history.is_empty());
        Ok(())
    }

    #[tokio::test]
    async fn wave_of_three_with_failing_middle_node_isolates_in_four_passes_preserving_siblings()
    -> Result<(), WaveVerificationError<StubPortError>> {
        let queue: VerificationQueue = VerificationQueue::new();
        let workspace_id = Uuid::from_u128(0xAA02);
        let n1 = candidate(1, 0x11);
        let n2 = candidate(2, 0x22);
        let n3 = candidate(3, 0x33);
        let port = StubVerificationPort::new([n2.node_id]);

        let report = verify_wave_with_fallback(
            workspace_id,
            &queue,
            &port,
            &[n1.clone(), n2.clone(), n3.clone()],
        )
        .await?;

        assert_eq!(report.wave_size, 3);
        assert_eq!(report.passes_executed, 4);
        assert!(report.passes_executed <= report.max_passes_bound);
        assert_eq!(report.max_passes_bound, 6);
        assert!(report.used_fallback);
        assert!(report.optimistic_batch_failure.is_some());
        assert_eq!(report.accepted, vec![n1.clone(), n3.clone()]);
        assert_eq!(report.rejected.len(), 1);
        assert_eq!(report.rejected[0].candidate.node_id, n2.node_id);

        let state = port
            .state
            .lock()
            .map_err(|_| WaveVerificationError::QueueUnavailable("test lock poisoned"))?;
        assert_eq!(
            state.pass_history,
            vec![
                vec![n1.node_id, n2.node_id, n3.node_id],
                vec![n1.node_id],
                vec![n1.node_id, n2.node_id],
                vec![n1.node_id, n3.node_id],
            ]
        );
        assert_eq!(state.rollback_baseline_calls, 1);
        assert_eq!(state.rollback_prefix_history, vec![vec![n1.node_id]]);
        assert_eq!(state.current_applied, vec![n1.node_id, n3.node_id]);
        Ok(())
    }

    #[derive(Debug, Default)]
    struct StubCommitPortState {
        commit_calls: usize,
        committed_by_intent: std::collections::BTreeMap<Uuid, String>,
    }

    struct StubCommitPort {
        state: Arc<Mutex<StubCommitPortState>>,
    }

    impl StubCommitPort {
        fn new() -> Self {
            Self {
                state: Arc::new(Mutex::new(StubCommitPortState::default())),
            }
        }
    }

    impl HandoffCommitPort for StubCommitPort {
        type Error = StubPortError;

        fn read_committed_by_intent(
            &self,
            intent_id: Uuid,
        ) -> impl std::future::Future<Output = Result<Option<String>, StubPortError>> + Send
        {
            let result = self
                .state
                .lock()
                .map_err(|_| StubPortError("lock poisoned"))
                .map(|guard| guard.committed_by_intent.get(&intent_id).cloned());
            std::future::ready(result)
        }

        fn commit_candidate(
            &self,
            intent: &HandoffIntentRecord,
        ) -> impl std::future::Future<Output = Result<HandoffCommitReply, StubPortError>> + Send
        {
            let intent_id = intent.intent_id;
            let result = self
                .state
                .lock()
                .map_err(|_| StubPortError("lock poisoned"))
                .map(|mut guard| {
                    guard.commit_calls += 1;
                    let oid = format!(
                        "0123456789abcdef0123456789abcdef012345{:02x}",
                        guard.commit_calls
                    );
                    guard.committed_by_intent.insert(intent_id, oid.clone());
                    HandoffCommitReply::Committed {
                        forge_commit_oid: oid,
                    }
                });
            std::future::ready(result)
        }
    }

    #[tokio::test]
    async fn handoff_intent_is_deterministic_prepared_first_and_replays_without_double_commit()
    -> Result<(), HandoffError<InMemoryJournalError, StubPortError>> {
        let journal = InMemoryHandoffIntentJournal::new();
        let port = StubCommitPort::new();
        let quiescence = QuiescenceTracker::new();

        let key = HandoffIntentKey {
            run_id: Uuid::from_u128(0xB001),
            dag_revision: 7,
            node_id: Uuid::from_u128(0xB002),
            attempt_ordinal: 1,
        };
        let mut tree = [0x42_u8; 32];
        tree[0] = 0x99;

        let first = execute_handoff_intent(key, tree, &journal, &port, &quiescence).await?;
        assert!(matches!(first, HandoffOutcome::Committed(_)));
        assert_eq!(first.record().intent_id, key.deterministic_intent_id());
        assert!(quiescence.is_quiescent());

        // Exact retry replays committed journal entry without invoking commit_port again.
        let second = execute_handoff_intent(key, tree, &journal, &port, &quiescence).await?;
        assert!(matches!(second, HandoffOutcome::ReplayedCommitted(_)));
        assert_eq!(second.record(), first.record());

        // Replay with mutated candidate_tree_blake3 fails closed.
        let mut tampered_tree = tree;
        tampered_tree[1] = 0xAA;
        let mismatch =
            execute_handoff_intent(key, tampered_tree, &journal, &port, &quiescence).await;
        assert!(matches!(
            mismatch,
            Err(HandoffError::CandidateDigestMismatch { .. })
        ));

        // Crash recovery: Prepared in journal + already committed on Forge reconciles via read-back.
        let crash_key = HandoffIntentKey {
            attempt_ordinal: 2,
            ..key
        };
        let crash_intent_id = crash_key.deterministic_intent_id();
        let _ = journal
            .prepare(HandoffIntentRecord {
                intent_id: crash_intent_id,
                run_id: crash_key.run_id,
                dag_revision: crash_key.dag_revision,
                node_id: crash_key.node_id,
                attempt_ordinal: crash_key.attempt_ordinal,
                candidate_tree_blake3: tree,
                phase: HandoffIntentPhase::Prepared,
            })
            .await
            .map_err(HandoffError::Journal)?;
        let preexisting_oid = "abcdef0123456789abcdef0123456789abcdef01".to_owned();
        {
            let mut guard = port
                .state
                .lock()
                .map_err(|_| HandoffError::CommitPort(StubPortError("lock poisoned")))?;
            guard
                .committed_by_intent
                .insert(crash_intent_id, preexisting_oid.clone());
        }
        let reconciled =
            execute_handoff_intent(crash_key, tree, &journal, &port, &quiescence).await?;
        assert!(matches!(reconciled, HandoffOutcome::ReconciledCommitted(_)));
        assert_eq!(
            reconciled.record().phase,
            HandoffIntentPhase::Committed {
                forge_commit_oid: preexisting_oid,
            }
        );

        let calls = port
            .state
            .lock()
            .map_err(|_| HandoffError::CommitPort(StubPortError("lock poisoned")))?
            .commit_calls;
        assert_eq!(
            calls, 1,
            "commit_candidate must run once despite replay and crash recovery"
        );
        Ok(())
    }

    #[tokio::test]
    async fn lifecycle_controller_enforces_quiescence_timeout_and_budget_escalation_to_human_review()
    -> Result<(), heterarchy_contracts::ContractError> {
        let default_controller = DagRunLifecycleController::new(RuntimePolicy::default())?;
        assert_eq!(
            default_controller.quiescence_timeout(),
            DEFAULT_QUIESCENCE_TIMEOUT
        );
        assert_eq!(
            default_controller.quiescence_timeout(),
            Duration::from_secs(15)
        );

        let mut controller = DagRunLifecycleController::new(RuntimePolicy::default())?
            .with_quiescence_timeout(Duration::from_millis(30));

        // Active in-flight turn blocks replan transition -> times out -> HUMAN_REVIEW without burning replan budget.
        let stuck_turn = controller.quiescence().track_in_flight_turn();
        let timeout_outcome = controller.request_replan().await;
        assert_eq!(controller.status(), OrchestrationRunStatus::HumanReview);
        assert_eq!(
            timeout_outcome,
            ReplanTransitionOutcome::EscalatedToHumanReview {
                reason: HumanReviewReason::QuiescenceTimeout(QuiescenceTimeoutError {
                    timeout_ms: 30,
                    snapshot: QuiescenceSnapshot {
                        in_flight_turns: 1,
                        pending_claims: 0,
                        active_child_pids: 0,
                        uncommitted_intents: 0,
                    },
                }),
                next_status: OrchestrationRunStatus::HumanReview,
            }
        );
        assert_eq!(controller.budgets().replans_used(), 0);

        // Once drained, replans succeed up to max_replans_per_run = 2, then escalate to HUMAN_REVIEW.
        drop(stuck_turn);
        controller.mark_active();
        assert_eq!(
            controller.request_replan().await,
            ReplanTransitionOutcome::ReplanAdmitted {
                replan_ordinal: 1,
                next_status: OrchestrationRunStatus::ReplanRequested,
            }
        );
        assert_eq!(
            controller.request_replan().await,
            ReplanTransitionOutcome::ReplanAdmitted {
                replan_ordinal: 2,
                next_status: OrchestrationRunStatus::ReplanRequested,
            }
        );
        assert_eq!(
            controller.request_replan().await,
            ReplanTransitionOutcome::EscalatedToHumanReview {
                reason: HumanReviewReason::ReplanBudgetExhausted { max_replans: 2 },
                next_status: OrchestrationRunStatus::HumanReview,
            }
        );

        // Node attempts succeed 3 times and escalate to HUMAN_REVIEW on attempt 4.
        let node_id = Uuid::from_u128(0xC001);
        assert_eq!(
            controller.admit_node_attempt(node_id),
            NodeAttemptDecision::Admitted { attempt_ordinal: 1 }
        );
        assert_eq!(
            controller.admit_node_attempt(node_id),
            NodeAttemptDecision::Admitted { attempt_ordinal: 2 }
        );
        assert_eq!(
            controller.admit_node_attempt(node_id),
            NodeAttemptDecision::Admitted { attempt_ordinal: 3 }
        );
        assert_eq!(
            controller.admit_node_attempt(node_id),
            NodeAttemptDecision::EscalatedToHumanReview {
                reason: HumanReviewReason::NodeAttemptBudgetExhausted {
                    node_id,
                    max_attempts: 3,
                },
                next_status: OrchestrationRunStatus::HumanReview,
            }
        );
        assert_eq!(controller.status(), OrchestrationRunStatus::HumanReview);
        Ok(())
    }
}
