//! Pure, deterministic, Forge-transport-decoupled `ExecutionPlanKind::Graph` engine.
//!
//! Owns:
//! 1. Topological ready-wave and disjoint write-set planning (`DagPlan`, `WriteConflictPolicy`)
//! 2. Optimistic batch + sequential cumulative fallback verification (`verify_wave_with_fallback`,
//!    bounded strictly by `P_max <= 2W`)
//! 3. Two-step idempotent `HandoffIntent` journal (`execute_handoff_intent`)
//! 4. Retry / replan / full-quiescence -> `REPLAN_REQUESTED` / `HUMAN_REVIEW` lifecycle transitions.

mod completion_envelope;
mod convergence;
mod handoff;
mod lifecycle;
mod paths;
mod planner;
mod uuid_serde;
mod verification;

pub use completion_envelope::{
    CleanWorktreeProof, CompletionEnvelopeContract, CompletionEnvelopeFailure, CriterionProofEntry,
    CriterionProofStatus, TargetedTestReceipt, VerifiedCompletionReceipt,
    extract_completion_envelope_from_output, format_completion_envelope_failures,
    normalize_non_zero_64_hex,
};
pub use convergence::{
    CircuitTrippedKind, ConvergenceError, ConvergenceLoopController, ConvergenceLoopSpec,
    ConvergenceRoundRecord, ConvergenceRoundTransition, DEFAULT_MAX_CONVERGENCE_ROUNDS,
    LoopProgressBreaker, MAX_CONVERGENCE_ROUNDS, MAX_RECORDED_CONVERGENCE_ROUNDS,
    MAX_REJECTION_SUMMARY_BYTES, ReviewerVerdictKind, VerifierOutcomeKind,
    normalize_failure_signature,
};
pub use handoff::{
    HandoffCommitPort, HandoffCommitReply, HandoffError, HandoffIntentJournal, HandoffIntentKey,
    HandoffIntentPhase, HandoffIntentRecord, HandoffOutcome, HandoffWriteScopeAudit,
    InMemoryHandoffIntentJournal, InMemoryJournalError, OUT_OF_DECLARED_WRITE_SCOPE_PREFIX,
    execute_handoff_intent, execute_handoff_intent_with_write_scope_audit,
};
pub use lifecycle::{
    DagRunLifecycleController, HumanReviewReason, NodeAttemptDecision, ReplanTransitionOutcome,
};
pub use paths::{
    CandidateChangeKind, CandidatePathChange, NormalizedRelativePath, PreMergeWriteScopeAuditor,
    WritePathError, WriteScopeAuditError, WriteScopeAuditReport, WriteScopeViolation,
    WriteScopeViolationKind, find_write_set_overlap, is_reserved_root_write_component,
    paths_overlap,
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

    fn run_git_ok(
        repo: &std::path::Path,
        args: &[&str],
    ) -> Result<String, Box<dyn std::error::Error>> {
        let output = std::process::Command::new("git")
            .current_dir(repo)
            .args(args)
            .env("GIT_AUTHOR_NAME", "Test Worker")
            .env("GIT_AUTHOR_EMAIL", "worker@heterarchy.test")
            .env("GIT_COMMITTER_NAME", "Test Worker")
            .env("GIT_COMMITTER_EMAIL", "worker@heterarchy.test")
            .output()?;
        if !output.status.success() {
            return Err(format!(
                "git {:?} failed: {}",
                args,
                String::from_utf8_lossy(&output.stderr)
            )
            .into());
        }
        Ok(String::from_utf8_lossy(&output.stdout).trim().to_owned())
    }

    struct TempGitRepo(std::path::PathBuf);

    impl TempGitRepo {
        fn new(label: &str) -> Result<(Self, String), Box<dyn std::error::Error>> {
            let root = std::env::temp_dir().join(format!("dag-scope-{label}-{}", Uuid::now_v7()));
            std::fs::create_dir_all(root.join("src"))?;
            run_git_ok(&root, &["init", "-q"])?;
            std::fs::write(root.join("src/a.rs"), "pub fn a() -> u32 { 1 }\n")?;
            std::fs::write(root.join("src/b.rs"), "pub fn b() -> u32 { 2 }\n")?;
            std::fs::write(root.join("Cargo.lock"), "# baseline lock\n")?;
            run_git_ok(&root, &["add", "."])?;
            run_git_ok(&root, &["commit", "-q", "-m", "baseline"])?;
            let head = run_git_ok(&root, &["rev-parse", "HEAD"])?;
            Ok((Self(root), head))
        }
    }

    impl Drop for TempGitRepo {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn pre_merge_write_scope_auditor_commits_in_scope_worker_and_rejects_out_of_scope_untracked_rename_and_symlink()
    -> Result<(), Box<dyn std::error::Error>> {
        let (repo_a, base_a) = TempGitRepo::new("worker-a")?;
        let (repo_b, base_b) = TempGitRepo::new("worker-b")?;
        let quiescence = QuiescenceTracker::new();
        let journal = InMemoryHandoffIntentJournal::new();

        // Worker A modifies ONLY declared `src/a.rs` -> commits cleanly via handoff port.
        std::fs::write(repo_a.0.join("src/a.rs"), "pub fn a() -> u32 { 42 }\n")?;
        let port_a = StubCommitPort::new();
        let key_a = HandoffIntentKey {
            run_id: Uuid::from_u128(0x5201),
            dag_revision: 1,
            node_id: Uuid::from_u128(0x520A),
            attempt_ordinal: 1,
        };
        let auditor_a = PreMergeWriteScopeAuditor::try_new(["src/a.rs"])?;
        let mut digest_a = [0x1A; 32];
        digest_a[0] = 0x1B;
        let outcome_a = execute_handoff_intent_with_write_scope_audit(
            key_a,
            digest_a,
            HandoffWriteScopeAudit::GitWorktree {
                auditor: &auditor_a,
                worktree_root: &repo_a.0,
                baseline_commit_oid: &base_a,
            },
            &journal,
            &port_a,
            &quiescence,
        )
        .await?;
        assert!(matches!(outcome_a, HandoffOutcome::Committed(_)));
        assert_eq!(
            port_a
                .state
                .lock()
                .map_err(|_| "port_a lock poisoned")?
                .commit_calls,
            1
        );

        // Worker B declares ONLY `src/b.rs`, modifies `src/b.rs` AND unauthorized `Cargo.lock` ->
        // mechanically rejected with OutOfDeclaredWriteScope before `commit_port` is ever called.
        std::fs::write(repo_b.0.join("src/b.rs"), "pub fn b() -> u32 { 99 }\n")?;
        std::fs::write(
            repo_b.0.join("Cargo.lock"),
            "# unauthorized lock mutation\n",
        )?;
        let port_b = StubCommitPort::new();
        let key_b = HandoffIntentKey {
            run_id: Uuid::from_u128(0x5201),
            dag_revision: 1,
            node_id: Uuid::from_u128(0x520B),
            attempt_ordinal: 1,
        };
        let auditor_b = PreMergeWriteScopeAuditor::try_new(["src/b.rs"])?;
        let mut digest_b = [0x2B; 32];
        digest_b[0] = 0x2C;
        let outcome_b = execute_handoff_intent_with_write_scope_audit(
            key_b,
            digest_b,
            HandoffWriteScopeAudit::GitWorktree {
                auditor: &auditor_b,
                worktree_root: &repo_b.0,
                baseline_commit_oid: &base_b,
            },
            &journal,
            &port_b,
            &quiescence,
        )
        .await?;
        assert!(outcome_b.is_out_of_declared_write_scope());
        assert!(matches!(
            &outcome_b,
            HandoffOutcome::Rejected(record)
                if matches!(
                    &record.phase,
                    HandoffIntentPhase::Rejected { reason }
                        if reason.contains(OUT_OF_DECLARED_WRITE_SCOPE_PREFIX)
                            && reason.contains("Cargo.lock")
                )
        ));
        assert_eq!(
            port_b
                .state
                .lock()
                .map_err(|_| "port_b lock poisoned")?
                .commit_calls,
            0,
            "commit_port must never be invoked when PreMergeWriteScopeAuditor rejects"
        );

        // Untracked file outside declared scope is rejected.
        run_git_ok(&repo_b.0, &["checkout", "--", "Cargo.lock"])?;
        std::fs::write(repo_b.0.join("src/sneaky.rs"), "pub fn sneaky() {}\n")?;
        assert!(matches!(
            auditor_b.audit_git_worktree(&repo_b.0, &base_b),
            Err(WriteScopeAuditError::OutOfDeclaredWriteScope { violations, .. })
                if violations.iter().any(|v| v.path == "src/sneaky.rs")
        ));
        std::fs::remove_file(repo_b.0.join("src/sneaky.rs"))?;

        // Staged rename moving a declared file outside scope is rejected.
        run_git_ok(&repo_b.0, &["mv", "src/b.rs", "src/renamed_escape.rs"])?;
        assert!(matches!(
            auditor_b.audit_git_worktree(&repo_b.0, &base_b),
            Err(WriteScopeAuditError::OutOfDeclaredWriteScope { violations, .. })
                if violations.iter().any(|v| v.path == "src/renamed_escape.rs")
        ));
        run_git_ok(&repo_b.0, &["reset", "--hard", &base_b])?;

        // Symlink inside declared directory pointing outside the worktree is rejected.
        #[cfg(unix)]
        {
            let outside =
                std::env::temp_dir().join(format!("dag-escape-target-{}", Uuid::now_v7()));
            std::fs::write(&outside, "outside secret\n")?;
            let dir_auditor = PreMergeWriteScopeAuditor::try_new(["src"])?;
            std::os::unix::fs::symlink(&outside, repo_b.0.join("src/escape_link.rs"))?;
            let symlink_result = dir_auditor.audit_git_worktree(&repo_b.0, &base_b);
            let _ = std::fs::remove_file(&outside);
            assert!(
                matches!(
                    symlink_result,
                    Err(WriteScopeAuditError::OutOfDeclaredWriteScope { violations, .. })
                        if violations.iter().any(|v| {
                            v.path == "src/escape_link.rs"
                                && v.kind == WriteScopeViolationKind::SymlinkEscape
                        })
                ),
                "expected SymlinkEscape rejection for symlink escaping worktree"
            );
        }

        // Worktree inspection errors (e.g. non-git directory / missing baseline) must NOT be
        // misclassified as OutOfDeclaredWriteScope or poison the journal as Rejected: the intent
        // stays Prepared and commits cleanly once retried with the valid Git worktree.
        let bad_dir = std::env::temp_dir().join(format!("dag-not-a-git-repo-{}", Uuid::now_v7()));
        std::fs::create_dir_all(&bad_dir)?;
        let port_c = StubCommitPort::new();
        let key_c = HandoffIntentKey {
            run_id: Uuid::from_u128(0x5201),
            dag_revision: 1,
            node_id: Uuid::from_u128(0x520C),
            attempt_ordinal: 1,
        };
        let mut digest_c = [0x3C; 32];
        digest_c[0] = 0x3D;
        let inspect_res = execute_handoff_intent_with_write_scope_audit(
            key_c,
            digest_c,
            HandoffWriteScopeAudit::GitWorktree {
                auditor: &auditor_a,
                worktree_root: &bad_dir,
                baseline_commit_oid: &base_a,
            },
            &journal,
            &port_c,
            &quiescence,
        )
        .await;
        let _ = std::fs::remove_dir_all(&bad_dir);
        assert!(matches!(
            inspect_res,
            Err(HandoffError::WriteScopeInspection(
                WriteScopeAuditError::WorktreeInspection { .. }
            ))
        ));
        let intent_c_id = key_c.deterministic_intent_id();
        let persisted_c = journal
            .load(intent_c_id)
            .await?
            .ok_or("missing prepared intent_c")?;
        assert_eq!(persisted_c.phase, HandoffIntentPhase::Prepared);
        let retry_outcome = execute_handoff_intent_with_write_scope_audit(
            key_c,
            digest_c,
            HandoffWriteScopeAudit::GitWorktree {
                auditor: &auditor_a,
                worktree_root: &repo_a.0,
                baseline_commit_oid: &base_a,
            },
            &journal,
            &port_c,
            &quiescence,
        )
        .await?;
        assert!(matches!(retry_outcome, HandoffOutcome::Committed(_)));
        Ok(())
    }

    #[test]
    fn s3_completion_envelope_rejects_prose_only_done_and_requires_full_mechanical_proof() {
        let tree_a = "11".repeat(32);
        let tree_b = "22".repeat(32);
        let required = vec!["c-tests".to_owned(), "c-clean".to_owned()];

        // 1. Prose "Done" alone fails closed with missing receipts, tree digest, and criteria.
        let prose_only = extract_completion_envelope_from_output(
            "Done! Everything looks great.",
            Some(&tree_a),
            &required,
        );
        let errs = prose_only.verify().err().unwrap_or_default();
        assert!(errs.contains(&CompletionEnvelopeFailure::MissingTestReceipt));
        assert!(errs.contains(&CompletionEnvelopeFailure::MissingWorktreeProof));
        assert!(errs.contains(&CompletionEnvelopeFailure::MissingOrInvalidTreeDigest));
        assert!(
            errs.iter()
                .any(|e| matches!(e, CompletionEnvelopeFailure::UnmetOrMissingCriteria { missing, .. } if missing.len() == 2))
        );

        // 2. Failing test exit code, dirty worktree, digest mismatch, and UNOBSERVED criterion all fail closed.
        let defective = CompletionEnvelopeContract {
            candidate_tree_blake3_hex: Some(tree_b.clone()),
            expected_tree_blake3_hex: Some(tree_a.clone()),
            test_receipt: Some(TargetedTestReceipt {
                command: "cargo test -p dag-engine".to_owned(),
                exit_code: 101,
                passed_count: Some(4),
                failed_count: Some(1),
                summary: None,
            }),
            worktree_proof: Some(CleanWorktreeProof {
                untracked_files: vec!["scratch.tmp".to_owned()],
                out_of_scope_files: vec!["Cargo.lock".to_owned()],
            }),
            required_criteria: required.clone(),
            observed_criteria: vec![
                CriterionProofEntry {
                    criterion_id: "c-tests".to_owned(),
                    status: CriterionProofStatus::Met,
                    evidence: "ok".to_owned(),
                },
                CriterionProofEntry {
                    criterion_id: "c-clean".to_owned(),
                    status: CriterionProofStatus::Unobserved,
                    evidence: "skipped".to_owned(),
                },
            ],
            self_reported_summary: "Done".to_owned(),
        };
        let bad_errs = defective.verify().err().unwrap_or_default();
        assert!(bad_errs.iter().any(|e| matches!(
            e,
            CompletionEnvelopeFailure::TestsFailed { exit_code: 101, .. }
        )));
        assert!(
            bad_errs
                .iter()
                .any(|e| matches!(e, CompletionEnvelopeFailure::DirtyWorktree { .. }))
        );
        assert!(
            bad_errs
                .iter()
                .any(|e| matches!(e, CompletionEnvelopeFailure::TreeDigestMismatch { .. }))
        );
        assert!(bad_errs.iter().any(|e| matches!(e, CompletionEnvelopeFailure::UnmetOrMissingCriteria { unobserved, .. } if unobserved == &["c-clean"])));

        // 3. Complete mechanical proof passes.
        let valid = CompletionEnvelopeContract {
            candidate_tree_blake3_hex: Some(tree_a.clone()),
            expected_tree_blake3_hex: Some(tree_a.clone()),
            test_receipt: Some(TargetedTestReceipt {
                command: "cargo test -p dag-engine".to_owned(),
                exit_code: 0,
                passed_count: Some(10),
                failed_count: Some(0),
                summary: Some("10 passed".to_owned()),
            }),
            worktree_proof: Some(CleanWorktreeProof::default()),
            required_criteria: required,
            observed_criteria: vec![
                CriterionProofEntry {
                    criterion_id: "c-tests".to_owned(),
                    status: CriterionProofStatus::Met,
                    evidence: "exit 0".to_owned(),
                },
                CriterionProofEntry {
                    criterion_id: "c-clean".to_owned(),
                    status: CriterionProofStatus::Met,
                    evidence: "git status clean".to_owned(),
                },
            ],
            self_reported_summary: "Verified".to_owned(),
        };
        let receipt = valid.verify().ok();
        assert_eq!(
            receipt,
            Some(VerifiedCompletionReceipt {
                candidate_tree_blake3_hex: tree_a,
                test_command: "cargo test -p dag-engine".to_owned(),
                verified_criteria_count: 2,
            })
        );
    }

    #[test]
    fn g4_reviewer_fast_fail_and_s4_spin_oscillation_circuit_breakers_halt_before_max_rounds()
    -> Result<(), Box<dyn std::error::Error>> {
        assert_eq!(
            ConvergenceLoopSpec::try_new(0, true),
            Err(ConvergenceError::InvalidMaxRounds(0))
        );
        assert_eq!(
            ConvergenceLoopSpec::try_new(13, true),
            Err(ConvergenceError::InvalidMaxRounds(13))
        );

        let tree_a = "aa".repeat(32);
        let tree_b = "bb".repeat(32);
        let tree_c = "cc".repeat(32);

        // 1. Reviewer fast-fail skips Verifier and routes structured feedback to Round 2;
        //    identical tree digest on Round 2 trips SPIN_DETECTED before max_rounds (5).
        let spec = ConvergenceLoopSpec::try_new(5, true)?;
        let mut spin_ctrl = ConvergenceLoopController::new(spec);
        let r1 = spin_ctrl.evaluate_reviewer_fast_fail(
            1,
            Some(tree_a.clone()),
            Some("11".repeat(32)),
            "missing null guard on line 42",
        );
        assert!(matches!(
            r1,
            ConvergenceRoundTransition::ReworkNextRound { ref round_record, .. }
                if round_record.round_ordinal == 1
                    && round_record.verifier_skipped
                    && round_record.verifier_outcome == Some(VerifierOutcomeKind::SkippedFastFail)
                    && round_record.reviewer_verdict == Some(ReviewerVerdictKind::Rejected)
        ));
        let r2 = spin_ctrl.evaluate_reviewer_fast_fail(
            2,
            Some(tree_a.clone()),
            Some("11".repeat(32)),
            "different message but zero tree delta",
        );
        assert!(matches!(
            r2,
            ConvergenceRoundTransition::EscalateHumanReview {
                circuit_tripped_kind: CircuitTrippedKind::SpinDetected,
                ..
            }
        ));

        // 2. Repeated normalized failure signature across 2 consecutive failed rounds trips SPIN_DETECTED.
        let mut sig_ctrl = ConvergenceLoopController::new(spec);
        let _ = sig_ctrl.evaluate_verifier_round(
            1,
            ReviewerVerdictKind::Approved,
            VerifierOutcomeKind::Failed,
            None,
            Some(tree_a.clone()),
            None,
            Some("error[E0308] at src/foo.rs:10:5 mismatched types 0xdeadbeef"),
        );
        let sig_r2 = sig_ctrl.evaluate_verifier_round(
            2,
            ReviewerVerdictKind::Approved,
            VerifierOutcomeKind::Failed,
            None,
            Some(tree_b.clone()),
            None,
            Some("error[E0308] at src/foo.rs:99:12 mismatched types 0xcafebabe"),
        );
        assert!(matches!(
            sig_r2,
            ConvergenceRoundTransition::EscalateHumanReview {
                circuit_tripped_kind: CircuitTrippedKind::SpinDetected,
                ..
            }
        ));

        // 3. A -> B -> A tree ping-pong trips OSCILLATION_DETECTED before max_rounds (5).
        let mut osc_ctrl = ConvergenceLoopController::new(spec);
        let _ = osc_ctrl.evaluate_reviewer_fast_fail(1, Some(tree_a.clone()), None, "defect alpha");
        let _ = osc_ctrl.evaluate_reviewer_fast_fail(2, Some(tree_b), None, "defect beta");
        let osc_r3 = osc_ctrl.evaluate_reviewer_fast_fail(3, Some(tree_a), None, "defect gamma");
        assert!(matches!(
            osc_r3,
            ConvergenceRoundTransition::EscalateHumanReview {
                circuit_tripped_kind: CircuitTrippedKind::OscillationDetected,
                ..
            }
        ));
        assert_convergence_envelope_and_fast_fail_contradiction(tree_c)?;
        Ok(())
    }

    fn assert_convergence_envelope_and_fast_fail_contradiction(
        tree_c: String,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let prose_env = CompletionEnvelopeContract {
            self_reported_summary: "Done".to_owned(),
            ..CompletionEnvelopeContract::default()
        };
        let mut env_ctrl = ConvergenceLoopController::new(ConvergenceLoopSpec::try_new(1, true)?);
        let env_res = env_ctrl.evaluate_verifier_round(
            1,
            ReviewerVerdictKind::Approved,
            VerifierOutcomeKind::Passed,
            Some(&prose_env),
            Some(tree_c),
            None,
            None,
        );
        assert!(matches!(
            env_res,
            ConvergenceRoundTransition::EscalateHumanReview {
                ref round_record,
                circuit_tripped_kind: CircuitTrippedKind::MaxRoundsExceeded,
                ..
            } if round_record.verifier_outcome == Some(VerifierOutcomeKind::Failed)
        ));
        let bad_record = ConvergenceRoundRecord {
            round_ordinal: 1,
            worker_attempt: 1,
            reviewer_verdict: Some(ReviewerVerdictKind::Rejected),
            verifier_outcome: Some(VerifierOutcomeKind::Passed),
            circuit_tripped_kind: Some(CircuitTrippedKind::None),
            candidate_tree_blake3_hex: None,
            diff_digest_hex: None,
            verifier_skipped: false,
            rejection_summary: None,
        };
        assert_eq!(
            bad_record.validate(),
            Err(ConvergenceError::ReviewerFastFailContradiction)
        );
        Ok(())
    }
}
