//! Orchestration-owned participant, event and inbox persistence.
//! Imported effect references are migration evidence; Forge retains live work truth.
mod activation;
mod agent_profile_view;
mod agent_request;
mod approval;
mod approval_versions;
pub mod assignment_execution_snapshot;
mod broker_cluster;
mod broker_fence;
mod broker_owner;
mod catalog;
mod coordination;
mod cursor;
pub mod dag_harness;
mod dag_settlement {
    pub(crate) mod sql;
}
pub mod dag_run;
mod departure;
mod departure_observation;
mod effect_binding;
mod effect_fact;
mod election_subject;
mod events;
mod import_handoff;
mod importer;
mod inbox;
mod leadership;
mod members;
mod membership;
mod mission_evaluation;
pub mod mission_evidence;
mod node_team;
mod operational_actor;
pub mod reviewer_assignment;
pub mod reviewer_participation;
pub mod reviewer_qualification_rule;
pub mod team_expansion;
pub use team_expansion::{
    TeamCapacityReceipt, TeamCapacitySetCommand, TeamCapacitySnapshot,
    TeamCreateWithCapacityCommand, TeamExpansionActor, TeamExpansionApprovalSlotPlan,
    TeamExpansionApprovalSlotPlanV3, TeamExpansionDecision, TeamExpansionDecisionCommand,
    TeamExpansionDecisionReceipt, TeamExpansionDecisionState, TeamExpansionDecisionV2Command,
    TeamExpansionDecisionV3Command, TeamExpansionDecisionV3Projection, TeamExpansionJoinSource,
    TeamExpansionRequestCommand, TeamExpansionRequestReceipt, TeamExpansionSlotAssignmentCommand,
    TeamExpansionSlotAssignmentReceipt, TeamExpansionSlotRef, TeamExpansionWorkspaceTarget,
    TeamExpansionWorkspaceTargetV3, TeamMemberCapacity, TeamMutationOwnerReadback,
    TeamMutationSourceEvidence,
};
pub mod temporary_dispatch;
pub use node_team::{
    LegacyNodeTeamBindingRetirementAuthority, LegacyNodeTeamBindingRetirementReceipt,
    MAX_NODE_TEAM_BINDINGS_PER_READ, NodeTeamBinding, NodeTeamBindingPage, NodeTeamBindingScope,
    RetireLegacyNodeTeamBindingCommand, SetNodeTeamBindingCommand,
};
mod operational_messages;
pub mod organization;
pub mod organization_collab;
pub mod pg_db;
mod presence;
mod registration;
mod registration_profile;
mod replacement_registration;
mod session_replacement;
pub mod situation_board;
mod sqlite_codecs;
mod sqlite_import;
pub(crate) mod static_sql;
mod team_assignment;
mod team_create_source;
mod team_permanent_transfer;
mod teams;
mod wire;
mod work_credit;
mod work_credit_subject;
pub mod workspace_model_policy;
mod workspace_participation;
mod workspace_project;
pub mod workspace_scope_registry;

pub use team_permanent_transfer::{
    ActorSnapshot, TeamPermanentTransferBindingOrigin, TeamPermanentTransferConsentCommand,
    TeamPermanentTransferConsentKind, TeamPermanentTransferConsentReceipt,
    TeamPermanentTransferDestinationSlot, TeamPermanentTransferGeneration,
    TeamPermanentTransferGenerationSnapshot, TeamPermanentTransferGenerationState,
    TeamPermanentTransferIntentCommand, TeamPermanentTransferIntentReceipt,
    TeamPermanentTransferPreparationBinding, TeamPermanentTransferPreparationCommand,
    TeamPermanentTransferPreparationReceipt, TeamPermanentTransferRenewalCommand,
    TeamPermanentTransferRevisions, TeamPermanentTransferScope, TeamPermanentTransferSnapshot,
    TeamPermanentTransferSourceDispatchCommand, TeamPermanentTransferSourceDispatchOutcome,
    TeamPermanentTransferSourceDispatchPermit, TeamPermanentTransferSourceDispatchReadback,
    TeamPermanentTransferSourceDispatchReceipt, TeamPermanentTransferSourceDispatchReplay,
    TeamPermanentTransferSourceEnvelopeDigest, TeamPermanentTransferSourceReceiptCommand,
    TeamPermanentTransferSourceReceiptOutcome, TeamPermanentTransferSourceReceiptRecord,
    TeamPermanentTransferSourceWireIdentity, derive_team_permanent_transfer_source_request,
};
pub use temporary_dispatch::{
    TemporaryDispatchActorProvenance, TemporaryDispatchAdmissionRequest,
    TemporaryDispatchAdmissionResult, TemporaryDispatchRequestRecord,
    TemporaryDispatchRequestedScope,
};

pub use mission_evaluation::{
    MissionCreateCommand, MissionCreateOutcome, MissionEvaluationAuthority,
    MissionEvaluationPlanId, MissionEvaluationPlanObligation, MissionEvaluationPlanObligationInput,
    MissionEvaluationPlanPublishCommand, MissionEvaluationPlanPublishOutcome,
    MissionEvaluationPlanStartCommand, MissionEvaluationPlanStartOutcome,
    MissionEvaluationPlanStartRecord, MissionEvaluationPlanVersion, MissionEvaluationPlanVersionId,
    MissionEvaluationRecordedMutation, MissionEvaluationRequestRecord, MissionId,
    MissionObligationId, MissionObligationRecord, MissionObligationRecordCommand,
    MissionObligationRecordOutcome, MissionRecord, MissionT2AccountableOwner,
    MissionT2CheckpointId, MissionT2DeferCommand, MissionT2DeferContent, MissionT2DeferOutcome,
    MissionT2DeferredCheckpoint, MissionWorkUnitId, PositiveWeight,
};

pub use workspace_model_policy::{
    ReplaceWorkspaceModelPolicyCommand, WorkspaceModelPolicyMutation, WorkspaceModelPolicySnapshot,
};
pub use workspace_project::{MAX_WORKSPACE_AUTHORITY_SCOPES, WorkspaceProjectScope};

mod binding_observation;
mod binding_rejection;
pub use activation::RegistrationActivationReceipt;
pub use agent_profile_view::{
    AgentProfileSessionRuntimeObservation, AgentProfileWorkspaceCurrentIdentityView,
    AgentProfileWorkspaceEffectView, AgentProfileWorkspaceReadError, AgentProfileWorkspaceReadView,
    AgentProfileWorkspaceSessionBindingKind, AgentProfileWorkspaceSessionView,
    MAX_AGENT_PROFILE_VERIFIED_SESSIONS,
};
pub use agent_request::{
    AgentRequestCommand, AgentRequestEffectScope, AgentRequestIndependence, AgentRequestIntent,
    AgentRequestRecord, AgentRequestRequester, AgentRequestState, AgentRequestSubmitOutcome,
};
pub use approval::{
    AdmissionIssuance, AdmissionIssuerConfig, ApprovalAutoScope, ApprovalDecisionOutcome,
    ApprovalExpiryReconciliation, ApprovalPolicyDisableOutcome, ApprovalPolicyRuntimeView,
    ApprovalPolicyVersionChange, ApprovalPolicyView, ApprovalRequestQuery, ApprovalRequestRecord,
    ApprovalRequestVersionChange, ApprovalScopeRuntimeView, ApprovalSubmission,
    ConfigureAdmissionIssuerCommand, DecideApprovalCommand, MAX_ADMISSION_TTL_MS,
    MAX_APPROVAL_AUTO_SCOPES, MAX_APPROVAL_LIST_LIMIT, MAX_APPROVAL_OBSERVATION_CHANGES,
    MAX_APPROVAL_POLICY_JSON_BYTES, MAX_REQUEST_TTL_MS, MIN_ADMISSION_TTL_MS, MIN_REQUEST_TTL_MS,
    SetApprovalPolicyCommand, SubmitApprovalCommand,
};
pub use assignment_execution_snapshot::{
    AssignmentExecutionSnapshot, AssignmentExecutionSnapshotParts, ExecutionAttemptKey,
    ExecutionPermissions, ExecutionTimeouts, ForgeWorktreeRef, LatestExecutionSnapshot,
    LaunchLedgerRecord, LaunchLedgerState, LaunchUnknownReason, LeaseRef, MAX_EXECUTION_TIMEOUT_MS,
    MAX_PROCESS_OWNERSHIP_FIELD_BYTES, MAX_WORKTREE_PATH_BYTES, McpGrant, ProcessOwnershipIdentity,
    ProviderModelCapture, ProviderModelReceipt, SSD_WORKER_WORKTREE_ROOT, SnapshotValidationError,
    is_canonical_ssd_worker_worktree_path, provider_models_match,
};
pub use binding_observation::{
    BindingActivationObservation, BindingRejectionObservation, BindingReservationObservation,
};
pub use binding_rejection::{
    BindingRejectionAttemptDisposition, BindingRejectionAttemptRequest,
    RegistrationBindingRejectionReceipt,
};
pub use broker_cluster::{
    BrokerClusterConfig, BrokerClusterNodeProbe, BrokerClusterProbe, BrokerClusterProbeError,
    DEFAULT_BROKER_CLUSTER_TIMEOUT,
};
pub use broker_fence::{
    BrokerAuthorityFence, BrokerFenceConfig, DEFAULT_FENCE_TIMEOUT, LeadershipFenceError,
};
pub use broker_owner::{
    BrokerOwnerAuthority, BrokerOwnerAuthorityError, BrokerOwnerLease, BrokerOwnerObservation,
    BrokerOwnerRecoveryApproval, BrokerOwnerRecoveryError,
};
pub use catalog::{ImportPhase, ImportProgress, OPERATIONS_SCHEMA_VERSION, OperationsCatalog};
pub use coordination::{
    LogicalActivityJoinedEvent, LogicalActivityParticipant, LogicalActivitySnapshot,
};
pub use dag_harness::{
    BoundedNodeHandoff, DagFileHazard, DagGateProof, DagHarnessError, DagHarnessNode,
    DagHazardKind, DagNodeExecutionReceipt, DagNodeLifecycleState, DagWaveSchedule,
    FilePreimageState, HandoffSystemFacts, MAX_AGENT_REPORT_BYTES, MAX_AGENT_REPORT_ITEMS,
    MAX_DAG_HARNESS_NODES, MAX_NODE_HANDOFF_RECORD_BYTES, MAX_PARENT_HANDOFF_REFS,
    ObservedFilePreimage, PreimageFileExpectation, UntrustedAgentReport, VerifiedNodeEvidence,
    VerifiedWritePreimages, compile_dag_wave_schedule, evaluate_dag_node_verification,
    is_safe_relative_repo_path, verify_scoped_write_preimages,
};
pub use dag_run::{
    ACCEPTANCE_ATTEMPT_TOKEN_LEN, AcceptanceCriterionError, DagRunAcceptanceCriterion,
    DagRunAcceptanceCriterionRecord, DagRunAcceptanceCriterionSource,
    DagRunAcceptanceCriterionState, DagRunAcceptanceDeclaration, DagRunCriterionObservationInput,
    DagRunCriterionObservationRecord, DagRunCriterionStatus, DagRunCriterionVerdict,
    DeclareDagRunAcceptanceCriteriaCommand, MAX_ACCEPTANCE_CRITERION_ID_BYTES,
    MAX_ACCEPTANCE_CRITERION_TEXT_CHARS, MAX_CRITERION_EVIDENCE_BYTES,
    MAX_DAG_RUN_ACCEPTANCE_CRITERIA, RecordDagRunCriterionObservationsCommand,
    bound_criterion_evidence, combine_criterion_statuses, is_valid_acceptance_criterion_id,
    validate_acceptance_criteria_list,
};
pub use dag_run::{
    AddDagRunMemberCommand, BindDagRunOrganizationCommand, ClaimDagRunTurnCommand,
    CompleteDagRunTurnCommand, CreateDagRunCommand, CreateDagRunVerificationPanelCommand,
    DEFAULT_DAG_RUN_MAX_MEMBERS, DagRunClaimedTurnBatch, DagRunCommitOid,
    DagRunConvergenceGateOutcome, DagRunError, DagRunEventAuthor, DagRunEventAuthorKind,
    DagRunEventRecord, DagRunEventsPage, DagRunMemberIdentity, DagRunMemberRecord,
    DagRunMemberState, DagRunOrganizationBindingRecord, DagRunPanelSeatKind, DagRunPanelSeatRecord,
    DagRunRecord, DagRunRoleKind, DagRunSnapshot, DagRunState, DagRunTurnFailureDisposition,
    DagRunTurnOutput, DagRunVerdictRecord, DagRunVerificationPanelRecord,
    DagRunWorkCreditAwardOutcome, DagRunWorkspaceMode, FailOrSuspendDagRunTurnCommand,
    ForgeDagRunCreatePreflight, ForgeDagRunCreateSpec, KillDagRunMemberCommand,
    MAX_DAG_RUN_EVENTS_PAGE_SIZE, MAX_DAG_RUN_MEMBERS, MAX_DAG_RUN_MEMBERS_PER_RUN,
    MAX_DAG_RUN_ROSTER_NAME_BYTES, MAX_DAG_RUN_SPAWN_DEPTH, MAX_DAG_RUN_TITLE_BYTES,
    MAX_DAG_RUN_TOTAL_TURNS, MAX_DAG_RUN_VERDICT_RATIONALE_BYTES, MAX_DAG_RUN_VERIFIER_QUORUM,
    MAX_SNAPSHOT_COALESCED_BYTES, MAX_SNAPSHOT_COALESCED_EVENTS, OrphanExecutionSweepReport,
    PostDagRunEventCommand, PostDagRunEventOutcome, ReadDagRunEventsQuery,
    RecordDagRunConvergenceCommand, RecordDagRunVerdictCommand, SettleDagRunCommand,
    SwitchDagRunMemberProfileCommand, execution_snapshot_scope_for_dag_run,
    required_verifier_quorum_for_authors,
};
pub use departure::{
    LogicalDepartureKind, LogicalDepartureReceipt, LogicalDetachCommand, LogicalHandoffCommand,
};
pub use departure_observation::{DepartureObservation, DepartureObservationParts};
pub use effect_binding::{
    LogicalSessionEffectBinding, LogicalSessionIdentityProjection,
    MAX_LOGICAL_SESSION_EFFECT_BINDINGS,
};
pub use effect_fact::{
    AssignmentOfferProjectionRow, AssignmentOfferedFact, AssignmentReviewProjectionRow,
    AssignmentReviewedFact, AssignmentSubmitProjectionRow, AssignmentSubmittedFact,
    ChangeSetProjectionRow, ChangeSetTerminalFact, DagSettledFact, DagSettledProjectionRow,
    DagSettlementGovernanceLink, EffectFactConsumerProgress, EffectFactInput,
    ExecutionTerminalFact, ExecutionTerminalProjectionRow, MAX_CANDIDATES_PER_SETTLEMENT,
    MemoryAdmissionDisposition, MemoryAdmissionValidationError, MemorySettlementProvenance,
    NodeLifecycleAuthority, SettlementMemoryAdmissionBatch, SettlementMemoryAdmissionCandidate,
    WorkspaceDagSettlementAuthority, is_valid_candidate_slug, validate_vault_relative_target_path,
};
pub use election_subject::ElectionSubjectCutoverReceipt;
pub use events::{InboxReceiptRecord, PresenceRecord};
pub use forge_domain::AgentBindingRejectionReason;
pub use forge_wire::persistence::{
    AgentDepartureCommand, AgentDepartureKind, AgentDepartureReconciliationRequest,
    AgentOperationsExportCursor, AgentOperationsExportPage, AgentOperationsFreeze,
    AssignmentReviewedOutcome, AssignmentSubmittedSourceRef, DagNodeAssignmentSnapshot,
    DagNodeEvidenceScope,
};
pub use heterarchy_contracts::{ExecutionPlanKind, StaffingPolicyKind};
pub use heterarchy_orchestration_policy::organization_governance::{
    MAX_EXCLUDED_MODEL_ID_BYTES, MAX_EXCLUDED_MODELS, MAX_TEAM_LOGICAL_AGENTS,
    MAX_WORKSPACE_LOGICAL_AGENTS,
};
pub use import_handoff::{CurrentImportHandoff, ImportHandoffSeal, ImportHandoffSealCommand};
pub use importer::ImportVerificationTarget;
pub use inbox::{LogicalInboxAck, LogicalInboxEntry, LogicalInboxQuery, LogicalInboxTarget};
pub use leadership::ballots::LeadershipBallotSnapshot;
pub use leadership::confirm_saga::{
    FencedConfirmCommand, FencedConfirmOutcome, LeadershipFenceExecutor, ProductionFence,
    complete_fenced_confirm, replay_fenced_confirm, run_fenced_confirm,
};
pub use leadership::{
    BALLOT_WINDOW_MS, BallotChoice, BallotReceipt, CastBallotCommand, CloseElectionCommand,
    ConfirmBootstrapEvidenceCommand, ConfirmPendingBootstrapCommand, CurrentLeadershipAuthority,
    ElectionState, ElectionTally, LEADER_UNRESPONSIVE_AFTER_MS, LeadershipConfirmIntent,
    LeadershipConfirmIntentState, LeadershipConfirmReadback, LeadershipElectionSummary,
    LeadershipFailoverReason, LeadershipFenceExclusionProof, LeadershipFenceOutcome,
    LeadershipFenceRequest, LeadershipMutationReceipt, LeadershipRecoveryReason,
    LeadershipRecoveryResolution, LeadershipScope, LeadershipState, LeadershipView,
    MarkFailoverCommand, MarkRecoveryRequiredCommand, MarkStableCommand,
    MarkUnresponsiveFailoverCommand, MarkVacantCommand, PrepareLeadershipConfirmCommand,
    PrepareLeadershipConfirmOutcome, PreparedLeadershipConfirm, RecallElectionCommand,
    RecallElectionReceipt, ReconcileRecoveryCommand, STABILIZATION_WINDOW_MS,
};
pub use membership::{
    MembershipCommitReceipt, VisibleLogicalEvent, VisibleLogicalMember, VisibleLogicalReceipt,
};
pub use operational_actor::OperationalActor;
pub use operational_messages::{
    AppendWorkspaceMessageCommand, MAX_MESSAGE_BODY_BYTES, MAX_MESSAGE_PAGE_SIZE,
    MAX_PROVIDER_ID_BYTES, MAX_PROVIDER_MESSAGE_JSON_BYTES, MessageAppendOutcome, MessageAuthor,
    MessageChannel, MessageContext, MessageId, MessageOrigin, MessagePage, MessageReadScope,
    NodeMessageRouteTarget, NodeMessageRouteWitness, ProviderMessageSource, ProviderMessageState,
    WorkspaceMessage, validate_chat_text,
};
pub use presence::{LogicalPresenceSnapshot, LogicalPresenceTarget, LogicalPresenceTouch};
pub use reviewer_assignment::{
    ExecutionAuthorIdentity, MAX_REVIEW_VERDICT_RATIONALE_BYTES, MAX_REVIEWER_CANDIDATE_POOL,
    RecordedReviewVerdict, ReviewVerdictCommand, ReviewVerdictOutcome, ReviewerAssignmentCommand,
    ReviewerAssignmentError, ReviewerAssignmentRecord, ReviewerCandidateIdentity,
    WorkCorrelationKey,
};
pub use sqlite_import::LegacySqliteImportReport;
pub use workspace_scope_registry::{
    RegisteredWorkspaceScopeRecord, ScopeRegistrationCommand, ScopeResolutionError,
    ScopeUnregisterCommand,
};
// Existing typed source witnesses used by public registration contracts.
// Composition passes the original Forge receipt; no parallel witness type is
// introduced and Runtime gains no Forge persistence/effect dependency.
pub use forge_wire::persistence::{
    AgentBindingActivation, AgentBindingActivationRequest, AgentBindingRejectionOperation,
    AgentBindingRejectionReceipt, AgentBindingReservation, AgentBindingReservationRequest,
    AgentOperationsDelegation,
};
pub use registration::{
    RegistrationPhase, RegistrationProgress, RegistrationRequest, native_session_participation_id,
};
pub use registration_profile::RegistrationProfileScope;
pub use replacement_registration::{
    WorkspaceParticipationReplacementActivationReceipt,
    WorkspaceParticipationReplacementCommitReceipt, WorkspaceParticipationReplacementProgress,
};
pub use session_replacement::{
    WorkspaceParticipationSessionExpectation, WorkspaceParticipationSessionRebindCommand,
    WorkspaceParticipationSessionRebindReceipt,
};
pub use teams::{
    MAX_TEAM_MEMBERS_PER_READ, MAX_TEAMS_PER_READ, TeamCreateCommand, TeamCreator,
    TeamFormationCandidate, TeamFormationCandidatePage, TeamJoinCommand, TeamLeaveCommand,
    TeamMemberRecord, TeamMembershipState, TeamMutationRecord, TeamQuerySnapshot, TeamReadSet,
    TeamRecord, TeamRetireCommand, TeamRosterMemberInput, TeamState,
};
pub use work_credit::{
    ProvenanceDimension, WORK_CREDIT_WINDOW_MS, WorkCreditEntryRow, WorkCreditProvenanceMatch,
    WorkCreditScoreSnapshot, WorkCreditSubmitProvenanceRow,
};
pub use work_credit_subject::{
    WorkCreditElectionSnapshotReceipt, WorkCreditSubjectFulfillment, WorkCreditSubjectIdentity,
    WorkCreditSubjectKind, WorkCreditSubjectScore,
};
pub use workspace_participation::{
    MAX_WORKSPACE_PARTICIPATIONS_PER_READ, WorkspaceParticipationId,
    WorkspaceParticipationMappingReceipt, WorkspaceParticipationReadSet,
    WorkspaceParticipationSessionMapping, WorkspaceParticipationSnapshot,
};

#[derive(Debug, thiserror::Error)]
pub enum OperationsError {
    #[error(
        "operations catalog {destination_id} commit is unconfirmed; reopen the same catalog identity"
    )]
    CatalogCommitUnconfirmed {
        destination_id: uuid::Uuid,
        #[source]
        source: crate::pg_db::Error,
    },
    #[error("operations import {migration_id} commit is unconfirmed; read the same identity")]
    CommitUnconfirmed {
        migration_id: uuid::Uuid,
        #[source]
        source: crate::pg_db::Error,
    },
    #[error("operations registration {request_id} commit is unconfirmed; read the same identity")]
    RegistrationCommitUnconfirmed {
        request_id: uuid::Uuid,
        #[source]
        source: crate::pg_db::Error,
    },
    #[error("operations membership commit {request_id} is unconfirmed; read the same identity")]
    MembershipCommitUnconfirmed {
        request_id: uuid::Uuid,
        #[source]
        source: crate::pg_db::Error,
    },
    #[error("operations activation {request_id} commit is unconfirmed; read the same identity")]
    ActivationCommitUnconfirmed {
        request_id: uuid::Uuid,
        #[source]
        source: crate::pg_db::Error,
    },
    #[error(
        "operations binding rejection {request_id} commit is unconfirmed; read the same identity"
    )]
    BindingRejectionCommitUnconfirmed {
        request_id: uuid::Uuid,
        #[source]
        source: crate::pg_db::Error,
    },
    #[error(
        "presence commit outcome is unknown for workspace {workspace_id} participant {participant_id}: {source}"
    )]
    PresenceCommitUnconfirmed {
        workspace_id: uuid::Uuid,
        participant_id: uuid::Uuid,
        #[source]
        source: crate::pg_db::Error,
    },
    #[error(
        "departure commit outcome is unknown for workspace {workspace_id} participant {participant_id}: {source}"
    )]
    DepartureCommitUnconfirmed {
        workspace_id: uuid::Uuid,
        participant_id: uuid::Uuid,
        #[source]
        source: crate::pg_db::Error,
    },
    #[error(
        "inbox acknowledgement commit outcome is unknown for workspace {workspace_id} participant {participant_id} event {event_id}: {source}"
    )]
    InboxCommitUnconfirmed {
        workspace_id: uuid::Uuid,
        participant_id: uuid::Uuid,
        event_id: uuid::Uuid,
        #[source]
        source: crate::pg_db::Error,
    },
    #[error("leadership commit outcome is unknown for workspace {workspace_id}: {source}")]
    LeadershipCommitUnconfirmed {
        workspace_id: uuid::Uuid,
        #[source]
        source: crate::pg_db::Error,
    },
    #[error("approval commit outcome is unknown for workspace {workspace_id}: {source}")]
    ApprovalCommitUnconfirmed {
        workspace_id: uuid::Uuid,
        #[source]
        source: crate::pg_db::Error,
    },
    #[error(
        "leadership confirm fence outcome is unknown for workspace {workspace_id} election {election_id} request {request_id}: the Broker authority record is unresolved and the intent stays resumable"
    )]
    LeadershipFenceUnconfirmed {
        workspace_id: uuid::Uuid,
        election_id: uuid::Uuid,
        request_id: uuid::Uuid,
    },
    #[error(
        "Workspace participation Session rebind {request_id} commit is unconfirmed for catalog {destination_id}; read back the same request identity"
    )]
    SessionRebindCommitUnconfirmed {
        destination_id: uuid::Uuid,
        request_id: uuid::Uuid,
        #[source]
        source: crate::pg_db::Error,
    },
    #[error(
        "Workspace participation replacement registration {request_id} commit is unconfirmed for catalog {destination_id}; read back the same request identity"
    )]
    ReplacementRegistrationCommitUnconfirmed {
        destination_id: uuid::Uuid,
        request_id: uuid::Uuid,
        #[source]
        source: crate::pg_db::Error,
    },
    #[error("AgentRequest {request_id} commit is unconfirmed; read back the same request identity")]
    AgentRequestCommitUnconfirmed {
        request_id: uuid::Uuid,
        #[source]
        source: crate::pg_db::Error,
    },
    #[error("operations commit is unconfirmed for Workspace {workspace_id}, request {request_id}")]
    OperationCommitUnconfirmed {
        workspace_id: forge_domain::WorkspaceId,
        request_id: uuid::Uuid,
        #[source]
        source: crate::pg_db::Error,
    },
    #[error(transparent)]
    Database(#[from] crate::pg_db::Error),
    #[error(transparent)]
    Json(#[from] serde_json::Error),
    #[error(transparent)]
    Io(#[from] std::io::Error),
    #[error("node binding {scope:?} commit is unconfirmed; read the exact scope before retrying")]
    NodeTeamBindingCommitUnconfirmed {
        scope: Box<node_team::NodeTeamBindingScope>,
        #[source]
        source: crate::pg_db::Error,
    },
    #[error("operations state is corrupt: {0}")]
    Corrupt(&'static str),
    #[error("operations request conflicts: {0}")]
    Conflict(&'static str),
    #[error("operations projection requires source resynchronization: {0}")]
    ResyncRequired(&'static str),
    #[error("operations bound exceeded: {0}")]
    Bounds(&'static str),
    #[cfg(test)]
    #[error("operations source failed: {0}")]
    Source(#[from] forge_persistence::WorkspaceStoreError),
}

#[cfg(test)]
mod tests;

pub use team_assignment::{
    AssignmentAffinityCommand, AssignmentAffinityDisposition, AssignmentAffinityReceipt,
    AssignmentAffinityReservationPage, AssignmentOfferSealEvidence,
    AssignmentOfferSealObservationKind, MAX_ASSIGNMENT_AFFINITY_RESERVATION_PAGE_SIZE,
    MAX_ORIGINAL_OFFER_PAYLOAD_BYTES,
};

pub use leadership::governance::{
    LeadershipIdentitySnapshot, LeadershipReviewCommand, LeadershipReviewPhase,
    LeadershipReviewQuery, LeadershipReviewReceipt, LeadershipReviewSnapshot,
    LeadershipStatementCommand, LeadershipStatementKind, LeadershipStatementPage,
    LeadershipStatementReadback, LeadershipStatementReceipt, LeadershipStatementRecord,
    LeadershipVoterSnapshot,
};

pub use leadership::candidates::LeadershipCandidate;

pub use leadership::governance::{LeadershipReviewHistory, LeadershipReviewHistoryEntry};
