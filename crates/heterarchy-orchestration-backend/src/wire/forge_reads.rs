//! Bounded typed wire contracts for Forge source read queries.
//!
//! These endpoints observe the configured Forge source. No response field is
//! a permission: read rows never promote to scope membership, lease
//! ownership, actor identity, or mutation grants.

pub mod coordinator;
pub mod dag_node_receipt;
pub mod dag_progress;
pub mod goal_dag;
pub mod leases;
pub mod workspace;

pub use coordinator::{CoordinatorBindingWire, CoordinatorGetRequest, CoordinatorGetResponse};
pub use dag_node_receipt::{
    DagChangedPathEncodingWire, DagChangedPathEntryWire, DagChangedPathsWire,
    DagGoalSettlementScopeWire, DagGoalSettlementWire, DagManifestFileStateWire,
    DagNodeAcceptanceWire, DagNodeLifecycleWire, DagNodeProgressDiagnosticWire,
    DagNodeProgressProjectionWire, DagNodeProgressStateWire, DagNodeReceiptAttemptWire,
    DagNodeReceiptHandoffWire, DagNodeReceiptIdentityWire, DagNodeReceiptNodeStateWire,
    DagNodeReceiptQueryResponse, DagNodeReceiptStateWire, DagNodeReceiptSurfaceWire,
    DagNodeReceiptWire, DagNodeSettlementMissingEvidenceWire, DagNodeStateWire,
    DagOutputManifestWire, DagProjectCommandClassWire, DagProjectCommandWire, DagTreeManifestWire,
    DigestAlgorithmWire, ExecutionCompletionWire, ExecutionFailureCodeWire, ExecutionModeWire,
    ExecutionOutcomeWire, ExecutionOutputSummaryWire, ExecutionPermissionsWire,
    ExecutionPrincipalWire, ExecutionProvenanceWire, ExecutionReadbackWire, ExecutionRecordWire,
    ForgeExecutionStateWire, LiveApplicationBindingKindWire, LiveApplicationBindingWire,
    PreimageSourceWire, ProviderAttemptKeyWire, ProviderModelObservationWire,
    ProviderObservationUnknownReasonWire, ProviderProcessStateWire, ProviderSnapshotTrustWire,
    ProviderSnapshotWire, StdoutCaptureWire, VerificationDispositionWire, VerificationEvidenceWire,
    VerificationInputWire, VerificationOutputIntegrityWire, VerificationRequirementWire,
    VerificationStateWire,
};
pub use dag_progress::{
    DagProgressCanonicalStatusWire, DagProgressCanonicalWire, DagProgressCountsWire,
    DagProgressNodeStatusWire, DagProgressNodeWire, DagProgressQueryRequest,
    DagProgressQueryResponse, DagProgressSourceStateWire,
};
pub use goal_dag::{
    DagCurrentQueryRequest, DagCurrentQueryResponse, DagCurrentWire, DagEdgeWire, DagLifecycleWire,
    DagNodeReceiptQueryRequest, DagNodeVerificationDeclarationWire, DagNodeWire, DagStatusWire,
    GoalGetQueryRequest, GoalGetQueryResponse, GoalListQueryRequest, GoalListQueryResponse,
    GoalStatusKindWire, GoalStatusWire, GoalVerificationKindWire, GoalVerificationWire, GoalWire,
};
pub use leases::{
    CommandListQueryRequest, CommandListQueryResponse, DiffArtifactHealthWire, DiffChangeKindWire,
    DiffDoctorQueryRequest, DiffDoctorQueryResponse, DiffEntrySubjectWire, DiffEntryWire,
    DiffEvidenceStateWire, DiffEvidenceWire, DiffListQueryRequest, DiffListQueryResponse,
    DiffOriginWire, DiffReadQueryRequest, DiffReadQueryResponse, DiffRenderKindWire,
    ProjectCommandClassWire, ProjectCommandWire, WriterLeaseGetQueryRequest,
    WriterLeaseGetQueryResponse, WriterLeaseListQueryRequest, WriterLeaseListQueryResponse,
    WriterLeaseProjectionWire, WriterLeaseScopeKindWire, WriterLeaseScopeWire,
    WriterLeaseStateWire, WriterLeaseStatusWire,
};
pub use workspace::{
    DiscoveryDispositionWire, DiscoveryKindWire, DiscoveryReasonWire, DiscoverySignalWire,
    DiscoverySignalsWire, LocationListRequest, LocationListResponse, LocationRowWire,
    LocationStateWire, SourceScopeWire, WorkspaceCatalogEntryWire, WorkspaceDiscoverRequest,
    WorkspaceDiscoverResponse, WorkspaceDiscoveryEntryWire, WorkspaceListRequest,
    WorkspaceListResponse, WorkspaceResolveRequest, WorkspaceResolveResponse,
};
