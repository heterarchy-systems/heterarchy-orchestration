//! Axum transport for the Orchestration platform backend.
//!
//! The backend is intentionally a thin adapter over the protocol-neutral
//! Orchestration runtime. It does not own Forge repository execution authority.

pub mod app_support;
pub mod approval;
pub mod auth;
pub mod autonomy_cli;
pub mod autonomy_loop;
mod broker_config;
mod catalog_execution;
mod cli_config;
pub mod cli_support;
pub mod client;
mod connections;
pub mod coordination;
pub mod coordinator_authority;
mod correlation;
mod departure;
pub mod discussion;
pub mod discussion_harness;
pub mod effect_fact_http;
pub(crate) mod execution_substrate;
pub mod forge_commands;
pub mod forge_membership;
pub mod forge_read_api;
pub mod forge_source;
pub mod forge_source_config;
mod handoff;
mod mission_evaluation;
mod mission_evidence;
mod mission_t2_checkpoint;
pub mod model_catalog_http;
mod node_assignment_admission;
pub mod node_chat;
pub mod node_team;
mod operations_import;
mod org_governance_driver;
mod organization;
mod organization_collab_http;
mod reviewer_participation;
mod reviewer_qualification_rule;
use app_support::runtime_error_response;
pub use coordinator_authority::{CoordinatorAuthority, CoordinatorAuthorityError};
#[path = "dag_run_http/convergence.rs"]
mod dag_run_convergence_http;
mod dag_run_driver;
pub mod dag_run_http;
mod event_routes;
mod ingress_limits;
pub mod internal_session;
pub mod leadership;
pub mod member_list;
mod membership;
mod participation;
pub mod profile_cli;
mod profile_config;
mod profile_sessions;
pub mod provisioning;
pub mod realtime;
pub mod session_process;
mod sessions;
pub mod teams;
pub mod token_cli;
pub mod wire;
pub mod work_credit;
mod workspace_chat;

use std::future::Future;
use std::net::SocketAddr;
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicBool, Ordering};
use std::time::{SystemTime, UNIX_EPOCH};

use crate::realtime::{RealtimeEvent, RealtimeEventKind, RealtimeHub};
use axum::extract::{Path as AxumPath, Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::{get, post};
use axum::{Extension, Json, Router};
use forge_domain::{AuthenticatedPrincipal, ForgeBackendId, OrchestrationIssuerId};
use heterarchy_orchestration_auth::{
    McpTokenBootstrapMode, McpTokenClient, McpTokenRuntime, McpTokenRuntimeError,
    PostgresDatabaseUrl,
};
use heterarchy_orchestration_operations::{
    BrokerClusterConfig, ConfigureAdmissionIssuerCommand, MAX_ADMISSION_TTL_MS,
    MIN_ADMISSION_TTL_MS,
};
use heterarchy_orchestration_runtime::execution_supervisor::{
    LocalProcessRunner, LocalProcessRunnerConfig,
};
use heterarchy_orchestration_runtime::{
    AgentProfileCreateCommand, AgentProfileCreateSummary, AgentRequestSummary,
    ApprovalPolicySummary, DagRunRuntimeDispatcher, OrchestrationRuntime, RuntimeError, TeamPage,
    TeamSummary,
};
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::net::TcpListener;
use tokio::sync::Semaphore;
use tokio_util::sync::CancellationToken;
use tracing::{info, warn};
use uuid::Uuid;
use wire::{AgentProfileCreateRequest, AgentProfileCreateResponse, AgentProfileResponse};

use catalog_execution::{CatalogExecution, CatalogLane};
const DEFAULT_TEAM_LIMIT: u32 = 64;

/// Select existing domain permission checks for a source-fenced mutation.
#[derive(Clone, Copy)]
enum ScopedMutationAuthority {
    Operator,
    WorkspaceMember,
}

impl ScopedMutationAuthority {
    fn authorize(
        self,
        runtime: &OrchestrationRuntime,
        workspace: Uuid,
        session: Uuid,
        principal: AuthenticatedPrincipal,
    ) -> Result<(), RuntimeError> {
        if matches!(self, Self::Operator) {
            runtime.require_operator(principal)?;
        }
        runtime.require_open_session(session, principal)?;
        if matches!(self, Self::WorkspaceMember) {
            runtime.require_workspace_read(workspace, Some(session), principal)?;
        }
        Ok(())
    }
}

/// Shared DAG-run dispatcher host options (`worker_bearer_file` + `LocalProcessRunnerConfig`).
#[derive(Clone, Default)]
pub struct DagRunHostOptions {
    worker_bearer_file: Option<std::path::PathBuf>,
    process_runner_config: LocalProcessRunnerConfig,
    /// The host runs no Organization governance ticker; its steps run only
    /// through `advance`. For hosts whose callers drive every step.
    without_org_governance_ticker: bool,
}

impl std::fmt::Debug for DagRunHostOptions {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        formatter
            .debug_struct("DagRunHostOptions")
            .field(
                "worker_bearer_file",
                &self.worker_bearer_file.as_ref().map(|_| "[REDACTED_PATH]"),
            )
            .field("process_runner_config", &self.process_runner_config)
            .field(
                "without_org_governance_ticker",
                &self.without_org_governance_ticker,
            )
            .finish()
    }
}

impl DagRunHostOptions {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    #[must_use]
    pub fn with_worker_bearer_file(mut self, path: std::path::PathBuf) -> Self {
        self.worker_bearer_file = Some(path);
        self
    }

    #[must_use]
    pub fn with_optional_worker_bearer_file(mut self, path: Option<std::path::PathBuf>) -> Self {
        self.worker_bearer_file = path;
        self
    }

    #[must_use]
    pub fn worker_bearer_file(&self) -> Option<&Path> {
        self.worker_bearer_file.as_deref()
    }

    #[must_use]
    pub fn with_process_runner_config(mut self, config: LocalProcessRunnerConfig) -> Self {
        self.process_runner_config = config;
        self
    }

    /// Run no Organization governance ticker: every governance step then
    /// runs only through `advance`, so a caller observes each step it
    /// drives.
    #[must_use]
    pub const fn without_org_governance_ticker(mut self) -> Self {
        self.without_org_governance_ticker = true;
        self
    }
}

#[derive(Debug)]
pub struct BackendConfig {
    listen: SocketAddr,
    data_root: std::path::PathBuf,
    database_url: PostgresDatabaseUrl,
    pepper_file: Option<std::path::PathBuf>,
    token_authority: TokenAuthorityBootstrap,
    operator_policy: heterarchy_orchestration_runtime::access::OperatorPolicy,
    coordinator_authority: Option<coordinator_authority::CoordinatorAuthority>,
    admission_issuer: Option<AdmissionIssuerBootstrap>,
    broker_cluster: Option<BrokerClusterConfig>,
    embedded_session_authority: Option<session_process::EmbeddedSessionAuthorityConfig>,
    dag_run_options: DagRunHostOptions,
}

/// Explicit host identity used to initialize the Forge admission issuer.
///
/// The values are opaque identities configured by the host that runs Forge;
/// this type never derives or reads them from bearer credentials or imports.
#[must_use]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AdmissionIssuerBootstrap {
    issuer_id: OrchestrationIssuerId,
    backend_id: ForgeBackendId,
    admission_ttl_ms: i64,
}

impl AdmissionIssuerBootstrap {
    /// Validate one complete startup issuer configuration.
    ///
    /// # Errors
    /// Rejects nil identities and TTL values outside the durable admission
    /// envelope bounds.
    pub fn new(
        issuer_id: OrchestrationIssuerId,
        backend_id: ForgeBackendId,
        admission_ttl_ms: i64,
    ) -> Result<Self, BackendError> {
        if issuer_id.into_uuid().is_nil()
            || backend_id.into_uuid().is_nil()
            || !(MIN_ADMISSION_TTL_MS..=MAX_ADMISSION_TTL_MS).contains(&admission_ttl_ms)
        {
            return Err(BackendError::InvalidAdmissionIssuer);
        }
        Ok(Self {
            issuer_id,
            backend_id,
            admission_ttl_ms,
        })
    }

    pub const fn issuer_id(self) -> OrchestrationIssuerId {
        self.issuer_id
    }

    pub const fn backend_id(self) -> ForgeBackendId {
        self.backend_id
    }

    #[must_use]
    pub const fn admission_ttl_ms(self) -> i64 {
        self.admission_ttl_ms
    }
}

/// How the backend obtains the bearer token authority.
///
/// There is no "disabled" mode: an `/internal` surface without
/// authentication is never served. Callers either share the app-global
/// authority (file-backed pepper / legacy Keychain fallback and token catalog
/// identities) or inject an already-started runtime (embedded composition and
/// tests).
pub enum TokenAuthorityBootstrap {
    /// Start the app-global authority under the canonical bootstrap policy.
    AppGlobal(McpTokenBootstrapMode),
    /// Use a caller-owned, already-started token runtime.
    Runtime(McpTokenRuntime),
}

impl std::fmt::Debug for TokenAuthorityBootstrap {
    fn fmt(&self, formatter: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::AppGlobal(mode) => formatter.debug_tuple("AppGlobal").field(mode).finish(),
            Self::Runtime(..) => formatter
                .debug_tuple("Runtime")
                .field(&"owned-worker")
                .finish(),
        }
    }
}

impl BackendConfig {
    /// Create one local-only backend configuration.
    ///
    /// The default token authority is the app-global authority requiring an
    /// already-initialized catalog; use [`Self::with_token_authority`] to
    /// change the bootstrap policy or inject a runtime.
    ///
    /// # Errors
    /// Rejects non-loopback listeners because authenticated remote ingress is a
    /// separate capability and is not part of this cutover slice.
    pub fn new(
        listen: SocketAddr,
        data_root: std::path::PathBuf,
        database_url: PostgresDatabaseUrl,
    ) -> Result<Self, BackendError> {
        if !listen.ip().is_loopback() {
            return Err(BackendError::NonLoopbackListener);
        }
        Ok(Self {
            listen,
            data_root,
            database_url,
            pepper_file: None,
            token_authority: TokenAuthorityBootstrap::AppGlobal(
                McpTokenBootstrapMode::ExistingAuthority,
            ),
            operator_policy: heterarchy_orchestration_runtime::access::OperatorPolicy::default(),
            coordinator_authority: None,
            admission_issuer: None,
            broker_cluster: None,
            embedded_session_authority: None,
            dag_run_options: DagRunHostOptions::default(),
        })
    }

    #[must_use]
    pub const fn database_url(&self) -> &PostgresDatabaseUrl {
        &self.database_url
    }

    /// Configure a bearer-token file path injected as `HETERARCHY_ORCHESTRATION_BEARER_FILE`
    /// into DAG-run worker processes supervised by the shared [`DagRunRuntimeDispatcher`].
    #[must_use]
    pub fn with_worker_bearer_file(mut self, path: std::path::PathBuf) -> Self {
        self.dag_run_options = self.dag_run_options.with_worker_bearer_file(path);
        self
    }

    /// Optionally configure the DAG-run worker bearer-token file path.
    #[must_use]
    pub fn with_optional_worker_bearer_file(mut self, path: Option<std::path::PathBuf>) -> Self {
        self.dag_run_options = self.dag_run_options.with_optional_worker_bearer_file(path);
        self
    }

    #[must_use]
    pub fn worker_bearer_file(&self) -> Option<&Path> {
        self.dag_run_options.worker_bearer_file()
    }

    /// Override the [`LocalProcessRunnerConfig`] used by the shared [`DagRunRuntimeDispatcher`].
    #[must_use]
    pub fn with_process_runner_config(mut self, config: LocalProcessRunnerConfig) -> Self {
        self.dag_run_options = self.dag_run_options.with_process_runner_config(config);
        self
    }

    /// Supervise the read-only loopback Session Authority in-process alongside
    /// the main HTTP backend, draining main HTTP before Session Authority stops.
    #[must_use]
    pub fn with_embedded_session_authority(
        mut self,
        session_authority: session_process::EmbeddedSessionAuthorityConfig,
    ) -> Self {
        self.embedded_session_authority = Some(session_authority);
        self
    }

    #[must_use]
    pub const fn embedded_session_authority(
        &self,
    ) -> Option<&session_process::EmbeddedSessionAuthorityConfig> {
        self.embedded_session_authority.as_ref()
    }

    /// Override the initial Broker connection topology (single-node or three-node cluster).
    #[must_use]
    pub fn with_broker_cluster(mut self, broker_cluster: BrokerClusterConfig) -> Self {
        self.broker_cluster = Some(broker_cluster);
        self
    }

    /// Override the private file-backed MCP token pepper path, bypassing
    /// platform Keychain storage on macOS.
    #[must_use]
    pub fn with_pepper_file(mut self, path: std::path::PathBuf) -> Self {
        self.pepper_file = Some(path);
        self
    }

    #[must_use]
    pub fn pepper_file(&self) -> Option<&Path> {
        self.pepper_file.as_deref()
    }

    /// Override how the bearer token authority is obtained.
    #[must_use]
    pub fn with_token_authority(mut self, token_authority: TokenAuthorityBootstrap) -> Self {
        self.token_authority = token_authority;
        self
    }

    /// Inject trusted host grants without creating another credential catalog.
    #[must_use]
    pub fn with_operator_policy(
        mut self,
        policy: heterarchy_orchestration_runtime::access::OperatorPolicy,
    ) -> Self {
        self.operator_policy = policy;
        self
    }

    /// Supply an existing exact Forge owner proof port. References select a
    /// source scope; authority is revalidated for every submitted intent.
    #[must_use]
    pub fn with_coordinator_authority(
        mut self,
        authority: coordinator_authority::CoordinatorAuthority,
    ) -> Self {
        self.coordinator_authority = Some(authority);
        self
    }

    /// Configure the explicit Forge admission issuer used during startup.
    #[must_use]
    pub fn with_admission_issuer(mut self, issuer: AdmissionIssuerBootstrap) -> Self {
        self.admission_issuer = Some(issuer);
        self
    }

    #[must_use]
    pub const fn admission_issuer(&self) -> Option<AdmissionIssuerBootstrap> {
        self.admission_issuer
    }

    #[must_use]
    pub const fn listen(&self) -> SocketAddr {
        self.listen
    }

    #[must_use]
    pub fn data_root(&self) -> &Path {
        &self.data_root
    }
}

fn start_authorities(
    bootstrap: TokenAuthorityBootstrap,
    data_root: &Path,
    pepper_file: Option<std::path::PathBuf>,
    database_url: &PostgresDatabaseUrl,
) -> Result<McpTokenRuntime, BackendError> {
    match bootstrap {
        TokenAuthorityBootstrap::AppGlobal(mode) => {
            let mut paths = heterarchy_orchestration_auth::TokenAuthorityPaths::discover()
                .map_err(BackendError::TokenPaths)?;
            if let Some(pepper_file) = pepper_file {
                paths = paths
                    .with_pepper_file(pepper_file)
                    .map_err(BackendError::TokenPaths)?;
            } else if paths.pepper_file().is_none() {
                let data_dir_pepper =
                    data_root.join(heterarchy_orchestration_auth::DEFAULT_PEPPER_FILE_NAME);
                if pepper_candidate_exists(&data_dir_pepper)? {
                    paths = paths
                        .with_pepper_file(data_dir_pepper)
                        .map_err(BackendError::TokenPaths)?;
                }
            }
            let tokens = McpTokenRuntime::start(database_url, &paths, mode)
                .map_err(BackendError::TokenAuthority)?;
            Ok(tokens)
        }
        TokenAuthorityBootstrap::Runtime(tokens) => Ok(tokens),
    }
}

fn pepper_candidate_exists(path: &Path) -> Result<bool, BackendError> {
    match std::fs::symlink_metadata(path) {
        Ok(_) => Ok(true),
        Err(error) if error.kind() == std::io::ErrorKind::NotFound => Ok(false),
        Err(error) => Err(BackendError::Io(error)),
    }
}

fn attach_dag_run_snapshot_committed_hook(
    dispatcher: DagRunRuntimeDispatcher<LocalProcessRunner>,
    realtime: Arc<RealtimeHub>,
) -> DagRunRuntimeDispatcher<LocalProcessRunner> {
    dispatcher.with_snapshot_committed_hook(move |wakeup_batch, committed_snapshot| {
        let occurred_at_ms = SystemTime::now()
            .duration_since(UNIX_EPOCH)
            .map(|elapsed| i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX))
            .unwrap_or_default();
        let member = wakeup_batch.member();
        let workspace_id = Some(member.workspace_id().into_uuid());
        let revision = member.attempt_epoch().max(1);
        if let Err(error) = realtime.publish(RealtimeEvent {
            kind: RealtimeEventKind::ExecutionSnapshotCommitted,
            resource_id: committed_snapshot.snapshot_id(),
            resource_revision: revision,
            workspace_id,
            occurred_at_ms,
        }) {
            warn!(
                ?error,
                snapshot_id = %committed_snapshot.snapshot_id(),
                "realtime ExecutionSnapshotCommitted publish rejected after snapshot commit"
            );
        }
        if let Err(error) = realtime.publish(RealtimeEvent {
            kind: RealtimeEventKind::DagRunMemberStateChanged,
            resource_id: member.member_id(),
            resource_revision: revision,
            workspace_id,
            occurred_at_ms,
        }) {
            warn!(
                ?error,
                member_id = %member.member_id(),
                "realtime DagRunMemberStateChanged publish rejected after snapshot commit"
            );
        }
    })
}

// 4 concurrent probes suffice for health checkers yet cannot fill the 16-slot token queue.
const READINESS_PROBE_SLOTS: usize = 4;

#[derive(Debug, Clone)]
struct BackendState {
    runtime: Arc<OrchestrationRuntime>,
    token_client: Option<heterarchy_orchestration_auth::McpTokenClient>,
    catalog_execution: CatalogExecution,
    realtime: Arc<RealtimeHub>,
    coordinator_authority: Option<coordinator_authority::CoordinatorAuthority>,
    forge_query_slots: Arc<Semaphore>,
    discussion_harness_slots: Arc<Semaphore>,
    readiness_probe_slots: Arc<Semaphore>,
    discussion_harness_path: Option<std::path::PathBuf>,
    model_catalog_store: Option<
        Arc<heterarchy_orchestration_runtime::dag_run_autonomous::model_catalog::ModelCatalogStore>,
    >,
    discussion_manager: discussion::DiscussionManager,
    process_runner: LocalProcessRunner,
    dag_run_dispatcher: Arc<DagRunRuntimeDispatcher<LocalProcessRunner>>,
    dag_run_drivers: dag_run_driver::DagRunAutonomousDriverRegistry,
    verification_queue: execution_substrate::VerificationQueue,
    autonomy_outbox: heterarchy_orchestration_runtime::AutonomyOutboxBridge,
    org_governance: org_governance_driver::OrgGovernanceDriver,
    org_collab_drivers: organization_collab_http::driver::OrganizationCollabDriverRegistry,
    orphan_boot_swept: Arc<AtomicBool>,
}

impl BackendState {
    #[cfg(test)]
    fn new(runtime: OrchestrationRuntime, realtime: Arc<RealtimeHub>) -> Self {
        Self::new_shared(Arc::new(runtime), realtime)
    }

    fn new_shared(runtime: Arc<OrchestrationRuntime>, realtime: Arc<RealtimeHub>) -> Self {
        let process_runner = LocalProcessRunner::new(
            LocalProcessRunnerConfig::new()
                .with_snapshot_output_dir(Some(runtime.data_root().join("snapshot-outputs"))),
        );
        let dag_run_dispatcher = Arc::new(attach_dag_run_snapshot_committed_hook(
            DagRunRuntimeDispatcher::from_runtime(runtime.as_ref(), process_runner.clone()),
            Arc::clone(&realtime),
        ));
        let discussion_manager = discussion::DiscussionManager::new_with_database_url(
            runtime.data_root().to_path_buf(),
            runtime.database_url().to_owned(),
        );
        let autonomy_outbox = runtime.autonomy_outbox_bridge();
        Self {
            runtime,
            token_client: None,
            catalog_execution: CatalogExecution::new(),
            realtime,
            coordinator_authority: None,
            forge_query_slots: Arc::new(Semaphore::new(4)),
            discussion_harness_slots: Arc::new(Semaphore::new(4)),
            readiness_probe_slots: Arc::new(Semaphore::new(READINESS_PROBE_SLOTS)),
            discussion_harness_path: None,
            model_catalog_store: None,
            discussion_manager,
            process_runner,
            dag_run_dispatcher,
            dag_run_drivers: dag_run_driver::DagRunAutonomousDriverRegistry::new(),
            verification_queue: execution_substrate::VerificationQueue::new(),
            autonomy_outbox,
            org_governance: org_governance_driver::OrgGovernanceDriver::new(),
            org_collab_drivers:
                organization_collab_http::driver::OrganizationCollabDriverRegistry::new(),
            orphan_boot_swept: Arc::new(AtomicBool::new(false)),
        }
    }

    async fn probe_and_reconcile_orphans_on_boot(&self) {
        match self
            .run_catalog(OrchestrationRuntime::has_orphaned_executions_on_boot)
            .await
        {
            Ok(false) => self.orphan_boot_swept.store(true, Ordering::Release),
            Ok(true) if self.runtime.ensure_broker_owner().await.is_ok() => {
                self.reconcile_orphaned_executions_once().await;
            }
            Ok(true) | Err(_) => {}
        }
    }

    async fn reconcile_orphaned_executions_once(&self) {
        if self.orphan_boot_swept.load(Ordering::Acquire) {
            return;
        }
        let Ok(now_ms) = current_timestamp_millis() else {
            return;
        };
        match self
            .run_catalog(move |rt| rt.reconcile_orphaned_executions_on_boot(now_ms))
            .await
        {
            Ok(report) => {
                self.orphan_boot_swept.store(true, Ordering::Release);
                info!(
                    aborted_collab_sessions = report.aborted_collab_sessions,
                    aborted_dag_runs = report.aborted_dag_runs,
                    "reconciled orphaned executions on boot"
                );
            }
            Err(err) => {
                warn!(
                    ?err,
                    "orphaned execution boot sweep failed; will retry on next leadership tick"
                );
            }
        }
    }

    #[cfg(test)]
    pub(crate) fn with_discussion_harness_path(mut self, path: std::path::PathBuf) -> Self {
        self.discussion_harness_path = Some(path);
        self
    }

    #[cfg(test)]
    pub(crate) fn with_token_client(
        mut self,
        token_client: heterarchy_orchestration_auth::McpTokenClient,
    ) -> Self {
        self.token_client = Some(token_client);
        self
    }

    #[cfg(test)]
    pub(crate) fn with_model_catalog_store(
        mut self,
        store: Arc<
            heterarchy_orchestration_runtime::dag_run_autonomous::model_catalog::ModelCatalogStore,
        >,
    ) -> Self {
        self.model_catalog_store = Some(store);
        self
    }

    #[cfg(test)]
    pub(crate) fn with_process_runner(mut self, process_runner: LocalProcessRunner) -> Self {
        let dag_run_dispatcher = Arc::new(attach_dag_run_snapshot_committed_hook(
            DagRunRuntimeDispatcher::from_runtime(self.runtime.as_ref(), process_runner.clone()),
            Arc::clone(&self.realtime),
        ));
        self.process_runner = process_runner;
        self.dag_run_dispatcher = dag_run_dispatcher;
        self
    }

    pub(crate) async fn load_discussion_harness_preset(
        &self,
        preset_id: Option<&str>,
    ) -> Result<
        discussion_harness::DiscussionHarnessResponse,
        discussion_harness::DiscussionHarnessError,
    > {
        let permit = Arc::clone(&self.discussion_harness_slots)
            .acquire_owned()
            .await
            .map_err(|_| discussion_harness::DiscussionHarnessError::ReadFailed)?;
        let path_override = self.discussion_harness_path.clone();
        let owned_preset = preset_id.map(str::to_owned);
        tokio::task::spawn_blocking(move || {
            let _permit = permit;
            match path_override {
                Some(path) => {
                    discussion_harness::load_from_path_preset(&path, owned_preset.as_deref())
                }
                None => discussion_harness::load_default_preset(owned_preset.as_deref()),
            }
        })
        .await
        .map_err(|_| discussion_harness::DiscussionHarnessError::ReadFailed)?
    }

    /// Runtime accessor for realtime projections wired into lane handlers.
    #[must_use]
    pub(crate) fn realtime(&self) -> RealtimeHub {
        self.realtime.as_ref().clone()
    }

    /// Publish one committed state change to the realtime observation
    /// surface. Publish happens strictly after the durable commit returned
    /// success; a rejected publish is logged and never fails the request
    /// (the canonical state is already durable).
    pub(crate) fn publish_state_changed(
        &self,
        kind: RealtimeEventKind,
        resource_id: Uuid,
        resource_revision: u64,
        workspace_id: Option<Uuid>,
    ) {
        let occurred_at_ms = std::time::SystemTime::now()
            .duration_since(std::time::UNIX_EPOCH)
            .map(|elapsed| i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX))
            .unwrap_or_default();
        if let Err(error) = self.realtime.publish(RealtimeEvent {
            kind,
            resource_id,
            resource_revision,
            workspace_id,
            occurred_at_ms,
        }) {
            warn!(?error, %resource_id, "realtime publish rejected after commit");
        }
    }

    /// Refresh observers after committed changes with incomplete version coverage.
    /// Canonical state remains committed even if its observation owner fails.
    pub(crate) fn require_snapshot_resync(&self) {
        if let Err(error) = self.realtime.require_snapshot_resync() {
            warn!(?error, "realtime resync rejected after commit");
        }
    }

    fn profile_creation_job(
        &self,
        command: AgentProfileCreateCommand,
        execution_preference: Option<heterarchy_orchestration_sessions::ExecutionPreference>,
    ) -> impl FnOnce(&OrchestrationRuntime) -> Result<AgentProfileCreateSummary, RuntimeError>
    + Send
    + 'static {
        let publisher = self.clone();
        move |runtime| {
            let outcome = runtime
                .create_agent_profile_with_execution_preference(command, execution_preference)?;
            if outcome.created {
                publisher.publish_state_changed(
                    RealtimeEventKind::AgentProfileStateChanged,
                    outcome.profile.profile_id,
                    u64::try_from(outcome.profile.revision).unwrap_or_default(),
                    None,
                );
            }
            Ok(outcome)
        }
    }

    async fn run_catalog<T, F>(&self, operation: F) -> Result<T, ApiError>
    where
        T: Send + 'static,
        F: FnOnce(&OrchestrationRuntime) -> Result<T, RuntimeError> + Send + 'static,
    {
        self.run_owned(self.catalog_job(operation)).await
    }

    async fn probe_readiness(&self) -> Result<(), ApiError> {
        const READINESS_PROBE_TIMEOUT: std::time::Duration = std::time::Duration::from_secs(2);
        const TOKEN_POLL_INTERVAL: std::time::Duration = std::time::Duration::from_millis(5);
        let Ok(admission) = Arc::clone(&self.readiness_probe_slots).try_acquire_owned() else {
            return Err(ApiError::Unavailable);
        };
        if !self.catalog_execution.is_accepting() {
            return Err(ApiError::Unavailable);
        }
        let Some(token_client) = self.token_client.clone() else {
            return Err(ApiError::Unavailable);
        };
        let runtime = Arc::clone(&self.runtime);
        let execution = self.catalog_execution.clone();
        let probe = async move {
            let pending = token_client
                .submit_list(1)
                .map_err(|_| ApiError::Unavailable)?;
            loop {
                match pending.try_recv().map_err(|_| ApiError::Unavailable)? {
                    Some(Ok(_)) => break,
                    Some(Err(_)) => return Err(ApiError::Unavailable),
                    None => tokio::time::sleep(TOKEN_POLL_INTERVAL).await,
                }
            }
            if !execution.is_accepting() {
                return Err(ApiError::Unavailable);
            }
            let blocking = execution.execution_slot(CatalogLane::Control).await?;
            if !execution.is_accepting() {
                return Err(ApiError::Unavailable);
            }
            tokio::task::spawn_blocking(move || {
                // A probe stuck on a hung worker keeps its admission permit.
                let _held = (blocking, admission);
                runtime.probe().map_err(|_| ApiError::Unavailable)
            })
            .await
            .map_err(|_| ApiError::Unavailable)?
        };
        match tokio::time::timeout(READINESS_PROBE_TIMEOUT, probe).await {
            Ok(Ok(())) => Ok(()),
            Ok(Err(_)) | Err(_) => Err(ApiError::Unavailable),
        }
    }

    fn catalog_job<T, F>(
        &self,
        operation: F,
    ) -> impl Future<Output = Result<T, ApiError>> + Send + 'static
    where
        T: Send + 'static,
        F: FnOnce(&OrchestrationRuntime) -> Result<T, RuntimeError> + Send + 'static,
    {
        self.catalog_job_in(CatalogLane::Ordinary, operation)
    }

    fn catalog_job_in<T, F>(
        &self,
        lane: CatalogLane,
        operation: F,
    ) -> impl Future<Output = Result<T, ApiError>> + Send + 'static
    where
        T: Send + 'static,
        F: FnOnce(&OrchestrationRuntime) -> Result<T, RuntimeError> + Send + 'static,
    {
        let runtime = Arc::clone(&self.runtime);
        let execution = self.catalog_execution.clone();
        async move {
            let blocking = execution.execution_slot(lane).await?;
            tokio::task::spawn_blocking(move || {
                let _blocking = blocking;
                operation(runtime.as_ref())
            })
            .await
            .map_err(|_| ApiError::Unavailable)
            .and_then(|result| result.map_err(ApiError::Runtime))
        }
    }

    async fn run_mutation<T, F>(&self, operation: F) -> Result<T, ApiError>
    where
        T: Send + 'static,
        F: FnOnce(&OrchestrationRuntime) -> Result<T, RuntimeError> + Send + 'static,
    {
        self.run_mutation_in(CatalogLane::Ordinary, operation).await
    }

    async fn run_control_mutation<T, F>(&self, operation: F) -> Result<T, ApiError>
    where
        T: Send + 'static,
        F: FnOnce(&OrchestrationRuntime) -> Result<T, RuntimeError> + Send + 'static,
    {
        self.run_mutation_in(CatalogLane::Control, operation).await
    }

    async fn run_mutation_in<T, F>(&self, lane: CatalogLane, operation: F) -> Result<T, ApiError>
    where
        T: Send + 'static,
        F: FnOnce(&OrchestrationRuntime) -> Result<T, RuntimeError> + Send + 'static,
    {
        let runtime = Arc::clone(&self.runtime);
        let job = self.catalog_job_in(lane, operation);
        self.run_owned_in(lane, async move {
            runtime
                .ensure_broker_owner()
                .await
                .map_err(RuntimeError::BrokerOwner)
                .map_err(ApiError::Runtime)?;
            job.await
        })
        .await
    }

    async fn run_session_mutation<T, F>(
        &self,
        session_id: Uuid,
        principal: forge_domain::AuthenticatedPrincipal,
        operation: F,
    ) -> Result<T, ApiError>
    where
        T: Send + 'static,
        F: FnOnce(&OrchestrationRuntime) -> Result<T, RuntimeError> + Send + 'static,
    {
        self.run_session_mutation_in_scope(None, session_id, principal, operation)
            .await
    }

    async fn run_workspace_session_mutation<T, F>(
        &self,
        workspace_id: Uuid,
        session_id: Uuid,
        principal: AuthenticatedPrincipal,
        operation: F,
    ) -> Result<T, ApiError>
    where
        T: Send + 'static,
        F: FnOnce(&OrchestrationRuntime) -> Result<T, RuntimeError> + Send + 'static,
    {
        self.run_session_mutation_in_scope(Some(workspace_id), session_id, principal, operation)
            .await
    }

    async fn run_session_mutation_in_scope<T, F>(
        &self,
        workspace_id: Option<Uuid>,
        session_id: Uuid,
        principal: AuthenticatedPrincipal,
        operation: F,
    ) -> Result<T, ApiError>
    where
        T: Send + 'static,
        F: FnOnce(&OrchestrationRuntime) -> Result<T, RuntimeError> + Send + 'static,
    {
        let runtime = Arc::clone(&self.runtime);
        let preflight = self.catalog_job(move |runtime| {
            runtime.require_open_session(session_id, principal)?;
            if let Some(workspace) = workspace_id {
                runtime.require_workspace_read(workspace, Some(session_id), principal)?;
            }
            Ok(())
        });
        let job = self.catalog_job(move |runtime| {
            // A session may close while Broker authority is being checked.
            runtime.require_open_session(session_id, principal)?;
            if let Some(workspace) = workspace_id {
                runtime.require_workspace_read(workspace, Some(session_id), principal)?;
            }
            operation(runtime)
        });
        self.run_owned(async move {
            preflight.await?;
            runtime
                .ensure_broker_owner()
                .await
                .map_err(RuntimeError::BrokerOwner)
                .map_err(ApiError::Runtime)?;
            job.await
        })
        .await
    }

    async fn run_agent_request_mutation<T, F>(
        &self,
        scope: Option<crate::wire::WorkspaceQueryScope>,
        command: heterarchy_orchestration_runtime::provisioning::AgentRequestSubmit,
        principal: AuthenticatedPrincipal,
        operation: F,
    ) -> Result<T, ApiError>
    where
        T: Send + 'static,
        F: FnOnce(
                &OrchestrationRuntime,
                heterarchy_orchestration_runtime::provisioning::AgentRequestSubmit,
            ) -> Result<T, RuntimeError>
            + Send
            + 'static,
    {
        let state = self.clone();
        self.run_owned(async move {
            state
                .catalog_job(move |runtime| {
                    runtime.require_open_session(command.requester_session_id, principal)
                })
                .await?;
            // No SQL slot/guard may span this external proof: Forge can call
            // back into Orchestration's canonical Session authority.
            if let Some(scope) = &scope {
                state.workspace_scope_proof(scope.clone()).await?;
            }
            let _validated_before_admission =
                state.coordinator_proof(command.clone(), principal).await?;
            let mut command = command;
            if scope.is_some() {
                // Match native: creation time follows initial Source proof
                // and precedes Broker admission.
                command.created_at_ms = current_timestamp_millis()?;
            }
            state
                .runtime
                .ensure_broker_owner()
                .await
                .map_err(RuntimeError::BrokerOwner)
                .map_err(ApiError::Runtime)?;
            if let Some(scope) = &scope {
                state.workspace_scope_proof(scope.clone()).await?;
            }
            let proof = state.coordinator_proof(command.clone(), principal).await?;
            command.requester_agent_id = proof.agent_id().into_uuid();
            command.requester_session_id = proof.session_id().into_uuid();
            command.coordinator_revision = u64::try_from(proof.expected_revision().get())
                .map_err(|_| ApiError::CoordinatorUnavailable)?;
            state
                .catalog_job(move |runtime| {
                    runtime.require_open_session(command.requester_session_id, principal)?;
                    operation(runtime, command)
                })
                .await
        })
        .await
    }

    async fn coordinator_proof(
        &self,
        command: heterarchy_orchestration_runtime::provisioning::AgentRequestSubmit,
        principal: AuthenticatedPrincipal,
    ) -> Result<forge_domain::ActivityCoordinatorActor, ApiError> {
        let authority = self
            .coordinator_authority
            .clone()
            .ok_or(ApiError::CoordinatorUnavailable)?;
        let permit = self
            .forge_query_slots
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| ApiError::Unavailable)?;
        authority
            .check_coordinator(command, principal, permit)
            .await
            .map_err(|error| match error {
                coordinator_authority::CoordinatorAuthorityError::Denied => {
                    ApiError::Runtime(RuntimeError::Forbidden)
                }
                coordinator_authority::CoordinatorAuthorityError::Stale => {
                    ApiError::Runtime(RuntimeError::Conflict)
                }
                coordinator_authority::CoordinatorAuthorityError::Unavailable => {
                    ApiError::CoordinatorUnavailable
                }
            })
    }

    async fn run_operator_mutation<T, F>(
        &self,
        principal: forge_domain::AuthenticatedPrincipal,
        operation: F,
    ) -> Result<T, ApiError>
    where
        T: Send + 'static,
        F: FnOnce(&OrchestrationRuntime) -> Result<T, RuntimeError> + Send + 'static,
    {
        self.runtime
            .require_operator(principal)
            .map_err(ApiError::Runtime)?;
        self.run_mutation(operation).await
    }

    /// Authorize an operator + Broker owner and supervise a `DagRunRuntimeDispatcher`
    /// turn inside `catalog_execution.tasks` (for drain safety) while releasing
    /// `admitted_slots` before child spawn so re-entrant worker CLI calls never starve.
    pub(crate) async fn run_dag_run_dispatch(
        &self,
        principal: forge_domain::AuthenticatedPrincipal,
        request: heterarchy_orchestration_runtime::DagRunDispatchTurnRequest,
    ) -> Result<
        Result<
            heterarchy_orchestration_runtime::DagRunDispatchedTurnOutcome,
            heterarchy_orchestration_runtime::DagRunDispatchError,
        >,
        ApiError,
    > {
        self.run_dag_run_dispatch_with_options(principal, request, None, |_, _| async { Ok(None) })
            .await
    }

    pub(crate) async fn run_dag_run_dispatch_with_failover(
        &self,
        principal: forge_domain::AuthenticatedPrincipal,
        request: heterarchy_orchestration_runtime::DagRunDispatchTurnRequest,
        auto_failover: Option<heterarchy_orchestration_runtime::AutoFailoverPolicy>,
    ) -> Result<
        Result<
            heterarchy_orchestration_runtime::DagRunDispatchedTurnOutcome,
            heterarchy_orchestration_runtime::DagRunDispatchError,
        >,
        ApiError,
    > {
        self.run_dag_run_dispatch_with_options(principal, request, auto_failover, |_, _| async {
            Ok(None)
        })
        .await
    }

    pub(crate) async fn run_dag_run_dispatch_with_options<F, Fut>(
        &self,
        principal: forge_domain::AuthenticatedPrincipal,
        request: heterarchy_orchestration_runtime::DagRunDispatchTurnRequest,
        auto_failover: Option<heterarchy_orchestration_runtime::AutoFailoverPolicy>,
        on_clean_exit: F,
    ) -> Result<
        Result<
            heterarchy_orchestration_runtime::DagRunDispatchedTurnOutcome,
            heterarchy_orchestration_runtime::DagRunDispatchError,
        >,
        ApiError,
    >
    where
        F: FnOnce(
                &heterarchy_orchestration_runtime::DagRunDispatchTurnRequest,
                &heterarchy_orchestration_operations::AssignmentExecutionSnapshot,
            ) -> Fut
            + Send
            + 'static,
        Fut: Future<
                Output = Result<
                    Option<heterarchy_orchestration_operations::DagRunTurnOutput>,
                    heterarchy_orchestration_runtime::DagRunDispatchError,
                >,
            > + Send
            + 'static,
    {
        let pre_member = self
            .run_operator_mutation(principal, {
                let ws = request.workspace_id;
                let run_id = request.dag_run_id;
                let member_id = request.member_id;
                move |runtime| {
                    runtime.require_operator(principal)?;
                    let snap = runtime.get_dag_run_snapshot(ws, run_id)?.ok().flatten();
                    Ok(snap.and_then(|s| {
                        s.members()
                            .iter()
                            .find(|m| m.member_id() == member_id)
                            .map(|m| (m.member_state(), m.attempt_epoch()))
                    }))
                }
            })
            .await?;
        let dispatcher = Arc::clone(&self.dag_run_dispatcher);
        let publisher = self.clone();
        let ws_domain = request.workspace_id;
        let run_id = request.dag_run_id;
        let member_id = request.member_id;
        let workspace_id = ws_domain.into_uuid();
        let receiver = self.catalog_execution.spawn_dag_run_dispatch(async move {
            let outcome = dispatcher
                .dispatch_member_turn_with_clean_exit_hook_and_failover(
                    request,
                    on_clean_exit,
                    auto_failover,
                )
                .await;
            match outcome {
                Ok(ref turn_outcome) => {
                    let member = turn_outcome.disposition.member();
                    publisher.publish_state_changed(
                        RealtimeEventKind::DagRunMemberStateChanged,
                        member.member_id(),
                        member.attempt_epoch().max(1),
                        Some(workspace_id),
                    );
                }
                Err(_) => {
                    if let Some(pre) = pre_member
                        && let Ok(Ok(Some(snap))) =
                            publisher.runtime.get_dag_run_snapshot(ws_domain, run_id)
                        && let Some(m) = snap.members().iter().find(|m| m.member_id() == member_id)
                        && (m.member_state(), m.attempt_epoch()) != pre
                    {
                        publisher.publish_state_changed(
                            RealtimeEventKind::DagRunMemberStateChanged,
                            m.member_id(),
                            m.attempt_epoch().max(1),
                            Some(workspace_id),
                        );
                    }
                }
            }
            Ok(outcome)
        })?;
        receiver.await.map_err(|_| ApiError::Unavailable)?
    }

    async fn run_operator_control_mutation<T, F>(
        &self,
        principal: forge_domain::AuthenticatedPrincipal,
        operation: F,
    ) -> Result<T, ApiError>
    where
        T: Send + 'static,
        F: FnOnce(&OrchestrationRuntime) -> Result<T, RuntimeError> + Send + 'static,
    {
        self.runtime
            .require_operator(principal)
            .map_err(ApiError::Runtime)?;
        self.run_control_mutation(operation).await
    }

    /// Run a scoped source query without trusting caller routing fields or
    /// cached references as permission. The complete bridge is host-tracked.
    async fn run_workspace_reference_query<T, F>(
        &self,
        scope: wire::leadership::WorkspaceQueryScope,
        session_id: Option<Uuid>,
        principal: AuthenticatedPrincipal,
        operation: F,
    ) -> Result<T, ApiError>
    where
        T: Send + 'static,
        F: FnOnce(&OrchestrationRuntime, i64) -> Result<T, RuntimeError> + Send + 'static,
    {
        let state = self.clone();
        self.run_owned(async move {
            let workspace_id = scope.workspace_id;
            state
                .catalog_job(move |runtime| {
                    runtime.require_workspace_read(workspace_id, session_id, principal)
                })
                .await?;
            state.workspace_scope_proof(scope).await?;
            let observed_at = current_timestamp_millis()?;
            state
                .catalog_job(move |runtime| {
                    runtime.require_workspace_read(workspace_id, session_id, principal)?;
                    operation(runtime, observed_at)
                })
                .await
        })
        .await
    }

    async fn activity_scope_proof(
        &self,
        scope: wire::WorkspaceQueryScope,
        activity: Uuid,
    ) -> Result<(), ApiError> {
        use crate::{CoordinatorAuthorityError, RuntimeError};
        let authority = self
            .coordinator_authority
            .clone()
            .ok_or(ApiError::WorkspaceScopeUnavailable)?;
        let permit = self
            .forge_query_slots
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| ApiError::Unavailable)?;
        authority
            .check_activity(scope, activity, permit)
            .await
            .map_err(|error| match error {
                CoordinatorAuthorityError::Denied => ApiError::Runtime(RuntimeError::Forbidden),
                CoordinatorAuthorityError::Stale => ApiError::Runtime(RuntimeError::Conflict),
                CoordinatorAuthorityError::Unavailable => ApiError::WorkspaceScopeUnavailable,
            })
    }

    async fn workspace_scope_proof(
        &self,
        scope: wire::WorkspaceQueryScope,
    ) -> Result<(), ApiError> {
        let authority = self
            .coordinator_authority
            .clone()
            .ok_or(ApiError::WorkspaceScopeUnavailable)?;
        let permit = self
            .forge_query_slots
            .clone()
            .acquire_owned()
            .await
            .map_err(|_| ApiError::Unavailable)?;
        authority
            .check_workspace(scope, permit)
            .await
            .map_err(|error| match error {
                CoordinatorAuthorityError::Denied => ApiError::Runtime(RuntimeError::Forbidden),
                CoordinatorAuthorityError::Stale => ApiError::Runtime(RuntimeError::Conflict),
                CoordinatorAuthorityError::Unavailable => ApiError::WorkspaceScopeUnavailable,
            })
    }

    /// Authorize the same scoped operator and owned logical Session again at
    /// commit admission. Source and Broker waits retain no catalog guard.
    async fn run_scoped_operator_mutation<T, F>(
        &self,
        scope: wire::WorkspaceQueryScope,
        session_id: Uuid,
        principal: AuthenticatedPrincipal,
        operation: F,
    ) -> Result<T, ApiError>
    where
        T: Send + 'static,
        F: FnOnce(&OrchestrationRuntime, i64) -> Result<T, RuntimeError> + Send + 'static,
    {
        self.run_workspace_reference_mutation(
            scope,
            session_id,
            principal,
            ScopedMutationAuthority::Operator,
            CatalogLane::Ordinary,
            operation,
        )
        .await
    }

    async fn run_workspace_reference_mutation<T, F>(
        &self,
        scope: wire::WorkspaceQueryScope,
        session_id: Uuid,
        principal: AuthenticatedPrincipal,
        authority: ScopedMutationAuthority,
        lane: CatalogLane,
        operation: F,
    ) -> Result<T, ApiError>
    where
        T: Send + 'static,
        F: FnOnce(&OrchestrationRuntime, i64) -> Result<T, RuntimeError> + Send + 'static,
    {
        let state = self.clone();
        let workspace = scope.workspace_id;
        self.run_owned_in(lane, async move {
            state
                .catalog_job_in(lane, move |runtime| {
                    authority.authorize(runtime, workspace, session_id, principal)
                })
                .await?;
            state.workspace_scope_proof(scope.clone()).await?;
            state
                .runtime
                .ensure_broker_owner()
                .await
                .map_err(RuntimeError::BrokerOwner)
                .map_err(ApiError::Runtime)?;
            state.workspace_scope_proof(scope).await?;
            let now = current_timestamp_millis()?;
            state
                .catalog_job_in(lane, move |runtime| {
                    authority.authorize(runtime, workspace, session_id, principal)?;
                    operation(runtime, now)
                })
                .await
        })
        .await
    }

    async fn run_workspace_query<T, F>(
        &self,
        workspace_id: Uuid,
        session_id: Option<Uuid>,
        principal: forge_domain::AuthenticatedPrincipal,
        operation: F,
    ) -> Result<T, ApiError>
    where
        T: Send + 'static,
        F: FnOnce(&OrchestrationRuntime) -> Result<T, RuntimeError> + Send + 'static,
    {
        self.run_catalog(move |runtime| {
            runtime.require_workspace_read(workspace_id, session_id, principal)?;
            operation(runtime)
        })
        .await
    }

    async fn run_resource_query<T, F>(
        &self,
        workspace_id: Option<Uuid>,
        session_id: Option<Uuid>,
        principal: forge_domain::AuthenticatedPrincipal,
        operation: F,
    ) -> Result<Option<T>, ApiError>
    where
        T: Send + 'static,
        F: FnOnce(&OrchestrationRuntime) -> Result<Option<(Uuid, T)>, RuntimeError>
            + Send
            + 'static,
    {
        self.run_catalog(move |runtime| {
            match workspace_id {
                Some(workspace) => {
                    runtime.require_workspace_read(workspace, session_id, principal)?;
                }
                None => runtime.require_operator(principal)?,
            }
            Ok(operation(runtime)?.and_then(|(scope, value)| {
                if workspace_id.is_some_and(|expected| expected != scope) {
                    None
                } else {
                    Some(value)
                }
            }))
        })
        .await
    }

    /// Track the whole admitted operation, including queue and Broker waits.
    /// A catalog job of the governance driver: waits for admission instead
    /// of failing on capacity, bounded by the driver's `stop`, so a job
    /// owning a dispatched turn is never dropped because slots are busy.
    async fn run_driver_catalog<T, F>(
        &self,
        stop: &CancellationToken,
        operation: F,
    ) -> Result<T, ApiError>
    where
        T: Send + 'static,
        F: FnOnce(&OrchestrationRuntime) -> Result<T, RuntimeError> + Send + 'static,
    {
        let job = self.catalog_job(operation);
        let receiver = self
            .catalog_execution
            .spawn_waiting(CatalogLane::Ordinary, job, stop)
            .await?;
        receiver.await.map_err(|_| ApiError::Unavailable)?
    }

    async fn run_owned<T, F>(&self, operation: F) -> Result<T, ApiError>
    where
        T: Send + 'static,
        F: Future<Output = Result<T, ApiError>> + Send + 'static,
    {
        self.run_owned_in(CatalogLane::Ordinary, operation).await
    }

    async fn run_owned_in<T, F>(&self, lane: CatalogLane, operation: F) -> Result<T, ApiError>
    where
        T: Send + 'static,
        F: Future<Output = Result<T, ApiError>> + Send + 'static,
    {
        let receiver = self.catalog_execution.spawn(lane, operation)?;
        receiver.await.map_err(|_| ApiError::Unavailable)?
    }

    fn stop_admission(&self) {
        self.org_collab_drivers.stop_admission();
        self.dag_run_drivers
            .stop_admission(&self.dag_run_dispatcher);
        self.catalog_execution.stop_admission();
        self.discussion_manager.stop_admission();
        self.realtime.shutdown();
    }

    async fn drain(&self) {
        self.org_collab_drivers.drain().await;
        self.dag_run_drivers.drain().await;
        self.discussion_manager.drain().await;
        self.catalog_execution.drain().await;
    }
}

async fn bootstrap_process_model_catalog() -> Result<(), BackendError> {
    tokio::task::spawn_blocking(
        heterarchy_orchestration_runtime::dag_run_autonomous::model_catalog::init_process_model_catalog,
    )
    .await
    .map_err(|_| BackendError::ModelCatalogJobFailed)??;
    Ok(())
}

/// Start the standalone Orchestration backend and serve until cancellation.
///
/// # Errors
/// Returns runtime bootstrap, listener, or server failures.
pub async fn serve(
    config: BackendConfig,
    cancellation: CancellationToken,
) -> Result<(), BackendError> {
    bootstrap_process_model_catalog().await?;
    let listen = config.listen();
    let data_root = config.data_root().to_path_buf();
    let admission_issuer = config.admission_issuer;
    let database_url = config.database_url;
    let token_runtime = start_authorities(
        config.token_authority,
        &data_root,
        config.pepper_file,
        &database_url,
    )?;
    let runtime = match config.broker_cluster {
        Some(cluster) => OrchestrationRuntime::open_with_broker_cluster(
            &data_root,
            database_url.as_str(),
            cluster,
        )?,
        None => OrchestrationRuntime::open(&data_root, database_url.as_str())?,
    }
    .with_operator_policy(config.operator_policy);
    if let Some(issuer) = admission_issuer {
        let now_ms = startup_timestamp_millis()?;
        runtime
            .ensure_admission_issuer(ConfigureAdmissionIssuerCommand {
                issuer: issuer.issuer_id(),
                backend_id: issuer.backend_id(),
                admission_ttl_ms: issuer.admission_ttl_ms(),
                now_ms,
            })
            .map(|_| ())?;
    }
    let embedded_session =
        start_embedded_session_authority(listen, config.embedded_session_authority).await?;
    let result = supervise_http_and_session_authority(
        Arc::new(runtime),
        listen,
        token_runtime.client(),
        config.coordinator_authority,
        config.dag_run_options,
        cancellation,
        embedded_session,
    )
    .await;
    // Worker owners outlive every admitted authentication/catalog operation.
    let _owned_token_worker = token_runtime;
    result
}

async fn start_embedded_session_authority(
    backend_listen: SocketAddr,
    config: Option<session_process::EmbeddedSessionAuthorityConfig>,
) -> Result<Option<session_process::EmbeddedSessionAuthorityHandle>, BackendError> {
    let Some(session_cfg) = config else {
        return Ok(None);
    };
    if backend_listen.port() != 0 && session_cfg.listen() == backend_listen {
        return Err(BackendError::SessionAuthority(
            session_process::SessionAuthorityProcessError::InvalidConfiguration,
        ));
    }
    session_process::EmbeddedSessionAuthorityHandle::start(session_cfg)
        .await
        .map(Some)
        .map_err(BackendError::SessionAuthority)
}

async fn supervise_http_and_session_authority(
    runtime: Arc<OrchestrationRuntime>,
    listen: SocketAddr,
    token_client: McpTokenClient,
    coordinator_authority: Option<coordinator_authority::CoordinatorAuthority>,
    dag_run_options: DagRunHostOptions,
    cancellation: CancellationToken,
    embedded_session: Option<session_process::EmbeddedSessionAuthorityHandle>,
) -> Result<(), BackendError> {
    let Some(mut session_handle) = embedded_session else {
        return serve_with_runtime_and_dag_run_options(
            runtime,
            listen,
            token_client,
            coordinator_authority,
            dag_run_options,
            cancellation,
        )
        .await;
    };
    let http_cancellation = cancellation.child_token();
    let http_future = serve_with_runtime_and_dag_run_options(
        runtime,
        listen,
        token_client,
        coordinator_authority,
        dag_run_options,
        http_cancellation.clone(),
    );
    tokio::pin!(http_future);
    tokio::select! {
        http_result = &mut http_future => {
            let shutdown_result = session_handle
                .shutdown()
                .await
                .map_err(BackendError::SessionAuthority);
            http_result?;
            shutdown_result
        }
        unexpected = session_handle.wait_for_unexpected_exit() => {
            http_cancellation.cancel();
            let _ = http_future.await;
            Err(BackendError::SessionAuthority(unexpected))
        }
    }
}

/// Serve one host's existing Runtime without reacquiring its root or replacing
/// its immutable operator policy. The host owns the supplied authority workers
/// and must stop/join all transports before shutting those workers down.
/// Shared native ingress remains a legacy path until its backend parity is proven.
///
/// # Errors
/// Rejects non-loopback listeners and returns bind/server or owned-job failures.
pub async fn serve_with_runtime(
    runtime: Arc<OrchestrationRuntime>,
    listen: SocketAddr,
    token_client: McpTokenClient,
    coordinator_authority: Option<coordinator_authority::CoordinatorAuthority>,
    cancellation: CancellationToken,
) -> Result<(), BackendError> {
    serve_with_runtime_and_dag_run_options(
        runtime,
        listen,
        token_client,
        coordinator_authority,
        DagRunHostOptions::default(),
        cancellation,
    )
    .await
}

/// Serve one host's existing [`OrchestrationRuntime`] with explicit shared
/// [`DagRunRuntimeDispatcher`] host options.
///
/// # Errors
/// Rejects non-loopback listeners, invalid worker bearer-file paths, or server failures.
pub async fn serve_with_runtime_and_dag_run_options(
    runtime: Arc<OrchestrationRuntime>,
    listen: SocketAddr,
    token_client: McpTokenClient,
    coordinator_authority: Option<coordinator_authority::CoordinatorAuthority>,
    dag_run_options: DagRunHostOptions,
    cancellation: CancellationToken,
) -> Result<(), BackendError> {
    if !listen.ip().is_loopback() {
        return Err(BackendError::NonLoopbackListener);
    }
    bootstrap_process_model_catalog().await?;
    let coordinator_authority = match coordinator_authority {
        Some(authority) => {
            let configured_scopes = authority
                .configured_project_scopes()
                .map_err(|_| BackendError::InvalidWorkspaceScopeBootstrap)?;
            if !configured_scopes.is_empty() {
                let now_ms = startup_timestamp_millis()?;
                runtime.seed_workspace_scopes_if_absent(&configured_scopes, now_ms)?;
            }
            Some(authority.with_scope_registry(runtime.operations_catalog()))
        }
        None => None,
    };
    let listener = TcpListener::bind(listen).await?;
    let address = listener.local_addr()?;
    let org_governance_ticker_enabled = !dag_run_options.without_org_governance_ticker;
    let mut process_runner_config = dag_run_options.process_runner_config;
    if process_runner_config.snapshot_output_dir().is_none() {
        process_runner_config = process_runner_config
            .with_snapshot_output_dir(Some(runtime.data_root().join("snapshot-outputs")));
    }
    let process_runner = LocalProcessRunner::new(process_runner_config);
    let realtime = Arc::new(RealtimeHub::new());
    let dag_run_dispatcher = attach_dag_run_snapshot_committed_hook(
        DagRunRuntimeDispatcher::from_runtime(runtime.as_ref(), process_runner.clone())
            .with_orchestration_backend_addr(address)
            .map_err(|_| BackendError::DagRunDispatcherBootstrap)?
            .with_optional_worker_bearer_file(dag_run_options.worker_bearer_file)
            .map_err(|_| BackendError::DagRunDispatcherBootstrap)?,
        Arc::clone(&realtime),
    );
    let destination_id = runtime.destination_id();
    let mut state = BackendState::new_shared(runtime, realtime);
    state.coordinator_authority = coordinator_authority;
    state.process_runner = process_runner;
    state.dag_run_dispatcher = Arc::new(dag_run_dispatcher);
    state.discussion_manager.warm_up().await;
    Box::pin(state.probe_and_reconcile_orphans_on_boot()).await;
    let runner_addr = state.process_runner.runner_addr();
    let authorizer = auth::BearerAuthorizer::new(token_client);
    let router = router(state.clone(), authorizer.clone());
    info!(
        %address,
        %destination_id,
        ?runner_addr,
        "heterarchy orchestration backend ready"
    );

    let catalog_poller_cancel = cancellation.child_token();
    let catalog_poller = spawn_catalog_poller(catalog_poller_cancel.clone());

    let leadership_ticker_cancel = cancellation.child_token();
    let leadership_ticker =
        spawn_leadership_ticker(state.clone(), leadership_ticker_cancel.clone());
    let org_governance_ticker_cancel = cancellation.child_token();
    let org_governance_ticker = org_governance_ticker_enabled.then(|| {
        org_governance_driver::spawn_org_governance_ticker(
            state.clone(),
            org_governance_ticker_cancel.clone(),
        )
    });

    let shutdown_state = state.clone();
    let shutdown_auth = authorizer.clone();
    let shutdown = async move {
        cancellation.cancelled_owned().await;
        // Driver turns stop before admission does: each either records
        // through an admitted job or is left DISPATCHED for the boot sweep.
        shutdown_state.org_governance.stop();
        shutdown_state.stop_admission();
        shutdown_auth.stop_admission();
    };
    let serve_result = axum::serve(connections::BoundedListener::new(listener), router)
        .with_graceful_shutdown(shutdown)
        .await;
    leadership_ticker_cancel.cancel();
    let _ = leadership_ticker.await;
    org_governance_ticker_cancel.cancel();
    if let Some(ticker) = org_governance_ticker {
        let _ = ticker.await;
    }
    state.org_governance.drain().await;
    catalog_poller_cancel.cancel();
    if let Some(poller) = catalog_poller {
        let _ = poller.await;
    }
    state.stop_admission();
    state.drain().await;
    authorizer.stop_admission();
    authorizer
        .drain()
        .await
        .map_err(|_| BackendError::AuthJobFailed)?;
    serve_result.map_err(BackendError::Serve)
}

fn spawn_catalog_poller(stop: CancellationToken) -> Option<tokio::task::JoinHandle<()>> {
    heterarchy_orchestration_runtime::dag_run_autonomous::model_catalog::process_model_catalog_is_file_backed()
        .then(|| {
            tokio::spawn(async move {
                let mut ticker = tokio::time::interval(std::time::Duration::from_secs(2));
                ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
                ticker.tick().await;
                loop {
                    tokio::select! {
                        biased;
                        () = stop.cancelled() => break,
                        _ = ticker.tick() => {
                            let _ = tokio::task::spawn_blocking(
                                heterarchy_orchestration_runtime::dag_run_autonomous::model_catalog::refresh_model_catalog_blocking,
                            )
                            .await;
                        }
                    }
                }
            })
        })
}

fn spawn_leadership_ticker(
    ticker_state: BackendState,
    stop: CancellationToken,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(std::time::Duration::from_secs(5));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticker.tick().await;
        let mut last_notified_revision: std::collections::BTreeMap<(Uuid, Uuid), u64> =
            std::collections::BTreeMap::new();
        loop {
            tokio::select! {
                biased;
                () = stop.cancelled() => break,
                _ = ticker.tick() => {
                    if ticker_state.runtime.ensure_broker_owner().await.is_err() {
                        continue;
                    }
                    if !ticker_state.orphan_boot_swept.load(Ordering::Acquire) {
                        ticker_state.reconcile_orphaned_executions_once().await;
                    }
                    let Ok(now_ms) = current_timestamp_millis() else {
                        continue;
                    };
                    let Ok(changed) = ticker_state
                        .run_catalog(move |runtime| runtime.advance_due_leadership_scopes(now_ms, 64))
                        .await
                    else {
                        continue;
                    };
                    for (scope, view) in changed {
                        let ws_uuid = scope.workspace_id().into_uuid();
                        let resource_id = scope
                            .team_id()
                            .or_else(|| scope.activity_id().map(forge_domain::ActivityId::into_uuid))
                            .unwrap_or(ws_uuid);
                        let Ok(revision) = u64::try_from(view.leadership_revision()) else {
                            continue;
                        };
                        let key = (ws_uuid, resource_id);
                        if last_notified_revision.get(&key).copied() == Some(revision) {
                            continue;
                        }
                        if last_notified_revision.len() >= 512 {
                            last_notified_revision.clear();
                        }
                        last_notified_revision.insert(key, revision);
                        ticker_state.publish_state_changed(
                            RealtimeEventKind::LeadershipChanged,
                            resource_id,
                            revision,
                            Some(ws_uuid),
                        );
                    }
                }
            }
        }
    })
}

fn router(mut state: BackendState, authorizer: auth::BearerAuthorizer) -> Router {
    state.token_client = Some(authorizer.token_client());
    // Only the `/internal` surface sits behind the bearer layer; `/health`
    // and `/ready` stay open for supervision. `route_layer` covers exactly
    // the routes registered on the protected router above it.
    let protected = Router::new()
        .merge(operations_import::routes())
        .route("/internal/v1/workspaces/{workspace_id}/teams", get(teams))
        .route(
            "/internal/v1/agent-requests/{request_id}",
            get(agent_request),
        )
        .route("/internal/v1/events", get(event_routes::global))
        .route(
            "/internal/v1/workspaces/{workspace_id}/events",
            get(event_routes::workspace),
        )
        .route(
            "/v1/workspaces/{workspace_id}/events",
            get(event_routes::workspace),
        )
        .route(
            "/internal/v1/agent-profiles",
            post(agent_profile_create).get(agent_profiles_list),
        )
        .route(
            "/internal/v1/agent-profiles/{profile_id}",
            get(agent_profile_get),
        )
        .merge(profile_config::routes())
        .merge(profile_sessions::routes())
        .merge(broker_config::routes())
        .merge(cli_config::routes())
        .merge(discussion_harness::routes())
        .merge(model_catalog_http::routes())
        .merge(discussion::routes(state.clone()))
        .merge(approval::routes())
        .merge(leadership::routes())
        .merge(provisioning::routes())
        .merge(teams::routes())
        .merge(organization::routes())
        .merge(organization_collab_http::routes())
        .merge(mission_evaluation::routes())
        .merge(mission_t2_checkpoint::routes())
        .merge(mission_evidence::routes())
        .merge(reviewer_qualification_rule::routes())
        .merge(reviewer_participation::routes())
        .merge(participation::routes())
        .merge(membership::routes())
        .merge(member_list::routes())
        .merge(departure::routes())
        .merge(coordination::routes())
        .merge(node_assignment_admission::routes())
        .merge(node_team::routes())
        .merge(node_chat::routes())
        .merge(handoff::routes())
        .merge(sessions::routes())
        .merge(work_credit::routes())
        .merge(workspace_chat::routes())
        .merge(forge_read_api::routes())
        .merge(autonomy_loop::routes())
        .merge(dag_run_http::routes())
        .merge(dag_run_convergence_http::routes())
        .route_layer(axum::middleware::from_fn_with_state(
            ingress_limits::RequestAdmission::new(),
            ingress_limits::middleware,
        ))
        .route_layer(axum::middleware::from_fn_with_state(
            authorizer,
            auth::require_bearer,
        ));
    Router::new()
        .route("/health", get(health))
        .route("/ready", get(ready))
        .merge(protected)
        .layer(axum::middleware::from_fn(correlation::middleware))
        .with_state(state)
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct HealthResponse {
    service: &'static str,
    status: &'static str,
}

async fn health() -> Json<HealthResponse> {
    Json(HealthResponse {
        service: "heterarchy-orchestration-backend",
        status: "alive",
    })
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct ReadinessResponse {
    service: &'static str,
    status: &'static str,
    readiness_scope: &'static str,
    forge_source: &'static str,
    coordinator_actor_proof: &'static str,
}

async fn ready(State(state): State<BackendState>) -> Result<Json<ReadinessResponse>, ApiError> {
    state.probe_readiness().await?;
    let authority = state.coordinator_authority.as_ref();
    Ok(Json(ReadinessResponse {
        service: "heterarchy-orchestration-backend",
        status: "ready",
        readiness_scope: "local_runtime",
        forge_source: if authority
            .and_then(CoordinatorAuthority::http_source)
            .is_some()
        {
            "configured_not_probed"
        } else {
            "unconfigured"
        },
        coordinator_actor_proof: if authority.is_some() {
            "supported_not_probed"
        } else {
            "unavailable"
        },
    }))
}

async fn approval_policy(
    State(state): State<BackendState>,
    AxumPath(workspace_id): AxumPath<String>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    headers: axum::http::HeaderMap,
) -> Result<Json<ApprovalPolicyResponse>, ApiError> {
    let session = crate::app_support::session_selector(&headers)?;
    let workspace_id = canonical_uuid(&workspace_id)?;
    let policy = state
        .run_workspace_query(workspace_id, session, principal, move |runtime| {
            runtime.approval_policy_summary(workspace_id)
        })
        .await?
        .ok_or(ApiError::NotFound)?;
    Ok(Json(policy.into()))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct TeamQuery {
    limit: Option<u32>,
}

async fn teams(
    State(state): State<BackendState>,
    AxumPath(workspace_id): AxumPath<String>,
    Query(query): Query<TeamQuery>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    headers: axum::http::HeaderMap,
) -> Result<Json<TeamPageResponse>, ApiError> {
    let session = crate::app_support::session_selector(&headers)?;
    let workspace_id = canonical_uuid(&workspace_id)?;
    let limit = query.limit.unwrap_or(DEFAULT_TEAM_LIMIT);
    let page = state
        .run_workspace_query(workspace_id, session, principal, move |runtime| {
            runtime.teams(workspace_id, limit)
        })
        .await?;
    Ok(Json(page.into()))
}

async fn agent_request(
    State(state): State<BackendState>,
    AxumPath(request_id): AxumPath<String>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    headers: axum::http::HeaderMap,
) -> Result<Json<AgentRequestResponse>, ApiError> {
    let request_id = canonical_uuid(&request_id)?;
    let workspace = crate::app_support::workspace_selector(&headers)?;
    let session = crate::app_support::session_selector(&headers)?;
    let request = state
        .run_resource_query(workspace, session, principal, move |runtime| {
            runtime
                .agent_request(request_id)?
                .map(|request| {
                    let scope = Uuid::parse_str(&request.workspace_id).map_err(|_| {
                        RuntimeError::persistence(
                            heterarchy_orchestration_operations::OperationsError::Corrupt(
                                "request Workspace identity",
                            ),
                        )
                    })?;
                    Ok((scope, request))
                })
                .transpose()
        })
        .await?
        .ok_or(ApiError::NotFound)?;
    Ok(Json(request.into()))
}

async fn agent_profile_create(
    State(state): State<BackendState>,
    Extension(principal): Extension<AuthenticatedPrincipal>,
    Json(request): Json<AgentProfileCreateRequest>,
) -> Result<(StatusCode, Json<AgentProfileCreateResponse>), ApiError> {
    let request_id = canonical_uuid(&request.request_id)?;
    let execution_preference = request
        .execution_preference
        .as_ref()
        .map(wire::ExecutionPreferenceWire::to_execution_preference)
        .transpose()
        .map_err(RuntimeError::from)
        .map_err(ApiError::Runtime)?;
    let created_at_ms = current_timestamp_millis()?;
    let job = state.profile_creation_job(
        AgentProfileCreateCommand {
            request_id,
            stable_name: request.stable_name,
            display_name: request.display_name,
            preferred_model: request.preferred_model,
            preferred_reasoning: request.preferred_reasoning,
            persona_skill_id: request.persona_skill_id,
            base_capabilities: request.base_capabilities,
            created_at_ms,
        },
        execution_preference,
    );
    let outcome = state.run_operator_mutation(principal, job).await?;
    let status = if outcome.created {
        StatusCode::CREATED
    } else {
        StatusCode::OK
    };
    Ok((status, Json(outcome.into())))
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
struct ProfileListQuery {
    limit: Option<u32>,
}

async fn agent_profiles_list(
    State(state): State<BackendState>,
    Query(query): Query<ProfileListQuery>,
) -> Result<Json<Vec<AgentProfileResponse>>, ApiError> {
    let limit = query.limit.unwrap_or(DEFAULT_PROFILE_LIST_LIMIT);
    let profiles = state
        .run_catalog(move |runtime| runtime.agent_profiles(limit))
        .await?;
    Ok(Json(
        profiles
            .iter()
            .map(|summary| crate::AgentProfileResponse::from(summary.clone()))
            .collect(),
    ))
}

const DEFAULT_PROFILE_LIST_LIMIT: u32 = 64;

async fn agent_profile_get(
    State(state): State<BackendState>,
    AxumPath(profile_id): AxumPath<String>,
) -> Result<Json<AgentProfileResponse>, ApiError> {
    let profile_id = canonical_uuid(&profile_id)?;
    let profile = state
        .run_catalog(move |runtime| runtime.agent_profile(profile_id))
        .await?
        .ok_or(ApiError::NotFound)?;
    Ok(Json(profile.into()))
}

fn canonical_uuid(value: &str) -> Result<Uuid, ApiError> {
    let parsed = Uuid::parse_str(value).map_err(|_| ApiError::InvalidIdentity)?;
    if parsed.is_nil() || parsed.to_string() != value {
        return Err(ApiError::InvalidIdentity);
    }
    Ok(parsed)
}

fn current_timestamp_millis() -> Result<i64, ApiError> {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| ApiError::Unavailable)?;
    i64::try_from(elapsed.as_millis()).map_err(|_| ApiError::Unavailable)
}

fn startup_timestamp_millis() -> Result<i64, BackendError> {
    let elapsed = SystemTime::now()
        .duration_since(UNIX_EPOCH)
        .map_err(|_| BackendError::StartupClock)?;
    i64::try_from(elapsed.as_millis()).map_err(|_| BackendError::StartupClock)
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct ApprovalPolicyResponse {
    workspace_id: Uuid,
    enabled: bool,
    revision: u64,
    auto_scope_count: usize,
    created_at_ms: i64,
    updated_at_ms: i64,
}

impl From<ApprovalPolicySummary> for ApprovalPolicyResponse {
    fn from(value: ApprovalPolicySummary) -> Self {
        Self {
            workspace_id: value.workspace_id,
            enabled: value.enabled,
            revision: value.revision,
            auto_scope_count: value.auto_scope_count,
            created_at_ms: value.created_at_ms,
            updated_at_ms: value.updated_at_ms,
        }
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct TeamResponse {
    team_id: Uuid,
    workspace_id: Uuid,
    name: String,
    purpose: String,
    state: &'static str,
    revision: u64,
    created_at_ms: i64,
    updated_at_ms: i64,
    formed_at_ms: Option<i64>,
}

impl From<TeamSummary> for TeamResponse {
    fn from(value: TeamSummary) -> Self {
        Self {
            team_id: value.team_id,
            workspace_id: value.workspace_id,
            name: value.name,
            purpose: value.purpose,
            state: value.state,
            revision: value.revision,
            created_at_ms: value.created_at_ms,
            updated_at_ms: value.updated_at_ms,
            formed_at_ms: value.formed_at_ms,
        }
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct TeamPageResponse {
    items: Vec<TeamResponse>,
    truncated: bool,
}

impl From<TeamPage> for TeamPageResponse {
    fn from(value: TeamPage) -> Self {
        Self {
            items: value.items.into_iter().map(TeamResponse::from).collect(),
            truncated: value.truncated,
        }
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct AgentRequestResponse {
    request_id: Uuid,
    workspace_id: String,
    activity_id: String,
    objective: String,
    capability: String,
    requested_count: u8,
    reason: String,
    state: &'static str,
    created_at_ms: i64,
    revision: u64,
}

impl From<AgentRequestSummary> for AgentRequestResponse {
    fn from(value: AgentRequestSummary) -> Self {
        Self {
            request_id: value.request_id,
            workspace_id: value.workspace_id,
            activity_id: value.activity_id,
            objective: value.objective,
            capability: value.capability,
            requested_count: value.requested_count,
            reason: value.reason,
            state: value.state,
            created_at_ms: value.created_at_ms,
            revision: value.revision,
        }
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct ErrorResponse {
    code: &'static str,
    message: &'static str,
    retryable: bool,
}

#[derive(Debug)]
enum ApiError {
    InvalidIdentity,
    NotFound,
    Capacity,
    Unavailable,
    CoordinatorUnavailable,
    WorkspaceScopeUnavailable,
    SourceBindingUnconfirmed,
    Runtime(RuntimeError),
}

impl IntoResponse for ApiError {
    fn into_response(self) -> Response {
        let (status, body) = match &self {
            Self::InvalidIdentity => (
                StatusCode::BAD_REQUEST,
                ErrorResponse {
                    code: "INVALID_IDENTITY",
                    message: "The supplied identity is invalid.",
                    retryable: false,
                },
            ),
            Self::NotFound => (
                StatusCode::NOT_FOUND,
                ErrorResponse {
                    code: "NOT_FOUND",
                    message: "The requested Orchestration resource was not found.",
                    retryable: false,
                },
            ),
            Self::Capacity => (
                StatusCode::SERVICE_UNAVAILABLE,
                ErrorResponse {
                    code: "ORCHESTRATION_CAPACITY",
                    message: "The Orchestration backend has reached its bounded work capacity.",
                    retryable: true,
                },
            ),
            Self::Unavailable => (
                StatusCode::SERVICE_UNAVAILABLE,
                ErrorResponse {
                    code: "ORCHESTRATION_UNAVAILABLE",
                    message: "The Orchestration runtime is temporarily unavailable.",
                    retryable: true,
                },
            ),
            Self::CoordinatorUnavailable => (
                StatusCode::SERVICE_UNAVAILABLE,
                ErrorResponse {
                    code: "COORDINATOR_AUTHORITY_UNAVAILABLE",
                    message: "The exact Forge Coordinator authority is unavailable; no AgentRequest was admitted.",
                    retryable: true,
                },
            ),
            Self::WorkspaceScopeUnavailable => (
                StatusCode::SERVICE_UNAVAILABLE,
                ErrorResponse {
                    code: "WORKSPACE_SCOPE_UNAVAILABLE",
                    message: "The exact Forge Workspace scope authority is unavailable.",
                    retryable: true,
                },
            ),
            Self::SourceBindingUnconfirmed => (
                StatusCode::SERVICE_UNAVAILABLE,
                ErrorResponse {
                    code: "COMMITTED_BUT_UNCONFIRMED",
                    message: "Read the exact registration and source receipt before resuming.",
                    retryable: false,
                },
            ),
            Self::Runtime(error) => runtime_error_response(error),
        };
        if status.is_server_error() {
            warn!(error = ?self, "orchestration backend request failed");
        }
        (status, Json(body)).into_response()
    }
}

#[derive(Debug, Error)]
pub enum BackendError {
    #[error("an owned authentication query failed to join")]
    AuthJobFailed,
    #[error("remote Orchestration listener is not enabled")]
    NonLoopbackListener,
    #[error("token authority paths discovery failed")]
    TokenPaths(#[source] heterarchy_orchestration_auth::TokenPathError),
    #[error("bearer token authority bootstrap failed")]
    TokenAuthority(#[source] McpTokenRuntimeError),
    #[error("admission issuer startup configuration is invalid")]
    InvalidAdmissionIssuer,
    #[error("Workspace scope bootstrap configuration is invalid")]
    InvalidWorkspaceScopeBootstrap,
    #[error("DAG-run runtime dispatcher bootstrap configuration is invalid")]
    DagRunDispatcherBootstrap,
    #[error("embedded Session Authority supervision failed: {0}")]
    SessionAuthority(#[from] session_process::SessionAuthorityProcessError),
    #[error("Orchestration startup clock is unavailable")]
    StartupClock,
    #[error("model catalog bootstrap failed: {0}")]
    ModelCatalog(
        #[from]
        heterarchy_orchestration_runtime::dag_run_autonomous::model_catalog::ModelCatalogError,
    ),
    #[error("model catalog bootstrap task failed to join")]
    ModelCatalogJobFailed,
    #[error("Orchestration runtime bootstrap failed")]
    Runtime(#[from] RuntimeError),
    #[error("Orchestration listener failed")]
    Io(#[from] std::io::Error),
    #[error("Orchestration server failed")]
    Serve(std::io::Error),
}

#[cfg(test)]
mod tests {
    use super::*;
    use catalog_execution::CATALOG_ADMISSION_CAPACITY;
    use forge_domain::{ForgeBackendId, OrchestrationIssuerId};
    use heterarchy_orchestration_auth::{
        McpTokenCatalog, McpTokenRuntime, McpTokenService, McpTokenWorker,
    };
    use heterarchy_orchestration_runtime::RuntimeError;
    use heterarchy_orchestration_sessions::test_postgres::TestPostgresSchema;

    fn test_token_runtime(
        database_url: &PostgresDatabaseUrl,
    ) -> Result<McpTokenRuntime, Box<dyn std::error::Error>> {
        let catalog = McpTokenCatalog::open(database_url)?;
        let (client, worker) = McpTokenWorker::start(McpTokenService::new([0x5a; 32], catalog))?;
        Ok(McpTokenRuntime::from_parts(client, worker))
    }

    async fn serve_once(
        root: &std::path::Path,
        database_url: &PostgresDatabaseUrl,
        issuer: AdmissionIssuerBootstrap,
        token_runtime: McpTokenRuntime,
    ) -> Result<(), BackendError> {
        let config = BackendConfig::new(
            std::net::SocketAddr::from(([127, 0, 0, 1], 0)),
            root.to_path_buf(),
            database_url.clone(),
        )?
        .with_admission_issuer(issuer)
        .with_token_authority(TokenAuthorityBootstrap::Runtime(token_runtime));
        let cancellation = CancellationToken::new();
        let server = tokio::spawn(serve(config, cancellation.clone()));
        tokio::task::yield_now().await;
        cancellation.cancel();
        server.await.map_err(|_| BackendError::AuthJobFailed)??;
        Ok(())
    }

    fn stored_issuer(
        root: &std::path::Path,
    ) -> Result<heterarchy_orchestration_operations::AdmissionIssuerConfig, RuntimeError> {
        let catalog = OrchestrationRuntime::open_existing_operations_read_only(root)?;
        catalog
            .admission_issuer_config()?
            .ok_or(RuntimeError::Conflict)
    }

    #[test]
    fn backend_config_defaults_to_no_admission_issuer_bootstrap()
    -> Result<(), Box<dyn std::error::Error>> {
        let database_url = PostgresDatabaseUrl::parse(
            "postgresql://heterarchy:heterarchy@127.0.0.1:5433/heterarchy_orchestration_test",
        )?;
        let config = BackendConfig::new(
            std::net::SocketAddr::from(([127, 0, 0, 1], 0)),
            std::env::temp_dir(),
            database_url,
        )?;
        assert!(config.admission_issuer().is_none());
        Ok(())
    }

    #[tokio::test]
    async fn configured_startup_replays_exact_binding_and_releases_owner()
    -> Result<(), Box<dyn std::error::Error>> {
        let root =
            std::env::temp_dir().join(format!("backend-admission-issuer-{}", Uuid::now_v7()));
        std::fs::create_dir_all(&root)?;
        let pg_schema = TestPostgresSchema::create()?;
        let database_url = PostgresDatabaseUrl::parse(pg_schema.database_url())?;
        let issuer = AdmissionIssuerBootstrap::new(
            OrchestrationIssuerId::from_uuid(Uuid::from_u128(0xA101)),
            ForgeBackendId::from_uuid(Uuid::from_u128(0xA102)),
            300_000,
        )?;

        let token = test_token_runtime(&database_url)?;
        serve_once(&root, &database_url, issuer, token).await?;
        let first = stored_issuer(&root)?;

        let token = test_token_runtime(&database_url)?;
        serve_once(&root, &database_url, issuer, token).await?;
        let replay = stored_issuer(&root)?;
        assert_eq!(replay, first);
        assert_eq!(replay.issuer(), issuer.issuer_id());
        assert_eq!(replay.backend_id(), issuer.backend_id());
        assert_eq!(replay.admission_ttl_ms(), issuer.admission_ttl_ms());

        let reopened = OrchestrationRuntime::open(&root, database_url.as_str())?;
        drop(reopened);
        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn conflicting_startup_fails_closed_and_releases_owner()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = std::env::temp_dir().join(format!(
            "backend-admission-issuer-conflict-{}",
            Uuid::now_v7()
        ));
        std::fs::create_dir_all(&root)?;
        let pg_schema = TestPostgresSchema::create()?;
        let database_url = PostgresDatabaseUrl::parse(pg_schema.database_url())?;
        let first = AdmissionIssuerBootstrap::new(
            OrchestrationIssuerId::from_uuid(Uuid::from_u128(0xA201)),
            ForgeBackendId::from_uuid(Uuid::from_u128(0xA202)),
            300_000,
        )?;
        let second = AdmissionIssuerBootstrap::new(
            OrchestrationIssuerId::from_uuid(Uuid::from_u128(0xA203)),
            ForgeBackendId::from_uuid(Uuid::from_u128(0xA204)),
            300_000,
        )?;

        let token = test_token_runtime(&database_url)?;
        serve_once(&root, &database_url, first, token).await?;
        let original = stored_issuer(&root)?;

        let token = test_token_runtime(&database_url)?;
        let result = serve_once(&root, &database_url, second, token).await;
        assert!(matches!(
            result,
            Err(BackendError::Runtime(RuntimeError::Conflict))
        ));
        assert_eq!(stored_issuer(&root)?, original);

        let reopened = OrchestrationRuntime::open(&root, database_url.as_str())?;
        drop(reopened);
        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn readiness_without_source_reports_local_runtime_only()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = std::env::temp_dir().join(format!("readiness-scope-{}", Uuid::now_v7()));
        std::fs::create_dir_all(&root)?;
        let pg_schema = TestPostgresSchema::create()?;
        let token_url = PostgresDatabaseUrl::parse(pg_schema.database_url())?;
        let mut token_runtime = test_token_runtime(&token_url)?;
        let runtime = OrchestrationRuntime::open(&root, pg_schema.database_url())?;
        let state = BackendState::new(runtime, Arc::new(RealtimeHub::new()))
            .with_token_client(token_runtime.client());
        let Json(response) = ready(State(state.clone()))
            .await
            .map_err(|error| format!("readiness probe failed: {error:?}"))?;
        assert_eq!(response.status, "ready");
        assert_eq!(response.readiness_scope, "local_runtime");
        assert_eq!(response.forge_source, "unconfigured");
        assert_eq!(response.coordinator_actor_proof, "unavailable");
        state.catalog_execution.stop_admission();
        state.catalog_execution.drain().await;
        token_runtime.shutdown()?;
        drop(state);
        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn owned_session_and_body_ids_cannot_substitute_for_coordinator_authority()
    -> Result<(), Box<dyn std::error::Error>> {
        use heterarchy_orchestration_runtime::provisioning::AgentRequestSubmit;
        let root = std::env::temp_dir().join(format!("coordinator-authority-{}", Uuid::now_v7()));
        std::fs::create_dir(&root)?;
        let pg_schema = TestPostgresSchema::create()?;
        let runtime = OrchestrationRuntime::open(&root, pg_schema.database_url())?;
        let principal = AuthenticatedPrincipal::DirectToken(
            forge_domain::DirectTokenId::from_uuid(Uuid::now_v7()),
        );
        let session = runtime
            .open_session(Uuid::now_v7(), principal, 1)?
            .session
            .session_id;
        let state = BackendState::new(runtime, Arc::new(RealtimeHub::new()));
        let request_id = Uuid::now_v7();
        let command = AgentRequestSubmit {
            workspace_id: Uuid::now_v7(),
            activity_id: Uuid::now_v7(),
            requester_agent_id: Uuid::now_v7(),
            requester_session_id: session,
            coordinator_revision: 1,
            request_id,
            objective: "forged coordinator".to_owned(),
            capability: "chat".to_owned(),
            count: 1,
            effect_scope: heterarchy_orchestration_operations::AgentRequestEffectScope::SourceWrite,
            independence: heterarchy_orchestration_operations::AgentRequestIndependence::None,
            reason: "an owned Session is not Coordinator authority".to_owned(),
            created_at_ms: 2,
        };
        let result = state
            .run_agent_request_mutation(None, command, principal, move |runtime, command| {
                runtime
                    .submit_agent_request(command)
                    .map_err(RuntimeError::from)
            })
            .await;
        assert!(matches!(result, Err(ApiError::CoordinatorUnavailable)));
        assert_eq!(state.runtime.agent_request(request_id)?, None);
        assert_eq!(state.runtime.agent_request_resolution(request_id)?, None);
        assert!(state.runtime.agent_profiles(64)?.is_empty());
        assert!(!root.join("broker-command-session.json").exists());
        state.stop_admission();
        state.drain().await;
        drop(state);
        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn scoped_query_without_forge_authority_never_runs_projection()
    -> Result<(), Box<dyn std::error::Error>> {
        let root =
            std::env::temp_dir().join(format!("leadership-scope-unavailable-{}", Uuid::now_v7()));
        std::fs::create_dir(&root)?;
        let pg_schema = TestPostgresSchema::create()?;
        let principal = AuthenticatedPrincipal::DirectToken(
            forge_domain::DirectTokenId::from_uuid(Uuid::now_v7()),
        );
        let runtime = OrchestrationRuntime::open(&root, pg_schema.database_url())?
            .with_operator_policy(
                heterarchy_orchestration_runtime::access::OperatorPolicy::new(vec![principal])?,
            );
        let state = BackendState::new(runtime, Arc::new(RealtimeHub::new()));
        let ran = Arc::new(std::sync::atomic::AtomicBool::new(false));
        let projection_ran = ran.clone();
        let result = state
            .run_workspace_reference_query(
                wire::leadership::WorkspaceQueryScope {
                    workspace_id: Uuid::now_v7(),
                    location_id: Uuid::now_v7(),
                    location_revision: 1,
                    workspace_revision: 1,
                    locator: "explicit source reference".to_owned(),
                },
                None,
                principal,
                move |_, _| {
                    projection_ran.store(true, std::sync::atomic::Ordering::SeqCst);
                    Ok(())
                },
            )
            .await;
        assert!(matches!(result, Err(ApiError::WorkspaceScopeUnavailable)));
        assert!(!ran.load(std::sync::atomic::Ordering::SeqCst));
        assert_eq!(state.realtime.snapshot().head_sequence, 0);
        state.stop_admission();
        state.drain().await;
        drop(state);
        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn owned_session_cannot_submit_approval_into_an_unjoined_workspace()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = std::env::temp_dir().join(format!("approval-scope-{}", Uuid::now_v7()));
        std::fs::create_dir(&root)?;
        let pg_schema = TestPostgresSchema::create()?;
        let runtime = OrchestrationRuntime::open(&root, pg_schema.database_url())?;
        let principal = AuthenticatedPrincipal::DirectToken(
            forge_domain::DirectTokenId::from_uuid(Uuid::now_v7()),
        );
        let session = runtime
            .open_session(Uuid::now_v7(), principal, 1)?
            .session
            .session_id;
        let state = BackendState::new(runtime, Arc::new(RealtimeHub::new()));
        let workspace = Uuid::now_v7();
        let command = heterarchy_orchestration_operations::SubmitApprovalCommand {
            request_id: forge_domain::ApprovalRequestId::from_uuid(Uuid::now_v7()),
            workspace_id: forge_domain::WorkspaceId::from_uuid(workspace),
            action: forge_domain::ExecutionActionClass::DirectStructured,
            request_digest: [4; 32],
            principal,
            session_id: session,
            requested_permissions: forge_domain::ExecutionPermissions::new(true, false, false),
            ttl_ms: 1000,
            now_ms: 2,
        };
        let result = state
            .run_workspace_session_mutation(workspace, session, principal, move |runtime| {
                runtime.submit_approval(command)
            })
            .await;
        assert!(matches!(
            result,
            Err(ApiError::Runtime(RuntimeError::Forbidden))
        ));
        assert!(
            state
                .runtime
                .approval_requests(heterarchy_orchestration_operations::ApprovalRequestQuery {
                    workspace_id: forge_domain::WorkspaceId::from_uuid(workspace),
                    state: None,
                    limit: 64
                })?
                .is_empty()
        );
        assert_eq!(state.realtime.snapshot().head_sequence, 0);
        assert!(!root.join("broker-command-session.json").exists());
        state.stop_admission();
        state.drain().await;
        drop(state);
        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    async fn catalog_control_admission_survives_ordinary_saturation()
    -> Result<(), Box<dyn std::error::Error>> {
        let execution = CatalogExecution::new();
        let release = CancellationToken::new();
        for _ in 0..CATALOG_ADMISSION_CAPACITY {
            let release = release.clone();
            let _observer = execution
                .spawn(CatalogLane::Ordinary, async move {
                    release.cancelled().await;
                    Ok(())
                })
                .map_err(|_| "ordinary capacity closed early")?;
        }
        let control = execution.spawn(CatalogLane::Control, async { Ok(()) });
        release.cancel();
        execution.stop_admission();
        execution.drain().await;
        let receiver = control.map_err(|_| "ordinary backlog rejected reserved control work")?;
        receiver.await?.map_err(|_| "control work failed")?;
        Ok(())
    }

    #[test]
    fn catalog_admission_rejects_work_above_the_bounded_capacity()
    -> Result<(), Box<dyn std::error::Error>> {
        let execution = CatalogExecution::new();
        let mut permits = Vec::with_capacity(CATALOG_ADMISSION_CAPACITY);
        for _ in 0..CATALOG_ADMISSION_CAPACITY {
            let Ok(permit) = execution.try_admit(CatalogLane::Ordinary) else {
                return Err("catalog admission closed before its configured capacity".into());
            };
            permits.push(permit);
        }

        assert!(matches!(
            execution.try_admit(CatalogLane::Ordinary),
            Err(ApiError::Capacity)
        ));
        drop(permits);
        Ok(())
    }

    #[tokio::test]
    async fn profile_creation_replay_does_not_publish_a_second_change()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = std::env::temp_dir().join(format!("profile-events-{}", Uuid::now_v7()));
        std::fs::create_dir(&root)?;
        let pg_schema = TestPostgresSchema::create()?;
        let state = BackendState::new(
            OrchestrationRuntime::open(&root, pg_schema.database_url())?,
            Arc::new(RealtimeHub::new()),
        );
        let nonce = Uuid::now_v7();
        let command = || AgentProfileCreateCommand {
            request_id: nonce,
            stable_name: "profile-event-replay".to_owned(),
            display_name: "Profile event".to_owned(),
            preferred_model: None,
            preferred_reasoning: None,
            persona_skill_id: None,
            base_capabilities: Vec::new(),
            created_at_ms: 1,
        };
        let created = state
            .run_catalog(state.profile_creation_job(command(), None))
            .await
            .map_err(|_| "create failed")?;
        let replayed = state
            .run_catalog(state.profile_creation_job(command(), None))
            .await
            .map_err(|_| "replay failed")?;
        assert!(created.created);
        assert!(!replayed.created);
        assert_eq!(created.profile.profile_id, replayed.profile.profile_id);
        assert_eq!(state.realtime.snapshot().head_sequence, 1);
        state.stop_admission();
        state.drain().await;
        drop(state);
        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn catalog_admission_rejects_new_work_after_shutdown_starts() {
        let execution = CatalogExecution::new();
        execution.stop_admission();

        assert!(matches!(
            execution.try_admit(CatalogLane::Ordinary),
            Err(ApiError::Unavailable)
        ));
        assert!(matches!(
            execution.try_admit(CatalogLane::Control),
            Err(ApiError::Unavailable)
        ));
    }

    #[tokio::test]
    async fn admitted_catalog_work_is_tracked_while_queued_and_drained_after_disconnect()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = std::env::temp_dir().join(format!("catalog-drain-{}", Uuid::now_v7()));
        std::fs::create_dir(&root)?;
        let pg_schema = TestPostgresSchema::create()?;
        let state = BackendState::new(
            OrchestrationRuntime::open(&root, pg_schema.database_url())?,
            Arc::new(RealtimeHub::new()),
        );
        let blocked = state
            .catalog_execution
            .execution_slot(CatalogLane::Ordinary)
            .await
            .map_err(|_| "slot closed")?;
        let caller_state = state.clone();
        let command = AgentProfileCreateCommand {
            request_id: Uuid::now_v7(),
            stable_name: "disconnected-profile".to_owned(),
            display_name: "Disconnected Profile".to_owned(),
            preferred_model: None,
            preferred_reasoning: None,
            persona_skill_id: None,
            base_capabilities: Vec::new(),
            created_at_ms: 1,
        };
        let caller = tokio::spawn(async move {
            caller_state
                .run_catalog(caller_state.profile_creation_job(command, None))
                .await
        });
        tokio::time::timeout(std::time::Duration::from_secs(2), async {
            while state.catalog_execution.admitted_slots.available_permits()
                == CATALOG_ADMISSION_CAPACITY
            {
                tokio::task::yield_now().await;
            }
        })
        .await?;
        assert_eq!(state.catalog_execution.tasks.len(), 1);
        caller.abort();
        assert!(caller.await.is_err());
        state.stop_admission();
        let drain_state = state.clone();
        let drain = tokio::spawn(async move { drain_state.drain().await });
        tokio::task::yield_now().await;
        assert!(!drain.is_finished());
        drop(blocked);
        tokio::time::timeout(std::time::Duration::from_secs(2), drain).await??;
        assert_eq!(state.runtime.agent_profiles(64)?.len(), 1);
        assert_eq!(
            state.realtime.snapshot().head_sequence,
            1,
            "a disconnected observer lost the committed Profile event"
        );
        assert!(state.catalog_execution.tasks.is_empty());
        drop(state);
        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    const AUTH_BOOTSTRAP_MODE_ENV: &str = "HETERARCHY_TEST_AUTH_BOOTSTRAP_MODE";
    const AUTH_BOOTSTRAP_DATA_ENV: &str = "HETERARCHY_TEST_AUTH_BOOTSTRAP_DATA";
    const AUTH_BOOTSTRAP_PEPPER_ENV: &str = "HETERARCHY_TEST_AUTH_BOOTSTRAP_PEPPER";
    const AUTH_BOOTSTRAP_DB_URL_ENV: &str = "HETERARCHY_TEST_AUTH_BOOTSTRAP_DB_URL";

    fn maybe_run_auth_bootstrap_child() -> Result<bool, Box<dyn std::error::Error>> {
        let (Some(mode), Some(data_dir), Some(db_url)) = (
            std::env::var_os(AUTH_BOOTSTRAP_MODE_ENV),
            std::env::var_os(AUTH_BOOTSTRAP_DATA_ENV),
            std::env::var_os(AUTH_BOOTSTRAP_DB_URL_ENV),
        ) else {
            return Ok(false);
        };
        let data_dir = std::path::PathBuf::from(data_dir);
        let explicit_pepper =
            std::env::var_os(AUTH_BOOTSTRAP_PEPPER_ENV).map(std::path::PathBuf::from);
        let database_url = PostgresDatabaseUrl::parse(db_url.to_string_lossy().as_ref())?;
        let bootstrap = if mode == "init" {
            TokenAuthorityBootstrap::AppGlobal(McpTokenBootstrapMode::InitializeAuthority)
        } else {
            TokenAuthorityBootstrap::AppGlobal(McpTokenBootstrapMode::ExistingAuthority)
        };
        let runtime = start_authorities(bootstrap, &data_dir, explicit_pepper, &database_url)?;
        drop(runtime);
        Ok(true)
    }

    fn assert_child_ok(label: &str, output: &std::process::Output) {
        assert!(
            output.status.success(),
            "{label} failed ({}): {}",
            output.status,
            String::from_utf8_lossy(&output.stderr),
        );
    }

    #[test]
    fn start_authorities_uses_explicit_env_and_data_dir_pepper_without_keychain()
    -> Result<(), Box<dyn std::error::Error>> {
        use std::os::unix::fs::{PermissionsExt, symlink};
        use std::process::Command;

        if maybe_run_auth_bootstrap_child()? {
            return Ok(());
        }

        let pg_schema = TestPostgresSchema::create()?;
        let root = std::env::temp_dir()
            .canonicalize()?
            .join(format!("backend-pepper-bootstrap-{}", Uuid::now_v7()));
        let home = root.join("home");
        let data_dir = root.join("data");
        let auth_dir = root.join("auth");
        let pepper_path = auth_dir.join(heterarchy_orchestration_auth::DEFAULT_PEPPER_FILE_NAME);
        std::fs::create_dir_all(&home)?;
        std::fs::create_dir_all(&data_dir)?;
        std::fs::create_dir_all(&auth_dir)?;
        std::fs::set_permissions(&data_dir, std::fs::Permissions::from_mode(0o700))?;
        std::fs::set_permissions(&auth_dir, std::fs::Permissions::from_mode(0o700))?;

        let exe = std::env::current_exe()?;
        let test_name =
            "tests::start_authorities_uses_explicit_env_and_data_dir_pepper_without_keychain";
        let run_child = |mode: &str,
                         env_pepper: Option<&std::path::Path>,
                         arg_pepper: Option<&std::path::Path>|
         -> std::io::Result<std::process::Output> {
            let mut command = Command::new(&exe);
            command
                .args(["--exact", test_name, "--nocapture"])
                .env("HOME", &home)
                .env_remove("XDG_DATA_HOME")
                .env(AUTH_BOOTSTRAP_MODE_ENV, mode)
                .env(AUTH_BOOTSTRAP_DATA_ENV, &data_dir)
                .env(AUTH_BOOTSTRAP_DB_URL_ENV, pg_schema.database_url());
            if let Some(path) = env_pepper {
                command.env(
                    heterarchy_orchestration_auth::TokenAuthorityPaths::PEPPER_FILE_ENV,
                    path,
                );
            } else {
                command.env_remove(
                    heterarchy_orchestration_auth::TokenAuthorityPaths::PEPPER_FILE_ENV,
                );
            }
            if let Some(path) = arg_pepper {
                command.env(AUTH_BOOTSTRAP_PEPPER_ENV, path);
            }
            command.output()
        };

        let init_output = run_child("init", Some(&pepper_path), None)?;
        assert_child_ok("env pepper init", &init_output);
        assert_eq!(std::fs::read(&pepper_path)?.len(), 32);

        let reopen_output = run_child("existing", None, Some(&pepper_path))?;
        assert_child_ok("explicit BackendConfig pepper reopen", &reopen_output);

        let data_pepper = data_dir.join(heterarchy_orchestration_auth::DEFAULT_PEPPER_FILE_NAME);
        std::fs::copy(&pepper_path, &data_pepper)?;
        std::fs::set_permissions(&data_pepper, std::fs::Permissions::from_mode(0o400))?;
        let data_dir_output = run_child("existing", None, None)?;
        assert_child_ok("data_dir 0400 pepper fallback", &data_dir_output);

        std::fs::set_permissions(&data_pepper, std::fs::Permissions::from_mode(0o600))?;
        std::fs::remove_file(&data_pepper)?;
        symlink(&pepper_path, &data_pepper)?;
        let symlink_output = run_child("existing", None, None)?;
        let symlink_stderr = String::from_utf8_lossy(&symlink_output.stderr);
        assert!(
            !symlink_output.status.success(),
            "symlinked data_dir pepper must fail closed instead of falling back"
        );
        assert!(
            symlink_stderr.contains("PepperRecoveryRequired"),
            "symlinked data_dir pepper must report PepperRecoveryRequired on stderr, got: {symlink_stderr}"
        );

        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    async fn raw_http_get(
        addr: std::net::SocketAddr,
        path: &str,
        bearer: Option<&str>,
    ) -> Result<(axum::http::StatusCode, serde_json::Value), Box<dyn std::error::Error>> {
        use tokio::io::{AsyncReadExt, AsyncWriteExt};
        let mut stream = tokio::net::TcpStream::connect(addr).await?;
        let auth_header = bearer
            .map(|token| format!("Authorization: Bearer {token}\r\n"))
            .unwrap_or_default();
        let request = format!(
            "GET {path} HTTP/1.1\r\nHost: {addr}\r\n{auth_header}Connection: close\r\n\r\n"
        );
        stream.write_all(request.as_bytes()).await?;
        let mut raw = String::new();
        stream.read_to_string(&mut raw).await?;
        let (head, body) = raw
            .split_once("\r\n\r\n")
            .ok_or("malformed HTTP response")?;
        let status_line = head.lines().next().ok_or("missing HTTP status line")?;
        let code = status_line
            .split_whitespace()
            .nth(1)
            .ok_or("missing HTTP status code")?
            .parse::<u16>()?;
        let status = axum::http::StatusCode::from_u16(code)?;
        let json: serde_json::Value = serde_json::from_str(body)?;
        Ok((status, json))
    }

    async fn assert_token_schema_drop_keeps_ready_503_until_restored(
        addr: std::net::SocketAddr,
        pg_schema: &TestPostgresSchema,
        token_url: &PostgresDatabaseUrl,
        token_client: &heterarchy_orchestration_auth::McpTokenClient,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let token_pid2 = token_client.backend_pid()?;
        pg_schema.exec_sql(
            "DROP TABLE mcp_tokens; DELETE FROM orchestration_schema_migrations WHERE component = 'auth_tokens'",
        )?;
        assert!(pg_schema.terminate_backend_pid(token_pid2)?);

        let (broken_1, _) = raw_http_get(addr, "/ready", None).await?;
        assert_eq!(broken_1, axum::http::StatusCode::SERVICE_UNAVAILABLE);
        let (broken_2, broken_json) = raw_http_get(addr, "/ready", None).await?;
        assert_eq!(broken_2, axum::http::StatusCode::SERVICE_UNAVAILABLE);
        assert_eq!(broken_json["code"], "ORCHESTRATION_UNAVAILABLE");
        assert_eq!(broken_json["retryable"], true);

        drop(McpTokenCatalog::open(token_url)?);
        let (restored_status, restored_json) = raw_http_get(addr, "/ready", None).await?;
        assert_eq!(restored_status, axum::http::StatusCode::OK);
        assert_eq!(restored_json["status"], "ready");
        Ok(())
    }

    #[tokio::test]
    async fn ready_endpoint_probes_token_and_runtime_catalogs_and_recovers_after_termination()
    -> Result<(), Box<dyn std::error::Error>> {
        use forge_domain::TimestampMillis;
        use heterarchy_orchestration_auth::{McpTokenIssueRequest, McpTokenLabel};

        let root = std::env::temp_dir().join(format!("ready-db-probe-{}", Uuid::now_v7()));
        std::fs::create_dir_all(&root)?;
        let pg_schema = TestPostgresSchema::create()?;
        let token_url = PostgresDatabaseUrl::parse(pg_schema.database_url())?;

        drop(McpTokenCatalog::open(&token_url)?);
        let existing_catalog = McpTokenCatalog::open_existing(&token_url)?
            .ok_or("expected existing mcp_tokens schema")?;
        let (token_client, mut token_worker) =
            McpTokenWorker::start(McpTokenService::new([0x5a; 32], existing_catalog))?;
        let issued = token_client.issue(McpTokenIssueRequest::new(
            McpTokenLabel::new("ready-probe-token".to_owned())?,
            TimestampMillis::new(1000)?,
        ))?;

        let runtime = OrchestrationRuntime::open(&root, pg_schema.database_url())?;
        let state = BackendState::new(runtime, Arc::new(RealtimeHub::new()));
        let authorizer = auth::BearerAuthorizer::new(token_client.clone());
        let app = router(state.clone(), authorizer.clone());

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let shutdown = CancellationToken::new();
        let stop = shutdown.clone();
        let server = tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(stop.cancelled_owned())
                .await
        });

        let (health_status, health_json) = raw_http_get(addr, "/health", None).await?;
        assert_eq!(health_status, axum::http::StatusCode::OK);
        assert_eq!(health_json["status"], "alive");

        let (ready_status, ready_json) = raw_http_get(addr, "/ready", None).await?;
        assert_eq!(ready_status, axum::http::StatusCode::OK);
        assert_eq!(ready_json["service"], "heterarchy-orchestration-backend");
        assert_eq!(ready_json["status"], "ready");
        assert_eq!(ready_json["readinessScope"], "local_runtime");

        let worker_cases = [
            ("token", token_client.backend_pid()?),
            ("operations", state.runtime.operations_backend_pid()?),
            ("sessions", state.runtime.sessions_backend_pid()?),
            ("profiles", state.runtime.profiles_backend_pid()?),
        ];
        for (worker_name, pid) in worker_cases {
            assert!(
                pg_schema.terminate_backend_pid(pid)?,
                "expected {worker_name} worker pid {pid} to terminate"
            );
            let (first_status, err_json) = raw_http_get(addr, "/ready", None).await?;
            assert_eq!(
                first_status,
                axum::http::StatusCode::SERVICE_UNAVAILABLE,
                "{worker_name}"
            );
            assert_eq!(
                err_json["code"], "ORCHESTRATION_UNAVAILABLE",
                "{worker_name}"
            );
            assert_eq!(err_json["retryable"], true, "{worker_name}");

            let (second_status, ok_json) = raw_http_get(addr, "/ready", None).await?;
            assert_eq!(second_status, axum::http::StatusCode::OK, "{worker_name}");
            assert_eq!(ok_json["status"], "ready", "{worker_name}");
        }
        let (profiles_status, _) = raw_http_get(
            addr,
            "/internal/v1/agent-profiles",
            Some(issued.reveal().as_str()),
        )
        .await?;
        assert_eq!(profiles_status, axum::http::StatusCode::OK);

        assert_token_schema_drop_keeps_ready_503_until_restored(
            addr,
            &pg_schema,
            &token_url,
            &token_client,
        )
        .await?;

        shutdown.cancel();
        let _ = server.await;
        state.stop_admission();
        state.drain().await;
        authorizer.stop_admission();
        let _ = authorizer.drain().await;
        token_worker.shutdown()?;
        std::fs::remove_dir_all(root)?;
        Ok(())
    }

    #[tokio::test]
    #[allow(clippy::too_many_lines)]
    async fn ready_timeout_leaves_zero_orphaned_control_permits_or_waiters()
    -> Result<(), Box<dyn std::error::Error>> {
        use forge_domain::{AuthenticatedPrincipal, DirectTokenId, TimestampMillis};
        use heterarchy_orchestration_auth::{McpTokenIssueRequest, McpTokenLabel};

        let root = std::env::temp_dir().join(format!("ready-slot-timeout-{}", Uuid::now_v7()));
        std::fs::create_dir_all(&root)?;
        let pg_schema = TestPostgresSchema::create()?;
        let token_url = PostgresDatabaseUrl::parse(pg_schema.database_url())?;

        let catalog = McpTokenCatalog::open(&token_url)?;
        let (token_client, mut token_worker) =
            McpTokenWorker::start(McpTokenService::new([0x5a; 32], catalog))?;
        let issued = token_client.issue(McpTokenIssueRequest::new(
            McpTokenLabel::new("ready-timeout-token".to_owned())?,
            TimestampMillis::new(1000)?,
        ))?;
        let principal = AuthenticatedPrincipal::DirectToken(DirectTokenId::from_uuid(
            issued.metadata().id().into_uuid(),
        ));

        let runtime = OrchestrationRuntime::open(&root, pg_schema.database_url())?;
        let state = BackendState::new(runtime, Arc::new(RealtimeHub::new()));
        let authorizer = auth::BearerAuthorizer::new(token_client);
        let app = router(state.clone(), authorizer.clone());

        let listener = tokio::net::TcpListener::bind("127.0.0.1:0").await?;
        let addr = listener.local_addr()?;
        let shutdown = CancellationToken::new();
        let stop = shutdown.clone();
        let server = tokio::spawn(async move {
            axum::serve(listener, app)
                .with_graceful_shutdown(stop.cancelled_owned())
                .await
        });

        // Occupy the single global catalog slot for > 2s while /ready probes run.
        let held_slot = state
            .catalog_execution
            .execution_slot(CatalogLane::Ordinary)
            .await
            .map_err(|_| "failed to occupy catalog slot")?;
        let started = tokio::time::Instant::now();
        let gated = async {
            tokio::try_join!(
                raw_http_get(addr, "/ready", None),
                raw_http_get(addr, "/ready", None),
                raw_http_get(addr, "/ready", None),
                raw_http_get(addr, "/ready", None),
            )
        };
        // Once every readiness permit is held by a probe queued on the slot, one more
        // /ready is refused at once instead of queueing behind them.
        let beyond_gate = async {
            tokio::time::timeout(std::time::Duration::from_secs(2), async {
                while state.readiness_probe_slots.available_permits() > 0 {
                    tokio::time::sleep(std::time::Duration::from_millis(5)).await;
                }
            })
            .await
            .map_err(|_| "readiness permits were never all held")?;
            let refused = raw_http_get(addr, "/ready", None).await?;
            let gate_still_full = state.readiness_probe_slots.available_permits() == 0;
            Ok::<_, Box<dyn std::error::Error>>((refused, gate_still_full))
        };
        let (gated, beyond_gate) = tokio::join!(gated, beyond_gate);
        let (r1, r2, r3, r4) = gated?;
        let (refused, gate_still_full) = beyond_gate?;
        assert!(
            gate_still_full,
            "probe beyond the gate must be refused while the gated probes still wait"
        );
        let elapsed = started.elapsed();
        assert!(
            elapsed >= std::time::Duration::from_millis(1800),
            "expected gated /ready calls to time out in ~2s, got {elapsed:?}"
        );
        for (idx, (status, body)) in [r1, r2, r3, r4, refused].into_iter().enumerate() {
            assert_eq!(
                status,
                axum::http::StatusCode::SERVICE_UNAVAILABLE,
                "probe {idx}"
            );
            assert_eq!(body["code"], "ORCHESTRATION_UNAVAILABLE", "probe {idx}");
        }
        assert_eq!(
            state.readiness_probe_slots.available_permits(),
            READINESS_PROBE_SLOTS,
            "timed-out /ready probes must return their readiness permits"
        );

        // Zero of the 4 Control admission permits may be held by timed-out /ready probes.
        let mut control_permits = Vec::with_capacity(4);
        for _ in 0..4 {
            control_permits.push(
                state
                    .catalog_execution
                    .try_admit(CatalogLane::Control)
                    .map_err(|err| format!("timed-out /ready leaked a Control permit: {err:?}"))?,
            );
        }
        drop(control_permits);

        drop(held_slot);

        // Immediately after releasing the slot, a Control-lane operation is accepted
        // right away (NOT ApiError::Capacity / ORCHESTRATION_CAPACITY), and /ready returns 200.
        let control_session = state
            .run_owned_in(
                CatalogLane::Control,
                state.catalog_job_in(CatalogLane::Control, move |runtime| {
                    runtime.open_session(Uuid::now_v7(), principal, 1000)
                }),
            )
            .await
            .map_err(|err| format!("control-lane operation failed after slot release: {err:?}"))?;
        assert!(control_session.created);

        let (ready_after_status, ready_after_json) = raw_http_get(addr, "/ready", None).await?;
        assert_eq!(ready_after_status, axum::http::StatusCode::OK);
        assert_eq!(ready_after_json["status"], "ready");

        shutdown.cancel();
        let _ = server.await;
        state.stop_admission();
        state.drain().await;
        authorizer.stop_admission();
        let _ = authorizer.drain().await;
        token_worker.shutdown()?;
        std::fs::remove_dir_all(root)?;
        Ok(())
    }
}
