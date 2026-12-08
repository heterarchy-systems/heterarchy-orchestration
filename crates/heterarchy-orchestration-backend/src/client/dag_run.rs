//! Bounded loopback HTTP client methods for `/v1/workspaces/{workspace_id}/dag-runs/*`
//! and `/internal/v1/workspaces/{workspace_id}/autonomy-outbox/sync`.

use std::time::Duration;

use hyper::Method;
use hyper::header::HeaderValue;
use uuid::Uuid;

use super::transport::ExchangeLimits;
use super::{
    ClientError, OrchestrationHttpClient, ReadbackTarget, canonical_identity, require_identity,
};
use crate::wire::dag_run::{
    AbortDagRunRequest, AddDagRunMemberRequest, ConvergeDagRunRequest, ConvergeDagRunResponse,
    CreateDagRunRequest, CreateDagRunResponse, CreateDagRunVerificationPanelRequest,
    DagRunDriverControlResponse, DagRunEventsPageResponse, DagRunInspectionResponse,
    DagRunListResponse, DagRunMemberWire, DagRunModelSwitchResponse, DagRunVerdictWire,
    DagRunVerificationPanelWire, DagRunWire, DispatchDagRunTurnRequest, DispatchDagRunTurnResponse,
    ForgeConvergeDagRunRequest, ForgeConvergeDagRunResponse, ForgeCreateDagRunRequest,
    ForgeCreateDagRunResponse, ForgeSettleDagRunRequest, ForgeSettleDagRunResponse,
    KillDagRunMemberRequest, KillDagRunMemberResponse, LaunchAutonomousDagRunRequest,
    LaunchAutonomousDagRunResponse, PauseAutonomousDagRunRequest, PostDagRunEventRequest,
    PostDagRunEventResponse, ReadDagRunEventsQuery, RecordDagRunVerdictRequest,
    ResumeAutonomousDagRunRequest, SettleDagRunRequest, SwitchDagRunMemberModelRequest,
    SyncAutonomyOutboxRequest, SyncAutonomyOutboxResponse,
};

/// Maximum JSON response body size accepted for DAG-run inspection and event pages (`256 KiB`).
pub(super) const MAX_DAG_RUN_RESPONSE_BYTES: usize = 256 * 1024;
const DISPATCH_TURN_MAX_TIMEOUT: Duration = Duration::from_secs(5);

#[must_use]
pub(super) fn is_dag_run_path(path: &str) -> bool {
    path.contains("/dag-runs") || path.ends_with("/autonomy-outbox/sync")
}

impl OrchestrationHttpClient {
    /// Create or idempotently replay a standalone DAG run.
    ///
    /// # Errors
    /// Returns validation, transport, rejection, or durable readback errors.
    pub async fn create_dag_run(
        &self,
        authorization: &HeaderValue,
        workspace_id: Uuid,
        request: &CreateDagRunRequest,
    ) -> Result<CreateDagRunResponse, ClientError> {
        require_identity(workspace_id)?;
        let request_id = canonical_identity(&request.request_id)?;
        let readback = ReadbackTarget::DagRunCreate {
            workspace_id,
            request_id,
        };
        let response: CreateDagRunResponse = self
            .call(
                authorization,
                Method::POST,
                format!("/v1/workspaces/{workspace_id}/dag-runs"),
                Some(request),
                Some(readback.clone()),
            )
            .await?;
        if response.run.workspace_id != workspace_id || response.run.dag_run_id.is_nil() {
            return Err(ClientError::UnknownOutcome { readback });
        }
        Ok(response)
    }

    /// Create or replay a Forge-backed DAG run using Forge's pinned baseline.
    ///
    /// # Errors
    /// Returns validation, transport, rejection, or durable readback errors.
    pub async fn create_dag_run_from_forge(
        &self,
        authorization: &HeaderValue,
        workspace_id: Uuid,
        request: &ForgeCreateDagRunRequest,
    ) -> Result<ForgeCreateDagRunResponse, ClientError> {
        require_identity(workspace_id)?;
        let request_id = canonical_identity(&request.request_id)?;
        let _ = canonical_identity(&request.forge_session_id)?;
        let _ = canonical_identity(&request.baseline_member_id)?;
        let readback = ReadbackTarget::DagRunCreate {
            workspace_id,
            request_id,
        };
        let response: ForgeCreateDagRunResponse = self
            .call(
                authorization,
                Method::POST,
                format!("/v1/workspaces/{workspace_id}/dag-runs/forge-create"),
                Some(request),
                Some(readback.clone()),
            )
            .await?;
        if response.run.workspace_id != workspace_id || response.run.dag_run_id.is_nil() {
            return Err(ClientError::UnknownOutcome { readback });
        }
        Ok(response)
    }

    /// Launch or replay a native autonomous or manual 3-Wave Graph DAG run.
    ///
    /// # Errors
    /// Returns validation, transport, rejection, or durable readback errors.
    pub async fn launch_autonomous_dag_run(
        &self,
        authorization: &HeaderValue,
        workspace_id: Uuid,
        request: &LaunchAutonomousDagRunRequest,
    ) -> Result<LaunchAutonomousDagRunResponse, ClientError> {
        require_identity(workspace_id)?;
        let request_id = canonical_identity(&request.request_id)?;
        let readback = ReadbackTarget::DagRunCreate {
            workspace_id,
            request_id,
        };
        let response: LaunchAutonomousDagRunResponse = self
            .call(
                authorization,
                Method::POST,
                format!("/v1/workspaces/{workspace_id}/dag-runs/launch"),
                Some(request),
                Some(readback.clone()),
            )
            .await?;
        if response.run.workspace_id != workspace_id || response.run.dag_run_id.is_nil() {
            return Err(ClientError::UnknownOutcome { readback });
        }
        Ok(response)
    }

    /// Cooperatively pause an active autonomous DAG-run driver.
    ///
    /// # Errors
    /// Returns validation, transport, rejection, or durable readback errors.
    pub async fn pause_autonomous_dag_run(
        &self,
        authorization: &HeaderValue,
        workspace_id: Uuid,
        dag_run_id: Uuid,
        request: &PauseAutonomousDagRunRequest,
    ) -> Result<DagRunDriverControlResponse, ClientError> {
        require_identity(workspace_id)?;
        require_identity(dag_run_id)?;
        let request_id = request
            .request_id
            .as_deref()
            .map(canonical_identity)
            .transpose()?;
        let readback = ReadbackTarget::DagRunMutation {
            workspace_id,
            dag_run_id,
            request_id,
        };
        let response: DagRunDriverControlResponse = self
            .call(
                authorization,
                Method::POST,
                format!("/v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}/pause"),
                Some(request),
                Some(readback.clone()),
            )
            .await?;
        if response.run.dag_run_id != dag_run_id || response.run.workspace_id != workspace_id {
            return Err(ClientError::UnknownOutcome { readback });
        }
        Ok(response)
    }

    /// Resume a paused or idle active DAG-run driver from durable state.
    ///
    /// # Errors
    /// Returns validation, transport, rejection, or durable readback errors.
    pub async fn resume_autonomous_dag_run(
        &self,
        authorization: &HeaderValue,
        workspace_id: Uuid,
        dag_run_id: Uuid,
        request: &ResumeAutonomousDagRunRequest,
    ) -> Result<DagRunDriverControlResponse, ClientError> {
        require_identity(workspace_id)?;
        require_identity(dag_run_id)?;
        let request_id = canonical_identity(&request.request_id)?;
        let readback = ReadbackTarget::DagRunMutation {
            workspace_id,
            dag_run_id,
            request_id: Some(request_id),
        };
        let response: DagRunDriverControlResponse = self
            .call(
                authorization,
                Method::POST,
                format!("/v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}/resume"),
                Some(request),
                Some(readback.clone()),
            )
            .await?;
        if response.run.dag_run_id != dag_run_id || response.run.workspace_id != workspace_id {
            return Err(ClientError::UnknownOutcome { readback });
        }
        Ok(response)
    }

    /// List DAG runs in a Workspace ordered newest-first.
    ///
    /// # Errors
    /// Returns validation, transport, rejection, or protocol errors.
    pub async fn list_dag_runs(
        &self,
        authorization: &HeaderValue,
        workspace_id: Uuid,
        limit: Option<usize>,
    ) -> Result<DagRunListResponse, ClientError> {
        require_identity(workspace_id)?;
        let path = match limit {
            Some(0) => return Err(ClientError::InvalidRequest),
            Some(lim) => format!("/v1/workspaces/{workspace_id}/dag-runs?limit={lim}"),
            None => format!("/v1/workspaces/{workspace_id}/dag-runs"),
        };
        let response: DagRunListResponse = self
            .call::<_, ()>(authorization, Method::GET, path, None, None)
            .await?;
        if response
            .runs
            .iter()
            .any(|run| run.workspace_id != workspace_id || run.dag_run_id.is_nil())
        {
            return Err(ClientError::Protocol);
        }
        Ok(response)
    }

    /// Fetch the full inspection snapshot of one DAG run.
    ///
    /// # Errors
    /// Returns validation, transport, rejection, or protocol errors.
    pub async fn get_dag_run_inspection(
        &self,
        authorization: &HeaderValue,
        workspace_id: Uuid,
        dag_run_id: Uuid,
    ) -> Result<DagRunInspectionResponse, ClientError> {
        require_identity(workspace_id)?;
        require_identity(dag_run_id)?;
        let response: DagRunInspectionResponse = self
            .call::<_, ()>(
                authorization,
                Method::GET,
                format!("/v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}"),
                None,
                None,
            )
            .await?;
        if response.run.workspace_id != workspace_id || response.run.dag_run_id != dag_run_id {
            return Err(ClientError::Protocol);
        }
        Ok(response)
    }

    /// Admit or replay a member onto a DAG-run roster.
    ///
    /// # Errors
    /// Returns validation, transport, rejection, or durable readback errors.
    pub async fn add_dag_run_member(
        &self,
        authorization: &HeaderValue,
        workspace_id: Uuid,
        dag_run_id: Uuid,
        request: &AddDagRunMemberRequest,
    ) -> Result<DagRunMemberWire, ClientError> {
        require_identity(workspace_id)?;
        require_identity(dag_run_id)?;
        let member_id = canonical_identity(&request.member_id)?;
        let readback = ReadbackTarget::DagRunMemberMutation {
            workspace_id,
            dag_run_id,
            member_id,
        };
        let response: DagRunMemberWire = self
            .call(
                authorization,
                Method::POST,
                format!("/v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}/members"),
                Some(request),
                Some(readback.clone()),
            )
            .await?;
        if response.member_id != member_id
            || response.dag_run_id != dag_run_id
            || response.workspace_id != workspace_id
        {
            return Err(ClientError::UnknownOutcome { readback });
        }
        Ok(response)
    }

    /// Terminate a DAG-run member and any transitive child helpers.
    ///
    /// # Errors
    /// Returns validation, transport, rejection, or durable readback errors.
    pub async fn kill_dag_run_member(
        &self,
        authorization: &HeaderValue,
        workspace_id: Uuid,
        dag_run_id: Uuid,
        member_id: Uuid,
    ) -> Result<KillDagRunMemberResponse, ClientError> {
        require_identity(workspace_id)?;
        require_identity(dag_run_id)?;
        require_identity(member_id)?;
        let readback = ReadbackTarget::DagRunMemberMutation {
            workspace_id,
            dag_run_id,
            member_id,
        };
        let response: KillDagRunMemberResponse = self
            .call(
                authorization,
                Method::POST,
                format!(
                    "/v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}/members/{member_id}/kill"
                ),
                Some(&KillDagRunMemberRequest {}),
                Some(readback.clone()),
            )
            .await?;
        if response
            .killed_members
            .iter()
            .any(|m| m.dag_run_id != dag_run_id || m.workspace_id != workspace_id)
        {
            return Err(ClientError::UnknownOutcome { readback });
        }
        Ok(response)
    }

    /// Dispatch and supervise one single-flight turn for a `WakeQueued` DAG-run member.
    ///
    /// # Errors
    /// Returns validation, transport, rejection, or durable readback errors.
    pub async fn dispatch_dag_run_member_turn(
        &self,
        authorization: &HeaderValue,
        workspace_id: Uuid,
        dag_run_id: Uuid,
        member_id: Uuid,
        request: &DispatchDagRunTurnRequest,
    ) -> Result<DispatchDagRunTurnResponse, ClientError> {
        require_identity(workspace_id)?;
        require_identity(dag_run_id)?;
        require_identity(member_id)?;
        let _ = canonical_identity(&request.snapshot_request_id)?;
        let _ = canonical_identity(&request.snapshot_id)?;
        let readback = ReadbackTarget::DagRunMemberMutation {
            workspace_id,
            dag_run_id,
            member_id,
        };
        let response: DispatchDagRunTurnResponse = self
            .call_with_custom_timeout(
                authorization,
                Method::POST,
                format!(
                    "/v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}/members/{member_id}/turns/dispatch"
                ),
                Some(request),
                Some(readback.clone()),
                ExchangeLimits {
                    max_response_bytes: MAX_DAG_RUN_RESPONSE_BYTES,
                    timeout: self.transport.timeout().max(DISPATCH_TURN_MAX_TIMEOUT),
                },
            )
            .await?;
        if response.claimed_batch.dag_run_id != dag_run_id
            || response.claimed_batch.member.member_id != member_id
        {
            return Err(ClientError::UnknownOutcome { readback });
        }
        Ok(response)
    }

    /// Switch a `SuspendedQuota` DAG-run member's model/profile and requeue it.
    ///
    /// # Errors
    /// Returns validation, transport, rejection, or durable readback errors.
    pub async fn switch_dag_run_member_model(
        &self,
        authorization: &HeaderValue,
        workspace_id: Uuid,
        dag_run_id: Uuid,
        member_id: Uuid,
        request: &SwitchDagRunMemberModelRequest,
    ) -> Result<DagRunModelSwitchResponse, ClientError> {
        require_identity(workspace_id)?;
        require_identity(dag_run_id)?;
        require_identity(member_id)?;
        let readback = ReadbackTarget::DagRunMemberMutation {
            workspace_id,
            dag_run_id,
            member_id,
        };
        let response: DagRunModelSwitchResponse = self
            .call(
                authorization,
                Method::POST,
                format!(
                    "/v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}/members/{member_id}/model-switch"
                ),
                Some(request),
                Some(readback.clone()),
            )
            .await?;
        if response.member.member_id != member_id || response.member.dag_run_id != dag_run_id {
            return Err(ClientError::UnknownOutcome { readback });
        }
        Ok(response)
    }

    /// Post a structured event to `ops_dag_run_events` for `dag_run_id`.
    ///
    /// # Errors
    /// Returns validation, transport, rejection, or durable readback errors.
    pub async fn post_dag_run_event(
        &self,
        authorization: &HeaderValue,
        workspace_id: Uuid,
        dag_run_id: Uuid,
        request: &PostDagRunEventRequest,
    ) -> Result<PostDagRunEventResponse, ClientError> {
        require_identity(workspace_id)?;
        require_identity(dag_run_id)?;
        let event_id = canonical_identity(&request.event_id)?;
        let readback = ReadbackTarget::DagRunEvent {
            workspace_id,
            dag_run_id,
            event_id,
        };
        let response: PostDagRunEventResponse = self
            .call(
                authorization,
                Method::POST,
                format!("/v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}/events"),
                Some(request),
                Some(readback.clone()),
            )
            .await?;
        if response.event.event_id != event_id
            || response.event.dag_run_id != dag_run_id
            || response.event.workspace_id != workspace_id
        {
            return Err(ClientError::UnknownOutcome { readback });
        }
        Ok(response)
    }

    /// Read structured DAG-run events incrementally after `query.after_seq`.
    ///
    /// # Errors
    /// Returns validation, transport, rejection, or protocol errors.
    pub async fn read_dag_run_events(
        &self,
        authorization: &HeaderValue,
        workspace_id: Uuid,
        dag_run_id: Uuid,
        query: &ReadDagRunEventsQuery,
    ) -> Result<DagRunEventsPageResponse, ClientError> {
        require_identity(workspace_id)?;
        require_identity(dag_run_id)?;
        if query.limit == Some(0) {
            return Err(ClientError::InvalidRequest);
        }
        let mut params = Vec::new();
        if let Some(after_seq) = query.after_seq {
            params.push(format!("afterSeq={after_seq}"));
        }
        if let Some(limit) = query.limit {
            params.push(format!("limit={limit}"));
        }
        let base = format!("/v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}/events");
        let path = if params.is_empty() {
            base
        } else {
            format!("{base}?{}", params.join("&"))
        };
        let response: DagRunEventsPageResponse = self
            .call::<_, ()>(authorization, Method::GET, path, None, None)
            .await?;
        if response
            .events
            .iter()
            .any(|ev| ev.dag_run_id != dag_run_id || ev.workspace_id != workspace_id)
        {
            return Err(ClientError::Protocol);
        }
        Ok(response)
    }

    /// Create or replay a lineage-separated DAG-run verification panel.
    ///
    /// # Errors
    /// Returns validation, transport, rejection, or durable readback errors.
    pub async fn create_dag_run_verification_panel(
        &self,
        authorization: &HeaderValue,
        workspace_id: Uuid,
        dag_run_id: Uuid,
        request: &CreateDagRunVerificationPanelRequest,
    ) -> Result<DagRunVerificationPanelWire, ClientError> {
        require_identity(workspace_id)?;
        require_identity(dag_run_id)?;
        let request_id = canonical_identity(&request.request_id)?;
        let readback = ReadbackTarget::DagRunVerificationPanel {
            workspace_id,
            dag_run_id,
            request_id,
        };
        let response: DagRunVerificationPanelWire = self
            .call(
                authorization,
                Method::POST,
                format!("/v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}/panels"),
                Some(request),
                Some(readback.clone()),
            )
            .await?;
        if response.dag_run_id != dag_run_id || response.workspace_id != workspace_id {
            return Err(ClientError::UnknownOutcome { readback });
        }
        Ok(response)
    }

    /// Record or replay an immutable diff-digest-bound DAG-run verifier verdict.
    ///
    /// # Errors
    /// Returns validation, transport, rejection, or durable readback errors.
    pub async fn record_dag_run_verdict(
        &self,
        authorization: &HeaderValue,
        workspace_id: Uuid,
        dag_run_id: Uuid,
        request: &RecordDagRunVerdictRequest,
    ) -> Result<DagRunVerdictWire, ClientError> {
        require_identity(workspace_id)?;
        require_identity(dag_run_id)?;
        let request_id = canonical_identity(&request.request_id)?;
        let readback = ReadbackTarget::DagRunVerdict {
            workspace_id,
            dag_run_id,
            request_id,
        };
        let response: DagRunVerdictWire = self
            .call(
                authorization,
                Method::POST,
                format!("/v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}/verdicts"),
                Some(request),
                Some(readback.clone()),
            )
            .await?;
        if response.dag_run_id != dag_run_id || response.request_id != request_id {
            return Err(ClientError::UnknownOutcome { readback });
        }
        Ok(response)
    }

    /// Converge a DAG run to `CandidateReady` or `Settled`.
    ///
    /// # Errors
    /// Returns validation, transport, rejection, or durable readback errors.
    pub async fn converge_dag_run(
        &self,
        authorization: &HeaderValue,
        workspace_id: Uuid,
        dag_run_id: Uuid,
        request: &ConvergeDagRunRequest,
    ) -> Result<ConvergeDagRunResponse, ClientError> {
        require_identity(workspace_id)?;
        require_identity(dag_run_id)?;
        let request_id = canonical_identity(&request.request_id)?;
        let readback = ReadbackTarget::DagRunMutation {
            workspace_id,
            dag_run_id,
            request_id: Some(request_id),
        };
        let response: ConvergeDagRunResponse = self
            .call(
                authorization,
                Method::POST,
                format!("/v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}/converge"),
                Some(request),
                Some(readback.clone()),
            )
            .await?;
        if response.run.dag_run_id != dag_run_id || response.run.workspace_id != workspace_id {
            return Err(ClientError::UnknownOutcome { readback });
        }
        Ok(response)
    }

    /// Settle a `CandidateReady` DAG run after quorum verification.
    ///
    /// # Errors
    /// Returns validation, transport, rejection, or durable readback errors.
    pub async fn settle_dag_run(
        &self,
        authorization: &HeaderValue,
        workspace_id: Uuid,
        dag_run_id: Uuid,
        request: &SettleDagRunRequest,
    ) -> Result<ConvergeDagRunResponse, ClientError> {
        require_identity(workspace_id)?;
        require_identity(dag_run_id)?;
        let request_id = canonical_identity(&request.request_id)?;
        let readback = ReadbackTarget::DagRunMutation {
            workspace_id,
            dag_run_id,
            request_id: Some(request_id),
        };
        let response: ConvergeDagRunResponse = self
            .call(
                authorization,
                Method::POST,
                format!("/v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}/settle"),
                Some(request),
                Some(readback.clone()),
            )
            .await?;
        if response.run.dag_run_id != dag_run_id || response.run.workspace_id != workspace_id {
            return Err(ClientError::UnknownOutcome { readback });
        }
        Ok(response)
    }

    /// Abort an active or candidate DAG run.
    ///
    /// # Errors
    /// Returns validation, transport, rejection, or durable readback errors.
    pub async fn abort_dag_run(
        &self,
        authorization: &HeaderValue,
        workspace_id: Uuid,
        dag_run_id: Uuid,
    ) -> Result<DagRunWire, ClientError> {
        require_identity(workspace_id)?;
        require_identity(dag_run_id)?;
        let readback = ReadbackTarget::DagRunMutation {
            workspace_id,
            dag_run_id,
            request_id: None,
        };
        let response: DagRunWire = self
            .call(
                authorization,
                Method::POST,
                format!("/v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}/abort"),
                Some(&AbortDagRunRequest {}),
                Some(readback.clone()),
            )
            .await?;
        if response.dag_run_id != dag_run_id || response.workspace_id != workspace_id {
            return Err(ClientError::UnknownOutcome { readback });
        }
        Ok(response)
    }

    /// Converge captured DAG-run candidates on Forge via 3-way merge.
    ///
    /// # Errors
    /// Returns validation, transport, rejection, or durable readback errors.
    pub async fn forge_converge_dag_run(
        &self,
        authorization: &HeaderValue,
        workspace_id: Uuid,
        dag_run_id: Uuid,
        request: &ForgeConvergeDagRunRequest,
    ) -> Result<ForgeConvergeDagRunResponse, ClientError> {
        require_identity(workspace_id)?;
        require_identity(dag_run_id)?;
        let request_id = canonical_identity(&request.request_id)?;
        let _ = canonical_identity(&request.session_id)?;
        let readback = ReadbackTarget::DagRunMutation {
            workspace_id,
            dag_run_id,
            request_id: Some(request_id),
        };
        let response: ForgeConvergeDagRunResponse = self
            .call(
                authorization,
                Method::POST,
                format!("/v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}/forge-converge"),
                Some(request),
                Some(readback.clone()),
            )
            .await?;
        if response.run.dag_run_id != dag_run_id || response.run.workspace_id != workspace_id {
            return Err(ClientError::UnknownOutcome { readback });
        }
        Ok(response)
    }

    /// Atomically settle a `CandidateReady` DAG run across Forge and Orchestration.
    ///
    /// # Errors
    /// Returns validation, transport, rejection, or durable readback errors.
    pub async fn forge_settle_dag_run(
        &self,
        authorization: &HeaderValue,
        workspace_id: Uuid,
        dag_run_id: Uuid,
        request: &ForgeSettleDagRunRequest,
    ) -> Result<ForgeSettleDagRunResponse, ClientError> {
        require_identity(workspace_id)?;
        require_identity(dag_run_id)?;
        let request_id = canonical_identity(&request.request_id)?;
        let _ = canonical_identity(&request.session_id)?;
        let _ = canonical_identity(&request.coordinator_agent_id)?;
        let readback = ReadbackTarget::DagRunMutation {
            workspace_id,
            dag_run_id,
            request_id: Some(request_id),
        };
        let response: ForgeSettleDagRunResponse = self
            .call(
                authorization,
                Method::POST,
                format!("/v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}/forge-settle"),
                Some(request),
                Some(readback.clone()),
            )
            .await?;
        if response.run.dag_run_id != dag_run_id || response.run.workspace_id != workspace_id {
            return Err(ClientError::UnknownOutcome { readback });
        }
        Ok(response)
    }

    /// Pull and reconcile one bounded autonomy outbox page (`DAG_SETTLED_KIND = 5` &
    /// `DAG_RUN_SETTLED_KIND = 6`) from Forge.
    ///
    /// # Errors
    /// Returns validation, transport, rejection, or protocol errors.
    pub async fn sync_autonomy_outbox(
        &self,
        authorization: &HeaderValue,
        workspace_id: Uuid,
        request: &SyncAutonomyOutboxRequest,
    ) -> Result<SyncAutonomyOutboxResponse, ClientError> {
        require_identity(workspace_id)?;
        let _ = canonical_identity(&request.migration_id)?;
        if request.limit == Some(0) {
            return Err(ClientError::InvalidRequest);
        }
        self.call(
            authorization,
            Method::POST,
            format!("/internal/v1/workspaces/{workspace_id}/autonomy-outbox/sync"),
            Some(request),
            None,
        )
        .await
    }
}

#[cfg(test)]
mod tests {
    use super::is_dag_run_path;

    #[test]
    fn recognizes_dag_run_and_autonomy_outbox_paths() {
        assert!(is_dag_run_path(
            "/v1/workspaces/0196ed00-0000-7000-8000-000000000001/dag-runs"
        ));
        assert!(is_dag_run_path(
            "/v1/workspaces/0196ed00-0000-7000-8000-000000000001/dag-runs/launch"
        ));
        assert!(is_dag_run_path(
            "/internal/v1/workspaces/0196ed00-0000-7000-8000-000000000001/autonomy-outbox/sync"
        ));
        assert!(!is_dag_run_path("/internal/v1/agent-profiles"));
    }
}
