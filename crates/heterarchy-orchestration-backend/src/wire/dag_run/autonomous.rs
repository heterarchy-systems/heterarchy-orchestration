//! Wire DTOs for native autonomous DAG-run launch, pause, and resume endpoints.

use heterarchy_orchestration_operations::ExecutionPermissions;
use heterarchy_orchestration_runtime::dag_run_dispatcher::TurnContextPack;
use serde::{Deserialize, Deserializer, Serialize};

use crate::wire::WorkspaceQueryScope;
use crate::wire::autonomy_loop::ExecutionPermissionsWire;
use crate::{ApiError, RuntimeError};

use super::{ConvergenceLoopSpecWire, DagRunMemberWire, DagRunWire};

fn deserialize_null_default<'de, D, T>(deserializer: D) -> Result<T, D::Error>
where
    T: Default + Deserialize<'de>,
    D: Deserializer<'de>,
{
    Ok(Option::<T>::deserialize(deserializer)?.unwrap_or_default())
}

/// Optional explicit agent slot specification supplied on `POST .../dag-runs/launch`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LaunchDagRunAgentSlotWire {
    pub role: String,
    pub provider: String,
    pub model_id: String,
    pub effect: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub objective: Option<String>,
    #[serde(
        default,
        rename = "personaSkillId",
        skip_serializing_if = "Option::is_none"
    )]
    pub persona_skill_id: Option<String>,
    #[serde(default)]
    pub allow_subagents: bool,
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub write_files: Vec<String>,
}

/// Optional workspace-scoped R2 MCP server specification forwarded on
/// `POST /v1/workspaces/{workspace_id}/dag-runs/launch`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LaunchDagRunMcpServerWire {
    pub server_id: String,
    pub transport: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub command: Option<String>,
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub args: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub url: Option<String>,
    pub access_class: String,
}

/// Request payload for `POST /v1/workspaces/{workspace_id}/dag-runs/launch`.
#[derive(Debug, Clone, PartialEq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LaunchAutonomousDagRunRequest {
    pub request_id: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub title: Option<String>,
    pub prompt: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_style: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub execution_plan: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub staffing_policy: Option<String>,
    pub count: u32,
    pub coordinator_provider: String,
    pub coordinator_model_id: String,
    pub coordinator_effect: String,
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub agent_slots: Vec<LaunchDagRunAgentSlotWire>,
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub excluded_models: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval_mode: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permissions: Option<ExecutionPermissionsWire>,
    pub default_worktree_path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub scope: Option<WorkspaceQueryScope>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forge_session_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub participant_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub team_id: Option<String>,
    /// Native Organization of `teamId`; requires `teamId`.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub organization_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub start_from_wave_index: Option<u32>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub prior_wave_context: Option<String>,
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub reused_roster_names: Vec<String>,
    /// Run-level acceptance criteria; an empty array is the same as omitting the field.
    /// Each criterion must be observable with a focused command (scoped to the changed
    /// crates/files, never a blind workspace-wide test run) or by direct inspection of a concrete
    /// artifact; Verifiers report any other criterion as `unobserved`, which holds the run.
    /// A replay of the same `requestId` must carry the same criteria set, or it is rejected with
    /// `409`.
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub acceptance_criteria: Vec<LaunchAcceptanceCriterionWire>,
    /// Ask one Verifier to record the pre-existing state of criterion checks before Workers run.
    /// `None` (omitted or `null`) lets the Coordinator decide through `baseline` in its
    /// `dag-recruit` block, whether the criteria came from this request or from the Coordinator;
    /// a run without a Coordinator recruitment turn (Manual roster) treats `None` as `false`.
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "Option::is_none"
    )]
    pub capture_baseline: Option<bool>,
    /// Optional task-lane routing identifier (`deep_architecture`, `visual_ui`,
    /// `quick_fix`, `security_audit`, `research_synthesis`). Omitted when unset
    /// for full backward compatibility with legacy 3-role launch requests.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub task_lane: Option<String>,
    /// Optional `G4` bounded convergence loop specification (`Worker <-> Reviewer -> Verifier`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub convergence_loop: Option<ConvergenceLoopSpecWire>,
    /// Optional `G3` bounded turn-start context pack (`CodeGraph <= 12KB`, `Alexandria <= 16KB`).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub turn_context_pack: Option<TurnContextPack>,
    /// Optional workspace-scoped R2 MCP servers mounted per turn according to role and
    /// workspace-write policy.
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub mcp_servers: Vec<LaunchDagRunMcpServerWire>,
}

/// One requested run-level acceptance criterion.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LaunchAcceptanceCriterionWire {
    pub id: String,
    pub text: String,
}

/// Immediate response returned by `POST /v1/workspaces/{workspace_id}/dag-runs/launch`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct LaunchAutonomousDagRunResponse {
    pub run: DagRunWire,
    pub members: Vec<DagRunMemberWire>,
    pub driver_status: String,
    pub replayed: bool,
}

/// Request payload for `POST /v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}/pause`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct PauseAutonomousDagRunRequest {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub request_id: Option<String>,
}

/// Request payload for `POST /v1/workspaces/{workspace_id}/dag-runs/{dag_run_id}/resume`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ResumeAutonomousDagRunRequest {
    pub request_id: String,
    pub default_worktree_path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub approval_mode: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub permissions: Option<ExecutionPermissionsWire>,
    #[serde(
        default,
        deserialize_with = "deserialize_null_default",
        skip_serializing_if = "Vec::is_empty"
    )]
    pub excluded_models: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub forge_session_id: Option<String>,
}

/// Response returned by `POST .../pause` and `POST .../resume`.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagRunDriverControlResponse {
    pub run: DagRunWire,
    pub members: Vec<DagRunMemberWire>,
    pub driver_status: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal_disposition: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub terminal_summary: Option<String>,
}

/// Resolve effective [`ExecutionPermissions`] from optional explicit `permissions` and/or
/// `approval_mode` (accepting both wire kebab-case and composer snake-case modes).
///
/// # Errors
/// Rejects unrecognized `approval_mode` tokens.
pub(crate) fn resolve_launch_permissions(
    approval_mode: Option<&str>,
    explicit_permissions: Option<&ExecutionPermissionsWire>,
) -> Result<ExecutionPermissions, ApiError> {
    let from_mode = match approval_mode.map(str::trim) {
        None => None,
        Some("read-only" | "ask_for_approval") => {
            Some(ExecutionPermissions::new(false, false, false))
        }
        Some("workspace-write" | "approve_for_me") => {
            Some(ExecutionPermissions::new(true, true, false))
        }
        Some("full-access" | "full_access") => Some(ExecutionPermissions::new(true, true, true)),
        Some(_) => return Err(ApiError::Runtime(RuntimeError::InvalidInput)),
    };
    if let Some(explicit) = explicit_permissions {
        return Ok(ExecutionPermissions::new(
            explicit.allow_workspace_write,
            explicit.allow_local_shell,
            explicit.allow_network,
        ));
    }
    Ok(from_mode.unwrap_or_else(|| ExecutionPermissions::new(true, true, false)))
}
