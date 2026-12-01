//! Workspace-scoped, revisioned model-policy HTTP contracts.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

use heterarchy_orchestration_operations::ReplaceWorkspaceModelPolicyCommand;

/// Replace a Workspace model-exclusion set under an explicit revision fence.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ReplaceWorkspaceModelPolicyRequest {
    pub request_id: Uuid,
    pub expected_revision: u64,
    pub excluded_models: Vec<String>,
}

impl ReplaceWorkspaceModelPolicyRequest {
    #[must_use]
    pub fn into_command(self, workspace_id: Uuid) -> ReplaceWorkspaceModelPolicyCommand {
        ReplaceWorkspaceModelPolicyCommand {
            request_id: self.request_id,
            workspace_id: forge_domain::WorkspaceId::from_uuid(workspace_id),
            expected_revision: self.expected_revision,
            excluded_models: self.excluded_models,
        }
    }
}

/// Readback of the committed Workspace model policy or an exact replay receipt.
#[derive(Debug, Clone, PartialEq, Eq, Deserialize, Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkspaceModelPolicyResponse {
    pub workspace_id: Uuid,
    pub revision: u64,
    pub excluded_models: Vec<String>,
    pub replayed: bool,
}
