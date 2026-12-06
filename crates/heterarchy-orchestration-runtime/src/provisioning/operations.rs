//! Scoped readback for retired provision operations.
//!
//! Provider provision operations and uncertainty retirement tables have been
//! removed; this surface validates selectors and returns absent readback.

use forge_domain::AuthenticatedPrincipal;
use uuid::Uuid;

use crate::{OrchestrationRuntime, RuntimeError};

/// Immutable evidence that recovery stopped while a provider effect truth
/// remained unknown.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProvisionOperationUncertaintyRetirementSummary {
    pub retirement_id: Uuid,
    pub operation_id: Uuid,
    pub workspace_id: Uuid,
    pub requester_session_id: Uuid,
    pub expected_unknown_revision: u64,
    pub retired_revision: u64,
    pub recovery_version: u8,
    pub retired_at_ms: i64,
    pub actor_principal: AuthenticatedPrincipal,
    pub intent_digest: [u8; 32],
}

/// Full transport-neutral projection of one durable provision operation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProvisionOperationFullSummary {
    pub operation_id: Uuid,
    pub request_id: Uuid,
    pub slot_ordinal: u8,
    pub effect_kind: &'static str,
    pub provider_family: &'static str,
    pub profile_id: Option<Uuid>,
    pub runtime_session_id: Option<Uuid>,
    pub state: &'static str,
    pub provider_conversation_id: Option<String>,
    pub reported_failure_code: Option<&'static str>,
    pub prepared_at_ms: i64,
    pub updated_at_ms: i64,
    pub revision: u64,
    pub uncertainty_retirement: Option<ProvisionOperationUncertaintyRetirementSummary>,
}

impl OrchestrationRuntime {
    /// Read one operation when scoped to the requested Workspace. Provider
    /// provision operations are retired and no longer stored.
    ///
    /// # Errors
    /// Rejects nil Workspace or operation identities.
    pub fn provision_operation(
        &self,
        workspace_id: Uuid,
        operation_id: Uuid,
    ) -> Result<Option<ProvisionOperationFullSummary>, RuntimeError> {
        validate_identity(workspace_id)?;
        validate_identity(operation_id)?;
        Ok(None)
    }
}

fn validate_identity(value: Uuid) -> Result<(), RuntimeError> {
    if value.is_nil() {
        Err(RuntimeError::InvalidInput)
    } else {
        Ok(())
    }
}
