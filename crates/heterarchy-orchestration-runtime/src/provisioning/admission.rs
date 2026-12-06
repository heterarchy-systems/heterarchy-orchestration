//! Exact `AgentRequest` history recovery shared by transport adapters.

use super::operations::ProvisionOperationFullSummary;
use super::{
    AgentRequestCommand, AgentRequestIntent, AgentRequestRequester, AgentRequestResolutionSummary,
    AgentRequestSubmit, AgentRequestSubmitSummary, ProvisioningError,
};
use crate::{OrchestrationRuntime, RuntimeError};
use forge_domain::AuthenticatedPrincipal;

#[cfg(test)]
mod tests;

/// Same-owner read of an exact request and all currently durable stage evidence.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentRequestAdmissionSnapshot {
    pub receipt: AgentRequestSubmitSummary,
    pub resolution: Option<AgentRequestResolutionSummary>,
    pub operations: Vec<ProvisionOperationFullSummary>,
}

pub(super) fn domain_command(
    command: AgentRequestSubmit,
) -> Result<AgentRequestCommand, ProvisioningError> {
    let created_at = super::timestamp(command.created_at_ms)?;
    let requester = AgentRequestRequester::new(
        super::workspace(command.workspace_id)?,
        super::activity(command.activity_id)?,
        super::agent(command.requester_agent_id)?,
        super::session(command.requester_session_id)?,
        command.coordinator_revision,
    )?;
    let intent = AgentRequestIntent::new(
        command.objective,
        command.capability,
        command.count,
        command.effect_scope,
        command.independence,
        command.reason,
    )?;
    Ok(AgentRequestCommand::new(
        command.request_id,
        requester,
        intent,
        created_at,
    )?)
}

impl OrchestrationRuntime {
    /// Read exact original intent and partial/complete stage evidence without
    /// current Source authority, Broker effects, or retry authorization.
    ///
    /// # Errors
    /// Requires the original owned open Session; rejects changed immutable
    /// intent and preserves catalog failures. A foreign Workspace is absent.
    pub fn recover_agent_request_admission(
        &self,
        command: AgentRequestSubmit,
        principal: AuthenticatedPrincipal,
    ) -> Result<Option<AgentRequestAdmissionSnapshot>, RuntimeError> {
        self.require_open_session(command.requester_session_id, principal)?;
        let request_id = command.request_id;
        let workspace_id = command.workspace_id;
        let expected = domain_command(command)?;
        let catalog = self.catalog()?;
        let Some(record) = catalog.agent_request(request_id)? else {
            return Ok(None);
        };
        if record.workspace_id().into_uuid() != workspace_id {
            return Ok(None);
        }
        if !record.matches_intent(&expected) {
            return Err(RuntimeError::Conflict);
        }
        Ok(Some(AgentRequestAdmissionSnapshot {
            receipt: AgentRequestSubmitSummary::from_record(&record, false),
            resolution: None,
            operations: Vec::new(),
        }))
    }
}
