//! Transport-neutral replacement of the Organization's Orchestrator: a thin
//! facade over the Operations owner, and one Organization-level driver
//! step. The turns the step returns are prepared, run and recorded by the
//! shared governance-turn executor (`succession`).

use forge_domain::TimestampMillis;
use heterarchy_orchestration_operations::OperationsError;
use heterarchy_orchestration_operations::organization::OrganizationId;
use heterarchy_orchestration_operations::organization::governance::{
    OpenOrchestratorRecallRequest, OrchestratorDecided, OrchestratorDecisionReceipt,
    OrchestratorMotionView, OrchestratorOpened, OrchestratorRecallReceipt, OrchestratorSeated,
    OrchestratorSelectionView, OrganizationOrchestratorGovernance, PendingTurn,
    ResolveOrchestratorDecisionRequest,
};
use uuid::Uuid;

use super::{OrganizationOutcome, split_organization_result};
use crate::{OrchestrationRuntime, RuntimeError};

/// One Organization-level driver step, with the runs of the DISPATCHED
/// turns it cancelled (a vote closed, a round decided, a phase ended), for
/// a best-effort runner cancel.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct OrchestratorDriverStepped {
    pub step: OrchestratorDriverStep,
    pub cancelled_runs: Vec<Uuid>,
}

/// What one Organization-level driver step did.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum OrchestratorDriverStep {
    /// The step opened, decided or seated something; at least one field is
    /// set.
    Advanced(OrchestratorAdvanced),
    /// These PENDING turns wait for a launch, first attempts first.
    Launch(Vec<PendingTurn>),
    /// Nothing was due.
    Idle,
}

/// What an advancing step did. One step may do several things at once: a
/// vote closed REPLACE opens round 1; a decided round seats its successor,
/// or opens the next round or an owner decision.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct OrchestratorAdvanced {
    pub opened: Option<OrchestratorOpened>,
    pub decided: Option<OrchestratorDecided>,
    pub seated: Option<OrchestratorSeated>,
}

fn clock(now: TimestampMillis) -> impl FnOnce() -> Result<TimestampMillis, OperationsError> {
    move || Ok(now)
}

impl OrchestrationRuntime {
    /// The Organization's Orchestrator governance from one consistent read.
    ///
    /// # Errors
    /// Infrastructure failures; an unknown Organization is the inner error.
    pub fn organization_orchestrator_governance(
        &self,
        organization_id: OrganizationId,
    ) -> OrganizationOutcome<OrganizationOrchestratorGovernance> {
        split_organization_result(
            self.catalog()?
                .organization_orchestrator_governance(organization_id),
        )
    }

    /// One Orchestrator vote of the Organization.
    ///
    /// # Errors
    /// Infrastructure failures; an unknown Organization or vote is the
    /// inner error.
    pub fn organization_orchestrator_motion(
        &self,
        organization_id: OrganizationId,
        motion_id: Uuid,
    ) -> OrganizationOutcome<OrchestratorMotionView> {
        split_organization_result(
            self.catalog()?
                .organization_orchestrator_motion(organization_id, motion_id),
        )
    }

    /// One selection round of the Organization.
    ///
    /// # Errors
    /// Infrastructure failures; an unknown Organization or round is the
    /// inner error.
    pub fn organization_orchestrator_selection(
        &self,
        organization_id: OrganizationId,
        selection_id: Uuid,
    ) -> OrganizationOutcome<OrchestratorSelectionView> {
        split_organization_result(
            self.catalog()?
                .organization_orchestrator_selection(organization_id, selection_id),
        )
    }

    /// Owner request: a vote of the team leaders on the Orchestrator, or
    /// the owner's review when fewer than two leaders count.
    ///
    /// # Errors
    /// Infrastructure failures; domain rejections are the inner error.
    pub fn open_orchestrator_recall(
        &self,
        request: &OpenOrchestratorRecallRequest,
        now: impl FnOnce() -> Result<TimestampMillis, OperationsError>,
    ) -> OrganizationOutcome<OrchestratorRecallReceipt> {
        split_organization_result(self.catalog()?.open_orchestrator_recall(request, now))
    }

    /// Owner request: answer the OPEN Orchestrator decision.
    ///
    /// # Errors
    /// Infrastructure failures; domain rejections are the inner error.
    pub fn resolve_orchestrator_decision(
        &self,
        request: &ResolveOrchestratorDecisionRequest,
        now: impl FnOnce() -> Result<TimestampMillis, OperationsError>,
    ) -> OrganizationOutcome<OrchestratorDecisionReceipt> {
        split_organization_result(self.catalog()?.resolve_orchestrator_decision(request, now))
    }

    /// One page of the Organizations the Orchestrator driver visits, after
    /// `after`.
    ///
    /// # Errors
    /// Infrastructure failures.
    pub fn orchestrator_driver_organizations(
        &self,
        after: Option<OrganizationId>,
        limit: u32,
    ) -> Result<Vec<OrganizationId>, RuntimeError> {
        Ok(self
            .catalog()?
            .orchestrator_driver_organizations(after, limit)?)
    }

    /// One Organization-level driver step, in the contract's order: close
    /// the vote due, else decide the round due, else supersede, settle the
    /// signals and open what is due; when that changed nothing, plan the
    /// OPEN vote's or round's turns and return the PENDING ones. Each part
    /// is its own transaction; no step creates or alters an act.
    ///
    /// # Errors
    /// Infrastructure failures; domain rejections are the inner error.
    pub fn orchestrator_driver_step(
        &self,
        organization_id: OrganizationId,
        now: TimestampMillis,
    ) -> OrganizationOutcome<OrchestratorDriverStepped> {
        let mut catalog = self.catalog()?;
        let step = (|| {
            let stepped = catalog.orchestrator_step(organization_id, clock(now))?;
            let mut cancelled_runs = stepped.cancelled_runs;
            if stepped.opened.is_some() || stepped.decided.is_some() || stepped.seated.is_some() {
                let advanced = OrchestratorAdvanced {
                    opened: stepped.opened,
                    decided: stepped.decided,
                    seated: stepped.seated,
                };
                return Ok(OrchestratorDriverStepped {
                    step: OrchestratorDriverStep::Advanced(advanced),
                    cancelled_runs,
                });
            }
            let plan = catalog.plan_orchestrator_turns(organization_id, clock(now))?;
            cancelled_runs.extend(plan.cancelled_runs);
            let step = if plan.pending.is_empty() {
                OrchestratorDriverStep::Idle
            } else {
                OrchestratorDriverStep::Launch(plan.pending)
            };
            Ok(OrchestratorDriverStepped {
                step,
                cancelled_runs,
            })
        })();
        split_organization_result(step)
    }
}
