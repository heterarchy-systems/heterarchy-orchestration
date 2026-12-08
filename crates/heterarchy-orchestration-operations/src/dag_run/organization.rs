//! Durable Organization Team binding for DAG runs and idempotent settlement
//! `WorkCredit` ledger awards.

use std::collections::{BTreeMap, BTreeSet};

use forge_domain::{WorkCreditBudget, WorkspaceId};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::catalog::commit_read;
use crate::pg_db::{OptionalExtension, Transaction, TransactionBehavior, params};
use crate::{OperationsCatalog, OperationsError, wire};

use super::sql::{
    EXISTS_REGISTERED_WORKSPACE_PARTICIPANT_SQL, INSERT_DAG_RUN_ORGANIZATION_BINDING_SQL,
    INSERT_DAG_RUN_WORK_CREDIT_ENTRY_SQL, SELECT_DAG_RUN_ORGANIZATION_BINDING_SQL,
    SELECT_DAG_RUN_SETTLED_CREDIT_MEMBERS_SQL, SELECT_DAG_RUN_STATE_SQL,
    SELECT_DAG_RUN_TEAM_BINDINGS_FOR_WORKSPACE_SQL, SELECT_TEAM_EXISTS_IN_WORKSPACE_SQL,
};
use super::types::DagRunRoleKind;

/// Domain-separated `UUIDv5` namespace for deterministic `DagRun` settlement `WorkCredit` IDs.
const DAG_RUN_WORK_CREDIT_NAMESPACE: Uuid =
    Uuid::from_u128(0x7c3e_9b41_5a20_4d8f_9e13_6b24_a8c5_0f17);
const DAG_RUN_WORK_CREDIT_DIGEST_DOMAIN: &[u8] =
    b"heterarchy.orchestration.dag-run-work-credit.v1\0";

/// Command to durably bind a `DagRun` to an Organization Team and confirmed Leader.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct BindDagRunOrganizationCommand {
    pub dag_run_id: Uuid,
    pub workspace_id: WorkspaceId,
    pub team_id: Uuid,
    pub leader_participant_id: Uuid,
    pub leadership_revision: i64,
    pub bound_at_ms: i64,
}

/// Durable readback of a `DagRun` Organization Team binding.
#[must_use]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DagRunOrganizationBindingRecord {
    dag_run_id: Uuid,
    workspace_id: WorkspaceId,
    team_id: Uuid,
    leader_participant_id: Uuid,
    leadership_revision: i64,
    bound_at_ms: i64,
}

impl DagRunOrganizationBindingRecord {
    #[must_use]
    pub const fn dag_run_id(self) -> Uuid {
        self.dag_run_id
    }

    #[must_use]
    pub const fn workspace_id(self) -> WorkspaceId {
        self.workspace_id
    }

    #[must_use]
    pub const fn team_id(self) -> Uuid {
        self.team_id
    }

    #[must_use]
    pub const fn leader_participant_id(self) -> Uuid {
        self.leader_participant_id
    }

    #[must_use]
    pub const fn leadership_revision(self) -> i64 {
        self.leadership_revision
    }

    #[must_use]
    pub const fn bound_at_ms(self) -> i64 {
        self.bound_at_ms
    }
}

/// Summary returned after idempotently awarding `WorkCredit` for a settled `DagRun`.
#[must_use]
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DagRunWorkCreditAwardOutcome {
    pub inserted_count: usize,
    pub total_credits_awarded: i64,
}

impl OperationsCatalog {
    /// Durably record an Organization Team binding for a `DagRun`.
    ///
    /// Replays identically when the exact same `(dag_run_id, workspace_id, team_id,
    /// leader_participant_id, leadership_revision)` is already recorded; conflicts
    /// fail closed.
    ///
    /// # Errors
    /// Rejects nil identities, non-positive revisions, missing runs/teams, conflicting
    /// bindings, or storage failures.
    pub fn bind_dag_run_organization(
        &mut self,
        command: &BindDagRunOrganizationCommand,
    ) -> Result<DagRunOrganizationBindingRecord, OperationsError> {
        validate_bind_command(command)?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let run_exists: bool = tx
            .query_row(
                SELECT_DAG_RUN_STATE_SQL,
                params![
                    command.workspace_id.into_uuid().as_bytes(),
                    command.dag_run_id.as_bytes()
                ],
                |_| Ok(true),
            )
            .optional()?
            .unwrap_or(false);
        if !run_exists {
            return Err(OperationsError::Conflict(
                "dag_run organization binding run",
            ));
        }
        let team_exists: bool = tx.query_row(
            SELECT_TEAM_EXISTS_IN_WORKSPACE_SQL,
            params![
                command.workspace_id.into_uuid().as_bytes(),
                command.team_id.as_bytes()
            ],
            |row| row.get(0),
        )?;
        if !team_exists {
            return Err(OperationsError::Conflict(
                "dag_run organization binding team",
            ));
        }

        if let Some(existing) = load_binding_in_tx(&tx, command.workspace_id, command.dag_run_id)? {
            if existing.team_id == command.team_id
                && existing.leader_participant_id == command.leader_participant_id
                && existing.leadership_revision == command.leadership_revision
            {
                commit_read(tx, self.destination)?;
                return Ok(existing);
            }
            return Err(OperationsError::Conflict(
                "dag_run organization binding mismatch",
            ));
        }
        let organization_staffed: bool = tx.query_row(
            crate::organization::EXISTS_ORGANIZATION_STAFFING_SQL,
            params![command.dag_run_id.as_bytes()],
            |row| row.get(0),
        )?;
        if organization_staffed {
            return Err(OperationsError::Conflict(
                "dag_run already has an organization staffing binding",
            ));
        }

        tx.execute(
            INSERT_DAG_RUN_ORGANIZATION_BINDING_SQL,
            params![
                command.dag_run_id.as_bytes(),
                command.workspace_id.into_uuid().as_bytes(),
                command.team_id.as_bytes(),
                command.leader_participant_id.as_bytes(),
                command.leadership_revision,
                command.bound_at_ms,
            ],
        )?;
        let stored = load_binding_in_tx(&tx, command.workspace_id, command.dag_run_id)?.ok_or(
            OperationsError::Corrupt("dag_run organization binding insert"),
        )?;
        tx.commit()
            .map_err(|source| OperationsError::CatalogCommitUnconfirmed {
                destination_id: self.destination,
                source,
            })?;
        Ok(stored)
    }

    /// Look up the Organization Team binding for a single `DagRun`, if any.
    ///
    /// # Errors
    /// Rejects nil identities or storage/decoding errors.
    pub fn get_dag_run_organization_binding(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
    ) -> Result<Option<DagRunOrganizationBindingRecord>, OperationsError> {
        if workspace_id.into_uuid().is_nil() || dag_run_id.is_nil() {
            return Err(OperationsError::Bounds(
                "dag_run organization binding lookup",
            ));
        }
        let tx = self.connection.unchecked_transaction()?;
        let found = load_binding_in_tx(&tx, workspace_id, dag_run_id)?;
        commit_read(tx, self.destination)?;
        Ok(found)
    }

    /// Bulk-lookup `dag_run_id -> team_id` bindings for a set of DAG runs in `workspace_id`.
    ///
    /// # Errors
    /// Rejects nil workspace identity or storage/decoding errors.
    pub fn list_dag_run_team_bindings(
        &self,
        workspace_id: WorkspaceId,
        dag_run_ids: &[Uuid],
    ) -> Result<BTreeMap<Uuid, Uuid>, OperationsError> {
        if workspace_id.into_uuid().is_nil() {
            return Err(OperationsError::Bounds("dag_run team bindings workspace"));
        }
        if dag_run_ids.is_empty() {
            return Ok(BTreeMap::new());
        }
        let filter: BTreeSet<Uuid> = dag_run_ids.iter().copied().collect();
        let tx = self.connection.unchecked_transaction()?;
        let mut stmt = tx.prepare(SELECT_DAG_RUN_TEAM_BINDINGS_FOR_WORKSPACE_SQL)?;
        let rows = stmt
            .query_map(params![workspace_id.into_uuid().as_bytes()], |row| {
                Ok((row.get::<_, Vec<u8>>(0)?, row.get::<_, Vec<u8>>(1)?))
            })?
            .collect::<Result<Vec<_>, _>>()?;
        drop(stmt);
        let mut out = BTreeMap::new();
        for (raw_run_id, raw_team_id) in rows {
            let run_id = Uuid::from_bytes(wire::id(raw_run_id)?);
            if filter.contains(&run_id) {
                let team_id = Uuid::from_bytes(wire::id(raw_team_id)?);
                out.insert(run_id, team_id);
            }
        }
        commit_read(tx, self.destination)?;
        Ok(out)
    }

    /// Idempotently award durable `ops_work_credit_entries` rows for participating
    /// verified members of a `SETTLED` `DagRun` whose `participant_id` is registered
    /// in `ops_workspace_participation_mappings` or `ops_logical_members`.
    ///
    /// - `Worker` / `Helper`: `WorkCreditBudget::Three` (`3`)
    /// - `Coordinator` / `Verifier`: `WorkCreditBudget::One` (`1`)
    ///
    /// # Errors
    /// Rejects nil identities, negative timestamps, missing or non-settled runs, or
    /// storage failures.
    pub fn award_dag_run_settlement_work_credits(
        &mut self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
        awarded_at_ms: i64,
    ) -> Result<DagRunWorkCreditAwardOutcome, OperationsError> {
        if workspace_id.into_uuid().is_nil() || dag_run_id.is_nil() || awarded_at_ms < 0 {
            return Err(OperationsError::Bounds("dag_run settlement work credit"));
        }
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let state: Option<String> = tx
            .query_row(
                SELECT_DAG_RUN_STATE_SQL,
                params![workspace_id.into_uuid().as_bytes(), dag_run_id.as_bytes()],
                |row| row.get(0),
            )
            .optional()?;
        if state.as_deref() != Some("SETTLED") {
            return Err(OperationsError::Conflict("dag_run must be SETTLED"));
        }

        let members = load_credit_eligible_members(&tx, workspace_id, dag_run_id)?;
        let mut inserted_count = 0_usize;
        let mut total_credits_awarded = 0_i64;
        for (member_id, role_kind, participant_id) in members {
            let Some(budget) = credit_budget_for_role(role_kind) else {
                continue;
            };
            if !is_registered_workspace_participant(&tx, workspace_id, participant_id)? {
                continue;
            }
            let budget_value = budget.value();
            let inserted = insert_dag_run_work_credit_row(
                &tx,
                workspace_id,
                dag_run_id,
                member_id,
                participant_id,
                budget,
                awarded_at_ms,
            )?;
            if inserted {
                inserted_count = inserted_count.saturating_add(1);
                total_credits_awarded = total_credits_awarded.saturating_add(budget_value);
            }
        }
        tx.commit()
            .map_err(|source| OperationsError::CatalogCommitUnconfirmed {
                destination_id: self.destination,
                source,
            })?;
        Ok(DagRunWorkCreditAwardOutcome {
            inserted_count,
            total_credits_awarded,
        })
    }
}

fn validate_bind_command(command: &BindDagRunOrganizationCommand) -> Result<(), OperationsError> {
    if command.dag_run_id.is_nil()
        || command.workspace_id.into_uuid().is_nil()
        || command.team_id.is_nil()
        || command.leader_participant_id.is_nil()
        || command.leadership_revision < 1
        || command.bound_at_ms < 0
    {
        return Err(OperationsError::Bounds("dag_run organization binding"));
    }
    Ok(())
}

fn load_binding_in_tx(
    tx: &Transaction<'_>,
    workspace_id: WorkspaceId,
    dag_run_id: Uuid,
) -> Result<Option<DagRunOrganizationBindingRecord>, OperationsError> {
    let raw = tx
        .query_row(
            SELECT_DAG_RUN_ORGANIZATION_BINDING_SQL,
            params![workspace_id.into_uuid().as_bytes(), dag_run_id.as_bytes()],
            |row| {
                Ok((
                    row.get::<_, Vec<u8>>(0)?,
                    row.get::<_, Vec<u8>>(1)?,
                    row.get::<_, Vec<u8>>(2)?,
                    row.get::<_, Vec<u8>>(3)?,
                    row.get::<_, i64>(4)?,
                    row.get::<_, i64>(5)?,
                ))
            },
        )
        .optional()?;
    let Some((raw_run, raw_ws, raw_team, raw_leader, leadership_revision, bound_at_ms)) = raw
    else {
        return Ok(None);
    };
    if leadership_revision < 1 || bound_at_ms < 0 {
        return Err(OperationsError::Corrupt("dag_run organization binding row"));
    }
    Ok(Some(DagRunOrganizationBindingRecord {
        dag_run_id: Uuid::from_bytes(wire::id(raw_run)?),
        workspace_id: WorkspaceId::from_uuid(Uuid::from_bytes(wire::id(raw_ws)?)),
        team_id: Uuid::from_bytes(wire::id(raw_team)?),
        leader_participant_id: Uuid::from_bytes(wire::id(raw_leader)?),
        leadership_revision,
        bound_at_ms,
    }))
}

fn load_credit_eligible_members(
    tx: &Transaction<'_>,
    workspace_id: WorkspaceId,
    dag_run_id: Uuid,
) -> Result<Vec<(Uuid, DagRunRoleKind, Uuid)>, OperationsError> {
    let mut stmt = tx.prepare(SELECT_DAG_RUN_SETTLED_CREDIT_MEMBERS_SQL)?;
    let rows = stmt
        .query_map(
            params![workspace_id.into_uuid().as_bytes(), dag_run_id.as_bytes()],
            |row| {
                Ok((
                    row.get::<_, Vec<u8>>(0)?,
                    row.get::<_, String>(1)?,
                    row.get::<_, Vec<u8>>(2)?,
                ))
            },
        )?
        .collect::<Result<Vec<_>, _>>()?;
    let mut members = Vec::with_capacity(rows.len());
    for (raw_member, raw_role, raw_participant) in rows {
        let member_id = Uuid::from_bytes(wire::id(raw_member)?);
        let role_kind = DagRunRoleKind::parse(&raw_role)?;
        let participant_id = Uuid::from_bytes(wire::id(raw_participant)?);
        members.push((member_id, role_kind, participant_id));
    }
    Ok(members)
}

const fn credit_budget_for_role(role: DagRunRoleKind) -> Option<WorkCreditBudget> {
    match role {
        DagRunRoleKind::Worker | DagRunRoleKind::Helper => Some(WorkCreditBudget::Three),
        DagRunRoleKind::Coordinator | DagRunRoleKind::Verifier => Some(WorkCreditBudget::One),
        DagRunRoleKind::Monitor => None,
    }
}

fn is_registered_workspace_participant(
    tx: &Transaction<'_>,
    workspace_id: WorkspaceId,
    participant_id: Uuid,
) -> Result<bool, OperationsError> {
    tx.query_row(
        EXISTS_REGISTERED_WORKSPACE_PARTICIPANT_SQL,
        params![
            workspace_id.into_uuid().as_bytes(),
            participant_id.as_bytes()
        ],
        |row| row.get(0),
    )
    .map_err(OperationsError::from)
}

fn derive_dag_run_credit_uuid(tag: &[u8], dag_run_id: Uuid, member_id: Uuid) -> Uuid {
    let mut input = Vec::with_capacity(tag.len() + 32);
    input.extend_from_slice(tag);
    input.extend_from_slice(dag_run_id.as_bytes());
    input.extend_from_slice(member_id.as_bytes());
    Uuid::new_v5(&DAG_RUN_WORK_CREDIT_NAMESPACE, &input)
}

fn insert_dag_run_work_credit_row(
    tx: &Transaction<'_>,
    workspace_id: WorkspaceId,
    dag_run_id: Uuid,
    member_id: Uuid,
    participant_id: Uuid,
    budget: WorkCreditBudget,
    awarded_at_ms: i64,
) -> Result<bool, OperationsError> {
    let credit_id = derive_dag_run_credit_uuid(b"credit:", dag_run_id, member_id);
    let assignment_id = derive_dag_run_credit_uuid(b"assignment:", dag_run_id, member_id);
    let execution_id = derive_dag_run_credit_uuid(b"execution:", dag_run_id, member_id);
    let budget_i64 = budget.value();
    let mut hasher = Sha256::new();
    hasher.update(DAG_RUN_WORK_CREDIT_DIGEST_DOMAIN);
    hasher.update(workspace_id.into_uuid().as_bytes());
    hasher.update(dag_run_id.as_bytes());
    hasher.update(member_id.as_bytes());
    hasher.update(participant_id.as_bytes());
    hasher.update(budget_i64.to_le_bytes());
    let created_digest: [u8; 32] = hasher.finalize().into();

    let rows_affected = tx.execute(
        INSERT_DAG_RUN_WORK_CREDIT_ENTRY_SQL,
        params![
            credit_id.as_bytes(),
            workspace_id.into_uuid().as_bytes(),
            assignment_id.as_bytes(),
            participant_id.as_bytes(),
            member_id.as_bytes(),
            dag_run_id.as_bytes(),
            dag_run_id.as_bytes(),
            member_id.as_bytes(),
            budget_i64,
            1_i64,
            execution_id.as_bytes(),
            awarded_at_ms,
            created_digest.as_slice(),
        ],
    )?;
    Ok(rows_affected > 0)
}
