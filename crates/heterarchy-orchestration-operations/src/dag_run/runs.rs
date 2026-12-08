//! DAG-run creation, Forge baseline preflight, excluded-model resolution,
//! and snapshot reads.

use std::collections::BTreeSet;

use forge_domain::WorkspaceId;
use sha2::{Digest, Sha256};
use uuid::Uuid;

use super::codecs::{
    decode_run_row, load_members_by_run, load_run_by_id, load_run_replay,
    load_run_request_with_digest, read_raw_run_row,
};
use super::sql::{
    INSERT_DAG_RUN_EXCLUDED_MODEL_SQL, INSERT_DAG_RUN_EXECUTION_PLAN_SQL, INSERT_DAG_RUN_SQL,
    SELECT_DAG_RUN_EXCLUDED_MODELS_SQL, SELECT_DAG_RUNS_BY_WORKSPACE_SQL,
};
use super::types::{
    CreateDagRunCommand, DAG_RUN_DIGEST_DOMAIN, DAG_RUN_ID_DOMAIN, DagRunRecord, DagRunSnapshot,
    ForgeDagRunCreatePreflight, ForgeDagRunCreateSpec,
};
use super::{
    DagRunCommitOid, DagRunError, MAX_DAG_RUN_EVENTS_PAGE_SIZE, map_sqlite_conflict,
    validate_non_nil_uuid, validate_workspace_id,
};
use crate::pg_db::{Connection, Transaction, TransactionBehavior, params};
use crate::sqlite_codecs::{derive_deterministic_uuid, hash_str};
use crate::{OperationsCatalog, OperationsError};

const DAG_RUN_FORGE_CREATE_DIGEST_DOMAIN: &[u8] =
    b"heterarchy.orchestration.dag_run.forge_run_create.v1\0";

impl OperationsCatalog {
    /// Create a DAG run or idempotently replay.
    ///
    /// # Errors
    /// Rejects invalid bounds, conflicting `request_id` payload reuse, and storage errors.
    pub fn create_dag_run(
        &mut self,
        command: &CreateDagRunCommand,
    ) -> Result<DagRunRecord, DagRunError> {
        command.validate()?;
        self.persist_dag_run(command, run_create_digest(command))
    }

    /// Derive and inspect the durable request identity before Forge baseline provision.
    ///
    /// # Errors
    /// Rejects invalid input, conflicting replay data, or unreadable persisted state.
    pub fn preflight_forge_dag_run_create(
        &self,
        spec: &ForgeDagRunCreateSpec,
    ) -> Result<ForgeDagRunCreatePreflight, DagRunError> {
        spec.validate()?;
        let dag_run_id = Self::deterministic_dag_run_id(self.destination, spec.request_id)?;
        let tx = self
            .connection
            .unchecked_transaction()
            .map_err(OperationsError::from)?;
        let replay = match load_run_request_with_digest(&tx, spec.request_id)? {
            Some((mut run, stored_digest)) => {
                let expected_digest = forge_run_create_digest(
                    spec,
                    run.baseline_commit_oid(),
                    run.baseline_tree_blake3(),
                );
                if stored_digest != expected_digest {
                    return Err(OperationsError::Conflict(
                        "dag_run request_id reused with different Forge create payload",
                    )
                    .into());
                }
                run.excluded_models = load_effective_excluded_models(
                    &tx,
                    self.destination,
                    spec.workspace_id,
                    Some(run.dag_run_id()),
                )?;
                run.replayed = true;
                Some(run)
            }
            None => None,
        };
        crate::catalog::commit_read(tx, self.destination)?;
        Ok(ForgeDagRunCreatePreflight {
            dag_run_id,
            replay,
        })
    }

    /// Create or replay a Forge-baselined DAG run after accepting its source receipt.
    ///
    /// # Errors
    /// Rejects invalid run or baseline data, conflicting request reuse, or persistence failures.
    pub fn create_forge_dag_run(
        &mut self,
        spec: &ForgeDagRunCreateSpec,
        baseline_commit_oid: DagRunCommitOid,
        baseline_tree_blake3: [u8; 32],
        created_at_ms: i64,
    ) -> Result<DagRunRecord, DagRunError> {
        spec.validate()?;
        let command = spec.create_command(baseline_commit_oid, baseline_tree_blake3, created_at_ms);
        command.validate()?;
        let digest = forge_run_create_digest(
            spec,
            &command.baseline_commit_oid,
            command.baseline_tree_blake3,
        );
        self.persist_dag_run(&command, digest)
    }

    fn persist_dag_run(
        &mut self,
        command: &CreateDagRunCommand,
        digest: [u8; 32],
    ) -> Result<DagRunRecord, DagRunError> {
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(OperationsError::from)?;
        if let Some(mut replayed) = load_run_replay(&tx, command.request_id, digest)? {
            replayed.excluded_models = load_effective_excluded_models(
                &tx,
                self.destination,
                command.workspace_id,
                Some(replayed.dag_run_id()),
            )?;
            tx.commit().map_err(OperationsError::from)?;
            return Ok(replayed);
        }
        let dag_run_id = Self::deterministic_dag_run_id(self.destination, command.request_id)?;
        insert_run_row(&tx, dag_run_id, command, digest)?;
        insert_run_excluded_models(&tx, dag_run_id, &command.excluded_models)?;
        let mut created = load_run_by_id(&tx, command.workspace_id, dag_run_id)?
            .ok_or(OperationsError::Corrupt("created dag_run missing"))?;
        created.excluded_models = load_effective_excluded_models(
            &tx,
            self.destination,
            command.workspace_id,
            Some(dag_run_id),
        )?;
        tx.commit().map_err(OperationsError::from)?;
        Ok(created)
    }

    /// Return the effective union of workspace-wide and run-scoped excluded models.
    ///
    /// # Errors
    /// Rejects an invalid workspace or an unreadable exclusion policy.
    pub fn effective_dag_run_excluded_models(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Option<Uuid>,
    ) -> Result<BTreeSet<String>, DagRunError> {
        validate_workspace_id(workspace_id)?;
        let tx = self
            .connection
            .unchecked_transaction()
            .map_err(OperationsError::from)?;
        let models =
            load_effective_excluded_models(&tx, self.destination, workspace_id, dag_run_id)?;
        crate::catalog::commit_read(tx, self.destination)?;
        Ok(models)
    }

    /// Mechanically enforce that `model_id` is not blocked by workspace or DAG-run `excluded_models`.
    ///
    /// # Errors
    /// Fails closed with [`DagRunError::ExcludedModelForbidden`] when `model_id` is excluded.
    pub fn ensure_dag_run_model_allowed(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Option<Uuid>,
        model_id: &str,
    ) -> Result<(), DagRunError> {
        let excluded = self.effective_dag_run_excluded_models(workspace_id, dag_run_id)?;
        if heterarchy_orchestration_policy::organization_governance::is_model_excluded_in_set(
            model_id, &excluded,
        ) {
            return Err(DagRunError::ExcludedModelForbidden {
                model: model_id.trim().to_owned(),
            });
        }
        Ok(())
    }

    fn deterministic_dag_run_id(destination: Uuid, request_id: Uuid) -> Result<Uuid, DagRunError> {
        validate_non_nil_uuid(request_id, "dag_run request_id")?;
        Ok(derive_deterministic_uuid(
            DAG_RUN_ID_DOMAIN,
            destination,
            request_id,
        ))
    }

    /// Read a durable [`DagRunRecord`] by `(workspace_id, dag_run_id)`.
    ///
    /// # Errors
    /// Rejects invalid workspace/run IDs or corrupt stored rows.
    pub fn get_dag_run(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
    ) -> Result<Option<DagRunRecord>, DagRunError> {
        validate_workspace_id(workspace_id)?;
        validate_non_nil_uuid(dag_run_id, "dag_run_id")?;
        let tx = self
            .connection
            .unchecked_transaction()
            .map_err(OperationsError::from)?;
        let mut run = load_run_by_id(&tx, workspace_id, dag_run_id)?;
        if let Some(record) = &mut run {
            record.excluded_models = load_effective_excluded_models(
                &tx,
                self.destination,
                workspace_id,
                Some(dag_run_id),
            )?;
        }
        crate::catalog::commit_read(tx, self.destination)?;
        Ok(run)
    }

    /// List bounded DAG runs for a Workspace ordered newest first.
    ///
    /// # Errors
    /// Rejects invalid workspace IDs, out-of-range limits, or corrupt stored rows.
    pub fn list_dag_runs(
        &self,
        workspace_id: WorkspaceId,
        limit: usize,
    ) -> Result<Vec<DagRunRecord>, DagRunError> {
        validate_workspace_id(workspace_id)?;
        if !(1..=MAX_DAG_RUN_EVENTS_PAGE_SIZE).contains(&limit) {
            return Err(OperationsError::Bounds("dag_run list limit").into());
        }
        let sql_limit =
            i64::try_from(limit).map_err(|_| OperationsError::Bounds("dag_run list limit"))?;
        let tx = self
            .connection
            .unchecked_transaction()
            .map_err(OperationsError::from)?;
        let mut stmt = tx
            .prepare(SELECT_DAG_RUNS_BY_WORKSPACE_SQL)
            .map_err(OperationsError::from)?;
        let runs = stmt
            .query_map(
                params![workspace_id.into_uuid().as_bytes(), sql_limit],
                read_raw_run_row,
            )
            .map_err(OperationsError::from)?
            .collect::<Result<Vec<_>, _>>()
            .map_err(OperationsError::from)?;
        drop(stmt);
        let mut decoded = runs
            .into_iter()
            .map(decode_run_row)
            .collect::<Result<Vec<_>, _>>()?;
        for run in &mut decoded {
            run.excluded_models = load_effective_excluded_models(
                &tx,
                self.destination,
                workspace_id,
                Some(run.dag_run_id()),
            )?;
        }
        crate::catalog::commit_read(tx, self.destination)?;
        Ok(decoded)
    }

    /// Read a consistent single-transaction snapshot of a DAG run and its member roster.
    ///
    /// # Errors
    /// Rejects invalid identities or corrupt stored rows.
    pub fn get_dag_run_snapshot(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
    ) -> Result<Option<DagRunSnapshot>, DagRunError> {
        validate_workspace_id(workspace_id)?;
        validate_non_nil_uuid(dag_run_id, "dag_run_id")?;
        let tx = self
            .connection
            .unchecked_transaction()
            .map_err(OperationsError::from)?;
        let Some(mut run) = load_run_by_id(&tx, workspace_id, dag_run_id)? else {
            crate::catalog::commit_read(tx, self.destination)?;
            return Ok(None);
        };
        run.excluded_models = load_effective_excluded_models(
            &tx,
            self.destination,
            workspace_id,
            Some(dag_run_id),
        )?;
        let members = load_members_by_run(&tx, dag_run_id)?;
        crate::catalog::commit_read(tx, self.destination)?;
        Ok(Some(DagRunSnapshot { run, members }))
    }
}

pub(super) fn load_effective_excluded_models(
    connection: &Connection,
    destination: Uuid,
    workspace_id: WorkspaceId,
    dag_run_id: Option<Uuid>,
) -> Result<BTreeSet<String>, OperationsError> {
    let workspace_policy = crate::workspace_model_policy::load_workspace_model_policy(
        connection,
        destination,
        workspace_id,
    )?;
    let mut models = workspace_policy.excluded_models().clone();
    if let Some(dag_run_id) = dag_run_id {
        validate_non_nil_uuid(dag_run_id, "dag_run_id")?;
        models.extend(read_excluded_model_ids(
            connection,
            SELECT_DAG_RUN_EXCLUDED_MODELS_SQL,
            params![dag_run_id.as_bytes()],
        )?);
    }
    Ok(models)
}

fn read_excluded_model_ids<P: crate::pg_db::Params>(
    connection: &Connection,
    query: &str,
    params: P,
) -> Result<BTreeSet<String>, OperationsError> {
    let mut statement = connection.prepare(query)?;
    let model_ids = statement
        .query_map(params, |row| row.get::<_, String>(0))?
        .collect::<Result<Vec<_>, _>>()?;
    let mut models = BTreeSet::new();
    for model_id in model_ids {
        if model_id.trim() != model_id
            || model_id.is_empty()
            || model_id.len() > 256
            || model_id.to_ascii_lowercase() != model_id
        {
            return Err(OperationsError::Corrupt("dag_run excluded model id"));
        }
        models.insert(model_id);
    }
    Ok(models)
}

fn insert_run_excluded_models(
    connection: &Connection,
    dag_run_id: Uuid,
    excluded_models: &BTreeSet<String>,
) -> Result<(), OperationsError> {
    let policy =
        heterarchy_orchestration_policy::organization_governance::OrganizationGovernancePolicy::new(
            excluded_models,
        );
    let mut statement = connection.prepare(INSERT_DAG_RUN_EXCLUDED_MODEL_SQL)?;
    for model_id in policy.excluded_models {
        statement.execute(params![dag_run_id.as_bytes(), model_id])?;
    }
    Ok(())
}

fn run_create_digest(command: &CreateDagRunCommand) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(DAG_RUN_DIGEST_DOMAIN);
    hasher.update(command.workspace_id.into_uuid().as_bytes());
    hash_str(&mut hasher, &command.title);
    hasher.update(command.max_members.to_le_bytes());
    hasher.update([command.max_spawn_depth]);
    hasher.update(command.max_total_turns.to_le_bytes());
    hasher.update(command.required_verifier_quorum.to_le_bytes());
    let policy =
        heterarchy_orchestration_policy::organization_governance::OrganizationGovernancePolicy::new(
            &command.excluded_models,
        );
    for model_id in policy.excluded_models {
        hash_str(&mut hasher, &model_id);
    }
    hash_str(&mut hasher, command.baseline_commit_oid.as_str());
    hasher.update(command.baseline_tree_blake3);
    hash_str(&mut hasher, command.execution_plan.as_str());
    hash_str(&mut hasher, command.staffing_policy.as_str());
    hasher.finalize().into()
}

fn forge_run_create_digest(
    spec: &ForgeDagRunCreateSpec,
    baseline_commit_oid: &DagRunCommitOid,
    baseline_tree_blake3: [u8; 32],
) -> [u8; 32] {
    let command = spec.create_command(baseline_commit_oid.clone(), baseline_tree_blake3, 0);
    let mut hasher = Sha256::new();
    hasher.update(DAG_RUN_FORGE_CREATE_DIGEST_DOMAIN);
    hasher.update(run_create_digest(&command));
    hasher.update(spec.session_id.as_bytes());
    hasher.update(spec.baseline_member_id.as_bytes());
    let policy =
        heterarchy_orchestration_policy::organization_governance::OrganizationGovernancePolicy::new(
            &spec.excluded_models,
        );
    for model_id in policy.excluded_models {
        hash_str(&mut hasher, &model_id);
    }
    hasher.finalize().into()
}

fn insert_run_row(
    tx: &Transaction<'_>,
    dag_run_id: Uuid,
    command: &CreateDagRunCommand,
    digest: [u8; 32],
) -> Result<(), DagRunError> {
    tx.execute(
        INSERT_DAG_RUN_SQL,
        params![
            dag_run_id.as_bytes(),
            command.workspace_id.into_uuid().as_bytes(),
            command.request_id.as_bytes(),
            digest.as_slice(),
            command.title.as_str(),
            i64::from(command.max_members),
            i64::from(command.max_spawn_depth),
            crate::catalog::signed(command.max_total_turns)?,
            i64::from(command.required_verifier_quorum),
            command.baseline_commit_oid.as_str(),
            command.baseline_tree_blake3.as_slice(),
            command.created_at_ms,
        ],
    )
    .map_err(|err| map_sqlite_conflict(err, "dag_run insert"))?;
    tx.execute(
        INSERT_DAG_RUN_EXECUTION_PLAN_SQL,
        params![
            dag_run_id.as_bytes(),
            command.execution_plan.as_str(),
            command.staffing_policy.as_str(),
            command.created_at_ms,
        ],
    )
    .map_err(|err| map_sqlite_conflict(err, "dag_run execution plan insert"))?;
    Ok(())
}
