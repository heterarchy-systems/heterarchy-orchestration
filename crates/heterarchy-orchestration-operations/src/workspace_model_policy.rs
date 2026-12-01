//! Durable, revisioned Workspace model-exclusion policy.

use std::collections::BTreeSet;

use forge_domain::WorkspaceId;
use rusqlite::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use sha2::{Digest, Sha256};
use uuid::Uuid;

use crate::sqlite_codecs::hash_str;
use crate::static_sql::StaticSql;
use crate::{OperationsCatalog, OperationsError};

const POLICY_DIGEST_DOMAIN: &[u8] = b"heterarchy.orchestration.workspace_model_policy.v1\0";
const MAX_POLICY_JSON_BYTES: usize = 24_576;

const WORKSPACE_MODEL_POLICIES_SQL: &str = StaticSql::ddl(
    "CREATE TABLE ops_workspace_model_policies (destination_id BLOB NOT NULL CHECK(length(destination_id)=16 AND destination_id!=zeroblob(16)), workspace_id BLOB NOT NULL CHECK(length(workspace_id)=16 AND workspace_id!=zeroblob(16)), revision INTEGER NOT NULL CHECK(revision>=1), excluded_models_json TEXT NOT NULL CHECK(length(CAST(excluded_models_json AS BLOB)) BETWEEN 2 AND 24576), PRIMARY KEY(destination_id,workspace_id))",
)
.as_str();

const WORKSPACE_MODEL_POLICY_MUTATIONS_SQL: &str = StaticSql::ddl(
    "CREATE TABLE ops_workspace_model_policy_mutations (destination_id BLOB NOT NULL CHECK(length(destination_id)=16 AND destination_id!=zeroblob(16)), request_id BLOB NOT NULL CHECK(length(request_id)=16 AND request_id!=zeroblob(16)), workspace_id BLOB NOT NULL CHECK(length(workspace_id)=16 AND workspace_id!=zeroblob(16)), request_digest BLOB NOT NULL CHECK(length(request_digest)=32), result_revision INTEGER NOT NULL CHECK(result_revision>=1), result_json TEXT NOT NULL CHECK(length(CAST(result_json AS BLOB)) BETWEEN 2 AND 24576), PRIMARY KEY(destination_id,request_id))",
)
.as_str();

const SELECT_WORKSPACE_MODEL_POLICY_SQL: &str = StaticSql::dml(
    "SELECT revision,excluded_models_json FROM ops_workspace_model_policies WHERE destination_id=?1 AND workspace_id=?2",
)
.as_str();

const SELECT_WORKSPACE_MODEL_POLICY_MUTATION_SQL: &str = StaticSql::dml(
    "SELECT substr(workspace_id,1,17),substr(request_digest,1,33),result_revision,CAST(result_json AS BLOB) FROM ops_workspace_model_policy_mutations WHERE destination_id=?1 AND request_id=?2",
)
.as_str();

const UPSERT_WORKSPACE_MODEL_POLICY_SQL: &str = StaticSql::dml(
    "INSERT INTO ops_workspace_model_policies(destination_id,workspace_id,revision,excluded_models_json) VALUES(?1,?2,?3,?4) ON CONFLICT(destination_id,workspace_id) DO UPDATE SET revision=excluded.revision,excluded_models_json=excluded.excluded_models_json",
)
.as_str();

const INSERT_WORKSPACE_MODEL_POLICY_MUTATION_SQL: &str = StaticSql::dml(
    "INSERT INTO ops_workspace_model_policy_mutations(destination_id,request_id,workspace_id,request_digest,result_revision,result_json) VALUES(?1,?2,?3,?4,?5,?6)",
)
.as_str();

/// Current durable Workspace model exclusions and compare-and-swap revision.
#[derive(Debug, Clone, PartialEq, Eq, serde::Deserialize, serde::Serialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkspaceModelPolicySnapshot {
    workspace_id: Uuid,
    revision: u64,
    excluded_models: BTreeSet<String>,
}

impl WorkspaceModelPolicySnapshot {
    #[must_use]
    pub const fn workspace_id(&self) -> Uuid {
        self.workspace_id
    }

    #[must_use]
    pub const fn revision(&self) -> u64 {
        self.revision
    }

    #[must_use]
    pub const fn excluded_models(&self) -> &BTreeSet<String> {
        &self.excluded_models
    }
}

/// Result of one idempotent Workspace policy replacement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspaceModelPolicyMutation {
    snapshot: WorkspaceModelPolicySnapshot,
    replayed: bool,
}

impl WorkspaceModelPolicyMutation {
    #[must_use]
    pub const fn snapshot(&self) -> &WorkspaceModelPolicySnapshot {
        &self.snapshot
    }

    #[must_use]
    pub const fn replayed(&self) -> bool {
        self.replayed
    }
}

/// Exact caller intent for one compare-and-swap Workspace model-policy replacement.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ReplaceWorkspaceModelPolicyCommand {
    pub request_id: Uuid,
    pub workspace_id: WorkspaceId,
    pub expected_revision: u64,
    pub excluded_models: Vec<String>,
}

pub(crate) const fn schema_objects() -> &'static [(&'static str, &'static str, &'static str)] {
    &[
        (
            "table",
            "ops_workspace_model_policies",
            WORKSPACE_MODEL_POLICIES_SQL,
        ),
        (
            "table",
            "ops_workspace_model_policy_mutations",
            WORKSPACE_MODEL_POLICY_MUTATIONS_SQL,
        ),
    ]
}

pub(crate) fn create_schema(transaction: &Transaction<'_>) -> Result<(), OperationsError> {
    for &(_, _, sql) in schema_objects() {
        transaction.execute_batch(sql)?;
    }
    Ok(())
}

pub(crate) fn migrate_v1_schema(transaction: &Transaction<'_>) -> Result<(), OperationsError> {
    transaction.execute_batch(WORKSPACE_MODEL_POLICIES_SQL)?;
    transaction.execute_batch(WORKSPACE_MODEL_POLICY_MUTATIONS_SQL)?;
    Ok(())
}

impl OperationsCatalog {
    /// Read the current durable model policy for a Workspace.
    ///
    /// # Errors
    /// Rejects nil Workspace identities and corrupt or unreadable policy state.
    pub fn workspace_model_policy(
        &self,
        workspace_id: WorkspaceId,
    ) -> Result<WorkspaceModelPolicySnapshot, OperationsError> {
        validate_workspace_model_policy_workspace(workspace_id)?;
        let transaction = self.connection.unchecked_transaction()?;
        let snapshot = load_workspace_model_policy(&transaction, self.destination, workspace_id)?;
        crate::catalog::commit_read(transaction, self.destination)?;
        Ok(snapshot)
    }

    /// Return only the current exclusions for callers that do not need the CAS revision.
    ///
    /// # Errors
    /// Rejects nil Workspace identities and corrupt or unreadable policy state.
    pub fn get_workspace_excluded_models(
        &self,
        workspace_id: WorkspaceId,
    ) -> Result<BTreeSet<String>, OperationsError> {
        Ok(self
            .workspace_model_policy(workspace_id)?
            .excluded_models
            .clone())
    }

    /// Replace Workspace model exclusions under revision CAS with durable request replay.
    ///
    /// # Errors
    /// Rejects malformed identifiers or model sets, stale revisions, request-ID conflicts,
    /// corrupt persisted policy, and storage failures.
    pub fn replace_workspace_model_policy(
        &mut self,
        command: &ReplaceWorkspaceModelPolicyCommand,
    ) -> Result<WorkspaceModelPolicyMutation, OperationsError> {
        validate_workspace_model_policy_workspace(command.workspace_id)?;
        if command.request_id.is_nil() {
            return Err(OperationsError::Bounds("workspace model policy request_id"));
        }
        let excluded_models =
            normalize_model_ids(command.excluded_models.iter().map(String::as_str))?;
        let digest = policy_request_digest(command, &excluded_models);
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;

        if let Some((stored_workspace, stored_digest, result_json)) =
            load_mutation_replay(&transaction, self.destination, command.request_id)?
        {
            if stored_workspace != command.workspace_id.into_uuid() || stored_digest != digest {
                return Err(OperationsError::Conflict(
                    "workspace model policy request_id reused with different payload",
                ));
            }
            let snapshot = decode_snapshot_json(&result_json, command.workspace_id.into_uuid())?;
            transaction.commit()?;
            return Ok(WorkspaceModelPolicyMutation {
                snapshot,
                replayed: true,
            });
        }

        let current =
            load_workspace_model_policy(&transaction, self.destination, command.workspace_id)?;
        if current.revision != command.expected_revision {
            return Err(OperationsError::Conflict("workspace model policy revision"));
        }
        let revision = current
            .revision
            .checked_add(1)
            .ok_or(OperationsError::Bounds("workspace model policy revision"))?;
        crate::catalog::signed(revision)?;
        let snapshot = WorkspaceModelPolicySnapshot {
            workspace_id: command.workspace_id.into_uuid(),
            revision,
            excluded_models,
        };
        let excluded_models_json = serde_json::to_string(&snapshot.excluded_models)?;
        let result_json = serde_json::to_string(&snapshot)?;
        if result_json.len() > MAX_POLICY_JSON_BYTES {
            return Err(OperationsError::Bounds("workspace model policy JSON"));
        }
        transaction.execute(
            UPSERT_WORKSPACE_MODEL_POLICY_SQL,
            params![
                self.destination.as_bytes(),
                command.workspace_id.into_uuid().as_bytes(),
                crate::catalog::signed(revision)?,
                excluded_models_json,
            ],
        )?;
        transaction.execute(
            INSERT_WORKSPACE_MODEL_POLICY_MUTATION_SQL,
            params![
                self.destination.as_bytes(),
                command.request_id.as_bytes(),
                command.workspace_id.into_uuid().as_bytes(),
                digest.as_slice(),
                crate::catalog::signed(revision)?,
                result_json,
            ],
        )?;
        transaction
            .commit()
            .map_err(|source| OperationsError::CatalogCommitUnconfirmed {
                destination_id: self.destination,
                source,
            })?;
        Ok(WorkspaceModelPolicyMutation {
            snapshot,
            replayed: false,
        })
    }
}

pub(crate) fn load_workspace_model_policy(
    connection: &Connection,
    destination: Uuid,
    workspace_id: WorkspaceId,
) -> Result<WorkspaceModelPolicySnapshot, OperationsError> {
    let row = connection
        .query_row(
            SELECT_WORKSPACE_MODEL_POLICY_SQL,
            params![destination.as_bytes(), workspace_id.into_uuid().as_bytes()],
            |row| Ok((row.get::<_, i64>(0)?, row.get::<_, String>(1)?)),
        )
        .optional()?;
    let Some((revision, excluded_models_json)) = row else {
        return Ok(WorkspaceModelPolicySnapshot {
            workspace_id: workspace_id.into_uuid(),
            revision: 0,
            excluded_models: BTreeSet::new(),
        });
    };
    let revision = u64::try_from(revision)
        .ok()
        .filter(|revision| *revision > 0)
        .ok_or(OperationsError::Corrupt("workspace model policy revision"))?;
    let excluded_models: BTreeSet<String> = serde_json::from_str(&excluded_models_json)
        .map_err(|_| OperationsError::Corrupt("workspace model policy exclusions"))?;
    validate_stored_model_ids(&excluded_models)?;
    let canonical_excluded_models_json = serde_json::to_string(&excluded_models)?;
    if canonical_excluded_models_json != excluded_models_json {
        return Err(OperationsError::Corrupt("workspace model policy encoding"));
    }
    let snapshot = WorkspaceModelPolicySnapshot {
        workspace_id: workspace_id.into_uuid(),
        revision,
        excluded_models,
    };
    Ok(snapshot)
}

fn normalize_model_ids<'a>(
    model_ids: impl IntoIterator<Item = &'a str>,
) -> Result<BTreeSet<String>, OperationsError> {
    let mut excluded_models = BTreeSet::new();
    let mut count = 0;
    for model_id in model_ids {
        count += 1;
        if count > heterarchy_orchestration_policy::organization_governance::MAX_EXCLUDED_MODELS {
            return Err(OperationsError::Bounds("workspace excluded model count"));
        }
        let model_id = model_id.trim();
        if model_id.is_empty()
            || model_id.len()
                > heterarchy_orchestration_policy::organization_governance::MAX_EXCLUDED_MODEL_ID_BYTES
            || model_id.chars().any(char::is_control)
        {
            return Err(OperationsError::Bounds("workspace excluded model id"));
        }
        excluded_models.insert(model_id.to_ascii_lowercase());
    }
    Ok(excluded_models)
}

fn validate_workspace_model_policy_workspace(
    workspace_id: WorkspaceId,
) -> Result<(), OperationsError> {
    if workspace_id.into_uuid().is_nil() {
        return Err(OperationsError::Bounds(
            "workspace model policy workspace_id",
        ));
    }
    Ok(())
}

fn validate_stored_model_ids(excluded_models: &BTreeSet<String>) -> Result<(), OperationsError> {
    if excluded_models.len()
        > heterarchy_orchestration_policy::organization_governance::MAX_EXCLUDED_MODELS
        || excluded_models.iter().any(|model_id| {
            model_id.is_empty()
                || model_id.trim() != model_id
                || model_id.len()
                    > heterarchy_orchestration_policy::organization_governance::MAX_EXCLUDED_MODEL_ID_BYTES
                || model_id.to_ascii_lowercase() != *model_id
                || model_id.chars().any(char::is_control)
        })
    {
        return Err(OperationsError::Corrupt("workspace model policy exclusions"));
    }
    Ok(())
}

fn policy_request_digest(
    command: &ReplaceWorkspaceModelPolicyCommand,
    excluded_models: &BTreeSet<String>,
) -> [u8; 32] {
    let mut hasher = Sha256::new();
    hasher.update(POLICY_DIGEST_DOMAIN);
    hasher.update(command.workspace_id.into_uuid().as_bytes());
    hasher.update(command.expected_revision.to_le_bytes());
    hasher.update(
        u64::try_from(excluded_models.len())
            .unwrap_or(u64::MAX)
            .to_le_bytes(),
    );
    for model_id in excluded_models {
        hash_str(&mut hasher, model_id);
    }
    hasher.finalize().into()
}

fn load_mutation_replay(
    connection: &Connection,
    destination: Uuid,
    request_id: Uuid,
) -> Result<Option<(Uuid, [u8; 32], String)>, OperationsError> {
    let row = connection
        .query_row(
            SELECT_WORKSPACE_MODEL_POLICY_MUTATION_SQL,
            params![destination.as_bytes(), request_id.as_bytes()],
            |row| {
                Ok((
                    row.get::<_, Vec<u8>>(0)?,
                    row.get::<_, Vec<u8>>(1)?,
                    row.get::<_, i64>(2)?,
                    row.get::<_, Vec<u8>>(3)?,
                ))
            },
        )
        .optional()?;
    let Some((workspace_id, digest, revision, result_json)) = row else {
        return Ok(None);
    };
    let workspace_id = crate::sqlite_codecs::decode_non_nil_uuid(&workspace_id, "workspace_id")?;
    let digest = crate::sqlite_codecs::decode_non_zero_digest(&digest, "workspace policy digest")?;
    let revision = u64::try_from(revision)
        .ok()
        .filter(|revision| *revision > 0)
        .ok_or(OperationsError::Corrupt(
            "workspace model policy replay revision",
        ))?;
    let result_json = String::from_utf8(result_json)
        .map_err(|_| OperationsError::Corrupt("workspace model policy replay"))?;
    let snapshot = decode_snapshot_json(&result_json, workspace_id)?;
    if snapshot.revision != revision {
        return Err(OperationsError::Corrupt(
            "workspace model policy replay revision",
        ));
    }
    Ok(Some((workspace_id, digest, result_json)))
}

fn decode_snapshot_json(
    result_json: &str,
    expected_workspace_id: Uuid,
) -> Result<WorkspaceModelPolicySnapshot, OperationsError> {
    if result_json.len() > MAX_POLICY_JSON_BYTES {
        return Err(OperationsError::Corrupt(
            "workspace model policy replay size",
        ));
    }
    let snapshot: WorkspaceModelPolicySnapshot = serde_json::from_str(result_json)
        .map_err(|_| OperationsError::Corrupt("workspace model policy replay JSON"))?;
    if snapshot.workspace_id != expected_workspace_id || snapshot.revision == 0 {
        return Err(OperationsError::Corrupt(
            "workspace model policy replay identity",
        ));
    }
    validate_stored_model_ids(&snapshot.excluded_models)?;
    if serde_json::to_string(&snapshot)? != result_json {
        return Err(OperationsError::Corrupt(
            "workspace model policy replay encoding",
        ));
    }
    Ok(snapshot)
}
