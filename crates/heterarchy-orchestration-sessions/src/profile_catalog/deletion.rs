//! Durable Profile deletion intent and admission barrier.
//!
//! The Sessions catalog records only local intent and admission state. Provider
//! deletion evidence belongs to the orchestrator/Operations saga.

use forge_domain::TimestampMillis;
use postgres::GenericClient;
use uuid::Uuid;

use super::{
    AgentProfileCatalog, AgentProfileError, AgentProfileId, AgentProfileLifecycleState,
    AgentProfileProviderFamily, AgentProfileRevision, AgentProfileRuntimeSessionId,
    AgentProfileRuntimeSessionRevision, AgentProfileRuntimeSessionState,
    MAX_PROVIDER_CONVERSATION_ID_BYTES, decode_provider, decode_runtime_state, decode_uuid,
    encode_lifecycle, encode_runtime_state, load_profile_for_update, validate_optional_text,
    validate_table_exists,
};

mod sql;

use sql::{
    CLOSE_FROZEN_RUNTIME_ENTRIES_SQL, FREEZE_RUNTIME_ENTRIES_SQL, FROZEN_RUNTIME_STATS_SQL,
    HAS_MAX_REVISION_RUNTIME_ENTRY_SQL, HAS_RUNTIME_TARGETS_SQL, INSERT_DELETION_REQUEST_SQL,
    INSERT_MANIFEST_SQL, MARK_MANIFEST_COMPLETED_SQL, PROFILE_DELETION_MANIFESTS_TABLE_SQL,
    PROFILE_DELETION_REQUESTS_TABLE_SQL, PROFILE_DELETION_RUNTIME_ENTRIES_TABLE_SQL,
    RUNTIME_ENTRY_STATS_SQL, SELECT_INTENT_BY_PROFILE_SQL, SELECT_INTENT_BY_REQUEST_SQL,
    SELECT_INTENTS_PAGE_SQL, SELECT_MANIFEST_BY_REQUEST_SQL, SELECT_RUNTIME_ENTRIES_PAGE_SQL,
    SELECT_RUNTIME_ENTRY_SQL, UPDATE_PROFILE_LIFECYCLE_CAS_SQL, VALIDATE_MANIFEST_INVENTORY_SQL,
};

const MAX_PROFILE_DELETION_INTENTS_PER_PAGE: usize = 32;
const MAX_PROFILE_DELETION_RUNTIME_ENTRIES_PER_PAGE: usize = 32;

/// Exact request to stop new local admissions for one Profile before its
/// provider-side deletion saga begins.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AgentProfileDeletionCommand {
    request_id: Uuid,
    profile_id: AgentProfileId,
    expected_profile_revision: AgentProfileRevision,
    requested_at: TimestampMillis,
}

impl AgentProfileDeletionCommand {
    /// Build one request with a stable retry identity and exact Profile CAS.
    ///
    /// # Errors
    /// Rejects a nil request identity.
    pub fn new(
        request_id: Uuid,
        profile_id: AgentProfileId,
        expected_profile_revision: AgentProfileRevision,
        requested_at: TimestampMillis,
    ) -> Result<Self, AgentProfileError> {
        if request_id.is_nil() {
            return Err(AgentProfileError::InvalidIdentity(
                "profile_deletion_request_id",
            ));
        }
        Ok(Self {
            request_id,
            profile_id,
            expected_profile_revision,
            requested_at,
        })
    }
}

/// Immutable proof that the local Profile admission barrier and deletion intent
/// were committed. This value does not certify provider-side deletion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AgentProfileDeletionIntent {
    request_id: Uuid,
    profile_id: AgentProfileId,
    expected_profile_revision: AgentProfileRevision,
    barrier_profile_revision: AgentProfileRevision,
    requested_at: TimestampMillis,
}

impl AgentProfileDeletionIntent {
    #[must_use]
    pub const fn request_id(self) -> Uuid {
        self.request_id
    }

    #[must_use]
    pub const fn profile_id(self) -> AgentProfileId {
        self.profile_id
    }

    #[must_use]
    pub const fn requested_at(self) -> TimestampMillis {
        self.requested_at
    }

    #[must_use]
    pub const fn expected_profile_revision(self) -> AgentProfileRevision {
        self.expected_profile_revision
    }

    #[must_use]
    pub const fn barrier_profile_revision(self) -> AgentProfileRevision {
        self.barrier_profile_revision
    }
}

/// Immutable Sessions-side snapshot of one request's Runtime Session inventory.
/// A manifest proves only what Sessions recorded at freeze time, not external
/// provider deletion.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct AgentProfileDeletionManifest {
    request_id: Uuid,
    profile_id: AgentProfileId,
    profile_revision_at_freeze: AgentProfileRevision,
    frozen_at: TimestampMillis,
    completed_at: Option<TimestampMillis>,
    runtime_entry_count: u64,
    linked_target_count: u64,
    no_linked_target_count: u64,
}

impl AgentProfileDeletionManifest {
    #[must_use]
    pub const fn request_id(self) -> Uuid {
        self.request_id
    }

    #[must_use]
    pub const fn profile_id(self) -> AgentProfileId {
        self.profile_id
    }

    #[must_use]
    pub const fn profile_revision_at_freeze(self) -> AgentProfileRevision {
        self.profile_revision_at_freeze
    }

    #[must_use]
    pub const fn frozen_at(self) -> TimestampMillis {
        self.frozen_at
    }

    #[must_use]
    pub const fn completed_at(self) -> Option<TimestampMillis> {
        self.completed_at
    }

    #[must_use]
    pub const fn runtime_entry_count(self) -> u64 {
        self.runtime_entry_count
    }

    #[must_use]
    pub const fn linked_target_count(self) -> u64 {
        self.linked_target_count
    }

    #[must_use]
    pub const fn no_linked_target_count(self) -> u64 {
        self.no_linked_target_count
    }
}

/// The exact local identity evidence frozen for one Runtime Session. A missing
/// conversation ID is explicit local state, not evidence that no remote target
/// exists.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum AgentProfileDeletionRuntimeTarget {
    LinkedProviderConversation { conversation_id: String },
    NoLinkedTarget,
}

/// One Runtime Session copied into a deletion manifest without truncation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentProfileDeletionRuntimeEntry {
    request_id: Uuid,
    profile_id: AgentProfileId,
    runtime_session_id: AgentProfileRuntimeSessionId,
    provider_family: AgentProfileProviderFamily,
    target: AgentProfileDeletionRuntimeTarget,
    original_revision: AgentProfileRuntimeSessionRevision,
    original_state: AgentProfileRuntimeSessionState,
}

impl AgentProfileDeletionRuntimeEntry {
    #[must_use]
    pub const fn request_id(&self) -> Uuid {
        self.request_id
    }

    #[must_use]
    pub const fn profile_id(&self) -> AgentProfileId {
        self.profile_id
    }

    #[must_use]
    pub const fn runtime_session_id(&self) -> AgentProfileRuntimeSessionId {
        self.runtime_session_id
    }

    #[must_use]
    pub const fn provider_family(&self) -> AgentProfileProviderFamily {
        self.provider_family
    }

    #[must_use]
    pub fn target(&self) -> &AgentProfileDeletionRuntimeTarget {
        &self.target
    }

    #[must_use]
    pub const fn original_revision(&self) -> AgentProfileRuntimeSessionRevision {
        self.original_revision
    }

    #[must_use]
    pub const fn original_state(&self) -> AgentProfileRuntimeSessionState {
        self.original_state
    }
}

/// One bounded ascending Runtime Session entry page for a frozen deletion
/// manifest.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentProfileDeletionRuntimeEntryPage {
    entries: Vec<AgentProfileDeletionRuntimeEntry>,
    next_runtime_id: Option<AgentProfileRuntimeSessionId>,
}

impl AgentProfileDeletionRuntimeEntryPage {
    #[must_use]
    pub fn entries(&self) -> &[AgentProfileDeletionRuntimeEntry] {
        &self.entries
    }

    /// Return the last row's Runtime Session ID when another page exists.
    #[must_use]
    pub const fn next_runtime_id(&self) -> Option<AgentProfileRuntimeSessionId> {
        self.next_runtime_id
    }
}

/// One ascending request-identity page of immutable Profile deletion intents.
/// No Profile lifecycle filter is applied, because retired Profiles may still
/// require reconciliation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AgentProfileDeletionIntentPage {
    intents: Vec<AgentProfileDeletionIntent>,
    next_request_id: Option<Uuid>,
}

impl AgentProfileDeletionIntentPage {
    #[must_use]
    pub fn intents(&self) -> &[AgentProfileDeletionIntent] {
        &self.intents
    }

    /// Return the last row's request ID when more rows exist, for use as the
    /// next `after_request_id` cursor.
    #[must_use]
    pub const fn next_request_id(&self) -> Option<Uuid> {
        self.next_request_id
    }
}

pub(super) fn create_schema(client: &mut impl GenericClient) -> Result<(), AgentProfileError> {
    client
        .batch_execute(PROFILE_DELETION_REQUESTS_TABLE_SQL)
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile deletion query",
                &error,
            ))
        })?;
    Ok(())
}

pub(super) fn create_manifest_schema(
    client: &mut impl GenericClient,
) -> Result<(), AgentProfileError> {
    client
        .batch_execute(PROFILE_DELETION_MANIFESTS_TABLE_SQL)
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile deletion query",
                &error,
            ))
        })?;
    client
        .batch_execute(PROFILE_DELETION_RUNTIME_ENTRIES_TABLE_SQL)
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile deletion query",
                &error,
            ))
        })?;
    Ok(())
}

pub(super) fn validate_schema(client: &mut impl GenericClient) -> Result<(), AgentProfileError> {
    validate_table_exists(client, "agent_profile_deletion_requests")?;
    validate_table_exists(client, "agent_profile_deletion_manifests")?;
    validate_table_exists(client, "agent_profile_deletion_runtime_entries")
}

impl AgentProfileCatalog {
    /// Record the durable Sessions-side deletion intent and stop fresh Profile
    /// admission in the same transaction. A successful return says nothing
    /// about provider-side deletion; that proof is owned by the orchestrator
    /// and Operations saga.
    ///
    /// Replays match request ID, Profile ID, and expected revision. The first
    /// committed timestamp is retained and returned when a retry supplies a
    /// later observation time. Already Disabled or Retired Profiles are valid
    /// targets and keep their existing lifecycle revision.
    ///
    /// # Errors
    /// Rejects missing Profiles, stale revisions, a regressed timestamp,
    /// conflicting request replay, an existing deletion request under another
    /// identity, retired provider metadata/runtime targets, or PostgreSQL errors.
    pub fn begin_profile_deletion(
        &mut self,
        command: &AgentProfileDeletionCommand,
    ) -> Result<AgentProfileDeletionIntent, AgentProfileError> {
        let command = *command;
        self.worker.exec(move |client| {
            let mut transaction = client.transaction().map_err(|error| {
                AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                    "profile deletion query",
                    &error,
                ))
            })?;
            if let Some(existing) = load_intent_by_request(&mut transaction, command.request_id)? {
                if existing.profile_id != command.profile_id
                    || existing.expected_profile_revision != command.expected_profile_revision
                {
                    return Err(AgentProfileError::ProfileDeletionRequestReplayConflict(
                        command.request_id,
                    ));
                }
                transaction.commit().map_err(|error| {
                    AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                        "profile deletion query",
                        &error,
                    ))
                })?;
                return Ok(existing);
            }
            if let Some(existing) = load_intent_by_profile(&mut transaction, command.profile_id)? {
                return Err(AgentProfileError::ProfileDeletionAlreadyRequested {
                    profile_id: command.profile_id,
                    request_id: existing.request_id,
                });
            }
            let profile = load_profile_for_update(&mut transaction, command.profile_id)?
                .ok_or(AgentProfileError::ProfileMissing(command.profile_id))?;
            ensure_local_providerless_deletion_target(&mut transaction, &profile)?;
            super::home_acceptance::ensure_unpinned(&mut transaction, profile.id())?;
            if profile.revision() != command.expected_profile_revision {
                return Err(AgentProfileError::ProfileRevisionConflict {
                    profile_id: command.profile_id,
                    expected: command.expected_profile_revision.get(),
                    actual: profile.revision().get(),
                });
            }
            if command.requested_at < profile.updated_at() {
                return Err(AgentProfileError::ProfileClockRegression {
                    profile_id: command.profile_id,
                    expected_at_least: profile.updated_at().get(),
                    observed: command.requested_at.get(),
                });
            }

            let barrier_profile_revision =
                apply_deletion_barrier(&mut transaction, &profile, command.requested_at)?;
            let intent = AgentProfileDeletionIntent {
                request_id: command.request_id,
                profile_id: command.profile_id,
                expected_profile_revision: command.expected_profile_revision,
                barrier_profile_revision,
                requested_at: command.requested_at,
            };
            insert_deletion_intent(&mut transaction, intent)?;
            transaction.commit().map_err(|error| {
                AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                    "profile deletion query",
                    &error,
                ))
            })?;
            Ok(intent)
        })
    }

    /// Read one durable deletion intent by its exact request identity.
    ///
    /// # Errors
    /// Returns corrupt-row or PostgreSQL errors.
    pub fn profile_deletion_intent(
        &self,
        request_id: Uuid,
    ) -> Result<Option<AgentProfileDeletionIntent>, AgentProfileError> {
        self.worker
            .exec(move |client| load_intent_by_request(client, request_id))
    }

    /// Read the single durable deletion intent for one Profile, if requested.
    ///
    /// # Errors
    /// Returns corrupt-row or PostgreSQL errors.
    pub fn profile_deletion_intent_for_profile(
        &self,
        profile_id: AgentProfileId,
    ) -> Result<Option<AgentProfileDeletionIntent>, AgentProfileError> {
        self.worker
            .exec(move |client| load_intent_by_profile(client, profile_id))
    }

    /// Read all immutable deletion intents in bounded ascending request-ID
    /// pages. The cursor is keyset-based and does not freeze an inventory: an
    /// intent inserted below the cursor during a scan appears on a later scan
    /// restarted with `None`.
    ///
    /// # Errors
    /// Rejects a nil cursor or limit outside 1..=32, and returns corrupt-row
    /// or PostgreSQL errors.
    pub fn profile_deletion_intents_page(
        &self,
        after_request_id: Option<Uuid>,
        limit: u32,
    ) -> Result<AgentProfileDeletionIntentPage, AgentProfileError> {
        if after_request_id.is_some_and(|id| id.is_nil()) {
            return Err(AgentProfileError::InvalidIdentity(
                "profile_deletion_request_cursor",
            ));
        }
        let page_size = match usize::try_from(limit) {
            Ok(page_size) if (1..=MAX_PROFILE_DELETION_INTENTS_PER_PAGE).contains(&page_size) => {
                page_size
            }
            _ => {
                return Err(AgentProfileError::ProfileDeletionIntentPageLimit {
                    actual: limit,
                    maximum: MAX_PROFILE_DELETION_INTENTS_PER_PAGE,
                });
            }
        };
        self.worker
            .exec(move |client| profile_deletion_intents_page(client, after_request_id, page_size))
    }

    /// Freeze the complete Runtime Session inventory for one already persisted
    /// deletion intent. The host must first establish the Operations-side
    /// quiescence barrier. This operation copies every local Runtime row in one
    /// transaction and does not accept a caller-provided target list.
    ///
    /// # Errors
    /// Rejects missing intent/Profile, an Active Profile, stale revisions,
    /// provider-bound Profiles/runtime targets, clock regression, replay
    /// conflict, or persistence errors.
    pub fn freeze_profile_deletion_targets(
        &mut self,
        request_id: Uuid,
        expected_profile_revision: AgentProfileRevision,
        frozen_at: TimestampMillis,
    ) -> Result<AgentProfileDeletionManifest, AgentProfileError> {
        if request_id.is_nil() {
            return Err(AgentProfileError::InvalidIdentity(
                "profile_deletion_request_id",
            ));
        }
        self.worker.exec(move |client| {
            let mut transaction = client.transaction().map_err(|error| {
                AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                    "profile deletion query",
                    &error,
                ))
            })?;
            if let Some(existing) = load_manifest_by_request(&mut transaction, request_id)? {
                if existing.profile_revision_at_freeze != expected_profile_revision {
                    return Err(AgentProfileError::ProfileDeletionManifestReplayConflict(
                        request_id,
                    ));
                }
                transaction.commit().map_err(|error| {
                    AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                        "profile deletion query",
                        &error,
                    ))
                })?;
                return Ok(existing);
            }
            let manifest = freeze_manifest_in_transaction(
                &mut transaction,
                request_id,
                expected_profile_revision,
                frozen_at,
            )?;
            transaction.commit().map_err(|error| {
                AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                    "profile deletion query",
                    &error,
                ))
            })?;
            Ok(manifest)
        })
    }

    /// Read one immutable frozen manifest by its deletion request identity.
    ///
    /// # Errors
    /// Returns corrupt-row or PostgreSQL errors.
    pub fn profile_deletion_manifest(
        &self,
        request_id: Uuid,
    ) -> Result<Option<AgentProfileDeletionManifest>, AgentProfileError> {
        self.worker
            .exec(move |client| load_manifest_by_request(client, request_id))
    }

    /// Validate the complete frozen inventory in one read snapshot.
    ///
    /// # Errors
    /// Rejects missing rows, changed target identities, malformed entries or counts.
    pub fn validate_profile_deletion_manifest_entries(
        &self,
        request_id: Uuid,
    ) -> Result<(), AgentProfileError> {
        self.worker.exec(move |client| {
            let mut transaction = client.transaction().map_err(|error| {
                AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                    "profile deletion query",
                    &error,
                ))
            })?;
            let manifest = load_manifest_by_request(&mut transaction, request_id)?.ok_or(
                AgentProfileError::ProfileDeletionManifestMissing(request_id),
            )?;
            validate_manifest_inventory(&mut transaction, manifest)?;
            transaction.commit().map_err(|error| {
                AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                    "profile deletion query",
                    &error,
                ))
            })?;
            Ok(())
        })
    }

    /// Read one exact frozen Runtime entry without scanning preceding pages.
    ///
    /// # Errors
    /// Rejects a missing manifest and returns corrupt-row or PostgreSQL errors.
    /// A missing entry within an existing manifest returns None.
    pub fn profile_deletion_runtime_entry(
        &self,
        request_id: Uuid,
        runtime_session_id: AgentProfileRuntimeSessionId,
    ) -> Result<Option<AgentProfileDeletionRuntimeEntry>, AgentProfileError> {
        self.worker.exec(move |client| {
            let manifest = load_manifest_by_request(client, request_id)?.ok_or(
                AgentProfileError::ProfileDeletionManifestMissing(request_id),
            )?;
            let req_bytes = request_id.into_bytes();
            let runtime_bytes = runtime_session_id.into_uuid().into_bytes();
            let raw = client
                .query_opt(
                    SELECT_RUNTIME_ENTRY_SQL,
                    &[&req_bytes.as_slice(), &runtime_bytes.as_slice()],
                )
                .map_err(|error| {
                    AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                        "profile deletion query",
                        &error,
                    ))
                })?
                .map(|row| RawDeletionRuntimeEntry {
                    runtime_session_id: row.get(0),
                    provider_family: row.get(1),
                    provider_conversation_id: row.get(2),
                    original_state: row.get(3),
                    original_revision: row.get(4),
                });
            raw.as_ref()
                .map(|row| decode_runtime_entry(manifest, row))
                .transpose()
        })
    }

    /// Read the complete frozen Runtime Session inventory in bounded UUID-keyset
    /// pages.
    ///
    /// # Errors
    /// Rejects a missing manifest or a limit outside 1..=32, and returns
    /// corrupt-row or PostgreSQL errors.
    pub fn profile_deletion_runtime_entries_page(
        &self,
        request_id: Uuid,
        after_runtime_id: Option<AgentProfileRuntimeSessionId>,
        limit: u32,
    ) -> Result<AgentProfileDeletionRuntimeEntryPage, AgentProfileError> {
        let page_size = match usize::try_from(limit) {
            Ok(page_size)
                if (1..=MAX_PROFILE_DELETION_RUNTIME_ENTRIES_PER_PAGE).contains(&page_size) =>
            {
                page_size
            }
            _ => {
                return Err(AgentProfileError::ProfileDeletionEntryPageLimit {
                    actual: limit,
                    maximum: MAX_PROFILE_DELETION_RUNTIME_ENTRIES_PER_PAGE,
                });
            }
        };
        self.worker.exec(move |client| {
            let manifest = load_manifest_by_request(client, request_id)?.ok_or(
                AgentProfileError::ProfileDeletionManifestMissing(request_id),
            )?;
            deletion_runtime_entries_page(client, manifest, after_runtime_id, page_size)
        })
    }

    /// Finalize local deletion for an Unbound Profile with an empty Runtime
    /// inventory.
    ///
    /// # Errors
    /// Rejects missing manifests/Profiles, an Active Profile, a regressed
    /// completion clock, legacy provider targets, revision overflow, or
    /// persistence errors.
    pub fn finish_profile_deletion(
        &mut self,
        request_id: Uuid,
        completed_at: TimestampMillis,
    ) -> Result<AgentProfileDeletionManifest, AgentProfileError> {
        if request_id.is_nil() {
            return Err(AgentProfileError::InvalidIdentity(
                "profile_deletion_request_id",
            ));
        }
        self.worker.exec(move |client| {
            let mut transaction = client.transaction().map_err(|error| {
                AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                    "profile deletion query",
                    &error,
                ))
            })?;
            let manifest = load_manifest_by_request(&mut transaction, request_id)?.ok_or(
                AgentProfileError::ProfileDeletionManifestMissing(request_id),
            )?;
            validate_manifest_inventory(&mut transaction, manifest)?;
            if manifest.completed_at.is_some() {
                transaction.commit().map_err(|error| {
                    AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                        "profile deletion query",
                        &error,
                    ))
                })?;
                return Ok(manifest);
            }
            let profile = load_profile_for_update(&mut transaction, manifest.profile_id)?
                .ok_or(AgentProfileError::ProfileMissing(manifest.profile_id))?;
            if profile.provider_family() != AgentProfileProviderFamily::Unbound
                || manifest.runtime_entry_count() != 0
            {
                return Err(AgentProfileError::ProviderRetired);
            }
            let completed =
                finish_manifest_in_transaction(&mut transaction, manifest, completed_at)?;
            transaction.commit().map_err(|error| {
                AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                    "profile deletion query",
                    &error,
                ))
            })?;
            Ok(completed)
        })
    }
}

fn validate_manifest_inventory(
    client: &mut impl GenericClient,
    manifest: AgentProfileDeletionManifest,
) -> Result<(), AgentProfileError> {
    let intent = load_intent_by_request(client, manifest.request_id)?
        .ok_or(AgentProfileError::Corrupt("frozen deletion intent missing"))?;
    if manifest.profile_id != intent.profile_id
        || manifest.profile_revision_at_freeze < intent.barrier_profile_revision
        || manifest.frozen_at < intent.requested_at
    {
        return Err(AgentProfileError::Corrupt(
            "frozen deletion intent fence changed",
        ));
    }
    let req_bytes = manifest.request_id.into_bytes();
    let rows = client
        .query(VALIDATE_MANIFEST_INVENTORY_SQL, &[&req_bytes.as_slice()])
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile deletion query",
                &error,
            ))
        })?;
    let mut counts = [0_u64; 3];
    for row in rows {
        let raw = RawDeletionRuntimeEntry {
            runtime_session_id: row.get(0),
            provider_family: row.get(1),
            provider_conversation_id: row.get(2),
            original_state: row.get(3),
            original_revision: row.get(4),
        };
        let entry = decode_runtime_entry(manifest, &raw)?;
        let current_profile: Option<Vec<u8>> = row.get(5);
        let current_family: Option<i64> = row.get(6);
        let current_conversation: Option<String> = row.get(7);
        let current_revision: Option<i64> = row.get(8);
        if current_profile.as_deref() != Some(manifest.profile_id.into_uuid().as_bytes())
            || current_family != Some(raw.provider_family)
            || current_conversation != raw.provider_conversation_id
            || current_revision.is_none_or(|revision| revision < raw.original_revision)
        {
            return Err(AgentProfileError::Corrupt(
                "frozen deletion Runtime identity changed",
            ));
        }
        counts[0] = counts[0]
            .checked_add(1)
            .ok_or(AgentProfileError::Corrupt("deletion inventory count"))?;
        let kind = if matches!(
            entry.target(),
            AgentProfileDeletionRuntimeTarget::NoLinkedTarget
        ) {
            2
        } else {
            1
        };
        counts[kind] = counts[kind]
            .checked_add(1)
            .ok_or(AgentProfileError::Corrupt("deletion inventory count"))?;
    }
    if counts
        != [
            manifest.runtime_entry_count,
            manifest.linked_target_count,
            manifest.no_linked_target_count,
        ]
    {
        return Err(AgentProfileError::Corrupt(
            "frozen deletion inventory is incomplete",
        ));
    }
    Ok(())
}

fn ensure_local_providerless_deletion_target(
    client: &mut impl GenericClient,
    profile: &super::AgentProfile,
) -> Result<(), AgentProfileError> {
    if profile.provider_family() != AgentProfileProviderFamily::Unbound {
        return Err(AgentProfileError::ProviderRetired);
    }
    let profile_bytes = profile.id().into_uuid().into_bytes();
    let has_runtime_targets: bool = client
        .query_one(HAS_RUNTIME_TARGETS_SQL, &[&profile_bytes.as_slice()])
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile deletion query",
                &error,
            ))
        })?
        .get(0);
    if has_runtime_targets {
        return Err(AgentProfileError::ProviderRetired);
    }
    Ok(())
}

#[derive(Debug)]
struct RawProfileDeletionIntent {
    request_id: Vec<u8>,
    profile_id: Vec<u8>,
    expected_profile_revision: i64,
    barrier_profile_revision: i64,
    requested_at: i64,
}

fn load_intent_by_request(
    client: &mut impl GenericClient,
    request_id: Uuid,
) -> Result<Option<AgentProfileDeletionIntent>, AgentProfileError> {
    load_intent(client, "request_id", request_id.as_bytes())
}

fn load_intent_by_profile(
    client: &mut impl GenericClient,
    profile_id: AgentProfileId,
) -> Result<Option<AgentProfileDeletionIntent>, AgentProfileError> {
    load_intent(client, "profile_id", profile_id.into_uuid().as_bytes())
}

fn load_intent(
    client: &mut impl GenericClient,
    key_column: &'static str,
    key: &[u8],
) -> Result<Option<AgentProfileDeletionIntent>, AgentProfileError> {
    let sql = match key_column {
        "request_id" => SELECT_INTENT_BY_REQUEST_SQL,
        "profile_id" => SELECT_INTENT_BY_PROFILE_SQL,
        _ => return Err(AgentProfileError::Corrupt("deletion intent lookup key")),
    };
    let raw = client
        .query_opt(sql, &[&key])
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile deletion query",
                &error,
            ))
        })?
        .map(|row| RawProfileDeletionIntent {
            request_id: row.get(0),
            profile_id: row.get(1),
            expected_profile_revision: row.get(2),
            barrier_profile_revision: row.get(3),
            requested_at: row.get(4),
        });
    raw.as_ref().map(decode_intent).transpose()
}

fn profile_deletion_intents_page(
    client: &mut impl GenericClient,
    after_request_id: Option<Uuid>,
    page_size: usize,
) -> Result<AgentProfileDeletionIntentPage, AgentProfileError> {
    let lookahead_limit = i64::try_from(page_size + 1)
        .map_err(|_| AgentProfileError::Corrupt("Profile deletion intent page bound"))?;
    let after_request_id = after_request_id.map(|id| id.as_bytes().to_vec());
    let mut rows: Vec<RawProfileDeletionIntent> = client
        .query(
            SELECT_INTENTS_PAGE_SQL,
            &[&after_request_id.as_deref(), &lookahead_limit],
        )
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile deletion query",
                &error,
            ))
        })?
        .into_iter()
        .map(|row| RawProfileDeletionIntent {
            request_id: row.get(0),
            profile_id: row.get(1),
            expected_profile_revision: row.get(2),
            barrier_profile_revision: row.get(3),
            requested_at: row.get(4),
        })
        .collect();
    let has_more = rows.len() > page_size;
    let next_request_id = if has_more {
        let id = decode_uuid(
            "profile_deletion_request_id",
            &rows[page_size - 1].request_id,
        )?;
        if id.is_nil() {
            return Err(AgentProfileError::Corrupt(
                "nil Profile deletion request id",
            ));
        }
        Some(id)
    } else {
        None
    };
    rows.truncate(page_size);
    let intents = rows
        .iter()
        .map(decode_intent)
        .collect::<Result<Vec<_>, _>>()?;
    Ok(AgentProfileDeletionIntentPage {
        intents,
        next_request_id,
    })
}

fn decode_intent(
    raw: &RawProfileDeletionIntent,
) -> Result<AgentProfileDeletionIntent, AgentProfileError> {
    let request_id = decode_uuid("profile_deletion_request_id", &raw.request_id)?;
    if request_id.is_nil() {
        return Err(AgentProfileError::Corrupt(
            "nil Profile deletion request id",
        ));
    }
    Ok(AgentProfileDeletionIntent {
        request_id,
        profile_id: AgentProfileId::from_uuid(decode_uuid(
            "profile_deletion_profile_id",
            &raw.profile_id,
        )?)?,
        expected_profile_revision: AgentProfileRevision::new(raw.expected_profile_revision)?,
        barrier_profile_revision: AgentProfileRevision::new(raw.barrier_profile_revision)?,
        requested_at: TimestampMillis::new(raw.requested_at)?,
    })
}

#[derive(Debug)]
struct RawDeletionManifest {
    request_id: Vec<u8>,
    profile_id: Vec<u8>,
    profile_revision_at_freeze: i64,
    frozen_at: i64,
    completed_at: Option<i64>,
    runtime_entry_count: i64,
    linked_target_count: i64,
    no_linked_target_count: i64,
}

fn load_manifest_by_request(
    client: &mut impl GenericClient,
    request_id: Uuid,
) -> Result<Option<AgentProfileDeletionManifest>, AgentProfileError> {
    let req_bytes = request_id.into_bytes();
    let raw = client
        .query_opt(SELECT_MANIFEST_BY_REQUEST_SQL, &[&req_bytes.as_slice()])
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile deletion query",
                &error,
            ))
        })?
        .map(|row| RawDeletionManifest {
            request_id: row.get(0),
            profile_id: row.get(1),
            profile_revision_at_freeze: row.get(2),
            frozen_at: row.get(3),
            completed_at: row.get(4),
            runtime_entry_count: row.get(5),
            linked_target_count: row.get(6),
            no_linked_target_count: row.get(7),
        });
    raw.as_ref().map(decode_manifest).transpose()
}

fn decode_manifest(
    raw: &RawDeletionManifest,
) -> Result<AgentProfileDeletionManifest, AgentProfileError> {
    let request_id = decode_uuid("profile_deletion_manifest_request_id", &raw.request_id)?;
    if request_id.is_nil() {
        return Err(AgentProfileError::Corrupt(
            "nil Profile deletion manifest request id",
        ));
    }
    let frozen_at = TimestampMillis::new(raw.frozen_at)?;
    let completed_at = raw.completed_at.map(TimestampMillis::new).transpose()?;
    let runtime_entry_count = decode_entry_count(raw.runtime_entry_count)?;
    let linked_target_count = decode_entry_count(raw.linked_target_count)?;
    let no_linked_target_count = decode_entry_count(raw.no_linked_target_count)?;
    if linked_target_count.checked_add(no_linked_target_count) != Some(runtime_entry_count)
        || completed_at.is_some_and(|completed| completed < frozen_at)
    {
        return Err(AgentProfileError::Corrupt(
            "Profile deletion manifest counts or timestamps",
        ));
    }
    Ok(AgentProfileDeletionManifest {
        request_id,
        profile_id: AgentProfileId::from_uuid(decode_uuid(
            "profile_deletion_manifest_profile_id",
            &raw.profile_id,
        )?)?,
        profile_revision_at_freeze: AgentProfileRevision::new(raw.profile_revision_at_freeze)?,
        frozen_at,
        completed_at,
        runtime_entry_count,
        linked_target_count,
        no_linked_target_count,
    })
}

fn decode_entry_count(value: i64) -> Result<u64, AgentProfileError> {
    u64::try_from(value).map_err(|_| AgentProfileError::Corrupt("negative deletion entry count"))
}

#[derive(Debug)]
struct RuntimeEntryStats {
    total: i64,
    linked: i64,
    unlinked: i64,
    max_last_seen: i64,
}

fn runtime_entry_stats(
    client: &mut impl GenericClient,
    profile_id: AgentProfileId,
) -> Result<RuntimeEntryStats, AgentProfileError> {
    let profile_bytes = profile_id.into_uuid().into_bytes();
    let row = client
        .query_one(RUNTIME_ENTRY_STATS_SQL, &[&profile_bytes.as_slice()])
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile deletion query",
                &error,
            ))
        })?;
    let stats = RuntimeEntryStats {
        total: row.get(0),
        linked: row.get(1),
        unlinked: row.get(2),
        max_last_seen: row.get(3),
    };
    if stats.total < 0
        || stats.linked < 0
        || stats.unlinked < 0
        || stats.linked.checked_add(stats.unlinked) != Some(stats.total)
    {
        return Err(AgentProfileError::Corrupt(
            "Profile deletion Runtime Session counts",
        ));
    }
    Ok(stats)
}

fn freeze_manifest_in_transaction(
    client: &mut impl GenericClient,
    request_id: Uuid,
    expected_profile_revision: AgentProfileRevision,
    frozen_at: TimestampMillis,
) -> Result<AgentProfileDeletionManifest, AgentProfileError> {
    let intent = load_intent_by_request(client, request_id)?
        .ok_or(AgentProfileError::ProfileDeletionIntentMissing(request_id))?;
    let profile = load_profile_for_update(client, intent.profile_id)?
        .ok_or(AgentProfileError::ProfileMissing(intent.profile_id))?;
    ensure_local_providerless_deletion_target(client, &profile)?;
    if profile.revision() != expected_profile_revision {
        return Err(AgentProfileError::ProfileRevisionConflict {
            profile_id: intent.profile_id,
            expected: expected_profile_revision.get(),
            actual: profile.revision().get(),
        });
    }
    if profile.lifecycle_state() == AgentProfileLifecycleState::Active {
        return Err(AgentProfileError::Corrupt(
            "deletion manifest requires inactive Profile",
        ));
    }
    let stats = runtime_entry_stats(client, intent.profile_id)?;
    let latest_required_time = profile
        .updated_at()
        .get()
        .max(stats.max_last_seen)
        .max(intent.requested_at().get());
    if frozen_at.get() < latest_required_time {
        return Err(AgentProfileError::ProfileClockRegression {
            profile_id: intent.profile_id,
            expected_at_least: latest_required_time,
            observed: frozen_at.get(),
        });
    }
    let manifest = AgentProfileDeletionManifest {
        request_id,
        profile_id: intent.profile_id,
        profile_revision_at_freeze: expected_profile_revision,
        frozen_at,
        completed_at: None,
        runtime_entry_count: decode_entry_count(stats.total)?,
        linked_target_count: decode_entry_count(stats.linked)?,
        no_linked_target_count: decode_entry_count(stats.unlinked)?,
    };
    let req_bytes = manifest.request_id.into_bytes();
    let prof_bytes = manifest.profile_id.into_uuid().into_bytes();
    let freeze_rev = manifest.profile_revision_at_freeze.get();
    let frozen_at_ms = manifest.frozen_at.get();
    client
        .execute(
            INSERT_MANIFEST_SQL,
            &[
                &req_bytes.as_slice(),
                &prof_bytes.as_slice(),
                &freeze_rev,
                &frozen_at_ms,
                &stats.total,
                &stats.linked,
                &stats.unlinked,
            ],
        )
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile deletion query",
                &error,
            ))
        })?;
    let inserted = client
        .execute(
            FREEZE_RUNTIME_ENTRIES_SQL,
            &[&req_bytes.as_slice(), &prof_bytes.as_slice()],
        )
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile deletion query",
                &error,
            ))
        })?;
    if i64::try_from(inserted).ok() != Some(stats.total) {
        return Err(AgentProfileError::Corrupt(
            "Profile deletion Runtime Session freeze count changed",
        ));
    }
    Ok(manifest)
}

#[derive(Debug)]
struct RawDeletionRuntimeEntry {
    runtime_session_id: Vec<u8>,
    provider_family: i64,
    provider_conversation_id: Option<String>,
    original_state: i64,
    original_revision: i64,
}

fn decode_runtime_entry(
    manifest: AgentProfileDeletionManifest,
    raw: &RawDeletionRuntimeEntry,
) -> Result<AgentProfileDeletionRuntimeEntry, AgentProfileError> {
    validate_optional_text(
        "provider_conversation_id",
        raw.provider_conversation_id.as_deref(),
        MAX_PROVIDER_CONVERSATION_ID_BYTES,
    )?;
    let target = match raw.provider_conversation_id.as_deref() {
        Some(conversation_id) => AgentProfileDeletionRuntimeTarget::LinkedProviderConversation {
            conversation_id: conversation_id.to_owned(),
        },
        None => AgentProfileDeletionRuntimeTarget::NoLinkedTarget,
    };
    Ok(AgentProfileDeletionRuntimeEntry {
        request_id: manifest.request_id,
        profile_id: manifest.profile_id,
        runtime_session_id: AgentProfileRuntimeSessionId::from_uuid(decode_uuid(
            "deletion_runtime_session_id",
            &raw.runtime_session_id,
        )?)?,
        provider_family: decode_provider(raw.provider_family)?,
        target,
        original_revision: AgentProfileRuntimeSessionRevision::new(raw.original_revision)?,
        original_state: decode_runtime_state(raw.original_state)?,
    })
}

fn deletion_runtime_entries_page(
    client: &mut impl GenericClient,
    manifest: AgentProfileDeletionManifest,
    after_runtime_id: Option<AgentProfileRuntimeSessionId>,
    page_size: usize,
) -> Result<AgentProfileDeletionRuntimeEntryPage, AgentProfileError> {
    let limit = i64::try_from(page_size + 1)
        .map_err(|_| AgentProfileError::Corrupt("deletion Runtime entry page bound"))?;
    let req_bytes = manifest.request_id.into_bytes();
    let after = after_runtime_id.map(|id| id.into_uuid().as_bytes().to_vec());
    let mut rows: Vec<RawDeletionRuntimeEntry> = client
        .query(
            SELECT_RUNTIME_ENTRIES_PAGE_SQL,
            &[&req_bytes.as_slice(), &after.as_deref(), &limit],
        )
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile deletion query",
                &error,
            ))
        })?
        .into_iter()
        .map(|row| RawDeletionRuntimeEntry {
            runtime_session_id: row.get(0),
            provider_family: row.get(1),
            provider_conversation_id: row.get(2),
            original_state: row.get(3),
            original_revision: row.get(4),
        })
        .collect();
    let has_more = rows.len() > page_size;
    let next_runtime_id = if has_more {
        Some(AgentProfileRuntimeSessionId::from_uuid(decode_uuid(
            "deletion_runtime_session_id",
            &rows[page_size - 1].runtime_session_id,
        )?)?)
    } else {
        None
    };
    rows.truncate(page_size);
    let entries = rows
        .iter()
        .map(|row| decode_runtime_entry(manifest, row))
        .collect::<Result<Vec<_>, _>>()?;
    Ok(AgentProfileDeletionRuntimeEntryPage {
        entries,
        next_runtime_id,
    })
}

#[derive(Debug)]
struct FrozenRuntimeStats {
    total: i64,
    max_last_seen: i64,
    non_closed: i64,
}

fn frozen_runtime_stats(
    client: &mut impl GenericClient,
    manifest: AgentProfileDeletionManifest,
) -> Result<FrozenRuntimeStats, AgentProfileError> {
    let closed_state = encode_runtime_state(AgentProfileRuntimeSessionState::Closed);
    let req_bytes = manifest.request_id.into_bytes();
    let prof_bytes = manifest.profile_id.into_uuid().into_bytes();
    let row = client
        .query_one(
            FROZEN_RUNTIME_STATS_SQL,
            &[&req_bytes.as_slice(), &closed_state, &prof_bytes.as_slice()],
        )
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile deletion query",
                &error,
            ))
        })?;
    let stats = FrozenRuntimeStats {
        total: row.get(0),
        max_last_seen: row.get(1),
        non_closed: row.get(2),
    };
    if stats.total < 0 || stats.non_closed < 0 {
        return Err(AgentProfileError::Corrupt(
            "negative frozen Runtime Session count",
        ));
    }
    Ok(stats)
}

fn finish_manifest_in_transaction(
    client: &mut impl GenericClient,
    manifest: AgentProfileDeletionManifest,
    completed_at: TimestampMillis,
) -> Result<AgentProfileDeletionManifest, AgentProfileError> {
    let intent = load_intent_by_request(client, manifest.request_id)?.ok_or(
        AgentProfileError::ProfileDeletionIntentMissing(manifest.request_id),
    )?;
    if intent.profile_id() != manifest.profile_id {
        return Err(AgentProfileError::Corrupt(
            "Profile deletion manifest intent scope",
        ));
    }
    let profile = load_profile_for_update(client, manifest.profile_id)?
        .ok_or(AgentProfileError::ProfileMissing(manifest.profile_id))?;
    ensure_local_providerless_deletion_target(client, &profile)?;
    if profile.lifecycle_state() == AgentProfileLifecycleState::Active {
        return Err(AgentProfileError::Corrupt(
            "deletion completion requires inactive Profile",
        ));
    }
    let stats = frozen_runtime_stats(client, manifest)?;
    if i64::try_from(manifest.runtime_entry_count).ok() != Some(stats.total) {
        return Err(AgentProfileError::Corrupt(
            "frozen Runtime Session inventory changed",
        ));
    }
    let earliest_completion = manifest
        .frozen_at
        .get()
        .max(profile.updated_at().get())
        .max(stats.max_last_seen)
        .max(intent.requested_at().get());
    if completed_at.get() < earliest_completion {
        return Err(AgentProfileError::ProfileClockRegression {
            profile_id: manifest.profile_id,
            expected_at_least: earliest_completion,
            observed: completed_at.get(),
        });
    }
    ensure_frozen_runtime_revision_capacity(client, manifest)?;
    close_frozen_runtime_entries(client, manifest, completed_at, stats.non_closed)?;
    retire_manifest_profile(client, &profile, completed_at)?;
    mark_manifest_completed(client, manifest.request_id, completed_at)?;
    Ok(AgentProfileDeletionManifest {
        completed_at: Some(completed_at),
        ..manifest
    })
}

fn ensure_frozen_runtime_revision_capacity(
    client: &mut impl GenericClient,
    manifest: AgentProfileDeletionManifest,
) -> Result<(), AgentProfileError> {
    let closed_state = encode_runtime_state(AgentProfileRuntimeSessionState::Closed);
    let req_bytes = manifest.request_id.into_bytes();
    let prof_bytes = manifest.profile_id.into_uuid().into_bytes();
    let max_rev = i64::MAX;
    let revision_maxed: bool = client
        .query_one(
            HAS_MAX_REVISION_RUNTIME_ENTRY_SQL,
            &[
                &req_bytes.as_slice(),
                &prof_bytes.as_slice(),
                &closed_state,
                &max_rev,
            ],
        )
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile deletion query",
                &error,
            ))
        })?
        .get(0);
    if revision_maxed {
        return Err(AgentProfileError::RuntimeSessionRevisionOverflow);
    }
    Ok(())
}

fn close_frozen_runtime_entries(
    client: &mut impl GenericClient,
    manifest: AgentProfileDeletionManifest,
    completed_at: TimestampMillis,
    expected_changed: i64,
) -> Result<(), AgentProfileError> {
    let closed_state = encode_runtime_state(AgentProfileRuntimeSessionState::Closed);
    let completed_at_ms = completed_at.get();
    let req_bytes = manifest.request_id.into_bytes();
    let prof_bytes = manifest.profile_id.into_uuid().into_bytes();
    let changed = client
        .execute(
            CLOSE_FROZEN_RUNTIME_ENTRIES_SQL,
            &[
                &closed_state,
                &completed_at_ms,
                &req_bytes.as_slice(),
                &prof_bytes.as_slice(),
            ],
        )
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile deletion query",
                &error,
            ))
        })?;
    if i64::try_from(changed).ok() != Some(expected_changed) {
        return Err(AgentProfileError::Corrupt(
            "frozen Runtime Session close count changed",
        ));
    }
    Ok(())
}

fn retire_manifest_profile(
    client: &mut impl GenericClient,
    profile: &super::AgentProfile,
    completed_at: TimestampMillis,
) -> Result<(), AgentProfileError> {
    if profile.lifecycle_state() == AgentProfileLifecycleState::Retired {
        return Ok(());
    }
    let next_revision = AgentProfileRevision::new(
        profile
            .revision()
            .get()
            .checked_add(1)
            .ok_or(AgentProfileError::InvalidRevision(i64::MAX))?,
    )?;
    let retired = encode_lifecycle(AgentProfileLifecycleState::Retired);
    let disabled = encode_lifecycle(AgentProfileLifecycleState::Disabled);
    let completed_at_ms = completed_at.get();
    let next_rev = next_revision.get();
    let expected_rev = profile.revision().get();
    let prof_bytes = profile.id().into_uuid().into_bytes();
    let changed = client
        .execute(
            UPDATE_PROFILE_LIFECYCLE_CAS_SQL,
            &[
                &retired,
                &completed_at_ms,
                &next_rev,
                &prof_bytes.as_slice(),
                &expected_rev,
                &disabled,
            ],
        )
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile deletion query",
                &error,
            ))
        })?;
    if changed != 1 {
        return Err(AgentProfileError::Corrupt(
            "Profile deletion retirement compare-and-set",
        ));
    }
    Ok(())
}

fn apply_deletion_barrier(
    client: &mut impl GenericClient,
    profile: &super::AgentProfile,
    requested_at: TimestampMillis,
) -> Result<AgentProfileRevision, AgentProfileError> {
    match profile.lifecycle_state() {
        AgentProfileLifecycleState::Active => {
            let next = AgentProfileRevision::new(
                profile
                    .revision()
                    .get()
                    .checked_add(1)
                    .ok_or(AgentProfileError::InvalidRevision(i64::MAX))?,
            )?;
            let profile_bytes = profile.id().into_uuid().into_bytes();
            let disabled = encode_lifecycle(AgentProfileLifecycleState::Disabled);
            let active = encode_lifecycle(AgentProfileLifecycleState::Active);
            let requested_at_ms = requested_at.get();
            let next_rev = next.get();
            let expected_rev = profile.revision().get();
            let changed = client
                .execute(
                    UPDATE_PROFILE_LIFECYCLE_CAS_SQL,
                    &[
                        &disabled,
                        &requested_at_ms,
                        &next_rev,
                        &profile_bytes.as_slice(),
                        &expected_rev,
                        &active,
                    ],
                )
                .map_err(|error| {
                    AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                        "profile deletion query",
                        &error,
                    ))
                })?;
            if changed != 1 {
                return Err(AgentProfileError::Corrupt(
                    "Profile deletion barrier compare-and-set",
                ));
            }
            Ok(next)
        }
        AgentProfileLifecycleState::Disabled | AgentProfileLifecycleState::Retired => {
            Ok(profile.revision())
        }
    }
}

fn insert_deletion_intent(
    client: &mut impl GenericClient,
    intent: AgentProfileDeletionIntent,
) -> Result<(), AgentProfileError> {
    let req_bytes = intent.request_id.into_bytes();
    let prof_bytes = intent.profile_id.into_uuid().into_bytes();
    let expected_rev = intent.expected_profile_revision.get();
    let barrier_rev = intent.barrier_profile_revision.get();
    let requested_at = intent.requested_at.get();
    client
        .execute(
            INSERT_DELETION_REQUEST_SQL,
            &[
                &req_bytes.as_slice(),
                &prof_bytes.as_slice(),
                &expected_rev,
                &barrier_rev,
                &requested_at,
            ],
        )
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile deletion query",
                &error,
            ))
        })?;
    Ok(())
}

fn mark_manifest_completed(
    client: &mut impl GenericClient,
    request_id: Uuid,
    completed_at: TimestampMillis,
) -> Result<(), AgentProfileError> {
    let completed_at_ms = completed_at.get();
    let req_bytes = request_id.into_bytes();
    let changed = client
        .execute(
            MARK_MANIFEST_COMPLETED_SQL,
            &[&completed_at_ms, &req_bytes.as_slice()],
        )
        .map_err(|error| {
            AgentProfileError::Postgres(crate::pg_worker::redact_pg_error(
                "profile deletion query",
                &error,
            ))
        })?;
    if changed != 1 {
        return Err(AgentProfileError::Corrupt(
            "Profile deletion manifest completion compare-and-set",
        ));
    }
    Ok(())
}
