//! PostgreSQL authority for logical Agent session identities.
//!
//! A session is issued before a Workspace attachment exists. The base
//! `agent_sessions` table stores the opaque session identity, its idempotency
//! nonce, authenticated principal identity and lifecycle timestamps/revision.
//! A separate Home-acceptance table may pin one exact canonical take request
//! while the Session is held; its Workspace/route values remain opaque routing
//! references, never a second Activity or Goal authority. Neither table stores
//! transcripts, `ChatGPT` content or bearer secrets.

use std::fmt;

use forge_domain::{
    AgentSessionId, AgentSessionOpenOutcome, AgentSessionOpenRequestId, AgentSessionRecordParts,
    AgentSessionRevision, AgentSessionRevisionError, AgentSessionState,
    AgentSessionTransitionError, AuthenticatedPrincipal, DirectTokenId, OAuthGrantId,
    OpenAgentSession, RegisteredAgentSession, TimestampMillis, TimestampMillisError,
};
use postgres::GenericClient;
use thiserror::Error;
use uuid::Uuid;

use crate::pg_worker::{
    PgCatalogError, PgWorker, PgWorkerError, detail_has_fatal_sqlstate, is_unique_violation,
};

mod sql;
use sql::{
    ADVISORY_LOCK_SQL, AGENT_SESSIONS_INDEX_SQL, AGENT_SESSIONS_TABLE_EXISTS_SQL,
    AGENT_SESSIONS_TABLE_SQL, CLOSE_SESSION_SQL, INSERT_SESSION_SQL, LOAD_SESSION_FOR_UPDATE_SQL,
    LOAD_SESSION_SQL, MIGRATE_V1_TO_V2_SQL, PROBE_SESSION_CATALOG_SQL,
    SCHEMA_MIGRATIONS_EXISTS_SQL, SCHEMA_MIGRATIONS_TABLE_SQL, SELECT_BACKEND_PID_SQL,
    SELECT_SCHEMA_VERSION_SQL, SELECT_SESSION_ID_BY_REQUEST_ANY_PRINCIPAL_SQL,
    SELECT_SESSION_ID_BY_REQUEST_SQL, UPSERT_SCHEMA_VERSION_SQL,
};

/// Advisory lock / application identifier for the logical Agent session catalog.
pub const AGENT_SESSION_APPLICATION_ID: i64 = 0x4846_4153;
/// Canonical schema version for the logical Agent session catalog.
pub const AGENT_SESSION_SCHEMA_VERSION: i64 = 2;
const SCHEMA_COMPONENT: &str = "agent_sessions";
const SCHEMA_VERSION_I32: i32 = 2;
const UUID_BYTES: usize = 16;

/// PostgreSQL-backed app-global logical Agent session catalog.
pub struct AgentSessionCatalog {
    worker: PgWorker<AgentSessionCatalogError>,
}

impl fmt::Debug for AgentSessionCatalog {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AgentSessionCatalog")
            .finish_non_exhaustive()
    }
}

impl AgentSessionCatalog {
    /// Open the logical Agent session catalog on PostgreSQL, initializing its
    /// schema if not yet created.
    ///
    /// # Errors
    /// Rejects invalid connection URLs, connectivity failures, or incompatible
    /// schema versions.
    pub fn open(database_url: &str) -> Result<Self, AgentSessionCatalogError> {
        let worker = PgWorker::connect(database_url, "pg-agent-sessions", initialize_or_validate)?;
        Ok(Self { worker })
    }

    /// Open an already-initialized logical Agent session catalog without
    /// creating tables or mutating schema state. Returns `Ok(None)` when the
    /// session schema has not been initialized yet.
    ///
    /// # Errors
    /// Rejects invalid URLs, connectivity errors, damaged schemas, or
    /// unsupported schema versions.
    pub fn open_existing(database_url: &str) -> Result<Option<Self>, AgentSessionCatalogError> {
        let worker = PgWorker::connect_optional(
            database_url,
            "pg-agent-sessions-ro",
            validate_existing_without_init,
            || AgentSessionCatalogError::Schema("agent_sessions"),
        )?;
        Ok(worker.map(|worker| Self { worker }))
    }

    /// Alias preserved for read-only callers validating an existing catalog
    /// without schema creation or mutation.
    ///
    /// # Errors
    /// Rejects invalid URLs, connectivity errors, damaged schemas, or
    /// unsupported schema versions.
    pub fn open_existing_read_only(
        database_url: &str,
    ) -> Result<Option<Self>, AgentSessionCatalogError> {
        Self::open_existing(database_url)
    }

    /// Issue a new logical session, or return the durable session already
    /// associated with this principal and retry nonce. A retry may propose a
    /// different random ID; the first committed ID remains authoritative.
    ///
    /// # Errors
    /// Returns identity conflicts or PostgreSQL transaction errors.
    pub fn open_session(
        &mut self,
        command: &OpenAgentSession,
    ) -> Result<AgentSessionOpenOutcome, AgentSessionCatalogError> {
        let command = *command;
        self.worker.exec(move |client| {
            let mut transaction = client.transaction().map_err(|error| {
                AgentSessionCatalogError::Postgres(crate::pg_worker::redact_pg_error(
                    "session catalog query",
                    &error,
                ))
            })?;
            let (principal_kind, principal_id) = encode_principal(command.principal());
            let request_id = command.request_id().into_uuid().into_bytes();
            let existing_id = transaction
                .query_opt(
                    SELECT_SESSION_ID_BY_REQUEST_SQL,
                    &[
                        &principal_kind,
                        &principal_id.as_slice(),
                        &request_id.as_slice(),
                    ],
                )
                .map_err(|error| {
                    AgentSessionCatalogError::Postgres(crate::pg_worker::redact_pg_error(
                        "session catalog query",
                        &error,
                    ))
                })?
                .map(|row| row.get::<_, Vec<u8>>(0));

            if let Some(existing_id) = existing_id {
                let existing_id = decode_session_id(&existing_id, "session_id")?;
                let session = load_session(&mut transaction, existing_id)?
                    .ok_or(AgentSessionCatalogError::SessionMissing(existing_id))?;
                transaction.commit().map_err(|error| {
                    AgentSessionCatalogError::Postgres(crate::pg_worker::redact_pg_error(
                        "session catalog query",
                        &error,
                    ))
                })?;
                return Ok(AgentSessionOpenOutcome::new(session, false));
            }

            if load_session(&mut transaction, command.proposed_id())?.is_some() {
                return Err(AgentSessionCatalogError::SessionIdConflict(
                    command.proposed_id(),
                ));
            }
            let session = RegisteredAgentSession::open(
                command.proposed_id(),
                command.request_id(),
                command.principal(),
                command.observed_at(),
            );
            let inserted = insert_session(&mut transaction, &session)?;
            if inserted == 0 {
                let existing_id = transaction
                    .query_opt(
                        SELECT_SESSION_ID_BY_REQUEST_SQL,
                        &[
                            &principal_kind,
                            &principal_id.as_slice(),
                            &request_id.as_slice(),
                        ],
                    )
                    .map_err(|error| {
                        AgentSessionCatalogError::Postgres(crate::pg_worker::redact_pg_error(
                            "session catalog query",
                            &error,
                        ))
                    })?
                    .map(|row| row.get::<_, Vec<u8>>(0))
                    .ok_or(AgentSessionCatalogError::Integrity)?;
                let existing_id = decode_session_id(&existing_id, "session_id")?;
                let existing = load_session(&mut transaction, existing_id)?
                    .ok_or(AgentSessionCatalogError::SessionMissing(existing_id))?;
                transaction.commit().map_err(|error| {
                    AgentSessionCatalogError::Postgres(crate::pg_worker::redact_pg_error(
                        "session catalog query",
                        &error,
                    ))
                })?;
                return Ok(AgentSessionOpenOutcome::new(existing, false));
            }
            transaction.commit().map_err(|error| {
                AgentSessionCatalogError::Postgres(crate::pg_worker::redact_pg_error(
                    "session catalog query",
                    &error,
                ))
            })?;
            Ok(AgentSessionOpenOutcome::new(session, true))
        })
    }

    /// Resolve a session only when the supplied principal is its exact owner.
    /// A missing or foreign session is projected as `None`, avoiding an
    /// existence oracle at this boundary.
    ///
    /// # Errors
    /// Returns PostgreSQL or stored-record decoding errors; missing and foreign sessions are `None`.
    pub fn resolve(
        &self,
        id: AgentSessionId,
        principal: AuthenticatedPrincipal,
    ) -> Result<Option<RegisteredAgentSession>, AgentSessionCatalogError> {
        self.worker.exec(move |client| {
            let session = load_session(client, id)?;
            Ok(session.filter(|session| session.principal() == principal))
        })
    }

    /// Read the caller's exact Session-open receipt without repeating the open.
    /// Missing request identities return `None`; foreign request identities are
    /// denied and terminal state is retained for the exact owner.
    ///
    /// # Errors
    /// Returns PostgreSQL or corrupt stored-identity errors.
    pub fn resolve_open_request(
        &self,
        request: AgentSessionOpenRequestId,
        principal: AuthenticatedPrincipal,
    ) -> Result<Option<RegisteredAgentSession>, AgentSessionCatalogError> {
        self.worker.exec(move |client| {
            let (kind, principal_id) = encode_principal(principal);
            let request_id = request.into_uuid().into_bytes();
            let id = client
                .query_opt(
                    SELECT_SESSION_ID_BY_REQUEST_SQL,
                    &[&kind, &principal_id.as_slice(), &request_id.as_slice()],
                )
                .map_err(|error| {
                    AgentSessionCatalogError::Postgres(crate::pg_worker::redact_pg_error(
                        "session catalog query",
                        &error,
                    ))
                })?
                .map(|row| row.get::<_, Vec<u8>>(0));
            let session = id
                .map(|id| {
                    let id = decode_session_id(&id, "session_id")?;
                    load_session(client, id)?.ok_or(AgentSessionCatalogError::SessionMissing(id))
                })
                .transpose()?;
            if session.is_none() {
                let foreign_id = client
                    .query_opt(
                        SELECT_SESSION_ID_BY_REQUEST_ANY_PRINCIPAL_SQL,
                        &[&request_id.as_slice()],
                    )
                    .map_err(|error| {
                        AgentSessionCatalogError::Postgres(crate::pg_worker::redact_pg_error(
                            "session catalog query",
                            &error,
                        ))
                    })?
                    .map(|row| row.get::<_, Vec<u8>>(0));
                if let Some(foreign_id) = foreign_id {
                    return Err(AgentSessionCatalogError::ForeignPrincipal(
                        decode_session_id(&foreign_id, "session_id")?,
                    ));
                }
            }
            if session.as_ref().is_some_and(|session| {
                session.principal() != principal || session.request_id() != request
            }) {
                return Err(AgentSessionCatalogError::Integrity);
            }
            Ok(session)
        })
    }

    /// Close one session under exact principal and revision compare-and-set.
    /// Closing is terminal; a later open retry returns the closed projection
    /// rather than silently reopening it.
    ///
    /// # Errors
    /// Returns missing or foreign session, revision/lifecycle conflict, or PostgreSQL transaction errors.
    pub fn close(
        &mut self,
        id: AgentSessionId,
        principal: AuthenticatedPrincipal,
        expected_revision: AgentSessionRevision,
        observed_at: TimestampMillis,
    ) -> Result<RegisteredAgentSession, AgentSessionCatalogError> {
        self.worker.exec(move |client| {
            let mut transaction = client.transaction().map_err(|error| {
                AgentSessionCatalogError::Postgres(crate::pg_worker::redact_pg_error(
                    "session catalog query",
                    &error,
                ))
            })?;
            let current = load_session_for_update(&mut transaction, id)?
                .ok_or(AgentSessionCatalogError::SessionMissing(id))?;
            if current.principal() != principal {
                return Err(AgentSessionCatalogError::ForeignPrincipal(id));
            }
            let closed = current.close(expected_revision, observed_at)?;
            let (principal_kind, principal_id) = encode_principal(principal);
            let id_bytes = id.into_uuid().into_bytes();
            let changed = transaction
                .execute(
                    CLOSE_SESSION_SQL,
                    &[
                        &encode_state(closed.state()),
                        &closed.updated_at().get(),
                        &closed.revision().get(),
                        &id_bytes.as_slice(),
                        &principal_kind,
                        &principal_id.as_slice(),
                        &expected_revision.get(),
                        &encode_state(AgentSessionState::Open),
                    ],
                )
                .map_err(|error| {
                    AgentSessionCatalogError::Postgres(crate::pg_worker::redact_pg_error(
                        "session catalog query",
                        &error,
                    ))
                })?;
            if changed != 1 {
                return Err(AgentSessionCatalogError::RevisionConflict(id));
            }
            transaction.commit().map_err(|error| {
                AgentSessionCatalogError::Postgres(crate::pg_worker::redact_pg_error(
                    "session catalog query",
                    &error,
                ))
            })?;
            Ok(closed)
        })
    }

    /// Perform a lightweight `SELECT 1` database round-trip proving this
    /// session catalog's PostgreSQL worker is live.
    ///
    /// # Errors
    /// Returns PostgreSQL transport or query errors.
    pub fn probe(&self) -> Result<(), AgentSessionCatalogError> {
        self.worker.exec(|client| {
            let row = client
                .query_one(PROBE_SESSION_CATALOG_SQL, &[])
                .map_err(|error| {
                    AgentSessionCatalogError::Postgres(crate::pg_worker::redact_pg_error(
                        "session catalog probe",
                        &error,
                    ))
                })?;
            let value: i32 = row.get(0);
            if value == 1 {
                Ok(())
            } else {
                Err(AgentSessionCatalogError::Postgres(
                    "session catalog probe returned unexpected value".to_owned(),
                ))
            }
        })
    }

    #[doc(hidden)]
    pub fn backend_pid(&self) -> Result<i32, AgentSessionCatalogError> {
        self.worker.exec(|client| {
            let row = client
                .query_one(SELECT_BACKEND_PID_SQL, &[])
                .map_err(|error| {
                    AgentSessionCatalogError::Postgres(crate::pg_worker::redact_pg_error(
                        "session catalog backend_pid",
                        &error,
                    ))
                })?;
            Ok(row.get(0))
        })
    }
}

fn initialize_or_validate(client: &mut postgres::Client) -> Result<(), AgentSessionCatalogError> {
    let mut transaction = client.transaction().map_err(|error| {
        AgentSessionCatalogError::Postgres(crate::pg_worker::redact_pg_error(
            "session catalog query",
            &error,
        ))
    })?;
    transaction
        .execute(ADVISORY_LOCK_SQL, &[&AGENT_SESSION_APPLICATION_ID])
        .map_err(|error| {
            AgentSessionCatalogError::Postgres(crate::pg_worker::redact_pg_error(
                "session catalog query",
                &error,
            ))
        })?;
    transaction
        .batch_execute(SCHEMA_MIGRATIONS_TABLE_SQL)
        .map_err(|error| {
            AgentSessionCatalogError::Postgres(crate::pg_worker::redact_pg_error(
                "session catalog query",
                &error,
            ))
        })?;

    let existing_version = transaction
        .query_opt(SELECT_SCHEMA_VERSION_SQL, &[&SCHEMA_COMPONENT])
        .map_err(|error| {
            AgentSessionCatalogError::Postgres(crate::pg_worker::redact_pg_error(
                "session catalog query",
                &error,
            ))
        })?
        .map(|row| row.get::<_, i32>(0));

    match existing_version {
        None => initialize_fresh_schema(&mut transaction)?,
        Some(1) => migrate_v1_to_v2(&mut transaction)?,
        Some(SCHEMA_VERSION_I32) => {
            validate_schema(&mut transaction)?;
        }
        Some(other) => {
            return Err(AgentSessionCatalogError::UnsupportedSchemaVersion(other));
        }
    }

    transaction.commit().map_err(|error| {
        AgentSessionCatalogError::Postgres(crate::pg_worker::redact_pg_error(
            "session catalog query",
            &error,
        ))
    })?;
    Ok(())
}

fn initialize_fresh_schema(
    transaction: &mut postgres::Transaction<'_>,
) -> Result<(), AgentSessionCatalogError> {
    let has_sessions: bool = transaction
        .query_one(AGENT_SESSIONS_TABLE_EXISTS_SQL, &[])
        .map_err(|error| {
            AgentSessionCatalogError::Postgres(crate::pg_worker::redact_pg_error(
                "session catalog query",
                &error,
            ))
        })?
        .get(0);
    if has_sessions {
        return Err(AgentSessionCatalogError::Schema(
            "agent_sessions exists without schema version metadata",
        ));
    }
    transaction
        .batch_execute(AGENT_SESSIONS_TABLE_SQL)
        .map_err(|error| {
            AgentSessionCatalogError::Postgres(crate::pg_worker::redact_pg_error(
                "session catalog query",
                &error,
            ))
        })?;
    transaction
        .batch_execute(AGENT_SESSIONS_INDEX_SQL)
        .map_err(|error| {
            AgentSessionCatalogError::Postgres(crate::pg_worker::redact_pg_error(
                "session catalog query",
                &error,
            ))
        })?;
    record_schema_version(transaction)
}

fn migrate_v1_to_v2(
    transaction: &mut postgres::Transaction<'_>,
) -> Result<(), AgentSessionCatalogError> {
    transaction
        .batch_execute(MIGRATE_V1_TO_V2_SQL)
        .map_err(|error| {
            AgentSessionCatalogError::Postgres(crate::pg_worker::redact_pg_error(
                "session catalog query",
                &error,
            ))
        })?;
    record_schema_version(transaction)?;
    validate_schema(transaction)
}

fn record_schema_version(
    transaction: &mut postgres::Transaction<'_>,
) -> Result<(), AgentSessionCatalogError> {
    let now_ms = current_unix_millis();
    transaction
        .execute(
            UPSERT_SCHEMA_VERSION_SQL,
            &[&SCHEMA_COMPONENT, &SCHEMA_VERSION_I32, &now_ms],
        )
        .map_err(|error| {
            AgentSessionCatalogError::Postgres(crate::pg_worker::redact_pg_error(
                "session catalog query",
                &error,
            ))
        })?;
    Ok(())
}

fn validate_existing_without_init(
    client: &mut postgres::Client,
) -> Result<bool, AgentSessionCatalogError> {
    let has_migrations: bool = client
        .query_one(SCHEMA_MIGRATIONS_EXISTS_SQL, &[])
        .map_err(|error| {
            AgentSessionCatalogError::Postgres(crate::pg_worker::redact_pg_error(
                "session catalog query",
                &error,
            ))
        })?
        .get(0);
    let has_sessions: bool = client
        .query_one(AGENT_SESSIONS_TABLE_EXISTS_SQL, &[])
        .map_err(|error| {
            AgentSessionCatalogError::Postgres(crate::pg_worker::redact_pg_error(
                "session catalog query",
                &error,
            ))
        })?
        .get(0);

    if !has_migrations {
        if has_sessions {
            return Err(AgentSessionCatalogError::Schema(
                "agent_sessions exists without schema version metadata",
            ));
        }
        return Ok(false);
    }

    let version = client
        .query_opt(SELECT_SCHEMA_VERSION_SQL, &[&SCHEMA_COMPONENT])
        .map_err(|error| {
            AgentSessionCatalogError::Postgres(crate::pg_worker::redact_pg_error(
                "session catalog query",
                &error,
            ))
        })?
        .map(|row| row.get::<_, i32>(0));

    match version {
        None => {
            if has_sessions {
                return Err(AgentSessionCatalogError::Schema(
                    "agent_sessions exists without schema version metadata",
                ));
            }
            Ok(false)
        }
        Some(SCHEMA_VERSION_I32) => {
            validate_schema(client)?;
            Ok(true)
        }
        Some(other) => Err(AgentSessionCatalogError::UnsupportedSchemaVersion(other)),
    }
}

pub(super) fn validate_schema(
    client: &mut impl GenericClient,
) -> Result<(), AgentSessionCatalogError> {
    let has_sessions: bool = client
        .query_one(AGENT_SESSIONS_TABLE_EXISTS_SQL, &[])
        .map_err(|error| {
            AgentSessionCatalogError::Postgres(crate::pg_worker::redact_pg_error(
                "session catalog query",
                &error,
            ))
        })?
        .get(0);
    if !has_sessions {
        return Err(AgentSessionCatalogError::Schema("agent_sessions"));
    }
    Ok(())
}

fn current_unix_millis() -> i64 {
    let elapsed = std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .unwrap_or_default();
    i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX)
}

fn insert_session(
    client: &mut impl GenericClient,
    session: &RegisteredAgentSession,
) -> Result<u64, AgentSessionCatalogError> {
    let (principal_kind, principal_id) = encode_principal(session.principal());
    let session_id = session.id().into_uuid().into_bytes();
    let request_id = session.request_id().into_uuid().into_bytes();
    client
        .execute(
            INSERT_SESSION_SQL,
            &[
                &session_id.as_slice(),
                &principal_kind,
                &principal_id.as_slice(),
                &request_id.as_slice(),
                &encode_state(session.state()),
                &session.created_at().get(),
                &session.updated_at().get(),
                &session.revision().get(),
            ],
        )
        .map_err(|error| {
            if is_unique_violation(&error) {
                AgentSessionCatalogError::SessionIdConflict(session.id())
            } else {
                AgentSessionCatalogError::Postgres(crate::pg_worker::redact_pg_error(
                    "session catalog query",
                    &error,
                ))
            }
        })
}

#[derive(Debug)]
pub(crate) struct RawAgentSession {
    pub(crate) session_id: Vec<u8>,
    pub(crate) principal_kind: i64,
    pub(crate) principal_id: Option<Vec<u8>>,
    pub(crate) request_id: Vec<u8>,
    pub(crate) state: i64,
    pub(crate) created_at: i64,
    pub(crate) updated_at: i64,
    pub(crate) revision: i64,
}

fn load_session(
    client: &mut impl GenericClient,
    id: AgentSessionId,
) -> Result<Option<RegisteredAgentSession>, AgentSessionCatalogError> {
    load_session_with_sql(client, LOAD_SESSION_SQL, id)
}

fn load_session_for_update(
    client: &mut impl GenericClient,
    id: AgentSessionId,
) -> Result<Option<RegisteredAgentSession>, AgentSessionCatalogError> {
    load_session_with_sql(client, LOAD_SESSION_FOR_UPDATE_SQL, id)
}

fn load_session_with_sql(
    client: &mut impl GenericClient,
    sql: &str,
    id: AgentSessionId,
) -> Result<Option<RegisteredAgentSession>, AgentSessionCatalogError> {
    let id_bytes = id.into_uuid().into_bytes();
    let raw = client
        .query_opt(sql, &[&id_bytes.as_slice()])
        .map_err(|error| {
            AgentSessionCatalogError::Postgres(crate::pg_worker::redact_pg_error(
                "session catalog query",
                &error,
            ))
        })?
        .map(|row| RawAgentSession {
            session_id: row.get(0),
            principal_kind: row.get(1),
            principal_id: row.get(2),
            request_id: row.get(3),
            state: row.get(4),
            created_at: row.get(5),
            updated_at: row.get(6),
            revision: row.get(7),
        });
    raw.map(decode_session).transpose()
}

pub(crate) fn decode_session(
    raw: RawAgentSession,
) -> Result<RegisteredAgentSession, AgentSessionCatalogError> {
    let id = decode_session_id(&raw.session_id, "session_id")?;
    let request_id =
        AgentSessionOpenRequestId::from_uuid(decode_uuid("request_id", &raw.request_id)?);
    let principal = decode_principal(raw.principal_kind, raw.principal_id)?;
    let state = decode_state(raw.state)?;
    let created_at = TimestampMillis::new(raw.created_at)?;
    let updated_at = TimestampMillis::new(raw.updated_at)?;
    let revision = AgentSessionRevision::new(raw.revision)?;
    RegisteredAgentSession::from_parts(AgentSessionRecordParts {
        id,
        principal,
        request_id,
        state,
        created_at,
        updated_at,
        revision,
    })
    .map_err(AgentSessionCatalogError::Transition)
}

pub(crate) fn decode_session_id(
    bytes: &[u8],
    field: &'static str,
) -> Result<AgentSessionId, AgentSessionCatalogError> {
    Ok(AgentSessionId::from_uuid(decode_uuid(field, bytes)?))
}

fn decode_uuid(field: &'static str, bytes: &[u8]) -> Result<Uuid, AgentSessionCatalogError> {
    if bytes.len() != UUID_BYTES {
        return Err(AgentSessionCatalogError::InvalidUuidLength {
            field,
            actual: bytes.len(),
            expected: UUID_BYTES,
        });
    }
    Uuid::from_slice(bytes).map_err(|source| AgentSessionCatalogError::Uuid { field, source })
}

pub(crate) fn encode_principal(principal: AuthenticatedPrincipal) -> (i64, [u8; UUID_BYTES]) {
    match principal {
        AuthenticatedPrincipal::TrustedStdio => (0, [0; UUID_BYTES]),
        AuthenticatedPrincipal::DirectToken(id) => (1, id.into_uuid().into_bytes()),
        AuthenticatedPrincipal::OAuthGrant(id) => (2, id.into_uuid().into_bytes()),
    }
}

fn decode_principal(
    kind: i64,
    bytes: Option<Vec<u8>>,
) -> Result<AuthenticatedPrincipal, AgentSessionCatalogError> {
    let bytes = bytes.ok_or(AgentSessionCatalogError::InvalidPrincipalEncoding {
        kind,
        detail: "principal_id is NULL",
    })?;
    if bytes.len() != UUID_BYTES {
        return Err(AgentSessionCatalogError::InvalidUuidLength {
            field: "principal_id",
            actual: bytes.len(),
            expected: UUID_BYTES,
        });
    }
    if kind == 0 && bytes.iter().any(|byte| *byte != 0) {
        return Err(AgentSessionCatalogError::InvalidPrincipalEncoding {
            kind,
            detail: "TrustedStdio principal_id must be zero",
        });
    }
    let uuid = decode_uuid("principal_id", &bytes)?;
    match kind {
        0 => Ok(AuthenticatedPrincipal::TrustedStdio),
        1 => Ok(AuthenticatedPrincipal::DirectToken(
            DirectTokenId::from_uuid(uuid),
        )),
        2 => Ok(AuthenticatedPrincipal::OAuthGrant(OAuthGrantId::from_uuid(
            uuid,
        ))),
        _ => Err(AgentSessionCatalogError::InvalidPrincipalEncoding {
            kind,
            detail: "principal_kind is outside 0..=2",
        }),
    }
}

pub(crate) const fn encode_state(state: AgentSessionState) -> i64 {
    match state {
        AgentSessionState::Open => 1,
        AgentSessionState::Closed => 2,
    }
}

fn decode_state(value: i64) -> Result<AgentSessionState, AgentSessionCatalogError> {
    match value {
        1 => Ok(AgentSessionState::Open),
        2 => Ok(AgentSessionState::Closed),
        _ => Err(AgentSessionCatalogError::InvalidState(value)),
    }
}

#[derive(Debug, Error)]
pub enum AgentSessionCatalogError {
    #[error("PostgreSQL session catalog error: {0}")]
    Postgres(String),
    #[error("PostgreSQL session catalog URL is invalid")]
    InvalidDatabaseUrl,
    #[error("Agent session catalog schema version {0} is unsupported")]
    UnsupportedSchemaVersion(i32),
    #[error("Agent session catalog is missing or has invalid schema object {0}")]
    Schema(&'static str),
    #[error("Agent session catalog integrity check failed")]
    Integrity,
    #[error("Agent session identity already exists: {0}")]
    SessionIdConflict(AgentSessionId),
    #[error("Agent session was not found: {0}")]
    SessionMissing(AgentSessionId),
    #[error("Agent session belongs to a different authenticated principal: {0}")]
    ForeignPrincipal(AgentSessionId),
    #[error("Agent session revision conflict: {0}")]
    RevisionConflict(AgentSessionId),
    #[error("Agent session persisted state is invalid: {0}")]
    InvalidState(i64),
    #[error("Agent session persisted principal encoding is invalid for kind {kind}: {detail}")]
    InvalidPrincipalEncoding { kind: i64, detail: &'static str },
    #[error("Agent session persisted UUID field {field} has {actual} bytes; expected {expected}")]
    InvalidUuidLength {
        field: &'static str,
        actual: usize,
        expected: usize,
    },
    #[error("Agent session persisted UUID field {field} is invalid")]
    Uuid {
        field: &'static str,
        #[source]
        source: uuid::Error,
    },
    #[error(transparent)]
    Timestamp(#[from] TimestampMillisError),
    #[error(transparent)]
    Revision(#[from] AgentSessionRevisionError),
    #[error(transparent)]
    Transition(#[from] AgentSessionTransitionError),
}

impl From<PgWorkerError> for AgentSessionCatalogError {
    fn from(error: PgWorkerError) -> Self {
        match error {
            PgWorkerError::InvalidDatabaseUrl => Self::InvalidDatabaseUrl,
            other => Self::Postgres(other.to_string()),
        }
    }
}

impl PgCatalogError for AgentSessionCatalogError {
    fn is_connection_fatal(&self) -> bool {
        matches!(self, Self::Postgres(detail) if detail_has_fatal_sqlstate(detail))
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error;
    use std::io;
    use std::sync::{Arc, Barrier};
    use std::thread;

    use super::*;
    use crate::test_postgres::TestPostgresSchema;

    fn command(
        session: u128,
        request: u128,
        principal: AuthenticatedPrincipal,
        observed_at: i64,
    ) -> Result<OpenAgentSession, Box<dyn Error>> {
        Ok(OpenAgentSession::new(
            AgentSessionId::from_uuid(Uuid::from_u128(session)),
            AgentSessionOpenRequestId::from_uuid(Uuid::from_u128(request)),
            principal,
            TimestampMillis::new(observed_at)?,
        ))
    }

    fn token_principal(value: u128) -> AuthenticatedPrincipal {
        AuthenticatedPrincipal::DirectToken(DirectTokenId::from_uuid(Uuid::from_u128(value)))
    }

    #[test]
    fn open_request_readback_is_principal_bound_and_preserves_terminal_identity()
    -> Result<(), Box<dyn Error>> {
        let schema = TestPostgresSchema::create()?;
        let owner = token_principal(10);
        let request = AgentSessionOpenRequestId::from_uuid(Uuid::from_u128(7));
        let mut catalog = AgentSessionCatalog::open(schema.database_url())?;
        let opened = catalog.open_session(&command(1, 7, owner, 1)?)?;
        let original = opened.session().clone();
        assert_eq!(
            catalog.resolve_open_request(request, owner)?,
            Some(original.clone())
        );
        assert!(matches!(
            catalog.resolve_open_request(request, token_principal(11)),
            Err(AgentSessionCatalogError::ForeignPrincipal(id)) if id == original.id()
        ));
        assert!(
            catalog
                .resolve_open_request(
                    AgentSessionOpenRequestId::from_uuid(Uuid::from_u128(8)),
                    owner
                )?
                .is_none()
        );
        let closed = catalog.close(
            original.id(),
            owner,
            original.revision(),
            TimestampMillis::new(2)?,
        )?;
        drop(catalog);
        let reader = AgentSessionCatalog::open_existing_read_only(schema.database_url())?
            .ok_or("read-only catalog missing")?;
        assert_eq!(
            reader.resolve_open_request(request, owner)?,
            Some(closed.clone())
        );
        assert_eq!(closed.id(), original.id());
        assert_eq!(closed.state(), AgentSessionState::Closed);
        Ok(())
    }

    #[test]
    fn one_hundred_retries_return_the_first_server_issued_identity() -> Result<(), Box<dyn Error>> {
        let schema = TestPostgresSchema::create()?;
        let principal = token_principal(10);
        let request = AgentSessionOpenRequestId::from_uuid(Uuid::from_u128(11));
        let mut catalog = AgentSessionCatalog::open(schema.database_url())?;
        let first = catalog.open_session(&command(12, 11, principal, 1)?)?;
        assert!(first.created());
        for retry in 0..100_u128 {
            let retry_offset = i64::try_from(retry)?;
            let result =
                catalog.open_session(&command(1000 + retry, 11, principal, 100 + retry_offset)?)?;
            assert!(!result.created());
            assert_eq!(result.session().id(), first.session().id());
            assert_eq!(result.session().request_id(), request);
            assert_eq!(result.session().created_at(), first.session().created_at());
        }
        Ok(())
    }

    #[test]
    fn same_request_is_durable_across_restart_and_closed_sessions_do_not_reopen()
    -> Result<(), Box<dyn Error>> {
        let schema = TestPostgresSchema::create()?;
        let principal = token_principal(20);
        let mut catalog = AgentSessionCatalog::open(schema.database_url())?;
        let first = catalog.open_session(&command(21, 22, principal, 10)?)?;
        let closed = catalog.close(
            first.session().id(),
            principal,
            first.session().revision(),
            TimestampMillis::new(11)?,
        )?;
        drop(catalog);
        let mut reopened = AgentSessionCatalog::open(schema.database_url())?;
        let retry = reopened.open_session(&command(23, 22, principal, 12)?)?;
        assert!(!retry.created());
        assert_eq!(retry.session(), &closed);
        assert_eq!(reopened.resolve(closed.id(), principal)?, Some(closed));
        Ok(())
    }

    #[test]
    fn concurrent_same_request_creates_exactly_one_session() -> Result<(), Box<dyn Error>> {
        let schema = TestPostgresSchema::create()?;
        let url = Arc::new(schema.database_url().to_owned());
        let barrier = Arc::new(Barrier::new(2));
        let principal = token_principal(30);
        let left_url = Arc::clone(&url);
        let left_barrier = Arc::clone(&barrier);
        let left = thread::spawn(move || -> Result<AgentSessionOpenOutcome, String> {
            left_barrier.wait();
            let mut catalog = AgentSessionCatalog::open(left_url.as_ref())
                .map_err(|error| format!("left catalog open: {error}"))?;
            catalog
                .open_session(
                    &command(31, 32, principal, 1)
                        .map_err(|error| format!("left command: {error}"))?,
                )
                .map_err(|error| format!("left session open: {error}"))
        });
        let right_url = Arc::clone(&url);
        let right_barrier = Arc::clone(&barrier);
        let right = thread::spawn(move || -> Result<AgentSessionOpenOutcome, String> {
            right_barrier.wait();
            let mut catalog = AgentSessionCatalog::open(right_url.as_ref())
                .map_err(|error| format!("right catalog open: {error}"))?;
            catalog
                .open_session(
                    &command(33, 32, principal, 2)
                        .map_err(|error| format!("right command: {error}"))?,
                )
                .map_err(|error| format!("right session open: {error}"))
        });
        let left = left
            .join()
            .map_err(|_| io::Error::other("left thread panicked"))?
            .map_err(io::Error::other)?;
        let right = right
            .join()
            .map_err(|_| io::Error::other("right thread panicked"))?
            .map_err(io::Error::other)?;
        assert_ne!(left.created(), right.created());
        assert_eq!(left.session().id(), right.session().id());
        Ok(())
    }

    #[test]
    fn foreign_principal_is_not_resolvable_and_close_is_rejected() -> Result<(), Box<dyn Error>> {
        let schema = TestPostgresSchema::create()?;
        let owner = token_principal(40);
        let foreign = token_principal(41);
        let mut catalog = AgentSessionCatalog::open(schema.database_url())?;
        let session = catalog
            .open_session(&command(42, 43, owner, 1)?)?
            .into_session();
        assert_eq!(catalog.resolve(session.id(), foreign)?, None);
        assert!(matches!(
            catalog.close(
                session.id(),
                foreign,
                session.revision(),
                TimestampMillis::new(2)?
            ),
            Err(AgentSessionCatalogError::ForeignPrincipal(id)) if id == session.id()
        ));
        Ok(())
    }

    #[test]
    fn close_uses_exact_revision_and_preserves_terminal_state() -> Result<(), Box<dyn Error>> {
        let schema = TestPostgresSchema::create()?;
        let principal = AuthenticatedPrincipal::TrustedStdio;
        let mut catalog = AgentSessionCatalog::open(schema.database_url())?;
        let session = catalog
            .open_session(&command(50, 51, principal, 10)?)?
            .into_session();
        assert!(matches!(
            catalog.close(
                session.id(),
                principal,
                AgentSessionRevision::new(2)?,
                TimestampMillis::new(11)?
            ),
            Err(AgentSessionCatalogError::Transition(
                AgentSessionTransitionError::RevisionConflict
            ))
        ));
        let closed = catalog.close(
            session.id(),
            principal,
            session.revision(),
            TimestampMillis::new(11)?,
        )?;
        assert!(matches!(
            catalog.close(
                closed.id(),
                principal,
                closed.revision(),
                TimestampMillis::new(12)?
            ),
            Err(AgentSessionCatalogError::Transition(
                AgentSessionTransitionError::AlreadyClosed
            ))
        ));
        Ok(())
    }

    #[test]
    fn invalid_url_and_unsupported_schema_version_are_rejected_fail_closed()
    -> Result<(), Box<dyn Error>> {
        assert!(matches!(
            AgentSessionCatalog::open("sqlite:///tmp/nope.sqlite3"),
            Err(AgentSessionCatalogError::InvalidDatabaseUrl)
        ));
        let schema = TestPostgresSchema::create()?;
        assert!(AgentSessionCatalog::open_existing(schema.database_url())?.is_none());
        let catalog = AgentSessionCatalog::open(schema.database_url())?;
        drop(catalog);
        schema.exec_sql(
            "UPDATE orchestration_schema_migrations SET schema_version = 99 WHERE component = 'agent_sessions'",
        )?;
        assert!(matches!(
            AgentSessionCatalog::open_existing_read_only(schema.database_url()),
            Err(AgentSessionCatalogError::UnsupportedSchemaVersion(99))
        ));
        assert!(matches!(
            AgentSessionCatalog::open(schema.database_url()),
            Err(AgentSessionCatalogError::UnsupportedSchemaVersion(99))
        ));
        Ok(())
    }

    #[test]
    fn v1_catalog_migrates_to_v2_dropping_home_acceptance_pins_losslessly()
    -> Result<(), Box<dyn Error>> {
        let schema = TestPostgresSchema::create()?;
        let owner = token_principal(60);
        let mut catalog = AgentSessionCatalog::open(schema.database_url())?;
        let opened = catalog.open_session(&command(61, 62, owner, 10)?)?;
        drop(catalog);

        schema.exec_sql(
            "CREATE TABLE home_acceptance_session_pins (acceptance_id BYTEA PRIMARY KEY);
             UPDATE orchestration_schema_migrations SET schema_version = 1 WHERE component = 'agent_sessions';",
        )?;

        let reopened = AgentSessionCatalog::open(schema.database_url())?;
        assert_eq!(
            reopened.resolve(opened.session().id(), owner)?,
            Some(opened.session().clone())
        );
        let pins_exist: bool = reopened.worker.exec(|client| {
            Ok(client
                .query_one(
                    "SELECT to_regclass(format('%I.home_acceptance_session_pins', current_schema())) IS NOT NULL",
                    &[],
                )
                .map_err(|error| AgentSessionCatalogError::Postgres(error.to_string()))?
                .get(0))
        })?;
        assert!(!pins_exist);
        Ok(())
    }

    #[test]
    fn unversioned_existing_table_is_rejected_fail_closed() -> Result<(), Box<dyn Error>> {
        let schema = TestPostgresSchema::create()?;
        schema.exec_sql("CREATE TABLE agent_sessions (session_id BYTEA PRIMARY KEY)")?;
        assert!(matches!(
            AgentSessionCatalog::open(schema.database_url()),
            Err(AgentSessionCatalogError::Schema(_))
        ));
        assert!(matches!(
            AgentSessionCatalog::open_existing(schema.database_url()),
            Err(AgentSessionCatalogError::Schema(_))
        ));
        Ok(())
    }

    #[test]
    fn postgres_session_and_profile_workers_fail_first_command_after_termination_and_reconnect()
    -> Result<(), Box<dyn Error>> {
        use crate::{
            AgentProfileCatalog, AgentProfileCreationOrigin, AgentProfileError, AgentProfileId,
            CreateAgentProfile,
        };

        let schema = TestPostgresSchema::create()?;
        let owner = token_principal(90);
        let mut sessions = AgentSessionCatalog::open(schema.database_url())?;
        let opened = sessions
            .open_session(&command(91, 92, owner, 100)?)?
            .into_session();
        sessions.probe()?;

        let s_pid1 = sessions.backend_pid()?;
        assert!(s_pid1 > 0);
        assert!(schema.terminate_backend_pid(s_pid1)?);

        // First command after termination fails without silent retry.
        assert!(matches!(
            sessions.resolve(opened.id(), owner),
            Err(AgentSessionCatalogError::Postgres(_))
        ));
        // Second command reconnects with schema validation + search_path restored.
        assert_eq!(sessions.resolve(opened.id(), owner)?, Some(opened.clone()));
        sessions.probe()?;
        let s_pid2 = sessions.backend_pid()?;
        assert!(s_pid2 > 0 && s_pid2 != s_pid1);

        // Read-only existing session catalog also reconnects and re-runs validate_existing_without_init.
        let sessions_ro = AgentSessionCatalog::open_existing(schema.database_url())?
            .ok_or("expected existing session catalog")?;
        let ro_pid1 = sessions_ro.backend_pid()?;
        assert!(ro_pid1 > 0);
        assert!(schema.terminate_backend_pid(ro_pid1)?);
        assert!(matches!(
            sessions_ro.probe(),
            Err(AgentSessionCatalogError::Postgres(_))
        ));
        sessions_ro.probe()?;
        assert_eq!(
            sessions_ro.resolve(opened.id(), owner)?,
            Some(opened.clone())
        );

        // AgentProfileCatalog shares PgWorker and re-runs initialize_or_validate on reconnect.
        let mut profiles = AgentProfileCatalog::open(schema.database_url())?;
        let profile_id = AgentProfileId::from_uuid(Uuid::from_u128(0xABCD_0001))?;
        let created = profiles.create_profile(&CreateAgentProfile::new(
            profile_id,
            Uuid::from_u128(0xABCD_0002),
            "luna-reconnect".to_owned(),
            "Luna Reconnect".to_owned(),
            Some("gpt-6-luna".to_owned()),
            Some("max".to_owned()),
            vec!["rust".to_owned()],
            AgentProfileCreationOrigin::UserManual,
            TimestampMillis::new(200)?,
        )?)?;
        profiles.probe()?;

        let p_pid1 = profiles.backend_pid()?;
        assert!(p_pid1 > 0);
        assert!(schema.terminate_backend_pid(p_pid1)?);
        assert!(matches!(
            profiles.resolve(profile_id),
            Err(AgentProfileError::Postgres(_))
        ));
        assert_eq!(
            profiles.resolve(profile_id)?,
            Some(created.profile().clone())
        );
        profiles.probe()?;
        let p_pid2 = profiles.backend_pid()?;
        assert!(p_pid2 > 0 && p_pid2 != p_pid1);
        Ok(())
    }
}
