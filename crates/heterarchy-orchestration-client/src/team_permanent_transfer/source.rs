//! Official client methods for permanent-transfer Source dispatch and recovery.

use hyper::Method;
use hyper::header::HeaderValue;

use super::super::{ClientError, OrchestrationHttpClient, ReadbackTarget};
use crate::wire::team_expansion::TeamExpansionActorWire;
use crate::wire::team_permanent_transfer as wire;

impl OrchestrationHttpClient {
    /// Commit and send only a newly created Source dispatch permit. An
    /// uncertain response retains the exact mutation request for query-only
    /// recovery; this method never retries automatically.
    ///
    /// # Errors
    /// Returns invalid request, typed rejection, unknown outcome with the exact
    /// dispatch identity, or a malformed response classified as unknown.
    pub async fn dispatch_team_permanent_transfer_source(
        &self,
        authorization: &HeaderValue,
        request: &wire::TeamPermanentTransferSourceDispatchRequest,
    ) -> Result<wire::TeamPermanentTransferSourceDispatchResponse, ClientError> {
        if !wire::valid_team_permanent_transfer_source_dispatch_request(request) {
            return Err(ClientError::InvalidRequest);
        }
        let readback =
            ReadbackTarget::TeamPermanentTransferSourceDispatch(Box::new(request.clone()));
        let response: wire::TeamPermanentTransferSourceDispatchResponse = self
            .call_with_response_limit(
                authorization,
                Method::POST,
                format!(
                    "/internal/v1/workspaces/{}/teams/permanent-transfers/source/dispatch",
                    request.actor.scope.workspace_id
                ),
                Some(request),
                Some(readback.clone()),
                wire::MAX_TEAM_PERMANENT_TRANSFER_SOURCE_RESPONSE_BYTES,
            )
            .await?;
        if !wire::valid_team_permanent_transfer_source_dispatch_response(&response, request) {
            return Err(ClientError::UnknownOutcome { readback });
        }
        Ok(response)
    }

    /// Read the local immutable dispatch and optional Source fact. This route
    /// does not contact Source and remains independent of the original actor.
    ///
    /// # Errors
    /// Returns malformed scope, a bounded transport failure, or a malformed
    /// local readback.
    pub async fn read_team_permanent_transfer_source(
        &self,
        authorization: &HeaderValue,
        request: &wire::TeamPermanentTransferSourceReadbackRequest,
    ) -> Result<wire::TeamPermanentTransferSourceReadbackResponse, ClientError> {
        if !wire::valid_team_permanent_transfer_source_readback_request(request) {
            return Err(ClientError::InvalidRequest);
        }
        let response: wire::TeamPermanentTransferSourceReadbackResponse = self
            .call_with_response_limit(
                authorization,
                Method::POST,
                format!(
                    "/internal/v1/workspaces/{}/teams/permanent-transfers/source/readback",
                    request.workspace_id
                ),
                Some(request),
                None,
                wire::MAX_TEAM_PERMANENT_TRANSFER_SOURCE_RESPONSE_BYTES,
            )
            .await?;
        if !wire::valid_team_permanent_transfer_source_readback_response(&response, request) {
            return Err(ClientError::Protocol);
        }
        Ok(response)
    }

    /// Explicitly reconcile one stored dispatch by asking the Backend's
    /// source owner to perform the Source `Get` operation and persist the
    /// returned fact. This never issues Source `Prepare` or `AbortUnstarted`.
    ///
    /// # Errors
    /// Returns invalid request, typed rejection, an uncertain local receipt
    /// outcome with exact readback identity, or malformed mutation response.
    pub async fn reconcile_team_permanent_transfer_source(
        &self,
        authorization: &HeaderValue,
        request: &wire::TeamPermanentTransferSourceReconcileRequest,
    ) -> Result<wire::TeamPermanentTransferSourceReconcileResponse, ClientError> {
        if !wire::valid_team_permanent_transfer_source_reconcile_request(request) {
            return Err(ClientError::InvalidRequest);
        }
        let readback =
            ReadbackTarget::TeamPermanentTransferSourceReadback(Box::new(request.clone()));
        let response: wire::TeamPermanentTransferSourceReconcileResponse = self
            .call_with_response_limit(
                authorization,
                Method::POST,
                format!(
                    "/internal/v1/workspaces/{}/teams/permanent-transfers/source/reconcile",
                    request.workspace_id
                ),
                Some(request),
                Some(readback.clone()),
                wire::MAX_TEAM_PERMANENT_TRANSFER_SOURCE_RESPONSE_BYTES,
            )
            .await?;
        if !wire::valid_team_permanent_transfer_source_reconcile_response(&response, request) {
            return Err(ClientError::UnknownOutcome { readback });
        }
        Ok(response)
    }

    /// Resolve a possibly lost dispatch result by reading the local journal
    /// first. If its exact dispatch exists but the Source fact is absent, an
    /// explicit option may request reconciliation through Source `Get`. This
    /// helper never calls the dispatch endpoint or a Source mutation.
    ///
    /// # Errors
    /// Returns invalid original/current actor context, a readback failure, a
    /// corrupt mismatch with the original mutation, or reconciliation failure.
    pub async fn recover_team_permanent_transfer_source(
        &self,
        authorization: &HeaderValue,
        original: &wire::TeamPermanentTransferSourceDispatchRequest,
        current_actor: &TeamExpansionActorWire,
        reconcile_missing_source_fact: bool,
    ) -> Result<wire::TeamPermanentTransferSourceReadbackResponse, ClientError> {
        if !wire::valid_team_permanent_transfer_source_dispatch_request(original) {
            return Err(ClientError::InvalidRequest);
        }
        let request = wire::TeamPermanentTransferSourceReadbackRequest {
            workspace_id: original.actor.scope.workspace_id,
            preparation_id: original.command.preparation_id,
            current_actor: current_actor.clone(),
        };
        if !wire::valid_team_permanent_transfer_source_readback_request(&request) {
            return Err(ClientError::InvalidRequest);
        }
        let readback = self
            .read_team_permanent_transfer_source(authorization, &request)
            .await?;
        let Some(dispatch) = readback.dispatch.as_ref() else {
            // There is no local permit, so Source has not been contacted.
            return Ok(readback);
        };
        if !wire::valid_team_permanent_transfer_source_dispatch_recovery(original, dispatch) {
            return Err(ClientError::Protocol);
        }
        if readback.source.is_some() || !reconcile_missing_source_fact {
            return Ok(readback);
        }

        let reconciled = self
            .reconcile_team_permanent_transfer_source(authorization, &request)
            .await?;
        if reconciled.dispatch.as_ref().is_none_or(|dispatch| {
            !wire::valid_team_permanent_transfer_source_dispatch_recovery(original, dispatch)
        }) {
            return Err(ClientError::Protocol);
        }
        Ok(reconciled)
    }
}

#[cfg(test)]
mod tests {
    use std::{io, net::SocketAddr, time::Duration};

    use hyper::header::HeaderValue;
    use tokio::{
        io::{AsyncReadExt, AsyncWriteExt},
        net::{TcpListener, TcpStream},
    };
    use uuid::Uuid;

    use base64::{Engine as _, engine::general_purpose::URL_SAFE_NO_PAD};
    use forge_domain::{
        ActivityId, AgentInstanceId, AgentSessionId, AuthenticatedPrincipal, ForgeBackendId,
        HomeTransferSourceAction, HomeTransferSourceBinding, HomeTransferSourceGrant,
        HomeTransferSourceRequest, HomeTransferSourceScope, HomeTransferSourceSubject,
        HomeTransferSourceWitness, OrchestrationIssuerId, TimestampMillis, WorkspaceId,
        WorkspaceRevision,
    };
    use heterarchy_orchestration_operations::{
        OperationalActor, TeamPermanentTransferSourceDispatchCommand,
        TeamPermanentTransferSourceWireIdentity, WorkspaceProjectScope,
    };
    use std::fmt::Write as _;

    use super::*;
    use crate::wire::{
        WorkspaceQueryScope,
        team_expansion::{TeamExpansionActorReceiptWire, TeamExpansionActorWire},
        team_permanent_transfer::{
            TeamPermanentTransferSourceDispatchActionWire,
            TeamPermanentTransferSourceDispatchRecordWire,
            TeamPermanentTransferSourceDispatchRequest, TeamPermanentTransferSourceReadbackRequest,
            TeamPermanentTransferSourceReadbackResponse, TeamPermanentTransferSourceScopeWire,
            TeamPermanentTransferSourceWireIdentityWire,
        },
    };

    type TestResult<T = ()> = Result<T, Box<dyn std::error::Error>>;

    fn id(value: u128) -> Uuid {
        Uuid::from_u128(value)
    }

    fn lower_hex(bytes: &[u8]) -> String {
        let mut encoded = String::with_capacity(bytes.len() * 2);
        for byte in bytes {
            let _ = write!(&mut encoded, "{byte:02x}");
        }
        encoded
    }

    #[allow(clippy::too_many_lines)]
    fn test_dispatch_fixture_parts() -> TestResult<(
        TeamPermanentTransferSourceDispatchRequest,
        TeamPermanentTransferSourceDispatchRecordWire,
    )> {
        let actor = actor(10);
        let request = TeamPermanentTransferSourceDispatchRequest {
            actor: actor.clone(),
            command: TeamPermanentTransferSourceDispatchActionWire {
                request_id: id(104),
                preparation_id: id(105),
                transfer_id: id(106),
                expected_generation: 2,
                expected_workspace_leadership_revision: 7,
            },
        };
        let workspace_id = WorkspaceId::from_uuid(id(100));
        let session_id = AgentSessionId::from_uuid(id(206));
        let scope = HomeTransferSourceScope::new(
            workspace_id,
            WorkspaceRevision::new(10)?,
            ForgeBackendId::from_uuid(id(201)),
            id(202),
        )?;
        let subject =
            HomeTransferSourceSubject::new(id(106), 2, id(203), id(204), id(205), id(207), 4, 5)?;
        let witness = HomeTransferSourceWitness::new(id(105), [0x21; 32], [0x22; 32])?;
        let binding = HomeTransferSourceBinding::new(
            ActivityId::from_uuid(id(208)),
            AgentInstanceId::from_uuid(id(209)),
            session_id,
            AuthenticatedPrincipal::TrustedStdio,
        )?;
        let source_request = HomeTransferSourceRequest::new(
            witness,
            scope,
            subject,
            vec![session_id],
            vec![binding],
        )?;
        let route: SocketAddr = "127.0.0.1:8061".parse()?;
        let source_scope = WorkspaceProjectScope::new(
            actor.scope.workspace_id,
            actor.scope.location_id,
            actor.scope.location_revision,
            actor.scope.workspace_revision,
            actor.scope.locator.clone(),
        )?;
        let actor_id = heterarchy_orchestration_runtime::leadership::member_agent_id(
            actor.scope.workspace_id,
            actor.activity_id,
            actor.session_id,
        );
        let source_issuer = OrchestrationIssuerId::from_uuid(id(203));
        let grant = HomeTransferSourceGrant::new(
            source_issuer,
            HomeTransferSourceAction::Prepare,
            source_request.request_digest(),
            TimestampMillis::new(300)?,
            TimestampMillis::new(400)?,
        )?;
        let wire_identity = TeamPermanentTransferSourceWireIdentity::new(id(210), [0x33; 32], 128)?;
        let command = TeamPermanentTransferSourceDispatchCommand::new(
            workspace_id,
            id(105),
            id(106),
            2,
            7,
            id(104),
            OperationalActor::Participant {
                activity_id: ActivityId::from_uuid(actor.activity_id),
                agent_id: actor_id,
                session_id: AgentSessionId::from_uuid(actor.session_id),
            },
            route,
            source_scope.clone(),
            ForgeBackendId::from_uuid(id(201)),
            source_issuer,
            id(202),
            source_request.clone(),
            grant,
            wire_identity,
        )?;
        let source_request_envelope =
            forge_wire::encode_home_transfer_source_request(&source_request)?;
        let dispatch = TeamPermanentTransferSourceDispatchRecordWire {
            workspace_id: id(100),
            preparation_id: id(105),
            transfer_id: id(106),
            generation: 2,
            intent_digest: lower_hex(source_request.witness().intent_digest()),
            preparation_digest: lower_hex(source_request.witness().preparation_digest()),
            expected_workspace_leadership_revision: 7,
            request_id: id(104),
            actor: TeamExpansionActorReceiptWire {
                activity_id: actor.activity_id,
                agent_id: actor_id.into_uuid(),
                session_id: actor.session_id,
                participation_id: id(211),
                profile_id: id(212),
                participant_id: id(213),
                display_name: "Transfer operator".to_owned(),
            },
            source_route: route.to_string(),
            source_scope: TeamPermanentTransferSourceScopeWire {
                workspace_id: source_scope.workspace_id(),
                location_id: source_scope.location_id(),
                location_revision: source_scope.location_revision(),
                workspace_revision: source_scope.workspace_revision(),
                locator: source_scope.locator().to_owned(),
            },
            backend_id: id(201),
            issuer_id: source_issuer.into_uuid(),
            service_destination_id: id(202),
            source_request_envelope_base64: URL_SAFE_NO_PAD.encode(&source_request_envelope),
            envelope_digest: lower_hex(command.envelope_digest().as_bytes()),
            grant_issued_at_ms: 300,
            grant_expires_at_ms: 400,
            wire_identity: TeamPermanentTransferSourceWireIdentityWire {
                transport_request_id: id(210),
                body_sha256: lower_hex(&[0x33; 32]),
                body_byte_count: 128,
            },
            recorded_at_ms: 320,
            payload_digest: lower_hex(&[0x44; 32]),
        };
        Ok((request, dispatch))
    }

    fn actor(workspace_revision: i64) -> TeamExpansionActorWire {
        TeamExpansionActorWire {
            scope: WorkspaceQueryScope {
                workspace_id: id(100),
                location_id: id(101),
                location_revision: 3,
                workspace_revision,
                locator: "project://unit-test".to_owned(),
            },
            activity_id: id(102),
            session_id: id(103),
        }
    }

    fn readback_request(
        current_actor: TeamExpansionActorWire,
    ) -> TeamPermanentTransferSourceReadbackRequest {
        TeamPermanentTransferSourceReadbackRequest {
            workspace_id: current_actor.scope.workspace_id,
            preparation_id: id(105),
            current_actor,
        }
    }

    async fn start_server(
        responses: Vec<Vec<u8>>,
    ) -> TestResult<(SocketAddr, tokio::task::JoinHandle<io::Result<Vec<String>>>)> {
        let listener = TcpListener::bind("127.0.0.1:0").await?;
        let authority = listener.local_addr()?;
        let task = tokio::spawn(async move {
            let mut request_lines = Vec::with_capacity(responses.len());
            for response_body in responses {
                let (mut stream, _) = listener.accept().await?;
                let request = read_request(&mut stream).await?;
                request_lines.push(
                    request
                        .lines()
                        .next()
                        .ok_or_else(|| io::Error::other("HTTP request line missing"))?
                        .to_owned(),
                );
                let headers = format!(
                    "HTTP/1.1 200 OK\r\ncontent-type: application/json\r\ncontent-length: {}\r\nconnection: close\r\n\r\n",
                    response_body.len()
                );
                stream.write_all(headers.as_bytes()).await?;
                stream.write_all(&response_body).await?;
            }
            Ok(request_lines)
        });
        Ok((authority, task))
    }

    async fn read_request(stream: &mut TcpStream) -> io::Result<String> {
        let mut bytes = Vec::new();
        let mut chunk = [0_u8; 4096];
        let mut body_end = None;
        loop {
            let read = stream.read(&mut chunk).await?;
            if read == 0 {
                return Err(io::Error::new(
                    io::ErrorKind::UnexpectedEof,
                    "HTTP request ended early",
                ));
            }
            bytes.extend_from_slice(&chunk[..read]);
            if body_end.is_none()
                && let Some(header_end) = bytes.windows(4).position(|window| window == b"\r\n\r\n")
            {
                let header_text = String::from_utf8_lossy(&bytes[..header_end]);
                let content_length = header_text
                    .lines()
                    .find_map(|line| {
                        let (name, value) = line.split_once(':')?;
                        name.eq_ignore_ascii_case("content-length")
                            .then(|| value.trim().parse::<usize>().ok())
                            .flatten()
                    })
                    .unwrap_or(0);
                body_end = Some(header_end + 4 + content_length);
            }
            if body_end.is_some_and(|end| bytes.len() >= end) {
                return Ok(String::from_utf8_lossy(&bytes).into_owned());
            }
        }
    }

    fn make_client(authority: SocketAddr) -> TestResult<OrchestrationHttpClient> {
        Ok(OrchestrationHttpClient::new(
            authority,
            Duration::from_secs(1),
        )?)
    }

    #[tokio::test]
    async fn malformed_dispatch_reply_is_unknown_and_never_retried() -> TestResult {
        let (request, _dispatch) = test_dispatch_fixture_parts()?;
        let (authority, server) = start_server(vec![b"{\"wrong\":true}".to_vec()]).await?;
        let client = make_client(authority)?;
        let authorization = HeaderValue::from_static("Bearer test-credential");
        let Err(error) = client
            .dispatch_team_permanent_transfer_source(&authorization, &request)
            .await
        else {
            return Err("malformed mutation reply was accepted".into());
        };
        assert!(matches!(
            error,
            ClientError::UnknownOutcome {
                readback: ReadbackTarget::TeamPermanentTransferSourceDispatch(original)
            } if original.as_ref() == &request
        ));
        assert_eq!(
            server.await??,
            vec![
                "POST /internal/v1/workspaces/00000000-0000-0000-0000-000000000064/teams/permanent-transfers/source/dispatch HTTP/1.1"
            ],
        );
        Ok(())
    }

    #[tokio::test]
    async fn readback_then_optional_reconcile_never_reposts_dispatch() -> TestResult {
        let (original, dispatch) = test_dispatch_fixture_parts()?;
        let current_actor = actor(11);
        let request = readback_request(current_actor);
        let readback = TeamPermanentTransferSourceReadbackResponse {
            request: request.clone(),
            dispatch: Some(dispatch.clone()),
            source: None,
        };
        let reconcile = TeamPermanentTransferSourceReadbackResponse {
            request: request.clone(),
            dispatch: Some(dispatch),
            source: None,
        };
        let bodies = vec![
            serde_json::to_vec(&readback)?,
            serde_json::to_vec(&reconcile)?,
        ];
        let (authority, server) = start_server(bodies).await?;
        let client = make_client(authority)?;
        let authorization = HeaderValue::from_static("Bearer test-credential");
        let recovered = client
            .recover_team_permanent_transfer_source(&authorization, &original, &actor(11), true)
            .await?;
        assert!(recovered.dispatch.is_some());
        assert!(recovered.source.is_none());
        assert_eq!(
            server.await??,
            vec![
                "POST /internal/v1/workspaces/00000000-0000-0000-0000-000000000064/teams/permanent-transfers/source/readback HTTP/1.1",
                "POST /internal/v1/workspaces/00000000-0000-0000-0000-000000000064/teams/permanent-transfers/source/reconcile HTTP/1.1",
            ],
        );
        Ok(())
    }

    #[tokio::test]
    async fn missing_local_dispatch_stops_recovery_before_source_reconcile() -> TestResult {
        let (original, _) = test_dispatch_fixture_parts()?;
        let request = readback_request(actor(12));
        let no_attempt = TeamPermanentTransferSourceReadbackResponse {
            request,
            dispatch: None,
            source: None,
        };
        let (authority, server) = start_server(vec![serde_json::to_vec(&no_attempt)?]).await?;
        let client = make_client(authority)?;
        let authorization = HeaderValue::from_static("Bearer test-credential");
        let recovered = client
            .recover_team_permanent_transfer_source(&authorization, &original, &actor(12), true)
            .await?;
        assert!(recovered.dispatch.is_none());
        assert!(recovered.source.is_none());
        assert_eq!(
            server.await??,
            vec![
                "POST /internal/v1/workspaces/00000000-0000-0000-0000-000000000064/teams/permanent-transfers/source/readback HTTP/1.1"
            ],
        );
        Ok(())
    }

    #[tokio::test]
    async fn read_and_reconcile_failures_keep_distinct_recovery_classification() -> TestResult {
        let request = readback_request(actor(10));
        let (authority, server) = start_server(vec![b"{}".to_vec()]).await?;
        let client = make_client(authority)?;
        let authorization = HeaderValue::from_static("Bearer test-credential");
        assert!(matches!(
            client
                .read_team_permanent_transfer_source(&authorization, &request)
                .await,
            Err(ClientError::Protocol)
        ));
        assert_eq!(
            server.await??,
            vec![
                "POST /internal/v1/workspaces/00000000-0000-0000-0000-000000000064/teams/permanent-transfers/source/readback HTTP/1.1"
            ],
        );

        let (authority, server) = start_server(vec![b"{}".to_vec()]).await?;
        let client = make_client(authority)?;
        let Err(error) = client
            .reconcile_team_permanent_transfer_source(&authorization, &request)
            .await
        else {
            return Err("malformed reconcile reply was accepted".into());
        };
        assert!(matches!(
            error,
            ClientError::UnknownOutcome {
                readback: ReadbackTarget::TeamPermanentTransferSourceReadback(original)
            } if original.as_ref() == &request
        ));
        assert_eq!(
            server.await??,
            vec![
                "POST /internal/v1/workspaces/00000000-0000-0000-0000-000000000064/teams/permanent-transfers/source/reconcile HTTP/1.1"
            ],
        );
        Ok(())
    }

    #[tokio::test]
    async fn oversized_dispatch_response_is_bounded_and_unknown() -> TestResult {
        let (request, _) = test_dispatch_fixture_parts()?;
        let oversized = vec![b'x'; wire::MAX_TEAM_PERMANENT_TRANSFER_SOURCE_RESPONSE_BYTES + 1];
        let (authority, server) = start_server(vec![oversized]).await?;
        let client = make_client(authority)?;
        let authorization = HeaderValue::from_static("Bearer test-credential");
        let Err(error) = client
            .dispatch_team_permanent_transfer_source(&authorization, &request)
            .await
        else {
            return Err("oversized mutation response was accepted".into());
        };
        assert!(matches!(
            error,
            ClientError::UnknownOutcome {
                readback: ReadbackTarget::TeamPermanentTransferSourceDispatch(original)
            } if original.as_ref() == &request
        ));
        assert_eq!(
            server.await??,
            vec![
                "POST /internal/v1/workspaces/00000000-0000-0000-0000-000000000064/teams/permanent-transfers/source/dispatch HTTP/1.1"
            ],
        );
        Ok(())
    }
}
