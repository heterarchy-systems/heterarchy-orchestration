use std::convert::Infallible;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Path, Query, Request, State};
use axum::http::StatusCode;
use axum::middleware::{self, Next};
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
use forge_domain::AuthenticatedPrincipal;
use futures_core::Stream;
use serde::Serialize;
use serde::de::DeserializeOwned;
use tokio::sync::{mpsc, watch};
use tokio_stream::wrappers::BroadcastStream;
use tokio_stream::wrappers::errors::BroadcastStreamRecvError;

use crate::{BackendState, ErrorResponse};

use super::engine::{
    CancelOnDrop, DiscussionError, DiscussionPlanHandoffSubscription, DiscussionSubscription,
};
use super::wire::{
    CreateDiscussionAdrDraftRequest, CreateDiscussionCompactionRequest, CreateDiscussionRequest,
    DiscussionDeleteResponse, DiscussionExtensionDecisionRequest, DiscussionInterventionRequest,
    DiscussionListResponse, DiscussionPersonaListResponse, DiscussionPlanHandoffStreamSignal,
    DiscussionSessionResponse, DiscussionStatus, DiscussionStreamDoneWire, DiscussionStreamSignal,
    ForkDiscussionRequest, ListDiscussionCompletionHistoryQuery, ListDiscussionsQuery,
    ModeratorSystemPromptListResponse, PlanDiscussionHandoffRequest, ResumeDiscussionRequest,
    ScheduleDiscussionHandoffRequest, UpdateDiscussionRequest, UpsertDiscussionPersonaRequest,
    UpsertModeratorSystemPromptRequest, decode_discussion_completion_cursor,
};

const MAX_DISCUSSION_BODY_BYTES: usize = 4 * 1024 * 1024;
const KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(10);

pub(crate) fn routes(state: BackendState) -> Router<BackendState> {
    Router::new()
        .route(
            "/v1/discussion-personas",
            get(list_discussion_personas).post(upsert_discussion_persona),
        )
        .route(
            "/v1/discussion-personas/{persona_id}",
            delete(delete_discussion_persona),
        )
        .route(
            "/v1/discussion-moderator-prompts",
            get(list_discussion_moderator_prompts).post(upsert_discussion_moderator_prompt),
        )
        .route(
            "/v1/discussion-moderator-prompts/{prompt_id}",
            delete(delete_discussion_moderator_prompt),
        )
        .route(
            "/v1/discussion-completions",
            get(list_discussion_completion_history),
        )
        .route(
            "/v1/discussions",
            get(list_discussions).post(create_discussion),
        )
        .route(
            "/v1/discussions/{session_id}",
            get(get_discussion)
                .patch(update_discussion)
                .delete(delete_discussion),
        )
        .route(
            "/v1/discussions/{session_id}/interventions",
            post(submit_intervention),
        )
        .route(
            "/v1/discussions/{session_id}/extension-decision",
            post(extension_decision),
        )
        .route("/v1/discussions/{session_id}/stop", post(stop_discussion))
        .route(
            "/v1/discussions/{session_id}/resume",
            post(resume_discussion),
        )
        .route("/v1/discussions/{session_id}/fork", post(fork_discussion))
        .route(
            "/v1/discussions/{session_id}/plan-handoff",
            post(plan_handoff),
        )
        .route(
            "/v1/discussions/{session_id}/plan-handoff/stream",
            post(plan_handoff_stream),
        )
        .route("/v1/discussions/{session_id}/adr-draft", post(adr_draft))
        .route(
            "/v1/discussions/{session_id}/schedule-handoff",
            post(schedule_handoff),
        )
        .route(
            "/v1/discussions/{session_id}/compactions",
            post(create_compaction),
        )
        .route(
            "/v1/discussions/{session_id}/stream",
            get(stream_discussion),
        )
        .layer(DefaultBodyLimit::max(MAX_DISCUSSION_BODY_BYTES))
        .route_layer(middleware::from_fn_with_state(
            state,
            require_discussion_operator,
        ))
}

async fn require_discussion_operator(
    State(state): State<BackendState>,
    request: Request,
    next: Next,
) -> Response {
    let Some(principal) = request
        .extensions()
        .get::<AuthenticatedPrincipal>()
        .copied()
    else {
        return (
            StatusCode::UNAUTHORIZED,
            Json(ErrorResponse {
                code: "UNAUTHENTICATED",
                message: "A valid bearer token is required.",
                retryable: false,
            }),
        )
            .into_response();
    };
    if let Err(error) = state.runtime.require_operator(principal) {
        let (status, body) = crate::app_support::runtime_error_response(&error);
        return (status, Json(body)).into_response();
    }
    next.run(request).await
}

async fn list_discussion_personas(State(state): State<BackendState>) -> Response {
    match state.discussion_manager.list_personas().await {
        Ok(personas) => (
            StatusCode::OK,
            Json(DiscussionPersonaListResponse { personas }),
        )
            .into_response(),
        Err(error) => discussion_error_response(&error),
    }
}

async fn upsert_discussion_persona(
    State(state): State<BackendState>,
    Json(payload): Json<UpsertDiscussionPersonaRequest>,
) -> Response {
    match state.discussion_manager.upsert_persona(payload).await {
        Ok(item) => (StatusCode::CREATED, Json(item)).into_response(),
        Err(error) => discussion_error_response(&error),
    }
}

async fn delete_discussion_persona(
    State(state): State<BackendState>,
    Path(persona_id): Path<String>,
) -> Response {
    match state.discussion_manager.delete_persona(&persona_id).await {
        Ok(resp) => (StatusCode::OK, Json(resp)).into_response(),
        Err(error) => discussion_error_response(&error),
    }
}

async fn list_discussion_moderator_prompts(State(state): State<BackendState>) -> Response {
    match state.discussion_manager.list_moderator_prompts().await {
        Ok(prompts) => (
            StatusCode::OK,
            Json(ModeratorSystemPromptListResponse { prompts }),
        )
            .into_response(),
        Err(error) => discussion_error_response(&error),
    }
}

async fn upsert_discussion_moderator_prompt(
    State(state): State<BackendState>,
    Json(payload): Json<UpsertModeratorSystemPromptRequest>,
) -> Response {
    match state
        .discussion_manager
        .upsert_moderator_prompt(payload)
        .await
    {
        Ok(item) => (StatusCode::CREATED, Json(item)).into_response(),
        Err(error) => discussion_error_response(&error),
    }
}

async fn delete_discussion_moderator_prompt(
    State(state): State<BackendState>,
    Path(prompt_id): Path<String>,
) -> Response {
    match state
        .discussion_manager
        .delete_moderator_prompt(&prompt_id)
        .await
    {
        Ok(resp) => (StatusCode::OK, Json(resp)).into_response(),
        Err(error) => discussion_error_response(&error),
    }
}

async fn list_discussions(
    State(state): State<BackendState>,
    Query(query): Query<ListDiscussionsQuery>,
) -> Response {
    match state
        .discussion_manager
        .list_sessions(query.workspace_id.as_deref())
        .await
    {
        Ok(sessions) => (StatusCode::OK, Json(DiscussionListResponse { sessions })).into_response(),
        Err(error) => discussion_error_response(&error),
    }
}

async fn list_discussion_completion_history(
    State(state): State<BackendState>,
    Query(query): Query<ListDiscussionCompletionHistoryQuery>,
) -> Response {
    let limit = query.limit.unwrap_or(100);
    if !(1..=200).contains(&limit) {
        return discussion_error_response(&DiscussionError::InvalidInput(
            "Discussion completion page limit must be between 1 and 200.",
        ));
    }
    let cursor = match query.cursor {
        Some(raw) => match decode_discussion_completion_cursor(&raw) {
            Ok(cursor) => Some(cursor),
            Err(message) => {
                return discussion_error_response(&DiscussionError::InvalidInput(message));
            }
        },
        None => None,
    };
    match state
        .discussion_manager
        .list_completion_history_page(cursor, usize::try_from(limit).unwrap_or(100))
        .await
    {
        Ok(page) => (StatusCode::OK, Json(page)).into_response(),
        Err(error) => discussion_error_response(&error),
    }
}

async fn create_discussion(
    State(state): State<BackendState>,
    Json(payload): Json<CreateDiscussionRequest>,
) -> Response {
    let harness = match state
        .load_discussion_harness_preset(payload.preset_id.as_deref())
        .await
    {
        Ok(harness) => harness,
        Err(error) => return discussion_error_response(&DiscussionError::from(error)),
    };

    match state
        .discussion_manager
        .create_and_start(
            payload,
            harness,
            state.discussion_harness_path.clone(),
            state.process_runner.clone(),
        )
        .await
    {
        Ok(session) => (StatusCode::CREATED, Json(session)).into_response(),
        Err(error) => discussion_error_response(&error),
    }
}

async fn get_discussion(
    State(state): State<BackendState>,
    Path(session_id): Path<String>,
) -> Response {
    match state.discussion_manager.get_session(&session_id).await {
        Ok(session) => (StatusCode::OK, Json(session)).into_response(),
        Err(error) => discussion_error_response(&error),
    }
}

async fn update_discussion(
    State(state): State<BackendState>,
    Path(session_id): Path<String>,
    Json(payload): Json<UpdateDiscussionRequest>,
) -> Response {
    match state
        .discussion_manager
        .update_metadata(&session_id, payload)
        .await
    {
        Ok(session) => (StatusCode::OK, Json(session)).into_response(),
        Err(error) => discussion_error_response(&error),
    }
}

async fn delete_discussion(
    State(state): State<BackendState>,
    Path(session_id): Path<String>,
) -> Response {
    match state
        .discussion_manager
        .delete_session(&session_id, &state.process_runner)
        .await
    {
        Ok(deleted) => (
            StatusCode::OK,
            Json(DiscussionDeleteResponse {
                session_id,
                deleted,
            }),
        )
            .into_response(),
        Err(error) => discussion_error_response(&error),
    }
}

async fn submit_intervention(
    State(state): State<BackendState>,
    Path(session_id): Path<String>,
    Json(payload): Json<DiscussionInterventionRequest>,
) -> Response {
    match Box::pin(state.discussion_manager.submit_intervention(
        &session_id,
        payload,
        state.discussion_harness_path.clone(),
        state.process_runner.clone(),
    ))
    .await
    {
        Ok(session) => (StatusCode::OK, Json(session)).into_response(),
        Err(error) => discussion_error_response(&error),
    }
}

async fn extension_decision(
    State(state): State<BackendState>,
    Path(session_id): Path<String>,
    Json(payload): Json<DiscussionExtensionDecisionRequest>,
) -> Response {
    match state
        .discussion_manager
        .extension_decision(
            &session_id,
            payload,
            state.discussion_harness_path.clone(),
            state.process_runner.clone(),
        )
        .await
    {
        Ok(session) => (StatusCode::OK, Json(session)).into_response(),
        Err(error) => discussion_error_response(&error),
    }
}

async fn stop_discussion(
    State(state): State<BackendState>,
    Path(session_id): Path<String>,
) -> Response {
    match state
        .discussion_manager
        .stop_session(&session_id, &state.process_runner)
        .await
    {
        Ok(session) => (StatusCode::OK, Json(session)).into_response(),
        Err(error) => discussion_error_response(&error),
    }
}

async fn resume_discussion(
    State(state): State<BackendState>,
    Path(session_id): Path<String>,
    body: Bytes,
) -> Response {
    let payload: ResumeDiscussionRequest = match parse_optional_json(&body) {
        Ok(parsed) => parsed,
        Err(error) => return discussion_error_response(&error),
    };
    match state
        .discussion_manager
        .resume_session(
            &session_id,
            payload,
            state.discussion_harness_path.clone(),
            state.process_runner.clone(),
        )
        .await
    {
        Ok(session) => (StatusCode::OK, Json(session)).into_response(),
        Err(error) => discussion_error_response(&error),
    }
}

async fn fork_discussion(
    State(state): State<BackendState>,
    Path(session_id): Path<String>,
    Json(payload): Json<ForkDiscussionRequest>,
) -> Response {
    match Box::pin(state.discussion_manager.fork_session(
        &session_id,
        payload,
        state.discussion_harness_path.clone(),
        state.process_runner.clone(),
    ))
    .await
    {
        Ok(session) => (StatusCode::CREATED, Json(session)).into_response(),
        Err(error) => discussion_error_response(&error),
    }
}

async fn plan_handoff(
    State(state): State<BackendState>,
    Path(session_id): Path<String>,
    body: Bytes,
) -> Response {
    let payload: PlanDiscussionHandoffRequest = match parse_optional_json(&body) {
        Ok(parsed) => parsed,
        Err(error) => return discussion_error_response(&error),
    };
    match state
        .discussion_manager
        .plan_handoff(
            &session_id,
            payload,
            state.discussion_harness_path.clone(),
            &state.process_runner,
        )
        .await
    {
        Ok(resp) => (StatusCode::OK, Json(resp)).into_response(),
        Err(error) => discussion_error_response(&error),
    }
}

async fn plan_handoff_stream(
    State(state): State<BackendState>,
    Path(session_id): Path<String>,
    body: Bytes,
) -> Response {
    let payload: PlanDiscussionHandoffRequest = match parse_optional_json(&body) {
        Ok(parsed) => parsed,
        Err(error) => return discussion_error_response(&error),
    };
    match state
        .discussion_manager
        .start_plan_handoff_stream(
            &session_id,
            payload,
            state.discussion_harness_path.clone(),
            &state.process_runner,
        )
        .await
    {
        Ok(sub) => plan_handoff_sse_response(sub).into_response(),
        Err(error) => discussion_error_response(&error),
    }
}

async fn adr_draft(
    State(state): State<BackendState>,
    Path(session_id): Path<String>,
    body: Bytes,
) -> Response {
    let payload: CreateDiscussionAdrDraftRequest = match parse_optional_json(&body) {
        Ok(parsed) => parsed,
        Err(error) => return discussion_error_response(&error),
    };
    match state
        .discussion_manager
        .adr_draft(
            &session_id,
            payload,
            state.discussion_harness_path.clone(),
            &state.process_runner,
        )
        .await
    {
        Ok(resp) => (StatusCode::OK, Json(resp)).into_response(),
        Err(error) => discussion_error_response(&error),
    }
}

async fn schedule_handoff(
    State(state): State<BackendState>,
    Path(session_id): Path<String>,
    body: Bytes,
) -> Response {
    let payload: ScheduleDiscussionHandoffRequest = match parse_optional_json(&body) {
        Ok(parsed) => parsed,
        Err(error) => return discussion_error_response(&error),
    };
    match state
        .discussion_manager
        .schedule_handoff(
            &session_id,
            payload,
            state.discussion_harness_path.clone(),
            &state.process_runner,
        )
        .await
    {
        Ok(resp) => (StatusCode::OK, Json(resp)).into_response(),
        Err(error) => discussion_error_response(&error),
    }
}

async fn create_compaction(
    State(state): State<BackendState>,
    Path(session_id): Path<String>,
    body: Bytes,
) -> Response {
    let payload: CreateDiscussionCompactionRequest = match parse_optional_json(&body) {
        Ok(parsed) => parsed,
        Err(error) => return discussion_error_response(&error),
    };
    match state
        .discussion_manager
        .create_compaction(
            &session_id,
            payload,
            state.discussion_harness_path.clone(),
            &state.process_runner,
        )
        .await
    {
        Ok(session) => (StatusCode::OK, Json(session)).into_response(),
        Err(error) => discussion_error_response(&error),
    }
}

async fn stream_discussion(
    State(state): State<BackendState>,
    Path(session_id): Path<String>,
) -> Response {
    match state.discussion_manager.subscribe(&session_id).await {
        Ok(sub) => sse_response(sub).into_response(),
        Err(error) => discussion_error_response(&error),
    }
}

fn parse_optional_json<T: DeserializeOwned + Default>(bytes: &[u8]) -> Result<T, DiscussionError> {
    if bytes.iter().all(u8::is_ascii_whitespace) {
        return Ok(T::default());
    }
    serde_json::from_slice(bytes)
        .map_err(|_| DiscussionError::InvalidInput("Malformed JSON request body."))
}

fn sse_response(
    sub: DiscussionSubscription,
) -> Sse<impl Stream<Item = Result<Event, Infallible>> + Send + 'static> {
    let terminal_initial =
        (sub.initial.status != DiscussionStatus::Running).then(|| DiscussionStreamDoneWire {
            session_id: sub.initial.session_id.clone(),
            revision: sub.initial.revision,
            status: sub.initial.status,
        });
    let stream = DiscussionSseStream {
        pending_initial: Some(sub.initial),
        pending_done_after_initial: terminal_initial,
        last_snapshot: None,
        finished: false,
        rx: BroadcastStream::new(sub.rx),
        latest_rx: sub.latest_rx,
    };
    build_sse_response(stream)
}

fn plan_handoff_sse_response(
    sub: DiscussionPlanHandoffSubscription,
) -> Sse<impl Stream<Item = Result<Event, Infallible>> + Send + 'static> {
    let stream = PlanHandoffSseStream {
        _cancel_on_drop: sub.cancel_on_drop,
        rx: sub.rx,
        finished: false,
    };
    build_sse_response(stream)
}

fn build_sse_response<S>(
    stream: S,
) -> Sse<impl Stream<Item = Result<Event, Infallible>> + Send + 'static>
where
    S: Stream<Item = Result<Event, Infallible>> + Send + 'static,
{
    Sse::new(stream).keep_alive(
        KeepAlive::new()
            .interval(KEEP_ALIVE_INTERVAL)
            .text("keepalive"),
    )
}

struct PlanHandoffSseStream {
    _cancel_on_drop: CancelOnDrop,
    rx: mpsc::Receiver<DiscussionPlanHandoffStreamSignal>,
    finished: bool,
}

impl Stream for PlanHandoffSseStream {
    type Item = Result<Event, Infallible>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.finished {
            return Poll::Ready(None);
        }
        match this.rx.poll_recv(cx) {
            Poll::Ready(Some(signal)) => {
                let event = match signal {
                    DiscussionPlanHandoffStreamSignal::Started(started) => {
                        encode_json_event("started", &started)
                    }
                    DiscussionPlanHandoffStreamSignal::LiveEvent(mut live) => {
                        super::handoff::sanitize_live_event_preview(&mut live.event);
                        encode_json_event("live_event", &live)
                    }
                    DiscussionPlanHandoffStreamSignal::Done(done) => {
                        this.finished = true;
                        encode_json_event("done", &done)
                    }
                    DiscussionPlanHandoffStreamSignal::Error(err) => {
                        this.finished = true;
                        encode_json_event("error", &err)
                    }
                };
                Poll::Ready(Some(Ok(event)))
            }
            Poll::Ready(None) => {
                this.finished = true;
                Poll::Ready(None)
            }
            Poll::Pending => Poll::Pending,
        }
    }
}

struct DiscussionSseStream {
    pending_initial: Option<DiscussionSessionResponse>,
    pending_done_after_initial: Option<DiscussionStreamDoneWire>,
    last_snapshot: Option<(u64, DiscussionStatus)>,
    finished: bool,
    rx: BroadcastStream<DiscussionStreamSignal>,
    latest_rx: watch::Receiver<Option<DiscussionSessionResponse>>,
}

fn snapshot_meta_advances(
    last: Option<(u64, DiscussionStatus)>,
    next_revision: u64,
    next_status: DiscussionStatus,
) -> bool {
    match last {
        None => true,
        Some((prev_revision, prev_status)) => {
            next_revision > prev_revision
                || (next_revision == prev_revision
                    && prev_status == DiscussionStatus::Running
                    && next_status != DiscussionStatus::Running)
        }
    }
}

impl Stream for DiscussionSseStream {
    type Item = Result<Event, Infallible>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.finished {
            return Poll::Ready(None);
        }

        if let Some(snapshot) = this.pending_initial.take() {
            this.last_snapshot = Some((snapshot.revision, snapshot.status));
            return Poll::Ready(Some(Ok(encode_json_event("snapshot", &snapshot))));
        }

        if let Some(done) = this.pending_done_after_initial.take() {
            this.finished = true;
            return Poll::Ready(Some(Ok(encode_json_event("done", &done))));
        }

        loop {
            match Pin::new(&mut this.rx).poll_next(cx) {
                Poll::Ready(Some(Ok(DiscussionStreamSignal::Snapshot(snapshot)))) => {
                    if !snapshot_meta_advances(
                        this.last_snapshot,
                        snapshot.revision,
                        snapshot.status,
                    ) {
                        continue;
                    }
                    this.last_snapshot = Some((snapshot.revision, snapshot.status));
                    return Poll::Ready(Some(Ok(encode_json_event("snapshot", &snapshot))));
                }
                Poll::Ready(Some(Ok(DiscussionStreamSignal::LiveEvent(mut live)))) => {
                    super::handoff::sanitize_live_event_preview(&mut live.event);
                    return Poll::Ready(Some(Ok(encode_json_event("live_event", &live))));
                }
                Poll::Ready(Some(Ok(DiscussionStreamSignal::Done(done)))) => {
                    this.finished = true;
                    return Poll::Ready(Some(Ok(encode_json_event("done", &done))));
                }
                Poll::Ready(Some(Err(BroadcastStreamRecvError::Lagged(_)))) => {
                    if let Some(latest) = this.latest_rx.borrow().clone() {
                        let done_wire = (latest.status != DiscussionStatus::Running).then(|| {
                            DiscussionStreamDoneWire {
                                session_id: latest.session_id.clone(),
                                revision: latest.revision,
                                status: latest.status,
                            }
                        });
                        if snapshot_meta_advances(
                            this.last_snapshot,
                            latest.revision,
                            latest.status,
                        ) {
                            this.last_snapshot = Some((latest.revision, latest.status));
                            this.pending_done_after_initial = done_wire;
                            return Poll::Ready(Some(Ok(encode_json_event("snapshot", &latest))));
                        }
                        if let Some(done) = done_wire {
                            this.finished = true;
                            return Poll::Ready(Some(Ok(encode_json_event("done", &done))));
                        }
                    }
                }
                Poll::Ready(None) => {
                    this.finished = true;
                    return Poll::Ready(None);
                }
                Poll::Pending => return Poll::Pending,
            }
        }
    }
}

fn encode_json_event<T: Serialize>(name: &str, payload: &T) -> Event {
    let data = serde_json::to_string(payload).unwrap_or_else(|_| "{}".to_owned());
    Event::default().event(name).data(data)
}

fn discussion_error_response(error: &DiscussionError) -> Response {
    let (status, code, message, retryable) = match error {
        DiscussionError::InvalidInput(msg) => {
            (StatusCode::BAD_REQUEST, "INVALID_INPUT", *msg, false)
        }
        DiscussionError::UnknownPreset => (
            StatusCode::BAD_REQUEST,
            "INVALID_DISCUSSION_PRESET",
            "The requested discussion harness preset was not found.",
            false,
        ),
        DiscussionError::HarnessUnavailable => (
            StatusCode::SERVICE_UNAVAILABLE,
            "DISCUSSION_HARNESS_UNAVAILABLE",
            "The discussion harness configuration is unavailable.",
            true,
        ),
        DiscussionError::NotFound => (
            StatusCode::NOT_FOUND,
            "NOT_FOUND",
            "The requested discussion session was not found.",
            false,
        ),
        DiscussionError::PersonaNotFound => (
            StatusCode::NOT_FOUND,
            "NOT_FOUND",
            "The requested discussion persona was not found.",
            false,
        ),
        DiscussionError::ModeratorPromptNotFound => (
            StatusCode::NOT_FOUND,
            "NOT_FOUND",
            "The requested moderator system prompt was not found.",
            false,
        ),
        DiscussionError::InterventionRequestConflict => (
            StatusCode::CONFLICT,
            "INTERVENTION_REQUEST_CONFLICT",
            "This request identifier is already bound to different intervention input.",
            false,
        ),
        DiscussionError::InvalidState => (
            StatusCode::CONFLICT,
            "INVALID_DISCUSSION_STATE",
            "The discussion session cannot accept this operation in its current state.",
            false,
        ),
        DiscussionError::UnresolvedAttempt => (
            StatusCode::CONFLICT,
            "UNRESOLVED_ATTEMPT",
            "이전 실행의 결과를 아직 확인할 수 없어요(runner에 연결할 수 없거나 아직 실행 중이에요). 잠시 후 다시 시도하거나 포크해서 이어가 주세요.",
            true,
        ),
        DiscussionError::ResumeIncompatible { code, message } => {
            (StatusCode::CONFLICT, *code, *message, false)
        }
        DiscussionError::Capacity => (
            StatusCode::SERVICE_UNAVAILABLE,
            "ORCHESTRATION_CAPACITY",
            "The Orchestration backend has reached its bounded discussion capacity.",
            true,
        ),
        DiscussionError::CliProviderDisabled(provider) => (
            StatusCode::UNPROCESSABLE_ENTITY,
            "CLI_PROVIDER_DISABLED",
            match provider {
                heterarchy_orchestration_runtime::execution_supervisor::RunnerProvider::Codex => {
                    "CLI provider 'codex' is disabled by operator configuration."
                }
                heterarchy_orchestration_runtime::execution_supervisor::RunnerProvider::Agy => {
                    "CLI provider 'agy' is disabled by operator configuration."
                }
                heterarchy_orchestration_runtime::execution_supervisor::RunnerProvider::Claude => {
                    "CLI provider 'claude' is disabled by operator configuration."
                }
            },
            false,
        ),
        DiscussionError::RunnerUnconfigured => (
            StatusCode::SERVICE_UNAVAILABLE,
            "RUNNER_UNAVAILABLE",
            "The local heterarchy-runner daemon is not configured.",
            true,
        ),
        DiscussionError::Unavailable => (
            StatusCode::SERVICE_UNAVAILABLE,
            "ORCHESTRATION_UNAVAILABLE",
            "The discussion service is temporarily unavailable.",
            true,
        ),
    };
    (
        status,
        Json(ErrorResponse {
            code,
            message,
            retryable,
        }),
    )
        .into_response()
}

#[cfg(test)]
mod tests {
    use super::*;
    use std::task::{Context, Poll, Waker};
    use tokio::sync::broadcast;

    fn test_snapshot(
        revision: u64,
        status: DiscussionStatus,
    ) -> Result<DiscussionSessionResponse, serde_json::Error> {
        let slot = |id: &str| {
            serde_json::json!({
                "id": id,
                "provider": "codex",
                "modelId": "gpt-6.1-sol",
                "effect": "high"
            })
        };
        serde_json::from_value(serde_json::json!({
            "sessionId": "00000000-0000-0000-0000-000000000101",
            "requestId": "req-sse-test",
            "title": "SSE Monotonicity",
            "goal": "Verify stream monotonicity",
            "presetId": "default",
            "harnessVersion": "v2",
            "status": status,
            "models": {
                "a": slot("a"),
                "moderator": slot("moderator"),
                "b": slot("b")
            },
            "enableWebSearch": false,
            "roundCounter": 1,
            "maxRounds": 3,
            "steps": [],
            "turns": [],
            "stoppedByUser": false,
            "pendingInterventionsCount": 0,
            "favorite": false,
            "revision": revision,
            "startedAtMs": 1000,
            "createdAtMs": 1000,
            "updatedAtMs": 1000
        }))
    }

    #[test]
    fn discussion_sse_stream_suppresses_stale_and_duplicate_snapshots_and_closes_after_lag()
    -> Result<(), Box<dyn std::error::Error>> {
        let (tx, rx) = broadcast::channel::<DiscussionStreamSignal>(2);
        let initial = test_snapshot(5, DiscussionStatus::Running)?;
        let (latest_tx, latest_rx) = watch::channel(Some(initial.clone()));

        // Queue a stale rev-4 and duplicate rev-5 before the stream polls.
        let _ = tx.send(DiscussionStreamSignal::Snapshot(Box::new(test_snapshot(
            4,
            DiscussionStatus::Running,
        )?)));
        let _ = tx.send(DiscussionStreamSignal::Snapshot(Box::new(test_snapshot(
            5,
            DiscussionStatus::Running,
        )?)));

        let mut stream = DiscussionSseStream {
            pending_initial: Some(initial),
            pending_done_after_initial: None,
            last_snapshot: None,
            finished: false,
            rx: BroadcastStream::new(rx),
            latest_rx,
        };

        let mut cx = Context::from_waker(Waker::noop());
        // 1. Initial rev-5 snapshot is emitted.
        assert!(matches!(
            Pin::new(&mut stream).poll_next(&mut cx),
            Poll::Ready(Some(Ok(_)))
        ));
        assert_eq!(stream.last_snapshot, Some((5, DiscussionStatus::Running)));

        // 2. Both stale rev-4 and duplicate rev-5 are skipped; stream yields Pending.
        assert!(matches!(
            Pin::new(&mut stream).poll_next(&mut cx),
            Poll::Pending
        ));

        // 3. Overflow capacity=2 channel so subscriber lags, while latest_rx moves to terminal rev 6.
        let rev6_running = test_snapshot(6, DiscussionStatus::Running)?;
        let rev6_done = test_snapshot(6, DiscussionStatus::Completed)?;
        let _ = latest_tx.send(Some(rev6_done.clone()));
        let _ = tx.send(DiscussionStreamSignal::Snapshot(Box::new(rev6_running)));
        let _ = tx.send(DiscussionStreamSignal::Snapshot(Box::new(
            rev6_done.clone(),
        )));
        let _ = tx.send(DiscussionStreamSignal::Done(DiscussionStreamDoneWire {
            session_id: rev6_done.session_id.clone(),
            revision: 6,
            status: DiscussionStatus::Completed,
        }));

        // Lagged path emits latest terminal snapshot (rev 6, Completed) and arms pending done.
        assert!(matches!(
            Pin::new(&mut stream).poll_next(&mut cx),
            Poll::Ready(Some(Ok(_)))
        ));
        assert_eq!(stream.last_snapshot, Some((6, DiscussionStatus::Completed)));
        assert!(stream.pending_done_after_initial.is_some());

        // Next poll emits terminal `done`, then stream ends with None.
        assert!(matches!(
            Pin::new(&mut stream).poll_next(&mut cx),
            Poll::Ready(Some(Ok(_)))
        ));
        assert!(matches!(
            Pin::new(&mut stream).poll_next(&mut cx),
            Poll::Ready(None)
        ));
        Ok(())
    }
}
