use std::convert::Infallible;
use std::pin::Pin;
use std::task::{Context, Poll};
use std::time::Duration;

use axum::body::Bytes;
use axum::extract::{DefaultBodyLimit, Path, Query, State};
use axum::http::StatusCode;
use axum::response::sse::{Event, KeepAlive, Sse};
use axum::response::{IntoResponse, Response};
use axum::routing::{delete, get, post};
use axum::{Json, Router};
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
    ForkDiscussionRequest, ListDiscussionsQuery, ModeratorSystemPromptListResponse,
    PlanDiscussionHandoffRequest, ResumeDiscussionRequest, UpdateDiscussionRequest,
    UpsertDiscussionPersonaRequest, UpsertModeratorSystemPromptRequest,
};

const MAX_DISCUSSION_BODY_BYTES: usize = 512 * 1024;
const KEEP_ALIVE_INTERVAL: Duration = Duration::from_secs(10);

pub(crate) fn routes() -> Router<BackendState> {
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
            "/v1/discussions/{session_id}/compactions",
            post(create_compaction),
        )
        .route(
            "/v1/discussions/{session_id}/stream",
            get(stream_discussion),
        )
        .layer(DefaultBodyLimit::max(MAX_DISCUSSION_BODY_BYTES))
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
    match state
        .discussion_manager
        .submit_intervention(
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
    let terminal_initial = sub.initial.status != DiscussionStatus::Running;
    let stream = DiscussionSseStream {
        pending_initial: Some(sub.initial),
        pending_done_after_initial: terminal_initial,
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
    pending_done_after_initial: bool,
    finished: bool,
    rx: BroadcastStream<DiscussionStreamSignal>,
    latest_rx: watch::Receiver<Option<DiscussionSessionResponse>>,
}

impl Stream for DiscussionSseStream {
    type Item = Result<Event, Infallible>;

    fn poll_next(self: Pin<&mut Self>, cx: &mut Context<'_>) -> Poll<Option<Self::Item>> {
        let this = self.get_mut();
        if this.finished {
            return Poll::Ready(None);
        }

        if let Some(snapshot) = this.pending_initial.take() {
            return Poll::Ready(Some(Ok(encode_json_event("snapshot", &snapshot))));
        }

        if this.pending_done_after_initial {
            this.finished = true;
            if let Some(latest) = this.latest_rx.borrow().clone() {
                let done = DiscussionStreamDoneWire {
                    session_id: latest.session_id,
                    revision: latest.revision,
                    status: latest.status,
                };
                return Poll::Ready(Some(Ok(encode_json_event("done", &done))));
            }
            return Poll::Ready(None);
        }

        loop {
            match Pin::new(&mut this.rx).poll_next(cx) {
                Poll::Ready(Some(Ok(DiscussionStreamSignal::Snapshot(snapshot)))) => {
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
                        if latest.status != DiscussionStatus::Running {
                            this.pending_done_after_initial = true;
                        }
                        return Poll::Ready(Some(Ok(encode_json_event("snapshot", &latest))));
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
