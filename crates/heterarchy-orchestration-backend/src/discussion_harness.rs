//! Axum HTTP query adapter and backward-compatible re-exports for the externalized
//! Discussion Harness configuration.

pub use heterarchy_discussion_engine::discussion_harness::*;

use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde::Deserialize;

use crate::{BackendState, ErrorResponse};

#[derive(Debug, Default, Deserialize)]
struct DiscussionHarnessQuery {
    #[serde(default)]
    preset: Option<String>,
}

pub(crate) fn routes() -> Router<BackendState> {
    Router::new().route("/v1/discussion-harness", get(get_discussion_harness))
}

async fn get_discussion_harness(
    State(state): State<BackendState>,
    Query(query): Query<DiscussionHarnessQuery>,
) -> Response {
    let preset = match query.preset {
        Some(raw) => {
            let trimmed = raw.trim();
            if trimmed.is_empty() {
                return (
                    StatusCode::BAD_REQUEST,
                    Json(ErrorResponse {
                        code: "INVALID_DISCUSSION_PRESET",
                        message: "The requested discussion harness preset was not found.",
                        retryable: false,
                    }),
                )
                    .into_response();
            }
            Some(trimmed.to_owned())
        }
        None => None,
    };
    match state
        .load_discussion_harness_preset(preset.as_deref())
        .await
    {
        Ok(harness) => (
            StatusCode::OK,
            Json(DiscussionHarnessHttpResponse {
                harness,
                context_budgets: DiscussionHarnessContextBudgetsWire::canonical(),
            }),
        )
            .into_response(),
        Err(DiscussionHarnessError::UnknownPreset) => (
            StatusCode::BAD_REQUEST,
            Json(ErrorResponse {
                code: "INVALID_DISCUSSION_PRESET",
                message: "The requested discussion harness preset was not found.",
                retryable: false,
            }),
        )
            .into_response(),
        Err(error) => {
            tracing::warn!(%error, "discussion harness configuration unavailable");
            (
                StatusCode::SERVICE_UNAVAILABLE,
                Json(ErrorResponse {
                    code: "DISCUSSION_HARNESS_UNAVAILABLE",
                    message: "The discussion harness configuration is unavailable.",
                    retryable: true,
                }),
            )
                .into_response()
        }
    }
}

#[cfg(test)]
mod tests;
