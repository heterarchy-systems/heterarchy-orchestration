//! Authoritative `GET /v1/model-catalog` HTTP projection.
//!
//! Projects directly from the hot-reloadable runtime model catalog store in
//! `heterarchy_orchestration_runtime::dag_run_autonomous::model_catalog` so HTTP
//! consumers and runtime admission share a single un-divergent source of truth.

use std::collections::BTreeMap;

use axum::extract::State;
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use heterarchy_orchestration_runtime::dag_run_autonomous::model_catalog::{
    BenchmarkModelSpec, ModelCatalog, active_model_catalog, refresh_model_catalog_blocking,
};
use heterarchy_orchestration_sessions::CliEngine;
use serde::{Deserialize, Serialize};

use crate::BackendState;

/// Canonical wire provider identifier (`"codex"` | `"agy"` | `"claude"`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum ModelCatalogProviderWire {
    Codex,
    Agy,
    Claude,
}

impl From<CliEngine> for ModelCatalogProviderWire {
    fn from(engine: CliEngine) -> Self {
        match engine {
            CliEngine::Codex => Self::Codex,
            CliEngine::Agy => Self::Agy,
            CliEngine::Claude => Self::Claude,
        }
    }
}

/// Per-role numeric affinity weights (`0..=100`) serialized with `SCREAMING_SNAKE_CASE` keys.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub struct ModelRoleAffinityWire {
    pub coordinator: u8,
    pub leader_candidate: u8,
    pub worker: u8,
    pub verifier: u8,
}

/// Recommended reasoning effort per role serialized with `SCREAMING_SNAKE_CASE` keys.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE", deny_unknown_fields)]
pub struct ModelRecommendedEffectsWire {
    pub coordinator: String,
    pub leader_candidate: String,
    pub worker: String,
    pub verifier: String,
}

/// Default model IDs assigned to Discussion seats (`a`, `moderator`, `b`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DiscussionSeatDefaultsWire {
    pub a: String,
    pub moderator: String,
    pub b: String,
}

/// Wire specification for one active benchmark model entry.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BenchmarkModelSpecWire {
    pub id: String,
    pub provider: ModelCatalogProviderWire,
    pub display_name: String,
    pub supports_fast_mode: bool,
    pub strength_label: String,
    pub effects: Vec<String>,
    pub default_effect: String,
    pub role_affinity: ModelRoleAffinityWire,
    pub recommended_effects: ModelRecommendedEffectsWire,
}

impl From<&BenchmarkModelSpec> for BenchmarkModelSpecWire {
    fn from(spec: &BenchmarkModelSpec) -> Self {
        Self {
            id: spec.id.clone(),
            provider: ModelCatalogProviderWire::from(spec.provider),
            display_name: spec.display_name.clone(),
            supports_fast_mode: spec.supports_fast_mode,
            strength_label: spec.strength_label.clone(),
            effects: spec.effects.clone(),
            default_effect: spec.default_effect.clone(),
            role_affinity: ModelRoleAffinityWire {
                coordinator: spec.role_affinity.coordinator,
                leader_candidate: spec.role_affinity.leader_candidate,
                worker: spec.role_affinity.worker,
                verifier: spec.role_affinity.verifier,
            },
            recommended_effects: ModelRecommendedEffectsWire {
                coordinator: spec.recommended_effects.coordinator.clone(),
                leader_candidate: spec.recommended_effects.leader_candidate.clone(),
                worker: spec.recommended_effects.worker.clone(),
                verifier: spec.recommended_effects.verifier.clone(),
            },
        }
    }
}

/// Authoritative `GET /v1/model-catalog` response payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ModelCatalogHttpResponse {
    pub schema_version: u32,
    pub catalog_version: String,
    pub default_model_id: String,
    pub default_discussion_assistant_model_id: String,
    pub discussion_assistant_model_ids: Vec<String>,
    pub discussion_seat_defaults: DiscussionSeatDefaultsWire,
    pub effect_titles: BTreeMap<String, String>,
    pub effect_runner_efforts: BTreeMap<String, String>,
    pub models: Vec<BenchmarkModelSpecWire>,
}

impl ModelCatalogHttpResponse {
    /// Project one validated [`ModelCatalog`] snapshot onto the HTTP wire contract.
    #[must_use]
    pub fn from_catalog(catalog: &ModelCatalog) -> Self {
        Self {
            schema_version: catalog.schema_version,
            catalog_version: catalog.catalog_version.clone(),
            default_model_id: catalog.default_model_id.clone(),
            default_discussion_assistant_model_id: catalog
                .default_discussion_assistant_model_id
                .clone(),
            discussion_assistant_model_ids: catalog.discussion_assistant_model_ids.clone(),
            discussion_seat_defaults: DiscussionSeatDefaultsWire {
                a: catalog.discussion_seat_defaults.a.clone(),
                moderator: catalog.discussion_seat_defaults.moderator.clone(),
                b: catalog.discussion_seat_defaults.b.clone(),
            },
            effect_titles: catalog.effect_titles.clone(),
            effect_runner_efforts: catalog.effect_runner_efforts.clone(),
            models: catalog
                .models
                .iter()
                .map(BenchmarkModelSpecWire::from)
                .collect(),
        }
    }

    /// Project the currently active runtime model catalog onto the HTTP wire contract.
    #[must_use]
    pub fn canonical() -> Self {
        let catalog = active_model_catalog();
        Self::from_catalog(&catalog)
    }
}

#[derive(Debug, Serialize)]
#[serde(rename_all = "camelCase")]
struct ModelCatalogUnavailableResponse {
    code: &'static str,
    message: String,
    retryable: bool,
}

pub(crate) fn routes() -> Router<BackendState> {
    Router::new().route("/v1/model-catalog", get(get_model_catalog))
}

async fn get_model_catalog(State(state): State<BackendState>) -> Response {
    let store_override = state.model_catalog_store.clone();
    let refreshed = tokio::task::spawn_blocking(move || match store_override {
        Some(store) => store.refresh_blocking(),
        None => refresh_model_catalog_blocking(),
    })
    .await;

    match refreshed {
        Ok(Ok(catalog)) => (
            StatusCode::OK,
            Json(ModelCatalogHttpResponse::from_catalog(&catalog)),
        )
            .into_response(),
        Ok(Err(failure)) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ModelCatalogUnavailableResponse {
                code: "MODEL_CATALOG_UNAVAILABLE",
                message: failure.redacted_http_message(),
                retryable: true,
            }),
        )
            .into_response(),
        Err(_) => (
            StatusCode::SERVICE_UNAVAILABLE,
            Json(ModelCatalogUnavailableResponse {
                code: "MODEL_CATALOG_UNAVAILABLE",
                message: "Model catalog refresh task failed.".to_owned(),
                retryable: true,
            }),
        )
            .into_response(),
    }
}

#[cfg(test)]
mod tests;
