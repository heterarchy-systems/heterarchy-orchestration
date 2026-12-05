//! Externalized Discussion Harness TOML loader, validator, and HTTP query adapter.
//!
//! All discussion wording, participant role instructions, counter-perspective
//! rules, and convergence gate templates live exclusively in external TOML
//! configuration (`HETERARCHY_DISCUSSION_HARNESS_PATH` or
//! `<workspace_root>/config/discussion_harness.toml`).

use std::collections::HashSet;
use std::env;
use std::fs::{self, File};
use std::io::Read;
#[cfg(unix)]
use std::os::unix::fs::MetadataExt as _;
use std::path::{Path, PathBuf};

use axum::extract::{Query, State};
use axum::http::StatusCode;
use axum::response::{IntoResponse, Response};
use axum::routing::get;
use axum::{Json, Router};
use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::{BackendState, ErrorResponse};

/// Environment variable overriding the external Discussion Harness TOML file path.
pub const DISCUSSION_HARNESS_PATH_ENV: &str = "HETERARCHY_DISCUSSION_HARNESS_PATH";

const DEFAULT_RELATIVE_CONFIG_PATH: &str = "config/discussion_harness.toml";
const DEFAULT_HARNESS_ID: &str = "discussion-arena";
const DEFAULT_HARNESS_VERSION: &str = "2026.11.1";
const DEFAULT_PRESET_ID: &str = "standard-debate";
const BUNDLED_DISCUSSION_HARNESS_TOML: &str =
    include_str!("../../../config/discussion_harness.toml");
const MAX_HARNESS_BYTES: usize = 128 * 1024;
const EXPECTED_SCHEMA_VERSION: u32 = 1;
const MIN_DEFAULT_MAX_ROUNDS: u32 = 2;
const MAX_DEFAULT_MAX_ROUNDS: u32 = 16;
const MIN_TURN_TIMEOUT_SECS: u64 = 60;
const MAX_TURN_TIMEOUT_SECS: u64 = 3_600;
const DEFAULT_STANDARD_TURN_SECS: u64 = 900;
const DEFAULT_HIGH_TURN_SECS: u64 = 1_800;
const DEFAULT_XHIGH_TURN_SECS: u64 = 2_700;

/// Redacted errors produced while locating, loading, or validating Discussion Harness TOML.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum DiscussionHarnessError {
    #[error("discussion harness path environment configuration is invalid")]
    InvalidPath,
    #[error("discussion harness configuration file was not found")]
    MissingFile,
    #[error("discussion harness configuration file could not be read")]
    ReadFailed,
    #[error("discussion harness configuration exceeds maximum size")]
    TooLarge,
    #[error("discussion harness configuration is not valid UTF-8")]
    InvalidEncoding,
    #[error("discussion harness TOML document is malformed")]
    InvalidToml,
    #[error("discussion harness specification failed schema validation")]
    InvalidSchema,
    #[error("requested discussion harness preset was not found")]
    UnknownPreset,
}

/// Participant role identifier inside Discussion Harness steps.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DiscussionParticipantRole {
    A,
    B,
    C,
    D,
    E,
    Moderator,
}

impl DiscussionParticipantRole {
    /// Canonical ordered list of all possible debater seat roles.
    pub const CANONICAL_DEBATERS: [Self; 5] = [Self::A, Self::B, Self::C, Self::D, Self::E];

    /// Lowercase wire slug for this seat role.
    #[must_use]
    pub const fn as_slug(self) -> &'static str {
        match self {
            Self::A => "a",
            Self::B => "b",
            Self::C => "c",
            Self::D => "d",
            Self::E => "e",
            Self::Moderator => "moderator",
        }
    }

    /// Single-letter uppercase tag for debater seats (`None` for moderator).
    #[must_use]
    pub const fn debater_letter(self) -> Option<&'static str> {
        match self {
            Self::A => Some("A"),
            Self::B => Some("B"),
            Self::C => Some("C"),
            Self::D => Some("D"),
            Self::E => Some("E"),
            Self::Moderator => None,
        }
    }

    /// Zero-based canonical debater index (`0..=4`) or `None` for moderator.
    #[must_use]
    pub const fn debater_index(self) -> Option<usize> {
        match self {
            Self::A => Some(0),
            Self::B => Some(1),
            Self::C => Some(2),
            Self::D => Some(3),
            Self::E => Some(4),
            Self::Moderator => None,
        }
    }

    /// Canonical `models`-path `participantId` used for scoped skills and attributions.
    #[must_use]
    pub const fn canonical_participant_id(self) -> &'static str {
        match self {
            Self::A => "seat-1",
            Self::B => "seat-2",
            Self::C => "seat-3",
            Self::D => "seat-4",
            Self::E => "seat-5",
            Self::Moderator => "moderator",
        }
    }
}

fn default_harness_id() -> String {
    DEFAULT_HARNESS_ID.to_owned()
}

fn default_harness_version() -> String {
    DEFAULT_HARNESS_VERSION.to_owned()
}

fn default_preset_id() -> String {
    DEFAULT_PRESET_ID.to_owned()
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
#[allow(clippy::struct_field_names)]
struct RawDiscussionTimeouts {
    #[serde(default = "default_standard_turn_secs")]
    standard_turn_secs: u64,
    #[serde(default = "default_high_turn_secs")]
    high_turn_secs: u64,
    #[serde(default = "default_xhigh_turn_secs")]
    xhigh_turn_secs: u64,
}

impl Default for RawDiscussionTimeouts {
    fn default() -> Self {
        Self {
            standard_turn_secs: DEFAULT_STANDARD_TURN_SECS,
            high_turn_secs: DEFAULT_HIGH_TURN_SECS,
            xhigh_turn_secs: DEFAULT_XHIGH_TURN_SECS,
        }
    }
}

const fn default_standard_turn_secs() -> u64 {
    DEFAULT_STANDARD_TURN_SECS
}

const fn default_high_turn_secs() -> u64 {
    DEFAULT_HIGH_TURN_SECS
}

const fn default_xhigh_turn_secs() -> u64 {
    DEFAULT_XHIGH_TURN_SECS
}

/// Validated reasoning-tiered per-turn timeout policy loaded from `[timeouts]`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct DiscussionTurnTimeouts {
    pub standard_turn_secs: u64,
    pub high_turn_secs: u64,
    pub xhigh_turn_secs: u64,
}

impl Default for DiscussionTurnTimeouts {
    fn default() -> Self {
        Self {
            standard_turn_secs: DEFAULT_STANDARD_TURN_SECS,
            high_turn_secs: DEFAULT_HIGH_TURN_SECS,
            xhigh_turn_secs: DEFAULT_XHIGH_TURN_SECS,
        }
    }
}

impl DiscussionTurnTimeouts {
    /// Select the per-turn timeout matching the participant's reasoning `effect`
    /// (resolved through the active model catalog's `runner_effort` mapping)
    /// and whether the step is a convergence/synthesis gate.
    #[must_use]
    pub fn turn_timeout_for(self, effect: &str, is_convergence_gate: bool) -> std::time::Duration {
        let catalog =
            heterarchy_orchestration_runtime::swarm_autonomous::model_catalog::active_model_catalog(
            );
        self.turn_timeout_for_in(&catalog, effect, is_convergence_gate)
    }

    /// Select the per-turn timeout for `effect` using one explicit [`ModelCatalog`] snapshot.
    #[must_use]
    pub fn turn_timeout_for_in(
        self,
        catalog: &heterarchy_orchestration_runtime::swarm_autonomous::model_catalog::ModelCatalog,
        effect: &str,
        is_convergence_gate: bool,
    ) -> std::time::Duration {
        let resolved = catalog.resolve_runner_effort(effect.trim());
        let normalized = resolved.trim().to_ascii_lowercase();
        let secs = match normalized.as_str() {
            "xhigh" | "extra" | "max" => self.xhigh_turn_secs,
            "high" => self.high_turn_secs,
            _ if is_convergence_gate => self.standard_turn_secs.max(self.high_turn_secs),
            _ => self.standard_turn_secs,
        };
        std::time::Duration::from_secs(secs)
    }

    /// Return the highest configured turn timeout across all reasoning tiers.
    #[must_use]
    pub const fn max_turn_timeout(self) -> std::time::Duration {
        std::time::Duration::from_secs(self.xhigh_turn_secs)
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawDiscussionHarness {
    schema_version: u32,
    #[serde(default = "default_harness_id")]
    harness_id: String,
    #[serde(default = "default_harness_version")]
    version: String,
    #[serde(default = "default_preset_id")]
    default_preset_id: String,
    default_max_rounds: u32,
    #[serde(default)]
    timeouts: RawDiscussionTimeouts,
    system: RawDiscussionSystem,
    convergence_gate: RawConvergenceGate,
    initial_steps: Vec<RawInitialStep>,
    adaptive_round_steps: Vec<RawAdaptiveRoundStep>,
    human_followup_steps: Vec<RawFollowupStep>,
    injected_steering_step: RawInjectedSteeringStep,
    #[serde(default)]
    presets: Vec<RawDiscussionPreset>,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawDiscussionPreset {
    id: String,
    display_name: String,
    description: String,
    #[serde(default)]
    default_max_rounds: Option<u32>,
    #[serde(default)]
    timeouts: Option<RawDiscussionTimeouts>,
    #[serde(default)]
    system: Option<RawDiscussionSystem>,
    #[serde(default)]
    convergence_gate: Option<RawConvergenceGate>,
    #[serde(default)]
    initial_steps: Option<Vec<RawInitialStep>>,
    #[serde(default)]
    adaptive_round_steps: Option<Vec<RawAdaptiveRoundStep>>,
    #[serde(default)]
    human_followup_steps: Option<Vec<RawFollowupStep>>,
    #[serde(default)]
    injected_steering_step: Option<RawInjectedSteeringStep>,
}

fn default_participant_preamble() -> String {
    crate::discussion::prompt::default_participant_preamble_md().to_owned()
}

fn default_untrusted_turns_guard() -> String {
    crate::discussion::prompt::default_untrusted_turns_guard_md().to_owned()
}

fn default_citation_harness() -> String {
    crate::discussion::prompt::default_citation_harness_md().to_owned()
}

fn default_debater_constitution() -> String {
    crate::discussion::prompt::default_debater_constitution_md().to_owned()
}

fn default_moderator_constitution() -> String {
    crate::discussion::prompt::default_moderator_constitution_md().to_owned()
}

fn default_assistant_constitution() -> String {
    crate::discussion::prompt::default_assistant_constitution_md().to_owned()
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawDiscussionSystem {
    #[serde(default = "default_participant_preamble")]
    participant_preamble: String,
    #[serde(default = "default_untrusted_turns_guard")]
    untrusted_turns_guard: String,
    #[serde(default = "default_citation_harness")]
    citation_harness: String,
    injected_steering_prefix: String,
    #[serde(default = "default_debater_constitution")]
    debater_constitution: String,
    #[serde(default = "default_moderator_constitution")]
    moderator_constitution: String,
    #[serde(default = "default_assistant_constitution")]
    assistant_constitution: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawConvergenceGate {
    concluded_tag: String,
    continue_tag: String,
    gate_instruction_template: String,
    final_synthesis_instruction: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawInitialStep {
    round: u32,
    role: DiscussionParticipantRole,
    #[serde(default)]
    opening: bool,
    #[serde(default)]
    blind_parallel: bool,
    #[serde(default)]
    convergence_gate: bool,
    short_label: String,
    title: String,
    instruction: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawAdaptiveRoundStep {
    role: DiscussionParticipantRole,
    #[serde(default)]
    convergence_gate: bool,
    short_label: String,
    title: String,
    #[serde(default)]
    final_short_label: Option<String>,
    #[serde(default)]
    final_title: Option<String>,
    instruction: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawFollowupStep {
    role: DiscussionParticipantRole,
    #[serde(default)]
    convergence_gate: bool,
    short_label: String,
    title: String,
    instruction: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawInjectedSteeringStep {
    role: DiscussionParticipantRole,
    short_label: String,
    title: String,
    instruction: String,
}

/// Summary metadata for one configured Discussion Harness preset (`camelCase`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionHarnessPresetSummaryWire {
    pub id: String,
    pub display_name: String,
    pub description: String,
    pub default_max_rounds: u32,
}

/// Validated `camelCase` HTTP wire DTO returned by `GET /v1/discussion-harness`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionHarnessResponse {
    pub schema_version: u32,
    #[serde(default = "default_harness_id")]
    pub harness_id: String,
    #[serde(default = "default_harness_version")]
    pub version: String,
    #[serde(default = "default_preset_id")]
    pub active_preset_id: String,
    #[serde(default)]
    pub presets: Vec<DiscussionHarnessPresetSummaryWire>,
    pub default_max_rounds: u32,
    #[serde(skip, default)]
    pub timeouts: DiscussionTurnTimeouts,
    pub system: DiscussionSystemWire,
    pub convergence_gate: DiscussionConvergenceGateWire,
    pub initial_steps: Vec<DiscussionInitialStepWire>,
    pub adaptive_round_steps: Vec<DiscussionAdaptiveStepWire>,
    pub human_followup_steps: Vec<DiscussionFollowupStepWire>,
    pub injected_steering_step: DiscussionSteeringStepWire,
}

/// System prompt harness sections (`camelCase`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionSystemWire {
    pub participant_preamble: String,
    pub untrusted_turns_guard: String,
    pub citation_harness: String,
    pub injected_steering_prefix: String,
    #[serde(default = "default_debater_constitution")]
    pub debater_constitution: String,
    #[serde(default = "default_moderator_constitution")]
    pub moderator_constitution: String,
    #[serde(default = "default_assistant_constitution")]
    pub assistant_constitution: String,
}

/// Moderator convergence gate tags and instruction templates (`camelCase`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionConvergenceGateWire {
    pub concluded_tag: String,
    pub continue_tag: String,
    pub gate_instruction_template: String,
    pub final_synthesis_instruction: String,
}

/// Concrete initial two-round step definition (`camelCase`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionInitialStepWire {
    pub step_index: usize,
    pub round: u32,
    pub role: DiscussionParticipantRole,
    pub opening: bool,
    #[serde(default)]
    pub blind_parallel: bool,
    pub convergence_gate: bool,
    pub short_label: String,
    pub title: String,
    pub instruction: String,
}

/// Adaptive extension round step template (`camelCase`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionAdaptiveStepWire {
    pub role: DiscussionParticipantRole,
    pub convergence_gate: bool,
    pub short_label: String,
    pub title: String,
    #[serde(default)]
    pub final_short_label: Option<String>,
    #[serde(default)]
    pub final_title: Option<String>,
    pub instruction: String,
}

/// Human intervention follow-up step definition (`camelCase`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionFollowupStepWire {
    pub role: DiscussionParticipantRole,
    pub convergence_gate: bool,
    pub short_label: String,
    pub title: String,
    pub instruction: String,
}

/// Injected mid-round moderator steering step (`camelCase`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionSteeringStepWire {
    pub role: DiscussionParticipantRole,
    pub short_label: String,
    pub title: String,
    pub instruction: String,
}

/// Prompt and skill token/byte limits for a single Discussion context preset (`camelCase`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionContextBudgetPresetWire {
    pub prompt_tokens: usize,
    pub prompt_bytes: usize,
    pub per_seat_skill_tokens: usize,
    pub session_unique_skill_tokens: usize,
}

impl DiscussionContextBudgetPresetWire {
    #[must_use]
    pub const fn for_preset(preset: crate::discussion::wire::DiscussionContextPreset) -> Self {
        Self {
            prompt_tokens: preset.max_prompt_tokens(),
            prompt_bytes: preset.max_prompt_bytes(),
            per_seat_skill_tokens: preset.max_seat_skill_tokens(),
            session_unique_skill_tokens: preset.max_session_unique_skill_tokens(),
        }
    }
}

/// Authoritative Discussion context and skill budget limits returned by `GET /v1/discussion-harness`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionHarnessContextBudgetsWire {
    pub standard: DiscussionContextBudgetPresetWire,
    pub deep: DiscussionContextBudgetPresetWire,
    pub per_skill_cap_tokens: usize,
    pub max_attached_skills: usize,
}

impl DiscussionHarnessContextBudgetsWire {
    #[must_use]
    pub const fn canonical() -> Self {
        use crate::discussion::wire::{
            DiscussionContextPreset, MAX_ATTACHED_SKILLS, MAX_SKILL_INSTRUCTION_TOKENS,
        };
        Self {
            standard: DiscussionContextBudgetPresetWire::for_preset(
                DiscussionContextPreset::Standard,
            ),
            deep: DiscussionContextBudgetPresetWire::for_preset(DiscussionContextPreset::Deep),
            per_skill_cap_tokens: MAX_SKILL_INSTRUCTION_TOKENS,
            max_attached_skills: MAX_ATTACHED_SKILLS,
        }
    }
}

/// Route-level HTTP response DTO for `GET /v1/discussion-harness`.
///
/// Wraps [`DiscussionHarnessResponse`] via `#[serde(flatten)]` so `contextBudgets` is served on
/// the HTTP query endpoint without altering `DiscussionFrozenPromptBundle.harness_snapshot` or its
/// persisted SHA-256 digest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionHarnessHttpResponse {
    #[serde(flatten)]
    pub harness: DiscussionHarnessResponse,
    pub context_budgets: DiscussionHarnessContextBudgetsWire,
}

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

/// Resolve the Discussion Harness TOML file path from `HETERARCHY_DISCUSSION_HARNESS_PATH`
/// or `<workspace_root>/config/discussion_harness.toml`.
///
/// # Errors
/// Returns [`DiscussionHarnessError::InvalidPath`] when the env override is empty
/// or invalid, or [`DiscussionHarnessError::MissingFile`] when no default config exists.
pub fn resolve_default_path() -> Result<PathBuf, DiscussionHarnessError> {
    if let Some(raw_env) = env::var_os(DISCUSSION_HARNESS_PATH_ENV) {
        let value = raw_env
            .into_string()
            .map_err(|_| DiscussionHarnessError::InvalidPath)?;
        let trimmed = value.trim();
        if trimmed.is_empty() || trimmed.contains('\0') {
            return Err(DiscussionHarnessError::InvalidPath);
        }
        return Ok(PathBuf::from(trimmed));
    }

    let mut roots = Vec::with_capacity(3);
    if let Ok(cwd) = env::current_dir() {
        roots.push(cwd);
    }
    if let Ok(exe) = env::current_exe() {
        roots.push(exe);
    }
    #[cfg(test)]
    roots.push(PathBuf::from(env!("CARGO_MANIFEST_DIR")));

    for root in roots {
        for ancestor in root.ancestors() {
            let candidate = ancestor.join(DEFAULT_RELATIVE_CONFIG_PATH);
            if fs::symlink_metadata(&candidate).is_ok_and(|meta| {
                let ft = meta.file_type();
                !ft.is_symlink() && ft.is_file()
            }) {
                return Ok(candidate);
            }
        }
    }
    Err(DiscussionHarnessError::MissingFile)
}

/// Load and validate the Discussion Harness configuration from the default path
/// or bundled fallback when no explicit path override is set.
///
/// # Errors
/// Propagates path resolution, bounded file reading, TOML parsing, and schema
/// validation failures.
pub fn load_default() -> Result<DiscussionHarnessResponse, DiscussionHarnessError> {
    load_default_preset(None)
}

/// Load and validate one named preset from the default Discussion Harness configuration.
///
/// # Errors
/// Propagates path resolution, bounded file reading, TOML parsing, schema validation,
/// or unknown preset errors.
pub fn load_default_preset(
    preset_id: Option<&str>,
) -> Result<DiscussionHarnessResponse, DiscussionHarnessError> {
    if env::var_os(DISCUSSION_HARNESS_PATH_ENV).is_some() {
        let path = resolve_default_path()?;
        return load_from_path_preset(&path, preset_id);
    }
    match resolve_default_path() {
        Ok(path) => load_from_path_preset(&path, preset_id),
        Err(DiscussionHarnessError::MissingFile) => {
            parse_and_validate_preset(BUNDLED_DISCUSSION_HARNESS_TOML, preset_id)
        }
        Err(error) => Err(error),
    }
}

/// Load and validate the Discussion Harness configuration from `path`.
///
/// # Errors
/// Rejects empty/missing files, files larger than `128 KiB`, non-UTF-8 input,
/// malformed TOML, or invalid schema constraints.
pub fn load_from_path(path: &Path) -> Result<DiscussionHarnessResponse, DiscussionHarnessError> {
    load_from_path_preset(path, None)
}

/// Load and validate one named preset from an explicit TOML `path`.
///
/// # Errors
/// Rejects empty/missing files, files larger than `128 KiB`, non-UTF-8 input,
/// malformed TOML, invalid schema constraints, or unknown preset ids.
pub fn load_from_path_preset(
    path: &Path,
    preset_id: Option<&str>,
) -> Result<DiscussionHarnessResponse, DiscussionHarnessError> {
    if path.as_os_str().is_empty() || path.as_os_str().as_encoded_bytes().contains(&0) {
        return Err(DiscussionHarnessError::InvalidPath);
    }
    let bytes = read_bounded(path, MAX_HARNESS_BYTES)?;
    let source =
        std::str::from_utf8(&bytes).map_err(|_| DiscussionHarnessError::InvalidEncoding)?;
    parse_and_validate_preset(source, preset_id)
}

/// Parse and validate a Discussion Harness TOML document.
///
/// # Errors
/// Rejects malformed TOML, unknown fields, mismatched schema versions, missing
/// required template placeholders, or invalid step/role layouts.
pub fn parse_and_validate(
    source: &str,
) -> Result<DiscussionHarnessResponse, DiscussionHarnessError> {
    parse_and_validate_preset(source, None)
}

/// Parse and validate a Discussion Harness TOML document and select `preset_id`.
///
/// # Errors
/// Rejects malformed TOML, unknown fields, mismatched schema versions, invalid
/// presets, or missing placeholders.
pub fn parse_and_validate_preset(
    source: &str,
    preset_id: Option<&str>,
) -> Result<DiscussionHarnessResponse, DiscussionHarnessError> {
    let raw: RawDiscussionHarness =
        toml::from_str(source).map_err(|_| DiscussionHarnessError::InvalidToml)?;
    validate_and_project_preset(raw, preset_id)
}

fn validate_and_project_preset(
    raw: RawDiscussionHarness,
    requested_preset: Option<&str>,
) -> Result<DiscussionHarnessResponse, DiscussionHarnessError> {
    if raw.schema_version != EXPECTED_SCHEMA_VERSION {
        return Err(DiscussionHarnessError::InvalidSchema);
    }
    require_nonempty(&raw.harness_id)?;
    require_nonempty(&raw.version)?;
    validate_preset_slug(&raw.default_preset_id)?;

    let base_projection = validate_component_set(
        raw.default_max_rounds,
        raw.timeouts,
        &raw.system,
        &raw.convergence_gate,
        &raw.initial_steps,
        &raw.adaptive_round_steps,
        &raw.human_followup_steps,
        &raw.injected_steering_step,
    )?;
    let validated_presets = validate_presets(&raw)?;

    let target_preset_id = requested_preset.unwrap_or(&raw.default_preset_id);
    validate_preset_slug(target_preset_id).map_err(|_| DiscussionHarnessError::UnknownPreset)?;

    let (summaries, active_components) =
        select_preset_components(&raw, target_preset_id, base_projection, validated_presets)?;

    Ok(DiscussionHarnessResponse {
        schema_version: raw.schema_version,
        harness_id: raw.harness_id,
        version: raw.version,
        active_preset_id: target_preset_id.to_owned(),
        presets: summaries,
        default_max_rounds: active_components.default_max_rounds,
        timeouts: active_components.timeouts,
        system: active_components.system,
        convergence_gate: active_components.convergence_gate,
        initial_steps: active_components.initial_steps,
        adaptive_round_steps: active_components.adaptive_round_steps,
        human_followup_steps: active_components.human_followup_steps,
        injected_steering_step: active_components.injected_steering_step,
    })
}

fn validate_presets(
    raw: &RawDiscussionHarness,
) -> Result<
    Vec<(
        DiscussionHarnessPresetSummaryWire,
        ValidatedHarnessComponents,
    )>,
    DiscussionHarnessError,
> {
    let mut seen_ids = HashSet::new();
    let mut validated_presets = Vec::with_capacity(raw.presets.len());
    for preset in &raw.presets {
        validate_preset_slug(&preset.id)?;
        require_nonempty(&preset.display_name)?;
        require_nonempty(&preset.description)?;
        if !seen_ids.insert(preset.id.as_str()) {
            return Err(DiscussionHarnessError::InvalidSchema);
        }
        let max_rounds = preset.default_max_rounds.unwrap_or(raw.default_max_rounds);
        let projected = validate_component_set(
            max_rounds,
            preset.timeouts.unwrap_or(raw.timeouts),
            preset.system.as_ref().unwrap_or(&raw.system),
            preset
                .convergence_gate
                .as_ref()
                .unwrap_or(&raw.convergence_gate),
            preset
                .initial_steps
                .as_deref()
                .unwrap_or(&raw.initial_steps),
            preset
                .adaptive_round_steps
                .as_deref()
                .unwrap_or(&raw.adaptive_round_steps),
            preset
                .human_followup_steps
                .as_deref()
                .unwrap_or(&raw.human_followup_steps),
            preset
                .injected_steering_step
                .as_ref()
                .unwrap_or(&raw.injected_steering_step),
        )?;
        validated_presets.push((
            DiscussionHarnessPresetSummaryWire {
                id: preset.id.clone(),
                display_name: preset.display_name.clone(),
                description: preset.description.clone(),
                default_max_rounds: max_rounds,
            },
            projected,
        ));
    }
    if !validated_presets.is_empty()
        && !validated_presets
            .iter()
            .any(|(summary, _)| summary.id == raw.default_preset_id)
    {
        return Err(DiscussionHarnessError::InvalidSchema);
    }
    Ok(validated_presets)
}

fn select_preset_components(
    raw: &RawDiscussionHarness,
    target_preset_id: &str,
    base_projection: ValidatedHarnessComponents,
    validated_presets: Vec<(
        DiscussionHarnessPresetSummaryWire,
        ValidatedHarnessComponents,
    )>,
) -> Result<
    (
        Vec<DiscussionHarnessPresetSummaryWire>,
        ValidatedHarnessComponents,
    ),
    DiscussionHarnessError,
> {
    if validated_presets.is_empty() {
        if target_preset_id != raw.default_preset_id {
            return Err(DiscussionHarnessError::UnknownPreset);
        }
        return Ok((
            vec![DiscussionHarnessPresetSummaryWire {
                id: raw.default_preset_id.clone(),
                display_name: "표준 3자 심층 토론".to_owned(),
                description: "기본 다자간 심층 토론 프리셋".to_owned(),
                default_max_rounds: raw.default_max_rounds,
            }],
            base_projection,
        ));
    }
    let selected = validated_presets
        .iter()
        .find(|(summary, _)| summary.id == target_preset_id)
        .map(|(_, components)| components.clone())
        .ok_or(DiscussionHarnessError::UnknownPreset)?;
    let summaries = validated_presets
        .into_iter()
        .map(|(summary, _)| summary)
        .collect();
    Ok((summaries, selected))
}

#[derive(Clone)]
struct ValidatedHarnessComponents {
    default_max_rounds: u32,
    timeouts: DiscussionTurnTimeouts,
    system: DiscussionSystemWire,
    convergence_gate: DiscussionConvergenceGateWire,
    initial_steps: Vec<DiscussionInitialStepWire>,
    adaptive_round_steps: Vec<DiscussionAdaptiveStepWire>,
    human_followup_steps: Vec<DiscussionFollowupStepWire>,
    injected_steering_step: DiscussionSteeringStepWire,
}

#[allow(clippy::too_many_arguments)]
fn validate_component_set(
    default_max_rounds: u32,
    timeouts: RawDiscussionTimeouts,
    system: &RawDiscussionSystem,
    convergence_gate: &RawConvergenceGate,
    initial_steps: &[RawInitialStep],
    adaptive_round_steps: &[RawAdaptiveRoundStep],
    human_followup_steps: &[RawFollowupStep],
    injected_steering_step: &RawInjectedSteeringStep,
) -> Result<ValidatedHarnessComponents, DiscussionHarnessError> {
    if !(MIN_DEFAULT_MAX_ROUNDS..=MAX_DEFAULT_MAX_ROUNDS).contains(&default_max_rounds) {
        return Err(DiscussionHarnessError::InvalidSchema);
    }
    if !(MIN_TURN_TIMEOUT_SECS..=MAX_TURN_TIMEOUT_SECS).contains(&timeouts.standard_turn_secs)
        || !(MIN_TURN_TIMEOUT_SECS..=MAX_TURN_TIMEOUT_SECS).contains(&timeouts.high_turn_secs)
        || !(MIN_TURN_TIMEOUT_SECS..=MAX_TURN_TIMEOUT_SECS).contains(&timeouts.xhigh_turn_secs)
        || timeouts.standard_turn_secs > timeouts.high_turn_secs
        || timeouts.high_turn_secs > timeouts.xhigh_turn_secs
    {
        return Err(DiscussionHarnessError::InvalidSchema);
    }
    let validated_timeouts = DiscussionTurnTimeouts {
        standard_turn_secs: timeouts.standard_turn_secs,
        high_turn_secs: timeouts.high_turn_secs,
        xhigh_turn_secs: timeouts.xhigh_turn_secs,
    };

    require_nonempty(&system.participant_preamble)?;
    require_nonempty(&system.untrusted_turns_guard)?;
    require_nonempty(&system.citation_harness)?;
    require_nonempty(&system.injected_steering_prefix)?;
    require_nonempty(&system.debater_constitution)?;
    require_nonempty(&system.moderator_constitution)?;
    require_nonempty(&system.assistant_constitution)?;

    validate_gate_tag(&convergence_gate.concluded_tag)?;
    validate_gate_tag(&convergence_gate.continue_tag)?;
    if convergence_gate.concluded_tag == convergence_gate.continue_tag {
        return Err(DiscussionHarnessError::InvalidSchema);
    }
    require_nonempty(&convergence_gate.gate_instruction_template)?;
    if !convergence_gate
        .gate_instruction_template
        .contains("{current_round}")
        || !convergence_gate
            .gate_instruction_template
            .contains("{max_rounds}")
        || !convergence_gate
            .gate_instruction_template
            .contains(&convergence_gate.concluded_tag)
        || !convergence_gate
            .gate_instruction_template
            .contains(&convergence_gate.continue_tag)
    {
        return Err(DiscussionHarnessError::InvalidSchema);
    }
    require_nonempty(&convergence_gate.final_synthesis_instruction)?;

    let validated_initial = validate_initial_steps(initial_steps.to_vec())?;
    let validated_adaptive = validate_adaptive_steps(adaptive_round_steps.to_vec())?;
    let validated_followup = validate_followup_steps(human_followup_steps.to_vec())?;

    if injected_steering_step.role != DiscussionParticipantRole::Moderator {
        return Err(DiscussionHarnessError::InvalidSchema);
    }
    require_nonempty(&injected_steering_step.short_label)?;
    require_nonempty(&injected_steering_step.title)?;
    require_nonempty(&injected_steering_step.instruction)?;

    Ok(ValidatedHarnessComponents {
        default_max_rounds,
        timeouts: validated_timeouts,
        system: DiscussionSystemWire {
            participant_preamble: system.participant_preamble.clone(),
            untrusted_turns_guard: system.untrusted_turns_guard.clone(),
            citation_harness: system.citation_harness.clone(),
            injected_steering_prefix: system.injected_steering_prefix.clone(),
            debater_constitution: system.debater_constitution.clone(),
            moderator_constitution: system.moderator_constitution.clone(),
            assistant_constitution: system.assistant_constitution.clone(),
        },
        convergence_gate: DiscussionConvergenceGateWire {
            concluded_tag: convergence_gate.concluded_tag.clone(),
            continue_tag: convergence_gate.continue_tag.clone(),
            gate_instruction_template: convergence_gate.gate_instruction_template.clone(),
            final_synthesis_instruction: convergence_gate.final_synthesis_instruction.clone(),
        },
        initial_steps: validated_initial,
        adaptive_round_steps: validated_adaptive,
        human_followup_steps: validated_followup,
        injected_steering_step: DiscussionSteeringStepWire {
            role: injected_steering_step.role,
            short_label: injected_steering_step.short_label.clone(),
            title: injected_steering_step.title.clone(),
            instruction: injected_steering_step.instruction.clone(),
        },
    })
}

fn validate_preset_slug(slug: &str) -> Result<(), DiscussionHarnessError> {
    if slug.is_empty()
        || slug.len() > 64
        || !slug
            .chars()
            .all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '-' || ch == '_')
    {
        return Err(DiscussionHarnessError::InvalidSchema);
    }
    Ok(())
}

fn validate_initial_steps(
    steps: Vec<RawInitialStep>,
) -> Result<Vec<DiscussionInitialStepWire>, DiscussionHarnessError> {
    const EXPECTED_LAYOUT: [(u32, DiscussionParticipantRole, bool, bool); 6] = [
        (1, DiscussionParticipantRole::A, true, false),
        (1, DiscussionParticipantRole::B, false, false),
        (1, DiscussionParticipantRole::Moderator, false, false),
        (2, DiscussionParticipantRole::A, false, false),
        (2, DiscussionParticipantRole::B, false, false),
        (2, DiscussionParticipantRole::Moderator, false, true),
    ];

    if steps.len() != EXPECTED_LAYOUT.len() {
        return Err(DiscussionHarnessError::InvalidSchema);
    }

    if steps[0].blind_parallel != steps[1].blind_parallel {
        return Err(DiscussionHarnessError::InvalidSchema);
    }

    let mut out = Vec::with_capacity(steps.len());
    for (index, (step, (expected_round, expected_role, expected_opening, expected_gate))) in
        steps.into_iter().zip(EXPECTED_LAYOUT).enumerate()
    {
        if index >= 2 && step.blind_parallel {
            return Err(DiscussionHarnessError::InvalidSchema);
        }
        let opening_valid = if index == 1 && step.blind_parallel {
            true
        } else {
            step.opening == expected_opening
        };
        if step.round != expected_round
            || step.role != expected_role
            || !opening_valid
            || step.convergence_gate != expected_gate
        {
            return Err(DiscussionHarnessError::InvalidSchema);
        }
        require_nonempty(&step.short_label)?;
        require_nonempty(&step.title)?;
        require_nonempty(&step.instruction)?;
        out.push(DiscussionInitialStepWire {
            step_index: index,
            round: step.round,
            role: step.role,
            opening: step.opening,
            blind_parallel: step.blind_parallel,
            convergence_gate: step.convergence_gate,
            short_label: step.short_label,
            title: step.title,
            instruction: step.instruction,
        });
    }
    Ok(out)
}

fn validate_adaptive_steps(
    steps: Vec<RawAdaptiveRoundStep>,
) -> Result<Vec<DiscussionAdaptiveStepWire>, DiscussionHarnessError> {
    const EXPECTED_LAYOUT: [(DiscussionParticipantRole, bool); 3] = [
        (DiscussionParticipantRole::A, false),
        (DiscussionParticipantRole::B, false),
        (DiscussionParticipantRole::Moderator, true),
    ];

    if steps.len() != EXPECTED_LAYOUT.len() {
        return Err(DiscussionHarnessError::InvalidSchema);
    }

    let mut out = Vec::with_capacity(steps.len());
    for (step, (expected_role, expected_gate)) in steps.into_iter().zip(EXPECTED_LAYOUT) {
        if step.role != expected_role || step.convergence_gate != expected_gate {
            return Err(DiscussionHarnessError::InvalidSchema);
        }
        require_nonempty(&step.short_label)?;
        require_nonempty(&step.title)?;
        require_nonempty(&step.instruction)?;
        if !step.title.contains("{round}") {
            return Err(DiscussionHarnessError::InvalidSchema);
        }
        if !expected_gate && !step.short_label.contains("{round}") {
            return Err(DiscussionHarnessError::InvalidSchema);
        }
        if let Some(ref label) = step.final_short_label {
            require_nonempty(label)?;
        }
        if let Some(ref title) = step.final_title {
            require_nonempty(title)?;
        }
        if expected_gate && (step.final_short_label.is_none() || step.final_title.is_none()) {
            return Err(DiscussionHarnessError::InvalidSchema);
        }
        out.push(DiscussionAdaptiveStepWire {
            role: step.role,
            convergence_gate: step.convergence_gate,
            short_label: step.short_label,
            title: step.title,
            final_short_label: step.final_short_label,
            final_title: step.final_title,
            instruction: step.instruction,
        });
    }
    Ok(out)
}

fn validate_followup_steps(
    steps: Vec<RawFollowupStep>,
) -> Result<Vec<DiscussionFollowupStepWire>, DiscussionHarnessError> {
    const EXPECTED_LAYOUT: [(DiscussionParticipantRole, bool); 4] = [
        (DiscussionParticipantRole::Moderator, false),
        (DiscussionParticipantRole::A, false),
        (DiscussionParticipantRole::B, false),
        (DiscussionParticipantRole::Moderator, true),
    ];

    if steps.len() != EXPECTED_LAYOUT.len() {
        return Err(DiscussionHarnessError::InvalidSchema);
    }

    let mut out = Vec::with_capacity(steps.len());
    for (step, (expected_role, expected_gate)) in steps.into_iter().zip(EXPECTED_LAYOUT) {
        if step.role != expected_role || step.convergence_gate != expected_gate {
            return Err(DiscussionHarnessError::InvalidSchema);
        }
        require_nonempty(&step.short_label)?;
        require_nonempty(&step.title)?;
        require_nonempty(&step.instruction)?;
        out.push(DiscussionFollowupStepWire {
            role: step.role,
            convergence_gate: step.convergence_gate,
            short_label: step.short_label,
            title: step.title,
            instruction: step.instruction,
        });
    }
    Ok(out)
}

fn require_nonempty(value: &str) -> Result<(), DiscussionHarnessError> {
    if value.trim().is_empty() {
        return Err(DiscussionHarnessError::InvalidSchema);
    }
    Ok(())
}

fn validate_gate_tag(tag: &str) -> Result<(), DiscussionHarnessError> {
    if tag.is_empty()
        || tag
            .bytes()
            .any(|b| b.is_ascii_control() || b.is_ascii_whitespace())
    {
        return Err(DiscussionHarnessError::InvalidSchema);
    }
    Ok(())
}

fn read_bounded(path: &Path, maximum: usize) -> Result<Vec<u8>, DiscussionHarnessError> {
    let link_meta = fs::symlink_metadata(path).map_err(|error| {
        if error.kind() == std::io::ErrorKind::NotFound {
            DiscussionHarnessError::MissingFile
        } else {
            DiscussionHarnessError::ReadFailed
        }
    })?;
    let link_type = link_meta.file_type();
    if link_type.is_symlink() || !link_type.is_file() {
        return Err(DiscussionHarnessError::ReadFailed);
    }
    let file = File::open(path).map_err(|error| {
        if error.kind() == std::io::ErrorKind::NotFound {
            DiscussionHarnessError::MissingFile
        } else {
            DiscussionHarnessError::ReadFailed
        }
    })?;
    let meta = file
        .metadata()
        .map_err(|_| DiscussionHarnessError::ReadFailed)?;
    if !meta.is_file() {
        return Err(DiscussionHarnessError::ReadFailed);
    }
    #[cfg(unix)]
    if meta.dev() != link_meta.dev() || meta.ino() != link_meta.ino() {
        return Err(DiscussionHarnessError::ReadFailed);
    }
    let read_limit = u64::try_from(maximum)
        .ok()
        .and_then(|limit| limit.checked_add(1))
        .ok_or(DiscussionHarnessError::TooLarge)?;
    if meta.len() >= read_limit {
        return Err(DiscussionHarnessError::TooLarge);
    }
    let mut bytes = Vec::with_capacity(maximum.min(16 * 1024));
    file.take(read_limit)
        .read_to_end(&mut bytes)
        .map_err(|_| DiscussionHarnessError::ReadFailed)?;
    if bytes.len() > maximum {
        return Err(DiscussionHarnessError::TooLarge);
    }
    Ok(bytes)
}

#[cfg(test)]
mod tests;
