use std::collections::{HashMap, HashSet};
use std::fmt::Write as _;

use base64::Engine as _;
use heterarchy_orchestration_runtime::dag_run_autonomous::model_catalog::{
    ModelCatalog, active_model_catalog,
};
use heterarchy_orchestration_runtime::execution_supervisor::{
    CliRunEvent, MAX_ATTACHED_IMAGES, MAX_TOTAL_IMAGE_BYTES, RunnerActionKind, RunnerLiveEvent,
    RunnerProvider, validate_attached_image_paths,
};
use heterarchy_orchestration_sessions::CliEngine;
use serde::{Deserialize, Serialize};
use sha2::{Digest, Sha256};

use crate::discussion_harness::{DiscussionHarnessResponse, DiscussionParticipantRole};

pub use super::blueprint::{
    AutopilotCoverageAnswerInput, AutopilotCoverageAxis, AutopilotCoverageQuestionWire,
    AutopilotCoverageStatus, AutopilotPreflightCoverageRequest, AutopilotPreflightCoverageResponse,
    BlueprintAcceptanceCriterionWire, BlueprintConvergenceLoopSpecWire,
    BlueprintRecommendedRosterSlotWire, BlueprintRosterProvider, BlueprintRosterRole,
    BlueprintSliceRole, BlueprintSliceWire, BlueprintTaskLane, BlueprintValidationError,
    DagBlueprintHandoffWire, evaluate_autopilot_preflight_coverage, normalize_slice_write_path,
    synthesize_fallback_dag_blueprint, validate_dag_blueprint, write_paths_overlap,
};
pub(super) const MAX_GOAL_CHARS: usize = 64_000;
pub(super) const MAX_TITLE_CHARS: usize = 200;
pub(super) const MAX_BRANCH_LABEL_CHARS: usize = 160;
pub(super) const MAX_INTERVENTION_CHARS: usize = 32_000;
pub const MAX_ATTACHED_SKILLS: usize = 32;
pub const MAX_SKILL_INSTRUCTION_TOKENS: usize = 16_000;
pub const MAX_SKILL_INSTRUCTION_BYTES: usize = MAX_SKILL_INSTRUCTION_TOKENS * 3;
pub const STANDARD_PROMPT_TOKENS: usize = 80_000;
pub const STANDARD_PROMPT_BYTES: usize = STANDARD_PROMPT_TOKENS * 3;
pub const DEEP_PROMPT_TOKENS: usize = 200_000;
pub const DEEP_PROMPT_BYTES: usize = DEEP_PROMPT_TOKENS * 3;
pub const STANDARD_SEAT_SKILL_TOKENS: usize = 24_000;
pub const DEEP_SEAT_SKILL_TOKENS: usize = 48_000;
pub const STANDARD_SESSION_UNIQUE_SKILL_TOKENS: usize = 96_000;
pub const DEEP_SESSION_UNIQUE_SKILL_TOKENS: usize = 160_000;
pub const STANDARD_ASSISTANT_BRIEF_TOTAL_TOKENS: usize = 6_000;
pub const STANDARD_ASSISTANT_BRIEF_TOTAL_BYTES: usize = STANDARD_ASSISTANT_BRIEF_TOTAL_TOKENS * 3;
pub const STANDARD_ASSISTANT_BRIEF_SINGLE_TOKENS: usize = 3_500;
pub const STANDARD_ASSISTANT_BRIEF_SINGLE_BYTES: usize = STANDARD_ASSISTANT_BRIEF_SINGLE_TOKENS * 3;
pub const DEEP_ASSISTANT_BRIEF_TOTAL_TOKENS: usize = 16_000;
pub const DEEP_ASSISTANT_BRIEF_TOTAL_BYTES: usize = DEEP_ASSISTANT_BRIEF_TOTAL_TOKENS * 3;
pub const DEEP_ASSISTANT_BRIEF_SINGLE_TOKENS: usize = 9_000;
pub const DEEP_ASSISTANT_BRIEF_SINGLE_BYTES: usize = DEEP_ASSISTANT_BRIEF_SINGLE_TOKENS * 3;
pub(super) const MAX_LIVE_EVENTS_PER_STEP: usize = 128;
pub(super) const MAX_PERSONA_INSTRUCTIONS_CHARS: usize = 16_000;
pub(crate) const MAX_DISCUSSION_ASSISTANTS_PER_SEAT: u8 = 3;
pub const MIN_DISCUSSION_DEBATERS: usize = 2;
pub const MAX_DISCUSSION_DEBATERS: usize = 8;
pub const DEFAULT_DISCUSSION_DEBATERS: usize = 3;
pub const DEFAULT_DISCUSSION_MAX_CONCURRENCY: u32 = 2;
pub const MAX_ACTIVE_DISCUSSION_ISSUES: usize = 5;
pub const MAX_MODERATOR_PROMPT_CHARS: usize = 32_000;
pub const MAX_PARTICIPANT_ID_CHARS: usize = 64;
pub(crate) const ASSISTANT_SKILL_SCOPE_SUFFIX: &str = ":assistant";

/// Canonical UTF-8 token estimator shared identically across Rust, Python, and TypeScript:
/// `ceil(utf8_bytes / 3)`.
#[must_use]
pub const fn estimate_tokens_utf8(text: &str) -> usize {
    text.len().div_ceil(3)
}

/// Session context and skill budget tier (`"standard"` or `"deep"`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DiscussionContextPreset {
    #[default]
    Standard,
    Deep,
}

impl DiscussionContextPreset {
    #[must_use]
    pub const fn max_prompt_tokens(self) -> usize {
        match self {
            Self::Standard => STANDARD_PROMPT_TOKENS,
            Self::Deep => DEEP_PROMPT_TOKENS,
        }
    }

    #[must_use]
    pub const fn max_prompt_bytes(self) -> usize {
        match self {
            Self::Standard => STANDARD_PROMPT_BYTES,
            Self::Deep => DEEP_PROMPT_BYTES,
        }
    }

    #[must_use]
    pub const fn max_seat_skill_tokens(self) -> usize {
        match self {
            Self::Standard => STANDARD_SEAT_SKILL_TOKENS,
            Self::Deep => DEEP_SEAT_SKILL_TOKENS,
        }
    }

    #[must_use]
    pub const fn max_session_unique_skill_tokens(self) -> usize {
        match self {
            Self::Standard => STANDARD_SESSION_UNIQUE_SKILL_TOKENS,
            Self::Deep => DEEP_SESSION_UNIQUE_SKILL_TOKENS,
        }
    }

    #[must_use]
    pub const fn max_assistant_brief_total_bytes(self) -> usize {
        match self {
            Self::Standard => STANDARD_ASSISTANT_BRIEF_TOTAL_BYTES,
            Self::Deep => DEEP_ASSISTANT_BRIEF_TOTAL_BYTES,
        }
    }

    #[must_use]
    pub const fn max_assistant_brief_single_bytes(self) -> usize {
        match self {
            Self::Standard => STANDARD_ASSISTANT_BRIEF_SINGLE_BYTES,
            Self::Deep => DEEP_ASSISTANT_BRIEF_SINGLE_BYTES,
        }
    }
}

/// Compute lowercase hex SHA-256 digest for arbitrary bytes (e.g. verified local evidence files).
#[must_use]
pub fn sha256_bytes_hex(input: &[u8]) -> String {
    let digest = Sha256::digest(input);
    let mut out = String::with_capacity(64);
    for byte in digest {
        let _ = write!(out, "{byte:02x}");
    }
    out
}

/// Compute lowercase hex SHA-256 digest for frozen instruction/spec/baseline snapshots.
#[must_use]
pub fn sha256_hex(input: &str) -> String {
    sha256_bytes_hex(input.as_bytes())
}

fn strip_baked_assistant_suffix(raw: &str) -> &str {
    ["-low", "-medium", "-high", "-xhigh", "-extra", "-max"]
        .into_iter()
        .find_map(|suffix| raw.strip_suffix(suffix))
        .unwrap_or(raw)
}

/// Returns `true` iff `(provider, model_id)` belongs to `catalog`'s backstage Discussion
/// assistant pool (provider-independent of parent seat).
#[must_use]
pub fn is_allowed_discussion_assistant_model_in(
    catalog: &ModelCatalog,
    provider: RunnerProvider,
    model_id: &str,
) -> bool {
    if heterarchy_orchestration_sessions::is_retired_model_id(model_id) {
        return false;
    }
    let trimmed = model_id.trim();
    if trimmed.is_empty() {
        return false;
    }
    let full_without_colon = trimmed
        .split_once(':')
        .map_or(trimmed, |(head, _)| head)
        .trim()
        .to_ascii_lowercase();

    let without_provider = trimmed.rsplit('/').next().unwrap_or(trimmed);
    let leaf_without_colon = without_provider
        .split_once(':')
        .map_or(without_provider, |(head, _)| head)
        .trim()
        .to_ascii_lowercase();

    let expected_engine = match provider {
        RunnerProvider::Codex => CliEngine::Codex,
        RunnerProvider::Agy => CliEngine::Agy,
        RunnerProvider::Claude => CliEngine::Claude,
    };
    let matches_candidate = |candidate: &str| {
        catalog
            .discussion_assistant_model_ids
            .iter()
            .any(|id| id.eq_ignore_ascii_case(candidate))
            && catalog.models.iter().any(|spec| {
                spec.id.eq_ignore_ascii_case(candidate) && spec.provider == expected_engine
            })
    };
    if matches_candidate(&full_without_colon) || matches_candidate(&leaf_without_colon) {
        return true;
    }
    let full_base = strip_baked_assistant_suffix(&full_without_colon);
    let leaf_base = strip_baked_assistant_suffix(&leaf_without_colon);
    matches_candidate(full_base) || matches_candidate(leaf_base)
}

/// Returns `true` iff `(provider, model_id)` belongs to the active model catalog's
/// backstage Discussion assistant pool (provider-independent of parent seat).
#[must_use]
pub fn is_allowed_discussion_assistant_model(provider: RunnerProvider, model_id: &str) -> bool {
    let catalog = active_model_catalog();
    is_allowed_discussion_assistant_model_in(&catalog, provider, model_id)
}

/// Error returned when validating Discussion API input payloads.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DiscussionValidationError {
    InvalidInput(&'static str),
}

/// Participant or human role on a recorded turn.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DiscussionRole {
    A,
    Moderator,
    B,
    C,
    D,
    E,
    Human,
}

impl From<DiscussionParticipantRole> for DiscussionRole {
    fn from(value: DiscussionParticipantRole) -> Self {
        match value {
            DiscussionParticipantRole::A => Self::A,
            DiscussionParticipantRole::Moderator => Self::Moderator,
            DiscussionParticipantRole::B => Self::B,
            DiscussionParticipantRole::C => Self::C,
            DiscussionParticipantRole::D => Self::D,
            DiscussionParticipantRole::E => Self::E,
        }
    }
}

/// Round 1 speaking order for 4..=6 seat Roundtable sessions (`models.c` present).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DiscussionRound1Mode {
    #[default]
    Parallel,
    Sequential,
}

/// Durable lifecycle state of one Discussion session.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DiscussionStatus {
    Running,
    Completed,
    Partial,
    Unavailable,
}

/// Authoritative reason why an epoch ended.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiscussionTerminationReason {
    Converged,
    MaxRoundsReached,
    UserStopped,
    Failed,
}

/// Consensus and remaining-disagreement classification of a Moderator synthesis.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiscussionConsensusOutcome {
    ExplicitConsensus,
    RemainingDisagreement,
    InsufficientEvidence,
}

/// Durable completion record finalized atomically for one Discussion epoch.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionEpochCompletionWire {
    pub epoch_number: u32,
    pub conclusion_turn_seq: u32,
    pub ended_at_ms: i64,
    pub termination_reason: DiscussionTerminationReason,
    pub consensus_outcome: DiscussionConsensusOutcome,
    pub has_concrete_disagreement: bool,
    pub summary_headline: String,
}

/// Durable receipt returned by `POST /v1/discussions/{session_id}/interventions`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionInterventionReceiptWire {
    pub request_id: String,
    pub assigned_epoch: u32,
    pub disposition: String,
    pub committed_at_ms: i64,
    pub summary_headline: String,
    #[serde(default)]
    pub kind: Option<DiscussionInterventionKind>,
    #[serde(default)]
    pub lifecycle: Option<DiscussionInterventionLifecycle>,
    #[serde(default)]
    pub expected_boundary: Option<String>,
}

/// Interactive extension prompt surfaced when `max_rounds` is reached with unresolved issues.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionPendingExtensionWire {
    pub epoch_number: u32,
    pub suggested_extra_rounds: u32,
    pub reason: String,
    pub trigger_kind: String,
    pub requested_at_ms: i64,
}

/// Request body for `POST /v1/discussions/{session_id}/extension-decision`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionExtensionDecisionRequest {
    pub approve: bool,
    #[serde(default)]
    pub extra_rounds: Option<u32>,
}

/// Recorded DAG execution launch linked to a saved implementation plan.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionPlanLaunchWire {
    pub run_id: String,
    pub execution_mode: String,
    pub title: String,
    pub launched_at_ms: i64,
}

/// Persisted Moderator implementation plan entry in a Discussion session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionPlanHistoryItemWire {
    pub plan_id: String,
    pub plan_title: String,
    pub plan_prompt: String,
    pub recommended_mode: String,
    pub moderator_model: String,
    #[serde(default)]
    pub cited_paths: Vec<String>,
    pub generated_at_ms: i64,
    #[serde(default)]
    pub launches: Vec<DiscussionPlanLaunchWire>,
}

/// Launch metadata attached via `PATCH /v1/discussions/{session_id}` when starting a run.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct RecordDiscussionPlanLaunchWire {
    #[serde(default)]
    pub plan_id: Option<String>,
    pub run_id: String,
    pub execution_mode: String,
    pub title: String,
    #[serde(default)]
    pub launched_at_ms: Option<i64>,
}

/// Lifecycle state of one planned or dynamically appended step.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DiscussionStepStatus {
    Pending,
    Running,
    Completed,
    Stopped,
    Failed,
}

/// Allowed seat assignment scope on a `.toml` Discussion Persona.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DiscussionPersonaRoleScope {
    Any,
    A,
    Moderator,
    B,
    C,
    D,
    E,
    Triad,
    Debater,
    Pack,
}

/// Seat persona ID references for a `roleScope = "triad"` or `"pack"` composition pack.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionTriadPersonaSeatsWire {
    pub a: String,
    pub moderator: String,
    pub b: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub c: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub d: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub e: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub extra_debaters: Vec<String>,
}

/// Optional session-level defaults attached to a `roleScope = "pack"` or `"triad"` persona.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionPackDefaultsWire {
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub moderator_prompt_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub max_rounds: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub enable_web_search: Option<bool>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub round1_mode: Option<DiscussionRound1Mode>,
}

/// Optional per-seat model/profile, skill, and assistant preset inside a pack persona.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionPackSeatConfigWire {
    pub seat: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub persona_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub profile_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub model_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub effect: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attached_skills: Vec<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assistant_count: Option<u8>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assistant_provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assistant_model_id: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub assistant_effect: Option<String>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub assistant_skills: Vec<String>,
}

/// Persona item returned by `GET /v1/discussion-personas` and `POST /v1/discussion-personas`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionPersonaItemWire {
    pub persona_id: String,
    pub display_name: String,
    pub description: String,
    pub role_scope: DiscussionPersonaRoleScope,
    #[serde(default)]
    pub categories: Vec<String>,
    pub instructions: String,
    #[serde(default)]
    pub seats: Option<DiscussionTriadPersonaSeatsWire>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_profile: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_provider: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_model: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub default_effect: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub pack_defaults: Option<DiscussionPackDefaultsWire>,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub seat_configs: Vec<DiscussionPackSeatConfigWire>,
    pub built_in: bool,
    pub updated_at_ms: i64,
}

/// Response returned by `GET /v1/discussion-personas`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionPersonaListResponse {
    pub personas: Vec<DiscussionPersonaItemWire>,
}

/// Request body for `POST /v1/discussion-personas`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpsertDiscussionPersonaRequest {
    #[serde(default)]
    pub file_name: Option<String>,
    pub toml_content: String,
    #[serde(default)]
    pub overwrite: bool,
}

/// Response returned by `DELETE /v1/discussion-personas/{persona_id}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionPersonaDeleteResponse {
    pub persona_id: String,
    pub deleted: bool,
}

/// Requested persona selection sent in `CreateDiscussionRequest`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionRequestedPersonasWire {
    #[serde(default)]
    pub a: Option<String>,
    #[serde(default)]
    pub moderator: Option<String>,
    #[serde(default)]
    pub b: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub c: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub d: Option<String>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub e: Option<String>,
    #[serde(default)]
    pub triad_persona_id: Option<String>,
}

/// Resolved & snapshotted persona applied to one seat in a Discussion session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionAppliedPersonaWire {
    pub persona_id: String,
    pub display_name: String,
    pub instructions: String,
}

/// Resolved persona snapshot stored on a Discussion session (3..=6 seats).
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionAppliedPersonasWire {
    #[serde(default)]
    pub a: Option<DiscussionAppliedPersonaWire>,
    #[serde(default)]
    pub moderator: Option<DiscussionAppliedPersonaWire>,
    #[serde(default)]
    pub b: Option<DiscussionAppliedPersonaWire>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub c: Option<DiscussionAppliedPersonaWire>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub d: Option<DiscussionAppliedPersonaWire>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub e: Option<DiscussionAppliedPersonaWire>,
}

impl DiscussionAppliedPersonasWire {
    #[must_use]
    pub fn seat(&self, role: DiscussionParticipantRole) -> Option<&DiscussionAppliedPersonaWire> {
        match role {
            DiscussionParticipantRole::A => self.a.as_ref(),
            DiscussionParticipantRole::Moderator => self.moderator.as_ref(),
            DiscussionParticipantRole::B => self.b.as_ref(),
            DiscussionParticipantRole::C => self.c.as_ref(),
            DiscussionParticipantRole::D => self.d.as_ref(),
            DiscussionParticipantRole::E => self.e.as_ref(),
        }
    }
}

/// Persisted Alexandria/Obsidian ADR commit receipt attached to a Discussion session.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionAdrReceiptWire {
    pub note_id: String,
    pub path: String,
    pub content_hash: String,
    pub wikilink: String,
    pub saved_at_ms: i64,
}

/// Configured model & effect assignment for silent backstage research assistants
/// attached to a debater seat (`a` or `b` only; never `moderator`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionSeatAssistantSpecWire {
    pub id: String,
    #[serde(default)]
    pub label: Option<String>,
    pub provider: RunnerProvider,
    pub model_id: String,
    pub effect: String,
    #[serde(default)]
    pub attached_skills: Vec<String>,
}

/// Configured model & effect assignment for one participant seat.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionSeatSpecWire {
    pub id: String,
    #[serde(default)]
    pub label: Option<String>,
    pub provider: RunnerProvider,
    pub model_id: String,
    pub effect: String,
    #[serde(default, skip_serializing_if = "Vec::is_empty")]
    pub attached_skills: Vec<String>,
    #[serde(default)]
    pub assistant_count: u8,
    #[serde(default)]
    pub assistant: Option<DiscussionSeatAssistantSpecWire>,
}

/// Complete seat configuration for a Discussion session (3-seat Triad or 4..=6 seat Roundtable).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionModelsWire {
    pub a: DiscussionSeatSpecWire,
    pub moderator: DiscussionSeatSpecWire,
    pub b: DiscussionSeatSpecWire,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub c: Option<DiscussionSeatSpecWire>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub d: Option<DiscussionSeatSpecWire>,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub e: Option<DiscussionSeatSpecWire>,
}

impl DiscussionModelsWire {
    /// Look up the configured seat spec for `role`, returning `None` for inactive optional seats.
    #[must_use]
    pub fn seat(&self, role: DiscussionParticipantRole) -> Option<&DiscussionSeatSpecWire> {
        match role {
            DiscussionParticipantRole::A => Some(&self.a),
            DiscussionParticipantRole::Moderator => Some(&self.moderator),
            DiscussionParticipantRole::B => Some(&self.b),
            DiscussionParticipantRole::C => self.c.as_ref(),
            DiscussionParticipantRole::D => self.d.as_ref(),
            DiscussionParticipantRole::E => self.e.as_ref(),
        }
    }

    /// Returns `true` when this configuration activates the 4..=6 seat Roundtable protocol (`c` set).
    #[must_use]
    pub const fn is_roundtable(&self) -> bool {
        self.c.is_some()
    }

    /// Canonical ordered list of active debater roles (`A, B[, C[, D[, E]]]`).
    #[must_use]
    pub fn active_debaters(&self) -> Vec<DiscussionParticipantRole> {
        let mut debaters = Vec::with_capacity(5);
        debaters.push(DiscussionParticipantRole::A);
        debaters.push(DiscussionParticipantRole::B);
        if self.c.is_some() {
            debaters.push(DiscussionParticipantRole::C);
        }
        if self.d.is_some() {
            debaters.push(DiscussionParticipantRole::D);
        }
        if self.e.is_some() {
            debaters.push(DiscussionParticipantRole::E);
        }
        debaters
    }

    /// Canonical list of all active seats (moderator + active debaters).
    #[must_use]
    pub fn active_seats(&self) -> Vec<(DiscussionParticipantRole, &DiscussionSeatSpecWire)> {
        let mut seats = Vec::with_capacity(6);
        seats.push((DiscussionParticipantRole::A, &self.a));
        seats.push((DiscussionParticipantRole::Moderator, &self.moderator));
        seats.push((DiscussionParticipantRole::B, &self.b));
        if let Some(ref c) = self.c {
            seats.push((DiscussionParticipantRole::C, c));
        }
        if let Some(ref d) = self.d {
            seats.push((DiscussionParticipantRole::D, d));
        }
        if let Some(ref e) = self.e {
            seats.push((DiscussionParticipantRole::E, e));
        }
        seats
    }
}

/// Optional Gateway-resolved skill instructions forwarded into Orchestration prompt construction.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionSkillInstructionWire {
    pub id: String,
    pub name: String,
    pub content: String,
    /// `None` applies to all seats; otherwise only the named participant receives the body.
    #[serde(default)]
    pub participant_id: Option<String>,
}

/// Seat role inside the unified multi-party Discussion engine (2..=8 debaters + 1 moderator).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DiscussionSeatRole {
    Debater,
    Moderator,
}

/// Phase identifier inside the v0.2 multi-party deliberation lifecycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub enum DiscussionPhaseKind {
    #[serde(rename = "phase_0_setup", alias = "phase0_setup")]
    Phase0Setup,
    #[serde(rename = "phase_1_opening", alias = "phase1_opening")]
    Phase1Opening,
    #[serde(
        rename = "phase_2_issue_structuring",
        alias = "phase2_issue_structuring"
    )]
    Phase2IssueStructuring,
    #[serde(rename = "phase_3_cross_review", alias = "phase3_cross_review")]
    Phase3CrossReview,
    #[serde(
        rename = "phase_3_5_resolution_draft",
        alias = "phase35_resolution_draft"
    )]
    Phase35ResolutionDraft,
    #[serde(rename = "phase_4_final_stance", alias = "phase4_final_stance")]
    Phase4FinalStance,
    #[serde(rename = "phase_5_synthesis", alias = "phase5_synthesis")]
    Phase5Synthesis,
}

impl DiscussionPhaseKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Phase0Setup => "phase_0_setup",
            Self::Phase1Opening => "phase_1_opening",
            Self::Phase2IssueStructuring => "phase_2_issue_structuring",
            Self::Phase3CrossReview => "phase_3_cross_review",
            Self::Phase35ResolutionDraft => "phase_3_5_resolution_draft",
            Self::Phase4FinalStance => "phase_4_final_stance",
            Self::Phase5Synthesis => "phase_5_synthesis",
        }
    }
}

/// Structural issue category classified by the Moderator in Phase 2.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiscussionIssueCategory {
    FactConflict,
    CausalModelDiff,
    AssumptionScopeDiff,
    ValueCriteriaDiff,
    MissingEvidence,
}

/// Lifecycle status of one tracked deliberation issue.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiscussionIssueStatus {
    Active,
    Backlog,
    Resolved,
    Deferred,
    Unresolved,
}

/// Explicit participant stance against a specific `(issueId, draftRevision)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiscussionStanceKind {
    Support,
    ConditionalSupport,
    Oppose,
    Abstain,
    NoResponse,
}

/// Evidence verification axis in the 4-axis outcome model.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiscussionEvidenceStatus {
    SourceVerified,
    AttachmentCited,
    ClaimCompared,
    NumericChecked,
    Unverified,
    NotApplicableValue,
}

/// Machine-checked consensus classification for one `(issueId, draftRevision)`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiscussionIssueConsensusGrade {
    UnanimousConsensus,
    ConditionalConvergence,
    RemainingDisagreement,
    ModeratorSynthesis,
    InsufficientEvidence,
}

/// Intervention classification distinguishing general barrier interventions from premise overrides.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum DiscussionInterventionKind {
    #[default]
    General,
    PremiseOverride,
}

/// Execution boundary mode when a `PremiseOverride` arrives mid-phase (`AC06`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize, Default)]
#[serde(rename_all = "snake_case")]
pub enum DiscussionPremiseOverrideMode {
    #[default]
    AfterCurrentPhase,
    RestartPhaseImmediately,
}

/// Three-stage intervention lifecycle surfaced to clients.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiscussionInterventionLifecycle {
    Accepted,
    Applied,
    Reviewed,
}

/// Explicit user choice when resuming from `일시정지 — 응답 필요` (`AC17`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiscussionPauseResolutionAction {
    Retry,
    SwapModelAndResume,
    DeferObligationAndContinue,
    FinishPartial,
}

/// Frozen snapshot of a resolved Persona or `ModeratorSystemPrompt` with SHA-256 hash.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionFrozenInstructionSnapshotWire {
    pub id: String,
    pub display_name: String,
    pub content: String,
    pub sha256: String,
}

/// Catalog entry for a Moderator-only system prompt protocol (`inquiry` / `comparison` / `ideation` / custom).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModeratorSystemPromptItemWire {
    pub prompt_id: String,
    pub display_name: String,
    pub description: String,
    pub protocol_kind: String,
    pub instructions: String,
    pub built_in: bool,
    pub sha256: String,
    pub updated_at_ms: i64,
}

/// Response returned by `GET /v1/discussion-moderator-prompts`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModeratorSystemPromptListResponse {
    pub prompts: Vec<ModeratorSystemPromptItemWire>,
}

/// Request body for `POST /v1/discussion-moderator-prompts`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpsertModeratorSystemPromptRequest {
    #[serde(default)]
    pub prompt_id: Option<String>,
    pub display_name: String,
    #[serde(default)]
    pub description: String,
    #[serde(default)]
    pub protocol_kind: Option<String>,
    pub instructions: String,
}

/// Response returned by `DELETE /v1/discussion-moderator-prompts/{prompt_id}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ModeratorSystemPromptDeleteResponse {
    pub prompt_id: String,
    pub deleted: bool,
}

/// Recorded model assignment history entry for one participant seat.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionModelHistoryEntryWire {
    pub provider: RunnerProvider,
    pub model_id: String,
    pub effect: String,
    pub changed_at_ms: i64,
    #[serde(default)]
    pub reason: Option<String>,
}

/// Read-only reference scope attached at room level or per participant seat.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionReferenceScopeWire {
    #[serde(default)]
    pub workspace_id: Option<String>,
    #[serde(default)]
    pub workspace_name: Option<String>,
    #[serde(default)]
    pub workspace_path: Option<String>,
    #[serde(default)]
    pub attached_documents: Vec<String>,
    #[serde(default)]
    pub alexandria_scopes: Vec<String>,
    #[serde(default = "default_true")]
    pub read_only: bool,
}

const fn default_true() -> bool {
    true
}

/// Unified multi-party participant seat specification (`AC01`, `AC05`).
///
/// - `role = debater`: `personaId` / `personaSnapshot` only; `moderatorSystemPromptId` is forbidden.
/// - `role = moderator`: `moderatorSystemPromptId` + `personaId`, `assistantCount = 0` enforced.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionParticipantSpecWire {
    pub participant_id: String,
    pub display_name: String,
    pub role: DiscussionSeatRole,
    pub provider: RunnerProvider,
    pub model_id: String,
    pub effect: String,
    #[serde(default)]
    pub model_history: Vec<DiscussionModelHistoryEntryWire>,
    #[serde(default)]
    pub persona_id: Option<String>,
    #[serde(default)]
    pub persona_snapshot: Option<DiscussionFrozenInstructionSnapshotWire>,
    #[serde(default)]
    pub moderator_system_prompt_id: Option<String>,
    #[serde(default)]
    pub moderator_system_prompt_snapshot: Option<DiscussionFrozenInstructionSnapshotWire>,
    #[serde(default)]
    pub attached_skills: Vec<String>,
    #[serde(default)]
    pub reference_scope: Option<DiscussionReferenceScopeWire>,
    #[serde(default)]
    pub assistant_count: u8,
    #[serde(default)]
    pub assistant: Option<DiscussionSeatAssistantSpecWire>,
}

/// Frozen session specification persisted at session creation or spec revision bump (`AC05`, `AC10`, `AC14`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionSpecWire {
    pub spec_revision: u32,
    #[serde(default)]
    pub legacy_triad_upgraded: bool,
    pub protocol_id: String,
    #[serde(default)]
    pub moderator_system_prompt: Option<DiscussionFrozenInstructionSnapshotWire>,
    pub participants: Vec<DiscussionParticipantSpecWire>,
    #[serde(default)]
    pub reference_scope: Option<DiscussionReferenceScopeWire>,
    #[serde(default = "default_max_concurrency")]
    pub max_concurrency: u32,
    #[serde(default)]
    pub context_preset: DiscussionContextPreset,
    pub frozen_at_ms: i64,
    pub spec_sha256: String,
}

const fn default_max_concurrency() -> u32 {
    DEFAULT_DISCUSSION_MAX_CONCURRENCY
}

impl DiscussionSpecWire {
    #[must_use]
    pub fn moderator(&self) -> Option<&DiscussionParticipantSpecWire> {
        self.participants
            .iter()
            .find(|p| p.role == DiscussionSeatRole::Moderator)
    }

    pub fn debaters(&self) -> impl Iterator<Item = &DiscussionParticipantSpecWire> {
        self.participants
            .iter()
            .filter(|p| p.role == DiscussionSeatRole::Debater)
    }

    #[must_use]
    pub fn participant(&self, participant_id: &str) -> Option<&DiscussionParticipantSpecWire> {
        self.participants
            .iter()
            .find(|p| p.participant_id == participant_id)
    }

    #[must_use]
    pub fn debater_count(&self) -> usize {
        self.participants
            .iter()
            .filter(|p| p.role == DiscussionSeatRole::Debater)
            .count()
    }
}

/// Input baseline captured before each phase barrier (`AC02`, `AC06`, `AC24`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionInputBaselineWire {
    pub baseline_id: String,
    pub epoch_number: u32,
    pub phase_id: String,
    pub goal_sha256: String,
    #[serde(default)]
    pub applied_intervention_seqs: Vec<u32>,
    pub isolated_cwd: bool,
    #[serde(default)]
    pub workspace_path: Option<String>,
    #[serde(default)]
    pub workspace_head_digest: Option<String>,
    #[serde(default)]
    pub auto_instruction_hashes: Vec<String>,
    pub captured_at_ms: i64,
}

/// Two-pool call budget tracker protecting Closing Reserve (`N + 1`) and Phase 3.5 draft (`1`) (`AC13`, `AC23`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionBudgetStateWire {
    pub debater_count: u32,
    pub total_call_limit: u32,
    pub closing_reserve_calls: u32,
    #[serde(default = "default_draft_reserve")]
    pub draft_reserve_calls: u32,
    pub general_pool_limit: u32,
    #[serde(default)]
    pub general_calls_used: u32,
    #[serde(default)]
    pub closing_calls_used: u32,
    #[serde(default)]
    pub assistant_calls_used: u32,
    #[serde(default)]
    pub retry_calls_used: u32,
    #[serde(default)]
    pub format_repair_calls_used: u32,
    #[serde(default)]
    pub extra_review_cycles_used: u32,
    #[serde(default = "default_max_extra_review")]
    pub max_extra_review_cycles: u32,
    #[serde(default)]
    pub draft_published: bool,
    #[serde(default)]
    pub budget_exhausted_waiting: bool,
    #[serde(default)]
    pub required_extra_calls_min: Option<u32>,
    #[serde(default)]
    pub required_extra_calls_max: Option<u32>,
    /// Optional phase the current top-up wait is for (`None` when not waiting, or when the wait
    /// is not tied to one optional phase). A resume that still cannot afford this phase is the
    /// user's decision to skip it.
    #[serde(default)]
    pub waiting_phase_id: Option<String>,
    /// Optional phases the user chose not to fund (resumed without a sufficient top-up); never
    /// asked about again.
    #[serde(default)]
    pub top_up_declined_phases: Vec<String>,
}

const fn default_draft_reserve() -> u32 {
    1
}

const fn default_max_extra_review() -> u32 {
    1
}

impl DiscussionBudgetStateWire {
    /// Construct a validated budget state for `debater_count` (`N` in `2..=8`).
    ///
    /// Recommended default is `4N + 6`; minimum closing-safe floor is `2N + 3`
    /// (Phase 1 `N` + Phase 2 `1` + Phase 3.5 `1` + Closing `N + 1`).
    pub(crate) fn for_debater_count(
        debater_count: usize,
        requested_total: Option<u32>,
    ) -> Result<Self, DiscussionValidationError> {
        Self::for_roster(debater_count, 0, requested_total)
    }

    /// Construct a validated budget state for `debater_count` (`N` in `2..=8`) and configured
    /// total backstage assistants across debaters (`AC10`, `AC13`, `AC23`).
    ///
    /// Recommended default `4N + 6 + 2A` funds Phase 1 (`N`), Phase 2 (`1`), Phase 3 cross review
    /// (`N`), the Phase 3 rebuttal round (`N`), the Phase 3.5 draft (`1`), Closing (`N + 1`) and
    /// headroom for repairs/re-ask, plus two calls per configured assistant (`A`).
    ///
    /// # Errors
    /// Returns [`DiscussionValidationError::InvalidInput`] when `debater_count` or `requested_total`
    /// is outside the allowed roster and budget bounds.
    pub fn for_roster(
        debater_count: usize,
        total_assistants: u32,
        requested_total: Option<u32>,
    ) -> Result<Self, DiscussionValidationError> {
        if !(MIN_DISCUSSION_DEBATERS..=MAX_DISCUSSION_DEBATERS).contains(&debater_count) {
            return Err(DiscussionValidationError::InvalidInput(
                "Discussion debater count must be between 2 and 8.",
            ));
        }
        let n = u32::try_from(debater_count).unwrap_or(8);
        let closing_reserve = n + 1; // Phase 4 (N) + Phase 5 (1)
        let min_floor = 2 * n + 3; // Phase 1 (N) + Phase 2 (1) + Phase 3.5 (1) + Closing (N + 1)
        let recommended_default = (4 * n + 6)
            .saturating_add(total_assistants.saturating_mul(2))
            .min(256);
        let total = requested_total.unwrap_or(recommended_default);
        if total < min_floor || total > 256 {
            return Err(DiscussionValidationError::InvalidInput(
                "Discussion totalCallBudget does not meet minimum safe closing budget or exceeds 256.",
            ));
        }
        let general_pool_limit = total.saturating_sub(closing_reserve);
        Ok(Self {
            debater_count: n,
            total_call_limit: total,
            closing_reserve_calls: closing_reserve,
            draft_reserve_calls: 1,
            general_pool_limit,
            general_calls_used: 0,
            closing_calls_used: 0,
            assistant_calls_used: 0,
            retry_calls_used: 0,
            format_repair_calls_used: 0,
            extra_review_cycles_used: 0,
            max_extra_review_cycles: 1,
            draft_published: false,
            budget_exhausted_waiting: false,
            required_extra_calls_min: None,
            required_extra_calls_max: None,
            waiting_phase_id: None,
            top_up_declined_phases: Vec::new(),
        })
    }

    #[must_use]
    pub const fn total_calls_used(&self) -> u32 {
        self.general_calls_used
            .saturating_add(self.closing_calls_used)
    }

    /// Remaining general pool calls excluding the protected Phase 3.5 draft slot (if not yet emitted).
    #[must_use]
    pub const fn available_general_for_optional(&self) -> u32 {
        let protected = if self.draft_published {
            0
        } else {
            self.draft_reserve_calls
        };
        self.general_pool_limit
            .saturating_sub(self.general_calls_used)
            .saturating_sub(protected)
    }

    /// Remaining general pool calls available for Phase 3.5 `ResolutionDraft` publication.
    #[must_use]
    pub const fn available_general_for_draft(&self) -> u32 {
        self.general_pool_limit
            .saturating_sub(self.general_calls_used)
    }

    /// Remaining closing reserve calls (`N + 1` dedicated exclusively to Phase 4 + Phase 5).
    #[must_use]
    pub const fn available_closing(&self) -> u32 {
        self.closing_reserve_calls
            .saturating_sub(self.closing_calls_used)
    }

    /// Check whether `needed` optional general calls (Phase 1..3, assistants, retries, format repair,
    /// extra cross-review) can be dispatched without invading either Closing Reserve (`N+1`) or the
    /// protected Phase 3.5 draft reservation (`1`).
    #[must_use]
    pub const fn can_dispatch_optional_general(&self, needed: u32) -> bool {
        needed <= self.available_general_for_optional()
            && self.total_calls_used().saturating_add(needed) <= self.total_call_limit
    }

    /// Check whether the protected Phase 3.5 draft call can be dispatched.
    #[must_use]
    pub const fn can_dispatch_draft(&self) -> bool {
        self.available_general_for_draft() >= 1
            && self.total_calls_used().saturating_add(1) <= self.total_call_limit
    }

    /// Check whether `needed` closing calls (Phase 4/5) can be dispatched from the reserved closing pool.
    #[must_use]
    pub const fn can_dispatch_closing(&self, needed: u32) -> bool {
        needed <= self.available_closing()
            && self.total_calls_used().saturating_add(needed) <= self.total_call_limit
    }

    /// Consume one optional general call (core Phase 1..3, assistant, transient retry, or format
    /// repair) ONLY when doing so preserves Closing Reserve (`N+1`), Phase 3.5 Draft Reserve (`1`),
    /// AND `mandatory_future_core_calls` (`AC10`, `AC23`).
    pub fn consume_optional_general_call(
        &mut self,
        mandatory_future_core_calls: u32,
        is_assistant: bool,
        is_retry: bool,
        is_repair: bool,
    ) -> bool {
        if self.available_general_for_optional() <= mandatory_future_core_calls
            || self.total_calls_used() >= self.total_call_limit
        {
            return false;
        }
        self.consume_general_call(is_assistant, is_retry, is_repair)
    }

    pub fn consume_general_call(
        &mut self,
        is_assistant: bool,
        is_retry: bool,
        is_repair: bool,
    ) -> bool {
        if self.general_calls_used >= self.general_pool_limit
            || self.total_calls_used() >= self.total_call_limit
        {
            return false;
        }
        self.general_calls_used += 1;
        if is_assistant {
            self.assistant_calls_used += 1;
        }
        if is_retry {
            self.retry_calls_used += 1;
        }
        if is_repair {
            self.format_repair_calls_used += 1;
        }
        true
    }

    pub fn consume_closing_call(&mut self) -> bool {
        if self.closing_calls_used >= self.closing_reserve_calls
            || self.total_calls_used() >= self.total_call_limit
        {
            return false;
        }
        self.closing_calls_used += 1;
        true
    }

    /// Refund one pre-deducted closing call proven never to have registered a Runner attempt.
    pub const fn refund_closing_call(&mut self) {
        self.closing_calls_used = self.closing_calls_used.saturating_sub(1);
    }

    /// Refund one pre-deducted general call proven never to have registered a Runner attempt.
    pub const fn refund_general_call(&mut self) {
        self.general_calls_used = self.general_calls_used.saturating_sub(1);
    }

    /// Distinct debater seats a plan proposed by the next moderator call may assign without
    /// invading Closing Reserve or the protected draft slot: optional headroom left after the
    /// moderator call itself and `follow_up_reserved` later calls are charged.
    /// `releases_draft_reserve` is set when the moderator call publishes the Phase 3.5 draft.
    #[must_use]
    pub const fn plan_assignee_cap(
        &self,
        releases_draft_reserve: bool,
        follow_up_reserved: u32,
    ) -> u32 {
        let optional = if releases_draft_reserve {
            self.available_general_for_draft()
        } else {
            self.available_general_for_optional()
        };
        let total_remaining = self
            .total_call_limit
            .saturating_sub(self.total_calls_used());
        let headroom = if optional < total_remaining {
            optional
        } else {
            total_remaining
        };
        headroom
            .saturating_sub(1)
            .saturating_sub(follow_up_reserved)
    }

    /// Extra calls a user top-up must add so `needed` optional general calls become dispatchable
    /// (`0` when they already are). A top-up raises the general pool and the total limit equally.
    #[must_use]
    pub const fn optional_general_shortfall(&self, needed: u32) -> u32 {
        let optional = self.available_general_for_optional();
        let total_remaining = self
            .total_call_limit
            .saturating_sub(self.total_calls_used());
        let headroom = if optional < total_remaining {
            optional
        } else {
            total_remaining
        };
        needed.saturating_sub(headroom)
    }

    /// Park this budget as waiting for an explicit user top-up of `required_min..=required_max`.
    pub const fn mark_waiting_for_top_up(&mut self, required_min: u32, required_max: u32) {
        self.budget_exhausted_waiting = true;
        self.required_extra_calls_min = Some(required_min);
        self.required_extra_calls_max = Some(required_max);
    }

    /// Park this budget as waiting for a top-up that funds the optional phase `phase_id`; resuming
    /// without enough budget for it declines that phase (see [`Self::decline_top_up`]).
    pub fn mark_waiting_for_phase_top_up(
        &mut self,
        phase_id: &str,
        required_min: u32,
        required_max: u32,
    ) {
        self.mark_waiting_for_top_up(required_min, required_max);
        self.waiting_phase_id = Some(phase_id.to_owned());
    }

    /// Drop the waiting-for-top-up marker, including the phase it was for (the session runs again).
    pub fn clear_top_up_wait(&mut self) {
        self.budget_exhausted_waiting = false;
        self.required_extra_calls_min = None;
        self.required_extra_calls_max = None;
        self.waiting_phase_id = None;
    }

    /// The user declined to fund the optional phase `phase_id`; it is skipped from now on.
    pub fn decline_top_up(&mut self, phase_id: &str) {
        if !self.top_up_declined(phase_id) {
            self.top_up_declined_phases.push(phase_id.to_owned());
        }
    }

    #[must_use]
    pub fn top_up_declined(&self, phase_id: &str) -> bool {
        self.top_up_declined_phases.iter().any(|p| p == phase_id)
    }

    /// Calls a continuation epoch needs at minimum: Phase 2 (`1`) + Phase 3.5 draft (`1`) +
    /// a fully funded Closing Reserve (`N + 1`).
    #[must_use]
    pub const fn epoch_start_min_calls(&self) -> u32 {
        self.debater_count.saturating_add(3)
    }

    /// Calls a continuation epoch can spend at most: Phase 2 (`1`) + cross review (`N`) +
    /// rebuttal (`N`) + draft (`1`) + re-ask (`N`) + refreshed draft (`1`) + Closing (`N + 1`)
    /// = `4N + 4`, plus one call per configured assistant in each of the three debater question
    /// rounds (`3A`).
    #[must_use]
    pub const fn epoch_full_calls(&self, total_assistants: u32) -> u32 {
        self.debater_count
            .saturating_mul(4)
            .saturating_add(4)
            .saturating_add(total_assistants.saturating_mul(3))
    }

    /// Calls still available under the total limit.
    #[must_use]
    pub const fn remaining_total_calls(&self) -> u32 {
        self.total_call_limit
            .saturating_sub(self.total_calls_used())
    }

    /// A continuation epoch is startable when the remaining calls fund its minimum.
    #[must_use]
    pub const fn can_start_epoch(&self) -> bool {
        self.remaining_total_calls() >= self.epoch_start_min_calls()
    }

    /// Top-up range `(min, max)` that makes a continuation epoch startable (min) or fully
    /// fundable (max).
    #[must_use]
    pub const fn epoch_start_shortfall(&self, total_assistants: u32) -> (u32, u32) {
        let remaining = self.remaining_total_calls();
        (
            self.epoch_start_min_calls().saturating_sub(remaining),
            self.epoch_full_calls(total_assistants)
                .saturating_sub(remaining),
        )
    }

    /// Re-arm the pools for a continuation epoch: a fresh Closing Reserve (`N + 1`) on top of
    /// the closing calls already spent, the rest of the total as general pool, a protected draft
    /// slot again and a fresh re-ask allowance. Spent counters are kept (they are cumulative).
    pub fn begin_epoch(&mut self) {
        self.closing_reserve_calls = self
            .closing_calls_used
            .saturating_add(self.debater_count.saturating_add(1));
        self.general_pool_limit = self
            .total_call_limit
            .saturating_sub(self.closing_reserve_calls);
        self.draft_published = false;
        self.extra_review_cycles_used = 0;
        self.clear_top_up_wait();
    }

    /// Add explicit user-authorized budget for follow-up epochs (`AC19`: never auto-increased).
    pub fn apply_user_top_up(&mut self, extra_calls: u32) {
        if extra_calls == 0 {
            return;
        }
        self.total_call_limit = self.total_call_limit.saturating_add(extra_calls);
        self.general_pool_limit = self.general_pool_limit.saturating_add(extra_calls);
        self.clear_top_up_wait();
    }
}

/// Working state of a finished multi-party epoch, archived when a continuation epoch starts
/// (the session's `issues`/`phasePlans`/`resolutionDrafts`/`finalStances`/`outcomeAxes` then
/// restart for the new epoch).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionEpochArchiveWire {
    pub epoch_number: u32,
    pub archived_at_ms: i64,
    #[serde(default)]
    pub issues: Vec<DiscussionIssueWire>,
    #[serde(default)]
    pub phase_plans: Vec<DiscussionPhasePlanWire>,
    #[serde(default)]
    pub resolution_drafts: Vec<DiscussionResolutionDraftWire>,
    #[serde(default)]
    pub final_stances: Vec<DiscussionFinalStanceWire>,
    #[serde(default)]
    pub outcome_axes: Option<DiscussionOutcomeAxesWire>,
}

/// One structured deliberation issue tracked from Phase 2 through Phase 5.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionIssueWire {
    pub issue_id: String,
    pub title: String,
    pub category: DiscussionIssueCategory,
    pub description: String,
    pub status: DiscussionIssueStatus,
    pub priority: u32,
    #[serde(default)]
    pub source_turn_seqs: Vec<u32>,
    #[serde(default)]
    pub deferred_reason: Option<String>,
    #[serde(default)]
    pub current_draft_revision: Option<u32>,
}

/// One directed cross-review question assigned by the Moderator in a `PhasePlan`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionPhasePlanAssignmentWire {
    pub issue_id: String,
    #[serde(default)]
    pub source_claim_id: Option<String>,
    #[serde(default)]
    pub source_turn_seq: Option<u32>,
    pub participant_id: String,
    #[serde(default = "default_true")]
    pub required: bool,
    pub question: String,
    #[serde(default = "default_true")]
    pub parallelizable: bool,
    #[serde(default)]
    pub max_response_chars: Option<u32>,
    /// Seat that asked this question, set authoritatively by the engine when it stores a plan
    /// (the moderator for Phase 2 / re-ask plans, the critic for rebuttal plans); a value a model
    /// emits is overwritten.
    #[serde(default)]
    pub asked_by_participant_id: Option<String>,
}

/// Validated Phase 3 (or 2nd cross-review cycle) execution plan proposed by the Moderator.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionPhasePlanWire {
    pub plan_id: String,
    pub phase_id: String,
    pub cycle_index: u32,
    pub baseline_id: String,
    #[serde(default)]
    pub issues: Vec<DiscussionIssueWire>,
    #[serde(default)]
    pub assignments: Vec<DiscussionPhasePlanAssignmentWire>,
    #[serde(default)]
    pub deferred_issues: Vec<DiscussionIssueWire>,
}

/// Provisional resolution draft emitted by the Moderator in Phase 3.5 (`issueId + revision`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionResolutionDraftWire {
    pub issue_id: String,
    #[serde(with = "positive_draft_revision")]
    pub revision: u32,
    pub statement: String,
    #[serde(default)]
    pub conditions: Vec<String>,
    #[serde(default)]
    pub cited_turns: Vec<u32>,
    #[serde(default)]
    pub unresolved_points: Vec<String>,
    pub published_turn_seq: u32,
    pub published_at_ms: i64,
}

/// Recorded participant final stance against a specific `(issueId, draftRevision)` (`AC04`, `AC21`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionFinalStanceWire {
    pub participant_id: String,
    pub issue_id: String,
    #[serde(with = "positive_draft_revision")]
    pub draft_revision: u32,
    pub stance: DiscussionStanceKind,
    #[serde(default)]
    pub condition_or_reason: Option<String>,
    #[serde(default)]
    pub changed_from_opening: Option<String>,
    #[serde(default)]
    pub turn_seq: Option<u32>,
}

/// Per-seat execution or quota failure preserved without overwriting concurrent failures (`AC17`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionParticipantFailureWire {
    pub participant_id: String,
    pub step_id: String,
    #[serde(default)]
    pub phase_id: Option<String>,
    pub required: bool,
    pub reason_code: String,
    pub message: String,
    pub retryable: bool,
    pub quota_exhausted: bool,
    pub failed_at_ms: i64,
}

/// Redacted execution lifecycle status of one backstage research assistant slot (`AC08`–`AC11`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiscussionAssistantRunStatus {
    Running,
    Completed,
    Skipped,
    Failed,
    Cancelled,
}

/// Redacted public status receipt for one `participantId`-owned backstage assistant run (`AC08`–`AC11`).
///
/// Private assistant brief contents are NEVER stored in this struct or exposed on public endpoints.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionAssistantReceiptWire {
    pub receipt_id: String,
    pub participant_id: String,
    pub phase_id: String,
    pub step_id: String,
    pub assistant_index: u8,
    pub assistant_total: u8,
    pub provider: RunnerProvider,
    pub model_id: String,
    pub status: DiscussionAssistantRunStatus,
    #[serde(default)]
    pub reason_code: Option<String>,
    pub input_sha256: String,
    #[serde(default)]
    pub budget_settled: bool,
    #[serde(default)]
    pub latency_ms: Option<u64>,
    pub updated_at_ms: i64,
}

/// Final machine-verified conclusion and consensus grade for one issue (`AC04`, `AC21`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionIssueOutcomeWire {
    pub issue_id: String,
    #[serde(with = "positive_draft_revision")]
    pub draft_revision: u32,
    pub grade: DiscussionIssueConsensusGrade,
    pub modified_from_draft: bool,
    pub summary: String,
    #[serde(default)]
    pub stances: Vec<DiscussionFinalStanceWire>,
    pub evidence_status: DiscussionEvidenceStatus,
}

/// Missing required participation entry in the participation completeness axis (`AC04`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionParticipationMissingWire {
    pub participant_id: String,
    pub phase_id: String,
    pub reason: String,
}

/// Participation completeness axis summarizing required seat coverage.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionParticipationCompletenessWire {
    pub complete: bool,
    pub required_total: u32,
    pub required_completed: u32,
    #[serde(default)]
    pub missing: Vec<DiscussionParticipationMissingWire>,
}

/// Resolution status of a cross-review question tracked across bounded re-asks (`AC13`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiscussionQuestionStatus {
    Answered,
    Partial,
    Unanswered,
}

/// Server-tracked cross-review question obligation persisted in the 4-axis outcome (`AC13`, `AC15`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionUnresolvedQuestionWire {
    pub question_id: String,
    pub issue_id: String,
    pub participant_id: String,
    pub question: String,
    pub status: DiscussionQuestionStatus,
    pub reask_count: u32,
    #[serde(default)]
    pub reason_code: Option<String>,
}

/// Server-verified mechanical status of an evidence locator (`AC14`).
///
/// Strictly separated from any model-claimed semantic relation (`DiscussionEvidenceRelation`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiscussionMechanicalEvidenceStatus {
    LocalHashVerified,
    ReferenceValid,
    UnverifiedClaim,
    FetchOrMatchFailed,
}

/// Model-evaluated semantic relation between an evidence locator and a claim/issue (`AC14`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum DiscussionEvidenceRelation {
    Supports,
    Contradicts,
    Insufficient,
}

/// Server-verified evidence receipt attached to the 4-axis outcome (`AC14`, `AC15`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionEvidenceReceiptWire {
    pub source_id: String,
    #[serde(default)]
    pub issue_id: Option<String>,
    #[serde(default)]
    pub claim_id: Option<String>,
    pub locator: String,
    pub mechanical_status: DiscussionMechanicalEvidenceStatus,
    #[serde(default)]
    pub content_sha256: Option<String>,
    #[serde(default)]
    pub model_relation: Option<DiscussionEvidenceRelation>,
    #[serde(default)]
    pub evaluated_by: Option<String>,
    #[serde(default)]
    pub reason_code: Option<String>,
    #[serde(default)]
    pub verified_at_ms: Option<i64>,
}

/// Four-axis deliberation outcome persisted alongside epoch completion (`AC13`, `AC14`, `AC15`, `AC21`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionOutcomeAxesWire {
    pub termination_axis: String,
    #[serde(default)]
    pub issue_outcomes: Vec<DiscussionIssueOutcomeWire>,
    pub participation_completeness: DiscussionParticipationCompletenessWire,
    pub evidence_status: DiscussionEvidenceStatus,
    #[serde(default)]
    pub unreviewed_issue_ids: Vec<String>,
    #[serde(default)]
    pub unresolved_questions: Vec<DiscussionUnresolvedQuestionWire>,
    #[serde(default)]
    pub evidence_receipts: Vec<DiscussionEvidenceReceiptWire>,
}

/// Multi-party attribution metadata aligned with `turns` by `turnSeq` (preserves legacy turns cleanly).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionTurnAttributionWire {
    pub turn_seq: u32,
    pub participant_id: String,
    #[serde(default)]
    pub step_id: Option<String>,
    #[serde(default)]
    pub phase_id: Option<String>,
    #[serde(default)]
    pub baseline_id: Option<String>,
    #[serde(default)]
    pub legacy_triad: bool,
    #[serde(default)]
    pub envelope_valid: bool,
    #[serde(default)]
    pub prose_text: Option<String>,
    #[serde(default)]
    pub format_repaired: bool,
}

/// Multi-party attribution metadata aligned with `steps` by `stepIndex`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionStepAttributionWire {
    pub step_index: usize,
    pub step_id: String,
    pub participant_id: String,
    pub phase_id: String,
    pub phase_kind: DiscussionPhaseKind,
    #[serde(default = "default_true")]
    pub required: bool,
    #[serde(default)]
    pub parallel_group: Option<String>,
    #[serde(default)]
    pub baseline_id: Option<String>,
    #[serde(default)]
    pub assigned_issue_ids: Vec<String>,
}

/// Explicit failed-seat model swap submitted on `POST /v1/discussions/{session_id}/resume`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ParticipantModelSwapWire {
    pub participant_id: String,
    pub provider: RunnerProvider,
    pub model_id: String,
    pub effect: String,
    #[serde(default)]
    pub reason: Option<String>,
}

// ---------------------------------------------------------------------------
// Strict `heterarchy-discussion-json` Structured Trailer Envelopes (`AC22`)
// ---------------------------------------------------------------------------

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ModeratorPhasePlanEnvelope {
    pub issues: Vec<DiscussionIssueWire>,
    pub assignments: Vec<DiscussionPhasePlanAssignmentWire>,
    #[serde(default)]
    pub deferred_issues: Vec<DiscussionIssueWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ResolutionDraftProposalEnvelope {
    pub issue_id: String,
    #[serde(with = "positive_draft_revision")]
    pub revision: u32,
    pub statement: String,
    #[serde(default)]
    pub conditions: Vec<String>,
    #[serde(default)]
    pub cited_turns: Vec<u32>,
    #[serde(default)]
    pub unresolved_points: Vec<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ModeratorResolutionDraftEnvelope {
    #[serde(default)]
    pub drafts: Vec<ResolutionDraftProposalEnvelope>,
    #[serde(default)]
    pub request_extra_cross_review: bool,
    #[serde(default)]
    pub extra_review_assignments: Vec<DiscussionPhasePlanAssignmentWire>,
    #[serde(default)]
    pub extra_review_reason: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ParticipantClaimEnvelope {
    pub claim_id: String,
    pub summary: String,
    #[serde(default)]
    pub falsification_condition: Option<String>,
    #[serde(default)]
    pub value_judgment: bool,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ParticipantEvidenceRefEnvelope {
    pub label: String,
    #[serde(default)]
    pub source_ref: Option<String>,
    #[serde(default)]
    pub status: Option<DiscussionEvidenceStatus>,
    #[serde(default)]
    pub issue_id: Option<String>,
    #[serde(default)]
    pub claim_id: Option<String>,
    #[serde(default)]
    pub model_relation: Option<DiscussionEvidenceRelation>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ParticipantIssueResponseEnvelope {
    pub issue_id: String,
    pub disposition: String,
    pub summary: String,
    #[serde(default)]
    pub cited_turns: Vec<u32>,
    #[serde(default)]
    pub target_turn_seq: Option<u32>,
    #[serde(default)]
    pub contested_point: Option<String>,
    #[serde(default)]
    pub falsification_condition: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ParticipantFinalStanceEnvelope {
    pub issue_id: String,
    pub revision: u32,
    pub stance: DiscussionStanceKind,
    #[serde(default)]
    pub condition_or_reason: Option<String>,
    #[serde(default)]
    pub changed_from_opening: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ParticipantTurnEnvelope {
    #[serde(default)]
    pub claims: Vec<ParticipantClaimEnvelope>,
    #[serde(default)]
    pub evidence_refs: Vec<ParticipantEvidenceRefEnvelope>,
    #[serde(default)]
    pub issue_responses: Vec<ParticipantIssueResponseEnvelope>,
    #[serde(default)]
    pub final_stances: Vec<ParticipantFinalStanceEnvelope>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ModeratorIssueOutcomeEnvelope {
    pub issue_id: String,
    pub revision: u32,
    pub summary: String,
    #[serde(default)]
    pub modified_from_draft: bool,
    #[serde(default)]
    pub proposed_grade: Option<DiscussionIssueConsensusGrade>,
    #[serde(default)]
    pub evidence_status: Option<DiscussionEvidenceStatus>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct ModeratorSynthesisEnvelope {
    pub termination_reason: String,
    pub issue_outcomes: Vec<ModeratorIssueOutcomeEnvelope>,
    #[serde(default)]
    pub unreviewed_issues: Vec<String>,
    #[serde(default)]
    pub modified_from_draft: bool,
    #[serde(default)]
    pub evidence_status: Option<DiscussionEvidenceStatus>,
}

/// Request body for `POST /v1/discussions`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateDiscussionRequest {
    #[serde(default)]
    pub request_id: Option<String>,
    pub goal: String,
    #[serde(default)]
    pub preset_id: Option<String>,
    #[serde(default)]
    pub max_rounds: Option<u32>,
    #[serde(default)]
    pub round1_mode: Option<DiscussionRound1Mode>,
    #[serde(default)]
    pub models: Option<DiscussionModelsWire>,
    #[serde(default)]
    pub participants: Option<Vec<DiscussionParticipantSpecWire>>,
    #[serde(default)]
    pub moderator_system_prompt_id: Option<String>,
    #[serde(default)]
    pub reference_scope: Option<DiscussionReferenceScopeWire>,
    #[serde(default)]
    pub total_call_budget: Option<u32>,
    #[serde(default)]
    pub max_concurrency: Option<u32>,
    #[serde(default)]
    pub enable_web_search: Option<bool>,
    #[serde(default)]
    pub enable_ui_mockups: Option<bool>,
    #[serde(default)]
    pub context_preset: Option<DiscussionContextPreset>,
    #[serde(default)]
    pub attached_skills: Vec<String>,
    #[serde(default)]
    pub skill_instructions: Vec<DiscussionSkillInstructionWire>,
    #[serde(default)]
    pub personas: Option<DiscussionRequestedPersonasWire>,
    #[serde(default)]
    pub workspace_id: Option<String>,
    #[serde(default)]
    pub workspace_name: Option<String>,
    #[serde(default)]
    pub workspace_path: Option<String>,
    #[serde(default)]
    pub image_paths: Vec<String>,
}

/// Request body for `PATCH /v1/discussions/{session_id}`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct UpdateDiscussionRequest {
    #[serde(default)]
    pub title: Option<String>,
    #[serde(default)]
    pub favorite: Option<bool>,
    #[serde(default)]
    pub adr_receipt: Option<DiscussionAdrReceiptWire>,
    #[serde(default)]
    pub plan_launch: Option<RecordDiscussionPlanLaunchWire>,
}

/// Request body for `POST /v1/discussions/{session_id}/interventions`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionInterventionRequest {
    pub text: String,
    #[serde(default)]
    pub request_id: Option<String>,
    #[serde(default)]
    pub kind: Option<DiscussionInterventionKind>,
    #[serde(default)]
    pub premise_override_mode: Option<DiscussionPremiseOverrideMode>,
    #[serde(default)]
    pub image_paths: Vec<String>,
}

/// Request body for `POST /v1/discussions/{session_id}/resume`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ResumeDiscussionRequest {
    #[serde(default)]
    pub models: Option<DiscussionModelsWire>,
    #[serde(default)]
    pub participant_model_swaps: Vec<ParticipantModelSwapWire>,
    #[serde(default)]
    pub pause_resolution: Option<DiscussionPauseResolutionAction>,
    #[serde(default)]
    pub extra_call_budget: Option<u32>,
}

/// Request body for `POST /v1/discussions/{session_id}/fork`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ForkDiscussionRequest {
    pub up_to_turn_seq: u32,
    #[serde(default)]
    pub up_to_phase_id: Option<String>,
    pub branch_label: String,
    #[serde(default)]
    pub steering_prompt: Option<String>,
    #[serde(default)]
    pub models: Option<DiscussionModelsWire>,
    #[serde(default)]
    pub participants: Option<Vec<DiscussionParticipantSpecWire>>,
    #[serde(default)]
    pub moderator_system_prompt_id: Option<String>,
    #[serde(default)]
    pub reference_scope: Option<DiscussionReferenceScopeWire>,
    /// Replacements merge with inherited bodies by `(participantId, id)`.
    #[serde(default)]
    pub skill_instructions: Vec<DiscussionSkillInstructionWire>,
    /// Explicitly opt into upgrading the forked branch onto the current bundled prompt assets.
    #[serde(default)]
    pub apply_current_prompt_bundle: Option<bool>,
    /// Optional context/skill preset override; inherits parent preset when omitted.
    #[serde(default)]
    pub context_preset: Option<DiscussionContextPreset>,
}

/// Request body for `POST /v1/discussions/{session_id}/plan-handoff`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct PlanDiscussionHandoffRequest {
    #[serde(default)]
    pub additional_instructions: Option<String>,
}

/// Response returned by `POST /v1/discussions/{session_id}/plan-handoff`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionPlanHandoffResponse {
    #[serde(default)]
    pub plan_id: Option<String>,
    pub session_id: String,
    pub moderator_model: String,
    pub plan_title: String,
    pub plan_prompt: String,
    pub recommended_mode: String,
    pub cited_paths: Vec<String>,
    #[serde(
        rename = "dagBlueprint",
        default,
        skip_serializing_if = "Option::is_none"
    )]
    pub dag_blueprint: Option<DagBlueprintHandoffWire>,
    pub generated_at_ms: i64,
}

/// Initial SSE `started` frame payload for `POST /v1/discussions/{session_id}/plan-handoff/stream`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionPlanHandoffStartedWire {
    pub session_id: String,
    pub run_id: String,
    pub moderator_model: String,
    pub effect: String,
    pub turn_count: usize,
    pub cited_paths: Vec<String>,
    pub prompt_chars: usize,
    pub started_at_ms: i64,
}

/// Incremental SSE `live_event` frame payload for `POST /v1/discussions/{session_id}/plan-handoff/stream`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionPlanHandoffLiveEventWire {
    pub session_id: String,
    pub run_id: String,
    pub elapsed_ms: u64,
    pub event: DiscussionLiveEventWire,
}

/// Terminal SSE `error` frame payload for `POST /v1/discussions/{session_id}/plan-handoff/stream`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionPlanHandoffErrorWire {
    pub session_id: String,
    pub code: String,
    pub message: String,
    pub retryable: bool,
}

/// Bounded internal frame produced by the Moderator Live Planning stream worker.
#[derive(Debug, Clone)]
pub enum DiscussionPlanHandoffStreamSignal {
    Started(DiscussionPlanHandoffStartedWire),
    LiveEvent(DiscussionPlanHandoffLiveEventWire),
    Done(DiscussionPlanHandoffResponse),
    Error(DiscussionPlanHandoffErrorWire),
}

/// Request body for `POST /v1/discussions/{session_id}/adr-draft`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CreateDiscussionAdrDraftRequest {
    #[serde(default)]
    pub project_slug: Option<String>,
}

/// Origin of a recorded Discussion compaction snapshot.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DiscussionCompactionSource {
    Auto,
    Moderator,
}

/// Recorded per-round or moderator-synthesized compaction ledger entry with prompt budget metrics.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionCompactionItemWire {
    pub compaction_id: String,
    pub round_index: u32,
    pub up_to_turn_seq: u32,
    pub source: DiscussionCompactionSource,
    pub headline: String,
    pub summary_markdown: String,
    pub prompt_chars: usize,
    pub prompt_bytes: usize,
    pub budget_chars: usize,
    pub budget_bytes: usize,
    pub anchored_turn_seqs: Vec<u32>,
    pub omitted_turn_seqs: Vec<u32>,
    pub created_at_ms: i64,
}

/// Request body for `POST /v1/discussions/{session_id}/compactions`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CreateDiscussionCompactionRequest {
    #[serde(default)]
    pub focus_note: Option<String>,
}

/// Response returned by `POST /v1/discussions/{session_id}/adr-draft`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionAdrDraftResponse {
    pub session_id: String,
    pub moderator_model: String,
    pub title: String,
    pub suggested_path: String,
    pub tags: Vec<String>,
    pub markdown_body: String,
    pub approval_token: String,
    pub generated_at_ms: i64,
}

/// Request body for `POST /v1/discussions/{session_id}/schedule-handoff`.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ScheduleDiscussionHandoffRequest {
    #[serde(default)]
    pub additional_instructions: Option<String>,
}

/// Recommended target execution kind for `POST /v1/discussions/{session_id}/schedule-handoff`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DiscussionScheduleActionKind {
    Discussion,
    Chat,
    Dag,
}

/// Trigger cadence kind for `POST /v1/discussions/{session_id}/schedule-handoff`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum DiscussionScheduleTriggerKind {
    Once,
    Cron,
}

/// Response returned by `POST /v1/discussions/{session_id}/schedule-handoff`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionScheduleHandoffResponse {
    pub session_id: String,
    pub moderator_model: String,
    pub schedule_title: String,
    pub recommended_action_kind: DiscussionScheduleActionKind,
    pub trigger_kind: DiscussionScheduleTriggerKind,
    #[serde(default)]
    pub cron_expression: Option<String>,
    #[serde(default)]
    pub offset_minutes: Option<u32>,
    pub agenda_prompt: String,
    pub discussion_max_rounds: u32,
    pub dag_write_access: bool,
    pub inject_prior_summary: bool,
    pub requires_ceo_approval: bool,
    #[serde(default)]
    pub escalation_reason: Option<String>,
    pub generated_at_ms: i64,
}

/// Query filter for `GET /v1/discussions`.
#[derive(Debug, Default, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListDiscussionsQuery {
    #[serde(default)]
    pub workspace_id: Option<String>,
}

/// Stateful execution step inside a Discussion session plan.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[allow(clippy::struct_excessive_bools)]
pub struct DiscussionStepWire {
    pub step_index: usize,
    pub round: u32,
    pub role: DiscussionParticipantRole,
    #[serde(default)]
    pub opening: bool,
    #[serde(default)]
    pub blind_parallel: bool,
    #[serde(default)]
    pub convergence_gate: bool,
    #[serde(default)]
    pub is_steering: bool,
    pub short_label: String,
    pub title: String,
    pub instruction: String,
    pub status: DiscussionStepStatus,
}

/// Currently executing step descriptor emitted on snapshots and SSE events.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionActiveStepWire {
    pub step_index: usize,
    pub role: DiscussionParticipantRole,
    pub model: String,
    pub label: String,
    pub title: String,
    pub round: u32,
    #[serde(default)]
    pub participant_id: Option<String>,
    #[serde(default)]
    pub phase_id: Option<String>,
}

/// One persisted turn in the Discussion Room transcript.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionTurnWire {
    pub turn_seq: u32,
    pub role: DiscussionRole,
    pub model: String,
    pub text: String,
    #[serde(default)]
    pub reasoning_summary: Option<String>,
    pub job_id: String,
    pub round_index: u32,
    #[serde(default)]
    pub step_label: Option<String>,
    #[serde(default)]
    pub is_steering: bool,
    #[serde(default)]
    pub events: Vec<CliRunEvent>,
    #[serde(default)]
    pub latency_ms: Option<u64>,
    pub created_at_ms: i64,
}

/// Normalized live Runner telemetry item converted to `camelCase`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionLiveEventWire {
    pub sequence: u64,
    pub event_type: String,
    #[serde(default)]
    pub item_type: Option<String>,
    #[serde(default)]
    pub status: Option<String>,
    pub action_kind: RunnerActionKind,
    pub action_label: String,
    #[serde(default)]
    pub detail: Option<String>,
    #[serde(default)]
    pub reasoning_summary: Option<String>,
    #[serde(default)]
    pub text_preview: Option<String>,
}

impl From<RunnerLiveEvent> for DiscussionLiveEventWire {
    fn from(value: RunnerLiveEvent) -> Self {
        Self {
            sequence: value.sequence,
            event_type: value.event_type,
            item_type: value.item_type,
            status: value.status,
            action_kind: value.action_kind,
            action_label: value.action_label,
            detail: value.detail,
            reasoning_summary: value.reasoning_summary,
            text_preview: value.text_preview,
        }
    }
}

/// Complete durable Discussion session projection.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[allow(clippy::struct_excessive_bools)]
pub struct DiscussionSessionResponse {
    pub session_id: String,
    pub request_id: String,
    pub title: String,
    pub goal: String,
    pub preset_id: String,
    pub harness_version: String,
    pub status: DiscussionStatus,
    #[serde(default)]
    pub workspace_id: Option<String>,
    #[serde(default)]
    pub workspace_name: Option<String>,
    #[serde(default)]
    pub workspace_path: Option<String>,
    pub models: DiscussionModelsWire,
    #[serde(default)]
    pub attached_skills: Vec<String>,
    #[serde(default)]
    pub image_paths: Vec<String>,
    pub enable_web_search: bool,
    #[serde(default)]
    pub enable_ui_mockups: bool,
    #[serde(default)]
    pub context_preset: DiscussionContextPreset,
    pub round_counter: u32,
    pub max_rounds: u32,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub round1_mode: Option<DiscussionRound1Mode>,
    pub steps: Vec<DiscussionStepWire>,
    #[serde(default)]
    pub active_step: Option<DiscussionActiveStepWire>,
    #[serde(default)]
    pub active_steps: Vec<DiscussionActiveStepWire>,
    #[serde(default)]
    pub personas: DiscussionAppliedPersonasWire,
    #[serde(default)]
    pub parent_session_id: Option<String>,
    #[serde(default)]
    pub forked_from_turn_seq: Option<u32>,
    #[serde(default)]
    pub branch_label: Option<String>,
    #[serde(default)]
    pub quota_exhausted_role: Option<DiscussionParticipantRole>,
    #[serde(default)]
    pub participant_failures: Vec<DiscussionParticipantFailureWire>,
    #[serde(default)]
    pub spec_revision: u32,
    #[serde(default)]
    pub spec: Option<DiscussionSpecWire>,
    #[serde(default)]
    pub current_phase: Option<DiscussionPhaseKind>,
    #[serde(default)]
    pub current_baseline: Option<DiscussionInputBaselineWire>,
    #[serde(default)]
    pub budget: Option<DiscussionBudgetStateWire>,
    #[serde(default)]
    pub issues: Vec<DiscussionIssueWire>,
    #[serde(default)]
    pub phase_plans: Vec<DiscussionPhasePlanWire>,
    #[serde(default)]
    pub resolution_drafts: Vec<DiscussionResolutionDraftWire>,
    #[serde(default)]
    pub final_stances: Vec<DiscussionFinalStanceWire>,
    #[serde(default)]
    pub outcome_axes: Option<DiscussionOutcomeAxesWire>,
    #[serde(default)]
    pub pause_reason: Option<String>,
    #[serde(default)]
    pub turn_attributions: Vec<DiscussionTurnAttributionWire>,
    #[serde(default)]
    pub step_attributions: Vec<DiscussionStepAttributionWire>,
    #[serde(default)]
    pub assistant_receipts: Vec<DiscussionAssistantReceiptWire>,
    /// Archived working state of finished multi-party epochs (oldest first); the working epoch
    /// is `epochArchives.len() + 1`.
    #[serde(default)]
    pub epoch_archives: Vec<DiscussionEpochArchiveWire>,
    #[serde(default)]
    pub adr_receipt: Option<DiscussionAdrReceiptWire>,
    #[serde(default)]
    pub epoch_completions: Vec<DiscussionEpochCompletionWire>,
    #[serde(default)]
    pub latest_completion: Option<DiscussionEpochCompletionWire>,
    #[serde(default)]
    pub pending_extension: Option<DiscussionPendingExtensionWire>,
    #[serde(default)]
    pub last_intervention_receipt: Option<DiscussionInterventionReceiptWire>,
    #[serde(default)]
    pub plan_history: Vec<DiscussionPlanHistoryItemWire>,
    pub turns: Vec<DiscussionTurnWire>,
    #[serde(default)]
    pub compactions: Vec<DiscussionCompactionItemWire>,
    #[serde(default)]
    pub live_events: Vec<DiscussionLiveEventWire>,
    #[serde(default)]
    pub unavailable_message: Option<String>,
    pub stopped_by_user: bool,
    pub pending_interventions_count: u32,
    pub favorite: bool,
    pub revision: u64,
    pub started_at_ms: i64,
    #[serde(default)]
    pub step_started_at_ms: Option<i64>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

/// Compact summary item returned by `GET /v1/discussions`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionSessionSummaryWire {
    pub session_id: String,
    pub title: String,
    pub goal: String,
    pub preset_id: String,
    pub status: DiscussionStatus,
    #[serde(default)]
    pub workspace_id: Option<String>,
    #[serde(default)]
    pub workspace_name: Option<String>,
    #[serde(default)]
    pub workspace_path: Option<String>,
    pub models: DiscussionModelsWire,
    #[serde(default)]
    pub attached_skills: Vec<String>,
    pub round_counter: u32,
    pub max_rounds: u32,
    pub turn_count: u32,
    #[serde(default)]
    pub parent_session_id: Option<String>,
    #[serde(default)]
    pub forked_from_turn_seq: Option<u32>,
    #[serde(default)]
    pub branch_label: Option<String>,
    #[serde(default)]
    pub unavailable_message: Option<String>,
    pub stopped_by_user: bool,
    pub favorite: bool,
    #[serde(default)]
    pub latest_completion: Option<DiscussionEpochCompletionWire>,
    #[serde(default)]
    pub pending_extension: Option<DiscussionPendingExtensionWire>,
    #[serde(default)]
    pub plan_count: u32,
    #[serde(default)]
    pub spec_revision: u32,
    #[serde(default)]
    pub participant_count: u32,
    #[serde(default)]
    pub current_phase: Option<DiscussionPhaseKind>,
    #[serde(default)]
    pub pause_reason: Option<String>,
    #[serde(default)]
    pub protocol_id: Option<String>,
    #[serde(default)]
    pub context_preset: DiscussionContextPreset,
    pub revision: u64,
    pub started_at_ms: i64,
    #[serde(default)]
    pub step_started_at_ms: Option<i64>,
    pub created_at_ms: i64,
    pub updated_at_ms: i64,
}

/// Response returned by `GET /v1/discussions`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionListResponse {
    pub sessions: Vec<DiscussionSessionSummaryWire>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DiscussionCompletionHistoryCursorWire {
    pub ended_at_ms: i64,
    pub session_id: String,
    pub epoch_number: u32,
}

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ListDiscussionCompletionHistoryQuery {
    pub cursor: Option<String>,
    pub limit: Option<u32>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionCompletionHistoryItemWire {
    pub session_id: String,
    pub title: String,
    pub completion: DiscussionEpochCompletionWire,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionCompletionHistoryPageWire {
    pub items: Vec<DiscussionCompletionHistoryItemWire>,
    pub next_cursor: Option<String>,
}

/// Encode one discussion completion history pagination cursor as URL-safe base64 JSON.
///
/// # Errors
/// Returns [`serde_json::Error`] if `cursor` fails JSON serialization.
pub fn encode_discussion_completion_cursor(
    cursor: &DiscussionCompletionHistoryCursorWire,
) -> Result<String, serde_json::Error> {
    let encoded =
        base64::engine::general_purpose::URL_SAFE_NO_PAD.encode(serde_json::to_vec(cursor)?);
    Ok(encoded)
}

/// Decode and validate a URL-safe base64 discussion completion history pagination cursor.
///
/// # Errors
/// Returns a static validation message when `cursor` is malformed base64/JSON or contains
/// invalid pagination bounds.
pub fn decode_discussion_completion_cursor(
    cursor: &str,
) -> Result<DiscussionCompletionHistoryCursorWire, &'static str> {
    let bytes = base64::engine::general_purpose::URL_SAFE_NO_PAD
        .decode(cursor)
        .map_err(|_| "Discussion completion cursor is invalid.")?;
    let decoded: DiscussionCompletionHistoryCursorWire =
        serde_json::from_slice(&bytes).map_err(|_| "Discussion completion cursor is invalid.")?;
    if decoded.ended_at_ms < 0 || decoded.session_id.trim().is_empty() || decoded.epoch_number == 0
    {
        return Err("Discussion completion cursor is invalid.");
    }
    Ok(decoded)
}

/// Response returned by `DELETE /v1/discussions/{session_id}`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionDeleteResponse {
    pub session_id: String,
    pub deleted: bool,
}

/// Incremental SSE `live_event` frame payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionStreamLiveEventWire {
    pub session_id: String,
    pub revision: u64,
    pub step_index: usize,
    pub role: DiscussionParticipantRole,
    #[serde(default)]
    pub participant_id: Option<String>,
    pub event: DiscussionLiveEventWire,
}

/// Terminal SSE `done` frame payload.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionStreamDoneWire {
    pub session_id: String,
    pub revision: u64,
    pub status: DiscussionStatus,
}

/// Internal broadcast unit fanned out from the active session runner to SSE clients.
#[derive(Debug, Clone)]
pub enum DiscussionStreamSignal {
    Snapshot(Box<DiscussionSessionResponse>),
    LiveEvent(Box<DiscussionStreamLiveEventWire>),
    Done(DiscussionStreamDoneWire),
}

pub(crate) fn validate_session_id(raw: &str) -> Result<(), DiscussionValidationError> {
    if raw.is_empty()
        || raw.len() > 128
        || raw.contains('/')
        || raw.contains('\\')
        || raw.chars().any(char::is_control)
    {
        return Err(DiscussionValidationError::InvalidInput(
            "Discussion session id is invalid.",
        ));
    }
    Ok(())
}

/// Normalized & validated creation payload returned by `normalize_create_request`.
pub(crate) struct NormalizedCreateDiscussion {
    pub request: CreateDiscussionRequest,
    pub models: DiscussionModelsWire,
    pub participants: Vec<DiscussionParticipantSpecWire>,
    pub budget: DiscussionBudgetStateWire,
    pub context_preset: DiscussionContextPreset,
    pub max_concurrency: u32,
    pub max_rounds: u32,
    pub round1_mode: Option<DiscussionRound1Mode>,
    pub multi_party_explicit: bool,
}

pub(crate) fn participants_from_legacy_models(
    models: &DiscussionModelsWire,
    personas: Option<&DiscussionAppliedPersonasWire>,
    now_ms: i64,
) -> Vec<DiscussionParticipantSpecWire> {
    let make_history = |seat: &DiscussionSeatSpecWire| {
        vec![DiscussionModelHistoryEntryWire {
            provider: seat.provider,
            model_id: seat.model_id.clone(),
            effect: seat.effect.clone(),
            changed_at_ms: now_ms,
            reason: Some("initial".to_owned()),
        }]
    };
    let to_snapshot = |p: &DiscussionAppliedPersonaWire| DiscussionFrozenInstructionSnapshotWire {
        id: p.persona_id.clone(),
        display_name: p.display_name.clone(),
        content: p.instructions.clone(),
        sha256: sha256_hex(&p.instructions),
    };
    let make_debater =
        |role: DiscussionParticipantRole, seat: &DiscussionSeatSpecWire, default_name: &str| {
            let persona = personas.and_then(|p| p.seat(role));
            DiscussionParticipantSpecWire {
                participant_id: role.canonical_participant_id().to_owned(),
                display_name: seat
                    .label
                    .clone()
                    .unwrap_or_else(|| default_name.to_owned()),
                role: DiscussionSeatRole::Debater,
                provider: seat.provider,
                model_id: seat.model_id.clone(),
                effect: seat.effect.clone(),
                model_history: make_history(seat),
                persona_id: persona.map(|p| p.persona_id.clone()),
                persona_snapshot: persona.map(to_snapshot),
                moderator_system_prompt_id: None,
                moderator_system_prompt_snapshot: None,
                attached_skills: seat.attached_skills.clone(),
                reference_scope: None,
                assistant_count: seat.assistant_count,
                assistant: seat.assistant.clone(),
            }
        };
    let mod_persona = personas.and_then(|p| p.moderator.as_ref());

    let mut out = Vec::with_capacity(6);
    out.push(make_debater(
        DiscussionParticipantRole::A,
        &models.a,
        "참가자 A",
    ));
    out.push(make_debater(
        DiscussionParticipantRole::B,
        &models.b,
        "참가자 B",
    ));
    if let Some(ref c) = models.c {
        out.push(make_debater(DiscussionParticipantRole::C, c, "참가자 C"));
    }
    if let Some(ref d) = models.d {
        out.push(make_debater(DiscussionParticipantRole::D, d, "참가자 D"));
    }
    if let Some(ref e) = models.e {
        out.push(make_debater(DiscussionParticipantRole::E, e, "참가자 E"));
    }
    out.push(DiscussionParticipantSpecWire {
        participant_id: "moderator".to_owned(),
        display_name: models
            .moderator
            .label
            .clone()
            .unwrap_or_else(|| "중재자".to_owned()),
        role: DiscussionSeatRole::Moderator,
        provider: models.moderator.provider,
        model_id: models.moderator.model_id.clone(),
        effect: models.moderator.effect.clone(),
        model_history: make_history(&models.moderator),
        persona_id: mod_persona.map(|p| p.persona_id.clone()),
        persona_snapshot: mod_persona.map(to_snapshot),
        moderator_system_prompt_id: None,
        moderator_system_prompt_snapshot: None,
        attached_skills: models.moderator.attached_skills.clone(),
        reference_scope: None,
        assistant_count: 0,
        assistant: None,
    });
    out
}

pub(crate) fn legacy_models_from_participants(
    participants: &[DiscussionParticipantSpecWire],
) -> Result<DiscussionModelsWire, DiscussionValidationError> {
    let moderator = participants
        .iter()
        .find(|p| p.role == DiscussionSeatRole::Moderator)
        .ok_or(DiscussionValidationError::InvalidInput(
            "Discussion roster must contain exactly one moderator.",
        ))?;
    let mut debaters = participants
        .iter()
        .filter(|p| p.role == DiscussionSeatRole::Debater);
    let first = debaters
        .next()
        .ok_or(DiscussionValidationError::InvalidInput(
            "Discussion roster must contain at least 2 debaters.",
        ))?;
    let second = debaters
        .next()
        .ok_or(DiscussionValidationError::InvalidInput(
            "Discussion roster must contain at least 2 debaters.",
        ))?;
    let to_seat = |p: &DiscussionParticipantSpecWire| DiscussionSeatSpecWire {
        id: p.model_id.clone(),
        label: Some(p.display_name.clone()),
        provider: p.provider,
        model_id: p.model_id.clone(),
        effect: p.effect.clone(),
        attached_skills: p.attached_skills.clone(),
        assistant_count: if p.role == DiscussionSeatRole::Moderator {
            0
        } else {
            p.assistant_count
        },
        assistant: if p.role == DiscussionSeatRole::Moderator {
            None
        } else {
            p.assistant.clone()
        },
    };
    let c = debaters.next().map(to_seat);
    let d = debaters.next().map(to_seat);
    let e = debaters.next().map(to_seat);
    Ok(DiscussionModelsWire {
        a: to_seat(first),
        moderator: to_seat(moderator),
        b: to_seat(second),
        c,
        d,
        e,
    })
}

#[must_use]
pub fn compute_spec_sha256(spec: &DiscussionSpecWire) -> String {
    let mut canonical = spec.clone();
    canonical.spec_sha256.clear();
    let encoded = serde_json::to_string(&canonical).unwrap_or_default();
    sha256_hex(&encoded)
}

pub(crate) const PROMPT_BUNDLE_ENCODING_VERSION: u32 = 1;
pub(crate) const SUPPORTED_PROMPT_ASSEMBLER_VERSION: u32 = 1;
pub(crate) const SUPPORTED_OUTPUT_SCHEMA_VERSION: u32 = 1;
pub const CURRENT_PROMPT_BUNDLE_VERSION: &str = "2026.12.v2";

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
#[allow(clippy::struct_field_names)]
pub struct DiscussionTurnTimeoutsSnapshot {
    pub standard_turn_secs: u64,
    pub high_turn_secs: u64,
    pub xhigh_turn_secs: u64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionPromptAssetSnapshot {
    pub asset_id: String,
    pub content: String,
    pub sha256: String,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DiscussionFrozenPromptBundle {
    pub encoding_version: u32,
    pub snapshot_id: String,
    pub bundle_version: String,
    pub assembler_version: u32,
    pub output_schema_version: u32,
    pub assets: Vec<DiscussionPromptAssetSnapshot>,
    pub harness_snapshot: crate::discussion_harness::DiscussionHarnessResponse,
    pub timeouts_snapshot: DiscussionTurnTimeoutsSnapshot,
    #[serde(default)]
    pub parent_snapshot_id: Option<String>,
    #[serde(default)]
    pub bundle_upgraded_on_fork: bool,
    pub frozen_at_ms: i64,
    pub bundle_sha256: String,
}

#[derive(Debug, Clone)]
pub enum StoredPromptBundleState {
    LegacyAbsent,
    Verified(Box<DiscussionFrozenPromptBundle>),
    UnsupportedVersion {
        encoding_version: u32,
        assembler_version: u32,
        output_schema_version: u32,
    },
    Corrupt(&'static str),
}

#[must_use]
pub fn compute_prompt_bundle_sha256(bundle: &DiscussionFrozenPromptBundle) -> String {
    let mut material = format!(
        "heterarchy-prompt-bundle-v{}\nbundle:{}:{}\nassembler:{}\nschema:{}\nassets:{}\n",
        bundle.encoding_version,
        bundle.bundle_version.len(),
        bundle.bundle_version,
        bundle.assembler_version,
        bundle.output_schema_version,
        bundle.assets.len(),
    );
    for asset in &bundle.assets {
        use std::fmt::Write as _;
        let _ = writeln!(
            material,
            "asset:{}:{}:{}:{}",
            asset.asset_id.len(),
            asset.asset_id,
            asset.content.len(),
            asset.content,
        );
    }
    let harness_json = serde_json::to_string(&bundle.harness_snapshot).unwrap_or_default();
    let timeouts_json = serde_json::to_string(&bundle.timeouts_snapshot).unwrap_or_default();
    material.push_str("harness:");
    material.push_str(&harness_json.len().to_string());
    material.push(':');
    material.push_str(&harness_json);
    material.push_str("\ntimeouts:");
    material.push_str(&timeouts_json);
    sha256_hex(&material)
}

impl DiscussionFrozenPromptBundle {
    #[must_use]
    pub fn capture_current(
        harness: &crate::discussion_harness::DiscussionHarnessResponse,
        parent_snapshot_id: Option<String>,
        bundle_upgraded_on_fork: bool,
        now_ms: i64,
    ) -> Self {
        let assets = super::prompt::BUNDLED_PROMPT_ASSETS
            .iter()
            .map(|asset| DiscussionPromptAssetSnapshot {
                asset_id: asset.asset_id.to_owned(),
                content: asset.content.to_owned(),
                sha256: sha256_hex(asset.content),
            })
            .collect();
        let mut bundle = Self {
            encoding_version: PROMPT_BUNDLE_ENCODING_VERSION,
            snapshot_id: format!("pbundle-{}", uuid::Uuid::now_v7()),
            bundle_version: CURRENT_PROMPT_BUNDLE_VERSION.to_owned(),
            assembler_version: SUPPORTED_PROMPT_ASSEMBLER_VERSION,
            output_schema_version: SUPPORTED_OUTPUT_SCHEMA_VERSION,
            assets,
            harness_snapshot: harness.clone(),
            timeouts_snapshot: DiscussionTurnTimeoutsSnapshot {
                standard_turn_secs: harness.timeouts.standard_turn_secs,
                high_turn_secs: harness.timeouts.high_turn_secs,
                xhigh_turn_secs: harness.timeouts.xhigh_turn_secs,
            },
            parent_snapshot_id,
            bundle_upgraded_on_fork,
            frozen_at_ms: now_ms,
            bundle_sha256: String::new(),
        };
        bundle.bundle_sha256 = compute_prompt_bundle_sha256(&bundle);
        bundle
    }

    #[must_use]
    pub(crate) fn fork_inherited(&self, now_ms: i64) -> Self {
        let mut child = self.clone();
        child.snapshot_id = format!("pbundle-{}", uuid::Uuid::now_v7());
        child.parent_snapshot_id = Some(self.snapshot_id.clone());
        child.bundle_upgraded_on_fork = false;
        child.frozen_at_ms = now_ms;
        child
    }

    #[must_use]
    pub(crate) fn restored_harness(&self) -> crate::discussion_harness::DiscussionHarnessResponse {
        let mut restored = self.harness_snapshot.clone();
        restored.timeouts = crate::discussion_harness::DiscussionTurnTimeouts {
            standard_turn_secs: self.timeouts_snapshot.standard_turn_secs,
            high_turn_secs: self.timeouts_snapshot.high_turn_secs,
            xhigh_turn_secs: self.timeouts_snapshot.xhigh_turn_secs,
        };
        restored
    }

    #[must_use]
    pub(crate) fn asset_content(&self, asset_id: &str) -> Option<&str> {
        self.assets
            .iter()
            .find(|item| item.asset_id == asset_id)
            .map(|item| item.content.as_str())
    }

    #[cfg(test)]
    #[must_use]
    pub fn parse_and_verify(raw_json: &str) -> StoredPromptBundleState {
        let Ok(bundle) = serde_json::from_str::<Self>(raw_json) else {
            return StoredPromptBundleState::Corrupt(
                "Saved session prompt snapshot JSON is malformed; fork to a new branch instead.",
            );
        };
        bundle.verify()
    }

    #[must_use]
    pub(crate) fn verify(self) -> StoredPromptBundleState {
        if self.snapshot_id.trim().is_empty() || self.bundle_version.trim().is_empty() {
            return StoredPromptBundleState::Corrupt(
                "Saved session prompt snapshot identity is incomplete; fork to a new branch instead.",
            );
        }
        let expected_ids = [
            "common.md",
            "debater.md",
            "moderator.md",
            "research-assistant.md",
        ];
        if self.assets.len() != expected_ids.len() {
            return StoredPromptBundleState::Corrupt(
                "Saved session prompt snapshot asset list is incomplete; fork to a new branch instead.",
            );
        }
        for (asset, expected_id) in self.assets.iter().zip(expected_ids) {
            if asset.asset_id != expected_id
                || asset.content.trim().is_empty()
                || sha256_hex(&asset.content) != asset.sha256
            {
                return StoredPromptBundleState::Corrupt(
                    "Saved session prompt asset digest verification failed; fork to a new branch instead.",
                );
            }
        }
        if compute_prompt_bundle_sha256(&self) != self.bundle_sha256 {
            return StoredPromptBundleState::Corrupt(
                "Saved session prompt bundle digest verification failed; fork to a new branch instead.",
            );
        }
        if self.encoding_version != PROMPT_BUNDLE_ENCODING_VERSION
            || self.assembler_version != SUPPORTED_PROMPT_ASSEMBLER_VERSION
            || self.output_schema_version != SUPPORTED_OUTPUT_SCHEMA_VERSION
        {
            return StoredPromptBundleState::UnsupportedVersion {
                encoding_version: self.encoding_version,
                assembler_version: self.assembler_version,
                output_schema_version: self.output_schema_version,
            };
        }
        StoredPromptBundleState::Verified(Box::new(self))
    }
}

pub(crate) fn validate_participants(
    participants: &mut [DiscussionParticipantSpecWire],
) -> Result<(), DiscussionValidationError> {
    let catalog = active_model_catalog();
    let mut moderator_count = 0usize;
    let mut debater_count = 0usize;
    let mut seen_ids = HashSet::new();

    for seat in participants.iter_mut() {
        seat.participant_id = seat.participant_id.trim().to_owned();
        seat.display_name = seat.display_name.trim().to_owned();
        seat.model_id = seat.model_id.trim().to_owned();
        seat.effect = seat.effect.trim().to_owned();
        seat.persona_id = normalize_optional_text(seat.persona_id.take(), 64)?;
        seat.moderator_system_prompt_id =
            normalize_optional_text(seat.moderator_system_prompt_id.take(), 64)?;

        if seat.participant_id.is_empty()
            || seat.participant_id.len() > MAX_PARTICIPANT_ID_CHARS
            || seat.participant_id.chars().any(char::is_control)
            || seat.display_name.is_empty()
            || seat.display_name.chars().count() > 120
            || seat.display_name.chars().any(char::is_control)
        {
            return Err(DiscussionValidationError::InvalidInput(
                "Participant id or displayName is invalid.",
            ));
        }
        if !seen_ids.insert(seat.participant_id.clone()) {
            return Err(DiscussionValidationError::InvalidInput(
                "Duplicate participantId detected in discussion roster.",
            ));
        }
        if seat.model_id.is_empty()
            || seat.effect.is_empty()
            || seat.model_id.len() > 128
            || seat.effect.len() > 64
            || seat.model_id.chars().any(char::is_control)
            || seat.effect.chars().any(char::is_control)
        {
            return Err(DiscussionValidationError::InvalidInput(
                "Participant model or effect specification is invalid.",
            ));
        }
        if heterarchy_orchestration_sessions::is_retired_model_id(&seat.model_id) {
            return Err(DiscussionValidationError::InvalidInput(
                "Discussion seat model is retired and cannot be executed.",
            ));
        }
        normalize_skill_id_list(&mut seat.attached_skills)?;

        match seat.role {
            DiscussionSeatRole::Moderator => {
                moderator_count += 1;
                if seat.assistant_count > 0 || seat.assistant.is_some() {
                    return Err(DiscussionValidationError::InvalidInput(
                        "Moderator seat cannot configure assistants; Moderator always runs solo.",
                    ));
                }
            }
            DiscussionSeatRole::Debater => {
                debater_count += 1;
                if seat.moderator_system_prompt_id.is_some()
                    || seat.moderator_system_prompt_snapshot.is_some()
                {
                    return Err(DiscussionValidationError::InvalidInput(
                        "Debater seats cannot carry a moderatorSystemPrompt; only Persona is allowed.",
                    ));
                }
                let mut temp = DiscussionSeatSpecWire {
                    id: seat.model_id.clone(),
                    label: Some(seat.display_name.clone()),
                    provider: seat.provider,
                    model_id: seat.model_id.clone(),
                    effect: seat.effect.clone(),
                    attached_skills: Vec::new(),
                    assistant_count: seat.assistant_count,
                    assistant: seat.assistant.clone(),
                };
                validate_seat_assistants(&catalog, &mut temp, DiscussionParticipantRole::A)?;
                seat.assistant = temp.assistant;
            }
        }
    }

    if moderator_count != 1 {
        return Err(DiscussionValidationError::InvalidInput(
            "Discussion roster must contain exactly one moderator.",
        ));
    }
    if !(MIN_DISCUSSION_DEBATERS..=MAX_DISCUSSION_DEBATERS).contains(&debater_count) {
        return Err(DiscussionValidationError::InvalidInput(
            "Discussion roster must contain between 2 and 8 debaters.",
        ));
    }
    Ok(())
}

pub(crate) fn participants_contain_retired(participants: &[DiscussionParticipantSpecWire]) -> bool {
    let catalog = active_model_catalog();
    participants.iter().any(|seat| {
        (seat.role == DiscussionSeatRole::Moderator
            && (seat.assistant_count > 0 || seat.assistant.is_some()))
            || heterarchy_orchestration_sessions::is_retired_model_id(&seat.model_id)
            || seat.assistant.as_ref().is_some_and(|assistant| {
                heterarchy_orchestration_sessions::is_retired_model_id(&assistant.model_id)
                    || heterarchy_orchestration_sessions::is_retired_model_id(&assistant.id)
                    || (seat.assistant_count > 0
                        && !is_allowed_discussion_assistant_model_in(
                            &catalog,
                            assistant.provider,
                            &assistant.model_id,
                        ))
            })
    })
}

pub(crate) fn validate_moderator_prompt_upsert(
    mut req: UpsertModeratorSystemPromptRequest,
) -> Result<UpsertModeratorSystemPromptRequest, DiscussionValidationError> {
    req.prompt_id = normalize_optional_text(req.prompt_id.take(), 64)?;
    if let Some(ref pid) = req.prompt_id
        && (!pid
            .chars()
            .all(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_'))
            || matches!(pid.as_str(), "inquiry" | "comparison" | "ideation"))
    {
        return Err(DiscussionValidationError::InvalidInput(
            "Moderator system prompt id is invalid or collides with a built-in preset.",
        ));
    }
    req.display_name = req.display_name.trim().to_owned();
    req.description = req.description.trim().to_owned();
    req.instructions = req.instructions.trim().to_owned();
    req.protocol_kind = normalize_optional_text(req.protocol_kind.take(), 64)?;
    if req.display_name.is_empty()
        || req.display_name.chars().count() > 120
        || req.display_name.chars().any(char::is_control)
    {
        return Err(DiscussionValidationError::InvalidInput(
            "Moderator system prompt displayName must be between 1 and 120 characters.",
        ));
    }
    if req.description.chars().count() > 400 || req.description.chars().any(|ch| ch == '\0') {
        return Err(DiscussionValidationError::InvalidInput(
            "Moderator system prompt description is invalid.",
        ));
    }
    if req.instructions.is_empty()
        || req.instructions.chars().count() > MAX_MODERATOR_PROMPT_CHARS
        || req.instructions.chars().any(|ch| ch == '\0')
    {
        return Err(DiscussionValidationError::InvalidInput(
            "Moderator system prompt instructions must be between 1 and 32000 characters.",
        ));
    }
    Ok(req)
}

/// Validate a Moderator-proposed `PhasePlan` before dispatching Phase 3 (`AC03`).
///
/// Rejects:
/// - unregistered `participantId` or assigning to the `moderator`
/// - duplicate assignments for the same `(participantId, issueId)`
/// - nonexistent or future `sourceTurnSeq` (`> max_committed_turn_seq`)
/// - unknown `issueId`
/// - self-directed assignments: `participantId` equal to the debater who authored
///   `sourceTurnSeq` (`turn_authors`: committed `turnSeq -> participantId`). Cross review asks a
///   debater to verify/rebut ANOTHER debater's claim; the author answers in the engine-derived
///   rebuttal round. A `null` source or a moderator/human source turn stays valid.
///
/// Budget is deliberately not checked here: a structurally valid plan that exceeds the budget is
/// not a format error (repair cannot fix it), see [`phase_plan_budget_shortfall`].
pub(crate) fn validate_phase_plan_before_dispatch(
    spec: &DiscussionSpecWire,
    plan: &ModeratorPhasePlanEnvelope,
    max_committed_turn_seq: u32,
    turn_authors: &HashMap<u32, &str>,
) -> Result<(), DiscussionValidationError> {
    if plan.issues.is_empty() {
        return Err(DiscussionValidationError::InvalidInput(
            "PhasePlan must declare at least one structured issue.",
        ));
    }
    let mut issue_ids = HashSet::new();
    for issue in &plan.issues {
        if issue.issue_id.trim().is_empty() || !issue_ids.insert(issue.issue_id.as_str()) {
            return Err(DiscussionValidationError::InvalidInput(
                "PhasePlan contains empty or duplicate issueId.",
            ));
        }
        for &src_seq in &issue.source_turn_seqs {
            if src_seq == 0 || src_seq > max_committed_turn_seq {
                return Err(DiscussionValidationError::InvalidInput(
                    "PhasePlan references nonexistent or future turnSeq in issue.",
                ));
            }
        }
    }

    let valid_debaters: HashSet<&str> =
        spec.debaters().map(|p| p.participant_id.as_str()).collect();
    let mut seen_pair = HashSet::new();

    for assignment in &plan.assignments {
        if !valid_debaters.contains(assignment.participant_id.as_str()) {
            return Err(DiscussionValidationError::InvalidInput(
                "PhasePlan assigns a step to an unregistered participantId or moderator.",
            ));
        }
        if !issue_ids.contains(assignment.issue_id.as_str()) {
            return Err(DiscussionValidationError::InvalidInput(
                "PhasePlan assignment references an unknown issueId.",
            ));
        }
        if !seen_pair.insert((
            assignment.participant_id.as_str(),
            assignment.issue_id.as_str(),
        )) {
            return Err(DiscussionValidationError::InvalidInput(
                "PhasePlan contains duplicate (participantId, issueId) assignment.",
            ));
        }
        if let Some(src_seq) = assignment.source_turn_seq
            && (src_seq == 0 || src_seq > max_committed_turn_seq)
        {
            return Err(DiscussionValidationError::InvalidInput(
                "PhasePlan assignment references nonexistent or future sourceTurnSeq.",
            ));
        }
        if let Some(src_seq) = assignment.source_turn_seq
            && let Some(&author) = turn_authors.get(&src_seq)
            && valid_debaters.contains(author)
            && author == assignment.participant_id
        {
            return Err(DiscussionValidationError::InvalidInput(
                "PhasePlan assignment is self-directed: its participantId authored the sourceTurnSeq turn. Assign each question to a DIFFERENT debater who must verify or rebut that claim (name the opponent's specific premise, number or evidence in question); never ask a debater about their own claim, the author's answer is scheduled automatically in the rebuttal round.",
            ));
        }
    }
    Ok(())
}

/// A structurally valid `PhasePlan` whose distinct assignees exceed the optional general budget.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct PhasePlanBudgetShortfall {
    /// One call per distinct assigned debater.
    pub needed: u32,
    /// Optional general calls dispatchable without invading Closing Reserve or the draft slot.
    pub available: u32,
    /// Minimum user top-up that makes the plan dispatchable.
    pub required_extra: u32,
}

/// Budget check for a validated `PhasePlan` (`AC23`): `Some` when its distinct assignees cannot be
/// dispatched without invading Closing Reserve (`N+1`) or the Phase 3.5 draft slot (`1`).
pub(crate) fn phase_plan_budget_shortfall(
    assignments: &[DiscussionPhasePlanAssignmentWire],
    budget: &DiscussionBudgetStateWire,
) -> Option<PhasePlanBudgetShortfall> {
    let unique_assignees: HashSet<&str> = assignments
        .iter()
        .map(|a| a.participant_id.as_str())
        .collect();
    let needed = u32::try_from(unique_assignees.len()).unwrap_or(u32::MAX);
    if needed == 0 || budget.can_dispatch_optional_general(needed) {
        return None;
    }
    let required_extra = budget.optional_general_shortfall(needed).max(1);
    Some(PhasePlanBudgetShortfall {
        needed,
        available: needed.saturating_sub(required_extra),
        required_extra,
    })
}

pub(crate) fn normalize_skill_id_list(
    skills: &mut Vec<String>,
) -> Result<(), DiscussionValidationError> {
    let mut normalized = Vec::with_capacity(skills.len());
    let mut seen = HashSet::with_capacity(skills.len());
    for raw in skills.iter() {
        let trimmed = raw.trim();
        let cleaned = trimmed.strip_prefix('$').map_or(trimmed, str::trim);
        if cleaned.is_empty()
            || cleaned.chars().count() > 200
            || cleaned.chars().any(char::is_control)
        {
            return Err(DiscussionValidationError::InvalidInput(
                "Attached skill identifier is invalid.",
            ));
        }
        if seen.insert(cleaned.to_owned()) {
            normalized.push(cleaned.to_owned());
        }
    }
    if normalized.len() > MAX_ATTACHED_SKILLS {
        return Err(DiscussionValidationError::InvalidInput(
            "Too many attached skills supplied.",
        ));
    }
    *skills = normalized;
    Ok(())
}

/// Validate resolved bodies without trimming or truncating the frozen instructions.
/// Fork persistence must also call this on the effective inherited/replaced collection.
///
/// Enforces:
/// 1. Max 32 skill bindings (`MAX_ATTACHED_SKILLS`).
/// 2. Per single skill cap: `<= 16_000` UTF-8 tokens (`48_000` bytes).
/// 3. Session unique cap (deduplicated by `(id, sha256(content))`): `96_000` (`Standard`) / `160_000` (`Deep`).
/// 4. Per-seat injected cap (room `None` + target scope `Some(pid)` or `Some("{pid}:assistant")`,
///    deduplicated by `(id, sha256(content))`): `24_000` (`Standard`) / `48_000` (`Deep`).
pub(crate) fn validate_skill_instructions(
    skills: &mut [DiscussionSkillInstructionWire],
    preset: DiscussionContextPreset,
) -> Result<(), DiscussionValidationError> {
    if skills.len() > MAX_ATTACHED_SKILLS {
        return Err(DiscussionValidationError::InvalidInput(
            "Too many skill instructions supplied (maximum 32).",
        ));
    }
    let mut seen_keys = HashSet::new();
    let mut analyzed: Vec<(Option<&str>, String, String, usize)> = Vec::with_capacity(skills.len());
    for skill in skills.iter_mut() {
        let trimmed_id = skill.id.trim();
        skill.id = trimmed_id
            .strip_prefix('$')
            .map_or(trimmed_id, str::trim)
            .to_owned();
        skill.name = skill.name.trim().to_owned();
        if let Some(participant_id) = &mut skill.participant_id {
            *participant_id = participant_id.trim().to_owned();
            let max_scope_len = if participant_id.ends_with(ASSISTANT_SKILL_SCOPE_SUFFIX) {
                MAX_PARTICIPANT_ID_CHARS + ASSISTANT_SKILL_SCOPE_SUFFIX.len()
            } else {
                MAX_PARTICIPANT_ID_CHARS
            };
            if participant_id.is_empty()
                || participant_id.len() > max_scope_len
                || participant_id.chars().any(char::is_control)
            {
                return Err(DiscussionValidationError::InvalidInput(
                    "Skill instruction participantId is invalid.",
                ));
            }
        }
        if skill.id.is_empty() || skill.name.is_empty() || skill.content.trim().is_empty() {
            return Err(DiscussionValidationError::InvalidInput(
                "Skill instruction payload is invalid or empty.",
            ));
        }
        let tokens = estimate_tokens_utf8(&skill.content);
        if tokens > MAX_SKILL_INSTRUCTION_TOKENS {
            return Err(DiscussionValidationError::InvalidInput(
                "Skill instruction exceeds the 16000-token per-skill limit.",
            ));
        }
        if !seen_keys.insert((skill.participant_id.clone(), skill.id.clone())) {
            return Err(DiscussionValidationError::InvalidInput(
                "Duplicate skill instruction (participantId, id).",
            ));
        }
        let content_hash = sha256_hex(&skill.content);
        analyzed.push((
            skill.participant_id.as_deref(),
            skill.id.clone(),
            content_hash,
            tokens,
        ));
    }

    enforce_skill_token_budgets(&analyzed, preset)
}

fn enforce_skill_token_budgets(
    analyzed: &[(Option<&str>, String, String, usize)],
    preset: DiscussionContextPreset,
) -> Result<(), DiscussionValidationError> {
    // 1. Session-wide unique skill cap deduplicated by (id, sha256(content)).
    let mut session_unique: HashMap<(&str, &str), usize> = HashMap::new();
    for (_, id, hash, tokens) in analyzed {
        session_unique
            .entry((id.as_str(), hash.as_str()))
            .or_insert(*tokens);
    }
    let session_unique_tokens: usize = session_unique.values().sum();
    if session_unique_tokens > preset.max_session_unique_skill_tokens() {
        return Err(DiscussionValidationError::InvalidInput(match preset {
            DiscussionContextPreset::Standard => {
                "Combined unique skill instructions exceed the 96000-token session limit for standard preset."
            }
            DiscussionContextPreset::Deep => {
                "Combined unique skill instructions exceed the 160000-token session limit for deep preset."
            }
        }));
    }

    // 2. Per-seat / per-assistant injected skill cap: room (None) union scope, deduped by (id, sha256).
    let seat_cap = preset.max_seat_skill_tokens();
    let seat_exceeded_err = match preset {
        DiscussionContextPreset::Standard => {
            "Injected skill instructions for a seat or assistant exceed the 24000-token per-seat limit for standard preset."
        }
        DiscussionContextPreset::Deep => {
            "Injected skill instructions for a seat or assistant exceed the 48000-token per-seat limit for deep preset."
        }
    };
    let mut room_unique: HashMap<(&str, &str), usize> = HashMap::new();
    let mut distinct_scopes: Vec<&str> = Vec::new();
    let mut seen_scopes: HashSet<&str> = HashSet::new();
    for (scope, id, hash, tokens) in analyzed {
        match scope {
            None => {
                room_unique
                    .entry((id.as_str(), hash.as_str()))
                    .or_insert(*tokens);
            }
            Some(pid) => {
                if seen_scopes.insert(*pid) {
                    distinct_scopes.push(*pid);
                }
            }
        }
    }
    if room_unique.values().sum::<usize>() > seat_cap {
        return Err(DiscussionValidationError::InvalidInput(seat_exceeded_err));
    }
    for scope_id in distinct_scopes {
        let mut scope_unique = room_unique.clone();
        for (scope, id, hash, tokens) in analyzed {
            if *scope == Some(scope_id) {
                scope_unique
                    .entry((id.as_str(), hash.as_str()))
                    .or_insert(*tokens);
            }
        }
        if scope_unique.values().sum::<usize>() > seat_cap {
            return Err(DiscussionValidationError::InvalidInput(seat_exceeded_err));
        }
    }
    Ok(())
}

#[must_use]
pub(crate) fn is_valid_skill_participant_scope(
    scope_id: &str,
    participants: &[DiscussionParticipantSpecWire],
) -> bool {
    if participants
        .iter()
        .any(|seat| seat.participant_id == scope_id)
    {
        return true;
    }
    if let Some(base_id) = scope_id.strip_suffix(ASSISTANT_SKILL_SCOPE_SUFFIX) {
        return participants.iter().any(|seat| {
            seat.role == DiscussionSeatRole::Debater && seat.participant_id == base_id
        });
    }
    false
}

pub(crate) fn canonicalize_models_skill_participants(
    skills: &mut [DiscussionSkillInstructionWire],
    models: &DiscussionModelsWire,
) {
    for skill in skills {
        let Some(raw_pid) = skill.participant_id.as_deref() else {
            continue;
        };
        let trimmed = raw_pid.trim();
        let (base, is_assistant) = trimmed
            .strip_suffix(ASSISTANT_SKILL_SCOPE_SUFFIX)
            .map_or((trimmed, false), |prefix| (prefix, true));
        let mapped = match base {
            "a" => Some("seat-1"),
            "b" => Some("seat-2"),
            "c" if models.c.is_some() => Some("seat-3"),
            "d" if models.d.is_some() => Some("seat-4"),
            "e" if models.e.is_some() => Some("seat-5"),
            _ => None,
        };
        if let Some(canonical) = mapped {
            skill.participant_id = Some(if is_assistant {
                format!("{canonical}{ASSISTANT_SKILL_SCOPE_SUFFIX}")
            } else {
                canonical.to_owned()
            });
        }
    }
}

pub(crate) fn validate_skill_participants(
    skills: &[DiscussionSkillInstructionWire],
    participants: &[DiscussionParticipantSpecWire],
) -> Result<(), DiscussionValidationError> {
    if skills.iter().any(|skill| {
        skill
            .participant_id
            .as_deref()
            .is_some_and(|id| !is_valid_skill_participant_scope(id, participants))
    }) {
        return Err(DiscussionValidationError::InvalidInput(
            "Skill instruction references an unknown participantId.",
        ));
    }
    Ok(())
}

mod positive_draft_revision {
    use serde::{Deserialize, Deserializer, Serializer};

    #[allow(clippy::trivially_copy_pass_by_ref)]
    pub(super) fn serialize<S: Serializer>(
        revision: &u32,
        serializer: S,
    ) -> Result<S::Ok, S::Error> {
        if *revision == 0 {
            return Err(serde::ser::Error::custom(
                "Draft revision must be at least 1.",
            ));
        }
        serializer.serialize_u32(*revision)
    }

    pub(super) fn deserialize<'de, D: Deserializer<'de>>(deserializer: D) -> Result<u32, D::Error> {
        let revision = u32::deserialize(deserializer)?;
        if revision == 0 {
            return Err(serde::de::Error::custom(
                "Draft revision must be at least 1.",
            ));
        }
        Ok(revision)
    }
}

pub(crate) fn normalize_create_request(
    mut request: CreateDiscussionRequest,
    harness: &DiscussionHarnessResponse,
) -> Result<NormalizedCreateDiscussion, DiscussionValidationError> {
    let trimmed_goal = request.goal.trim().to_owned();
    if trimmed_goal.is_empty() || trimmed_goal.chars().count() > MAX_GOAL_CHARS {
        return Err(DiscussionValidationError::InvalidInput(
            "Discussion goal must be between 1 and 64000 characters.",
        ));
    }
    request.goal = trimmed_goal;
    request.request_id = normalize_optional_text(request.request_id, 128)?;
    request.workspace_id = normalize_optional_text(request.workspace_id, 128)?;
    request.workspace_name = normalize_optional_text(request.workspace_name, 200)?;
    request.workspace_path = normalize_optional_path(request.workspace_path)?;
    request.moderator_system_prompt_id =
        normalize_optional_text(request.moderator_system_prompt_id, 64)?;

    let (models, participants, multi_party_explicit) =
        match (request.participants.take(), request.models.take()) {
            (Some(mut parts), _) => {
                validate_participants(&mut parts)?;
                let derived_models = legacy_models_from_participants(&parts)?;
                (derived_models, parts, true)
            }
            (None, Some(mut legacy)) => {
                validate_models(&mut legacy)?;
                let parts = participants_from_legacy_models(&legacy, None, 0);
                (legacy, parts, false)
            }
            (None, None) => {
                return Err(DiscussionValidationError::InvalidInput(
                    "CreateDiscussionRequest must supply either participants or models.",
                ));
            }
        };
    request.models = Some(models.clone());
    request.participants = Some(participants.clone());

    normalize_requested_personas(request.personas.as_mut())?;
    normalize_skill_id_list(&mut request.attached_skills)?;
    validate_total_attached_skills(&request.attached_skills, &participants)?;
    let context_preset = request.context_preset.unwrap_or_default();
    if !multi_party_explicit {
        canonicalize_models_skill_participants(&mut request.skill_instructions, &models);
    }
    validate_skill_instructions(&mut request.skill_instructions, context_preset)?;
    validate_skill_participants(&request.skill_instructions, &participants)?;
    request.image_paths = validate_attached_image_paths(&request.image_paths)
        .map_err(DiscussionValidationError::InvalidInput)?;

    let debater_count = participants
        .iter()
        .filter(|p| p.role == DiscussionSeatRole::Debater)
        .count();
    let total_assistants: u32 = participants
        .iter()
        .filter(|p| p.role == DiscussionSeatRole::Debater)
        .map(|p| u32::from(p.assistant_count))
        .sum();
    let budget = DiscussionBudgetStateWire::for_roster(
        debater_count,
        total_assistants,
        request.total_call_budget,
    )?;
    let max_concurrency = request
        .max_concurrency
        .unwrap_or(DEFAULT_DISCUSSION_MAX_CONCURRENCY)
        .clamp(1, 8);
    let max_rounds = request
        .max_rounds
        .unwrap_or(harness.default_max_rounds)
        .clamp(2, 16);
    let round1_mode = if !multi_party_explicit && models.is_roundtable() {
        Some(request.round1_mode.unwrap_or_default())
    } else {
        None
    };
    Ok(NormalizedCreateDiscussion {
        request,
        models,
        participants,
        budget,
        context_preset,
        max_concurrency,
        max_rounds,
        round1_mode,
        multi_party_explicit,
    })
}

fn normalize_requested_personas(
    personas: Option<&mut DiscussionRequestedPersonasWire>,
) -> Result<(), DiscussionValidationError> {
    if let Some(requested_personas) = personas {
        requested_personas.a = normalize_optional_text(requested_personas.a.take(), 64)?;
        requested_personas.moderator =
            normalize_optional_text(requested_personas.moderator.take(), 64)?;
        requested_personas.b = normalize_optional_text(requested_personas.b.take(), 64)?;
        requested_personas.c = normalize_optional_text(requested_personas.c.take(), 64)?;
        requested_personas.d = normalize_optional_text(requested_personas.d.take(), 64)?;
        requested_personas.e = normalize_optional_text(requested_personas.e.take(), 64)?;
        requested_personas.triad_persona_id =
            normalize_optional_text(requested_personas.triad_persona_id.take(), 64)?;
    }
    Ok(())
}

fn validate_total_attached_skills(
    room_skills: &[String],
    participants: &[DiscussionParticipantSpecWire],
) -> Result<(), DiscussionValidationError> {
    let total_attached_skills: usize = room_skills.len()
        + participants
            .iter()
            .map(|seat| {
                seat.attached_skills.len()
                    + seat
                        .assistant
                        .as_ref()
                        .map_or(0, |assistant| assistant.attached_skills.len())
            })
            .sum::<usize>();
    if total_attached_skills > MAX_ATTACHED_SKILLS {
        return Err(DiscussionValidationError::InvalidInput(
            "Too many attached skills supplied across room, seats, and assistants.",
        ));
    }
    Ok(())
}

pub(crate) struct ValidatedUpdateFields {
    pub title: Option<String>,
    pub favorite: Option<bool>,
    pub adr_receipt: Option<DiscussionAdrReceiptWire>,
    pub plan_launch: Option<RecordDiscussionPlanLaunchWire>,
}

pub(crate) fn validate_update_request(
    request: UpdateDiscussionRequest,
) -> Result<ValidatedUpdateFields, DiscussionValidationError> {
    let title = match request.title {
        Some(raw) => {
            let trimmed = raw.trim().to_owned();
            if trimmed.is_empty() || trimmed.chars().count() > MAX_TITLE_CHARS {
                return Err(DiscussionValidationError::InvalidInput(
                    "Discussion title must be between 1 and 200 characters.",
                ));
            }
            Some(trimmed)
        }
        None => None,
    };
    let adr_receipt = match request.adr_receipt {
        Some(receipt) => Some(validate_adr_receipt(receipt)?),
        None => None,
    };
    let plan_launch = match request.plan_launch {
        Some(launch) => Some(validate_plan_launch(launch)?),
        None => None,
    };
    if title.is_none()
        && request.favorite.is_none()
        && adr_receipt.is_none()
        && plan_launch.is_none()
    {
        return Err(DiscussionValidationError::InvalidInput(
            "Update request must specify at least title, favorite, adrReceipt, or planLaunch.",
        ));
    }
    Ok(ValidatedUpdateFields {
        title,
        favorite: request.favorite,
        adr_receipt,
        plan_launch,
    })
}

fn validate_plan_launch(
    mut launch: RecordDiscussionPlanLaunchWire,
) -> Result<RecordDiscussionPlanLaunchWire, DiscussionValidationError> {
    launch.plan_id = match launch.plan_id.take() {
        Some(raw) => Some(normalize_required_token(
            &raw,
            128,
            "Plan launch planId is invalid.",
        )?),
        None => None,
    };
    launch.run_id = normalize_required_token(&launch.run_id, 128, "Plan launch runId is invalid.")?;
    let mode = normalize_required_token(
        &launch.execution_mode,
        64,
        "Plan launch executionMode is invalid.",
    )?
    .to_ascii_lowercase();
    if mode.as_str() != "dag" {
        return Err(DiscussionValidationError::InvalidInput(
            "Plan launch executionMode must be 'dag'.",
        ));
    }
    launch.execution_mode = mode;
    let cleaned_title: String = launch.title.chars().filter(|ch| !ch.is_control()).collect();
    let title_trimmed: String = cleaned_title
        .trim()
        .chars()
        .take(MAX_TITLE_CHARS)
        .collect::<String>()
        .trim()
        .to_owned();
    if title_trimmed.is_empty() {
        return Err(DiscussionValidationError::InvalidInput(
            "Plan launch title is invalid.",
        ));
    }
    launch.title = title_trimmed;
    if let Some(ts) = launch.launched_at_ms
        && ts < 0
    {
        return Err(DiscussionValidationError::InvalidInput(
            "Plan launch launchedAtMs must be non-negative.",
        ));
    }
    Ok(launch)
}

fn validate_adr_receipt(
    mut receipt: DiscussionAdrReceiptWire,
) -> Result<DiscussionAdrReceiptWire, DiscussionValidationError> {
    receipt.note_id = normalize_required_token(&receipt.note_id, 256, "ADR noteId is invalid.")?;
    receipt.path = normalize_required_token(&receipt.path, 1024, "ADR path is invalid.")?;
    receipt.content_hash =
        normalize_required_token(&receipt.content_hash, 256, "ADR contentHash is invalid.")?;
    receipt.wikilink =
        normalize_required_token(&receipt.wikilink, 512, "ADR wikilink is invalid.")?;
    if receipt.saved_at_ms < 0 {
        return Err(DiscussionValidationError::InvalidInput(
            "ADR savedAtMs must be non-negative.",
        ));
    }
    Ok(receipt)
}

fn normalize_required_token(
    raw: &str,
    max_chars: usize,
    err_msg: &'static str,
) -> Result<String, DiscussionValidationError> {
    let trimmed = raw.trim().to_owned();
    if trimmed.is_empty()
        || trimmed.chars().count() > max_chars
        || trimmed.chars().any(char::is_control)
    {
        return Err(DiscussionValidationError::InvalidInput(err_msg));
    }
    Ok(trimmed)
}

pub(crate) struct ValidatedInterventionRequest {
    pub text: String,
    pub request_id: Option<String>,
    pub kind: DiscussionInterventionKind,
    pub premise_override_mode: DiscussionPremiseOverrideMode,
    pub image_paths: Vec<String>,
}

pub(crate) fn validate_intervention_request(
    request: DiscussionInterventionRequest,
) -> Result<ValidatedInterventionRequest, DiscussionValidationError> {
    let text = validate_intervention_text(&request.text)?;
    let image_paths = validate_attached_image_paths(&request.image_paths)
        .map_err(DiscussionValidationError::InvalidInput)?;
    let request_id = match request.request_id {
        Some(raw) => {
            let trimmed = raw.trim().to_owned();
            if trimmed.is_empty() {
                None
            } else if trimmed.len() > 128 || trimmed.chars().any(char::is_control) {
                return Err(DiscussionValidationError::InvalidInput(
                    "Intervention requestId is invalid.",
                ));
            } else {
                Some(trimmed)
            }
        }
        None => None,
    };
    Ok(ValidatedInterventionRequest {
        text,
        request_id,
        kind: request.kind.unwrap_or_default(),
        premise_override_mode: request.premise_override_mode.unwrap_or_default(),
        image_paths,
    })
}

/// Merge newly validated intervention image paths into the session's existing
/// list, preserving recency order without duplicates, capping at 4 images, and
/// dropping oldest entries if combined size exceeds 20 MiB.
#[must_use]
pub(crate) fn merge_session_image_paths(existing: &[String], incoming: &[String]) -> Vec<String> {
    if incoming.is_empty() {
        return existing.to_vec();
    }
    let mut merged: Vec<String> = Vec::with_capacity(existing.len().saturating_add(incoming.len()));
    for path in existing {
        if !merged.contains(path) {
            merged.push(path.clone());
        }
    }
    for path in incoming {
        merged.retain(|item| item != path);
        merged.push(path.clone());
    }
    if merged.len() > MAX_ATTACHED_IMAGES {
        let excess = merged.len() - MAX_ATTACHED_IMAGES;
        merged.drain(..excess);
    }
    let keep_min = incoming.len().min(merged.len());
    while merged.len() > keep_min {
        let total_bytes: u64 = merged
            .iter()
            .map(|p| std::fs::symlink_metadata(p).map_or(0, |m| m.len()))
            .fold(0_u64, u64::saturating_add);
        if total_bytes <= MAX_TOTAL_IMAGE_BYTES {
            break;
        }
        merged.remove(0);
    }
    merged
}

pub(crate) fn validate_intervention_text(raw: &str) -> Result<String, DiscussionValidationError> {
    let trimmed = raw.trim().to_owned();
    if trimmed.is_empty() || trimmed.chars().count() > MAX_INTERVENTION_CHARS {
        return Err(DiscussionValidationError::InvalidInput(
            "Intervention text must be between 1 and 32000 characters.",
        ));
    }
    Ok(trimmed)
}

pub(crate) struct ValidatedResumeRequest {
    pub models: Option<DiscussionModelsWire>,
    pub participant_model_swaps: Vec<ParticipantModelSwapWire>,
    pub pause_resolution: Option<DiscussionPauseResolutionAction>,
    pub extra_call_budget: Option<u32>,
}

pub(crate) fn validate_resume_request(
    mut request: ResumeDiscussionRequest,
) -> Result<ValidatedResumeRequest, DiscussionValidationError> {
    if let Some(ref mut models) = request.models {
        validate_models(models)?;
    }
    for swap in &mut request.participant_model_swaps {
        swap.participant_id = swap.participant_id.trim().to_owned();
        swap.model_id = swap.model_id.trim().to_owned();
        swap.effect = swap.effect.trim().to_owned();
        swap.reason = normalize_optional_text(swap.reason.take(), 240)?;
        if swap.participant_id.is_empty()
            || swap.participant_id.len() > MAX_PARTICIPANT_ID_CHARS
            || swap.participant_id.chars().any(char::is_control)
            || swap.model_id.is_empty()
            || swap.effect.is_empty()
            || swap.model_id.len() > 128
            || swap.effect.len() > 64
            || swap.model_id.chars().any(char::is_control)
            || swap.effect.chars().any(char::is_control)
        {
            return Err(DiscussionValidationError::InvalidInput(
                "Participant model swap specification is invalid.",
            ));
        }
        if heterarchy_orchestration_sessions::is_retired_model_id(&swap.model_id) {
            return Err(DiscussionValidationError::InvalidInput(
                "Replacement participant model is retired and cannot be executed.",
            ));
        }
    }
    if let Some(extra) = request.extra_call_budget
        && (extra == 0 || extra > 128)
    {
        return Err(DiscussionValidationError::InvalidInput(
            "extraCallBudget must be between 1 and 128.",
        ));
    }
    Ok(ValidatedResumeRequest {
        models: request.models,
        participant_model_swaps: request.participant_model_swaps,
        pause_resolution: request.pause_resolution,
        extra_call_budget: request.extra_call_budget,
    })
}

#[cfg(test)]
pub(crate) fn validate_fork_request(
    request: ForkDiscussionRequest,
) -> Result<ForkDiscussionRequest, DiscussionValidationError> {
    let effective_preset = request.context_preset.unwrap_or_default();
    validate_fork_request_with_preset(request, effective_preset)
}

pub(crate) fn validate_fork_request_with_preset(
    mut request: ForkDiscussionRequest,
    effective_preset: DiscussionContextPreset,
) -> Result<ForkDiscussionRequest, DiscussionValidationError> {
    if request.up_to_turn_seq == 0
        && request
            .up_to_phase_id
            .as_deref()
            .map(str::trim)
            .is_none_or(str::is_empty)
    {
        return Err(DiscussionValidationError::InvalidInput(
            "Fork upToTurnSeq must be at least 1 unless upToPhaseId is specified.",
        ));
    }
    request.up_to_phase_id = normalize_optional_text(request.up_to_phase_id.take(), 128)?;
    request.moderator_system_prompt_id =
        normalize_optional_text(request.moderator_system_prompt_id.take(), 64)?;
    let trimmed_label = request.branch_label.trim().to_owned();
    if trimmed_label.is_empty()
        || trimmed_label.chars().count() > MAX_BRANCH_LABEL_CHARS
        || trimmed_label.chars().any(char::is_control)
    {
        return Err(DiscussionValidationError::InvalidInput(
            "Branch label must be between 1 and 160 characters.",
        ));
    }
    request.branch_label = trimmed_label;
    request.steering_prompt = match request.steering_prompt.take() {
        Some(raw) => {
            let trimmed = raw.trim().to_owned();
            if trimmed.is_empty() {
                None
            } else if trimmed.chars().count() > MAX_INTERVENTION_CHARS
                || trimmed.chars().any(|ch| ch == '\0')
            {
                return Err(DiscussionValidationError::InvalidInput(
                    "Fork steeringPrompt exceeds maximum bounds.",
                ));
            } else {
                Some(trimmed)
            }
        }
        None => None,
    };
    if let Some(ref mut models) = request.models {
        validate_models(models)?;
    }
    validate_skill_instructions(&mut request.skill_instructions, effective_preset)?;
    if let Some(ref mut participants) = request.participants {
        validate_participants(participants)?;
        validate_skill_participants(&request.skill_instructions, participants)?;
    }
    Ok(request)
}

pub(crate) fn validate_plan_handoff_request(
    request: PlanDiscussionHandoffRequest,
) -> Result<Option<String>, DiscussionValidationError> {
    normalize_optional_text(request.additional_instructions, MAX_INTERVENTION_CHARS)
}

pub(crate) fn validate_schedule_handoff_request(
    request: ScheduleDiscussionHandoffRequest,
) -> Result<Option<String>, DiscussionValidationError> {
    normalize_optional_text(request.additional_instructions, MAX_INTERVENTION_CHARS)
}

pub(crate) fn validate_adr_draft_request(
    request: CreateDiscussionAdrDraftRequest,
) -> Result<Option<String>, DiscussionValidationError> {
    let Some(slug) = normalize_optional_text(request.project_slug, 128)? else {
        return Ok(None);
    };
    if slug.contains('/') || slug.contains('\\') || slug.contains("..") {
        return Err(DiscussionValidationError::InvalidInput(
            "ADR projectSlug contains disallowed path characters.",
        ));
    }
    Ok(Some(slug))
}

pub(crate) fn validate_create_compaction_request(
    request: CreateDiscussionCompactionRequest,
) -> Result<Option<String>, DiscussionValidationError> {
    normalize_optional_text(request.focus_note, MAX_INTERVENTION_CHARS)
}

pub(super) fn models_contain_retired(models: &DiscussionModelsWire) -> bool {
    if models.moderator.assistant_count > 0 || models.moderator.assistant.is_some() {
        return true;
    }
    let catalog = active_model_catalog();
    models.active_seats().into_iter().any(|(_, seat)| {
        heterarchy_orchestration_sessions::is_retired_model_id(&seat.model_id)
            || heterarchy_orchestration_sessions::is_retired_model_id(&seat.id)
            || seat.assistant.as_ref().is_some_and(|assistant| {
                heterarchy_orchestration_sessions::is_retired_model_id(&assistant.model_id)
                    || heterarchy_orchestration_sessions::is_retired_model_id(&assistant.id)
                    || (seat.assistant_count > 0
                        && !is_allowed_discussion_assistant_model_in(
                            &catalog,
                            assistant.provider,
                            &assistant.model_id,
                        ))
            })
    })
}

pub(super) fn validate_models(
    models: &mut DiscussionModelsWire,
) -> Result<(), DiscussionValidationError> {
    if models.d.is_some() && models.c.is_none() {
        return Err(DiscussionValidationError::InvalidInput(
            "Discussion seat 'd' requires seat 'c' to be configured.",
        ));
    }
    if models.e.is_some() && (models.c.is_none() || models.d.is_none()) {
        return Err(DiscussionValidationError::InvalidInput(
            "Discussion seat 'e' requires seats 'c' and 'd' to be configured.",
        ));
    }
    let catalog = active_model_catalog();
    validate_seat(&catalog, &mut models.a, DiscussionParticipantRole::A)?;
    validate_seat(
        &catalog,
        &mut models.moderator,
        DiscussionParticipantRole::Moderator,
    )?;
    validate_seat(&catalog, &mut models.b, DiscussionParticipantRole::B)?;
    if let Some(ref mut c) = models.c {
        validate_seat(&catalog, c, DiscussionParticipantRole::C)?;
    }
    if let Some(ref mut d) = models.d {
        validate_seat(&catalog, d, DiscussionParticipantRole::D)?;
    }
    if let Some(ref mut e) = models.e {
        validate_seat(&catalog, e, DiscussionParticipantRole::E)?;
    }
    Ok(())
}

fn validate_seat(
    catalog: &ModelCatalog,
    seat: &mut DiscussionSeatSpecWire,
    role: DiscussionParticipantRole,
) -> Result<(), DiscussionValidationError> {
    seat.id = seat.id.trim().to_owned();
    seat.model_id = seat.model_id.trim().to_owned();
    seat.effect = seat.effect.trim().to_owned();
    seat.label = normalize_optional_text(seat.label.take(), 120)?;
    if seat.id.is_empty()
        || seat.model_id.is_empty()
        || seat.effect.is_empty()
        || seat.id.len() > 128
        || seat.model_id.len() > 128
        || seat.effect.len() > 64
        || seat.id.chars().any(char::is_control)
        || seat.model_id.chars().any(char::is_control)
        || seat.effect.chars().any(char::is_control)
    {
        return Err(DiscussionValidationError::InvalidInput(
            "Discussion seat model or effect specification is invalid.",
        ));
    }
    if heterarchy_orchestration_sessions::is_retired_model_id(&seat.model_id)
        || heterarchy_orchestration_sessions::is_retired_model_id(&seat.id)
    {
        return Err(DiscussionValidationError::InvalidInput(
            "Discussion seat model is retired and cannot be executed.",
        ));
    }
    normalize_skill_id_list(&mut seat.attached_skills)?;
    validate_seat_assistants(catalog, seat, role)
}

fn validate_seat_assistants(
    catalog: &ModelCatalog,
    seat: &mut DiscussionSeatSpecWire,
    role: DiscussionParticipantRole,
) -> Result<(), DiscussionValidationError> {
    if role == DiscussionParticipantRole::Moderator {
        if seat.assistant_count > 0 || seat.assistant.is_some() {
            return Err(DiscussionValidationError::InvalidInput(
                "Moderator seat cannot configure assistants; Moderator always runs solo.",
            ));
        }
        return Ok(());
    }
    if seat.assistant_count > MAX_DISCUSSION_ASSISTANTS_PER_SEAT {
        return Err(DiscussionValidationError::InvalidInput(
            "Discussion seat assistantCount must be between 0 and 3.",
        ));
    }
    if seat.assistant_count == 0 {
        seat.assistant = None;
        return Ok(());
    }
    let Some(ref mut assistant) = seat.assistant else {
        return Err(DiscussionValidationError::InvalidInput(
            "Discussion seat requires assistant model spec when assistantCount >= 1.",
        ));
    };
    assistant.id = assistant.id.trim().to_owned();
    assistant.model_id = assistant.model_id.trim().to_owned();
    assistant.effect = assistant.effect.trim().to_owned();
    assistant.label = normalize_optional_text(assistant.label.take(), 120)?;
    if assistant.id.is_empty()
        || assistant.model_id.is_empty()
        || assistant.effect.is_empty()
        || assistant.id.len() > 128
        || assistant.model_id.len() > 128
        || assistant.effect.len() > 64
        || assistant.id.chars().any(char::is_control)
        || assistant.model_id.chars().any(char::is_control)
        || assistant.effect.chars().any(char::is_control)
    {
        return Err(DiscussionValidationError::InvalidInput(
            "Discussion assistant model or effect specification is invalid.",
        ));
    }
    if heterarchy_orchestration_sessions::is_retired_model_id(&assistant.model_id)
        || heterarchy_orchestration_sessions::is_retired_model_id(&assistant.id)
    {
        return Err(DiscussionValidationError::InvalidInput(
            "Discussion assistant model is retired and cannot be executed.",
        ));
    }
    if !is_allowed_discussion_assistant_model_in(catalog, assistant.provider, &assistant.model_id) {
        return Err(DiscussionValidationError::InvalidInput(
            "Discussion assistant model is not in the active model catalog's allowed assistant pool.",
        ));
    }
    normalize_skill_id_list(&mut assistant.attached_skills)?;
    Ok(())
}

fn normalize_optional_text(
    value: Option<String>,
    max_chars: usize,
) -> Result<Option<String>, DiscussionValidationError> {
    let Some(raw) = value else {
        return Ok(None);
    };
    let trimmed = raw.trim().to_owned();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.chars().count() > max_chars || trimmed.chars().any(|ch| ch == '\0') {
        return Err(DiscussionValidationError::InvalidInput(
            "Optional text field exceeds bounds or contains NUL bytes.",
        ));
    }
    Ok(Some(trimmed))
}

fn normalize_optional_path(
    value: Option<String>,
) -> Result<Option<String>, DiscussionValidationError> {
    let Some(raw) = value else {
        return Ok(None);
    };
    let trimmed = raw.trim().to_owned();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.len() > 4096 || trimmed.chars().any(char::is_control) {
        return Err(DiscussionValidationError::InvalidInput(
            "Workspace path is invalid.",
        ));
    }
    Ok(Some(trimmed))
}

#[cfg(test)]
mod boundary_tests {
    use super::*;
    use serde_json::{Value, json};

    type TestResult = Result<(), Box<dyn std::error::Error>>;

    fn skill(id: &str, content: &str, participant_id: Option<&str>) -> Value {
        json!({"id": id, "name": "Skill", "content": content, "participantId": participant_id})
    }

    fn create_request(skills: &[Value]) -> Result<CreateDiscussionRequest, serde_json::Error> {
        let seat = json!({
            "id": "test-model", "provider": "codex", "modelId": "test-model", "effect": "high"
        });
        serde_json::from_value(json!({
            "goal": "boundary check", "skillInstructions": skills,
            "models": {"a": seat, "b": seat, "moderator": seat}
        }))
    }

    fn fork_request(skills: &[Value]) -> Result<ForkDiscussionRequest, serde_json::Error> {
        serde_json::from_value(json!({
            "upToTurnSeq": 1, "branchLabel": "branch", "skillInstructions": skills
        }))
    }

    #[test]
    fn estimate_tokens_utf8_matches_cross_repo_golden_vectors() {
        assert_eq!(estimate_tokens_utf8(""), 0);
        assert_eq!(estimate_tokens_utf8("a"), 1);
        assert_eq!(estimate_tokens_utf8("abcd"), 2);
        assert_eq!(estimate_tokens_utf8("가나다"), 3);
        assert_eq!(estimate_tokens_utf8("Hello 토론 123"), 6);
        assert_eq!(
            serde_json::to_string(&DiscussionContextPreset::Standard)
                .ok()
                .as_deref(),
            Some("\"standard\"")
        );
        assert_eq!(
            serde_json::to_string(&DiscussionContextPreset::Deep)
                .ok()
                .as_deref(),
            Some("\"deep\"")
        );
    }

    #[test]
    fn create_and_fork_enforce_skill_limits_without_trimming() -> TestResult {
        let harness = crate::discussion_harness::load_default_preset(None)?;
        // Exact per-seat Standard limit: 2 room skills * 12,000 tok (36,000 UTF-8 bytes) = 24,000 tok.
        let half_seat_body = "한".repeat(12_000);
        let exact_standard_room: Vec<_> = (0..2)
            .map(|index| skill(&format!("s{index}"), &half_seat_body, None))
            .collect();
        let exact_count: Vec<_> = (0..32)
            .map(|index| skill(&format!("s{index}"), "x", None))
            .collect();
        for accepted in [&exact_standard_room, &exact_count] {
            assert!(normalize_create_request(create_request(accepted)?, &harness).is_ok());
            assert!(validate_fork_request(fork_request(accepted)?).is_ok());
        }

        // Deduplication contract: attaching the SAME ~14k-tok skill across Room, Seat A, Seat B,
        // and Assistants counts ONCE toward both session unique cap and each seat's injected cap.
        let shared_14k = "한".repeat(14_000);
        let shared_across_scopes = vec![
            skill("dev-pack", &shared_14k, None),
            skill("dev-pack", &shared_14k, Some("seat-1")),
            skill("dev-pack", &shared_14k, Some("seat-2")),
            skill("dev-pack", &shared_14k, Some("seat-1:assistant")),
            skill("dev-pack", &shared_14k, Some("seat-2:assistant")),
        ];
        assert!(normalize_create_request(create_request(&shared_across_scopes)?, &harness).is_ok());

        // Per-seat overflow in Standard (24,001 tok) fails, while Deep (48,000 tok) succeeds.
        let mut seat_overflow_standard = exact_standard_room;
        seat_overflow_standard.push(skill("overflow", "x", Some("seat-1")));
        assert!(
            normalize_create_request(create_request(&seat_overflow_standard)?, &harness).is_err()
        );
        let mut deep_req = create_request(&seat_overflow_standard)?;
        deep_req.context_preset = Some(DiscussionContextPreset::Deep);
        assert!(normalize_create_request(deep_req, &harness).is_ok());

        // Session-wide unique skill cap: 6 distinct 16k-tok skills across 6 scopes = 96k fits Standard,
        // 7th distinct scope skill (112k > 96k) fails Standard and succeeds under Deep (160k).
        let max_single = "한".repeat(16_000);
        let mut unique_96k = vec![
            skill("u0", &max_single, Some("seat-1")),
            skill("u1", &max_single, Some("seat-2")),
            skill("u2", &max_single, Some("moderator")),
            skill("u3", &max_single, Some("seat-1:assistant")),
            skill("u4", &max_single, Some("seat-2:assistant")),
            skill("u5", &"한".repeat(8_000), Some("seat-1")),
            skill("u6", &"한".repeat(8_000), Some("seat-2")),
        ];
        assert!(
            validate_skill_instructions(
                &mut serde_json::from_value::<Vec<DiscussionSkillInstructionWire>>(json!(
                    unique_96k
                ))?,
                DiscussionContextPreset::Standard
            )
            .is_ok()
        );
        unique_96k.push(skill("u7", &"한".repeat(8_000), Some("moderator")));
        assert!(
            validate_skill_instructions(
                &mut serde_json::from_value::<Vec<DiscussionSkillInstructionWire>>(json!(
                    unique_96k
                ))?,
                DiscussionContextPreset::Standard
            )
            .is_err()
        );
        assert!(
            validate_skill_instructions(
                &mut serde_json::from_value::<Vec<DiscussionSkillInstructionWire>>(json!(
                    unique_96k
                ))?,
                DiscussionContextPreset::Deep
            )
            .is_ok()
        );

        let mut too_many = exact_count;
        too_many.push(skill("overflow", "x", None));
        let long_body = "한".repeat(16_001);
        let padded_body = format!(" {}", "x".repeat(48_000));
        for rejected in [
            too_many,
            seat_overflow_standard,
            vec![skill("long", &long_body, None)],
            vec![skill("padded", &padded_body, None)],
        ] {
            assert!(normalize_create_request(create_request(&rejected)?, &harness).is_err());
            assert!(validate_fork_request(fork_request(&rejected)?).is_err());
        }
        let body = "\n  frozen instructions  \n";
        let supplied = vec![skill("frozen", body, Some(" seat-1 "))];
        let normalized = normalize_create_request(create_request(&supplied)?, &harness)
            .map_err(|error| format!("{error:?}"))?;
        let fork = validate_fork_request(fork_request(&supplied)?)
            .map_err(|error| format!("{error:?}"))?;
        assert_eq!(normalized.request.skill_instructions[0].content, body);
        assert_eq!(fork.skill_instructions[0].content, body);
        assert_eq!(
            fork.skill_instructions[0].participant_id.as_deref(),
            Some("seat-1")
        );
        Ok(())
    }

    #[test]
    fn skill_scopes_preserve_shared_and_distinct_seats_but_reject_ambiguity() -> TestResult {
        let harness = crate::discussion_harness::load_default_preset(None)?;
        let scoped = vec![
            skill("same", "shared", None),
            skill("same", "one", Some("seat-1")),
            skill("same", "two", Some("seat-2")),
        ];
        let normalized = normalize_create_request(create_request(&scoped)?, &harness)
            .map_err(|error| format!("{error:?}"))?;
        let mut fork = fork_request(&scoped)?;
        fork.participants = Some(normalized.participants);
        assert!(validate_fork_request(fork.clone()).is_ok());
        for invalid in [Some(""), Some("unknown-seat"), Some("seat-1\ninvalid")] {
            let bad = vec![skill("scope", "body", invalid)];
            assert!(normalize_create_request(create_request(&bad)?, &harness).is_err());
            fork.skill_instructions = serde_json::from_value(json!(bad))?;
            assert!(validate_fork_request(fork.clone()).is_err());
        }
        let mut duplicate = scoped;
        duplicate.push(skill("same", "ambiguous", Some("seat-1")));
        assert!(normalize_create_request(create_request(&duplicate)?, &harness).is_err());
        assert!(validate_fork_request(fork_request(&duplicate)?).is_err());
        let legacy_fork: ForkDiscussionRequest = serde_json::from_value(json!({
            "upToTurnSeq": 1, "branchLabel": "legacy"
        }))?;
        assert!(legacy_fork.skill_instructions.is_empty());
        let legacy_skill: DiscussionSkillInstructionWire = serde_json::from_value(json!({
            "id": "shared", "name": "Shared", "content": "legacy body"
        }))?;
        assert_eq!(legacy_skill.participant_id, None);
        Ok(())
    }

    #[test]
    fn public_draft_revisions_reject_zero_on_read_and_write() -> TestResult {
        let draft_json = json!({
            "issueId": "i1", "revision": 1, "statement": "draft",
            "publishedTurnSeq": 1, "publishedAtMs": 1
        });
        let stance_json = json!({
            "participantId": "seat-1", "issueId": "i1", "draftRevision": 1, "stance": "support"
        });
        let outcome_json = json!({
            "issueId": "i1", "draftRevision": 1, "grade": "unanimous_consensus",
            "modifiedFromDraft": false, "summary": "result", "evidenceStatus": "unverified"
        });
        let mut draft: DiscussionResolutionDraftWire = serde_json::from_value(draft_json.clone())?;
        let mut stance: DiscussionFinalStanceWire = serde_json::from_value(stance_json.clone())?;
        let mut outcome: DiscussionIssueOutcomeWire = serde_json::from_value(outcome_json.clone())?;
        assert_eq!(serde_json::to_value(&draft)?["revision"], 1);
        assert_eq!(serde_json::to_value(&stance)?["draftRevision"], 1);
        assert_eq!(serde_json::to_value(&outcome)?["draftRevision"], 1);
        draft.revision = 0;
        stance.draft_revision = 0;
        outcome.draft_revision = 0;
        assert!(serde_json::to_value(draft).is_err());
        assert!(serde_json::to_value(stance).is_err());
        assert!(serde_json::to_value(outcome).is_err());
        let mut zero_draft = draft_json;
        zero_draft["revision"] = json!(0);
        let mut zero_stance = stance_json;
        zero_stance["draftRevision"] = json!(0);
        let mut zero_outcome = outcome_json;
        zero_outcome["draftRevision"] = json!(0);
        assert!(serde_json::from_value::<DiscussionResolutionDraftWire>(zero_draft).is_err());
        assert!(serde_json::from_value::<DiscussionFinalStanceWire>(zero_stance).is_err());
        assert!(serde_json::from_value::<DiscussionIssueOutcomeWire>(zero_outcome).is_err());
        assert!(
            serde_json::from_value::<ResolutionDraftProposalEnvelope>(json!({
                "issueId": "i1", "revision": 0, "statement": "invalid"
            }))
            .is_err()
        );
        Ok(())
    }

    #[test]
    fn intervention_receipts_preserve_metadata_and_legacy_absence() -> TestResult {
        let legacy = json!({
            "requestId": "r1", "assignedEpoch": 1, "disposition": "queued",
            "committedAtMs": 1, "summaryHeadline": "accepted"
        });
        let receipt: DiscussionInterventionReceiptWire = serde_json::from_value(legacy.clone())?;
        let serialized = serde_json::to_value(receipt)?;
        for field in ["kind", "lifecycle", "expectedBoundary"] {
            assert_eq!(serialized.get(field), Some(&Value::Null));
        }
        let mut enriched = legacy;
        enriched["kind"] = json!("premise_override");
        enriched["lifecycle"] = json!("applied");
        enriched["expectedBoundary"] = json!("phase-3-barrier");
        let receipt: DiscussionInterventionReceiptWire = serde_json::from_value(enriched.clone())?;
        assert_eq!(serde_json::to_value(receipt)?, enriched);
        enriched["lifecycle"] = json!("invented");
        assert!(serde_json::from_value::<DiscussionInterventionReceiptWire>(enriched).is_err());
        Ok(())
    }

    #[test]
    fn discussion_claude_assistants_and_agy_claude_seats_follow_locked_contract() {
        for (provider, model_id, expected) in [
            (RunnerProvider::Claude, "claude-sonnet-5-5", true),
            (RunnerProvider::Claude, "claude-haiku-5-5", true),
            (RunnerProvider::Claude, "claude-opus-5-5", false),
            (RunnerProvider::Claude, "claude-fable-5-2", false),
            (RunnerProvider::Agy, "agy/claude-sonnet-5-5", false),
            (RunnerProvider::Codex, "gpt-6-luna-max", true),
            (RunnerProvider::Codex, "gpt-6-luna-extra", true),
            (RunnerProvider::Claude, "agy/claude-sonnet-5-5", true),
            (RunnerProvider::Agy, "gemini-4-hydrogen:extra", true),
            (RunnerProvider::Claude, "Claude Sonnet 5.5", false),
            (RunnerProvider::Codex, "gpt-5.6-terra", false),
        ] {
            assert_eq!(
                is_allowed_discussion_assistant_model(provider, model_id),
                expected,
                "assistant model allowance mismatch for ({provider:?}, {model_id})"
            );
        }

        let mut models = DiscussionModelsWire {
            a: DiscussionSeatSpecWire {
                id: "claude-fable-5-2".to_owned(),
                label: Some("Claude Fable 5.2".to_owned()),
                provider: RunnerProvider::Claude,
                model_id: "claude-fable-5-2".to_owned(),
                effect: "xhigh".to_owned(),
                attached_skills: vec!["analyze".to_owned()],
                assistant_count: 1,
                assistant: Some(DiscussionSeatAssistantSpecWire {
                    id: "claude-haiku-5-5".to_owned(),
                    label: Some("Claude Haiku 5.5".to_owned()),
                    provider: RunnerProvider::Claude,
                    model_id: "claude-haiku-5-5".to_owned(),
                    effect: "medium".to_owned(),
                    attached_skills: Vec::new(),
                }),
            },
            moderator: DiscussionSeatSpecWire {
                id: "agy/claude-opus-5-5".to_owned(),
                label: Some("Claude Opus 5.5 (AGY)".to_owned()),
                provider: RunnerProvider::Agy,
                model_id: "agy/claude-opus-5-5".to_owned(),
                effect: "high".to_owned(),
                attached_skills: vec!["discussion-neutral-moderator".to_owned()],
                assistant_count: 0,
                assistant: None,
            },
            b: DiscussionSeatSpecWire {
                id: "agy/claude-sonnet-5-5".to_owned(),
                label: Some("Claude Sonnet 5.5 (AGY)".to_owned()),
                provider: RunnerProvider::Agy,
                model_id: "agy/claude-sonnet-5-5".to_owned(),
                effect: "high".to_owned(),
                attached_skills: vec!["code-review".to_owned()],
                assistant_count: 0,
                assistant: None,
            },
            c: None,
            d: None,
            e: None,
        };
        assert!(validate_models(&mut models).is_ok());
        let derived = participants_from_legacy_models(&models, None, 0);
        assert_eq!(derived[0].attached_skills, vec!["analyze"]);
        assert_eq!(derived[1].attached_skills, vec!["code-review"]);
        assert_eq!(
            derived[2].attached_skills,
            vec!["discussion-neutral-moderator"]
        );

        models.a.assistant = Some(DiscussionSeatAssistantSpecWire {
            id: "claude-opus-5-5".to_owned(),
            label: None,
            provider: RunnerProvider::Claude,
            model_id: "claude-opus-5-5".to_owned(),
            effect: "high".to_owned(),
            attached_skills: Vec::new(),
        });
        assert!(validate_models(&mut models).is_err());
    }

    #[test]
    fn discussion_assistant_matches_exact_id_ending_in_max_before_stripping_suffix() -> TestResult {
        use heterarchy_orchestration_runtime::dag_run_autonomous::model_catalog::{
            BUNDLED_MODEL_CATALOG_TOML, parse_and_validate_model_catalog,
        };

        let mut fixture_toml = BUNDLED_MODEL_CATALOG_TOML.replace(
            "  \"claude-haiku-5-5\",\n]",
            "  \"claude-haiku-5-5\",\n  \"gpt-7-max\",\n]",
        );
        fixture_toml.push_str(
            r#"

[[models]]
id = "gpt-7-max"
provider = "codex"
display_name = "GPT-7 Max"
supports_fast_mode = true
strength_label = "차세대 고속 구현"
effects = ["high", "xhigh"]
default_effect = "high"

[models.role_affinity]
coordinator = 85
leader_candidate = 85
worker = 98
verifier = 85

[models.recommended_effects]
coordinator = "high"
leader_candidate = "xhigh"
worker = "high"
verifier = "xhigh"
"#,
        );
        let fixture_catalog = parse_and_validate_model_catalog(&fixture_toml)?;
        assert!(is_allowed_discussion_assistant_model_in(
            &fixture_catalog,
            RunnerProvider::Codex,
            "gpt-7-max"
        ));
        assert!(is_allowed_discussion_assistant_model_in(
            &fixture_catalog,
            RunnerProvider::Codex,
            "gpt-7-max:xhigh"
        ));
        assert!(!is_allowed_discussion_assistant_model_in(
            &fixture_catalog,
            RunnerProvider::Agy,
            "gpt-7-max"
        ));
        Ok(())
    }

    #[test]
    fn discussion_phase_kind_serializes_canonically_and_accepts_legacy_aliases() -> TestResult {
        let cases = [
            (
                DiscussionPhaseKind::Phase0Setup,
                "phase_0_setup",
                "phase0_setup",
            ),
            (
                DiscussionPhaseKind::Phase1Opening,
                "phase_1_opening",
                "phase1_opening",
            ),
            (
                DiscussionPhaseKind::Phase2IssueStructuring,
                "phase_2_issue_structuring",
                "phase2_issue_structuring",
            ),
            (
                DiscussionPhaseKind::Phase3CrossReview,
                "phase_3_cross_review",
                "phase3_cross_review",
            ),
            (
                DiscussionPhaseKind::Phase35ResolutionDraft,
                "phase_3_5_resolution_draft",
                "phase35_resolution_draft",
            ),
            (
                DiscussionPhaseKind::Phase4FinalStance,
                "phase_4_final_stance",
                "phase4_final_stance",
            ),
            (
                DiscussionPhaseKind::Phase5Synthesis,
                "phase_5_synthesis",
                "phase5_synthesis",
            ),
        ];

        for (variant, canonical, legacy) in cases {
            assert_eq!(variant.as_str(), canonical);
            assert_eq!(serde_json::to_value(variant)?, json!(canonical));
            let from_canonical: DiscussionPhaseKind = serde_json::from_value(json!(canonical))?;
            let from_legacy: DiscussionPhaseKind = serde_json::from_value(json!(legacy))?;
            assert_eq!(from_canonical, variant);
            assert_eq!(from_legacy, variant);
        }

        // Persisted legacy step attribution JSON deserializes and re-emits canonical snake_case.
        let legacy_attr: DiscussionStepAttributionWire = serde_json::from_value(json!({
            "stepIndex": 0,
            "stepId": "step-1",
            "participantId": "seat-1",
            "phaseId": "epoch-1:phase_1_opening",
            "phaseKind": "phase1_opening",
            "required": true
        }))?;
        assert_eq!(legacy_attr.phase_kind, DiscussionPhaseKind::Phase1Opening);
        assert_eq!(
            serde_json::to_value(&legacy_attr)?["phaseKind"],
            json!("phase_1_opening")
        );
        assert!(serde_json::from_value::<DiscussionPhaseKind>(json!("phase_9_unknown")).is_err());
        Ok(())
    }
}
