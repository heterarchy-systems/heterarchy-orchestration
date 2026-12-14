//! Owned runtime model catalog schema and strict `models.toml` validator.

use std::collections::{BTreeMap, BTreeSet};

use heterarchy_orchestration_sessions::{CliEngine, is_retired_model_id};
use serde::Deserialize;
use thiserror::Error;

use crate::dag_run_autonomous::event_and_assessment::clamp_utf8_text;

/// Supported schema revision for `config/models.toml` and `GET /v1/model-catalog`.
pub const MODEL_CATALOG_SCHEMA_VERSION: u32 = 1;

/// Closed set of reasoning effort tokens accepted natively by `heterarchy-runner` CLIs.
pub const SUPPORTED_RUNNER_EFFORTS: &[&str] = &[
    "minimal", "low", "medium", "high", "xhigh", "max", "extra", "ultra", "flash",
];

pub(crate) const BAKED_EFFORT_SUFFIXES: &[&str] =
    &["-low", "-medium", "-high", "-xhigh", "-max", "-extra"];

const MAX_TOML_DETAIL_BYTES: usize = 200;

/// Default provider failover bench cooldown in seconds (`120s`) when omitted from `models.toml`.
pub const DEFAULT_SWITCH_COOLDOWN_SECONDS: u64 = 120;
/// Default upper bound on exponential backoff cooldown in seconds (`900s`).
pub const DEFAULT_MAX_SWITCH_COOLDOWN_SECONDS: u64 = 900;
/// Maximum permitted switch cooldown configurable in `models.toml` (`24h`).
pub const MAX_ALLOWED_SWITCH_COOLDOWN_SECONDS: u64 = 86_400;
/// Default per-turn anti-flapping cap on automatic model switches (`3`).
pub const DEFAULT_MAX_AUTO_SWITCHES_PER_TURN: u32 = 3;
/// Maximum configurable anti-flapping switch cap (`10`).
pub const MAX_ALLOWED_AUTO_SWITCHES_PER_TURN: u32 = 10;

/// Canonical task-lane taxonomy used for specialist model & reasoning routing.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum TaskLaneKind {
    DeepArchitecture,
    VisualUi,
    QuickFix,
    SecurityAudit,
    ResearchSynthesis,
}

impl TaskLaneKind {
    /// All canonical task lanes in deterministic order.
    pub const ALL: [Self; 5] = [
        Self::DeepArchitecture,
        Self::VisualUi,
        Self::QuickFix,
        Self::SecurityAudit,
        Self::ResearchSynthesis,
    ];

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::DeepArchitecture => "deep_architecture",
            Self::VisualUi => "visual_ui",
            Self::QuickFix => "quick_fix",
            Self::SecurityAudit => "security_audit",
            Self::ResearchSynthesis => "research_synthesis",
        }
    }

    /// Parse a canonical task-lane identifier (accepting `snake_case`, kebab-case, or `UPPER_SNAKE`).
    #[must_use]
    pub fn parse(raw: &str) -> Option<Self> {
        let normalized = raw.trim().to_ascii_lowercase().replace('-', "_");
        match normalized.as_str() {
            "deep_architecture" => Some(Self::DeepArchitecture),
            "visual_ui" => Some(Self::VisualUi),
            "quick_fix" => Some(Self::QuickFix),
            "security_audit" => Some(Self::SecurityAudit),
            "research_synthesis" => Some(Self::ResearchSynthesis),
            _ => None,
        }
    }
}

/// Role-affinity axis used for specialist model scoring.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ModelAffinityRole {
    Coordinator,
    LeaderCandidate,
    Worker,
    Verifier,
    Researcher,
    Reviewer,
    Synthesizer,
}

impl ModelAffinityRole {
    /// Map a runtime [`heterarchy_orchestration_operations::DagRunRoleKind`] to its model-affinity axis.
    #[must_use]
    pub const fn from_dag_run_role(
        role: heterarchy_orchestration_operations::DagRunRoleKind,
    ) -> Self {
        use heterarchy_orchestration_operations::DagRunRoleKind;
        match role {
            DagRunRoleKind::Coordinator | DagRunRoleKind::Monitor => Self::Coordinator,
            DagRunRoleKind::Worker | DagRunRoleKind::Helper => Self::Worker,
            DagRunRoleKind::Verifier => Self::Verifier,
            DagRunRoleKind::Researcher => Self::Researcher,
            DagRunRoleKind::Reviewer => Self::Reviewer,
            DagRunRoleKind::Synthesizer => Self::Synthesizer,
        }
    }
}

/// Role accepted during autonomous specialist recruitment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RecruitedMemberRole {
    Worker,
    Helper,
    Verifier,
    Researcher,
    Reviewer,
    Synthesizer,
}

impl RecruitedMemberRole {
    #[must_use]
    pub const fn to_dag_run_role(self) -> heterarchy_orchestration_operations::DagRunRoleKind {
        match self {
            Self::Worker => heterarchy_orchestration_operations::DagRunRoleKind::Worker,
            Self::Helper => heterarchy_orchestration_operations::DagRunRoleKind::Helper,
            Self::Verifier => heterarchy_orchestration_operations::DagRunRoleKind::Verifier,
            Self::Researcher => heterarchy_orchestration_operations::DagRunRoleKind::Researcher,
            Self::Reviewer => heterarchy_orchestration_operations::DagRunRoleKind::Reviewer,
            Self::Synthesizer => heterarchy_orchestration_operations::DagRunRoleKind::Synthesizer,
        }
    }

    #[must_use]
    pub const fn affinity_role(self) -> ModelAffinityRole {
        match self {
            Self::Verifier => ModelAffinityRole::Verifier,
            Self::Worker | Self::Helper => ModelAffinityRole::Worker,
            Self::Researcher => ModelAffinityRole::Researcher,
            Self::Reviewer => ModelAffinityRole::Reviewer,
            Self::Synthesizer => ModelAffinityRole::Synthesizer,
        }
    }

    #[must_use]
    pub const fn default_prefix(self) -> &'static str {
        match self {
            Self::Verifier => "verifier",
            Self::Helper => "helper",
            Self::Worker => "worker",
            Self::Researcher => "researcher",
            Self::Reviewer => "reviewer",
            Self::Synthesizer => "synthesizer",
        }
    }
}

/// Per-role numeric affinity weights (`0..=100`).
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ModelRoleAffinity {
    pub coordinator: u8,
    pub leader_candidate: u8,
    pub worker: u8,
    pub verifier: u8,
    pub researcher: u8,
    pub reviewer: u8,
    pub synthesizer: u8,
}

impl ModelRoleAffinity {
    #[must_use]
    pub const fn score(self, role: ModelAffinityRole) -> u8 {
        match role {
            ModelAffinityRole::Coordinator => self.coordinator,
            ModelAffinityRole::LeaderCandidate => self.leader_candidate,
            ModelAffinityRole::Worker => self.worker,
            ModelAffinityRole::Verifier => self.verifier,
            ModelAffinityRole::Researcher => self.researcher,
            ModelAffinityRole::Reviewer => self.reviewer,
            ModelAffinityRole::Synthesizer => self.synthesizer,
        }
    }
}

/// Recommended reasoning effort per role.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelRecommendedEffects {
    pub coordinator: String,
    pub leader_candidate: String,
    pub worker: String,
    pub verifier: String,
    pub researcher: String,
    pub reviewer: String,
    pub synthesizer: String,
}

impl ModelRecommendedEffects {
    #[must_use]
    pub fn for_role(&self, role: ModelAffinityRole) -> &str {
        match role {
            ModelAffinityRole::Coordinator => &self.coordinator,
            ModelAffinityRole::LeaderCandidate => &self.leader_candidate,
            ModelAffinityRole::Worker => &self.worker,
            ModelAffinityRole::Verifier => &self.verifier,
            ModelAffinityRole::Researcher => &self.researcher,
            ModelAffinityRole::Reviewer => &self.reviewer,
            ModelAffinityRole::Synthesizer => &self.synthesizer,
        }
    }
}

/// Optional per-role overrides inside a `[lanes.<lane_id>]` task-lane specification.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct TaskLaneRoleOverrides {
    pub coordinator: Option<String>,
    pub leader_candidate: Option<String>,
    pub worker: Option<String>,
    pub verifier: Option<String>,
    pub researcher: Option<String>,
    pub reviewer: Option<String>,
    pub synthesizer: Option<String>,
}

impl TaskLaneRoleOverrides {
    #[must_use]
    pub fn for_role(&self, role: ModelAffinityRole) -> Option<&str> {
        match role {
            ModelAffinityRole::Coordinator => self.coordinator.as_deref(),
            ModelAffinityRole::LeaderCandidate => self.leader_candidate.as_deref(),
            ModelAffinityRole::Worker => self.worker.as_deref(),
            ModelAffinityRole::Verifier => self.verifier.as_deref(),
            ModelAffinityRole::Researcher => self.researcher.as_deref(),
            ModelAffinityRole::Reviewer => self.reviewer.as_deref(),
            ModelAffinityRole::Synthesizer => self.synthesizer.as_deref(),
        }
    }
}

/// Validated task-lane routing specification parsed from `[lanes.<lane_id>]`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TaskLaneRoutingSpec {
    pub lane_id: String,
    pub title: String,
    pub default_model_id: String,
    pub default_effect: String,
    pub role_models: TaskLaneRoleOverrides,
    pub role_effects: TaskLaneRoleOverrides,
    pub fallback_chain: Vec<String>,
    pub min_switch_cooldown_seconds: Option<u64>,
}

/// Default model identifiers assigned to Discussion seats (`a`, `moderator`, `b`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DiscussionSeatDefaults {
    pub a: String,
    pub moderator: String,
    pub b: String,
}

/// Active benchmark model specification loaded from `config/models.toml`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct BenchmarkModelSpec {
    pub id: String,
    pub provider: CliEngine,
    pub display_name: String,
    pub supports_fast_mode: bool,
    pub strength_label: String,
    pub effects: Vec<String>,
    pub default_effect: String,
    pub role_affinity: ModelRoleAffinity,
    pub recommended_effects: ModelRecommendedEffects,
    pub fallback_chain: Vec<String>,
    pub min_switch_cooldown_seconds: Option<u64>,
}

impl BenchmarkModelSpec {
    #[must_use]
    pub fn clamp_effect(&self, requested_effect: &str) -> &str {
        let trimmed = requested_effect.trim();
        if !trimmed.is_empty()
            && let Some(matched) = self
                .effects
                .iter()
                .find(|candidate| candidate.eq_ignore_ascii_case(trimmed))
        {
            return matched.as_str();
        }
        self.default_effect.as_str()
    }
}

/// Validated runtime model catalog parsed from `config/models.toml`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelCatalog {
    pub schema_version: u32,
    pub catalog_version: String,
    pub default_model_id: String,
    pub default_discussion_assistant_model_id: String,
    pub discussion_assistant_model_ids: Vec<String>,
    pub discussion_seat_defaults: DiscussionSeatDefaults,
    pub effect_titles: BTreeMap<String, String>,
    pub effect_runner_efforts: BTreeMap<String, String>,
    pub canonical_multi_effect_base_ids: BTreeSet<String>,
    pub default_switch_cooldown_seconds: u64,
    pub max_switch_cooldown_seconds: u64,
    pub max_auto_switches_per_turn: u32,
    pub lanes: BTreeMap<String, TaskLaneRoutingSpec>,
    pub models: Vec<BenchmarkModelSpec>,
}

impl ModelCatalog {
    /// Translate a catalog effect key (e.g. `deep`) into its closed CLI runner effort
    /// token (e.g. `xhigh`), returning `effect` unchanged if not present in the catalog.
    #[must_use]
    pub fn resolve_runner_effort<'a>(&'a self, effect: &'a str) -> &'a str {
        let trimmed = effect.trim();
        if let Some(mapped) = self.effect_runner_efforts.get(trimmed) {
            return mapped.as_str();
        }
        if let Some((_, mapped)) = self
            .effect_runner_efforts
            .iter()
            .find(|(key, _)| key.eq_ignore_ascii_case(trimmed))
        {
            return mapped.as_str();
        }
        effect
    }

    /// Lookup a validated task-lane routing specification by canonical [`TaskLaneKind`].
    #[must_use]
    pub fn lane(&self, kind: TaskLaneKind) -> Option<&TaskLaneRoutingSpec> {
        self.lanes.get(kind.as_str())
    }

    pub(crate) const fn empty_fallback() -> Self {
        Self {
            schema_version: MODEL_CATALOG_SCHEMA_VERSION,
            catalog_version: String::new(),
            default_model_id: String::new(),
            default_discussion_assistant_model_id: String::new(),
            discussion_assistant_model_ids: Vec::new(),
            discussion_seat_defaults: DiscussionSeatDefaults {
                a: String::new(),
                moderator: String::new(),
                b: String::new(),
            },
            effect_titles: BTreeMap::new(),
            effect_runner_efforts: BTreeMap::new(),
            canonical_multi_effect_base_ids: BTreeSet::new(),
            default_switch_cooldown_seconds: DEFAULT_SWITCH_COOLDOWN_SECONDS,
            max_switch_cooldown_seconds: DEFAULT_MAX_SWITCH_COOLDOWN_SECONDS,
            max_auto_switches_per_turn: DEFAULT_MAX_AUTO_SWITCHES_PER_TURN,
            lanes: BTreeMap::new(),
            models: Vec::new(),
        }
    }
}

/// Redacted, structured failure produced while loading or validating `models.toml`.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ModelCatalogError {
    #[error("invalid HETERARCHY_MODEL_CATALOG_PATH environment override")]
    InvalidEnvPath,
    #[error("model catalog file could not be read ({reason})")]
    Io { reason: String },
    #[error("model catalog exceeds maximum allowed size ({max_bytes} bytes)")]
    FileTooLarge { max_bytes: usize },
    #[error("model catalog is not valid UTF-8")]
    InvalidUtf8,
    #[error("model catalog TOML syntax/schema error: {detail}")]
    InvalidToml { detail: String },
    #[error("model catalog validation failed at `{field}`: {reason}")]
    Validation { field: String, reason: String },
}

impl ModelCatalogError {
    fn validation(field: impl Into<String>, reason: impl Into<String>) -> Self {
        Self::Validation {
            field: field.into(),
            reason: reason.into(),
        }
    }
}

#[derive(Debug, Clone, Copy, Deserialize)]
#[serde(rename_all = "lowercase")]
enum RawProvider {
    Codex,
    Agy,
    Claude,
}

impl From<RawProvider> for CliEngine {
    fn from(value: RawProvider) -> Self {
        match value {
            RawProvider::Codex => Self::Codex,
            RawProvider::Agy => Self::Agy,
            RawProvider::Claude => Self::Claude,
        }
    }
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawDiscussionSeatDefaults {
    a: String,
    moderator: String,
    b: String,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawEffectSpec {
    title: String,
    #[serde(default)]
    runner_effort: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawModelRoleAffinity {
    coordinator: u8,
    leader_candidate: u8,
    worker: u8,
    verifier: u8,
    #[serde(default)]
    researcher: Option<u8>,
    #[serde(default)]
    reviewer: Option<u8>,
    #[serde(default)]
    synthesizer: Option<u8>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawModelRecommendedEffects {
    coordinator: String,
    leader_candidate: String,
    worker: String,
    verifier: String,
    #[serde(default)]
    researcher: Option<String>,
    #[serde(default)]
    reviewer: Option<String>,
    #[serde(default)]
    synthesizer: Option<String>,
}

#[derive(Debug, Default, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawTaskLaneRoleOverrides {
    #[serde(default)]
    coordinator: Option<String>,
    #[serde(default)]
    leader_candidate: Option<String>,
    #[serde(default)]
    worker: Option<String>,
    #[serde(default)]
    verifier: Option<String>,
    #[serde(default)]
    researcher: Option<String>,
    #[serde(default)]
    reviewer: Option<String>,
    #[serde(default)]
    synthesizer: Option<String>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawTaskLaneSpec {
    title: String,
    default_model_id: String,
    default_effect: String,
    #[serde(default)]
    role_models: RawTaskLaneRoleOverrides,
    #[serde(default)]
    role_effects: RawTaskLaneRoleOverrides,
    #[serde(default)]
    fallback_chain: Vec<String>,
    #[serde(default)]
    min_switch_cooldown_seconds: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawBenchmarkModelSpec {
    id: String,
    provider: RawProvider,
    display_name: String,
    supports_fast_mode: bool,
    strength_label: String,
    effects: Vec<String>,
    default_effect: String,
    role_affinity: RawModelRoleAffinity,
    recommended_effects: RawModelRecommendedEffects,
    #[serde(default)]
    fallback_chain: Vec<String>,
    #[serde(default)]
    min_switch_cooldown_seconds: Option<u64>,
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawModelCatalog {
    schema_version: u32,
    catalog_version: String,
    default_model_id: String,
    default_discussion_assistant_model_id: String,
    discussion_assistant_model_ids: Vec<String>,
    discussion_seat_defaults: RawDiscussionSeatDefaults,
    #[serde(default)]
    default_switch_cooldown_seconds: Option<u64>,
    #[serde(default)]
    max_switch_cooldown_seconds: Option<u64>,
    #[serde(default)]
    max_auto_switches_per_turn: Option<u32>,
    effects: BTreeMap<String, RawEffectSpec>,
    #[serde(default)]
    lanes: BTreeMap<String, RawTaskLaneSpec>,
    models: Vec<RawBenchmarkModelSpec>,
}

fn is_valid_effect_key(key: &str) -> bool {
    let bytes = key.as_bytes();
    let Some(&first) = bytes.first() else {
        return false;
    };
    (1..=32).contains(&bytes.len())
        && first.is_ascii_lowercase()
        && bytes[1..]
            .iter()
            .all(|byte| byte.is_ascii_lowercase() || byte.is_ascii_digit() || *byte == b'_')
}

fn validate_non_empty_text(field: &str, value: &str) -> Result<String, ModelCatalogError> {
    let trimmed = value.trim();
    if trimmed.is_empty() || trimmed.chars().any(char::is_control) {
        return Err(ModelCatalogError::validation(
            field,
            "must be non-empty and contain no control characters",
        ));
    }
    Ok(trimmed.to_owned())
}

fn sanitize_toml_error_detail(message: &str) -> String {
    let single_line: String = message
        .chars()
        .map(|ch| if ch.is_control() { ' ' } else { ch })
        .collect();
    clamp_utf8_text(single_line.trim(), MAX_TOML_DETAIL_BYTES)
}

struct ValidatedEffects {
    titles: BTreeMap<String, String>,
    runner_efforts: BTreeMap<String, String>,
}

fn validate_effects(
    raw_effects: BTreeMap<String, RawEffectSpec>,
) -> Result<ValidatedEffects, ModelCatalogError> {
    if raw_effects.is_empty() {
        return Err(ModelCatalogError::validation(
            "effects",
            "must define at least one effect entry",
        ));
    }
    let mut titles = BTreeMap::new();
    let mut runner_efforts = BTreeMap::new();

    for (key, spec) in raw_effects {
        if !is_valid_effect_key(&key) {
            return Err(ModelCatalogError::validation(
                format!("effects.{key}"),
                "effect key must match ^[a-z][a-z0-9_]{0,31}$",
            ));
        }
        let title = validate_non_empty_text(&format!("effects.{key}.title"), &spec.title)?;
        let runner_effort = spec.runner_effort.as_deref().unwrap_or(key.as_str());
        if !SUPPORTED_RUNNER_EFFORTS.contains(&runner_effort) {
            return Err(ModelCatalogError::validation(
                format!("effects.{key}.runner_effort"),
                "must belong to supported CLI runner efforts",
            ));
        }
        let runner_effort_owned = runner_effort.to_owned();
        titles.insert(key.clone(), title);
        runner_efforts.insert(key, runner_effort_owned);
    }

    Ok(ValidatedEffects {
        titles,
        runner_efforts,
    })
}

fn validate_cooldown_seconds(field: &str, seconds: u64) -> Result<u64, ModelCatalogError> {
    if !(1..=MAX_ALLOWED_SWITCH_COOLDOWN_SECONDS).contains(&seconds) {
        return Err(ModelCatalogError::validation(
            field,
            format!("must be within 1..={MAX_ALLOWED_SWITCH_COOLDOWN_SECONDS} seconds"),
        ));
    }
    Ok(seconds)
}

fn validate_model_effects_and_affinity(
    field_prefix: &str,
    effects: &[String],
    default_effect: &str,
    recommended_effects: &RawModelRecommendedEffects,
    role_affinity: &RawModelRoleAffinity,
    effect_titles: &BTreeMap<String, String>,
) -> Result<(ModelRoleAffinity, ModelRecommendedEffects), ModelCatalogError> {
    if effects.is_empty() {
        return Err(ModelCatalogError::validation(
            format!("{field_prefix}.effects"),
            "must contain at least one effect",
        ));
    }
    let mut seen_effects = BTreeSet::new();
    for effect in effects {
        if !effect_titles.contains_key(effect.as_str()) {
            return Err(ModelCatalogError::validation(
                format!("{field_prefix}.effects"),
                format!("references unknown effect `{effect}`"),
            ));
        }
        if !seen_effects.insert(effect.as_str()) {
            return Err(ModelCatalogError::validation(
                format!("{field_prefix}.effects"),
                format!("contains duplicate effect `{effect}`"),
            ));
        }
    }
    if !seen_effects.contains(default_effect) {
        return Err(ModelCatalogError::validation(
            format!("{field_prefix}.default_effect"),
            "must belong to the model's declared effects",
        ));
    }

    let researcher_effect = recommended_effects
        .researcher
        .clone()
        .unwrap_or_else(|| recommended_effects.coordinator.clone());
    let reviewer_effect = recommended_effects
        .reviewer
        .clone()
        .unwrap_or_else(|| recommended_effects.verifier.clone());
    let synthesizer_effect = recommended_effects
        .synthesizer
        .clone()
        .unwrap_or_else(|| recommended_effects.coordinator.clone());

    for (role_name, rec_effect) in [
        ("coordinator", recommended_effects.coordinator.as_str()),
        (
            "leader_candidate",
            recommended_effects.leader_candidate.as_str(),
        ),
        ("worker", recommended_effects.worker.as_str()),
        ("verifier", recommended_effects.verifier.as_str()),
        ("researcher", researcher_effect.as_str()),
        ("reviewer", reviewer_effect.as_str()),
        ("synthesizer", synthesizer_effect.as_str()),
    ] {
        if !seen_effects.contains(rec_effect) {
            return Err(ModelCatalogError::validation(
                format!("{field_prefix}.recommended_effects.{role_name}"),
                "must belong to the model's declared effects",
            ));
        }
    }

    let affinity = validate_role_affinities(field_prefix, role_affinity)?;
    Ok((
        affinity,
        ModelRecommendedEffects {
            coordinator: recommended_effects.coordinator.clone(),
            leader_candidate: recommended_effects.leader_candidate.clone(),
            worker: recommended_effects.worker.clone(),
            verifier: recommended_effects.verifier.clone(),
            researcher: researcher_effect,
            reviewer: reviewer_effect,
            synthesizer: synthesizer_effect,
        },
    ))
}

fn validate_role_affinities(
    field_prefix: &str,
    role_affinity: &RawModelRoleAffinity,
) -> Result<ModelRoleAffinity, ModelCatalogError> {
    let researcher = role_affinity
        .researcher
        .unwrap_or_else(|| role_affinity.coordinator.midpoint(role_affinity.verifier));
    let reviewer = role_affinity.reviewer.unwrap_or(role_affinity.verifier);
    let synthesizer = role_affinity
        .synthesizer
        .unwrap_or(role_affinity.coordinator);

    for (role_name, score) in [
        ("coordinator", role_affinity.coordinator),
        ("leader_candidate", role_affinity.leader_candidate),
        ("worker", role_affinity.worker),
        ("verifier", role_affinity.verifier),
        ("researcher", researcher),
        ("reviewer", reviewer),
        ("synthesizer", synthesizer),
    ] {
        if score > 100 {
            return Err(ModelCatalogError::validation(
                format!("{field_prefix}.role_affinity.{role_name}"),
                "must be <= 100",
            ));
        }
    }
    Ok(ModelRoleAffinity {
        coordinator: role_affinity.coordinator,
        leader_candidate: role_affinity.leader_candidate,
        worker: role_affinity.worker,
        verifier: role_affinity.verifier,
        researcher,
        reviewer,
        synthesizer,
    })
}

fn strip_provider_namespace(model_id: &str) -> &str {
    for prefix in ["agy/", "claude/"] {
        if let Some(head) = model_id.get(..prefix.len())
            && head.eq_ignore_ascii_case(prefix)
        {
            return &model_id[prefix.len()..];
        }
    }
    model_id
}

fn validate_model_spec(
    idx: usize,
    raw: RawBenchmarkModelSpec,
    effect_titles: &BTreeMap<String, String>,
    seen_ids_ci: &mut BTreeSet<String>,
    seen_display_names_ci: &mut BTreeSet<String>,
) -> Result<BenchmarkModelSpec, ModelCatalogError> {
    let field_prefix = format!("models[{idx}]");
    let id = raw.id;
    let unprefixed = strip_provider_namespace(&id);
    if id.is_empty()
        || id.starts_with('-')
        || unprefixed.is_empty()
        || unprefixed.starts_with('-')
        || id.chars().any(|ch| ch.is_whitespace() || ch.is_control())
        || id.contains(':')
        || id.starts_with('/')
    {
        return Err(ModelCatalogError::validation(
            format!("{field_prefix}.id"),
            "must be non-empty without whitespace, control chars, ':', leading '/', or leading '-' (including after provider prefix)",
        ));
    }
    if is_retired_model_id(&id) {
        return Err(ModelCatalogError::validation(
            format!("{field_prefix}.id"),
            "retired model identifier is forbidden in active catalog",
        ));
    }
    let id_lower = id.to_ascii_lowercase();
    if !seen_ids_ci.insert(id_lower.clone()) {
        return Err(ModelCatalogError::validation(
            format!("{field_prefix}.id"),
            "duplicate model id (case-insensitive)",
        ));
    }

    let display_name =
        validate_non_empty_text(&format!("{field_prefix}.display_name"), &raw.display_name)?;
    if !seen_display_names_ci.insert(display_name.to_ascii_lowercase()) {
        return Err(ModelCatalogError::validation(
            format!("{field_prefix}.display_name"),
            "duplicate display_name (case-insensitive)",
        ));
    }
    let strength_label = validate_non_empty_text(
        &format!("{field_prefix}.strength_label"),
        &raw.strength_label,
    )?;

    let provider = CliEngine::from(raw.provider);
    let (role_affinity, recommended_effects) = validate_model_effects_and_affinity(
        &field_prefix,
        &raw.effects,
        &raw.default_effect,
        &raw.recommended_effects,
        &raw.role_affinity,
        effect_titles,
    )?;
    let min_switch_cooldown_seconds = raw
        .min_switch_cooldown_seconds
        .map(|secs| {
            validate_cooldown_seconds(&format!("{field_prefix}.min_switch_cooldown_seconds"), secs)
        })
        .transpose()?;
    if matches!(provider, CliEngine::Agy | CliEngine::Claude) && raw.effects.len() > 1 {
        for suffix in BAKED_EFFORT_SUFFIXES {
            if id_lower.ends_with(suffix) {
                return Err(ModelCatalogError::validation(
                    format!("{field_prefix}.id"),
                    format!("multi-effect model must not bake effort suffix `{suffix}`"),
                ));
            }
        }
    }

    Ok(BenchmarkModelSpec {
        id,
        provider,
        display_name,
        supports_fast_mode: raw.supports_fast_mode,
        strength_label,
        effects: raw.effects,
        default_effect: raw.default_effect,
        role_affinity,
        recommended_effects,
        fallback_chain: raw.fallback_chain,
        min_switch_cooldown_seconds,
    })
}

fn validate_catalog_references(
    raw_default_model: &str,
    raw_default_assistant: &str,
    raw_assistant_ids: &[String],
    raw_seat_defaults: &RawDiscussionSeatDefaults,
    known_ids: &BTreeSet<&str>,
) -> Result<(), ModelCatalogError> {
    if !known_ids.contains(raw_default_model) {
        return Err(ModelCatalogError::validation(
            "default_model_id",
            "must reference an existing model id",
        ));
    }
    if raw_assistant_ids.is_empty() {
        return Err(ModelCatalogError::validation(
            "discussion_assistant_model_ids",
            "must contain at least one assistant model id",
        ));
    }
    let mut seen_assistants_ci = BTreeSet::new();
    for (idx, assistant_id) in raw_assistant_ids.iter().enumerate() {
        if !known_ids.contains(assistant_id.as_str()) {
            return Err(ModelCatalogError::validation(
                format!("discussion_assistant_model_ids[{idx}]"),
                "must reference an existing model id",
            ));
        }
        if !seen_assistants_ci.insert(assistant_id.to_ascii_lowercase()) {
            return Err(ModelCatalogError::validation(
                format!("discussion_assistant_model_ids[{idx}]"),
                "duplicate assistant model id",
            ));
        }
    }
    if !known_ids.contains(raw_default_assistant) {
        return Err(ModelCatalogError::validation(
            "default_discussion_assistant_model_id",
            "must reference an existing model id",
        ));
    }
    if !raw_assistant_ids
        .iter()
        .any(|id| id == raw_default_assistant)
    {
        return Err(ModelCatalogError::validation(
            "default_discussion_assistant_model_id",
            "must be present in discussion_assistant_model_ids",
        ));
    }
    for (seat_name, seat_model_id) in [
        ("a", raw_seat_defaults.a.as_str()),
        ("moderator", raw_seat_defaults.moderator.as_str()),
        ("b", raw_seat_defaults.b.as_str()),
    ] {
        if !known_ids.contains(seat_model_id) {
            return Err(ModelCatalogError::validation(
                format!("discussion_seat_defaults.{seat_name}"),
                "must reference an existing model id",
            ));
        }
    }
    Ok(())
}

/// Parse and strictly validate a `models.toml` document into an owned [`ModelCatalog`].
///
/// # Errors
/// Returns [`ModelCatalogError::InvalidToml`] on syntax or unknown-field errors, or
/// [`ModelCatalogError::Validation`] on any semantic invariant violation.
pub fn parse_and_validate_model_catalog(raw_toml: &str) -> Result<ModelCatalog, ModelCatalogError> {
    let raw: RawModelCatalog =
        toml::from_str(raw_toml).map_err(|err| ModelCatalogError::InvalidToml {
            detail: sanitize_toml_error_detail(err.message()),
        })?;

    if raw.schema_version != MODEL_CATALOG_SCHEMA_VERSION {
        return Err(ModelCatalogError::validation(
            "schema_version",
            format!("must equal {MODEL_CATALOG_SCHEMA_VERSION}"),
        ));
    }
    let catalog_version = validate_non_empty_text("catalog_version", &raw.catalog_version)?;
    let ValidatedEffects {
        titles: effect_titles,
        runner_efforts: effect_runner_efforts,
    } = validate_effects(raw.effects)?;

    if raw.models.is_empty() {
        return Err(ModelCatalogError::validation(
            "models",
            "must define at least one model",
        ));
    }

    let mut seen_ids_ci = BTreeSet::new();
    let mut seen_display_names_ci = BTreeSet::new();
    let mut models = Vec::with_capacity(raw.models.len());
    let mut canonical_multi_effect_base_ids = BTreeSet::new();

    for (idx, raw_model) in raw.models.into_iter().enumerate() {
        let spec = validate_model_spec(
            idx,
            raw_model,
            &effect_titles,
            &mut seen_ids_ci,
            &mut seen_display_names_ci,
        )?;
        if matches!(spec.provider, CliEngine::Agy | CliEngine::Claude) && spec.effects.len() > 1 {
            canonical_multi_effect_base_ids.insert(spec.id.to_ascii_lowercase());
        }
        models.push(spec);
    }

    for (idx, spec) in models.iter().enumerate() {
        let lower = spec.id.to_ascii_lowercase();
        for suffix in BAKED_EFFORT_SUFFIXES {
            if let Some(stem) = lower.strip_suffix(suffix)
                && canonical_multi_effect_base_ids.contains(stem)
            {
                return Err(ModelCatalogError::validation(
                    format!("models[{idx}].id"),
                    format!("collides with multi-effect base model `{stem}` + `{suffix}`"),
                ));
            }
        }
    }

    let known_ids: BTreeSet<&str> = models.iter().map(|spec| spec.id.as_str()).collect();
    validate_catalog_references(
        &raw.default_model_id,
        &raw.default_discussion_assistant_model_id,
        &raw.discussion_assistant_model_ids,
        &raw.discussion_seat_defaults,
        &known_ids,
    )?;

    let models_by_id: BTreeMap<&str, &BenchmarkModelSpec> =
        models.iter().map(|spec| (spec.id.as_str(), spec)).collect();
    validate_model_fallback_chains(&models, &models_by_id)?;
    let (default_switch_cooldown_seconds, max_switch_cooldown_seconds, max_auto_switches_per_turn) =
        validate_failover_policy_defaults(
            raw.default_switch_cooldown_seconds,
            raw.max_switch_cooldown_seconds,
            raw.max_auto_switches_per_turn,
        )?;
    let lanes = validate_task_lanes(raw.lanes, &models_by_id)?;

    Ok(ModelCatalog {
        schema_version: raw.schema_version,
        catalog_version,
        default_model_id: raw.default_model_id,
        default_discussion_assistant_model_id: raw.default_discussion_assistant_model_id,
        discussion_assistant_model_ids: raw.discussion_assistant_model_ids,
        discussion_seat_defaults: DiscussionSeatDefaults {
            a: raw.discussion_seat_defaults.a,
            moderator: raw.discussion_seat_defaults.moderator,
            b: raw.discussion_seat_defaults.b,
        },
        effect_titles,
        effect_runner_efforts,
        canonical_multi_effect_base_ids,
        default_switch_cooldown_seconds,
        max_switch_cooldown_seconds,
        max_auto_switches_per_turn,
        lanes,
        models,
    })
}

fn validate_model_fallback_chains(
    models: &[BenchmarkModelSpec],
    models_by_id: &BTreeMap<&str, &BenchmarkModelSpec>,
) -> Result<(), ModelCatalogError> {
    for (idx, spec) in models.iter().enumerate() {
        let mut seen = BTreeSet::new();
        for (entry_idx, fallback_id) in spec.fallback_chain.iter().enumerate() {
            let field = format!("models[{idx}].fallback_chain[{entry_idx}]");
            if !models_by_id.contains_key(fallback_id.as_str()) {
                return Err(ModelCatalogError::validation(
                    field,
                    format!("references unknown fallback model `{fallback_id}`"),
                ));
            }
            if fallback_id.eq_ignore_ascii_case(&spec.id) {
                return Err(ModelCatalogError::validation(
                    field,
                    format!(
                        "model `{}` cannot reference itself in fallback_chain",
                        spec.id
                    ),
                ));
            }
            if !seen.insert(fallback_id.to_ascii_lowercase()) {
                return Err(ModelCatalogError::validation(
                    field,
                    format!("duplicate fallback model `{fallback_id}`"),
                ));
            }
        }
    }

    // 3-color DFS cycle detection across the directed model fallback graph.
    let mut state: BTreeMap<&str, u8> = BTreeMap::new();
    let mut path: Vec<&str> = Vec::new();
    for spec in models {
        if state.get(spec.id.as_str()).copied().unwrap_or(0) == 0 {
            detect_fallback_cycle(spec.id.as_str(), models_by_id, &mut state, &mut path)?;
        }
    }
    Ok(())
}

fn detect_fallback_cycle<'a>(
    node: &'a str,
    models_by_id: &BTreeMap<&'a str, &'a BenchmarkModelSpec>,
    state: &mut BTreeMap<&'a str, u8>,
    path: &mut Vec<&'a str>,
) -> Result<(), ModelCatalogError> {
    state.insert(node, 1);
    path.push(node);
    if let Some(spec) = models_by_id.get(node) {
        for next in &spec.fallback_chain {
            let next_str = next.as_str();
            match state.get(next_str).copied().unwrap_or(0) {
                1 => {
                    let cycle_start = path.iter().position(|item| *item == next_str).unwrap_or(0);
                    let mut cycle_nodes: Vec<&str> = path[cycle_start..].to_vec();
                    cycle_nodes.push(next_str);
                    return Err(ModelCatalogError::validation(
                        format!("models.{node}.fallback_chain"),
                        format!(
                            "cyclic fallback_chain detected: {}",
                            cycle_nodes.join(" -> ")
                        ),
                    ));
                }
                0 => detect_fallback_cycle(next_str, models_by_id, state, path)?,
                _ => {}
            }
        }
    }
    path.pop();
    state.insert(node, 2);
    Ok(())
}

fn validate_lane_role_model(
    lane_id: &str,
    role_name: &str,
    maybe_model: Option<String>,
    models_by_id: &BTreeMap<&str, &BenchmarkModelSpec>,
) -> Result<Option<String>, ModelCatalogError> {
    let Some(model_id) = maybe_model else {
        return Ok(None);
    };
    if !models_by_id.contains_key(model_id.as_str()) {
        return Err(ModelCatalogError::validation(
            format!("lanes.{lane_id}.role_models.{role_name}"),
            format!("references unknown model `{model_id}`"),
        ));
    }
    Ok(Some(model_id))
}

fn validate_lane_role_effect(
    lane_id: &str,
    role_name: &str,
    maybe_effect: Option<String>,
    target_model: &BenchmarkModelSpec,
) -> Result<Option<String>, ModelCatalogError> {
    let Some(effect) = maybe_effect else {
        return Ok(None);
    };
    if !target_model
        .effects
        .iter()
        .any(|candidate| candidate == &effect)
    {
        return Err(ModelCatalogError::validation(
            format!("lanes.{lane_id}.role_effects.{role_name}"),
            format!(
                "effect `{effect}` is not declared on lane model `{}`",
                target_model.id
            ),
        ));
    }
    Ok(Some(effect))
}

fn validate_failover_policy_defaults(
    raw_default_cooldown: Option<u64>,
    raw_max_cooldown: Option<u64>,
    raw_max_switches: Option<u32>,
) -> Result<(u64, u64, u32), ModelCatalogError> {
    let default_switch_cooldown_seconds = match raw_default_cooldown {
        Some(secs) => validate_cooldown_seconds("default_switch_cooldown_seconds", secs)?,
        None => DEFAULT_SWITCH_COOLDOWN_SECONDS,
    };
    let max_switch_cooldown_seconds = match raw_max_cooldown {
        Some(secs) => validate_cooldown_seconds("max_switch_cooldown_seconds", secs)?,
        None => DEFAULT_MAX_SWITCH_COOLDOWN_SECONDS.max(default_switch_cooldown_seconds),
    };
    if max_switch_cooldown_seconds < default_switch_cooldown_seconds {
        return Err(ModelCatalogError::validation(
            "max_switch_cooldown_seconds",
            "must be >= default_switch_cooldown_seconds",
        ));
    }
    let max_auto_switches_per_turn = raw_max_switches.unwrap_or(DEFAULT_MAX_AUTO_SWITCHES_PER_TURN);
    if !(1..=MAX_ALLOWED_AUTO_SWITCHES_PER_TURN).contains(&max_auto_switches_per_turn) {
        return Err(ModelCatalogError::validation(
            "max_auto_switches_per_turn",
            format!("must be within 1..={MAX_ALLOWED_AUTO_SWITCHES_PER_TURN}"),
        ));
    }
    Ok((
        default_switch_cooldown_seconds,
        max_switch_cooldown_seconds,
        max_auto_switches_per_turn,
    ))
}

fn validate_task_lanes(
    raw_lanes: BTreeMap<String, RawTaskLaneSpec>,
    models_by_id: &BTreeMap<&str, &BenchmarkModelSpec>,
) -> Result<BTreeMap<String, TaskLaneRoutingSpec>, ModelCatalogError> {
    let mut validated = BTreeMap::new();
    for (lane_id, raw_lane) in raw_lanes {
        let spec = validate_single_task_lane(lane_id, raw_lane, models_by_id)?;
        validated.insert(spec.lane_id.clone(), spec);
    }
    Ok(validated)
}

fn validate_single_task_lane(
    lane_id: String,
    raw_lane: RawTaskLaneSpec,
    models_by_id: &BTreeMap<&str, &BenchmarkModelSpec>,
) -> Result<TaskLaneRoutingSpec, ModelCatalogError> {
    if !is_valid_effect_key(&lane_id) {
        return Err(ModelCatalogError::validation(
            format!("lanes.{lane_id}"),
            "lane key must match ^[a-z][a-z0-9_]{0,31}$",
        ));
    }
    let title = validate_non_empty_text(&format!("lanes.{lane_id}.title"), &raw_lane.title)?;
    let Some(&default_spec) = models_by_id.get(raw_lane.default_model_id.as_str()) else {
        return Err(ModelCatalogError::validation(
            format!("lanes.{lane_id}.default_model_id"),
            format!("references unknown model `{}`", raw_lane.default_model_id),
        ));
    };
    if !default_spec
        .effects
        .iter()
        .any(|candidate| candidate == &raw_lane.default_effect)
    {
        return Err(ModelCatalogError::validation(
            format!("lanes.{lane_id}.default_effect"),
            format!(
                "effect `{}` is not declared on model `{}`",
                raw_lane.default_effect, default_spec.id
            ),
        ));
    }

    let role_models = validate_lane_role_models(&lane_id, raw_lane.role_models, models_by_id)?;
    let role_effects = validate_lane_role_effects(
        &lane_id,
        raw_lane.role_effects,
        &role_models,
        default_spec,
        models_by_id,
    )?;
    validate_lane_fallback_chain(
        &lane_id,
        &raw_lane.default_model_id,
        &raw_lane.fallback_chain,
        models_by_id,
    )?;

    let min_switch_cooldown_seconds = raw_lane
        .min_switch_cooldown_seconds
        .map(|secs| {
            validate_cooldown_seconds(
                &format!("lanes.{lane_id}.min_switch_cooldown_seconds"),
                secs,
            )
        })
        .transpose()?;

    Ok(TaskLaneRoutingSpec {
        lane_id,
        title,
        default_model_id: raw_lane.default_model_id,
        default_effect: raw_lane.default_effect,
        role_models,
        role_effects,
        fallback_chain: raw_lane.fallback_chain,
        min_switch_cooldown_seconds,
    })
}

fn validate_lane_role_models(
    lane_id: &str,
    raw: RawTaskLaneRoleOverrides,
    models_by_id: &BTreeMap<&str, &BenchmarkModelSpec>,
) -> Result<TaskLaneRoleOverrides, ModelCatalogError> {
    Ok(TaskLaneRoleOverrides {
        coordinator: validate_lane_role_model(
            lane_id,
            "coordinator",
            raw.coordinator,
            models_by_id,
        )?,
        leader_candidate: validate_lane_role_model(
            lane_id,
            "leader_candidate",
            raw.leader_candidate,
            models_by_id,
        )?,
        worker: validate_lane_role_model(lane_id, "worker", raw.worker, models_by_id)?,
        verifier: validate_lane_role_model(lane_id, "verifier", raw.verifier, models_by_id)?,
        researcher: validate_lane_role_model(lane_id, "researcher", raw.researcher, models_by_id)?,
        reviewer: validate_lane_role_model(lane_id, "reviewer", raw.reviewer, models_by_id)?,
        synthesizer: validate_lane_role_model(
            lane_id,
            "synthesizer",
            raw.synthesizer,
            models_by_id,
        )?,
    })
}

fn validate_lane_role_effects(
    lane_id: &str,
    raw: RawTaskLaneRoleOverrides,
    role_models: &TaskLaneRoleOverrides,
    default_spec: &BenchmarkModelSpec,
    models_by_id: &BTreeMap<&str, &BenchmarkModelSpec>,
) -> Result<TaskLaneRoleOverrides, ModelCatalogError> {
    let target = |role_model: Option<&str>| -> &BenchmarkModelSpec {
        role_model
            .and_then(|id| models_by_id.get(id).copied())
            .unwrap_or(default_spec)
    };
    Ok(TaskLaneRoleOverrides {
        coordinator: validate_lane_role_effect(
            lane_id,
            "coordinator",
            raw.coordinator,
            target(role_models.coordinator.as_deref()),
        )?,
        leader_candidate: validate_lane_role_effect(
            lane_id,
            "leader_candidate",
            raw.leader_candidate,
            target(role_models.leader_candidate.as_deref()),
        )?,
        worker: validate_lane_role_effect(
            lane_id,
            "worker",
            raw.worker,
            target(role_models.worker.as_deref()),
        )?,
        verifier: validate_lane_role_effect(
            lane_id,
            "verifier",
            raw.verifier,
            target(role_models.verifier.as_deref()),
        )?,
        researcher: validate_lane_role_effect(
            lane_id,
            "researcher",
            raw.researcher,
            target(role_models.researcher.as_deref()),
        )?,
        reviewer: validate_lane_role_effect(
            lane_id,
            "reviewer",
            raw.reviewer,
            target(role_models.reviewer.as_deref()),
        )?,
        synthesizer: validate_lane_role_effect(
            lane_id,
            "synthesizer",
            raw.synthesizer,
            target(role_models.synthesizer.as_deref()),
        )?,
    })
}

fn validate_lane_fallback_chain(
    lane_id: &str,
    default_model_id: &str,
    fallback_chain: &[String],
    models_by_id: &BTreeMap<&str, &BenchmarkModelSpec>,
) -> Result<(), ModelCatalogError> {
    let mut seen_fallbacks = BTreeSet::new();
    for (idx, fallback_id) in fallback_chain.iter().enumerate() {
        let field = format!("lanes.{lane_id}.fallback_chain[{idx}]");
        if !models_by_id.contains_key(fallback_id.as_str()) {
            return Err(ModelCatalogError::validation(
                field,
                format!("references unknown fallback model `{fallback_id}`"),
            ));
        }
        if fallback_id.eq_ignore_ascii_case(default_model_id) {
            return Err(ModelCatalogError::validation(
                field,
                format!(
                    "lane `{lane_id}` fallback_chain cannot include its own default_model_id `{default_model_id}`"
                ),
            ));
        }
        if !seen_fallbacks.insert(fallback_id.to_ascii_lowercase()) {
            return Err(ModelCatalogError::validation(
                field,
                format!("duplicate fallback model `{fallback_id}`"),
            ));
        }
    }
    Ok(())
}
