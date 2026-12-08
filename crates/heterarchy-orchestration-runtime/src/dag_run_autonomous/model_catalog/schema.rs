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

/// Role-affinity axis used for specialist model scoring.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum ModelAffinityRole {
    Coordinator,
    LeaderCandidate,
    Worker,
    Verifier,
}

/// Role accepted during autonomous specialist recruitment.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum RecruitedMemberRole {
    Worker,
    Helper,
    Verifier,
}

impl RecruitedMemberRole {
    #[must_use]
    pub const fn to_dag_run_role(self) -> heterarchy_orchestration_operations::DagRunRoleKind {
        match self {
            Self::Worker => heterarchy_orchestration_operations::DagRunRoleKind::Worker,
            Self::Helper => heterarchy_orchestration_operations::DagRunRoleKind::Helper,
            Self::Verifier => heterarchy_orchestration_operations::DagRunRoleKind::Verifier,
        }
    }

    #[must_use]
    pub const fn affinity_role(self) -> ModelAffinityRole {
        match self {
            Self::Verifier => ModelAffinityRole::Verifier,
            Self::Worker | Self::Helper => ModelAffinityRole::Worker,
        }
    }

    #[must_use]
    pub const fn default_prefix(self) -> &'static str {
        match self {
            Self::Verifier => "verifier",
            Self::Helper => "helper",
            Self::Worker => "worker",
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
}

impl ModelRoleAffinity {
    #[must_use]
    pub const fn score(self, role: ModelAffinityRole) -> u8 {
        match role {
            ModelAffinityRole::Coordinator => self.coordinator,
            ModelAffinityRole::LeaderCandidate => self.leader_candidate,
            ModelAffinityRole::Worker => self.worker,
            ModelAffinityRole::Verifier => self.verifier,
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
}

impl ModelRecommendedEffects {
    #[must_use]
    pub fn for_role(&self, role: ModelAffinityRole) -> &str {
        match role {
            ModelAffinityRole::Coordinator => &self.coordinator,
            ModelAffinityRole::LeaderCandidate => &self.leader_candidate,
            ModelAffinityRole::Worker => &self.worker,
            ModelAffinityRole::Verifier => &self.verifier,
        }
    }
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
}

#[derive(Debug, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawModelRecommendedEffects {
    coordinator: String,
    leader_candidate: String,
    worker: String,
    verifier: String,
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
    effects: BTreeMap<String, RawEffectSpec>,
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

fn validate_model_effects_and_affinity(
    field_prefix: &str,
    effects: &[String],
    default_effect: &str,
    recommended_effects: &RawModelRecommendedEffects,
    role_affinity: &RawModelRoleAffinity,
    effect_titles: &BTreeMap<String, String>,
) -> Result<(), ModelCatalogError> {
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
    for (role_name, rec_effect) in [
        ("coordinator", recommended_effects.coordinator.as_str()),
        (
            "leader_candidate",
            recommended_effects.leader_candidate.as_str(),
        ),
        ("worker", recommended_effects.worker.as_str()),
        ("verifier", recommended_effects.verifier.as_str()),
    ] {
        if !seen_effects.contains(rec_effect) {
            return Err(ModelCatalogError::validation(
                format!("{field_prefix}.recommended_effects.{role_name}"),
                "must belong to the model's declared effects",
            ));
        }
    }
    for (role_name, score) in [
        ("coordinator", role_affinity.coordinator),
        ("leader_candidate", role_affinity.leader_candidate),
        ("worker", role_affinity.worker),
        ("verifier", role_affinity.verifier),
    ] {
        if score > 100 {
            return Err(ModelCatalogError::validation(
                format!("{field_prefix}.role_affinity.{role_name}"),
                "must be <= 100",
            ));
        }
    }
    Ok(())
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
    validate_model_effects_and_affinity(
        &field_prefix,
        &raw.effects,
        &raw.default_effect,
        &raw.recommended_effects,
        &raw.role_affinity,
        effect_titles,
    )?;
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
        role_affinity: ModelRoleAffinity {
            coordinator: raw.role_affinity.coordinator,
            leader_candidate: raw.role_affinity.leader_candidate,
            worker: raw.role_affinity.worker,
            verifier: raw.role_affinity.verifier,
        },
        recommended_effects: ModelRecommendedEffects {
            coordinator: raw.recommended_effects.coordinator,
            leader_candidate: raw.recommended_effects.leader_candidate,
            worker: raw.recommended_effects.worker,
            verifier: raw.recommended_effects.verifier,
        },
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
        models,
    })
}
