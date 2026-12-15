//! Runtime hot-reloadable benchmark model catalog, retired model migration,
//! CLI availability probing, role-affinity specialist selection, monoculture
//! breaking, and `AgentProfile` resolution/auto-creation for native Autonomous
//! DAG runs.

pub mod schema;
pub mod store;

#[cfg(test)]
mod tests;

use std::collections::{BTreeMap, BTreeSet};
use std::env;
use std::fs;
use std::os::unix::fs::PermissionsExt as _;
use std::path::{Path, PathBuf};

use heterarchy_orchestration_operations::DagRunRoleKind;
use heterarchy_orchestration_sessions::{
    AgentProfileId, CliEngine, ExecutionPreference, is_retired_model_id,
};
use uuid::Uuid;

use crate::execution_supervisor::{
    CliExecutableResolver, FORBIDDEN_SSD_BUILD_PREFIX, is_path_under_excluded_root,
};
use crate::{AgentProfileCreateCommand, AgentProfileSummary, OrchestrationRuntime, RuntimeError};

use super::event_and_assessment::clamp_utf8_text;

pub use schema::{
    BenchmarkModelSpec, DEFAULT_MAX_AUTO_SWITCHES_PER_TURN, DEFAULT_MAX_SWITCH_COOLDOWN_SECONDS,
    DEFAULT_SWITCH_COOLDOWN_SECONDS, DiscussionSeatDefaults, MAX_ALLOWED_AUTO_SWITCHES_PER_TURN,
    MAX_ALLOWED_SWITCH_COOLDOWN_SECONDS, MODEL_CATALOG_SCHEMA_VERSION, ModelAffinityRole,
    ModelCatalog, ModelCatalogError, ModelRecommendedEffects, ModelRoleAffinity,
    RecruitedMemberRole, SUPPORTED_RUNNER_EFFORTS, TaskLaneKind, TaskLaneRoleOverrides,
    TaskLaneRoutingSpec, parse_and_validate_model_catalog,
};
pub use store::{
    BUNDLED_MODEL_CATALOG_TOML, CatalogSource, DEFAULT_RELATIVE_MODEL_CATALOG_PATH, FileKey,
    MAX_MODEL_CATALOG_BYTES, MAX_MODEL_CATALOG_HTTP_ERROR_BYTES, MODEL_CATALOG_PATH_ENV,
    ModelCatalogRefreshFailure, ModelCatalogStore, active_model_catalog,
    init_process_model_catalog, process_model_catalog_is_file_backed,
    refresh_model_catalog_blocking, resolve_catalog_source,
};

use schema::BAKED_EFFORT_SUFFIXES;

/// The CLI engine a provider name (`codex`, `agy`, `claude`) names.
#[must_use]
pub fn parse_cli_engine(provider: &str) -> Option<CliEngine> {
    match provider {
        "codex" => Some(CliEngine::Codex),
        "agy" => Some(CliEngine::Agy),
        "claude" => Some(CliEngine::Claude),
        _ => None,
    }
}

/// Name-based compatibility of a model with a provider, for models the
/// catalog does not list.
#[must_use]
pub fn is_provider_model_compatible_fallback(provider: &str, model: &str) -> bool {
    let lower = model.to_ascii_lowercase();
    match provider {
        "codex" => {
            !lower.starts_with("claude-")
                && !lower.starts_with("gemini-")
                && !lower.starts_with("agy/")
        }
        "agy" => {
            lower.starts_with("claude-")
                || lower.starts_with("gemini-")
                || lower.starts_with("agy/claude-")
                || lower.starts_with("agy/gemini-")
        }
        "claude" => lower.starts_with("claude-"),
        _ => false,
    }
}

/// Whether `provider` can run `model`: the catalog decides for a listed
/// model, the name-based fallback otherwise.
#[must_use]
pub fn is_provider_model_compatible_in(
    model_catalog: &ModelCatalog,
    provider: &str,
    model: &str,
) -> bool {
    let Some(engine) = parse_cli_engine(provider) else {
        return false;
    };
    let trimmed = model.trim();
    if model_catalog
        .models
        .iter()
        .any(|spec| spec.id.eq_ignore_ascii_case(trimmed) && spec.provider == engine)
    {
        return true;
    }
    if model_catalog
        .models
        .iter()
        .any(|spec| spec.id.eq_ignore_ascii_case(trimmed))
        && !matches!(engine, CliEngine::Agy)
    {
        return false;
    }
    is_provider_model_compatible_fallback(provider, trimmed)
}

/// Lookup the catalog's default benchmark model inside `catalog`.
#[must_use]
pub fn default_benchmark_model_in(catalog: &ModelCatalog) -> Option<&BenchmarkModelSpec> {
    catalog
        .models
        .iter()
        .find(|model| model.id == catalog.default_model_id)
        .or_else(|| catalog.models.first())
}

/// Lookup the default benchmark model from the currently active catalog snapshot.
#[must_use]
pub fn default_benchmark_model() -> Option<BenchmarkModelSpec> {
    let catalog = active_model_catalog();
    default_benchmark_model_in(&catalog).cloned()
}

/// Returns `true` for retired model identifiers (`gpt-5*`, `gpt-6-sol*` excluding `gpt-6.1/6.2`,
/// and `gemini-3.8-flash*` / `gemini-3-8-flash*`).
#[must_use]
pub fn is_retired_benchmark_model_id(raw_id: &str) -> bool {
    is_retired_model_id(raw_id)
}

fn strip_ascii_prefix_ignore_case<'a>(input: &'a str, prefix: &str) -> Option<&'a str> {
    if input.len() >= prefix.len() && input[..prefix.len()].eq_ignore_ascii_case(prefix) {
        Some(&input[prefix.len()..])
    } else {
        None
    }
}

/// Normalize legacy persisted AGY / Claude model IDs to their canonical base `models.toml` IDs
/// using `catalog`'s derived `canonical_multi_effect_base_ids`.
#[must_use]
pub fn canonicalize_benchmark_model_id_in(
    catalog: &ModelCatalog,
    raw_id: &str,
    provider_hint: Option<CliEngine>,
) -> String {
    let trimmed = raw_id.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let without_claude_prefix =
        strip_ascii_prefix_ignore_case(trimmed, "claude/").unwrap_or(trimmed);
    let lower = without_claude_prefix.to_ascii_lowercase();

    let mut canonical = match lower.as_str() {
        "claude-opus-5-5-low" | "claude-opus-5-5-medium" | "claude-opus-5-5-high" => {
            "claude-opus-5-5".to_owned()
        }
        "claude-sonnet-5-5-low" | "claude-sonnet-5-5-medium" | "claude-sonnet-5-5-high" => {
            "claude-sonnet-5-5".to_owned()
        }
        _ => {
            let mut stripped_base: Option<&str> = None;
            for suffix in BAKED_EFFORT_SUFFIXES {
                if let Some(stem) = lower.strip_suffix(suffix)
                    && catalog.canonical_multi_effect_base_ids.contains(stem)
                {
                    stripped_base = Some(stem);
                    break;
                }
            }
            if let Some(stem) = stripped_base {
                stem.to_owned()
            } else if catalog
                .canonical_multi_effect_base_ids
                .contains(lower.as_str())
            {
                lower
            } else {
                without_claude_prefix.to_owned()
            }
        }
    };

    if provider_hint == Some(CliEngine::Agy) {
        match canonical.to_ascii_lowercase().as_str() {
            "claude-opus-5-5" => "agy/claude-opus-5-5".clone_into(&mut canonical),
            "claude-sonnet-5-5" => "agy/claude-sonnet-5-5".clone_into(&mut canonical),
            _ => {}
        }
    }
    canonical
}

/// Normalize legacy persisted AGY / Claude model IDs against the active catalog snapshot.
#[must_use]
pub fn canonicalize_benchmark_model_id(raw_id: &str, provider_hint: Option<CliEngine>) -> String {
    let catalog = active_model_catalog();
    canonicalize_benchmark_model_id_in(&catalog, raw_id, provider_hint)
}

fn matches_token_prefix(lower: &str, prefix: &str) -> bool {
    if lower == prefix {
        return true;
    }
    if let Some(rest) = lower.strip_prefix(prefix) {
        rest.starts_with('-') || rest.starts_with(' ') || rest.starts_with(':')
    } else {
        false
    }
}

/// Migrate retired model identifiers to their active benchmark catalog successors using `catalog`:
/// - `gpt-5.6-sol*` / `gpt-6-sol*` -> `gpt-6.1-sol`
/// - `gpt-5.6-terra*` -> `gpt-6.1-terra`
/// - `gemini-3.8-flash*` / `gemini-3-8-flash*` -> `gemini-4-argon`
#[must_use]
pub fn migrate_retired_benchmark_model_id_in(
    catalog: &ModelCatalog,
    raw_id: &str,
    provider_hint: Option<CliEngine>,
) -> String {
    let trimmed = raw_id.trim();
    if trimmed.is_empty() {
        return String::new();
    }
    let normalized = trimmed
        .to_ascii_lowercase()
        .split_whitespace()
        .collect::<Vec<_>>()
        .join("-");
    if matches_token_prefix(&normalized, "gpt-5.6-sol")
        || matches_token_prefix(&normalized, "gpt-6-sol")
    {
        return "gpt-6.1-sol".to_owned();
    }
    if matches_token_prefix(&normalized, "gpt-5.6-terra") {
        return "gpt-6.1-terra".to_owned();
    }
    if matches_token_prefix(&normalized, "gemini-3.8-flash")
        || matches_token_prefix(&normalized, "gemini-3-8-flash")
    {
        return "gemini-4-argon".to_owned();
    }
    canonicalize_benchmark_model_id_in(catalog, trimmed, provider_hint)
}

/// Migrate retired model identifiers against the active catalog snapshot.
#[must_use]
pub fn migrate_retired_benchmark_model_id(
    raw_id: &str,
    provider_hint: Option<CliEngine>,
) -> String {
    let catalog = active_model_catalog();
    migrate_retired_benchmark_model_id_in(&catalog, raw_id, provider_hint)
}

/// Lookup one benchmark model spec in `catalog` by canonical ID or display name.
#[must_use]
pub fn find_benchmark_model_in<'a>(
    catalog: &'a ModelCatalog,
    raw_id: &str,
    provider_hint: Option<CliEngine>,
) -> Option<&'a BenchmarkModelSpec> {
    let canonical = canonicalize_benchmark_model_id_in(catalog, raw_id, provider_hint);
    let trimmed = raw_id.trim();
    if let Some(provider) = provider_hint
        && let Some(found) = catalog.models.iter().find(|entry| {
            entry.provider == provider
                && (entry.id.eq_ignore_ascii_case(&canonical)
                    || entry.display_name.eq_ignore_ascii_case(trimmed))
        })
    {
        return Some(found);
    }
    catalog.models.iter().find(|entry| {
        entry.id.eq_ignore_ascii_case(&canonical)
            || entry.display_name.eq_ignore_ascii_case(trimmed)
    })
}

/// Lookup one benchmark model spec from the active catalog snapshot by canonical ID or display name.
#[must_use]
pub fn find_benchmark_model(
    raw_id: &str,
    provider_hint: Option<CliEngine>,
) -> Option<BenchmarkModelSpec> {
    let catalog = active_model_catalog();
    find_benchmark_model_in(&catalog, raw_id, provider_hint).cloned()
}

/// Returns `true` when `model_id` is excluded by `excluded_models` under `catalog`.
#[must_use]
pub fn is_excluded_benchmark_model_id_in<S: AsRef<str>>(
    catalog: &ModelCatalog,
    model_id: &str,
    excluded_models: &[S],
) -> bool {
    if excluded_models.is_empty() {
        return false;
    }
    let candidate = canonicalize_benchmark_model_id_in(catalog, model_id, None)
        .trim()
        .to_ascii_lowercase();
    if candidate.is_empty() {
        return true;
    }
    let candidate_without_provider = candidate
        .strip_prefix("agy/")
        .or_else(|| candidate.strip_prefix("claude/"))
        .unwrap_or(&candidate);

    excluded_models.iter().any(|raw| {
        let excluded = canonicalize_benchmark_model_id_in(catalog, raw.as_ref(), None)
            .trim()
            .to_ascii_lowercase();
        if excluded.is_empty() {
            return false;
        }
        if excluded == "*" {
            return true;
        }
        let is_family_token = matches!(excluded.as_str(), "gpt" | "gemini" | "claude");
        candidate == excluded
            || candidate
                .strip_prefix(&excluded)
                .is_some_and(|rest| rest.starts_with(['-', ':', '.']))
            || (is_family_token
                && candidate_without_provider
                    .strip_prefix(&excluded)
                    .is_some_and(|rest| rest.starts_with('-')))
    })
}

/// Returns `true` when `model_id` is excluded by `excluded_models` under the active catalog.
#[must_use]
pub fn is_excluded_benchmark_model_id<S: AsRef<str>>(
    model_id: &str,
    excluded_models: &[S],
) -> bool {
    let catalog = active_model_catalog();
    is_excluded_benchmark_model_id_in(&catalog, model_id, excluded_models)
}

fn is_executable_file(path: &Path) -> bool {
    fs::metadata(path).is_ok_and(|meta| meta.is_file() && (meta.permissions().mode() & 0o111) != 0)
}

fn is_forbidden_binary_path(path: &Path, excluded_build_root: Option<&Path>) -> bool {
    let lower = path.to_string_lossy().to_ascii_lowercase();
    let forbidden = FORBIDDEN_SSD_BUILD_PREFIX.to_ascii_lowercase();
    lower == forbidden
        || lower.starts_with(&format!("{forbidden}/"))
        || is_path_under_excluded_root(path, excluded_build_root)
}

fn binary_is_resolvable(binary: &Path, excluded_build_root: Option<&Path>) -> bool {
    if binary.as_os_str().is_empty() {
        return false;
    }
    if binary.is_absolute() {
        return !is_forbidden_binary_path(binary, excluded_build_root)
            && is_executable_file(binary);
    }
    let Some(path_var) = env::var_os("PATH") else {
        return false;
    };
    for dir in env::split_paths(&path_var) {
        if dir.as_os_str().is_empty() {
            continue;
        }
        let candidate: PathBuf = dir.join(binary);
        if !is_forbidden_binary_path(&candidate, excluded_build_root)
            && is_executable_file(&candidate)
        {
            return true;
        }
    }
    false
}

/// Probe which CLI engines (`codex`, `agy`, `claude`) are enabled and have usable executables
/// configured on `resolver`. Disabled engines are always excluded, even when a `command_override`
/// is configured (e.g. deterministic mock scripts in tests).
#[must_use]
pub fn detect_available_cli_providers(resolver: &CliExecutableResolver) -> BTreeSet<CliEngine> {
    let mut available = BTreeSet::new();
    if resolver.command_override().is_some() {
        for engine in [CliEngine::Codex, CliEngine::Agy, CliEngine::Claude] {
            if resolver.is_engine_enabled(engine) {
                available.insert(engine);
            }
        }
        return available;
    }
    let excluded = resolver.excluded_build_root();
    if resolver.is_engine_enabled(CliEngine::Codex)
        && binary_is_resolvable(resolver.codex_binary(), excluded)
    {
        available.insert(CliEngine::Codex);
    }
    if resolver.is_engine_enabled(CliEngine::Agy)
        && binary_is_resolvable(resolver.agy_binary(), excluded)
    {
        available.insert(CliEngine::Agy);
    }
    if resolver.is_engine_enabled(CliEngine::Claude)
        && binary_is_resolvable(resolver.claude_binary(), excluded)
    {
        available.insert(CliEngine::Claude);
    }
    available
}

/// Return all active catalog model identifiers belonging to any CLI engine currently disabled on
/// `resolver`, so autonomous/manual launch and resume flows automatically exclude them.
#[must_use]
pub fn disabled_cli_provider_model_ids(
    catalog: &ModelCatalog,
    resolver: &CliExecutableResolver,
) -> Vec<String> {
    catalog
        .models
        .iter()
        .filter(|model| !resolver.is_engine_enabled(model.provider))
        .map(|model| model.id.clone())
        .collect()
}

/// Returns `true` when `provider` is permitted by `available_providers` (empty set = unrestricted).
#[must_use]
pub fn is_provider_usable(provider: CliEngine, available_providers: &BTreeSet<CliEngine>) -> bool {
    available_providers.is_empty() || available_providers.contains(&provider)
}

fn build_candidate_model_pool<'a, S: AsRef<str>>(
    catalog: &'a ModelCatalog,
    excluded_models: &[S],
    available_providers: &BTreeSet<CliEngine>,
) -> Vec<&'a BenchmarkModelSpec> {
    let non_excluded: Vec<&'a BenchmarkModelSpec> = catalog
        .models
        .iter()
        .filter(|model| !is_excluded_benchmark_model_id_in(catalog, &model.id, excluded_models))
        .collect();
    let usable: Vec<&'a BenchmarkModelSpec> = non_excluded
        .iter()
        .copied()
        .filter(|model| is_provider_usable(model.provider, available_providers))
        .collect();
    if usable.is_empty() {
        non_excluded
    } else {
        usable
    }
}

fn select_diverse_verifier<'a>(
    ranked: &[&'a BenchmarkModelSpec],
    best: &'a BenchmarkModelSpec,
    affinity_role: ModelAffinityRole,
    used_model_ids: &BTreeSet<String>,
    used_providers: &BTreeSet<CliEngine>,
) -> &'a BenchmarkModelSpec {
    let best_score = best.role_affinity.score(affinity_role);
    let cross_floor = best_score.saturating_sub(14).max(82);
    if let Some(&cross_provider) = ranked.iter().find(|model| {
        model.role_affinity.score(affinity_role) >= cross_floor
            && !used_providers.contains(&model.provider)
            && !used_model_ids.contains(model.id.as_str())
    }) {
        return cross_provider;
    }
    let alt_floor = best_score.saturating_sub(16).max(80);
    ranked
        .iter()
        .copied()
        .find(|model| {
            model.role_affinity.score(affinity_role) >= alt_floor
                && !used_model_ids.contains(model.id.as_str())
        })
        .unwrap_or(best)
}

fn select_diverse_worker<'a>(
    ranked: &[&'a BenchmarkModelSpec],
    best: &'a BenchmarkModelSpec,
    affinity_role: ModelAffinityRole,
    role_ordinal: usize,
    used_model_ids: &BTreeSet<String>,
) -> &'a BenchmarkModelSpec {
    let best_score = best.role_affinity.score(affinity_role);
    let floor = best_score.saturating_sub(14).max(82);
    let specialist_pool: Vec<&'a BenchmarkModelSpec> = ranked
        .iter()
        .copied()
        .filter(|model| model.role_affinity.score(affinity_role) >= floor)
        .collect();
    if specialist_pool.len() <= 1 {
        return best;
    }
    if let Some(&unused) = specialist_pool
        .iter()
        .find(|model| !used_model_ids.contains(model.id.as_str()))
    {
        return unused;
    }
    let idx = role_ordinal.saturating_sub(1) % specialist_pool.len();
    specialist_pool.get(idx).copied().unwrap_or(best)
}

/// Select a diverse specialist from `ranked` models for `affinity_role`.
#[must_use]
pub fn select_diverse_role_specialist<'a>(
    ranked: &[&'a BenchmarkModelSpec],
    affinity_role: ModelAffinityRole,
    role_ordinal: usize,
    used_model_ids: &BTreeSet<String>,
    used_providers: &BTreeSet<CliEngine>,
) -> Option<&'a BenchmarkModelSpec> {
    let best = *ranked.first()?;
    Some(match affinity_role {
        ModelAffinityRole::Verifier | ModelAffinityRole::Reviewer => {
            select_diverse_verifier(ranked, best, affinity_role, used_model_ids, used_providers)
        }
        ModelAffinityRole::Coordinator
        | ModelAffinityRole::LeaderCandidate
        | ModelAffinityRole::Worker
        | ModelAffinityRole::Researcher
        | ModelAffinityRole::Synthesizer => {
            select_diverse_worker(ranked, best, affinity_role, role_ordinal, used_model_ids)
        }
    })
}

/// Resolve the recommended `(provider, model_id, effect)` for `(lane, role)` from `catalog`,
/// respecting `excluded_models`, `available_providers`, lane `role_models`/`role_effects`,
/// lane `fallback_chain`, model `fallback_chain`, and deterministic affinity fallback.
#[must_use]
pub fn resolve_task_lane_model_in<S: AsRef<str>>(
    catalog: &ModelCatalog,
    lane: TaskLaneKind,
    role: ModelAffinityRole,
    excluded_models: &[S],
    available_providers: &BTreeSet<CliEngine>,
) -> Option<ResolvedRecruitedModel> {
    let lane_spec = catalog.lane(lane)?;
    let preferred_model_id = lane_spec
        .role_models
        .for_role(role)
        .unwrap_or(lane_spec.default_model_id.as_str());
    let preferred_effect = lane_spec
        .role_effects
        .for_role(role)
        .unwrap_or(lane_spec.default_effect.as_str());

    let mut ordered_candidates: Vec<(&str, Option<&str>)> = Vec::new();
    ordered_candidates.push((preferred_model_id, Some(preferred_effect)));
    if preferred_model_id != lane_spec.default_model_id {
        ordered_candidates.push((
            lane_spec.default_model_id.as_str(),
            Some(lane_spec.default_effect.as_str()),
        ));
    }
    for fallback_id in &lane_spec.fallback_chain {
        ordered_candidates.push((fallback_id.as_str(), None));
    }
    if let Some(primary) = find_benchmark_model_in(catalog, preferred_model_id, None) {
        for fallback_id in &primary.fallback_chain {
            ordered_candidates.push((fallback_id.as_str(), None));
        }
    }

    let mut visited = BTreeSet::new();
    for (candidate_id, explicit_effect) in ordered_candidates {
        if !visited.insert(candidate_id.to_ascii_lowercase()) {
            continue;
        }
        let Some(spec) = find_benchmark_model_in(catalog, candidate_id, None) else {
            continue;
        };
        if is_retired_benchmark_model_id(&spec.id)
            || is_excluded_benchmark_model_id_in(catalog, &spec.id, excluded_models)
            || !is_provider_usable(spec.provider, available_providers)
        {
            continue;
        }
        let desired_effect =
            explicit_effect.unwrap_or_else(|| spec.recommended_effects.for_role(role));
        return Some(ResolvedRecruitedModel {
            provider: spec.provider,
            model_id: spec.id.clone(),
            effect: spec.clamp_effect(desired_effect).to_owned(),
        });
    }

    let mut ranked = build_candidate_model_pool(catalog, excluded_models, available_providers);
    ranked.sort_by(|left, right| {
        right
            .role_affinity
            .score(role)
            .cmp(&left.role_affinity.score(role))
    });
    let chosen = *ranked.first()?;
    let desired = chosen.recommended_effects.for_role(role);
    Some(ResolvedRecruitedModel {
        provider: chosen.provider,
        model_id: chosen.id.clone(),
        effect: chosen.clamp_effect(desired).to_owned(),
    })
}

/// Resolve the recommended `(provider, model_id, effect)` for `(lane, role)` against the active
/// runtime model catalog snapshot.
#[must_use]
pub fn resolve_task_lane_model<S: AsRef<str>>(
    lane: TaskLaneKind,
    role: ModelAffinityRole,
    excluded_models: &[S],
    available_providers: &BTreeSet<CliEngine>,
) -> Option<ResolvedRecruitedModel> {
    let catalog = active_model_catalog();
    resolve_task_lane_model_in(&catalog, lane, role, excluded_models, available_providers)
}

/// Collect ordered, deduplicated fallback candidate specs reachable from `current_model_id`
/// (and optional `task_lane`) in `catalog` using breadth-first traversal over acyclic chains.
#[must_use]
pub fn collect_fallback_chain_specs_in<'a>(
    catalog: &'a ModelCatalog,
    current_model_id: &str,
    task_lane: Option<TaskLaneKind>,
) -> Vec<&'a BenchmarkModelSpec> {
    let canonical_current = canonicalize_benchmark_model_id_in(catalog, current_model_id, None);
    let mut visited = BTreeSet::new();
    visited.insert(canonical_current.to_ascii_lowercase());

    let mut queue = std::collections::VecDeque::new();
    if let Some(current_spec) = find_benchmark_model_in(catalog, &canonical_current, None) {
        for next_id in &current_spec.fallback_chain {
            queue.push_back(next_id.as_str());
        }
    }
    if let Some(lane) = task_lane
        && let Some(lane_spec) = catalog.lane(lane)
    {
        for next_id in &lane_spec.fallback_chain {
            queue.push_back(next_id.as_str());
        }
    }

    let mut ordered = Vec::new();
    while let Some(candidate_id) = queue.pop_front() {
        let Some(spec) = find_benchmark_model_in(catalog, candidate_id, None) else {
            continue;
        };
        if !visited.insert(spec.id.to_ascii_lowercase()) {
            continue;
        }
        ordered.push(spec);
        for transitive in &spec.fallback_chain {
            queue.push_back(transitive.as_str());
        }
    }
    ordered
}

/// Returns `true` when 2+ recruited specs all cloned the coordinator's model despite 2+
/// distinct non-excluded usable models being available in `catalog`.
#[must_use]
pub fn is_coordinator_model_monoculture_in<S: AsRef<str>, M: AsRef<str>>(
    catalog: &ModelCatalog,
    member_models: &[M],
    coordinator_model_id: &str,
    excluded_models: &[S],
    available_providers: &BTreeSet<CliEngine>,
) -> bool {
    if member_models.len() < 2 {
        return false;
    }
    let canonical_coordinator =
        migrate_retired_benchmark_model_id_in(catalog, coordinator_model_id, None);
    if canonical_coordinator.is_empty() {
        return false;
    }
    let all_cloned = member_models.iter().all(|raw| {
        migrate_retired_benchmark_model_id_in(catalog, raw.as_ref(), None)
            .eq_ignore_ascii_case(&canonical_coordinator)
    });
    if !all_cloned {
        return false;
    }
    let usable_allowed_count = catalog
        .models
        .iter()
        .filter(|model| {
            !is_excluded_benchmark_model_id_in(catalog, &model.id, excluded_models)
                && is_provider_usable(model.provider, available_providers)
        })
        .count();
    usable_allowed_count >= 2
}

/// Returns `true` when 2+ recruited specs all cloned the coordinator's model against the active
/// catalog snapshot.
#[must_use]
pub fn is_coordinator_model_monoculture<S: AsRef<str>, M: AsRef<str>>(
    member_models: &[M],
    coordinator_model_id: &str,
    excluded_models: &[S],
    available_providers: &BTreeSet<CliEngine>,
) -> bool {
    let catalog = active_model_catalog();
    is_coordinator_model_monoculture_in(
        &catalog,
        member_models,
        coordinator_model_id,
        excluded_models,
        available_providers,
    )
}

/// Returns `true` when the Coordinator's model already achieves the top affinity score for `role`
/// in `catalog`.
#[must_use]
pub fn is_coordinator_top_specialist_for_role_in<S: AsRef<str>>(
    catalog: &ModelCatalog,
    coordinator_model_id: &str,
    role: RecruitedMemberRole,
    excluded_models: &[S],
    available_providers: &BTreeSet<CliEngine>,
) -> bool {
    let canonical_coordinator =
        migrate_retired_benchmark_model_id_in(catalog, coordinator_model_id, None);
    let candidates = build_candidate_model_pool(catalog, excluded_models, available_providers);
    let affinity_role = role.affinity_role();
    let Some(coord_spec) = candidates
        .iter()
        .copied()
        .find(|model| model.id.eq_ignore_ascii_case(&canonical_coordinator))
    else {
        return false;
    };
    let top_score = candidates
        .iter()
        .map(|model| model.role_affinity.score(affinity_role))
        .max()
        .unwrap_or(0);
    coord_spec.role_affinity.score(affinity_role) >= top_score
}

/// Returns `true` when the Coordinator's model already achieves the top affinity score for `role`
/// in the active catalog snapshot.
#[must_use]
pub fn is_coordinator_top_specialist_for_role<S: AsRef<str>>(
    coordinator_model_id: &str,
    role: RecruitedMemberRole,
    excluded_models: &[S],
    available_providers: &BTreeSet<CliEngine>,
) -> bool {
    let catalog = active_model_catalog();
    is_coordinator_top_specialist_for_role_in(
        &catalog,
        coordinator_model_id,
        role,
        excluded_models,
        available_providers,
    )
}

/// Resolved `(provider, model_id, effect)` assignment for a DAG-run member.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedRecruitedModel {
    pub provider: CliEngine,
    pub model_id: String,
    pub effect: String,
}

/// Parameters for picking the best allowed model for a role.
pub struct PickBestAllowedModelParams<'a> {
    pub role: RecruitedMemberRole,
    pub role_ordinal: usize,
    pub used_model_ids: &'a BTreeSet<String>,
    pub used_providers: &'a BTreeSet<CliEngine>,
    pub excluded_models: &'a [String],
    pub available_providers: &'a BTreeSet<CliEngine>,
    pub coordinator_model_id: &'a str,
    pub coordinator_provider: CliEngine,
    pub coordinator_effect: &'a str,
}

/// Pick the best allowed specialist model for `params.role` from `catalog`.
#[must_use]
pub fn pick_best_allowed_model_for_role_in(
    catalog: &ModelCatalog,
    params: &PickBestAllowedModelParams<'_>,
) -> ResolvedRecruitedModel {
    let affinity_role = params.role.affinity_role();
    let mut ranked =
        build_candidate_model_pool(catalog, params.excluded_models, params.available_providers);
    ranked.sort_by(|left, right| {
        right
            .role_affinity
            .score(affinity_role)
            .cmp(&left.role_affinity.score(affinity_role))
    });
    if let Some(chosen) = select_diverse_role_specialist(
        &ranked,
        affinity_role,
        params.role_ordinal.max(1),
        params.used_model_ids,
        params.used_providers,
    ) {
        let preferred = chosen.recommended_effects.for_role(affinity_role);
        return ResolvedRecruitedModel {
            provider: chosen.provider,
            model_id: chosen.id.clone(),
            effect: chosen.clamp_effect(preferred).to_owned(),
        };
    }
    let canonical_coordinator = migrate_retired_benchmark_model_id_in(
        catalog,
        params.coordinator_model_id,
        Some(params.coordinator_provider),
    );
    if !canonical_coordinator.is_empty()
        && !is_excluded_benchmark_model_id_in(
            catalog,
            &canonical_coordinator,
            params.excluded_models,
        )
    {
        return ResolvedRecruitedModel {
            provider: params.coordinator_provider,
            model_id: canonical_coordinator,
            effect: params.coordinator_effect.to_owned(),
        };
    }
    if let Some(fallback) = default_benchmark_model_in(catalog) {
        return ResolvedRecruitedModel {
            provider: fallback.provider,
            model_id: fallback.id.clone(),
            effect: fallback.default_effect.clone(),
        };
    }
    ResolvedRecruitedModel {
        provider: params.coordinator_provider,
        model_id: canonical_coordinator,
        effect: params.coordinator_effect.to_owned(),
    }
}

/// Pick the best allowed specialist model for `params.role` from the active catalog snapshot.
#[must_use]
pub fn pick_best_allowed_model_for_role(
    params: &PickBestAllowedModelParams<'_>,
) -> ResolvedRecruitedModel {
    let catalog = active_model_catalog();
    pick_best_allowed_model_for_role_in(&catalog, params)
}

/// Parameters for resolving an explicit or auto-routed recruited member's model.
pub struct ResolveRecruitedMemberModelParams<'a> {
    pub raw_model: &'a str,
    pub raw_effect: &'a str,
    pub role: RecruitedMemberRole,
    pub role_ordinal: usize,
    pub ignore_cloned_coordinator_model: bool,
    pub task_lane: Option<TaskLaneKind>,
    pub used_model_ids: &'a BTreeSet<String>,
    pub used_providers: &'a BTreeSet<CliEngine>,
    pub excluded_models: &'a [String],
    pub available_providers: &'a BTreeSet<CliEngine>,
    pub coordinator_model_id: &'a str,
    pub coordinator_provider: CliEngine,
    pub coordinator_effect: &'a str,
}

/// Resolve a recruited specialist's canonical `(provider, model_id, effect)` from `catalog`
/// respecting retired model migration, exclusions, provider availability, task-lane defaults,
/// and monoculture breaking.
#[must_use]
pub fn resolve_recruited_member_model_in(
    catalog: &ModelCatalog,
    params: &ResolveRecruitedMemberModelParams<'_>,
) -> ResolvedRecruitedModel {
    if !params.ignore_cloned_coordinator_model {
        let canonical = migrate_retired_benchmark_model_id_in(catalog, params.raw_model, None);
        if !canonical.is_empty()
            && let Some(matched) = catalog
                .models
                .iter()
                .find(|entry| entry.id.eq_ignore_ascii_case(&canonical))
            && !is_excluded_benchmark_model_id_in(catalog, &matched.id, params.excluded_models)
            && is_provider_usable(matched.provider, params.available_providers)
        {
            let affinity_role = params.role.affinity_role();
            let fallback_effect = params
                .task_lane
                .and_then(|lane| catalog.lane(lane))
                .and_then(|spec| spec.role_effects.for_role(affinity_role))
                .unwrap_or_else(|| matched.recommended_effects.for_role(affinity_role));
            let desired = if params.raw_effect.trim().is_empty() {
                fallback_effect
            } else {
                params.raw_effect.trim()
            };
            return ResolvedRecruitedModel {
                provider: matched.provider,
                model_id: matched.id.clone(),
                effect: matched.clamp_effect(desired).to_owned(),
            };
        }
    }
    if let Some(lane) = params.task_lane
        && let Some(lane_resolved) = resolve_task_lane_model_in(
            catalog,
            lane,
            params.role.affinity_role(),
            params.excluded_models,
            params.available_providers,
        )
    {
        return lane_resolved;
    }
    pick_best_allowed_model_for_role_in(
        catalog,
        &PickBestAllowedModelParams {
            role: params.role,
            role_ordinal: params.role_ordinal,
            used_model_ids: params.used_model_ids,
            used_providers: params.used_providers,
            excluded_models: params.excluded_models,
            available_providers: params.available_providers,
            coordinator_model_id: params.coordinator_model_id,
            coordinator_provider: params.coordinator_provider,
            coordinator_effect: params.coordinator_effect,
        },
    )
}

/// Resolve a recruited specialist's canonical `(provider, model_id, effect)` from the active
/// catalog snapshot.
#[must_use]
pub fn resolve_recruited_member_model(
    params: &ResolveRecruitedMemberModelParams<'_>,
) -> ResolvedRecruitedModel {
    let catalog = active_model_catalog();
    resolve_recruited_member_model_in(&catalog, params)
}

/// Desired slot profile request for lookup or auto-creation in `AgentProfileCatalog`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DagRunProfileSlotSpec {
    pub member_id: Uuid,
    pub role_kind: DagRunRoleKind,
    pub provider: CliEngine,
    pub model_id: String,
    pub effect: String,
    pub persona_skill_id: Option<String>,
}

/// Resolved active `AgentProfile` bound to one DAG-run member slot.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ResolvedDagRunProfile {
    pub profile_id: AgentProfileId,
    pub revision: i64,
    pub provider: CliEngine,
    pub model_id: String,
    pub effect: String,
    pub created: bool,
}

fn create_dag_run_agent_profile(
    runtime: &OrchestrationRuntime,
    provider: CliEngine,
    model_id: &str,
    effect: &str,
    persona_skill_id: Option<String>,
    now_ms: i64,
) -> Result<(AgentProfileId, i64, bool), RuntimeError> {
    let preferred_reasoning = (!effect.is_empty()).then(|| effect.to_owned());
    let execution_preference = ExecutionPreference::new(
        provider,
        model_id.to_owned(),
        preferred_reasoning.clone(),
        Vec::new(),
        None,
    )
    .map_err(crate::profile_error_to_runtime)?;
    let display_name = clamp_utf8_text(&format!("{model_id} · {effect}"), 120);
    let created_summary = runtime.create_agent_profile_with_execution_preference(
        AgentProfileCreateCommand {
            request_id: Uuid::now_v7(),
            stable_name: format!("dag-run-{}-{}", provider.as_str(), Uuid::now_v7()),
            display_name,
            preferred_model: Some(model_id.to_owned()),
            preferred_reasoning,
            persona_skill_id,
            base_capabilities: Vec::new(),
            created_at_ms: now_ms,
        },
        Some(execution_preference),
    )?;
    let pid = AgentProfileId::from_uuid(created_summary.profile.profile_id)
        .map_err(crate::profile_error_to_runtime)?;
    Ok((
        pid,
        created_summary.profile.revision,
        created_summary.created,
    ))
}

struct ExistingProfileMatchQuery<'a> {
    provider: CliEngine,
    model_id: &'a str,
    effect: &'a str,
    persona_skill_id: Option<&'a str>,
    is_verifier: bool,
}

fn profile_allowed_for_slot(
    pid: AgentProfileId,
    is_verifier: bool,
    used_profile_ids: &BTreeSet<AgentProfileId>,
    used_by_verifier_ids: &BTreeSet<AgentProfileId>,
) -> bool {
    if is_verifier {
        !used_profile_ids.contains(&pid)
    } else {
        !used_by_verifier_ids.contains(&pid)
    }
}

fn find_matching_existing_profile(
    existing_profiles: &[AgentProfileSummary],
    query: &ExistingProfileMatchQuery<'_>,
    used_profile_ids: &BTreeSet<AgentProfileId>,
    used_by_verifier_ids: &BTreeSet<AgentProfileId>,
) -> Option<(AgentProfileId, i64)> {
    let desired_reasoning = (!query.effect.is_empty()).then_some(query.effect);
    let find_first = |predicate: &dyn Fn(&AgentProfileSummary) -> bool| {
        existing_profiles.iter().find_map(|profile| {
            if profile.lifecycle_state != "active" || !predicate(profile) {
                return None;
            }
            let pid = AgentProfileId::from_uuid(profile.profile_id).ok()?;
            profile_allowed_for_slot(
                pid,
                query.is_verifier,
                used_profile_ids,
                used_by_verifier_ids,
            )
            .then_some((pid, profile.revision))
        })
    };
    let matches_exact_execution = |profile: &AgentProfileSummary| {
        profile.execution_preference.as_ref().is_some_and(|pref| {
            pref.cli_engine == query.provider.as_str()
                && pref.preferred_model == query.model_id
                && pref.preferred_reasoning.as_deref() == desired_reasoning
        })
    };

    if let Some(persona) = query.persona_skill_id {
        find_first(&|profile| {
            matches_exact_execution(profile) && profile.persona_skill_id.as_deref() == Some(persona)
        })
        .or_else(|| {
            find_first(&|profile| {
                profile.persona_skill_id.as_deref() == Some(persona)
                    && profile.execution_preference.as_ref().is_some_and(|pref| {
                        pref.cli_engine == query.provider.as_str()
                            && pref.preferred_model == query.model_id
                    })
            })
        })
        .or_else(|| {
            find_first(&|profile| {
                profile.persona_skill_id.as_deref() == Some(persona)
                    && profile
                        .execution_preference
                        .as_ref()
                        .is_some_and(|pref| pref.cli_engine == query.provider.as_str())
            })
        })
    } else {
        find_first(&|profile| {
            matches_exact_execution(profile) && profile.persona_skill_id.is_none()
        })
        .or_else(|| find_first(&matches_exact_execution))
    }
}

type SharedProfileKey = (CliEngine, String, String, Option<String>);

/// Resolve existing active `AgentProfile`s or auto-create matching profiles via
/// [`OrchestrationRuntime::create_agent_profile_with_execution_preference`] while preventing
/// intra-roster `AgentProfileId` collisions between `Verifier` seats and authors/Coordinator.
///
/// # Errors
/// Returns [`RuntimeError`] when profile catalog read/creation or preference validation fails.
pub fn resolve_or_create_dag_run_profiles(
    runtime: &OrchestrationRuntime,
    slots: &[DagRunProfileSlotSpec],
    existing_used_profile_ids: &BTreeSet<AgentProfileId>,
    now_ms: i64,
) -> Result<BTreeMap<Uuid, ResolvedDagRunProfile>, RuntimeError> {
    let catalog = active_model_catalog();
    let existing_profiles = runtime.agent_profiles(64)?;
    let mut shared_by_key: BTreeMap<SharedProfileKey, (AgentProfileId, i64)> = BTreeMap::new();
    let mut used_profile_ids = existing_used_profile_ids.clone();
    let mut used_by_verifier_ids: BTreeSet<AgentProfileId> = BTreeSet::new();
    let mut resolved = BTreeMap::new();

    for slot in slots {
        let model_id =
            canonicalize_benchmark_model_id_in(&catalog, &slot.model_id, Some(slot.provider));
        let effect = slot.effect.trim().to_owned();
        let persona_skill_id = slot
            .persona_skill_id
            .as_deref()
            .map(str::trim)
            .filter(|id| !id.is_empty())
            .map(str::to_owned);
        let key = (
            slot.provider,
            model_id.clone(),
            effect.clone(),
            persona_skill_id.clone(),
        );
        let is_verifier = slot.role_kind == DagRunRoleKind::Verifier;

        if let Some(&(cached_id, cached_rev)) = shared_by_key.get(&key)
            && profile_allowed_for_slot(
                cached_id,
                is_verifier,
                &used_profile_ids,
                &used_by_verifier_ids,
            )
        {
            used_profile_ids.insert(cached_id);
            if is_verifier {
                used_by_verifier_ids.insert(cached_id);
            }
            resolved.insert(
                slot.member_id,
                ResolvedDagRunProfile {
                    profile_id: cached_id,
                    revision: cached_rev,
                    provider: slot.provider,
                    model_id,
                    effect,
                    created: false,
                },
            );
            continue;
        }

        let query = ExistingProfileMatchQuery {
            provider: slot.provider,
            model_id: &model_id,
            effect: &effect,
            persona_skill_id: persona_skill_id.as_deref(),
            is_verifier,
        };
        let matching_existing = find_matching_existing_profile(
            &existing_profiles,
            &query,
            &used_profile_ids,
            &used_by_verifier_ids,
        );

        let (profile_id, revision, created) = if let Some((pid, rev)) = matching_existing {
            (pid, rev, false)
        } else {
            create_dag_run_agent_profile(
                runtime,
                slot.provider,
                &model_id,
                &effect,
                persona_skill_id,
                now_ms,
            )?
        };

        if !is_verifier {
            shared_by_key.entry(key).or_insert((profile_id, revision));
        }
        used_profile_ids.insert(profile_id);
        if is_verifier {
            used_by_verifier_ids.insert(profile_id);
        }
        resolved.insert(
            slot.member_id,
            ResolvedDagRunProfile {
                profile_id,
                revision,
                provider: slot.provider,
                model_id,
                effect,
                created,
            },
        );
    }

    Ok(resolved)
}
