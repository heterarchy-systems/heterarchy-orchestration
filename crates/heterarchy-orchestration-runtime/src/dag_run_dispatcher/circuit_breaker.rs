//! Provider circuit breaker registry, sliding-window transient/quota failure
//! tracking, `Retry-After`/cooldown benching, anti-flapping per-turn switch
//! caps, and governance-filtered automatic model fallback selection (`S1`).

use std::collections::{BTreeMap, BTreeSet, VecDeque};
use std::sync::{Mutex, PoisonError};

use forge_domain::WorkspaceId;
use heterarchy_orchestration_operations::DagRunRoleKind;
use heterarchy_orchestration_policy::organization_governance::is_model_excluded_in_set;
use heterarchy_orchestration_sessions::{CliEngine, is_retired_model_id};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

use crate::dag_run_autonomous::model_catalog::{
    DEFAULT_MAX_AUTO_SWITCHES_PER_TURN, DEFAULT_MAX_SWITCH_COOLDOWN_SECONDS,
    DEFAULT_SWITCH_COOLDOWN_SECONDS, ModelAffinityRole, ModelCatalog, TaskLaneKind,
    collect_fallback_chain_specs_in, is_excluded_benchmark_model_id_in, is_provider_usable,
};

/// Canonical per-turn anti-flapping cap on automatic model switches (`3`).
pub const MAX_AUTO_SWITCHES_PER_TURN: u32 = DEFAULT_MAX_AUTO_SWITCHES_PER_TURN;
/// Default bench cooldown (`120_000 ms` = `120s`) when `Retry-After` and model cooldown are absent.
pub const DEFAULT_CIRCUIT_COOLDOWN_MS: i64 = DEFAULT_SWITCH_COOLDOWN_SECONDS
    .cast_signed()
    .saturating_mul(1_000);
/// Default upper bound on exponential backoff cooldown (`900_000 ms` = `15m`).
pub const DEFAULT_MAX_CIRCUIT_COOLDOWN_MS: i64 = DEFAULT_MAX_SWITCH_COOLDOWN_SECONDS
    .cast_signed()
    .saturating_mul(1_000);
/// Default sliding window duration (`300_000 ms` = `5m`) for transient upstream failures/timeouts.
pub const DEFAULT_SLIDING_WINDOW_MS: i64 = 300_000;
/// Default sliding-window failure count required to trip the breaker on transient 5xx/timeouts.
pub const DEFAULT_TRANSIENT_FAILURE_THRESHOLD: u32 = 2;

const MAX_TRACKED_CIRCUITS: usize = 512;
const MAX_TRACKED_MEMBER_TURNS: usize = 4_096;
const MAX_WINDOW_TIMESTAMPS_PER_KEY: usize = 64;

/// Classification of upstream provider/quota failures tracked by [`ProviderCircuitBreakerRegistry`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ProviderFailureKind {
    /// Explicit provider quota exhaustion (e.g. exit code `75`, insufficient quota).
    QuotaExhausted,
    /// Upstream HTTP `429 Too Many Requests` / rate limit.
    RateLimited,
    /// Transient upstream server/gateway outage (`502` / `503` / `504`).
    TransientUpstream,
    /// Repeated process/request timeouts against the same `(provider, model_id)`.
    ConsecutiveTimeout,
}

impl ProviderFailureKind {
    /// Stable `SCREAMING_SNAKE_CASE` wire identifier for this provider failure class.
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::QuotaExhausted => "QUOTA_EXHAUSTED",
            Self::RateLimited => "RATE_LIMITED",
            Self::TransientUpstream => "TRANSIENT_UPSTREAM",
            Self::ConsecutiveTimeout => "CONSECUTIVE_TIMEOUT",
        }
    }

    /// Returns `true` when a single occurrence immediately opens the circuit breaker.
    #[must_use]
    pub const fn trips_immediately(self) -> bool {
        matches!(self, Self::QuotaExhausted | Self::RateLimited)
    }
}

/// Current state of one `(provider, model_id)` circuit breaker at an explicit `now_ms`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum CircuitBreakerState {
    Closed,
    Open {
        opened_at_ms: i64,
        cooldown_until_ms: i64,
        consecutive_trips: u32,
        last_reason: ProviderFailureKind,
    },
    HalfOpen {
        consecutive_trips: u32,
        last_reason: ProviderFailureKind,
    },
}

/// Configuration bounds governing [`ProviderCircuitBreakerRegistry`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CircuitBreakerConfig {
    pub default_cooldown_ms: i64,
    pub max_cooldown_ms: i64,
    pub sliding_window_ms: i64,
    pub transient_failure_threshold: u32,
    pub max_auto_switches_per_turn: u32,
}

impl Default for CircuitBreakerConfig {
    fn default() -> Self {
        Self {
            default_cooldown_ms: DEFAULT_CIRCUIT_COOLDOWN_MS,
            max_cooldown_ms: DEFAULT_MAX_CIRCUIT_COOLDOWN_MS,
            sliding_window_ms: DEFAULT_SLIDING_WINDOW_MS,
            transient_failure_threshold: DEFAULT_TRANSIENT_FAILURE_THRESHOLD,
            max_auto_switches_per_turn: MAX_AUTO_SWITCHES_PER_TURN,
        }
    }
}

impl CircuitBreakerConfig {
    /// Derive circuit-breaker cooldown and anti-flapping bounds from a validated [`ModelCatalog`].
    #[must_use]
    pub fn from_catalog(catalog: &ModelCatalog) -> Self {
        let default_cooldown_ms = i64::try_from(catalog.default_switch_cooldown_seconds)
            .unwrap_or(120)
            .max(1)
            .saturating_mul(1_000);
        let max_cooldown_ms = i64::try_from(catalog.max_switch_cooldown_seconds)
            .unwrap_or(900)
            .max(1)
            .saturating_mul(1_000)
            .max(default_cooldown_ms);
        Self {
            default_cooldown_ms,
            max_cooldown_ms,
            sliding_window_ms: DEFAULT_SLIDING_WINDOW_MS,
            transient_failure_threshold: DEFAULT_TRANSIENT_FAILURE_THRESHOLD,
            max_auto_switches_per_turn: catalog.max_auto_switches_per_turn.max(1),
        }
    }
}

/// One observed failure signal recorded against `(provider, model_id)`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ProviderFailureObservation {
    pub provider: CliEngine,
    pub model_id: String,
    pub kind: ProviderFailureKind,
    pub retry_after_ms: Option<i64>,
    pub model_cooldown_seconds: Option<u64>,
    pub observed_at_ms: i64,
}

/// Result returned after recording a failure in [`ProviderCircuitBreakerRegistry`].
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct CircuitFailureOutcome {
    pub state: CircuitBreakerState,
    pub tripped: bool,
    pub cooldown_until_ms: Option<i64>,
}

/// Structured audit/notification receipt emitted whenever an automatic model failover succeeds.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ModelAutoFailoverReceipt {
    pub workspace_id: WorkspaceId,
    pub dag_run_id: Uuid,
    pub member_id: Uuid,
    pub roster_name: String,
    pub from_provider: CliEngine,
    pub from_model_id: String,
    pub to_provider: CliEngine,
    pub to_model_id: String,
    pub to_effect: String,
    pub failure_kind: ProviderFailureKind,
    pub cooldown_until_ms: i64,
    pub switch_ordinal_for_turn: u32,
    pub preserved_committed_seen_seq: u64,
    pub switched_at_ms: i64,
}

/// Inputs for governance-filtered, circuit-aware fallback model selection.
pub struct FallbackSelectionContext<'a> {
    pub catalog: &'a ModelCatalog,
    pub current_model_id: &'a str,
    pub role_kind: DagRunRoleKind,
    pub task_lane: Option<TaskLaneKind>,
    pub excluded_models: &'a BTreeSet<String>,
    pub available_providers: &'a BTreeSet<CliEngine>,
    pub now_ms: i64,
}

/// Selected non-benched, governance-allowed fallback model and clamped reasoning effort.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SelectedFallbackCandidate {
    pub provider: CliEngine,
    pub model_id: String,
    pub effect: String,
}

#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord)]
struct ProviderModelKey {
    provider: CliEngine,
    model_id_lower: String,
}

impl ProviderModelKey {
    fn new(provider: CliEngine, model_id: &str) -> Self {
        Self {
            provider,
            model_id_lower: model_id.trim().to_ascii_lowercase(),
        }
    }
}

#[derive(Debug, Clone)]
struct CircuitEntry {
    recent_failures_ms: VecDeque<i64>,
    opened_at_ms: Option<i64>,
    cooldown_until_ms: Option<i64>,
    consecutive_trips: u32,
    last_reason: Option<ProviderFailureKind>,
    last_touched_ms: i64,
}

impl CircuitEntry {
    const fn new(now_ms: i64) -> Self {
        Self {
            recent_failures_ms: VecDeque::new(),
            opened_at_ms: None,
            cooldown_until_ms: None,
            consecutive_trips: 0,
            last_reason: None,
            last_touched_ms: now_ms,
        }
    }

    fn state_at(&self, now_ms: i64) -> CircuitBreakerState {
        let Some(cooldown_until_ms) = self.cooldown_until_ms else {
            return CircuitBreakerState::Closed;
        };
        let last_reason = self
            .last_reason
            .unwrap_or(ProviderFailureKind::QuotaExhausted);
        if now_ms < cooldown_until_ms {
            CircuitBreakerState::Open {
                opened_at_ms: self.opened_at_ms.unwrap_or(now_ms),
                cooldown_until_ms,
                consecutive_trips: self.consecutive_trips.max(1),
                last_reason,
            }
        } else {
            CircuitBreakerState::HalfOpen {
                consecutive_trips: self.consecutive_trips.max(1),
                last_reason,
            }
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
struct MemberTurnSwitchCounter {
    committed_seen_seq: u64,
    switches_used: u32,
}

#[derive(Debug, Default)]
struct RegistryInner {
    circuits: BTreeMap<ProviderModelKey, CircuitEntry>,
    turn_switches: BTreeMap<(Uuid, Uuid), MemberTurnSwitchCounter>,
}

/// Process-local, bounded circuit breaker registry for `(provider, model_id)` health
/// and per-member anti-flapping switch enforcement.
#[derive(Debug)]
pub struct ProviderCircuitBreakerRegistry {
    config: CircuitBreakerConfig,
    inner: Mutex<RegistryInner>,
}

impl Default for ProviderCircuitBreakerRegistry {
    fn default() -> Self {
        Self::new(CircuitBreakerConfig::default())
    }
}

impl ProviderCircuitBreakerRegistry {
    /// Create a new [`ProviderCircuitBreakerRegistry`] with explicit configuration bounds.
    #[must_use]
    pub fn new(config: CircuitBreakerConfig) -> Self {
        let default_cooldown_ms = config.default_cooldown_ms.max(1_000);
        let sanitized = CircuitBreakerConfig {
            default_cooldown_ms,
            max_cooldown_ms: config.max_cooldown_ms.max(default_cooldown_ms),
            sliding_window_ms: config.sliding_window_ms.max(1_000),
            transient_failure_threshold: config.transient_failure_threshold.max(1),
            max_auto_switches_per_turn: config.max_auto_switches_per_turn.max(1),
        };
        Self {
            config: sanitized,
            inner: Mutex::new(RegistryInner::default()),
        }
    }

    /// Create a [`ProviderCircuitBreakerRegistry`] calibrated from `catalog`'s failover defaults.
    #[must_use]
    pub fn from_catalog(catalog: &ModelCatalog) -> Self {
        Self::new(CircuitBreakerConfig::from_catalog(catalog))
    }

    #[must_use]
    pub const fn config(&self) -> CircuitBreakerConfig {
        self.config
    }

    /// Record a provider/quota failure in the sliding window and open/extend the circuit
    /// breaker when the threshold is reached (honoring `Retry-After` or exponential backoff).
    #[must_use]
    pub fn record_failure(
        &self,
        observation: &ProviderFailureObservation,
    ) -> CircuitFailureOutcome {
        let key = ProviderModelKey::new(observation.provider, &observation.model_id);
        let now_ms = observation.observed_at_ms;
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);

        if !guard.circuits.contains_key(&key) && guard.circuits.len() >= MAX_TRACKED_CIRCUITS {
            evict_oldest_circuit(&mut guard.circuits);
        }

        let entry = guard
            .circuits
            .entry(key)
            .or_insert_with(|| CircuitEntry::new(now_ms));
        entry.last_touched_ms = now_ms;

        let window_cutoff = now_ms.saturating_sub(self.config.sliding_window_ms);
        while let Some(&front) = entry.recent_failures_ms.front() {
            if front < window_cutoff {
                let _ = entry.recent_failures_ms.pop_front();
            } else {
                break;
            }
        }
        if entry.recent_failures_ms.len() >= MAX_WINDOW_TIMESTAMPS_PER_KEY {
            let _ = entry.recent_failures_ms.pop_front();
        }
        entry.recent_failures_ms.push_back(now_ms);
        entry.last_reason = Some(observation.kind);

        let prior_state = entry.state_at(now_ms);
        let window_count = u32::try_from(entry.recent_failures_ms.len()).unwrap_or(u32::MAX);
        let should_trip = observation.kind.trips_immediately()
            || matches!(
                prior_state,
                CircuitBreakerState::Open { .. } | CircuitBreakerState::HalfOpen { .. }
            )
            || window_count >= self.config.transient_failure_threshold;

        if !should_trip {
            return CircuitFailureOutcome {
                state: prior_state,
                tripped: false,
                cooldown_until_ms: entry.cooldown_until_ms,
            };
        }

        let next_trips = entry.consecutive_trips.saturating_add(1);
        let cooldown_ms = compute_cooldown_ms(
            self.config,
            observation.retry_after_ms,
            observation.model_cooldown_seconds,
            next_trips,
        );
        let cooldown_until_ms = now_ms.saturating_add(cooldown_ms);
        entry.opened_at_ms = Some(now_ms);
        entry.cooldown_until_ms = Some(cooldown_until_ms);
        entry.consecutive_trips = next_trips;

        CircuitFailureOutcome {
            state: entry.state_at(now_ms),
            tripped: true,
            cooldown_until_ms: Some(cooldown_until_ms),
        }
    }

    /// Return `true` if recording one more `kind` failure against `(provider, model_id)` at
    /// `observed_at_ms` would open or extend its circuit breaker without mutating state.
    #[must_use]
    pub fn would_trip_on_failure(
        &self,
        provider: CliEngine,
        model_id: &str,
        kind: ProviderFailureKind,
        observed_at_ms: i64,
    ) -> bool {
        if kind.trips_immediately() {
            return true;
        }
        let key = ProviderModelKey::new(provider, model_id);
        let guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let Some(entry) = guard.circuits.get(&key) else {
            return 1 >= self.config.transient_failure_threshold;
        };
        if matches!(
            entry.state_at(observed_at_ms),
            CircuitBreakerState::Open { .. } | CircuitBreakerState::HalfOpen { .. }
        ) {
            return true;
        }
        let window_cutoff = observed_at_ms.saturating_sub(self.config.sliding_window_ms);
        let active_in_window = entry
            .recent_failures_ms
            .iter()
            .filter(|&&ts| ts >= window_cutoff)
            .count();
        u32::try_from(active_in_window.saturating_add(1)).unwrap_or(u32::MAX)
            >= self.config.transient_failure_threshold
    }

    /// Record a clean successful turn against `(provider, model_id)`, closing any
    /// half-open/open circuit and resetting its failure window.
    pub fn record_success(&self, provider: CliEngine, model_id: &str) {
        let key = ProviderModelKey::new(provider, model_id);
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        guard.circuits.remove(&key);
    }

    /// Inspect the current [`CircuitBreakerState`] for `(provider, model_id)` at `now_ms`.
    #[must_use]
    pub fn state(&self, provider: CliEngine, model_id: &str, now_ms: i64) -> CircuitBreakerState {
        let key = ProviderModelKey::new(provider, model_id);
        let guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        guard
            .circuits
            .get(&key)
            .map_or(CircuitBreakerState::Closed, |entry| entry.state_at(now_ms))
    }

    /// Returns `true` iff `(provider, model_id)` is currently in `Open` cooldown bench at `now_ms`.
    #[must_use]
    pub fn is_benched(&self, provider: CliEngine, model_id: &str, now_ms: i64) -> bool {
        matches!(
            self.state(provider, model_id, now_ms),
            CircuitBreakerState::Open { .. }
        )
    }

    /// Return the number of automatic switches already consumed for `(dag_run_id, member_id)`
    /// at watermark `committed_seen_seq`.
    #[must_use]
    pub fn auto_switch_count_for_turn(
        &self,
        dag_run_id: Uuid,
        member_id: Uuid,
        committed_seen_seq: u64,
    ) -> u32 {
        let guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        guard
            .turn_switches
            .get(&(dag_run_id, member_id))
            .filter(|entry| entry.committed_seen_seq == committed_seen_seq)
            .map_or(0, |entry| entry.switches_used)
    }

    /// Atomically check and reserve the next automatic switch ordinal (`1..=cap`) for
    /// `(dag_run_id, member_id)` at watermark `committed_seen_seq`.
    ///
    /// # Errors
    /// Returns `Err(cap)` when the per-turn anti-flapping cap has already been reached.
    pub fn try_reserve_turn_auto_switch(
        &self,
        dag_run_id: Uuid,
        member_id: Uuid,
        committed_seen_seq: u64,
        cap_override: Option<u32>,
    ) -> Result<u32, u32> {
        let cap = cap_override
            .unwrap_or(self.config.max_auto_switches_per_turn)
            .max(1);
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        let key = (dag_run_id, member_id);
        if !guard.turn_switches.contains_key(&key)
            && guard.turn_switches.len() >= MAX_TRACKED_MEMBER_TURNS
            && let Some(first_key) = guard.turn_switches.keys().next().copied()
        {
            guard.turn_switches.remove(&first_key);
        }
        let counter = guard
            .turn_switches
            .entry(key)
            .or_insert(MemberTurnSwitchCounter {
                committed_seen_seq,
                switches_used: 0,
            });
        if counter.committed_seen_seq != committed_seen_seq {
            counter.committed_seen_seq = committed_seen_seq;
            counter.switches_used = 0;
        }
        if counter.switches_used >= cap {
            return Err(cap);
        }
        counter.switches_used = counter.switches_used.saturating_add(1);
        Ok(counter.switches_used)
    }

    /// Roll back one previously reserved switch ordinal if the downstream profile/catalog
    /// switch failed before committing.
    pub fn rollback_turn_auto_switch(
        &self,
        dag_run_id: Uuid,
        member_id: Uuid,
        committed_seen_seq: u64,
    ) {
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(counter) = guard.turn_switches.get_mut(&(dag_run_id, member_id))
            && counter.committed_seen_seq == committed_seen_seq
        {
            counter.switches_used = counter.switches_used.saturating_sub(1);
        }
    }

    /// Clear per-turn switch tracking once a member settles a turn and advances `committed_seen_seq`.
    pub fn record_turn_settled(
        &self,
        dag_run_id: Uuid,
        member_id: Uuid,
        new_committed_seen_seq: u64,
    ) {
        let mut guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        if let Some(counter) = guard.turn_switches.get(&(dag_run_id, member_id))
            && counter.committed_seen_seq <= new_committed_seen_seq
        {
            guard.turn_switches.remove(&(dag_run_id, member_id));
        }
    }

    /// Select the first eligible fallback candidate from `ctx.catalog`'s acyclic fallback chain
    /// whose circuit is not `Open`, whose provider is usable, and which is NOT retired or
    /// forbidden by `ctx.excluded_models`.
    #[must_use]
    pub fn select_fallback_candidate(
        &self,
        ctx: &FallbackSelectionContext<'_>,
    ) -> Option<SelectedFallbackCandidate> {
        let excluded_vec: Vec<&str> = ctx.excluded_models.iter().map(String::as_str).collect();
        let affinity_role = ModelAffinityRole::from_dag_run_role(ctx.role_kind);
        let candidates =
            collect_fallback_chain_specs_in(ctx.catalog, ctx.current_model_id, ctx.task_lane);

        let guard = self.inner.lock().unwrap_or_else(PoisonError::into_inner);
        for spec in candidates {
            if is_retired_model_id(&spec.id) {
                continue;
            }
            if is_model_excluded_in_set(&spec.id, ctx.excluded_models)
                || is_excluded_benchmark_model_id_in(ctx.catalog, &spec.id, &excluded_vec)
            {
                continue;
            }
            if !is_provider_usable(spec.provider, ctx.available_providers) {
                continue;
            }
            let key = ProviderModelKey::new(spec.provider, &spec.id);
            let benched = guard.circuits.get(&key).is_some_and(|entry| {
                matches!(entry.state_at(ctx.now_ms), CircuitBreakerState::Open { .. })
            });
            if benched {
                continue;
            }
            let preferred_effect = ctx
                .task_lane
                .and_then(|lane| ctx.catalog.lane(lane))
                .and_then(|lane_spec| lane_spec.role_effects.for_role(affinity_role))
                .unwrap_or_else(|| spec.recommended_effects.for_role(affinity_role));
            return Some(SelectedFallbackCandidate {
                provider: spec.provider,
                model_id: spec.id.clone(),
                effect: spec.clamp_effect(preferred_effect).to_owned(),
            });
        }
        None
    }
}

fn evict_oldest_circuit(circuits: &mut BTreeMap<ProviderModelKey, CircuitEntry>) {
    let oldest = circuits
        .iter()
        .min_by_key(|(_, entry)| entry.last_touched_ms)
        .map(|(key, _)| key.clone());
    if let Some(key) = oldest {
        circuits.remove(&key);
    }
}

fn compute_cooldown_ms(
    config: CircuitBreakerConfig,
    retry_after_ms: Option<i64>,
    model_cooldown_seconds: Option<u64>,
    consecutive_trips: u32,
) -> i64 {
    if let Some(retry_after) = retry_after_ms
        && retry_after > 0
    {
        return retry_after.clamp(1_000, config.max_cooldown_ms);
    }
    let base_ms = model_cooldown_seconds
        .and_then(|secs| i64::try_from(secs).ok())
        .filter(|&secs| secs > 0)
        .map_or(config.default_cooldown_ms, |secs| {
            secs.saturating_mul(1_000)
        });
    let exponent = consecutive_trips.saturating_sub(1).min(6);
    let multiplier = 1_i64 << exponent;
    base_ms
        .saturating_mul(multiplier)
        .clamp(1_000, config.max_cooldown_ms)
}

/// Extract an optional `Retry-After` duration in milliseconds from a diagnostic or header text
/// (supports integer seconds like `Retry-After: 45` or `retry_after=90`).
#[must_use]
pub fn parse_retry_after_ms(diagnostic: &str) -> Option<i64> {
    let lower = diagnostic.to_ascii_lowercase();
    for needle in [
        "retry-after:",
        "retry_after:",
        "retry-after=",
        "retry_after=",
    ] {
        if let Some(idx) = lower.find(needle) {
            let tail = lower[idx + needle.len()..].trim_start();
            let digits: String = tail.chars().take_while(char::is_ascii_digit).collect();
            if let Ok(seconds) = digits.parse::<i64>()
                && seconds > 0
            {
                return Some(seconds.saturating_mul(1_000));
            }
        }
    }
    None
}

const QUOTA_EXHAUSTED_PATTERNS: &[&str] = &[
    "insufficient_quota",
    "quota exceeded",
    "exceeded your current quota",
    "usage limit",
    "hit your limit",
    "hit your usage limit",
    "reached your limit",
    "reached your usage limit",
    "credit balance",
    "out of credits",
];

const RATE_LIMITED_PATTERNS: &[&str] = &["too many requests", "rate limit", "rate_limit"];

const TRANSIENT_UPSTREAM_PATTERNS: &[&str] = &[
    "bad gateway",
    "service unavailable",
    "gateway timeout",
    "overloaded",
    "error loading config.toml",
    "failed to load bootstrap configuration",
    "not supported for stdio in mcp_servers",
];

fn is_hex_or_hyphen(byte: Option<u8>) -> bool {
    byte.is_some_and(|b| b.is_ascii_hexdigit() || b == b'-')
}

fn preceded_by_status_keyword(prefix: &str) -> bool {
    let trimmed = prefix.trim_end_matches(|c: char| {
        c.is_ascii_whitespace() || matches!(c, '-' | '_' | ':' | '=' | '(' | '[' | '/')
    });
    ["http", "status", "error", "code"].iter().any(|keyword| {
        trimmed.strip_suffix(keyword).is_some_and(|rest| {
            rest.as_bytes()
                .last()
                .is_none_or(|b| !b.is_ascii_alphanumeric())
        })
    })
}

/// Returns `true` when `code` (e.g. `"429"`, `"502"`) appears in `lower` as a
/// standalone HTTP status token rather than an alphanumeric, identifier, or
/// hyphen-delimited hex/UUID substring.
fn contains_standalone_http_status(lower: &str, code: &str) -> bool {
    let bytes = lower.as_bytes();
    for (idx, _) in lower.match_indices(code) {
        let end = idx + code.len();
        let prev = idx.checked_sub(1).and_then(|i| bytes.get(i)).copied();
        let next = bytes.get(end).copied();
        if prev.is_some_and(|b| b.is_ascii_alphanumeric())
            || next.is_some_and(|b| b.is_ascii_alphanumeric())
        {
            continue;
        }
        let embedded_identifier_or_hex = matches!(prev, Some(b'-' | b'_'))
            || next == Some(b'_')
            || (next == Some(b'-')
                && (is_hex_or_hyphen(prev) || is_hex_or_hyphen(bytes.get(end + 1).copied())));
        if embedded_identifier_or_hex && !preceded_by_status_keyword(&lower[..idx]) {
            continue;
        }
        return true;
    }
    false
}

/// Classify a supervised CLI / HTTP execution failure into a [`ProviderFailureKind`]
/// and optional `Retry-After` milliseconds for circuit-breaker tracking.
#[must_use]
pub fn classify_provider_failure(
    exit_code: Option<i32>,
    quota_exit_code: i32,
    http_status: Option<u16>,
    diagnostic: Option<&str>,
    timed_out: bool,
) -> Option<(ProviderFailureKind, Option<i64>)> {
    let retry_after_ms = diagnostic.and_then(parse_retry_after_ms);
    if exit_code == Some(quota_exit_code) {
        return Some((ProviderFailureKind::QuotaExhausted, retry_after_ms));
    }
    if let Some(status) = http_status {
        match status {
            429 => return Some((ProviderFailureKind::RateLimited, retry_after_ms)),
            502..=504 => return Some((ProviderFailureKind::TransientUpstream, retry_after_ms)),
            _ => {}
        }
    }
    if let Some(diag) = diagnostic {
        let lower = diag.to_ascii_lowercase();
        if QUOTA_EXHAUSTED_PATTERNS
            .iter()
            .any(|needle| lower.contains(needle))
        {
            return Some((ProviderFailureKind::QuotaExhausted, retry_after_ms));
        }
        if contains_standalone_http_status(&lower, "429")
            || RATE_LIMITED_PATTERNS
                .iter()
                .any(|needle| lower.contains(needle))
        {
            return Some((ProviderFailureKind::RateLimited, retry_after_ms));
        }
        if contains_standalone_http_status(&lower, "502")
            || contains_standalone_http_status(&lower, "503")
            || contains_standalone_http_status(&lower, "504")
            || TRANSIENT_UPSTREAM_PATTERNS
                .iter()
                .any(|needle| lower.contains(needle))
        {
            return Some((ProviderFailureKind::TransientUpstream, retry_after_ms));
        }
    }
    if timed_out {
        return Some((ProviderFailureKind::ConsecutiveTimeout, retry_after_ms));
    }
    None
}

#[cfg(test)]
mod tests {
    use super::{ProviderFailureKind, classify_provider_failure};

    const QUOTA_EXIT: i32 = 75;

    #[test]
    fn classify_provider_failure_rejects_uuid_and_hex_substrings() {
        for benign in [
            "session=01a27e00-6236-7261-9df4-97502ae0fd16 exited with code 1",
            "id=12345678-0502-4502-8502-000000000429 failed",
            "trace=-502- span=-429- corr=deadbeef-503",
            "request=504-a1b2c3d4 failed cleanly",
            "worker_502_ok and code429ignored and 503ms elapsed",
        ] {
            assert_eq!(
                classify_provider_failure(Some(1), QUOTA_EXIT, None, Some(benign), false),
                None,
                "false positive on benign diagnostic: {benign}"
            );
        }
    }

    #[test]
    fn classify_provider_failure_matches_standalone_http_status_and_keywords() {
        for (diag, expected) in [
            ("HTTP 502", ProviderFailureKind::TransientUpstream),
            ("status: 503", ProviderFailureKind::TransientUpstream),
            ("error (429)", ProviderFailureKind::RateLimited),
            ("504 gateway", ProviderFailureKind::TransientUpstream),
            ("http-502 upstream", ProviderFailureKind::TransientUpstream),
            ("error-429 throttled", ProviderFailureKind::RateLimited),
            (
                "session=01a27e00-6236-7261-9df4-97502ae0fd16\nHTTP 502 Bad Gateway",
                ProviderFailureKind::TransientUpstream,
            ),
        ] {
            assert_eq!(
                classify_provider_failure(Some(1), QUOTA_EXIT, None, Some(diag), false),
                Some((expected, None)),
                "missed status classification on: {diag}"
            );
        }
    }

    #[test]
    fn classify_provider_failure_detects_quota_and_cli_config_failover_diagnostics() {
        for quota_diag in [
            "You exceeded your current quota, please check your plan",
            "You've hit your limit for today",
            "You hit your usage limit; retry later",
            "Account reached your limit",
            "You reached your usage limit for this window",
            "Workspace is out of credits",
        ] {
            assert_eq!(
                classify_provider_failure(Some(1), QUOTA_EXIT, None, Some(quota_diag), false),
                Some((ProviderFailureKind::QuotaExhausted, None)),
                "missed quota diagnostic: {quota_diag}"
            );
        }

        for config_diag in [
            "Error loading config.toml: invalid table",
            "failed to load bootstrap configuration for codex",
            "field `url` is not supported for stdio in mcp_servers",
        ] {
            assert_eq!(
                classify_provider_failure(Some(1), QUOTA_EXIT, None, Some(config_diag), false),
                Some((ProviderFailureKind::TransientUpstream, None)),
                "missed CLI bootstrap/config failover diagnostic: {config_diag}"
            );
        }
    }
}
