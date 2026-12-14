//! Bounded convergence loop controller (`G4`), `Reviewer` fast-fail gate, and
//! spin/oscillation loop circuit breaker (`S4`).

use std::fmt;
use std::str::FromStr;

use serde::{Deserialize, Serialize};
use thiserror::Error;

use crate::completion_envelope::{
    CompletionEnvelopeContract, format_completion_envelope_failures, normalize_non_zero_64_hex,
};

/// Default bounded review-rework rounds before escalating to `HUMAN_REVIEW`.
pub const DEFAULT_MAX_CONVERGENCE_ROUNDS: u32 = 3;
/// Maximum configurable review-rework rounds matching Gateway `ConvergenceLoopSpecSchema`.
pub const MAX_CONVERGENCE_ROUNDS: u32 = 12;
/// Maximum recorded convergence rounds retained per run.
pub const MAX_RECORDED_CONVERGENCE_ROUNDS: u32 = 64;
/// Maximum UTF-8 bytes stored in `rejection_summary`.
pub const MAX_REJECTION_SUMMARY_BYTES: usize = 4_000;

/// Fail-closed validation errors for convergence loop specifications and round records.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ConvergenceError {
    #[error("convergenceLoop.maxRounds must be within 1..={MAX_CONVERGENCE_ROUNDS} (got {0})")]
    InvalidMaxRounds(u32),
    #[error("convergence roundOrdinal must be within 1..={MAX_RECORDED_CONVERGENCE_ROUNDS}")]
    InvalidRoundOrdinal,
    #[error("convergence workerAttempt must be within 1..={MAX_RECORDED_CONVERGENCE_ROUNDS}")]
    InvalidWorkerAttempt,
    #[error("Reviewer REJECTED round triggers fast-fail and cannot record Verifier PASSED/FAILED")]
    ReviewerFastFailContradiction,
    #[error("verifierSkipped must be true when verifierOutcome is SKIPPED_FAST_FAIL")]
    SkippedFastFailFlagMismatch,
    #[error("convergence round rejectionSummary exceeds {MAX_REJECTION_SUMMARY_BYTES} bytes")]
    RejectionSummaryTooLong,
    #[error("convergence digest must be valid hex <= 128 chars")]
    InvalidDigestHex,
}

/// Bounded convergence loop specification (`Worker <-> Reviewer -> Verifier`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConvergenceLoopSpec {
    pub max_rounds: u32,
    pub require_reviewer_gate: bool,
}

impl Default for ConvergenceLoopSpec {
    fn default() -> Self {
        Self {
            max_rounds: DEFAULT_MAX_CONVERGENCE_ROUNDS,
            require_reviewer_gate: true,
        }
    }
}

impl ConvergenceLoopSpec {
    /// Validate and construct a [`ConvergenceLoopSpec`].
    ///
    /// # Errors
    /// Rejects `max_rounds` outside `1..=12`.
    pub const fn try_new(
        max_rounds: u32,
        require_reviewer_gate: bool,
    ) -> Result<Self, ConvergenceError> {
        if max_rounds == 0 || max_rounds > MAX_CONVERGENCE_ROUNDS {
            return Err(ConvergenceError::InvalidMaxRounds(max_rounds));
        }
        Ok(Self {
            max_rounds,
            require_reviewer_gate,
        })
    }
}

/// Closed `Reviewer` fast-fail verdict states inside one convergence round.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum ReviewerVerdictKind {
    Pending,
    Approved,
    Rejected,
    Skipped,
}

impl ReviewerVerdictKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "PENDING",
            Self::Approved => "APPROVED",
            Self::Rejected => "REJECTED",
            Self::Skipped => "SKIPPED",
        }
    }
}

impl fmt::Display for ReviewerVerdictKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl FromStr for ReviewerVerdictKind {
    type Err = &'static str;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw.trim() {
            "PENDING" => Ok(Self::Pending),
            "APPROVED" => Ok(Self::Approved),
            "REJECTED" => Ok(Self::Rejected),
            "SKIPPED" => Ok(Self::Skipped),
            _ => Err("unknown reviewer verdict"),
        }
    }
}

/// Closed `Verifier` mechanical outcome states inside one convergence round.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum VerifierOutcomeKind {
    Pending,
    SkippedFastFail,
    Passed,
    Failed,
    Unobserved,
}

impl VerifierOutcomeKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Pending => "PENDING",
            Self::SkippedFastFail => "SKIPPED_FAST_FAIL",
            Self::Passed => "PASSED",
            Self::Failed => "FAILED",
            Self::Unobserved => "UNOBSERVED",
        }
    }
}

impl fmt::Display for VerifierOutcomeKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl FromStr for VerifierOutcomeKind {
    type Err = &'static str;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw.trim() {
            "PENDING" => Ok(Self::Pending),
            "SKIPPED_FAST_FAIL" => Ok(Self::SkippedFastFail),
            "PASSED" => Ok(Self::Passed),
            "FAILED" => Ok(Self::Failed),
            "UNOBSERVED" => Ok(Self::Unobserved),
            _ => Err("unknown verifier outcome"),
        }
    }
}

/// Closed loop-termination circuit breaker classifications (`S4`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum CircuitTrippedKind {
    None,
    MaxRoundsExceeded,
    OscillationDetected,
    SpinDetected,
    BudgetExhausted,
}

impl CircuitTrippedKind {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::None => "NONE",
            Self::MaxRoundsExceeded => "MAX_ROUNDS_EXCEEDED",
            Self::OscillationDetected => "OSCILLATION_DETECTED",
            Self::SpinDetected => "SPIN_DETECTED",
            Self::BudgetExhausted => "BUDGET_EXHAUSTED",
        }
    }

    #[must_use]
    pub const fn is_tripped(self) -> bool {
        !matches!(self, Self::None)
    }
}

impl fmt::Display for CircuitTrippedKind {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

impl FromStr for CircuitTrippedKind {
    type Err = &'static str;

    fn from_str(raw: &str) -> Result<Self, Self::Err> {
        match raw.trim() {
            "NONE" => Ok(Self::None),
            "MAX_ROUNDS_EXCEEDED" => Ok(Self::MaxRoundsExceeded),
            "OSCILLATION_DETECTED" => Ok(Self::OscillationDetected),
            "SPIN_DETECTED" => Ok(Self::SpinDetected),
            "BUDGET_EXHAUSTED" => Ok(Self::BudgetExhausted),
            _ => Err("unknown circuit tripped kind"),
        }
    }
}

/// Per-round convergence verdict, fast-fail status, and circuit-breaker state (`G4`).
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ConvergenceRoundRecord {
    pub round_ordinal: u32,
    pub worker_attempt: u32,
    pub reviewer_verdict: Option<ReviewerVerdictKind>,
    pub verifier_outcome: Option<VerifierOutcomeKind>,
    pub circuit_tripped_kind: Option<CircuitTrippedKind>,
    pub candidate_tree_blake3_hex: Option<String>,
    pub diff_digest_hex: Option<String>,
    pub verifier_skipped: bool,
    pub rejection_summary: Option<String>,
}

impl ConvergenceRoundRecord {
    /// Validate cross-field `Reviewer` fast-fail and field bounds invariants.
    ///
    /// # Errors
    /// Rejects contradictory fast-fail flags, out-of-range ordinals, or oversized summaries.
    pub fn validate(&self) -> Result<(), ConvergenceError> {
        if self.round_ordinal == 0 || self.round_ordinal > MAX_RECORDED_CONVERGENCE_ROUNDS {
            return Err(ConvergenceError::InvalidRoundOrdinal);
        }
        if self.worker_attempt == 0 || self.worker_attempt > MAX_RECORDED_CONVERGENCE_ROUNDS {
            return Err(ConvergenceError::InvalidWorkerAttempt);
        }
        if self.reviewer_verdict == Some(ReviewerVerdictKind::Rejected)
            && matches!(
                self.verifier_outcome,
                Some(VerifierOutcomeKind::Passed | VerifierOutcomeKind::Failed)
            )
        {
            return Err(ConvergenceError::ReviewerFastFailContradiction);
        }
        if self.verifier_outcome == Some(VerifierOutcomeKind::SkippedFastFail)
            && !self.verifier_skipped
        {
            return Err(ConvergenceError::SkippedFastFailFlagMismatch);
        }
        if let Some(summary) = self.rejection_summary.as_deref()
            && summary.len() > MAX_REJECTION_SUMMARY_BYTES
        {
            return Err(ConvergenceError::RejectionSummaryTooLong);
        }
        for digest in [
            self.candidate_tree_blake3_hex.as_deref(),
            self.diff_digest_hex.as_deref(),
        ]
        .into_iter()
        .flatten()
        {
            if digest.is_empty()
                || digest.len() > 128
                || !digest.bytes().all(|b| b.is_ascii_hexdigit())
            {
                return Err(ConvergenceError::InvalidDigestHex);
            }
        }
        Ok(())
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct RoundProgressObservation {
    round_ordinal: u32,
    tree_digest_hex: Option<String>,
    failure_signature: Option<String>,
}

/// Deterministic loop spin and oscillation circuit breaker (`S4`).
///
/// Halts rework immediately before wasting remaining `max_rounds` when:
/// - `SPIN_DETECTED`: `tree[k] == tree[k - 1]` (zero workspace tree progress across rework)
///   OR the same normalized compiler/test failure signature repeats across 2 consecutive
///   failed rounds without progress.
/// - `OSCILLATION_DETECTED`: `tree[k]` matches an earlier non-adjacent round digest
///   `tree[1..=k - 2]` (`A -> B -> A` ping-pong).
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct LoopProgressBreaker {
    history: Vec<RoundProgressObservation>,
}

impl LoopProgressBreaker {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            history: Vec::new(),
        }
    }

    /// Record one rejected or failed round and determine whether the circuit trips.
    pub fn evaluate_failed_round(
        &mut self,
        round_ordinal: u32,
        candidate_tree_blake3_hex: Option<&str>,
        failure_summary: Option<&str>,
        max_rounds: u32,
    ) -> CircuitTrippedKind {
        let normalized_tree = candidate_tree_blake3_hex.and_then(normalize_tree_digest);
        let normalized_sig = failure_summary.and_then(normalize_failure_signature);

        let tripped = self
            .history
            .last()
            .and_then(|prev| {
                if let Some(tree) = normalized_tree.as_deref() {
                    if prev.tree_digest_hex.as_deref() == Some(tree) {
                        return Some(CircuitTrippedKind::SpinDetected);
                    }
                    if self.history[..self.history.len().saturating_sub(1)]
                        .iter()
                        .any(|earlier| earlier.tree_digest_hex.as_deref() == Some(tree))
                    {
                        return Some(CircuitTrippedKind::OscillationDetected);
                    }
                }
                if normalized_sig.is_some() && prev.failure_signature == normalized_sig {
                    return Some(CircuitTrippedKind::SpinDetected);
                }
                None
            })
            .unwrap_or(if round_ordinal >= max_rounds {
                CircuitTrippedKind::MaxRoundsExceeded
            } else {
                CircuitTrippedKind::None
            });

        self.history.push(RoundProgressObservation {
            round_ordinal,
            tree_digest_hex: normalized_tree,
            failure_signature: normalized_sig,
        });
        tripped
    }

    /// Record a successful round digest into history (for visibility across multi-wave runs).
    pub fn record_passed_round(
        &mut self,
        round_ordinal: u32,
        candidate_tree_blake3_hex: Option<&str>,
    ) {
        self.history.push(RoundProgressObservation {
            round_ordinal,
            tree_digest_hex: candidate_tree_blake3_hex.and_then(normalize_tree_digest),
            failure_signature: None,
        });
    }

    #[must_use]
    pub fn observed_round_count(&self) -> usize {
        self.history.len()
    }
}

/// Normalize compiler or test failure diagnostics into a stable spin-detection signature
/// by lowercasing, collapsing whitespace, and stripping volatile numbers and hex addresses.
#[must_use]
pub fn normalize_failure_signature(raw: &str) -> Option<String> {
    let mut normalized = String::new();
    let mut prev_space = true;
    for token in raw.split_whitespace() {
        let lower = token.to_ascii_lowercase();
        let cleaned: String = lower
            .chars()
            .filter(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '_' | '-' | ':' | '/'))
            .collect();
        if cleaned.is_empty()
            || cleaned.bytes().all(|b| b.is_ascii_digit())
            || (cleaned.starts_with("0x")
                && cleaned.len() > 2
                && cleaned[2..].bytes().all(|b| b.is_ascii_hexdigit()))
        {
            continue;
        }
        let without_line_nums = strip_trailing_line_col(&cleaned);
        if without_line_nums.is_empty() {
            continue;
        }
        if !prev_space {
            normalized.push(' ');
        }
        normalized.push_str(without_line_nums);
        prev_space = false;
        if normalized.len() >= 256 {
            break;
        }
    }
    if normalized.is_empty() {
        None
    } else {
        Some(normalized)
    }
}

fn strip_trailing_line_col(token: &str) -> &str {
    let mut current = token;
    while let Some((prefix, suffix)) = current.rsplit_once(':') {
        if !suffix.is_empty() && suffix.bytes().all(|b| b.is_ascii_digit()) {
            current = prefix;
        } else {
            break;
        }
    }
    current
}

fn normalize_tree_digest(raw: &str) -> Option<String> {
    if let Some(strict) = normalize_non_zero_64_hex(raw) {
        return Some(strict);
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() || trimmed.len() > 128 || !trimmed.bytes().all(|b| b.is_ascii_hexdigit())
    {
        return None;
    }
    Some(trimmed.to_ascii_lowercase())
}

/// Deterministic decision produced after evaluating one convergence round.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ConvergenceRoundTransition {
    Converged {
        round_record: ConvergenceRoundRecord,
    },
    ReworkNextRound {
        round_record: ConvergenceRoundRecord,
        rejection_feedback: Vec<String>,
    },
    EscalateHumanReview {
        round_record: ConvergenceRoundRecord,
        circuit_tripped_kind: CircuitTrippedKind,
        reason: String,
    },
}

/// Stateful controller coordinating `G4` bounded rounds, `Reviewer` fast-fail,
/// `S3` completion envelope gating, and `S4` spin/oscillation circuit breaking.
#[derive(Debug, Clone)]
pub struct ConvergenceLoopController {
    spec: ConvergenceLoopSpec,
    breaker: LoopProgressBreaker,
    rounds: Vec<ConvergenceRoundRecord>,
    round_ordinal_offset: u32,
}

impl ConvergenceLoopController {
    #[must_use]
    pub const fn new(spec: ConvergenceLoopSpec) -> Self {
        Self {
            spec,
            breaker: LoopProgressBreaker::new(),
            rounds: Vec::new(),
            round_ordinal_offset: 0,
        }
    }

    /// Construct a controller whose recorded `round_ordinal` values begin at
    /// `starting_round_ordinal` (clamped to `>= 1`), preserving per-wave
    /// `spec.max_rounds` budgeting across multi-wave or resumed runs while
    /// keeping run-scoped `round_ordinal` strictly monotonically increasing.
    #[must_use]
    pub const fn with_starting_round_ordinal(
        spec: ConvergenceLoopSpec,
        starting_round_ordinal: u32,
    ) -> Self {
        Self {
            spec,
            breaker: LoopProgressBreaker::new(),
            rounds: Vec::new(),
            round_ordinal_offset: starting_round_ordinal.saturating_sub(1),
        }
    }

    #[must_use]
    pub const fn spec(&self) -> ConvergenceLoopSpec {
        self.spec
    }

    #[must_use]
    pub fn rounds(&self) -> &[ConvergenceRoundRecord] {
        &self.rounds
    }

    fn next_wave_round_ordinal(&self) -> u32 {
        u32::try_from(self.rounds.len())
            .unwrap_or(MAX_RECORDED_CONVERGENCE_ROUNDS)
            .saturating_add(1)
    }

    #[must_use]
    pub fn next_round_ordinal(&self) -> u32 {
        self.round_ordinal_offset
            .saturating_add(self.next_wave_round_ordinal())
    }

    /// Record a `Reviewer` rejection when `require_reviewer_gate` is enabled:
    /// skips heavy `Verifier` execution (`verifier_skipped: true`, `SKIPPED_FAST_FAIL`),
    /// checks the `S4` circuit breaker, and either routes structured rework feedback or
    /// escalates immediately to `HUMAN_REVIEW`.
    pub fn evaluate_reviewer_fast_fail(
        &mut self,
        worker_attempt: u32,
        candidate_tree_blake3_hex: Option<String>,
        diff_digest_hex: Option<String>,
        rejection_summary: &str,
    ) -> ConvergenceRoundTransition {
        let wave_round_ordinal = self.next_wave_round_ordinal();
        let round_ordinal = self.next_round_ordinal();
        let bounded_summary = truncate_summary(rejection_summary);
        let tripped = self.breaker.evaluate_failed_round(
            wave_round_ordinal,
            candidate_tree_blake3_hex.as_deref(),
            Some(&bounded_summary),
            self.spec.max_rounds,
        );
        let record = ConvergenceRoundRecord {
            round_ordinal,
            worker_attempt: worker_attempt.max(1),
            reviewer_verdict: Some(ReviewerVerdictKind::Rejected),
            verifier_outcome: Some(VerifierOutcomeKind::SkippedFastFail),
            circuit_tripped_kind: Some(tripped),
            candidate_tree_blake3_hex,
            diff_digest_hex,
            verifier_skipped: true,
            rejection_summary: Some(bounded_summary.clone()),
        };
        self.finalize_failed_round_transition(record, tripped, bounded_summary)
    }

    fn finalize_failed_round_transition(
        &mut self,
        record: ConvergenceRoundRecord,
        tripped: CircuitTrippedKind,
        rejection_text: String,
    ) -> ConvergenceRoundTransition {
        let round_ordinal = record.round_ordinal;
        self.rounds.push(record.clone());
        if tripped.is_tripped() {
            ConvergenceRoundTransition::EscalateHumanReview {
                round_record: record,
                circuit_tripped_kind: tripped,
                reason: format!(
                    "convergence loop halted at round {round_ordinal} ({tripped}): {rejection_text}"
                ),
            }
        } else {
            ConvergenceRoundTransition::ReworkNextRound {
                round_record: record,
                rejection_feedback: vec![rejection_text],
            }
        }
    }

    /// Evaluate a post-Reviewer `Verifier` round with optional `S3` mechanical
    /// [`CompletionEnvelopeContract`] verification and `S4` spin/oscillation breaking.
    #[allow(clippy::too_many_arguments)]
    pub fn evaluate_verifier_round(
        &mut self,
        worker_attempt: u32,
        reviewer_verdict: ReviewerVerdictKind,
        verifier_outcome: VerifierOutcomeKind,
        completion_envelope: Option<&CompletionEnvelopeContract>,
        candidate_tree_blake3_hex: Option<String>,
        diff_digest_hex: Option<String>,
        failure_summary: Option<&str>,
    ) -> ConvergenceRoundTransition {
        let wave_round_ordinal = self.next_wave_round_ordinal();
        let round_ordinal = self.next_round_ordinal();
        let envelope_failure = completion_envelope
            .and_then(|env| env.verify().err())
            .map(|errs| format_completion_envelope_failures(&errs));

        let (effective_outcome, effective_rejection) = match (verifier_outcome, envelope_failure) {
            (VerifierOutcomeKind::Passed, None) => (VerifierOutcomeKind::Passed, None),
            (VerifierOutcomeKind::Passed, Some(env_err)) => (
                VerifierOutcomeKind::Failed,
                Some(truncate_summary(&format!(
                    "completion envelope rejected self-reported done: {env_err}"
                ))),
            ),
            (other, env_err) => {
                let combined = match (failure_summary, env_err) {
                    (Some(f), Some(e)) if !f.trim().is_empty() => format!("{f}; {e}"),
                    (Some(f), None) if !f.trim().is_empty() => f.to_owned(),
                    (_, Some(e)) => e,
                    _ => format!("verifier reported {other}"),
                };
                (other, Some(truncate_summary(&combined)))
            }
        };

        if effective_outcome == VerifierOutcomeKind::Passed {
            self.breaker
                .record_passed_round(wave_round_ordinal, candidate_tree_blake3_hex.as_deref());
            let record = ConvergenceRoundRecord {
                round_ordinal,
                worker_attempt: worker_attempt.max(1),
                reviewer_verdict: Some(reviewer_verdict),
                verifier_outcome: Some(VerifierOutcomeKind::Passed),
                circuit_tripped_kind: Some(CircuitTrippedKind::None),
                candidate_tree_blake3_hex,
                diff_digest_hex,
                verifier_skipped: false,
                rejection_summary: None,
            };
            self.rounds.push(record.clone());
            return ConvergenceRoundTransition::Converged {
                round_record: record,
            };
        }

        let rejection_text = effective_rejection
            .clone()
            .unwrap_or_else(|| format!("verifier reported {effective_outcome}"));
        let tripped = self.breaker.evaluate_failed_round(
            wave_round_ordinal,
            candidate_tree_blake3_hex.as_deref(),
            Some(&rejection_text),
            self.spec.max_rounds,
        );
        let record = ConvergenceRoundRecord {
            round_ordinal,
            worker_attempt: worker_attempt.max(1),
            reviewer_verdict: Some(reviewer_verdict),
            verifier_outcome: Some(effective_outcome),
            circuit_tripped_kind: Some(tripped),
            candidate_tree_blake3_hex,
            diff_digest_hex,
            verifier_skipped: false,
            rejection_summary: Some(rejection_text.clone()),
        };
        self.finalize_failed_round_transition(record, tripped, rejection_text)
    }
}

fn truncate_summary(raw: &str) -> String {
    let trimmed = raw.trim();
    if trimmed.len() <= MAX_REJECTION_SUMMARY_BYTES {
        return trimmed.to_owned();
    }
    let mut end = MAX_REJECTION_SUMMARY_BYTES;
    while end > 0 && !trimmed.is_char_boundary(end) {
        end -= 1;
    }
    trimmed[..end].to_owned()
}
