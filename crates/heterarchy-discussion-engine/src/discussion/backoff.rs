use uuid::Uuid;

const ROUND_SCALE: f64 = 10_000.0;

/// Decorrelated-jitter exponential backoff policy with Dual-Cap & Early-Bird jitter.
#[derive(Debug, Clone, Copy, PartialEq)]
pub(crate) struct ConnectionBackoffPolicy {
    pub initial_backoff_secs: f64,
    pub max_backoff_secs: f64,
    pub long_term_threshold: u32,
    pub long_term_cap_secs: f64,
    pub early_bird_prob: f64,
    pub early_bird_factor: f64,
}

impl Default for ConnectionBackoffPolicy {
    fn default() -> Self {
        Self {
            initial_backoff_secs: 1.0,
            max_backoff_secs: 30.0,
            long_term_threshold: 10,
            long_term_cap_secs: 300.0,
            early_bird_prob: 0.05,
            early_bird_factor: 0.5,
        }
    }
}

/// Deterministic decorrelated-jitter step parameterized by `[0, 1)` random draws.
#[must_use]
pub(crate) fn compute_next_backoff(
    policy: &ConnectionBackoffPolicy,
    attempt: u32,
    last_backoff: f64,
    uniform_0_1: f64,
    early_bird_0_1: f64,
) -> f64 {
    let initial = sanitize_positive(policy.initial_backoff_secs, 1.0);
    if attempt == 0 {
        return round_4_decimals(initial);
    }

    let base = if last_backoff.is_finite() && last_backoff > 0.0 {
        last_backoff
    } else {
        initial
    };
    let u = sanitize_unit(uniform_0_1);
    let eb = sanitize_unit(early_bird_0_1);
    let upper = (base * 3.0).max(initial);
    let sampled = initial + u * (upper - initial);
    let current_cap = if attempt >= policy.long_term_threshold {
        sanitize_positive(policy.long_term_cap_secs, 300.0)
    } else {
        sanitize_positive(policy.max_backoff_secs, 30.0)
    };
    let mut next = sampled.min(current_cap);
    if attempt >= policy.long_term_threshold && eb < policy.early_bird_prob {
        next *= policy.early_bird_factor;
    }
    round_4_decimals(next)
}

/// Sample OS CSPRNG unit floats via `UUIDv7` random bits and compute the next backoff.
#[must_use]
pub(crate) fn compute_next_backoff_random(
    policy: &ConnectionBackoffPolicy,
    attempt: u32,
    last_backoff: f64,
) -> f64 {
    let (uniform_0_1, early_bird_0_1) = sample_unit_pair();
    compute_next_backoff(policy, attempt, last_backoff, uniform_0_1, early_bird_0_1)
}

fn sample_unit_pair() -> (f64, f64) {
    let bytes = *Uuid::now_v7().as_bytes();
    // Bytes 7 and 9..=15 of RFC 9562 UUIDv7 are pure CSPRNG random bits.
    let uniform_bits = u32::from_le_bytes([bytes[9], bytes[10], bytes[11], bytes[12]]);
    let early_bits = u32::from_le_bytes([bytes[7], bytes[13], bytes[14], bytes[15]]);
    let scale = f64::from(u32::MAX) + 1.0;
    (
        f64::from(uniform_bits) / scale,
        f64::from(early_bits) / scale,
    )
}

fn sanitize_positive(value: f64, fallback: f64) -> f64 {
    if value.is_finite() && value > 0.0 {
        value
    } else {
        fallback
    }
}

fn sanitize_unit(value: f64) -> f64 {
    if value.is_finite() {
        value.clamp(0.0, 1.0)
    } else {
        0.5
    }
}

fn round_4_decimals(value: f64) -> f64 {
    (value * ROUND_SCALE).round() / ROUND_SCALE
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn compute_next_backoff_respects_initial_bounds_dual_cap_early_bird_and_rounding() {
        let policy = ConnectionBackoffPolicy::default();

        assert!((compute_next_backoff(&policy, 0, 12.34, 0.9, 0.01) - 1.0).abs() < f64::EPSILON);

        // Attempt 1 with non-positive last_backoff falls back to initial_backoff_secs (1.0 -> [1.0, 3.0]).
        assert!((compute_next_backoff(&policy, 1, 0.0, 0.0, 0.01) - 1.0).abs() < f64::EPSILON);
        assert!((compute_next_backoff(&policy, 1, -5.0, 1.0, 0.01) - 3.0).abs() < f64::EPSILON);
        // Below long_term_threshold (10), early_bird_0_1 < 0.05 must NOT halve the delay.
        assert!((compute_next_backoff(&policy, 9, 20.0, 1.0, 0.01) - 30.0).abs() < f64::EPSILON);

        // Short-term cap is 30.0 for attempt < 10.
        assert!((compute_next_backoff(&policy, 5, 15.0, 1.0, 0.5) - 30.0).abs() < f64::EPSILON);

        // Long-term cap rises to 300.0 at attempt >= 10.
        assert!((compute_next_backoff(&policy, 10, 120.0, 1.0, 0.5) - 300.0).abs() < f64::EPSILON);
        assert!(
            (compute_next_backoff(&policy, 10, 120.0, 1.0, 0.0499) - 150.0).abs() < f64::EPSILON
        );
        // Exact boundary early_bird_0_1 == 0.05 does NOT trigger early bird (< 0.05 only).
        assert!((compute_next_backoff(&policy, 10, 120.0, 1.0, 0.05) - 300.0).abs() < f64::EPSILON);

        // Rounding to 4 decimals: 1.0 + 0.123456 * (3.0 - 1.0) = 1.246912 -> 1.2469.
        assert!(
            (compute_next_backoff(&policy, 1, 1.0, 0.123_456, 0.5) - 1.2469).abs() < f64::EPSILON
        );
    }
}
