//! Full quiescence barrier tracking the four orthogonal in-flight counters that
//! must drain to zero before a run may transition to `REPLAN_REQUESTED`.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};
use std::time::Duration;

use heterarchy_contracts::RuntimePolicy;
use serde::{Deserialize, Serialize};
use thiserror::Error;
use tokio::sync::Notify;

/// Default full quiescence wait timeout (`15s`, matching `10s` term grace + `5s` reap wait).
pub const DEFAULT_QUIESCENCE_TIMEOUT: Duration = Duration::from_secs(15);

/// Compute the full quiescence timeout from [`RuntimePolicy`] grace and reap durations.
#[must_use]
pub const fn default_quiescence_timeout_from_policy(policy: &RuntimePolicy) -> Duration {
    Duration::from_millis(
        policy
            .quiescence_term_grace_ms
            .saturating_add(policy.quiescence_reap_wait_ms),
    )
}

/// Point-in-time snapshot of all four orthogonal quiescence counters for a run.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default, Serialize, Deserialize)]
pub struct QuiescenceSnapshot {
    pub in_flight_turns: usize,
    pub pending_claims: usize,
    pub active_child_pids: usize,
    pub uncommitted_intents: usize,
}

impl QuiescenceSnapshot {
    /// Returns `true` if and only if all four counters have drained to zero.
    #[must_use]
    pub const fn is_quiescent(self) -> bool {
        self.in_flight_turns == 0
            && self.pending_claims == 0
            && self.active_child_pids == 0
            && self.uncommitted_intents == 0
    }

    /// Total number of active tracked items across all four counters.
    #[must_use]
    pub const fn total_active(self) -> usize {
        self.in_flight_turns
            .saturating_add(self.pending_claims)
            .saturating_add(self.active_child_pids)
            .saturating_add(self.uncommitted_intents)
    }
}

/// Fail-closed timeout returned when a run does not drain to full quiescence in time.
///
/// Callers MUST transition the run to `OrchestrationRunStatus::HumanReview` rather than
/// proceeding with an unsafe mid-flight replan.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
#[error(
    "run failed to reach full quiescence within {timeout_ms}ms \
     (in_flight_turns={}, pending_claims={}, active_child_pids={}, uncommitted_intents={})",
    snapshot.in_flight_turns,
    snapshot.pending_claims,
    snapshot.active_child_pids,
    snapshot.uncommitted_intents
)]
pub struct QuiescenceTimeoutError {
    pub timeout_ms: u64,
    pub snapshot: QuiescenceSnapshot,
}

impl QuiescenceTimeoutError {
    #[must_use]
    pub const fn timeout(&self) -> Duration {
        Duration::from_millis(self.timeout_ms)
    }

    #[must_use]
    pub const fn snapshot(&self) -> QuiescenceSnapshot {
        self.snapshot
    }
}

/// Orthogonal activity class tracked by [`QuiescenceTracker`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum QuiescenceCounterKind {
    InFlightTurn,
    PendingClaim,
    ActiveChildPid,
    UncommittedIntent,
}

#[derive(Debug, Default)]
struct QuiescenceInner {
    in_flight_turns: AtomicUsize,
    pending_claims: AtomicUsize,
    active_child_pids: AtomicUsize,
    uncommitted_intents: AtomicUsize,
    quiescent_notify: Notify,
}

impl QuiescenceInner {
    fn counter(&self, kind: QuiescenceCounterKind) -> &AtomicUsize {
        match kind {
            QuiescenceCounterKind::InFlightTurn => &self.in_flight_turns,
            QuiescenceCounterKind::PendingClaim => &self.pending_claims,
            QuiescenceCounterKind::ActiveChildPid => &self.active_child_pids,
            QuiescenceCounterKind::UncommittedIntent => &self.uncommitted_intents,
        }
    }

    fn snapshot(&self) -> QuiescenceSnapshot {
        QuiescenceSnapshot {
            in_flight_turns: self.in_flight_turns.load(Ordering::SeqCst),
            pending_claims: self.pending_claims.load(Ordering::SeqCst),
            active_child_pids: self.active_child_pids.load(Ordering::SeqCst),
            uncommitted_intents: self.uncommitted_intents.load(Ordering::SeqCst),
        }
    }

    fn decrement_and_notify(&self, kind: QuiescenceCounterKind) {
        let counter = self.counter(kind);
        let _ = counter.fetch_update(Ordering::SeqCst, Ordering::SeqCst, |current| {
            current.checked_sub(1)
        });
        if self.snapshot().is_quiescent() {
            self.quiescent_notify.notify_waiters();
        }
    }
}

/// RAII token holding one increment on a [`QuiescenceTracker`] counter.
///
/// Dropping or unwinding past this guard always decrements the tracked counter
/// and notifies any barrier waiter once all four counters reach zero.
#[derive(Debug)]
#[must_use = "dropping a QuiescenceGuard immediately releases its tracked counter"]
pub struct QuiescenceGuard {
    inner: Option<Arc<QuiescenceInner>>,
    kind: QuiescenceCounterKind,
}

impl QuiescenceGuard {
    /// Returns which orthogonal counter this guard holds.
    #[must_use]
    pub const fn kind(&self) -> QuiescenceCounterKind {
        self.kind
    }

    /// Explicitly release this guard before scope exit.
    pub fn release(mut self) {
        if let Some(inner) = self.inner.take() {
            inner.decrement_and_notify(self.kind);
        }
    }
}

impl Drop for QuiescenceGuard {
    fn drop(&mut self) {
        if let Some(inner) = self.inner.take() {
            inner.decrement_and_notify(self.kind);
        }
    }
}

/// Per-run quiescence barrier tracker for safe `REPLAN_REQUESTED` transitions.
///
/// Tracks four orthogonal counters (`in_flight_turns`, `pending_claims`,
/// `active_child_pids`, `uncommitted_intents`) using panic-safe RAII guards.
#[derive(Debug, Clone, Default)]
pub struct QuiescenceTracker {
    inner: Arc<QuiescenceInner>,
}

impl QuiescenceTracker {
    #[must_use]
    pub fn new() -> Self {
        Self::default()
    }

    fn acquire_guard(&self, kind: QuiescenceCounterKind) -> QuiescenceGuard {
        self.inner.counter(kind).fetch_add(1, Ordering::SeqCst);
        QuiescenceGuard {
            inner: Some(Arc::clone(&self.inner)),
            kind,
        }
    }

    /// Track an active LLM/worker turn until the returned RAII guard is dropped.
    pub fn track_in_flight_turn(&self) -> QuiescenceGuard {
        self.acquire_guard(QuiescenceCounterKind::InFlightTurn)
    }

    /// Track a pending distributed/local claim until the returned RAII guard is dropped.
    pub fn track_pending_claim(&self) -> QuiescenceGuard {
        self.acquire_guard(QuiescenceCounterKind::PendingClaim)
    }

    /// Track an active child process PID until the returned RAII guard is dropped.
    pub fn track_active_child_pid(&self) -> QuiescenceGuard {
        self.acquire_guard(QuiescenceCounterKind::ActiveChildPid)
    }

    /// Track an uncommitted handoff/mutation intent until the returned RAII guard is dropped.
    pub fn track_uncommitted_intent(&self) -> QuiescenceGuard {
        self.acquire_guard(QuiescenceCounterKind::UncommittedIntent)
    }

    /// Capture the current snapshot of all four orthogonal quiescence counters.
    #[must_use]
    pub fn snapshot(&self) -> QuiescenceSnapshot {
        self.inner.snapshot()
    }

    /// Returns `true` if and only if all four tracked counters are currently zero.
    #[must_use]
    pub fn is_quiescent(&self) -> bool {
        self.snapshot().is_quiescent()
    }

    /// Wait until all four quiescence counters drain to zero, failing closed after `timeout`.
    ///
    /// # Errors
    /// Returns [`QuiescenceTimeoutError`] containing the exact non-zero [`QuiescenceSnapshot`]
    /// if the run fails to drain within `timeout`.
    pub async fn await_quiescence(&self, timeout: Duration) -> Result<(), QuiescenceTimeoutError> {
        if self.is_quiescent() {
            return Ok(());
        }
        let wait_for_zero = async {
            loop {
                let notified = self.inner.quiescent_notify.notified();
                tokio::pin!(notified);
                notified.as_mut().enable();
                if self.is_quiescent() {
                    return;
                }
                notified.await;
            }
        };
        tokio::time::timeout(timeout, wait_for_zero)
            .await
            .map_err(|_| QuiescenceTimeoutError {
                timeout_ms: u64::try_from(timeout.as_millis()).unwrap_or(u64::MAX),
                snapshot: self.snapshot(),
            })
    }

    /// Alias for [`Self::await_quiescence`] matching the full quiescence barrier contract.
    ///
    /// # Errors
    /// Returns [`QuiescenceTimeoutError`] if any counter remains non-zero after `timeout`.
    pub async fn await_full_quiescence(
        &self,
        timeout: Duration,
    ) -> Result<(), QuiescenceTimeoutError> {
        self.await_quiescence(timeout).await
    }

    /// Wait for full quiescence using [`DEFAULT_QUIESCENCE_TIMEOUT`] (`15s`).
    ///
    /// # Errors
    /// Returns [`QuiescenceTimeoutError`] if any counter remains non-zero after `15s`.
    pub async fn await_default_quiescence(&self) -> Result<(), QuiescenceTimeoutError> {
        self.await_quiescence(DEFAULT_QUIESCENCE_TIMEOUT).await
    }
}

/// Wait on `tracker` for full quiescence across all four counters up to `timeout`.
///
/// # Errors
/// Returns [`QuiescenceTimeoutError`] carrying the exact non-zero [`QuiescenceSnapshot`]
/// when the timeout elapses before all counters reach zero.
pub async fn await_full_quiescence(
    tracker: &QuiescenceTracker,
    timeout: Duration,
) -> Result<(), QuiescenceTimeoutError> {
    tracker.await_quiescence(timeout).await
}
