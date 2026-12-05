//! Synchronous RAII guards enforcing single-flight member dispatch and
//! drop-safe `WORKING` turn recovery when caller futures panic or abort.

use std::collections::BTreeMap;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use forge_domain::WorkspaceId;
use heterarchy_orchestration_operations::{
    ExecutionAttemptKey, FailOrSuspendSwarmTurnCommand, LaunchLedgerState, OperationsCatalog,
    SwarmTurnFailureDisposition,
};
use tokio::sync::Notify;
use uuid::Uuid;

use crate::execution_supervisor::ExecutionCancellation;

use super::super::SwarmDispatchError;

#[derive(Debug, Clone)]
pub(super) struct InflightTurnEntry {
    pub(super) cancellation: ExecutionCancellation,
    pub(super) completed: Arc<Notify>,
    pub(super) prepared_snapshot_id: Arc<Mutex<Option<Uuid>>>,
    pub(super) requeue_on_cancel: Arc<AtomicBool>,
}

impl InflightTurnEntry {
    pub(super) fn prepared_snapshot_id(&self) -> Option<Uuid> {
        self.prepared_snapshot_id
            .lock()
            .ok()
            .and_then(|guard| *guard)
    }

    pub(super) fn mark_requeue_on_cancel(&self) {
        self.requeue_on_cancel.store(true, Ordering::Release);
    }
}

pub(super) type InflightMembersMap = Arc<Mutex<BTreeMap<(Uuid, Uuid), InflightTurnEntry>>>;

pub(super) struct InflightMemberGuard {
    inflight: InflightMembersMap,
    key: (Uuid, Uuid),
    completed: Arc<Notify>,
    prepared_snapshot_id: Arc<Mutex<Option<Uuid>>>,
    requeue_on_cancel: Arc<AtomicBool>,
}

impl InflightMemberGuard {
    pub(super) fn try_acquire(
        inflight: &InflightMembersMap,
        swarm_run_id: Uuid,
        member_id: Uuid,
    ) -> Result<(Self, ExecutionCancellation), SwarmDispatchError> {
        let key = (swarm_run_id, member_id);
        let cancellation = ExecutionCancellation::new();
        let completed = Arc::new(Notify::new());
        let prepared_snapshot_id = Arc::new(Mutex::new(None));
        let requeue_on_cancel = Arc::new(AtomicBool::new(false));
        let mut guard = inflight
            .lock()
            .map_err(|_| SwarmDispatchError::InflightGuardPoisoned)?;
        if guard.contains_key(&key) {
            return Err(SwarmDispatchError::MemberAlreadyInFlight {
                swarm_run_id,
                member_id,
            });
        }
        guard.insert(
            key,
            InflightTurnEntry {
                cancellation: cancellation.clone(),
                completed: Arc::clone(&completed),
                prepared_snapshot_id: Arc::clone(&prepared_snapshot_id),
                requeue_on_cancel: Arc::clone(&requeue_on_cancel),
            },
        );
        drop(guard);
        Ok((
            Self {
                inflight: Arc::clone(inflight),
                key,
                completed,
                prepared_snapshot_id,
                requeue_on_cancel,
            },
            cancellation,
        ))
    }

    pub(super) fn record_prepared_snapshot_id(&self, snapshot_id: Uuid) {
        if let Ok(mut guard) = self.prepared_snapshot_id.lock() {
            *guard = Some(snapshot_id);
        }
    }

    pub(super) fn requeue_on_cancel(&self) -> bool {
        self.requeue_on_cancel.load(Ordering::Acquire)
    }
}

impl Drop for InflightMemberGuard {
    fn drop(&mut self) {
        let removed = self.inflight.lock().ok().and_then(|mut guard| {
            let matches_current = guard
                .get(&self.key)
                .is_some_and(|entry| Arc::ptr_eq(&entry.completed, &self.completed));
            matches_current.then(|| guard.remove(&self.key)).flatten()
        });
        if let Some(entry) = removed {
            entry.completed.notify_waiters();
        } else {
            self.completed.notify_waiters();
        }
    }
}

pub(super) fn inflight_entry_still_present(
    inflight: &InflightMembersMap,
    key: (Uuid, Uuid),
    completed: &Arc<Notify>,
) -> bool {
    inflight.lock().is_ok_and(|guard| {
        guard
            .get(&key)
            .is_some_and(|entry| Arc::ptr_eq(&entry.completed, completed))
    })
}

pub(super) async fn wait_for_inflight_entry_removal(
    inflight: &InflightMembersMap,
    key: (Uuid, Uuid),
    completed: &Arc<Notify>,
) {
    loop {
        let notified = completed.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        if !inflight_entry_still_present(inflight, key, completed) {
            return;
        }
        notified.await;
    }
}

/// Synchronous RAII safety net armed immediately after `claim_and_seal_snapshot` transitions a
/// member into `WORKING`. If the supervision task panics, fails before catalog reconciliation, or
/// is aborted during Tokio runtime shutdown, `Drop` synchronously transitions the member out of
/// `WORKING` (`Prepared`/`NotStarted` -> `TransientRetry`, `Spawned`/other -> `Stopped`) while
/// preserving `committed_seen_seq`.
pub(in crate::swarm_dispatcher) struct WorkingTurnDropGuard {
    operations: Arc<Mutex<OperationsCatalog>>,
    workspace_id: WorkspaceId,
    swarm_run_id: Uuid,
    member_id: Uuid,
    snapshot_id: Uuid,
    attempt_key: ExecutionAttemptKey,
    dispatched_at_ms: i64,
    armed: bool,
}

impl WorkingTurnDropGuard {
    pub(in crate::swarm_dispatcher) fn arm(
        operations: Arc<Mutex<OperationsCatalog>>,
        workspace_id: WorkspaceId,
        swarm_run_id: Uuid,
        member_id: Uuid,
        snapshot_id: Uuid,
        attempt_key: ExecutionAttemptKey,
        dispatched_at_ms: i64,
    ) -> Self {
        Self {
            operations,
            workspace_id,
            swarm_run_id,
            member_id,
            snapshot_id,
            attempt_key,
            dispatched_at_ms,
            armed: true,
        }
    }

    pub(super) const fn disarm(&mut self) {
        self.armed = false;
    }
}

impl Drop for WorkingTurnDropGuard {
    fn drop(&mut self) {
        if !self.armed {
            return;
        }
        let Ok(mut catalog) = self.operations.lock() else {
            return;
        };
        let (disposition, observed_at_ms) =
            match catalog.get_assignment_execution_snapshot(self.attempt_key) {
                Ok(Some((_, ledger))) => {
                    let disp = if matches!(
                        ledger.state(),
                        LaunchLedgerState::Prepared | LaunchLedgerState::NotStarted { .. }
                    ) {
                        SwarmTurnFailureDisposition::TransientRetry
                    } else {
                        SwarmTurnFailureDisposition::Stopped
                    };
                    (disp, ledger.updated_at_ms().max(self.dispatched_at_ms))
                }
                _ => (SwarmTurnFailureDisposition::Stopped, self.dispatched_at_ms),
            };
        let _ = catalog.fail_or_suspend_swarm_member_turn(FailOrSuspendSwarmTurnCommand {
            workspace_id: self.workspace_id,
            swarm_run_id: self.swarm_run_id,
            member_id: self.member_id,
            expected_snapshot_id: self.snapshot_id,
            disposition,
            consume_turn: false,
            observed_at_ms,
        });
    }
}
