//! Process-wide autonomous DAG-run driver registry and background execution
//! loops (`ExecutionPlanKind::Graph` via `heterarchy-dag-engine`).
//!
//! Each launched or resumed DAG run executes inside a tracked Tokio task
//! owned by [`DagRunAutonomousDriverRegistry`] with single-flight protection per
//! `dag_run_id`, cooperative [`CancellationToken`] pause/abort, and zero locks
//! held across `.await`.

pub(crate) mod anchor;
pub(crate) mod context;
pub(crate) mod dag_graph;

use std::collections::BTreeMap;
use std::future::Future;
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};
use std::time::Duration;

use heterarchy_contracts::OrchestrationRunStatus;
use heterarchy_orchestration_operations::{DagRunRecord, DagRunState};
use heterarchy_orchestration_runtime::DagRunRuntimeDispatcher;
use heterarchy_orchestration_runtime::dag_run_autonomous::CoordinatorSynthesisDisposition;
use heterarchy_orchestration_runtime::execution_supervisor::LocalProcessRunner;
use tokio::sync::Notify;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use uuid::Uuid;

use crate::ApiError;
use crate::wire::dag_run::DagRunWire;

const MAX_RETAINED_DRIVER_ENTRIES: usize = 256;
const MAX_RETAINED_LAUNCH_REPLAYS: usize = 512;

/// Live background driver execution state for one DAG run.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DagRunDriverStatus {
    Running,
    Paused,
    Idle,
}

impl DagRunDriverStatus {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Running => "RUNNING",
            Self::Paused => "PAUSED",
            Self::Idle => "IDLE",
        }
    }
}

/// Execution style accepted by `POST /v1/workspaces/{workspace_id}/dag-runs/launch`.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DagRunExecutionStyle {
    Autonomous,
    StagedDagWaves,
    ManualRoster,
}

impl DagRunExecutionStyle {
    /// Parse an optional wire `executionStyle` token, defaulting `None` to `Autonomous`.
    ///
    /// # Errors
    /// Rejects unrecognized execution style tokens.
    pub(crate) fn parse_optional(raw: Option<&str>) -> Result<Self, ApiError> {
        match raw.map(str::trim) {
            None | Some("AUTONOMOUS") => Ok(Self::Autonomous),
            Some("STAGED_DAG_WAVES") => Ok(Self::StagedDagWaves),
            Some("MANUAL_ROSTER") => Ok(Self::ManualRoster),
            _ => Err(ApiError::Runtime(
                heterarchy_orchestration_runtime::RuntimeError::InvalidInput,
            )),
        }
    }
}

#[derive(Debug)]
struct DagRunDriverEntry {
    generation: u64,
    status: DagRunDriverStatus,
    lifecycle_state: Option<OrchestrationRunStatus>,
    terminal_disposition: Option<CoordinatorSynthesisDisposition>,
    cancellation: Option<CancellationToken>,
    completed: Option<Arc<Notify>>,
    touched_order: u64,
}

#[derive(Debug, Default)]
struct RegistryState {
    next_generation: u64,
    next_order: u64,
    runs: BTreeMap<Uuid, DagRunDriverEntry>,
    launch_replays: BTreeMap<(Uuid, Uuid), (Uuid, u64)>,
}

impl RegistryState {
    fn next_order(&mut self) -> u64 {
        self.next_order = self.next_order.saturating_add(1);
        self.next_order
    }

    fn evict_idle_if_needed(&mut self) {
        if self.runs.len() <= MAX_RETAINED_DRIVER_ENTRIES {
            return;
        }
        let oldest_idle = self
            .runs
            .iter()
            .filter(|(_, entry)| {
                entry.status == DagRunDriverStatus::Idle && entry.cancellation.is_none()
            })
            .min_by_key(|(_, entry)| entry.touched_order)
            .map(|(&id, _)| id);
        if let Some(id) = oldest_idle {
            self.runs.remove(&id);
        }
    }

    fn evict_replays_if_needed(&mut self) {
        if self.launch_replays.len() <= MAX_RETAINED_LAUNCH_REPLAYS {
            return;
        }
        let oldest = self
            .launch_replays
            .iter()
            .min_by_key(|(_, (_, order))| *order)
            .map(|(&key, _)| key);
        if let Some(key) = oldest {
            self.launch_replays.remove(&key);
        }
    }
}

/// Process-wide owner of background DAG-run driver tasks, cooperative
/// cancellation tokens, status/disposition projections, and launch replay cache.
#[derive(Debug, Clone)]
pub(crate) struct DagRunAutonomousDriverRegistry {
    accepting: Arc<AtomicBool>,
    state: Arc<Mutex<RegistryState>>,
    tasks: TaskTracker,
}

impl DagRunAutonomousDriverRegistry {
    #[must_use]
    pub(crate) fn new() -> Self {
        Self {
            accepting: Arc::new(AtomicBool::new(true)),
            state: Arc::new(Mutex::new(RegistryState::default())),
            tasks: TaskTracker::new(),
        }
    }

    /// Look up an idempotent `(workspace_id, launch_request_id) -> dag_run_id` replay entry.
    #[must_use]
    pub(crate) fn lookup_launch_replay(
        &self,
        workspace_id: Uuid,
        request_id: Uuid,
    ) -> Option<Uuid> {
        let guard = self.state.lock().ok()?;
        guard
            .launch_replays
            .get(&(workspace_id, request_id))
            .map(|&(run_id, _)| run_id)
    }

    /// Record `(workspace_id, launch_request_id) -> dag_run_id` for idempotent replays.
    pub(crate) fn record_launch_replay(
        &self,
        workspace_id: Uuid,
        request_id: Uuid,
        dag_run_id: Uuid,
    ) {
        if let Ok(mut guard) = self.state.lock() {
            let order = guard.next_order();
            guard
                .launch_replays
                .insert((workspace_id, request_id), (dag_run_id, order));
            guard.evict_replays_if_needed();
        }
    }

    /// Update the live Wave 3 lifecycle state projection (`REPLAN_REQUESTED` / `HUMAN_REVIEW`)
    /// for an active run without mutating durable Postgres state constraints.
    pub(crate) fn set_lifecycle_state(
        &self,
        dag_run_id: Uuid,
        state: Option<OrchestrationRunStatus>,
    ) {
        if let Ok(mut guard) = self.state.lock() {
            let order = guard.next_order();
            let entry = guard
                .runs
                .entry(dag_run_id)
                .or_insert_with(|| DagRunDriverEntry {
                    generation: 0,
                    status: DagRunDriverStatus::Idle,
                    lifecycle_state: None,
                    terminal_disposition: None,
                    cancellation: None,
                    completed: None,
                    touched_order: order,
                });
            entry.lifecycle_state = state;
            entry.touched_order = order;
        }
    }

    /// Project a [`DagRunRecord`] onto [`DagRunWire`], overlaying active Wave 3
    /// `REPLAN_REQUESTED` or `HUMAN_REVIEW` driver states when the durable row is `ACTIVE`,
    /// along with any bound Organization `team_id`.
    #[must_use]
    pub(crate) fn project_run_wire_with_team(
        &self,
        run: &DagRunRecord,
        team: Option<heterarchy_orchestration_operations::organization::DagRunTeamRef>,
    ) -> DagRunWire {
        let mut wire = DagRunWire::from(run).with_team(team);
        if run.state() == DagRunState::Active
            && let Ok(guard) = self.state.lock()
            && let Some(entry) = guard.runs.get(&run.dag_run_id())
            && let Some(
                override_status @ (OrchestrationRunStatus::ReplanRequested
                | OrchestrationRunStatus::HumanReview),
            ) = entry.lifecycle_state
        {
            override_status.as_str().clone_into(&mut wire.state);
        }
        wire
    }

    /// Project the live `(DagRunDriverStatus, Option<CoordinatorSynthesisDisposition>)` from
    /// in-memory driver state without synthesizing a fallback disposition before event tags
    /// are inspected.
    #[must_use]
    pub(crate) fn status_and_disposition(
        &self,
        dag_run_id: Uuid,
        run_state: DagRunState,
    ) -> (DagRunDriverStatus, Option<CoordinatorSynthesisDisposition>) {
        let Ok(guard) = self.state.lock() else {
            return (DagRunDriverStatus::Idle, None);
        };
        let Some(entry) = guard.runs.get(&dag_run_id) else {
            return (DagRunDriverStatus::Idle, None);
        };
        if entry.status == DagRunDriverStatus::Running {
            return (DagRunDriverStatus::Running, None);
        }
        if run_state.is_terminal() {
            return (DagRunDriverStatus::Idle, entry.terminal_disposition);
        }
        if entry.status == DagRunDriverStatus::Paused {
            return (DagRunDriverStatus::Paused, None);
        }
        (entry.status, entry.terminal_disposition)
    }

    /// Start one single-flight background driver for `dag_run_id`.
    ///
    /// Returns `Ok(true)` if a fresh driver task was spawned, `Ok(false)` if a
    /// driver for `dag_run_id` is already `RUNNING` (idempotent no-op).
    ///
    /// # Errors
    /// Returns [`ApiError::Unavailable`] when shutdown admission stop is active
    /// or the registry lock is poisoned.
    pub(crate) fn spawn_driver<F, Fut>(&self, dag_run_id: Uuid, work: F) -> Result<bool, ApiError>
    where
        F: FnOnce(CancellationToken) -> Fut + Send + 'static,
        Fut: Future<Output = Option<CoordinatorSynthesisDisposition>> + Send + 'static,
    {
        if !self.accepting.load(Ordering::Acquire) {
            return Err(ApiError::Unavailable);
        }
        let (generation, token, completed) = {
            let mut guard = self.state.lock().map_err(|_| ApiError::Unavailable)?;
            if !self.accepting.load(Ordering::Acquire) {
                return Err(ApiError::Unavailable);
            }
            if guard
                .runs
                .get(&dag_run_id)
                .is_some_and(|entry| entry.status == DagRunDriverStatus::Running)
            {
                return Ok(false);
            }
            guard.next_generation = guard.next_generation.saturating_add(1);
            let generation = guard.next_generation;
            let order = guard.next_order();
            let token = CancellationToken::new();
            let completed = Arc::new(Notify::new());
            guard.runs.insert(
                dag_run_id,
                DagRunDriverEntry {
                    generation,
                    status: DagRunDriverStatus::Running,
                    lifecycle_state: None,
                    terminal_disposition: None,
                    cancellation: Some(token.clone()),
                    completed: Some(Arc::clone(&completed)),
                    touched_order: order,
                },
            );
            guard.evict_idle_if_needed();
            (generation, token, completed)
        };

        let registry_state = Arc::clone(&self.state);
        let _tracked = self.tasks.spawn(async move {
            let mut finish_guard = DriverFinishGuard {
                state: registry_state,
                dag_run_id,
                generation,
                completed,
                terminal_disposition: None,
            };
            let disposition = work(token).await;
            finish_guard.terminal_disposition = disposition;
            drop(finish_guard);
        });
        Ok(true)
    }

    /// Cooperatively pause an active driver for `dag_run_id`, cancelling any
    /// in-flight supervised turn so it returns to `WAKE_QUEUED` while keeping
    /// `run.state == ACTIVE` and setting driver status to `PAUSED`.
    pub(crate) async fn pause_driver(
        &self,
        dag_run_id: Uuid,
        dispatcher: &DagRunRuntimeDispatcher<LocalProcessRunner>,
        wait_budget: Duration,
    ) {
        let (token, completed) = {
            let mut guard = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let order = guard.next_order();
            let entry = guard
                .runs
                .entry(dag_run_id)
                .or_insert_with(|| DagRunDriverEntry {
                    generation: 0,
                    status: DagRunDriverStatus::Paused,
                    lifecycle_state: None,
                    terminal_disposition: None,
                    cancellation: None,
                    completed: None,
                    touched_order: order,
                });
            entry.status = DagRunDriverStatus::Paused;
            entry.touched_order = order;
            (entry.cancellation.clone(), entry.completed.clone())
        };
        if let Some(cancel_token) = token {
            cancel_token.cancel();
        }
        let _ = dispatcher
            .pause_and_wait_inflight_run(dag_run_id, wait_budget)
            .await;
        if let Some(notify) = completed {
            let _ = tokio::time::timeout(
                wait_budget,
                wait_until_driver_exits(&self.state, dag_run_id, &notify),
            )
            .await;
        }
    }

    /// Cooperatively cancel and await any active driver and in-flight turns for
    /// an aborted DAG run, marking driver status `IDLE`.
    pub(crate) async fn cancel_and_wait_driver(
        &self,
        dag_run_id: Uuid,
        dispatcher: &DagRunRuntimeDispatcher<LocalProcessRunner>,
        wait_budget: Duration,
    ) {
        let (token, completed) = {
            let mut guard = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let order = guard.next_order();
            if let Some(entry) = guard.runs.get_mut(&dag_run_id) {
                entry.status = DagRunDriverStatus::Idle;
                entry.lifecycle_state = None;
                entry.touched_order = order;
                (entry.cancellation.clone(), entry.completed.clone())
            } else {
                (None, None)
            }
        };
        if let Some(cancel_token) = token {
            cancel_token.cancel();
        }
        let _ = dispatcher
            .cancel_and_wait_inflight_run(dag_run_id, wait_budget)
            .await;
        if let Some(notify) = completed {
            let _ = tokio::time::timeout(
                wait_budget,
                wait_until_driver_exits(&self.state, dag_run_id, &notify),
            )
            .await;
        }
    }

    /// Stop admitting new autonomous drivers and signal cancellation for all active drivers.
    pub(crate) fn stop_admission(&self, dispatcher: &DagRunRuntimeDispatcher<LocalProcessRunner>) {
        self.accepting.store(false, Ordering::Release);
        let active: Vec<(Uuid, CancellationToken)> = {
            let mut guard = self
                .state
                .lock()
                .unwrap_or_else(std::sync::PoisonError::into_inner);
            let mut items = Vec::new();
            for (&run_id, entry) in &mut guard.runs {
                if let Some(token) = entry.cancellation.clone() {
                    items.push((run_id, token));
                }
                if entry.status == DagRunDriverStatus::Running {
                    entry.status = DagRunDriverStatus::Idle;
                }
            }
            items
        };
        for (run_id, token) in active {
            token.cancel();
            let _ = dispatcher.cancel_inflight_run(run_id);
        }
    }

    /// Close and await all tracked background autonomous driver tasks during shutdown.
    pub(crate) async fn drain(&self) {
        self.tasks.close();
        self.tasks.wait().await;
    }

    /// Wait cooperatively for a running background driver of `dag_run_id` to finish
    /// (or return early if `cancellation` fires), then return its recorded terminal
    /// disposition if present.
    pub(crate) async fn wait_for_driver_completion(
        &self,
        dag_run_id: Uuid,
        cancellation: &CancellationToken,
    ) -> Option<CoordinatorSynthesisDisposition> {
        let notify = {
            let guard = self.state.lock().ok()?;
            guard
                .runs
                .get(&dag_run_id)
                .and_then(|entry| entry.completed.clone())
        };
        if let Some(notify) = notify {
            tokio::select! {
                () = cancellation.cancelled() => return None,
                () = wait_until_driver_exits(&self.state, dag_run_id, &notify) => {}
            }
        }
        self.state
            .lock()
            .ok()
            .and_then(|guard| guard.runs.get(&dag_run_id)?.terminal_disposition)
    }
}

struct DriverFinishGuard {
    state: Arc<Mutex<RegistryState>>,
    dag_run_id: Uuid,
    generation: u64,
    completed: Arc<Notify>,
    terminal_disposition: Option<CoordinatorSynthesisDisposition>,
}

impl Drop for DriverFinishGuard {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.state.lock() {
            let order = guard.next_order();
            if let Some(entry) = guard.runs.get_mut(&self.dag_run_id)
                && entry.generation == self.generation
            {
                if entry.status == DagRunDriverStatus::Running {
                    entry.status = DagRunDriverStatus::Idle;
                }
                if let Some(disposition) = self.terminal_disposition {
                    entry.terminal_disposition = Some(disposition);
                }
                entry.cancellation = None;
                entry.completed = None;
                entry.touched_order = order;
            }
        }
        self.completed.notify_waiters();
    }
}

async fn wait_until_driver_exits(
    state: &Arc<Mutex<RegistryState>>,
    dag_run_id: Uuid,
    notify: &Arc<Notify>,
) {
    loop {
        let notified = notify.notified();
        tokio::pin!(notified);
        notified.as_mut().enable();
        let still_present = state.lock().is_ok_and(|guard| {
            guard.runs.get(&dag_run_id).is_some_and(|entry| {
                entry
                    .completed
                    .as_ref()
                    .is_some_and(|active| Arc::ptr_eq(active, notify))
            })
        });
        if !still_present {
            return;
        }
        notified.await;
    }
}
