//! The Organization governance driver: a 5 s ticker gated on the Broker
//! owner, and the operator `advance` route, both running the global recall
//! signal scan and then each due Team's steps through the Runtime, in the
//! contract's order: release a leader below the leader line, the signal
//! step, the recall (close, then plan its opinion and ballot turns), then
//! the successor selection. Every step runs inside the driver's task
//! tracker (a disconnected `advance` client cannot orphan a claimed turn)
//! and every catalog job of the driver waits for admission, bounded by the
//! driver's stop token, so a dispatched turn is never dropped because the
//! catalog slots are busy. Claimed governance turns run as tracked tasks:
//! the runner call holds no catalog job, and only its result is recorded
//! afterwards. The Operations claim bounds dispatched turns to
//! `MAX_TURNS_IN_FLIGHT` system-wide; a FAILED or LOST turn gets one more
//! attempt; a run that never started releases its turn to PENDING.
//!
//! The first owned tick sweeps every DISPATCHED turn to LOST before anything
//! is launched; each owned tick then marks LOST the turns past their
//! timeout and grace. Runs of LOST and cancelled turns get a best-effort
//! runner cancel. Each tick scans for recall signals once, then visits
//! every due Team, starting one Team later than the previous tick, and
//! claims at most one turn per Team, first attempts before retries. A
//! step with nothing due logs nothing. At
//! shutdown the stop token fires before catalog admission stops: a turn
//! still running is abandoned with a best-effort cancel and stays
//! DISPATCHED until the next owner's boot sweep marks it LOST.

use std::sync::Arc;
use std::sync::atomic::{AtomicUsize, Ordering};

use forge_domain::TimestampMillis;
use heterarchy_orchestration_operations::organization::governance::{DispatchedTurn, PendingTurn};
use heterarchy_orchestration_operations::organization::{OrganizationError, OrganizationId};
use heterarchy_orchestration_runtime::RuntimeError;
use heterarchy_orchestration_runtime::organization::succession::{
    GovernanceDecided, GovernanceDriverStep, GovernanceOpened, GovernanceTurnLaunch,
    PreparedGovernanceTurn, TurnRunResult, cancel_governance_run, run_governance_turn,
};
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::{debug, warn};
use uuid::Uuid;

use crate::{ApiError, BackendState, current_timestamp_millis};

/// Due Teams read per page.
const TEAMS_PER_PAGE: u32 = 256;
/// Due steps one `advance` runs at most: release, open, plan and launch or
/// decide.
const ADVANCE_STEPS: usize = 4;

/// Tracked governance tasks, the stop token, the boot-sweep latch and the
/// tick rotation.
#[derive(Debug, Clone)]
pub(crate) struct OrgGovernanceDriver {
    tasks: TaskTracker,
    stop: CancellationToken,
    /// Set once the boot sweep committed; held while it runs so that no
    /// turn is launched before it.
    swept: Arc<tokio::sync::Mutex<bool>>,
    rotation: Arc<AtomicUsize>,
}

impl OrgGovernanceDriver {
    pub(crate) fn new() -> Self {
        Self {
            tasks: TaskTracker::new(),
            stop: CancellationToken::new(),
            swept: Arc::new(tokio::sync::Mutex::new(false)),
            rotation: Arc::new(AtomicUsize::new(0)),
        }
    }

    /// Stop launching and recording; in-flight turns are abandoned.
    pub(crate) fn stop(&self) {
        self.stop.cancel();
    }

    /// Stop, then wait for every tracked task.
    pub(crate) async fn drain(&self) {
        self.stop.cancel();
        self.tasks.close();
        self.tasks.wait().await;
    }
}

/// What the due steps of one Team did.
#[derive(Debug, Default)]
pub(crate) struct Advanced {
    pub(crate) leader_released: bool,
    pub(crate) opened: Option<GovernanceOpened>,
    pub(crate) launched: Vec<Uuid>,
    pub(crate) skipped: Vec<Uuid>,
    pub(crate) decided: Option<GovernanceDecided>,
}

/// The wall clock, read inside a catalog job once it is admitted: a wait
/// for admission never ages the time a step records.
fn job_now() -> Result<TimestampMillis, RuntimeError> {
    current_timestamp_millis()
        .ok()
        .and_then(|millis| TimestampMillis::new(millis).ok())
        .ok_or_else(|| RuntimeError::Io(std::io::Error::other("system clock is unavailable")))
}

/// Run the signal scan and then a Team's due steps inside the driver's
/// task tracker and wait for them; the steps finish even if the caller
/// goes away.
pub(crate) async fn advance_tracked(
    state: &BackendState,
    organization_id: OrganizationId,
    team_id: Uuid,
) -> Result<Result<Advanced, OrganizationError>, ApiError> {
    let owned = state.clone();
    state
        .org_governance
        .tasks
        .spawn(async move {
            if let Err(error) = scan(&owned).await? {
                return Ok(Err(error));
            }
            advance_team(&owned, organization_id, team_id, ADVANCE_STEPS, usize::MAX).await
        })
        .await
        .map_err(|_| ApiError::Unavailable)?
}

/// The global recall signal scan, before any Team step.
async fn scan(state: &BackendState) -> Result<Result<u64, OrganizationError>, ApiError> {
    let recorded = state
        .run_driver_catalog(&state.org_governance.stop, |runtime| {
            runtime.scan_recall_signals(job_now()?)
        })
        .await?;
    if let Ok(recorded @ 1..) = recorded {
        debug!(recorded, "recall signals recorded");
    }
    Ok(recorded)
}

/// Run up to `max_steps` due steps of a Team, claiming at most
/// `max_claims` turns; goes on after a release or an opening, stops after
/// a launch, a decision or an idle step. No step takes or alters an act.
async fn advance_team(
    state: &BackendState,
    organization_id: OrganizationId,
    team_id: Uuid,
    max_steps: usize,
    max_claims: usize,
) -> Result<Result<Advanced, OrganizationError>, ApiError> {
    let driver = &state.org_governance;
    let mut advanced = Advanced::default();
    for _ in 0..max_steps {
        let stepped = match state
            .run_driver_catalog(&driver.stop, move |runtime| {
                runtime.governance_driver_step(organization_id, team_id, job_now()?)
            })
            .await?
        {
            Ok(stepped) => stepped,
            Err(error) => return Ok(Err(error)),
        };
        cancel_runs(state, stepped.cancelled_runs.iter().copied()).await;
        match stepped.step {
            GovernanceDriverStep::LeaderReleased => advanced.leader_released = true,
            GovernanceDriverStep::Opened(opened) => advanced.opened = Some(opened),
            GovernanceDriverStep::Launch(turns) => {
                launch(state, turns, max_claims, &mut advanced).await?;
                break;
            }
            GovernanceDriverStep::Decided(decided) => {
                advanced.decided = Some(decided);
                break;
            }
            GovernanceDriverStep::Idle => break,
        }
    }
    Ok(Ok(advanced))
}

/// Best-effort runner cancel of runs no longer awaited.
async fn cancel_runs(state: &BackendState, runs: impl Iterator<Item = Uuid>) {
    let runner_addr = state.process_runner.runner_addr();
    for run_id in runs {
        cancel_governance_run(runner_addr, run_id).await;
    }
}

/// Prepare and launch PENDING turns until `max_claims` are claimed or the
/// in-flight bound is reached. Nothing is launched before the boot sweep.
async fn launch(
    state: &BackendState,
    turns: Vec<PendingTurn>,
    max_claims: usize,
    advanced: &mut Advanced,
) -> Result<(), ApiError> {
    let driver = &state.org_governance;
    if driver.stop.is_cancelled() || !ensure_swept(state).await {
        return Ok(());
    }
    for pending in turns {
        if advanced.launched.len() >= max_claims {
            break;
        }
        let runner = state.process_runner.clone();
        let prepared = state
            .run_driver_catalog(&driver.stop, move |runtime| {
                runtime.prepare_governance_turn(&pending, &runner, job_now()?)
            })
            .await?;
        match prepared {
            Ok(GovernanceTurnLaunch::Launch(prepared)) => {
                advanced.launched.push(pending.turn_id);
                spawn_turn(state, *prepared);
            }
            Ok(GovernanceTurnLaunch::Skipped(code)) => {
                debug!(turn_id = %pending.turn_id, code, "governance turn skipped");
                advanced.skipped.push(pending.turn_id);
            }
            Ok(GovernanceTurnLaunch::Busy) => break,
            Ok(GovernanceTurnLaunch::NotClaimed) => {}
            Err(error) => {
                warn!(turn_id = %pending.turn_id, %error, "governance turn not prepared");
            }
        }
    }
    Ok(())
}

/// Run one claimed turn with nothing held, then record its result through
/// a job that waits for admission.
fn spawn_turn(state: &BackendState, prepared: PreparedGovernanceTurn) {
    let state = state.clone();
    let driver = state.org_governance.clone();
    let runner_addr = state.process_runner.runner_addr();
    driver.tasks.spawn(async move {
        let PreparedGovernanceTurn { turn, request } = prepared;
        let run_id = turn.run_id();
        let result = tokio::select! {
            biased;
            () = driver.stop.cancelled() => {
                cancel_governance_run(runner_addr, run_id).await;
                return;
            }
            result = run_governance_turn(runner_addr, &request) => result,
        };
        // The run may still be going (a dropped connection or a timeout):
        // cancel it before the FAILED turn can be re-claimed.
        if result.may_still_run() {
            cancel_governance_run(runner_addr, run_id).await;
        }
        record(&state, &driver.stop, turn, result).await;
    });
}

async fn record(
    state: &BackendState,
    stop: &CancellationToken,
    turn: DispatchedTurn,
    result: TurnRunResult,
) {
    let turn_id = turn.turn_id();
    match state
        .run_driver_catalog(stop, move |runtime| {
            runtime.record_governance_turn(turn, result, job_now()?)
        })
        .await
    {
        Ok(Ok(recorded)) => debug!(%turn_id, ?recorded, "governance turn recorded"),
        Ok(Err(error)) => warn!(%turn_id, %error, "governance turn result rejected"),
        Err(error) => warn!(%turn_id, ?error, "governance turn result not recorded"),
    }
}

/// Run the boot sweep once per process, before the first launch; the
/// caller is the Broker owner. `false` while it has not committed.
async fn ensure_swept(state: &BackendState) -> bool {
    let mut swept = state.org_governance.swept.lock().await;
    if !*swept {
        *swept = lose(state, true).await;
    }
    *swept
}

/// Mark DISPATCHED turns LOST (every one at boot, otherwise those past
/// their timeout and grace) and cancel their runs; `false` when nothing
/// committed.
async fn lose(state: &BackendState, boot: bool) -> bool {
    let stop = &state.org_governance.stop;
    let lost = match state
        .run_driver_catalog(stop, move |runtime| {
            let at = job_now()?;
            if boot {
                runtime.sweep_lost_governance_turns(at)
            } else {
                runtime.expire_overdue_governance_turns(at)
            }
        })
        .await
    {
        Ok(Ok(lost)) => lost,
        Ok(Err(error)) => {
            warn!(%error, boot, "governance turn sweep rejected");
            return false;
        }
        Err(error) => {
            warn!(?error, boot, "governance turn sweep failed");
            return false;
        }
    };
    for (turn_id, _) in &lost {
        debug!(%turn_id, boot, "governance turn lost");
    }
    cancel_runs(state, lost.into_iter().map(|(_, run_id)| run_id)).await;
    true
}

/// Every due Team, in `(organization, team)` order.
async fn due_teams(state: &BackendState) -> Result<Vec<(OrganizationId, Uuid)>, ApiError> {
    let stop = &state.org_governance.stop;
    let mut teams = Vec::new();
    let mut after = None;
    loop {
        let page = state
            .run_driver_catalog(stop, move |runtime| {
                runtime.governance_driver_teams(after, TEAMS_PER_PAGE)
            })
            .await?;
        let full = page.len() == usize::try_from(TEAMS_PER_PAGE).unwrap_or(usize::MAX);
        after = page.last().copied();
        teams.extend(page);
        if !full {
            return Ok(teams);
        }
    }
}

async fn tick(state: &BackendState, stop: &CancellationToken) {
    if state.runtime.ensure_broker_owner().await.is_err() || !ensure_swept(state).await {
        return;
    }
    lose(state, false).await;
    match scan(state).await {
        Ok(Ok(_)) => {}
        Ok(Err(error)) => debug!(%error, "recall signal scan rejected"),
        Err(error) => debug!(?error, "recall signal scan failed"),
    }
    let Ok(mut teams) = due_teams(state).await else {
        return;
    };
    if !teams.is_empty() {
        let start = state
            .org_governance
            .rotation
            .fetch_add(1, Ordering::Relaxed)
            % teams.len();
        teams.rotate_left(start);
    }
    for (organization_id, team_id) in teams {
        if stop.is_cancelled() {
            break;
        }
        // One step per Team per tick, so a Team whose step keeps failing
        // logs at most one warning per tick.
        match advance_team(state, organization_id, team_id, 1, 1).await {
            Ok(Ok(_)) => {}
            Ok(Err(error)) => debug!(%team_id, %error, "governance step rejected"),
            Err(error) if stop.is_cancelled() => {
                debug!(%team_id, ?error, "governance step stopped");
            }
            Err(error) => warn!(
                organization_id = %organization_id.into_uuid(),
                %team_id,
                ?error,
                "governance step failed"
            ),
        }
    }
}

/// The 5 s governance ticker. Like the leadership ticker, its
/// first Broker owner check, and so the boot sweep, runs one period after
/// boot rather than at once.
pub(crate) fn spawn_org_governance_ticker(
    state: BackendState,
    stop: CancellationToken,
) -> tokio::task::JoinHandle<()> {
    tokio::spawn(async move {
        let mut ticker = tokio::time::interval(std::time::Duration::from_secs(5));
        ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
        ticker.tick().await;
        loop {
            tokio::select! {
                biased;
                () = stop.cancelled() => break,
                _ = ticker.tick() => tick(&state, &stop).await,
            }
        }
    })
}
