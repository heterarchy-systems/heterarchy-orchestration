//! Engine contracts for orphaned discussion run recovery: slot lifecycle, supervisor
//! reclamation, orphan projection/flush, and unresolved Runner attempt refusal.

use std::sync::atomic::{AtomicBool, AtomicUsize, Ordering};

use heterarchy_discussion_engine::discussion::store::DiscussionStore;
use heterarchy_discussion_engine::discussion_pg_params;
use serde_json::{Value, json};
use tokio::sync::broadcast;

use super::*;
use crate::discussion::store::AttemptIdentity;
use crate::discussion::wire::{
    DiscussionAppliedPersonasWire, DiscussionSessionResponse, DiscussionStatus,
    DiscussionStreamDoneWire, DiscussionStreamSignal, ResumeDiscussionRequest,
};

const WAIT_LIMIT: Duration = Duration::from_secs(30);
const FINAL_STANCE_PHASE_ID: &str = "epoch-1:phase_4_final_stance";

/// Bounded polling for a condition another task settles.
async fn wait_until(what: &str, mut ready: impl FnMut() -> TestResult<bool>) -> TestResult {
    let deadline = tokio::time::Instant::now() + WAIT_LIMIT;
    loop {
        if ready()? {
            return Ok(());
        }
        if tokio::time::Instant::now() >= deadline {
            return Err(format!("timed out waiting for {what}").into());
        }
        tokio::time::sleep(Duration::from_millis(10)).await;
    }
}

async fn notified_within(notify: &Notify, what: &str) -> TestResult {
    tokio::time::timeout(WAIT_LIMIT, notify.notified())
        .await
        .map_err(|_| format!("timed out waiting for {what}"))?;
    Ok(())
}

/// The durable session row exactly as SQLite holds it, bypassing every runtime projection.
#[derive(Debug, Clone, PartialEq, Eq)]
struct DurableRow {
    status: String,
    revision: u64,
    run_generation: u64,
}

fn durable_row(dir: &Path, session_id: &str) -> TestResult<Option<DurableRow>> {
    let db = DiscussionStore::test_db_for_data_root(dir)?;
    let row = db.query_row_opt(
        "SELECT status, revision, run_generation FROM discussion_sessions WHERE session_id = ?1",
        discussion_pg_params![session_id],
        |row| {
            Ok((
                row.get::<_, String>(0)?,
                row.get::<_, i64>(1)?,
                row.get::<_, i64>(2)?,
            ))
        },
    )?;
    let Some((status, revision, run_generation)) = row else {
        return Ok(None);
    };
    Ok(Some(DurableRow {
        status,
        revision: u64::try_from(revision)?,
        run_generation: u64::try_from(run_generation)?,
    }))
}

fn required_row(dir: &Path, session_id: &str) -> TestResult<DurableRow> {
    Ok(durable_row(dir, session_id)?.ok_or("missing durable session row")?)
}

fn session_row_count(dir: &Path) -> TestResult<i64> {
    let db = DiscussionStore::test_db_for_data_root(dir)?;
    Ok(db.query_row(
        "SELECT COUNT(*) FROM discussion_sessions",
        discussion_pg_params![],
        |row| row.get(0),
    )?)
}

/// `(run_id, state)` of every Runner attempt the session registered.
fn attempt_rows(dir: &Path, session_id: &str) -> TestResult<Vec<(String, String)>> {
    let db = DiscussionStore::test_db_for_data_root(dir)?;
    Ok(db.query_rows(
        "SELECT run_id, state FROM discussion_step_attempts WHERE session_id = ?1 ORDER BY created_at_ms, run_id",
        discussion_pg_params![session_id],
        |row| Ok((row.get(0)?, row.get(1)?)),
    )?)
}

fn attempt_state(dir: &Path, session_id: &str, run_id: &str) -> TestResult<String> {
    attempt_rows(dir, session_id)?
        .into_iter()
        .find(|(id, _)| id == run_id)
        .map(|(_, state)| state)
        .ok_or_else(|| format!("missing attempt {run_id}").into())
}

/// Drain a live subscription up to its `done`, returning the last snapshot published before it.
async fn next_done(
    rx: &mut broadcast::Receiver<DiscussionStreamSignal>,
) -> TestResult<(Option<DiscussionSessionResponse>, DiscussionStreamDoneWire)> {
    let deadline = tokio::time::Instant::now() + WAIT_LIMIT;
    let mut last_snapshot = None;
    loop {
        let signal = tokio::time::timeout_at(deadline, rx.recv())
            .await
            .map_err(|_| "timed out waiting for a live done signal")?;
        match signal {
            Ok(DiscussionStreamSignal::Snapshot(snapshot)) => last_snapshot = Some(*snapshot),
            Ok(DiscussionStreamSignal::Done(done)) => return Ok((last_snapshot, done)),
            Ok(DiscussionStreamSignal::LiveEvent(_))
            | Err(broadcast::error::RecvError::Lagged(_)) => {}
            Err(broadcast::error::RecvError::Closed) => {
                return Err("discussion channel closed before done".into());
            }
        }
    }
}

fn done_frame(frames: &[(String, Value)]) -> TestResult<&Value> {
    Ok(&frames
        .iter()
        .find(|(event, _)| event == "done")
        .ok_or("missing done SSE frame")?
        .1)
}

async fn post_json(
    addr: SocketAddr,
    token: &str,
    path: &str,
    body: &Value,
) -> TestResult<(StatusCode, Value)> {
    http_json(addr, "POST", path, Some(token), Some(body)).await
}

async fn create_session(addr: SocketAddr, token: &str, payload: &Value) -> TestResult<String> {
    let (status, created) = post_json(addr, token, "/v1/discussions", payload).await?;
    assert_eq!(status, StatusCode::CREATED, "{created}");
    Ok(created["sessionId"]
        .as_str()
        .ok_or("missing sessionId")?
        .to_owned())
}

async fn get_session(addr: SocketAddr, token: &str, session_id: &str) -> TestResult<Value> {
    let (status, body) = http_json(
        addr,
        "GET",
        &format!("/v1/discussions/{session_id}"),
        Some(token),
        None,
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{body}");
    Ok(body)
}

/// The frames a subscriber gets once the run is over. The run itself is awaited with the bounded
/// poll (a slot that is no longer `running` is either released or an orphan projection), so the
/// fixture's fixed SSE read deadline only ever covers the terminal snapshot and `done`.
async fn stream_until_done(
    state: &BackendState,
    addr: SocketAddr,
    token: &str,
    session_id: &str,
) -> TestResult<Vec<(String, Value)>> {
    wait_until("the run to leave its running slot", || {
        Ok(state.discussion_manager.slot_kind_for_test(session_id) != Some("running"))
    })
    .await?;
    collect_sse_until_done(addr, &format!("/v1/discussions/{session_id}/stream"), token).await
}

async fn stop_backend(
    shutdown: &CancellationToken,
    server: tokio::task::JoinHandle<std::io::Result<()>>,
    state: &BackendState,
) -> TestResult {
    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}

fn immediate(reply: impl Into<String>) -> MockRunnerReply {
    MockRunnerReply::Immediate {
        reply: reply.into(),
        emit_live_thinking: false,
    }
}

fn speaks_as(prompt: &str, seat: &str) -> bool {
    prompt.contains(&format!("participantId: {seat}"))
        || prompt.contains(&format!("참가자: {seat}"))
}

fn multiparty_payload() -> Value {
    let seat = |id: &str, name: &str, role: &str| {
        json!({
            "participantId": id, "displayName": name, "role": role,
            "provider": "codex", "modelId": "gpt-6.1-sol", "effect": "high"
        })
    };
    json!({
        "requestId": "recovery-multiparty",
        "goal": "Compare policy alternatives",
        "participants": [
            seat("seat-a", "A", "debater"),
            seat("seat-b", "B", "debater"),
            seat("moderator", "Moderator", "moderator")
        ]
    })
}

/// Minimal valid envelope for every multi-party phase (one issue, unanimous support).
fn multiparty_reply(prompt: &str) -> String {
    let envelope = if prompt.contains("단계: phase_2_issue_structuring") {
        json!({ "issues": [{
            "issueId": "issue-1", "title": "Tradeoff", "category": "missing_evidence",
            "description": "Compare the evidence", "status": "active", "priority": 1,
            "sourceTurnSeqs": [1, 2]
        }], "assignments": [] })
    } else if prompt.contains("단계: phase_3_5_resolution_draft") {
        json!({ "drafts": [{
            "issueId": "issue-1", "revision": 1, "statement": "Provisional conclusion",
            "citedTurns": [1, 2]
        }] })
    } else if prompt.contains("단계: phase_4_final_stance") {
        json!({ "finalStances": [{ "issueId": "issue-1", "revision": 1, "stance": "support" }] })
    } else if prompt.contains("단계: phase_5_synthesis") {
        json!({ "terminationReason": "goal_met", "issueOutcomes": [{
            "issueId": "issue-1", "revision": 1, "summary": "Conclusion",
            "proposedGrade": "unanimous_consensus"
        }] })
    } else {
        json!({ "claims": [], "finalStances": [] })
    };
    format!("Participant reply\n```heterarchy-discussion-json\n{envelope}\n```")
}

/// How the Runner double answers `POST /v1/runs/{id}/cancel`.
#[derive(Clone, Copy)]
enum CancelProbe {
    /// `cancelled = false`: the Runner positively has no such run.
    ConfirmAbsent,
    /// `cancelled = true`: the run was still active when probed.
    StillActive,
    ServerError,
    /// The connection closes without any HTTP response.
    NoResponse,
}

#[derive(Clone)]
struct ProbeRunnerShared {
    calls: Arc<Mutex<Vec<RecordedRunnerCall>>>,
    cancel_calls: Arc<Mutex<Vec<String>>>,
    cancel_probe: Arc<Mutex<CancelProbe>>,
    healthy: Arc<AtomicBool>,
}

/// Runner double with a boot-qualified `/healthz`, a scriptable cancel verdict and the shared
/// streaming turn fixture, so one process covers both recovery probes and real turns.
struct ProbeRunner {
    addr: SocketAddr,
    shared: ProbeRunnerShared,
    stop: CancellationToken,
}

impl ProbeRunner {
    fn set_cancel_probe(&self, probe: CancelProbe) -> TestResult {
        *self
            .shared
            .cancel_probe
            .lock()
            .map_err(|_| "cancel probe lock poisoned")? = probe;
        Ok(())
    }

    fn cancel_count(&self, run_id: &str) -> TestResult<usize> {
        Ok(self
            .shared
            .cancel_calls
            .lock()
            .map_err(|_| "cancel calls lock poisoned")?
            .iter()
            .filter(|id| *id == run_id)
            .count())
    }

    fn turn_count(&self) -> TestResult<usize> {
        Ok(self
            .shared
            .calls
            .lock()
            .map_err(|_| "calls lock poisoned")?
            .len())
    }
}

impl Drop for ProbeRunner {
    fn drop(&mut self) {
        self.stop.cancel();
    }
}

async fn start_probe_runner<F>(boot_id: &'static str, handler: F) -> TestResult<ProbeRunner>
where
    F: Fn(usize, &RecordedRunnerCall) -> MockRunnerReply + Send + Sync + 'static,
{
    let listener = TcpListener::bind("127.0.0.1:0").await?;
    let addr = listener.local_addr()?;
    let shared = ProbeRunnerShared {
        calls: Arc::new(Mutex::new(Vec::new())),
        cancel_calls: Arc::new(Mutex::new(Vec::new())),
        cancel_probe: Arc::new(Mutex::new(CancelProbe::ConfirmAbsent)),
        healthy: Arc::new(AtomicBool::new(true)),
    };
    let stop = CancellationToken::new();
    let (shared_ref, stop_ref) = (shared.clone(), stop.clone());
    let handler = Arc::new(handler);
    let turn_counter = Arc::new(Mutex::new(0_usize));
    tokio::spawn(async move {
        loop {
            let accepted = tokio::select! {
                () = stop_ref.cancelled() => break,
                accepted = listener.accept() => accepted,
            };
            let Ok((socket, _)) = accepted else { break };
            tokio::spawn(serve_probe_runner_conn(
                socket,
                boot_id,
                shared_ref.clone(),
                Arc::clone(&handler),
                Arc::clone(&turn_counter),
            ));
        }
    });
    Ok(ProbeRunner { addr, shared, stop })
}

async fn serve_probe_runner_conn<F>(
    mut socket: TcpStream,
    boot_id: &'static str,
    shared: ProbeRunnerShared,
    handler: Arc<F>,
    turn_counter: Arc<Mutex<usize>>,
) where
    F: Fn(usize, &RecordedRunnerCall) -> MockRunnerReply + Send + Sync + 'static,
{
    let Ok((method, path, body)) = read_http_req(&mut socket).await else {
        return;
    };
    if method == "POST" && path == "/v1/runs/stream" {
        serve_mock_stream_run(&mut socket, shared.calls, handler, turn_counter, &body).await;
        return;
    }
    let reply = if method == "GET" && path == "/healthz" {
        shared.healthy.load(Ordering::SeqCst).then(|| {
            (
                "200 OK",
                json!({
                    "status": "ok", "service": "heterarchy-runner", "boot_id": boot_id,
                    "active_runs": 0, "max_concurrent_runs": 4
                }),
            )
        })
    } else if let Some(run_id) = path
        .strip_prefix("/v1/runs/")
        .and_then(|rest| rest.strip_suffix("/cancel"))
    {
        if let Ok(mut guard) = shared.cancel_calls.lock() {
            guard.push(run_id.to_owned());
        }
        match shared.cancel_probe.lock().map(|probe| *probe) {
            Ok(CancelProbe::ConfirmAbsent) => {
                Some(("200 OK", json!({ "run_id": run_id, "cancelled": false })))
            }
            Ok(CancelProbe::StillActive) => {
                Some(("200 OK", json!({ "run_id": run_id, "cancelled": true })))
            }
            Ok(CancelProbe::ServerError) => Some((
                "500 Internal Server Error",
                json!({ "code": "RUNNER_INTERNAL", "message": "cancel probe failed" }),
            )),
            Ok(CancelProbe::NoResponse) | Err(_) => None,
        }
    } else {
        Some((
            "404 Not Found",
            json!({ "code": "NOT_FOUND", "message": "unknown runner route" }),
        ))
    };
    if let Some((status, body)) = reply {
        let body = body.to_string();
        let response = format!(
            "HTTP/1.1 {status}\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{body}",
            body.len()
        );
        let _ = socket.write_all(response.as_bytes()).await;
    }
    let _ = socket.shutdown().await;
}

/// Seed a `running` legacy session with one registered attempt; the backend warm-up reconciles
/// it to a non-running session whose attempt is `unknown`, exactly like a restart mid-turn.
fn seed_interrupted_attempt(
    dir: &Path,
    session_id: &str,
    run_id: &str,
    runner_instance_id: &str,
) -> TestResult {
    let seat = |id: &str| DiscussionSeatSpecWire {
        id: id.to_owned(),
        label: None,
        provider: heterarchy_orchestration_runtime::execution_supervisor::RunnerProvider::Codex,
        model_id: id.to_owned(),
        effect: "high".to_owned(),
        attached_skills: Vec::new(),
        assistant_count: 0,
        assistant: None,
    };
    let steps: Vec<DiscussionStepWire> = [
        (0, DiscussionParticipantRole::A),
        (1, DiscussionParticipantRole::B),
    ]
    .into_iter()
    .map(|(step_index, role)| DiscussionStepWire {
        step_index,
        round: 1,
        role,
        opening: true,
        blind_parallel: false,
        convergence_gate: false,
        is_steering: false,
        short_label: format!("seat {step_index}"),
        title: format!("seat {step_index}"),
        instruction: "의견을 제시하라".to_owned(),
        status: DiscussionStepStatus::Pending,
    })
    .collect();
    let mut store = DiscussionStore::open(dir, 1_700_000_000_000)?;
    let record = store.create_session(&NewSessionRecord {
        session_id,
        request_id: &format!("req-{session_id}"),
        title: "Unknown attempt recovery",
        goal: "Resume after an unconfirmed runner attempt",
        preset_id: "standard-debate",
        harness_version: "2026.11.1",
        workspace_id: None,
        workspace_name: None,
        workspace_path: None,
        models: &DiscussionModelsWire {
            a: seat("gpt-6.2-sol"),
            moderator: seat("gpt-6.2-astra"),
            b: seat("gpt-6.2-sol"),
            c: None,
            d: None,
            e: None,
        },
        attached_skills: &[],
        skill_instructions: &[],
        image_paths: &[],
        personas: &DiscussionAppliedPersonasWire::default(),
        enable_web_search: false,
        enable_ui_mockups: false,
        round_counter: 1,
        max_rounds: 2,
        round1_mode: None,
        steps: &steps,
        now_ms: 1_700_000_000_000,
    })?;
    let attempt = AttemptIdentity {
        step_id: record.step_ids[0].clone(),
        run_id: run_id.to_owned(),
        runner_instance_id: runner_instance_id.to_owned(),
    };
    store.register_attempt(&record.run_fence(), &attempt, None, 1_700_000_000_001)?;
    Ok(())
}

/// Park a live run as an orphan: its own terminal write and every reconcile fail, so the slot
/// stays `orphaned` over a durable `running` row until a later command flushes it.
async fn orphan_running_session(
    state: &BackendState,
    addr: SocketAddr,
    token: &str,
    session_id: &str,
) -> TestResult {
    let manager = &state.discussion_manager;
    manager.arm_test_fault("fail:finish_fenced_run");
    manager.arm_test_fault("fail:reconcile_orphan_run");
    let (status, body) = post_json(
        addr,
        token,
        &format!("/v1/discussions/{session_id}/stop"),
        &json!({}),
    )
    .await?;
    manager.disarm_test_fault("fail:finish_fenced_run");
    manager.disarm_test_fault("fail:reconcile_orphan_run");
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(manager.slot_kind_for_test(session_id), Some("orphaned"));
    Ok(())
}

// 1. A panicking worker never strands the run: the supervisor settles the row, frees the slot
//    and tells live subscribers the run is over.
#[tokio::test]
async fn worker_panic_settles_the_row_frees_the_slot_and_emits_done() -> TestResult {
    let dir = TempDir::create("discussion-recovery-worker-panic")?;
    let first_started = Arc::new(Notify::new());
    let release_first = Arc::new(Notify::new());
    let (started_ref, release_ref) = (Arc::clone(&first_started), Arc::clone(&release_first));
    let runner = MockRunnerServer::start(move |call_idx, _| {
        if call_idx == 0 {
            MockRunnerReply::HoldUntilReleased {
                notify_started: Arc::clone(&started_ref),
                release: Arc::clone(&release_ref),
                reply: "1차 의견".to_owned(),
            }
        } else {
            immediate(format!("후속 의견 {call_idx}"))
        }
    })
    .await?;
    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;
    let manager = state.discussion_manager.clone();

    let sid = create_session(addr, &token, &sample_create_payload("워커 패닉 회수")).await?;
    notified_within(&first_started, "the first turn to reach the runner").await?;
    let mut live = manager
        .subscribe(&sid)
        .await
        .map_err(|error| format!("subscribe failed: {error:?}"))?;
    assert_eq!(live.initial.status, DiscussionStatus::Running);
    assert_eq!(manager.slot_kind_for_test(&sid), Some("running"));

    manager.arm_test_fault("panic:main_turn");
    release_first.notify_one();
    let (last_snapshot, done) = next_done(&mut live.rx).await?;

    assert_eq!(done.session_id, sid);
    assert_ne!(done.status, DiscussionStatus::Running);
    let last_snapshot = last_snapshot.ok_or("done was published without a final snapshot")?;
    assert_eq!(last_snapshot.status, done.status);
    assert_eq!(last_snapshot.revision, done.revision);
    assert!(last_snapshot.active_step.is_none());

    wait_until("the panicked run to release its slot", || {
        Ok(manager.slot_kind_for_test(&sid).is_none())
    })
    .await?;
    let row = required_row(dir.path(), &sid)?;
    assert_eq!(json!(row.status), json!(done.status));
    assert_eq!(row.revision, done.revision);
    assert!(
        !manager.test_fault_active("panic:main_turn"),
        "the injected panic must have fired inside the worker"
    );

    // A subscriber arriving after the fact is told the same terminal state.
    let frames = stream_until_done(&state, addr, &token, &sid).await?;
    assert_eq!(done_frame(&frames)?["status"], json!(done.status));

    drop(live);
    stop_backend(&shutdown, server, &state).await
}

// 2. A worker that returns normally without persisting its terminal state is reclaimed by the
//    supervisor; when even the reconcile keeps failing the slot stays `orphaned` and subscribers
//    still get a projected non-running snapshot plus `done`.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn unsettled_worker_exit_is_reclaimed_or_parked_as_orphan_with_projected_done() -> TestResult
{
    let dir = TempDir::create("discussion-recovery-unsettled-exit")?;
    let seat_a_started = Arc::new(Notify::new());
    let release_seat_a = Arc::new(Notify::new());
    let (started_ref, release_ref) = (Arc::clone(&seat_a_started), Arc::clone(&release_seat_a));
    // seat-b's opening always fails, which sends the phase into its `needs_response` pause; seat-a
    // is held so the test can subscribe before the batch (and therefore the run) ends.
    let runner = MockRunnerServer::start(move |_, call| {
        if !call.prompt.contains("단계: phase_1_opening") {
            return immediate(multiparty_reply(&call.prompt));
        }
        if speaks_as(&call.prompt, "seat-b") {
            return MockRunnerReply::StreamTextPreviewThenFail {
                text_preview: "partial opening".to_owned(),
                reasoning_summary: String::new(),
                diagnostic: "provider crashed".to_owned(),
            };
        }
        MockRunnerReply::HoldUntilReleased {
            notify_started: Arc::clone(&started_ref),
            release: Arc::clone(&release_ref),
            reply: multiparty_reply(&call.prompt),
        }
    })
    .await?;
    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;
    let manager = state.discussion_manager.clone();
    // The pause write is the worker's only terminal write on this path.
    manager.arm_test_fault("fail:participant_pause");

    // 2a. Reconcile works: the supervisor settles the run the worker left behind.
    let reclaimed = create_session(addr, &token, &multiparty_payload()).await?;
    notified_within(&seat_a_started, "seat-a's opening to reach the runner").await?;
    let mut live = manager
        .subscribe(&reclaimed)
        .await
        .map_err(|error| format!("subscribe failed: {error:?}"))?;
    release_seat_a.notify_one();
    let (last_snapshot, done) = next_done(&mut live.rx).await?;
    drop(live);
    assert_ne!(done.status, DiscussionStatus::Running);
    assert_eq!(
        last_snapshot
            .ok_or("missing reclaimed snapshot")?
            .pause_reason,
        None,
        "the worker's own pause write must not have happened"
    );
    wait_until("the reclaimed run to release its slot", || {
        Ok(manager.slot_kind_for_test(&reclaimed).is_none())
    })
    .await?;
    let row = required_row(dir.path(), &reclaimed)?;
    assert_eq!(json!(row.status), json!(done.status));
    assert_eq!(row.revision, done.revision);

    // 2b. Reconcile keeps failing: bounded retries, then an `orphaned` slot over a `running` row.
    manager.arm_test_fault("fail:reconcile_orphan_run");
    let parked = create_session(addr, &token, &multiparty_payload()).await?;
    notified_within(
        &seat_a_started,
        "the second seat-a opening to reach the runner",
    )
    .await?;
    let mut live = manager
        .subscribe(&parked)
        .await
        .map_err(|error| format!("subscribe failed: {error:?}"))?;
    release_seat_a.notify_one();
    let (last_snapshot, done) = next_done(&mut live.rx).await?;
    drop(live);
    let projected = last_snapshot.ok_or("missing projected snapshot")?;
    assert_ne!(done.status, DiscussionStatus::Running);
    assert_eq!(projected.status, done.status);
    assert!(projected.active_step.is_none());
    assert!(projected.active_steps.is_empty());
    assert_eq!(manager.slot_kind_for_test(&parked), Some("orphaned"));
    let row = required_row(dir.path(), &parked)?;
    assert_eq!(row.status, "running", "nothing could be written durably");
    assert_eq!(row.revision, done.revision);
    assert_eq!(
        get_session(addr, &token, &parked).await?["status"],
        json!(done.status)
    );

    // Once storage works again a stop command flushes the orphan for real.
    manager.disarm_test_fault("fail:reconcile_orphan_run");
    manager.disarm_test_fault("fail:participant_pause");
    let (status, stopped) = post_json(
        addr,
        &token,
        &format!("/v1/discussions/{parked}/stop"),
        &json!({}),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{stopped}");
    assert_ne!(stopped["status"], "running");
    assert_eq!(manager.slot_kind_for_test(&parked), None);
    assert_ne!(required_row(dir.path(), &parked)?.status, "running");

    stop_backend(&shutdown, server, &state).await
}

// 3. One panicking Phase 4 seat does not discard its sibling's committed work, and the
//    interrupted session stays resumable.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn final_stance_sibling_panic_keeps_completed_seat_and_stays_resumable() -> TestResult {
    let dir = TempDir::create("discussion-recovery-phase4-panic")?;
    let draft_started = Arc::new(Notify::new());
    let release_draft = Arc::new(Notify::new());
    let (started_ref, release_ref) = (Arc::clone(&draft_started), Arc::clone(&release_draft));
    let draft_held = AtomicBool::new(false);
    // The Phase 3.5 draft is the last call before the Phase 4 batch: holding it lets the test arm
    // the seat fault for exactly that batch.
    let runner = MockRunnerServer::start(move |_, call| {
        if call.prompt.contains("단계: phase_3_5_resolution_draft")
            && !draft_held.swap(true, Ordering::SeqCst)
        {
            return MockRunnerReply::HoldUntilReleased {
                notify_started: Arc::clone(&started_ref),
                release: Arc::clone(&release_ref),
                reply: multiparty_reply(&call.prompt),
            };
        }
        immediate(multiparty_reply(&call.prompt))
    })
    .await?;
    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;
    let manager = state.discussion_manager.clone();
    let stance_calls = |seat: &str| -> TestResult<usize> {
        Ok(runner
            .calls
            .lock()
            .map_err(|_| "calls lock poisoned")?
            .iter()
            .filter(|call| {
                call.prompt.contains("단계: phase_4_final_stance") && speaks_as(&call.prompt, seat)
            })
            .count())
    };

    let sid = create_session(addr, &token, &multiparty_payload()).await?;
    notified_within(&draft_started, "the resolution draft to reach the runner").await?;
    manager.arm_test_fault("panic:parallel_seat:seat-b");
    release_draft.notify_one();
    let frames = stream_until_done(&state, addr, &token, &sid).await?;
    assert_eq!(done_frame(&frames)?["status"], "partial");
    wait_until("the interrupted run to release its slot", || {
        Ok(manager.slot_kind_for_test(&sid).is_none())
    })
    .await?;
    assert!(
        !manager.test_fault_active("panic:parallel_seat:seat-b"),
        "the injected seat panic must have fired"
    );

    let interrupted = get_session(addr, &token, &sid).await?;
    assert_eq!(interrupted["status"], "partial");
    assert_eq!(required_row(dir.path(), &sid)?.status, "partial");
    let stance_attrs: Vec<&Value> = interrupted["turnAttributions"]
        .as_array()
        .ok_or("missing turnAttributions")?
        .iter()
        .filter(|attr| attr["phaseId"] == FINAL_STANCE_PHASE_ID)
        .collect();
    assert_eq!(stance_attrs.len(), 1, "{stance_attrs:?}");
    assert_eq!(stance_attrs[0]["participantId"], "seat-a");
    let kept_turn_seq = stance_attrs[0]["turnSeq"].clone();
    let turns = interrupted["turns"].as_array().ok_or("missing turns")?;
    assert!(
        turns.iter().any(|turn| turn["turnSeq"] == kept_turn_seq),
        "seat-a's committed final stance turn must survive the sibling panic"
    );
    let stances = interrupted["finalStances"]
        .as_array()
        .ok_or("missing finalStances")?;
    assert_eq!(stances.len(), 1, "{stances:?}");
    assert_eq!(stances[0]["participantId"], "seat-a");
    assert_eq!(stances[0]["stance"], "support");
    assert_eq!((stance_calls("seat-a")?, stance_calls("seat-b")?), (1, 0));

    let (status, resumed) = post_json(
        addr,
        &token,
        &format!("/v1/discussions/{sid}/resume"),
        &json!({}),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{resumed}");
    assert_eq!(resumed["status"], "running");
    stream_until_done(&state, addr, &token, &sid).await?;
    let finished = get_session(addr, &token, &sid).await?;
    assert_eq!(
        finished["status"], "completed",
        "{}",
        finished["unavailableMessage"]
    );
    let mut stance_seats: Vec<&str> = finished["finalStances"]
        .as_array()
        .ok_or("missing finalStances")?
        .iter()
        .filter_map(|stance| stance["participantId"].as_str())
        .collect();
    stance_seats.sort_unstable();
    assert_eq!(stance_seats, ["seat-a", "seat-b"]);
    assert!(
        finished["turnAttributions"]
            .as_array()
            .ok_or("missing turnAttributions")?
            .iter()
            .any(|attr| attr["participantId"] == "seat-a" && attr["turnSeq"] == kept_turn_seq),
        "resume must keep seat-a's original final stance turn"
    );
    assert_eq!(
        (stance_calls("seat-a")?, stance_calls("seat-b")?),
        (1, 1),
        "resume re-asks only the seat that never answered"
    );

    stop_backend(&shutdown, server, &state).await
}

// 4. A run id is cancellable from the moment it is registered, even if the worker dies before
//    the Runner ever acknowledged the turn.
#[tokio::test]
async fn panic_before_started_event_still_cancels_the_registered_main_run() -> TestResult {
    let dir = TempDir::create("discussion-recovery-pre-started-panic")?;
    let runner =
        MockRunnerServer::start(|call_idx, _| immediate(format!("의견 {call_idx}"))).await?;
    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;
    state.discussion_manager.arm_test_fault("panic:main_turn");

    let sid = create_session(addr, &token, &sample_create_payload("Started 이전 패닉")).await?;
    let frames = stream_until_done(&state, addr, &token, &sid).await?;
    assert_ne!(done_frame(&frames)?["status"], "running");

    assert!(
        runner
            .calls
            .lock()
            .map_err(|_| "calls lock poisoned")?
            .is_empty(),
        "the worker died before any Runner stream, so no Started event ever existed"
    );
    let cancelled = runner
        .cancelled_runs
        .lock()
        .map_err(|_| "cancel lock poisoned")?
        .clone();
    assert_eq!(cancelled.len(), 1, "{cancelled:?}");
    let registered = attempt_rows(dir.path(), &sid)?;
    assert!(
        registered.iter().any(|(run_id, _)| *run_id == cancelled[0]),
        "cancelled {cancelled:?} must be the registered main-turn run among {registered:?}"
    );

    stop_backend(&shutdown, server, &state).await
}

// 5. A create refused at the run permit leaves nothing behind.
#[tokio::test]
async fn create_rejected_at_the_run_permit_leaves_no_slot_or_row() -> TestResult {
    let dir = TempDir::create("discussion-recovery-permit-rejection")?;
    let runner = MockRunnerServer::start(|call_idx, _| {
        immediate(format!("[DEBATE_STATUS: CONCLUDED]\n결론 {call_idx}"))
    })
    .await?;
    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;
    let manager = state.discussion_manager.clone();

    let held = manager.hold_all_run_permits_for_test();
    assert!(!held.is_empty());
    let (status, body) = post_json(
        addr,
        &token,
        "/v1/discussions",
        &sample_create_payload("permit 거부"),
    )
    .await?;
    assert_eq!(status, StatusCode::SERVICE_UNAVAILABLE, "{body}");
    assert_eq!(body["code"], "ORCHESTRATION_CAPACITY");
    assert_eq!(manager.slot_count_for_test(), 0);
    assert_eq!(session_row_count(dir.path())?, 0);

    // With capacity back the very next create is admitted, so the refusal leaked nothing.
    drop(held);
    let sid = create_session(addr, &token, &sample_create_payload("permit 회복")).await?;
    assert_eq!(manager.slot_count_for_test(), 1);
    stream_until_done(&state, addr, &token, &sid).await?;
    wait_until("the finished run to release its slot", || {
        Ok(manager.slot_count_for_test() == 0)
    })
    .await?;

    stop_backend(&shutdown, server, &state).await
}

/// Start a resume whose detached activation task is held, then abort the request future.
async fn abort_resume_request_during_activation(
    state: &BackendState,
    session_id: &str,
) -> TestResult {
    let manager = state.discussion_manager.clone();
    manager.arm_test_fault("hold:activation");
    let request = tokio::spawn({
        let manager = manager.clone();
        let session_id = session_id.to_owned();
        let process_runner = state.process_runner.clone();
        async move {
            manager
                .resume_session(
                    &session_id,
                    ResumeDiscussionRequest::default(),
                    None,
                    process_runner,
                )
                .await
                .map(|_| ())
        }
    });
    wait_until("the activation task to hold the reservation", || {
        Ok(manager.test_fault_active("holding:activation"))
    })
    .await?;
    request.abort();
    assert!(
        request.await.is_err_and(|error| error.is_cancelled()),
        "the request future must have been aborted mid-activation"
    );
    Ok(())
}

// 6. Dropping the request mid-activation neither leaks the reservation nor leaves a `running`
//    row that no slot owns.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn aborted_activation_request_still_settles_as_running_or_orphaned() -> TestResult {
    let dir = TempDir::create("discussion-recovery-aborted-activation")?;
    let turn_held = Arc::new(Notify::new());
    let held_ref = Arc::clone(&turn_held);
    let runner = MockRunnerServer::start(move |call_idx, _| {
        if call_idx == 0 {
            immediate("1차 의견")
        } else {
            MockRunnerReply::HoldUntilCancelled {
                notify_started: Arc::clone(&held_ref),
            }
        }
    })
    .await?;
    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;
    let manager = state.discussion_manager.clone();
    let stop_path = |sid: &str| format!("/v1/discussions/{sid}/stop");
    // Sample the row first: a `running` row seen here must still be covered by a slot afterwards.
    let covered_slot = |sid: &str| -> TestResult<Option<&'static str>> {
        let row = required_row(dir.path(), sid)?;
        let slot = manager.slot_kind_for_test(sid);
        assert!(
            row.status != "running" || slot.is_some(),
            "status='running' row without a slot"
        );
        Ok(slot)
    };

    let sid = create_session(addr, &token, &sample_create_payload("활성화 중단")).await?;
    notified_within(&turn_held, "the second turn to hang").await?;
    let (status, stopped) = post_json(addr, &token, &stop_path(&sid), &json!({})).await?;
    assert_eq!(status, StatusCode::OK, "{stopped}");
    let parked = required_row(dir.path(), &sid)?;
    assert_eq!(parked.status, "partial");

    // 6a. The detached task finishes the activation the caller walked away from.
    abort_resume_request_during_activation(&state, &sid).await?;
    assert_eq!(manager.slot_kind_for_test(&sid), Some("activating"));
    assert_eq!(
        required_row(dir.path(), &sid)?,
        parked,
        "nothing committed yet"
    );
    manager.disarm_test_fault("hold:activation");
    wait_until("the abandoned activation to reach running", || {
        Ok(covered_slot(&sid)? == Some("running"))
    })
    .await?;
    let active = required_row(dir.path(), &sid)?;
    assert_eq!(active.status, "running");
    assert_eq!(active.run_generation, parked.run_generation + 1);
    notified_within(&turn_held, "the resumed turn to reach the runner").await?;

    let (status, stopped) = post_json(addr, &token, &stop_path(&sid), &json!({})).await?;
    assert_eq!(status, StatusCode::OK, "{stopped}");
    let parked = required_row(dir.path(), &sid)?;
    assert_eq!(parked.status, "partial");
    assert_eq!(manager.slot_kind_for_test(&sid), None);

    // 6b. The activation commits but can no longer spawn (shutdown began): the committed
    // generation is retained as an `orphaned` slot instead of an unowned `running` row.
    abort_resume_request_during_activation(&state, &sid).await?;
    state.stop_admission();
    manager.disarm_test_fault("hold:activation");
    wait_until(
        "the unspawned activation to be retained as orphaned",
        || Ok(covered_slot(&sid)? == Some("orphaned")),
    )
    .await?;
    let committed = required_row(dir.path(), &sid)?;
    assert_eq!(committed.status, "running");
    assert_eq!(committed.run_generation, parked.run_generation + 1);
    assert_eq!(get_session(addr, &token, &sid).await?["status"], "partial");

    stop_backend(&shutdown, server, &state).await
}

// 7. An orphaned slot is a read-side projection only; commands flush it durably before acting.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn orphaned_slot_projects_on_reads_and_is_flushed_by_resume_fork_and_delete() -> TestResult {
    let dir = TempDir::create("discussion-recovery-orphan-commands")?;
    let turn_held = Arc::new(Notify::new());
    let held_ref = Arc::clone(&turn_held);
    let session_calls = Arc::new(AtomicUsize::new(0));
    let calls_ref = Arc::clone(&session_calls);
    let finishing = Arc::new(AtomicBool::new(false));
    let finishing_ref = Arc::clone(&finishing);
    // Per session: one committed turn, then a hanging turn. `finishing` lets a resumed run end.
    let runner = start_probe_runner("BOOT-NOW", move |call_idx, _| {
        if finishing_ref.load(Ordering::SeqCst) {
            return immediate(format!("[DEBATE_STATUS: CONCLUDED]\n재개 결론 {call_idx}"));
        }
        if calls_ref.fetch_add(1, Ordering::SeqCst) == 0 {
            immediate("1차 의견")
        } else {
            MockRunnerReply::HoldUntilCancelled {
                notify_started: Arc::clone(&held_ref),
            }
        }
    })
    .await?;
    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;
    let manager = state.discussion_manager.clone();

    let mut orphans = Vec::new();
    for goal in ["고아 재개", "고아 분기", "고아 삭제"] {
        session_calls.store(0, Ordering::SeqCst);
        let sid = create_session(addr, &token, &sample_create_payload(goal)).await?;
        notified_within(&turn_held, "the second turn to hang").await?;
        orphan_running_session(&state, addr, &token, &sid).await?;
        orphans.push(sid);
    }
    let [resumed_sid, forked_sid, deleted_sid] = orphans.as_slice() else {
        return Err("expected three orphaned sessions".into());
    };
    finishing.store(true, Ordering::SeqCst);

    // Reads project the interrupted state and never write.
    let before = required_row(dir.path(), resumed_sid)?;
    assert_eq!(before.status, "running");
    let (status, listed) = http_json(addr, "GET", "/v1/discussions", Some(&token), None).await?;
    assert_eq!(status, StatusCode::OK, "{listed}");
    let summaries = listed["sessions"].as_array().ok_or("missing sessions")?;
    for sid in &orphans {
        let summary = summaries
            .iter()
            .find(|item| item["sessionId"] == sid.as_str())
            .ok_or("orphaned session missing from the list")?;
        assert_eq!(summary["status"], "partial");
    }
    let shown = get_session(addr, &token, resumed_sid).await?;
    assert_eq!(shown["status"], "partial");
    assert!(shown["activeStep"].is_null());
    let frames = stream_until_done(&state, addr, &token, resumed_sid).await?;
    let first = frames.first().ok_or("missing initial SSE frame")?;
    assert_eq!(
        (first.0.as_str(), &first.1["status"]),
        ("snapshot", &json!("partial"))
    );
    let done = done_frame(&frames)?;
    assert_eq!(done["status"], "partial");
    assert_eq!(done["revision"], json!(before.revision));
    assert_eq!(required_row(dir.path(), resumed_sid)?, before);
    assert_eq!(manager.slot_kind_for_test(resumed_sid), Some("orphaned"));

    // Resume: only a flushed (durably non-running, slot-free) session can be re-activated.
    let (status, resumed) = post_json(
        addr,
        &token,
        &format!("/v1/discussions/{resumed_sid}/resume"),
        &json!({}),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{resumed}");
    assert_eq!(resumed["status"], "running");
    let reactivated = required_row(dir.path(), resumed_sid)?;
    assert!(
        reactivated.run_generation > before.run_generation + 1,
        "{reactivated:?}"
    );
    assert!(
        reactivated.revision > before.revision + 1,
        "{reactivated:?}"
    );
    stream_until_done(&state, addr, &token, resumed_sid).await?;
    wait_until("the resumed run to release its slot", || {
        Ok(manager.slot_kind_for_test(resumed_sid).is_none())
    })
    .await?;
    assert_ne!(required_row(dir.path(), resumed_sid)?.status, "running");

    // Fork: the parent is settled first, so the child branches from a durable non-running parent.
    let parent_before = required_row(dir.path(), forked_sid)?;
    assert_eq!(parent_before.status, "running");
    let (status, child) = post_json(
        addr,
        &token,
        &format!("/v1/discussions/{forked_sid}/fork"),
        &json!({ "upToTurnSeq": 1, "branchLabel": "orphan-branch" }),
    )
    .await?;
    assert_eq!(status, StatusCode::CREATED, "{child}");
    assert_eq!(child["parentSessionId"], forked_sid.as_str());
    let parent_after = required_row(dir.path(), forked_sid)?;
    assert_eq!(parent_after.status, "partial");
    assert_eq!(
        parent_after.run_generation,
        parent_before.run_generation + 1
    );
    assert_eq!(manager.slot_kind_for_test(forked_sid), None);

    // Delete: the row and its orphaned slot both go away.
    let (status, deleted) = http_json(
        addr,
        "DELETE",
        &format!("/v1/discussions/{deleted_sid}"),
        Some(&token),
        None,
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{deleted}");
    assert_eq!(deleted["deleted"], true);
    assert_eq!(manager.slot_kind_for_test(deleted_sid), None);
    assert_eq!(durable_row(dir.path(), deleted_sid)?, None);
    assert_eq!(manager.slot_count_for_test(), 0);

    stop_backend(&shutdown, server, &state).await
}

// 8. Slot ownership must not turn mid-run steering into a conflict: a running slot queues it.
#[tokio::test]
async fn intervention_on_a_running_slot_queues_without_reactivating() -> TestResult {
    let dir = TempDir::create("discussion-recovery-running-intervention")?;
    let first_started = Arc::new(Notify::new());
    let release_first = Arc::new(Notify::new());
    let (started_ref, release_ref) = (Arc::clone(&first_started), Arc::clone(&release_first));
    let runner = MockRunnerServer::start(move |call_idx, _| {
        if call_idx == 0 {
            MockRunnerReply::HoldUntilReleased {
                notify_started: Arc::clone(&started_ref),
                release: Arc::clone(&release_ref),
                reply: "1차 의견".to_owned(),
            }
        } else {
            immediate(format!("[DEBATE_STATUS: CONCLUDED]\n결론 {call_idx}"))
        }
    })
    .await?;
    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;
    let manager = state.discussion_manager.clone();

    let sid = create_session(addr, &token, &sample_create_payload("실행 중 개입")).await?;
    notified_within(&first_started, "the first turn to reach the runner").await?;
    let running = required_row(dir.path(), &sid)?;
    assert_eq!(manager.slot_kind_for_test(&sid), Some("running"));

    for (queued, text) in [(1, "QUEUED_STEERING_ONE"), (2, "QUEUED_STEERING_TWO")] {
        let (status, body) = post_json(
            addr,
            &token,
            &format!("/v1/discussions/{sid}/interventions"),
            &json!({ "text": text }),
        )
        .await?;
        assert_eq!(status, StatusCode::OK, "{body}");
        assert_eq!(body["status"], "running");
        assert_eq!(body["pendingInterventionsCount"], queued);
    }
    assert_eq!(manager.slot_kind_for_test(&sid), Some("running"));
    let still_running = required_row(dir.path(), &sid)?;
    assert_eq!(still_running.status, "running");
    assert_eq!(
        still_running.run_generation, running.run_generation,
        "queueing must not start another run generation"
    );

    // The same worker consumes what was queued while it owned the slot.
    release_first.notify_one();
    stream_until_done(&state, addr, &token, &sid).await?;
    assert!(
        runner
            .calls
            .lock()
            .map_err(|_| "calls lock poisoned")?
            .iter()
            .any(|call| call.prompt.contains("QUEUED_STEERING_ONE")),
        "the running worker must pick up the queued steering"
    );
    wait_until("the finished run to release its slot", || {
        Ok(manager.slot_kind_for_test(&sid).is_none())
    })
    .await?;

    stop_backend(&shutdown, server, &state).await
}

// 9. A changed Runner boot id proves nothing about an old child process: only an explicit
//    `cancelled = false` reaps an unknown attempt.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn other_runner_boot_attempt_is_reaped_only_after_cancel_confirms_absence() -> TestResult {
    const SID: &str = "disc-old-boot-attempt";
    const RUN_ID: &str = "disc-turn-old-boot";

    let dir = TempDir::create("discussion-recovery-boot-mismatch")?;
    let runner = start_probe_runner("BOOT-NOW", |call_idx, _| {
        immediate(format!("[DEBATE_STATUS: CONCLUDED]\n재개 결론 {call_idx}"))
    })
    .await?;
    seed_interrupted_attempt(
        dir.path(),
        SID,
        RUN_ID,
        &format!("runner-BOOT-BEFORE-{}", runner.addr),
    )?;
    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;
    let manager = state.discussion_manager.clone();
    assert_eq!(attempt_state(dir.path(), SID, RUN_ID)?, "unknown");
    let resume = || async {
        post_json(
            addr,
            &token,
            &format!("/v1/discussions/{SID}/resume"),
            &json!({}),
        )
        .await
    };
    let parked = required_row(dir.path(), SID)?;
    let assert_refused = |status: StatusCode, body: &Value, why: &str| -> TestResult {
        assert_eq!(status, StatusCode::CONFLICT, "{why}: {body}");
        assert_eq!(body["code"], "UNRESOLVED_ATTEMPT", "{why}");
        assert_eq!(attempt_state(dir.path(), SID, RUN_ID)?, "unknown", "{why}");
        assert_eq!(required_row(dir.path(), SID)?, parked, "{why}");
        assert_eq!(manager.slot_kind_for_test(SID), None, "{why}");
        Ok(())
    };

    // Runner unreachable: no verdict at all, and no cancel is even attempted.
    runner.shared.healthy.store(false, Ordering::SeqCst);
    let (status, body) = resume().await?;
    assert_refused(status, &body, "runner unreachable")?;
    assert_eq!(runner.cancel_count(RUN_ID)?, 0);
    runner.shared.healthy.store(true, Ordering::SeqCst);

    // Reachable under a different boot id: the old run is still probed, never assumed dead.
    let mut probes_seen = 0;
    for (probe, why) in [
        (CancelProbe::NoResponse, "cancel got no response"),
        (CancelProbe::ServerError, "cancel failed"),
        (CancelProbe::StillActive, "run reported still active"),
    ] {
        runner.set_cancel_probe(probe)?;
        let (status, body) = resume().await?;
        assert_refused(status, &body, why)?;
        let probes = runner.cancel_count(RUN_ID)?;
        assert!(
            probes > probes_seen,
            "{why}: the old-boot run must be probed"
        );
        probes_seen = probes;
    }
    assert_eq!(
        runner.turn_count()?,
        0,
        "no turn may be dispatched while unresolved"
    );

    runner.set_cancel_probe(CancelProbe::ConfirmAbsent)?;
    let (status, resumed) = resume().await?;
    assert_eq!(status, StatusCode::OK, "{resumed}");
    assert_eq!(attempt_state(dir.path(), SID, RUN_ID)?, "reaped");
    stream_until_done(&state, addr, &token, SID).await?;

    stop_backend(&shutdown, server, &state).await
}

// 10. Approving an extension is an activation too: it recovers unknown attempts first and is
//     refused, without activating, while one stays unresolved.
#[tokio::test]
#[allow(clippy::too_many_lines)]
async fn extension_approval_recovers_attempts_first_and_refuses_while_unresolved() -> TestResult {
    let dir = TempDir::create("discussion-recovery-extension-unresolved")?;
    // Two rounds of three turns; the sixth turn leaves a concrete disagreement at max rounds, which
    // parks the session on an extension decision. The approved extra round then concludes.
    let runner = start_probe_runner("BOOT-NOW", |call_idx, _| match call_idx {
        5 => immediate(
            "[DEBATE_STATUS: CONTINUE_ROUND]\n[CONSENSUS_OUTCOME: REMAINING_DISAGREEMENT]\n## 최종(잠정) 권고안\n- 기본 API 형태 합의\n\n## 남은 이견\n- SQLite WAL vs Redis 캐시 정합성 미해결\n\n## 다음 라운드 표적 검증 질문\n- A/B 각각 WAL 직렬화 근거를 제출하라",
        ),
        8 => immediate("[DEBATE_STATUS: CONCLUDED]\n## 최종 권고안\n- SQLite IMMEDIATE 직렬화로 확정\n\n## 남은 이견\n없음"),
        _ => immediate(format!("연장 계약 턴 {call_idx}")),
    })
    .await?;
    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;
    let manager = state.discussion_manager.clone();

    let mut payload = sample_create_payload("연장 승인 미해결 시도");
    payload["maxRounds"] = json!(2);
    let sid = create_session(addr, &token, &payload).await?;
    stream_until_done(&state, addr, &token, &sid).await?;
    wait_until("the paused run to release its slot", || {
        Ok(manager.slot_kind_for_test(&sid).is_none())
    })
    .await?;
    let paused = get_session(addr, &token, &sid).await?;
    assert_eq!(paused["status"], "partial");
    assert!(!paused["pendingExtension"].is_null(), "{paused}");

    // Leave one earlier attempt without a trusted Runner verdict.
    let unresolved_run = attempt_rows(dir.path(), &sid)?
        .into_iter()
        .next()
        .ok_or("the paused session registered no attempts")?
        .0;
    {
        let db = DiscussionStore::test_db_for_data_root(dir.path())?;
        let changed = db.execute(
            "UPDATE discussion_step_attempts SET state = 'unknown' WHERE session_id = ?1 AND run_id = ?2",
            discussion_pg_params![sid.as_str(), unresolved_run.as_str()],
        )?;
        assert_eq!(changed, 1);
    }
    let parked = required_row(dir.path(), &sid)?;
    let turns_before = runner.turn_count()?;
    let approve = || async {
        post_json(
            addr,
            &token,
            &format!("/v1/discussions/{sid}/extension-decision"),
            &json!({ "approve": true, "extraRounds": 1 }),
        )
        .await
    };

    runner.set_cancel_probe(CancelProbe::ServerError)?;
    let (status, body) = approve().await?;
    assert_eq!(status, StatusCode::CONFLICT, "{body}");
    assert_eq!(body["code"], "UNRESOLVED_ATTEMPT");
    assert!(
        runner.cancel_count(&unresolved_run)? >= 1,
        "approval must try to recover the attempt before refusing"
    );
    assert_eq!(attempt_state(dir.path(), &sid, &unresolved_run)?, "unknown");
    assert_eq!(
        required_row(dir.path(), &sid)?,
        parked,
        "the session must not activate"
    );
    assert_eq!(manager.slot_kind_for_test(&sid), None);
    assert_eq!(runner.turn_count()?, turns_before);
    let still_paused = get_session(addr, &token, &sid).await?;
    assert_eq!(still_paused["status"], "partial");
    assert_eq!(still_paused["pendingExtension"], paused["pendingExtension"]);

    // The same approval goes through once the Runner confirms the run is gone.
    runner.set_cancel_probe(CancelProbe::ConfirmAbsent)?;
    let (status, extended) = approve().await?;
    assert_eq!(status, StatusCode::OK, "{extended}");
    assert_eq!(extended["status"], "running");
    assert!(extended["pendingExtension"].is_null());
    assert_eq!(attempt_state(dir.path(), &sid, &unresolved_run)?, "reaped");
    stream_until_done(&state, addr, &token, &sid).await?;
    assert_eq!(
        get_session(addr, &token, &sid).await?["status"],
        "completed"
    );

    stop_backend(&shutdown, server, &state).await
}

// 11. The cached latest snapshot only moves forward: a same-revision `running` view cannot
//     resurrect a finished run, while a genuinely newer run generation can.
#[tokio::test]
async fn stale_running_snapshot_cannot_replace_terminal_latest_but_a_resumed_run_can() -> TestResult
{
    let dir = TempDir::create("discussion-recovery-latest-monotonic")?;
    let turn_held = Arc::new(Notify::new());
    let held_ref = Arc::clone(&turn_held);
    let runner = MockRunnerServer::start(move |call_idx, _| {
        if call_idx == 0 {
            immediate("1차 의견")
        } else {
            MockRunnerReply::HoldUntilCancelled {
                notify_started: Arc::clone(&held_ref),
            }
        }
    })
    .await?;
    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;
    let manager = state.discussion_manager.clone();
    let stop_path = |sid: &str| format!("/v1/discussions/{sid}/stop");

    let sid = create_session(addr, &token, &sample_create_payload("최신 스냅샷 단조성")).await?;
    notified_within(&turn_held, "the second turn to hang").await?;
    // The subscription keeps the session channel (and its latest cache) alive across the stop.
    let live = manager
        .subscribe(&sid)
        .await
        .map_err(|error| format!("subscribe failed: {error:?}"))?;
    let (status, stopped) = post_json(addr, &token, &stop_path(&sid), &json!({})).await?;
    assert_eq!(status, StatusCode::OK, "{stopped}");
    let latest = || -> TestResult<DiscussionSessionResponse> {
        Ok(live
            .latest_rx
            .borrow()
            .clone()
            .ok_or("missing latest snapshot")?)
    };
    let terminal = latest()?;
    assert_eq!(terminal.status, DiscussionStatus::Partial);
    assert_eq!(json!(terminal.revision), stopped["revision"]);

    let mut stale_running = terminal.clone();
    stale_running.status = DiscussionStatus::Running;
    manager.broadcast_snapshot_for_test(&stale_running);
    assert_eq!(
        latest()?,
        terminal,
        "a same-revision running snapshot must not replace the terminal one"
    );

    let (status, resumed) = post_json(
        addr,
        &token,
        &format!("/v1/discussions/{sid}/resume"),
        &json!({}),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{resumed}");
    let reactivated = latest()?;
    assert_eq!(reactivated.status, DiscussionStatus::Running);
    assert!(reactivated.revision > terminal.revision);

    notified_within(&turn_held, "the resumed turn to reach the runner").await?;
    let (status, stopped) = post_json(addr, &token, &stop_path(&sid), &json!({})).await?;
    assert_eq!(status, StatusCode::OK, "{stopped}");
    drop(live);

    stop_backend(&shutdown, server, &state).await
}

// 12. Deleting a session after its prior worker stopped clears an `Orphaned` slot, but never
//     clobbers a concurrent `resume` that has already claimed an `Activating`/`Running` slot.
#[tokio::test]
async fn delete_session_preserves_concurrent_activating_slot() -> TestResult {
    let dir = TempDir::create("discussion-recovery-delete-slot")?;
    let turn_held = Arc::new(Notify::new());
    let held_ref = Arc::clone(&turn_held);
    let runner = MockRunnerServer::start(move |call_idx, _| {
        if call_idx == 0 {
            immediate("1차 의견")
        } else {
            MockRunnerReply::HoldUntilCancelled {
                notify_started: Arc::clone(&held_ref),
            }
        }
    })
    .await?;
    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;
    let manager = state.discussion_manager.clone();

    let sid = create_session(addr, &token, &sample_create_payload("삭제 슬롯 경합")).await?;
    notified_within(&turn_held, "the second turn to hang").await?;
    let (status, stopped) = post_json(
        addr,
        &token,
        &format!("/v1/discussions/{sid}/stop"),
        &json!({}),
    )
    .await?;
    assert_eq!(status, StatusCode::OK, "{stopped}");
    assert_eq!(manager.slot_kind_for_test(&sid), None);

    // Pause `delete_session` right after `stop_active_session_only` returns.
    manager.arm_test_fault("hold:delete_after_stop");
    let delete_task = tokio::spawn({
        let manager = manager.clone();
        let sid = sid.clone();
        let process_runner = state.process_runner.clone();
        async move { manager.delete_session(&sid, &process_runner).await }
    });
    wait_until("delete_session to pause after stopping", || {
        Ok(manager.test_fault_active("holding:delete_after_stop"))
    })
    .await?;

    // A concurrent `resume_session` claims `Activating` while delete is paused.
    manager.arm_test_fault("hold:activation");
    let resume_task = tokio::spawn({
        let manager = manager.clone();
        let sid = sid.clone();
        let process_runner = state.process_runner.clone();
        async move {
            manager
                .resume_session(
                    &sid,
                    ResumeDiscussionRequest::default(),
                    None,
                    process_runner,
                )
                .await
        }
    });
    wait_until("concurrent resume to hold the activating slot", || {
        Ok(manager.test_fault_active("holding:activation"))
    })
    .await?;
    assert_eq!(manager.slot_kind_for_test(&sid), Some("activating"));

    // Release `delete_session`: it deletes the DB row, but must NOT clobber `Activating`.
    manager.disarm_test_fault("hold:delete_after_stop");
    let deleted = delete_task
        .await
        .map_err(|error| format!("delete join failed: {error}"))?
        .map_err(|error| format!("delete_session failed: {error:?}"))?;
    assert!(deleted);
    assert_eq!(
        manager.slot_kind_for_test(&sid),
        Some("activating"),
        "delete_session must not remove a concurrently claimed Activating slot"
    );

    // Once resume releases its activation hold, it sees the row gone and cleans up its own slot.
    manager.disarm_test_fault("hold:activation");
    let resume_outcome = resume_task
        .await
        .map_err(|error| format!("resume join failed: {error}"))?;
    assert!(
        resume_outcome.is_err(),
        "resume should fail after the row was deleted"
    );
    wait_until("resume guard to release its activating slot", || {
        Ok(manager.slot_kind_for_test(&sid).is_none())
    })
    .await?;

    stop_backend(&shutdown, server, &state).await
}
