//! The agent-driven successor selection over HTTP: the driver (ticker or
//! `advance`) opens a selection for a leaderless Team, runs the statement and
//! verifier turns through a loopback runner stub that answers with the
//! replies the live probe recorded (their token swapped for the turn's),
//! and decides. Deadlines are reached through the clock parameter of the
//! Runtime facade; the only real waiting is for the asynchronous turns.

use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use forge_domain::TimestampMillis;
use heterarchy_orchestration_operations::organization::mission::{
    EvaluateMissionDisposition, MissionObligationInput, MissionVerdictInput,
    OrganizationMissionCommand, PublishMissionPlan, RecordMissionSubmission, RecordMissionVerdict,
};
use heterarchy_orchestration_runtime::organization::succession::GovernanceDriverStep;
use hyper::StatusCode;
use serde_json::{Value, json};
use tokio::io::{AsyncReadExt, AsyncWriteExt};
use tokio::net::{TcpListener, TcpStream};
use uuid::Uuid;

use super::harness::TestResult;
use heterarchy_orchestration_sessions::CliEngine;

use super::{
    AGY, Governed, TEAM_OWNER_DECISION_KEYS, assert_keys, assert_rejected, leader_leaves, now_ms,
};

pub(super) const PROBE_REPLIES: &str = include_str!(
    "../../../heterarchy-orchestration-runtime/src/organization/succession/probe_replies.json"
);
/// The ids the probe statements cite.
const M1: Uuid = Uuid::from_u128(0x1111_1111_1111_4111_8111_1111_1111_1111);
pub(super) const M2: Uuid = Uuid::from_u128(0x2222_2222_2222_4222_8222_2222_2222_2222);
const O1: Uuid = Uuid::from_u128(0xaaaa_aaa1_0000_4000_8000_0000_0000_0001);
const O2: Uuid = Uuid::from_u128(0xaaaa_aaa2_0000_4000_8000_0000_0000_0002);
const O3: Uuid = Uuid::from_u128(0xaaaa_aaa3_0000_4000_8000_0000_0000_0003);
const SETTLE_DEADLINE: Duration = Duration::from_secs(30);

#[derive(Clone, Copy)]
enum Script {
    /// The first statement run finds the CLI busy; every run then answers.
    BusyOnce,
    /// Statements answer; every verifier run fails.
    VerifierFails,
}

/// Loopback runner: `POST /v1/runs` answers a statement prompt with a
/// probe statement and a verifier prompt with a probe verdict, as the
/// script says; every run request's kind is logged.
struct StubRunner {
    addr: SocketAddr,
    seen: Arc<Mutex<Vec<&'static str>>>,
}

impl StubRunner {
    async fn start(script: Script) -> TestResult<Self> {
        let probes: Vec<Value> = serde_json::from_str(PROBE_REPLIES)?;
        let pick = |kind: &str| {
            probes
                .iter()
                .find(|probe| probe["kind"] == json!(kind) && probe["adversarial"] == json!(false))
                .map(|probe| (probe["token"].clone(), probe["reply"].clone()))
                .ok_or("probe reply")
        };
        let replies = Arc::new([pick("statement")?, pick("verdict")?]);
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let addr = listener.local_addr()?;
        let seen = Arc::new(Mutex::new(Vec::new()));
        let log = Arc::clone(&seen);
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let (replies, log) = (Arc::clone(&replies), Arc::clone(&log));
                tokio::spawn(async move { answer(socket, &replies, &log, script).await });
            }
        });
        Ok(Self { addr, seen })
    }

    fn seen(&self, kind: &str) -> usize {
        self.seen
            .lock()
            .map_or(0, |seen| seen.iter().filter(|seen| **seen == kind).count())
    }

    fn total(&self) -> usize {
        self.seen.lock().map_or(usize::MAX, |seen| seen.len())
    }
}

pub(super) async fn read_body(socket: &mut TcpStream) -> std::io::Result<(String, Value)> {
    let mut buf = Vec::new();
    let mut chunk = vec![0_u8; 16_384];
    loop {
        let read = socket.read(&mut chunk).await?;
        buf.extend_from_slice(&chunk[..read]);
        let text = String::from_utf8_lossy(&buf).into_owned();
        if let Some((head, body)) = text.split_once("\r\n\r\n") {
            let length = head
                .lines()
                .filter_map(|line| line.split_once(':'))
                .find(|(name, _)| name.trim().eq_ignore_ascii_case("content-length"))
                .and_then(|(_, value)| value.trim().parse::<usize>().ok())
                .unwrap_or(0);
            if body.len() >= length || read == 0 {
                let line = head.lines().next().unwrap_or_default().to_owned();
                return Ok((line, serde_json::from_str(body).unwrap_or(Value::Null)));
            }
        }
        if read == 0 {
            return Err(std::io::Error::other("short request"));
        }
    }
}

/// The text between `open` and `close` after the first `open`.
pub(super) fn between<'a>(text: &'a str, open: &str, close: char) -> &'a str {
    text.split_once(open)
        .and_then(|(_, rest)| rest.split(close).next())
        .unwrap_or_default()
}

async fn answer(
    mut socket: TcpStream,
    replies: &[(Value, Value); 2],
    log: &Mutex<Vec<&'static str>>,
    script: Script,
) -> std::io::Result<()> {
    let (line, request) = read_body(&mut socket).await?;
    let prompt = request["prompt"].as_str().unwrap_or_default();
    let body = if !line.starts_with("POST /v1/runs ") {
        json!({})
    } else if prompt.contains("independent verifier") {
        if let Ok(mut log) = log.lock() {
            log.push("verdict");
        }
        let token = between(prompt, "<goal|plan|risks|handover> #", ':');
        match script {
            Script::BusyOnce => completed(&request, &replies[1], token),
            Script::VerifierFails => json!({
                "run_id": request["run_id"],
                "execution_status": "failed",
                "error_code": "CLI_OUTPUT_MISSING",
            }),
        }
    } else {
        let first = log.lock().is_ok_and(|mut log| {
            log.push("statement");
            log.iter().filter(|kind| **kind == "statement").count() == 1
        });
        if first && matches!(script, Script::BusyOnce) {
            // What the runner answers when the CLI already runs: nothing
            // was started.
            json!({
                "run_id": request["run_id"],
                "execution_status": "unavailable",
                "error_code": "CLI_BUSY",
            })
        } else {
            completed(&request, &replies[0], between(prompt, "{\"token\":\"", '"'))
        }
    };
    let encoded = body.to_string();
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{encoded}",
        encoded.len()
    );
    socket.write_all(response.as_bytes()).await?;
    socket.shutdown().await
}

pub(super) fn completed(
    request: &Value,
    (probe_token, reply): &(Value, Value),
    token: &str,
) -> Value {
    let reply = reply
        .as_str()
        .unwrap_or_default()
        .replace(probe_token.as_str().unwrap_or("?"), token);
    json!({
        "run_id": request["run_id"],
        "execution_status": "completed",
        "reply": reply,
    })
}

impl Governed {
    /// One DECIDED Mission at `at` whose obligations `member` delivered.
    pub(super) fn history(
        &self,
        at: i64,
        member: usize,
        mission: Uuid,
        obligations: &[(Uuid, u64)],
    ) -> TestResult {
        let assignee = self.members[member];
        let purpose = "주문 내보내기를 신뢰할 수 있게 한다".to_owned();
        self.mission(mission, OrganizationMissionCommand::Create { purpose }, at)?;
        let plan = PublishMissionPlan {
            plan_id: Uuid::now_v7(),
            expected_plan_revision: 0,
            t1_submission_cutoff_ms: at + 20_000,
            t2_checkpoint_ms: at + 30_000,
            candidate_participation_ids: vec![],
            obligations: obligations
                .iter()
                .map(|(obligation_id, stars)| MissionObligationInput {
                    obligation_id: *obligation_id,
                    assignee_participation_id: assignee,
                    weight: *stars,
                    acceptance_criteria: "The export is verified".to_owned(),
                })
                .collect(),
        };
        self.mission(mission, OrganizationMissionCommand::PublishPlan(plan), at)?;
        let start = OrganizationMissionCommand::StartPlan {
            expected_plan_revision: 1,
        };
        let mut ready = self.mission(mission, start, at + 1_000)?;
        for (obligation_id, _) in obligations {
            let submission_id = Uuid::now_v7();
            let submit = RecordMissionSubmission {
                submission_id,
                obligation_id: *obligation_id,
                summary: "Delivered".to_owned(),
                dag_run_id: None,
            };
            let submit = OrganizationMissionCommand::RecordSubmission(submit);
            self.mission(mission, submit, at + 1_000)?;
            let verdict = RecordMissionVerdict {
                verdict_id: Uuid::now_v7(),
                obligation_id: *obligation_id,
                expected_verdict_sequence: 0,
                verdict: MissionVerdictInput::Accepted { submission_id },
                verifier_participation_id: self.orchestrator,
                rationale: "Meets the criteria".to_owned(),
            };
            let verdict = OrganizationMissionCommand::RecordVerdict(verdict);
            ready = self.mission(mission, verdict, at + 1_000)?;
        }
        let evaluate = EvaluateMissionDisposition {
            disposition_id: Uuid::now_v7(),
            expected_fact_revision: ready.mission.plan.ok_or("plan")?.fact_revision,
            expected_leadership_revision: 2,
            revalidated_eligible_candidate_ids: None,
        };
        let evaluate = OrganizationMissionCommand::EvaluateDisposition(evaluate);
        self.mission(mission, evaluate, at + 30_000)?;
        Ok(())
    }

    /// Member 1 qualifies; then member 0 leaves.
    async fn qualified_and_recalled(&self) -> TestResult {
        self.qualified(1)?;
        leader_leaves(self).await
    }

    /// `member` qualifies (six accepted, two of five stars) on the two
    /// Missions the probe statements cite, two hours ago.
    pub(super) fn qualified(&self, member: usize) -> TestResult {
        let at = now_ms()? - 2 * 3_600_000;
        self.history(at, member, M1, &[(O1, 5), (O2, 5)])?;
        let small = [(O3, 1), (Uuid::now_v7(), 1), (Uuid::now_v7(), 1)];
        self.history(at + 60_000, member, M2, &small)
    }

    /// Advance until the first selection is CLOSED; returns its full read.
    async fn settled(&self) -> TestResult<Value> {
        let deadline = Instant::now() + SETTLE_DEADLINE;
        loop {
            let advanced = self.advance().await?;
            let summary = &advanced["governance"]["selections"][0];
            if summary["state"] == json!("CLOSED") {
                let id = summary["selectionId"].as_str().ok_or("selection id")?;
                let path = self.path(&format!("/successor-selections/{id}"));
                let (status, read) = self.send("GET", &path, None).await?;
                assert_eq!(status, StatusCode::OK, "{read}");
                return Ok(read["selection"].clone());
            }
            if Instant::now() >= deadline {
                return Err(format!("selection did not settle: {advanced}").into());
            }
            tokio::time::sleep(Duration::from_millis(100)).await;
        }
    }
}

fn turns<'a>(selection: &'a Value, kind: &str) -> Vec<&'a Value> {
    selection["turns"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|turn| turn["subjectKind"] == json!(kind))
        .collect()
}

#[tokio::test]
async fn the_driver_runs_statement_and_verifier_turns_and_seats_the_successor() -> TestResult {
    let stub = StubRunner::start(Script::BusyOnce).await?;
    let governed = Governed::start(Some(stub.addr)).await?;
    governed.qualified_and_recalled().await?;
    let selection = governed.settled().await?;
    assert_eq!(selection["outcome"], json!("SELECTED"), "{selection}");
    assert_eq!(selection["selected"]["participationId"], governed.member(1));
    let statements = selection["statements"].as_array().ok_or("statements")?;
    assert_eq!(statements.len(), 1, "{selection}");
    assert_eq!(statements[0]["state"], json!("VALID"));
    assert_eq!(
        statements[0]["candidate"]["participationId"],
        governed.member(1)
    );
    let judgments = statements[0]["judgments"].as_array().ok_or("judgments")?;
    assert_eq!(judgments.len(), 4);
    assert!(
        judgments
            .iter()
            .all(|judgment| judgment["judgment"] == json!("MET"))
    );
    // Each act is attributed to its actor's one completed run.
    let verifier = &selection["verifier"]["participationId"];
    for (kind, actor) in [
        ("SUCCESSOR_STATEMENT", &governed.member(1)),
        ("SUCCESSOR_VERDICT", verifier),
    ] {
        let turns = turns(&selection, kind);
        assert_eq!(turns.len(), 1, "{kind}: {selection}");
        assert_eq!(turns[0]["state"], json!("COMPLETED"));
        assert_eq!(turns[0]["attempt"], json!(1));
        assert_eq!(&turns[0]["actor"]["participationId"], actor);
        assert_eq!(turns[0]["engine"], json!("agy"));
        assert!(turns[0]["runId"].is_string());
    }
    // The busy CLI released the statement turn without using its attempt.
    let statement_turn = turns(&selection, "SUCCESSOR_STATEMENT")[0];
    assert_eq!(statement_turn["releaseCount"], json!(1));
    assert_eq!(statement_turn["lastReleaseCode"], json!("CLI_BUSY"));
    let verdict_turn = turns(&selection, "SUCCESSOR_VERDICT")[0];
    assert_eq!(verdict_turn["releaseCount"], json!(0));
    assert_eq!(verdict_turn["lastReleaseCode"], Value::Null);
    assert_eq!((stub.seen("statement"), stub.seen("verdict")), (2, 1));

    let (status, team) = governed.send("GET", &governed.path(""), None).await?;
    assert_eq!(status, StatusCode::OK, "{team}");
    assert_eq!(team["leadership"]["state"], json!("ACTIVE"));
    assert_eq!(team["leadership"]["basis"], json!("SUCCESSOR"));
    assert_eq!(
        team["leadership"]["leaderParticipationId"],
        governed.member(1)
    );
    assert_eq!(team["governance"]["openSelection"], Value::Null);
    governed.host.shutdown().await
}

#[tokio::test]
async fn a_verifier_run_that_fails_twice_is_not_tried_a_third_time() -> TestResult {
    let stub = StubRunner::start(Script::VerifierFails).await?;
    let governed = Governed::start(Some(stub.addr)).await?;
    governed.qualified_and_recalled().await?;
    let selection = governed.settled().await?;
    assert_eq!(selection["outcome"], json!("NOT_SELECTED"), "{selection}");
    assert_eq!(
        selection["notSelectedReason"],
        json!("NO_ACCEPTED_CANDIDATE")
    );
    let verdicts = turns(&selection, "SUCCESSOR_VERDICT");
    let attempts: Vec<_> = verdicts
        .iter()
        .map(|turn| {
            (
                turn["attempt"].clone(),
                turn["state"].clone(),
                turn["failureCode"].clone(),
            )
        })
        .collect();
    assert_eq!(
        attempts,
        [1, 2].map(|attempt| (json!(attempt), json!("FAILED"), json!("CLI_OUTPUT_MISSING")))
    );

    // At the verification deadline nothing is planned or run again.
    let deadline = selection["verificationDeadlineMs"]
        .as_i64()
        .ok_or("deadline")?;
    let step = governed.runtime().governance_driver_step(
        governed.organization,
        governed.team,
        TimestampMillis::new(deadline)?,
    )??;
    assert!(matches!(step.step, GovernanceDriverStep::Idle), "{step:?}");
    assert_eq!(stub.seen("verdict"), 2);
    let (status, team) = governed.send("GET", &governed.path(""), None).await?;
    assert_eq!(status, StatusCode::OK, "{team}");
    assert_eq!(team["leadership"]["state"], json!("LEADERLESS"));
    assert_eq!(
        team["governance"]["successorStanding"],
        json!("WAITING_REOPEN")
    );
    let waiting = &team["governance"]["successorWaiting"];
    assert_eq!(waiting["reason"], json!("REOPEN_TIMER"), "{team}");
    assert!(waiting["reopenAtMs"].is_i64(), "{team}");
    governed.host.shutdown().await
}

#[tokio::test]
async fn the_owner_resolves_an_open_decision_once() -> TestResult {
    let governed = Governed::start(None).await?;
    // No verifier is left once the Orchestrator's profile is retired.
    governed.runtime().retire_agent_profile(
        governed.orchestrator_profile.into_uuid(),
        1,
        now_ms()?,
    )?;
    governed.qualified_and_recalled().await?;
    let advanced = governed.advance().await?;
    let decision = &advanced["governance"]["governance"]["ownerDecision"];
    assert_keys(decision, &TEAM_OWNER_DECISION_KEYS);
    assert_eq!(
        decision["kind"],
        json!("VERIFIER_UNAVAILABLE"),
        "{advanced}"
    );
    assert_eq!(decision["state"], json!("OPEN"));
    assert_eq!(
        decision["allowedResolutions"],
        json!(["REINSTATE_VERIFIER", "KEEP_ORCHESTRATOR"])
    );
    let (read_status, team_read) = governed.send("GET", &governed.path(""), None).await?;
    assert_eq!(read_status, StatusCode::OK, "{team_read}");
    assert_eq!(team_read["governance"]["ownerDecision"], *decision);
    let id = decision["decisionId"].as_str().ok_or("decision id")?;
    let path = governed.path(&format!("/owner-decisions/{id}/resolve"));
    let resolve =
        |request: Uuid, resolution: &str| json!({ "requestId": request, "resolution": resolution });

    let (status, body) = governed
        .send("POST", &path, Some(&resolve(Uuid::now_v7(), "RETRY")))
        .await?;
    assert_rejected(
        status,
        &body,
        StatusCode::CONFLICT,
        "OWNER_DECISION_NOT_RESOLVABLE",
    );
    let request = Uuid::now_v7();
    let (status, kept) = governed
        .send("POST", &path, Some(&resolve(request, "KEEP_ORCHESTRATOR")))
        .await?;
    assert_eq!(status, StatusCode::OK, "{kept}");
    assert_keys(&kept, &["decision", "replayed"]);
    assert_keys(&kept["decision"], &TEAM_OWNER_DECISION_KEYS);
    assert_eq!(kept["decision"]["state"], json!("RESOLVED"));
    assert_eq!(kept["decision"]["resolution"], json!("KEEP_ORCHESTRATOR"));
    assert_eq!(
        kept["decision"]["allowedResolutions"],
        json!(["REINSTATE_VERIFIER", "KEEP_ORCHESTRATOR"])
    );
    assert_eq!(kept["replayed"], json!(false));
    let (status, replay) = governed
        .send("POST", &path, Some(&resolve(request, "KEEP_ORCHESTRATOR")))
        .await?;
    assert_eq!(status, StatusCode::OK, "{replay}");
    assert_eq!(replay["replayed"], json!(true));
    // The decision is moot once answered; an unknown one is not found.
    let (status, body) = governed
        .send(
            "POST",
            &path,
            Some(&resolve(Uuid::now_v7(), "REINSTATE_VERIFIER")),
        )
        .await?;
    assert_rejected(
        status,
        &body,
        StatusCode::CONFLICT,
        "OWNER_DECISION_NOT_OPEN",
    );
    let unknown = governed.path(&format!("/owner-decisions/{}/resolve", Uuid::now_v7()));
    let (status, body) = governed
        .send("POST", &unknown, Some(&resolve(Uuid::now_v7(), "RETRY")))
        .await?;
    assert_rejected(
        status,
        &body,
        StatusCode::NOT_FOUND,
        "OWNER_DECISION_NOT_FOUND",
    );
    let advanced = governed.advance().await?;
    assert_eq!(
        advanced["governance"]["governance"]["successorStanding"],
        json!("WAITING_REOPEN")
    );
    assert_eq!(
        advanced["governance"]["governance"]["successorWaiting"],
        json!({ "reason": "ORCHESTRATOR_KEPT", "reopenAtMs": null })
    );
    governed.host.shutdown().await
}

/// A retired profile, a profile without an execution preference and a
/// disabled provider each skip the member's turn with its own code, and
/// the runner is never called.
#[tokio::test]
async fn actors_that_cannot_run_are_skipped_without_a_runner_call() -> TestResult {
    let stub = StubRunner::start(Script::BusyOnce).await?;
    let codex = Some((CliEngine::Codex, "gpt-6.2-astra"));
    let governed = Governed::start_with(Some(stub.addr), [AGY, AGY, None, codex]).await?;
    let at = now_ms()? - 2 * 3_600_000;
    for member in 1..=3 {
        let hard = [(Uuid::now_v7(), 5), (Uuid::now_v7(), 5)];
        governed.history(
            at + 120_000 * i64::try_from(member)?,
            member,
            Uuid::now_v7(),
            &hard,
        )?;
        let small = [
            (Uuid::now_v7(), 1),
            (Uuid::now_v7(), 1),
            (Uuid::now_v7(), 1),
        ];
        let later = at + 120_000 * i64::try_from(member)? + 60_000;
        governed.history(later, member, Uuid::now_v7(), &small)?;
    }
    let retired = governed.member_profiles[1].into_uuid();
    governed
        .runtime()
        .retire_agent_profile(retired, 1, now_ms()?)?;
    let (status, body) = governed
        .send(
            "PUT",
            "/internal/v1/cli-config",
            Some(&json!({ "codexEnabled": false })),
        )
        .await?;
    assert_eq!(status, StatusCode::OK, "{body}");
    leader_leaves(&governed).await?;
    let selection = governed.settled().await?;
    assert_eq!(selection["outcome"], json!("NOT_SELECTED"), "{selection}");
    let mut skipped: Vec<_> = turns(&selection, "SUCCESSOR_STATEMENT")
        .iter()
        .map(|turn| {
            assert_eq!(turn["state"], json!("SKIPPED"), "{turn}");
            assert_eq!(turn["runId"], Value::Null);
            (
                turn["actor"]["participationId"].clone(),
                turn["failureCode"].clone(),
            )
        })
        .collect();
    skipped.sort_by_key(|(actor, _)| actor.to_string());
    let mut expected = vec![
        (governed.member(1), json!("PROFILE_RETIRED")),
        (governed.member(2), json!("NO_EXECUTION_PREFERENCE")),
        (governed.member(3), json!("PROVIDER_DISABLED")),
    ];
    expected.sort_by_key(|(actor, _)| actor.to_string());
    assert_eq!(skipped, expected);
    assert_eq!(stub.total(), 0);
    governed.host.shutdown().await
}
