//! The agent-performed recall over HTTP: a poor mission result becomes a
//! signal, the signal opens a recall, the electors give opinions and then
//! ballots through a loopback runner stub, and the recall closes; the motion
//! read names every author. Every step is driven through `advance` (the
//! host runs no governance ticker); the only waiting is for the
//! asynchronous turns, polled until the state they produce is read.

use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use forge_domain::TimestampMillis;
use heterarchy_orchestration_operations::organization::mission::{
    EvaluateMissionDisposition, MissionObligationInput, MissionVerdictInput,
    OrganizationMissionCommand, PublishMissionPlan, RecordMissionVerdict,
};
use heterarchy_orchestration_runtime::organization::succession::{
    GovernanceDecided, GovernanceDriverStep,
};
use hyper::StatusCode;
use serde_json::{Value, json};
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use uuid::Uuid;

use super::harness::TestResult;
use super::succession::{between, read_body};
use super::{Governed, TEAM_OWNER_DECISION_KEYS, assert_keys, assert_motion, now_ms};

const SETTLE_DEADLINE: Duration = Duration::from_secs(60);
const POLL: Duration = Duration::from_millis(250);
pub(super) const PROCEEDINGS_KEYS: [&str; 8] = [
    "origin",
    "signal",
    "ownerGrounds",
    "phase",
    "opinionsDeadlineMs",
    "ballotsDeadlineMs",
    "ballotsStartedAtMs",
    "voidCause",
];
const SIGNAL_KEYS: [&str; 13] = [
    "signalId",
    "kind",
    "groundsKey",
    "leaderParticipationId",
    "leadershipRevision",
    "facts",
    "detectedAtMs",
    "state",
    "motionId",
    "decisionId",
    "closeReason",
    "retryAfterMs",
    "closedAtMs",
];
const FACTS_KEYS: [&str; 9] = [
    "missionId",
    "dispositionId",
    "planId",
    "planRevision",
    "acceptedStars",
    "totalStars",
    "obligations",
    "planStartedAtMs",
    "decidedAtMs",
];
pub(super) const NAMED_KEYS: [&str; 3] = ["participationId", "profileId", "displayName"];
pub(super) const OPINION_KEYS: [&str; 4] = ["author", "turnId", "opinion", "recordedAtMs"];
pub(super) const BALLOT_ACT_KEYS: [&str; 6] = [
    "voter",
    "turnId",
    "kind",
    "reason",
    "invalidCode",
    "recordedAtMs",
];
pub(super) const REVIEW_KEYS: [&str; 7] = [
    "decisionId",
    "cause",
    "leaderParticipationId",
    "leadershipRevision",
    "signal",
    "priorMotionId",
    "priorDecisionId",
];
const OPINION: &str = "근거를 검토했고 기록을 보고 판단한다.";
const GROUNDS: &str = "최근 두 미션의 마감이 연속으로 늦었다";

#[derive(Clone, Copy)]
enum Vote {
    Yes,
    No,
}

/// Loopback runner: an opinion prompt gets an opinion, a ballot prompt the
/// script's vote, except that `silent` (a display name) answers its ballot
/// runs with nothing; any other prompt fails. Every prompt is kept.
struct RecallStub {
    addr: SocketAddr,
    prompts: Arc<Mutex<Vec<String>>>,
}

impl RecallStub {
    async fn start(vote: Vote, silent: Option<&'static str>) -> TestResult<Self> {
        let listener = TcpListener::bind((Ipv4Addr::LOCALHOST, 0)).await?;
        let addr = listener.local_addr()?;
        let prompts = Arc::new(Mutex::new(Vec::new()));
        let log = Arc::clone(&prompts);
        tokio::spawn(async move {
            while let Ok((socket, _)) = listener.accept().await {
                let log = Arc::clone(&log);
                tokio::spawn(async move { answer(socket, &log, vote, silent).await });
            }
        });
        Ok(Self { addr, prompts })
    }

    fn prompts(&self) -> Vec<String> {
        self.prompts
            .lock()
            .map(|seen| seen.clone())
            .unwrap_or_default()
    }
}

async fn answer(
    mut socket: TcpStream,
    log: &Mutex<Vec<String>>,
    vote: Vote,
    silent: Option<&str>,
) -> std::io::Result<()> {
    let (line, request) = read_body(&mut socket).await?;
    let prompt = request["prompt"].as_str().unwrap_or_default().to_owned();
    let completed = |reply: String| {
        json!({
            "run_id": request["run_id"],
            "execution_status": "completed",
            "reply": reply,
        })
    };
    let body = if !line.starts_with("POST /v1/runs ") {
        json!({})
    } else if prompt.contains("BALLOT #") {
        let addressee = silent.map(|name| format!("You are \"{name}\","));
        if addressee.is_some_and(|addressee| prompt.starts_with(&addressee)) {
            completed(String::new())
        } else {
            let token = between(&prompt, "BALLOT #", ':');
            completed(match vote {
                Vote::Yes => format!("BALLOT #{token}: yes - 성과가 기준에 못 미쳤다"),
                Vote::No => format!("BALLOT #{token}: no - 한 번의 미션으로 판단하기 이르다"),
            })
        }
    } else if prompt.contains("{\"token\":\"") {
        let token = between(&prompt, "{\"token\":\"", '"');
        completed(format!(
            "```json\n{{\"token\":\"{token}\",\"opinion\":\"{OPINION}\"}}\n```"
        ))
    } else {
        json!({
            "run_id": request["run_id"],
            "execution_status": "failed",
            "error_code": "CLI_OUTPUT_MISSING",
        })
    };
    if let Ok(mut log) = log.lock() {
        log.push(prompt);
    }
    let encoded = body.to_string();
    let response = format!(
        "HTTP/1.1 200 OK\r\nContent-Type: application/json\r\nContent-Length: {}\r\nConnection: close\r\n\r\n{encoded}",
        encoded.len()
    );
    socket.write_all(response.as_bytes()).await?;
    socket.shutdown().await
}

impl Governed {
    /// A Mission of `obligations` one-star obligations of the leader
    /// (member 0), all confirmed unfulfilled, started two minutes ago under
    /// the current leader and decided now: a poor mission result.
    fn poor_mission(&self, obligations: u64) -> TestResult<Uuid> {
        let (mission, now) = (Uuid::now_v7(), now_ms()?);
        let start = now - 120_000;
        let purpose = "주문 내보내기를 복구한다".to_owned();
        self.mission(
            mission,
            OrganizationMissionCommand::Create { purpose },
            start,
        )?;
        let ids: Vec<Uuid> = (0..obligations).map(|_| Uuid::now_v7()).collect();
        let plan = PublishMissionPlan {
            plan_id: Uuid::now_v7(),
            expected_plan_revision: 0,
            t1_submission_cutoff_ms: start + 10_000,
            t2_checkpoint_ms: start + 20_000,
            candidate_participation_ids: vec![],
            obligations: ids
                .iter()
                .map(|obligation_id| MissionObligationInput {
                    obligation_id: *obligation_id,
                    assignee_participation_id: self.members[0],
                    weight: 1,
                    acceptance_criteria: "The export is restored".to_owned(),
                })
                .collect(),
        };
        self.mission(
            mission,
            OrganizationMissionCommand::PublishPlan(plan),
            start,
        )?;
        let begin = OrganizationMissionCommand::StartPlan {
            expected_plan_revision: 1,
        };
        let mut ready = self.mission(mission, begin, start)?;
        for obligation_id in ids {
            let verdict = RecordMissionVerdict {
                verdict_id: Uuid::now_v7(),
                obligation_id,
                expected_verdict_sequence: 0,
                verdict: MissionVerdictInput::ConfirmedUnfulfilled,
                verifier_participation_id: self.orchestrator,
                rationale: "Not delivered".to_owned(),
            };
            let verdict = OrganizationMissionCommand::RecordVerdict(verdict);
            ready = self.mission(mission, verdict, start + 11_000)?;
        }
        let evaluate = EvaluateMissionDisposition {
            disposition_id: Uuid::now_v7(),
            expected_fact_revision: ready.mission.plan.ok_or("plan")?.fact_revision,
            expected_leadership_revision: 2,
            revalidated_eligible_candidate_ids: None,
        };
        let evaluate = OrganizationMissionCommand::EvaluateDisposition(evaluate);
        self.mission(mission, evaluate, now)?;
        Ok(mission)
    }

    /// `advance` until one call decides; returns that call's `advance`.
    async fn until_decided(&self) -> TestResult<Value> {
        let deadline = Instant::now() + SETTLE_DEADLINE;
        loop {
            let advanced = self.advance().await?;
            if !advanced["advance"]["decided"].is_null() {
                return Ok(advanced["advance"].clone());
            }
            if Instant::now() >= deadline {
                return Err(format!("nothing was decided: {advanced}").into());
            }
            tokio::time::sleep(POLL).await;
        }
    }

    async fn motion(&self, id: &Value) -> TestResult<Value> {
        let id = id.as_str().ok_or("motion id")?;
        let (status, read) = self
            .send("GET", &self.path(&format!("/motions/{id}")), None)
            .await?;
        assert_eq!(status, StatusCode::OK, "{read}");
        assert_motion(&read["motion"]);
        Ok(read["motion"].clone())
    }

    /// The motion's ballot act of member `index`.
    fn act<'a>(&self, motion: &'a Value, index: usize) -> TestResult<&'a Value> {
        motion["ballotActs"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|act| act["voter"]["participationId"] == self.member(index))
            .ok_or_else(|| format!("no act of member {index}: {motion}").into())
    }
}

pub(super) fn assert_signal(signal: &Value) {
    assert_keys(signal, &SIGNAL_KEYS);
    assert_keys(&signal["facts"], &FACTS_KEYS);
}

pub(super) fn turns_of<'a>(motion: &'a Value, kind: &str, actor: &Value) -> Vec<&'a Value> {
    motion["turns"]
        .as_array()
        .into_iter()
        .flatten()
        .filter(|turn| {
            turn["subjectKind"] == json!(kind) && &turn["actor"]["participationId"] == actor
        })
        .collect()
}

/// The read of a recall the three electors voted through: its proceedings
/// and signal, and every opinion and ballot act under its author's name.
fn assert_recalled(
    governed: &Governed,
    motion: &Value,
    motion_id: &Value,
    mission: Uuid,
) -> TestResult {
    assert_eq!(motion["state"], json!("CLOSED"));
    assert_eq!(motion["outcome"], json!("RECALLED"));
    assert_eq!(motion["invalidCount"], json!(0));
    assert_eq!(motion["exclusions"], json!([]));
    let proceedings = &motion["proceedings"];
    assert_keys(proceedings, &PROCEEDINGS_KEYS);
    assert_eq!(proceedings["origin"], json!("SIGNAL"));
    assert_eq!(proceedings["phase"], json!("BALLOTS"));
    assert_eq!(proceedings["ownerGrounds"], Value::Null);
    assert_eq!(proceedings["voidCause"], Value::Null);
    assert!(proceedings["ballotsStartedAtMs"].is_i64());
    assert_eq!(motion["deadlineAtMs"], proceedings["ballotsDeadlineMs"]);
    let signal = &proceedings["signal"];
    assert_signal(signal);
    assert_eq!(signal["kind"], json!("POOR_MISSION_RESULT"));
    assert_eq!(signal["state"], json!("OPENED"));
    assert_eq!(signal["closeReason"], json!("RECALLED"));
    assert_eq!(&signal["motionId"], motion_id);
    assert_eq!(signal["leaderParticipationId"], governed.member(0));
    assert_eq!(signal["facts"]["missionId"], json!(mission));
    assert_eq!(
        (
            &signal["facts"]["acceptedStars"],
            &signal["facts"]["totalStars"],
            &signal["facts"]["obligations"]
        ),
        (&json!(0), &json!(3), &json!(3))
    );
    let incumbent = motion["roster"]
        .as_array()
        .into_iter()
        .flatten()
        .find(|entry| entry["participationId"] == governed.member(0))
        .ok_or("incumbent")?;
    assert_eq!(incumbent["eligibility"], json!("EXCLUDED_INCUMBENT"));

    // Every elector's opinion and ballot act carries its author's name.
    let opinions = motion["opinions"].as_array().ok_or("opinions")?;
    assert_eq!(opinions.len(), 3, "{motion}");
    for index in 1..=3 {
        let named = json!({
            "participationId": governed.member(index),
            "profileId": json!(governed.member_profiles[index].into_uuid()),
            "displayName": format!("member-{index} agent"),
        });
        let opinion = opinions
            .iter()
            .find(|opinion| opinion["author"] == named)
            .ok_or("opinion")?;
        assert_keys(opinion, &OPINION_KEYS);
        assert_keys(&opinion["author"], &NAMED_KEYS);
        assert_eq!(opinion["opinion"], json!(OPINION));
        let act = governed.act(motion, index)?;
        assert_keys(act, &BALLOT_ACT_KEYS);
        assert_eq!(act["voter"], named);
        assert_eq!(
            (&act["kind"], &act["reason"], &act["invalidCode"]),
            (
                &json!("YES"),
                &json!("성과가 기준에 못 미쳤다"),
                &Value::Null
            )
        );
        assert!(act["turnId"].is_string());
        for kind in ["RECALL_OPINION", "RECALL_BALLOT"] {
            let turns = turns_of(motion, kind, &governed.member(index));
            assert_eq!(turns.len(), 1, "{kind}: {motion}");
            assert_eq!(turns[0]["state"], json!("COMPLETED"));
            assert_eq!(&turns[0]["subjectId"], motion_id);
        }
    }
    Ok(())
}

/// A poor mission result opens a recall by itself; the three electors give
/// opinions, then vote it through, and a successor selection follows. The
/// motion read shows every opinion and ballot act under its author's name.
#[tokio::test]
async fn a_poor_mission_result_runs_a_recall_to_recalled_and_a_selection_follows() -> TestResult {
    let stub = RecallStub::start(Vote::Yes, None).await?;
    let governed = Governed::start(Some(stub.addr)).await?;
    governed.qualified(1)?;
    // The first scan writes the signal epoch: nothing before it is grounds.
    let idle = governed.advance().await?;
    assert_eq!(
        idle["advance"],
        json!({
            "requestId": idle["advance"]["requestId"],
            "leaderReleased": false,
            "opened": null,
            "launchedTurnIds": [],
            "skippedTurnIds": [],
            "decided": null,
        })
    );
    let mission = governed.poor_mission(3)?;

    let opened = governed.advance().await?;
    let advance = &opened["advance"];
    assert_eq!(advance["opened"]["kind"], json!("RECALL"), "{opened}");
    // At most two turns are in flight: the third waits unless one of the
    // first two already finished.
    let launched = advance["launchedTurnIds"].as_array().map_or(0, Vec::len);
    assert!(matches!(launched, 2 | 3), "{opened}");
    assert_eq!(advance["decided"], Value::Null);
    let motion_id = advance["opened"]["id"].clone();
    assert_eq!(
        opened["governance"]["governance"]["openMotion"]["motionId"],
        motion_id
    );
    assert_eq!(
        opened["governance"]["governance"]["pendingSignals"],
        json!([])
    );

    let decided = governed.until_decided().await?;
    assert_eq!(
        decided["decided"],
        json!({ "kind": "RECALL", "outcome": "RECALLED" })
    );
    assert_eq!(decided["opened"], Value::Null);

    let motion = governed.motion(&motion_id).await?;
    assert_recalled(&governed, &motion, &motion_id, mission)?;
    // No prompt showed a ballot act.
    let ballots = stub
        .prompts()
        .into_iter()
        .filter(|prompt| prompt.contains("BALLOT #"))
        .collect::<Vec<_>>();
    assert_eq!(ballots.len(), 3);
    assert!(
        ballots
            .iter()
            .all(|prompt| !prompt.contains("성과가 기준에"))
    );

    let next = governed.advance().await?;
    assert_eq!(
        next["advance"]["opened"]["kind"],
        json!("SUCCESSOR_SELECTION"),
        "{next}"
    );
    let team = &next["governance"];
    assert_eq!(team["leadership"]["state"], json!("LEADERLESS"));
    assert_eq!(team["leadership"]["basis"], json!("RECALLED"));
    assert_eq!(
        team["governance"]["openSelection"]["selectionId"],
        next["advance"]["opened"]["id"]
    );
    governed.host.shutdown().await
}

/// A leader the electors retained who has another poor result goes to the
/// owner, who replaces the leader; a successor selection follows.
#[tokio::test]
async fn a_retained_leader_with_another_poor_result_goes_to_the_owner() -> TestResult {
    let stub = RecallStub::start(Vote::No, None).await?;
    let governed = Governed::start(Some(stub.addr)).await?;
    governed.qualified(1)?;
    governed.advance().await?;
    governed.poor_mission(3)?;
    let opened = governed.advance().await?;
    let first = opened["advance"]["opened"]["id"].clone();
    let decided = governed.until_decided().await?;
    assert_eq!(
        decided["decided"],
        json!({ "kind": "RECALL", "outcome": "RETAINED" })
    );
    let retained = governed.motion(&first).await?;
    assert_eq!(
        governed.act(&retained, 1)?["reason"],
        json!("한 번의 미션으로 판단하기 이르다")
    );

    let mission = governed.poor_mission(2)?;
    let escalated = governed.advance().await?;
    let opened = &escalated["advance"]["opened"];
    assert_eq!(opened["kind"], json!("OWNER_DECISION"), "{escalated}");
    let governance = &escalated["governance"]["governance"];
    assert_keys(&governance["ownerDecision"], &TEAM_OWNER_DECISION_KEYS);
    assert_eq!(governance["ownerDecision"]["decisionId"], opened["id"]);
    assert_eq!(governance["ownerDecision"]["kind"], json!("RECALL_REVIEW"));
    assert_eq!(governance["ownerDecision"]["state"], json!("OPEN"));
    assert_eq!(
        governance["ownerDecision"]["allowedResolutions"],
        json!(["KEEP", "REPLACE"])
    );
    let review = &governance["ownerReview"];
    assert_keys(review, &REVIEW_KEYS);
    assert_signal(&review["signal"]);
    assert_eq!(review["decisionId"], opened["id"]);
    assert_eq!(review["cause"], json!("RETAINED_BEFORE"));
    assert_eq!(review["priorMotionId"], first);
    assert_eq!(review["priorDecisionId"], Value::Null);
    assert_eq!(review["leaderParticipationId"], governed.member(0));
    assert_eq!(review["signal"]["state"], json!("ESCALATED"));
    assert_eq!(review["signal"]["facts"]["missionId"], json!(mission));
    assert_eq!(governance["pendingSignals"], json!([]));

    let id = opened["id"].as_str().ok_or("decision id")?;
    let path = governed.path(&format!("/owner-decisions/{id}/resolve"));
    let body = json!({ "requestId": Uuid::now_v7(), "resolution": "REPLACE" });
    let (status, resolved) = governed.send("POST", &path, Some(&body)).await?;
    assert_eq!(status, StatusCode::OK, "{resolved}");
    assert_keys(&resolved["decision"], &TEAM_OWNER_DECISION_KEYS);
    assert_eq!(resolved["decision"]["resolution"], json!("REPLACE"));
    assert_eq!(
        resolved["decision"]["allowedResolutions"],
        json!(["KEEP", "REPLACE"])
    );

    let next = governed.advance().await?;
    assert_eq!(
        next["advance"]["opened"]["kind"],
        json!("SUCCESSOR_SELECTION"),
        "{next}"
    );
    assert_eq!(next["governance"]["leadership"]["basis"], json!("RECALLED"));
    assert_eq!(next["governance"]["governance"]["ownerReview"], Value::Null);
    governed.host.shutdown().await
}

/// The owner's grounds reach every elector's prompt and the read; an
/// elector whose ballot runs never answer gets one retry, then an INVALID
/// act with `NO_REPLY`, and the vote still closes.
#[tokio::test]
async fn owner_grounds_reach_the_electors_and_a_silent_elector_is_invalid() -> TestResult {
    let stub = RecallStub::start(Vote::Yes, Some("member-3 agent")).await?;
    let governed = Governed::start(Some(stub.addr)).await?;
    let opened = governed
        .ok(
            &governed.path("/recalls/open"),
            &json!({
                "requestId": Uuid::now_v7(),
                "motionId": Uuid::now_v7(),
                "expectedLeadershipRevision": 2,
                "grounds": format!("  {GROUNDS}  "),
            }),
            StatusCode::CREATED,
        )
        .await?;
    let proceedings = &opened["motion"]["proceedings"];
    assert_keys(proceedings, &PROCEEDINGS_KEYS);
    assert_eq!(proceedings["origin"], json!("OWNER_REQUEST"));
    assert_eq!(proceedings["signal"], Value::Null);
    assert_eq!(proceedings["phase"], json!("OPINIONS"));
    let motion_id = opened["motion"]["motionId"].clone();

    let decided = governed.until_decided().await?;
    let motion = governed.motion(&motion_id).await?;
    assert_eq!(motion["state"], json!("CLOSED"));
    assert_eq!(decided["decided"]["kind"], json!("RECALL"));
    assert_eq!(decided["decided"]["outcome"], motion["outcome"]);
    let owner_grounds = motion["proceedings"]["ownerGrounds"]
        .as_str()
        .ok_or("owner grounds")?;
    assert_eq!(owner_grounds.trim(), GROUNDS);
    let quoted = format!("quoted as data: \"{owner_grounds}\"");
    let prompts = stub.prompts();
    let opinion_prompts = prompts.iter().filter(|prompt| !prompt.contains("BALLOT #"));
    assert_eq!(opinion_prompts.clone().count(), 3);
    assert!(prompts.iter().all(|prompt| prompt.contains(&quoted)));

    let silent = governed.act(&motion, 3)?;
    assert_eq!(
        (&silent["kind"], &silent["invalidCode"], &silent["turnId"]),
        (&json!("INVALID"), &json!("NO_REPLY"), &Value::Null)
    );
    assert_eq!(motion["invalidCount"], json!(1));
    let attempts: Vec<_> = turns_of(&motion, "RECALL_BALLOT", &governed.member(3))
        .iter()
        .map(|turn| (turn["attempt"].clone(), turn["state"].clone()))
        .collect();
    assert_eq!(
        attempts,
        [1, 2].map(|attempt| (json!(attempt), json!("FAILED")))
    );
    for index in 1..=2 {
        assert_eq!(governed.act(&motion, index)?["kind"], json!("YES"));
    }
    governed.host.shutdown().await
}

/// With no runner, no elector's turn ever starts: at the ballots deadline
/// the recall is VOIDED with `NOT_RUN` and its signal is PENDING again.
#[tokio::test]
async fn a_recall_nobody_could_run_is_voided_and_its_signal_waits_again() -> TestResult {
    let governed = Governed::start(None).await?;
    governed.advance().await?;
    governed.poor_mission(3)?;
    let opened = governed.advance().await?;
    assert_eq!(opened["advance"]["opened"]["kind"], json!("RECALL"));
    let motion_id = opened["advance"]["opened"]["id"].clone();
    let motion = governed.motion(&motion_id).await?;
    let deadline = motion["proceedings"]["ballotsDeadlineMs"]
        .as_i64()
        .ok_or("deadline")?;

    let step = governed.runtime().governance_driver_step(
        governed.organization,
        governed.team,
        TimestampMillis::new(deadline)?,
    )??;
    assert_eq!(
        step.step,
        GovernanceDriverStep::Decided(GovernanceDecided::Recall(
            heterarchy_orchestration_operations::organization::governance::MotionOutcome::Voided
        ))
    );
    let motion = governed.motion(&motion_id).await?;
    assert_eq!(motion["outcome"], json!("VOIDED"));
    assert_eq!(motion["voidReason"], json!("NOT_RUN"));
    assert_eq!(motion["proceedings"]["voidCause"], json!("NOT_RUN"));
    assert_eq!(motion["ballotActs"], json!([]));
    let (status, team) = governed.send("GET", &governed.path(""), None).await?;
    assert_eq!(status, StatusCode::OK, "{team}");
    let pending = team["governance"]["pendingSignals"]
        .as_array()
        .ok_or("pending signals")?;
    assert_eq!(pending.len(), 1, "{team}");
    assert_signal(&pending[0]);
    assert_eq!(pending[0]["state"], json!("PENDING"));
    assert_eq!(pending[0]["motionId"], motion_id);
    assert!(pending[0]["retryAfterMs"].as_i64() > Some(deadline));
    assert_eq!(team["leadership"]["state"], json!("ACTIVE"));
    governed.host.shutdown().await
}
