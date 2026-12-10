//! The replacement of the Orchestrator over HTTP: the owner asks the team
//! leaders, they give opinions and vote through a loopback runner stub, the
//! selection round runs a statement and a verdict turn, and the selected
//! leader takes the seat. Every step is driven through the Organization's
//! `advance` (the host runs no governance ticker); the only waiting is for
//! the asynchronous turns. The key sets below are the gateway's closed
//! schema: a drift fails here.

use std::net::{Ipv4Addr, SocketAddr};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use forge_domain::TimestampMillis;
use heterarchy_orchestration_operations::WorkspaceParticipationId;
use heterarchy_orchestration_operations::organization::{
    CreateOrganizationCommand, OrganizationId,
};
use hyper::StatusCode;
use serde_json::{Value, json};
use tokio::io::AsyncWriteExt;
use tokio::net::{TcpListener, TcpStream};
use uuid::Uuid;

use super::harness::TestResult;
use super::recall::{BALLOT_ACT_KEYS, NAMED_KEYS, OPINION_KEYS, PROCEEDINGS_KEYS, turns_of};
use super::succession::{M2, PROBE_REPLIES, between, completed, read_body};
use super::{AGY, Governed, assert_keys, assert_rejected, form_team, governed_profile, now_ms};

const SETTLE_DEADLINE: Duration = Duration::from_secs(60);
const POLL: Duration = Duration::from_millis(250);
const OPINION: &str = "기록을 보고 교체가 필요하다고 판단한다.";
const REASON: &str = "직접 관리한 팀의 결과가 기준에 못 미쳤다";
/// The runs of the whole replacement, by kind.
const RUNS: [&str; 6] = [
    "ballot",
    "ballot",
    "opinion",
    "opinion",
    "statement",
    "verdict",
];
const GROUNDS: &str = "직접 관리한 팀의 미션이 연속으로 실패했다";

const GOVERNANCE_KEYS: [&str; 10] = [
    "organizationId",
    "orchestrator",
    "policy",
    "leaders",
    "pendingSignals",
    "replacement",
    "motion",
    "selection",
    "ownerDecision",
    "history",
];
const SEAT_KEYS: [&str; 7] = [
    "actor",
    "seatRevision",
    "seatedAtMs",
    "standing",
    "retention",
    "verifierMistakes",
    "verifierBaselineMs",
];
const POLICY_KEYS: [&str; 10] = [
    "leaderCount",
    "countedLeaderCount",
    "votePossible",
    "requiredQuorum",
    "minimumYes",
    "opinionsWindowMs",
    "ballotsWindowMs",
    "verifierMistakesBeforeReplacement",
    "failedRoundsBeforeOwner",
    "successorPolicy",
];
const LEADER_KEYS: [&str; 7] = [
    "teamId",
    "teamName",
    "leader",
    "leadershipRevision",
    "standing",
    "candidateBlock",
    "disqualifiedReason",
];
const REPLACEMENT_KEYS: [&str; 9] = [
    "replacementId",
    "seatRevision",
    "state",
    "causeKind",
    "causeId",
    "failedRounds",
    "openedAtMs",
    "closedAtMs",
    "closedBy",
];
const HISTORY_KEYS: [(&str, &[&str]); 4] = [
    (
        "seats",
        &[
            "seatRevision",
            "actor",
            "seatedAtMs",
            "endedAtMs",
            "basis",
            "basisRef",
        ],
    ),
    (
        "motions",
        &[
            "motionId",
            "seatRevision",
            "origin",
            "outcome",
            "voidReason",
            "openedAtMs",
            "closedAtMs",
        ],
    ),
    (
        "selections",
        &[
            "selectionId",
            "replacementId",
            "seatRevision",
            "round",
            "outcome",
            "notSelectedReason",
            "voidReason",
            "selectedParticipationId",
            "countsAsFailedRound",
            "openedAtMs",
            "closedAtMs",
        ],
    ),
    (
        "decisions",
        &[
            "decisionId",
            "kind",
            "cause",
            "state",
            "resolution",
            "countsAsRetention",
            "openedAtMs",
            "closedAtMs",
        ],
    ),
];
const MOTION_KEYS: [&str; 20] = [
    "motionId",
    "organizationId",
    "seatRevision",
    "subject",
    "state",
    "openedAtMs",
    "closedAtMs",
    "electorateCount",
    "requiredQuorum",
    "minimumYes",
    "outcome",
    "voidReason",
    "tally",
    "invalidCount",
    "electorate",
    "proceedings",
    "opinions",
    "ballotActs",
    "exclusions",
    "turns",
];
const ELECTOR_KEYS: [&str; 6] = [
    "elector",
    "teamId",
    "teamName",
    "leadershipRevisionAtOpen",
    "standing",
    "stillLeader",
];
const SELECTION_KEYS: [&str; 21] = [
    "selectionId",
    "organizationId",
    "replacementId",
    "seatRevision",
    "round",
    "state",
    "phase",
    "verifier",
    "openedAtMs",
    "statementsDeadlineMs",
    "verificationDeadlineMs",
    "verificationStartedAtMs",
    "closedAtMs",
    "outcome",
    "notSelectedReason",
    "voidReason",
    "selected",
    "countsAsFailedRound",
    "members",
    "statements",
    "turns",
];
const MEMBER_KEYS: [&str; 19] = [
    "leader",
    "teamId",
    "teamName",
    "leadershipRevisionAtOpen",
    "joinedAtMs",
    "acceptedCount",
    "highDifficultyAcceptedCount",
    "acceptedWeight",
    "assignedWeight",
    "disqualifiedReason",
    "eligibility",
    "fixedRole",
    "candidacy",
    "verifierPool",
    "mayVerify",
    "result",
    "rank",
    "tied",
    "selected",
];
const DECISION_KEYS: [&str; 14] = [
    "decisionId",
    "kind",
    "cause",
    "state",
    "seatRevision",
    "openedAtMs",
    "closedAtMs",
    "resolution",
    "appointed",
    "countsAsRetention",
    "allowedResolutions",
    "review",
    "appointment",
    "stalled",
];
const REVIEW_KEYS: [&str; 4] = ["signal", "ownerGrounds", "priorMotion", "priorDecisionId"];
const ADVANCE_KEYS: [&str; 6] = [
    "requestId",
    "opened",
    "launchedTurnIds",
    "skippedTurnIds",
    "decided",
    "seated",
];

fn assert_each(list: &Value, keys: &[&str]) {
    for item in list.as_array().into_iter().flatten() {
        assert_keys(item, keys);
    }
}

fn assert_motion(motion: &Value) {
    assert_keys(motion, &MOTION_KEYS);
    assert_keys(&motion["subject"], &NAMED_KEYS);
    assert_each(&motion["electorate"], &ELECTOR_KEYS);
    assert_keys(&motion["proceedings"], &PROCEEDINGS_KEYS);
    assert_each(&motion["opinions"], &OPINION_KEYS);
    assert_each(&motion["ballotActs"], &BALLOT_ACT_KEYS);
}

fn assert_selection(selection: &Value) {
    assert_keys(selection, &SELECTION_KEYS);
    assert_each(&selection["members"], &MEMBER_KEYS);
}

fn assert_decision(decision: &Value) {
    assert_keys(decision, &DECISION_KEYS);
    if !decision["review"].is_null() {
        assert_keys(&decision["review"], &REVIEW_KEYS);
    }
}

/// The closed shape of a `GET …/governance` body, down to every object it
/// carries.
fn assert_governance(governance: &Value) {
    assert_keys(governance, &GOVERNANCE_KEYS);
    assert_keys(&governance["orchestrator"], &SEAT_KEYS);
    assert_keys(&governance["orchestrator"]["actor"], &NAMED_KEYS);
    assert_keys(&governance["policy"], &POLICY_KEYS);
    assert_each(&governance["leaders"], &LEADER_KEYS);
    assert_keys(&governance["history"], &HISTORY_KEYS.map(|(list, _)| list));
    for (list, keys) in HISTORY_KEYS {
        assert_each(&governance["history"][list], keys);
    }
    for (key, assert) in [
        (
            "replacement",
            (|value| assert_keys(value, &REPLACEMENT_KEYS)) as fn(&Value),
        ),
        ("motion", assert_motion),
        ("selection", assert_selection),
        ("ownerDecision", assert_decision),
    ] {
        if !governance[key].is_null() {
            assert(&governance[key]);
        }
    }
}

/// Loopback runner: an opinion prompt gets an opinion, a ballot prompt a
/// yes, a statement prompt the probe statement and a verifier prompt the
/// probe verdict, each with the turn's token; the kind and prompt of every
/// run are logged.
struct OrchestratorStub {
    addr: SocketAddr,
    seen: Arc<Mutex<Vec<(&'static str, String)>>>,
}

impl OrchestratorStub {
    async fn start() -> TestResult<Self> {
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
                tokio::spawn(async move { answer(socket, &replies, &log).await });
            }
        });
        Ok(Self { addr, seen })
    }

    fn seen(&self) -> Vec<(&'static str, String)> {
        let mut seen = self
            .seen
            .lock()
            .map(|seen| seen.clone())
            .unwrap_or_default();
        seen.sort_unstable();
        seen
    }
}

async fn answer(
    mut socket: TcpStream,
    replies: &[(Value, Value); 2],
    log: &Mutex<Vec<(&'static str, String)>>,
) -> std::io::Result<()> {
    let (line, request) = read_body(&mut socket).await?;
    let prompt = request["prompt"].as_str().unwrap_or_default();
    let reply = |reply: String| {
        json!({
            "run_id": request["run_id"],
            "execution_status": "completed",
            "reply": reply,
        })
    };
    let (kind, body) = if !line.starts_with("POST /v1/runs ") {
        (None, json!({}))
    } else if prompt.contains("independent verifier") {
        let token = between(prompt, "<goal|plan|risks|handover> #", ':');
        (Some("verdict"), completed(&request, &replies[1], token))
    } else if prompt.contains("BALLOT #") {
        let token = between(prompt, "BALLOT #", ':');
        (
            Some("ballot"),
            reply(format!("BALLOT #{token}: yes - {REASON}")),
        )
    } else if prompt.contains("\"stand\":") {
        let token = between(prompt, "{\"token\":\"", '"');
        (Some("statement"), completed(&request, &replies[0], token))
    } else {
        let token = between(prompt, "{\"token\":\"", '"');
        (
            Some("opinion"),
            reply(format!(
                "```json\n{{\"token\":\"{token}\",\"opinion\":\"{OPINION}\"}}\n```"
            )),
        )
    };
    if let (Some(kind), Ok(mut log)) = (kind, log.lock()) {
        log.push((kind, prompt.to_owned()));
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
    /// A second Team of three new members, the first seated as its leader
    /// through the merit loop like member 0 of the fixture's Team, with one
    /// more Mission of that leader; returns the leader, its profile and that
    /// Mission. The fixture's own Team stays current.
    fn led_team(&mut self) -> TestResult<(WorkspaceParticipationId, Uuid, Uuid)> {
        let base = now_ms()? - 3 * 3_600_000;
        let profiles = (0..3)
            .map(|index| governed_profile(self.runtime(), &format!("lead-{index}"), AGY))
            .collect::<TestResult<Vec<_>>>()?;
        let (team, members, revision) =
            form_team(self.runtime(), self.organization, "Edge", &profiles, base)?;
        let home = (
            std::mem::replace(&mut self.team, team),
            std::mem::replace(&mut self.members, members.clone()),
            std::mem::replace(&mut self.team_revision, revision),
        );
        let mission = Uuid::now_v7();
        let seated = self
            .seat(base)
            .and_then(|()| self.history(base + 3_600_000, 0, mission, &[(Uuid::now_v7(), 1)]));
        (self.team, self.members, self.team_revision) = home;
        seated?;
        Ok((members[0], profiles[0].into_uuid(), mission))
    }

    fn og(&self, suffix: &str) -> String {
        format!(
            "/internal/v1/organizations/{}/governance{suffix}",
            self.organization.into_uuid()
        )
    }

    async fn org_read(&self, suffix: &str) -> TestResult<Value> {
        let (status, read) = self.send("GET", &self.og(suffix), None).await?;
        assert_eq!(status, StatusCode::OK, "{suffix}: {read}");
        Ok(read)
    }

    /// `POST …/governance/advance`: run the Organization's due steps now;
    /// checks the response shape.
    async fn org_advance(&self) -> TestResult<Value> {
        let body = json!({ "requestId": Uuid::now_v7() });
        let (status, advanced) = self.send("POST", &self.og("/advance"), Some(&body)).await?;
        assert_eq!(status, StatusCode::OK, "{advanced}");
        assert_keys(&advanced, &["advance", "governance"]);
        let advance = &advanced["advance"];
        assert_keys(advance, &ADVANCE_KEYS);
        assert_eq!(advance["requestId"], body["requestId"]);
        for (key, keys) in [
            ("opened", &["kind", "id"][..]),
            ("decided", &["kind", "id", "outcome"]),
            ("seated", &["seatRevision", "actor"]),
        ] {
            if !advance[key].is_null() {
                assert_keys(&advance[key], keys);
            }
        }
        assert_governance(&advanced["governance"]);
        Ok(advanced)
    }

    /// `POST …/orchestrator-recall/open` on the seat `revision`.
    async fn ask(&self, revision: u64, grounds: Value) -> TestResult<(StatusCode, Value)> {
        let body = json!({
            "requestId": Uuid::now_v7(),
            "expectedSeatRevision": revision,
            "grounds": grounds,
        });
        self.send("POST", &self.og("/orchestrator-recall/open"), Some(&body))
            .await
    }
}

fn named(participation: WorkspaceParticipationId, profile: Uuid, name: &str) -> Value {
    json!({
        "participationId": participation.into_uuid(),
        "profileId": profile,
        "displayName": name,
    })
}

/// The read of the vote both leaders passed: every elector's opinion and
/// ballot act under its name, each from one completed run.
fn assert_vote(motion: &Value, electors: [(&Value, bool); 2]) -> TestResult {
    assert_motion(motion);
    assert_eq!(
        (&motion["state"], &motion["outcome"]),
        (&json!("CLOSED"), &json!("REPLACE"))
    );
    assert_eq!(
        motion["tally"],
        json!({ "yesCount": 2, "noCount": 0, "abstainCount": 0, "absentCount": 0 })
    );
    assert_eq!(
        motion["proceedings"]["ownerGrounds"]
            .as_str()
            .map(str::trim),
        Some(GROUNDS)
    );
    for (elector, still_leader) in electors {
        let entry = motion["electorate"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|entry| &entry["elector"] == elector)
            .ok_or("elector")?;
        assert_eq!(entry["stillLeader"], json!(still_leader), "{entry}");
        let opinion = motion["opinions"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|opinion| &opinion["author"] == elector)
            .ok_or("opinion")?;
        assert_eq!(opinion["opinion"], json!(OPINION));
        let act = motion["ballotActs"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|act| &act["voter"] == elector)
            .ok_or("ballot act")?;
        assert_eq!(
            (&act["kind"], &act["reason"]),
            (&json!("YES"), &json!(REASON))
        );
        for kind in ["ORCHESTRATOR_OPINION", "ORCHESTRATOR_BALLOT"] {
            let turns = turns_of(motion, kind, &elector["participationId"]);
            assert_eq!(turns.len(), 1, "{kind}: {motion}");
            assert_eq!(turns[0]["state"], json!("COMPLETED"));
            assert!(turns[0]["runId"].is_string());
        }
    }
    Ok(())
}

/// The round: the stander's statement, judged by the other leader.
fn assert_round(selection: &Value, stander: &Value, verifier: &Value) -> TestResult {
    assert_selection(selection);
    assert_eq!(selection["outcome"], json!("SELECTED"));
    assert_eq!(selection["selected"], *stander);
    assert_eq!(selection["verifier"], *verifier);
    let judgments = selection["statements"][0]["judgments"]
        .as_array()
        .ok_or("judgments")?;
    assert_eq!(judgments.len(), 4, "{selection}");
    for (kind, actor) in [
        ("ORCHESTRATOR_STATEMENT", stander),
        ("ORCHESTRATOR_VERDICT", verifier),
    ] {
        let turns = turns_of(selection, kind, &actor["participationId"]);
        assert_eq!(turns.len(), 1, "{kind}: {selection}");
        assert_eq!(turns[0]["state"], json!("COMPLETED"));
    }
    Ok(())
}

impl Governed {
    /// The participations JOINED in the fixture's Team, from the ledger.
    async fn joined(&self) -> TestResult<Vec<Value>> {
        let path = format!(
            "/internal/v1/organizations/{}/ledger",
            self.organization.into_uuid()
        );
        let (status, ledger) = self.send("GET", &path, None).await?;
        assert_eq!(status, StatusCode::OK, "{ledger}");
        let core = ledger["teams"]
            .as_array()
            .into_iter()
            .flatten()
            .find(|team| team["team"]["teamId"] == json!(self.team))
            .ok_or("core team")?;
        Ok(core["members"]
            .as_array()
            .into_iter()
            .flatten()
            .map(|member| member["participationId"].clone())
            .collect())
    }

    /// `advance` until one call seats a successor; returns that call and
    /// every `decided` seen on the way.
    async fn until_seated(&self) -> TestResult<(Value, Vec<Value>)> {
        let deadline = Instant::now() + SETTLE_DEADLINE;
        let mut decided = Vec::new();
        loop {
            let advanced = self.org_advance().await?;
            let advance = &advanced["advance"];
            if !advance["decided"].is_null() {
                decided.push(advance["decided"].clone());
            }
            if !advance["seated"].is_null() {
                return Ok((advanced, decided));
            }
            if Instant::now() >= deadline {
                return Err(format!("nobody was seated: {advanced}").into());
            }
            tokio::time::sleep(POLL).await;
        }
    }
}

/// The owner asks; both leaders give an opinion and vote to replace; the
/// leader of the fixture's Team stands, the other leader (not qualified)
/// verifies, and the stander takes the seat. The former Orchestrator then
/// is a JOINED member of the stander's Team, the read shows the new seat
/// with the ended one in history, and the vote read names the author of
/// every opinion and ballot act.
#[tokio::test]
async fn the_leaders_replace_the_orchestrator_and_the_selected_leader_takes_the_seat() -> TestResult
{
    let stub = OrchestratorStub::start().await?;
    let mut governed = Governed::start(Some(stub.addr)).await?;
    governed.qualified(0)?;
    let (edge, edge_profile, edge_mission) = governed.led_team()?;
    let stander = named(
        governed.members[0],
        governed.member_profiles[0].into_uuid(),
        "member-0 agent",
    );
    let verifier = named(edge, edge_profile, "lead-0 agent");

    let before = governed.org_read("").await?;
    assert_governance(&before);
    assert_eq!(
        before["orchestrator"]["actor"]["participationId"],
        json!(governed.orchestrator.into_uuid())
    );
    assert_eq!(before["orchestrator"]["seatRevision"], json!(1));
    assert_eq!(before["leaders"].as_array().map(Vec::len), Some(2));
    assert_eq!(
        (
            &before["policy"]["votePossible"],
            &before["policy"]["requiredQuorum"]
        ),
        (&json!(true), &json!(2))
    );

    let (status, opened) = governed.ask(1, json!(format!("  {GROUNDS}  "))).await?;
    assert_eq!(status, StatusCode::CREATED, "{opened}");
    assert_keys(&opened, &["opened", "governance", "replayed"]);
    assert_governance(&opened["governance"]);
    assert_eq!(opened["opened"]["kind"], json!("MOTION"));
    let motion_id = opened["opened"]["id"].clone();
    assert_eq!(opened["governance"]["motion"]["motionId"], motion_id);

    let (seated, decided) = governed.until_seated().await?;
    assert_eq!(decided.len(), 2, "{decided:?}");
    assert_eq!(
        decided[0],
        json!({ "kind": "MOTION", "id": motion_id, "outcome": "REPLACE" })
    );
    assert_eq!(
        (&decided[1]["kind"], &decided[1]["outcome"]),
        (&json!("SELECTION"), &json!("SELECTED"))
    );
    let selection_id = decided[1]["id"].clone();
    assert_eq!(
        seated["advance"]["seated"],
        json!({
            "seatRevision": 2,
            "actor": {
                "participationId": stander["participationId"],
                "profileId": stander["profileId"],
            },
        })
    );

    let governance = &seated["governance"];
    assert_eq!(governance["orchestrator"]["actor"], stander);
    assert_eq!(
        (
            &governance["orchestrator"]["seatRevision"],
            &governance["orchestrator"]["standing"]
        ),
        (&json!(2), &json!("SEATED"))
    );
    for open in ["motion", "selection", "ownerDecision"] {
        assert_eq!(governance[open], Value::Null, "{open}");
    }
    let history = &governance["history"];
    let ended = &history["seats"][0];
    assert_eq!(
        (&ended["seatRevision"], &ended["basis"]),
        (&json!(1), &json!("CREATED"))
    );
    assert_eq!(
        ended["actor"]["participationId"],
        json!(governed.orchestrator.into_uuid())
    );
    assert_eq!(history["motions"][0]["motionId"], motion_id);
    assert_eq!(history["selections"][0]["selectionId"], selection_id);

    // The vote read: every elector's opinion and ballot under its name.
    let id = motion_id.as_str().ok_or("motion id")?;
    let motion = governed.org_read(&format!("/motions/{id}")).await?["motion"].clone();
    assert_vote(&motion, [(&stander, false), (&verifier, true)])?;

    // The round: the stander's statement, judged by the other leader.
    let id = selection_id.as_str().ok_or("selection id")?;
    let selection = governed.org_read(&format!("/selections/{id}")).await?["selection"].clone();
    assert_round(&selection, &stander, &verifier)?;
    let seen = stub.seen();
    let kinds: Vec<&str> = seen.iter().map(|(kind, _)| *kind).collect();
    assert_eq!(kinds, RUNS);
    // The verifier judges against the record of the candidate's Team, not
    // its own: the statement's citations are checked against that Team.
    let verdict = &seen[5].1;
    assert!(verdict.contains(&M2.to_string()), "{verdict}");
    assert!(!verdict.contains(&edge_mission.to_string()), "{verdict}");

    // The former Orchestrator joined the stander's Team; the stander left.
    let joined = governed.joined().await?;
    assert!(
        joined.contains(&json!(governed.orchestrator.into_uuid())),
        "{joined:?}"
    );
    assert!(!joined.contains(&stander["participationId"]), "{joined:?}");
    governed.host.shutdown().await
}

/// What only the HTTP layer can get wrong: the required `grounds` key, a
/// stale seat, no leader at all, one leader (the owner's review), and a
/// `participationId` wrongly present or absent on resolve.
#[tokio::test]
async fn owner_requests_and_answers_are_checked_at_the_boundary() -> TestResult {
    let governed = Governed::start(None).await?;
    let body = json!({ "requestId": Uuid::now_v7(), "expectedSeatRevision": 1 });
    let (status, _) = governed
        .send(
            "POST",
            &governed.og("/orchestrator-recall/open"),
            Some(&body),
        )
        .await?;
    assert_eq!(status, StatusCode::UNPROCESSABLE_ENTITY);
    let (status, stale) = governed.ask(2, Value::Null).await?;
    assert_rejected(status, &stale, StatusCode::CONFLICT, "STALE_SEAT_REVISION");

    // One leader: no vote is possible, the owner reviews.
    let (status, opened) = governed.ask(1, Value::Null).await?;
    assert_eq!(status, StatusCode::CREATED, "{opened}");
    assert_governance(&opened["governance"]);
    assert_eq!(opened["opened"]["kind"], json!("OWNER_DECISION"));
    let decision = &opened["governance"]["ownerDecision"];
    assert_eq!(decision["decisionId"], opened["opened"]["id"]);
    assert_eq!(
        (&decision["kind"], &decision["cause"]),
        (&json!("ORCHESTRATOR_REVIEW"), &json!("TOO_FEW_LEADERS"))
    );
    assert_eq!(decision["allowedResolutions"], json!(["KEEP", "REPLACE"]));
    assert_eq!(opened["governance"]["motion"], Value::Null);

    let id = opened["opened"]["id"].as_str().ok_or("decision id")?;
    let path = governed.og(&format!("/owner-decisions/{id}/resolve"));
    for (resolution, participation) in [("KEEP", governed.member(0)), ("APPOINT", Value::Null)] {
        let body = json!({
            "requestId": Uuid::now_v7(),
            "resolution": resolution,
            "participationId": participation,
        });
        let (status, refused) = governed.send("POST", &path, Some(&body)).await?;
        assert_rejected(
            status,
            &refused,
            StatusCode::CONFLICT,
            "OWNER_DECISION_NOT_RESOLVABLE",
        );
    }
    let body = json!({
        "requestId": Uuid::now_v7(),
        "resolution": "KEEP",
        "participationId": null,
    });
    let (status, kept) = governed.send("POST", &path, Some(&body)).await?;
    assert_eq!(status, StatusCode::OK, "{kept}");
    assert_keys(&kept, &["decision", "replayed"]);
    assert_decision(&kept["decision"]);
    assert_eq!(kept["decision"]["state"], json!("RESOLVED"));

    // An Organization without any team leader refuses the request.
    let bare = OrganizationId::from_uuid(Uuid::now_v7())?;
    governed
        .runtime()
        .create_organization(&CreateOrganizationCommand {
            request_id: Uuid::now_v7(),
            organization_id: bare,
            display_name: "Bare Org".to_owned(),
            purpose: "Nobody leads a team yet".to_owned(),
            orchestrator_profile_id: governed_profile(governed.runtime(), "bare", AGY)?,
            observed_at: TimestampMillis::new(now_ms()?)?,
        })??;
    let body = json!({ "requestId": Uuid::now_v7(), "expectedSeatRevision": 1, "grounds": null });
    let path = format!(
        "/internal/v1/organizations/{}/governance/orchestrator-recall/open",
        bare.into_uuid()
    );
    let (status, refused) = governed.send("POST", &path, Some(&body)).await?;
    assert_rejected(status, &refused, StatusCode::CONFLICT, "NO_TEAM_LEADER");
    governed.host.shutdown().await
}
