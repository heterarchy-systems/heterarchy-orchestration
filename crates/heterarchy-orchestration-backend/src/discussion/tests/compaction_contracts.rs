use std::net::SocketAddr;
use std::path::Path;

use serde_json::{Value, json};

use super::*;
use crate::discussion::wire::{DiscussionAppliedPersonasWire, DiscussionStatus};

async fn assert_manual_and_replace_compactions(
    addr: SocketAddr,
    token: &str,
    sid: &str,
    runner: &MockRunnerServer,
) -> TestResult {
    let (bad_req_status, _) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/compactions"),
        Some(token),
        Some(&json!({ "unknownField": true })),
    )
    .await?;
    assert_eq!(bad_req_status, StatusCode::BAD_REQUEST);

    let (_, completed) = http_json(
        addr,
        "GET",
        &format!("/v1/discussions/{sid}"),
        Some(token),
        None,
    )
    .await?;
    assert_eq!(completed["status"], "completed");
    let auto_compactions = completed["compactions"]
        .as_array()
        .ok_or("missing compactions array")?;
    assert_eq!(auto_compactions.len(), 2);
    assert_eq!(auto_compactions[0]["source"], "auto");
    assert_eq!(auto_compactions[0]["roundIndex"], 1);
    assert_eq!(auto_compactions[0]["upToTurnSeq"], 3);
    assert_eq!(auto_compactions[1]["source"], "auto");
    assert_eq!(auto_compactions[1]["roundIndex"], 2);
    assert_eq!(auto_compactions[1]["upToTurnSeq"], 6);

    let (first_status, after_first) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/compactions"),
        Some(token),
        Some(&json!({ "focusNote": "WAL 및 락 경합 위주" })),
    )
    .await?;
    assert_eq!(first_status, StatusCode::OK);
    let compactions_after_first = after_first["compactions"]
        .as_array()
        .ok_or("missing compactions after manual")?;
    assert_eq!(compactions_after_first.len(), 3);
    let mod_entry = &compactions_after_first[2];
    assert_eq!(mod_entry["source"], "moderator");
    assert_eq!(mod_entry["roundIndex"], 2);
    assert_eq!(mod_entry["upToTurnSeq"], 6);
    assert_eq!(mod_entry["headline"], "WAL 및 락 경합 중심 압축");
    assert!(mod_entry["summaryMarkdown"].as_str().is_some_and(|text| {
        text.contains("## 합의된 핵심 결정")
            && text.contains("## 핵심 쟁점 및 기각된 대안")
            && text.contains("## 남은 검증 전제")
    }));
    assert_eq!(mod_entry["anchoredTurnSeqs"], json!([1, 3, 6]));
    assert_eq!(mod_entry["omittedTurnSeqs"], json!([]));

    let (replace_status, after_replace) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/compactions"),
        Some(token),
        Some(&json!({})),
    )
    .await?;
    assert_eq!(replace_status, StatusCode::OK);
    let compactions_after_replace = after_replace["compactions"]
        .as_array()
        .ok_or("missing compactions after second manual")?;
    assert_eq!(compactions_after_replace.len(), 3);
    assert_eq!(compactions_after_replace[2]["source"], "moderator");
    assert_eq!(compactions_after_replace[2]["headline"], "재압축 결정 갱신");

    let calls = runner.calls.lock().map_err(|_| "lock poisoned")?;
    let focused_call = calls
        .iter()
        .find(|c| c.prompt.contains("[COMPACTION FOCUS NOTE]"))
        .ok_or("missing focused compaction prompt")?;
    assert!(focused_call.prompt.contains("WAL 및 락 경합 위주"));
    assert!(focused_call.prompt.contains("Turn 1"));
    assert!(focused_call.prompt.contains("Turn 6"));
    Ok(())
}

async fn assert_fork_and_empty_compaction_rejection(
    addr: SocketAddr,
    token: &str,
    sid: &str,
    dir: &Path,
) -> TestResult {
    let (fork_status, forked) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/fork"),
        Some(token),
        Some(&json!({ "upToTurnSeq": 3, "branchLabel": "1R 분기" })),
    )
    .await?;
    assert_eq!(fork_status, StatusCode::CREATED);
    let forked_compactions = forked["compactions"]
        .as_array()
        .ok_or("missing forked compactions")?;
    assert_eq!(forked_compactions.len(), 1);
    assert_eq!(forked_compactions[0]["upToTurnSeq"], 3);
    assert_eq!(forked_compactions[0]["source"], "auto");

    let empty_sid = "disc-zero-turns";
    {
        let mut raw_store = DiscussionStore::open(dir, 1_700_000_900_000)?;
        let harness = load_default_preset(None)?;
        let empty_models: Value = sample_create_payload("x")["models"].clone();
        raw_store.create_session(&NewSessionRecord {
            session_id: empty_sid,
            request_id: "req-empty",
            title: "빈 세션",
            goal: "0턴",
            preset_id: &harness.active_preset_id,
            harness_version: &harness.version,
            workspace_id: None,
            workspace_name: None,
            workspace_path: None,
            models: &serde_json::from_value(empty_models)?,
            attached_skills: &[],
            skill_instructions: &[],
            image_paths: &[],
            personas: &DiscussionAppliedPersonasWire::default(),
            enable_web_search: false,
            enable_ui_mockups: false,
            round_counter: 1,
            max_rounds: 2,
            round1_mode: None,
            steps: &[],
            now_ms: 1_700_000_900_000,
        })?;
        raw_store.update_progress(&crate::discussion::store::ProgressUpdateParams {
            session_id: empty_sid,
            status: DiscussionStatus::Unavailable,
            round_counter: 1,
            max_rounds: 2,
            steps: &[],
            active_step: None,
            unavailable_message: Some("0턴 실패 세션"),
            quota_exhausted_role: None,
            stopped_by_user: false,
            step_started_at_ms: None,
            now_ms: 1_700_000_900_100,
        })?;
    }
    let (zero_turns_status, _) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{empty_sid}/compactions"),
        Some(token),
        Some(&json!({})),
    )
    .await?;
    assert_eq!(zero_turns_status, StatusCode::CONFLICT);
    Ok(())
}

#[tokio::test]
async fn compaction_auto_append_manual_endpoint_and_fork_slicing_contracts() -> TestResult {
    let dir = TempDir::create("discussion-compaction-http")?;
    let step1_started = Arc::new(Notify::new());
    let release_step1 = Arc::new(Notify::new());
    let step1_started_ref = Arc::clone(&step1_started);
    let release_step1_ref = Arc::clone(&release_step1);

    let runner = MockRunnerServer::start(move |call_idx, call| {
        if call.prompt.contains("[OUTPUT CONTRACT]") && call.prompt.contains("summaryMarkdown") {
            if call.prompt.contains("[COMPACTION FOCUS NOTE]") {
                return MockRunnerReply::Immediate {
                    reply: json!({
                        "headline": "WAL 및 락 경합 중심 압축",
                        "summaryMarkdown": "## 합의된 핵심 결정\nWAL 패시브 체크포인트 채택\n\n## 핵심 쟁점 및 기각된 대안\n동기 전역 락 기각\n\n## 남은 검증 전제\n부하 테스트 확인 필요"
                    })
                    .to_string(),
                    emit_live_thinking: false,
                };
            }
            return MockRunnerReply::Immediate {
                reply: "## 합의된 핵심 결정\n재압축 결정 갱신\n\n## 핵심 쟁점 및 기각된 대안\n단순 폴링 기각\n\n## 남은 검증 전제\n재시작 복구 확인".to_owned(),
                emit_live_thinking: false,
            };
        }

        match call_idx {
            0 => MockRunnerReply::HoldUntilReleased {
                notify_started: Arc::clone(&step1_started_ref),
                release: Arc::clone(&release_step1_ref),
                reply: "1R A 핵심 제안".to_owned(),
            },
            5 => MockRunnerReply::Immediate {
                reply: "[DEBATE_STATUS: CONCLUDED]\n2R 중재자 최종 결론".to_owned(),
                emit_live_thinking: false,
            },
            _ => MockRunnerReply::Immediate {
                reply: format!("단계 {} 발언", call_idx + 1),
                emit_live_thinking: false,
            },
        }
    })
    .await?;

    let (addr, token, state, _worker, shutdown, server) =
        start_backend(dir.path(), Some(runner.addr)).await?;

    let (missing_status, _) = http_json(
        addr,
        "POST",
        "/v1/discussions/disc-does-not-exist/compactions",
        Some(&token),
        Some(&json!({})),
    )
    .await?;
    assert_eq!(missing_status, StatusCode::NOT_FOUND);

    let (_, created) = http_json(
        addr,
        "POST",
        "/v1/discussions",
        Some(&token),
        Some(&sample_create_payload("Compaction 통합 계약 테스트")),
    )
    .await?;
    let sid = created["sessionId"].as_str().ok_or("missing sessionId")?;
    step1_started.notified().await;

    let (running_status, _) = http_json(
        addr,
        "POST",
        &format!("/v1/discussions/{sid}/compactions"),
        Some(&token),
        Some(&json!({})),
    )
    .await?;
    assert_eq!(running_status, StatusCode::CONFLICT);

    release_step1.notify_waiters();
    let _frames =
        collect_sse_until_done(addr, &format!("/v1/discussions/{sid}/stream"), &token).await?;

    assert_manual_and_replace_compactions(addr, &token, sid, &runner).await?;
    assert_fork_and_empty_compaction_rejection(addr, &token, sid, dir.path()).await?;

    shutdown.cancel();
    server.await??;
    state.stop_admission();
    state.drain().await;
    Ok(())
}
