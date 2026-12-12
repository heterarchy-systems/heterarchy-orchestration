//! Focused boundary unit tests for B7 Situation Board classification,
//! ordering stability, active-item bounds, and §5 invariant validation.

use std::error::Error;

use forge_domain::WorkspaceId;
use heterarchy_discussion_engine::discussion::store::BoardDiscussion;
use heterarchy_orchestration_operations::dag_run::DagRunState;
use heterarchy_orchestration_operations::situation_board::{
    MAX_SITUATION_BOARD_ACTIVE_ITEMS, SituationBoardDagRunRead, WorkspaceSituationBoardRead,
};
use uuid::Uuid;

use crate::discussion::wire::{DiscussionPendingExtensionWire, DiscussionStatus};
use crate::wire::situation_board::{
    SituationBoardBucket, SituationBoardDrillDownTarget, SituationBoardItemKind,
    SituationBoardWaitReason,
};

use super::classify::{MAX_RECENT_COMPLETED_DISCUSSIONS, MAX_UPCOMING_ITEMS, build_response};
use super::validate::validate_response;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

fn empty_catalog(workspace_id: Uuid, now_ms: i64) -> WorkspaceSituationBoardRead {
    WorkspaceSituationBoardRead {
        workspace_id: WorkspaceId::from_uuid(workspace_id),
        organization: None,
        generated_at_ms: now_ms,
        active_catalog_count: 0,
        dag_runs: Vec::new(),
        missions: Vec::new(),
        team_owner_decisions: Vec::new(),
        orchestrator_decisions: Vec::new(),
        team_motions: Vec::new(),
        successor_selections: Vec::new(),
        orchestrator_motions: Vec::new(),
        orchestrator_selections: Vec::new(),
        pending_orchestrator_replacements: Vec::new(),
    }
}

fn sample_discussion(
    session_id: &str,
    status: DiscussionStatus,
    started_at_ms: i64,
    updated_at_ms: i64,
) -> BoardDiscussion {
    BoardDiscussion {
        session_id: session_id.to_owned(),
        title: format!("Discussion {session_id}"),
        goal: "Goal".to_owned(),
        status,
        round_counter: 1,
        max_rounds: 3,
        unavailable_message: None,
        pending_extension: None,
        pause_reason: None,
        started_at_ms,
        updated_at_ms,
    }
}

#[test]
fn classifies_all_discussion_states_and_caps_completed_history() -> TestResult {
    let ws = Uuid::now_v7();
    let catalog = empty_catalog(ws, 100_000);

    let mut ext = sample_discussion("disc-ext", DiscussionStatus::Partial, 1_000, 2_000);
    ext.pending_extension = Some(DiscussionPendingExtensionWire {
        epoch_number: 1,
        suggested_extra_rounds: 2,
        reason: "Unresolved disagreement".to_owned(),
        trigger_kind: "max_rounds".to_owned(),
        requested_at_ms: 2_500,
    });
    let running = sample_discussion("disc-run", DiscussionStatus::Running, 1_500, 3_000);
    let mut budget = sample_discussion("disc-budget", DiscussionStatus::Partial, 1_200, 2_200);
    budget.pause_reason = Some("budget_waiting".to_owned());
    let mut paused = sample_discussion("disc-paused", DiscussionStatus::Partial, 1_300, 2_300);
    paused.pause_reason = Some("operator_pause".to_owned());
    let mut unavailable =
        sample_discussion("disc-unavail", DiscussionStatus::Unavailable, 1_400, 2_400);
    unavailable.unavailable_message = Some("provider offline".to_owned());

    let mut discussions = vec![ext, running, budget, paused, unavailable];
    // Add 18 completed/partial discussions; only the 15 newest by updated_at_ms DESC survive.
    for idx in 0..18_i64 {
        let status = if idx % 2 == 0 {
            DiscussionStatus::Completed
        } else {
            DiscussionStatus::Partial
        };
        discussions.push(sample_discussion(
            &format!("disc-done-{idx:02}"),
            status,
            500,
            10_000 + idx * 100,
        ));
    }

    let response = build_response(&catalog, &discussions)?;
    validate_response(&response)?;

    assert_eq!(response.counts.needs_owner, 1);
    assert_eq!(response.counts.in_progress, 1);
    assert_eq!(response.counts.blocked, 3);
    assert_eq!(
        response.counts.completed,
        u64::try_from(MAX_RECENT_COMPLETED_DISCUSSIONS)?
    );

    let by_id = |id: &str| {
        response
            .items
            .iter()
            .find(|item| item.item_id == id)
            .ok_or_else(|| format!("missing item {id}"))
    };
    let ext_item = by_id("discussion:disc-ext")?;
    assert_eq!(ext_item.kind, SituationBoardItemKind::Discussion);
    assert_eq!(ext_item.bucket, SituationBoardBucket::NeedsOwner);
    assert_eq!(
        ext_item.wait_reason,
        SituationBoardWaitReason::OwnerDecision
    );
    assert_eq!(ext_item.waiting_owner_since_ms, Some(2_500));
    assert_eq!(
        ext_item.drill_down.target,
        SituationBoardDrillDownTarget::Discussion
    );
    assert_eq!(
        ext_item.drill_down.discussion_session_id.as_deref(),
        Some("disc-ext")
    );
    assert_eq!(ext_item.drill_down.schedule_id, None);

    assert_eq!(
        by_id("discussion:disc-run")?.wait_reason,
        SituationBoardWaitReason::None
    );
    assert_eq!(
        by_id("discussion:disc-budget")?.wait_reason,
        SituationBoardWaitReason::BudgetLimit
    );
    assert_eq!(
        by_id("discussion:disc-paused")?.wait_reason,
        SituationBoardWaitReason::DiscussionPaused
    );
    assert_eq!(
        by_id("discussion:disc-unavail")?.wait_reason,
        SituationBoardWaitReason::DiscussionUnavailable
    );

    // Oldest three completed discussions (idx 0, 1, 2) must be dropped; idx 17 is first completed.
    let completed_ids: Vec<&str> = response
        .items
        .iter()
        .filter(|item| item.bucket == SituationBoardBucket::Completed)
        .map(|item| item.subject_id.as_str())
        .collect();
    assert_eq!(completed_ids.len(), MAX_RECENT_COMPLETED_DISCUSSIONS);
    assert_eq!(completed_ids[0], "disc-done-17");
    assert_eq!(completed_ids[14], "disc-done-03");
    Ok(())
}

#[test]
fn combined_catalog_and_discussion_active_cap_fails_closed() {
    let ws = Uuid::now_v7();
    let mut catalog = empty_catalog(ws, 100_000);
    for idx in 0..200_i64 {
        catalog.dag_runs.push(SituationBoardDagRunRead {
            dag_run_id: Uuid::now_v7(),
            title: format!("Run {idx}"),
            state: DagRunState::Active,
            converged_commit_oid: None,
            created_at_ms: 1_000 + idx,
            updated_at_ms: 1_000 + idx,
            last_activity_at_ms: 1_000 + idx,
            working_count: 1,
            suspended_quota_count: 0,
            waiting_count: 0,
            wake_queued_count: 0,
            staffed_organization_id: None,
            team_id: None,
            team_name: None,
        });
    }
    let discussions: Vec<BoardDiscussion> = (0..57_i64)
        .map(|idx| {
            sample_discussion(
                &format!("disc-active-{idx}"),
                DiscussionStatus::Running,
                2_000 + idx,
                2_000 + idx,
            )
        })
        .collect();
    assert_eq!(200 + 57, MAX_SITUATION_BOARD_ACTIVE_ITEMS + 1);
    assert!(build_response(&catalog, &discussions).is_err());
}

#[test]
fn non_terminal_rows_stay_stable_when_last_activity_advances() -> TestResult {
    let ws = Uuid::now_v7();
    let mut catalog = empty_catalog(ws, 50_000);
    let earlier_id = Uuid::now_v7();
    let later_id = Uuid::now_v7();
    catalog.dag_runs.push(SituationBoardDagRunRead {
        dag_run_id: later_id,
        title: "Later run".to_owned(),
        state: DagRunState::Active,
        converged_commit_oid: None,
        created_at_ms: 2_000,
        updated_at_ms: 2_000,
        last_activity_at_ms: 45_000,
        working_count: 1,
        suspended_quota_count: 0,
        waiting_count: 0,
        wake_queued_count: 0,
        staffed_organization_id: None,
        team_id: None,
        team_name: None,
    });
    catalog.dag_runs.push(SituationBoardDagRunRead {
        dag_run_id: earlier_id,
        title: "Earlier run".to_owned(),
        state: DagRunState::Active,
        converged_commit_oid: None,
        created_at_ms: 1_000,
        updated_at_ms: 1_000,
        last_activity_at_ms: 1_500,
        working_count: 1,
        suspended_quota_count: 0,
        waiting_count: 0,
        wake_queued_count: 0,
        staffed_organization_id: None,
        team_id: None,
        team_name: None,
    });

    let response = build_response(&catalog, &[])?;
    validate_response(&response)?;
    let ids: Vec<&str> = response
        .items
        .iter()
        .map(|item| item.subject_id.as_str())
        .collect();
    assert_eq!(ids, vec![earlier_id.to_string(), later_id.to_string()]);
    Ok(())
}

#[test]
fn validator_rejects_broken_section_5_invariants() -> TestResult {
    let ws = Uuid::now_v7();
    let catalog = empty_catalog(ws, 10_000);
    let running = sample_discussion("disc-1", DiscussionStatus::Running, 1_000, 2_000);
    let base = build_response(&catalog, &[running])?;
    validate_response(&base)?;

    let mut bad_org = base.clone();
    bad_org.organization_id = Some(Uuid::now_v7());
    assert!(validate_response(&bad_org).is_err());

    let mut bad_team = base.clone();
    bad_team.items[0].team_id = Some(Uuid::now_v7());
    assert!(validate_response(&bad_team).is_err());

    let mut bad_clock = base.clone();
    bad_clock.items[0].last_activity_at_ms = bad_clock.items[0].started_at_ms - 1;
    assert!(validate_response(&bad_clock).is_err());

    let mut bad_owner_clock = base.clone();
    bad_owner_clock.items[0].waiting_owner_since_ms = Some(1_000);
    assert!(validate_response(&bad_owner_clock).is_err());

    let mut bad_counts = base.clone();
    bad_counts.counts.in_progress = 99;
    assert!(validate_response(&bad_counts).is_err());

    let mut bad_schedule = base.clone();
    bad_schedule.items[0].drill_down.schedule_id = Some("sched-1".to_owned());
    assert!(validate_response(&bad_schedule).is_err());

    let mut bad_upcoming_len = base;
    for idx in 0..=MAX_UPCOMING_ITEMS {
        bad_upcoming_len
            .upcoming
            .push(crate::wire::situation_board::SituationBoardUpcomingItem {
                event_id: format!("evt-{idx:03}"),
                kind: crate::wire::situation_board::SituationBoardUpcomingKind::MissionCheckpoint,
                title: "Deadline".to_owned(),
                due_at_ms: 20_000 + i64::try_from(idx)?,
                team_id: None,
                team_name: None,
                item_id: None,
            });
    }
    assert!(validate_response(&bad_upcoming_len).is_err());
    Ok(())
}
