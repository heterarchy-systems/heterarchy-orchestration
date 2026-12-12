//! Server-side subject classification, ordering, and bounds for the
//! Workspace Situation Board (`B7`).

use std::cmp::{Ordering, Reverse};

use heterarchy_orchestration_operations::dag_run::DagRunState;
use heterarchy_orchestration_operations::organization::governance::{
    MotionKind, MotionOutcome, MotionState, OrchestratorDecisionKind, OrchestratorMotionOutcome,
    OwnerDecisionKind, OwnerDecisionState, RecallPhase, SelectionOutcome, SelectionPhase,
    SelectionState,
};
use heterarchy_orchestration_operations::organization::mission::{
    MissionDispositionKind, MissionHoldReason, MissionPlanState, MissionState,
};
use heterarchy_orchestration_operations::situation_board::{
    MAX_SITUATION_BOARD_ACTIVE_ITEMS, SituationBoardDagRunRead, SituationBoardMissionRead,
    SituationBoardOrchestratorDecisionRead, SituationBoardOrchestratorMotionRead,
    SituationBoardOrchestratorReplacementRead, SituationBoardOrchestratorSelectionRead,
    SituationBoardSuccessorSelectionRead, SituationBoardTeamMotionRead,
    SituationBoardTeamOwnerDecisionRead, WorkspaceSituationBoardRead,
};
use uuid::Uuid;

use crate::discussion::wire::DiscussionStatus;
use crate::wire::situation_board::{
    SituationBoardBucket, SituationBoardBucketCounts, SituationBoardDrillDown, SituationBoardItem,
    SituationBoardItemKind, SituationBoardUpcomingItem, SituationBoardUpcomingKind,
    SituationBoardWaitReason, WorkspaceSituationBoardResponse,
};
use heterarchy_discussion_engine::discussion::store::BoardDiscussion;

pub(super) const MAX_RECENT_COMPLETED_DISCUSSIONS: usize = 15;
pub(super) const MAX_UPCOMING_ITEMS: usize = 64;

pub(super) fn build_response(
    catalog: &WorkspaceSituationBoardRead,
    discussions: &[BoardDiscussion],
) -> Result<WorkspaceSituationBoardResponse, &'static str> {
    let active_org_id = catalog
        .organization
        .as_ref()
        .map(|org| org.organization_id().into_uuid());
    let organization_name = catalog
        .organization
        .as_ref()
        .map(|org| org.display_name().to_owned());
    let now_ms = catalog.generated_at_ms;
    let mut items = Vec::new();
    let mut upcoming = Vec::new();

    for run in &catalog.dag_runs {
        items.push(classify_dag_run(run, active_org_id));
    }
    if let (Some(org_id), Some(org_name)) = (active_org_id, organization_name.as_deref()) {
        append_organization_subjects(catalog, org_id, org_name, now_ms, &mut items, &mut upcoming)?;
    }
    append_discussions(discussions, &mut items);

    let total_active = items
        .iter()
        .filter(|item| item.bucket != SituationBoardBucket::Completed)
        .count();
    if total_active > MAX_SITUATION_BOARD_ACTIVE_ITEMS {
        return Err("The workspace situation board exceeded its active-item bound.");
    }

    items.sort_by(compare_items);
    upcoming.sort_by(compare_upcoming);
    upcoming.truncate(MAX_UPCOMING_ITEMS);
    let counts = compute_counts(&items);

    Ok(WorkspaceSituationBoardResponse {
        workspace_id: catalog.workspace_id.into_uuid(),
        organization_id: active_org_id,
        organization_name,
        generated_at_ms: now_ms,
        counts,
        items,
        upcoming,
    })
}

fn append_organization_subjects(
    catalog: &WorkspaceSituationBoardRead,
    org_id: Uuid,
    org_name: &str,
    now_ms: i64,
    items: &mut Vec<SituationBoardItem>,
    upcoming: &mut Vec<SituationBoardUpcomingItem>,
) -> Result<(), &'static str> {
    for mission in &catalog.missions {
        items.push(classify_mission(mission, org_id, now_ms, upcoming)?);
    }
    for decision in &catalog.team_owner_decisions {
        items.push(classify_team_owner_decision(decision, org_id));
    }
    for decision in &catalog.orchestrator_decisions {
        items.push(classify_orchestrator_decision(decision, org_id, org_name));
    }
    for motion in &catalog.team_motions {
        items.push(classify_team_motion(motion, org_id, now_ms, upcoming));
    }
    for selection in &catalog.successor_selections {
        items.push(classify_successor_selection(
            selection, org_id, now_ms, upcoming,
        ));
    }
    for motion in &catalog.orchestrator_motions {
        items.push(classify_orchestrator_motion(
            motion, org_id, org_name, now_ms, upcoming,
        ));
    }
    for selection in &catalog.orchestrator_selections {
        items.push(classify_orchestrator_selection(
            selection, org_id, org_name, now_ms, upcoming,
        ));
    }
    for replacement in &catalog.pending_orchestrator_replacements {
        items.push(classify_orchestrator_replacement(
            replacement,
            org_id,
            org_name,
        ));
    }
    Ok(())
}

fn classify_dag_run(
    run: &SituationBoardDagRunRead,
    active_org_id: Option<Uuid>,
) -> SituationBoardItem {
    let (bucket, wait_reason, waiting_owner_since_ms, status_detail) = match run.state {
        DagRunState::Settled | DagRunState::Aborted => (
            SituationBoardBucket::Completed,
            SituationBoardWaitReason::None,
            None,
            None,
        ),
        DagRunState::CandidateReady => (
            SituationBoardBucket::ReadyForReview,
            SituationBoardWaitReason::OwnerSettlement,
            Some(run.updated_at_ms),
            None,
        ),
        DagRunState::Active | DagRunState::Converging => {
            if run.working_count > 0 {
                (
                    SituationBoardBucket::InProgress,
                    SituationBoardWaitReason::None,
                    None,
                    Some(format!("{} working", run.working_count)),
                )
            } else if run.suspended_quota_count > 0 {
                (
                    SituationBoardBucket::Blocked,
                    SituationBoardWaitReason::ProviderRateLimit,
                    None,
                    Some(format!("{} quota suspended", run.suspended_quota_count)),
                )
            } else if run.waiting_count > 0 || run.wake_queued_count > 0 {
                let pending = run.waiting_count.saturating_add(run.wake_queued_count);
                (
                    SituationBoardBucket::InProgress,
                    SituationBoardWaitReason::AgentResponse,
                    None,
                    Some(format!("{pending} waiting")),
                )
            } else {
                (
                    SituationBoardBucket::Blocked,
                    SituationBoardWaitReason::NoActiveWorker,
                    None,
                    None,
                )
            }
        }
    };
    let artifact_hint = run
        .converged_commit_oid
        .as_deref()
        .map(|oid| oid.chars().take(8).collect::<String>())
        .filter(|hint| !hint.is_empty());
    let organization_id = run
        .staffed_organization_id
        .filter(|org_id| active_org_id == Some(*org_id));
    SituationBoardItem {
        item_id: format!("dag-run:{}", run.dag_run_id),
        kind: SituationBoardItemKind::DagRun,
        bucket,
        wait_reason,
        title: run.title.clone(),
        state_label: run.state.as_str().to_owned(),
        status_detail,
        team_id: run.team_id,
        team_name: run.team_name.clone(),
        organization_id,
        subject_id: run.dag_run_id.to_string(),
        artifact_hint,
        started_at_ms: run.created_at_ms,
        waiting_owner_since_ms,
        last_activity_at_ms: run.last_activity_at_ms.max(run.created_at_ms),
        next_deadline_at_ms: None,
        drill_down: SituationBoardDrillDown::dag_run(run.dag_run_id),
    }
}

fn classify_mission(
    mission: &SituationBoardMissionRead,
    org_id: Uuid,
    now_ms: i64,
    upcoming: &mut Vec<SituationBoardUpcomingItem>,
) -> Result<SituationBoardItem, &'static str> {
    let item_id = format!("mission:{}", mission.mission_id);
    let (bucket, wait_reason, state_label, status_detail, next_deadline_at_ms) = match mission.state
    {
        MissionState::Closed => (
            SituationBoardBucket::Completed,
            SituationBoardWaitReason::None,
            "CLOSED".to_owned(),
            mission
                .close_reason
                .map(|reason| reason.as_str().to_owned()),
            None,
        ),
        MissionState::Open => {
            let (bucket, wait_reason, state_label, status_detail) = classify_open_mission(mission)?;
            let next_deadline = push_mission_upcoming(mission, &item_id, now_ms, upcoming);
            (
                bucket,
                wait_reason,
                state_label,
                status_detail,
                next_deadline,
            )
        }
    };
    Ok(SituationBoardItem {
        item_id,
        kind: SituationBoardItemKind::Mission,
        bucket,
        wait_reason,
        title: mission.purpose.clone(),
        state_label,
        status_detail,
        team_id: Some(mission.team_id),
        team_name: Some(mission.team_name.clone()),
        organization_id: Some(org_id),
        subject_id: mission.mission_id.to_string(),
        artifact_hint: None,
        started_at_ms: mission.created_at_ms,
        waiting_owner_since_ms: None,
        last_activity_at_ms: mission.last_activity_at_ms.max(mission.created_at_ms),
        next_deadline_at_ms,
        drill_down: SituationBoardDrillDown::mission(org_id, mission.team_id, mission.mission_id),
    })
}

fn classify_open_mission(
    mission: &SituationBoardMissionRead,
) -> Result<
    (
        SituationBoardBucket,
        SituationBoardWaitReason,
        String,
        Option<String>,
    ),
    &'static str,
> {
    match mission.latest_disposition_kind {
        Some(MissionDispositionKind::Hold) => {
            let reason = mission
                .latest_hold_reason
                .ok_or("Open mission HOLD disposition is missing hold_reason.")?;
            let wait_reason = match reason {
                MissionHoldReason::TopCandidateNoResponse
                | MissionHoldReason::TopCandidateUnavailable
                | MissionHoldReason::PerformanceNotFinal => SituationBoardWaitReason::AgentResponse,
                MissionHoldReason::RevalidationRequired
                | MissionHoldReason::MissingSubstantiveWorkEvidence
                | MissionHoldReason::MissingQualificationEvidence
                | MissionHoldReason::MissingPerformanceEvaluation => {
                    SituationBoardWaitReason::UpstreamDependency
                }
            };
            Ok((
                SituationBoardBucket::Blocked,
                wait_reason,
                "HOLD".to_owned(),
                Some(reason.as_str().to_owned()),
            ))
        }
        Some(MissionDispositionKind::PendingReview) => Ok((
            SituationBoardBucket::InProgress,
            SituationBoardWaitReason::AgentResponse,
            "PENDING_REVIEW".to_owned(),
            None,
        )),
        Some(MissionDispositionKind::Decided | MissionDispositionKind::Replan) => {
            Err("Open mission carries a terminal disposition.")
        }
        None => match mission.plan_state {
            None => Ok((
                SituationBoardBucket::InProgress,
                SituationBoardWaitReason::PlanDraft,
                "OPEN".to_owned(),
                None,
            )),
            Some(MissionPlanState::Draft) => Ok((
                SituationBoardBucket::InProgress,
                SituationBoardWaitReason::PlanDraft,
                "DRAFT".to_owned(),
                None,
            )),
            Some(MissionPlanState::Started) => Ok((
                SituationBoardBucket::InProgress,
                SituationBoardWaitReason::None,
                "STARTED".to_owned(),
                None,
            )),
            Some(MissionPlanState::Decided | MissionPlanState::Replanned) => {
                Err("Open mission carries a terminal plan state.")
            }
        },
    }
}

fn push_mission_upcoming(
    mission: &SituationBoardMissionRead,
    item_id: &str,
    now_ms: i64,
    upcoming: &mut Vec<SituationBoardUpcomingItem>,
) -> Option<i64> {
    let mut next_deadline = None;
    if let Some(t1) = mission.t1_submission_cutoff_ms
        && t1 >= now_ms
    {
        next_deadline = Some(t1);
        upcoming.push(SituationBoardUpcomingItem {
            event_id: format!("mission-t1:{}", mission.mission_id),
            kind: SituationBoardUpcomingKind::MissionSubmissionCutoff,
            title: mission.purpose.clone(),
            due_at_ms: t1,
            team_id: Some(mission.team_id),
            team_name: Some(mission.team_name.clone()),
            item_id: Some(item_id.to_owned()),
        });
    }
    if let Some(t2) = mission.t2_checkpoint_ms
        && t2 >= now_ms
    {
        if next_deadline.is_none_or(|current| t2 < current) {
            next_deadline = Some(t2);
        }
        upcoming.push(SituationBoardUpcomingItem {
            event_id: format!("mission-t2:{}", mission.mission_id),
            kind: SituationBoardUpcomingKind::MissionCheckpoint,
            title: mission.purpose.clone(),
            due_at_ms: t2,
            team_id: Some(mission.team_id),
            team_name: Some(mission.team_name.clone()),
            item_id: Some(item_id.to_owned()),
        });
    }
    next_deadline
}

fn classify_team_owner_decision(
    decision: &SituationBoardTeamOwnerDecisionRead,
    org_id: Uuid,
) -> SituationBoardItem {
    let title = match decision.kind {
        OwnerDecisionKind::RecallReview => format!("{} leader recall review", decision.team_name),
        OwnerDecisionKind::SuccessorSelectionStalled => {
            format!("{} successor selection stalled", decision.team_name)
        }
        OwnerDecisionKind::VerifierUnavailable => {
            format!("{} verifier unavailable", decision.team_name)
        }
    };
    let status_detail = match decision.resolution {
        Some(res) => Some(format!("{}: {}", decision.kind.as_str(), res.as_str())),
        None => Some(decision.kind.as_str().to_owned()),
    };
    let (bucket, wait_reason, waiting_owner_since_ms, last_activity_at_ms, drill_down) =
        match decision.state {
            OwnerDecisionState::Open => (
                SituationBoardBucket::NeedsOwner,
                SituationBoardWaitReason::OwnerDecision,
                Some(decision.opened_at_ms),
                decision.opened_at_ms,
                SituationBoardDrillDown::decision_inbox(
                    org_id,
                    Some(decision.team_id),
                    decision.decision_id,
                ),
            ),
            OwnerDecisionState::Resolved | OwnerDecisionState::Superseded => (
                SituationBoardBucket::Completed,
                SituationBoardWaitReason::None,
                None,
                decision
                    .closed_at_ms
                    .unwrap_or(decision.opened_at_ms)
                    .max(decision.opened_at_ms),
                SituationBoardDrillDown::governance(
                    org_id,
                    Some(decision.team_id),
                    Some(decision.decision_id),
                ),
            ),
        };
    SituationBoardItem {
        item_id: format!("owner-decision:{}", decision.decision_id),
        kind: SituationBoardItemKind::GovernanceDecision,
        bucket,
        wait_reason,
        title,
        state_label: decision.state.as_str().to_owned(),
        status_detail,
        team_id: Some(decision.team_id),
        team_name: Some(decision.team_name.clone()),
        organization_id: Some(org_id),
        subject_id: decision.decision_id.to_string(),
        artifact_hint: None,
        started_at_ms: decision.opened_at_ms,
        waiting_owner_since_ms,
        last_activity_at_ms,
        next_deadline_at_ms: None,
        drill_down,
    }
}

fn classify_orchestrator_decision(
    decision: &SituationBoardOrchestratorDecisionRead,
    org_id: Uuid,
    org_name: &str,
) -> SituationBoardItem {
    let title = match decision.kind {
        OrchestratorDecisionKind::Review => format!("{org_name} orchestrator review"),
        OrchestratorDecisionKind::Appointment => format!("{org_name} orchestrator appointment"),
        OrchestratorDecisionKind::SelectionStalled => {
            format!("{org_name} orchestrator selection stalled")
        }
    };
    let status_detail = match decision.resolution {
        Some(res) => Some(format!("{}: {}", decision.kind.as_str(), res.as_str())),
        None => Some(format!(
            "{}: {}",
            decision.kind.as_str(),
            decision.cause.as_str()
        )),
    };
    let (bucket, wait_reason, waiting_owner_since_ms, last_activity_at_ms, drill_down) =
        match decision.state {
            OwnerDecisionState::Open => (
                SituationBoardBucket::NeedsOwner,
                SituationBoardWaitReason::OwnerDecision,
                Some(decision.opened_at_ms),
                decision.opened_at_ms,
                SituationBoardDrillDown::decision_inbox(org_id, None, decision.decision_id),
            ),
            OwnerDecisionState::Resolved | OwnerDecisionState::Superseded => (
                SituationBoardBucket::Completed,
                SituationBoardWaitReason::None,
                None,
                decision
                    .closed_at_ms
                    .unwrap_or(decision.opened_at_ms)
                    .max(decision.opened_at_ms),
                SituationBoardDrillDown::governance(org_id, None, Some(decision.decision_id)),
            ),
        };
    SituationBoardItem {
        item_id: format!("orchestrator-decision:{}", decision.decision_id),
        kind: SituationBoardItemKind::GovernanceDecision,
        bucket,
        wait_reason,
        title,
        state_label: decision.state.as_str().to_owned(),
        status_detail,
        team_id: None,
        team_name: None,
        organization_id: Some(org_id),
        subject_id: decision.decision_id.to_string(),
        artifact_hint: None,
        started_at_ms: decision.opened_at_ms,
        waiting_owner_since_ms,
        last_activity_at_ms,
        next_deadline_at_ms: None,
        drill_down,
    }
}

fn classify_team_motion(
    motion: &SituationBoardTeamMotionRead,
    org_id: Uuid,
    now_ms: i64,
    upcoming: &mut Vec<SituationBoardUpcomingItem>,
) -> SituationBoardItem {
    let item_id = format!("team-motion:{}", motion.motion_id);
    let title = match motion.kind {
        MotionKind::Recall => format!("{} leader recall", motion.team_name),
        MotionKind::SuccessorElection => format!("{} successor election", motion.team_name),
    };
    let (bucket, wait_reason, state_label, status_detail, next_deadline_at_ms) = match motion.state
    {
        MotionState::Open => {
            let (deadline, upcoming_kind) = match motion.proceeding_phase {
                Some(RecallPhase::Opinions) => (
                    motion.opinions_deadline_ms.unwrap_or(motion.deadline_at_ms),
                    SituationBoardUpcomingKind::GovernanceOpinionsDeadline,
                ),
                Some(RecallPhase::Ballots) => (
                    motion.ballots_deadline_ms.unwrap_or(motion.deadline_at_ms),
                    SituationBoardUpcomingKind::GovernanceBallotsDeadline,
                ),
                None => (
                    motion.deadline_at_ms,
                    SituationBoardUpcomingKind::GovernanceBallotsDeadline,
                ),
            };
            if deadline >= now_ms {
                upcoming.push(SituationBoardUpcomingItem {
                    event_id: format!("team-motion-deadline:{}", motion.motion_id),
                    kind: upcoming_kind,
                    title: title.clone(),
                    due_at_ms: deadline,
                    team_id: Some(motion.team_id),
                    team_name: Some(motion.team_name.clone()),
                    item_id: Some(item_id.clone()),
                });
            }
            (
                SituationBoardBucket::InProgress,
                SituationBoardWaitReason::AgentResponse,
                motion
                    .proceeding_phase
                    .map_or("OPEN", RecallPhase::as_str)
                    .to_owned(),
                Some(motion.kind.as_str().to_owned()),
                Some(deadline),
            )
        }
        MotionState::Closed => (
            SituationBoardBucket::Completed,
            SituationBoardWaitReason::None,
            motion
                .outcome
                .map_or("CLOSED", MotionOutcome::as_str)
                .to_owned(),
            motion
                .proceeding_void_cause
                .map(|c| c.as_str().to_owned())
                .or_else(|| motion.void_reason.map(|r| r.as_str().to_owned())),
            None,
        ),
    };
    SituationBoardItem {
        item_id,
        kind: SituationBoardItemKind::GovernanceProcedure,
        bucket,
        wait_reason,
        title,
        state_label,
        status_detail,
        team_id: Some(motion.team_id),
        team_name: Some(motion.team_name.clone()),
        organization_id: Some(org_id),
        subject_id: motion.motion_id.to_string(),
        artifact_hint: None,
        started_at_ms: motion.opened_at_ms,
        waiting_owner_since_ms: None,
        last_activity_at_ms: motion.last_activity_at_ms.max(motion.opened_at_ms),
        next_deadline_at_ms,
        drill_down: SituationBoardDrillDown::governance(org_id, Some(motion.team_id), None),
    }
}

fn classify_successor_selection(
    selection: &SituationBoardSuccessorSelectionRead,
    org_id: Uuid,
    now_ms: i64,
    upcoming: &mut Vec<SituationBoardUpcomingItem>,
) -> SituationBoardItem {
    let item_id = format!("successor-selection:{}", selection.selection_id);
    let title = format!(
        "{} successor selection (round {})",
        selection.team_name, selection.round
    );
    let (bucket, wait_reason, state_label, status_detail, next_deadline_at_ms) = match selection
        .state
    {
        SelectionState::Open => {
            let (deadline, upcoming_kind) = match selection.phase {
                SelectionPhase::Statements => (
                    selection.statements_deadline_ms,
                    SituationBoardUpcomingKind::GovernanceStatementsDeadline,
                ),
                SelectionPhase::Verification => (
                    selection.verification_deadline_ms,
                    SituationBoardUpcomingKind::GovernanceVerificationDeadline,
                ),
            };
            if deadline >= now_ms {
                upcoming.push(SituationBoardUpcomingItem {
                    event_id: format!("successor-selection-deadline:{}", selection.selection_id),
                    kind: upcoming_kind,
                    title: title.clone(),
                    due_at_ms: deadline,
                    team_id: Some(selection.team_id),
                    team_name: Some(selection.team_name.clone()),
                    item_id: Some(item_id.clone()),
                });
            }
            (
                SituationBoardBucket::InProgress,
                SituationBoardWaitReason::AgentResponse,
                selection.phase.as_str().to_owned(),
                None,
                Some(deadline),
            )
        }
        SelectionState::Closed => (
            SituationBoardBucket::Completed,
            SituationBoardWaitReason::None,
            selection
                .outcome
                .map_or("CLOSED", SelectionOutcome::as_str)
                .to_owned(),
            selection
                .not_selected_reason
                .map(|r| r.as_str().to_owned())
                .or_else(|| selection.void_reason.map(|r| r.as_str().to_owned())),
            None,
        ),
    };
    SituationBoardItem {
        item_id,
        kind: SituationBoardItemKind::GovernanceProcedure,
        bucket,
        wait_reason,
        title,
        state_label,
        status_detail,
        team_id: Some(selection.team_id),
        team_name: Some(selection.team_name.clone()),
        organization_id: Some(org_id),
        subject_id: selection.selection_id.to_string(),
        artifact_hint: None,
        started_at_ms: selection.opened_at_ms,
        waiting_owner_since_ms: None,
        last_activity_at_ms: selection.last_activity_at_ms.max(selection.opened_at_ms),
        next_deadline_at_ms,
        drill_down: SituationBoardDrillDown::governance(org_id, Some(selection.team_id), None),
    }
}

fn classify_orchestrator_motion(
    motion: &SituationBoardOrchestratorMotionRead,
    org_id: Uuid,
    org_name: &str,
    now_ms: i64,
    upcoming: &mut Vec<SituationBoardUpcomingItem>,
) -> SituationBoardItem {
    let item_id = format!("orchestrator-motion:{}", motion.motion_id);
    let title = format!("{org_name} orchestrator replacement vote");
    let (bucket, wait_reason, state_label, status_detail, next_deadline_at_ms) = match motion.state
    {
        MotionState::Open => {
            let active_deadline = match motion.proceeding_phase {
                Some(RecallPhase::Opinions) => motion
                    .opinions_deadline_ms
                    .map(|ts| (ts, SituationBoardUpcomingKind::GovernanceOpinionsDeadline)),
                Some(RecallPhase::Ballots) => motion
                    .ballots_deadline_ms
                    .map(|ts| (ts, SituationBoardUpcomingKind::GovernanceBallotsDeadline)),
                None => None,
            };
            if let Some((deadline, upcoming_kind)) = active_deadline
                && deadline >= now_ms
            {
                upcoming.push(SituationBoardUpcomingItem {
                    event_id: format!("orchestrator-motion-deadline:{}", motion.motion_id),
                    kind: upcoming_kind,
                    title: title.clone(),
                    due_at_ms: deadline,
                    team_id: None,
                    team_name: None,
                    item_id: Some(item_id.clone()),
                });
            }
            (
                SituationBoardBucket::InProgress,
                SituationBoardWaitReason::AgentResponse,
                motion
                    .proceeding_phase
                    .map_or("OPEN", RecallPhase::as_str)
                    .to_owned(),
                None,
                active_deadline.map(|(deadline, _)| deadline),
            )
        }
        MotionState::Closed => (
            SituationBoardBucket::Completed,
            SituationBoardWaitReason::None,
            motion
                .outcome
                .map_or("CLOSED", OrchestratorMotionOutcome::as_str)
                .to_owned(),
            motion
                .proceeding_void_cause
                .map(|c| c.as_str().to_owned())
                .or_else(|| motion.void_reason.map(|r| r.as_str().to_owned())),
            None,
        ),
    };
    SituationBoardItem {
        item_id,
        kind: SituationBoardItemKind::GovernanceProcedure,
        bucket,
        wait_reason,
        title,
        state_label,
        status_detail,
        team_id: None,
        team_name: None,
        organization_id: Some(org_id),
        subject_id: motion.motion_id.to_string(),
        artifact_hint: None,
        started_at_ms: motion.opened_at_ms,
        waiting_owner_since_ms: None,
        last_activity_at_ms: motion.last_activity_at_ms.max(motion.opened_at_ms),
        next_deadline_at_ms,
        drill_down: SituationBoardDrillDown::governance(org_id, None, None),
    }
}

fn classify_orchestrator_selection(
    selection: &SituationBoardOrchestratorSelectionRead,
    org_id: Uuid,
    org_name: &str,
    now_ms: i64,
    upcoming: &mut Vec<SituationBoardUpcomingItem>,
) -> SituationBoardItem {
    let item_id = format!("orchestrator-selection:{}", selection.selection_id);
    let title = format!(
        "{org_name} orchestrator selection (round {})",
        selection.round
    );
    let (bucket, wait_reason, state_label, status_detail, next_deadline_at_ms) = match selection
        .state
    {
        SelectionState::Open => {
            let (deadline, upcoming_kind) = match selection.phase {
                SelectionPhase::Statements => (
                    selection.statements_deadline_ms,
                    SituationBoardUpcomingKind::GovernanceStatementsDeadline,
                ),
                SelectionPhase::Verification => (
                    selection.verification_deadline_ms,
                    SituationBoardUpcomingKind::GovernanceVerificationDeadline,
                ),
            };
            if deadline >= now_ms {
                upcoming.push(SituationBoardUpcomingItem {
                    event_id: format!("orchestrator-selection-deadline:{}", selection.selection_id),
                    kind: upcoming_kind,
                    title: title.clone(),
                    due_at_ms: deadline,
                    team_id: None,
                    team_name: None,
                    item_id: Some(item_id.clone()),
                });
            }
            (
                SituationBoardBucket::InProgress,
                SituationBoardWaitReason::AgentResponse,
                selection.phase.as_str().to_owned(),
                None,
                Some(deadline),
            )
        }
        SelectionState::Closed => (
            SituationBoardBucket::Completed,
            SituationBoardWaitReason::None,
            selection
                .outcome
                .map_or("CLOSED", SelectionOutcome::as_str)
                .to_owned(),
            selection
                .not_selected_reason
                .map(|r| r.as_str().to_owned())
                .or_else(|| selection.void_reason.map(|r| r.as_str().to_owned())),
            None,
        ),
    };
    SituationBoardItem {
        item_id,
        kind: SituationBoardItemKind::GovernanceProcedure,
        bucket,
        wait_reason,
        title,
        state_label,
        status_detail,
        team_id: None,
        team_name: None,
        organization_id: Some(org_id),
        subject_id: selection.selection_id.to_string(),
        artifact_hint: None,
        started_at_ms: selection.opened_at_ms,
        waiting_owner_since_ms: None,
        last_activity_at_ms: selection.last_activity_at_ms.max(selection.opened_at_ms),
        next_deadline_at_ms,
        drill_down: SituationBoardDrillDown::governance(org_id, None, None),
    }
}

fn classify_orchestrator_replacement(
    replacement: &SituationBoardOrchestratorReplacementRead,
    org_id: Uuid,
    org_name: &str,
) -> SituationBoardItem {
    SituationBoardItem {
        item_id: format!("orchestrator-replacement:{}", replacement.replacement_id),
        kind: SituationBoardItemKind::GovernanceProcedure,
        bucket: SituationBoardBucket::InProgress,
        wait_reason: SituationBoardWaitReason::AgentResponse,
        title: format!("{org_name} orchestrator replacement"),
        state_label: "PENDING".to_owned(),
        status_detail: Some(replacement.cause_kind.as_str().to_owned()),
        team_id: None,
        team_name: None,
        organization_id: Some(org_id),
        subject_id: replacement.replacement_id.to_string(),
        artifact_hint: None,
        started_at_ms: replacement.opened_at_ms,
        waiting_owner_since_ms: None,
        last_activity_at_ms: replacement
            .last_activity_at_ms
            .max(replacement.opened_at_ms),
        next_deadline_at_ms: None,
        drill_down: SituationBoardDrillDown::governance(org_id, None, None),
    }
}

fn non_empty_trimmed(raw: &str) -> Option<String> {
    let trimmed = raw.trim();
    (!trimmed.is_empty()).then(|| trimmed.to_owned())
}

fn classify_discussion(session: &BoardDiscussion) -> SituationBoardItem {
    let pause_reason = session
        .pause_reason
        .as_deref()
        .map(str::trim)
        .filter(|value| !value.is_empty());
    let (bucket, wait_reason, waiting_owner_since_ms, status_detail) =
        if let Some(ext) = &session.pending_extension {
            (
                SituationBoardBucket::NeedsOwner,
                SituationBoardWaitReason::OwnerDecision,
                Some(ext.requested_at_ms.max(0)),
                non_empty_trimmed(&ext.reason),
            )
        } else if session.status == DiscussionStatus::Running {
            let detail = (session.max_rounds > 0)
                .then(|| format!("round {}/{}", session.round_counter, session.max_rounds));
            (
                SituationBoardBucket::InProgress,
                SituationBoardWaitReason::None,
                None,
                detail,
            )
        } else if pause_reason == Some("budget_waiting") {
            (
                SituationBoardBucket::Blocked,
                SituationBoardWaitReason::BudgetLimit,
                None,
                Some("budget_waiting".to_owned()),
            )
        } else if let Some(reason) = pause_reason {
            (
                SituationBoardBucket::Blocked,
                SituationBoardWaitReason::DiscussionPaused,
                None,
                Some(reason.to_owned()),
            )
        } else if session.status == DiscussionStatus::Unavailable {
            (
                SituationBoardBucket::Blocked,
                SituationBoardWaitReason::DiscussionUnavailable,
                None,
                session
                    .unavailable_message
                    .as_deref()
                    .and_then(non_empty_trimmed),
            )
        } else {
            (
                SituationBoardBucket::Completed,
                SituationBoardWaitReason::None,
                None,
                None,
            )
        };
    let state_label = match session.status {
        DiscussionStatus::Running => "RUNNING",
        DiscussionStatus::Completed => "COMPLETED",
        DiscussionStatus::Partial => "PARTIAL",
        DiscussionStatus::Unavailable => "UNAVAILABLE",
    };
    let title = non_empty_trimmed(&session.title)
        .or_else(|| non_empty_trimmed(&session.goal))
        .unwrap_or_else(|| session.session_id.clone());
    let started_at_ms = session.started_at_ms.max(0);
    let last_activity_at_ms = session
        .updated_at_ms
        .max(started_at_ms)
        .max(waiting_owner_since_ms.unwrap_or(0));
    SituationBoardItem {
        item_id: format!("discussion:{}", session.session_id),
        kind: SituationBoardItemKind::Discussion,
        bucket,
        wait_reason,
        title,
        state_label: state_label.to_owned(),
        status_detail,
        team_id: None,
        team_name: None,
        organization_id: None,
        subject_id: session.session_id.clone(),
        artifact_hint: None,
        started_at_ms,
        waiting_owner_since_ms,
        last_activity_at_ms,
        next_deadline_at_ms: None,
        drill_down: SituationBoardDrillDown::discussion(session.session_id.clone()),
    }
}

fn append_discussions(discussions: &[BoardDiscussion], items: &mut Vec<SituationBoardItem>) {
    let mut completed: Vec<(i64, String, SituationBoardItem)> = Vec::new();
    for session in discussions {
        let item = classify_discussion(session);
        if item.bucket == SituationBoardBucket::Completed {
            completed.push((session.updated_at_ms, session.session_id.clone(), item));
        } else {
            items.push(item);
        }
    }
    completed.sort_by(|left, right| {
        Reverse(left.0)
            .cmp(&Reverse(right.0))
            .then_with(|| left.1.cmp(&right.1))
    });
    completed.truncate(MAX_RECENT_COMPLETED_DISCUSSIONS);
    items.extend(completed.into_iter().map(|(_, _, item)| item));
}

pub(super) fn compare_items(left: &SituationBoardItem, right: &SituationBoardItem) -> Ordering {
    left.bucket
        .cmp(&right.bucket)
        .then_with(|| match left.bucket {
            SituationBoardBucket::NeedsOwner => left
                .waiting_owner_since_ms
                .cmp(&right.waiting_owner_since_ms)
                .then_with(|| left.started_at_ms.cmp(&right.started_at_ms))
                .then_with(|| left.item_id.cmp(&right.item_id)),
            SituationBoardBucket::ReadyForReview
            | SituationBoardBucket::InProgress
            | SituationBoardBucket::Blocked => left
                .started_at_ms
                .cmp(&right.started_at_ms)
                .then_with(|| left.item_id.cmp(&right.item_id)),
            SituationBoardBucket::Completed => right
                .last_activity_at_ms
                .cmp(&left.last_activity_at_ms)
                .then_with(|| left.item_id.cmp(&right.item_id)),
        })
}

pub(super) fn compare_upcoming(
    left: &SituationBoardUpcomingItem,
    right: &SituationBoardUpcomingItem,
) -> Ordering {
    left.due_at_ms
        .cmp(&right.due_at_ms)
        .then_with(|| left.event_id.cmp(&right.event_id))
}

fn compute_counts(items: &[SituationBoardItem]) -> SituationBoardBucketCounts {
    let mut counts = SituationBoardBucketCounts::default();
    for item in items {
        match item.bucket {
            SituationBoardBucket::NeedsOwner => counts.needs_owner += 1,
            SituationBoardBucket::ReadyForReview => counts.ready_for_review += 1,
            SituationBoardBucket::InProgress => counts.in_progress += 1,
            SituationBoardBucket::Blocked => counts.blocked += 1,
            SituationBoardBucket::Completed => counts.completed += 1,
        }
    }
    counts
}
