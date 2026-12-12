//! Closed wire types for the Workspace Situation Board (`B7`).
//!
//! Matches `wire-project-first-p3.md` §1–§3 exactly. `SCHEDULE` and
//! `SCHEDULE_NEXT_RUN` are intentionally excluded from B7 enums so this
//! boundary cannot emit schedule-scoped subjects; `drillDown.scheduleId`
//! remains present and serialized as explicit `null` to preserve the shared
//! closed key set.

use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// Fixed 5-bucket canonical ordering (`0..4`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SituationBoardBucket {
    NeedsOwner,
    ReadyForReview,
    InProgress,
    Blocked,
    Completed,
}

/// Closed subject kinds emitted by Orchestration B7.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SituationBoardItemKind {
    DagRun,
    Mission,
    GovernanceDecision,
    GovernanceProcedure,
    Discussion,
}

/// Backend-classified wait reason for one Situation Board item.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SituationBoardWaitReason {
    None,
    OwnerDecision,
    OwnerSettlement,
    ProviderRateLimit,
    BudgetLimit,
    AgentResponse,
    UpstreamDependency,
    PlanDraft,
    NoActiveWorker,
    DiscussionPaused,
    DiscussionUnavailable,
}

/// Closed upcoming event kinds emitted by Orchestration B7.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SituationBoardUpcomingKind {
    GovernanceOpinionsDeadline,
    GovernanceBallotsDeadline,
    GovernanceStatementsDeadline,
    GovernanceVerificationDeadline,
    MissionSubmissionCutoff,
    MissionCheckpoint,
}

/// Closed drill-down targets emitted by Orchestration B7.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum SituationBoardDrillDownTarget {
    DagRun,
    Governance,
    DecisionInbox,
    Mission,
    Discussion,
}

/// Exact histogram of `items[].bucket`.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SituationBoardBucketCounts {
    pub needs_owner: u64,
    pub ready_for_review: u64,
    pub in_progress: u64,
    pub blocked: u64,
    pub completed: u64,
}

/// Closed drill-down reference attached to each Situation Board item.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SituationBoardDrillDown {
    pub target: SituationBoardDrillDownTarget,
    pub dag_run_id: Option<Uuid>,
    pub organization_id: Option<Uuid>,
    pub team_id: Option<Uuid>,
    pub decision_id: Option<Uuid>,
    pub mission_id: Option<Uuid>,
    pub discussion_session_id: Option<String>,
    pub schedule_id: Option<String>,
}

impl SituationBoardDrillDown {
    #[must_use]
    pub const fn dag_run(dag_run_id: Uuid) -> Self {
        Self {
            target: SituationBoardDrillDownTarget::DagRun,
            dag_run_id: Some(dag_run_id),
            organization_id: None,
            team_id: None,
            decision_id: None,
            mission_id: None,
            discussion_session_id: None,
            schedule_id: None,
        }
    }

    #[must_use]
    pub const fn mission(organization_id: Uuid, team_id: Uuid, mission_id: Uuid) -> Self {
        Self {
            target: SituationBoardDrillDownTarget::Mission,
            dag_run_id: None,
            organization_id: Some(organization_id),
            team_id: Some(team_id),
            decision_id: None,
            mission_id: Some(mission_id),
            discussion_session_id: None,
            schedule_id: None,
        }
    }

    #[must_use]
    pub const fn decision_inbox(
        organization_id: Uuid,
        team_id: Option<Uuid>,
        decision_id: Uuid,
    ) -> Self {
        Self {
            target: SituationBoardDrillDownTarget::DecisionInbox,
            dag_run_id: None,
            organization_id: Some(organization_id),
            team_id,
            decision_id: Some(decision_id),
            mission_id: None,
            discussion_session_id: None,
            schedule_id: None,
        }
    }

    #[must_use]
    pub const fn governance(
        organization_id: Uuid,
        team_id: Option<Uuid>,
        decision_id: Option<Uuid>,
    ) -> Self {
        Self {
            target: SituationBoardDrillDownTarget::Governance,
            dag_run_id: None,
            organization_id: Some(organization_id),
            team_id,
            decision_id,
            mission_id: None,
            discussion_session_id: None,
            schedule_id: None,
        }
    }

    #[must_use]
    pub const fn discussion(session_id: String) -> Self {
        Self {
            target: SituationBoardDrillDownTarget::Discussion,
            dag_run_id: None,
            organization_id: None,
            team_id: None,
            decision_id: None,
            mission_id: None,
            discussion_session_id: Some(session_id),
            schedule_id: None,
        }
    }
}

/// One classified row on the Workspace Situation Board.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SituationBoardItem {
    pub item_id: String,
    pub kind: SituationBoardItemKind,
    pub bucket: SituationBoardBucket,
    pub wait_reason: SituationBoardWaitReason,
    pub title: String,
    pub state_label: String,
    pub status_detail: Option<String>,
    pub team_id: Option<Uuid>,
    pub team_name: Option<String>,
    pub organization_id: Option<Uuid>,
    pub subject_id: String,
    pub artifact_hint: Option<String>,
    pub started_at_ms: i64,
    pub waiting_owner_since_ms: Option<i64>,
    pub last_activity_at_ms: i64,
    pub next_deadline_at_ms: Option<i64>,
    pub drill_down: SituationBoardDrillDown,
}

/// One upcoming deadline or checkpoint item on the Workspace Situation Board.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SituationBoardUpcomingItem {
    pub event_id: String,
    pub kind: SituationBoardUpcomingKind,
    pub title: String,
    pub due_at_ms: i64,
    pub team_id: Option<Uuid>,
    pub team_name: Option<String>,
    pub item_id: Option<String>,
}

/// Closed response body for `GET /internal/v1/workspaces/{workspaceId}/situation-board`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct WorkspaceSituationBoardResponse {
    pub workspace_id: Uuid,
    pub organization_id: Option<Uuid>,
    pub organization_name: Option<String>,
    pub generated_at_ms: i64,
    pub counts: SituationBoardBucketCounts,
    pub items: Vec<SituationBoardItem>,
    pub upcoming: Vec<SituationBoardUpcomingItem>,
}
