//! Background 2-tier Organization collaboration orchestrator driver.
//!
//! Coordinates sequential team-of-teams execution across active Organization
//! Teams:
//! - Resolves participating teams autonomously (`CEO_AUTONOMOUS`) or validates
//!   explicit team lists (`EXPLICIT_TEAMS`), completely domain-agnostic.
//! - Launches genuine `(organization_id, team_id)`-staffed child `DagRun`s via
//!   the canonical `dag_run_http::launch_autonomous_dag_run` pipeline so every
//!   child run is durably bound in `ops_org_dag_run_staffing` and remains 100%
//!   compatible with `MERIT_SELECTED` Mission evidence triggers.
//! - Isolates per-team write worktrees via `WorkerWorktreeManager` when write
//!   permissions and a Git repository apply, promoting commit/snapshot OIDs
//!   only after child convergence settles.
//! - Extracts separated external packets (`EXECUTIVE_REPORT`, `PEER_HANDOFF`,
//!   `PEER_REJECTION`) via `team_roundtable::extract_team_external_packets_from_events_with_fallback`,
//!   injecting only official peer packets (never internal team debate chatter)
//!   into downstream/upstream child runs.
//! - Drives bounded `Team B ⇢ Team A` peer rejection loops and enforces the
//!   strictly fail-closed `ceo_full_delegation: bool` gate.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::path::{Path, PathBuf};
use std::sync::atomic::{AtomicBool, Ordering};
use std::sync::{Arc, Mutex};

use axum::{
    Extension, Json,
    extract::{Path as AxumPath, State},
};
use forge_domain::{AuthenticatedPrincipal, WorkspaceId};
use heterarchy_orchestration_operations::organization::{
    OrganizationId, OrganizationLedger, OrganizationTeamView,
};
use heterarchy_orchestration_operations::organization_collab::{
    AppendOrganizationCollabDelegationReceiptCommand, AppendOrganizationCollabPacketCommand,
    DelegatedDecisionTriggerReason, MAX_ORG_COLLAB_BODY_BYTES, MAX_ORG_COLLAB_SELECTED_TEAMS,
    MAX_ORG_COLLAB_SUMMARY_BYTES, OrganizationCollabError, OrganizationCollabPacketKind,
    OrganizationCollabSelectionMode, OrganizationCollabSessionRecord, OrganizationCollabState,
    OrganizationCollabUnitKind, RecordOrganizationCollabTeamRunCommand,
    SettleOrganizationCollabTeamRunCommand, TransitionOrganizationCollabSessionCommand,
};
use heterarchy_orchestration_operations::{
    DagRunEventRecord, DagRunState, MAX_DAG_RUN_EVENTS_PAGE_SIZE, ReadDagRunEventsQuery, TeamState,
};
use heterarchy_orchestration_runtime::RuntimeError;
use heterarchy_orchestration_runtime::dag_run_autonomous::{
    active_model_catalog, clamp_utf8_text, default_benchmark_model_in,
};
use heterarchy_orchestration_runtime::execution_supervisor::{
    DEFAULT_SSD_ORCHESTRATION_TARGET_DIR, DEFAULT_SSD_TMPDIR, WorkerWorktreeManager,
};
use heterarchy_orchestration_sessions::CliEngine;
use tokio_util::sync::CancellationToken;
use tokio_util::task::TaskTracker;
use tracing::{debug, warn};
use uuid::Uuid;

use crate::dag_run_driver::anchor::capture_worktree_anchor_async;
use crate::dag_run_driver::dag_graph::team_roundtable::{
    ParsedPeerHandoffPacket, ParsedTeamExternalPackets, PeerPacketKind,
    extract_team_external_packets_from_events_with_fallback,
};
use crate::dag_run_http::{DagRunReply, launch_autonomous_dag_run};
use crate::realtime::RealtimeEventKind;
use crate::wire::autonomy_loop::ExecutionPermissionsWire;
use crate::wire::dag_run::{LaunchAutonomousDagRunRequest, LaunchDagRunMcpServerWire};
use crate::{ApiError, BackendState, current_timestamp_millis};

const DEFAULT_ORCHESTRATOR_DISPLAY_NAME: &str = "Organization Orchestrator";
const MAX_COLLAB_EVENT_PAGES: usize = 8;
const MAX_COLLAB_STEP_ITERATIONS: usize = 32;
const OUTSIDE_SANDBOX_MARKER: &str = "OUTSIDE_WORKSPACE_SANDBOX";

/// Process-wide owner of background 2-tier Organization collaboration tasks.
#[derive(Debug, Clone)]
pub(crate) struct OrganizationCollabDriverRegistry {
    accepting: Arc<AtomicBool>,
    active_sessions: Arc<Mutex<BTreeSet<Uuid>>>,
    stop: CancellationToken,
    tasks: TaskTracker,
}

impl OrganizationCollabDriverRegistry {
    #[must_use]
    pub(crate) fn new() -> Self {
        Self {
            accepting: Arc::new(AtomicBool::new(true)),
            active_sessions: Arc::new(Mutex::new(BTreeSet::new())),
            stop: CancellationToken::new(),
            tasks: TaskTracker::new(),
        }
    }

    /// Spawn one single-flight background collaboration session task.
    /// Returns `Ok(false)` when a driver is already active for `collab_session_id`.
    pub(crate) fn spawn_session<F, Fut>(
        &self,
        collab_session_id: Uuid,
        work: F,
    ) -> Result<bool, ApiError>
    where
        F: FnOnce(CancellationToken) -> Fut + Send + 'static,
        Fut: std::future::Future<Output = ()> + Send + 'static,
    {
        if !self.accepting.load(Ordering::Acquire) {
            return Err(ApiError::Unavailable);
        }
        {
            let mut guard = self
                .active_sessions
                .lock()
                .map_err(|_| ApiError::Unavailable)?;
            if !self.accepting.load(Ordering::Acquire) {
                return Err(ApiError::Unavailable);
            }
            if !guard.insert(collab_session_id) {
                return Ok(false);
            }
        }
        let active_sessions = Arc::clone(&self.active_sessions);
        let token = self.stop.child_token();
        let _handle = self.tasks.spawn(async move {
            let _guard = ActiveSessionGuard {
                active_sessions,
                collab_session_id,
            };
            work(token).await;
        });
        Ok(true)
    }

    pub(crate) fn stop_admission(&self) {
        self.accepting.store(false, Ordering::Release);
        self.stop.cancel();
    }

    pub(crate) async fn drain(&self) {
        self.stop_admission();
        self.tasks.close();
        self.tasks.wait().await;
    }
}

struct ActiveSessionGuard {
    active_sessions: Arc<Mutex<BTreeSet<Uuid>>>,
    collab_session_id: Uuid,
}

impl Drop for ActiveSessionGuard {
    fn drop(&mut self) {
        if let Ok(mut guard) = self.active_sessions.lock() {
            guard.remove(&self.collab_session_id);
        }
    }
}

/// Resolved participating team metadata frozen for one collaboration session.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SelectedTeamInfo {
    pub(crate) team_id: Uuid,
    pub(crate) team_name: String,
    pub(crate) purpose: String,
    pub(crate) member_count: usize,
    pub(crate) created_at_ms: i64,
}

/// Validated team selection error before session creation.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum TeamSelectionError {
    TeamNotFound(Uuid),
    TeamNotActive(Uuid),
    TeamEmpty(Uuid),
    DuplicateTeam(Uuid),
    NoEligibleTeams,
    TooManyTeams,
}

/// Inputs required by the background 2-tier collaboration driver task.
#[derive(Debug, Clone)]
pub(crate) struct CollabDriverLaunchPlan {
    pub(crate) principal: AuthenticatedPrincipal,
    pub(crate) organization_id: OrganizationId,
    pub(crate) workspace_id: WorkspaceId,
    pub(crate) collab_session_id: Uuid,
    pub(crate) title: String,
    pub(crate) prompt: String,
    pub(crate) orchestrator_display_name: String,
    pub(crate) default_coordinator_provider: String,
    pub(crate) default_coordinator_model_id: String,
    pub(crate) default_coordinator_effect: String,
    pub(crate) selected_teams: Vec<SelectedTeamInfo>,
    pub(crate) max_peer_rejection_rounds: u8,
    pub(crate) permissions: Option<ExecutionPermissionsWire>,
    pub(crate) base_worktree_path: String,
    pub(crate) mcp_servers: Vec<LaunchDagRunMcpServerWire>,
}

/// Official inter-team packet injected into the next child team run prompt
/// (never raw intra-team discussion transcripts).
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct IncomingPeerPacketContext {
    pub(crate) packet_kind: OrganizationCollabPacketKind,
    pub(crate) from_team_id: Uuid,
    pub(crate) from_team_name: String,
    pub(crate) summary: String,
    pub(crate) body_markdown: String,
    pub(crate) acceptance_criteria: Vec<String>,
    pub(crate) worktree_snapshot_oid: Option<String>,
}

/// Deterministic decision produced after one child team run finishes and its
/// audience-separated external packets are extracted.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum CollabRoundDecision {
    /// Route a `PEER_HANDOFF` packet forward to `next_stage_index`.
    HandoffToNextTeam {
        next_stage_index: usize,
        handoff: IncomingPeerPacketContext,
    },
    /// Route a `PEER_REJECTION` packet back to `upstream_stage_index` within budget.
    ReworkUpstreamTeam {
        upstream_stage_index: usize,
        next_peer_rejection_count: u8,
        rejection: IncomingPeerPacketContext,
    },
    /// Fail-closed escalation to `HUMAN_REVIEW` with an Owner Decision Inbox item.
    EscalateHumanReview {
        reason: String,
        owner_inbox_item_id: Uuid,
        peer_rejection_count: u8,
    },
    /// Under explicit `ceo_full_delegation = true` within workspace sandbox,
    /// CEO arbitrates / signs off and settles the collaboration session.
    CeoArbitrateAndSettle {
        trigger_reason: DelegatedDecisionTriggerReason,
        decision_summary: String,
        rationale_markdown: String,
        peer_rejection_count: u8,
    },
    /// Clean settlement after the final team converges without pending gates.
    SettleCleanly {
        peer_rejection_count: u8,
        record_final_sign_off_receipt: bool,
        final_summary: String,
    },
    /// Unrecoverable child run failure.
    FailSession { peer_rejection_count: u8 },
}

/// Resolve participating teams either explicitly (`EXPLICIT_TEAMS`) or via
/// domain-agnostic CEO autonomous charter-relevance ordering (`CEO_AUTONOMOUS`).
pub(crate) fn select_participating_teams(
    ledger: &OrganizationLedger,
    requested_team_ids: &[Uuid],
    title: &str,
    prompt: &str,
) -> Result<(OrganizationCollabSelectionMode, Vec<SelectedTeamInfo>), TeamSelectionError> {
    let by_id: BTreeMap<Uuid, &OrganizationTeamView> = ledger
        .teams
        .iter()
        .map(|view| (view.team().team_id(), view))
        .collect();

    if !requested_team_ids.is_empty() {
        if requested_team_ids.len() > MAX_ORG_COLLAB_SELECTED_TEAMS {
            return Err(TeamSelectionError::TooManyTeams);
        }
        let mut seen = BTreeSet::new();
        let mut selected = Vec::with_capacity(requested_team_ids.len());
        for &team_id in requested_team_ids {
            if !seen.insert(team_id) {
                return Err(TeamSelectionError::DuplicateTeam(team_id));
            }
            let Some(view) = by_id.get(&team_id).copied() else {
                return Err(TeamSelectionError::TeamNotFound(team_id));
            };
            if view.team().state() != TeamState::Active {
                return Err(TeamSelectionError::TeamNotActive(team_id));
            }
            if view.members().is_empty() {
                return Err(TeamSelectionError::TeamEmpty(team_id));
            }
            selected.push(to_selected_team(view));
        }
        return Ok((OrganizationCollabSelectionMode::ExplicitTeams, selected));
    }

    let eligible: Vec<&OrganizationTeamView> = ledger
        .teams
        .iter()
        .filter(|view| view.team().state() == TeamState::Active && !view.members().is_empty())
        .collect();
    if eligible.is_empty() {
        return Err(TeamSelectionError::NoEligibleTeams);
    }

    let prompt_tokens = tokenize_keywords(&format!("{title} {prompt}"));
    let mut scored: Vec<(usize, i64, Uuid, SelectedTeamInfo)> = eligible
        .into_iter()
        .map(|view| {
            let score = team_charter_relevance_score(view, &prompt_tokens);
            let info = to_selected_team(view);
            (score, info.created_at_ms, info.team_id, info)
        })
        .collect();

    let any_positive_match = scored.iter().any(|(score, _, _, _)| *score > 0);
    if any_positive_match {
        // Order matched teams deterministically by highest charter relevance, then creation order.
        scored.sort_by(|a, b| {
            b.0.cmp(&a.0)
                .then_with(|| a.1.cmp(&b.1))
                .then_with(|| a.2.cmp(&b.2))
        });
    } else {
        // When a concise prompt carries no explicit team keywords, enroll all active staffed teams
        // in deterministic creation order.
        scored.sort_by(|a, b| a.1.cmp(&b.1).then_with(|| a.2.cmp(&b.2)));
    }

    let selected: Vec<SelectedTeamInfo> = scored
        .into_iter()
        .take(MAX_ORG_COLLAB_SELECTED_TEAMS)
        .map(|(_, _, _, info)| info)
        .collect();
    Ok((OrganizationCollabSelectionMode::CeoAutonomous, selected))
}

fn to_selected_team(view: &OrganizationTeamView) -> SelectedTeamInfo {
    SelectedTeamInfo {
        team_id: view.team().team_id(),
        team_name: view.team().name().to_owned(),
        purpose: view.team().purpose().to_owned(),
        member_count: view.members().len(),
        created_at_ms: view.team().created_at().get(),
    }
}

fn tokenize_keywords(text: &str) -> BTreeSet<String> {
    text.split(|ch: char| !ch.is_alphanumeric())
        .map(|tok| tok.trim().to_lowercase())
        .filter(|tok| tok.chars().count() >= 2)
        .collect()
}

fn team_charter_relevance_score(
    view: &OrganizationTeamView,
    prompt_tokens: &BTreeSet<String>,
) -> usize {
    if prompt_tokens.is_empty() {
        return 0;
    }
    let mut charter_text = format!("{} {}", view.team().name(), view.team().purpose());
    for member in view.members() {
        if let Some(role) = member.role() {
            charter_text.push(' ');
            charter_text.push_str(role);
        }
    }
    let charter_tokens = tokenize_keywords(&charter_text);
    charter_tokens.intersection(prompt_tokens).count()
}

/// Deterministically derive a non-nil Owner Decision Inbox item ID for one
/// `HUMAN_REVIEW` escalation event.
#[must_use]
pub(crate) fn derive_owner_inbox_item_id(
    collab_session_id: Uuid,
    stage_index: usize,
    peer_rejection_count: u8,
) -> Uuid {
    Uuid::new_v5(
        &collab_session_id,
        format!("collab-owner-inbox:{stage_index}:{peer_rejection_count}").as_bytes(),
    )
}

/// Pure, deterministic 2-tier state transition evaluator for a completed child
/// team run. Strictly enforces `ceo_full_delegation: bool` (never inferred from
/// prompt wording) and workspace sandbox confinement.
#[must_use]
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub(crate) fn evaluate_team_round_outcome(
    collab_session_id: Uuid,
    selected_teams: &[SelectedTeamInfo],
    current_stage_index: usize,
    child_run_state: DagRunState,
    parsed: &ParsedTeamExternalPackets,
    promoted_commit_oid: Option<&str>,
    peer_rejection_count: u8,
    max_peer_rejection_rounds: u8,
    ceo_full_delegation: bool,
    within_workspace_sandbox: bool,
) -> CollabRoundDecision {
    let current_team = &selected_teams[current_stage_index];
    let exec = &parsed.executive_report;
    let outside_sandbox_requested = exec
        .decision_request
        .as_deref()
        .is_some_and(|req| req.contains(OUTSIDE_SANDBOX_MARKER));
    let effective_within_sandbox = within_workspace_sandbox && !outside_sandbox_requested;

    // 1. Check for an explicit upstream PEER_REJECTION packet first (Team B ⇢ Team A).
    if let Some((upstream_idx, rej_packet)) =
        find_upstream_rejection_packet(selected_teams, current_stage_index, &parsed.peer_handoffs)
    {
        let upstream_team = &selected_teams[upstream_idx];
        if peer_rejection_count < max_peer_rejection_rounds {
            let next_count = peer_rejection_count.saturating_add(1);
            return CollabRoundDecision::ReworkUpstreamTeam {
                upstream_stage_index: upstream_idx,
                next_peer_rejection_count: next_count,
                rejection: IncomingPeerPacketContext {
                    packet_kind: OrganizationCollabPacketKind::PeerRejection,
                    from_team_id: current_team.team_id,
                    from_team_name: current_team.team_name.clone(),
                    summary: clamp_non_empty(
                        &rej_packet.summary,
                        &format!(
                            "{} requested rework from {}",
                            current_team.team_name, upstream_team.team_name
                        ),
                        MAX_ORG_COLLAB_SUMMARY_BYTES,
                    ),
                    body_markdown: clamp_non_empty(
                        &rej_packet.working_spec_markdown,
                        &rej_packet.summary,
                        MAX_ORG_COLLAB_BODY_BYTES,
                    ),
                    acceptance_criteria: rej_packet.acceptance_criteria.clone(),
                    worktree_snapshot_oid: rej_packet
                        .worktree_snapshot_oid
                        .clone()
                        .or_else(|| promoted_commit_oid.map(str::to_owned)),
                },
            };
        }

        // Peer rejection budget exhausted! Branch strictly on explicit ceo_full_delegation bool.
        let summary_excerpt = clamp_non_empty(
            &rej_packet.summary,
            "Unresolved cross-team rejection after exhausting rework budget.",
            512,
        );
        if ceo_full_delegation && effective_within_sandbox {
            return CollabRoundDecision::CeoArbitrateAndSettle {
                trigger_reason: DelegatedDecisionTriggerReason::PeerRejectionBudgetExhausted,
                decision_summary: clamp_utf8_text(
                    &format!(
                        "CEO arbitrated peer rejection deadlock between {} and {} ({peer_rejection_count}/{max_peer_rejection_rounds} rounds): {summary_excerpt}",
                        current_team.team_name, upstream_team.team_name
                    ),
                    MAX_ORG_COLLAB_SUMMARY_BYTES,
                ),
                rationale_markdown: clamp_utf8_text(
                    &format!(
                        "Peer rejection round budget ({peer_rejection_count}/{max_peer_rejection_rounds}) was exhausted between **{}** and **{}**.\n\n\
                         Because explicit `ceoFullDelegation` is enabled within configured workspace sandbox permissions, the Organization Orchestrator (CEO) issued a binding arbitration decision and finalized this collaboration.\n\n\
                         ### Latest Rejection Detail\n{}",
                        current_team.team_name,
                        upstream_team.team_name,
                        if rej_packet.working_spec_markdown.trim().is_empty() {
                            &rej_packet.summary
                        } else {
                            &rej_packet.working_spec_markdown
                        }
                    ),
                    MAX_ORG_COLLAB_BODY_BYTES,
                ),
                peer_rejection_count,
            };
        }

        return CollabRoundDecision::EscalateHumanReview {
            reason: clamp_utf8_text(
                &format!(
                    "Peer rejection budget exhausted ({peer_rejection_count}/{max_peer_rejection_rounds}) between {} and {}: {summary_excerpt}",
                    current_team.team_name, upstream_team.team_name
                ),
                MAX_ORG_COLLAB_SUMMARY_BYTES,
            ),
            owner_inbox_item_id: derive_owner_inbox_item_id(
                collab_session_id,
                current_stage_index,
                peer_rejection_count,
            ),
            peer_rejection_count,
        };
    }

    // 2. Check unresolved intra-team or cross-team veto deadlock (`consensus_reached == false`).
    if !exec.consensus_reached {
        let deadlock_summary = clamp_non_empty(
            exec.decision_request.as_deref().unwrap_or(&exec.summary),
            &format!(
                "{} reported unresolved veto/consensus deadlock.",
                current_team.team_name
            ),
            512,
        );
        if ceo_full_delegation && effective_within_sandbox {
            return CollabRoundDecision::CeoArbitrateAndSettle {
                trigger_reason: DelegatedDecisionTriggerReason::CrossTeamVetoDeadlock,
                decision_summary: clamp_utf8_text(
                    &format!(
                        "CEO arbitrated unresolved deadlock reported by {}: {deadlock_summary}",
                        current_team.team_name
                    ),
                    MAX_ORG_COLLAB_SUMMARY_BYTES,
                ),
                rationale_markdown: clamp_utf8_text(
                    &format!(
                        "**{}** did not reach unanimous consensus (`consensusReached = false`).\n\n\
                         Under explicit `ceoFullDelegation` within workspace sandbox permissions, the CEO resolved the deadlock and signed off.\n\n\
                         ### Executive Report\n{}",
                        current_team.team_name,
                        if exec.body_markdown.trim().is_empty() {
                            &exec.summary
                        } else {
                            &exec.body_markdown
                        }
                    ),
                    MAX_ORG_COLLAB_BODY_BYTES,
                ),
                peer_rejection_count,
            };
        }
        return CollabRoundDecision::EscalateHumanReview {
            reason: clamp_utf8_text(
                &format!(
                    "Unresolved veto or consensus deadlock in {}: {deadlock_summary}",
                    current_team.team_name
                ),
                MAX_ORG_COLLAB_SUMMARY_BYTES,
            ),
            owner_inbox_item_id: derive_owner_inbox_item_id(
                collab_session_id,
                current_stage_index,
                peer_rejection_count,
            ),
            peer_rejection_count,
        };
    }

    // 3. If the child DAG run did not settle (e.g. aborted/unrecoverable), fail closed.
    if child_run_state != DagRunState::Settled {
        return CollabRoundDecision::FailSession {
            peer_rejection_count,
        };
    }

    // 4. If a downstream team follows, route the separated PEER_HANDOFF packet forward.
    if current_stage_index + 1 < selected_teams.len() {
        let next_idx = current_stage_index + 1;
        let next_team = &selected_teams[next_idx];
        let matched_handoff = find_downstream_handoff_packet(next_team, &parsed.peer_handoffs);
        let (summary, body_markdown, acceptance_criteria, worktree_snapshot_oid) =
            if let Some(packet) = matched_handoff {
                (
                    clamp_non_empty(&packet.summary, &exec.summary, MAX_ORG_COLLAB_SUMMARY_BYTES),
                    clamp_non_empty(
                        &packet.working_spec_markdown,
                        if exec.body_markdown.trim().is_empty() {
                            &exec.summary
                        } else {
                            &exec.body_markdown
                        },
                        MAX_ORG_COLLAB_BODY_BYTES,
                    ),
                    packet.acceptance_criteria.clone(),
                    packet
                        .worktree_snapshot_oid
                        .clone()
                        .or_else(|| promoted_commit_oid.map(str::to_owned)),
                )
            } else {
                (
                    clamp_non_empty(
                        &exec.summary,
                        &format!(
                            "Deliverable handoff from {} to {}",
                            current_team.team_name, next_team.team_name
                        ),
                        MAX_ORG_COLLAB_SUMMARY_BYTES,
                    ),
                    clamp_non_empty(
                        &exec.body_markdown,
                        &exec.summary,
                        MAX_ORG_COLLAB_BODY_BYTES,
                    ),
                    Vec::new(),
                    promoted_commit_oid.map(str::to_owned),
                )
            };
        return CollabRoundDecision::HandoffToNextTeam {
            next_stage_index: next_idx,
            handoff: IncomingPeerPacketContext {
                packet_kind: OrganizationCollabPacketKind::PeerHandoff,
                from_team_id: current_team.team_id,
                from_team_name: current_team.team_name.clone(),
                summary,
                body_markdown,
                acceptance_criteria,
                worktree_snapshot_oid,
            },
        };
    }

    // 5. Final team completed! Check if an explicit decision request requires Owner review
    //    or delegated CEO sign-off.
    if let Some(decision_req) = exec
        .decision_request
        .as_deref()
        .map(str::trim)
        .filter(|s| !s.is_empty())
    {
        if ceo_full_delegation && effective_within_sandbox {
            return CollabRoundDecision::CeoArbitrateAndSettle {
                trigger_reason: DelegatedDecisionTriggerReason::FinalCollabSignOff,
                decision_summary: clamp_utf8_text(
                    &format!(
                        "CEO approved final collaboration sign-off for {}: {decision_req}",
                        current_team.team_name
                    ),
                    MAX_ORG_COLLAB_SUMMARY_BYTES,
                ),
                rationale_markdown: clamp_utf8_text(
                    &format!(
                        "All participating teams converged and **{}** requested final sign-off (`{decision_req}`).\n\n\
                         Under explicit `ceoFullDelegation` within workspace sandbox permissions, the CEO approved and settled this collaboration.",
                        current_team.team_name
                    ),
                    MAX_ORG_COLLAB_BODY_BYTES,
                ),
                peer_rejection_count,
            };
        }
        return CollabRoundDecision::EscalateHumanReview {
            reason: clamp_utf8_text(
                &format!(
                    "Owner decision requested by {} before final sign-off: {decision_req}",
                    current_team.team_name
                ),
                MAX_ORG_COLLAB_SUMMARY_BYTES,
            ),
            owner_inbox_item_id: derive_owner_inbox_item_id(
                collab_session_id,
                current_stage_index,
                peer_rejection_count,
            ),
            peer_rejection_count,
        };
    }

    CollabRoundDecision::SettleCleanly {
        peer_rejection_count,
        record_final_sign_off_receipt: ceo_full_delegation && effective_within_sandbox,
        final_summary: clamp_non_empty(
            &exec.summary,
            &format!(
                "{} completed final collaboration stage.",
                current_team.team_name
            ),
            MAX_ORG_COLLAB_SUMMARY_BYTES,
        ),
    }
}

fn find_upstream_rejection_packet<'a>(
    selected_teams: &[SelectedTeamInfo],
    current_stage_index: usize,
    peer_packets: &'a [ParsedPeerHandoffPacket],
) -> Option<(usize, &'a ParsedPeerHandoffPacket)> {
    if current_stage_index == 0 {
        return None;
    }
    let rejection = peer_packets
        .iter()
        .find(|packet| packet.packet_kind == PeerPacketKind::PeerRejection)?;
    let target_idx = resolve_target_team_index(
        &selected_teams[..current_stage_index],
        rejection.to_team_id.as_deref(),
        &rejection.to_team_name,
    )
    .unwrap_or(current_stage_index - 1);
    Some((target_idx, rejection))
}

fn find_downstream_handoff_packet<'a>(
    next_team: &SelectedTeamInfo,
    peer_packets: &'a [ParsedPeerHandoffPacket],
) -> Option<&'a ParsedPeerHandoffPacket> {
    let handoffs: Vec<&ParsedPeerHandoffPacket> = peer_packets
        .iter()
        .filter(|packet| packet.packet_kind == PeerPacketKind::PeerHandoff)
        .collect();
    if handoffs.is_empty() {
        return None;
    }
    let next_id_str = next_team.team_id.to_string();
    handoffs
        .iter()
        .copied()
        .find(|packet| {
            packet
                .to_team_id
                .as_deref()
                .is_some_and(|id| id.eq_ignore_ascii_case(&next_id_str))
                || (!packet.to_team_name.trim().is_empty()
                    && packet
                        .to_team_name
                        .trim()
                        .eq_ignore_ascii_case(&next_team.team_name))
        })
        .or_else(|| handoffs.first().copied())
}

fn resolve_target_team_index(
    candidates: &[SelectedTeamInfo],
    to_team_id: Option<&str>,
    to_team_name: &str,
) -> Option<usize> {
    if let Some(raw_id) = to_team_id
        && let Ok(parsed_id) = Uuid::parse_str(raw_id.trim())
        && let Some(pos) = candidates.iter().position(|team| team.team_id == parsed_id)
    {
        return Some(pos);
    }
    let trimmed_name = to_team_name.trim();
    if !trimmed_name.is_empty()
        && let Some(pos) = candidates
            .iter()
            .position(|team| team.team_name.eq_ignore_ascii_case(trimmed_name))
    {
        return Some(pos);
    }
    None
}

/// Build the domain-agnostic child Team DAG-run prompt containing ONLY the
/// top-level collaboration objective, roster topology, and any official
/// upstream/downstream peer packet (zero internal chatter from other teams).
#[must_use]
#[allow(clippy::too_many_arguments)]
pub(crate) fn build_child_team_prompt(
    title: &str,
    objective: &str,
    selected_teams: &[SelectedTeamInfo],
    stage_index: usize,
    attempt_round: u32,
    peer_rejection_count: u8,
    max_peer_rejection_rounds: u8,
    incoming_packet: Option<&IncomingPeerPacketContext>,
) -> String {
    let current = &selected_teams[stage_index];
    let mut prompt = String::new();
    let _ = writeln!(prompt, "# Organization Collaboration Brief: {title}");
    let _ = writeln!(prompt);
    let _ = writeln!(prompt, "## Top-Level Objective");
    let _ = writeln!(prompt, "{objective}");
    let _ = writeln!(prompt);
    let _ = writeln!(
        prompt,
        "## Your Team Assignment\n- Team: `{}` (teamId: `{}`)\n- Charter: {}\n- Stage: {} of {} (Attempt Round {}, Peer Rework Used: {}/{})",
        current.team_name,
        current.team_id,
        current.purpose,
        stage_index + 1,
        selected_teams.len(),
        attempt_round,
        peer_rejection_count,
        max_peer_rejection_rounds
    );
    let _ = writeln!(prompt);
    let _ = writeln!(prompt, "## Participating Teams Pipeline");
    for (idx, team) in selected_teams.iter().enumerate() {
        let marker = if idx == stage_index {
            " (THIS TEAM)"
        } else {
            ""
        };
        let _ = writeln!(
            prompt,
            "{}. `{}` (teamId: `{}`) — {}{}",
            idx + 1,
            team.team_name,
            team.team_id,
            team.purpose,
            marker
        );
    }
    if let Some(upstream) = stage_index.checked_sub(1).map(|idx| &selected_teams[idx]) {
        let _ = writeln!(
            prompt,
            "- Immediate Upstream Peer: `{}` (`{}`) — emit `PEER_REJECTION` targeting this teamId only if concrete defects block acceptance.",
            upstream.team_name, upstream.team_id
        );
    }
    if let Some(downstream) = selected_teams.get(stage_index + 1) {
        let _ = writeln!(
            prompt,
            "- Immediate Downstream Peer: `{}` (`{}`) — emit `PEER_HANDOFF` targeting this teamId with concrete working spec & acceptance criteria.",
            downstream.team_name, downstream.team_id
        );
    }
    if let Some(incoming) = incoming_packet {
        let _ = writeln!(prompt);
        let heading = match incoming.packet_kind {
            OrganizationCollabPacketKind::PeerRejection => {
                "## Incoming Direct Peer Rejection (Action Required)"
            }
            _ => "## Incoming Official Peer Handoff Packet",
        };
        let _ = writeln!(prompt, "{heading}");
        let _ = writeln!(
            prompt,
            "- From Team: `{}` (`{}`)",
            incoming.from_team_name, incoming.from_team_id
        );
        let _ = writeln!(prompt, "- Summary: {}", incoming.summary);
        if let Some(oid) = incoming.worktree_snapshot_oid.as_deref() {
            let _ = writeln!(prompt, "- Verified Worktree Snapshot OID: `{oid}`");
        }
        if !incoming.acceptance_criteria.is_empty() {
            let _ = writeln!(prompt, "- Acceptance Criteria:");
            for criterion in &incoming.acceptance_criteria {
                let _ = writeln!(prompt, "  - {criterion}");
            }
        }
        let _ = writeln!(prompt);
        let _ = writeln!(prompt, "{}", incoming.body_markdown);
    }
    let _ = writeln!(prompt);
    let _ = writeln!(
        prompt,
        "## Required Audience-Separated Convergence Output\n\
         After internal team convergence, emit:\n\
         1. One ```org-executive-report JSON block addressed to the Organization Orchestrator (CEO).\n\
         2. One ```org-peer-handoffs JSON array containing `PEER_HANDOFF` for the downstream team or `PEER_REJECTION` for the upstream team when defects block acceptance."
    );
    prompt
}

/// Apply a completed child team round's extracted packets and decision durably
/// into `OperationsCatalog`, returning the next loop directive (continue to next
/// stage or terminate).
#[derive(Debug)]
pub(crate) enum PersistedRoundContinuation {
    Continue {
        next_stage_index: usize,
        peer_rejection_count: u8,
        incoming_packet: IncomingPeerPacketContext,
    },
    Finished(OrganizationCollabState),
}

/// Persist the team's `EXECUTIVE_REPORT` plus any `PEER_HANDOFF` / `PEER_REJECTION`
/// / `CEO_ARBITRATION` / `DelegatedDecisionReceipt` and update the session state.
#[allow(clippy::too_many_arguments, clippy::too_many_lines)]
pub(crate) fn persist_team_round_outcome(
    catalog: &mut heterarchy_orchestration_operations::OperationsCatalog,
    session: &OrganizationCollabSessionRecord,
    selected_teams: &[SelectedTeamInfo],
    current_stage_index: usize,
    source_dag_run_id: Uuid,
    team_run_ordinal: u32,
    child_run_state: DagRunState,
    parsed: &ParsedTeamExternalPackets,
    promoted_commit_oid: Option<&str>,
    orchestrator_display_name: &str,
    within_workspace_sandbox: bool,
    now_ms: i64,
) -> Result<PersistedRoundContinuation, OrganizationCollabError> {
    let current_team = &selected_teams[current_stage_index];

    // Record child team run settlement if converged cleanly; otherwise abort
    // any non-terminal child DAG run so it never lingers as ACTIVE/CONVERGING.
    if child_run_state == DagRunState::Settled {
        let _ = catalog.settle_org_collab_team_run(&SettleOrganizationCollabTeamRunCommand {
            collab_session_id: session.collab_session_id,
            team_run_ordinal,
            promoted_commit_oid: promoted_commit_oid.map(str::to_owned),
            settled_at_ms: now_ms,
        })?;
    } else if matches!(
        child_run_state,
        DagRunState::Active | DagRunState::Converging
    ) {
        abort_non_terminal_child_dag_run(catalog, session.workspace_id, source_dag_run_id, now_ms);
    }

    // Always append separated EXECUTIVE_REPORT (TEAM -> ORCHESTRATOR).
    let exec = &parsed.executive_report;
    let exec_summary = clamp_non_empty(
        &exec.summary,
        &format!("{} submitted executive report.", current_team.team_name),
        MAX_ORG_COLLAB_SUMMARY_BYTES,
    );
    let exec_body = clamp_non_empty(
        &exec.body_markdown,
        &exec_summary,
        MAX_ORG_COLLAB_BODY_BYTES,
    );
    let exec_risk = optional_non_empty(&exec.risk_and_status, MAX_ORG_COLLAB_SUMMARY_BYTES);
    let exec_decision_req = exec
        .decision_request
        .as_deref()
        .and_then(|val| optional_non_empty(val, MAX_ORG_COLLAB_SUMMARY_BYTES));

    let _ = catalog.append_org_collab_packet(&AppendOrganizationCollabPacketCommand {
        packet_id: Uuid::now_v7(),
        collab_session_id: session.collab_session_id,
        packet_kind: OrganizationCollabPacketKind::ExecutiveReport,
        source_dag_run_id: Some(source_dag_run_id),
        from_unit_kind: OrganizationCollabUnitKind::Team,
        from_team_id: Some(current_team.team_id),
        from_display_name: current_team.team_name.clone(),
        to_unit_kind: OrganizationCollabUnitKind::Orchestrator,
        to_team_id: None,
        to_display_name: orchestrator_display_name.to_owned(),
        summary: exec_summary,
        body_markdown: exec_body,
        decision_request: exec_decision_req,
        risk_and_status: exec_risk,
        acceptance_criteria: Vec::new(),
        worktree_snapshot_oid: promoted_commit_oid.map(str::to_owned),
        created_at_ms: now_ms,
    })?;

    let decision = evaluate_team_round_outcome(
        session.collab_session_id,
        selected_teams,
        current_stage_index,
        child_run_state,
        parsed,
        promoted_commit_oid,
        session.peer_rejection_count,
        session.max_peer_rejection_rounds,
        session.ceo_full_delegation,
        within_workspace_sandbox,
    );

    match decision {
        CollabRoundDecision::HandoffToNextTeam {
            next_stage_index,
            handoff,
        } => {
            let next_team = &selected_teams[next_stage_index];
            let _ = catalog.append_org_collab_packet(&AppendOrganizationCollabPacketCommand {
                packet_id: Uuid::now_v7(),
                collab_session_id: session.collab_session_id,
                packet_kind: OrganizationCollabPacketKind::PeerHandoff,
                source_dag_run_id: Some(source_dag_run_id),
                from_unit_kind: OrganizationCollabUnitKind::Team,
                from_team_id: Some(current_team.team_id),
                from_display_name: current_team.team_name.clone(),
                to_unit_kind: OrganizationCollabUnitKind::Team,
                to_team_id: Some(next_team.team_id),
                to_display_name: next_team.team_name.clone(),
                summary: handoff.summary.clone(),
                body_markdown: handoff.body_markdown.clone(),
                decision_request: None,
                risk_and_status: None,
                acceptance_criteria: handoff.acceptance_criteria.clone(),
                worktree_snapshot_oid: handoff.worktree_snapshot_oid.clone(),
                created_at_ms: now_ms + 1,
            })?;
            Ok(PersistedRoundContinuation::Continue {
                next_stage_index,
                peer_rejection_count: session.peer_rejection_count,
                incoming_packet: handoff,
            })
        }
        CollabRoundDecision::ReworkUpstreamTeam {
            upstream_stage_index,
            next_peer_rejection_count,
            rejection,
        } => {
            let upstream_team = &selected_teams[upstream_stage_index];
            let _ = catalog.append_org_collab_packet(&AppendOrganizationCollabPacketCommand {
                packet_id: Uuid::now_v7(),
                collab_session_id: session.collab_session_id,
                packet_kind: OrganizationCollabPacketKind::PeerRejection,
                source_dag_run_id: Some(source_dag_run_id),
                from_unit_kind: OrganizationCollabUnitKind::Team,
                from_team_id: Some(current_team.team_id),
                from_display_name: current_team.team_name.clone(),
                to_unit_kind: OrganizationCollabUnitKind::Team,
                to_team_id: Some(upstream_team.team_id),
                to_display_name: upstream_team.team_name.clone(),
                summary: rejection.summary.clone(),
                body_markdown: rejection.body_markdown.clone(),
                decision_request: None,
                risk_and_status: None,
                acceptance_criteria: rejection.acceptance_criteria.clone(),
                worktree_snapshot_oid: rejection.worktree_snapshot_oid.clone(),
                created_at_ms: now_ms + 1,
            })?;
            let _ = catalog.transition_org_collab_session(
                &TransitionOrganizationCollabSessionCommand {
                    organization_id: session.organization_id,
                    collab_session_id: session.collab_session_id,
                    next_state: OrganizationCollabState::Active,
                    peer_rejection_count: Some(next_peer_rejection_count),
                    human_review_reason: None,
                    owner_inbox_item_id: None,
                    updated_at_ms: now_ms + 1,
                },
            )?;
            Ok(PersistedRoundContinuation::Continue {
                next_stage_index: upstream_stage_index,
                peer_rejection_count: next_peer_rejection_count,
                incoming_packet: rejection,
            })
        }
        CollabRoundDecision::EscalateHumanReview {
            reason,
            owner_inbox_item_id,
            peer_rejection_count,
        } => {
            // If an upstream rejection triggered the exhaustion, persist the final PEER_REJECTION
            // packet as evidence before transitioning to HUMAN_REVIEW.
            if let Some((upstream_idx, rej_packet)) = find_upstream_rejection_packet(
                selected_teams,
                current_stage_index,
                &parsed.peer_handoffs,
            ) {
                let upstream_team = &selected_teams[upstream_idx];
                let _ =
                    catalog.append_org_collab_packet(&AppendOrganizationCollabPacketCommand {
                        packet_id: Uuid::now_v7(),
                        collab_session_id: session.collab_session_id,
                        packet_kind: OrganizationCollabPacketKind::PeerRejection,
                        source_dag_run_id: Some(source_dag_run_id),
                        from_unit_kind: OrganizationCollabUnitKind::Team,
                        from_team_id: Some(current_team.team_id),
                        from_display_name: current_team.team_name.clone(),
                        to_unit_kind: OrganizationCollabUnitKind::Team,
                        to_team_id: Some(upstream_team.team_id),
                        to_display_name: upstream_team.team_name.clone(),
                        summary: clamp_non_empty(
                            &rej_packet.summary,
                            &reason,
                            MAX_ORG_COLLAB_SUMMARY_BYTES,
                        ),
                        body_markdown: clamp_non_empty(
                            &rej_packet.working_spec_markdown,
                            &reason,
                            MAX_ORG_COLLAB_BODY_BYTES,
                        ),
                        decision_request: None,
                        risk_and_status: None,
                        acceptance_criteria: rej_packet.acceptance_criteria.clone(),
                        worktree_snapshot_oid: rej_packet.worktree_snapshot_oid.clone(),
                        created_at_ms: now_ms + 1,
                    })?;
            }
            let _ = catalog.transition_org_collab_session(
                &TransitionOrganizationCollabSessionCommand {
                    organization_id: session.organization_id,
                    collab_session_id: session.collab_session_id,
                    next_state: OrganizationCollabState::HumanReview,
                    peer_rejection_count: Some(peer_rejection_count),
                    human_review_reason: Some(reason),
                    owner_inbox_item_id: Some(owner_inbox_item_id),
                    updated_at_ms: now_ms + 2,
                },
            )?;
            Ok(PersistedRoundContinuation::Finished(
                OrganizationCollabState::HumanReview,
            ))
        }
        CollabRoundDecision::CeoArbitrateAndSettle {
            trigger_reason,
            decision_summary,
            rationale_markdown,
            peer_rejection_count,
        } => {
            if let Some((upstream_idx, rej_packet)) = find_upstream_rejection_packet(
                selected_teams,
                current_stage_index,
                &parsed.peer_handoffs,
            ) {
                let upstream_team = &selected_teams[upstream_idx];
                let _ =
                    catalog.append_org_collab_packet(&AppendOrganizationCollabPacketCommand {
                        packet_id: Uuid::now_v7(),
                        collab_session_id: session.collab_session_id,
                        packet_kind: OrganizationCollabPacketKind::PeerRejection,
                        source_dag_run_id: Some(source_dag_run_id),
                        from_unit_kind: OrganizationCollabUnitKind::Team,
                        from_team_id: Some(current_team.team_id),
                        from_display_name: current_team.team_name.clone(),
                        to_unit_kind: OrganizationCollabUnitKind::Team,
                        to_team_id: Some(upstream_team.team_id),
                        to_display_name: upstream_team.team_name.clone(),
                        summary: clamp_non_empty(
                            &rej_packet.summary,
                            &decision_summary,
                            MAX_ORG_COLLAB_SUMMARY_BYTES,
                        ),
                        body_markdown: clamp_non_empty(
                            &rej_packet.working_spec_markdown,
                            &decision_summary,
                            MAX_ORG_COLLAB_BODY_BYTES,
                        ),
                        decision_request: None,
                        risk_and_status: None,
                        acceptance_criteria: rej_packet.acceptance_criteria.clone(),
                        worktree_snapshot_oid: rej_packet.worktree_snapshot_oid.clone(),
                        created_at_ms: now_ms + 1,
                    })?;
            }
            let _ = catalog.append_org_collab_packet(&AppendOrganizationCollabPacketCommand {
                packet_id: Uuid::now_v7(),
                collab_session_id: session.collab_session_id,
                packet_kind: OrganizationCollabPacketKind::CeoArbitration,
                source_dag_run_id: Some(source_dag_run_id),
                from_unit_kind: OrganizationCollabUnitKind::Orchestrator,
                from_team_id: None,
                from_display_name: orchestrator_display_name.to_owned(),
                to_unit_kind: OrganizationCollabUnitKind::Team,
                to_team_id: Some(current_team.team_id),
                to_display_name: current_team.team_name.clone(),
                summary: decision_summary.clone(),
                body_markdown: rationale_markdown.clone(),
                decision_request: None,
                risk_and_status: None,
                acceptance_criteria: Vec::new(),
                worktree_snapshot_oid: promoted_commit_oid.map(str::to_owned),
                created_at_ms: now_ms + 2,
            })?;
            let _ = catalog.append_org_collab_delegation_receipt(
                &AppendOrganizationCollabDelegationReceiptCommand {
                    receipt_id: Uuid::now_v7(),
                    collab_session_id: session.collab_session_id,
                    trigger_reason,
                    decision_summary,
                    rationale_markdown,
                    within_workspace_sandbox: true,
                    recorded_at_ms: now_ms + 3,
                },
            )?;
            let _ = catalog.transition_org_collab_session(
                &TransitionOrganizationCollabSessionCommand {
                    organization_id: session.organization_id,
                    collab_session_id: session.collab_session_id,
                    next_state: OrganizationCollabState::Settled,
                    peer_rejection_count: Some(peer_rejection_count),
                    human_review_reason: None,
                    owner_inbox_item_id: None,
                    updated_at_ms: now_ms + 4,
                },
            )?;
            Ok(PersistedRoundContinuation::Finished(
                OrganizationCollabState::Settled,
            ))
        }
        CollabRoundDecision::SettleCleanly {
            peer_rejection_count,
            record_final_sign_off_receipt,
            final_summary,
        } => {
            if record_final_sign_off_receipt {
                let _ = catalog.append_org_collab_delegation_receipt(
                    &AppendOrganizationCollabDelegationReceiptCommand {
                        receipt_id: Uuid::now_v7(),
                        collab_session_id: session.collab_session_id,
                        trigger_reason: DelegatedDecisionTriggerReason::FinalCollabSignOff,
                        decision_summary: clamp_utf8_text(
                            &format!("CEO delegated final collaboration sign-off: {final_summary}"),
                            MAX_ORG_COLLAB_SUMMARY_BYTES,
                        ),
                        rationale_markdown: clamp_utf8_text(
                            &format!(
                                "All selected teams completed convergence within configured workspace sandbox permissions.\n\nFinal summary: {final_summary}"
                            ),
                            MAX_ORG_COLLAB_BODY_BYTES,
                        ),
                        within_workspace_sandbox: true,
                        recorded_at_ms: now_ms + 1,
                    },
                )?;
            }
            let _ = catalog.transition_org_collab_session(
                &TransitionOrganizationCollabSessionCommand {
                    organization_id: session.organization_id,
                    collab_session_id: session.collab_session_id,
                    next_state: OrganizationCollabState::Settled,
                    peer_rejection_count: Some(peer_rejection_count),
                    human_review_reason: None,
                    owner_inbox_item_id: None,
                    updated_at_ms: now_ms + 2,
                },
            )?;
            Ok(PersistedRoundContinuation::Finished(
                OrganizationCollabState::Settled,
            ))
        }
        CollabRoundDecision::FailSession {
            peer_rejection_count,
        } => {
            let _ = catalog.transition_org_collab_session(
                &TransitionOrganizationCollabSessionCommand {
                    organization_id: session.organization_id,
                    collab_session_id: session.collab_session_id,
                    next_state: OrganizationCollabState::Failed,
                    peer_rejection_count: Some(peer_rejection_count),
                    human_review_reason: None,
                    owner_inbox_item_id: None,
                    updated_at_ms: now_ms + 1,
                },
            )?;
            Ok(PersistedRoundContinuation::Finished(
                OrganizationCollabState::Failed,
            ))
        }
    }
}

/// Execute the full background 2-tier Organization collaboration loop.
#[allow(clippy::too_many_lines)]
pub(crate) async fn run_collab_session_driver(
    state: BackendState,
    plan: CollabDriverLaunchPlan,
    stop: CancellationToken,
) {
    let org_id = plan.organization_id;
    let session_id = plan.collab_session_id;
    let workspace_id = plan.workspace_id;

    if let Err(err) = transition_session_via_state(
        &state,
        org_id,
        session_id,
        OrganizationCollabState::Active,
        None,
        None,
        None,
    )
    .await
    {
        warn!(%session_id, ?err, "failed to activate organization collab session");
        return;
    }

    let allow_workspace_write = plan
        .permissions
        .as_ref()
        .is_some_and(|perms| perms.allow_workspace_write);
    let mut stage_index: usize = 0;
    let mut peer_rejection_count: u8 = 0;
    let mut attempt_by_team: BTreeMap<Uuid, u32> = BTreeMap::new();
    let mut incoming_packet: Option<IncomingPeerPacketContext> = None;
    let mut latest_promoted_oid: Option<String> = None;

    for _step in 0..MAX_COLLAB_STEP_ITERATIONS {
        if stop.is_cancelled() {
            let _ = transition_session_via_state(
                &state,
                org_id,
                session_id,
                OrganizationCollabState::Aborted,
                Some(peer_rejection_count),
                None,
                None,
            )
            .await;
            return;
        }

        let team = &plan.selected_teams[stage_index];
        let attempt_entry = attempt_by_team.entry(team.team_id).or_insert(0);
        *attempt_entry = attempt_entry.saturating_add(1);
        let attempt_round = *attempt_entry;

        let (effective_worktree, isolated_cleanup) = prepare_team_worktree(
            allow_workspace_write,
            &plan.base_worktree_path,
            workspace_id,
            session_id,
            team.team_id,
            attempt_round,
            latest_promoted_oid.as_deref(),
        )
        .await;

        let child_prompt = build_child_team_prompt(
            &plan.title,
            &plan.prompt,
            &plan.selected_teams,
            stage_index,
            attempt_round,
            peer_rejection_count,
            plan.max_peer_rejection_rounds,
            incoming_packet.as_ref(),
        );
        let child_request_id = Uuid::new_v5(
            &session_id,
            format!(
                "team-run:{}:{}:{}:{}",
                team.team_id, stage_index, attempt_round, peer_rejection_count
            )
            .as_bytes(),
        );
        let child_title = clamp_utf8_text(
            &format!(
                "[Collab] {} — {} (R{})",
                plan.title, team.team_name, attempt_round
            ),
            128,
        );
        let child_launch_request = build_child_team_launch_request(
            child_request_id,
            child_title,
            child_prompt,
            &plan,
            team,
            effective_worktree.clone(),
        );

        let launch_reply = match launch_autonomous_dag_run(
            State(state.clone()),
            AxumPath(workspace_id.into_uuid().to_string()),
            Extension(plan.principal),
            Json(child_launch_request),
        )
        .await
        {
            Ok(DagRunReply::Success(_, resp)) => resp,
            Ok(DagRunReply::DomainRejected(status, err)) => {
                warn!(
                    %session_id,
                    team_id = %team.team_id,
                    %status,
                    code = err.code,
                    message = err.message,
                    "child team DAG run rejected during 2-tier collaboration"
                );
                cleanup_isolated_worktree(isolated_cleanup).await;
                let _ = transition_session_via_state(
                    &state,
                    org_id,
                    session_id,
                    OrganizationCollabState::Failed,
                    Some(peer_rejection_count),
                    None,
                    None,
                )
                .await;
                return;
            }
            Err(err) => {
                warn!(
                    %session_id,
                    team_id = %team.team_id,
                    ?err,
                    "child team DAG run launch failed during 2-tier collaboration"
                );
                cleanup_isolated_worktree(isolated_cleanup).await;
                let _ = transition_session_via_state(
                    &state,
                    org_id,
                    session_id,
                    OrganizationCollabState::Failed,
                    Some(peer_rejection_count),
                    None,
                    None,
                )
                .await;
                return;
            }
        };

        let dag_run_id = launch_reply.run.dag_run_id;
        let started_at_ms = current_timestamp_millis().unwrap_or(0);
        let team_run_cmd = RecordOrganizationCollabTeamRunCommand {
            organization_id: org_id,
            collab_session_id: session_id,
            team_id: team.team_id,
            team_name: team.team_name.clone(),
            dag_run_id,
            attempt_round,
            worktree_ref: Some(effective_worktree.clone()),
            started_at_ms,
        };
        let recorded_team_run = match state
            .run_catalog(move |runtime| {
                let handle = runtime.operations_catalog();
                let mut guard = handle
                    .lock()
                    .map_err(|_| RuntimeError::Io(std::io::Error::other("catalog lock")))?;
                Ok(guard.record_org_collab_team_run(&team_run_cmd))
            })
            .await
        {
            Ok(Ok(rec)) => rec,
            other => {
                warn!(%session_id, %dag_run_id, ?other, "failed to record collab child team run");
                abort_child_dag_run_and_cancel_driver(&state, workspace_id, dag_run_id).await;
                cleanup_isolated_worktree(isolated_cleanup).await;
                let _ = transition_session_via_state(
                    &state,
                    org_id,
                    session_id,
                    OrganizationCollabState::Failed,
                    Some(peer_rejection_count),
                    None,
                    None,
                )
                .await;
                return;
            }
        };
        state.publish_state_changed(
            RealtimeEventKind::DagRunChanged,
            session_id,
            u64::from(recorded_team_run.team_run_ordinal),
            Some(workspace_id.into_uuid()),
        );

        // Wait for the child team's intra-team hybrid round-table driver to complete.
        let _disposition = state
            .dag_run_drivers
            .wait_for_driver_completion(dag_run_id, &stop)
            .await;

        if stop.is_cancelled() {
            abort_child_dag_run_and_cancel_driver(&state, workspace_id, dag_run_id).await;
            cleanup_isolated_worktree(isolated_cleanup).await;
            let _ = transition_session_via_state(
                &state,
                org_id,
                session_id,
                OrganizationCollabState::Aborted,
                Some(peer_rejection_count),
                None,
                None,
            )
            .await;
            return;
        }

        // Load child run terminal state + durable events.
        let (child_run_state, converged_commit_oid, events) =
            match load_child_run_outcome(&state, workspace_id, dag_run_id).await {
                Ok(outcome) => outcome,
                Err(err) => {
                    warn!(%session_id, %dag_run_id, ?err, "failed to read child team run outcome");
                    abort_child_dag_run_via_state(&state, workspace_id, dag_run_id).await;
                    cleanup_isolated_worktree(isolated_cleanup).await;
                    let _ = transition_session_via_state(
                        &state,
                        org_id,
                        session_id,
                        OrganizationCollabState::Failed,
                        Some(peer_rejection_count),
                        None,
                        None,
                    )
                    .await;
                    return;
                }
            };

        let promoted_oid = if child_run_state == DagRunState::Settled {
            let captured = converged_commit_oid.or_else(|| {
                isolated_cleanup
                    .as_ref()
                    .map(|cleanup| cleanup.baseline_commit_oid.clone())
            });
            if captured.is_some() {
                latest_promoted_oid.clone_from(&captured);
            }
            captured
        } else {
            None
        };

        cleanup_isolated_worktree(isolated_cleanup).await;

        let parsed =
            extract_team_external_packets_from_events_with_fallback(&events, &team.team_name);
        let now_ms = current_timestamp_millis().unwrap_or(started_at_ms);
        let selected_teams_clone = plan.selected_teams.clone();
        let orchestrator_name = plan.orchestrator_display_name.clone();
        let promoted_oid_clone = promoted_oid.clone();
        let within_sandbox = is_within_workspace_sandbox(&plan.base_worktree_path);

        let continuation = match state
            .run_catalog(move |runtime| {
                let handle = runtime.operations_catalog();
                let mut guard = handle
                    .lock()
                    .map_err(|_| RuntimeError::Io(std::io::Error::other("catalog lock")))?;
                let Some(current_session) = guard
                    .get_org_collab_session(org_id, session_id)
                    .map_err(RuntimeError::from)?
                else {
                    return Ok(Err(OrganizationCollabError::SessionNotFound));
                };
                Ok(persist_team_round_outcome(
                    &mut guard,
                    &current_session,
                    &selected_teams_clone,
                    stage_index,
                    dag_run_id,
                    recorded_team_run.team_run_ordinal,
                    child_run_state,
                    &parsed,
                    promoted_oid_clone.as_deref(),
                    &orchestrator_name,
                    within_sandbox,
                    now_ms,
                ))
            })
            .await
        {
            Ok(Ok(cont)) => cont,
            other => {
                warn!(%session_id, %dag_run_id, ?other, "failed persisting collab round outcome");
                if matches!(
                    child_run_state,
                    DagRunState::Active | DagRunState::Converging
                ) {
                    abort_child_dag_run_via_state(&state, workspace_id, dag_run_id).await;
                }
                let _ = transition_session_via_state(
                    &state,
                    org_id,
                    session_id,
                    OrganizationCollabState::Failed,
                    Some(peer_rejection_count),
                    None,
                    None,
                )
                .await;
                return;
            }
        };

        state.publish_state_changed(
            RealtimeEventKind::DagRunChanged,
            session_id,
            u64::from(recorded_team_run.team_run_ordinal).saturating_add(1),
            Some(workspace_id.into_uuid()),
        );

        match continuation {
            PersistedRoundContinuation::Continue {
                next_stage_index,
                peer_rejection_count: next_count,
                incoming_packet: next_packet,
            } => {
                stage_index = next_stage_index;
                peer_rejection_count = next_count;
                incoming_packet = Some(next_packet);
            }
            PersistedRoundContinuation::Finished(final_state) => {
                debug!(%session_id, state = final_state.as_str(), "2-tier organization collaboration completed");
                return;
            }
        }
    }

    // Hard safety guard if MAX_COLLAB_STEP_ITERATIONS is reached.
    let _ = transition_session_via_state(
        &state,
        org_id,
        session_id,
        OrganizationCollabState::Failed,
        Some(peer_rejection_count),
        None,
        None,
    )
    .await;
}

/// Build the canonical `LaunchAutonomousDagRunRequest` for a child Team DAG run.
///
/// Leaves `execution_style` and `staffing_policy` unset so `launch_autonomous_dag_run`
/// validates empty `agentSlots` cleanly and automatically binds `StaffingPolicyKind::Manual`
/// and `ops_org_dag_run_staffing` from `(organization_id, team_id)`. When `plan.permissions`
/// is `None`, permissions default fail-closed to read-only rather than workspace-write.
#[must_use]
pub(crate) fn build_child_team_launch_request(
    child_request_id: Uuid,
    child_title: String,
    child_prompt: String,
    plan: &CollabDriverLaunchPlan,
    team: &SelectedTeamInfo,
    effective_worktree: String,
) -> LaunchAutonomousDagRunRequest {
    let permissions = plan
        .permissions
        .clone()
        .unwrap_or(ExecutionPermissionsWire {
            allow_workspace_write: false,
            allow_local_shell: false,
            allow_network: false,
        });
    LaunchAutonomousDagRunRequest {
        request_id: child_request_id.to_string(),
        title: Some(child_title),
        prompt: child_prompt,
        execution_style: None,
        execution_plan: Some("GRAPH".to_owned()),
        staffing_policy: None,
        count: u32::try_from(team.member_count.saturating_add(2))
            .unwrap_or(8)
            .clamp(1, 12),
        coordinator_provider: plan.default_coordinator_provider.clone(),
        coordinator_model_id: plan.default_coordinator_model_id.clone(),
        coordinator_effect: plan.default_coordinator_effect.clone(),
        agent_slots: Vec::new(),
        excluded_models: Vec::new(),
        approval_mode: None,
        permissions: Some(permissions),
        default_worktree_path: effective_worktree,
        scope: None,
        forge_session_id: None,
        participant_id: None,
        team_id: Some(team.team_id.to_string()),
        organization_id: Some(plan.organization_id.into_uuid().to_string()),
        start_from_wave_index: None,
        prior_wave_context: None,
        reused_roster_names: Vec::new(),
        acceptance_criteria: Vec::new(),
        capture_baseline: None,
        task_lane: None,
        convergence_loop: None,
        turn_context_pack: None,
        mcp_servers: plan.mcp_servers.clone(),
    }
}

struct IsolatedWorktreeCleanup {
    manager: WorkerWorktreeManager,
    repo_root: PathBuf,
    worktree_path: PathBuf,
    baseline_commit_oid: String,
}

async fn prepare_team_worktree(
    allow_workspace_write: bool,
    base_worktree_path: &str,
    workspace_id: WorkspaceId,
    collab_session_id: Uuid,
    team_id: Uuid,
    attempt_round: u32,
    promoted_oid_hint: Option<&str>,
) -> (String, Option<IsolatedWorktreeCleanup>) {
    if !allow_workspace_write {
        return (base_worktree_path.to_owned(), None);
    }
    let repo_root = PathBuf::from(base_worktree_path);
    if !repo_root.join(".git").exists() {
        return (base_worktree_path.to_owned(), None);
    }

    let baseline_oid = match promoted_oid_hint {
        Some(oid) if !oid.trim().is_empty() => oid.trim().to_owned(),
        _ => match capture_worktree_anchor_async(repo_root.clone()).await {
            Ok((commit_oid, _)) => commit_oid.as_str().to_owned(),
            Err(_) => return (base_worktree_path.to_owned(), None),
        },
    };
    let team_attempt_id = Uuid::new_v5(
        &collab_session_id,
        format!("worktree:{team_id}:{attempt_round}").as_bytes(),
    );

    let provisioned = tokio::task::spawn_blocking(move || {
        let manager = WorkerWorktreeManager::new(
            Path::new(DEFAULT_SSD_ORCHESTRATION_TARGET_DIR),
            Path::new(DEFAULT_SSD_TMPDIR),
        )
        .ok()?;
        let isolated = manager
            .provision_worker_worktree(
                &repo_root,
                workspace_id,
                collab_session_id,
                team_attempt_id,
                &baseline_oid,
            )
            .ok()?;
        let path_str = isolated.worktree_path().to_str()?.to_owned();
        Some((
            path_str,
            IsolatedWorktreeCleanup {
                manager,
                repo_root: isolated.repo_root().to_path_buf(),
                worktree_path: isolated.worktree_path().to_path_buf(),
                baseline_commit_oid: isolated.baseline_commit_oid().to_owned(),
            },
        ))
    })
    .await
    .ok()
    .flatten();

    match provisioned {
        Some((path_str, cleanup)) => (path_str, Some(cleanup)),
        None => (base_worktree_path.to_owned(), None),
    }
}

async fn cleanup_isolated_worktree(cleanup: Option<IsolatedWorktreeCleanup>) {
    let Some(cleanup) = cleanup else {
        return;
    };
    let _ = tokio::task::spawn_blocking(move || {
        let _ = cleanup
            .manager
            .remove_worker_worktree(&cleanup.repo_root, &cleanup.worktree_path);
    })
    .await;
}

fn is_within_workspace_sandbox(base_worktree_path: &str) -> bool {
    let path = Path::new(base_worktree_path);
    path.is_absolute()
        && !path
            .components()
            .any(|component| matches!(component, std::path::Component::ParentDir))
}

async fn load_child_run_outcome(
    state: &BackendState,
    workspace_id: WorkspaceId,
    dag_run_id: Uuid,
) -> Result<(DagRunState, Option<String>, Vec<DagRunEventRecord>), ApiError> {
    state
        .run_catalog(move |runtime| {
            let run = runtime
                .get_dag_run(workspace_id, dag_run_id)?
                .map_err(|err| RuntimeError::Io(std::io::Error::other(err.to_string())))?
                .ok_or_else(|| RuntimeError::Io(std::io::Error::other("child dag_run missing")))?;
            let mut events = Vec::new();
            let mut after_seq = 0_u64;
            for _ in 0..MAX_COLLAB_EVENT_PAGES {
                let page = runtime
                    .read_dag_run_events_since(ReadDagRunEventsQuery {
                        workspace_id,
                        dag_run_id,
                        after_seq: if after_seq == 0 {
                            None
                        } else {
                            Some(after_seq)
                        },
                        limit: MAX_DAG_RUN_EVENTS_PAGE_SIZE,
                    })?
                    .map_err(|err| RuntimeError::Io(std::io::Error::other(err.to_string())))?;
                let count = page.events().len();
                if let Some(last) = page.events().last() {
                    after_seq = last.seq();
                }
                events.extend_from_slice(page.events());
                if count < MAX_DAG_RUN_EVENTS_PAGE_SIZE {
                    break;
                }
            }
            let converged_oid = run
                .converged_commit_oid()
                .map(|oid| oid.as_str().to_owned());
            Ok((run.state(), converged_oid, events))
        })
        .await
}

fn abort_non_terminal_child_dag_run(
    catalog: &mut heterarchy_orchestration_operations::OperationsCatalog,
    workspace_id: WorkspaceId,
    dag_run_id: Uuid,
    observed_at_ms: i64,
) {
    let safe_ts = match catalog.get_dag_run(workspace_id, dag_run_id) {
        Ok(Some(run)) if matches!(run.state(), DagRunState::Active | DagRunState::Converging) => {
            observed_at_ms
                .max(run.created_at_ms())
                .max(run.updated_at_ms())
                .max(1)
        }
        Ok(Some(_) | None) => return,
        Err(err) => {
            warn!(%dag_run_id, ?err, "failed to inspect collab child DAG run before abort");
            observed_at_ms.max(1)
        }
    };
    if let Err(err) = catalog.abort_dag_run(workspace_id, dag_run_id, safe_ts) {
        warn!(%dag_run_id, ?err, "failed to abort non-terminal collab child DAG run");
    }
}

async fn abort_child_dag_run_via_state(
    state: &BackendState,
    workspace_id: WorkspaceId,
    dag_run_id: Uuid,
) {
    let observed_at_ms = current_timestamp_millis().unwrap_or(1);
    let _ = state
        .run_catalog(move |runtime| {
            let handle = runtime.operations_catalog();
            let mut guard = handle
                .lock()
                .map_err(|_| RuntimeError::Io(std::io::Error::other("catalog lock")))?;
            abort_non_terminal_child_dag_run(&mut guard, workspace_id, dag_run_id, observed_at_ms);
            Ok(())
        })
        .await;
}

async fn abort_child_dag_run_and_cancel_driver(
    state: &BackendState,
    workspace_id: WorkspaceId,
    dag_run_id: Uuid,
) {
    abort_child_dag_run_via_state(state, workspace_id, dag_run_id).await;
    state
        .dag_run_drivers
        .cancel_and_wait_driver(
            dag_run_id,
            &state.dag_run_dispatcher,
            std::time::Duration::from_secs(2),
        )
        .await;
}

async fn transition_session_via_state(
    state: &BackendState,
    organization_id: OrganizationId,
    collab_session_id: Uuid,
    next_state: OrganizationCollabState,
    peer_rejection_count: Option<u8>,
    human_review_reason: Option<String>,
    owner_inbox_item_id: Option<Uuid>,
) -> Result<(), ApiError> {
    let updated_at_ms = current_timestamp_millis()?;
    let cmd = TransitionOrganizationCollabSessionCommand {
        organization_id,
        collab_session_id,
        next_state,
        peer_rejection_count,
        human_review_reason,
        owner_inbox_item_id,
        updated_at_ms,
    };
    state
        .run_catalog(move |runtime| {
            let handle = runtime.operations_catalog();
            let mut guard = handle
                .lock()
                .map_err(|_| RuntimeError::Io(std::io::Error::other("catalog lock")))?;
            let _ = guard.transition_org_collab_session(&cmd);
            Ok(())
        })
        .await?;
    Ok(())
}

/// Resolve default coordinator `(provider, model_id, effect)` from the
/// Organization Orchestrator's profile execution preference or active model catalog.
pub(crate) fn resolve_default_coordinator_spec(
    runtime: &heterarchy_orchestration_runtime::OrchestrationRuntime,
    ledger: &OrganizationLedger,
) -> (String, String, String, String) {
    let orchestrator_profile_id = ledger.organization.orchestrator_profile_id();
    let display_name = runtime
        .agent_profile(orchestrator_profile_id.into_uuid())
        .ok()
        .flatten()
        .map(|profile| profile.display_name)
        .filter(|name| !name.trim().is_empty())
        .unwrap_or_else(|| DEFAULT_ORCHESTRATOR_DISPLAY_NAME.to_owned());

    if let Ok(prefs) = runtime.resolve_execution_preferences([orchestrator_profile_id])
        && let Some(pref) = prefs.get(&orchestrator_profile_id)
    {
        return (
            display_name,
            pref.cli_engine().as_str().to_owned(),
            pref.preferred_model().to_owned(),
            pref.preferred_reasoning().unwrap_or("high").to_owned(),
        );
    }

    let catalog = active_model_catalog();
    if let Some(spec) = default_benchmark_model_in(&catalog) {
        return (
            display_name,
            spec.provider.as_str().to_owned(),
            spec.id.clone(),
            spec.default_effect.clone(),
        );
    }

    (
        display_name,
        CliEngine::Agy.as_str().to_owned(),
        "gemini-4-hydrogen".to_owned(),
        "high".to_owned(),
    )
}

fn clamp_non_empty(raw: &str, fallback: &str, max_bytes: usize) -> String {
    let candidate = if raw.trim().is_empty() { fallback } else { raw };
    clamp_utf8_text(candidate.trim(), max_bytes)
}

fn optional_non_empty(raw: &str, max_bytes: usize) -> Option<String> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        None
    } else {
        Some(clamp_utf8_text(trimmed, max_bytes))
    }
}
