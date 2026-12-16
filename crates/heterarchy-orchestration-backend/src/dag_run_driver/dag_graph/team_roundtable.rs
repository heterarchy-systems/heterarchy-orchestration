//! Phase 1 Intra-Team Hybrid Round-Table driver (`Stage 2` bounded `@mention`
//! reactive loop), `Stage 3` Team Convergence Synthesis, and audience-separated
//! external packet extraction (`org-executive-report` + `org-peer-handoffs`).
//!
//! Domain-agnostic by contract: applies uniformly to software, research,
//! design, operations, and any other native Organization Team without
//! domain-specific assumptions.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;

use heterarchy_dag_engine::NodeCandidate;
use heterarchy_execution_substrate::QuiescenceTracker;
use heterarchy_orchestration_operations::organization::{
    DagRunTeamRef, OrganizationId, OrganizationTeamLeadershipState,
};
use heterarchy_orchestration_operations::{
    DagRunEventAuthorKind, DagRunEventRecord, DagRunMemberRecord, DagRunMemberState,
    DagRunRoleKind, MAX_DAG_RUN_EVENTS_PAGE_SIZE, ReadDagRunEventsQuery,
};
use heterarchy_orchestration_runtime::dag_run_autonomous::{
    CoordinatorSynthesisDisposition, MAX_EVENT_CHUNK_BYTES, clamp_utf8_text,
    classify_coordinator_synthesis_disposition, defuse_event_mentions,
    extract_mentioned_roster_names, neutralize_terminal_event_mentions, strip_leading_done_tag,
};
use heterarchy_orchestration_runtime::dag_run_dispatcher::TurnHandoffDispatchHint;
use serde::{Deserialize, Serialize};
use tokio::task::JoinSet;
use tracing::{debug, warn};
use uuid::Uuid;

use super::compute_node_output_digest;
use crate::dag_run_driver::context::{
    ApprovedVerifierInput, DagRunDriverContext, DriverMemberSlot, DriverTurnOutcome,
};

/// Default bounded intra-team `@mention` reactive rounds after Stage 1 drafts.
pub(crate) const DEFAULT_MAX_INTRA_TEAM_ROUNDS: u32 = 2;
/// Hard ceiling on intra-team `@mention` reactive rounds regardless of caller input.
pub(crate) const HARD_MAX_INTRA_TEAM_ROUNDS: u32 = 4;
/// Fenced JSON block tag carrying the executive/CEO audience report.
pub(crate) const ORG_EXECUTIVE_REPORT_FENCE: &str = "org-executive-report";
/// Fenced JSON block tag carrying downstream peer handoff or upstream rejection packets.
pub(crate) const ORG_PEER_HANDOFFS_FENCE: &str = "org-peer-handoffs";

const TEAM_ROUNDTABLE_BANNER_HEADER: &str = "[team-roundtable]";
const TEAM_CONVERGENCE_HEADER: &str = "[team-convergence]";
const MAX_ROUNDTABLE_EVENT_SCAN_PAGES: usize = 8;
const MAX_PEER_HANDOFF_PACKETS: usize = 16;
const MAX_ACCEPTANCE_CRITERIA_ITEMS: usize = 32;
const MAX_PACKET_SUMMARY_BYTES: usize = 512;
const MAX_PACKET_TEXT_BYTES: usize = 16_384;
const MAX_CRITERION_TEXT_BYTES: usize = 512;
const MAX_ROUNDTABLE_EMBEDDED_EVENT_BYTES: usize = 4_096;
const MAX_ROUNDTABLE_EMBEDDED_TOTAL_BYTES: usize = 12_288;

/// Direction/intent classification for an inter-team external packet.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub(crate) enum PeerPacketKind {
    PeerHandoff,
    PeerRejection,
}

impl PeerPacketKind {
    /// Canonical wire string (`PEER_HANDOFF` or `PEER_REJECTION`).
    #[must_use]
    pub(crate) const fn as_str(self) -> &'static str {
        match self {
            Self::PeerHandoff => "PEER_HANDOFF",
            Self::PeerRejection => "PEER_REJECTION",
        }
    }
}

const fn default_consensus_reached() -> bool {
    true
}

const fn default_peer_packet_kind() -> PeerPacketKind {
    PeerPacketKind::PeerHandoff
}

/// Audience-separated executive report intended for the Organization CEO/Orchestrator.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ParsedExecutiveReportPacket {
    pub(crate) summary: String,
    #[serde(default)]
    pub(crate) body_markdown: String,
    #[serde(default)]
    pub(crate) decision_request: Option<String>,
    #[serde(default)]
    pub(crate) risk_and_status: String,
    #[serde(default = "default_consensus_reached")]
    pub(crate) consensus_reached: bool,
}

/// Audience-separated working packet intended for a downstream or upstream peer team.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub(crate) struct ParsedPeerHandoffPacket {
    #[serde(default = "default_peer_packet_kind")]
    pub(crate) packet_kind: PeerPacketKind,
    #[serde(default)]
    pub(crate) to_team_id: Option<String>,
    #[serde(default)]
    pub(crate) to_team_name: String,
    pub(crate) summary: String,
    #[serde(default)]
    pub(crate) working_spec_markdown: String,
    #[serde(default)]
    pub(crate) acceptance_criteria: Vec<String>,
    #[serde(default)]
    pub(crate) worktree_snapshot_oid: Option<String>,
}

/// Separated official external packets produced by a team's Stage 3 convergence synthesis.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct ParsedTeamExternalPackets {
    pub(crate) executive_report: ParsedExecutiveReportPacket,
    pub(crate) peer_handoffs: Vec<ParsedPeerHandoffPacket>,
    /// `true` when `executive_report` came from a valid fenced `org-executive-report` block.
    pub(crate) used_structured_executive_fence: bool,
    /// `true` when `peer_handoffs` came from a valid fenced `org-peer-handoffs` block.
    pub(crate) used_structured_peer_fence: bool,
}

/// Resolved Team governance context for a team-bound `DagRun`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct TeamRoundTableContext {
    pub(crate) team_ref: DagRunTeamRef,
    pub(crate) team_name: String,
    pub(crate) is_active_team_leader: bool,
}

/// Bounded round/turn policy for Stage 2 intra-team `@mention` reactivity.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct IntraTeamRoundTablePolicy {
    /// Requested reactive round cap (clamped to `0..=HARD_MAX_INTRA_TEAM_ROUNDS`).
    pub(crate) max_rounds: u32,
    /// Minimum turns kept in reserve for verification and Stage 3 synthesis.
    pub(crate) reserved_post_turns: usize,
}

impl Default for IntraTeamRoundTablePolicy {
    fn default() -> Self {
        Self {
            max_rounds: DEFAULT_MAX_INTRA_TEAM_ROUNDS,
            reserved_post_turns: 2,
        }
    }
}

impl IntraTeamRoundTablePolicy {
    #[must_use]
    pub(crate) const fn effective_max_rounds(self) -> u32 {
        if self.max_rounds > HARD_MAX_INTRA_TEAM_ROUNDS {
            HARD_MAX_INTRA_TEAM_ROUNDS
        } else {
            self.max_rounds
        }
    }
}

/// Pure watermark projection for one active team member.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct RoundTableMemberCursor {
    pub(crate) member_id: Uuid,
    pub(crate) roster_name: String,
    pub(crate) role: DagRunRoleKind,
    pub(crate) member_state: DagRunMemberState,
    pub(crate) committed_seen_seq: u64,
    pub(crate) inflight_target_seq: u64,
    pub(crate) queued_wake_seq: u64,
}

impl From<&DagRunMemberRecord> for RoundTableMemberCursor {
    fn from(member: &DagRunMemberRecord) -> Self {
        Self {
            member_id: member.member_id(),
            roster_name: member.roster_name().to_owned(),
            role: member.role_kind(),
            member_state: member.member_state(),
            committed_seen_seq: member.committed_seen_seq(),
            inflight_target_seq: member.inflight_target_seq(),
            queued_wake_seq: member.queued_wake_seq(),
        }
    }
}

/// Pure board event projection inspected by the Stage 2 `@mention` planner.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) struct RoundTableBoardEvent<'a> {
    pub(crate) seq: u64,
    pub(crate) author_kind: DagRunEventAuthorKind,
    pub(crate) author_member_id: Option<Uuid>,
    pub(crate) author_name: &'a str,
    pub(crate) body: &'a str,
}

impl<'a> From<&'a DagRunEventRecord> for RoundTableBoardEvent<'a> {
    fn from(event: &'a DagRunEventRecord) -> Self {
        Self {
            seq: event.seq(),
            author_kind: event.author_kind(),
            author_member_id: event.author_member_id(),
            author_name: event.author_name(),
            body: event.body(),
        }
    }
}

/// One teammate scheduled to wake during a Stage 2 intra-team round.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct PlannedRoundTableWakeup {
    pub(crate) member_id: Uuid,
    pub(crate) roster_name: String,
    pub(crate) trigger_event_seqs: Vec<u64>,
    pub(crate) mentioned_by: Vec<String>,
    pub(crate) target_seq: u64,
    pub(crate) already_wake_queued: bool,
}

/// Terminal stop reason for the Stage 2 intra-team `@mention` loop.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RoundTableStopReason {
    NoPendingPeerMentions,
    RoundCapReached { rounds_executed: u32 },
    TurnBudgetReserved { remaining_turns: usize },
    SinglePeerRoster,
}

/// Deterministic decision returned by [`plan_next_intra_team_round`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum NextRoundTablePlan {
    WakePeers {
        round_ordinal: u32,
        wakeups: Vec<PlannedRoundTableWakeup>,
    },
    Stop(RoundTableStopReason),
}

/// Result of driving Stage 2 intra-team reactive rounds on a wave.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum RoundTableLoopOutcome {
    Completed {
        rounds_executed: u32,
        stop_reason: RoundTableStopReason,
    },
    Cancelled,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawExecutiveReportPacket {
    #[serde(default)]
    summary: String,
    #[serde(default)]
    body_markdown: String,
    #[serde(default)]
    decision_request: Option<String>,
    #[serde(default)]
    risk_and_status: String,
    #[serde(default = "default_consensus_reached")]
    consensus_reached: bool,
}

#[derive(Debug, Deserialize)]
#[serde(rename_all = "camelCase")]
struct RawPeerHandoffPacket {
    #[serde(default = "default_peer_packet_kind")]
    packet_kind: PeerPacketKind,
    #[serde(default)]
    to_team_id: Option<String>,
    #[serde(default)]
    to_team_name: String,
    #[serde(default)]
    summary: String,
    #[serde(default)]
    working_spec_markdown: String,
    #[serde(default)]
    acceptance_criteria: Vec<String>,
    #[serde(default)]
    worktree_snapshot_oid: Option<String>,
}

/// Extract separated `org-executive-report` and `org-peer-handoffs` packets from
/// a team convergence text payload, falling back deterministically without
/// panicking when the LLM omits or malforms structured JSON fences.
#[must_use]
pub(crate) fn extract_team_external_packets_with_fallback(
    text: &str,
    team_name: &str,
) -> ParsedTeamExternalPackets {
    let cleaned_team = normalize_team_label(team_name);
    let executive_blocks = extract_fenced_blocks(text, ORG_EXECUTIVE_REPORT_FENCE);
    let peer_blocks = extract_fenced_blocks(text, ORG_PEER_HANDOFFS_FENCE);

    let structured_executive = executive_blocks
        .iter()
        .rev()
        .find_map(|raw| parse_executive_report_json(raw, &cleaned_team));

    let structured_peers = peer_blocks
        .iter()
        .rev()
        .find_map(|raw| parse_peer_handoffs_json(raw));

    let (executive_report, used_structured_executive_fence) = match structured_executive {
        Some(packet) => (packet, true),
        None => (fallback_executive_report(text, &cleaned_team), false),
    };
    let (peer_handoffs, used_structured_peer_fence) = match structured_peers {
        Some(packets) => (packets, true),
        None => (Vec::new(), false),
    };

    ParsedTeamExternalPackets {
        executive_report,
        peer_handoffs,
        used_structured_executive_fence,
        used_structured_peer_fence,
    }
}

/// Extract separated team external packets from durable `ops_dag_run_events`,
/// ignoring `SYSTEM` prompt events so schema instructions are never mistaken
/// for emitted team outputs.
#[must_use]
pub(crate) fn extract_team_external_packets_from_events_with_fallback(
    events: &[DagRunEventRecord],
    team_name: &str,
) -> ParsedTeamExternalPackets {
    let views: Vec<RoundTableBoardEvent<'_>> =
        events.iter().map(RoundTableBoardEvent::from).collect();
    extract_team_external_packets_from_board_events_with_fallback(&views, team_name)
}

#[must_use]
pub(crate) fn extract_team_external_packets_from_board_events_with_fallback(
    events: &[RoundTableBoardEvent<'_>],
    team_name: &str,
) -> ParsedTeamExternalPackets {
    let member_events: Vec<&RoundTableBoardEvent<'_>> = events
        .iter()
        .filter(|event| event.author_kind == DagRunEventAuthorKind::Member)
        .collect();
    if member_events.is_empty() {
        return extract_team_external_packets_with_fallback("", team_name);
    }

    let coordinator_tail = collect_latest_contiguous_author_text(&member_events, true);
    let mut best = coordinator_tail
        .as_deref()
        .map(|text| extract_team_external_packets_with_fallback(text, team_name));

    if best.as_ref().is_some_and(|parsed| {
        parsed.used_structured_executive_fence && parsed.used_structured_peer_fence
    }) && let Some(parsed) = best
    {
        return parsed;
    }

    // Search older coordinator member events first, then any member event, to recover
    // fences split across multiple posts without ever trusting SYSTEM prompts.
    for prefer_coordinator in [true, false] {
        for event in member_events.iter().rev() {
            let is_coord = event.author_name.eq_ignore_ascii_case("coordinator");
            if prefer_coordinator != is_coord {
                continue;
            }
            let candidate = extract_team_external_packets_with_fallback(event.body, team_name);
            match best.as_mut() {
                None => {
                    if candidate.used_structured_executive_fence
                        || candidate.used_structured_peer_fence
                    {
                        best = Some(candidate);
                    }
                }
                Some(current) => {
                    if !current.used_structured_executive_fence
                        && candidate.used_structured_executive_fence
                    {
                        current.executive_report = candidate.executive_report;
                        current.used_structured_executive_fence = true;
                    }
                    if !current.used_structured_peer_fence && candidate.used_structured_peer_fence {
                        current.peer_handoffs = candidate.peer_handoffs;
                        current.used_structured_peer_fence = true;
                    }
                }
            }
            if best.as_ref().is_some_and(|parsed| {
                parsed.used_structured_executive_fence && parsed.used_structured_peer_fence
            }) && let Some(parsed) = best
            {
                return parsed;
            }
        }
    }

    if let Some(parsed) = best {
        return parsed;
    }

    let fallback_text =
        collect_latest_contiguous_author_text(&member_events, false).unwrap_or_default();
    extract_team_external_packets_with_fallback(&fallback_text, team_name)
}

/// Pure, deterministic Stage 2 round-table scheduler.
///
/// Inspects unread member-authored board events (`event.seq > committed_seen_seq.max(inflight_target_seq)`)
/// for `@<roster_name>` peer mentions targeting active teammate contributors, strictly honoring
/// `policy.effective_max_rounds()` (`<= HARD_MAX_INTRA_TEAM_ROUNDS`) and `max_total_turns` headroom.
#[must_use]
pub(crate) fn plan_next_intra_team_round(
    completed_rounds: u32,
    policy: IntraTeamRoundTablePolicy,
    total_turns_used: usize,
    max_total_turns: usize,
    members: &[RoundTableMemberCursor],
    events: &[RoundTableBoardEvent<'_>],
    excluded_member_ids: &BTreeSet<Uuid>,
) -> NextRoundTablePlan {
    let eligible_peers: Vec<&RoundTableMemberCursor> = members
        .iter()
        .filter(|member| {
            is_roundtable_peer_role(member.role)
                && matches!(
                    member.member_state,
                    DagRunMemberState::Waiting | DagRunMemberState::WakeQueued
                )
                && !excluded_member_ids.contains(&member.member_id)
        })
        .collect();

    if eligible_peers.len() < 2 {
        return NextRoundTablePlan::Stop(RoundTableStopReason::SinglePeerRoster);
    }

    let peer_roster_names: BTreeSet<String> = eligible_peers
        .iter()
        .map(|member| member.roster_name.clone())
        .collect();
    let active_team_author_ids: BTreeSet<Uuid> = members
        .iter()
        .filter(|member| {
            member.member_state != DagRunMemberState::Killed
                && !matches!(
                    member.role,
                    DagRunRoleKind::Verifier | DagRunRoleKind::Monitor
                )
        })
        .map(|member| member.member_id)
        .collect();

    let latest_event_seq = events.iter().map(|ev| ev.seq).max().unwrap_or(0);
    let mut wakeups = collect_peer_mention_wakeups(
        &eligible_peers,
        &peer_roster_names,
        &active_team_author_ids,
        events,
        latest_event_seq,
    );

    if wakeups.is_empty() {
        return NextRoundTablePlan::Stop(RoundTableStopReason::NoPendingPeerMentions);
    }

    let effective_max = policy.effective_max_rounds();
    if completed_rounds >= effective_max {
        return NextRoundTablePlan::Stop(RoundTableStopReason::RoundCapReached {
            rounds_executed: completed_rounds,
        });
    }

    let remaining_turns = max_total_turns.saturating_sub(total_turns_used);
    let available_for_round = remaining_turns.saturating_sub(policy.reserved_post_turns);
    if available_for_round == 0 {
        return NextRoundTablePlan::Stop(RoundTableStopReason::TurnBudgetReserved {
            remaining_turns,
        });
    }

    wakeups.sort_by(|left, right| {
        let left_first = left.trigger_event_seqs.first().copied().unwrap_or(u64::MAX);
        let right_first = right
            .trigger_event_seqs
            .first()
            .copied()
            .unwrap_or(u64::MAX);
        left_first
            .cmp(&right_first)
            .then_with(|| left.roster_name.cmp(&right.roster_name))
    });
    if wakeups.len() > available_for_round {
        wakeups.truncate(available_for_round);
    }

    NextRoundTablePlan::WakePeers {
        round_ordinal: completed_rounds.saturating_add(1),
        wakeups,
    }
}

fn collect_peer_mention_wakeups(
    eligible_peers: &[&RoundTableMemberCursor],
    peer_roster_names: &BTreeSet<String>,
    active_team_author_ids: &BTreeSet<Uuid>,
    events: &[RoundTableBoardEvent<'_>],
    latest_event_seq: u64,
) -> Vec<PlannedRoundTableWakeup> {
    let mut wakeups = Vec::new();
    for peer in eligible_peers {
        let watermark = peer.committed_seen_seq.max(peer.inflight_target_seq);
        let mut trigger_seqs = Vec::new();
        let mut mentioned_by = Vec::new();
        let mut seen_authors = BTreeSet::new();

        for event in events {
            if event.seq <= watermark || event.author_kind != DagRunEventAuthorKind::Member {
                continue;
            }
            let Some(author_id) = event.author_member_id else {
                continue;
            };
            if author_id == peer.member_id || !active_team_author_ids.contains(&author_id) {
                continue;
            }
            let mentioned =
                extract_mentioned_roster_names(event.body, peer_roster_names, event.author_name);
            if mentioned
                .iter()
                .any(|name| name.eq_ignore_ascii_case(&peer.roster_name))
            {
                trigger_seqs.push(event.seq);
                if seen_authors.insert(event.author_name.to_owned()) {
                    mentioned_by.push(event.author_name.to_owned());
                }
            }
        }

        if !trigger_seqs.is_empty() {
            let max_trigger = trigger_seqs
                .iter()
                .copied()
                .max()
                .unwrap_or(latest_event_seq);
            wakeups.push(PlannedRoundTableWakeup {
                member_id: peer.member_id,
                roster_name: peer.roster_name.clone(),
                trigger_event_seqs: trigger_seqs,
                mentioned_by,
                target_seq: latest_event_seq.max(max_trigger),
                already_wake_queued: peer.member_state == DagRunMemberState::WakeQueued
                    && peer.queued_wake_seq >= max_trigger,
            });
        }
    }
    wakeups
}

/// Resolve whether `ctx.dag_run_id` is bound to a native Organization Team or
/// legacy Workspace Team, along with its display name and `MERIT_SELECTED`
/// leadership state (`ACTIVE` Team Leader vs `LEADERLESS` Team-Orchestrator).
pub(crate) async fn resolve_team_roundtable_context(
    ctx: &DagRunDriverContext,
) -> Option<TeamRoundTableContext> {
    let ws = ctx.workspace_id;
    let run_id = ctx.dag_run_id;
    let principal = ctx.principal;
    ctx.state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            let Some(team_ref) = runtime.get_dag_run_team_ref(ws, run_id)? else {
                return Ok(None);
            };
            if let Some(org_uuid) = team_ref.organization_id
                && let Ok(org_id) = OrganizationId::from_uuid(org_uuid)
                && let Ok(ledger) = runtime.organization_ledger(org_id)?
                && let Some(team_view) = ledger
                    .teams
                    .iter()
                    .find(|view| view.team().team_id() == team_ref.team_id)
            {
                let is_active_leader =
                    team_view.leadership().state() == OrganizationTeamLeadershipState::Active;
                return Ok(Some(TeamRoundTableContext {
                    team_ref,
                    team_name: team_view.team().name().to_owned(),
                    is_active_team_leader: is_active_leader,
                }));
            }
            let team_name =
                match runtime.resolve_team_dag_run_staffing_snapshot(ws, team_ref.team_id)? {
                    heterarchy_orchestration_runtime::TeamDagRunStaffingSnapshot::Ready(
                        staffing,
                    ) => staffing.team_name,
                    _ => "Organization Team".to_owned(),
                };
            Ok(Some(TeamRoundTableContext {
                team_ref,
                team_name,
                is_active_team_leader: true,
            }))
        })
        .await
        .ok()
        .flatten()
}

/// Stage 2 bounded intra-team `@mention` reactive round-table driver.
///
/// Inspects unread teammate `@mention`s from durable `ops_dag_run_events`, wakes
/// mentioned teammates concurrently in write-disjoint batches (respecting
/// `QuiescenceTracker`, cancellation, `run.max_total_turns`, and
/// `policy.effective_max_rounds()`), advances each woken member's
/// `committed_seen_seq` / `inflight_target_seq` via turn dispatch, and merges
/// refined outputs back into `wave_accepted_candidates` and `author_outputs`
/// before independent verification runs.
#[allow(clippy::too_many_arguments)]
pub(crate) async fn run_intra_team_roundtable_loop(
    ctx: &DagRunDriverContext,
    quiescence: &QuiescenceTracker,
    members_by_id: &BTreeMap<Uuid, DriverMemberSlot>,
    wave_accepted_candidates: &mut BTreeMap<Uuid, NodeCandidate>,
    author_outputs: &mut BTreeMap<Uuid, String>,
    rounds_used: &mut u32,
    policy: IntraTeamRoundTablePolicy,
) -> RoundTableLoopOutcome {
    let mut failed_member_ids = BTreeSet::new();
    let effective_max = policy.effective_max_rounds();

    loop {
        if ctx.is_cancelled() {
            return RoundTableLoopOutcome::Cancelled;
        }
        let Some((total_turns_used, max_total_turns, cursors, events)) =
            load_roundtable_snapshot_and_events(ctx).await
        else {
            return RoundTableLoopOutcome::Completed {
                rounds_executed: *rounds_used,
                stop_reason: RoundTableStopReason::NoPendingPeerMentions,
            };
        };
        let event_views: Vec<RoundTableBoardEvent<'_>> =
            events.iter().map(RoundTableBoardEvent::from).collect();
        let effective_turn_cap = max_total_turns.min(ctx.max_total_turns);

        match plan_next_intra_team_round(
            *rounds_used,
            policy,
            total_turns_used,
            effective_turn_cap,
            &cursors,
            &event_views,
            &failed_member_ids,
        ) {
            NextRoundTablePlan::Stop(stop_reason) => {
                return RoundTableLoopOutcome::Completed {
                    rounds_executed: *rounds_used,
                    stop_reason,
                };
            }
            NextRoundTablePlan::WakePeers {
                round_ordinal,
                wakeups,
            } => {
                let is_final_round = round_ordinal >= effective_max;
                let mut wake_slots = Vec::with_capacity(wakeups.len());
                for wakeup in &wakeups {
                    let Some(slot) = members_by_id.get(&wakeup.member_id).cloned() else {
                        failed_member_ids.insert(wakeup.member_id);
                        continue;
                    };
                    wake_slots.push((wakeup, slot));
                }
                if wake_slots.is_empty() {
                    return RoundTableLoopOutcome::Completed {
                        rounds_executed: *rounds_used,
                        stop_reason: RoundTableStopReason::NoPendingPeerMentions,
                    };
                }

                // Post one compact SYSTEM round-table prompt mentioning the woken teammates so
                // every target is guaranteed WakeQueued (even on mixed-case @mentions) and sees
                // the explicit round bound without inflating peer-authored events.
                let prompt_mentions = wake_slots
                    .iter()
                    .map(|(w, _)| format!("@{}", w.roster_name))
                    .collect::<Vec<_>>()
                    .join(" ");
                let prompt_body = build_roundtable_round_prompt(
                    round_ordinal,
                    effective_max,
                    is_final_round,
                    &wakeups,
                    &cursors,
                    &event_views,
                );
                let _ = ctx
                    .post_event_chunks(None, &prompt_mentions, &prompt_body, "\n", None)
                    .await;
                if ctx.is_cancelled() {
                    return RoundTableLoopOutcome::Cancelled;
                }

                let batches = partition_write_disjoint_slots(
                    wake_slots.into_iter().map(|(_, slot)| slot).collect(),
                );
                let Some(any_completed) = dispatch_roundtable_peer_batches(
                    ctx,
                    quiescence,
                    batches,
                    round_ordinal,
                    wave_accepted_candidates,
                    author_outputs,
                    &mut failed_member_ids,
                )
                .await
                else {
                    return RoundTableLoopOutcome::Cancelled;
                };

                *rounds_used = round_ordinal;
                if !any_completed {
                    return RoundTableLoopOutcome::Completed {
                        rounds_executed: *rounds_used,
                        stop_reason: RoundTableStopReason::NoPendingPeerMentions,
                    };
                }
            }
        }
    }
}

/// Dispatch write-disjoint Stage 2 peer batches under `QuiescenceTracker`, returning
/// `None` if cancelled or `Some(any_completed)` otherwise.
async fn dispatch_roundtable_peer_batches(
    ctx: &DagRunDriverContext,
    quiescence: &QuiescenceTracker,
    batches: Vec<Vec<DriverMemberSlot>>,
    round_ordinal: u32,
    wave_accepted_candidates: &mut BTreeMap<Uuid, NodeCandidate>,
    author_outputs: &mut BTreeMap<Uuid, String>,
    failed_member_ids: &mut BTreeSet<Uuid>,
) -> Option<bool> {
    let mut any_completed = false;
    for batch in batches {
        if ctx.is_cancelled() {
            return None;
        }
        let mut join_set = JoinSet::new();
        for slot in batch {
            let ctx = ctx.clone();
            let quiescence = quiescence.clone();
            let next_attempt = wave_accepted_candidates
                .get(&slot.member_id)
                .map_or(1, |c| c.attempt_ordinal.saturating_add(1));
            join_set.spawn(async move {
                let _guard = quiescence.track_in_flight_turn();
                ctx.set_next_turn_handoff_hint(
                    slot.member_id,
                    TurnHandoffDispatchHint {
                        round_ordinal: round_ordinal.saturating_add(1),
                        attempt_ordinal: next_attempt,
                        write_files: slot.write_files.clone(),
                        rejection_feedback: Vec::new(),
                    },
                );
                let turn = ctx.dispatch_member_turn(&slot).await;
                if turn.outcome == DriverTurnOutcome::Done
                    && !ctx.is_cancelled()
                    && !turn.clean_output.trim().is_empty()
                {
                    let _ = ctx
                        .post_event_chunks(Some(slot.member_id), "", &turn.clean_output, "\n", None)
                        .await;
                }
                (slot, next_attempt, turn)
            });
        }
        while let Some(joined) = join_set.join_next().await {
            let Ok((slot, next_attempt, turn)) = joined else {
                continue;
            };
            if turn.outcome == DriverTurnOutcome::Cancelled || ctx.is_cancelled() {
                return None;
            }
            if turn.outcome != DriverTurnOutcome::Done {
                failed_member_ids.insert(slot.member_id);
                warn!(
                    dag_run_id = %ctx.dag_run_id,
                    roster_name = %slot.roster_name,
                    outcome = ?turn.outcome,
                    round_ordinal,
                    "intra-team round-table peer turn did not complete cleanly"
                );
                continue;
            }
            any_completed = true;
            let digest =
                compute_node_output_digest(slot.member_id, next_attempt, &turn.clean_output);
            author_outputs.insert(slot.member_id, turn.clean_output);
            wave_accepted_candidates.insert(
                slot.member_id,
                NodeCandidate {
                    node_id: slot.member_id,
                    attempt_ordinal: next_attempt,
                    candidate_tree_blake3: digest,
                    written_paths: slot.write_files,
                },
            );
        }
    }
    Some(any_completed)
}

/// Stage 3 Team Convergence Synthesis on `@coordinator` before final settlement.
///
/// Runs ONLY on team-bound runs (native Organization Team or legacy Workspace Team),
/// preserves `MERIT_SELECTED` governance (`ACTIVE` Team Leader vs `LEADERLESS`
/// Team-Orchestrator), is idempotent across retries/resumes, respects
/// `QuiescenceTracker`, cancellation, and `max_total_turns`, and instructs
/// `@coordinator` to emit separated `org-executive-report` and `org-peer-handoffs`
/// fenced JSON blocks.
///
/// Returns `false` only when the run was cancelled so the caller aborts cleanly.
pub(crate) async fn run_stage3_team_convergence_synthesis_if_needed(
    ctx: &DagRunDriverContext,
    quiescence: &QuiescenceTracker,
    has_authors: bool,
    approved_verifiers: &[ApprovedVerifierInput],
) -> bool {
    if ctx.is_cancelled() {
        return false;
    }
    let Some(team_ctx) = resolve_team_roundtable_context(ctx).await else {
        return true;
    };
    let Some(prep) = load_stage3_synthesis_prep(ctx).await else {
        return true;
    };
    if prep.total_turns_used >= prep.max_total_turns.min(ctx.max_total_turns) {
        return true;
    }
    if prep.already_synthesized_after_latest_peer {
        return true;
    }
    if !has_authors && prep.coordinator_already_emitted_executive_fence {
        return true;
    }

    let synthesis_prompt = build_stage3_convergence_prompt(&team_ctx, approved_verifiers);
    let coord_header = format!("@{}", prep.coordinator_slot.roster_name);
    let _ = ctx
        .post_event_chunks(None, &coord_header, &synthesis_prompt, "\n", None)
        .await;
    if ctx.is_cancelled() {
        return false;
    }

    let turn = {
        let _guard = quiescence.track_in_flight_turn();
        ctx.dispatch_member_turn(&prep.coordinator_slot).await
    };
    if ctx.is_cancelled() || turn.outcome == DriverTurnOutcome::Cancelled {
        return false;
    }
    if turn.outcome != DriverTurnOutcome::Done {
        warn!(
            dag_run_id = %ctx.dag_run_id,
            team_name = %team_ctx.team_name,
            outcome = ?turn.outcome,
            "stage 3 team convergence synthesis turn failed; proceeding with verified settlement"
        );
        return true;
    }

    let trimmed = turn.clean_output.trim();
    if !trimmed.is_empty() {
        let stripped = strip_leading_done_tag(trimmed);
        let safe_body = neutralize_mentions_outside_fences(&stripped, &prep.all_roster_names);
        let parsed = extract_team_external_packets_with_fallback(&safe_body, &team_ctx.team_name);
        let peer_kinds: Vec<&'static str> = parsed
            .peer_handoffs
            .iter()
            .map(|packet| packet.packet_kind.as_str())
            .collect();
        debug!(
            dag_run_id = %ctx.dag_run_id,
            team_name = %team_ctx.team_name,
            active_team_leader = team_ctx.is_active_team_leader,
            structured_executive = parsed.used_structured_executive_fence,
            structured_peers = parsed.used_structured_peer_fence,
            consensus_reached = parsed.executive_report.consensus_reached,
            peer_packet_kinds = ?peer_kinds,
            "stage 3 team convergence synthesis packets parsed"
        );
        let _ = ctx
            .post_event_chunks(
                Some(prep.coordinator_slot.member_id),
                "[done]",
                &safe_body,
                "\n",
                None,
            )
            .await;
    }
    !ctx.is_cancelled()
}

/// Post a team-bound Wave 0 Coordinator kickoff message onto the board while
/// neutralizing verifier handles so independent verifiers do not wake before
/// Stage 1 drafts and Stage 2 round-table rounds finish.
pub(crate) async fn post_team_coordinator_kickoff_if_needed(
    ctx: &DagRunDriverContext,
    coordinator: &DriverMemberSlot,
    clean_output: &str,
    verifier_roster_names: &BTreeSet<String>,
) {
    let trimmed = clean_output.trim();
    if trimmed.is_empty() || ctx.is_cancelled() {
        return;
    }
    let safe_body = neutralize_mentions_outside_fences(trimmed, verifier_roster_names);
    let _ = ctx
        .post_event_chunks(Some(coordinator.member_id), "", &safe_body, "\n", None)
        .await;
}

struct Stage3SynthesisPrep {
    coordinator_slot: DriverMemberSlot,
    all_roster_names: BTreeSet<String>,
    total_turns_used: usize,
    max_total_turns: usize,
    already_synthesized_after_latest_peer: bool,
    coordinator_already_emitted_executive_fence: bool,
}

async fn load_stage3_synthesis_prep(ctx: &DagRunDriverContext) -> Option<Stage3SynthesisPrep> {
    let ws = ctx.workspace_id;
    let run_id = ctx.dag_run_id;
    let principal = ctx.principal;
    ctx.state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            let Some(snapshot) = runtime.get_dag_run_snapshot(ws, run_id)?.ok().flatten() else {
                return Ok(None);
            };
            let run = snapshot.run();
            let Some(coord_member) = snapshot.members().iter().find(|member| {
                member.role_kind() == DagRunRoleKind::Coordinator
                    && member.member_state() != DagRunMemberState::Killed
            }) else {
                return Ok(None);
            };
            let prefs =
                runtime.resolve_execution_preferences([coord_member.identity().profile_id()])?;
            let Some(pref) = prefs.get(&coord_member.identity().profile_id()) else {
                return Ok(None);
            };
            let recent_events = runtime
                .read_recent_dag_run_events(ws, run_id, 64)?
                .unwrap_or_default();
            let latest_non_coord_seq = recent_events
                .iter()
                .filter(|ev| {
                    ev.author_kind() == DagRunEventAuthorKind::Member
                        && ev.author_member_id() != Some(coord_member.member_id())
                })
                .map(DagRunEventRecord::seq)
                .max()
                .unwrap_or(0);
            let latest_coord_synthesis_seq = recent_events
                .iter()
                .filter(|ev| {
                    ev.author_kind() == DagRunEventAuthorKind::Member
                        && ev.author_member_id() == Some(coord_member.member_id())
                        && (ev.body().trim_start().starts_with("[done]")
                            || !extract_fenced_blocks(ev.body(), ORG_EXECUTIVE_REPORT_FENCE)
                                .is_empty())
                })
                .map(DagRunEventRecord::seq)
                .max()
                .unwrap_or(0);
            let coordinator_already_emitted_executive_fence = recent_events.iter().any(|ev| {
                ev.author_kind() == DagRunEventAuthorKind::Member
                    && ev.author_member_id() == Some(coord_member.member_id())
                    && !extract_fenced_blocks(ev.body(), ORG_EXECUTIVE_REPORT_FENCE).is_empty()
            });
            let all_roster_names = snapshot
                .members()
                .iter()
                .map(|member| member.roster_name().to_owned())
                .collect();
            let coordinator_slot = DriverMemberSlot {
                member_id: coord_member.member_id(),
                roster_name: coord_member.roster_name().to_owned(),
                role: DagRunRoleKind::Coordinator,
                profile_id: coord_member.identity().profile_id(),
                provider: pref.cli_engine(),
                model_id: pref.preferred_model().to_owned(),
                effect: pref
                    .preferred_reasoning()
                    .map_or_else(|| "high".to_owned(), str::to_owned),
                objective: "Synthesize team convergence into separated external packets."
                    .to_owned(),
                allow_subagents: false,
                write_files: Vec::new(),
            };
            let total_turns_used = usize::try_from(run.total_turns_used()).unwrap_or(usize::MAX);
            let max_total_turns = usize::try_from(run.max_total_turns()).unwrap_or(usize::MAX);
            Ok(Some(Stage3SynthesisPrep {
                coordinator_slot,
                all_roster_names,
                total_turns_used,
                max_total_turns,
                already_synthesized_after_latest_peer: latest_coord_synthesis_seq > 0
                    && latest_coord_synthesis_seq >= latest_non_coord_seq,
                coordinator_already_emitted_executive_fence,
            }))
        })
        .await
        .ok()
        .flatten()
}

async fn load_roundtable_snapshot_and_events(
    ctx: &DagRunDriverContext,
) -> Option<(
    usize,
    usize,
    Vec<RoundTableMemberCursor>,
    Vec<DagRunEventRecord>,
)> {
    let ws = ctx.workspace_id;
    let run_id = ctx.dag_run_id;
    let principal = ctx.principal;
    ctx.state
        .run_catalog(move |runtime| {
            runtime.require_operator(principal)?;
            let Some(snapshot) = runtime.get_dag_run_snapshot(ws, run_id)?.ok().flatten() else {
                return Ok(None);
            };
            let run = snapshot.run();
            let cursors: Vec<RoundTableMemberCursor> = snapshot
                .members()
                .iter()
                .map(RoundTableMemberCursor::from)
                .collect();
            let min_seen_seq = cursors
                .iter()
                .filter(|cursor| {
                    is_roundtable_peer_role(cursor.role)
                        && matches!(
                            cursor.member_state,
                            DagRunMemberState::Waiting | DagRunMemberState::WakeQueued
                        )
                })
                .map(|cursor| cursor.committed_seen_seq)
                .min()
                .unwrap_or(0);

            let mut events = Vec::new();
            let mut after_seq = (min_seen_seq > 0).then_some(min_seen_seq);
            for _ in 0..MAX_ROUNDTABLE_EVENT_SCAN_PAGES {
                let Ok(page) = runtime.read_dag_run_events_since(ReadDagRunEventsQuery {
                    workspace_id: ws,
                    dag_run_id: run_id,
                    after_seq,
                    limit: MAX_DAG_RUN_EVENTS_PAGE_SIZE,
                })?
                else {
                    break;
                };
                events.extend(page.events().iter().cloned());
                if !page.has_more() {
                    break;
                }
                after_seq = page.next_after_seq();
                if after_seq.is_none() {
                    break;
                }
            }
            let total_turns_used = usize::try_from(run.total_turns_used()).unwrap_or(usize::MAX);
            let max_total_turns = usize::try_from(run.max_total_turns()).unwrap_or(usize::MAX);
            Ok(Some((total_turns_used, max_total_turns, cursors, events)))
        })
        .await
        .ok()
        .flatten()
}

const fn is_roundtable_peer_role(role: DagRunRoleKind) -> bool {
    matches!(
        role,
        DagRunRoleKind::Worker
            | DagRunRoleKind::Helper
            | DagRunRoleKind::Researcher
            | DagRunRoleKind::Reviewer
            | DagRunRoleKind::Synthesizer
    )
}

fn strip_leading_relay_header<'a>(body: &'a str, relay_roster_names: &BTreeSet<String>) -> &'a str {
    let trimmed = body.trim_start();
    if relay_roster_names.is_empty() {
        return trimmed;
    }
    let Some((first_line, rest)) = trimmed.split_once('\n') else {
        return trimmed;
    };
    if rest.trim().is_empty() {
        return trimmed;
    }
    let mut tokens = first_line.split_whitespace().peekable();
    if tokens.peek().is_none() {
        return trimmed;
    }
    let all_relay_mentions = tokens.all(|token| {
        let Some(raw) = token.strip_prefix('@') else {
            return false;
        };
        let clean = raw
            .trim_end_matches(|ch: char| !(ch.is_ascii_alphanumeric() || ch == '-' || ch == '_'));
        !clean.is_empty()
            && relay_roster_names
                .iter()
                .any(|relay| relay.eq_ignore_ascii_case(clean))
    });
    if all_relay_mentions {
        rest.trim_start_matches(['\r', '\n'])
    } else {
        trimmed
    }
}

fn format_roundtable_peer_contributions_section(
    wakeups: &[PlannedRoundTableWakeup],
    cursors: &[RoundTableMemberCursor],
    events: &[RoundTableBoardEvent<'_>],
    max_total_bytes: usize,
) -> String {
    if max_total_bytes < 128 {
        return String::new();
    }
    let trigger_seqs: BTreeSet<u64> = wakeups
        .iter()
        .flat_map(|wakeup| wakeup.trigger_event_seqs.iter().copied())
        .collect();
    let relay_roster_names: BTreeSet<String> = cursors
        .iter()
        .filter(|cursor| {
            matches!(
                cursor.role,
                DagRunRoleKind::Verifier | DagRunRoleKind::Reviewer
            )
        })
        .map(|cursor| cursor.roster_name.clone())
        .collect();
    let peer_author_ids: BTreeSet<Uuid> = cursors
        .iter()
        .filter(|cursor| is_roundtable_peer_role(cursor.role))
        .map(|cursor| cursor.member_id)
        .collect();

    let mut primary_events = Vec::new();
    let mut latest_non_trigger_by_author: BTreeMap<Uuid, RoundTableBoardEvent<'_>> =
        BTreeMap::new();
    for event in events {
        if event.author_kind != DagRunEventAuthorKind::Member {
            continue;
        }
        if trigger_seqs.contains(&event.seq) {
            primary_events.push(*event);
        } else if let Some(author_id) = event.author_member_id
            && peer_author_ids.contains(&author_id)
        {
            latest_non_trigger_by_author.insert(author_id, *event);
        }
    }

    let mut remaining_budget = max_total_bytes;
    let mut selected_blocks: Vec<(u64, String)> = Vec::new();
    let mut push_event = |event: RoundTableBoardEvent<'_>| {
        if remaining_budget < 64 {
            return;
        }
        let stripped = strip_leading_relay_header(event.body, &relay_roster_names);
        let defused = defuse_event_mentions(stripped);
        let trimmed_body = defused.trim();
        if trimmed_body.is_empty() {
            return;
        }
        let header = format!("[#{} ＠{}]\n", event.seq, event.author_name);
        if remaining_budget <= header.len() + 16 {
            return;
        }
        let body_budget = MAX_ROUNDTABLE_EMBEDDED_EVENT_BYTES
            .min(remaining_budget.saturating_sub(header.len() + 2));
        let clamped_body = clamp_utf8_text(trimmed_body, body_budget);
        let block = format!("{header}{clamped_body}\n");
        remaining_budget = remaining_budget.saturating_sub(block.len());
        selected_blocks.push((event.seq, block));
    };

    for event in primary_events {
        push_event(event);
    }
    let mut secondary_events: Vec<RoundTableBoardEvent<'_>> =
        latest_non_trigger_by_author.into_values().collect();
    secondary_events.sort_by_key(|event| event.seq);
    for event in secondary_events {
        push_event(event);
    }

    if selected_blocks.is_empty() {
        return String::new();
    }
    selected_blocks.sort_by_key(|(seq, _)| *seq);

    let mut section = String::from("\n## Peer Contributions & Direct Mentions\n");
    for (_, block) in selected_blocks {
        section.push_str(&block);
    }
    section
}

fn build_roundtable_round_prompt(
    round_ordinal: u32,
    effective_max: u32,
    is_final_round: bool,
    wakeups: &[PlannedRoundTableWakeup],
    cursors: &[RoundTableMemberCursor],
    events: &[RoundTableBoardEvent<'_>],
) -> String {
    let mut out = String::new();
    let suffix = if is_final_round {
        " — FINAL ROUND"
    } else {
        ""
    };
    let _ = writeln!(
        out,
        "{TEAM_ROUNDTABLE_BANNER_HEADER} Intra-team peer round {round_ordinal}/{effective_max}{suffix}"
    );
    for wakeup in wakeups {
        let seq_list = wakeup
            .trigger_event_seqs
            .iter()
            .map(|seq| format!("#{seq}"))
            .collect::<Vec<_>>()
            .join(", ");
        let authors = wakeup.mentioned_by.join(", ");
        let _ = writeln!(
            out,
            "- `{}` mentioned by {authors} in {seq_list}",
            wakeup.roster_name
        );
    }
    let instruction = if is_final_round {
        "Respond directly to each peer critique, apply any final refinement, and converge concisely for independent verification without opening additional peer rounds."
    } else {
        "Respond directly to each peer mention, challenge or confirm assumptions, refine your slice if needed, and mention another teammate only if a concrete discrepancy remains."
    };
    let embedded_budget = MAX_ROUNDTABLE_EMBEDDED_TOTAL_BYTES
        .min(MAX_EVENT_CHUNK_BYTES.saturating_sub(out.len() + instruction.len() + 512));
    let peer_section =
        format_roundtable_peer_contributions_section(wakeups, cursors, events, embedded_budget);
    out.push_str(&peer_section);
    if !peer_section.is_empty() {
        out.push('\n');
    }
    out.push_str(instruction);
    out
}

fn build_stage3_convergence_prompt(
    team_ctx: &TeamRoundTableContext,
    approved_verifiers: &[ApprovedVerifierInput],
) -> String {
    let governance_role = if team_ctx.is_active_team_leader {
        "ACTIVE Team Leader (MERIT_SELECTED)"
    } else {
        "Team-Orchestrator coordinating this LEADERLESS team"
    };
    let verifier_note = if approved_verifiers.is_empty() {
        "Independent verification completed.".to_owned()
    } else {
        let names = approved_verifiers
            .iter()
            .map(|v| format!("`{}`", v.roster_name))
            .collect::<Vec<_>>()
            .join(", ");
        format!("Independent verification accepted by {names}.")
    };
    format!(
        "{TEAM_CONVERGENCE_HEADER} Stage 3 Team Convergence Synthesis for Organization Team '{}'.\n\
         Authority: You are speaking as the {governance_role}.\n\
         Status: Intra-team round-table consensus finished. {verifier_note}\n\
         Produce your final official team output with two strictly separated audience JSON fences (do NOT leak raw internal debate chatter into external summaries):\n\
         1. A fenced `{ORG_EXECUTIVE_REPORT_FENCE}` JSON object for the Organization executive/CEO audience with keys: `summary` (string), `decisionRequest` (string or null), `riskAndStatus` (string), `consensusReached` (boolean).\n\
         2. A fenced `{ORG_PEER_HANDOFFS_FENCE}` JSON array for peer teams (empty array `[]` if none) where each item has keys: `packetKind` (`PEER_HANDOFF` or `PEER_REJECTION`), `toTeamId` (string or null), `toTeamName` (string), `summary` (string), `workingSpecMarkdown` (string), `acceptanceCriteria` (string array), `worktreeSnapshotOid` (string or null).",
        team_ctx.team_name
    )
}

fn partition_write_disjoint_slots(slots: Vec<DriverMemberSlot>) -> Vec<Vec<DriverMemberSlot>> {
    let mut batches: Vec<Vec<DriverMemberSlot>> = Vec::new();
    for slot in slots {
        let slot_writes: BTreeSet<&str> = slot.write_files.iter().map(String::as_str).collect();
        if slot_writes.is_empty() {
            if let Some(first) = batches.first_mut() {
                first.push(slot);
            } else {
                batches.push(vec![slot]);
            }
            continue;
        }
        let mut placed_existing = false;
        for batch in &mut batches {
            let overlaps = batch.iter().any(|existing| {
                existing
                    .write_files
                    .iter()
                    .any(|path| slot_writes.contains(path.as_str()))
            });
            if !overlaps {
                batch.push(slot.clone());
                placed_existing = true;
                break;
            }
        }
        if !placed_existing {
            batches.push(vec![slot]);
        }
    }
    batches
}

fn collect_latest_contiguous_author_text(
    member_events: &[&RoundTableBoardEvent<'_>],
    coordinator_only: bool,
) -> Option<String> {
    let mut last_idx = None;
    for (idx, event) in member_events.iter().enumerate().rev() {
        let is_coord = event.author_name.eq_ignore_ascii_case("coordinator");
        if coordinator_only && !is_coord {
            continue;
        }
        last_idx = Some(idx);
        break;
    }
    let end_idx = last_idx?;
    let target_member_id = member_events[end_idx].author_member_id;
    let target_name = member_events[end_idx].author_name;
    let mut start_idx = end_idx;
    while start_idx > 0 {
        let prev = member_events[start_idx - 1];
        if prev.author_member_id == target_member_id
            && prev.author_name.eq_ignore_ascii_case(target_name)
        {
            start_idx -= 1;
        } else {
            break;
        }
    }
    let joined = member_events[start_idx..=end_idx]
        .iter()
        .map(|ev| ev.body)
        .collect::<Vec<_>>()
        .join("\n");
    Some(joined)
}

fn extract_fenced_blocks(text: &str, expected_tag: &str) -> Vec<String> {
    let mut blocks = Vec::new();
    let mut active_fence_len: Option<usize> = None;
    let mut active_matches = false;
    let mut current = String::new();

    for line in text.lines() {
        let trimmed = line.trim_start();
        if let Some(open_len) = active_fence_len {
            if is_closing_backtick_fence(trimmed, open_len) {
                if active_matches {
                    blocks.push(std::mem::take(&mut current));
                } else {
                    current.clear();
                }
                active_fence_len = None;
                active_matches = false;
            } else if active_matches {
                if !current.is_empty() {
                    current.push('\n');
                }
                current.push_str(line);
            }
        } else if let Some((fence_len, info_token)) = parse_opening_backtick_fence(trimmed) {
            active_fence_len = Some(fence_len);
            active_matches = info_token.eq_ignore_ascii_case(expected_tag);
            current.clear();
        }
    }
    blocks
}

fn parse_opening_backtick_fence(trimmed: &str) -> Option<(usize, &str)> {
    let fence_len = trimmed.bytes().take_while(|&b| b == b'`').count();
    if fence_len < 3 {
        return None;
    }
    let rest = trimmed[fence_len..].trim();
    if rest.contains('`') {
        return None;
    }
    let tag = rest.split_whitespace().next().unwrap_or("");
    Some((fence_len, tag))
}

fn is_closing_backtick_fence(trimmed: &str, min_len: usize) -> bool {
    let fence_len = trimmed.bytes().take_while(|&b| b == b'`').count();
    fence_len >= min_len && trimmed[fence_len..].trim().is_empty()
}

fn parse_executive_report_json(
    raw_block: &str,
    team_name: &str,
) -> Option<ParsedExecutiveReportPacket> {
    let parsed: RawExecutiveReportPacket = serde_json::from_str(raw_block.trim()).ok()?;
    let summary = clamp_utf8_text(parsed.summary.trim(), MAX_PACKET_SUMMARY_BYTES);
    let final_summary = if summary.is_empty() {
        format!("Team '{team_name}' submitted convergence report.")
    } else {
        summary
    };
    let decision_request = normalize_optional_text(parsed.decision_request, MAX_PACKET_TEXT_BYTES);
    let risk_and_status = clamp_utf8_text(parsed.risk_and_status.trim(), MAX_PACKET_TEXT_BYTES);
    let explicit_body = clamp_utf8_text(parsed.body_markdown.trim(), MAX_PACKET_TEXT_BYTES);
    let body_markdown = if explicit_body.is_empty() {
        format_executive_body_markdown(
            &final_summary,
            &risk_and_status,
            decision_request.as_deref(),
            parsed.consensus_reached,
        )
    } else {
        explicit_body
    };
    Some(ParsedExecutiveReportPacket {
        summary: final_summary,
        body_markdown,
        decision_request,
        risk_and_status,
        consensus_reached: parsed.consensus_reached,
    })
}

fn parse_peer_handoffs_json(raw_block: &str) -> Option<Vec<ParsedPeerHandoffPacket>> {
    let trimmed = raw_block.trim();
    if trimmed.is_empty() {
        return None;
    }
    let raw_items: Vec<RawPeerHandoffPacket> = serde_json::from_str(trimmed)
        .or_else(|_| serde_json::from_str::<RawPeerHandoffPacket>(trimmed).map(|one| vec![one]))
        .ok()?;
    let mut normalized = Vec::with_capacity(raw_items.len().min(MAX_PEER_HANDOFF_PACKETS));
    for item in raw_items.into_iter().take(MAX_PEER_HANDOFF_PACKETS) {
        let summary = clamp_utf8_text(item.summary.trim(), MAX_PACKET_SUMMARY_BYTES);
        let working_spec_markdown =
            clamp_utf8_text(item.working_spec_markdown.trim(), MAX_PACKET_TEXT_BYTES);
        if summary.is_empty() && working_spec_markdown.is_empty() {
            continue;
        }
        let final_summary = if summary.is_empty() {
            derive_concise_summary(&working_spec_markdown, MAX_PACKET_SUMMARY_BYTES)
        } else {
            summary
        };
        let final_spec = if working_spec_markdown.is_empty() {
            final_summary.clone()
        } else {
            working_spec_markdown
        };
        let to_team_name = clamp_utf8_text(item.to_team_name.trim(), 160);
        let acceptance_criteria: Vec<String> = item
            .acceptance_criteria
            .into_iter()
            .map(|c| clamp_utf8_text(c.trim(), MAX_CRITERION_TEXT_BYTES))
            .filter(|c| !c.is_empty())
            .take(MAX_ACCEPTANCE_CRITERIA_ITEMS)
            .collect();
        normalized.push(ParsedPeerHandoffPacket {
            packet_kind: item.packet_kind,
            to_team_id: normalize_optional_text(item.to_team_id, 128),
            to_team_name,
            summary: final_summary,
            working_spec_markdown: final_spec,
            acceptance_criteria,
            worktree_snapshot_oid: normalize_optional_text(item.worktree_snapshot_oid, 128),
        });
    }
    Some(normalized)
}

fn fallback_executive_report(text: &str, team_name: &str) -> ParsedExecutiveReportPacket {
    let stripped_tag = strip_leading_done_tag(text);
    let prose = strip_all_fenced_blocks(&stripped_tag);
    let trimmed_prose = prose.trim();
    let trimmed_full = stripped_tag.trim();
    let source = if trimmed_prose.is_empty() {
        trimmed_full
    } else {
        trimmed_prose
    };

    let summary = if source.is_empty() {
        format!("Team '{team_name}' completed round-table execution.")
    } else {
        derive_concise_summary(source, MAX_PACKET_SUMMARY_BYTES)
    };
    let body_markdown = if trimmed_full.is_empty() {
        summary.clone()
    } else {
        clamp_utf8_text(trimmed_full, MAX_PACKET_TEXT_BYTES)
    };
    let disposition = classify_coordinator_synthesis_disposition(source);
    let consensus_reached =
        !source.is_empty() && disposition == CoordinatorSynthesisDisposition::Delivered;
    let risk_and_status = if consensus_reached {
        "Team convergence completed without structured risk flags (fallback extraction).".to_owned()
    } else if source.is_empty() {
        "No convergence summary text emitted; inspect team run log before promotion.".to_owned()
    } else {
        "Unstructured convergence output contained hold or decision markers; review required."
            .to_owned()
    };

    ParsedExecutiveReportPacket {
        summary,
        body_markdown,
        decision_request: None,
        risk_and_status,
        consensus_reached,
    }
}

fn format_executive_body_markdown(
    summary: &str,
    risk_and_status: &str,
    decision_request: Option<&str>,
    consensus_reached: bool,
) -> String {
    let mut out = String::from(summary);
    if !risk_and_status.is_empty() {
        let _ = write!(out, "\n\n**Risk & Status:** {risk_and_status}");
    }
    if let Some(ask) = decision_request {
        let _ = write!(out, "\n\n**Decision Request:** {ask}");
    }
    if !consensus_reached {
        out.push_str("\n\n**Consensus:** Not reached");
    }
    clamp_utf8_text(&out, MAX_PACKET_TEXT_BYTES)
}

fn strip_all_fenced_blocks(text: &str) -> String {
    let mut out = String::with_capacity(text.len());
    let mut open_len: Option<usize> = None;
    for line in text.lines() {
        let trimmed = line.trim_start();
        if let Some(len) = open_len {
            if is_closing_backtick_fence(trimmed, len) {
                open_len = None;
            }
        } else if let Some((len, _)) = parse_opening_backtick_fence(trimmed) {
            open_len = Some(len);
        } else {
            if !out.is_empty() {
                out.push('\n');
            }
            out.push_str(line);
        }
    }
    out
}

/// Neutralize `@roster` mentions only in prose lines outside fenced code blocks
/// so structured `org-executive-report` and `org-peer-handoffs` JSON payloads
/// remain byte-for-byte untouched while idle members are never re-woken.
fn neutralize_mentions_outside_fences(text: &str, known_roster_names: &BTreeSet<String>) -> String {
    if text.is_empty() || known_roster_names.is_empty() {
        return text.to_owned();
    }
    let mut out = String::with_capacity(text.len() + 32);
    let mut open_len: Option<usize> = None;
    for (idx, line) in text.lines().enumerate() {
        if idx > 0 {
            out.push('\n');
        }
        let trimmed = line.trim_start();
        if let Some(len) = open_len {
            out.push_str(line);
            if is_closing_backtick_fence(trimmed, len) {
                open_len = None;
            }
        } else if let Some((len, _)) = parse_opening_backtick_fence(trimmed) {
            out.push_str(line);
            open_len = Some(len);
        } else {
            out.push_str(&neutralize_terminal_event_mentions(
                line,
                known_roster_names,
            ));
        }
    }
    out
}

fn derive_concise_summary(text: &str, max_bytes: usize) -> String {
    let first_line = text
        .lines()
        .map(str::trim)
        .find(|line| !line.is_empty())
        .unwrap_or(text.trim());
    let compact = first_line.split_whitespace().collect::<Vec<_>>().join(" ");
    clamp_utf8_text(&compact, max_bytes)
}

fn normalize_optional_text(raw: Option<String>, max_bytes: usize) -> Option<String> {
    raw.and_then(|value| {
        let trimmed = value.trim();
        (!trimmed.is_empty()).then(|| clamp_utf8_text(trimmed, max_bytes))
    })
}

fn normalize_team_label(team_name: &str) -> String {
    let trimmed = team_name.trim();
    if trimmed.is_empty() {
        "Team".to_owned()
    } else {
        clamp_utf8_text(trimmed, 128)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn cursor(
        id: u128,
        name: &str,
        role: DagRunRoleKind,
        state: DagRunMemberState,
        committed_seen_seq: u64,
        inflight_target_seq: u64,
        queued_wake_seq: u64,
    ) -> RoundTableMemberCursor {
        RoundTableMemberCursor {
            member_id: Uuid::from_u128(id),
            roster_name: name.to_owned(),
            role,
            member_state: state,
            committed_seen_seq,
            inflight_target_seq,
            queued_wake_seq,
        }
    }

    fn initial_roundtable_cursors() -> Vec<RoundTableMemberCursor> {
        vec![
            cursor(
                0x100,
                "coordinator",
                DagRunRoleKind::Coordinator,
                DagRunMemberState::Waiting,
                3,
                3,
                3,
            ),
            cursor(
                0x101,
                "worker-1",
                DagRunRoleKind::Worker,
                DagRunMemberState::Waiting,
                3,
                3,
                3,
            ),
            cursor(
                0x102,
                "worker-2",
                DagRunRoleKind::Worker,
                DagRunMemberState::WakeQueued,
                3,
                3,
                4,
            ),
        ]
    }

    #[test]
    fn roundtable_cursor_progression_prevents_old_event_rewake_and_enforces_round_cap() {
        let policy = IntraTeamRoundTablePolicy::default();
        assert_eq!(policy.effective_max_rounds(), DEFAULT_MAX_INTRA_TEAM_ROUNDS);
        let over_cap = IntraTeamRoundTablePolicy {
            max_rounds: 99,
            reserved_post_turns: 2,
        };
        assert_eq!(over_cap.effective_max_rounds(), HARD_MAX_INTRA_TEAM_ROUNDS);

        let w1_id = Uuid::from_u128(0x101);
        let w2_id = Uuid::from_u128(0x102);
        let excluded = BTreeSet::new();
        let mut members = initial_roundtable_cursors();
        let mut events = vec![
            RoundTableBoardEvent {
                seq: 2,
                author_kind: DagRunEventAuthorKind::System,
                author_member_id: None,
                author_name: "System",
                body: "@worker-1 Stage 1 specialist brief mentioning @worker-2",
            },
            RoundTableBoardEvent {
                seq: 4,
                author_kind: DagRunEventAuthorKind::Member,
                author_member_id: Some(w1_id),
                author_name: "worker-1",
                body: "Draft complete. @worker-2 please cross-check assumption A (@worker-1 self note).",
            },
        ];

        // Round 1 wakes ONLY worker-2 on event #4 (ignoring SYSTEM seq=2 and self-mention).
        assert_eq!(
            plan_next_intra_team_round(0, policy, 3, 32, &members, &events, &excluded),
            NextRoundTablePlan::WakePeers {
                round_ordinal: 1,
                wakeups: vec![PlannedRoundTableWakeup {
                    member_id: w2_id,
                    roster_name: "worker-2".to_owned(),
                    trigger_event_seqs: vec![4],
                    mentioned_by: vec!["worker-1".to_owned()],
                    target_seq: 4,
                    already_wake_queued: true,
                }],
            }
        );

        // Advance worker-2 cursor after Round 1 (committed_seen_seq=4, inflight=4) -> old #4 never re-wakes.
        members[2].committed_seen_seq = 4;
        members[2].inflight_target_seq = 4;
        members[2].member_state = DagRunMemberState::Waiting;
        assert_eq!(
            plan_next_intra_team_round(1, policy, 4, 32, &members, &events, &excluded),
            NextRoundTablePlan::Stop(RoundTableStopReason::NoPendingPeerMentions)
        );

        // Event #5 from worker-2 mentions @worker-1 -> Round 2 wakes worker-1.
        events.push(RoundTableBoardEvent {
            seq: 5,
            author_kind: DagRunEventAuthorKind::Member,
            author_member_id: Some(w2_id),
            author_name: "worker-2",
            body: "@worker-1 assumption A fails on empty input; please guard it.",
        });
        members[1].queued_wake_seq = 5;
        members[1].member_state = DagRunMemberState::WakeQueued;
        assert_eq!(
            plan_next_intra_team_round(1, policy, 4, 32, &members, &events, &excluded),
            NextRoundTablePlan::WakePeers {
                round_ordinal: 2,
                wakeups: vec![PlannedRoundTableWakeup {
                    member_id: w1_id,
                    roster_name: "worker-1".to_owned(),
                    trigger_event_seqs: vec![5],
                    mentioned_by: vec!["worker-2".to_owned()],
                    target_seq: 5,
                    already_wake_queued: true,
                }],
            }
        );

        // After Round 2 finishes, a new mention in event #6 still halts at round cap (2),
        // and turn-budget reservation stops before starving verification / Stage 3 synthesis.
        members[1].committed_seen_seq = 5;
        members[1].inflight_target_seq = 5;
        members[1].member_state = DagRunMemberState::Waiting;
        events.push(RoundTableBoardEvent {
            seq: 6,
            author_kind: DagRunEventAuthorKind::Member,
            author_member_id: Some(w1_id),
            author_name: "worker-1",
            body: "@worker-2 added guard; one more follow-up?",
        });
        assert_eq!(
            plan_next_intra_team_round(2, policy, 5, 32, &members, &events, &excluded),
            NextRoundTablePlan::Stop(RoundTableStopReason::RoundCapReached { rounds_executed: 2 })
        );
        assert_eq!(
            plan_next_intra_team_round(0, policy, 30, 32, &members, &events, &excluded),
            NextRoundTablePlan::Stop(RoundTableStopReason::TurnBudgetReserved {
                remaining_turns: 2
            })
        );
    }

    #[test]
    fn extract_team_external_packets_separates_executive_report_handoff_and_rejection() {
        let raw = r###"
Team convergence complete after cross-checks.

```org-executive-report
{
  "summary": "Core specification ratified after two peer cross-checks.",
  "decisionRequest": "Approve Phase 2 scope lock before external rollout.",
  "riskAndStatus": "Low technical risk; pending downstream verification sign-off.",
  "consensusReached": true
}
```

```org-peer-handoffs
[
  {
    "packetKind": "PEER_HANDOFF",
    "toTeamId": "01960000-0000-7000-8000-0000000000b1",
    "toTeamName": "Verification Team",
    "summary": "Deliver finalized schema and contract suite for verification.",
    "workingSpecMarkdown": "## Deliverable\n- Frozen schema\n- Deterministic test vectors",
    "acceptanceCriteria": ["All contract invariants pass", "Zero regressions"],
    "worktreeSnapshotOid": "abc123def456"
  },
  {
    "packetKind": "PEER_REJECTION",
    "toTeamId": "01960000-0000-7000-8000-0000000000a1",
    "toTeamName": "Upstream Design Team",
    "summary": "Missing idempotency constraint on replay key.",
    "workingSpecMarkdown": "Please add composite unique constraint before re-submission.",
    "acceptanceCriteria": ["Replay returns identical receipt"],
    "worktreeSnapshotOid": null
  }
]
```
"###;
        let parsed = extract_team_external_packets_with_fallback(raw, "Architecture Team");
        assert!(parsed.used_structured_executive_fence);
        assert!(parsed.used_structured_peer_fence);
        assert_eq!(
            parsed.executive_report.summary,
            "Core specification ratified after two peer cross-checks."
        );
        assert_eq!(
            parsed.executive_report.decision_request.as_deref(),
            Some("Approve Phase 2 scope lock before external rollout.")
        );
        assert_eq!(
            parsed.executive_report.risk_and_status,
            "Low technical risk; pending downstream verification sign-off."
        );
        assert!(parsed.executive_report.consensus_reached);

        assert_eq!(parsed.peer_handoffs.len(), 2);
        assert_eq!(
            parsed.peer_handoffs[0].packet_kind,
            PeerPacketKind::PeerHandoff
        );
        assert_eq!(
            parsed.peer_handoffs[0].to_team_id.as_deref(),
            Some("01960000-0000-7000-8000-0000000000b1")
        );
        assert_eq!(parsed.peer_handoffs[0].to_team_name, "Verification Team");
        assert_eq!(
            parsed.peer_handoffs[0].worktree_snapshot_oid.as_deref(),
            Some("abc123def456")
        );
        assert_eq!(parsed.peer_handoffs[0].acceptance_criteria.len(), 2);

        assert_eq!(
            parsed.peer_handoffs[1].packet_kind,
            PeerPacketKind::PeerRejection
        );
        assert_eq!(parsed.peer_handoffs[1].to_team_name, "Upstream Design Team");
        assert_eq!(parsed.peer_handoffs[1].worktree_snapshot_oid, None);
    }

    #[test]
    fn extract_team_external_packets_falls_back_deterministically_when_fences_missing_or_corrupt() {
        let plain = "[done]\nAll specialist deliverables passed verification with zero open defects.\nDetails attached in workspace.";
        let fallback = extract_team_external_packets_with_fallback(plain, "Delivery Team");
        assert!(!fallback.used_structured_executive_fence);
        assert!(!fallback.used_structured_peer_fence);
        assert_eq!(
            fallback.executive_report.summary,
            "All specialist deliverables passed verification with zero open defects."
        );
        assert!(fallback.executive_report.consensus_reached);
        assert_eq!(fallback.executive_report.decision_request, None);
        assert!(fallback.peer_handoffs.is_empty());

        let corrupt = "```org-executive-report\n{not-valid-json\n```\n```org-peer-handoffs\n[broken\n```\n[hold] Unresolved tension between slices.";
        let corrupt_parsed = extract_team_external_packets_with_fallback(corrupt, "Research Team");
        assert!(!corrupt_parsed.used_structured_executive_fence);
        assert!(!corrupt_parsed.used_structured_peer_fence);
        assert!(!corrupt_parsed.executive_report.consensus_reached);
        assert_eq!(
            corrupt_parsed.executive_report.summary,
            "[hold] Unresolved tension between slices."
        );
        assert!(corrupt_parsed.peer_handoffs.is_empty());

        let empty = extract_team_external_packets_with_fallback("   ", "Ops Team");
        assert!(!empty.executive_report.consensus_reached);
        assert!(empty.executive_report.summary.contains("Ops Team"));
    }

    #[test]
    fn neutralize_mentions_outside_fences_preserves_json_payloads_verbatim() {
        let roster = BTreeSet::from(["worker-1".to_owned(), "verifier-1".to_owned()]);
        let text = "Thanks @worker-1 and @verifier-1.\n```org-peer-handoffs\n[{\"summary\":\"Keep @worker-1 verbatim\"}]\n```";
        let neutralized = neutralize_mentions_outside_fences(text, &roster);
        assert!(neutralized.starts_with("Thanks `worker-1` and `verifier-1`."));
        assert!(neutralized.contains("\"Keep @worker-1 verbatim\""));
    }

    #[test]
    fn event_packet_extraction_ignores_system_prompts_and_joins_chunked_coordinator_tail() {
        let coord_id = Uuid::from_u128(0x200);
        let worker_id = Uuid::from_u128(0x201);
        let events = vec![
            RoundTableBoardEvent {
                seq: 1,
                author_kind: DagRunEventAuthorKind::System,
                author_member_id: None,
                author_name: "System",
                body: "Example template:\n```org-executive-report\n{\"summary\":\"BOGUS SYSTEM EXAMPLE\"}\n```",
            },
            RoundTableBoardEvent {
                seq: 2,
                author_kind: DagRunEventAuthorKind::Member,
                author_member_id: Some(worker_id),
                author_name: "worker-1",
                body: "Worker internal draft details.",
            },
            RoundTableBoardEvent {
                seq: 3,
                author_kind: DagRunEventAuthorKind::Member,
                author_member_id: Some(coord_id),
                author_name: "coordinator",
                body: "[done]\n```org-executive-report\n{\"summary\":\"Chunk 1 executive summary\",\"decisionRequest\":null,\"riskAndStatus\":\"Green\",\"consensusReached\":true}\n```",
            },
            RoundTableBoardEvent {
                seq: 4,
                author_kind: DagRunEventAuthorKind::Member,
                author_member_id: Some(coord_id),
                author_name: "coordinator",
                body: "```org-peer-handoffs\n[{\"packetKind\":\"PEER_HANDOFF\",\"toTeamName\":\"QA Team\",\"summary\":\"Verify release candidate\",\"workingSpecMarkdown\":\"Run full suite\",\"acceptanceCriteria\":[\"Suite passes\"]}]\n```",
            },
        ];
        let parsed =
            extract_team_external_packets_from_board_events_with_fallback(&events, "Core Team");
        assert!(parsed.used_structured_executive_fence);
        assert!(parsed.used_structured_peer_fence);
        assert_eq!(parsed.executive_report.summary, "Chunk 1 executive summary");
        assert_eq!(parsed.peer_handoffs.len(), 1);
        assert_eq!(
            parsed.peer_handoffs[0].packet_kind,
            PeerPacketKind::PeerHandoff
        );
        assert_eq!(parsed.peer_handoffs[0].to_team_name, "QA Team");

        // When only SYSTEM events exist, ignore them completely and fall back safely.
        let system_only = &events[..1];
        let fallback =
            extract_team_external_packets_from_board_events_with_fallback(system_only, "Core Team");
        assert!(!fallback.used_structured_executive_fence);
        assert!(!fallback.executive_report.summary.contains("BOGUS"));
    }

    #[test]
    fn build_roundtable_round_prompt_embeds_bounded_peer_bodies_and_strips_relay_header() {
        let w1_id = Uuid::from_u128(0x101);
        let w2_id = Uuid::from_u128(0x102);
        let v1_id = Uuid::from_u128(0x103);
        let cursors = vec![
            cursor(
                0x101,
                "worker-1",
                DagRunRoleKind::Worker,
                DagRunMemberState::Waiting,
                3,
                3,
                3,
            ),
            cursor(
                0x102,
                "worker-2",
                DagRunRoleKind::Worker,
                DagRunMemberState::WakeQueued,
                3,
                3,
                4,
            ),
            cursor(
                0x103,
                "verifier-1",
                DagRunRoleKind::Verifier,
                DagRunMemberState::Waiting,
                3,
                3,
                3,
            ),
        ];
        let huge_payload = format!(
            "@verifier-1\n@worker-1 Hash=ab12cd34 한{}",
            "x".repeat(MAX_ROUNDTABLE_EMBEDDED_EVENT_BYTES + 2_000)
        );
        let events = vec![
            RoundTableBoardEvent {
                seq: 4,
                author_kind: DagRunEventAuthorKind::Member,
                author_member_id: Some(w1_id),
                author_name: "worker-1",
                body: "@verifier-1\n@worker-2 Observation alpha with hash d2dd793b; cc @verifier-1",
            },
            RoundTableBoardEvent {
                seq: 5,
                author_kind: DagRunEventAuthorKind::Member,
                author_member_id: Some(w2_id),
                author_name: "worker-2",
                body: &huge_payload,
            },
            RoundTableBoardEvent {
                seq: 6,
                author_kind: DagRunEventAuthorKind::Member,
                author_member_id: Some(v1_id),
                author_name: "verifier-1",
                body: "Prior wave verifier note should not leak into peer contributions.",
            },
        ];
        let wakeups = vec![
            PlannedRoundTableWakeup {
                member_id: w2_id,
                roster_name: "worker-2".to_owned(),
                trigger_event_seqs: vec![4],
                mentioned_by: vec!["worker-1".to_owned()],
                target_seq: 5,
                already_wake_queued: true,
            },
            PlannedRoundTableWakeup {
                member_id: w1_id,
                roster_name: "worker-1".to_owned(),
                trigger_event_seqs: vec![5],
                mentioned_by: vec!["worker-2".to_owned()],
                target_seq: 5,
                already_wake_queued: false,
            },
        ];

        let prompt = build_roundtable_round_prompt(1, 2, false, &wakeups, &cursors, &events);
        assert!(prompt.contains("## Peer Contributions & Direct Mentions"));
        assert!(prompt.contains("[#4 ＠worker-1]"));
        assert!(prompt.contains("Observation alpha with hash d2dd793b"));
        assert!(prompt.contains("[#5 ＠worker-2]"));
        assert!(prompt.contains("Hash=ab12cd34"));
        assert!(!prompt.contains("@verifier-1"));
        assert!(!prompt.contains("@worker-1"));
        assert!(!prompt.contains("@worker-2"));
        assert!(!prompt.contains("Prior wave verifier note"));
        assert!(prompt.len() < MAX_EVENT_CHUNK_BYTES);
    }
}
