//! Single-response invariant checks (`wire-project-first-p3.md` §5) enforced
//! before returning `200 OK` from B7.

use std::cmp::Ordering;
use std::collections::BTreeSet;

use heterarchy_orchestration_operations::situation_board::MAX_SITUATION_BOARD_ACTIVE_ITEMS;

use crate::wire::situation_board::{
    SituationBoardBucket, SituationBoardBucketCounts, SituationBoardDrillDown,
    SituationBoardDrillDownTarget, SituationBoardItem, SituationBoardUpcomingItem,
    SituationBoardWaitReason, WorkspaceSituationBoardResponse,
};

use super::classify::{MAX_UPCOMING_ITEMS, compare_items, compare_upcoming};

pub(super) fn validate_response(
    response: &WorkspaceSituationBoardResponse,
) -> Result<(), &'static str> {
    if response.generated_at_ms < 0 {
        return Err("Situation board generatedAtMs must be non-negative.");
    }
    if response.organization_id.is_none() != response.organization_name.is_none()
        || response
            .organization_name
            .as_deref()
            .is_some_and(|name| name.trim().is_empty())
    {
        return Err("Situation board organizationId and organizationName must match.");
    }
    if response.upcoming.len() > MAX_UPCOMING_ITEMS {
        return Err("Situation board upcoming items exceed cap.");
    }

    let mut seen_item_ids = BTreeSet::new();
    let mut counts = SituationBoardBucketCounts::default();
    let mut active_count = 0_usize;
    let mut previous_item: Option<&SituationBoardItem> = None;

    for item in &response.items {
        validate_item(item)?;
        if !seen_item_ids.insert(item.item_id.as_str()) {
            return Err("Situation board contains duplicate itemId.");
        }
        if let Some(prev) = previous_item
            && compare_items(prev, item) == Ordering::Greater
        {
            return Err("Situation board items are not canonically ordered.");
        }
        previous_item = Some(item);
        match item.bucket {
            SituationBoardBucket::NeedsOwner => {
                counts.needs_owner += 1;
                active_count += 1;
            }
            SituationBoardBucket::ReadyForReview => {
                counts.ready_for_review += 1;
                active_count += 1;
            }
            SituationBoardBucket::InProgress => {
                counts.in_progress += 1;
                active_count += 1;
            }
            SituationBoardBucket::Blocked => {
                counts.blocked += 1;
                active_count += 1;
            }
            SituationBoardBucket::Completed => counts.completed += 1,
        }
    }

    if active_count > MAX_SITUATION_BOARD_ACTIVE_ITEMS {
        return Err("Situation board active items exceed cap.");
    }
    if counts != response.counts {
        return Err("Situation board counts do not match items histogram.");
    }

    validate_upcoming(&response.upcoming, &seen_item_ids)
}

fn validate_item(item: &SituationBoardItem) -> Result<(), &'static str> {
    if item.item_id.trim().is_empty()
        || item.title.trim().is_empty()
        || item.state_label.trim().is_empty()
        || item.subject_id.trim().is_empty()
    {
        return Err("Situation board item has an empty required text field.");
    }
    if item.team_id.is_none() != item.team_name.is_none()
        || item
            .team_name
            .as_deref()
            .is_some_and(|name| name.trim().is_empty())
    {
        return Err("Situation board item teamId and teamName must match.");
    }
    if item.started_at_ms < 0 || item.last_activity_at_ms < item.started_at_ms {
        return Err("Situation board item timestamps violate ordering invariant.");
    }
    if item.next_deadline_at_ms.is_some_and(|ts| ts < 0) {
        return Err("Situation board item nextDeadlineAtMs must be non-negative.");
    }
    let expects_waiting_owner = item.bucket == SituationBoardBucket::NeedsOwner
        || (item.bucket == SituationBoardBucket::ReadyForReview
            && item.wait_reason == SituationBoardWaitReason::OwnerSettlement);
    if item.waiting_owner_since_ms.is_some() != expects_waiting_owner
        || item.waiting_owner_since_ms.is_some_and(|ts| ts < 0)
    {
        return Err("Situation board item waitingOwnerSinceMs violates bucket invariant.");
    }
    validate_drill_down(&item.drill_down)
}

fn validate_drill_down(drill_down: &SituationBoardDrillDown) -> Result<(), &'static str> {
    if drill_down.schedule_id.is_some() {
        return Err("B7 situation board must never emit scheduleId.");
    }
    let valid = match drill_down.target {
        SituationBoardDrillDownTarget::DagRun => drill_down.dag_run_id.is_some(),
        SituationBoardDrillDownTarget::Mission => {
            drill_down.organization_id.is_some()
                && drill_down.team_id.is_some()
                && drill_down.mission_id.is_some()
        }
        SituationBoardDrillDownTarget::DecisionInbox => {
            drill_down.organization_id.is_some() && drill_down.decision_id.is_some()
        }
        SituationBoardDrillDownTarget::Governance => drill_down.organization_id.is_some(),
        SituationBoardDrillDownTarget::Discussion => drill_down
            .discussion_session_id
            .as_deref()
            .is_some_and(|id| !id.trim().is_empty()),
    };
    if !valid {
        return Err("Situation board item drillDown is missing a required target id.");
    }
    Ok(())
}

fn validate_upcoming(
    upcoming: &[SituationBoardUpcomingItem],
    seen_item_ids: &BTreeSet<&str>,
) -> Result<(), &'static str> {
    let mut seen_events = BTreeSet::new();
    let mut previous_event: Option<&SituationBoardUpcomingItem> = None;
    for event in upcoming {
        if event.event_id.trim().is_empty() || event.title.trim().is_empty() || event.due_at_ms < 0
        {
            return Err("Situation board upcoming event has invalid required fields.");
        }
        if event.team_id.is_none() != event.team_name.is_none()
            || event
                .team_name
                .as_deref()
                .is_some_and(|name| name.trim().is_empty())
        {
            return Err("Situation board upcoming event teamId and teamName must match.");
        }
        if !seen_events.insert(event.event_id.as_str()) {
            return Err("Situation board contains duplicate upcoming eventId.");
        }
        if let Some(item_id) = event.item_id.as_deref()
            && !seen_item_ids.contains(item_id)
        {
            return Err("Situation board upcoming event references missing itemId.");
        }
        if let Some(prev) = previous_event
            && compare_upcoming(prev, event) == Ordering::Greater
        {
            return Err("Situation board upcoming events are not canonically ordered.");
        }
        previous_event = Some(event);
    }
    Ok(())
}
