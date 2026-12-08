//! Flat `(dag_run_id, seq)` structured event persistence, `@mention` wakeup
//! watermark updates, and incremental event log queries.

use std::collections::BTreeSet;

use forge_domain::WorkspaceId;
use uuid::Uuid;

use super::codecs::{
    load_dag_run_event_by_id, load_member_by_roster, load_members_by_run,
    query_dag_run_events_since, query_recent_dag_run_events, require_member_by_id,
    require_run_by_id,
};
use super::sql::{
    INSERT_DAG_RUN_EVENT_SQL, SELECT_NEXT_DAG_RUN_EVENT_SEQ_SQL,
    UPDATE_DAG_RUN_MEMBER_ADVANCE_QUEUED_WAKE_SEQ_SQL, UPDATE_DAG_RUN_MEMBER_WAKE_QUEUED_SQL,
};
use super::types::{
    DagRunEventAuthor, DagRunEventAuthorKind, DagRunEventRecord, DagRunEventsPage,
    DagRunMemberRecord, DagRunMemberState, DagRunRecord, PostDagRunEventCommand,
    PostDagRunEventOutcome, ReadDagRunEventsQuery,
};
use super::{
    DagRunError, MAX_DAG_RUN_EVENTS_PAGE_SIZE, MAX_DAG_RUN_ROSTER_NAME_BYTES, map_sqlite_conflict,
    validate_non_nil_uuid, validate_workspace_id,
};
use crate::pg_db::{Transaction, TransactionBehavior, params};
use crate::sqlite_codecs::decode_non_negative_u64;
use crate::{OperationsCatalog, OperationsError};

impl OperationsCatalog {
    /// Post a structured event to `ops_dag_run_events`, atomically allocating a per-run monotonic
    /// `seq`, advancing `queued_wake_seq` on `@all` / `@<roster_name>` target members, and
    /// transitioning `Waiting -> WakeQueued`.
    ///
    /// # Errors
    /// Rejects invalid payloads, killed authors, terminal runs, replay mismatches, or storage failures.
    pub fn post_dag_run_event(
        &mut self,
        command: &PostDagRunEventCommand,
    ) -> Result<PostDagRunEventOutcome, DagRunError> {
        command.validate()?;
        let tx = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)
            .map_err(OperationsError::from)?;
        let run = require_run_by_id(&tx, command.workspace_id, command.dag_run_id)?;
        if let Some(existing) = load_dag_run_event_by_id(&tx, command.event_id)? {
            ensure_event_replay_matches(&existing, command)?;
            tx.commit().map_err(OperationsError::from)?;
            return Ok(PostDagRunEventOutcome {
                event: existing,
                woken_member_ids: Vec::new(),
                coalesced_wake_member_ids: Vec::new(),
                replayed: true,
            });
        }
        if run.state.is_terminal() {
            return Err(DagRunError::InvalidStateTransition(
                "cannot post event to terminal DAG run",
            ));
        }
        if command.created_at_ms < run.created_at_ms {
            return Err(OperationsError::Bounds(
                "dag_run event created_at_ms precedes run creation",
            )
            .into());
        }
        let (author_member, author_kind, author_epoch) =
            resolve_event_author(&tx, &run, command.author)?;
        let author_name = author_member
            .as_ref()
            .map_or("System", DagRunMemberRecord::roster_name);
        let targets = resolve_mention_target_ids(&tx, &run, author_member.as_ref(), &command.body)?;
        let seq = insert_dag_run_event_row(
            &tx,
            &EventInsert {
                event_id: command.event_id,
                workspace_id: command.workspace_id,
                dag_run_id: command.dag_run_id,
                author_kind,
                author_member_id: author_member.as_ref().map(DagRunMemberRecord::member_id),
                author_name,
                author_epoch,
                body: &command.body,
                created_at_ms: command.created_at_ms,
            },
        )?;
        let (woken_member_ids, coalesced_wake_member_ids) =
            wake_target_members(&tx, run.dag_run_id, &targets, seq, command.created_at_ms)?;
        let event = load_dag_run_event_by_id(&tx, command.event_id)?
            .ok_or(OperationsError::Corrupt("inserted dag_run event missing"))?;
        tx.commit().map_err(OperationsError::from)?;
        Ok(PostDagRunEventOutcome {
            event,
            woken_member_ids,
            coalesced_wake_member_ids,
            replayed: false,
        })
    }

    /// Incrementally read DAG-run structured events after `after_seq`.
    ///
    /// # Errors
    /// Rejects invalid limits, missing runs, or corrupt rows.
    pub fn read_dag_run_events_since(
        &self,
        query: ReadDagRunEventsQuery,
    ) -> Result<DagRunEventsPage, DagRunError> {
        validate_workspace_id(query.workspace_id)?;
        validate_non_nil_uuid(query.dag_run_id, "dag_run_id")?;
        if !(1..=MAX_DAG_RUN_EVENTS_PAGE_SIZE).contains(&query.limit) {
            return Err(OperationsError::Bounds("dag_run events page limit").into());
        }
        let after = query
            .after_seq
            .map(crate::catalog::signed)
            .transpose()?
            .unwrap_or(0);
        let sql_limit = i64::try_from(query.limit + 1)
            .map_err(|_| OperationsError::Bounds("dag_run events page limit"))?;
        let tx = self
            .connection
            .unchecked_transaction()
            .map_err(OperationsError::from)?;
        let _run = require_run_by_id(&tx, query.workspace_id, query.dag_run_id)?;
        let mut events = query_dag_run_events_since(
            &tx,
            query.workspace_id,
            query.dag_run_id,
            after,
            sql_limit,
        )?;
        let has_more = events.len() > query.limit;
        if has_more {
            events.pop();
        }
        let next_after_seq = has_more
            .then(|| events.last().map(DagRunEventRecord::seq))
            .flatten();
        crate::catalog::commit_read(tx, self.destination)?;
        Ok(DagRunEventsPage {
            events,
            next_after_seq,
            has_more,
        })
    }

    /// Read the most recent `limit` DAG-run structured events, returned in ascending `seq` order.
    ///
    /// # Errors
    /// Rejects invalid identities/limits, missing runs, or corrupt rows.
    pub fn read_recent_dag_run_events(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
        limit: usize,
    ) -> Result<Vec<DagRunEventRecord>, DagRunError> {
        validate_workspace_id(workspace_id)?;
        validate_non_nil_uuid(dag_run_id, "dag_run_id")?;
        if !(1..=MAX_DAG_RUN_EVENTS_PAGE_SIZE).contains(&limit) {
            return Err(OperationsError::Bounds("dag_run events page limit").into());
        }
        let sql_limit = i64::try_from(limit)
            .map_err(|_| OperationsError::Bounds("dag_run events page limit"))?;
        let tx = self
            .connection
            .unchecked_transaction()
            .map_err(OperationsError::from)?;
        let _run = require_run_by_id(&tx, workspace_id, dag_run_id)?;
        let mut events = query_recent_dag_run_events(&tx, workspace_id, dag_run_id, sql_limit)?;
        events.reverse();
        crate::catalog::commit_read(tx, self.destination)?;
        Ok(events)
    }
}

struct EventInsert<'a> {
    event_id: Uuid,
    workspace_id: WorkspaceId,
    dag_run_id: Uuid,
    author_kind: DagRunEventAuthorKind,
    author_member_id: Option<Uuid>,
    author_name: &'a str,
    author_epoch: Option<u64>,
    body: &'a str,
    created_at_ms: i64,
}

fn insert_dag_run_event_row(
    tx: &Transaction<'_>,
    input: &EventInsert<'_>,
) -> Result<u64, DagRunError> {
    let current_seq_i64: i64 = tx
        .query_row(
            SELECT_NEXT_DAG_RUN_EVENT_SEQ_SQL,
            params![input.dag_run_id.as_bytes()],
            |row| row.get(0),
        )
        .map_err(OperationsError::from)?;
    let current_seq = decode_non_negative_u64(current_seq_i64, "dag_run event seq")?;
    let seq = current_seq
        .checked_add(1)
        .ok_or(OperationsError::Bounds("dag_run event seq"))?;
    let seq_i64 = crate::catalog::signed(seq)?;
    let epoch_i64 = input.author_epoch.map(crate::catalog::signed).transpose()?;
    tx.execute(
        INSERT_DAG_RUN_EVENT_SQL,
        params![
            input.dag_run_id.as_bytes(),
            seq_i64,
            input.event_id.as_bytes(),
            input.workspace_id.into_uuid().as_bytes(),
            input.author_kind.as_str(),
            input.author_member_id.as_ref().map(Uuid::as_bytes),
            input.author_name,
            epoch_i64,
            input.body,
            input.created_at_ms,
        ],
    )
    .map_err(|err| map_sqlite_conflict(err, "dag_run event insert"))?;
    Ok(seq)
}

fn resolve_event_author(
    tx: &Transaction<'_>,
    run: &DagRunRecord,
    author: DagRunEventAuthor,
) -> Result<
    (
        Option<DagRunMemberRecord>,
        DagRunEventAuthorKind,
        Option<u64>,
    ),
    DagRunError,
> {
    match author {
        DagRunEventAuthor::System => Ok((None, DagRunEventAuthorKind::System, None)),
        DagRunEventAuthor::Member(member_id) => {
            let member = require_member_by_id(tx, run.dag_run_id, member_id)?;
            if member.member_state == DagRunMemberState::Killed {
                return Err(DagRunError::InvalidStateTransition(
                    "killed member cannot post dag_run events",
                ));
            }
            let epoch = member.attempt_epoch;
            Ok((Some(member), DagRunEventAuthorKind::Member, Some(epoch)))
        }
    }
}

enum ParsedMention<'a> {
    All,
    Member(&'a str),
}

fn parse_mentions(body: &str) -> Vec<ParsedMention<'_>> {
    let bytes = body.as_bytes();
    let mut mentions = Vec::new();
    let mut idx = 0;
    while idx < bytes.len() {
        if bytes[idx] != b'@' {
            idx += 1;
            continue;
        }
        let valid_prefix = idx == 0 || {
            let prev = bytes[idx - 1];
            !prev.is_ascii_alphanumeric() && prev != b'_' && prev != b'-'
        };
        if !valid_prefix {
            idx += 1;
            continue;
        }
        let start = idx + 1;
        let end = scan_ident(bytes, start);
        if end > start {
            let token = &body[start..end];
            if token == "all" {
                mentions.push(ParsedMention::All);
            } else if token.len() <= MAX_DAG_RUN_ROSTER_NAME_BYTES {
                mentions.push(ParsedMention::Member(token));
            }
        }
        idx = end.max(idx + 1);
    }
    mentions
}

fn scan_ident(bytes: &[u8], start: usize) -> usize {
    if start >= bytes.len() {
        return start;
    }
    let first = bytes[start];
    if !(first.is_ascii_lowercase() || first.is_ascii_digit()) {
        return start;
    }
    let mut end = start + 1;
    while end < bytes.len() {
        let ch = bytes[end];
        if ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == b'-' || ch == b'_' {
            end += 1;
        } else {
            break;
        }
    }
    end
}

fn resolve_mention_target_ids(
    tx: &Transaction<'_>,
    run: &DagRunRecord,
    author: Option<&DagRunMemberRecord>,
    body: &str,
) -> Result<BTreeSet<Uuid>, DagRunError> {
    let parsed = parse_mentions(body);
    let mut targets = BTreeSet::new();
    let mut checked_all = false;
    let mut seen_members: BTreeSet<&str> = BTreeSet::new();
    let author_id = author.map(DagRunMemberRecord::member_id);

    for mention in parsed {
        match mention {
            ParsedMention::All => {
                if checked_all {
                    continue;
                }
                checked_all = true;
                for candidate in load_members_by_run(tx, run.dag_run_id)? {
                    if candidate.member_state != DagRunMemberState::Killed
                        && Some(candidate.member_id) != author_id
                    {
                        targets.insert(candidate.member_id);
                    }
                }
            }
            ParsedMention::Member(roster_name) => {
                if !seen_members.insert(roster_name) {
                    continue;
                }
                if let Some(member) = load_member_by_roster(tx, run.dag_run_id, roster_name)?
                    && member.member_state != DagRunMemberState::Killed
                    && Some(member.member_id) != author_id
                {
                    targets.insert(member.member_id);
                }
            }
        }
    }
    Ok(targets)
}

fn wake_target_members(
    tx: &Transaction<'_>,
    dag_run_id: Uuid,
    targets: &BTreeSet<Uuid>,
    seq: u64,
    created_at_ms: i64,
) -> Result<(Vec<Uuid>, Vec<Uuid>), DagRunError> {
    let seq_i64 = crate::catalog::signed(seq)?;
    let mut woken = Vec::new();
    let mut coalesced = Vec::new();
    for &target_id in targets {
        tx.execute(
            UPDATE_DAG_RUN_MEMBER_ADVANCE_QUEUED_WAKE_SEQ_SQL,
            params![
                dag_run_id.as_bytes(),
                target_id.as_bytes(),
                seq_i64,
                created_at_ms,
            ],
        )
        .map_err(OperationsError::from)?;
        let transitioned = tx
            .execute(
                UPDATE_DAG_RUN_MEMBER_WAKE_QUEUED_SQL,
                params![dag_run_id.as_bytes(), target_id.as_bytes(), created_at_ms],
            )
            .map_err(OperationsError::from)?;
        if transitioned == 1 {
            woken.push(target_id);
        } else {
            coalesced.push(target_id);
        }
    }
    Ok((woken, coalesced))
}

fn ensure_event_replay_matches(
    existing: &DagRunEventRecord,
    command: &PostDagRunEventCommand,
) -> Result<(), DagRunError> {
    let (expected_kind, expected_author_id) = match command.author {
        DagRunEventAuthor::Member(id) => (DagRunEventAuthorKind::Member, Some(id)),
        DagRunEventAuthor::System => (DagRunEventAuthorKind::System, None),
    };
    if existing.workspace_id != command.workspace_id
        || existing.dag_run_id != command.dag_run_id
        || existing.author_kind != expected_kind
        || existing.author_member_id != expected_author_id
        || existing.body != command.body
    {
        return Err(
            OperationsError::Conflict("dag_run event_id reused with different payload").into(),
        );
    }
    Ok(())
}
