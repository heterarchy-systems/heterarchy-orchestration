//! Durable Workspace conversation history.
//!
//! This module owns the small native persistence boundary used by the
//! Workbench for generic internal Workspace messages.

use forge_domain::{
    ActivityId, AgentSessionId, DagNodeId, DagRevisionNumber, GoalId, GoalRevision,
    TimestampMillis, WorkspaceId,
};
use heterarchy_orchestration_sessions::AgentProfileId;
use crate::pg_db::{Connection, OptionalExtension, Transaction, TransactionBehavior, params};
use uuid::Uuid;

use crate::{
    OperationalActor, OperationsCatalog, OperationsError, WorkspaceParticipationId,
    operational_actor::{ResolvedOperationalActor, resolve_actor},
};

mod node_route;

pub use node_route::{NodeMessageRouteTarget, NodeMessageRouteWitness};

/// Public Workspace message bodies are bounded to 16 KiB of UTF-8 bytes.
pub const MAX_MESSAGE_BODY_BYTES: usize = 16 * 1024;
/// Provider conversation and turn identities are opaque, bounded strings.
pub const MAX_PROVIDER_ID_BYTES: usize = 512;
/// Cursor reads never return more than 128 rows.
pub const MAX_MESSAGE_PAGE_SIZE: usize = 128;
/// Provider JSON payloads remain below the native bridge's bounded frame.
pub const MAX_PROVIDER_MESSAGE_JSON_BYTES: usize = 48 * 1024;
const MAX_DISPLAY_NAME_BYTES: usize = 128;
const MAX_PROVIDER_SOURCE_LABEL_BYTES: usize = 256;

/// Caller-stable message/request identity.  It is intentionally the same
/// opaque UUID used as the durable message primary key.
pub type MessageId = Uuid;

const WORKSPACE_MESSAGES_SQL: &str = r"
CREATE TABLE ops_workspace_messages (
    message_id BLOB PRIMARY KEY NOT NULL CHECK(length(message_id)=16 AND message_id != zeroblob(16)),
    workspace_id BLOB NOT NULL CHECK(length(workspace_id)=16),
    channel_kind INTEGER NOT NULL CHECK(channel_kind IN(0,1)),
    channel_participation_id BLOB CHECK(channel_participation_id IS NULL OR (length(channel_participation_id)=16 AND channel_participation_id != zeroblob(16))),
    author_kind INTEGER NOT NULL CHECK(author_kind IN(0,1,2,3,4)),
    author_participation_id BLOB CHECK(author_participation_id IS NULL OR (length(author_participation_id)=16 AND author_participation_id != zeroblob(16))),
    author_profile_id BLOB CHECK(author_profile_id IS NULL OR (length(author_profile_id)=16 AND author_profile_id != zeroblob(16))),
    author_participant_id BLOB CHECK(author_participant_id IS NULL OR (length(author_participant_id)=16 AND author_participant_id != zeroblob(16))),
    author_session_id BLOB CHECK(author_session_id IS NULL OR (length(author_session_id)=16 AND author_session_id != zeroblob(16))),
    author_display_name TEXT NOT NULL CHECK(length(CAST(author_display_name AS BLOB)) BETWEEN 1 AND 128),
    origin_kind INTEGER NOT NULL CHECK(origin_kind IN(0,1)),
    body TEXT NOT NULL CHECK(length(CAST(body AS BLOB)) BETWEEN 1 AND 16384),
    sequence INTEGER NOT NULL CHECK(sequence>=1),
    submitted_at_ms INTEGER NOT NULL CHECK(submitted_at_ms>=0),
    activity_id BLOB CHECK(activity_id IS NULL OR length(activity_id)=16),
    goal_id BLOB CHECK(goal_id IS NULL OR length(goal_id)=16),
    dag_revision INTEGER CHECK(dag_revision IS NULL OR dag_revision>=1),
    node_id BLOB CHECK(node_id IS NULL OR length(node_id)=16),
    provider_conversation_id TEXT CHECK(provider_conversation_id IS NULL OR length(CAST(provider_conversation_id AS BLOB)) BETWEEN 1 AND 512),
    provider_turn_id TEXT CHECK(provider_turn_id IS NULL OR length(CAST(provider_turn_id AS BLOB)) BETWEEN 1 AND 512),
    provider_source_kind INTEGER CHECK(provider_source_kind IS NULL OR provider_source_kind IN(0,1)),
    provider_source_profile_id BLOB CHECK(provider_source_profile_id IS NULL OR (length(provider_source_profile_id)=16 AND provider_source_profile_id != zeroblob(16))),
    provider_source_participation_id BLOB CHECK(provider_source_participation_id IS NULL OR (length(provider_source_participation_id)=16 AND provider_source_participation_id != zeroblob(16))),
    provider_source_label TEXT CHECK(provider_source_label IS NULL OR length(CAST(provider_source_label AS BLOB)) BETWEEN 1 AND 256),
    goal_created_at_ms INTEGER CHECK(goal_created_at_ms IS NULL OR (goal_id IS NOT NULL AND goal_created_at_ms>=0)),
    dag_base_goal_revision INTEGER CHECK(dag_base_goal_revision IS NULL OR (dag_revision IS NOT NULL AND dag_base_goal_revision>=1)),
    UNIQUE(workspace_id, sequence),
    UNIQUE(workspace_id, provider_conversation_id, provider_turn_id),
    CHECK((channel_kind=0 AND channel_participation_id IS NULL) OR (channel_kind=1 AND channel_participation_id IS NOT NULL)),
    CHECK((author_kind=0 AND author_participation_id IS NULL AND author_profile_id IS NULL AND author_participant_id IS NULL AND author_session_id IS NULL) OR (author_kind=1 AND author_participation_id IS NOT NULL AND author_profile_id IS NOT NULL AND author_participant_id IS NOT NULL AND author_session_id IS NOT NULL) OR (author_kind IN(2,3) AND author_participation_id IS NULL AND author_profile_id IS NULL AND author_participant_id IS NULL AND author_session_id IS NULL) OR (author_kind=4 AND author_participation_id IS NULL AND author_profile_id IS NULL AND author_participant_id IS NOT NULL AND author_session_id IS NOT NULL)),
    CHECK((origin_kind=0 AND provider_conversation_id IS NULL AND provider_turn_id IS NULL AND provider_source_kind IS NULL AND provider_source_profile_id IS NULL AND provider_source_participation_id IS NULL AND provider_source_label IS NULL) OR (origin_kind=1 AND provider_conversation_id IS NOT NULL AND provider_turn_id IS NOT NULL AND provider_source_kind IS NOT NULL)),
    CHECK((provider_source_kind=0 AND provider_source_profile_id IS NOT NULL AND provider_source_participation_id IS NOT NULL) OR (provider_source_kind=1 AND provider_source_profile_id IS NULL AND provider_source_participation_id IS NULL) OR provider_source_kind IS NULL),
    CHECK((goal_id IS NOT NULL) OR (dag_revision IS NULL AND node_id IS NULL)),
    CHECK(dag_revision IS NOT NULL OR node_id IS NULL)
);
";

/// The public conversation channel.  Team/review channels are intentionally
/// outside this bounded packet and can reuse the private channel primitives.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessageChannel {
    Workspace,
    Direct(WorkspaceParticipationId),
}

impl MessageChannel {
    fn kind(self) -> i64 {
        match self {
            Self::Workspace => 0,
            Self::Direct(_) => 1,
        }
    }

    fn participation_id(self) -> Option<WorkspaceParticipationId> {
        match self {
            Self::Workspace => None,
            Self::Direct(value) => Some(value),
        }
    }
}

/// Opaque Forge context attached to a public message.  Ingress validates that
/// each identifier belongs to the exact Workspace before calling persistence.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Default)]
pub struct MessageContext {
    activity_id: Option<ActivityId>,
    goal_id: Option<GoalId>,
    goal_created_at: Option<TimestampMillis>,
    dag_revision: Option<DagRevisionNumber>,
    dag_base_goal_revision: Option<GoalRevision>,
    node_id: Option<DagNodeId>,
}

impl MessageContext {
    /// Construct a context while enforcing Forge's Goal-generation, DAG-base,
    /// DAG and node shape. Persistence does not assert that identifiers exist.
    ///
    /// # Errors
    /// Rejects nil identifiers and invalid Goal-generation/DAG-base/node combinations.
    pub fn new(
        activity_id: Option<ActivityId>,
        goal_id: Option<GoalId>,
        goal_created_at: Option<TimestampMillis>,
        dag_revision: Option<DagRevisionNumber>,
        dag_base_goal_revision: Option<GoalRevision>,
        node_id: Option<DagNodeId>,
    ) -> Result<Self, OperationsError> {
        if activity_id.is_some_and(|value| value.into_uuid().is_nil())
            || goal_id.is_some_and(|value| value.into_uuid().is_nil())
            || node_id.is_some_and(|value| value.into_uuid().is_nil())
        {
            return Err(OperationsError::Conflict("message context identity"));
        }
        if goal_id.is_none()
            && (goal_created_at.is_some() || dag_revision.is_some() || node_id.is_some())
        {
            return Err(OperationsError::Conflict(
                "message context generation or DAG requires Goal",
            ));
        }
        if dag_revision.is_none() && dag_base_goal_revision.is_some() {
            return Err(OperationsError::Conflict(
                "message context base Goal revision requires DAG",
            ));
        }
        if dag_revision.is_none() && node_id.is_some() {
            return Err(OperationsError::Conflict(
                "message context node requires DAG",
            ));
        }
        Ok(Self {
            activity_id,
            goal_id,
            goal_created_at,
            dag_revision,
            dag_base_goal_revision,
            node_id,
        })
    }

    #[must_use]
    pub const fn activity_id(self) -> Option<ActivityId> {
        self.activity_id
    }

    #[must_use]
    pub const fn goal_id(self) -> Option<GoalId> {
        self.goal_id
    }

    #[must_use]
    pub const fn goal_created_at(self) -> Option<TimestampMillis> {
        self.goal_created_at
    }

    #[must_use]
    pub const fn dag_revision(self) -> Option<DagRevisionNumber> {
        self.dag_revision
    }

    #[must_use]
    pub const fn dag_base_goal_revision(self) -> Option<GoalRevision> {
        self.dag_base_goal_revision
    }

    #[must_use]
    pub const fn node_id(self) -> Option<DagNodeId> {
        self.node_id
    }

    fn validate(self) -> Result<Self, OperationsError> {
        Self::new(
            self.activity_id,
            self.goal_id,
            self.goal_created_at,
            self.dag_revision,
            self.dag_base_goal_revision,
            self.node_id,
        )
    }
}

/// History selection: a channel's aggregate conversation, or an exact
/// Goal-generation/DAG-base node thread across former and current recipients. Neither grants work.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum MessageReadScope {
    Channel(MessageChannel),
    Node(MessageContext),
}

impl MessageReadScope {
    fn validate(self) -> Result<Self, OperationsError> {
        if let Self::Node(context) = self {
            let context = context.validate()?;
            if context.activity_id().is_none()
                || context.goal_id().is_none()
                || context.goal_created_at().is_none()
                || context.dag_revision().is_none()
                || context.dag_base_goal_revision().is_none()
                || context.node_id().is_none()
            {
                return Err(OperationsError::Conflict("node message read scope"));
            }
        }
        Ok(self)
    }

    const fn channel(self) -> Option<MessageChannel> {
        match self {
            Self::Channel(channel) => Some(channel),
            Self::Node(_) => None,
        }
    }

    const fn context(self) -> Option<MessageContext> {
        match self {
            Self::Channel(_) => None,
            Self::Node(context) => Some(context),
        }
    }
}

/// Trusted native command for one internal public message append.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct AppendWorkspaceMessageCommand {
    pub message_id: MessageId,
    pub workspace_id: WorkspaceId,
    pub channel: MessageChannel,
    pub actor: OperationalActor,
    pub body: String,
    pub submitted_at: TimestampMillis,
    pub context: MessageContext,
}

/// Immutable source attribution for an incoming provider public turn.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ProviderMessageSource {
    Known {
        profile_id: AgentProfileId,
        participation_id: WorkspaceParticipationId,
        display_name: String,
    },
    Unknown {
        label: String,
    },
}

impl ProviderMessageSource {
    /// Construct known attribution with a bounded display snapshot.
    ///
    /// # Errors
    /// Rejects an empty or oversized display snapshot.
    pub fn known(
        profile_id: AgentProfileId,
        participation_id: WorkspaceParticipationId,
        display_name: String,
    ) -> Result<Self, OperationsError> {
        validate_display_name(&display_name)?;
        Ok(Self::Known {
            profile_id,
            participation_id,
            display_name,
        })
    }

    /// Construct explicit unknown attribution.  Unknown is a durable state,
    /// never an implicit operator or participant identity.
    ///
    /// # Errors
    /// Rejects an empty or oversized source label.
    pub fn unknown(label: String) -> Result<Self, OperationsError> {
        validate_source_label(&label)?;
        Ok(Self::Unknown { label })
    }

    fn display_name(&self) -> &str {
        match self {
            Self::Known { display_name, .. } => display_name,
            Self::Unknown { label } => label,
        }
    }
}

/// Identity and public snapshot of a message author.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MessageAuthor {
    Operator,
    System,
    Participant {
        participation_id: WorkspaceParticipationId,
        profile_id: Uuid,
        participant_id: Uuid,
        session_id: AgentSessionId,
    },
    NativeParticipant {
        participant_id: Uuid,
        session_id: AgentSessionId,
    },
    Provider {
        source: ProviderMessageSource,
    },
}

/// Whether a message was submitted internally or observed from a provider.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum MessageOrigin {
    Internal,
    Provider {
        provider_conversation_id: String,
        provider_turn_id: String,
        source: ProviderMessageSource,
    },
}

/// Durable public message record.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkspaceMessage {
    message_id: MessageId,
    workspace_id: WorkspaceId,
    channel: MessageChannel,
    author: MessageAuthor,
    author_display_name: String,
    origin: MessageOrigin,
    body: String,
    sequence: u64,
    submitted_at: TimestampMillis,
    context: MessageContext,
}

impl WorkspaceMessage {
    #[must_use]
    pub const fn message_id(&self) -> Uuid {
        self.message_id
    }

    #[must_use]
    pub const fn workspace_id(&self) -> WorkspaceId {
        self.workspace_id
    }

    #[must_use]
    pub const fn channel(&self) -> MessageChannel {
        self.channel
    }

    #[must_use]
    pub fn author(&self) -> &MessageAuthor {
        &self.author
    }

    #[must_use]
    pub fn author_display_name(&self) -> &str {
        &self.author_display_name
    }

    #[must_use]
    pub fn origin(&self) -> &MessageOrigin {
        &self.origin
    }

    #[must_use]
    pub fn body(&self) -> &str {
        &self.body
    }

    #[must_use]
    pub const fn sequence(&self) -> u64 {
        self.sequence
    }

    #[must_use]
    pub const fn submitted_at(&self) -> TimestampMillis {
        self.submitted_at
    }

    #[must_use]
    pub const fn context(&self) -> MessageContext {
        self.context
    }
}

/// Result of an idempotent message append.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MessageAppendOutcome {
    message: WorkspaceMessage,
    created: bool,
}

impl MessageAppendOutcome {
    #[must_use]
    pub fn message(&self) -> &WorkspaceMessage {
        &self.message
    }

    #[must_use]
    pub const fn created(&self) -> bool {
        self.created
    }
}

/// Stable bounded page of messages.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct MessagePage {
    messages: Vec<WorkspaceMessage>,
    next_cursor: Option<u64>,
    has_more: bool,
}

impl MessagePage {
    #[must_use]
    pub fn messages(&self) -> &[WorkspaceMessage] {
        &self.messages
    }

    #[must_use]
    pub const fn next_cursor(&self) -> Option<u64> {
        self.next_cursor
    }

    #[must_use]
    pub const fn has_more(&self) -> bool {
        self.has_more
    }
}

/// Provider outbox lifecycle.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum ProviderMessageState {
    Queued,
    EffectPending,
    Delivered,
    Failed,
    Unknown,
}

impl OperationsCatalog {
    /// Append an internal public Workspace message under a stable caller ID.
    ///
    /// Actor resolution and exact Workspace/import checks happen inside the
    /// immediate write transaction.  Exact replay returns the original row;
    /// changed actor, scope, body, context, or timestamp is rejected.
    ///
    /// # Errors
    /// Rejects unverified Workspaces, forged actors, malformed messages and
    /// changed replays, or returns durable SQLite failures.
    pub fn append_workspace_message(
        &mut self,
        command: AppendWorkspaceMessageCommand,
    ) -> Result<MessageAppendOutcome, OperationsError> {
        let message_id = command.message_id;
        let workspace_id = command.workspace_id;
        let transaction = self
            .connection
            .transaction_with_behavior(TransactionBehavior::Immediate)?;
        let outcome =
            append_workspace_message_in_transaction(&transaction, self.destination, command)?;
        transaction
            .commit()
            .map_err(|source| operation_commit_unconfirmed(workspace_id, message_id, source))?;
        Ok(outcome)
    }

    /// Read a stable sequence page for a channel or an exact node thread.
    /// Node scope includes messages delivered to prior and current recipients.
    ///
    /// # Errors
    /// Rejects an unverified Workspace, invalid channel or page bound, or
    /// returns malformed stored rows and SQLite failures.
    pub fn read_workspace_messages(
        &self,
        workspace_id: WorkspaceId,
        scope: MessageReadScope,
        after_sequence: Option<u64>,
        limit: usize,
    ) -> Result<MessagePage, OperationsError> {
        validate_page_limit(limit)?;
        let scope = scope.validate()?;
        let context = scope.context();
        let channel = scope.channel();
        let transaction = self.connection.unchecked_transaction()?;
        require_verified_workspace(&transaction, workspace_id, self.destination)?;
        if let Some(channel) = channel {
            validate_channel(&transaction, workspace_id, channel)?;
        }
        let requested_after = match after_sequence {
            Some(value) => signed_counter(value)?,
            None => 0,
        };
        let sql_limit =
            i64::try_from(limit + 1).map_err(|_| OperationsError::Bounds("message page limit"))?;
        let channel_participation = channel
            .and_then(MessageChannel::participation_id)
            .map(|value| value.into_uuid().into_bytes().to_vec());
        let context_activity = context
            .and_then(MessageContext::activity_id)
            .map(|id| id.into_uuid().into_bytes().to_vec());
        let context_goal = context
            .and_then(MessageContext::goal_id)
            .map(|id| id.into_uuid().into_bytes().to_vec());
        let context_dag_revision = context
            .and_then(MessageContext::dag_revision)
            .map(DagRevisionNumber::get);
        let context_node = context
            .and_then(MessageContext::node_id)
            .map(|id| id.into_uuid().into_bytes().to_vec());
        let context_goal_created_at = context
            .and_then(MessageContext::goal_created_at)
            .map(TimestampMillis::get);
        let context_dag_base_goal_revision = context
            .and_then(MessageContext::dag_base_goal_revision)
            .map(GoalRevision::get);
        let mut messages = {
            let mut statement = transaction.prepare(
                "SELECT substr(message_id,1,17),substr(workspace_id,1,17),channel_kind,substr(channel_participation_id,1,17),author_kind,substr(author_participation_id,1,17),substr(author_profile_id,1,17),substr(author_participant_id,1,17),substr(author_session_id,1,17),substr(CAST(author_display_name AS BLOB),1,129),origin_kind,substr(CAST(body AS BLOB),1,16385),sequence,submitted_at_ms,substr(activity_id,1,17),substr(goal_id,1,17),dag_revision,substr(node_id,1,17),substr(CAST(provider_conversation_id AS BLOB),1,513),substr(CAST(provider_turn_id AS BLOB),1,513),provider_source_kind,substr(provider_source_profile_id,1,17),substr(provider_source_participation_id,1,17),substr(CAST(provider_source_label AS BLOB),1,257),goal_created_at_ms,dag_base_goal_revision FROM ops_workspace_messages WHERE workspace_id=?1 AND ((?2 IS NOT NULL AND channel_kind=?2 AND channel_participation_id IS ?3) OR (?2 IS NULL AND activity_id IS ?4 AND goal_id IS ?5 AND dag_revision IS ?6 AND node_id IS ?7 AND goal_created_at_ms IS ?8 AND dag_base_goal_revision IS ?9)) AND sequence>?10 ORDER BY sequence ASC LIMIT ?11",
            )?;
            let rows = statement.query_map(
                params![
                    workspace_id.into_uuid().as_bytes(),
                    channel.map(MessageChannel::kind),
                    channel_participation,
                    context_activity,
                    context_goal,
                    context_dag_revision,
                    context_node,
                    context_goal_created_at,
                    context_dag_base_goal_revision,
                    requested_after,
                    sql_limit,
                ],
                decode_message_row,
            )?;
            let mut values = Vec::with_capacity(limit);
            for row in rows {
                values.push(row?);
            }
            values
        };
        let has_more = messages.len() > limit;
        if has_more {
            messages.pop();
        }
        let next_cursor = has_more
            .then(|| messages.last().map(WorkspaceMessage::sequence))
            .flatten();
        catalog_commit_read(transaction, self.destination)?;
        Ok(MessagePage {
            messages,
            next_cursor,
            has_more,
        })
    }

    /// Read the latest bounded messages for a channel or exact node thread.
    /// Scope and an optional exclusive older cursor are applied before limiting.
    /// Returned messages are ascending by durable sequence. When `has_more` is true, `next_cursor` is the oldest sequence retained in this page;
    /// it is the exclusive upper-bound cursor for an older-page reader.
    /// `before_sequence` must be positive and fit the persisted signed sequence range.
    ///
    /// This read does not change the existing `after_sequence` semantics of
    /// [`Self::read_workspace_messages`].
    ///
    /// # Errors
    /// Rejects an unverified Workspace, invalid channel or page bound, or
    /// returns malformed stored rows and SQLite failures.
    pub fn workspace_messages_latest(
        &self,
        workspace_id: WorkspaceId,
        scope: MessageReadScope,
        before_sequence: Option<u64>,
        limit: usize,
    ) -> Result<MessagePage, OperationsError> {
        validate_page_limit(limit)?;
        let scope = scope.validate()?;
        let before_sequence = before_sequence
            .map(|cursor| {
                if cursor == 0 {
                    return Err(OperationsError::Conflict("message latest cursor"));
                }
                signed_counter(cursor)
            })
            .transpose()?;
        let context = scope.context();
        let channel = scope.channel();
        let transaction = self.connection.unchecked_transaction()?;
        require_verified_workspace(&transaction, workspace_id, self.destination)?;
        if let Some(channel) = channel {
            validate_channel(&transaction, workspace_id, channel)?;
        }
        let sql_limit =
            i64::try_from(limit + 1).map_err(|_| OperationsError::Bounds("message page limit"))?;
        let channel_participation = channel
            .and_then(MessageChannel::participation_id)
            .map(|value| value.into_uuid().into_bytes().to_vec());
        let context_activity = context
            .and_then(MessageContext::activity_id)
            .map(|id| id.into_uuid().into_bytes().to_vec());
        let context_goal = context
            .and_then(MessageContext::goal_id)
            .map(|id| id.into_uuid().into_bytes().to_vec());
        let context_dag_revision = context
            .and_then(MessageContext::dag_revision)
            .map(DagRevisionNumber::get);
        let context_node = context
            .and_then(MessageContext::node_id)
            .map(|id| id.into_uuid().into_bytes().to_vec());
        let context_goal_created_at = context
            .and_then(MessageContext::goal_created_at)
            .map(TimestampMillis::get);
        let context_dag_base_goal_revision = context
            .and_then(MessageContext::dag_base_goal_revision)
            .map(GoalRevision::get);
        let mut messages = {
            let mut statement = transaction.prepare(
                "SELECT substr(message_id,1,17),substr(workspace_id,1,17),channel_kind,substr(channel_participation_id,1,17),author_kind,substr(author_participation_id,1,17),substr(author_profile_id,1,17),substr(author_participant_id,1,17),substr(author_session_id,1,17),substr(CAST(author_display_name AS BLOB),1,129),origin_kind,substr(CAST(body AS BLOB),1,16385),sequence,submitted_at_ms,substr(activity_id,1,17),substr(goal_id,1,17),dag_revision,substr(node_id,1,17),substr(CAST(provider_conversation_id AS BLOB),1,513),substr(CAST(provider_turn_id AS BLOB),1,513),provider_source_kind,substr(provider_source_profile_id,1,17),substr(provider_source_participation_id,1,17),substr(CAST(provider_source_label AS BLOB),1,257),goal_created_at_ms,dag_base_goal_revision FROM ops_workspace_messages WHERE workspace_id=?1 AND ((?2 IS NOT NULL AND channel_kind=?2 AND channel_participation_id IS ?3) OR (?2 IS NULL AND activity_id IS ?4 AND goal_id IS ?5 AND dag_revision IS ?6 AND node_id IS ?7 AND goal_created_at_ms IS ?8 AND dag_base_goal_revision IS ?9)) AND (?10 IS NULL OR sequence<?10) ORDER BY sequence DESC LIMIT ?11",
            )?;
            let rows = statement.query_map(
                params![
                    workspace_id.into_uuid().as_bytes(),
                    channel.map(MessageChannel::kind),
                    channel_participation,
                    context_activity,
                    context_goal,
                    context_dag_revision,
                    context_node,
                    context_goal_created_at,
                    context_dag_base_goal_revision,
                    before_sequence,
                    sql_limit,
                ],
                decode_message_row,
            )?;
            let mut values = Vec::with_capacity(limit + 1);
            for row in rows {
                values.push(row?);
            }
            values
        };
        let has_more = messages.len() > limit;
        if has_more {
            messages.pop();
        }
        messages.reverse();
        let next_cursor = has_more
            .then(|| messages.first().map(WorkspaceMessage::sequence))
            .flatten();
        catalog_commit_read(transaction, self.destination)?;
        Ok(MessagePage {
            messages,
            next_cursor,
            has_more,
        })
    }

    /// Read one exact message by its caller-stable identity.
    ///
    /// # Errors
    /// Rejects a nil identity, an unverified stored Workspace, malformed rows,
    /// or SQLite failures.
    pub fn workspace_message(
        &self,
        message_id: MessageId,
    ) -> Result<Option<WorkspaceMessage>, OperationsError> {
        validate_message_id(message_id)?;
        let transaction = self.connection.unchecked_transaction()?;
        let message = load_message(&transaction, message_id)?;
        if let Some(message) = &message {
            require_verified_workspace(&transaction, message.workspace_id, self.destination)?;
        }
        catalog_commit_read(transaction, self.destination)?;
        Ok(message)
    }
}

fn append_workspace_message_in_transaction(
    transaction: &Transaction<'_>,
    destination: Uuid,
    command: AppendWorkspaceMessageCommand,
) -> Result<MessageAppendOutcome, OperationsError> {
    let AppendWorkspaceMessageCommand {
        message_id,
        workspace_id,
        channel,
        actor,
        body,
        submitted_at,
        context,
    } = command;
    validate_message_id(message_id)?;
    validate_body(&body)?;
    let context = context.validate()?;
    require_verified_workspace(transaction, workspace_id, destination)?;
    validate_channel(transaction, workspace_id, channel)?;
    let resolved = resolve_actor(transaction, workspace_id, actor)?;
    if let Some(existing) = load_message(transaction, message_id)? {
        ensure_replay_scope(&existing, workspace_id, channel)?;
        ensure_replay_internal(&existing, &resolved, &body, submitted_at, context)?;
        return Ok(MessageAppendOutcome {
            message: existing,
            created: false,
        });
    }

    let sequence = next_sequence(transaction, workspace_id)?;
    insert_internal_message(
        transaction,
        message_id,
        workspace_id,
        channel,
        &resolved,
        &body,
        sequence,
        submitted_at,
        context,
    )?;
    let message = load_message(transaction, message_id)?
        .ok_or(OperationsError::Corrupt("workspace message insert"))?;
    Ok(MessageAppendOutcome {
        message,
        created: true,
    })
}
/// Schema hooks are intentionally exposed for Main's catalog integration.
pub(crate) const fn schema_objects() -> &'static [(&'static str, &'static str, &'static str)] {
    &[("table", "ops_workspace_messages", WORKSPACE_MESSAGES_SQL)]
}

/// Create the Workspace messages table in an already initialized Operations
/// catalog.
pub(crate) fn create_schema(connection: &Connection) -> Result<(), OperationsError> {
    for &(_, _, sql) in schema_objects() {
        connection.execute_batch(sql)?;
    }
    Ok(())
}

fn operation_commit_unconfirmed(
    workspace_id: WorkspaceId,
    request_id: Uuid,
    source: crate::pg_db::Error,
) -> OperationsError {
    OperationsError::OperationCommitUnconfirmed {
        workspace_id,
        request_id,
        source,
    }
}

fn catalog_commit_read(
    transaction: Transaction<'_>,
    destination: Uuid,
) -> Result<(), OperationsError> {
    crate::catalog::commit_read(transaction, destination)
}

pub(crate) fn require_verified_workspace(
    connection: &Connection,
    workspace_id: WorkspaceId,
    destination: Uuid,
) -> Result<(), OperationsError> {
    validate_workspace_id(workspace_id)?;
    let verified: bool = connection.query_row(
        "SELECT EXISTS(SELECT 1 FROM ops_imports WHERE workspace_id=?1 AND destination_id=?2 AND phase=2)",
        params![workspace_id.into_uuid().as_bytes(), destination.as_bytes()],
        |row| row.get(0),
    )?;
    if verified {
        Ok(())
    } else {
        Err(OperationsError::Conflict(
            "Workspace import is not Verified",
        ))
    }
}

fn validate_channel(
    connection: &Connection,
    workspace_id: WorkspaceId,
    channel: MessageChannel,
) -> Result<(), OperationsError> {
    if let Some(participation_id) = channel.participation_id() {
        let present: bool = connection.query_row(
            "SELECT EXISTS(SELECT 1 FROM ops_workspace_participations WHERE workspace_id=?1 AND participation_id=?2)",
            params![
                workspace_id.into_uuid().as_bytes(),
                participation_id.into_uuid().as_bytes(),
            ],
            |row| row.get(0),
        )?;
        if !present {
            return Err(OperationsError::Conflict(
                "message Direct recipient Workspace",
            ));
        }
    }
    Ok(())
}

fn validate_message_id(value: Uuid) -> Result<(), OperationsError> {
    if value.is_nil() {
        Err(OperationsError::Conflict("workspace message identity"))
    } else {
        Ok(())
    }
}

fn validate_workspace_id(value: WorkspaceId) -> Result<(), OperationsError> {
    if value.into_uuid().is_nil() {
        Err(OperationsError::Conflict("Workspace identity"))
    } else {
        Ok(())
    }
}

fn validate_body(value: &str) -> Result<(), OperationsError> {
    let bytes = value.len();
    if bytes == 0 || bytes > MAX_MESSAGE_BODY_BYTES {
        return Err(OperationsError::Bounds("message body"));
    }
    Ok(())
}

/// Validate the raw chat text before route selection or effect admission.
/// Formatted provider payloads retain their separate owner validation.
///
/// # Errors
/// Rejects empty text and the existing raw-text or encoded JSON byte bounds.
pub fn validate_chat_text(value: &str) -> Result<(), OperationsError> {
    if value.trim().is_empty() {
        return Err(OperationsError::Bounds("chat text"));
    }
    validate_body(value)?;
    if serde_json::to_vec(value)?.len() > MAX_PROVIDER_MESSAGE_JSON_BYTES {
        return Err(OperationsError::Bounds("chat JSON text"));
    }
    Ok(())
}

fn validate_display_name(value: &str) -> Result<(), OperationsError> {
    if value.is_empty() || value.len() > MAX_DISPLAY_NAME_BYTES {
        Err(OperationsError::Bounds("message display name"))
    } else {
        Ok(())
    }
}

fn validate_source_label(value: &str) -> Result<(), OperationsError> {
    if value.is_empty() || value.len() > MAX_PROVIDER_SOURCE_LABEL_BYTES {
        Err(OperationsError::Bounds("provider source label"))
    } else {
        Ok(())
    }
}

fn validate_page_limit(limit: usize) -> Result<(), OperationsError> {
    if (1..=MAX_MESSAGE_PAGE_SIZE).contains(&limit) {
        Ok(())
    } else {
        Err(OperationsError::Bounds("message page limit"))
    }
}

fn signed_counter(value: u64) -> Result<i64, OperationsError> {
    i64::try_from(value).map_err(|_| OperationsError::Bounds("message sequence cursor"))
}

fn next_sequence(
    connection: &Connection,
    workspace_id: WorkspaceId,
) -> Result<u64, OperationsError> {
    let current: i64 = connection.query_row(
        "SELECT COALESCE(MAX(sequence),0) FROM ops_workspace_messages WHERE workspace_id=?1",
        params![workspace_id.into_uuid().as_bytes()],
        |row| row.get(0),
    )?;
    let current =
        u64::try_from(current).map_err(|_| OperationsError::Corrupt("message sequence"))?;
    current
        .checked_add(1)
        .ok_or(OperationsError::Bounds("message sequence"))
}

fn ensure_replay_scope(
    existing: &WorkspaceMessage,
    workspace_id: WorkspaceId,
    channel: MessageChannel,
) -> Result<(), OperationsError> {
    if existing.workspace_id == workspace_id && existing.channel == channel {
        Ok(())
    } else {
        Err(OperationsError::Conflict("workspace message replay scope"))
    }
}

fn ensure_replay_internal(
    existing: &WorkspaceMessage,
    actor: &ResolvedOperationalActor,
    body: &str,
    submitted_at: TimestampMillis,
    context: MessageContext,
) -> Result<(), OperationsError> {
    if !matches!(existing.origin, MessageOrigin::Internal)
        || existing.body != body
        || existing.submitted_at != submitted_at
        || existing.context != context
        || !author_matches_resolved(&existing.author, actor)
    {
        return Err(OperationsError::Conflict(
            "workspace message replay changed",
        ));
    }
    Ok(())
}
fn author_matches_resolved(author: &MessageAuthor, resolved: &ResolvedOperationalActor) -> bool {
    match (author, resolved) {
        (MessageAuthor::Operator, ResolvedOperationalActor::Operator { .. }) => true,
        (
            MessageAuthor::Participant {
                participation_id,
                profile_id,
                participant_id,
                session_id,
            },
            ResolvedOperationalActor::ProfileParticipant {
                participation_id: resolved_participation,
                profile_id: resolved_profile,
                participant_id: resolved_participant,
                session_id: resolved_session,
                ..
            },
        ) => {
            participation_id == resolved_participation
                && profile_id == resolved_profile
                && participant_id == resolved_participant
                && session_id == resolved_session
        }
        (
            MessageAuthor::NativeParticipant {
                participant_id,
                session_id,
            },
            ResolvedOperationalActor::NativeParticipant {
                participant_id: resolved_participant,
                session_id: resolved_session,
                ..
            },
        ) => participant_id == resolved_participant && session_id == resolved_session,
        _ => false,
    }
}

#[allow(clippy::too_many_arguments)]
fn insert_internal_message(
    transaction: &Transaction<'_>,
    message_id: MessageId,
    workspace_id: WorkspaceId,
    channel: MessageChannel,
    actor: &ResolvedOperationalActor,
    body: &str,
    sequence: u64,
    submitted_at: TimestampMillis,
    context: MessageContext,
) -> Result<(), OperationsError> {
    let (author_kind, participation_id, profile_id, participant_id, session_id) = match actor {
        ResolvedOperationalActor::Operator { .. } => (0, None, None, None, None),
        ResolvedOperationalActor::ProfileParticipant {
            participation_id,
            profile_id,
            participant_id,
            session_id,
            ..
        } => (
            1,
            Some(participation_id.into_uuid().into_bytes().to_vec()),
            Some(profile_id.into_bytes().to_vec()),
            Some(participant_id.into_bytes().to_vec()),
            Some(session_id.into_uuid().into_bytes().to_vec()),
        ),
        ResolvedOperationalActor::NativeParticipant {
            participant_id,
            session_id,
            ..
        } => (
            4,
            None,
            None,
            Some(participant_id.into_bytes().to_vec()),
            Some(session_id.into_uuid().into_bytes().to_vec()),
        ),
    };
    transaction.execute(
        "INSERT INTO ops_workspace_messages(message_id,workspace_id,channel_kind,channel_participation_id,author_kind,author_participation_id,author_profile_id,author_participant_id,author_session_id,author_display_name,origin_kind,body,sequence,submitted_at_ms,activity_id,goal_id,dag_revision,node_id,provider_conversation_id,provider_turn_id,provider_source_kind,provider_source_profile_id,provider_source_participation_id,provider_source_label,goal_created_at_ms,dag_base_goal_revision) VALUES(?1,?2,?3,?4,?5,?6,?7,?8,?9,?10,0,?11,?12,?13,?14,?15,?16,?17,NULL,NULL,NULL,NULL,NULL,NULL,?18,?19)",
        params![
            message_id.as_bytes(),
            workspace_id.into_uuid().as_bytes(),
            channel.kind(),
            channel.participation_id().map(|value| value.into_uuid().into_bytes().to_vec()),
            author_kind,
            participation_id,
            profile_id,
            participant_id,
            session_id,
            actor.display_name(),
            body,
            signed_counter(sequence)?,
            submitted_at.get(),
            context.activity_id.map(|value| value.into_uuid().into_bytes().to_vec()),
            context.goal_id.map(|value| value.into_uuid().into_bytes().to_vec()),
            context.dag_revision.map(DagRevisionNumber::get),
            context.node_id.map(|value| value.into_uuid().into_bytes().to_vec()),
            context.goal_created_at.map(TimestampMillis::get),
            context.dag_base_goal_revision.map(GoalRevision::get),
        ],
    )?;
    Ok(())
}

#[allow(clippy::too_many_arguments)]
fn load_message(
    connection: &Connection,
    message_id: MessageId,
) -> Result<Option<WorkspaceMessage>, OperationsError> {
    Ok(connection
        .query_row(
            "SELECT substr(message_id,1,17),substr(workspace_id,1,17),channel_kind,substr(channel_participation_id,1,17),author_kind,substr(author_participation_id,1,17),substr(author_profile_id,1,17),substr(author_participant_id,1,17),substr(author_session_id,1,17),substr(CAST(author_display_name AS BLOB),1,129),origin_kind,substr(CAST(body AS BLOB),1,16385),sequence,submitted_at_ms,substr(activity_id,1,17),substr(goal_id,1,17),dag_revision,substr(node_id,1,17),substr(CAST(provider_conversation_id AS BLOB),1,513),substr(CAST(provider_turn_id AS BLOB),1,513),provider_source_kind,substr(provider_source_profile_id,1,17),substr(provider_source_participation_id,1,17),substr(CAST(provider_source_label AS BLOB),1,257),goal_created_at_ms,dag_base_goal_revision FROM ops_workspace_messages WHERE message_id=?1",
            params![message_id.as_bytes()],
            decode_message_row,
        )
        .optional()?)
}

#[allow(clippy::too_many_lines)]
fn decode_message_row(row: &crate::pg_db::Row<'_>) -> crate::pg_db::Result<WorkspaceMessage> {
    let message_id = decode_uuid(row.get(0)?, "message id")?;
    let workspace_id = WorkspaceId::from_uuid(decode_uuid(row.get(1)?, "workspace id")?);
    let channel_kind: i64 = row.get(2)?;
    let channel_participation = row
        .get::<_, Option<Vec<u8>>>(3)?
        .map(|value| {
            WorkspaceParticipationId::from_uuid(decode_uuid(value, "channel participation")?)
                .map_err(to_sqlite_error)
        })
        .transpose()?;
    let channel = match (channel_kind, channel_participation) {
        (0, None) => MessageChannel::Workspace,
        (1, Some(participation)) => MessageChannel::Direct(participation),
        _ => return Err(to_sqlite_error(OperationsError::Corrupt("message channel"))),
    };
    let author_kind: i64 = row.get(4)?;
    let author_participation = row
        .get::<_, Option<Vec<u8>>>(5)?
        .map(|value| {
            WorkspaceParticipationId::from_uuid(decode_uuid(value, "author participation")?)
                .map_err(to_sqlite_error)
        })
        .transpose()?;
    let author_profile = row
        .get::<_, Option<Vec<u8>>>(6)?
        .map(|value| decode_uuid(value, "author profile"))
        .transpose()?;
    let author_participant = row
        .get::<_, Option<Vec<u8>>>(7)?
        .map(|value| decode_uuid(value, "author participant"))
        .transpose()?;
    let author_session = row
        .get::<_, Option<Vec<u8>>>(8)?
        .map(|value| decode_uuid(value, "author session").map(AgentSessionId::from_uuid))
        .transpose()?;
    let author_display_name = decode_string(row.get(9)?, "author display name")?;
    validate_display_name(&author_display_name).map_err(to_sqlite_error)?;
    let origin_kind: i64 = row.get(10)?;
    let body = decode_string(row.get(11)?, "message body")?;
    validate_body(&body).map_err(to_sqlite_error)?;
    let sequence = decode_counter(row.get(12)?, "message sequence")?;
    let submitted_at = TimestampMillis::new(row.get(13)?)
        .map_err(|_| to_sqlite_error(OperationsError::Corrupt("message submitted time")))?;
    let activity_id = row
        .get::<_, Option<Vec<u8>>>(14)?
        .map(|value| decode_uuid(value, "message activity").map(ActivityId::from_uuid))
        .transpose()?;
    let goal_id = row
        .get::<_, Option<Vec<u8>>>(15)?
        .map(|value| decode_uuid(value, "message goal").map(GoalId::from_uuid))
        .transpose()?;
    let goal_created_at = row
        .get::<_, Option<i64>>(24)?
        .map(|value| {
            TimestampMillis::new(value)
                .map_err(|_| to_sqlite_error(OperationsError::Corrupt("message Goal generation")))
        })
        .transpose()?;
    let dag_revision = row
        .get::<_, Option<i64>>(16)?
        .map(|value| {
            DagRevisionNumber::new(value)
                .map_err(|_| to_sqlite_error(OperationsError::Corrupt("message DAG revision")))
        })
        .transpose()?;
    let node_id = row
        .get::<_, Option<Vec<u8>>>(17)?
        .map(|value| decode_uuid(value, "message node").map(DagNodeId::from_uuid))
        .transpose()?;
    let dag_base_goal_revision = row
        .get::<_, Option<i64>>(25)?
        .map(|value| {
            GoalRevision::new(value).map_err(|_| {
                to_sqlite_error(OperationsError::Corrupt("message DAG base Goal revision"))
            })
        })
        .transpose()?;
    let context = MessageContext::new(
        activity_id,
        goal_id,
        goal_created_at,
        dag_revision,
        dag_base_goal_revision,
        node_id,
    )
    .map_err(to_sqlite_error)?;
    let provider_conversation_id = row
        .get::<_, Option<Vec<u8>>>(18)?
        .map(|value| decode_string(value, "provider conversation"))
        .transpose()?;
    let provider_turn_id = row
        .get::<_, Option<Vec<u8>>>(19)?
        .map(|value| decode_string(value, "provider turn"))
        .transpose()?;
    let provider_source_kind = row.get::<_, Option<i64>>(20)?;
    let provider_source_profile = row
        .get::<_, Option<Vec<u8>>>(21)?
        .map(|value| {
            AgentProfileId::from_uuid(decode_uuid(value, "provider source profile")?)
                .map_err(|_| to_sqlite_error(OperationsError::Corrupt("provider source profile")))
        })
        .transpose()?;
    let provider_source_participation = row
        .get::<_, Option<Vec<u8>>>(22)?
        .map(|value| {
            WorkspaceParticipationId::from_uuid(decode_uuid(
                value,
                "provider source participation",
            )?)
            .map_err(to_sqlite_error)
        })
        .transpose()?;
    let provider_source_label = row
        .get::<_, Option<Vec<u8>>>(23)?
        .map(|value| decode_string(value, "provider source label"))
        .transpose()?;
    let source = decode_source(
        provider_source_kind,
        provider_source_profile,
        provider_source_participation,
        provider_source_label,
    )?;
    if let Some(source) = &source
        && source.display_name() != author_display_name
    {
        return Err(to_sqlite_error(OperationsError::Corrupt(
            "provider author display snapshot",
        )));
    }
    let author = match author_kind {
        0 if author_participation.is_none()
            && author_profile.is_none()
            && author_participant.is_none()
            && author_session.is_none() =>
        {
            MessageAuthor::Operator
        }
        3 if author_participation.is_none()
            && author_profile.is_none()
            && author_participant.is_none()
            && author_session.is_none()
            && author_display_name == "System" =>
        {
            MessageAuthor::System
        }
        1 => MessageAuthor::Participant {
            participation_id: author_participation
                .ok_or_else(|| to_sqlite_error(OperationsError::Corrupt("author participation")))?,
            profile_id: author_profile
                .ok_or_else(|| to_sqlite_error(OperationsError::Corrupt("author profile")))?,
            participant_id: author_participant
                .ok_or_else(|| to_sqlite_error(OperationsError::Corrupt("author participant")))?,
            session_id: author_session
                .ok_or_else(|| to_sqlite_error(OperationsError::Corrupt("author session")))?,
        },
        4 if author_participation.is_none()
            && author_profile.is_none()
            && author_participant.is_some()
            && author_session.is_some() =>
        {
            MessageAuthor::NativeParticipant {
                participant_id: author_participant.ok_or_else(|| {
                    to_sqlite_error(OperationsError::Corrupt("author participant"))
                })?,
                session_id: author_session
                    .ok_or_else(|| to_sqlite_error(OperationsError::Corrupt("author session")))?,
            }
        }
        2 if author_participation.is_none()
            && author_profile.is_none()
            && author_participant.is_none()
            && author_session.is_none() =>
        {
            MessageAuthor::Provider {
                source: source.clone().ok_or_else(|| {
                    to_sqlite_error(OperationsError::Corrupt("provider author source"))
                })?,
            }
        }
        _ => return Err(to_sqlite_error(OperationsError::Corrupt("message author"))),
    };
    let origin = match origin_kind {
        0 if provider_conversation_id.is_none()
            && provider_turn_id.is_none()
            && source.is_none() =>
        {
            MessageOrigin::Internal
        }
        1 => MessageOrigin::Provider {
            provider_conversation_id: provider_conversation_id.ok_or_else(|| {
                to_sqlite_error(OperationsError::Corrupt("provider conversation"))
            })?,
            provider_turn_id: provider_turn_id
                .ok_or_else(|| to_sqlite_error(OperationsError::Corrupt("provider turn")))?,
            source: source
                .ok_or_else(|| to_sqlite_error(OperationsError::Corrupt("provider source")))?,
        },
        _ => return Err(to_sqlite_error(OperationsError::Corrupt("message origin"))),
    };
    Ok(WorkspaceMessage {
        message_id,
        workspace_id,
        channel,
        author,
        author_display_name,
        origin,
        body,
        sequence,
        submitted_at,
        context,
    })
}

fn decode_source(
    kind: Option<i64>,
    profile_id: Option<AgentProfileId>,
    participation_id: Option<WorkspaceParticipationId>,
    label: Option<String>,
) -> crate::pg_db::Result<Option<ProviderMessageSource>> {
    match (kind, profile_id, participation_id, label) {
        (None, None, None, None) => Ok(None),
        (Some(0), Some(profile_id), Some(participation_id), Some(label)) => {
            Ok(Some(ProviderMessageSource::Known {
                profile_id,
                participation_id,
                display_name: label,
            }))
        }
        (Some(1), None, None, Some(label)) => Ok(Some(ProviderMessageSource::Unknown { label })),
        _ => Err(to_sqlite_error(OperationsError::Corrupt(
            "provider source shape",
        ))),
    }
}

fn decode_uuid(value: Vec<u8>, field: &'static str) -> crate::pg_db::Result<Uuid> {
    let bytes: [u8; 16] = value
        .try_into()
        .map_err(|_| to_sqlite_error(OperationsError::Corrupt(field)))?;
    let value = Uuid::from_bytes(bytes);
    if value.is_nil() {
        return Err(to_sqlite_error(OperationsError::Corrupt(field)));
    }
    Ok(value)
}

fn decode_string(value: Vec<u8>, field: &'static str) -> crate::pg_db::Result<String> {
    String::from_utf8(value).map_err(|_| to_sqlite_error(OperationsError::Corrupt(field)))
}

fn decode_counter(value: i64, field: &'static str) -> crate::pg_db::Result<u64> {
    u64::try_from(value)
        .ok()
        .filter(|value| *value > 0)
        .ok_or_else(|| to_sqlite_error(OperationsError::Corrupt(field)))
}

fn to_sqlite_error(error: OperationsError) -> crate::pg_db::Error {
    crate::pg_db::Error::ToSqlConversionFailure(Box::new(error))
}

#[cfg(test)]
mod tests {
    use std::error::Error;
    use std::fs;

    use forge_domain::{TimestampMillis, WorkspaceId};
    use heterarchy_orchestration_sessions::AgentProfileId;
    use crate::pg_db::params;

    use super::*;

    struct Fixture {
        catalog: OperationsCatalog,
        path: std::path::PathBuf,
        destination: Uuid,
        workspace: WorkspaceId,
        participation_id: WorkspaceParticipationId,
    }

    impl Fixture {
        fn cleanup(self) {
            drop(self.catalog);
            let _ = fs::remove_file(self.path);
        }
    }

    fn fixture() -> Result<Fixture, Box<dyn Error>> {
        let destination = Uuid::now_v7();
        let workspace = WorkspaceId::from_uuid(Uuid::now_v7());
        let profile_id = AgentProfileId::from_uuid(Uuid::now_v7())?;
        let participation_id = WorkspaceParticipationId::from_uuid(Uuid::now_v7())?;
        let path = std::env::temp_dir().join(format!("operational-messages-{}", Uuid::now_v7()));
        let catalog = OperationsCatalog::open(&path, destination)?;
        catalog.connection.execute(
            "INSERT INTO ops_imports(migration_id,workspace_id,destination_id,source_revision,phase,next_cursor,page_count,record_count,import_digest,verified_pages,verify_digest) VALUES(?1,?2,?3,1,2,NULL,5,0,?4,5,?4)",
            params![
                Uuid::now_v7().as_bytes(),
                workspace.into_uuid().as_bytes(),
                destination.as_bytes(),
                [0_u8; 32].as_slice(),
            ],
        )?;
        catalog.connection.execute(
            "INSERT INTO ops_workspace_participations(workspace_id,agent_profile_id,participation_id,created_at_ms,revision) VALUES(?1,?2,?3,0,1)",
            params![
                workspace.into_uuid().as_bytes(),
                profile_id.into_uuid().as_bytes(),
                participation_id.into_uuid().as_bytes(),
            ],
        )?;
        Ok(Fixture {
            catalog,
            path,
            destination,
            workspace,
            participation_id,
        })
    }

    fn time(value: i64) -> Result<TimestampMillis, OperationsError> {
        TimestampMillis::new(value).map_err(|_| OperationsError::Bounds("test timestamp"))
    }

    fn append(
        catalog: &mut OperationsCatalog,
        workspace: WorkspaceId,
        message_id: MessageId,
        body: &str,
        submitted_at: i64,
    ) -> Result<MessageAppendOutcome, OperationsError> {
        append_with_context(
            catalog,
            workspace,
            message_id,
            body,
            MessageChannel::Workspace,
            MessageContext::default(),
            submitted_at,
        )
    }

    fn append_with_context(
        catalog: &mut OperationsCatalog,
        workspace: WorkspaceId,
        message_id: MessageId,
        body: &str,
        channel: MessageChannel,
        context: MessageContext,
        submitted_at: i64,
    ) -> Result<MessageAppendOutcome, OperationsError> {
        catalog.append_workspace_message(AppendWorkspaceMessageCommand {
            message_id,
            workspace_id: workspace,
            channel,
            actor: OperationalActor::LocalOperator,
            body: body.to_owned(),
            submitted_at: time(submitted_at)?,
            context,
        })
    }

    #[test]
    fn append_replay_and_reopen_round_trip() -> Result<(), Box<dyn Error>> {
        let mut fixture = fixture()?;
        let message_id = Uuid::now_v7();
        let first = append(
            &mut fixture.catalog,
            fixture.workspace,
            message_id,
            "hello",
            10,
        )?;
        assert!(first.created());
        let replay = append(
            &mut fixture.catalog,
            fixture.workspace,
            message_id,
            "hello",
            10,
        )?;
        assert!(!replay.created());
        assert_eq!(replay.message(), first.message());
        drop(fixture.catalog);
        let reopened = OperationsCatalog::open(&fixture.path, fixture.destination)?;
        let stored = reopened
            .workspace_message(message_id)?
            .ok_or("message missing")?;
        assert_eq!(stored.body(), "hello");
        assert_eq!(stored.sequence(), 1);
        drop(reopened);
        let _ = fs::remove_file(fixture.path);
        Ok(())
    }

    #[test]
    fn changed_replay_and_direct_scope_are_rejected() -> Result<(), Box<dyn Error>> {
        let mut fixture = fixture()?;
        let message_id = Uuid::now_v7();
        append(
            &mut fixture.catalog,
            fixture.workspace,
            message_id,
            "hello",
            10,
        )?;
        let changed = append(
            &mut fixture.catalog,
            fixture.workspace,
            message_id,
            "changed",
            10,
        );
        assert!(changed.is_err());
        let other_participation = WorkspaceParticipationId::from_uuid(Uuid::now_v7())?;
        fixture.catalog.connection.execute(
            "INSERT INTO ops_workspace_participations(workspace_id,agent_profile_id,participation_id,created_at_ms,revision) VALUES(?1,?2,?3,0,1)",
            params![
                fixture.workspace.into_uuid().as_bytes(),
                Uuid::now_v7().as_bytes(),
                other_participation.into_uuid().as_bytes(),
            ],
        )?;
        let changed_scope =
            fixture
                .catalog
                .append_workspace_message(AppendWorkspaceMessageCommand {
                    message_id,
                    workspace_id: fixture.workspace,
                    channel: MessageChannel::Direct(other_participation),
                    actor: OperationalActor::LocalOperator,
                    body: "hello".to_owned(),
                    submitted_at: time(10)?,
                    context: MessageContext::default(),
                });
        assert!(changed_scope.is_err());
        fixture.cleanup();
        Ok(())
    }

    #[test]
    fn sequence_cursor_has_more_is_stable_and_bounded() -> Result<(), Box<dyn Error>> {
        let mut fixture = fixture()?;
        for (index, body) in ["one", "two", "three"].into_iter().enumerate() {
            append(
                &mut fixture.catalog,
                fixture.workspace,
                Uuid::now_v7(),
                body,
                i64::try_from(index + 1)?,
            )?;
        }
        let first = fixture.catalog.read_workspace_messages(
            fixture.workspace,
            MessageReadScope::Channel(MessageChannel::Workspace),
            None,
            2,
        )?;
        assert_eq!(first.messages().len(), 2);
        assert!(first.has_more());
        assert_eq!(first.next_cursor(), Some(2));
        let second = fixture.catalog.read_workspace_messages(
            fixture.workspace,
            MessageReadScope::Channel(MessageChannel::Workspace),
            first.next_cursor(),
            MAX_MESSAGE_PAGE_SIZE,
        )?;
        assert_eq!(second.messages().len(), 1);
        assert!(!second.has_more());
        assert_eq!(second.messages()[0].body(), "three");
        assert!(
            fixture
                .catalog
                .read_workspace_messages(
                    fixture.workspace,
                    MessageReadScope::Channel(MessageChannel::Workspace),
                    None,
                    MAX_MESSAGE_PAGE_SIZE + 1,
                )
                .is_err()
        );
        fixture.cleanup();
        Ok(())
    }

    #[allow(
        clippy::too_many_lines,
        reason = "One interleaved history fixture proves scope isolation, recipient changes and both cursor directions."
    )]
    #[test]
    fn latest_messages_filter_exact_context_before_paging() -> Result<(), Box<dyn Error>> {
        let mut fixture = fixture()?;
        assert!(MessageContext::new(None, None, Some(time(1)?), None, None, None).is_err());
        assert!(
            MessageContext::new(None, None, None, None, Some(GoalRevision::INITIAL), None).is_err()
        );
        let activity = ActivityId::from_uuid(Uuid::from_u128(0xC001));
        let goal = GoalId::from_uuid(Uuid::from_u128(0xC002));
        let other_goal = GoalId::from_uuid(Uuid::from_u128(0xC003));
        let node = DagNodeId::from_uuid(Uuid::from_u128(0xC004));
        let goal_created_at = time(100)?;
        let base_goal_revision = GoalRevision::INITIAL;
        let other_base_goal_revision = GoalRevision::new(2)
            .map_err(|_| OperationsError::Conflict("test base Goal revision"))?;
        let context = MessageContext::new(
            Some(activity),
            Some(goal),
            Some(goal_created_at),
            Some(DagRevisionNumber::INITIAL),
            Some(base_goal_revision),
            Some(node),
        )?;
        let same_node_other_goal = MessageContext::new(
            Some(activity),
            Some(other_goal),
            Some(goal_created_at),
            Some(DagRevisionNumber::INITIAL),
            Some(base_goal_revision),
            Some(node),
        )?;
        let same_node_other_generation = MessageContext::new(
            Some(activity),
            Some(goal),
            Some(time(101)?),
            Some(DagRevisionNumber::INITIAL),
            Some(base_goal_revision),
            Some(node),
        )?;
        let same_node_other_base = MessageContext::new(
            Some(activity),
            Some(goal),
            Some(goal_created_at),
            Some(DagRevisionNumber::INITIAL),
            Some(other_base_goal_revision),
            Some(node),
        )?;
        let legacy_generation_missing = MessageContext::new(
            Some(activity),
            Some(goal),
            None,
            Some(DagRevisionNumber::INITIAL),
            Some(base_goal_revision),
            Some(node),
        )?;
        let missing_base_revision = MessageContext::new(
            Some(activity),
            Some(goal),
            Some(goal_created_at),
            Some(DagRevisionNumber::INITIAL),
            None,
            Some(node),
        )?;
        let later_dag = DagRevisionNumber::new(2)
            .map_err(|_| OperationsError::Conflict("test DAG revision"))?;
        let same_node_other_dag = MessageContext::new(
            Some(activity),
            Some(goal),
            Some(goal_created_at),
            Some(later_dag),
            Some(base_goal_revision),
            Some(node),
        )?;

        let next_participation = WorkspaceParticipationId::from_uuid(Uuid::now_v7())?;
        fixture.catalog.connection.execute(
            "INSERT INTO ops_workspace_participations(workspace_id,agent_profile_id,participation_id,created_at_ms,revision) VALUES(?1,?2,?3,0,1)",
            params![
                fixture.workspace.into_uuid().as_bytes(),
                Uuid::now_v7().as_bytes(),
                next_participation.into_uuid().as_bytes(),
            ],
        )?;
        let previous_channel = MessageChannel::Direct(fixture.participation_id);
        let next_channel = MessageChannel::Direct(next_participation);
        for (id, body, context, submitted_at, channel) in [
            (0xC010, "target-one", context, 1, previous_channel),
            (
                0xC011,
                "other-goal",
                same_node_other_goal,
                2,
                MessageChannel::Workspace,
            ),
            (
                0xC012,
                "other-dag",
                same_node_other_dag,
                3,
                MessageChannel::Workspace,
            ),
            (0xC013, "target-two", context, 4, next_channel),
            (
                0xC016,
                "other-generation",
                same_node_other_generation,
                5,
                MessageChannel::Workspace,
            ),
            (
                0xC018,
                "other-base-goal-revision",
                same_node_other_base,
                6,
                MessageChannel::Workspace,
            ),
            (
                0xC017,
                "legacy-generation-null",
                legacy_generation_missing,
                7,
                MessageChannel::Workspace,
            ),
            (
                0xC014,
                "unscoped",
                MessageContext::default(),
                8,
                MessageChannel::Workspace,
            ),
            (0xC015, "target-three", context, 9, next_channel),
        ] {
            append_with_context(
                &mut fixture.catalog,
                fixture.workspace,
                Uuid::from_u128(id),
                body,
                channel,
                context,
                submitted_at,
            )?;
        }

        let first = fixture.catalog.read_workspace_messages(
            fixture.workspace,
            MessageReadScope::Node(context),
            None,
            2,
        )?;
        assert_eq!(
            first
                .messages()
                .iter()
                .map(WorkspaceMessage::body)
                .collect::<Vec<_>>(),
            vec!["target-one", "target-two"]
        );
        assert!(first.has_more());
        assert_eq!(first.next_cursor(), Some(4));
        let second = fixture.catalog.read_workspace_messages(
            fixture.workspace,
            MessageReadScope::Node(context),
            first.next_cursor(),
            2,
        )?;
        assert_eq!(second.messages().len(), 1);
        assert_eq!(second.messages()[0].body(), "target-three");
        assert!(!second.has_more());
        assert_eq!(second.next_cursor(), None);

        let latest = fixture.catalog.workspace_messages_latest(
            fixture.workspace,
            MessageReadScope::Node(context),
            None,
            2,
        )?;
        assert_eq!(
            latest
                .messages()
                .iter()
                .map(WorkspaceMessage::body)
                .collect::<Vec<_>>(),
            vec!["target-two", "target-three"]
        );
        assert!(latest.has_more());
        assert_eq!(latest.next_cursor(), Some(4));
        let older = fixture.catalog.workspace_messages_latest(
            fixture.workspace,
            MessageReadScope::Node(context),
            latest.next_cursor(),
            2,
        )?;
        assert_eq!(older.messages().len(), 1);
        assert_eq!(older.messages()[0].body(), "target-one");
        assert!(!older.has_more());
        assert_eq!(older.next_cursor(), None);
        assert!(
            fixture
                .catalog
                .workspace_messages_latest(
                    fixture.workspace,
                    MessageReadScope::Node(context),
                    Some(0),
                    2,
                )
                .is_err()
        );
        assert!(
            fixture
                .catalog
                .workspace_messages_latest(
                    fixture.workspace,
                    MessageReadScope::Node(context),
                    Some(u64::MAX),
                    2,
                )
                .is_err()
        );
        let largest_cursor = fixture.catalog.workspace_messages_latest(
            fixture.workspace,
            MessageReadScope::Node(context),
            Some(i64::MAX as u64),
            2,
        )?;
        assert_eq!(
            largest_cursor
                .messages()
                .iter()
                .map(WorkspaceMessage::body)
                .collect::<Vec<_>>(),
            vec!["target-two", "target-three"]
        );

        let aggregate = fixture.catalog.workspace_messages_latest(
            fixture.workspace,
            MessageReadScope::Channel(MessageChannel::Workspace),
            None,
            MAX_MESSAGE_PAGE_SIZE,
        )?;
        assert!(!aggregate.has_more());
        assert_eq!(aggregate.messages().len(), 6);
        assert!(
            aggregate
                .messages()
                .iter()
                .any(|message| message.body() == "legacy-generation-null")
        );
        let previous = fixture.catalog.workspace_messages_latest(
            fixture.workspace,
            MessageReadScope::Channel(previous_channel),
            None,
            8,
        )?;
        assert_eq!(previous.messages().len(), 1);
        assert_eq!(previous.messages()[0].body(), "target-one");
        assert!(
            fixture
                .catalog
                .workspace_messages_latest(
                    fixture.workspace,
                    MessageReadScope::Node(MessageContext::default()),
                    None,
                    8,
                )
                .is_err()
        );
        assert!(
            fixture
                .catalog
                .workspace_messages_latest(
                    fixture.workspace,
                    MessageReadScope::Node(legacy_generation_missing),
                    None,
                    8,
                )
                .is_err()
        );
        assert!(
            fixture
                .catalog
                .workspace_messages_latest(
                    fixture.workspace,
                    MessageReadScope::Node(missing_base_revision),
                    None,
                    8,
                )
                .is_err()
        );
        fixture.cleanup();
        Ok(())
    }
}
