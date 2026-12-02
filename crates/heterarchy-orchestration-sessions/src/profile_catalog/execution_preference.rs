//! Durable CLI execution preferences attached to reusable Agent Profiles.
//!
//! Preferences describe reusable operator/agent defaults (`CliEngine`,
//! `preferred_model`, `preferred_reasoning`, execution `capabilities`, and
//! content-addressed `RolePromptDigest`). Scoped execution facts such as
//! `WorkspaceId`, `GoalId`, `NodeId`, worktree paths, leases, PIDs, and MCP
//! grants belong exclusively to `AssignmentExecutionSnapshot` in Operations.

use std::collections::BTreeMap;
use std::fmt;

use rusqlite::{Connection, OptionalExtension, Transaction, params};
use uuid::Uuid;

use super::{
    AgentProfileError, AgentProfileId, MAX_CAPABILITIES, MAX_CAPABILITY_BYTES,
    MAX_PROVIDER_PREFERENCE_BYTES, normalize_sql, validate_optional_text, validate_text,
};

const ROLE_PROMPT_DIGEST_BYTES: usize = 32;

/// Returns `true` when `model_id` identifies a retired model family that must
/// not be newly configured, selected, or dispatched for execution:
/// - `gpt-5*` (all GPT-5 / GPT-5.6 variants such as `gpt-5.6-sol`, `gpt-5.6-terra`)
/// - `gpt-6-sol` and effort-suffixed `gpt-6-sol-*` (preserving `gpt-6.1-sol` and `gpt-6.2-sol`)
/// - `gemini-3.8-flash`, `gemini-3.8-flash-*`, `gemini-3-8-flash`, `gemini-3-8-flash-*`
#[must_use]
pub fn is_retired_model_id(model_id: &str) -> bool {
    let trimmed = model_id.trim();
    if trimmed.is_empty() {
        return false;
    }
    let without_provider = trimmed.rsplit('/').next().unwrap_or(trimmed);
    let base = without_provider
        .split_once(':')
        .map_or(without_provider, |(head, _)| head)
        .trim();
    let lower = base.to_ascii_lowercase();
    if lower.is_empty() {
        return false;
    }
    lower.starts_with("gpt-5")
        || lower == "gpt-6-sol"
        || lower.starts_with("gpt-6-sol-")
        || lower == "gemini-3.8-flash"
        || lower.starts_with("gemini-3.8-flash-")
        || lower == "gemini-3-8-flash"
        || lower.starts_with("gemini-3-8-flash-")
}

/// Closed set of supported local CLI execution engines.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub enum CliEngine {
    Codex,
    Agy,
    Claude,
}

impl CliEngine {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Codex => "codex",
            Self::Agy => "agy",
            Self::Claude => "claude",
        }
    }

    /// Parse a canonical lowercase CLI engine identifier.
    ///
    /// # Errors
    /// Rejects unknown or non-canonical engine identifiers.
    pub fn parse(value: &str) -> Result<Self, AgentProfileError> {
        match value {
            "codex" => Ok(Self::Codex),
            "agy" => Ok(Self::Agy),
            "claude" => Ok(Self::Claude),
            _ => Err(AgentProfileError::InvalidIdentity("cli_engine")),
        }
    }

    pub(super) const fn encode(self) -> i64 {
        match self {
            Self::Codex => 1,
            Self::Agy => 2,
            Self::Claude => 3,
        }
    }

    pub(super) fn decode(value: i64) -> Result<Self, AgentProfileError> {
        match value {
            1 => Ok(Self::Codex),
            2 => Ok(Self::Agy),
            3 => Ok(Self::Claude),
            _ => Err(AgentProfileError::Corrupt("invalid cli_engine")),
        }
    }
}

impl fmt::Display for CliEngine {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(self.as_str())
    }
}

/// Non-zero SHA-256 content digest of an agent's role prompt.
///
/// Durable profile configuration stores content digests rather than host
/// filesystem paths so prompts remain immutable and portable across scopes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct RolePromptDigest([u8; ROLE_PROMPT_DIGEST_BYTES]);

impl RolePromptDigest {
    /// Construct a non-zero SHA-256 role prompt digest.
    ///
    /// # Errors
    /// Rejects an all-zero digest.
    pub fn new(bytes: [u8; ROLE_PROMPT_DIGEST_BYTES]) -> Result<Self, AgentProfileError> {
        if bytes == [0_u8; ROLE_PROMPT_DIGEST_BYTES] {
            return Err(AgentProfileError::InvalidIdentity("role_prompt_digest"));
        }
        Ok(Self(bytes))
    }

    /// Construct from a raw 32-byte slice.
    ///
    /// # Errors
    /// Rejects slices of length other than 32 or all-zero bytes.
    pub fn from_slice(bytes: &[u8]) -> Result<Self, AgentProfileError> {
        let array: [u8; ROLE_PROMPT_DIGEST_BYTES] = bytes
            .try_into()
            .map_err(|_| AgentProfileError::InvalidIdentity("role_prompt_digest"))?;
        Self::new(array)
    }

    /// Parse a 64-character lowercase hexadecimal SHA-256 digest.
    ///
    /// # Errors
    /// Rejects invalid lengths, uppercase/non-hex characters, and all-zero digests.
    pub fn from_hex(hex: &str) -> Result<Self, AgentProfileError> {
        let raw_bytes = hex.as_bytes();
        if raw_bytes.len() != ROLE_PROMPT_DIGEST_BYTES * 2 {
            return Err(AgentProfileError::InvalidIdentity("role_prompt_digest"));
        }
        let mut bytes = [0_u8; ROLE_PROMPT_DIGEST_BYTES];
        for (&[high_byte, low_byte], slot) in raw_bytes.as_chunks::<2>().0.iter().zip(&mut bytes) {
            let high = decode_lower_hex_nibble(high_byte)
                .ok_or(AgentProfileError::InvalidIdentity("role_prompt_digest"))?;
            let low = decode_lower_hex_nibble(low_byte)
                .ok_or(AgentProfileError::InvalidIdentity("role_prompt_digest"))?;
            *slot = (high << 4) | low;
        }
        Self::new(bytes)
    }

    #[must_use]
    pub const fn as_bytes(&self) -> &[u8; ROLE_PROMPT_DIGEST_BYTES] {
        &self.0
    }

    #[must_use]
    pub const fn into_bytes(self) -> [u8; ROLE_PROMPT_DIGEST_BYTES] {
        self.0
    }

    #[must_use]
    pub fn to_hex(&self) -> String {
        use fmt::Write as _;
        let mut encoded = String::with_capacity(ROLE_PROMPT_DIGEST_BYTES * 2);
        for byte in self.0 {
            let _ = write!(&mut encoded, "{byte:02x}");
        }
        encoded
    }
}

impl fmt::Display for RolePromptDigest {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        for byte in self.0 {
            write!(formatter, "{byte:02x}")?;
        }
        Ok(())
    }
}

const fn decode_lower_hex_nibble(byte: u8) -> Option<u8> {
    match byte {
        b'0'..=b'9' => Some(byte - b'0'),
        b'a'..=b'f' => Some(byte - b'a' + 10),
        _ => None,
    }
}

/// Reusable CLI execution preference stored on a global `AgentProfile`.
///
/// Profiles with `None` execution preference are ineligible for CLI node
/// execution without implicit engine or model fallback.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct ExecutionPreference {
    cli_engine: CliEngine,
    preferred_model: String,
    preferred_reasoning: Option<String>,
    capabilities: Vec<String>,
    role_prompt_ref: Option<RolePromptDigest>,
}

impl ExecutionPreference {
    /// Construct a validated CLI execution preference with canonical capability
    /// ordering.
    ///
    /// # Errors
    /// Rejects empty/oversized or retired model text, oversized reasoning text,
    /// excessive capabilities, and duplicate capability tags.
    pub fn new(
        cli_engine: CliEngine,
        preferred_model: String,
        preferred_reasoning: Option<String>,
        capabilities: Vec<String>,
        role_prompt_ref: Option<RolePromptDigest>,
    ) -> Result<Self, AgentProfileError> {
        if is_retired_model_id(&preferred_model) {
            return Err(AgentProfileError::InvalidIdentity(
                "execution_preferred_model",
            ));
        }
        Self::from_stored(
            cli_engine,
            preferred_model,
            preferred_reasoning,
            capabilities,
            role_prompt_ref,
        )
    }

    fn from_stored(
        cli_engine: CliEngine,
        preferred_model: String,
        preferred_reasoning: Option<String>,
        mut capabilities: Vec<String>,
        role_prompt_ref: Option<RolePromptDigest>,
    ) -> Result<Self, AgentProfileError> {
        validate_text(
            "execution_preferred_model",
            &preferred_model,
            MAX_PROVIDER_PREFERENCE_BYTES,
        )?;
        validate_optional_text(
            "execution_preferred_reasoning",
            preferred_reasoning.as_deref(),
            MAX_PROVIDER_PREFERENCE_BYTES,
        )?;
        if capabilities.len() > MAX_CAPABILITIES {
            return Err(AgentProfileError::TooManyCapabilities {
                actual: capabilities.len(),
                maximum: MAX_CAPABILITIES,
            });
        }
        for capability in &capabilities {
            validate_text("execution_capability", capability, MAX_CAPABILITY_BYTES)?;
        }
        capabilities.sort();
        if capabilities.windows(2).any(|pair| pair[0] == pair[1]) {
            return Err(AgentProfileError::DuplicateCapability);
        }
        Ok(Self {
            cli_engine,
            preferred_model,
            preferred_reasoning,
            capabilities,
            role_prompt_ref,
        })
    }

    #[must_use]
    pub const fn cli_engine(&self) -> CliEngine {
        self.cli_engine
    }

    #[must_use]
    pub fn preferred_model(&self) -> &str {
        &self.preferred_model
    }

    #[must_use]
    pub fn preferred_reasoning(&self) -> Option<&str> {
        self.preferred_reasoning.as_deref()
    }

    #[must_use]
    pub fn capabilities(&self) -> &[String] {
        &self.capabilities
    }

    #[must_use]
    pub const fn role_prompt_ref(&self) -> Option<RolePromptDigest> {
        self.role_prompt_ref
    }
}

mod sql;

use sql::{
    DELETE_PROFILE_CAPABILITIES_SQL, DELETE_PROFILE_PREFERENCE_SQL, INSERT_MUTATION_CAPABILITY_SQL,
    INSERT_MUTATION_PREFERENCE_SQL, INSERT_PROFILE_CAPABILITY_SQL, INSERT_PROFILE_PREFERENCE_SQL,
    LEGACY_MUTATION_PREFERENCES_TABLE_SQL, LEGACY_PREFERENCES_TABLE_SQL,
    MUTATION_PREFERENCES_TABLE_SQL, OBJECTS, PREFERENCES_DELETE_GUARD_SQL,
    PREFERENCES_INSERT_GUARD_SQL, PREFERENCES_TABLE_SQL, PREFERENCES_UPDATE_GUARD_SQL,
    SELECT_MUTATION_CAPABILITIES_SQL, SELECT_MUTATION_PREFERENCE_SQL,
    SELECT_PROFILE_CAPABILITIES_SQL, SELECT_PROFILE_EXECUTION_CAPABILITIES_BY_IDS_SQL,
    SELECT_PROFILE_PREFERENCE_SQL, SELECT_PROFILE_PREFERENCES_BY_IDS_SQL, SELECT_SCHEMA_SQL,
};

pub(in crate::profile_catalog) const OBJECT_COUNT: i64 = 10;

pub(in crate::profile_catalog) fn create_schema(
    transaction: &Transaction<'_>,
) -> Result<(), AgentProfileError> {
    for (_, _, sql) in OBJECTS {
        transaction.execute_batch(sql)?;
    }
    Ok(())
}

fn normalize_schema_object_sql(kind: &str, name: &str, sql: &str) -> String {
    let normalized = normalize_sql(sql);
    if kind == "table" {
        let quoted_spaced = format!("CREATE TABLE \"{name}\" (");
        if let Some(body) = normalized.strip_prefix(&quoted_spaced) {
            return format!("CREATE TABLE {name} ({body}");
        }
        let quoted_tight = format!("CREATE TABLE \"{name}\"(");
        if let Some(body) = normalized.strip_prefix(&quoted_tight) {
            return format!("CREATE TABLE {name}({body}");
        }
    }
    normalized
}

fn load_normalized_table_sql(
    connection: &Connection,
    name: &'static str,
) -> Result<Option<String>, AgentProfileError> {
    let found: Option<String> = connection
        .query_row(SELECT_SCHEMA_SQL, params!["table", name], |row| row.get(0))
        .optional()?;
    Ok(found
        .filter(|sql| sql.len() <= 16 * 1024)
        .map(|sql| normalize_schema_object_sql("table", name, &sql)))
}

pub(in crate::profile_catalog) fn needs_cli_engine_check_migration(
    connection: &Connection,
) -> Result<bool, AgentProfileError> {
    let pref_sql = load_normalized_table_sql(connection, "agent_profile_execution_preferences")?;
    let mut_sql =
        load_normalized_table_sql(connection, "agent_profile_mutation_execution_preferences")?;
    let pref_legacy =
        pref_sql.as_deref() == Some(normalize_sql(LEGACY_PREFERENCES_TABLE_SQL).as_str());
    let pref_current = pref_sql.as_deref() == Some(normalize_sql(PREFERENCES_TABLE_SQL).as_str());
    let mut_legacy =
        mut_sql.as_deref() == Some(normalize_sql(LEGACY_MUTATION_PREFERENCES_TABLE_SQL).as_str());
    let mut_current =
        mut_sql.as_deref() == Some(normalize_sql(MUTATION_PREFERENCES_TABLE_SQL).as_str());
    Ok((pref_legacy && (mut_legacy || mut_current)) || (mut_legacy && pref_current))
}

pub(in crate::profile_catalog) fn migrate_cli_engine_check(
    transaction: &Transaction<'_>,
) -> Result<(), AgentProfileError> {
    let pref_sql = load_normalized_table_sql(transaction, "agent_profile_execution_preferences")?;
    if pref_sql.as_deref() == Some(normalize_sql(LEGACY_PREFERENCES_TABLE_SQL).as_str()) {
        let create_staging = PREFERENCES_TABLE_SQL.replacen(
            "CREATE TABLE agent_profile_execution_preferences",
            "CREATE TABLE agent_profile_execution_preferences__v2",
            1,
        );
        transaction.execute_batch(&create_staging)?;
        transaction.execute_batch(
            "INSERT INTO agent_profile_execution_preferences__v2(
                 profile_id, cli_engine, preferred_model, preferred_reasoning, role_prompt_digest
             )
             SELECT profile_id, cli_engine, preferred_model, preferred_reasoning, role_prompt_digest
             FROM agent_profile_execution_preferences;
             DROP TABLE agent_profile_execution_preferences;
             ALTER TABLE agent_profile_execution_preferences__v2
                 RENAME TO agent_profile_execution_preferences;",
        )?;
        transaction.execute_batch(PREFERENCES_INSERT_GUARD_SQL)?;
        transaction.execute_batch(PREFERENCES_UPDATE_GUARD_SQL)?;
        transaction.execute_batch(PREFERENCES_DELETE_GUARD_SQL)?;
    }

    let mut_sql =
        load_normalized_table_sql(transaction, "agent_profile_mutation_execution_preferences")?;
    if mut_sql.as_deref() == Some(normalize_sql(LEGACY_MUTATION_PREFERENCES_TABLE_SQL).as_str()) {
        let create_staging = MUTATION_PREFERENCES_TABLE_SQL.replacen(
            "CREATE TABLE agent_profile_mutation_execution_preferences",
            "CREATE TABLE agent_profile_mutation_execution_preferences__v2",
            1,
        );
        transaction.execute_batch(&create_staging)?;
        transaction.execute_batch(
            "INSERT INTO agent_profile_mutation_execution_preferences__v2(
                 request_id, cli_engine, preferred_model, preferred_reasoning, role_prompt_digest
             )
             SELECT request_id, cli_engine, preferred_model, preferred_reasoning, role_prompt_digest
             FROM agent_profile_mutation_execution_preferences;
             DROP TABLE agent_profile_mutation_execution_preferences;
             ALTER TABLE agent_profile_mutation_execution_preferences__v2
                 RENAME TO agent_profile_mutation_execution_preferences;",
        )?;
    }
    Ok(())
}

pub(in crate::profile_catalog) fn validate_schema(
    connection: &Connection,
) -> Result<(), AgentProfileError> {
    for (kind, name, expected) in OBJECTS {
        let found: Option<String> = connection
            .query_row(SELECT_SCHEMA_SQL, params![kind, name], |row| row.get(0))
            .optional()?;
        let Some(found) = found else {
            return Err(AgentProfileError::Schema(name));
        };
        if found.len() > 16 * 1024
            || normalize_schema_object_sql(kind, name, &found) != normalize_sql(expected)
        {
            return Err(AgentProfileError::Schema(name));
        }
    }
    Ok(())
}

pub(in crate::profile_catalog) fn insert_for_profile(
    transaction: &Transaction<'_>,
    profile_id: AgentProfileId,
    preference: &ExecutionPreference,
) -> Result<(), AgentProfileError> {
    transaction.execute(
        INSERT_PROFILE_PREFERENCE_SQL,
        params![
            profile_id.into_uuid().as_bytes(),
            preference.cli_engine().encode(),
            preference.preferred_model(),
            preference.preferred_reasoning(),
            preference
                .role_prompt_ref()
                .as_ref()
                .map(|digest| digest.as_bytes().as_slice()),
        ],
    )?;
    for capability in preference.capabilities() {
        transaction.execute(
            INSERT_PROFILE_CAPABILITY_SQL,
            params![profile_id.into_uuid().as_bytes(), capability],
        )?;
    }
    Ok(())
}

pub(in crate::profile_catalog) fn replace_for_profile(
    transaction: &Transaction<'_>,
    profile_id: AgentProfileId,
    preference: Option<&ExecutionPreference>,
) -> Result<(), AgentProfileError> {
    transaction.execute(
        DELETE_PROFILE_CAPABILITIES_SQL,
        params![profile_id.into_uuid().as_bytes()],
    )?;
    transaction.execute(
        DELETE_PROFILE_PREFERENCE_SQL,
        params![profile_id.into_uuid().as_bytes()],
    )?;
    if let Some(preference) = preference {
        insert_for_profile(transaction, profile_id, preference)?;
    }
    Ok(())
}

pub(in crate::profile_catalog) fn load_for_profile(
    connection: &Connection,
    profile_id: AgentProfileId,
) -> Result<Option<ExecutionPreference>, AgentProfileError> {
    load_preference_rows(
        connection,
        SELECT_PROFILE_PREFERENCE_SQL,
        SELECT_PROFILE_CAPABILITIES_SQL,
        profile_id.into_uuid().as_bytes(),
    )
}

pub(in crate::profile_catalog) fn insert_for_mutation_receipt(
    transaction: &Transaction<'_>,
    request_id: Uuid,
    preference: &ExecutionPreference,
) -> Result<(), AgentProfileError> {
    transaction.execute(
        INSERT_MUTATION_PREFERENCE_SQL,
        params![
            request_id.as_bytes(),
            preference.cli_engine().encode(),
            preference.preferred_model(),
            preference.preferred_reasoning(),
            preference
                .role_prompt_ref()
                .as_ref()
                .map(|digest| digest.as_bytes().as_slice()),
        ],
    )?;
    for capability in preference.capabilities() {
        transaction.execute(
            INSERT_MUTATION_CAPABILITY_SQL,
            params![request_id.as_bytes(), capability],
        )?;
    }
    Ok(())
}

pub(in crate::profile_catalog) fn load_for_mutation_receipt(
    connection: &Connection,
    request_id: Uuid,
) -> Result<Option<ExecutionPreference>, AgentProfileError> {
    load_preference_rows(
        connection,
        SELECT_MUTATION_PREFERENCE_SQL,
        SELECT_MUTATION_CAPABILITIES_SQL,
        request_id.as_bytes(),
    )
}

struct RawExecutionPreferenceRow {
    cli_engine: i64,
    preferred_model: String,
    preferred_reasoning: Option<String>,
    role_prompt_digest: Option<Vec<u8>>,
}

pub(in crate::profile_catalog) fn load_for_profiles(
    connection: &Connection,
    profile_ids_json: &str,
) -> Result<BTreeMap<AgentProfileId, ExecutionPreference>, AgentProfileError> {
    if profile_ids_json == "[]" {
        return Ok(BTreeMap::new());
    }
    let mut pending = BTreeMap::new();
    let mut statement = connection.prepare(SELECT_PROFILE_PREFERENCES_BY_IDS_SQL)?;
    let mut rows = statement.query(params![profile_ids_json])?;
    while let Some(row) = rows.next()? {
        let raw_profile_id: Vec<u8> = row.get(0)?;
        let profile_id = super::decode_profile_id(&raw_profile_id, "profile_id")?;
        let raw = RawExecutionPreferenceRow {
            cli_engine: row.get(1)?,
            preferred_model: row.get(2)?,
            preferred_reasoning: row.get(3)?,
            role_prompt_digest: row.get(4)?,
        };
        if pending.insert(profile_id, (raw, Vec::new())).is_some() {
            return Err(AgentProfileError::Corrupt(
                "duplicate Profile execution preference",
            ));
        }
    }
    drop(rows);
    drop(statement);
    if pending.is_empty() {
        return Ok(BTreeMap::new());
    }
    let mut cap_statement = connection.prepare(SELECT_PROFILE_EXECUTION_CAPABILITIES_BY_IDS_SQL)?;
    let mut cap_rows = cap_statement.query(params![profile_ids_json])?;
    while let Some(row) = cap_rows.next()? {
        let raw_profile_id: Vec<u8> = row.get(0)?;
        let profile_id = super::decode_profile_id(&raw_profile_id, "profile_id")?;
        let capability: String = row.get(1)?;
        if let Some((_, capabilities)) = pending.get_mut(&profile_id) {
            push_execution_capability(capabilities, capability)?;
        }
    }
    let mut preferences = BTreeMap::new();
    for (profile_id, (raw, capabilities)) in pending {
        preferences.insert(profile_id, build_execution_preference(raw, capabilities)?);
    }
    Ok(preferences)
}

fn push_execution_capability(
    capabilities: &mut Vec<String>,
    capability: String,
) -> Result<(), AgentProfileError> {
    if capabilities.len() >= MAX_CAPABILITIES {
        return Err(AgentProfileError::Corrupt(
            "Profile execution capability count exceeded bound",
        ));
    }
    validate_text("execution_capability", &capability, MAX_CAPABILITY_BYTES)?;
    if capabilities.last() == Some(&capability) {
        return Err(AgentProfileError::Corrupt(
            "duplicate Profile execution capability",
        ));
    }
    capabilities.push(capability);
    Ok(())
}

fn build_execution_preference(
    raw: RawExecutionPreferenceRow,
    capabilities: Vec<String>,
) -> Result<ExecutionPreference, AgentProfileError> {
    let cli_engine = CliEngine::decode(raw.cli_engine)?;
    let role_prompt_ref = raw
        .role_prompt_digest
        .as_deref()
        .map(|bytes| {
            RolePromptDigest::from_slice(bytes)
                .map_err(|_| AgentProfileError::Corrupt("invalid role_prompt_digest"))
        })
        .transpose()?;
    ExecutionPreference::from_stored(
        cli_engine,
        raw.preferred_model,
        raw.preferred_reasoning,
        capabilities,
        role_prompt_ref,
    )
}

fn load_preference_rows(
    connection: &Connection,
    preference_sql: &str,
    capability_sql: &str,
    key: &[u8],
) -> Result<Option<ExecutionPreference>, AgentProfileError> {
    let raw: Option<RawExecutionPreferenceRow> = connection
        .query_row(preference_sql, params![key], |row| {
            Ok(RawExecutionPreferenceRow {
                cli_engine: row.get(0)?,
                preferred_model: row.get(1)?,
                preferred_reasoning: row.get(2)?,
                role_prompt_digest: row.get(3)?,
            })
        })
        .optional()?;
    let Some(raw) = raw else {
        return Ok(None);
    };
    let mut capabilities = Vec::new();
    let mut statement = connection.prepare(capability_sql)?;
    let mut rows = statement.query(params![key])?;
    while let Some(row) = rows.next()? {
        let capability: String = row.get(0)?;
        push_execution_capability(&mut capabilities, capability)?;
    }
    build_execution_preference(raw, capabilities).map(Some)
}
