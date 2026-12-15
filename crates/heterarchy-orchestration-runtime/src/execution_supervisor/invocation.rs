//! Deterministic `CLI` executable resolution, argument construction, worktree
//! defense-in-depth validation, and host environment scrubbing.

mod environment;
mod mcp;
mod path_guard;
#[cfg(test)]
mod tests;

use std::borrow::Cow;
use std::collections::{BTreeMap, BTreeSet};
use std::ffi::{OsStr, OsString};
use std::fmt;
use std::fs;
use std::net::SocketAddr;
use std::path::{Path, PathBuf};

use forge_domain::WorkspaceId;
use heterarchy_orchestration_operations::AssignmentExecutionSnapshot;
use heterarchy_orchestration_sessions::CliEngine;
use uuid::Uuid;

use super::ExecutionSupervisorError;
use crate::dag_run_autonomous::model_catalog::active_model_catalog;
use environment::{
    build_scrubbed_environment, resolve_effective_search_path, sanitize_ambient_host_env,
};
use path_guard::{
    is_allowed_tmpdir_with_excluded, resolve_executable_target,
    validate_attached_image_paths_with_excluded, validate_bearer_file,
    validate_bearer_file_with_excluded, validate_search_path_entries,
};

pub use mcp::{
    DagRunMcpAccessClass, DagRunMcpServerSpec, DagRunMcpTransport, MAX_DAG_RUN_MCP_SERVER_ID_BYTES,
    MAX_DAG_RUN_MCP_SERVERS, filter_dag_run_mcp_servers_for_turn,
    parse_dag_run_mcp_server_spec_with_excluded, validate_dag_run_mcp_servers,
    validate_dag_run_mcp_servers_with_excluded, validate_mcp_http_url, validate_mcp_server_id,
    validate_mcp_stdio_args, validate_mcp_stdio_command_with_excluded,
};
pub use path_guard::{
    MAX_ATTACHED_IMAGES, MAX_IMAGE_FILE_BYTES, MAX_TOTAL_IMAGE_BYTES, is_path_under_excluded_root,
    is_supported_image_magic, parse_excluded_build_root_spec, validate_attached_image_paths,
    validate_worktree_dir, validate_worktree_dir_with_excluded,
};
pub(super) use path_guard::{
    is_allowed_snapshot_persistence_dir, is_allowed_tmpdir, is_inside_worktree,
};
#[cfg(test)]
pub(super) use path_guard::{is_forbidden_ssd_path, validate_worktree_dir_with_forbidden};

/// Canonical external `SSD` Rust build root that must never be used as an
/// agent execution worktree, executable target, bearer-file location, or child `TMPDIR`.
pub const FORBIDDEN_SSD_BUILD_PREFIX: &str = "/Volumes/256.SSD/RustBuild";

/// Environment variable configuring an additional runtime-excluded build root.
pub const EXCLUDED_BUILD_ROOT_ENV: &str = "HETERARCHY_EXCLUDED_BUILD_ROOT";

/// Bounded host environment variable allowlist retained after `env_clear()`.
///
/// Includes non-secret POSIX/macOS user identity and CoreFoundation text-encoding
/// keys (`USER`, `LOGNAME`, `__CF_USER_TEXT_ENCODING`) needed by macOS Keychain
/// and local CLI auth while continuing to scrub all secrets and
/// `/Volumes/256.SSD/RustBuild` paths.
pub const ALLOWLISTED_HOST_ENV_KEYS: [&str; 7] = [
    "HOME",
    "LANG",
    "LOGNAME",
    "PATH",
    "TMPDIR",
    "USER",
    "__CF_USER_TEXT_ENCODING",
];

/// Maximum UTF-8 byte length permitted for a single worker `CLI` prompt payload (`128 KiB`).
pub const MAX_CLI_PROMPT_BYTES: usize = 128 * 1024;

const DEFAULT_CODEX_BINARY: &str = "codex";
const DEFAULT_AGY_BINARY: &str = "agy";
const DEFAULT_CLAUDE_BINARY: &str = "claude";
const DEFAULT_SAFE_SEARCH_PATH: &str = "/usr/bin:/bin";
const MAX_MODEL_TOKEN_BYTES: usize = 128;
const MAX_REASONING_TIER_BYTES: usize = 64;

/// Per-node policy governing native CLI subagent spawning (`codex` / `agy`).
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub enum SubagentExecutionPolicy {
    /// Subagent definition, invocation, and workflow fan-out are disabled.
    #[default]
    Disabled,
    /// Read-only research mode for Coordinator/Verifier/Monitor nodes.
    ReadOnlyResearch,
    /// Scoped workspace-write mode for Worker/Helper nodes (clamped to
    /// [`Self::ReadOnlyResearch`] whenever workspace writes are disallowed).
    ScopedWorkspaceWrite,
}

const fn clamp_subagent_policy(
    requested: SubagentExecutionPolicy,
    allow_workspace_write: bool,
) -> SubagentExecutionPolicy {
    match requested {
        SubagentExecutionPolicy::ScopedWorkspaceWrite if !allow_workspace_write => {
            SubagentExecutionPolicy::ReadOnlyResearch
        }
        other => other,
    }
}

/// Bounded, non-secret runtime execution context forwarded to a local `CLI` worker.
#[derive(Clone, Default, PartialEq, Eq)]
pub struct CliExecutionContext {
    prompt: Option<String>,
    image_paths: Vec<String>,
    workspace_id: Option<WorkspaceId>,
    dag_run_id: Option<Uuid>,
    dag_member_id: Option<Uuid>,
    orchestration_backend_addr: Option<SocketAddr>,
    bearer_file: Option<PathBuf>,
    subagent_policy: SubagentExecutionPolicy,
    unsandboxed_full_access: bool,
    allow_ssd_build_dir: bool,
    mcp_servers: Vec<DagRunMcpServerSpec>,
}

impl fmt::Debug for CliExecutionContext {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("CliExecutionContext")
            .field("prompt", &self.prompt)
            .field("image_paths", &self.image_paths)
            .field("workspace_id", &self.workspace_id)
            .field("dag_run_id", &self.dag_run_id)
            .field("dag_member_id", &self.dag_member_id)
            .field(
                "orchestration_backend_addr",
                &self.orchestration_backend_addr,
            )
            .field(
                "bearer_file",
                &self.bearer_file.as_ref().map(|_| "[REDACTED_PATH]"),
            )
            .field("subagent_policy", &self.subagent_policy)
            .field("unsandboxed_full_access", &self.unsandboxed_full_access)
            .field("allow_ssd_build_dir", &self.allow_ssd_build_dir)
            .field("mcp_servers", &self.mcp_servers)
            .finish()
    }
}

impl CliExecutionContext {
    /// Construct an empty execution context with no prompt or optional DAG-run metadata.
    #[must_use]
    pub const fn new() -> Self {
        Self {
            prompt: None,
            image_paths: Vec::new(),
            workspace_id: None,
            dag_run_id: None,
            dag_member_id: None,
            orchestration_backend_addr: None,
            bearer_file: None,
            subagent_policy: SubagentExecutionPolicy::Disabled,
            unsandboxed_full_access: false,
            allow_ssd_build_dir: false,
            mcp_servers: Vec::new(),
        }
    }

    /// Attach a bounded worker prompt payload (`1..=MAX_CLI_PROMPT_BYTES` non-whitespace, NUL-free).
    ///
    /// The Codex runner appends prompts after `"--"`, while Agy carries its prompt
    /// in `--print=<prompt>` so a leading dash cannot be parsed as another option.
    ///
    /// # Errors
    /// Rejects empty/whitespace-only prompts, NUL bytes, and payloads exceeding [`MAX_CLI_PROMPT_BYTES`].
    pub fn with_prompt<S: Into<String>>(
        mut self,
        prompt: S,
    ) -> Result<Self, ExecutionSupervisorError> {
        let prompt = prompt.into();
        validate_prompt(&prompt)?;
        self.prompt = Some(prompt);
        Ok(self)
    }

    /// Attach validated local image file paths (`0..=4` regular PNG/JPEG/WebP/GIF files
    /// outside `/Volumes/256.SSD/RustBuild`, `1..=10 MiB` each, `<= 20 MiB` total).
    ///
    /// # Errors
    /// Rejects excessive counts, non-absolute/symlink/`..`/SSD paths, invalid byte bounds,
    /// or non-PNG/JPEG/WebP/GIF magic headers.
    pub fn with_image_paths(
        mut self,
        image_paths: &[String],
    ) -> Result<Self, ExecutionSupervisorError> {
        self.image_paths = validate_attached_image_paths(image_paths)
            .map_err(ExecutionSupervisorError::InvalidExecutionContext)?;
        Ok(self)
    }

    /// Attach the expected `WorkspaceId` for cross-workspace consistency verification.
    ///
    /// # Errors
    /// Rejects a nil `WorkspaceId`.
    pub fn with_workspace_id(
        mut self,
        workspace_id: WorkspaceId,
    ) -> Result<Self, ExecutionSupervisorError> {
        if workspace_id.into_uuid().is_nil() {
            return Err(ExecutionSupervisorError::InvalidExecutionContext(
                "workspace_id cannot be nil",
            ));
        }
        self.workspace_id = Some(workspace_id);
        Ok(self)
    }

    /// Attach the active `DagRunId` exposed via `HETERARCHY_DAG_RUN_ID`.
    ///
    /// # Errors
    /// Rejects a nil `dag_run_id`.
    pub fn with_dag_run_id(mut self, dag_run_id: Uuid) -> Result<Self, ExecutionSupervisorError> {
        if dag_run_id.is_nil() {
            return Err(ExecutionSupervisorError::InvalidExecutionContext(
                "dag_run_id cannot be nil",
            ));
        }
        self.dag_run_id = Some(dag_run_id);
        Ok(self)
    }

    /// Attach the active DAG-run `member_id` exposed via `HETERARCHY_DAG_MEMBER_ID`.
    ///
    /// # Errors
    /// Rejects a nil `dag_member_id`.
    pub fn with_dag_member_id(
        mut self,
        dag_member_id: Uuid,
    ) -> Result<Self, ExecutionSupervisorError> {
        if dag_member_id.is_nil() {
            return Err(ExecutionSupervisorError::InvalidExecutionContext(
                "dag_member_id cannot be nil",
            ));
        }
        self.dag_member_id = Some(dag_member_id);
        Ok(self)
    }

    /// Attach the loopback Orchestration backend address exposed via
    /// `HETERARCHY_ORCHESTRATION_BACKEND_ADDR`.
    ///
    /// # Errors
    /// Rejects non-loopback or zero-port socket addresses.
    pub fn with_orchestration_backend_addr(
        mut self,
        addr: SocketAddr,
    ) -> Result<Self, ExecutionSupervisorError> {
        validate_backend_addr(addr)?;
        self.orchestration_backend_addr = Some(addr);
        Ok(self)
    }

    /// Attach a validated bearer-token file path exposed via
    /// `HETERARCHY_ORCHESTRATION_BEARER_FILE`.
    ///
    /// Token bytes are never read or logged by the supervisor; only file metadata
    /// and path containment are verified.
    ///
    /// # Errors
    /// Rejects empty, relative, `/Volumes/256.SSD/RustBuild`-scoped, missing,
    /// symlinked, non-regular, zero-byte, or oversized (`> 4096` byte) paths.
    pub fn with_bearer_file(mut self, path: PathBuf) -> Result<Self, ExecutionSupervisorError> {
        validate_bearer_file(&path)?;
        self.bearer_file = Some(path);
        Ok(self)
    }

    #[must_use]
    pub fn prompt(&self) -> Option<&str> {
        self.prompt.as_deref()
    }

    #[must_use]
    pub fn image_paths(&self) -> &[String] {
        &self.image_paths
    }

    #[must_use]
    pub const fn workspace_id(&self) -> Option<WorkspaceId> {
        self.workspace_id
    }

    #[must_use]
    pub const fn dag_run_id(&self) -> Option<Uuid> {
        self.dag_run_id
    }

    #[must_use]
    pub const fn dag_member_id(&self) -> Option<Uuid> {
        self.dag_member_id
    }

    #[must_use]
    pub const fn orchestration_backend_addr(&self) -> Option<SocketAddr> {
        self.orchestration_backend_addr
    }

    /// Configure the per-node native CLI subagent execution policy.
    #[must_use]
    pub const fn with_subagent_policy(mut self, policy: SubagentExecutionPolicy) -> Self {
        self.subagent_policy = policy;
        self
    }

    /// Enable unsandboxed Full Access CLI flags even when the sealed snapshot keeps
    /// `allow_workspace_write == false` (e.g. DAG-run Coordinator/Verifier turns under
    /// user-selected Full Access so verification tools run freely while prompt and
    /// subagent policies enforce source-read-only discipline).
    #[must_use]
    pub const fn with_unsandboxed_full_access(mut self, enabled: bool) -> Self {
        self.unsandboxed_full_access = enabled;
        self
    }

    /// Allow read-only sandboxed Agy turns (e.g. DAG-run Verifier under Approve for me)
    /// to mount `/Volumes/256.SSD/RustBuild` via `--add-dir` for Rust build/test caches
    /// while keeping source file writes denied.
    #[must_use]
    pub const fn with_allow_ssd_build_dir(mut self, enabled: bool) -> Self {
        self.allow_ssd_build_dir = enabled;
        self
    }

    /// Attach validated workspace-scoped R2 MCP servers (`0..=16`, unique IDs).
    ///
    /// # Errors
    /// Rejects excessive counts, duplicate or invalid server IDs, non-HTTP(S) URLs,
    /// control characters, relative commands, or `/Volumes/256.SSD/RustBuild` commands.
    pub fn with_mcp_servers(
        mut self,
        mcp_servers: Vec<DagRunMcpServerSpec>,
    ) -> Result<Self, ExecutionSupervisorError> {
        validate_dag_run_mcp_servers(&mcp_servers)
            .map_err(ExecutionSupervisorError::InvalidExecutionContext)?;
        self.mcp_servers = mcp_servers;
        Ok(self)
    }

    #[must_use]
    pub fn bearer_file(&self) -> Option<&Path> {
        self.bearer_file.as_deref()
    }

    #[must_use]
    pub const fn subagent_policy(&self) -> SubagentExecutionPolicy {
        self.subagent_policy
    }

    #[must_use]
    pub const fn unsandboxed_full_access(&self) -> bool {
        self.unsandboxed_full_access
    }

    #[must_use]
    pub const fn allow_ssd_build_dir(&self) -> bool {
        self.allow_ssd_build_dir
    }

    #[must_use]
    pub fn mcp_servers(&self) -> &[DagRunMcpServerSpec] {
        &self.mcp_servers
    }

    pub(super) fn validate_against_snapshot(
        &self,
        snapshot: &AssignmentExecutionSnapshot,
        excluded_root: Option<&Path>,
    ) -> Result<(), ExecutionSupervisorError> {
        if let Some(prompt) = &self.prompt {
            validate_prompt(prompt)?;
        }
        validate_attached_image_paths_with_excluded(&self.image_paths, excluded_root)
            .map_err(ExecutionSupervisorError::InvalidExecutionContext)?;
        validate_dag_run_mcp_servers_with_excluded(&self.mcp_servers, excluded_root)
            .map_err(ExecutionSupervisorError::InvalidExecutionContext)?;
        if let Some(workspace_id) = self.workspace_id {
            if workspace_id.into_uuid().is_nil() {
                return Err(ExecutionSupervisorError::InvalidExecutionContext(
                    "workspace_id cannot be nil",
                ));
            }
            if workspace_id != snapshot.attempt_key().workspace_id() {
                return Err(ExecutionSupervisorError::InvalidExecutionContext(
                    "workspace_id does not match snapshot attempt_key",
                ));
            }
        }
        if let Some(run_id) = self.dag_run_id
            && run_id.is_nil()
        {
            return Err(ExecutionSupervisorError::InvalidExecutionContext(
                "dag_run_id cannot be nil",
            ));
        }
        if let Some(member_id) = self.dag_member_id
            && member_id.is_nil()
        {
            return Err(ExecutionSupervisorError::InvalidExecutionContext(
                "dag_member_id cannot be nil",
            ));
        }
        if let Some(addr) = self.orchestration_backend_addr {
            validate_backend_addr(addr)?;
        }
        if let Some(bearer_file) = &self.bearer_file {
            validate_bearer_file_with_excluded(bearer_file, excluded_root)?;
        }
        Ok(())
    }
}

fn validate_prompt(prompt: &str) -> Result<(), ExecutionSupervisorError> {
    if prompt.trim().is_empty() {
        return Err(ExecutionSupervisorError::InvalidExecutionContext(
            "prompt cannot be empty",
        ));
    }
    if prompt.len() > MAX_CLI_PROMPT_BYTES {
        return Err(ExecutionSupervisorError::InvalidExecutionContext(
            "prompt exceeds MAX_CLI_PROMPT_BYTES",
        ));
    }
    if prompt.as_bytes().contains(&0) {
        return Err(ExecutionSupervisorError::InvalidExecutionContext(
            "prompt cannot contain NUL bytes",
        ));
    }
    Ok(())
}

fn validate_backend_addr(addr: SocketAddr) -> Result<(), ExecutionSupervisorError> {
    if !addr.ip().is_loopback() || addr.port() == 0 {
        return Err(ExecutionSupervisorError::InvalidExecutionContext(
            "orchestration_backend_addr must be a non-zero loopback socket address",
        ));
    }
    Ok(())
}

fn validate_model_token(model: &str) -> Result<&str, ExecutionSupervisorError> {
    let unprefixed = strip_ascii_prefix_ignore_case(model, "agy/")
        .or_else(|| strip_ascii_prefix_ignore_case(model, "claude/"))
        .unwrap_or(model);
    if model.is_empty()
        || model.len() > MAX_MODEL_TOKEN_BYTES
        || model.starts_with('-')
        || unprefixed.is_empty()
        || unprefixed.starts_with('-')
        || heterarchy_orchestration_sessions::is_retired_model_id(model)
        || !model
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'_' | b'-' | b'/' | b':'))
    {
        return Err(ExecutionSupervisorError::InvalidCliArgument { field: "model" });
    }
    Ok(model)
}

fn validate_reasoning_tier(tier: &str) -> Result<&str, ExecutionSupervisorError> {
    if tier.is_empty()
        || tier.len() > MAX_REASONING_TIER_BYTES
        || tier.starts_with('-')
        || !tier
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'_' || b == b'-')
    {
        return Err(ExecutionSupervisorError::InvalidCliArgument { field: "reasoning" });
    }
    Ok(tier)
}

fn normalize_codex_reasoning_tier(tier: &str) -> &str {
    // Only "extra" is a legacy alias. Codex resolves native modes such as Ultra.
    if tier.eq_ignore_ascii_case("extra") {
        "xhigh"
    } else {
        tier
    }
}

const AGY_KNOWN_BASE_FAMILIES: [&str; 6] = [
    "claude-opus-5-5",
    "claude-sonnet-5-5",
    "gemini-4-neon",
    "gemini-4-hydrogen",
    "gemini-4-carbon",
    "gemini-4-argon",
];

const AGY_EFFORT_SUFFIXES: [&str; 4] = ["low", "medium", "high", "xhigh"];

fn strip_ascii_prefix_ignore_case<'a>(value: &'a str, prefix: &str) -> Option<&'a str> {
    let head = value.get(..prefix.len())?;
    head.eq_ignore_ascii_case(prefix)
        .then(|| &value[prefix.len()..])
}

fn normalize_agy_model_id(raw: &str, has_explicit_reasoning: bool) -> Cow<'_, str> {
    let stripped = strip_ascii_prefix_ignore_case(raw, "agy/").unwrap_or(raw);
    if has_explicit_reasoning {
        for family in AGY_KNOWN_BASE_FAMILIES {
            if stripped.eq_ignore_ascii_case(family) {
                return Cow::Borrowed(family);
            }
            if let Some(rest) = strip_ascii_prefix_ignore_case(stripped, family)
                && let Some(suffix) = rest.strip_prefix('-')
                && AGY_EFFORT_SUFFIXES
                    .iter()
                    .any(|tier| suffix.eq_ignore_ascii_case(tier))
            {
                return Cow::Borrowed(family);
            }
        }
    }
    Cow::Borrowed(stripped)
}

fn normalize_claude_model_id(raw: &str) -> &str {
    strip_ascii_prefix_ignore_case(raw, "claude/").unwrap_or(raw)
}

fn normalize_claude_reasoning_tier(tier: &str) -> &str {
    if tier.eq_ignore_ascii_case("minimal") || tier.eq_ignore_ascii_case("low") {
        "low"
    } else if tier.eq_ignore_ascii_case("medium") {
        "medium"
    } else if tier.eq_ignore_ascii_case("high") {
        "high"
    } else if tier.eq_ignore_ascii_case("extra") || tier.eq_ignore_ascii_case("xhigh") {
        "xhigh"
    } else if tier.eq_ignore_ascii_case("ultra") || tier.eq_ignore_ascii_case("max") {
        "max"
    } else {
        tier
    }
}

fn agy_model_caps_at_high(base_model: &str) -> bool {
    let normalized = strip_ascii_prefix_ignore_case(base_model, "agy/").unwrap_or(base_model);
    ["claude", "gemini-4-carbon", "gemini-4-argon"]
        .iter()
        .any(|family| {
            normalized.eq_ignore_ascii_case(family)
                || strip_ascii_prefix_ignore_case(normalized, family)
                    .is_some_and(|rest| rest.starts_with('-'))
        })
}

fn normalize_agy_reasoning_tier<'a>(tier: &'a str, base_model: &str) -> &'a str {
    if tier.eq_ignore_ascii_case("low") {
        "low"
    } else if tier.eq_ignore_ascii_case("medium") {
        "medium"
    } else if tier.eq_ignore_ascii_case("high") {
        "high"
    } else if tier.eq_ignore_ascii_case("extra")
        || tier.eq_ignore_ascii_case("ultra")
        || tier.eq_ignore_ascii_case("max")
        || tier.eq_ignore_ascii_case("xhigh")
    {
        if agy_model_caps_at_high(base_model) {
            "high"
        } else {
            "xhigh"
        }
    } else {
        tier
    }
}

/// Explicit command override used by deterministic process-group supervision
/// tests (such as `/bin/sh -c ...`) without bypassing worktree or environment
/// validation.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CommandOverride {
    program: PathBuf,
    args: Vec<OsString>,
}

impl CommandOverride {
    /// Construct an explicit command override with an executable path and
    /// ordered argument vector.
    #[must_use]
    pub fn new<P, I, S>(program: P, args: I) -> Self
    where
        P: Into<PathBuf>,
        I: IntoIterator<Item = S>,
        S: Into<OsString>,
    {
        Self {
            program: program.into(),
            args: args.into_iter().map(Into::into).collect(),
        }
    }

    #[must_use]
    pub fn program(&self) -> &Path {
        &self.program
    }

    #[must_use]
    pub fn args(&self) -> &[OsString] {
        &self.args
    }
}

/// Validated, secret-free local process invocation plan derived from one
/// [`AssignmentExecutionSnapshot`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CliInvocationPlan {
    executable: PathBuf,
    args: Vec<OsString>,
    env: BTreeMap<String, OsString>,
    current_dir: PathBuf,
    subagent_policy: SubagentExecutionPolicy,
    excluded_build_root: Option<PathBuf>,
    mcp_servers: Vec<DagRunMcpServerSpec>,
}

impl CliInvocationPlan {
    #[must_use]
    pub fn executable(&self) -> &Path {
        &self.executable
    }

    #[must_use]
    pub fn args(&self) -> &[OsString] {
        &self.args
    }

    #[must_use]
    pub const fn env(&self) -> &BTreeMap<String, OsString> {
        &self.env
    }

    #[must_use]
    pub fn current_dir(&self) -> &Path {
        &self.current_dir
    }

    #[must_use]
    pub const fn subagent_policy(&self) -> SubagentExecutionPolicy {
        self.subagent_policy
    }

    #[must_use]
    pub fn mcp_servers(&self) -> &[DagRunMcpServerSpec] {
        &self.mcp_servers
    }

    pub(super) fn prepend_args(&mut self, prefix: impl IntoIterator<Item = OsString>) {
        let mut combined: Vec<OsString> = prefix.into_iter().collect();
        combined.append(&mut self.args);
        self.args = combined;
    }

    /// Re-validate `current_dir`, `PATH`, `TMPDIR`, and `executable` right
    /// before OS process spawn, returning the concrete canonical executable
    /// path outside `/Volumes/256.SSD/RustBuild` and outside `current_dir`.
    ///
    /// # Errors
    /// Rejects mutated/symlinked worktrees, forbidden or empty `PATH` entries,
    /// mutable worktree executables, or missing/broken executable targets.
    pub fn revalidate_before_spawn(&self) -> Result<PathBuf, ExecutionSupervisorError> {
        let excluded_root = self.excluded_build_root.as_deref();
        validate_worktree_dir_with_excluded(&self.current_dir, excluded_root)?;
        let canonical_worktree = fs::canonicalize(&self.current_dir)?;
        if let Some(tmpdir) = self.env.get("TMPDIR")
            && !is_allowed_tmpdir_with_excluded(Path::new(tmpdir), excluded_root)
        {
            return Err(ExecutionSupervisorError::ForbiddenSsdBuildWorktree(
                PathBuf::from(tmpdir),
            ));
        }
        let search_path = self
            .env
            .get("PATH")
            .cloned()
            .unwrap_or_else(|| OsString::from(DEFAULT_SAFE_SEARCH_PATH));
        validate_search_path_entries(
            &search_path,
            &self.current_dir,
            &canonical_worktree,
            excluded_root,
        )?;
        resolve_executable_target(
            &self.executable,
            &self.current_dir,
            &canonical_worktree,
            &search_path,
            true,
            excluded_root,
        )
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct CliEngineSlot {
    binary: PathBuf,
    enabled: bool,
}

/// Maps an [`AssignmentExecutionSnapshot`] into a scrubbed [`CliInvocationPlan`].
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CliExecutableResolver {
    codex: CliEngineSlot,
    agy: CliEngineSlot,
    claude: CliEngineSlot,
    json_stream: bool,
    command_override: Option<CommandOverride>,
    excluded_build_root: Option<PathBuf>,
}

impl Default for CliExecutableResolver {
    fn default() -> Self {
        Self::new()
    }
}

impl CliExecutableResolver {
    /// Create a resolver using default `PATH`-resolved `codex`, `agy`, and
    /// `claude` binary names and any valid `HETERARCHY_EXCLUDED_BUILD_ROOT` override.
    #[must_use]
    pub fn new() -> Self {
        let excluded_build_root = std::env::var_os(EXCLUDED_BUILD_ROOT_ENV)
            .and_then(|val| val.into_string().ok())
            .and_then(|raw| parse_excluded_build_root_spec(&raw).ok().flatten());
        Self {
            codex: CliEngineSlot {
                binary: PathBuf::from(DEFAULT_CODEX_BINARY),
                enabled: true,
            },
            agy: CliEngineSlot {
                binary: PathBuf::from(DEFAULT_AGY_BINARY),
                enabled: true,
            },
            claude: CliEngineSlot {
                binary: PathBuf::from(DEFAULT_CLAUDE_BINARY),
                enabled: true,
            },
            json_stream: false,
            command_override: None,
            excluded_build_root,
        }
    }

    /// Configure an explicit binary path or name for [`CliEngine::Codex`].
    #[must_use]
    pub fn with_codex_binary<P: Into<PathBuf>>(mut self, binary: P) -> Self {
        self.codex.binary = binary.into();
        self
    }

    /// Configure an explicit binary path or name for [`CliEngine::Agy`].
    #[must_use]
    pub fn with_agy_binary<P: Into<PathBuf>>(mut self, binary: P) -> Self {
        self.agy.binary = binary.into();
        self
    }

    /// Configure an explicit binary path or name for [`CliEngine::Claude`].
    #[must_use]
    pub fn with_claude_binary<P: Into<PathBuf>>(mut self, binary: P) -> Self {
        self.claude.binary = binary.into();
        self
    }

    /// Enable or disable [`CliEngine::Codex`] execution.
    #[must_use]
    pub const fn with_codex_enabled(mut self, enabled: bool) -> Self {
        self.codex.enabled = enabled;
        self
    }

    /// Enable or disable [`CliEngine::Agy`] execution.
    #[must_use]
    pub const fn with_agy_enabled(mut self, enabled: bool) -> Self {
        self.agy.enabled = enabled;
        self
    }

    /// Enable or disable [`CliEngine::Claude`] execution.
    #[must_use]
    pub const fn with_claude_enabled(mut self, enabled: bool) -> Self {
        self.claude.enabled = enabled;
        self
    }

    /// Enable or disable structured JSON event streaming on `CLI` invocations
    /// (`codex exec --json`, `agy --output-format stream-json --print=<prompt>`,
    /// and `claude -p --output-format stream-json --verbose`).
    #[must_use]
    pub const fn with_json_stream(mut self, json_stream: bool) -> Self {
        self.json_stream = json_stream;
        self
    }

    /// Override the resolved command and arguments while preserving worktree
    /// and environment scrubbing checks.
    #[must_use]
    pub fn with_command_override(mut self, command_override: CommandOverride) -> Self {
        self.command_override = Some(command_override);
        self
    }

    /// Configure or clear the runtime-excluded build root (`None` clears).
    #[must_use]
    pub fn with_excluded_build_root(mut self, excluded_build_root: Option<PathBuf>) -> Self {
        self.excluded_build_root = excluded_build_root;
        self
    }

    #[must_use]
    pub fn codex_binary(&self) -> &Path {
        &self.codex.binary
    }

    #[must_use]
    pub fn agy_binary(&self) -> &Path {
        &self.agy.binary
    }

    #[must_use]
    pub fn claude_binary(&self) -> &Path {
        &self.claude.binary
    }

    #[must_use]
    pub const fn codex_enabled(&self) -> bool {
        self.codex.enabled
    }

    #[must_use]
    pub const fn agy_enabled(&self) -> bool {
        self.agy.enabled
    }

    #[must_use]
    pub const fn claude_enabled(&self) -> bool {
        self.claude.enabled
    }

    /// Returns whether `engine` is currently enabled by operator configuration.
    #[must_use]
    pub const fn is_engine_enabled(&self, engine: CliEngine) -> bool {
        match engine {
            CliEngine::Codex => self.codex.enabled,
            CliEngine::Agy => self.agy.enabled,
            CliEngine::Claude => self.claude.enabled,
        }
    }

    /// Returns whether `provider` is currently enabled by operator configuration.
    #[must_use]
    pub const fn is_runner_provider_enabled(&self, provider: super::RunnerProvider) -> bool {
        match provider {
            super::RunnerProvider::Codex => self.codex.enabled,
            super::RunnerProvider::Agy => self.agy.enabled,
            super::RunnerProvider::Claude => self.claude.enabled,
        }
    }

    #[must_use]
    pub const fn json_stream(&self) -> bool {
        self.json_stream
    }

    #[must_use]
    pub const fn command_override(&self) -> Option<&CommandOverride> {
        self.command_override.as_ref()
    }

    #[must_use]
    pub fn excluded_build_root(&self) -> Option<&Path> {
        self.excluded_build_root.as_deref()
    }

    /// Resolve a [`CliInvocationPlan`] using the current process environment
    /// filtered through [`ALLOWLISTED_HOST_ENV_KEYS`] with ambient `SSD` build
    /// toolchains scrubbed from `PATH` and `TMPDIR`.
    ///
    /// # Errors
    /// Rejects missing, relative, or `/Volumes/256.SSD/RustBuild`-prefixed
    /// worktrees and invalid or forbidden executable paths.
    pub fn resolve(
        &self,
        snapshot: &AssignmentExecutionSnapshot,
    ) -> Result<CliInvocationPlan, ExecutionSupervisorError> {
        self.resolve_with_context(snapshot, &CliExecutionContext::default())
    }

    /// Resolve a [`CliInvocationPlan`] with an explicit non-secret
    /// [`CliExecutionContext`] using the scrubbed current process environment.
    ///
    /// # Errors
    /// Rejects invalid execution contexts, disallowed model/reasoning tokens,
    /// missing/relative/forbidden worktrees, and invalid or forbidden
    /// executable paths.
    pub fn resolve_with_context(
        &self,
        snapshot: &AssignmentExecutionSnapshot,
        context: &CliExecutionContext,
    ) -> Result<CliInvocationPlan, ExecutionSupervisorError> {
        let excluded_root = self.excluded_build_root();
        let worktree = snapshot.worktree().as_path();
        validate_worktree_dir_with_excluded(worktree, excluded_root)?;
        let canonical_worktree = fs::canonicalize(worktree)?;
        let sanitized_host_env = sanitize_ambient_host_env(
            std::env::vars_os(),
            worktree,
            &canonical_worktree,
            excluded_root,
        );
        self.resolve_with_env_and_context(snapshot, sanitized_host_env, context)
    }

    /// Resolve a [`CliInvocationPlan`] from an explicit host environment
    /// iterator, validating `PATH` entries and executable targets against
    /// `/Volumes/256.SSD/RustBuild` and mutable worktree paths, and scrubbing
    /// all non-allowlisted keys and any `TMPDIR` pointing into
    /// `/Volumes/256.SSD/RustBuild`.
    ///
    /// # Errors
    /// Rejects missing, relative, or `/Volumes/256.SSD/RustBuild`-prefixed
    /// worktrees, forbidden or empty/worktree `PATH` entries, and invalid,
    /// mutable-worktree, or forbidden executable paths.
    pub fn resolve_with_env<I, K, V>(
        &self,
        snapshot: &AssignmentExecutionSnapshot,
        host_env: I,
    ) -> Result<CliInvocationPlan, ExecutionSupervisorError>
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<OsStr>,
        V: Into<OsString>,
    {
        self.resolve_with_env_and_context(snapshot, host_env, &CliExecutionContext::default())
    }

    /// Resolve a [`CliInvocationPlan`] from an explicit host environment
    /// iterator and non-secret [`CliExecutionContext`].
    ///
    /// # Errors
    /// Rejects invalid execution contexts, disallowed model/reasoning tokens,
    /// missing/relative/forbidden worktrees, forbidden or empty/worktree `PATH`
    /// entries, and invalid, mutable-worktree, or forbidden executable paths.
    pub fn resolve_with_env_and_context<I, K, V>(
        &self,
        snapshot: &AssignmentExecutionSnapshot,
        host_env: I,
        context: &CliExecutionContext,
    ) -> Result<CliInvocationPlan, ExecutionSupervisorError>
    where
        I: IntoIterator<Item = (K, V)>,
        K: AsRef<OsStr>,
        V: Into<OsString>,
    {
        if !self.is_engine_enabled(snapshot.resolved_engine()) {
            return Err(ExecutionSupervisorError::CliProviderDisabled {
                engine: snapshot.resolved_engine(),
            });
        }
        let excluded_root = self.excluded_build_root();
        let worktree = snapshot.worktree().as_path();
        validate_worktree_dir_with_excluded(worktree, excluded_root)?;
        context.validate_against_snapshot(snapshot, excluded_root)?;
        let canonical_worktree = fs::canonicalize(worktree)?;

        let collected_env: Vec<(OsString, OsString)> = host_env
            .into_iter()
            .map(|(key, val)| (key.as_ref().to_os_string(), val.into()))
            .collect();
        let effective_path = resolve_effective_search_path(&collected_env);
        validate_search_path_entries(
            &effective_path,
            worktree,
            &canonical_worktree,
            excluded_root,
        )?;

        let effective_subagent_policy = clamp_subagent_policy(
            context.subagent_policy(),
            snapshot.permissions().allow_workspace_write(),
        );
        let (raw_executable, args) =
            self.build_command_parts(snapshot, context, effective_subagent_policy)?;
        let executable = resolve_executable_target(
            &raw_executable,
            worktree,
            &canonical_worktree,
            &effective_path,
            false,
            excluded_root,
        )?;
        let env = build_scrubbed_environment(
            snapshot,
            context,
            collected_env,
            effective_path,
            excluded_root,
        );
        Ok(CliInvocationPlan {
            executable,
            args,
            env,
            current_dir: worktree.to_path_buf(),
            subagent_policy: effective_subagent_policy,
            excluded_build_root: self.excluded_build_root.clone(),
            mcp_servers: context.mcp_servers().to_vec(),
        })
    }

    fn build_command_parts(
        &self,
        snapshot: &AssignmentExecutionSnapshot,
        context: &CliExecutionContext,
        subagent_policy: SubagentExecutionPolicy,
    ) -> Result<(PathBuf, Vec<OsString>), ExecutionSupervisorError> {
        if let Some(command_override) = &self.command_override {
            return Ok((
                command_override.program.clone(),
                command_override.args.clone(),
            ));
        }
        let model = validate_model_token(snapshot.resolved_model())?;
        let canonical_images = validate_attached_image_paths_with_excluded(
            context.image_paths(),
            self.excluded_build_root(),
        )
        .map_err(ExecutionSupervisorError::InvalidExecutionContext)?;
        let permissions = snapshot.permissions();
        let catalog = active_model_catalog();
        let resolved_reasoning = snapshot
            .resolved_reasoning()
            .map(|reasoning| catalog.resolve_runner_effort(reasoning));
        let effective_allow_write = permissions.allow_workspace_write()
            && subagent_policy != SubagentExecutionPolicy::ReadOnlyResearch;
        let is_full_access = (effective_allow_write || context.unsandboxed_full_access())
            && permissions.allow_local_shell()
            && permissions.allow_network();
        match snapshot.resolved_engine() {
            CliEngine::Codex => {
                let args = self.build_codex_args(
                    model,
                    resolved_reasoning,
                    snapshot,
                    context,
                    subagent_policy,
                    &canonical_images,
                    effective_allow_write,
                    is_full_access,
                )?;
                Ok((self.codex.binary.clone(), args))
            }
            CliEngine::Agy => {
                let args = self.build_agy_args(
                    model,
                    resolved_reasoning,
                    snapshot,
                    context,
                    &canonical_images,
                    effective_allow_write,
                    is_full_access,
                )?;
                Ok((self.agy.binary.clone(), args))
            }
            CliEngine::Claude => {
                let args = self.build_claude_args(
                    model,
                    resolved_reasoning,
                    snapshot,
                    context,
                    &canonical_images,
                    effective_allow_write,
                    is_full_access,
                )?;
                Ok((self.claude.binary.clone(), args))
            }
        }
    }

    #[allow(clippy::too_many_arguments)]
    fn build_codex_args(
        &self,
        model: &str,
        resolved_reasoning: Option<&str>,
        snapshot: &AssignmentExecutionSnapshot,
        context: &CliExecutionContext,
        subagent_policy: SubagentExecutionPolicy,
        canonical_images: &[String],
        effective_allow_write: bool,
        is_full_access: bool,
    ) -> Result<Vec<OsString>, ExecutionSupervisorError> {
        let permissions = snapshot.permissions();
        let mut args = vec![OsString::from("exec")];
        if self.json_stream {
            args.push(OsString::from("--json"));
        }
        // Forge can materialize a read-only source tree without Git metadata.
        args.push(OsString::from("--skip-git-repo-check"));
        args.push(OsString::from("--ephemeral"));
        args.push(OsString::from("-m"));
        args.push(OsString::from(model));
        if let Some(reasoning) = resolved_reasoning {
            let tier = normalize_codex_reasoning_tier(validate_reasoning_tier(reasoning)?);
            args.push(OsString::from("-c"));
            args.push(OsString::from(format!("model_reasoning_effort={tier:?}")));
        }
        // Scrub ambient proxy overrides (`headroom` `<<ccr:...>>` tokens that require
        // `headroom_retrieve` MCP), desktop GUI/browser/app plugins (`cua_repl`),
        // notify/user hooks, and MCP servers that hang under scrubbed PATH, while
        // keeping `code_mode_host` available for GPT-6 tool routing and gating
        // sub-agent spawning and web_search explicitly.
        let agents_cfg = match subagent_policy {
            SubagentExecutionPolicy::Disabled => "agents.enabled=false",
            SubagentExecutionPolicy::ReadOnlyResearch
            | SubagentExecutionPolicy::ScopedWorkspaceWrite => "agents.enabled=true",
        };
        let web_search_cfg = if permissions.allow_network() {
            "web_search=\"live\""
        } else {
            "web_search=\"disabled\""
        };
        for cfg in [
            "model_provider=\"openai\"",
            "openai_base_url=\"\"",
            "notify=[]",
            "features.hooks=false",
            "features.plugin_hooks=false",
            "features.computer_use=false",
            "features.browser_use=false",
            "features.apps=false",
            agents_cfg,
            "mcp_servers={}",
        ] {
            args.push(OsString::from("-c"));
            args.push(OsString::from(cfg));
        }
        append_codex_mcp_server_args(&mut args, context.mcp_servers())?;
        args.push(OsString::from("-c"));
        args.push(OsString::from(web_search_cfg));
        append_codex_sandbox_args(&mut args, is_full_access, effective_allow_write);
        for image_path in canonical_images {
            args.push(OsString::from("-i"));
            args.push(OsString::from(image_path));
        }
        if let Some(prompt) = context.prompt() {
            // Always place `--` before the positional prompt so prompts starting with `-`
            // cannot be parsed as `codex exec` flags.
            args.push(OsString::from("--"));
            args.push(OsString::from(prompt));
        }
        Ok(args)
    }

    #[allow(clippy::too_many_arguments)]
    fn build_agy_args(
        &self,
        model: &str,
        resolved_reasoning: Option<&str>,
        snapshot: &AssignmentExecutionSnapshot,
        context: &CliExecutionContext,
        canonical_images: &[String],
        effective_allow_write: bool,
        is_full_access: bool,
    ) -> Result<Vec<OsString>, ExecutionSupervisorError> {
        let prompt = context
            .prompt()
            .ok_or(ExecutionSupervisorError::InvalidExecutionContext(
                "Agy print mode requires an explicit prompt",
            ))?;
        let mut args = Vec::new();
        if self.json_stream {
            args.push(OsString::from("--output-format"));
            args.push(OsString::from("stream-json"));
        }
        args.push(OsString::from("--disable-slash-commands"));
        append_agy_model_and_effort_args(&mut args, model, resolved_reasoning)?;
        append_agy_permission_args(
            &mut args,
            snapshot.permissions(),
            effective_allow_write,
            is_full_access,
            context.allow_ssd_build_dir(),
            context.mcp_servers(),
        );
        append_image_dirs(&mut args, canonical_images);
        let effective_prompt = format_prompt_with_images(prompt, canonical_images, "read_file");
        // Agy's --print option can consume the next flag as its prompt. Keep
        // every option first and attach the prompt to --print as one argv value.
        args.push(OsString::from(format!("--print={effective_prompt}")));
        Ok(args)
    }

    #[allow(clippy::too_many_arguments)]
    fn build_claude_args(
        &self,
        model: &str,
        resolved_reasoning: Option<&str>,
        snapshot: &AssignmentExecutionSnapshot,
        context: &CliExecutionContext,
        canonical_images: &[String],
        effective_allow_write: bool,
        is_full_access: bool,
    ) -> Result<Vec<OsString>, ExecutionSupervisorError> {
        let prompt = context
            .prompt()
            .ok_or(ExecutionSupervisorError::InvalidExecutionContext(
                "Claude print mode requires an explicit prompt",
            ))?;
        let mut args = vec![OsString::from("-p")];
        if self.json_stream {
            args.push(OsString::from("--output-format"));
            args.push(OsString::from("stream-json"));
            args.push(OsString::from("--verbose"));
        }
        if context.mcp_servers().is_empty() {
            args.push(OsString::from("--safe-mode"));
        }
        args.push(OsString::from("--no-session-persistence"));
        args.push(OsString::from("--model"));
        args.push(OsString::from(normalize_claude_model_id(model)));
        if let Some(reasoning) = resolved_reasoning {
            let tier = normalize_claude_reasoning_tier(validate_reasoning_tier(reasoning)?);
            args.push(OsString::from("--effort"));
            args.push(OsString::from(tier));
        }
        append_claude_permission_args(
            &mut args,
            snapshot.permissions(),
            effective_allow_write,
            is_full_access,
            context.allow_ssd_build_dir(),
            context.mcp_servers(),
        );
        append_image_dirs(&mut args, canonical_images);
        let effective_prompt = format_prompt_with_images(prompt, canonical_images, "Read");
        args.push(OsString::from("--"));
        args.push(OsString::from(effective_prompt.as_ref()));
        Ok(args)
    }
}

fn append_image_dirs(args: &mut Vec<OsString>, image_paths: &[String]) {
    let mut dirs = BTreeSet::new();
    for image_path in image_paths {
        if let Some(parent) = Path::new(image_path).parent() {
            dirs.insert(parent.to_path_buf());
        }
    }
    for dir in dirs {
        args.push(OsString::from("--add-dir"));
        args.push(dir.as_os_str().to_os_string());
    }
}

fn format_prompt_with_images<'a>(
    prompt: &'a str,
    image_paths: &[String],
    read_tool_name: &str,
) -> Cow<'a, str> {
    if image_paths.is_empty() {
        return Cow::Borrowed(prompt);
    }
    let mut out = format!(
        "[ATTACHED_IMAGES]\nThe user attached local image file(s). Inspect each image path directly with {read_tool_name} before answering:\n"
    );
    for path in image_paths {
        out.push_str("- ");
        out.push_str(path);
        out.push('\n');
    }
    out.push('\n');
    out.push_str(prompt);
    Cow::Owned(out)
}

fn append_codex_mcp_server_args(
    args: &mut Vec<OsString>,
    mcp_servers: &[DagRunMcpServerSpec],
) -> Result<(), ExecutionSupervisorError> {
    for server in mcp_servers {
        match &server.transport {
            DagRunMcpTransport::StreamableHttp { url } => {
                let encoded_url = serde_json::to_string(url).map_err(|_| {
                    ExecutionSupervisorError::InvalidExecutionContext(
                        "failed to encode MCP server url",
                    )
                })?;
                args.push(OsString::from("-c"));
                args.push(OsString::from(format!(
                    "mcp_servers.{}.url={encoded_url}",
                    server.server_id
                )));
            }
            DagRunMcpTransport::Stdio {
                command,
                args: server_args,
            } => {
                let encoded_cmd = serde_json::to_string(command).map_err(|_| {
                    ExecutionSupervisorError::InvalidExecutionContext(
                        "failed to encode MCP server command",
                    )
                })?;
                let encoded_args = serde_json::to_string(server_args).map_err(|_| {
                    ExecutionSupervisorError::InvalidExecutionContext(
                        "failed to encode MCP server args",
                    )
                })?;
                args.push(OsString::from("-c"));
                args.push(OsString::from(format!(
                    "mcp_servers.{}.command={encoded_cmd}",
                    server.server_id
                )));
                args.push(OsString::from("-c"));
                args.push(OsString::from(format!(
                    "mcp_servers.{}.args={encoded_args}",
                    server.server_id
                )));
            }
        }
    }
    Ok(())
}

fn append_claude_permission_args(
    args: &mut Vec<OsString>,
    permissions: heterarchy_orchestration_operations::ExecutionPermissions,
    effective_allow_write: bool,
    is_full_access: bool,
    allow_ssd_build_dir: bool,
    mcp_servers: &[DagRunMcpServerSpec],
) {
    if is_full_access {
        args.push(OsString::from("--permission-mode"));
        args.push(OsString::from("bypassPermissions"));
        args.push(OsString::from("--allow-dangerously-skip-permissions"));
        args.push(OsString::from("--dangerously-skip-permissions"));
        if !permissions.allow_network() {
            args.push(OsString::from("--disallowedTools"));
            args.push(OsString::from("WebSearch,WebFetch"));
        }
    } else if effective_allow_write {
        args.push(OsString::from("--permission-mode"));
        args.push(OsString::from("acceptEdits"));
        args.push(OsString::from("--permission-prompts"));
        args.push(OsString::from("none"));
        let mut allowed: Vec<String> = vec![
            "Read".to_owned(),
            "Glob".to_owned(),
            "Grep".to_owned(),
            "Edit".to_owned(),
            "Write".to_owned(),
            "NotebookEdit".to_owned(),
        ];
        if permissions.allow_local_shell() {
            allowed.push("Bash".to_owned());
        }
        if permissions.allow_network() {
            allowed.push("WebSearch".to_owned());
            allowed.push("WebFetch".to_owned());
        }
        for server in mcp_servers {
            allowed.push(format!("mcp__{}__*", server.server_id));
        }
        args.push(OsString::from("--allowedTools"));
        args.push(OsString::from(allowed.join(",")));
        if !permissions.allow_network() {
            args.push(OsString::from("--disallowedTools"));
            args.push(OsString::from("WebSearch,WebFetch"));
        }
        if let Some(ssd_dir) = ssd_build_writable_dir_if_present() {
            args.push(OsString::from("--add-dir"));
            args.push(ssd_dir.as_os_str().to_os_string());
        }
    } else {
        args.push(OsString::from("--permission-mode"));
        args.push(OsString::from("dontAsk"));
        args.push(OsString::from("--permission-prompts"));
        args.push(OsString::from("none"));
        let tools_csv = if permissions.allow_network() {
            "Read,Glob,Grep,WebSearch,WebFetch"
        } else {
            "Read,Glob,Grep"
        };
        args.push(OsString::from("--tools"));
        args.push(OsString::from(tools_csv));
        let mut allowed_tools = tools_csv.to_owned();
        for server in mcp_servers {
            allowed_tools.push_str(",mcp__");
            allowed_tools.push_str(&server.server_id);
            allowed_tools.push_str("__*");
        }
        args.push(OsString::from("--allowedTools"));
        args.push(OsString::from(allowed_tools));
        if !permissions.allow_network() {
            args.push(OsString::from("--disallowedTools"));
            args.push(OsString::from("WebSearch,WebFetch"));
        }
        if allow_ssd_build_dir
            && permissions.allow_local_shell()
            && let Some(ssd_dir) = ssd_build_writable_dir_if_present()
        {
            args.push(OsString::from("--add-dir"));
            args.push(ssd_dir.as_os_str().to_os_string());
        }
    }
}

fn ssd_build_writable_dir_if_present() -> Option<&'static Path> {
    let ssd_root = Path::new(FORBIDDEN_SSD_BUILD_PREFIX);
    ssd_root.is_dir().then_some(ssd_root)
}

fn append_codex_sandbox_args(
    args: &mut Vec<OsString>,
    is_full_access: bool,
    effective_allow_write: bool,
) {
    if is_full_access {
        args.push(OsString::from("--dangerously-bypass-approvals-and-sandbox"));
        args.push(OsString::from("-s"));
        args.push(OsString::from("danger-full-access"));
    } else if effective_allow_write {
        // `--approve-for-me` implies `workspace-write` internally and
        // conflicts with `-s <SANDBOX_MODE>` in `codex exec`.
        args.push(OsString::from("--approve-for-me"));
        if let Some(ssd_dir) = ssd_build_writable_dir_if_present() {
            args.push(OsString::from("--add-dir"));
            args.push(ssd_dir.as_os_str().to_os_string());
        }
    } else {
        args.push(OsString::from("-s"));
        args.push(OsString::from("read-only"));
    }
}

fn append_agy_model_and_effort_args(
    args: &mut Vec<OsString>,
    model: &str,
    resolved_reasoning: Option<&str>,
) -> Result<(), ExecutionSupervisorError> {
    let effective_model = normalize_agy_model_id(model, resolved_reasoning.is_some());
    args.push(OsString::from("--model"));
    args.push(OsString::from(effective_model.as_ref()));
    if let Some(reasoning) = resolved_reasoning {
        let tier = normalize_agy_reasoning_tier(
            validate_reasoning_tier(reasoning)?,
            effective_model.as_ref(),
        );
        args.push(OsString::from("--effort"));
        args.push(OsString::from(tier));
    }
    Ok(())
}

fn append_agy_permission_args(
    args: &mut Vec<OsString>,
    permissions: heterarchy_orchestration_operations::ExecutionPermissions,
    effective_allow_write: bool,
    is_full_access: bool,
    allow_ssd_build_dir: bool,
    mcp_servers: &[DagRunMcpServerSpec],
) {
    if is_full_access {
        args.push(OsString::from("--dangerously-skip-permissions"));
    } else if effective_allow_write {
        args.push(OsString::from("--mode"));
        args.push(OsString::from("accept-edits"));
        args.push(OsString::from("--sandbox"));
        if let Some(ssd_dir) = ssd_build_writable_dir_if_present() {
            args.push(OsString::from("--add-dir"));
            args.push(ssd_dir.as_os_str().to_os_string());
        }
        if permissions.allow_local_shell() || !mcp_servers.is_empty() {
            let settings_json = build_agy_workspace_write_settings_json(
                permissions.allow_local_shell(),
                permissions.allow_network(),
                mcp_servers,
            );
            args.push(OsString::from("--settings"));
            args.push(OsString::from(settings_json));
        }
    } else {
        let settings_json =
            build_agy_read_only_settings_json(permissions.allow_network(), mcp_servers);
        args.push(OsString::from("--sandbox"));
        if allow_ssd_build_dir
            && permissions.allow_local_shell()
            && let Some(ssd_dir) = ssd_build_writable_dir_if_present()
        {
            args.push(OsString::from("--add-dir"));
            args.push(ssd_dir.as_os_str().to_os_string());
        }
        args.push(OsString::from("--settings"));
        args.push(OsString::from(settings_json));
    }
}

fn build_agy_workspace_write_settings_json(
    allow_local_shell: bool,
    allow_network: bool,
    mcp_servers: &[DagRunMcpServerSpec],
) -> String {
    let mut deny: Vec<&str> = Vec::new();
    let mut allow: Vec<String> = Vec::new();
    if allow_local_shell {
        allow.push("command(*)".to_owned());
    }
    if allow_network {
        allow.push("read_url(*)".to_owned());
    } else {
        deny.push("download_url(*)");
        deny.push("execute_url(*)");
    }
    for server in mcp_servers {
        allow.push(format!("mcp({}/*)", server.server_id));
    }
    serde_json::json!({
        "permissions": {
            "deny": deny,
            "allow": allow,
        }
    })
    .to_string()
}

fn build_agy_read_only_settings_json(
    allow_network: bool,
    mcp_servers: &[DagRunMcpServerSpec],
) -> String {
    const ALLOW_BASE: [&str; 24] = [
        "command(ls)",
        "command(find)",
        "command(rg)",
        "command(grep)",
        "command(cat)",
        "command(head)",
        "command(tail)",
        "command(wc)",
        "command(tree)",
        "command(pwd)",
        "command(git status)",
        "command(git log)",
        "command(git diff)",
        "command(git show)",
        "command(git branch)",
        "command(codegraph *)",
        "command(.codex/rust-ssd *)",
        "command(cargo test*)",
        "command(cargo check*)",
        "command(cargo clippy*)",
        "command(npm test*)",
        "command(npm run *)",
        "command(uv run pytest*)",
        "command(python3 *)",
    ];
    // `mcp(*)` is an explicit deny only when no R2 MCP servers are mounted: absent
    // rules fall back to "ask", which headless `agy` auto-denies by ending the turn
    // with no output. When workspace MCP servers are mounted, omit `mcp(*)` from
    // `deny` and explicitly allow `mcp(<server_id>/*)` for each mounted server.
    let mut deny: Vec<&str> = vec![
        "write_file(*)",
        "download_url(*)",
        "execute_url(*)",
        "unsandboxed(*)",
    ];
    if mcp_servers.is_empty() {
        deny.push("mcp(*)");
    }
    let mut allow: Vec<String> = ALLOW_BASE.iter().map(|rule| (*rule).to_owned()).collect();
    if allow_network {
        allow.push("read_url(*)".to_owned());
    }
    for server in mcp_servers {
        allow.push(format!("mcp({}/*)", server.server_id));
    }
    serde_json::json!({
        "permissions": {
            "deny": deny,
            "allow": allow,
        }
    })
    .to_string()
}
