//! Validated workspace-scoped R2 MCP server specifications for DAG-run turns.
//!
//! Single validation authority shared by the launch HTTP boundary,
//! [`super::CliExecutionContext`], and role-scoped DAG turn dispatch.

use std::collections::BTreeSet;
use std::path::{Component, Path};

use super::path_guard::is_forbidden_mcp_command_path;

/// Maximum number of workspace-scoped MCP servers permitted on one DAG run.
pub const MAX_DAG_RUN_MCP_SERVERS: usize = 16;
/// Maximum ASCII byte length of one MCP `serverId` (`^[a-z0-9][a-z0-9_-]{0,63}$`).
pub const MAX_DAG_RUN_MCP_SERVER_ID_BYTES: usize = 64;
const MAX_DAG_RUN_MCP_COMMAND_BYTES: usize = 1024;
const MAX_DAG_RUN_MCP_ARGS: usize = 64;
const MAX_DAG_RUN_MCP_ARG_BYTES: usize = 4096;
const MAX_DAG_RUN_MCP_URL_BYTES: usize = 2048;

/// Role-gating access classification for one workspace-scoped MCP server.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DagRunMcpAccessClass {
    /// Mounted for all DAG-run roles (including read-only Coordinator/Verifier/Researcher turns).
    ReadOnly,
    /// Mounted ONLY for writable `Worker`/`Helper` turns (`allow_workspace_write == true`).
    WriteCapable,
}

impl DagRunMcpAccessClass {
    /// Parse a wire `accessClass` token (`"read_only"` | `"write_capable"`, ASCII case-insensitive).
    ///
    /// # Errors
    /// Rejects unrecognized or control-character-bearing access classes.
    pub fn parse(raw: &str) -> Result<Self, &'static str> {
        let trimmed = raw.trim();
        if trimmed.eq_ignore_ascii_case("read_only") {
            Ok(Self::ReadOnly)
        } else if trimmed.eq_ignore_ascii_case("write_capable") {
            Ok(Self::WriteCapable)
        } else {
            Err("mcpServers accessClass must be 'read_only' or 'write_capable'")
        }
    }

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::ReadOnly => "read_only",
            Self::WriteCapable => "write_capable",
        }
    }
}

/// Transport configuration for one mounted workspace-scoped MCP server.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum DagRunMcpTransport {
    Stdio { command: String, args: Vec<String> },
    StreamableHttp { url: String },
}

/// Validated workspace-scoped MCP server specification mounted into DAG-run CLI turns.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct DagRunMcpServerSpec {
    pub server_id: String,
    pub transport: DagRunMcpTransport,
    pub access_class: DagRunMcpAccessClass,
}

/// Validate a canonical MCP `serverId` matching `^[a-z0-9][a-z0-9_-]{0,63}$`.
///
/// # Errors
/// Rejects empty, oversized, uppercase, whitespace, or metacharacter-bearing IDs.
pub fn validate_mcp_server_id(server_id: &str) -> Result<(), &'static str> {
    let bytes = server_id.as_bytes();
    if bytes.is_empty() || bytes.len() > MAX_DAG_RUN_MCP_SERVER_ID_BYTES {
        return Err("mcpServers serverId must be 1..=64 ASCII characters");
    }
    let first = bytes[0];
    if !(first.is_ascii_lowercase() || first.is_ascii_digit()) {
        return Err("mcpServers serverId must match ^[a-z0-9][a-z0-9_-]{0,63}$");
    }
    if !bytes[1..]
        .iter()
        .all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || *b == b'_' || *b == b'-')
    {
        return Err("mcpServers serverId must match ^[a-z0-9][a-z0-9_-]{0,63}$");
    }
    Ok(())
}

/// Validate a `stdio` MCP executable path against absolute/clean/SSD-exclusion invariants.
///
/// # Errors
/// Rejects empty, whitespace-padded, control-char, relative, `.`/`..`-bearing,
/// directory-trailing, or `/Volumes/256.SSD/RustBuild` (and `excluded_root`) paths.
pub fn validate_mcp_stdio_command_with_excluded(
    command: &str,
    excluded_root: Option<&Path>,
) -> Result<(), &'static str> {
    if command.is_empty()
        || command.len() > MAX_DAG_RUN_MCP_COMMAND_BYTES
        || command.trim() != command
        || command.bytes().any(|b| b < 0x20 || b == 0x7F)
    {
        return Err("stdio MCP command must be a clean NUL/control-free absolute executable path");
    }
    if !command.starts_with('/') || command.ends_with('/') || command.contains("//") {
        return Err("stdio MCP command must be a clean absolute executable path");
    }
    if command
        .split('/')
        .any(|segment| segment == "." || segment == "..")
    {
        return Err("stdio MCP command must not contain '.' or '..' segments");
    }
    let path = Path::new(command);
    let mut components = path.components();
    if !matches!(components.next(), Some(Component::RootDir)) {
        return Err("stdio MCP command must be an absolute POSIX path");
    }
    let mut has_normal = false;
    for component in components {
        match component {
            Component::Normal(_) => has_normal = true,
            Component::RootDir
            | Component::CurDir
            | Component::ParentDir
            | Component::Prefix(_) => {
                return Err("stdio MCP command must be a clean absolute POSIX path");
            }
        }
    }
    if !has_normal {
        return Err("stdio MCP command cannot be '/'");
    }
    if is_forbidden_mcp_command_path(path, excluded_root) {
        return Err("stdio MCP command cannot reside under /Volumes/256.SSD/RustBuild");
    }
    Ok(())
}

/// Validate `stdio` MCP argument vector bounds and absence of NUL/control characters.
///
/// # Errors
/// Rejects oversized argument lists/entries or any NUL/ASCII control byte.
pub fn validate_mcp_stdio_args(args: &[String]) -> Result<(), &'static str> {
    if args.len() > MAX_DAG_RUN_MCP_ARGS {
        return Err("stdio MCP args exceed maximum count");
    }
    for arg in args {
        if arg.len() > MAX_DAG_RUN_MCP_ARG_BYTES || arg.bytes().any(|b| b < 0x20 || b == 0x7F) {
            return Err("stdio MCP args must not contain NUL or control characters");
        }
    }
    Ok(())
}

/// Validate a `streamable_http` MCP URL (`http://` or `https://`, non-empty host,
/// no NUL/control/whitespace).
///
/// # Errors
/// Rejects empty, oversized, non-HTTP(S), hostless, control-char, or whitespace-bearing URLs.
pub fn validate_mcp_http_url(url: &str) -> Result<(), &'static str> {
    if url.is_empty()
        || url.len() > MAX_DAG_RUN_MCP_URL_BYTES
        || url.bytes().any(|b| b < 0x20 || b == 0x7F)
        || url.chars().any(char::is_whitespace)
    {
        return Err("streamable_http MCP url must not contain whitespace or control characters");
    }
    let rest = url
        .strip_prefix("http://")
        .or_else(|| url.strip_prefix("https://"))
        .ok_or("streamable_http MCP url must start with 'http://' or 'https://'")?;
    let authority = rest.split(['/', '?', '#']).next().unwrap_or("");
    if authority.is_empty() || authority.starts_with(':') {
        return Err("streamable_http MCP url must specify a host");
    }
    Ok(())
}

/// Parse and validate one wire MCP server record into a [`DagRunMcpServerSpec`].
///
/// # Errors
/// Fails closed on any schema, transport-field mismatch, path, URL, or access-class violation.
pub fn parse_dag_run_mcp_server_spec_with_excluded(
    server_id: &str,
    transport: &str,
    command: Option<&str>,
    args: &[String],
    url: Option<&str>,
    access_class: &str,
    excluded_root: Option<&Path>,
) -> Result<DagRunMcpServerSpec, &'static str> {
    validate_mcp_server_id(server_id)?;
    let parsed_access = DagRunMcpAccessClass::parse(access_class)?;
    let transport_trimmed = transport.trim();
    let parsed_transport = if transport_trimmed.eq_ignore_ascii_case("stdio") {
        if url.is_some() {
            return Err("stdio MCP server must not specify url");
        }
        let Some(cmd) = command else {
            return Err("stdio MCP server requires command");
        };
        validate_mcp_stdio_command_with_excluded(cmd, excluded_root)?;
        validate_mcp_stdio_args(args)?;
        DagRunMcpTransport::Stdio {
            command: cmd.to_owned(),
            args: args.to_vec(),
        }
    } else if transport_trimmed.eq_ignore_ascii_case("streamable_http") {
        if command.is_some() {
            return Err("streamable_http MCP server must not specify command");
        }
        if !args.is_empty() {
            return Err("streamable_http MCP server must not specify args");
        }
        let Some(raw_url) = url else {
            return Err("streamable_http MCP server requires url");
        };
        validate_mcp_http_url(raw_url)?;
        DagRunMcpTransport::StreamableHttp {
            url: raw_url.to_owned(),
        }
    } else {
        return Err("mcpServers transport must be 'stdio' or 'streamable_http'");
    };
    Ok(DagRunMcpServerSpec {
        server_id: server_id.to_owned(),
        transport: parsed_transport,
        access_class: parsed_access,
    })
}

/// Validate a bounded, duplicate-free slice of [`DagRunMcpServerSpec`]s.
///
/// # Errors
/// Rejects lists exceeding [`MAX_DAG_RUN_MCP_SERVERS`], duplicate `server_id`s,
/// or any invalid server transport/ID fields.
pub fn validate_dag_run_mcp_servers(servers: &[DagRunMcpServerSpec]) -> Result<(), &'static str> {
    validate_dag_run_mcp_servers_with_excluded(servers, None)
}

/// Validate a bounded, duplicate-free slice of [`DagRunMcpServerSpec`]s against
/// both canonical SSD exclusions and an optional runtime `excluded_root`.
///
/// # Errors
/// Rejects lists exceeding [`MAX_DAG_RUN_MCP_SERVERS`], duplicate `server_id`s,
/// or any invalid server transport/ID fields.
pub fn validate_dag_run_mcp_servers_with_excluded(
    servers: &[DagRunMcpServerSpec],
    excluded_root: Option<&Path>,
) -> Result<(), &'static str> {
    if servers.len() > MAX_DAG_RUN_MCP_SERVERS {
        return Err("mcpServers exceeds maximum of 16 servers");
    }
    let mut seen_ids = BTreeSet::new();
    for spec in servers {
        validate_mcp_server_id(&spec.server_id)?;
        if !seen_ids.insert(spec.server_id.as_str()) {
            return Err("mcpServers contains duplicate serverId");
        }
        match &spec.transport {
            DagRunMcpTransport::Stdio { command, args } => {
                validate_mcp_stdio_command_with_excluded(command, excluded_root)?;
                validate_mcp_stdio_args(args)?;
            }
            DagRunMcpTransport::StreamableHttp { url } => {
                validate_mcp_http_url(url)?;
            }
        }
    }
    Ok(())
}

/// Filter workspace MCP servers for one dispatched DAG-run turn:
/// - Always retain [`DagRunMcpAccessClass::ReadOnly`].
/// - Retain [`DagRunMcpAccessClass::WriteCapable`] ONLY when `allow_write_mcp` is `true`.
#[must_use]
pub fn filter_dag_run_mcp_servers_for_turn(
    servers: &[DagRunMcpServerSpec],
    allow_write_mcp: bool,
) -> Vec<DagRunMcpServerSpec> {
    servers
        .iter()
        .filter(|spec| match spec.access_class {
            DagRunMcpAccessClass::ReadOnly => true,
            DagRunMcpAccessClass::WriteCapable => allow_write_mcp,
        })
        .cloned()
        .collect()
}
