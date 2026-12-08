//! HTTP wire contracts for operator-managed CLI configuration.
//! Codex (`codex exec --json`), Antigravity (`agy --output-format stream-json --print=<prompt>`),
//! and Claude Code (`claude -p --output-format stream-json --verbose`).

use heterarchy_orchestration_runtime::execution_supervisor::{
    CliExecutableResolver, SnapshotCliEvents,
};
pub use heterarchy_orchestration_runtime::execution_supervisor::{
    CliJsonStreamEvent, parse_agy_stream_json_line, parse_claude_stream_json_line,
    parse_codex_jsonl_line,
};
use serde::{Deserialize, Serialize};
use uuid::Uuid;

/// The ordered, bounded CLI event prefix captured for one execution snapshot.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SnapshotCliEventsResponse {
    pub snapshot_id: Uuid,
    pub events: Vec<CliJsonStreamEvent>,
    pub lines: Vec<String>,
    pub closed: bool,
    pub truncated: bool,
}

impl From<SnapshotCliEvents> for SnapshotCliEventsResponse {
    fn from(capture: SnapshotCliEvents) -> Self {
        Self {
            snapshot_id: capture.snapshot_id(),
            lines: capture.formatted_lines().collect(),
            closed: capture.closed(),
            truncated: capture.truncated(),
            events: capture.into_events(),
        }
    }
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct CliConfigUpdateRequest {
    #[serde(default)]
    pub codex_binary: Option<String>,
    #[serde(default)]
    pub agy_binary: Option<String>,
    #[serde(default)]
    pub claude_binary: Option<String>,
    #[serde(default)]
    pub codex_enabled: Option<bool>,
    #[serde(default)]
    pub agy_enabled: Option<bool>,
    #[serde(default)]
    pub claude_enabled: Option<bool>,
    #[serde(default)]
    pub json_stream: Option<bool>,
    #[serde(default)]
    pub excluded_build_root: Option<String>,
}

#[allow(
    clippy::struct_excessive_bools,
    reason = "frozen camelCase HTTP wire contract exposes flat per-CLI enabled flags and jsonStream"
)]
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CliConfigResponse {
    pub codex_binary: String,
    pub agy_binary: String,
    pub claude_binary: String,
    pub codex_enabled: bool,
    pub agy_enabled: bool,
    pub claude_enabled: bool,
    pub json_stream: bool,
    pub codex_json_flag: String,
    pub agy_json_flag: String,
    pub claude_json_flag: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub excluded_build_root: Option<String>,
}

impl CliConfigResponse {
    #[must_use]
    pub fn from_resolver(resolver: &CliExecutableResolver) -> Self {
        let json_stream = resolver.json_stream();
        Self {
            codex_binary: resolver.codex_binary().to_string_lossy().into_owned(),
            agy_binary: resolver.agy_binary().to_string_lossy().into_owned(),
            claude_binary: resolver.claude_binary().to_string_lossy().into_owned(),
            codex_enabled: resolver.codex_enabled(),
            agy_enabled: resolver.agy_enabled(),
            claude_enabled: resolver.claude_enabled(),
            json_stream,
            codex_json_flag: if json_stream {
                "exec --json".to_owned()
            } else {
                "exec".to_owned()
            },
            agy_json_flag: if json_stream {
                "--output-format stream-json --print=<prompt>".to_owned()
            } else {
                "--print=<prompt>".to_owned()
            },
            claude_json_flag: if json_stream {
                "-p --output-format stream-json --verbose".to_owned()
            } else {
                "-p".to_owned()
            },
            excluded_build_root: resolver
                .excluded_build_root()
                .map(|path| path.to_string_lossy().into_owned()),
        }
    }
}
