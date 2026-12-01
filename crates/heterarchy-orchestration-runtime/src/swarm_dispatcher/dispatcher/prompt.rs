//! Worker wakeup prompt formatting and [`CliExecutionContext`] assembly for
//! dispatched Swarm member turns.

use std::borrow::Cow;
use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::net::SocketAddr;
use std::path::Path;

use heterarchy_orchestration_operations::{SwarmRoleKind, SwarmWakeupBatch};
use heterarchy_orchestration_policy::organization_governance::is_model_excluded_in_set;
use heterarchy_orchestration_sessions::AgentProfileId;

use super::SwarmDispatchTurnRequest;
use crate::execution_supervisor::{
    CliExecutionContext, ExecutionSupervisorError, MAX_CLI_PROMPT_BYTES, SubagentExecutionPolicy,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct AllowedSwarmProfileSummary {
    pub(super) profile_id: AgentProfileId,
    pub(super) display_name: String,
    pub(super) cli_engine: &'static str,
    pub(super) model_id: String,
    pub(super) reasoning: Option<String>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CompletedUpstreamTurnSummary {
    pub(super) roster_name: String,
    pub(super) role_kind: SwarmRoleKind,
    pub(super) attempt: u32,
    pub(super) summary: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct SwarmTurnPolicyContext {
    pub(super) max_members: u32,
    pub(super) active_member_count: usize,
    pub(super) max_spawn_depth: u8,
    pub(super) required_verifier_quorum: u32,
    pub(super) excluded_models: BTreeSet<String>,
    pub(super) allowed_profiles: Vec<AllowedSwarmProfileSummary>,
    pub(super) converged_commit_oid: Option<String>,
    pub(super) converged_diff_digest_hex: Option<String>,
    pub(super) upstream_turn_outputs: Vec<CompletedUpstreamTurnSummary>,
}

struct SwarmBenchmarkModelSpec {
    engine: &'static str,
    model_id: &'static str,
    strength: &'static str,
    effects: &'static str,
}

const SWARM_BENCHMARK_MODELS: &[SwarmBenchmarkModelSpec] = &[
    SwarmBenchmarkModelSpec {
        engine: "codex",
        model_id: "gpt-6.2-sol",
        strength: "deep contract & formal verification",
        effects: "low|medium|high|xhigh|ultra",
    },
    SwarmBenchmarkModelSpec {
        engine: "codex",
        model_id: "gpt-6.2-astra",
        strength: "orchestration & architecture decomposition",
        effects: "low|medium|high|xhigh|ultra",
    },
    SwarmBenchmarkModelSpec {
        engine: "codex",
        model_id: "gpt-6.1-terra",
        strength: "large-codebase systems refactoring",
        effects: "low|medium|high|xhigh",
    },
    SwarmBenchmarkModelSpec {
        engine: "codex",
        model_id: "gpt-6.1-sol",
        strength: "precision bug analysis & verification",
        effects: "low|medium|high|xhigh",
    },
    SwarmBenchmarkModelSpec {
        engine: "codex",
        model_id: "gpt-6-astra",
        strength: "structural planning & coordination",
        effects: "low|medium|high|xhigh",
    },
    SwarmBenchmarkModelSpec {
        engine: "codex",
        model_id: "gpt-6-luna",
        strength: "isolated slice implementation & execution",
        effects: "low|medium|high|max",
    },
    SwarmBenchmarkModelSpec {
        engine: "agy",
        model_id: "claude-opus-5-5",
        strength: "deep design & code review",
        effects: "low|medium|high",
    },
    SwarmBenchmarkModelSpec {
        engine: "agy",
        model_id: "claude-sonnet-5-5",
        strength: "balanced implementation & review",
        effects: "low|medium|high",
    },
    SwarmBenchmarkModelSpec {
        engine: "agy",
        model_id: "gemini-4-hydrogen",
        strength: "cross-provider deep synthesis & verification",
        effects: "low|medium|high|extra",
    },
    SwarmBenchmarkModelSpec {
        engine: "agy",
        model_id: "gemini-4-neon",
        strength: "tactical lead & frontend/UX synthesis",
        effects: "low|medium|high|extra",
    },
    SwarmBenchmarkModelSpec {
        engine: "agy",
        model_id: "gemini-4-carbon",
        strength: "balanced full-stack implementation & exploration",
        effects: "low|medium|high",
    },
    SwarmBenchmarkModelSpec {
        engine: "agy",
        model_id: "gemini-4-argon",
        strength: "high-speed parallel exploration",
        effects: "low|medium|high",
    },
];

const SWARM_BOARD_CLI_INSTRUCTIONS: &str = include_str!("swarm_board_cli.md");

pub(super) const fn resolve_node_subagent_policy(
    allow_subagents: bool,
    role_kind: SwarmRoleKind,
) -> SubagentExecutionPolicy {
    if !allow_subagents {
        return SubagentExecutionPolicy::Disabled;
    }
    match role_kind {
        SwarmRoleKind::Coordinator | SwarmRoleKind::Verifier | SwarmRoleKind::Monitor => {
            SubagentExecutionPolicy::ReadOnlyResearch
        }
        SwarmRoleKind::Worker | SwarmRoleKind::Helper => {
            SubagentExecutionPolicy::ScopedWorkspaceWrite
        }
    }
}

pub(super) fn build_swarm_execution_context(
    request: &SwarmDispatchTurnRequest,
    wakeup_batch: &SwarmWakeupBatch,
    policy: Option<&SwarmTurnPolicyContext>,
    orchestration_backend_addr: Option<SocketAddr>,
    worker_bearer_file: Option<&Path>,
) -> Result<CliExecutionContext, ExecutionSupervisorError> {
    let role_kind = wakeup_batch.member().role_kind();
    let subagent_policy = resolve_node_subagent_policy(request.allow_subagents, role_kind);
    let request_full_access = request.permissions.allow_workspace_write()
        && request.permissions.allow_local_shell()
        && request.permissions.allow_network();
    let allow_ssd_build_dir =
        role_kind == SwarmRoleKind::Verifier && request.permissions.allow_local_shell();
    let has_worker_bearer = worker_bearer_file.is_some();
    let prompt =
        format_swarm_wakeup_prompt(wakeup_batch, policy, subagent_policy, has_worker_bearer);
    let mut context = CliExecutionContext::new()
        .with_prompt(prompt)?
        .with_workspace_id(request.workspace_id)?
        .with_swarm_run_id(request.swarm_run_id)?
        .with_swarm_member_id(request.member_id)?
        .with_subagent_policy(subagent_policy)
        .with_unsandboxed_full_access(request_full_access)
        .with_allow_ssd_build_dir(allow_ssd_build_dir);
    if let Some(addr) = orchestration_backend_addr {
        context = context.with_orchestration_backend_addr(addr)?;
    }
    if let Some(bearer_file) = worker_bearer_file {
        context = context.with_bearer_file(bearer_file.to_path_buf())?;
    }
    Ok(context)
}

fn is_valid_roster_token_char(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || ch == '-' || ch == '_'
}

/// Extracts leading `@<roster>` mention targets from the header line of a board message
/// (also handling multi-chunk tails where `@<roster>` precedes `[실행 계획 컨텍스트 k/N]`).
fn parse_leading_mention_targets(body: &str) -> (bool, Vec<&str>) {
    let trimmed = body.trim_start();
    let Some(first_line) = trimmed.lines().next() else {
        return (false, Vec::new());
    };
    let line = first_line.trim();
    if !line.starts_with('@') {
        return (false, Vec::new());
    }
    let mut mentions_all = false;
    let mut targets = Vec::new();
    for token in line.split_whitespace() {
        let Some(raw) = token.strip_prefix('@') else {
            break;
        };
        let clean = raw.trim_end_matches(|c: char| !is_valid_roster_token_char(c));
        if clean.is_empty() || !clean.chars().all(is_valid_roster_token_char) {
            break;
        }
        if clean.eq_ignore_ascii_case("all") {
            mentions_all = true;
        } else {
            targets.push(clean);
        }
    }
    (mentions_all, targets)
}

fn message_exclusively_targets_other_peer(
    msg: &heterarchy_orchestration_operations::SwarmBoardMessage,
    self_roster_name: &str,
    self_role: SwarmRoleKind,
    has_direct_self_brief: bool,
    batch_mentions_all: bool,
) -> bool {
    let (mentions_all, targets) = parse_leading_mention_targets(msg.body());
    if mentions_all {
        return false;
    }
    if targets.is_empty() {
        // Multi-chunk operator prompts attach `@coordinator` only to the final chunk; exclude
        // preceding operator chunks from downstream Worker/Helper prompts once dedicated `@worker-*`
        // slice briefs exist on `#main`.
        return msg.author_member_id().is_none()
            && matches!(self_role, SwarmRoleKind::Worker | SwarmRoleKind::Helper)
            && has_direct_self_brief
            && !batch_mentions_all;
    }
    if targets
        .iter()
        .any(|target| target.eq_ignore_ascii_case(self_roster_name))
    {
        return false;
    }
    // Never leak a message addressed exclusively to `@coordinator` into a Worker/Helper turn
    // once that Worker/Helper already has its own dedicated `@<worker>` slice brief on `#main`.
    let targets_only_coordinator = targets
        .iter()
        .all(|target| target.eq_ignore_ascii_case("coordinator"));
    if targets_only_coordinator {
        return matches!(self_role, SwarmRoleKind::Worker | SwarmRoleKind::Helper)
            && has_direct_self_brief;
    }
    // Exclude messages explicitly addressed to sibling workers/verifiers (`@worker-2`, `@verifier-1`, etc.).
    true
}

fn extract_exclusive_self_directive(
    messages: &[&heterarchy_orchestration_operations::SwarmBoardMessage],
    self_roster_name: &str,
) -> Option<String> {
    let mut direct_bodies: Vec<String> = Vec::new();
    for msg in messages {
        let (mentions_all, targets) = parse_leading_mention_targets(msg.body());
        if !mentions_all
            && targets
                .iter()
                .any(|target| target.eq_ignore_ascii_case(self_roster_name))
        {
            let rest = msg
                .body()
                .trim_start()
                .lines()
                .skip(1)
                .collect::<Vec<_>>()
                .join("\n");
            let trimmed = rest.trim();
            if !trimmed.is_empty() {
                direct_bodies.push(trimmed.replace('\0', ""));
            }
        }
    }
    if !direct_bodies.is_empty() {
        return Some(direct_bodies.join("\n\n"));
    }

    // Fallback for `@all` multi-slot headers (`worker-1: <objective>`): hoist only this member's line.
    let prefix = format!("{}:", self_roster_name.to_ascii_lowercase());
    for msg in messages {
        for raw_line in msg.body().lines() {
            let trimmed = raw_line.trim();
            if trimmed.to_ascii_lowercase().starts_with(&prefix) {
                let directive = trimmed[prefix.len()..].trim();
                if !directive.is_empty() {
                    return Some(directive.replace('\0', ""));
                }
            }
        }
    }
    None
}

fn append_wakeup_message_lines(
    prompt: &mut String,
    relevant_messages: &[&heterarchy_orchestration_operations::SwarmBoardMessage],
    has_worker_bearer: bool,
) {
    if relevant_messages.is_empty() {
        let empty_hint = if has_worker_bearer {
            "(no board messages in claimed delta; inspect swarm status and proceed)"
        } else {
            "(no board messages in claimed delta; use the upstream stage outputs provided below and proceed)"
        };
        let _ = writeln!(prompt, "{empty_hint}");
        return;
    }
    for msg in relevant_messages {
        let clean_body: Cow<'_, str> = if msg.body().contains('\0') {
            Cow::Owned(msg.body().replace('\0', ""))
        } else {
            Cow::Borrowed(msg.body())
        };
        match msg.author_epoch() {
            Some(epoch) => {
                let _ = writeln!(
                    prompt,
                    "[#{} #{}:@{} (epoch {})] {}",
                    msg.sequence(),
                    msg.channel_name(),
                    msg.author_roster_name(),
                    epoch,
                    clean_body,
                );
            }
            None => {
                let _ = writeln!(
                    prompt,
                    "[#{} #{}:@{}] {}",
                    msg.sequence(),
                    msg.channel_name(),
                    msg.author_roster_name(),
                    clean_body,
                );
            }
        }
    }
}

pub(super) fn format_swarm_wakeup_prompt(
    batch: &SwarmWakeupBatch,
    policy: Option<&SwarmTurnPolicyContext>,
    subagent_policy: SubagentExecutionPolicy,
    has_worker_bearer: bool,
) -> String {
    let member = batch.member();
    let self_name = member.roster_name();
    let role_kind = member.role_kind();
    let has_direct_self_brief = batch.messages().iter().any(|msg| {
        let (mentions_all, targets) = parse_leading_mention_targets(msg.body());
        !mentions_all
            && targets
                .iter()
                .any(|target| target.eq_ignore_ascii_case(self_name))
    });
    let batch_mentions_all = batch
        .messages()
        .iter()
        .any(|msg| parse_leading_mention_targets(msg.body()).0);
    let relevant_messages: Vec<&heterarchy_orchestration_operations::SwarmBoardMessage> = batch
        .messages()
        .iter()
        .filter(|msg| {
            !message_exclusively_targets_other_peer(
                msg,
                self_name,
                role_kind,
                has_direct_self_brief,
                batch_mentions_all,
            )
        })
        .collect();

    let mut prompt = String::new();
    let _ = writeln!(
        &mut prompt,
        "Swarm wakeup delta for @{} (role={:?}, epoch={}, seq={}..={}):",
        self_name,
        role_kind,
        member.attempt_epoch(),
        batch.committed_seen_seq(),
        batch.inflight_target_seq(),
    );

    if matches!(role_kind, SwarmRoleKind::Worker | SwarmRoleKind::Helper)
        && let Some(exclusive_directive) =
            extract_exclusive_self_directive(&relevant_messages, self_name)
    {
        let _ = writeln!(
            &mut prompt,
            "\n## Exclusive Slice Assignment for @{self_name} (PRIMARY MANDATE)\n\
             {exclusive_directive}\n\
             - Execute ONLY `@{self_name}`'s assigned slice and `OWNED_FILES` above. Any tasks or files assigned to sibling workers (e.g. other `@worker-*` entries in shared context) are STRICTLY OUT OF SCOPE for `@{self_name}`.\n"
        );
    }

    append_wakeup_message_lines(&mut prompt, &relevant_messages, has_worker_bearer);
    if let Some(policy_ctx) = policy {
        append_swarm_policy_section(&mut prompt, role_kind, policy_ctx, has_worker_bearer);
    }
    append_swarm_workspace_authority_section(&mut prompt, role_kind, self_name);
    append_node_subagent_policy_section(&mut prompt, role_kind, subagent_policy);
    if has_worker_bearer {
        prompt.push_str(SWARM_BOARD_CLI_INSTRUCTIONS);
    } else {
        append_direct_turn_output_contract(&mut prompt);
    }
    if prompt.len() > MAX_CLI_PROMPT_BYTES {
        truncate_utf8_to_max_bytes(&mut prompt, MAX_CLI_PROMPT_BYTES);
    }
    prompt
}

fn append_direct_turn_output_contract(prompt: &mut String) {
    prompt.push_str(
        "\n## Turn Output Contract\n\
         - `HETERARCHY_ORCHESTRATION_BEARER_FILE` is intentionally not provisioned for this direct-turn pipeline.\n\
         - All relevant upstream stage outputs are provided verbatim in this prompt above.\n\
         - Do NOT invoke `heterarchy-orchestration-backend swarm` commands (`status`, `read`, `post`, `member-add`, or `verdict`) — they require a bearer file and will fail.\n\
         - Execute your assigned role directly and emit your complete deliverable directly in your CLI response.\n",
    );
}

fn append_upstream_turn_outputs_section(
    prompt: &mut String,
    outputs: &[CompletedUpstreamTurnSummary],
) {
    if outputs.is_empty() {
        return;
    }
    prompt.push_str("\n## Completed Upstream Swarm Turn Outputs\n");
    for item in outputs {
        let _ = writeln!(
            prompt,
            "### @{name} ({role:?}, attempt {attempt})\n{body}\n",
            name = item.roster_name,
            role = item.role_kind,
            attempt = item.attempt,
            body = item.summary,
        );
    }
}

fn append_allowed_model_catalog(prompt: &mut String, excluded_models: &BTreeSet<String>) {
    prompt.push_str("### Allowed Model Catalog (pick per sub-task strength)\n");
    for spec in SWARM_BENCHMARK_MODELS {
        if is_model_excluded_in_set(spec.model_id, excluded_models) {
            continue;
        }
        let _ = writeln!(
            prompt,
            "- `{}:{}` — {} (effects: `{}`)",
            spec.engine, spec.model_id, spec.strength, spec.effects,
        );
    }
}

fn append_non_coordinator_policy_section(
    prompt: &mut String,
    role_kind: SwarmRoleKind,
    policy: &SwarmTurnPolicyContext,
    excluded_summary: &str,
    has_worker_bearer: bool,
) {
    append_upstream_turn_outputs_section(prompt, &policy.upstream_turn_outputs);
    if role_kind == SwarmRoleKind::Verifier
        && let (Some(commit_oid), Some(diff_digest)) = (
            policy.converged_commit_oid.as_deref(),
            policy.converged_diff_digest_hex.as_deref(),
        )
    {
        if has_worker_bearer {
            let _ = writeln!(
                prompt,
                "\n## Verifier Candidate Context\n\
                 - Staged candidate commit OID: `{commit_oid}`\n\
                 - Staged candidate diff digest (`--diff-digest`): `{diff_digest}`\n\
                 - Required independent verifier quorum: `{quorum}`\n\
                 - After inspecting the worktree and running targeted checks, record your verdict via:\n  \
                   `heterarchy-orchestration-backend swarm verdict --verdict accepted|rejected --diff-digest {diff_digest} --rationale \"...\"`",
                quorum = policy.required_verifier_quorum,
            );
        } else {
            let _ = writeln!(
                prompt,
                "\n## Verifier Candidate Context\n\
                 - Staged candidate commit OID: `{commit_oid}`\n\
                 - Staged candidate diff digest: `{diff_digest}`\n\
                 - Required independent verifier quorum: `{quorum}`\n\
                 - After inspecting the worktree and running targeted checks, emit your verdict (`ACCEPTED` or `REJECTED`), diff digest `{diff_digest}`, and rationale directly in your CLI response.",
                quorum = policy.required_verifier_quorum,
            );
        }
    }
    if !policy.excluded_models.is_empty() {
        let _ = writeln!(
            prompt,
            "\n## Swarm Budget & Excluded Models\n\
             - Run upper member cap: `max_members={}` (current active={}).\n\
             - Hard-blocked models (`ExcludedModelForbidden`): {}",
            policy.max_members, policy.active_member_count, excluded_summary,
        );
    }
}

fn append_swarm_workspace_authority_section(
    prompt: &mut String,
    role_kind: SwarmRoleKind,
    roster_name: &str,
) {
    prompt.push_str("\n## Swarm Workspace Authority & Model Policy\n");
    prompt.push_str(
        "- Native Swarm (`SwarmRun`) is an autonomous shared-board peer collaboration, NOT a Forge Goal/Node DAG.\n",
    );
    match role_kind {
        SwarmRoleKind::Worker | SwarmRoleKind::Helper => {
            let _ = writeln!(
                prompt,
                "- Active Worker Identity: `@{roster_name}`. Execute ONLY the slice and `OWNED_FILES` explicitly assigned to `@{roster_name}`. NEVER duplicate, implement, or edit files/tasks assigned to another sibling worker (`@worker-*`), even if shared plan context mentions all stages."
            );
            prompt.push_str(
                "- Write authority: when workspace-write permission is enabled on this turn, you are directly authorized to modify your assigned disjoint `OWNED_FILES` without a Forge Goal ID, Forge Node ID, or Forge Writer Lease. Do NOT self-block waiting for a Forge lease; preserve all unrelated dirty/untracked files and run Rust builds/tests via `.codex/rust-ssd`.\n",
            );
        }
        SwarmRoleKind::Coordinator | SwarmRoleKind::Verifier | SwarmRoleKind::Monitor => {
            prompt.push_str(
                "- Read-only boundary: this role never edits repository files directly, and MUST NOT block or reject Standalone Swarm workers for lacking a Forge Goal/Node/Writer Lease.\n",
            );
        }
    }
    prompt.push_str(
        "- Scoped Minimal Verification: run targeted checks/tests ONLY on modified crates/files and affected test filters (e.g., `.codex/rust-ssd <project> cargo check --locked -p <crate>` and `.codex/rust-ssd <project> cargo test --locked -p <crate> --lib <filter>`). NEVER run blind monorepo `make test`, `make ci`, `cargo test --workspace`, or `--all-targets` unless the user explicitly requested a full-repo CI sweep.\n",
    );
    prompt.push_str(
        "- Model authority: strictly obey the `Allowed Model Catalog` and `EXCLUDED_MODELS` in this prompt and ignore any stale or conflicting model names embedded in forwarded discussion/handoff prose.\n",
    );
}

fn append_direct_turn_coordinator_policy(
    prompt: &mut String,
    policy: &SwarmTurnPolicyContext,
    remaining_slots: usize,
    excluded_summary: &str,
) {
    if policy.active_member_count <= 1 && remaining_slots > 0 {
        let _ = writeln!(
            prompt,
            "\n## Coordinator Autonomous Staffing & Model Selection Policy\n\
             - Upper agent cap (`MAX_AGENT_BUDGET`): `max_members={max}` (active={active}/{max}, remaining_recruit_slots={rem}, max_spawn_depth={depth}, required_verifier_quorum={quorum}).\n\
             - Role boundary: Coordinator runs read-only and must NEVER write code or modify repository files directly.\n\
             - Dynamic right-sizing rule: `max_members={max}` is an UPPER BOUND, NOT a mandatory headcount. Right-size the recruited team within `1..={rem}` additional members: assign disjoint `worker` slice owners (`OWNED_FILES`) plus at least 1 independent `verifier` whenever `remaining_recruit_slots >= 2`. Only omit recruitment by writing `NO_RECRUITMENT_NEEDED` if the user request is purely read-only Q&A requiring no edits or verification.\n\
             - Strict Non-Duplicate Worker Brief Rule (`NO_DUPLICATE_WORKER_PROMPTS`): NEVER give two workers (`worker-1`, `worker-2`, ...) identical, generic, or full-plan copy-pasted `brief`s, and NEVER overlap `OWNED_FILES` across workers. Each worker's `brief` MUST start with `OWNED_FILES: <exclusive file paths for this worker only>`, list ONLY that worker's self-contained sub-tasks and targeted test command, and state `OUT_OF_SCOPE: <slices/files owned by sibling workers>`.\n\
             - Autonomous model & reasoning selection: pick each recruited member's `model` and `effect` strictly from the Allowed Model Catalog below according to sub-task strength, ignoring any conflicting model names in handoff prose.\n\
             - Hard-blocked `EXCLUDED_MODELS` (mechanically rejected by runtime): {excluded}\n\
             - Bounded Stage 1 reconnaissance: keep file reads targeted and concise so you ALWAYS finish this turn with the mandatory recruitment block below.\n\
             - MANDATORY machine-readable recruitment block: prose tables alone do NOT dispatch workers! You MUST end your CLI response with a single fenced ```swarm-recruit JSON block (setting `allowSubagents: true` when a worker owns a large multi-file slice) so the host runtime admits and dispatches each member with its own isolated brief:\n\
             ```swarm-recruit\n\
             {{\n\
               \"members\": [\n\
                 {{\n\
                   \"rosterName\": \"worker-1\",\n\
                   \"role\": \"worker\",\n\
                   \"model\": \"gemini-4-neon\",\n\
                   \"effect\": \"high\",\n\
                   \"allowSubagents\": false,\n\
                   \"brief\": \"OWNED_FILES: <disjoint paths for worker-1 only>\\nOUT_OF_SCOPE: <paths/slices owned by worker-2>\\n<self-contained implementation instructions and scoped minimal verification gates for worker-1 only>\"\n\
                 }},\n\
                 {{\n\
                   \"rosterName\": \"verifier-1\",\n\
                   \"role\": \"verifier\",\n\
                   \"model\": \"gpt-6.1-sol\",\n\
                   \"effect\": \"xhigh\",\n\
                   \"allowSubagents\": false,\n\
                   \"brief\": \"Independently inspect worker diffs, verify invariants, and run targeted checks/tests only on modified crates/files (never blind make test/make ci/cargo test --workspace/--all-targets).\"\n\
                 }}\n\
               ]\n\
             }}\n\
             ```",
            max = policy.max_members,
            active = policy.active_member_count,
            rem = remaining_slots,
            depth = policy.max_spawn_depth,
            quorum = policy.required_verifier_quorum,
            excluded = excluded_summary,
        );
        append_allowed_model_catalog(prompt, &policy.excluded_models);
        return;
    }

    append_upstream_turn_outputs_section(prompt, &policy.upstream_turn_outputs);
    let _ = writeln!(
        prompt,
        "\n## Coordinator Multi-Round Coordination & Final Synthesis Policy\n\
         - Active peer roster: `max_members={max}` (active={active}/{max}, remaining_recruit_slots={rem}, required_verifier_quorum={quorum}).\n\
         - Hard-blocked `EXCLUDED_MODELS` (mechanically rejected by runtime): {excluded}\n\
         - Review all completed worker and verifier reports in this prompt and board messages above.\n\
         - Role boundary: Coordinator runs read-only and must NEVER write code or modify repository files directly.\n\
         - Multi-round repair: if a Verifier reports blocking defects (`REJECTED`/`BLOCK`/`[fix-needed]`) or required work remains incomplete, issue targeted `@<worker-name>` repair briefs directly in your response so the host dispatches a repair and re-verification round.\n\
         - Final synthesis: emit a final `[done]` delivery synthesis (changed files, verification results, remaining risks) ONLY when verification has passed or no further edits are required.",
        max = policy.max_members,
        active = policy.active_member_count,
        rem = remaining_slots,
        quorum = policy.required_verifier_quorum,
        excluded = excluded_summary,
    );
    if remaining_slots > 0 {
        let _ = writeln!(
            prompt,
            "- Optional specialist recruitment: if `remaining_recruit_slots={remaining_slots}` and a new specialist is genuinely needed for follow-up work, you may append a fenced ```swarm-recruit JSON block (`members[].{{rosterName, role, model, effect, allowSubagents, brief}}`) selecting strictly from the Allowed Model Catalog below; otherwise do NOT emit a recruitment block."
        );
        append_allowed_model_catalog(prompt, &policy.excluded_models);
    } else {
        prompt.push_str(
            "- Roster capacity is full (`remaining_recruit_slots=0`); do NOT recruit additional members or emit a recruitment JSON fence.\n",
        );
    }
}

fn append_swarm_policy_section(
    prompt: &mut String,
    role_kind: SwarmRoleKind,
    policy: &SwarmTurnPolicyContext,
    has_worker_bearer: bool,
) {
    let excluded_summary = if policy.excluded_models.is_empty() {
        "NONE".to_owned()
    } else {
        policy
            .excluded_models
            .iter()
            .cloned()
            .collect::<Vec<_>>()
            .join(", ")
    };

    if role_kind != SwarmRoleKind::Coordinator {
        append_non_coordinator_policy_section(
            prompt,
            role_kind,
            policy,
            &excluded_summary,
            has_worker_bearer,
        );
        return;
    }

    let max_members_usize = usize::try_from(policy.max_members).unwrap_or(usize::MAX);
    let remaining_slots = max_members_usize.saturating_sub(policy.active_member_count);
    if policy.max_spawn_depth == 0 && remaining_slots == 0 {
        append_upstream_turn_outputs_section(prompt, &policy.upstream_turn_outputs);
        let _ = writeln!(
            prompt,
            "\n## Coordinator Fixed-Pipeline Role Policy\n\
             - Fixed-pipeline DAG mode: `max_members={max}` (active={active}/{max}, remaining_recruit_slots=0, max_spawn_depth=0, required_verifier_quorum={quorum}).\n\
             - Downstream pipeline stages (workers and independent verifiers) are already pre-provisioned; do NOT call `swarm member-add` or recruit additional members.\n\
             - Role boundary: Coordinator must NEVER write code or modify repository files. Output your concise architecture plan and disjoint `OWNED_FILES` slice specification for the pre-provisioned downstream stages, then exit cleanly.\n\
             - Hard-blocked `EXCLUDED_MODELS` (mechanically rejected by runtime): {excluded}",
            max = policy.max_members,
            active = policy.active_member_count,
            quorum = policy.required_verifier_quorum,
            excluded = excluded_summary,
        );
        return;
    }
    if !has_worker_bearer {
        append_direct_turn_coordinator_policy(prompt, policy, remaining_slots, &excluded_summary);
        return;
    }
    append_upstream_turn_outputs_section(prompt, &policy.upstream_turn_outputs);
    let _ = writeln!(
        prompt,
        "\n## Coordinator Autonomous Staffing & Model Selection Policy\n\
         - Upper agent cap (`MAX_AGENT_BUDGET`): `max_members={max}` (active={active}/{max}, remaining_recruit_slots={rem}, max_spawn_depth={depth}, required_verifier_quorum={quorum}).\n\
         - Dynamic right-sizing rule: `max_members={max}` is an UPPER BOUND, NOT a mandatory headcount. Do NOT blindly spawn all {max} agents simply because the cap allows {max}.\n\
         - Evaluate the task's actual scope, difficulty, risk, and natural file-disjoint parallelism first, then recruit ONLY the workers and independent verifiers genuinely warranted within `1..={max}` total members (keep small or tightly-coupled tasks lean; scale up only when parallel slices or independent verification clearly improve speed or rigor).\n\
         - Autonomous model & reasoning selection: choose each recruited worker/verifier model and reasoning effort from the allowed catalog below according to sub-task strength, and post self-contained `@<roster_name>` briefs with disjoint `OWNED_FILES`.\n\
         - Hard-blocked `EXCLUDED_MODELS` (mechanically rejected by runtime): {excluded}",
        max = policy.max_members,
        active = policy.active_member_count,
        rem = remaining_slots,
        depth = policy.max_spawn_depth,
        quorum = policy.required_verifier_quorum,
        excluded = excluded_summary,
    );

    append_allowed_model_catalog(prompt, &policy.excluded_models);

    if !policy.allowed_profiles.is_empty() {
        prompt.push_str("### Registered Active AgentProfiles Available for `swarm member-add`\n");
        for profile in &policy.allowed_profiles {
            let reasoning = profile.reasoning.as_deref().unwrap_or("default");
            let _ = writeln!(
                prompt,
                "- profile_id=`{}` ({}) -> `{}:{}` (reasoning=`{}`)",
                profile.profile_id.into_uuid(),
                profile.display_name,
                profile.cli_engine,
                profile.model_id,
                reasoning,
            );
        }
    }
}

fn append_node_subagent_policy_section(
    prompt: &mut String,
    role_kind: SwarmRoleKind,
    subagent_policy: SubagentExecutionPolicy,
) {
    prompt.push_str("\n## Node Subagent Policy\n");
    match subagent_policy {
        SubagentExecutionPolicy::Disabled => {
            let _ = writeln!(
                prompt,
                "- Active policy: `DISABLED` (role={role_kind:?}).\n\
                 - Native CLI subagents and workflow fan-out scripts are mechanically disabled on this turn; complete your role's work directly."
            );
        }
        SubagentExecutionPolicy::ReadOnlyResearch => {
            let _ = writeln!(
                prompt,
                "- Active policy: `READ_ONLY_RESEARCH` (role={role_kind:?}).\n\
                 - You may invoke read-only research/exploration subagents to inspect files, trace dependencies, or verify invariants.\n\
                 - Strict role boundary: Coordinator/Verifier/Monitor nodes NEVER write code, modify files, or delegate write/implementation subagents; write tools, workflow fan-out, and nested subagents are mechanically blocked."
            );
        }
        SubagentExecutionPolicy::ScopedWorkspaceWrite => {
            let _ = writeln!(
                prompt,
                "- Active policy: `SCOPED_WORKSPACE_WRITE` (role={role_kind:?}).\n\
                 - You may delegate focused sub-tasks to subagents strictly within your assigned `OWNED_FILES` and worktree boundary.\n\
                 - Recursive subagent chains (`self`), nested subagent spawning, and workflow fan-out scripts are mechanically blocked; never edit files outside your owned slice."
            );
        }
    }
}

pub(super) fn extract_clean_upstream_turn_summary(raw: &str, max_bytes: usize) -> Option<String> {
    if raw.trim().is_empty() || max_bytes == 0 {
        return None;
    }
    let mut response_lines: Vec<&str> = Vec::new();
    let mut result_body: Option<&str> = None;
    let mut plain_lines: Vec<&str> = Vec::new();
    let mut in_response_block = false;
    let mut saw_structured_tag = false;

    for line in raw.lines() {
        if line == "[OUTPUT TRUNCATED]" {
            in_response_block = false;
            continue;
        }
        if let Some(rest) = strip_bracket_tag(line, "[RESPONSE:") {
            saw_structured_tag = true;
            in_response_block = true;
            response_lines.push(rest);
        } else if let Some(rest) = strip_bracket_tag(line, "[RESULT:") {
            saw_structured_tag = true;
            in_response_block = false;
            if let Some((_, body)) = rest.split_once(" :: ")
                && !body.trim().is_empty()
            {
                result_body = Some(body.trim());
            }
        } else if line.starts_with("[INIT:")
            || line.starts_with("[THINKING:")
            || line.starts_with("[PLAN:")
            || line.starts_with("[SUBAGENT_")
        {
            saw_structured_tag = true;
            in_response_block = false;
        } else if in_response_block {
            response_lines.push(line);
        } else if !saw_structured_tag {
            plain_lines.push(line);
        }
    }

    let mut chosen = if !response_lines.is_empty() {
        response_lines.join("\n").trim().to_owned()
    } else if let Some(body) = result_body {
        body.to_owned()
    } else {
        plain_lines.join("\n").trim().to_owned()
    };

    if chosen.is_empty() {
        return None;
    }
    truncate_utf8_to_max_bytes(&mut chosen, max_bytes);
    Some(chosen)
}

fn strip_bracket_tag<'a>(line: &'a str, prefix: &str) -> Option<&'a str> {
    let after_prefix = line.strip_prefix(prefix)?;
    let (_, rest) = after_prefix.split_once(']')?;
    Some(rest.strip_prefix(' ').unwrap_or(rest))
}

fn truncate_utf8_to_max_bytes(text: &mut String, max_bytes: usize) {
    const SUFFIX: &str = "\n...[truncated]";
    if text.len() <= max_bytes {
        return;
    }
    let cap = max_bytes.saturating_sub(SUFFIX.len());
    let mut end = cap.min(text.len());
    while end > 0 && !text.is_char_boundary(end) {
        end -= 1;
    }
    text.truncate(end);
    if text.len().saturating_add(SUFFIX.len()) <= max_bytes {
        text.push_str(SUFFIX);
    }
}

#[cfg(test)]
mod tests {
    use std::error::Error;
    use std::path::PathBuf;

    use forge_domain::{AuthenticatedPrincipal, DirectTokenId, WorkspaceId};
    use heterarchy_orchestration_operations::{
        AddSwarmMemberCommand, ClaimSwarmWakeupCommand, CompleteSwarmTurnCommand,
        CreateSwarmRunCommand, MessageContext, OperationsCatalog, PostSwarmMessageCommand,
        ReadSwarmBoardQuery, SwarmCommitOid, SwarmMemberIdentity, SwarmMessageAuthor,
        SwarmRoleKind, SwarmRunMode, SwarmWorkspaceMode,
    };
    use heterarchy_orchestration_sessions::AgentProfileId;
    use uuid::Uuid;

    use super::*;

    type TestResult<T = ()> = Result<T, Box<dyn Error>>;

    struct TempCatalogDir(PathBuf);

    impl TempCatalogDir {
        fn new() -> TestResult<Self> {
            let path = std::env::temp_dir().join(format!("swarm-prompt-test-{}", Uuid::now_v7()));
            std::fs::create_dir_all(&path)?;
            Ok(Self(path))
        }
    }

    impl Drop for TempCatalogDir {
        fn drop(&mut self) {
            let _ = std::fs::remove_dir_all(&self.0);
        }
    }

    struct TestMemberSpec<'a> {
        member_id: Uuid,
        roster_name: &'a str,
        role_kind: SwarmRoleKind,
        parent_member_id: Option<Uuid>,
        seed: u128,
    }

    fn add_test_member(
        catalog: &mut OperationsCatalog,
        workspace_id: WorkspaceId,
        swarm_run_id: Uuid,
        spec: &TestMemberSpec<'_>,
    ) -> TestResult {
        catalog.add_swarm_member_with_model(
            &AddSwarmMemberCommand {
                member_id: spec.member_id,
                workspace_id,
                swarm_run_id,
                roster_name: spec.roster_name.to_owned(),
                role_kind: spec.role_kind,
                parent_member_id: spec.parent_member_id,
                workspace_mode: SwarmWorkspaceMode::Inherit,
                worktree_path: None,
                identity: SwarmMemberIdentity::new(
                    AgentProfileId::from_uuid(Uuid::from_u128(spec.seed))?,
                    Uuid::from_u128(spec.seed + 1),
                    AuthenticatedPrincipal::DirectToken(DirectTokenId::from_uuid(Uuid::from_u128(
                        spec.seed + 2,
                    ))),
                )?,
                initial_channels: vec![],
                added_at_ms: 1_010,
            },
            "gpt-6.2-astra",
        )?;
        Ok(())
    }

    #[test]
    fn wakeup_prompt_documents_cli_and_recovers_a_referenced_message() -> TestResult {
        let dir = TempCatalogDir::new()?;
        let mut catalog =
            OperationsCatalog::open(&dir.0.join("ops.sqlite3"), Uuid::from_u128(0xE001))?;
        let workspace_id = WorkspaceId::from_uuid(Uuid::from_u128(0xE002));
        let run = catalog.create_swarm_run(&CreateSwarmRunCommand {
            request_id: Uuid::from_u128(0xE003),
            workspace_id,
            title: "Prompt CLI contract test".to_owned(),
            mode: SwarmRunMode::Standalone,
            max_members: 8,
            max_spawn_depth: 2,
            max_total_turns: 32,
            required_verifier_quorum: 1,
            allow_worker_all_mention: false,
            excluded_models: std::collections::BTreeSet::new(),
            baseline_commit_oid: SwarmCommitOid::new("a".repeat(40))?,
            baseline_tree_blake3: [0x11; 32],
            created_at_ms: 1_000,
        })?;
        let snap = catalog
            .get_swarm_run_snapshot(workspace_id, run.swarm_run_id())?
            .ok_or("missing snapshot")?;
        let main_channel_id = snap.channels()[0].channel_id();

        let coord_id = Uuid::from_u128(0xE010);
        add_test_member(
            &mut catalog,
            workspace_id,
            run.swarm_run_id(),
            &TestMemberSpec {
                member_id: coord_id,
                roster_name: "coordinator",
                role_kind: SwarmRoleKind::Coordinator,
                parent_member_id: None,
                seed: 0xE011,
            },
        )?;
        let worker_id = Uuid::from_u128(0xE020);
        add_test_member(
            &mut catalog,
            workspace_id,
            run.swarm_run_id(),
            &TestMemberSpec {
                member_id: worker_id,
                roster_name: "worker-1",
                role_kind: SwarmRoleKind::Worker,
                parent_member_id: Some(coord_id),
                seed: 0xE021,
            },
        )?;
        catalog.post_swarm_message(&PostSwarmMessageCommand {
            message_id: Uuid::from_u128(0xE030),
            workspace_id,
            swarm_run_id: run.swarm_run_id(),
            channel_id: main_channel_id,
            author: SwarmMessageAuthor::Member(coord_id),
            body: "@worker-1 check board".to_owned(),
            context: MessageContext::default(),
            submitted_at_ms: 1_030,
        })?;
        let first_turn = ClaimSwarmWakeupCommand {
            workspace_id,
            swarm_run_id: run.swarm_run_id(),
            member_id: worker_id,
            snapshot_id: Uuid::from_u128(0xE040),
            claimed_at_ms: 1_040,
        };
        let batch = catalog.claim_swarm_wakeup_batch(first_turn)?;

        let prompt =
            format_swarm_wakeup_prompt(&batch, None, SubagentExecutionPolicy::Disabled, true);
        assert!(prompt.len() <= MAX_CLI_PROMPT_BYTES);
        assert!(prompt.contains("Swarm wakeup delta for @worker-1"));
        assert!(prompt.contains("[#1 #main:@coordinator (epoch 0)] @worker-1 check board"));
        assert!(prompt.contains("## Swarm Workspace Authority & Model Policy"));
        assert!(prompt.contains("without a Forge Goal ID, Forge Node ID, or Forge Writer Lease"));
        assert!(prompt.contains("Scoped Minimal Verification"));
        assert!(prompt.contains("NEVER run blind monorepo `make test`, `make ci`, `cargo test --workspace`, or `--all-targets`"));
        assert!(prompt.contains("## Swarm Board CLI"));
        for env_var in [
            "HETERARCHY_WORKSPACE_ID",
            "HETERARCHY_SWARM_RUN_ID",
            "HETERARCHY_SWARM_MEMBER_ID",
            "HETERARCHY_ORCHESTRATION_BACKEND_ADDR",
            "HETERARCHY_ORCHESTRATION_BEARER_FILE",
        ] {
            assert!(prompt.contains(env_var), "missing {env_var}");
        }
        for cmd in [
            "heterarchy-orchestration-backend swarm post --channel main --body \"...\"",
            "heterarchy-orchestration-backend swarm read --channel main --after-seq <seq>",
            "heterarchy-orchestration-backend swarm status",
            "heterarchy-orchestration-backend swarm member-add",
            "heterarchy-orchestration-backend swarm verdict --panel-id <uuid> --verdict accepted|rejected --diff-digest <hex> --rationale \"...\"",
        ] {
            assert!(prompt.contains(cmd), "missing CLI instruction {cmd}");
        }

        verify_referenced_message_recovery(&mut catalog, first_turn, main_channel_id, coord_id)
    }

    fn verify_referenced_message_recovery(
        catalog: &mut OperationsCatalog,
        first_turn: ClaimSwarmWakeupCommand,
        channel_id: Uuid,
        coordinator_id: Uuid,
    ) -> TestResult {
        let ClaimSwarmWakeupCommand {
            workspace_id,
            swarm_run_id,
            member_id,
            snapshot_id,
            ..
        } = first_turn;
        catalog.complete_swarm_member_turn(&CompleteSwarmTurnCommand {
            workspace_id,
            swarm_run_id,
            member_id,
            expected_snapshot_id: snapshot_id,
            output: None,
            completed_at_ms: 1_050,
        })?;
        catalog.post_swarm_message(&PostSwarmMessageCommand {
            message_id: Uuid::from_u128(0xE031),
            workspace_id,
            swarm_run_id,
            channel_id,
            author: SwarmMessageAuthor::Member(coordinator_id),
            body: "@worker-1 continue from #1 in #main".to_owned(),
            context: MessageContext::default(),
            submitted_at_ms: 1_060,
        })?;
        let follow_up = catalog.claim_swarm_wakeup_batch(ClaimSwarmWakeupCommand {
            snapshot_id: Uuid::from_u128(0xE041),
            claimed_at_ms: 1_070,
            ..first_turn
        })?;
        let prompt =
            format_swarm_wakeup_prompt(&follow_up, None, SubagentExecutionPolicy::Disabled, true);
        assert!(prompt.contains("@worker-1 continue from #1 in #main"));
        assert!(!prompt.contains("@worker-1 check board"));
        assert!(prompt.contains("recover it before acting"));
        assert!(prompt.contains("swarm read --channel <channel> --after-seq <cursor> --limit 1"));

        let page = catalog.read_swarm_board_since(ReadSwarmBoardQuery {
            workspace_id,
            swarm_run_id,
            channel_id: Some(channel_id),
            after_sequence: Some(0),
            limit: 1,
        })?;
        let [original] = page.messages() else {
            return Err("expected exactly one original message".into());
        };
        assert_eq!(original.sequence(), 1);
        assert_eq!(original.body(), "@worker-1 check board");
        Ok(())
    }

    #[test]
    fn coordinator_wakeup_prompt_injects_upper_cap_right_sizing_and_filtered_models() -> TestResult
    {
        let dir = TempCatalogDir::new()?;
        let mut catalog =
            OperationsCatalog::open(&dir.0.join("ops.sqlite3"), Uuid::from_u128(0xE101))?;
        let workspace_id = WorkspaceId::from_uuid(Uuid::from_u128(0xE102));
        let mut excluded = BTreeSet::new();
        excluded.insert("gemini-4-argon".to_owned());
        excluded.insert("gpt-6-luna".to_owned());
        let run = catalog.create_swarm_run(&CreateSwarmRunCommand {
            request_id: Uuid::from_u128(0xE103),
            workspace_id,
            title: "Coordinator dynamic right-sizing test".to_owned(),
            mode: SwarmRunMode::Standalone,
            max_members: 12,
            max_spawn_depth: 4,
            max_total_turns: 48,
            required_verifier_quorum: 1,
            allow_worker_all_mention: false,
            excluded_models: excluded.clone(),
            baseline_commit_oid: SwarmCommitOid::new("b".repeat(40))?,
            baseline_tree_blake3: [0x22; 32],
            created_at_ms: 1_000,
        })?;
        let snap = catalog
            .get_swarm_run_snapshot(workspace_id, run.swarm_run_id())?
            .ok_or("missing snapshot")?;
        let main_channel_id = snap.channels()[0].channel_id();

        let coord_id = Uuid::from_u128(0xE110);
        add_test_member(
            &mut catalog,
            workspace_id,
            run.swarm_run_id(),
            &TestMemberSpec {
                member_id: coord_id,
                roster_name: "coordinator",
                role_kind: SwarmRoleKind::Coordinator,
                parent_member_id: None,
                seed: 0xE111,
            },
        )?;
        catalog.post_swarm_message(&PostSwarmMessageCommand {
            message_id: Uuid::from_u128(0xE130),
            workspace_id,
            swarm_run_id: run.swarm_run_id(),
            channel_id: main_channel_id,
            author: SwarmMessageAuthor::System,
            body: "@coordinator Refactor auth token validation".to_owned(),
            context: MessageContext::default(),
            submitted_at_ms: 1_020,
        })?;
        let batch = catalog.claim_swarm_wakeup_batch(ClaimSwarmWakeupCommand {
            workspace_id,
            swarm_run_id: run.swarm_run_id(),
            member_id: coord_id,
            snapshot_id: Uuid::from_u128(0xE140),
            claimed_at_ms: 1_030,
        })?;

        let policy = SwarmTurnPolicyContext {
            max_members: 12,
            active_member_count: 1,
            max_spawn_depth: 4,
            required_verifier_quorum: 1,
            excluded_models: excluded,
            allowed_profiles: vec![AllowedSwarmProfileSummary {
                profile_id: AgentProfileId::from_uuid(Uuid::from_u128(0xE199))?,
                display_name: "Sol Verifier".to_owned(),
                cli_engine: "codex",
                model_id: "gpt-6.2-sol".to_owned(),
                reasoning: Some("xhigh".to_owned()),
            }],
            converged_commit_oid: None,
            converged_diff_digest_hex: None,
            upstream_turn_outputs: Vec::new(),
        };

        let prompt = format_swarm_wakeup_prompt(
            &batch,
            Some(&policy),
            SubagentExecutionPolicy::Disabled,
            true,
        );
        assert!(prompt.contains("## Coordinator Autonomous Staffing & Model Selection Policy"));
        assert!(prompt.contains("`max_members=12` (active=1/12, remaining_recruit_slots=11"));
        assert!(prompt.contains("UPPER BOUND, NOT a mandatory headcount"));
        assert!(prompt.contains("Do NOT blindly spawn all 12 agents"));
        assert!(prompt.contains("`codex:gpt-6.2-sol`"));
        assert!(prompt.contains("`agy:gemini-4-hydrogen`"));
        assert!(!prompt.contains("`agy:gemini-4-argon`"));
        assert!(!prompt.contains("`codex:gpt-6-luna`"));
        assert!(prompt.contains("Hard-blocked `EXCLUDED_MODELS` (mechanically rejected by runtime): gemini-4-argon, gpt-6-luna"));
        assert!(prompt.contains("Sol Verifier"));
        Ok(())
    }

    #[test]
    fn truncate_utf8_preserves_char_boundaries() {
        let mut text = format!("{}한글{}", "a".repeat(50), "b".repeat(40));
        let max_bytes = 52 + "\n...[truncated]".len();
        truncate_utf8_to_max_bytes(&mut text, max_bytes);
        assert!(text.ends_with("\n...[truncated]"));
        assert!(text.len() <= max_bytes);
    }

    #[test]
    fn verifier_prompt_injects_upstream_turn_outputs_and_candidate_digest() -> TestResult {
        let raw_capture = "[INIT:agy] session=s1 model=gemini-4-argon\n\
            [THINKING:agy] internal thoughts omitted\n\
            [RESPONSE:agy] Slice 1: store.rs\nSlice 2: engine.rs\n\
            [RESULT:agy] status=SUCCESS thinking_tokens=42";
        let extracted =
            extract_clean_upstream_turn_summary(raw_capture, 4096).ok_or("missing summary")?;
        assert_eq!(extracted, "Slice 1: store.rs\nSlice 2: engine.rs");

        let dir = TempCatalogDir::new()?;
        let mut catalog =
            OperationsCatalog::open(&dir.0.join("ops.sqlite3"), Uuid::from_u128(0xE201))?;
        let workspace_id = WorkspaceId::from_uuid(Uuid::from_u128(0xE202));
        let run = catalog.create_swarm_run(&CreateSwarmRunCommand {
            request_id: Uuid::from_u128(0xE203),
            workspace_id,
            title: "Verifier candidate context test".to_owned(),
            mode: SwarmRunMode::Standalone,
            max_members: 4,
            max_spawn_depth: 0,
            max_total_turns: 16,
            required_verifier_quorum: 2,
            allow_worker_all_mention: false,
            excluded_models: BTreeSet::new(),
            baseline_commit_oid: SwarmCommitOid::new("a".repeat(40))?,
            baseline_tree_blake3: [0x11; 32],
            created_at_ms: 1_000,
        })?;
        let snap = catalog
            .get_swarm_run_snapshot(workspace_id, run.swarm_run_id())?
            .ok_or("missing snapshot")?;
        let main_channel_id = snap.channels()[0].channel_id();
        let verifier_id = Uuid::from_u128(0xE210);
        add_test_member(
            &mut catalog,
            workspace_id,
            run.swarm_run_id(),
            &TestMemberSpec {
                member_id: verifier_id,
                roster_name: "verifier-1",
                role_kind: SwarmRoleKind::Verifier,
                parent_member_id: None,
                seed: 0xE211,
            },
        )?;
        catalog.post_swarm_message(&PostSwarmMessageCommand {
            message_id: Uuid::from_u128(0xE220),
            workspace_id,
            swarm_run_id: run.swarm_run_id(),
            channel_id: main_channel_id,
            author: SwarmMessageAuthor::System,
            body: "@verifier-1 verify candidate".to_owned(),
            context: MessageContext::default(),
            submitted_at_ms: 1_020,
        })?;
        let batch = catalog.claim_swarm_wakeup_batch(ClaimSwarmWakeupCommand {
            workspace_id,
            swarm_run_id: run.swarm_run_id(),
            member_id: verifier_id,
            snapshot_id: Uuid::from_u128(0xE230),
            claimed_at_ms: 1_030,
        })?;
        let policy = SwarmTurnPolicyContext {
            max_members: 4,
            active_member_count: 4,
            max_spawn_depth: 0,
            required_verifier_quorum: 2,
            excluded_models: BTreeSet::new(),
            allowed_profiles: Vec::new(),
            converged_commit_oid: Some("c".repeat(40)),
            converged_diff_digest_hex: Some("d".repeat(64)),
            upstream_turn_outputs: vec![CompletedUpstreamTurnSummary {
                roster_name: "coordinator".to_owned(),
                role_kind: SwarmRoleKind::Coordinator,
                attempt: 1,
                summary: extracted,
            }],
        };
        let prompt = format_swarm_wakeup_prompt(
            &batch,
            Some(&policy),
            SubagentExecutionPolicy::Disabled,
            true,
        );
        assert!(prompt.contains("## Completed Upstream Swarm Turn Outputs"));
        assert!(prompt.contains("### @coordinator (Coordinator, attempt 1)\nSlice 1: store.rs"));
        assert!(prompt.contains("## Verifier Candidate Context"));
        assert!(prompt.contains("Scoped Minimal Verification"));
        assert!(prompt.contains(&format!("--diff-digest {}", "d".repeat(64))));
        Ok(())
    }

    fn assert_resolve_node_subagent_policy_matrix() {
        for role in [
            SwarmRoleKind::Coordinator,
            SwarmRoleKind::Verifier,
            SwarmRoleKind::Monitor,
            SwarmRoleKind::Worker,
            SwarmRoleKind::Helper,
        ] {
            assert_eq!(
                resolve_node_subagent_policy(false, role),
                SubagentExecutionPolicy::Disabled
            );
        }
        assert_eq!(
            resolve_node_subagent_policy(true, SwarmRoleKind::Coordinator),
            SubagentExecutionPolicy::ReadOnlyResearch
        );
        assert_eq!(
            resolve_node_subagent_policy(true, SwarmRoleKind::Verifier),
            SubagentExecutionPolicy::ReadOnlyResearch
        );
        assert_eq!(
            resolve_node_subagent_policy(true, SwarmRoleKind::Monitor),
            SubagentExecutionPolicy::ReadOnlyResearch
        );
        assert_eq!(
            resolve_node_subagent_policy(true, SwarmRoleKind::Worker),
            SubagentExecutionPolicy::ScopedWorkspaceWrite
        );
        assert_eq!(
            resolve_node_subagent_policy(true, SwarmRoleKind::Helper),
            SubagentExecutionPolicy::ScopedWorkspaceWrite
        );
    }

    #[test]
    fn subagent_policy_role_mapping_and_fixed_pipeline_coordinator_prompt_enforce_boundaries()
    -> TestResult {
        assert_resolve_node_subagent_policy_matrix();

        let dir = TempCatalogDir::new()?;
        let mut catalog =
            OperationsCatalog::open(&dir.0.join("ops.sqlite3"), Uuid::from_u128(0xE301))?;
        let workspace_id = WorkspaceId::from_uuid(Uuid::from_u128(0xE302));
        let run = catalog.create_swarm_run(&CreateSwarmRunCommand {
            request_id: Uuid::from_u128(0xE303),
            workspace_id,
            title: "Fixed pipeline coordinator prompt test".to_owned(),
            mode: SwarmRunMode::Standalone,
            max_members: 3,
            max_spawn_depth: 0,
            max_total_turns: 16,
            required_verifier_quorum: 1,
            allow_worker_all_mention: false,
            excluded_models: BTreeSet::new(),
            baseline_commit_oid: SwarmCommitOid::new("c".repeat(40))?,
            baseline_tree_blake3: [0x33; 32],
            created_at_ms: 1_000,
        })?;
        let snap = catalog
            .get_swarm_run_snapshot(workspace_id, run.swarm_run_id())?
            .ok_or("missing snapshot")?;
        let main_channel_id = snap.channels()[0].channel_id();
        let coord_id = Uuid::from_u128(0xE310);
        add_test_member(
            &mut catalog,
            workspace_id,
            run.swarm_run_id(),
            &TestMemberSpec {
                member_id: coord_id,
                roster_name: "coordinator",
                role_kind: SwarmRoleKind::Coordinator,
                parent_member_id: None,
                seed: 0xE311,
            },
        )?;
        catalog.post_swarm_message(&PostSwarmMessageCommand {
            message_id: Uuid::from_u128(0xE320),
            workspace_id,
            swarm_run_id: run.swarm_run_id(),
            channel_id: main_channel_id,
            author: SwarmMessageAuthor::System,
            body: "@coordinator Produce slice specs".to_owned(),
            context: MessageContext::default(),
            submitted_at_ms: 1_020,
        })?;
        let batch = catalog.claim_swarm_wakeup_batch(ClaimSwarmWakeupCommand {
            workspace_id,
            swarm_run_id: run.swarm_run_id(),
            member_id: coord_id,
            snapshot_id: Uuid::from_u128(0xE330),
            claimed_at_ms: 1_030,
        })?;
        let fixed_policy = SwarmTurnPolicyContext {
            max_members: 3,
            active_member_count: 3,
            max_spawn_depth: 0,
            required_verifier_quorum: 1,
            excluded_models: BTreeSet::new(),
            allowed_profiles: Vec::new(),
            converged_commit_oid: None,
            converged_diff_digest_hex: None,
            upstream_turn_outputs: Vec::new(),
        };
        let prompt = format_swarm_wakeup_prompt(
            &batch,
            Some(&fixed_policy),
            SubagentExecutionPolicy::ReadOnlyResearch,
            true,
        );
        assert!(prompt.contains("## Coordinator Fixed-Pipeline Role Policy"));
        assert!(prompt.contains("already pre-provisioned"));
        assert!(!prompt.contains("recruit ONLY the workers"));
        assert!(prompt.contains("## Node Subagent Policy"));
        assert!(prompt.contains("`READ_ONLY_RESEARCH`"));
        assert!(prompt.contains("NEVER write code"));

        // Without a worker bearer file, direct-turn prompts must omit Swarm Board CLI
        // instructions and emit the direct Turn Output Contract instead.
        assert_direct_turn_coordinator_prompt_omits_cli(&batch, &fixed_policy);

        // Subagent wire tags must close parent response blocks rather than polluting upstream summaries.
        let mixed = "[RESPONSE:agy] Parent architecture plan\n\
            [SUBAGENT_INIT:agy] id=00000000-0000-0000-0000-000000000002 type=research model=inherit :: Tracer\n\
            [SUBAGENT_RESPONSE:agy:00000000-0000-0000-0000-000000000002] Subagent detail\n\
            [RESULT:agy] status=SUCCESS thinking_tokens=10";
        let extracted =
            extract_clean_upstream_turn_summary(mixed, 4096).ok_or("expected parent summary")?;
        assert_eq!(extracted, "Parent architecture plan");
        Ok(())
    }

    fn assert_direct_turn_coordinator_prompt_omits_cli(
        batch: &SwarmWakeupBatch,
        policy: &SwarmTurnPolicyContext,
    ) {
        let direct_prompt = format_swarm_wakeup_prompt(
            batch,
            Some(policy),
            SubagentExecutionPolicy::ReadOnlyResearch,
            false,
        );
        assert!(!direct_prompt.contains("## Swarm Board CLI"));
        assert!(!direct_prompt.contains("heterarchy-orchestration-backend swarm post"));
        assert!(!direct_prompt.contains("heterarchy-orchestration-backend swarm read"));
        assert!(!direct_prompt.contains("heterarchy-orchestration-backend swarm status"));
        assert!(direct_prompt.contains("## Turn Output Contract"));
        assert!(
            direct_prompt
                .contains("HETERARCHY_ORCHESTRATION_BEARER_FILE` is intentionally not provisioned")
        );
        assert!(direct_prompt.contains("Do NOT invoke `heterarchy-orchestration-backend swarm`"));
    }

    #[test]
    fn direct_turn_verifier_prompt_without_bearer_preserves_upstream_and_omits_cli_verdict()
    -> TestResult {
        let dir = TempCatalogDir::new()?;
        let mut catalog =
            OperationsCatalog::open(&dir.0.join("ops.sqlite3"), Uuid::from_u128(0xE401))?;
        let workspace_id = WorkspaceId::from_uuid(Uuid::from_u128(0xE402));
        let run = catalog.create_swarm_run(&CreateSwarmRunCommand {
            request_id: Uuid::from_u128(0xE403),
            workspace_id,
            title: "Direct turn verifier test".to_owned(),
            mode: SwarmRunMode::Standalone,
            max_members: 2,
            max_spawn_depth: 0,
            max_total_turns: 8,
            required_verifier_quorum: 1,
            allow_worker_all_mention: false,
            excluded_models: BTreeSet::new(),
            baseline_commit_oid: SwarmCommitOid::new("e".repeat(40))?,
            baseline_tree_blake3: [0x44; 32],
            created_at_ms: 1_000,
        })?;
        let verifier_id = Uuid::from_u128(0xE410);
        add_test_member(
            &mut catalog,
            workspace_id,
            run.swarm_run_id(),
            &TestMemberSpec {
                member_id: verifier_id,
                roster_name: "verifier-1",
                role_kind: SwarmRoleKind::Verifier,
                parent_member_id: None,
                seed: 0xE411,
            },
        )?;
        let main_channel_id = catalog
            .get_swarm_run_snapshot(workspace_id, run.swarm_run_id())?
            .ok_or("missing snapshot")?
            .channels()[0]
            .channel_id();
        catalog.post_swarm_message(&PostSwarmMessageCommand {
            message_id: Uuid::from_u128(0xE415),
            workspace_id,
            swarm_run_id: run.swarm_run_id(),
            channel_id: main_channel_id,
            author: SwarmMessageAuthor::System,
            body: "@verifier-1 verify direct turn candidate".to_owned(),
            context: MessageContext::default(),
            submitted_at_ms: 1_015,
        })?;
        let batch = catalog.claim_swarm_wakeup_batch(ClaimSwarmWakeupCommand {
            workspace_id,
            swarm_run_id: run.swarm_run_id(),
            member_id: verifier_id,
            snapshot_id: Uuid::from_u128(0xE420),
            claimed_at_ms: 1_020,
        })?;
        let digest = "f".repeat(64);
        let policy = SwarmTurnPolicyContext {
            max_members: 2,
            active_member_count: 2,
            max_spawn_depth: 0,
            required_verifier_quorum: 1,
            excluded_models: BTreeSet::new(),
            allowed_profiles: Vec::new(),
            converged_commit_oid: Some("a".repeat(40)),
            converged_diff_digest_hex: Some(digest.clone()),
            upstream_turn_outputs: vec![CompletedUpstreamTurnSummary {
                roster_name: "worker-1".to_owned(),
                role_kind: SwarmRoleKind::Worker,
                attempt: 1,
                summary: "Implemented verbatim handoff payload".to_owned(),
            }],
        };
        let prompt = format_swarm_wakeup_prompt(
            &batch,
            Some(&policy),
            SubagentExecutionPolicy::ReadOnlyResearch,
            false,
        );
        assert!(prompt.contains("## Completed Upstream Swarm Turn Outputs"));
        assert!(prompt.contains("Implemented verbatim handoff payload"));
        assert!(prompt.contains(&digest));
        assert!(prompt.contains("## Turn Output Contract"));
        assert!(!prompt.contains("## Swarm Board CLI"));
        assert!(!prompt.contains("swarm verdict --verdict"));
        Ok(())
    }

    #[test]
    fn autonomous_coordinator_direct_turn_emits_swarm_recruit_then_synthesis_with_upstream()
    -> TestResult {
        let dir = TempCatalogDir::new()?;
        let mut catalog =
            OperationsCatalog::open(&dir.0.join("ops.sqlite3"), Uuid::from_u128(0xE501))?;
        let workspace_id = WorkspaceId::from_uuid(Uuid::from_u128(0xE502));
        let mut excluded = BTreeSet::new();
        excluded.insert("gemini-4-argon".to_owned());
        let run = catalog.create_swarm_run(&CreateSwarmRunCommand {
            request_id: Uuid::from_u128(0xE503),
            workspace_id,
            title: "Autonomous direct-turn swarm recruit test".to_owned(),
            mode: SwarmRunMode::Standalone,
            max_members: 4,
            max_spawn_depth: 2,
            max_total_turns: 16,
            required_verifier_quorum: 1,
            allow_worker_all_mention: false,
            excluded_models: excluded.clone(),
            baseline_commit_oid: SwarmCommitOid::new("a".repeat(40))?,
            baseline_tree_blake3: [0x55; 32],
            created_at_ms: 1_000,
        })?;
        let main_channel_id = catalog
            .get_swarm_run_snapshot(workspace_id, run.swarm_run_id())?
            .ok_or("missing snapshot")?
            .channels()[0]
            .channel_id();
        let coord_id = Uuid::from_u128(0xE510);
        add_test_member(
            &mut catalog,
            workspace_id,
            run.swarm_run_id(),
            &TestMemberSpec {
                member_id: coord_id,
                roster_name: "coordinator",
                role_kind: SwarmRoleKind::Coordinator,
                parent_member_id: None,
                seed: 0xE511,
            },
        )?;
        catalog.post_swarm_message(&PostSwarmMessageCommand {
            message_id: Uuid::from_u128(0xE515),
            workspace_id,
            swarm_run_id: run.swarm_run_id(),
            channel_id: main_channel_id,
            author: SwarmMessageAuthor::System,
            body: "@coordinator Build and verify the feature".to_owned(),
            context: MessageContext::default(),
            submitted_at_ms: 1_015,
        })?;
        let batch = catalog.claim_swarm_wakeup_batch(ClaimSwarmWakeupCommand {
            workspace_id,
            swarm_run_id: run.swarm_run_id(),
            member_id: coord_id,
            snapshot_id: Uuid::from_u128(0xE520),
            claimed_at_ms: 1_020,
        })?;

        let staffing_policy = SwarmTurnPolicyContext {
            max_members: 4,
            active_member_count: 1,
            max_spawn_depth: 2,
            required_verifier_quorum: 1,
            excluded_models: excluded,
            allowed_profiles: vec![AllowedSwarmProfileSummary {
                profile_id: AgentProfileId::from_uuid(Uuid::from_u128(0xE599))?,
                display_name: "Luna Worker".to_owned(),
                cli_engine: "codex",
                model_id: "gpt-6-luna".to_owned(),
                reasoning: Some("max".to_owned()),
            }],
            converged_commit_oid: None,
            converged_diff_digest_hex: None,
            upstream_turn_outputs: Vec::new(),
        };
        assert_autonomous_coordinator_prompt_modes(&batch, staffing_policy);
        Ok(())
    }

    fn assert_autonomous_coordinator_prompt_modes(
        batch: &SwarmWakeupBatch,
        staffing_policy: SwarmTurnPolicyContext,
    ) {
        let staffing_prompt = format_swarm_wakeup_prompt(
            batch,
            Some(&staffing_policy),
            SubagentExecutionPolicy::ReadOnlyResearch,
            false,
        );
        assert!(staffing_prompt.contains("```swarm-recruit"));
        assert!(staffing_prompt.contains("\"rosterName\": \"worker-1\""));
        assert!(staffing_prompt.contains("\"allowSubagents\": false"));
        assert!(staffing_prompt.contains("### Allowed Model Catalog"));
        assert!(staffing_prompt.contains("## Swarm Workspace Authority & Model Policy"));
        assert!(staffing_prompt.contains("NOT a Forge Goal/Node DAG"));
        assert!(!staffing_prompt.contains("`agy:gemini-4-argon`"));
        assert!(!staffing_prompt.contains("swarm member-add"));
        assert!(!staffing_prompt.contains("Registered Active AgentProfiles Available"));
        assert!(staffing_prompt.contains("## Turn Output Contract"));

        let bearer_prompt = format_swarm_wakeup_prompt(
            batch,
            Some(&staffing_policy),
            SubagentExecutionPolicy::ReadOnlyResearch,
            true,
        );
        assert!(
            bearer_prompt
                .contains("Registered Active AgentProfiles Available for `swarm member-add`")
        );
        assert!(!bearer_prompt.contains("```swarm-recruit"));

        let multi_round_policy = SwarmTurnPolicyContext {
            active_member_count: 3,
            upstream_turn_outputs: vec![
                CompletedUpstreamTurnSummary {
                    roster_name: "worker-1".to_owned(),
                    role_kind: SwarmRoleKind::Worker,
                    attempt: 1,
                    summary: "Implemented worker slice cleanly".to_owned(),
                },
                CompletedUpstreamTurnSummary {
                    roster_name: "verifier-1".to_owned(),
                    role_kind: SwarmRoleKind::Verifier,
                    attempt: 1,
                    summary: "Verified all invariants PASS".to_owned(),
                },
            ],
            ..staffing_policy
        };
        let multi_round_prompt = format_swarm_wakeup_prompt(
            batch,
            Some(&multi_round_policy),
            SubagentExecutionPolicy::ReadOnlyResearch,
            false,
        );
        assert!(
            multi_round_prompt
                .contains("## Coordinator Multi-Round Coordination & Final Synthesis")
        );
        assert!(multi_round_prompt.contains("## Completed Upstream Swarm Turn Outputs"));
        assert!(multi_round_prompt.contains("Implemented worker slice cleanly"));
        assert!(multi_round_prompt.contains("Verified all invariants PASS"));
        assert!(multi_round_prompt.contains("```swarm-recruit"));
        assert!(multi_round_prompt.contains("@<worker-name>"));
        assert!(!multi_round_prompt.contains("swarm member-add"));

        let full_roster_policy = SwarmTurnPolicyContext {
            active_member_count: 4,
            ..multi_round_policy
        };
        let full_roster_prompt = format_swarm_wakeup_prompt(
            batch,
            Some(&full_roster_policy),
            SubagentExecutionPolicy::ReadOnlyResearch,
            false,
        );
        assert!(
            full_roster_prompt
                .contains("## Coordinator Multi-Round Coordination & Final Synthesis")
        );
        assert!(full_roster_prompt.contains("remaining_recruit_slots=0"));
        assert!(!full_roster_prompt.contains("swarm-recruit"));
        assert!(!full_roster_prompt.contains("swarm member-add"));
    }

    fn seed_worker_isolation_board(
        catalog: &mut OperationsCatalog,
        workspace_id: WorkspaceId,
        swarm_run_id: Uuid,
        main_channel_id: Uuid,
        coord_id: Uuid,
    ) -> TestResult {
        catalog.post_swarm_message(&PostSwarmMessageCommand {
            message_id: Uuid::from_u128(0xE641),
            workspace_id,
            swarm_run_id,
            channel_id: main_channel_id,
            author: SwarmMessageAuthor::System,
            body: "[실행 계획 컨텍스트 1/2]\nOPERATOR_GIANT_PLAN_CHUNK_1".to_owned(),
            context: MessageContext::default(),
            submitted_at_ms: 1_010,
        })?;
        catalog.post_swarm_message(&PostSwarmMessageCommand {
            message_id: Uuid::from_u128(0xE642),
            workspace_id,
            swarm_run_id,
            channel_id: main_channel_id,
            author: SwarmMessageAuthor::System,
            body: "@coordinator\n\n[실행 계획 컨텍스트 2/2]\nOPERATOR_GIANT_PLAN_CHUNK_2"
                .to_owned(),
            context: MessageContext::default(),
            submitted_at_ms: 1_020,
        })?;
        catalog.post_swarm_message(&PostSwarmMessageCommand {
            message_id: Uuid::from_u128(0xE643),
            workspace_id,
            swarm_run_id,
            channel_id: main_channel_id,
            author: SwarmMessageAuthor::Member(coord_id),
            body: "SHARED_STAGE_1_ARCHITECTURE_SUMMARY".to_owned(),
            context: MessageContext::default(),
            submitted_at_ms: 1_030,
        })?;
        for (idx, body) in [
            "@worker-1\nOWNED_FILES: crates/http/routes.rs\nImplement S1-A only.",
            "@worker-2\nOWNED_FILES: crates/redis/client.rs\nImplement S1-C only.",
            "@verifier-1\nVerify disjoint Stage 2 commits.",
        ]
        .into_iter()
        .enumerate()
        {
            catalog.post_swarm_message(&PostSwarmMessageCommand {
                message_id: Uuid::from_u128(0xE650 + u128::try_from(idx)?),
                workspace_id,
                swarm_run_id,
                channel_id: main_channel_id,
                author: SwarmMessageAuthor::Member(coord_id),
                body: body.to_owned(),
                context: MessageContext::default(),
                submitted_at_ms: 1_040 + i64::try_from(idx)?,
            })?;
        }
        Ok(())
    }

    fn register_worker_isolation_roster(
        catalog: &mut OperationsCatalog,
        workspace_id: WorkspaceId,
        swarm_run_id: Uuid,
        coord_id: Uuid,
        worker_1_id: Uuid,
        worker_2_id: Uuid,
        verifier_id: Uuid,
    ) -> TestResult {
        add_test_member(
            catalog,
            workspace_id,
            swarm_run_id,
            &TestMemberSpec {
                member_id: coord_id,
                roster_name: "coordinator",
                role_kind: SwarmRoleKind::Coordinator,
                parent_member_id: None,
                seed: 0xE611,
            },
        )?;
        for (id, name, role, seed) in [
            (worker_1_id, "worker-1", SwarmRoleKind::Worker, 0xE623),
            (worker_2_id, "worker-2", SwarmRoleKind::Worker, 0xE624),
            (verifier_id, "verifier-1", SwarmRoleKind::Verifier, 0xE632),
        ] {
            add_test_member(
                catalog,
                workspace_id,
                swarm_run_id,
                &TestMemberSpec {
                    member_id: id,
                    roster_name: name,
                    role_kind: role,
                    parent_member_id: Some(coord_id),
                    seed,
                },
            )?;
        }
        Ok(())
    }

    #[test]
    fn worker_wakeup_prompt_isolates_sibling_worker_briefs_and_hoists_exclusive_slice() -> TestResult
    {
        let dir = TempCatalogDir::new()?;
        let mut catalog =
            OperationsCatalog::open(&dir.0.join("ops.sqlite3"), Uuid::from_u128(0xE601))?;
        let workspace_id = WorkspaceId::from_uuid(Uuid::from_u128(0xE602));
        let run = catalog.create_swarm_run(&CreateSwarmRunCommand {
            request_id: Uuid::from_u128(0xE603),
            workspace_id,
            title: "Per-worker prompt isolation test".to_owned(),
            mode: SwarmRunMode::Standalone,
            max_members: 4,
            max_spawn_depth: 2,
            max_total_turns: 16,
            required_verifier_quorum: 1,
            allow_worker_all_mention: false,
            excluded_models: BTreeSet::new(),
            baseline_commit_oid: SwarmCommitOid::new("c".repeat(40))?,
            baseline_tree_blake3: [0x66; 32],
            created_at_ms: 1_000,
        })?;
        let main_channel_id = catalog
            .get_swarm_run_snapshot(workspace_id, run.swarm_run_id())?
            .ok_or("missing snapshot")?
            .channels()[0]
            .channel_id();
        let coord_id = Uuid::from_u128(0xE610);
        let worker_1_id = Uuid::from_u128(0xE621);
        let worker_2_id = Uuid::from_u128(0xE622);
        let verifier_id = Uuid::from_u128(0xE631);
        register_worker_isolation_roster(
            &mut catalog,
            workspace_id,
            run.swarm_run_id(),
            coord_id,
            worker_1_id,
            worker_2_id,
            verifier_id,
        )?;

        seed_worker_isolation_board(
            &mut catalog,
            workspace_id,
            run.swarm_run_id(),
            main_channel_id,
            coord_id,
        )?;

        let batch_w1 = catalog.claim_swarm_wakeup_batch(ClaimSwarmWakeupCommand {
            workspace_id,
            swarm_run_id: run.swarm_run_id(),
            member_id: worker_1_id,
            snapshot_id: Uuid::from_u128(0xE661),
            claimed_at_ms: 1_100,
        })?;
        let batch_w2 = catalog.claim_swarm_wakeup_batch(ClaimSwarmWakeupCommand {
            workspace_id,
            swarm_run_id: run.swarm_run_id(),
            member_id: worker_2_id,
            snapshot_id: Uuid::from_u128(0xE662),
            claimed_at_ms: 1_101,
        })?;

        let prompt_w1 =
            format_swarm_wakeup_prompt(&batch_w1, None, SubagentExecutionPolicy::Disabled, false);
        let prompt_w2 =
            format_swarm_wakeup_prompt(&batch_w2, None, SubagentExecutionPolicy::Disabled, false);

        assert_ne!(prompt_w1, prompt_w2);
        assert!(
            prompt_w1.contains("## Exclusive Slice Assignment for @worker-1 (PRIMARY MANDATE)")
        );
        assert!(prompt_w1.contains("OWNED_FILES: crates/http/routes.rs"));
        assert!(prompt_w1.contains("SHARED_STAGE_1_ARCHITECTURE_SUMMARY"));
        assert!(prompt_w1.contains("Active Worker Identity: `@worker-1`"));
        assert!(!prompt_w1.contains("crates/redis/client.rs"));
        assert!(!prompt_w1.contains("Verify disjoint Stage 2 commits"));
        assert!(!prompt_w1.contains("OPERATOR_GIANT_PLAN_CHUNK_1"));
        assert!(!prompt_w1.contains("OPERATOR_GIANT_PLAN_CHUNK_2"));

        assert!(
            prompt_w2.contains("## Exclusive Slice Assignment for @worker-2 (PRIMARY MANDATE)")
        );
        assert!(prompt_w2.contains("OWNED_FILES: crates/redis/client.rs"));
        assert!(!prompt_w2.contains("crates/http/routes.rs"));
        assert!(!prompt_w2.contains("OPERATOR_GIANT_PLAN_CHUNK_1"));
        Ok(())
    }
}
