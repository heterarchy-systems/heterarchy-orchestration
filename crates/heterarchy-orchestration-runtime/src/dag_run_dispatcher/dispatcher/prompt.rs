//! Worker turn prompt formatting and [`CliExecutionContext`] assembly for
//! dispatched DAG-run member turns.

use std::borrow::Cow;
use std::collections::BTreeSet;
use std::fmt::Write as _;
use std::net::SocketAddr;
use std::path::Path;

use heterarchy_orchestration_operations::{
    DagRunClaimedTurnBatch, DagRunEventRecord, DagRunRoleKind,
};
use heterarchy_orchestration_policy::organization_governance::is_model_excluded_in_set;

use super::DagRunDispatchTurnRequest;
use crate::dag_run_autonomous::model_catalog::{ModelCatalog, active_model_catalog};
use crate::execution_supervisor::{
    CliExecutionContext, ExecutionSupervisorError, MAX_CLI_PROMPT_BYTES, SubagentExecutionPolicy,
    filter_dag_run_mcp_servers_for_turn,
};

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct CompletedUpstreamTurnSummary {
    pub(super) roster_name: String,
    pub(super) role_kind: DagRunRoleKind,
    pub(super) attempt: u32,
    pub(super) summary: String,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct DagRunTurnPolicyContext {
    pub(super) max_members: u32,
    pub(super) active_member_count: usize,
    pub(super) max_spawn_depth: u8,
    pub(super) required_verifier_quorum: u32,
    pub(super) excluded_models: BTreeSet<String>,
    pub(super) converged_commit_oid: Option<String>,
    pub(super) converged_diff_digest_hex: Option<String>,
    pub(super) upstream_turn_outputs: Vec<CompletedUpstreamTurnSummary>,
    /// Run-level acceptance criteria as `(id, text)` in declaration order.
    pub(super) acceptance_criteria: Vec<(String, String)>,
}

pub(super) const fn resolve_node_subagent_policy(
    allow_subagents: bool,
    role_kind: DagRunRoleKind,
) -> SubagentExecutionPolicy {
    if matches!(role_kind, DagRunRoleKind::Synthesizer) || !allow_subagents {
        return SubagentExecutionPolicy::Disabled;
    }
    match role_kind {
        DagRunRoleKind::Coordinator
        | DagRunRoleKind::Verifier
        | DagRunRoleKind::Monitor
        | DagRunRoleKind::Researcher
        | DagRunRoleKind::Reviewer => SubagentExecutionPolicy::ReadOnlyResearch,
        DagRunRoleKind::Worker | DagRunRoleKind::Helper => {
            SubagentExecutionPolicy::ScopedWorkspaceWrite
        }
        DagRunRoleKind::Synthesizer => SubagentExecutionPolicy::Disabled,
    }
}

pub(super) fn build_dag_run_execution_context(
    request: &DagRunDispatchTurnRequest,
    claimed_batch: &DagRunClaimedTurnBatch,
    policy: Option<&DagRunTurnPolicyContext>,
    context_pack_section: Option<&str>,
    orchestration_backend_addr: Option<SocketAddr>,
    worker_bearer_file: Option<&Path>,
) -> Result<(CliExecutionContext, String), ExecutionSupervisorError> {
    let role_kind = claimed_batch.member().role_kind();
    let subagent_policy = resolve_node_subagent_policy(request.allow_subagents, role_kind);
    let strict_readonly_role = matches!(
        role_kind,
        DagRunRoleKind::Coordinator
            | DagRunRoleKind::Researcher
            | DagRunRoleKind::Reviewer
            | DagRunRoleKind::Synthesizer
    );
    let request_full_access = !strict_readonly_role
        && request.permissions.allow_workspace_write()
        && request.permissions.allow_local_shell()
        && request.permissions.allow_network();
    let allow_ssd_build_dir =
        role_kind == DagRunRoleKind::Verifier && request.permissions.allow_local_shell();
    let allow_write_mcp = matches!(role_kind, DagRunRoleKind::Worker | DagRunRoleKind::Helper)
        && request.permissions.allow_workspace_write();
    let mounted_mcp_servers =
        filter_dag_run_mcp_servers_for_turn(&request.mcp_servers, allow_write_mcp);
    let prompt = format_dag_run_turn_prompt_with_context(
        claimed_batch,
        policy,
        subagent_policy,
        context_pack_section,
    );
    let mut context = CliExecutionContext::new()
        .with_prompt(prompt.clone())?
        .with_workspace_id(request.workspace_id)?
        .with_dag_run_id(request.dag_run_id)?
        .with_dag_member_id(request.member_id)?
        .with_subagent_policy(subagent_policy)
        .with_unsandboxed_full_access(request_full_access)
        .with_allow_ssd_build_dir(allow_ssd_build_dir)
        .with_mcp_servers(mounted_mcp_servers)?;
    if let Some(addr) = orchestration_backend_addr {
        context = context.with_orchestration_backend_addr(addr)?;
    }
    if let Some(bearer_file) = worker_bearer_file {
        context = context.with_bearer_file(bearer_file.to_path_buf())?;
    }
    Ok((context, prompt))
}

fn is_valid_roster_token_char(ch: char) -> bool {
    ch.is_ascii_alphanumeric() || ch == '-' || ch == '_'
}

/// Extracts leading `@<roster>` mention targets from the header line of a DAG-run event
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

fn is_non_coordinator_peer_event(ev: &DagRunEventRecord) -> bool {
    ev.author_member_id().is_some() && !ev.author_name().eq_ignore_ascii_case("coordinator")
}

fn body_mentions_roster_name(body: &str, roster_name: &str) -> bool {
    let bytes = body.as_bytes();
    let mut idx = 0usize;
    while idx < bytes.len() {
        if bytes[idx] != b'@' {
            idx += 1;
            continue;
        }
        let preceded_by_disallowed = body[..idx]
            .chars()
            .next_back()
            .is_some_and(|ch| ch.is_ascii_alphanumeric() || ch == '_' || ch == '@');
        if preceded_by_disallowed {
            idx += 1;
            continue;
        }
        let start = idx + 1;
        if start >= bytes.len() || !bytes[start].is_ascii_alphanumeric() {
            idx += 1;
            continue;
        }
        let mut end = start + 1;
        while end < bytes.len() && is_valid_roster_token_char(char::from(bytes[end])) {
            end += 1;
        }
        let token = &body[start..end];
        if token.eq_ignore_ascii_case(roster_name) || token.eq_ignore_ascii_case("all") {
            return true;
        }
        idx = end;
    }
    false
}

fn event_exclusively_targets_other_peer(
    ev: &DagRunEventRecord,
    self_roster_name: &str,
    self_role: DagRunRoleKind,
    has_direct_self_brief: bool,
    batch_mentions_all: bool,
) -> bool {
    let (mentions_all, targets) = parse_leading_mention_targets(ev.body());
    if mentions_all {
        return false;
    }
    if targets.is_empty() {
        return ev.author_member_id().is_none()
            && matches!(self_role, DagRunRoleKind::Worker | DagRunRoleKind::Helper)
            && has_direct_self_brief
            && !batch_mentions_all;
    }
    if targets
        .iter()
        .any(|target| target.eq_ignore_ascii_case(self_roster_name))
    {
        return false;
    }
    // Preserve peer-authored `@mention` events (e.g., Stage 1 worker drafts relayed with a
    // Line-1 `@verifier-1` header and Line-2+ peer `@worker-*` mentions) while keeping
    // Coordinator/System Wave-1 task briefs isolated across sibling workers.
    if is_non_coordinator_peer_event(ev)
        && !ev.author_name().eq_ignore_ascii_case(self_roster_name)
        && body_mentions_roster_name(ev.body(), self_roster_name)
    {
        return false;
    }
    let targets_only_coordinator = targets
        .iter()
        .all(|target| target.eq_ignore_ascii_case("coordinator"));
    if targets_only_coordinator {
        return matches!(self_role, DagRunRoleKind::Worker | DagRunRoleKind::Helper)
            && has_direct_self_brief;
    }
    true
}

fn extract_exclusive_self_directive(
    events: &[&DagRunEventRecord],
    self_roster_name: &str,
) -> Option<String> {
    let mut direct_bodies: Vec<String> = Vec::new();
    for ev in events {
        let (mentions_all, targets) = parse_leading_mention_targets(ev.body());
        if !mentions_all
            && targets
                .iter()
                .any(|target| target.eq_ignore_ascii_case(self_roster_name))
        {
            let rest = ev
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

    let prefix = format!("{}:", self_roster_name.to_ascii_lowercase());
    for ev in events {
        for raw_line in ev.body().lines() {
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

fn append_turn_event_lines(prompt: &mut String, relevant_events: &[&DagRunEventRecord]) {
    if relevant_events.is_empty() {
        let _ = writeln!(
            prompt,
            "(no events in claimed delta; use the upstream stage outputs provided below and proceed)"
        );
        return;
    }
    for ev in relevant_events {
        let clean_body: Cow<'_, str> = if ev.body().contains('\0') {
            Cow::Owned(ev.body().replace('\0', ""))
        } else {
            Cow::Borrowed(ev.body())
        };
        match ev.author_epoch() {
            Some(epoch) => {
                let _ = writeln!(
                    prompt,
                    "[#{} @{} (epoch {})] {}",
                    ev.seq(),
                    ev.author_name(),
                    epoch,
                    clean_body,
                );
            }
            None => {
                let _ = writeln!(
                    prompt,
                    "[#{} @{}] {}",
                    ev.seq(),
                    ev.author_name(),
                    clean_body
                );
            }
        }
    }
}

#[cfg(test)]
pub(super) fn format_dag_run_turn_prompt(
    batch: &DagRunClaimedTurnBatch,
    policy: Option<&DagRunTurnPolicyContext>,
    subagent_policy: SubagentExecutionPolicy,
) -> String {
    format_dag_run_turn_prompt_with_context(batch, policy, subagent_policy, None)
}

pub(super) fn format_dag_run_turn_prompt_with_context(
    batch: &DagRunClaimedTurnBatch,
    policy: Option<&DagRunTurnPolicyContext>,
    subagent_policy: SubagentExecutionPolicy,
    context_pack_section: Option<&str>,
) -> String {
    let member = batch.member();
    let self_name = member.roster_name();
    let role_kind = member.role_kind();
    let has_direct_self_brief = batch.events().iter().any(|ev| {
        let (mentions_all, targets) = parse_leading_mention_targets(ev.body());
        !mentions_all
            && targets
                .iter()
                .any(|target| target.eq_ignore_ascii_case(self_name))
    });
    let batch_mentions_all = batch
        .events()
        .iter()
        .any(|ev| parse_leading_mention_targets(ev.body()).0);
    let relevant_events: Vec<&DagRunEventRecord> = batch
        .events()
        .iter()
        .filter(|ev| {
            !event_exclusively_targets_other_peer(
                ev,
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
        "DAG-run event delta for @{} (role={:?}, epoch={}, seq={}..={}):",
        self_name,
        role_kind,
        member.attempt_epoch(),
        batch.committed_seen_seq(),
        batch.inflight_target_seq(),
    );

    if matches!(role_kind, DagRunRoleKind::Worker | DagRunRoleKind::Helper)
        && let Some(exclusive_directive) =
            extract_exclusive_self_directive(&relevant_events, self_name)
    {
        let _ = writeln!(
            &mut prompt,
            "\n## Exclusive Slice Assignment for @{self_name} (PRIMARY MANDATE)\n\
             {exclusive_directive}\n\
             - Execute ONLY `@{self_name}`'s assigned slice and `OWNED_FILES` above. Any tasks or files assigned to sibling workers (e.g. other `@worker-*` entries in shared context) are STRICTLY OUT OF SCOPE for `@{self_name}`.\n"
        );
    }

    append_turn_event_lines(&mut prompt, &relevant_events);
    if let Some(policy_ctx) = policy {
        let catalog = active_model_catalog();
        append_dag_run_policy_section(&mut prompt, role_kind, policy_ctx, &catalog);
    }
    append_dag_run_workspace_authority_section(&mut prompt, role_kind, self_name);
    append_node_subagent_policy_section(&mut prompt, role_kind, subagent_policy);
    if let Some(section) = context_pack_section
        && !section.trim().is_empty()
    {
        prompt.push_str(section);
    }
    append_direct_turn_output_contract(&mut prompt);
    if prompt.len() > MAX_CLI_PROMPT_BYTES {
        truncate_utf8_to_max_bytes(&mut prompt, MAX_CLI_PROMPT_BYTES);
    }
    prompt
}

fn append_direct_turn_output_contract(prompt: &mut String) {
    prompt.push_str(
        "\n## Turn Output Contract\n\
         - All relevant upstream stage outputs and event context are provided verbatim in this prompt above.\n\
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
    prompt.push_str("\n## Completed Upstream DAG-Run Turn Outputs\n");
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

fn append_allowed_model_catalog(
    prompt: &mut String,
    catalog: &ModelCatalog,
    excluded_models: &BTreeSet<String>,
) {
    prompt.push_str("### Allowed Model Catalog (pick per sub-task strength)\n");
    for spec in &catalog.models {
        if is_model_excluded_in_set(&spec.id, excluded_models) {
            continue;
        }
        let _ = writeln!(
            prompt,
            "- `{}:{}` — {} (effects: `{}`)",
            spec.provider.as_str(),
            spec.id,
            spec.strength_label,
            spec.effects.join("|"),
        );
    }
}

fn append_non_coordinator_policy_section(
    prompt: &mut String,
    role_kind: DagRunRoleKind,
    policy: &DagRunTurnPolicyContext,
    excluded_summary: &str,
) {
    append_upstream_turn_outputs_section(prompt, &policy.upstream_turn_outputs);
    if role_kind == DagRunRoleKind::Verifier
        && let (Some(commit_oid), Some(diff_digest)) = (
            policy.converged_commit_oid.as_deref(),
            policy.converged_diff_digest_hex.as_deref(),
        )
    {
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
    match role_kind {
        DagRunRoleKind::Researcher => {
            prompt.push_str(
                "\n## Researcher Evidence Packet Contract\n\
                 - Role mandate: perform read-only codebase, documentation, and dependency reconnaissance.\n\
                 - Output contract: emit a concise, source-pinned evidence packet citing exact `file:line` references, invariants, affected boundaries, and open risks. NEVER edit repository files.\n",
            );
        }
        DagRunRoleKind::Reviewer => {
            let candidate_oid = policy
                .converged_commit_oid
                .as_deref()
                .unwrap_or("(pending candidate commit)");
            let candidate_digest = policy
                .converged_diff_digest_hex
                .as_deref()
                .unwrap_or("(pending diff digest)");
            let _ = writeln!(
                prompt,
                "\n## Reviewer Diff-Digest Audit Contract (`ReviewVerdictCommand`)\n\
                 - Role mandate: perform strictly read-only static code, architecture, and contract audit over candidate changes.\n\
                 - Bound candidate commit OID: `{candidate_oid}`\n\
                 - Bound candidate diff digest: `{candidate_digest}`\n\
                 - Verdict contract: bind your review audit to `ReviewVerdictCommand` using the exact candidate `diff_digest` (`{candidate_digest}`), emitting an explicit outcome (`ACCEPTED`, `REJECTED`, or `NEEDS_CHANGES`) with exact `file:line` findings and rationale. NEVER edit repository files."
            );
        }
        DagRunRoleKind::Synthesizer => {
            prompt.push_str(
                "\n## Synthesizer Delivery & Artifact Packaging Contract\n\
                 - Role mandate: artifact/summary-only packaging strictly from verified upstream outputs.\n\
                 - Output contract: emit the final change summary, verification receipts, release/handoff notes, and Alexandria memory admission candidates directly in your response. NEVER edit repository files or spawn subagents.\n",
            );
        }
        DagRunRoleKind::Coordinator
        | DagRunRoleKind::Worker
        | DagRunRoleKind::Helper
        | DagRunRoleKind::Verifier
        | DagRunRoleKind::Monitor => {}
    }
    if !policy.excluded_models.is_empty() {
        let _ = writeln!(
            prompt,
            "\n## DAG-Run Budget & Excluded Models\n\
             - Run upper member cap: `max_members={}` (current active={}).\n\
             - Hard-blocked models (`ExcludedModelForbidden`): {}",
            policy.max_members, policy.active_member_count, excluded_summary,
        );
    }
}

fn append_dag_run_workspace_authority_section(
    prompt: &mut String,
    role_kind: DagRunRoleKind,
    roster_name: &str,
) {
    prompt.push_str("\n## DAG-Run Workspace Authority & Model Policy\n");
    prompt.push_str(
        "- Standalone DAG-Run (`DagRun`) is an autonomous 3-Wave staged DAG execution pipeline, NOT a Forge Goal/Node Writer-Lease DAG.\n",
    );
    match role_kind {
        DagRunRoleKind::Worker | DagRunRoleKind::Helper => {
            let _ = writeln!(
                prompt,
                "- Active Worker Identity: `@{roster_name}`. Execute ONLY the slice and `OWNED_FILES` explicitly assigned to `@{roster_name}`. NEVER duplicate, implement, or edit files/tasks assigned to another sibling worker (`@worker-*`), even if shared plan context mentions all stages."
            );
            prompt.push_str(
                "- Write authority: when workspace-write permission is enabled on this turn, you are directly authorized to modify your assigned disjoint `OWNED_FILES` without a Forge Goal ID, Forge Node ID, or Forge Writer Lease. Do NOT self-block waiting for a Forge lease; preserve all unrelated dirty/untracked files and run Rust builds/tests via `.codex/rust-ssd`.\n",
            );
        }
        DagRunRoleKind::Researcher => {
            prompt.push_str(
                "- Read-only research boundary: `Researcher` is strictly read-only, never edits repository files, and must deliver source-pinned `file:line` evidence packets without blocking workers for lacking a Forge Writer Lease.\n",
            );
        }
        DagRunRoleKind::Reviewer => {
            prompt.push_str(
                "- Read-only review boundary: `Reviewer` is strictly read-only, never edits repository files, audits candidate diffs bound to `ReviewVerdictCommand` diff-digest verification, and must not reject Standalone DAG-Run workers for lacking a Forge Writer Lease.\n",
            );
        }
        DagRunRoleKind::Synthesizer => {
            prompt.push_str(
                "- Artifact/summary-only boundary: `Synthesizer` never edits repository files, never spawns subagents, and produces final delivery summaries, handoff notes, and Alexandria admission candidates directly in its response.\n",
            );
        }
        DagRunRoleKind::Coordinator | DagRunRoleKind::Verifier | DagRunRoleKind::Monitor => {
            prompt.push_str(
                "- Read-only boundary: this role never edits repository files directly, and MUST NOT block or reject Standalone DAG-Run workers for lacking a Forge Goal/Node/Writer Lease.\n",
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
    policy: &DagRunTurnPolicyContext,
    remaining_slots: usize,
    excluded_summary: &str,
    catalog: &ModelCatalog,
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
             - MANDATORY machine-readable recruitment block: prose tables alone do NOT dispatch workers! You MUST end your CLI response with a single fenced ```dag-recruit JSON block (setting `allowSubagents: true` when a worker owns a large multi-file slice) so the host runtime admits and dispatches each member with its own isolated brief:\n\
             ```dag-recruit\n\
             {{\n\
               \"members\": [\n\
                 {{\n\
                   \"rosterName\": \"worker-1\",\n\
                   \"role\": \"worker\",\n\
                   \"model\": \"gemini-4-neon\",\n\
                   \"effect\": \"high\",\n\
                   \"personaSkillId\": null,\n\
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
        if policy.acceptance_criteria.is_empty() {
            prompt.push_str(
                "- Optional run acceptance criteria: you may add top-level `\"criteria\": [{\"id\": \"tests-pass\", \"text\": \"...\"}]` (at most 12; id `^[a-z0-9][a-z0-9-]{0,31}$`; text one line, at most 400 chars) to the same block. Each criterion must be observable with a focused command scoped to the modified crates/files (never a blind `make test`/`make ci`/`cargo test --workspace`/`--all-targets` run, which the Scoped Minimal Verification rule forbids) or by direct inspection of a concrete artifact; Verifiers report anything they cannot observe that way as `unobserved`, which holds the run. Verifiers must observe every criterion as met before the run is delivered.\n",
            );
        } else {
            prompt.push_str(
                "- Run acceptance criteria are already declared above; do NOT emit `criteria` in the recruitment block.\n",
            );
        }
        prompt.push_str(
            "- Optional baseline: you may add top-level `\"baseline\": true` to the same block so one Verifier records the current state of the checks the criteria depend on before any Worker edits. It applies only when the launch request left `captureBaseline` unset.\n",
        );
        let _ = writeln!(
            prompt,
            "- Acceptance criteria need Verifiers: whenever run acceptance criteria are declared (above or in your block), recruit at least {verifiers} independent `verifier` member(s) (`required_verifier_quorum={quorum}`, minimum 1), and `NO_RECRUITMENT_NEEDED` is NOT a valid answer, because a run whose criteria no Verifier observes is held as unverified.",
            verifiers = policy.required_verifier_quorum.max(1),
            quorum = policy.required_verifier_quorum,
        );
        append_allowed_model_catalog(prompt, catalog, &policy.excluded_models);
        return;
    }

    append_upstream_turn_outputs_section(prompt, &policy.upstream_turn_outputs);
    let _ = writeln!(
        prompt,
        "\n## Coordinator Multi-Round Coordination & Final Synthesis Policy\n\
         - Active peer roster: `max_members={max}` (active={active}/{max}, remaining_recruit_slots={rem}, required_verifier_quorum={quorum}).\n\
         - Hard-blocked `EXCLUDED_MODELS` (mechanically rejected by runtime): {excluded}\n\
         - Review all completed worker and verifier reports in this prompt and events above.\n\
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
            "- Optional specialist recruitment: if `remaining_recruit_slots={remaining_slots}` and a new specialist is genuinely needed for follow-up work, you may append a fenced ```dag-recruit JSON block (`members[].{{rosterName, role, model, effect, personaSkillId, allowSubagents, brief}}`) selecting strictly from the Allowed Model Catalog below; otherwise do NOT emit a recruitment block."
        );
        append_allowed_model_catalog(prompt, catalog, &policy.excluded_models);
    } else {
        prompt.push_str(
            "- Roster capacity is full (`remaining_recruit_slots=0`); do NOT recruit additional members or emit a recruitment JSON fence.\n",
        );
    }
}

fn append_dag_run_policy_section(
    prompt: &mut String,
    role_kind: DagRunRoleKind,
    policy: &DagRunTurnPolicyContext,
    catalog: &ModelCatalog,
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

    if role_kind != DagRunRoleKind::Verifier && role_kind != DagRunRoleKind::Monitor {
        append_acceptance_criteria_section(prompt, &policy.acceptance_criteria);
    }
    if role_kind != DagRunRoleKind::Coordinator {
        append_non_coordinator_policy_section(prompt, role_kind, policy, &excluded_summary);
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
             - Downstream pipeline stages (workers and independent verifiers) are already pre-provisioned; do NOT recruit additional members.\n\
             - Role boundary: Coordinator must NEVER write code or modify repository files. Output your concise architecture plan and disjoint `OWNED_FILES` slice specification for the pre-provisioned downstream stages, then exit cleanly.\n\
             - Hard-blocked `EXCLUDED_MODELS` (mechanically rejected by runtime): {excluded}",
            max = policy.max_members,
            active = policy.active_member_count,
            quorum = policy.required_verifier_quorum,
            excluded = excluded_summary,
        );
        return;
    }

    append_direct_turn_coordinator_policy(
        prompt,
        policy,
        remaining_slots,
        &excluded_summary,
        catalog,
    );
}

fn append_acceptance_criteria_section(prompt: &mut String, criteria: &[(String, String)]) {
    if criteria.is_empty() {
        return;
    }
    prompt.push_str("\n## Run Acceptance Criteria (acceptance context)\n");
    for (id, text) in criteria {
        let _ = writeln!(prompt, "- `{id}`: {text}");
    }
    prompt.push_str(
        "- Independent Verifiers will check these criteria before the run is delivered. They are context only: they do NOT widen your `OWNED_FILES` or authorize edits outside your assigned slice.\n",
    );
}

fn append_node_subagent_policy_section(
    prompt: &mut String,
    role_kind: DagRunRoleKind,
    subagent_policy: SubagentExecutionPolicy,
) {
    prompt.push_str("\n## Node Subagent Policy\n");
    match subagent_policy {
        SubagentExecutionPolicy::Disabled => {
            if role_kind == DagRunRoleKind::Synthesizer {
                let _ = writeln!(
                    prompt,
                    "- Active policy: `DISABLED` (role={role_kind:?}, artifact/summary-only confinement).\n\
                     - `Synthesizer` operates strictly in artifact/summary-only mode with workspace writes and CLI subagent fan-out mechanically disabled."
                );
            } else {
                let _ = writeln!(
                    prompt,
                    "- Active policy: `DISABLED` (role={role_kind:?}).\n\
                     - Native CLI subagents and workflow fan-out scripts are mechanically disabled on this turn; complete your role's work directly."
                );
            }
        }
        SubagentExecutionPolicy::ReadOnlyResearch => {
            let _ = writeln!(
                prompt,
                "- Active policy: `READ_ONLY_RESEARCH` (role={role_kind:?}).\n\
                 - You may invoke read-only research/exploration subagents to inspect files, trace dependencies, or verify invariants.\n\
                 - Strict role boundary: Coordinator/Researcher/Reviewer/Verifier/Monitor nodes NEVER write code, modify files, or delegate write/implementation subagents; write tools, workflow fan-out, and nested subagents are mechanically blocked."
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
        AddDagRunMemberCommand, ClaimDagRunTurnCommand, CreateDagRunCommand, DagRunCommitOid,
        DagRunEventAuthor, DagRunMemberIdentity, DagRunRoleKind, DagRunWorkspaceMode,
        ExecutionPlanKind, OperationsCatalog, PostDagRunEventCommand, StaffingPolicyKind,
    };
    use heterarchy_orchestration_sessions::AgentProfileId;
    use uuid::Uuid;

    use super::*;

    type TestResult<T = ()> = Result<T, Box<dyn Error>>;

    struct TempCatalogDir(PathBuf);

    impl TempCatalogDir {
        fn new() -> TestResult<Self> {
            let path = std::env::temp_dir().join(format!("dag-run-prompt-test-{}", Uuid::now_v7()));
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
        role_kind: DagRunRoleKind,
        parent_member_id: Option<Uuid>,
        seed: u128,
    }

    fn add_test_member(
        catalog: &mut OperationsCatalog,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
        spec: &TestMemberSpec<'_>,
    ) -> TestResult {
        catalog.add_dag_run_member_with_model(
            &AddDagRunMemberCommand {
                member_id: spec.member_id,
                workspace_id,
                dag_run_id,
                roster_name: spec.roster_name.to_owned(),
                role_kind: spec.role_kind,
                parent_member_id: spec.parent_member_id,
                workspace_mode: DagRunWorkspaceMode::Inherit,
                worktree_path: None,
                identity: DagRunMemberIdentity::new(
                    AgentProfileId::from_uuid(Uuid::from_u128(spec.seed))?,
                    Uuid::from_u128(spec.seed + 1),
                    AuthenticatedPrincipal::DirectToken(DirectTokenId::from_uuid(Uuid::from_u128(
                        spec.seed + 2,
                    ))),
                )?,
                added_at_ms: 1_010,
            },
            "gpt-6.2-astra",
        )?;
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
        let run = catalog.create_dag_run(&CreateDagRunCommand {
            request_id: Uuid::from_u128(0xE203),
            workspace_id,
            title: "Verifier candidate context test".to_owned(),
            execution_plan: ExecutionPlanKind::Graph,
            staffing_policy: StaffingPolicyKind::Auto,
            max_members: 4,
            max_spawn_depth: 0,
            max_total_turns: 16,
            required_verifier_quorum: 2,
            excluded_models: BTreeSet::new(),
            baseline_commit_oid: DagRunCommitOid::new("a".repeat(40))?,
            baseline_tree_blake3: [0x11; 32],
            created_at_ms: 1_000,
        })?;
        let verifier_id = Uuid::from_u128(0xE210);
        add_test_member(
            &mut catalog,
            workspace_id,
            run.dag_run_id(),
            &TestMemberSpec {
                member_id: verifier_id,
                roster_name: "verifier-1",
                role_kind: DagRunRoleKind::Verifier,
                parent_member_id: None,
                seed: 0xE211,
            },
        )?;
        catalog.post_dag_run_event(&PostDagRunEventCommand {
            event_id: Uuid::from_u128(0xE220),
            workspace_id,
            dag_run_id: run.dag_run_id(),
            author: DagRunEventAuthor::System,
            body: "@verifier-1 verify candidate".to_owned(),
            created_at_ms: 1_020,
        })?;
        let batch = catalog.claim_dag_run_turn_batch(ClaimDagRunTurnCommand {
            workspace_id,
            dag_run_id: run.dag_run_id(),
            member_id: verifier_id,
            snapshot_id: Uuid::from_u128(0xE230),
            claimed_at_ms: 1_030,
        })?;
        let digest = "d".repeat(64);
        let policy = DagRunTurnPolicyContext {
            max_members: 4,
            active_member_count: 4,
            max_spawn_depth: 0,
            required_verifier_quorum: 2,
            excluded_models: BTreeSet::new(),
            converged_commit_oid: Some("c".repeat(40)),
            converged_diff_digest_hex: Some(digest.clone()),
            upstream_turn_outputs: vec![CompletedUpstreamTurnSummary {
                roster_name: "coordinator".to_owned(),
                role_kind: DagRunRoleKind::Coordinator,
                attempt: 1,
                summary: extracted,
            }],
            acceptance_criteria: Vec::new(),
        };
        let prompt = format_dag_run_turn_prompt(
            &batch,
            Some(&policy),
            SubagentExecutionPolicy::ReadOnlyResearch,
        );
        assert!(prompt.contains("## Completed Upstream DAG-Run Turn Outputs"));
        assert!(prompt.contains("### @coordinator (Coordinator, attempt 1)\nSlice 1: store.rs"));
        assert!(prompt.contains("## Verifier Candidate Context"));
        assert!(prompt.contains("Scoped Minimal Verification"));
        assert!(prompt.contains(&digest));
        assert!(prompt.contains("## Turn Output Contract"));
        Ok(())
    }

    fn assert_resolve_node_subagent_policy_matrix() {
        for role in [
            DagRunRoleKind::Coordinator,
            DagRunRoleKind::Researcher,
            DagRunRoleKind::Reviewer,
            DagRunRoleKind::Synthesizer,
            DagRunRoleKind::Verifier,
            DagRunRoleKind::Monitor,
            DagRunRoleKind::Worker,
            DagRunRoleKind::Helper,
        ] {
            assert_eq!(
                resolve_node_subagent_policy(false, role),
                SubagentExecutionPolicy::Disabled
            );
        }
        assert_eq!(
            resolve_node_subagent_policy(true, DagRunRoleKind::Coordinator),
            SubagentExecutionPolicy::ReadOnlyResearch
        );
        assert_eq!(
            resolve_node_subagent_policy(true, DagRunRoleKind::Researcher),
            SubagentExecutionPolicy::ReadOnlyResearch
        );
        assert_eq!(
            resolve_node_subagent_policy(true, DagRunRoleKind::Reviewer),
            SubagentExecutionPolicy::ReadOnlyResearch
        );
        assert_eq!(
            resolve_node_subagent_policy(true, DagRunRoleKind::Synthesizer),
            SubagentExecutionPolicy::Disabled
        );
        assert_eq!(
            resolve_node_subagent_policy(true, DagRunRoleKind::Verifier),
            SubagentExecutionPolicy::ReadOnlyResearch
        );
        assert_eq!(
            resolve_node_subagent_policy(true, DagRunRoleKind::Monitor),
            SubagentExecutionPolicy::ReadOnlyResearch
        );
        assert_eq!(
            resolve_node_subagent_policy(true, DagRunRoleKind::Worker),
            SubagentExecutionPolicy::ScopedWorkspaceWrite
        );
        assert_eq!(
            resolve_node_subagent_policy(true, DagRunRoleKind::Helper),
            SubagentExecutionPolicy::ScopedWorkspaceWrite
        );
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn autonomous_and_fixed_pipeline_coordinator_prompt_modes() -> TestResult {
        assert_resolve_node_subagent_policy_matrix();

        let dir = TempCatalogDir::new()?;
        let mut catalog =
            OperationsCatalog::open(&dir.0.join("ops.sqlite3"), Uuid::from_u128(0xE501))?;
        let workspace_id = WorkspaceId::from_uuid(Uuid::from_u128(0xE502));
        let mut excluded = BTreeSet::new();
        excluded.insert("gemini-4-argon".to_owned());
        let run = catalog.create_dag_run(&CreateDagRunCommand {
            request_id: Uuid::from_u128(0xE503),
            workspace_id,
            title: "Autonomous direct-turn dag-recruit test".to_owned(),
            execution_plan: ExecutionPlanKind::Graph,
            staffing_policy: StaffingPolicyKind::Auto,
            max_members: 4,
            max_spawn_depth: 2,
            max_total_turns: 16,
            required_verifier_quorum: 1,
            excluded_models: excluded.clone(),
            baseline_commit_oid: DagRunCommitOid::new("a".repeat(40))?,
            baseline_tree_blake3: [0x55; 32],
            created_at_ms: 1_000,
        })?;
        let coord_id = Uuid::from_u128(0xE510);
        add_test_member(
            &mut catalog,
            workspace_id,
            run.dag_run_id(),
            &TestMemberSpec {
                member_id: coord_id,
                roster_name: "coordinator",
                role_kind: DagRunRoleKind::Coordinator,
                parent_member_id: None,
                seed: 0xE511,
            },
        )?;
        catalog.post_dag_run_event(&PostDagRunEventCommand {
            event_id: Uuid::from_u128(0xE515),
            workspace_id,
            dag_run_id: run.dag_run_id(),
            author: DagRunEventAuthor::System,
            body: "@coordinator Build and verify the feature".to_owned(),
            created_at_ms: 1_015,
        })?;
        let batch = catalog.claim_dag_run_turn_batch(ClaimDagRunTurnCommand {
            workspace_id,
            dag_run_id: run.dag_run_id(),
            member_id: coord_id,
            snapshot_id: Uuid::from_u128(0xE520),
            claimed_at_ms: 1_020,
        })?;

        let staffing_policy = DagRunTurnPolicyContext {
            max_members: 4,
            active_member_count: 1,
            max_spawn_depth: 2,
            required_verifier_quorum: 1,
            excluded_models: excluded,
            converged_commit_oid: None,
            converged_diff_digest_hex: None,
            upstream_turn_outputs: Vec::new(),
            acceptance_criteria: Vec::new(),
        };
        let staffing_prompt = format_dag_run_turn_prompt(
            &batch,
            Some(&staffing_policy),
            SubagentExecutionPolicy::ReadOnlyResearch,
        );
        assert!(staffing_prompt.contains("```dag-recruit"));
        assert!(staffing_prompt.contains("\"rosterName\": \"worker-1\""));
        assert!(staffing_prompt.contains("### Allowed Model Catalog"));
        assert!(staffing_prompt.contains("## DAG-Run Workspace Authority & Model Policy"));
        assert!(!staffing_prompt.contains("`agy:gemini-4-argon`"));

        let multi_round_policy = DagRunTurnPolicyContext {
            active_member_count: 3,
            upstream_turn_outputs: vec![
                CompletedUpstreamTurnSummary {
                    roster_name: "worker-1".to_owned(),
                    role_kind: DagRunRoleKind::Worker,
                    attempt: 1,
                    summary: "Implemented worker slice cleanly".to_owned(),
                },
                CompletedUpstreamTurnSummary {
                    roster_name: "verifier-1".to_owned(),
                    role_kind: DagRunRoleKind::Verifier,
                    attempt: 1,
                    summary: "Verified all invariants PASS".to_owned(),
                },
            ],
            ..staffing_policy
        };
        let multi_round_prompt = format_dag_run_turn_prompt(
            &batch,
            Some(&multi_round_policy),
            SubagentExecutionPolicy::ReadOnlyResearch,
        );
        assert!(
            multi_round_prompt
                .contains("## Coordinator Multi-Round Coordination & Final Synthesis")
        );
        assert!(multi_round_prompt.contains("## Completed Upstream DAG-Run Turn Outputs"));
        assert!(multi_round_prompt.contains("```dag-recruit"));

        let fixed_policy = DagRunTurnPolicyContext {
            active_member_count: 4,
            max_spawn_depth: 0,
            ..multi_round_policy
        };
        let fixed_prompt = format_dag_run_turn_prompt(
            &batch,
            Some(&fixed_policy),
            SubagentExecutionPolicy::ReadOnlyResearch,
        );
        assert!(fixed_prompt.contains("## Coordinator Fixed-Pipeline Role Policy"));
        assert!(fixed_prompt.contains("already pre-provisioned"));

        let mixed = "[RESPONSE:agy] Parent architecture plan\n\
            [SUBAGENT_INIT:agy] id=00000000-0000-0000-0000-000000000002 type=research model=inherit :: Tracer\n\
            [SUBAGENT_RESPONSE:agy:00000000-0000-0000-0000-000000000002] Subagent detail\n\
            [RESULT:agy] status=SUCCESS thinking_tokens=10";
        let extracted =
            extract_clean_upstream_turn_summary(mixed, 4096).ok_or("expected parent summary")?;
        assert_eq!(extracted, "Parent architecture plan");
        Ok(())
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn worker_turn_prompt_isolates_sibling_worker_briefs_and_hoists_exclusive_slice() -> TestResult
    {
        let dir = TempCatalogDir::new()?;
        let mut catalog =
            OperationsCatalog::open(&dir.0.join("ops.sqlite3"), Uuid::from_u128(0xE601))?;
        let workspace_id = WorkspaceId::from_uuid(Uuid::from_u128(0xE602));
        let run = catalog.create_dag_run(&CreateDagRunCommand {
            request_id: Uuid::from_u128(0xE603),
            workspace_id,
            title: "Per-worker prompt isolation test".to_owned(),
            execution_plan: ExecutionPlanKind::Graph,
            staffing_policy: StaffingPolicyKind::Auto,
            max_members: 4,
            max_spawn_depth: 2,
            max_total_turns: 16,
            required_verifier_quorum: 1,
            excluded_models: BTreeSet::new(),
            baseline_commit_oid: DagRunCommitOid::new("c".repeat(40))?,
            baseline_tree_blake3: [0x66; 32],
            created_at_ms: 1_000,
        })?;
        let coord_id = Uuid::from_u128(0xE610);
        let worker_1_id = Uuid::from_u128(0xE621);
        let worker_2_id = Uuid::from_u128(0xE622);
        let verifier_id = Uuid::from_u128(0xE631);
        add_test_member(
            &mut catalog,
            workspace_id,
            run.dag_run_id(),
            &TestMemberSpec {
                member_id: coord_id,
                roster_name: "coordinator",
                role_kind: DagRunRoleKind::Coordinator,
                parent_member_id: None,
                seed: 0xE611,
            },
        )?;
        for (id, name, role, seed) in [
            (worker_1_id, "worker-1", DagRunRoleKind::Worker, 0xE623),
            (worker_2_id, "worker-2", DagRunRoleKind::Worker, 0xE624),
            (verifier_id, "verifier-1", DagRunRoleKind::Verifier, 0xE632),
        ] {
            add_test_member(
                &mut catalog,
                workspace_id,
                run.dag_run_id(),
                &TestMemberSpec {
                    member_id: id,
                    roster_name: name,
                    role_kind: role,
                    parent_member_id: Some(coord_id),
                    seed,
                },
            )?;
        }

        for (idx, (author, body)) in [
            (
                DagRunEventAuthor::System,
                "[실행 계획 컨텍스트 1/2]\nOPERATOR_GIANT_PLAN_CHUNK_1",
            ),
            (
                DagRunEventAuthor::System,
                "@coordinator\n\n[실행 계획 컨텍스트 2/2]\nOPERATOR_GIANT_PLAN_CHUNK_2",
            ),
            (
                DagRunEventAuthor::Member(coord_id),
                "SHARED_STAGE_1_ARCHITECTURE_SUMMARY",
            ),
            (
                DagRunEventAuthor::Member(coord_id),
                "@worker-1\nOWNED_FILES: crates/http/routes.rs\nImplement S1-A only.",
            ),
            (
                DagRunEventAuthor::Member(coord_id),
                "@worker-2\nOWNED_FILES: crates/redis/client.rs\nImplement S1-C only.",
            ),
            (
                DagRunEventAuthor::Member(coord_id),
                "@verifier-1\nVerify disjoint Stage 2 commits.",
            ),
        ]
        .into_iter()
        .enumerate()
        {
            catalog.post_dag_run_event(&PostDagRunEventCommand {
                event_id: Uuid::from_u128(0xE650 + u128::try_from(idx)?),
                workspace_id,
                dag_run_id: run.dag_run_id(),
                author,
                body: body.to_owned(),
                created_at_ms: 1_010 + i64::try_from(idx)?,
            })?;
        }

        let batch_w1 = catalog.claim_dag_run_turn_batch(ClaimDagRunTurnCommand {
            workspace_id,
            dag_run_id: run.dag_run_id(),
            member_id: worker_1_id,
            snapshot_id: Uuid::from_u128(0xE661),
            claimed_at_ms: 1_100,
        })?;
        let batch_w2 = catalog.claim_dag_run_turn_batch(ClaimDagRunTurnCommand {
            workspace_id,
            dag_run_id: run.dag_run_id(),
            member_id: worker_2_id,
            snapshot_id: Uuid::from_u128(0xE662),
            claimed_at_ms: 1_101,
        })?;

        let prompt_w1 =
            format_dag_run_turn_prompt(&batch_w1, None, SubagentExecutionPolicy::Disabled);
        let prompt_w2 =
            format_dag_run_turn_prompt(&batch_w2, None, SubagentExecutionPolicy::Disabled);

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

    #[test]
    #[allow(clippy::too_many_lines)]
    fn six_role_prompts_enforce_reviewer_verdict_contract_researcher_evidence_and_synthesizer_artifact_only()
    -> TestResult {
        let dir = TempCatalogDir::new()?;
        let mut catalog =
            OperationsCatalog::open(&dir.0.join("ops.sqlite3"), Uuid::from_u128(0xE701))?;
        let workspace_id = WorkspaceId::from_uuid(Uuid::from_u128(0xE702));
        let run = catalog.create_dag_run(&CreateDagRunCommand {
            request_id: Uuid::from_u128(0xE703),
            workspace_id,
            title: "Six-role prompt contract test".to_owned(),
            execution_plan: ExecutionPlanKind::Graph,
            staffing_policy: StaffingPolicyKind::Auto,
            max_members: 6,
            max_spawn_depth: 1,
            max_total_turns: 24,
            required_verifier_quorum: 1,
            excluded_models: BTreeSet::new(),
            baseline_commit_oid: DagRunCommitOid::new("b".repeat(40))?,
            baseline_tree_blake3: [0x77; 32],
            created_at_ms: 1_000,
        })?;
        let researcher_id = Uuid::from_u128(0xE710);
        let reviewer_id = Uuid::from_u128(0xE720);
        let synthesizer_id = Uuid::from_u128(0xE730);
        for (id, name, role, seed) in [
            (
                researcher_id,
                "researcher-1",
                DagRunRoleKind::Researcher,
                0xE711,
            ),
            (reviewer_id, "reviewer-1", DagRunRoleKind::Reviewer, 0xE721),
            (
                synthesizer_id,
                "synthesizer-1",
                DagRunRoleKind::Synthesizer,
                0xE731,
            ),
        ] {
            add_test_member(
                &mut catalog,
                workspace_id,
                run.dag_run_id(),
                &TestMemberSpec {
                    member_id: id,
                    roster_name: name,
                    role_kind: role,
                    parent_member_id: None,
                    seed,
                },
            )?;
        }
        catalog.post_dag_run_event(&PostDagRunEventCommand {
            event_id: Uuid::from_u128(0xE740),
            workspace_id,
            dag_run_id: run.dag_run_id(),
            author: DagRunEventAuthor::System,
            body: "@all execute role-specific contracts".to_owned(),
            created_at_ms: 1_050,
        })?;
        let digest = "f".repeat(64);
        let policy = DagRunTurnPolicyContext {
            max_members: 6,
            active_member_count: 4,
            max_spawn_depth: 1,
            required_verifier_quorum: 1,
            excluded_models: BTreeSet::new(),
            converged_commit_oid: Some("e".repeat(40)),
            converged_diff_digest_hex: Some(digest.clone()),
            upstream_turn_outputs: vec![CompletedUpstreamTurnSummary {
                roster_name: "worker-1".to_owned(),
                role_kind: DagRunRoleKind::Worker,
                attempt: 1,
                summary: "Implemented worker slice cleanly".to_owned(),
            }],
            acceptance_criteria: Vec::new(),
        };

        let researcher_batch = catalog.claim_dag_run_turn_batch(ClaimDagRunTurnCommand {
            workspace_id,
            dag_run_id: run.dag_run_id(),
            member_id: researcher_id,
            snapshot_id: Uuid::from_u128(0xE751),
            claimed_at_ms: 1_060,
        })?;
        let researcher_prompt = format_dag_run_turn_prompt(
            &researcher_batch,
            Some(&policy),
            resolve_node_subagent_policy(true, DagRunRoleKind::Researcher),
        );
        assert!(researcher_prompt.contains("## Researcher Evidence Packet Contract"));
        assert!(researcher_prompt.contains("file:line"));
        assert!(researcher_prompt.contains("NEVER edit repository files."));

        let reviewer_batch = catalog.claim_dag_run_turn_batch(ClaimDagRunTurnCommand {
            workspace_id,
            dag_run_id: run.dag_run_id(),
            member_id: reviewer_id,
            snapshot_id: Uuid::from_u128(0xE752),
            claimed_at_ms: 1_061,
        })?;
        let reviewer_prompt = format_dag_run_turn_prompt(
            &reviewer_batch,
            Some(&policy),
            resolve_node_subagent_policy(true, DagRunRoleKind::Reviewer),
        );
        assert!(
            reviewer_prompt
                .contains("## Reviewer Diff-Digest Audit Contract (`ReviewVerdictCommand`)")
        );
        assert!(reviewer_prompt.contains(&digest));
        assert!(reviewer_prompt.contains("NEVER edit repository files."));

        let synth_batch = catalog.claim_dag_run_turn_batch(ClaimDagRunTurnCommand {
            workspace_id,
            dag_run_id: run.dag_run_id(),
            member_id: synthesizer_id,
            snapshot_id: Uuid::from_u128(0xE753),
            claimed_at_ms: 1_062,
        })?;
        let synth_prompt = format_dag_run_turn_prompt(
            &synth_batch,
            Some(&policy),
            resolve_node_subagent_policy(true, DagRunRoleKind::Synthesizer),
        );
        assert!(synth_prompt.contains("## Synthesizer Delivery & Artifact Packaging Contract"));
        assert!(synth_prompt.contains("artifact/summary-only"));
        assert!(synth_prompt.contains("NEVER edit repository files or spawn subagents."));
        Ok(())
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn role_scoped_mcp_filtering_gates_write_capable_servers_to_writable_workers_and_helpers()
    -> TestResult {
        use forge_domain::ActivityId;
        use heterarchy_orchestration_operations::{
            ExecutionPermissions, ExecutionTimeouts, ForgeWorktreeRef, LeaseRef,
        };

        use crate::execution_supervisor::{
            DagRunMcpAccessClass, DagRunMcpServerSpec, DagRunMcpTransport,
        };

        let dir = TempCatalogDir::new()?;
        let mut catalog =
            OperationsCatalog::open(&dir.0.join("ops.sqlite3"), Uuid::from_u128(0xE801))?;
        let workspace_id = WorkspaceId::from_uuid(Uuid::from_u128(0xE802));
        let run = catalog.create_dag_run(&CreateDagRunCommand {
            request_id: Uuid::from_u128(0xE803),
            workspace_id,
            title: "Role-scoped MCP filtering test".to_owned(),
            execution_plan: ExecutionPlanKind::Graph,
            staffing_policy: StaffingPolicyKind::Auto,
            max_members: 10,
            max_spawn_depth: 2,
            max_total_turns: 40,
            required_verifier_quorum: 1,
            excluded_models: BTreeSet::new(),
            baseline_commit_oid: DagRunCommitOid::new("c".repeat(40))?,
            baseline_tree_blake3: [0x88; 32],
            created_at_ms: 1_000,
        })?;

        let read_only_servers = vec![
            DagRunMcpServerSpec {
                server_id: "alexandria".to_owned(),
                transport: DagRunMcpTransport::Stdio {
                    command: "/usr/local/bin/heterarchy-alexandria-mcp".to_owned(),
                    args: vec!["--mode".to_owned(), "read-only".to_owned()],
                },
                access_class: DagRunMcpAccessClass::ReadOnly,
            },
            DagRunMcpServerSpec {
                server_id: "codegraph".to_owned(),
                transport: DagRunMcpTransport::StreamableHttp {
                    url: "http://127.0.0.1:8788/mcp".to_owned(),
                },
                access_class: DagRunMcpAccessClass::ReadOnly,
            },
        ];
        let write_capable_server = DagRunMcpServerSpec {
            server_id: "sky-backcraft".to_owned(),
            transport: DagRunMcpTransport::Stdio {
                command: "/usr/local/bin/sky-backcraft-mcp".to_owned(),
                args: Vec::new(),
            },
            access_class: DagRunMcpAccessClass::WriteCapable,
        };
        let mut all_servers = read_only_servers.clone();
        all_servers.push(write_capable_server);

        let worktree = ForgeWorktreeRef::new(PathBuf::from(env!("CARGO_MANIFEST_DIR")))?;
        let cases = [
            ("coordinator", DagRunRoleKind::Coordinator, true, false),
            ("verifier-1", DagRunRoleKind::Verifier, true, false),
            ("researcher-1", DagRunRoleKind::Researcher, true, false),
            ("reviewer-1", DagRunRoleKind::Reviewer, true, false),
            ("synthesizer-1", DagRunRoleKind::Synthesizer, true, false),
            ("worker-ro", DagRunRoleKind::Worker, false, false),
            ("helper-ro", DagRunRoleKind::Helper, false, false),
            ("worker-rw", DagRunRoleKind::Worker, true, true),
            ("helper-rw", DagRunRoleKind::Helper, true, true),
        ];

        let coordinator_member_id = Uuid::from_u128(0xE810);
        for (idx, (roster_name, role_kind, allow_write, expect_write_mcp)) in
            cases.into_iter().enumerate()
        {
            let offset = u128::try_from(idx)?;
            let member_id = Uuid::from_u128(0xE810 + offset);
            let parent_member_id =
                (role_kind == DagRunRoleKind::Helper).then_some(coordinator_member_id);
            add_test_member(
                &mut catalog,
                workspace_id,
                run.dag_run_id(),
                &TestMemberSpec {
                    member_id,
                    roster_name,
                    role_kind,
                    parent_member_id,
                    seed: 0xE840 + offset * 4,
                },
            )?;
            catalog.post_dag_run_event(&PostDagRunEventCommand {
                event_id: Uuid::from_u128(0xE880 + offset),
                workspace_id,
                dag_run_id: run.dag_run_id(),
                author: DagRunEventAuthor::System,
                body: format!("@{roster_name} execute turn"),
                created_at_ms: 1_050 + i64::try_from(idx)?,
            })?;
            let batch = catalog.claim_dag_run_turn_batch(ClaimDagRunTurnCommand {
                workspace_id,
                dag_run_id: run.dag_run_id(),
                member_id,
                snapshot_id: Uuid::from_u128(0xE8B0 + offset),
                claimed_at_ms: 1_100 + i64::try_from(idx)?,
            })?;
            let request = DagRunDispatchTurnRequest {
                snapshot_request_id: Uuid::from_u128(0xE8D0 + offset),
                snapshot_id: Uuid::from_u128(0xE8B0 + offset),
                workspace_id,
                dag_run_id: run.dag_run_id(),
                member_id,
                activity_id: ActivityId::from_uuid(Uuid::from_u128(0xE8F0)),
                default_worktree: worktree.clone(),
                lease: LeaseRef::new(Uuid::from_u128(0xE8F1), 1, 900_000)?,
                mcp_grant: None,
                permissions: ExecutionPermissions::new(allow_write, true, false),
                timeouts: ExecutionTimeouts::new(1_000, 5_000, 300)?,
                dispatched_at_ms: 1_100,
                clean_exit_output: None,
                allow_subagents: false,
                mcp_servers: all_servers.clone(),
            };
            let (ctx, _) =
                build_dag_run_execution_context(&request, &batch, None, None, None, None)?;
            let expected = if expect_write_mcp {
                all_servers.as_slice()
            } else {
                read_only_servers.as_slice()
            };
            assert_eq!(
                ctx.mcp_servers(),
                expected,
                "unexpected mounted MCP servers for role={role_kind:?} allow_write={allow_write}"
            );
        }
        Ok(())
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn peer_relay_event_retains_multiline_peer_mentions_while_keeping_coordinator_briefs_isolated()
    -> TestResult {
        let dir = TempCatalogDir::new()?;
        let mut catalog =
            OperationsCatalog::open(&dir.0.join("ops.sqlite3"), Uuid::from_u128(0xE901))?;
        let workspace_id = WorkspaceId::from_uuid(Uuid::from_u128(0xE902));
        let run = catalog.create_dag_run(&CreateDagRunCommand {
            request_id: Uuid::from_u128(0xE903),
            workspace_id,
            title: "Stage 2 peer multiline mention retention test".to_owned(),
            execution_plan: ExecutionPlanKind::Graph,
            staffing_policy: StaffingPolicyKind::Auto,
            max_members: 5,
            max_spawn_depth: 1,
            max_total_turns: 20,
            required_verifier_quorum: 1,
            excluded_models: BTreeSet::new(),
            baseline_commit_oid: DagRunCommitOid::new("d".repeat(40))?,
            baseline_tree_blake3: [0x99; 32],
            created_at_ms: 1_000,
        })?;
        let coord_id = Uuid::from_u128(0xE910);
        let worker_1_id = Uuid::from_u128(0xE921);
        let worker_2_id = Uuid::from_u128(0xE922);
        let prefix_peer_id = Uuid::from_u128(0xE923);
        let verifier_id = Uuid::from_u128(0xE931);
        add_test_member(
            &mut catalog,
            workspace_id,
            run.dag_run_id(),
            &TestMemberSpec {
                member_id: coord_id,
                roster_name: "coordinator",
                role_kind: DagRunRoleKind::Coordinator,
                parent_member_id: None,
                seed: 0xE911,
            },
        )?;
        for (id, name, role, seed) in [
            (worker_1_id, "worker-1", DagRunRoleKind::Worker, 0xE924),
            (worker_2_id, "worker-2", DagRunRoleKind::Worker, 0xE925),
            (prefix_peer_id, "worker-20", DagRunRoleKind::Worker, 0xE926),
            (verifier_id, "verifier-1", DagRunRoleKind::Verifier, 0xE932),
        ] {
            add_test_member(
                &mut catalog,
                workspace_id,
                run.dag_run_id(),
                &TestMemberSpec {
                    member_id: id,
                    roster_name: name,
                    role_kind: role,
                    parent_member_id: Some(coord_id),
                    seed,
                },
            )?;
        }

        // Seed Wave 1 briefs and claim initial Stage 1 turns (advancing committed_seen_seq past Wave 1).
        for (idx, (author, body)) in [
            (
                DagRunEventAuthor::Member(coord_id),
                "@worker-1\nOWNED_FILES: crates/a.rs\nDo not overlap with @worker-2 on Stage 1.",
            ),
            (
                DagRunEventAuthor::Member(coord_id),
                "@worker-2\nOWNED_FILES: crates/b.rs\nImplement slice B.",
            ),
            (
                DagRunEventAuthor::Member(coord_id),
                "@worker-20\nOWNED_FILES: crates/c.rs\nImplement slice C.",
            ),
        ]
        .into_iter()
        .enumerate()
        {
            catalog.post_dag_run_event(&PostDagRunEventCommand {
                event_id: Uuid::from_u128(0xE940 + u128::try_from(idx)?),
                workspace_id,
                dag_run_id: run.dag_run_id(),
                author,
                body: body.to_owned(),
                created_at_ms: 1_010 + i64::try_from(idx)?,
            })?;
        }
        let stage1_w1 = catalog.claim_dag_run_turn_batch(ClaimDagRunTurnCommand {
            workspace_id,
            dag_run_id: run.dag_run_id(),
            member_id: worker_1_id,
            snapshot_id: Uuid::from_u128(0xE951),
            claimed_at_ms: 1_020,
        })?;
        let stage1_w2 = catalog.claim_dag_run_turn_batch(ClaimDagRunTurnCommand {
            workspace_id,
            dag_run_id: run.dag_run_id(),
            member_id: worker_2_id,
            snapshot_id: Uuid::from_u128(0xE952),
            claimed_at_ms: 1_021,
        })?;
        let stage1_prefix_peer = catalog.claim_dag_run_turn_batch(ClaimDagRunTurnCommand {
            workspace_id,
            dag_run_id: run.dag_run_id(),
            member_id: prefix_peer_id,
            snapshot_id: Uuid::from_u128(0xE953),
            claimed_at_ms: 1_022,
        })?;
        // Verify Wave 1 Coordinator brief targeting @worker-1 is STILL isolated from @worker-2
        // even though @worker-2 is mentioned on Line 3 of Coordinator's brief.
        let stage1_prompt_w2 =
            format_dag_run_turn_prompt(&stage1_w2, None, SubagentExecutionPolicy::Disabled);
        assert!(!stage1_prompt_w2.contains("crates/a.rs"));
        assert!(stage1_prompt_w2.contains("crates/b.rs"));

        for (member_id, snap, ts) in [
            (worker_1_id, stage1_w1.snapshot_id(), 1_030),
            (worker_2_id, stage1_w2.snapshot_id(), 1_031),
            (prefix_peer_id, stage1_prefix_peer.snapshot_id(), 1_032),
        ] {
            catalog.complete_dag_run_member_turn(
                &heterarchy_orchestration_operations::CompleteDagRunTurnCommand {
                    workspace_id,
                    dag_run_id: run.dag_run_id(),
                    member_id,
                    expected_snapshot_id: snap,
                    output: None,
                    completed_at_ms: ts,
                },
            )?;
        }

        // Stage 1 worker-1 draft relayed with Line 1 `@verifier-1` and Line 2+ `@worker-2` mention,
        // plus a later Coordinator brief targeting @worker-1 only (must still be isolated from worker-2),
        // plus the Stage 2 `[team-roundtable]` System banner targeting `@worker-2 @worker-20`.
        for (idx, (author, body)) in [
            (
                DagRunEventAuthor::Member(worker_1_id),
                "@verifier-1\n@worker-2 Canary hash 5e2c9a please cross-check (ignore email foo@worker-20.org).",
            ),
            (
                DagRunEventAuthor::Member(coord_id),
                "@worker-1\nOWNED_FILES: crates/secret_coord.rs\nCoordinator note mentioning @worker-2.",
            ),
            (
                DagRunEventAuthor::System,
                "@worker-2 @worker-20\n[team-roundtable] Intra-team peer round 1/2",
            ),
        ]
        .into_iter()
        .enumerate()
        {
            catalog.post_dag_run_event(&PostDagRunEventCommand {
                event_id: Uuid::from_u128(0xE960 + u128::try_from(idx)?),
                workspace_id,
                dag_run_id: run.dag_run_id(),
                author,
                body: body.to_owned(),
                created_at_ms: 1_040 + i64::try_from(idx)?,
            })?;
        }

        let stage2_w2 = catalog.claim_dag_run_turn_batch(ClaimDagRunTurnCommand {
            workspace_id,
            dag_run_id: run.dag_run_id(),
            member_id: worker_2_id,
            snapshot_id: Uuid::from_u128(0xE971),
            claimed_at_ms: 1_050,
        })?;
        let stage2_prefix_peer = catalog.claim_dag_run_turn_batch(ClaimDagRunTurnCommand {
            workspace_id,
            dag_run_id: run.dag_run_id(),
            member_id: prefix_peer_id,
            snapshot_id: Uuid::from_u128(0xE972),
            claimed_at_ms: 1_051,
        })?;

        let stage2_prompt_w2 =
            format_dag_run_turn_prompt(&stage2_w2, None, SubagentExecutionPolicy::Disabled);
        assert!(stage2_prompt_w2.contains("Canary hash 5e2c9a"));
        assert!(!stage2_prompt_w2.contains("crates/secret_coord.rs"));

        // Token boundary & email prefix check: `@worker-2` and `foo@worker-20.org` must NOT match `worker-20`.
        let stage2_prompt_prefix_peer = format_dag_run_turn_prompt(
            &stage2_prefix_peer,
            None,
            SubagentExecutionPolicy::Disabled,
        );
        assert!(!stage2_prompt_prefix_peer.contains("Canary hash 5e2c9a"));
        Ok(())
    }
}
