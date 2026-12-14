use std::path::PathBuf;

use heterarchy_orchestration_runtime::execution_supervisor::{
    CliRunExecutionStatus, CliRunRequest, LocalProcessRunner, RunnerApprovalMode, RunnerEnvContext,
    RunnerHttpClient, RunnerProvider,
};
use serde_json::Value;
use tracing::warn;
use uuid::Uuid;

use crate::discussion_harness::DiscussionTurnTimeouts;

use super::blueprint::{
    DagBlueprintHandoffWire, synthesize_fallback_dag_blueprint, validate_dag_blueprint,
};
use super::engine::{DiscussionError, ensure_provider_enabled};
use super::prompt::{
    build_adr_draft_prompt, build_compaction_prompt, build_plan_handoff_prompt,
    build_schedule_handoff_prompt, extract_cited_paths, extract_key_headline,
    inspect_prompt_compaction_metrics_with_compactions_for_preset, truncate_chars,
};
use super::wire::{
    DiscussionAdrDraftResponse, DiscussionCompactionItemWire, DiscussionCompactionSource,
    DiscussionLiveEventWire, DiscussionPlanHandoffResponse, DiscussionRole,
    DiscussionScheduleActionKind, DiscussionScheduleHandoffResponse, DiscussionScheduleTriggerKind,
    DiscussionSessionResponse, DiscussionStatus,
};

pub(super) struct PreparedModeratorPlanHandoff {
    pub(super) session: DiscussionSessionResponse,
    pub(super) runner_client: RunnerHttpClient,
    pub(super) cli_request: CliRunRequest,
    pub(super) cited_paths: Vec<String>,
    pub(super) prompt_chars: usize,
    pub(super) turn_count: usize,
}

pub(super) async fn run_moderator_plan_handoff(
    session: &DiscussionSessionResponse,
    additional_instructions: Option<&str>,
    timeouts: DiscussionTurnTimeouts,
    process_runner: &LocalProcessRunner,
) -> Result<DiscussionPlanHandoffResponse, DiscussionError> {
    ensure_synthesis_ready(session)?;
    let cited_paths = extract_cited_paths(&session.turns, "");
    let prompt = build_plan_handoff_prompt(session, additional_instructions, &cited_paths);
    let reply = execute_moderator_readonly(session, prompt, timeouts, process_runner).await?;
    Ok(build_plan_handoff_response(session, &reply))
}

pub(super) fn prepare_moderator_plan_handoff(
    session: DiscussionSessionResponse,
    additional_instructions: Option<&str>,
    timeouts: DiscussionTurnTimeouts,
    process_runner: &LocalProcessRunner,
) -> Result<PreparedModeratorPlanHandoff, DiscussionError> {
    ensure_synthesis_ready(&session)?;
    let cited_paths = extract_cited_paths(&session.turns, "");
    let prompt = build_plan_handoff_prompt(&session, additional_instructions, &cited_paths);
    let prompt_chars = prompt.chars().count();
    let turn_count = session.turns.len();
    let (runner_client, cli_request) =
        build_moderator_readonly_request(&session, prompt, timeouts, process_runner)?;
    Ok(PreparedModeratorPlanHandoff {
        session,
        runner_client,
        cli_request,
        cited_paths,
        prompt_chars,
        turn_count,
    })
}

pub(super) fn build_plan_handoff_response(
    session: &DiscussionSessionResponse,
    reply: &str,
) -> DiscussionPlanHandoffResponse {
    let merged_cited = extract_cited_paths(&session.turns, reply);
    let (plan_title, plan_prompt, recommended_mode, parsed_cited) =
        parse_plan_handoff_reply(reply, &session.title);
    let final_cited = if parsed_cited.is_empty() {
        merged_cited
    } else {
        parsed_cited
    };
    let dag_blueprint = Some(parse_or_synthesize_dag_blueprint(
        reply,
        session,
        &plan_title,
        &plan_prompt,
        &final_cited,
    ));

    DiscussionPlanHandoffResponse {
        plan_id: None,
        session_id: session.session_id.clone(),
        moderator_model: session.models.moderator.model_id.clone(),
        plan_title,
        plan_prompt,
        recommended_mode,
        cited_paths: final_cited,
        dag_blueprint,
        generated_at_ms: current_millis(),
    }
}

fn extract_blueprint_map(reply: &str) -> Option<serde_json::Map<String, Value>> {
    for keys in [
        &["planPrompt", "planTitle"][..],
        &["plan_prompt", "plan_title"][..],
        &["slices", "recommendedRoster"][..],
    ] {
        let Some(candidate) = extract_json_object_with_keys(reply, keys) else {
            continue;
        };
        let Some(obj) = candidate.as_object() else {
            continue;
        };
        if let Some(raw_blueprint) = obj.get("dagBlueprint").or_else(|| obj.get("dag_blueprint")) {
            return raw_blueprint.as_object().cloned();
        }
        if obj.contains_key("slices") {
            return Some(obj.clone());
        }
    }
    None
}

fn parse_or_synthesize_dag_blueprint(
    reply: &str,
    session: &DiscussionSessionResponse,
    plan_title: &str,
    plan_prompt: &str,
    cited_paths: &[String],
) -> DagBlueprintHandoffWire {
    let fallback =
        synthesize_fallback_dag_blueprint(session, plan_title, plan_prompt, cited_paths, None);
    let Some(mut blueprint_obj) = extract_blueprint_map(reply) else {
        return fallback;
    };
    let missing_roster = match blueprint_obj.get("recommendedRoster") {
        None | Some(Value::Null) => true,
        Some(Value::Array(items)) => items.is_empty(),
        _ => false,
    };
    if missing_roster
        && !blueprint_obj.contains_key("recommended_roster")
        && let Ok(roster_val) = serde_json::to_value(&fallback.recommended_roster)
    {
        blueprint_obj.insert("recommendedRoster".to_owned(), roster_val);
    }
    let Ok(parsed) =
        serde_json::from_value::<DagBlueprintHandoffWire>(Value::Object(blueprint_obj))
    else {
        return fallback;
    };
    if validate_dag_blueprint(&parsed).is_ok() {
        parsed
    } else {
        fallback
    }
}

pub(super) fn non_empty_trimmed(raw: Option<&str>) -> Option<String> {
    raw.map(str::trim)
        .filter(|text| !text.is_empty())
        .map(str::to_owned)
}

pub(super) async fn run_moderator_adr_draft(
    session: &DiscussionSessionResponse,
    project_slug: Option<&str>,
    timeouts: DiscussionTurnTimeouts,
    process_runner: &LocalProcessRunner,
) -> Result<DiscussionAdrDraftResponse, DiscussionError> {
    ensure_synthesis_ready(session)?;
    let cited_paths = extract_cited_paths(&session.turns, "");
    let prompt = build_adr_draft_prompt(session, project_slug, &cited_paths);
    let reply = execute_moderator_readonly(session, prompt, timeouts, process_runner).await?;

    let (title, suggested_path, tags, markdown_body) =
        parse_adr_draft_reply(&reply, session, project_slug);

    Ok(DiscussionAdrDraftResponse {
        session_id: session.session_id.clone(),
        moderator_model: session.models.moderator.model_id.clone(),
        title,
        suggested_path,
        tags,
        markdown_body,
        approval_token: format!("adr-tok-{}", Uuid::now_v7()),
        generated_at_ms: current_millis(),
    })
}

pub(super) async fn run_moderator_schedule_handoff(
    session: &DiscussionSessionResponse,
    additional_instructions: Option<&str>,
    timeouts: DiscussionTurnTimeouts,
    process_runner: &LocalProcessRunner,
) -> Result<DiscussionScheduleHandoffResponse, DiscussionError> {
    ensure_synthesis_ready(session)?;
    let cited_paths = extract_cited_paths(&session.turns, "");
    let prompt = build_schedule_handoff_prompt(session, additional_instructions, &cited_paths);
    let reply = execute_moderator_readonly(session, prompt, timeouts, process_runner).await?;
    let parsed = parse_schedule_handoff_reply(&reply, session);

    Ok(DiscussionScheduleHandoffResponse {
        session_id: session.session_id.clone(),
        moderator_model: session.models.moderator.model_id.clone(),
        schedule_title: parsed.schedule_title,
        recommended_action_kind: parsed.recommended_action_kind,
        trigger_kind: parsed.trigger_kind,
        cron_expression: parsed.cron_expression,
        offset_minutes: parsed.offset_minutes,
        agenda_prompt: parsed.agenda_prompt,
        discussion_max_rounds: parsed.discussion_max_rounds,
        dag_write_access: parsed.dag_write_access,
        inject_prior_summary: parsed.inject_prior_summary,
        requires_ceo_approval: parsed.requires_ceo_approval,
        escalation_reason: parsed.escalation_reason,
        generated_at_ms: current_millis(),
    })
}

pub(super) async fn run_moderator_compaction(
    session: &DiscussionSessionResponse,
    focus_note: Option<&str>,
    timeouts: DiscussionTurnTimeouts,
    process_runner: &LocalProcessRunner,
) -> Result<DiscussionCompactionItemWire, DiscussionError> {
    ensure_compaction_ready(session)?;
    let Some(last_turn) = session.turns.last() else {
        return Err(DiscussionError::InvalidState);
    };
    let prompt = build_compaction_prompt(session, focus_note);
    let reply = execute_moderator_readonly(session, prompt, timeouts, process_runner).await?;
    let round_index = last_turn.round_index.max(1);
    let up_to_turn_seq = last_turn.turn_seq.max(1);
    let (headline, summary_markdown) = parse_compaction_reply(&reply, round_index);
    let metrics = inspect_prompt_compaction_metrics_with_compactions_for_preset(
        &session.goal,
        &session.turns,
        &session.compactions,
        session.context_preset,
    );
    Ok(DiscussionCompactionItemWire {
        compaction_id: format!("compact-mod-r{round_index}-t{up_to_turn_seq}"),
        round_index,
        up_to_turn_seq,
        source: DiscussionCompactionSource::Moderator,
        headline,
        summary_markdown,
        prompt_chars: metrics.prompt_chars,
        prompt_bytes: metrics.prompt_bytes,
        budget_chars: metrics.budget_chars,
        budget_bytes: metrics.budget_bytes,
        anchored_turn_seqs: metrics.anchored_turn_seqs,
        omitted_turn_seqs: metrics.omitted_turn_seqs,
        created_at_ms: current_millis().max(0),
    })
}

fn ensure_compaction_ready(session: &DiscussionSessionResponse) -> Result<(), DiscussionError> {
    if session.status == DiscussionStatus::Running || session.turns.is_empty() {
        return Err(DiscussionError::InvalidState);
    }
    Ok(())
}

pub(super) fn ensure_synthesis_ready(
    session: &DiscussionSessionResponse,
) -> Result<(), DiscussionError> {
    if matches!(
        session.status,
        DiscussionStatus::Running | DiscussionStatus::Unavailable
    ) {
        return Err(DiscussionError::InvalidState);
    }
    let has_ai_turn = session
        .turns
        .iter()
        .any(|turn| turn.role != DiscussionRole::Human);
    if !has_ai_turn {
        return Err(DiscussionError::InvalidState);
    }
    Ok(())
}

fn build_moderator_readonly_request(
    session: &DiscussionSessionResponse,
    prompt: String,
    timeouts: DiscussionTurnTimeouts,
    process_runner: &LocalProcessRunner,
) -> Result<(RunnerHttpClient, CliRunRequest), DiscussionError> {
    let runner_addr = process_runner
        .runner_addr()
        .ok_or(DiscussionError::RunnerUnconfigured)?;
    let seat = &session.models.moderator;
    ensure_provider_enabled(process_runner, seat.provider)?;
    let turn_timeout = timeouts.turn_timeout_for(&seat.effect, true);
    let runner_client = RunnerHttpClient::new(runner_addr)
        .and_then(|c| c.with_run_timeout(turn_timeout))
        .map_err(|err| {
            warn!(%err, "failed to configure runner client for moderator synthesis");
            DiscussionError::Unavailable
        })?;

    let binary_override = resolve_binary_override(process_runner, seat.provider);
    let run_id = format!("disc-synth-{}", Uuid::now_v7());
    let timeout_ms = u64::try_from(turn_timeout.as_millis()).unwrap_or(1_800_000);
    let req = CliRunRequest {
        run_id,
        provider: seat.provider,
        binary_override,
        model_id: seat.model_id.clone(),
        effect: seat.effect.clone(),
        workspace_path: session.workspace_path.clone(),
        approval_mode: RunnerApprovalMode::ReadOnly,
        enable_web_search: false,
        prompt,
        image_paths: session.image_paths.clone(),
        timeout_ms: Some(timeout_ms),
        env_context: RunnerEnvContext::default(),
    };
    Ok((runner_client, req))
}

async fn execute_moderator_readonly(
    session: &DiscussionSessionResponse,
    prompt: String,
    timeouts: DiscussionTurnTimeouts,
    process_runner: &LocalProcessRunner,
) -> Result<String, DiscussionError> {
    let (runner_client, req) =
        build_moderator_readonly_request(session, prompt, timeouts, process_runner)?;

    let resp = runner_client.execute_run(&req).await.map_err(|err| {
        warn!(%err, session_id = %session.session_id, "moderator synthesis runner call failed");
        DiscussionError::Unavailable
    })?;
    if resp.execution_status != CliRunExecutionStatus::Completed {
        warn!(
            session_id = %session.session_id,
            diagnostic = ?resp.diagnostic,
            error_code = ?resp.error_code,
            "moderator synthesis run did not complete"
        );
        return Err(DiscussionError::Unavailable);
    }
    non_empty_trimmed(resp.reply.as_deref()).ok_or(DiscussionError::Unavailable)
}

fn resolve_binary_override(
    process_runner: &LocalProcessRunner,
    provider: RunnerProvider,
) -> Option<String> {
    let resolver = process_runner.current_resolver().ok()?;
    let path: &std::path::Path = match provider {
        RunnerProvider::Codex => resolver.codex_binary(),
        RunnerProvider::Agy => resolver.agy_binary(),
        RunnerProvider::Claude => resolver.claude_binary(),
    };
    if path.is_absolute() {
        PathBuf::from(path).to_str().map(str::to_owned)
    } else {
        None
    }
}

pub(super) struct UnwrappedPlanFields {
    pub(super) plan_title: Option<String>,
    pub(super) plan_prompt: Option<String>,
    pub(super) recommended_mode: Option<String>,
    pub(super) cited_paths: Vec<String>,
}

pub(super) fn sanitize_live_text_preview(raw: Option<&str>) -> Option<String> {
    let text = raw?;
    let cleaned = strip_cli_directives(text);
    if cleaned.is_empty() {
        None
    } else {
        Some(cleaned)
    }
}

pub fn sanitize_live_event_preview(event: &mut DiscussionLiveEventWire) {
    event.text_preview = sanitize_live_text_preview(event.text_preview.as_deref());
}

pub(super) fn sanitize_markdown_text(raw: &str) -> String {
    strip_cli_directives(&normalize_escaped_newlines(raw))
}

pub(super) fn unwrap_persisted_plan_fields(raw: &str) -> Option<UnwrappedPlanFields> {
    let obj = extract_json_object_with_keys(raw, &["planPrompt", "planTitle"])
        .or_else(|| extract_json_object_with_keys(raw, &["plan_prompt", "plan_title"]))?;
    unwrap_plan_fields_from_object(raw, &obj, 0)
}

fn unwrap_plan_fields_from_object(
    raw: &str,
    obj: &Value,
    depth: usize,
) -> Option<UnwrappedPlanFields> {
    if !should_unwrap_plan_envelope(raw, obj) {
        return None;
    }
    let plan_title = extract_plan_title_from_obj(obj);
    let recommended_mode = json_non_empty_str(obj, "recommendedMode")
        .or_else(|| json_non_empty_str(obj, "recommended_mode"))
        .map(|mode| normalize_recommended_mode(&mode));
    let cited_paths = extract_cited_paths_from_obj(obj);
    let raw_prompt =
        json_non_empty_str(obj, "planPrompt").or_else(|| json_non_empty_str(obj, "plan_prompt"));

    let Some(prompt_text) = raw_prompt else {
        if plan_title.is_none() && recommended_mode.is_none() && cited_paths.is_empty() {
            return None;
        }
        return Some(UnwrappedPlanFields {
            plan_title,
            plan_prompt: None,
            recommended_mode,
            cited_paths,
        });
    };

    let clean_prompt = sanitize_markdown_text(&prompt_text);
    if depth < MAX_JSON_UNWRAP_DEPTH
        && let Some(inner_obj) =
            extract_json_object_with_keys(&clean_prompt, &["planPrompt", "planTitle"]).or_else(
                || extract_json_object_with_keys(&clean_prompt, &["plan_prompt", "plan_title"]),
            )
        && let Some(inner) = unwrap_plan_fields_from_object(&clean_prompt, &inner_obj, depth + 1)
    {
        return Some(UnwrappedPlanFields {
            plan_title: inner.plan_title.or(plan_title),
            plan_prompt: inner.plan_prompt.or(Some(clean_prompt)),
            recommended_mode: inner.recommended_mode.or(recommended_mode),
            cited_paths: if inner.cited_paths.is_empty() {
                cited_paths
            } else {
                inner.cited_paths
            },
        });
    }

    Some(UnwrappedPlanFields {
        plan_title,
        plan_prompt: Some(clean_prompt),
        recommended_mode,
        cited_paths,
    })
}

fn extract_plan_title_from_obj(obj: &Value) -> Option<String> {
    json_non_empty_str(obj, "planTitle")
        .or_else(|| json_non_empty_str(obj, "plan_title"))
        .or_else(|| json_non_empty_str(obj, "title"))
        .map(|title| strip_cli_directives(&title))
        .filter(|title| !title.is_empty())
}

fn extract_cited_paths_from_obj(obj: &Value) -> Vec<String> {
    let camel = json_string_array(obj, "citedPaths");
    if camel.is_empty() {
        json_string_array(obj, "cited_paths")
    } else {
        camel
    }
}

fn should_unwrap_plan_envelope(raw: &str, obj: &Value) -> bool {
    let trimmed = raw.trim();
    let has_prompt = json_non_empty_str(obj, "planPrompt")
        .or_else(|| json_non_empty_str(obj, "plan_prompt"))
        .is_some();
    if trimmed.starts_with('{') || trimmed.starts_with('"') || trimmed.starts_with("```") {
        return has_prompt || extract_plan_title_from_obj(obj).is_some();
    }
    if !has_prompt {
        return false;
    }
    if contains_cli_directive(trimmed) {
        return true;
    }
    let prefix_before_brace = trimmed.find('{').map_or("", |idx| &trimmed[..idx]);
    let has_markdown_heading_prefix = prefix_before_brace.lines().any(|line| {
        let t = line.trim_start();
        t.starts_with("# ") || t.starts_with("## ")
    });
    if !has_markdown_heading_prefix {
        return true;
    }
    let prompt_len = json_non_empty_str(obj, "planPrompt")
        .or_else(|| json_non_empty_str(obj, "plan_prompt"))
        .map_or(0, |s| s.len());
    prompt_len.saturating_mul(2) >= trimmed.len()
}

fn parse_plan_handoff_reply(
    reply: &str,
    session_title: &str,
) -> (String, String, String, Vec<String>) {
    if let Some(obj) = extract_json_object_with_keys(reply, &["planPrompt", "planTitle"])
        .or_else(|| extract_json_object_with_keys(reply, &["plan_prompt", "plan_title"]))
    {
        let mut title = extract_plan_title_from_obj(&obj)
            .unwrap_or_else(|| format!("{session_title} 구현 계획"));
        let mut mode = json_non_empty_str(&obj, "recommendedMode")
            .or_else(|| json_non_empty_str(&obj, "recommended_mode"))
            .map_or_else(
                || infer_recommended_mode(reply),
                |raw| normalize_recommended_mode(&raw),
            );
        let mut cited = extract_cited_paths_from_obj(&obj);
        if let Some(prompt) = json_non_empty_str(&obj, "planPrompt")
            .or_else(|| json_non_empty_str(&obj, "plan_prompt"))
        {
            let mut clean_prompt = sanitize_markdown_text(&prompt);
            if let Some(inner_obj) =
                extract_json_object_with_keys(&clean_prompt, &["planPrompt", "planTitle"]).or_else(
                    || extract_json_object_with_keys(&clean_prompt, &["plan_prompt", "plan_title"]),
                )
                && let Some(inner) = unwrap_plan_fields_from_object(&clean_prompt, &inner_obj, 1)
            {
                if let Some(inner_title) = inner.plan_title {
                    title = inner_title;
                }
                if let Some(inner_mode) = inner.recommended_mode {
                    mode = inner_mode;
                }
                if !inner.cited_paths.is_empty() {
                    cited = inner.cited_paths;
                }
                if let Some(inner_prompt) = inner.plan_prompt {
                    clean_prompt = inner_prompt;
                }
            }
            return (title, clean_prompt, mode, cited);
        }
    }

    let cleaned = sanitize_markdown_text(reply);
    let title =
        extract_first_heading(&cleaned).unwrap_or_else(|| format!("{session_title} 구현 계획"));
    let mode = infer_recommended_mode(&cleaned);
    (title, cleaned, mode, Vec::new())
}

fn parse_adr_draft_reply(
    reply: &str,
    session: &DiscussionSessionResponse,
    project_slug: Option<&str>,
) -> (String, String, Vec<String>, String) {
    let default_title = format!("ADR: {}", session.title);
    let default_path = build_default_adr_path(
        project_slug.or(session.workspace_name.as_deref()),
        &session.session_id,
    );
    let mut default_tags = vec!["adr".to_owned(), "discussion".to_owned()];
    if let Some(slug) = project_slug
        .map(sanitize_slug_fragment)
        .filter(|s| !s.is_empty())
    {
        default_tags.push(slug);
    }

    if let Some(obj) = extract_json_object_with_keys(reply, &["markdownBody", "suggestedPath"])
        .or_else(|| extract_json_object_with_keys(reply, &["markdown_body", "suggested_path"]))
    {
        let mut title = json_non_empty_str(&obj, "title")
            .map(|t| strip_cli_directives(&t))
            .filter(|t| !t.is_empty())
            .unwrap_or_else(|| default_title.clone());
        let mut suggested_path = json_non_empty_str(&obj, "suggestedPath")
            .or_else(|| json_non_empty_str(&obj, "suggested_path"))
            .and_then(|raw| sanitize_suggested_adr_path(&raw))
            .unwrap_or_else(|| default_path.clone());
        let parsed_tags = json_string_array(&obj, "tags");
        let mut tags = if parsed_tags.is_empty() {
            default_tags.clone()
        } else {
            parsed_tags
        };
        if let Some(body) = json_non_empty_str(&obj, "markdownBody")
            .or_else(|| json_non_empty_str(&obj, "markdown_body"))
        {
            let mut clean_body = sanitize_markdown_text(&body);
            if let Some(inner) =
                extract_json_object_with_keys(&clean_body, &["markdownBody", "suggestedPath"])
                && let Some(inner_body) = json_non_empty_str(&inner, "markdownBody")
            {
                if let Some(inner_title) = json_non_empty_str(&inner, "title")
                    .map(|t| strip_cli_directives(&t))
                    .filter(|t| !t.is_empty())
                {
                    title = inner_title;
                }
                if let Some(inner_path) = json_non_empty_str(&inner, "suggestedPath")
                    .and_then(|raw| sanitize_suggested_adr_path(&raw))
                {
                    suggested_path = inner_path;
                }
                let inner_tags = json_string_array(&inner, "tags");
                if !inner_tags.is_empty() {
                    tags = inner_tags;
                }
                clean_body = sanitize_markdown_text(&inner_body);
            }
            return (title, suggested_path, tags, clean_body);
        }
    }

    let cleaned = sanitize_markdown_text(reply);
    let title = extract_first_heading(&cleaned).unwrap_or(default_title);
    let markdown_body = if cleaned.contains("# 1.") && cleaned.contains("# 2.") {
        cleaned
    } else {
        format!(
            "# 1. 배경 및 문제 정의\n{}\n\n# 2. 합의된 아키텍처 결정\n{}\n\n# 3. 대안 비교 및 잔여 트레이드오프\n토론 본문 참조\n\n# 4. 검증 근거 및 인용 출처\n세션 ID: {}",
            session.goal, cleaned, session.session_id
        )
    };
    (title, default_path, default_tags, markdown_body)
}

const DEFAULT_SCHEDULE_CRON: &str = "0 9 * * 1";
const MIN_SCHEDULE_OFFSET_MINUTES: u32 = 5;
const MAX_SCHEDULE_OFFSET_MINUTES: u32 = 43_200;
const DEFAULT_SCHEDULE_OFFSET_MINUTES: u32 = 1_440;
const MIN_SCHEDULE_DISCUSSION_ROUNDS: u32 = 2;
const MAX_SCHEDULE_DISCUSSION_ROUNDS: u32 = 6;
const DEFAULT_SCHEDULE_DISCUSSION_ROUNDS: u32 = 3;
const MAX_SCHEDULE_TITLE_CHARS: usize = 160;
const MAX_SCHEDULE_AGENDA_CHARS: usize = 4_000;
const MAX_SCHEDULE_ESCALATION_CHARS: usize = 500;
const DEFAULT_CEO_ESCALATION_REASON: &str = "중재자가 전략·리스크·권한 변경 등 중요 의사결정 사안으로 판단하여 CEO 사전 결재를 요청했습니다.";
const CRON_FIELD_BOUNDS: [(u8, u8); 5] = [(0, 59), (0, 23), (1, 31), (1, 12), (0, 7)];
const SCHEDULE_HANDOFF_PREFERRED_KEYS: &[&str] = &[
    "agendaPrompt",
    "scheduleTitle",
    "recommendedActionKind",
    "triggerKind",
    "cronExpression",
    "offsetMinutes",
    "requiresCeoApproval",
    "agenda_prompt",
    "schedule_title",
    "recommended_action_kind",
    "trigger_kind",
    "cron_expression",
    "offset_minutes",
    "requires_ceo_approval",
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct ParsedScheduleHandoff {
    pub(super) schedule_title: String,
    pub(super) recommended_action_kind: DiscussionScheduleActionKind,
    pub(super) trigger_kind: DiscussionScheduleTriggerKind,
    pub(super) cron_expression: Option<String>,
    pub(super) offset_minutes: Option<u32>,
    pub(super) agenda_prompt: String,
    pub(super) discussion_max_rounds: u32,
    pub(super) dag_write_access: bool,
    pub(super) inject_prior_summary: bool,
    pub(super) requires_ceo_approval: bool,
    pub(super) escalation_reason: Option<String>,
}

pub(super) fn parse_schedule_handoff_reply(
    reply: &str,
    session: &DiscussionSessionResponse,
) -> ParsedScheduleHandoff {
    if let Some(obj) = extract_json_object_with_keys(reply, SCHEDULE_HANDOFF_PREFERRED_KEYS) {
        let schedule_title =
            json_first_non_empty_str(&obj, &["scheduleTitle", "schedule_title", "title"])
                .map(|raw| strip_cli_directives(&raw))
                .map(|cleaned| clamp_trimmed_chars(&cleaned, MAX_SCHEDULE_TITLE_CHARS))
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| default_schedule_title(session));

        let recommended_action_kind = parse_schedule_action_kind(&obj);
        let (trigger_kind, cron_expression, offset_minutes) =
            parse_schedule_trigger_and_timing(&obj);

        let agenda_prompt =
            json_first_non_empty_str(&obj, &["agendaPrompt", "agenda_prompt", "prompt"])
                .map(|raw| sanitize_markdown_text(&raw))
                .map(|cleaned| clamp_trimmed_chars(&cleaned, MAX_SCHEDULE_AGENDA_CHARS))
                .filter(|s| !s.is_empty())
                .unwrap_or_else(|| default_schedule_agenda(session, ""));

        let discussion_max_rounds = json_clamped_u32(
            &obj,
            &["discussionMaxRounds", "discussion_max_rounds"],
            MIN_SCHEDULE_DISCUSSION_ROUNDS,
            MAX_SCHEDULE_DISCUSSION_ROUNDS,
            DEFAULT_SCHEDULE_DISCUSSION_ROUNDS,
        );
        let dag_write_access = json_bool_or(&obj, &["dagWriteAccess", "dag_write_access"], false);
        let inject_prior_summary =
            json_bool_or(&obj, &["injectPriorSummary", "inject_prior_summary"], true);
        let (requires_ceo_approval, escalation_reason) = parse_schedule_escalation(&obj);

        return ParsedScheduleHandoff {
            schedule_title,
            recommended_action_kind,
            trigger_kind,
            cron_expression,
            offset_minutes,
            agenda_prompt,
            discussion_max_rounds,
            dag_write_access,
            inject_prior_summary,
            requires_ceo_approval,
            escalation_reason,
        };
    }

    let cleaned = sanitize_markdown_text(reply);
    let schedule_title = extract_first_heading(&cleaned)
        .map(|heading| clamp_trimmed_chars(&heading, MAX_SCHEDULE_TITLE_CHARS))
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| default_schedule_title(session));
    let agenda_prompt = default_schedule_agenda(session, &cleaned);

    ParsedScheduleHandoff {
        schedule_title,
        recommended_action_kind: DiscussionScheduleActionKind::Discussion,
        trigger_kind: DiscussionScheduleTriggerKind::Cron,
        cron_expression: Some(DEFAULT_SCHEDULE_CRON.to_owned()),
        offset_minutes: None,
        agenda_prompt,
        discussion_max_rounds: DEFAULT_SCHEDULE_DISCUSSION_ROUNDS,
        dag_write_access: false,
        inject_prior_summary: true,
        requires_ceo_approval: false,
        escalation_reason: None,
    }
}

fn parse_schedule_action_kind(obj: &Value) -> DiscussionScheduleActionKind {
    let Some(raw) = json_first_non_empty_str(
        obj,
        &[
            "recommendedActionKind",
            "recommended_action_kind",
            "actionKind",
            "action_kind",
        ],
    ) else {
        return DiscussionScheduleActionKind::Discussion;
    };
    if raw.eq_ignore_ascii_case("chat") {
        DiscussionScheduleActionKind::Chat
    } else if raw.eq_ignore_ascii_case("dag") {
        DiscussionScheduleActionKind::Dag
    } else {
        DiscussionScheduleActionKind::Discussion
    }
}

fn parse_schedule_trigger_and_timing(
    obj: &Value,
) -> (DiscussionScheduleTriggerKind, Option<String>, Option<u32>) {
    let raw_trigger = json_first_non_empty_str(obj, &["triggerKind", "trigger_kind"]);
    let raw_cron = json_first_non_empty_str(obj, &["cronExpression", "cron_expression"]);
    let has_offset = ["offsetMinutes", "offset_minutes"]
        .iter()
        .any(|key| obj.get(*key).is_some_and(|v| !v.is_null()));

    let trigger_kind = match raw_trigger.as_deref() {
        Some(t) if t.eq_ignore_ascii_case("once") => DiscussionScheduleTriggerKind::Once,
        Some(t) if t.eq_ignore_ascii_case("cron") => DiscussionScheduleTriggerKind::Cron,
        _ if raw_cron.is_some() => DiscussionScheduleTriggerKind::Cron,
        _ if has_offset => DiscussionScheduleTriggerKind::Once,
        _ => DiscussionScheduleTriggerKind::Cron,
    };

    match trigger_kind {
        DiscussionScheduleTriggerKind::Cron => {
            let cron = raw_cron
                .as_deref()
                .and_then(validate_and_normalize_five_field_cron)
                .unwrap_or_else(|| {
                    if let Some(invalid) = raw_cron.as_deref() {
                        warn!(
                            raw_cron = invalid,
                            fallback = DEFAULT_SCHEDULE_CRON,
                            "moderator emitted invalid 5-field cron; falling back deterministically"
                        );
                    }
                    DEFAULT_SCHEDULE_CRON.to_owned()
                });
            (DiscussionScheduleTriggerKind::Cron, Some(cron), None)
        }
        DiscussionScheduleTriggerKind::Once => {
            let offset = json_clamped_u32(
                obj,
                &["offsetMinutes", "offset_minutes"],
                MIN_SCHEDULE_OFFSET_MINUTES,
                MAX_SCHEDULE_OFFSET_MINUTES,
                DEFAULT_SCHEDULE_OFFSET_MINUTES,
            );
            (DiscussionScheduleTriggerKind::Once, None, Some(offset))
        }
    }
}

fn parse_schedule_escalation(obj: &Value) -> (bool, Option<String>) {
    let requires_ceo_approval = json_bool_or(
        obj,
        &["requiresCeoApproval", "requires_ceo_approval"],
        false,
    );
    if !requires_ceo_approval {
        return (false, None);
    }
    let reason = json_first_non_empty_str(obj, &["escalationReason", "escalation_reason"])
        .map(|raw| strip_cli_directives(&raw))
        .map(|cleaned| clamp_trimmed_chars(&cleaned, MAX_SCHEDULE_ESCALATION_CHARS))
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| DEFAULT_CEO_ESCALATION_REASON.to_owned());
    (true, Some(reason))
}

fn default_schedule_title(session: &DiscussionSessionResponse) -> String {
    let base = session.title.trim();
    let candidate = if base.is_empty() {
        "토론 후속 정기 점검".to_owned()
    } else {
        format!("{base} 후속 정기 점검")
    };
    clamp_trimmed_chars(&candidate, MAX_SCHEDULE_TITLE_CHARS)
}

fn default_schedule_agenda(session: &DiscussionSessionResponse, cleaned_reply: &str) -> String {
    let from_reply = clamp_trimmed_chars(cleaned_reply, MAX_SCHEDULE_AGENDA_CHARS);
    if !from_reply.is_empty() {
        return from_reply;
    }
    let fallback = format!(
        "직전 토론({}) 합의 사항의 이행 여부를 점검하고 후속 우선순위를 결정한다.\n목표: {}",
        session.title.trim(),
        session.goal.trim()
    );
    let clamped = clamp_trimmed_chars(&fallback, MAX_SCHEDULE_AGENDA_CHARS);
    if clamped.is_empty() {
        "직전 토론 합의 사항 이행 여부를 점검하고 후속 우선순위를 결정한다.".to_owned()
    } else {
        clamped
    }
}

pub(super) fn validate_and_normalize_five_field_cron(raw: &str) -> Option<String> {
    let fields: Vec<&str> = raw.split_ascii_whitespace().collect();
    if fields.len() != 5 {
        return None;
    }
    for (field, (min, max)) in fields.iter().copied().zip(CRON_FIELD_BOUNDS) {
        if !is_valid_cron_field(field, min, max) {
            return None;
        }
    }
    Some(fields.join(" "))
}

fn is_valid_cron_field(field: &str, min: u8, max: u8) -> bool {
    if field.is_empty()
        || !field
            .bytes()
            .all(|b| matches!(b, b'0'..=b'9' | b'*' | b'/' | b',' | b'-'))
    {
        return false;
    }
    field
        .split(',')
        .all(|segment| is_valid_cron_segment(segment, min, max))
}

fn is_valid_cron_segment(segment: &str, min: u8, max: u8) -> bool {
    if segment.is_empty() {
        return false;
    }
    let base = if let Some((lhs, rhs)) = segment.split_once('/') {
        if parse_cron_uint(rhs, 1, max).is_none() {
            return false;
        }
        lhs
    } else {
        segment
    };
    if base == "*" {
        return true;
    }
    if let Some((start_str, end_str)) = base.split_once('-') {
        let Some(start) = parse_cron_uint(start_str, min, max) else {
            return false;
        };
        let Some(end) = parse_cron_uint(end_str, min, max) else {
            return false;
        };
        return start <= end;
    }
    parse_cron_uint(base, min, max).is_some()
}

fn parse_cron_uint(raw: &str, min: u8, max: u8) -> Option<u8> {
    if raw.is_empty() || !raw.bytes().all(|b| b.is_ascii_digit()) {
        return None;
    }
    let val = raw.parse::<u8>().ok()?;
    (val >= min && val <= max).then_some(val)
}

fn clamp_trimmed_chars(text: &str, max_chars: usize) -> String {
    let trimmed = text.trim();
    if max_chars == 0 || trimmed.is_empty() {
        return String::new();
    }
    if trimmed.chars().count() <= max_chars {
        return trimmed.to_owned();
    }
    if max_chars > 3 {
        let prefix: String = trimmed.chars().take(max_chars - 3).collect();
        format!("{}...", prefix.trim_end())
    } else {
        trimmed.chars().take(max_chars).collect()
    }
}

fn json_first_non_empty_str(obj: &Value, keys: &[&str]) -> Option<String> {
    keys.iter().find_map(|key| json_non_empty_str(obj, key))
}

fn json_clamped_u32(obj: &Value, keys: &[&str], min: u32, max: u32, default: u32) -> u32 {
    for key in keys {
        let Some(val) = obj.get(*key) else {
            continue;
        };
        if val.is_null() {
            continue;
        }
        let parsed_i64 = val
            .as_i64()
            .or_else(|| val.as_u64().map(|u| i64::try_from(u).unwrap_or(i64::MAX)))
            .or_else(|| val.as_str().and_then(|s| s.trim().parse::<i64>().ok()));
        if let Some(num) = parsed_i64 {
            let clamped = num.clamp(i64::from(min), i64::from(max));
            return u32::try_from(clamped).unwrap_or(default);
        }
    }
    default
}

fn json_bool_or(obj: &Value, keys: &[&str], default: bool) -> bool {
    for key in keys {
        let Some(val) = obj.get(*key) else {
            continue;
        };
        if let Some(flag) = val.as_bool() {
            return flag;
        }
        if let Some(raw) = val.as_str() {
            if raw.trim().eq_ignore_ascii_case("true") {
                return true;
            }
            if raw.trim().eq_ignore_ascii_case("false") {
                return false;
            }
        }
    }
    default
}

pub(super) fn parse_compaction_reply(reply: &str, round_index: u32) -> (String, String) {
    if let Some(obj) = extract_json_object_with_keys(reply, &["summaryMarkdown", "headline"])
        .or_else(|| extract_json_object_with_keys(reply, &["summary_markdown", "headline"]))
        && let Some(body) = json_non_empty_str(&obj, "summaryMarkdown")
            .or_else(|| json_non_empty_str(&obj, "summary_markdown"))
    {
        let clean_body = sanitize_markdown_text(&body);
        let headline = json_non_empty_str(&obj, "headline")
            .map(|h| strip_cli_directives(&h))
            .filter(|h| !h.is_empty())
            .map(|h| truncate_chars(&h, 120))
            .or_else(|| extract_compaction_headline(&clean_body))
            .unwrap_or_else(|| format!("Round {round_index} 중재자 정밀 압축"));
        return (headline, clean_body);
    }

    let trimmed = sanitize_markdown_text(reply);
    let summary_markdown = if trimmed.contains("## ") {
        trimmed
    } else {
        format!(
            "## 합의된 핵심 결정\n{trimmed}\n\n## 핵심 쟁점 및 기각된 대안\n토론 본문 참조\n\n## 남은 검증 전제\n추가 검증 필요 사항 확인"
        )
    };
    let headline = extract_compaction_headline(&summary_markdown)
        .unwrap_or_else(|| format!("Round {round_index} 중재자 정밀 압축"));
    (headline, summary_markdown)
}

fn extract_compaction_headline(markdown: &str) -> Option<String> {
    if let Some(top) = extract_first_heading(markdown) {
        return Some(truncate_chars(&top, 120));
    }
    for raw_line in markdown.lines() {
        let trimmed = raw_line.trim();
        let stripped = trimmed.trim_start_matches(['#', '>', '-', '*', ' ']).trim();
        if stripped.is_empty()
            || matches!(
                stripped,
                "합의된 핵심 결정" | "핵심 쟁점 및 기각된 대안" | "남은 검증 전제"
            )
        {
            continue;
        }
        return extract_key_headline(raw_line, 120);
    }
    None
}

const MAX_JSON_UNWRAP_DEPTH: usize = 3;

fn extract_json_object_with_keys(raw: &str, preferred_keys: &[&str]) -> Option<Value> {
    extract_json_object_bounded(raw, preferred_keys, 0)
}

fn extract_json_object_bounded(raw: &str, preferred_keys: &[&str], depth: usize) -> Option<Value> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return None;
    }

    let mut candidates: Vec<Value> = Vec::new();
    collect_strict_json_candidates(trimmed, preferred_keys, depth, &mut candidates);
    if let Some(best) = pick_best_matching_candidate(&candidates, preferred_keys) {
        return Some(best);
    }

    if depth < MAX_JSON_UNWRAP_DEPTH {
        collect_normalized_json_candidates(trimmed, preferred_keys, depth, &mut candidates);
        if let Some(best) = pick_best_matching_candidate(&candidates, preferred_keys) {
            return Some(best);
        }
    }

    candidates.pop()
}

fn collect_strict_json_candidates(
    trimmed: &str,
    preferred_keys: &[&str],
    depth: usize,
    candidates: &mut Vec<Value>,
) {
    match serde_json::from_str::<Value>(trimmed) {
        Ok(val @ Value::Object(_)) => {
            candidates.push(val);
            return;
        }
        Ok(Value::String(inner)) if depth < MAX_JSON_UNWRAP_DEPTH => {
            if let Some(unwrapped) = extract_json_object_bounded(&inner, preferred_keys, depth + 1)
            {
                candidates.push(unwrapped);
                return;
            }
        }
        _ => {}
    }

    for fenced in extract_all_code_fences(trimmed) {
        match serde_json::from_str::<Value>(fenced) {
            Ok(val @ Value::Object(_)) => candidates.push(val),
            Ok(Value::String(inner)) if depth < MAX_JSON_UNWRAP_DEPTH => {
                if let Some(unwrapped) =
                    extract_json_object_bounded(&inner, preferred_keys, depth + 1)
                {
                    candidates.push(unwrapped);
                }
            }
            _ => scan_brace_json_candidates(fenced, candidates),
        }
    }

    scan_brace_json_candidates(trimmed, candidates);
}

fn collect_normalized_json_candidates(
    trimmed: &str,
    preferred_keys: &[&str],
    depth: usize,
    candidates: &mut Vec<Value>,
) {
    let mut slices: Vec<&str> = extract_all_code_fences(trimmed);
    slices.push(trimmed);

    for slice in slices {
        let mut offsets: Vec<usize> = slice
            .char_indices()
            .filter_map(|(idx, ch)| {
                (ch == '{' && !is_cli_directive_brace(slice, idx)).then_some(idx)
            })
            .collect();
        if offsets.is_empty() && slice.trim_start().starts_with('"') {
            offsets.push(0);
        }

        for idx in offsets {
            let sub = &slice[idx..];
            if sub.contains("\\n") || sub.contains('\n') || sub.contains('\r') {
                let normalized = unescape_newlines_outside_json_strings(sub);
                if let Some(val @ Value::Object(_)) =
                    serde_json::Deserializer::from_str(&normalized)
                        .into_iter::<Value>()
                        .next()
                        .and_then(Result::ok)
                {
                    candidates.push(val);
                }
            }
            if sub.contains("\\\"") {
                let unescaped = unescape_escaped_json_fragment(sub);
                let normalized = unescape_newlines_outside_json_strings(&unescaped);
                if let Some(val @ Value::Object(_)) =
                    serde_json::Deserializer::from_str(&normalized)
                        .into_iter::<Value>()
                        .next()
                        .and_then(Result::ok)
                {
                    candidates.push(val);
                } else if depth + 1 < MAX_JSON_UNWRAP_DEPTH
                    && let Some(nested) =
                        extract_json_object_bounded(&normalized, preferred_keys, depth + 1)
                {
                    candidates.push(nested);
                }
            }
        }
    }
}

fn scan_brace_json_candidates(text: &str, candidates: &mut Vec<Value>) {
    for (byte_idx, ch) in text.char_indices() {
        if ch != '{' || is_cli_directive_brace(text, byte_idx) {
            continue;
        }
        let mut stream = serde_json::Deserializer::from_str(&text[byte_idx..]).into_iter::<Value>();
        if let Some(Ok(val @ Value::Object(_))) = stream.next() {
            candidates.push(val);
        }
    }
}

fn pick_best_matching_candidate(candidates: &[Value], preferred_keys: &[&str]) -> Option<Value> {
    candidates
        .iter()
        .enumerate()
        .filter_map(|(idx, obj)| {
            let matched_count = preferred_keys
                .iter()
                .filter(|key| obj.get(**key).is_some())
                .count();
            if matched_count == 0 {
                return None;
            }
            let has_primary = preferred_keys
                .first()
                .is_some_and(|key| obj.get(*key).is_some());
            Some(((matched_count, has_primary, idx), obj))
        })
        .max_by_key(|(score, _)| *score)
        .map(|(_, obj)| obj.clone())
}

fn is_cli_directive_brace(text: &str, brace_byte_idx: usize) -> bool {
    let prefix = &text[..brace_byte_idx];
    let Some(colons_idx) = prefix.rfind("::") else {
        return false;
    };
    let name = &prefix[colons_idx + 2..];
    if name.is_empty()
        || !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
    {
        return false;
    }
    colons_idx == 0
        || prefix[..colons_idx]
            .chars()
            .next_back()
            .is_some_and(char::is_whitespace)
}

fn extract_all_code_fences(raw: &str) -> Vec<&str> {
    let mut blocks = Vec::new();
    let mut rest = raw;
    while let Some(open_pos) = rest.find("```") {
        let after_open = &rest[open_pos + 3..];
        let Some(newline_pos) = after_open.find('\n') else {
            break;
        };
        let body_start = &after_open[newline_pos + 1..];
        let close_pos = find_closing_fence_offset(body_start).or_else(|| body_start.find("```"));
        let Some(close_pos) = close_pos else {
            break;
        };
        let content = body_start[..close_pos].trim();
        if !content.is_empty() {
            blocks.push(content);
        }
        let after_close = &body_start[close_pos..];
        rest = after_close.strip_prefix("```").unwrap_or(after_close);
    }
    blocks
}

fn find_closing_fence_offset(body: &str) -> Option<usize> {
    let mut offset = 0_usize;
    for segment in body.split_inclusive('\n') {
        let trimmed = segment.trim();
        if trimmed == "```" {
            let leading_ws = segment.len().saturating_sub(segment.trim_start().len());
            return Some(offset.saturating_add(leading_ws));
        }
        offset = offset.saturating_add(segment.len());
    }
    None
}

fn unescape_newlines_outside_json_strings(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut chars = raw.chars().peekable();
    let mut in_string = false;
    let mut escape_next = false;

    while let Some(ch) = chars.next() {
        if in_string {
            if escape_next {
                out.push(ch);
                escape_next = false;
                continue;
            }
            match ch {
                '\\' => {
                    out.push('\\');
                    escape_next = true;
                }
                '"' => {
                    out.push('"');
                    in_string = false;
                }
                '\r' => {
                    if chars.peek() == Some(&'\n') {
                        let _ = chars.next();
                    }
                    out.push_str("\\n");
                }
                '\n' => out.push_str("\\n"),
                '\t' => out.push_str("\\t"),
                _ => out.push(ch),
            }
            continue;
        }

        if ch == '"' {
            in_string = true;
            out.push('"');
            continue;
        }
        if ch == '\\' {
            match chars.peek().copied() {
                Some('n') => {
                    let _ = chars.next();
                    out.push('\n');
                }
                Some('r') => {
                    let _ = chars.next();
                    out.push('\r');
                }
                Some('t') => {
                    let _ = chars.next();
                    out.push('\t');
                }
                _ => out.push('\\'),
            }
            continue;
        }
        out.push(ch);
    }
    out
}

fn unescape_escaped_json_fragment(raw: &str) -> String {
    let mut out = String::with_capacity(raw.len());
    let mut chars = raw.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            out.push(ch);
            continue;
        }
        match chars.peek().copied() {
            Some('"') => {
                let _ = chars.next();
                out.push('"');
            }
            Some('\\') => {
                let _ = chars.next();
                out.push('\\');
            }
            Some('n') => {
                let _ = chars.next();
                out.push('\n');
            }
            Some('r') => {
                let _ = chars.next();
                out.push('\r');
            }
            Some('t') => {
                let _ = chars.next();
                out.push('\t');
            }
            _ => out.push('\\'),
        }
    }
    out
}

fn normalize_escaped_newlines(raw: &str) -> String {
    let real_newlines = raw.matches('\n').count();
    let literal_newlines = raw.matches("\\n").count();
    let should_unescape = (real_newlines == 0 && literal_newlines > 0)
        || (literal_newlines >= 2
            && literal_newlines > real_newlines.saturating_mul(2)
            && (raw.contains("\\n#") || raw.contains("\\n- ") || raw.contains("\\n\\n")));
    if !should_unescape {
        return raw.to_owned();
    }

    let mut out = String::with_capacity(raw.len());
    let mut chars = raw.chars().peekable();
    while let Some(ch) = chars.next() {
        if ch != '\\' {
            out.push(ch);
            continue;
        }
        match chars.peek().copied() {
            Some('r') => {
                let _ = chars.next();
                if chars.peek() == Some(&'\\') {
                    let mut look = chars.clone();
                    let _ = look.next();
                    if look.peek() == Some(&'n') {
                        let _ = chars.next();
                        let _ = chars.next();
                    }
                }
                out.push('\n');
            }
            Some('n') => {
                let _ = chars.next();
                out.push('\n');
            }
            Some('t') => {
                let _ = chars.next();
                out.push('\t');
            }
            _ => out.push('\\'),
        }
    }
    out
}

fn contains_cli_directive(raw: &str) -> bool {
    raw.lines().any(|line| strip_directives_from_line(line).1)
}

pub(super) fn strip_cli_directives(raw: &str) -> String {
    let mut kept: Vec<String> = Vec::new();
    let mut skipped_directive_line = false;

    for line in raw.lines() {
        let (cleaned, had_directive) = strip_directives_from_line(line);
        if had_directive && cleaned.trim().is_empty() {
            skipped_directive_line = true;
            continue;
        }
        if cleaned.trim().is_empty() {
            if skipped_directive_line && kept.last().is_some_and(|prev| prev.trim().is_empty()) {
                continue;
            }
            kept.push(String::new());
            continue;
        }
        skipped_directive_line = false;
        kept.push(cleaned);
    }

    kept.join("\n").trim().to_owned()
}

fn strip_directives_from_line(line: &str) -> (String, bool) {
    let bytes = line.as_bytes();
    let mut out = String::with_capacity(line.len());
    let mut cursor = 0_usize;
    let mut search_from = 0_usize;
    let mut had_directive = false;

    while let Some(rel) = line[search_from..].find("::") {
        let idx = search_from.saturating_add(rel);
        let preceded_by_ws = idx == 0
            || line[..idx]
                .chars()
                .next_back()
                .is_some_and(char::is_whitespace);
        if !preceded_by_ws {
            search_from = idx.saturating_add(2);
            continue;
        }

        let name_start = idx.saturating_add(2);
        let mut name_end = name_start;
        while let Some(&b) = bytes.get(name_end) {
            if b.is_ascii_alphanumeric() || b == b'-' || b == b'_' {
                name_end = name_end.saturating_add(1);
            } else {
                break;
            }
        }
        if name_end == name_start || bytes.get(name_end) != Some(&b'{') {
            search_from = name_start;
            continue;
        }

        let end_pos = scan_directive_end(bytes, name_end);
        let segment = line[cursor..idx].trim_end_matches([' ', '\t']);
        out.push_str(segment);
        let mut next_cursor = end_pos;
        if segment.is_empty() || segment.chars().next_back().is_some_and(char::is_whitespace) {
            while matches!(bytes.get(next_cursor), Some(b' ' | b'\t')) {
                next_cursor = next_cursor.saturating_add(1);
            }
        }
        cursor = next_cursor;
        search_from = next_cursor;
        had_directive = true;
    }

    if !had_directive {
        return (line.to_owned(), false);
    }
    out.push_str(&line[cursor..]);
    (out.trim_end().to_owned(), true)
}

fn scan_directive_end(bytes: &[u8], open_brace_idx: usize) -> usize {
    let mut pos = open_brace_idx;
    let mut depth = 0_usize;
    let mut in_quotes = false;
    let mut escape = false;

    while let Some(&b) = bytes.get(pos) {
        if in_quotes {
            if escape {
                escape = false;
            } else if b == b'\\' {
                escape = true;
            } else if b == b'"' {
                in_quotes = false;
            }
            pos = pos.saturating_add(1);
            continue;
        }
        match b {
            b'"' => in_quotes = true,
            b'{' => depth = depth.saturating_add(1),
            b'}' => {
                depth = depth.saturating_sub(1);
                if depth == 0 {
                    return pos.saturating_add(1);
                }
            }
            _ => {}
        }
        pos = pos.saturating_add(1);
    }
    bytes.len()
}

fn json_non_empty_str(obj: &Value, key: &str) -> Option<String> {
    obj.get(key)
        .and_then(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty())
        .map(str::to_owned)
}

fn json_string_array(obj: &Value, key: &str) -> Vec<String> {
    let Some(items) = obj.get(key).and_then(Value::as_array) else {
        return Vec::new();
    };
    items
        .iter()
        .filter_map(Value::as_str)
        .map(str::trim)
        .filter(|s| !s.is_empty() && s.len() <= 512)
        .take(64)
        .map(str::to_owned)
        .collect()
}

fn normalize_recommended_mode(_raw: &str) -> String {
    "dag".to_owned()
}

fn infer_recommended_mode(_raw: &str) -> String {
    "dag".to_owned()
}

fn extract_first_heading(raw: &str) -> Option<String> {
    raw.lines()
        .map(str::trim)
        .find_map(|line| line.strip_prefix("# ").map(str::trim))
        .filter(|title| !title.is_empty() && title.chars().count() <= 200)
        .map(str::to_owned)
}

fn build_default_adr_path(project: Option<&str>, session_id: &str) -> String {
    let folder = project
        .map(sanitize_slug_fragment)
        .filter(|s| !s.is_empty())
        .unwrap_or_else(|| "general".to_owned());
    let short_id = sanitize_slug_fragment(session_id);
    format!("ADR/{folder}/adr-{short_id}.md")
}

fn sanitize_suggested_adr_path(raw: &str) -> Option<String> {
    let trimmed = raw.trim().trim_start_matches('/');
    if trimmed.is_empty()
        || trimmed.len() > 240
        || trimmed.contains("..")
        || trimmed.contains('\\')
        || trimmed.chars().any(char::is_control)
    {
        return None;
    }
    if std::path::Path::new(trimmed)
        .extension()
        .is_some_and(|ext| ext.eq_ignore_ascii_case("md"))
    {
        Some(trimmed.to_owned())
    } else {
        Some(format!("{trimmed}.md"))
    }
}

fn sanitize_slug_fragment(raw: &str) -> String {
    raw.chars()
        .map(|ch| {
            if ch.is_ascii_alphanumeric() {
                ch.to_ascii_lowercase()
            } else {
                '-'
            }
        })
        .collect::<String>()
        .trim_matches('-')
        .chars()
        .take(48)
        .collect()
}

fn current_millis() -> i64 {
    std::time::SystemTime::now()
        .duration_since(std::time::UNIX_EPOCH)
        .map(|elapsed| i64::try_from(elapsed.as_millis()).unwrap_or(i64::MAX))
        .unwrap_or_default()
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn extracts_plan_and_adr_json_after_preamble_with_directive_braces() -> Result<(), String> {
        let raw_plan = r###"중재자 스킬을 적용해 합의된 계약과 열린 설계 선택을 구분하겠습니다.

::browser-complete{title="확인한 로컬 열람 제한"}

{
  "planTitle": "회차별 토론 종료 확정과 부재중 알림 복구",
  "recommendedMode": "dag",
  "citedPaths": [
    ".agents/skills/discussion-neutral-moderator/SKILL.md#L35-L51"
  ],
  "planPrompt": "## 1. 목표\n- 회차 종료 커밋과 부재중 알림 복구\n\n## 2. 검증\n- 단위 테스트 통과"
}

::browser-complete{title="후속 검증 완료"}"###;

        let (title, prompt, mode, cited) = parse_plan_handoff_reply(raw_plan, "세션 제목");
        assert_eq!(title, "회차별 토론 종료 확정과 부재중 알림 복구");
        assert_eq!(mode, "dag");
        assert_eq!(
            cited,
            vec![".agents/skills/discussion-neutral-moderator/SKILL.md#L35-L51".to_owned()]
        );
        assert!(prompt.starts_with("## 1. 목표"));
        assert!(!prompt.contains("\"planTitle\""));
        assert!(!prompt.contains("::browser-complete"));

        let raw_adr = r##"요약을 정리한 뒤 JSON 형식으로 반환합니다.

::browser-complete{title="저장 경로 확인"}

```json
{
  "title": "ADR: 회차별 종료 커밋 계약",
  "suggestedPath": "ADR/heterarchy/epoch-commit.md",
  "tags": ["adr", "discussion", "sqlite"],
  "markdownBody": "# 1. 배경 및 문제 정의\n원자적 종료 기록\n\n# 2. 합의된 아키텍처 결정\nSQLite 커밋 기준"
}
```"##;
        let obj = extract_json_object_with_keys(raw_adr, &["markdownBody", "suggestedPath"])
            .ok_or_else(|| "should extract ADR JSON object despite directive braces".to_owned())?;
        assert_eq!(
            json_non_empty_str(&obj, "title").as_deref(),
            Some("ADR: 회차별 종료 커밋 계약")
        );
        assert!(
            json_non_empty_str(&obj, "markdownBody")
                .unwrap_or_default()
                .starts_with("# 1. 배경 및 문제 정의")
        );
        Ok(())
    }

    #[test]
    fn extracts_fenced_json_with_inner_code_blocks_escaped_newlines_and_compaction() {
        let fenced_with_inner_fence = r###"검토 완료했습니다.

```json
{
  "planTitle": "코드 블록 포함 계획",
  "recommendedMode": "dag",
  "citedPaths": ["crates/backend/src/discussion/handoff.rs#L1-L20"],
  "planPrompt": "## 1. 구현\n```rust\nfn demo() { println!(\"std::fmt\"); }\n```\n\n## 2. 검증\n- cargo test"
}
```

::browser-complete{title="종료"}"###;
        let (title, prompt, mode, _) = parse_plan_handoff_reply(fenced_with_inner_fence, "세션");
        assert_eq!(title, "코드 블록 포함 계획");
        assert_eq!(mode, "dag");
        assert!(prompt.contains("```rust"));
        assert!(prompt.contains("std::fmt"));
        assert!(!prompt.contains("::browser-complete"));

        let escaped_json_text = r###"{\n  "planTitle": "이스케이프된 JSON 계획",\n  "recommendedMode": "dag",\n  "planPrompt": "## 1. 목표\\n- 복구\\n\\n## 2. 검증\\n- 통과"\n}"###;
        let (esc_title, esc_prompt, esc_mode, _) =
            parse_plan_handoff_reply(escaped_json_text, "세션");
        assert_eq!(esc_title, "이스케이프된 JSON 계획");
        assert_eq!(esc_mode, "dag");
        assert!(esc_prompt.contains("## 1. 목표\n- 복구"));
        assert!(esc_prompt.contains("## 2. 검증\n- 통과"));

        let escaped_quoted_json = r###"{\n  \"planTitle\": \"이중 이스케이프 계획\",\n  \"recommendedMode\": \"dag\",\n  \"planPrompt\": \"## 1. 단계\\n- 적용\"\n}"###;
        let (q_title, q_prompt, _, _) = parse_plan_handoff_reply(escaped_quoted_json, "세션");
        assert_eq!(q_title, "이중 이스케이프 계획");
        assert!(q_prompt.contains("## 1. 단계\n- 적용"));

        let raw_compaction = r###"::browser-complete{title="압축 시작"}
{"headline": "핵심 결정 요약", "summaryMarkdown": "## 합의된 핵심 결정\n- 항목 1\n\n## 핵심 쟁점 및 기각된 대안\n- 없음\n\n## 남은 검증 전제\n- 테스트"}"###;
        let (comp_head, comp_body) = parse_compaction_reply(raw_compaction, 2);
        assert_eq!(comp_head, "핵심 결정 요약");
        assert!(comp_body.starts_with("## 합의된 핵심 결정"));
        assert!(!comp_body.contains("::browser-complete"));

        assert_eq!(
            sanitize_live_text_preview(Some("::browser-complete{title=\"확인한 로컬 열람 제한\"}")),
            None
        );
        assert_eq!(
            sanitize_live_text_preview(Some("::browser-complete{title=\"부분")).as_deref(),
            None
        );
        assert_eq!(
            sanitize_live_text_preview(Some(
                "::browser-complete{title=\"확인한\"}\n\n{\"planTitle\":\"초안\"}"
            ))
            .as_deref(),
            Some("{\"planTitle\":\"초안\"}")
        );
    }

    fn stub_schedule_session() -> Result<DiscussionSessionResponse, serde_json::Error> {
        let slot = |id: &str, model_id: &str| {
            serde_json::json!({
                "id": id,
                "provider": "codex",
                "modelId": model_id,
                "effect": "high"
            })
        };
        serde_json::from_value(serde_json::json!({
            "sessionId": "disc-01900000-0000-7000-8000-000000000777",
            "requestId": "req-sched-test",
            "title": "주간 리서치 전략 토론",
            "goal": "백테스트 검증 주기와 리스크 한도 점검 체계를 확정한다.",
            "presetId": "default",
            "harnessVersion": "v2",
            "status": "completed",
            "models": {
                "a": slot("a", "gpt-6.2-sol"),
                "moderator": slot("moderator", "gpt-6.2-astra"),
                "b": slot("b", "gpt-6.2-sol")
            },
            "enableWebSearch": false,
            "roundCounter": 2,
            "maxRounds": 3,
            "steps": [],
            "turns": [],
            "stoppedByUser": false,
            "pendingInterventionsCount": 0,
            "favorite": false,
            "revision": 4,
            "startedAtMs": 1_796_710_000_000_i64,
            "createdAtMs": 1_796_710_000_000_i64,
            "updatedAtMs": 1_796_714_000_000_i64
        }))
    }

    fn assert_schedule_cron_parsing_and_fallback(
        session: &DiscussionSessionResponse,
    ) -> ParsedScheduleHandoff {
        let fenced_valid_cron = r#"중재자 종합 결과입니다.
::browser-complete{title="스케줄 합성"}
```heterarchy-discussion-json
{
  "scheduleTitle": "주간 리서치 전략 정기 토론",
  "recommendedActionKind": "discussion",
  "triggerKind": "cron",
  "cronExpression": "*/15  9-18  *  *  1-5",
  "offsetMinutes": 60,
  "agendaPrompt": "직전 회차 합의 사항 이행 여부를 점검하고 다음 주 실험 우선순위를 결정한다.",
  "discussionMaxRounds": 99,
  "dagWriteAccess": false,
  "injectPriorSummary": true,
  "requiresCeoApproval": false,
  "escalationReason": "일상 점검 메모"
}
```"#;
        let parsed_cron = parse_schedule_handoff_reply(fenced_valid_cron, session);
        assert_eq!(parsed_cron.schedule_title, "주간 리서치 전략 정기 토론");
        assert_eq!(
            parsed_cron.recommended_action_kind,
            DiscussionScheduleActionKind::Discussion
        );
        assert_eq!(
            parsed_cron.trigger_kind,
            DiscussionScheduleTriggerKind::Cron
        );
        assert_eq!(
            parsed_cron.cron_expression.as_deref(),
            Some("*/15 9-18 * * 1-5")
        );
        assert_eq!(parsed_cron.offset_minutes, None);
        assert_eq!(parsed_cron.discussion_max_rounds, 6);
        assert!(!parsed_cron.dag_write_access);
        assert!(parsed_cron.inject_prior_summary);
        assert!(!parsed_cron.requires_ceo_approval);
        assert_eq!(parsed_cron.escalation_reason, None);

        for bad_cron in [
            "0 0 9 * * 1",
            "60 9 * * 1",
            "0 24 * * 1",
            "0 9 0 * 1",
            "0 9 32 * 1",
            "0 9 * 0 1",
            "0 9 * 13 1",
            "0 9 * * 8",
            "0 9 * * MON",
            "*/0 9 * * 1",
            "0 18-9 * * 1",
            "0, 9 * * 1",
            "@weekly",
        ] {
            assert_eq!(
                validate_and_normalize_five_field_cron(bad_cron),
                None,
                "expected invalid cron to be rejected: {bad_cron}"
            );
        }
        let invalid_cron_reply = serde_json::json!({
            "scheduleTitle": "잘못된 크론 복구 점검",
            "recommendedActionKind": "chat",
            "triggerKind": "cron",
            "cronExpression": "0 0 9 * * MON",
            "agendaPrompt": "리더 일일 브리핑"
        })
        .to_string();
        let fallback_cron = parse_schedule_handoff_reply(&invalid_cron_reply, session);
        assert_eq!(
            fallback_cron.recommended_action_kind,
            DiscussionScheduleActionKind::Chat
        );
        assert_eq!(
            fallback_cron.trigger_kind,
            DiscussionScheduleTriggerKind::Cron
        );
        assert_eq!(fallback_cron.cron_expression.as_deref(), Some("0 9 * * 1"));
        assert_eq!(fallback_cron.offset_minutes, None);
        parsed_cron
    }

    fn assert_schedule_once_clamping_and_escalation(
        session: &DiscussionSessionResponse,
    ) -> Result<(), Box<dyn std::error::Error>> {
        let low_once_reply = serde_json::json!({
            "scheduleTitle": "가".repeat(210),
            "recommendedActionKind": "dag",
            "triggerKind": "once",
            "cronExpression": "0 9 * * 1",
            "offsetMinutes": -10,
            "agendaPrompt": "나".repeat(4_300),
            "discussionMaxRounds": 1,
            "dagWriteAccess": true,
            "injectPriorSummary": false
        })
        .to_string();
        let low_once = parse_schedule_handoff_reply(&low_once_reply, session);
        assert_eq!(
            low_once.recommended_action_kind,
            DiscussionScheduleActionKind::Dag
        );
        assert_eq!(low_once.trigger_kind, DiscussionScheduleTriggerKind::Once);
        assert_eq!(low_once.cron_expression, None);
        assert_eq!(low_once.offset_minutes, Some(5));
        assert_eq!(low_once.discussion_max_rounds, 2);
        assert!(low_once.dag_write_access);
        assert!(!low_once.inject_prior_summary);
        assert!(low_once.schedule_title.chars().count() <= 160);
        assert!(low_once.agenda_prompt.chars().count() <= 4_000);

        let high_once_reply = serde_json::json!({
            "scheduleTitle": "월간 백테스트 재검증",
            "recommendedActionKind": "discussion",
            "triggerKind": "once",
            "offsetMinutes": 999_999,
            "agendaPrompt": "한 달 뒤 재점검"
        })
        .to_string();
        assert_eq!(
            parse_schedule_handoff_reply(&high_once_reply, session).offset_minutes,
            Some(43_200)
        );

        let default_once_reply = serde_json::json!({
            "scheduleTitle": "익일 후속 점검",
            "recommendedActionKind": "discussion",
            "triggerKind": "once",
            "offsetMinutes": null,
            "agendaPrompt": "24시간 뒤 재점검"
        })
        .to_string();
        assert_eq!(
            parse_schedule_handoff_reply(&default_once_reply, session).offset_minutes,
            Some(1_440)
        );

        let escalated_with_reason = serde_json::json!({
            "scheduleTitle": "자본 배분 한도 변경 실행",
            "recommendedActionKind": "dag",
            "triggerKind": "once",
            "offsetMinutes": 60,
            "agendaPrompt": "리스크 한도 파라미터 상향 적용",
            "dagWriteAccess": true,
            "requiresCeoApproval": true,
            "escalationReason": "결".repeat(560)
        })
        .to_string();
        let parsed_escalated = parse_schedule_handoff_reply(&escalated_with_reason, session);
        assert!(parsed_escalated.requires_ceo_approval);
        let reason_len = parsed_escalated
            .escalation_reason
            .as_deref()
            .ok_or("missing escalation_reason")?
            .chars()
            .count();
        assert!((1..=500).contains(&reason_len));

        let escalated_blank_reason = serde_json::json!({
            "scheduleTitle": "전략 피벗 실행",
            "recommendedActionKind": "discussion",
            "triggerKind": "cron",
            "cronExpression": "0 9 * * 1",
            "agendaPrompt": "전면 전략 전환 결정",
            "requiresCeoApproval": true,
            "escalationReason": "   "
        })
        .to_string();
        let parsed_blank_reason = parse_schedule_handoff_reply(&escalated_blank_reason, session);
        assert!(parsed_blank_reason.requires_ceo_approval);
        assert!(
            parsed_blank_reason
                .escalation_reason
                .as_deref()
                .is_some_and(|r| !r.trim().is_empty() && r.chars().count() <= 500)
        );
        Ok(())
    }

    #[test]
    fn schedule_handoff_parser_validates_cron_clamps_once_offsets_and_enforces_ceo_escalation()
    -> Result<(), Box<dyn std::error::Error>> {
        let session = stub_schedule_session()?;
        let parsed_cron = assert_schedule_cron_parsing_and_fallback(&session);
        assert_schedule_once_clamping_and_escalation(&session)?;

        let wire_resp = DiscussionScheduleHandoffResponse {
            session_id: session.session_id,
            moderator_model: session.models.moderator.model_id,
            schedule_title: parsed_cron.schedule_title,
            recommended_action_kind: parsed_cron.recommended_action_kind,
            trigger_kind: DiscussionScheduleTriggerKind::Cron,
            cron_expression: Some("0 9 * * 1".to_owned()),
            offset_minutes: None,
            agenda_prompt: parsed_cron.agenda_prompt,
            discussion_max_rounds: 3,
            dag_write_access: false,
            inject_prior_summary: true,
            requires_ceo_approval: false,
            escalation_reason: None,
            generated_at_ms: 1_796_714_000_000,
        };
        let serialized = serde_json::to_value(&wire_resp)?;
        assert_eq!(
            serialized,
            serde_json::json!({
                "sessionId": "disc-01900000-0000-7000-8000-000000000777",
                "moderatorModel": "gpt-6.2-astra",
                "scheduleTitle": "주간 리서치 전략 정기 토론",
                "recommendedActionKind": "discussion",
                "triggerKind": "cron",
                "cronExpression": "0 9 * * 1",
                "offsetMinutes": null,
                "agendaPrompt": "직전 회차 합의 사항 이행 여부를 점검하고 다음 주 실험 우선순위를 결정한다.",
                "discussionMaxRounds": 3,
                "dagWriteAccess": false,
                "injectPriorSummary": true,
                "requiresCeoApproval": false,
                "escalationReason": null,
                "generatedAtMs": 1_796_714_000_000_i64
            })
        );
        Ok(())
    }
}
