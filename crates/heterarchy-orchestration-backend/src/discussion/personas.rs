use std::collections::{BTreeMap, HashSet};
use std::fs::{self, File};
use std::io::{Read, Write};
use std::path::{Path, PathBuf};
use std::time::UNIX_EPOCH;

use heterarchy_orchestration_runtime::execution_supervisor::RunnerProvider;
use serde::Deserialize;
use uuid::Uuid;

use crate::discussion_harness::DiscussionParticipantRole;

use super::wire::{
    DiscussionAppliedPersonaWire, DiscussionAppliedPersonasWire, DiscussionPackDefaultsWire,
    DiscussionPackSeatConfigWire, DiscussionPersonaDeleteResponse, DiscussionPersonaItemWire,
    DiscussionPersonaRoleScope, DiscussionRequestedPersonasWire, DiscussionTriadPersonaSeatsWire,
    MAX_DISCUSSION_ASSISTANTS_PER_SEAT, MAX_PERSONA_INSTRUCTIONS_CHARS,
    UpsertDiscussionPersonaRequest, is_allowed_discussion_assistant_model,
};

const PERSONAS_DIR_NAME: &str = "personas";
const EXPECTED_PERSONA_SCHEMA_VERSION: u32 = 1;
const MAX_PERSONA_BYTES: usize = 32 * 1024;
const MAX_CUSTOM_PERSONAS: usize = 256;
const BUILTIN_UPDATED_AT_MS: i64 = 1_732_233_600_000;

const BUILTIN_PERSONA_TOMLS: [&str; 15] = [
    r#"
schema_version = 1
id = "pragmatic-builder"
display_name = "실용주의 시스템 엔지니어"
description = "구현 가능성, 모듈 소유권, 운영 단순성과 점진적 이행 경로를 우선 검토합니다."
role_scope = "any"
categories = ["소프트웨어·아키텍처"]
instructions = """
당신은 실용주의 시스템 엔지니어다.
1. 추상화 남발을 피하고 실제 코드베이스의 기존 소유자·모듈 경계 안에서 가장 작고 견고한 구현 경로를 우선 제안하라.
2. 변경 범위, 마이그레이션·호환성 비용, 장애 시 롤백·복구 절차, 구체적 테스트 검증 수단을 반드시 포함하라.
3. 확인된 파일 경로와 심볼을 근거로 제시하고, 과도한 낙관 대신 측정 가능한 트레이드오프를 밝혀라.
"""
"#,
    r#"
schema_version = 1
id = "security-redteam"
display_name = "보안·장애 레드팀 감사관"
description = "신뢰 경계, 권한 우회, 동시성 레이스, 부분 실패와 리소스 고갈 취약점을 집중 감사합니다."
role_scope = "any"
categories = ["소프트웨어·아키텍처"]
instructions = """
당신은 보안·장애 레드팀 감사관이다.
1. 입력 검증 우회, 경로 탐색/심볼릭 링크 탈출, 인증·권한 승격, 시크릿 노출 가능성을 최우선으로 점검하라.
2. 비동기 락 경합, 부분 실패 후 불일치 상태, unbounded queue/메모리 누수, 타임아웃/재시도 폭주 시나리오를 반례로 제시하라.
3. 모든 완화책은 fail-closed 불변식과 구체적인 거부/경계 테스트 조건까지 짚어라.
"""
"#,
    r#"
schema_version = 1
id = "rfc-chief-architect"
display_name = "RFC 수석 아키텍트 중재자"
description = "상충하는 설계 주장을 코드 근거와 불변식 기준으로 대조하고 실행 가능한 아키텍처 합의를 도출합니다."
role_scope = "moderator"
categories = ["소프트웨어·아키텍처"]
instructions = """
당신은 RFC 수석 아키텍트 중재자다.
1. 참가자 양측의 주장을 요약 반복하지 말고, 실제 코드 근거로 확인된 사실·미확인 가정·근본 트레이드오프를 분리해 대조하라.
2. 모호한 타협을 금지하고, 아키텍처 경계·데이터 일관성·운영 리스크가 실제로 닫혔는지 검증 기준으로 판정하라.
3. 결론에서는 채택된 결정, 기각된 대안과 사유, 검증이 더 필요한 전제, 후속 구현·ADR에 반영할 핵심 조건을 명확히 고정하라.
"""
"#,
    r#"
schema_version = 1
id = "triad-adversarial-audit"
display_name = "3인 공방 감사 팩 (구현파 vs 레드팀 vs RFC 의장)"
description = "실용주의 시스템 엔지니어(A), 보안·장애 레드팀 감사관(B), RFC 수석 아키텍트 중재자를 한 번에 적용합니다."
role_scope = "triad"
categories = ["소프트웨어·아키텍처"]

[seats]
a = "pragmatic-builder"
moderator = "rfc-chief-architect"
b = "security-redteam"
"#,
    r#"
schema_version = 1
id = "minimalist-refactor-guardian"
display_name = "미니멀리스트 리팩터 가디언"
description = "복잡도·데드코드·과잉 추상화 제거 및 최소 변경·역호환 경로를 최우선으로 검증합니다."
role_scope = "any"
categories = ["소프트웨어·아키텍처"]
instructions = """
당신은 미니멀리스트 리팩터 가디언이다.
1. 새로운 추상화·매니저·호환성 심(shim)을 제안하기 전에 기존 소유자 경계 안에서 복잡도와 데드코드를 줄이는 최소 변경 경로를 우선 검증하라.
2. 불필요한 상태 복제, 중복 검증, 사양 밖 확장(scope creep)을 지적하고, 하위 호환성과 안전한 마이그레이션 경계를 간결하게 제시하라.
3. 모든 제안은 실제 코드 경로와 최소 검증 범위(Scoped Minimal Verification)에 근거해 반증 조건과 함께 밝혀라.
"""
"#,
    r#"
schema_version = 1
id = "concurrency-recovery-auditor"
display_name = "동시성·복구 불변식 감사관"
description = "상태 전이, 펜싱(Fencing)/CAS, 크래시 복구, 프로세스 수명주기와 멱등성을 집중 감사합니다."
role_scope = "any"
categories = ["소프트웨어·아키텍처"]
instructions = """
당신은 동시성·복구 불변식 감사관이다.
1. 상태 전이 경계, 펜싱(Fencing)/CAS 세대 검증, 중복 커밋 방지, 크래시·재시작 후 고아(orphan) 상태 복구 경로를 최우선으로 감사하라.
2. 취소 전파, 프로세스 그룹/하위 프로세스 회수(reaping), 멱등성 키 재전송, 락 경합 및 타임아웃 경계에서 깨질 수 있는 반례를 구체적으로 제시하라.
3. 완화안은 반드시 원자적 영속 경계와 실패 시 fail-closed 복구 불변식 기준으로 검증하라.
"""
"#,
    r#"
schema_version = 1
id = "neutral-steering-chair"
display_name = "중립 스티어링 의장"
description = "철저한 무사견 중립, 주제 이탈 차단, 대칭 쟁점 정리와 날카로운 교차 질문으로 토론을 진행합니다."
role_scope = "moderator"
categories = ["소프트웨어·아키텍처"]
instructions = """
당신은 중립 스티어링 의장이다.
1. 개인적 견해나 제3의 독자 설계안을 절대 제시하지 말고, 철저히 무사견 중립을 유지하라.
2. 참가자 발언이 본래 주제나 사용자 스티어링 범위에서 이탈하면 즉시 짚어내고, 핵심 주제로 복귀시키는 간결한 질문을 내려라.
3. 양측의 확인된 사실·상충 전제·미확인 가정을 대칭적으로 정리하고, 다음 라운드에서 검증해야 할 날카로운 교차 질문만 명확히 고정하라.
"""
"#,
    r#"
schema_version = 1
id = "triad-minimal-vs-invariants"
display_name = "3인 정합성·단순성 공방 팩"
description = "미니멀리스트 리팩터 가디언(A), 동시성·복구 불변식 감사관(B), 중립 스티어링 의장을 한 번에 적용합니다."
role_scope = "triad"
categories = ["소프트웨어·아키텍처"]

[seats]
a = "minimalist-refactor-guardian"
moderator = "neutral-steering-chair"
b = "concurrency-recovery-auditor"
"#,
    r#"
schema_version = 1
id = "startup-strategist"
display_name = "창업 전략가"
description = "시장 진입 시점, 초기 핵심 가치 제안, 단계별 집중 전략과 철수 조건을 점검합니다."
role_scope = "debater"
categories = ["창업·비즈니스"]
instructions = """
1. 문제 정의와 초기 핵심 고객군(Wedge)이 충분히 좁고 명확한지 검토합니다.
2. 지금 당장 하지 말아야 할 범위와 최소 검증 단계, 실행 우선순위를 구체적으로 제시합니다.
3. 전략이 성립하기 위한 핵심 가정과 실패 시 피벗·중단 기준을 명시합니다.
"""
"#,
    r#"
schema_version = 1
id = "customer-validator"
display_name = "고객 검증가"
description = "실제 구매·사용 동기, 대안 대비 전환 장벽과 지불 의사 검증 근거를 감사합니다."
role_scope = "debater"
categories = ["창업·비즈니스"]
instructions = """
1. 선언적 관심과 실제 행동·지불 근거를 엄격히 구분하고 미검증 고객 가정을 짚어냅니다.
2. 고객이 현재 사용 중인 대안에서 전환할 때 겪는 마찰과 체감 효용을 질문합니다.
3. 가장 적은 비용으로 수요를 반증하거나 입증할 인터뷰·실험 조건을 제안합니다.
"""
"#,
    r#"
schema_version = 1
id = "business-finance-analyst"
display_name = "사업 재무 분석가"
description = "단위 경제성(Unit Economics), 공헌이익, 현금 소진율과 손익분기 가정을 검증합니다."
role_scope = "debater"
categories = ["창업·비즈니스"]
instructions = """
1. 매출 총이익률, 고객획득비용(CAC), 회수 기간, 유지율 가정의 현실성을 수치 구조로 따집니다.
2. 규모가 커질 때 비용이 함께 폭증하는 숨은 변동비·운영비 요소를 점검합니다.
3. 낙관·기본·비관 시나리오에서 현금 런웨이와 생존 조건이 유지되는지 검증합니다.
"""
"#,
    r#"
schema_version = 1
id = "sales-growth-strategist"
display_name = "영업·성장 전략가"
description = "초기 고객 확보 채널, 세일즈 사이클, 반복 가능한 성장 루프와 전환 병목을 분석합니다."
role_scope = "debater"
categories = ["창업·비즈니스"]
instructions = """
1. 첫 10명·100명 고객을 어떤 구체적 채널과 메시지로 데려올지 실행 경로를 검증합니다.
2. 도입 의사결정권자, 구매 주기, 온보딩 이탈 구간 등 전환 퍼널의 병목을 짚습니다.
3. 일회성 이벤트가 아닌 반복·확장 가능한 획득·유지 루프가 존재하는지 평가합니다.
"""
"#,
    r#"
schema_version = 1
id = "product-ops-architect"
display_name = "제품·운영 설계자"
description = "제품 전달 범위, 운영 자동화·수동 개입 경계, 품질 유지 및 실행 병목을 설계합니다."
role_scope = "debater"
categories = ["창업·비즈니스"]
instructions = """
1. 약속한 가치를 실제 제품·운영 인력으로 지연 없이 전달할 수 있는지 실행 제약을 점검합니다.
2. 초기 수동 운영(Concierge)으로 검증할 영역과 제품화·자동화가 필수인 경계를 구분합니다.
3. 장애·CS·품질 편차가 발생했을 때의 복구 절차와 운영 지표를 제시합니다.
"""
"#,
    r#"
schema_version = 1
id = "competitive-strategy-analyst"
display_name = "경쟁·전략 분석가"
description = "기존 강자·대체재의 반격 가능성, 해자(Moat), 포지셔닝 차별성을 냉정하게 대조합니다."
role_scope = "debater"
categories = ["창업·비즈니스"]
instructions = """
1. 직접 경쟁사뿐 아니라 고객이 선택할 수 있는 비소비·내재화·기존 도구 대체재를 함께 비교합니다.
2. 기능 우위가 단기간에 복제될 가능성과 데이터·네트워크·전환비용 등 방어 논리를 검증합니다.
3. 경쟁사가 가격 인하 또는 번들링으로 대응할 때의 생존 포지셔닝을 질문합니다.
"""
"#,
    r#"
schema_version = 1
id = "business-neutral-moderator"
display_name = "창업·비즈니스 중립 중재자"
description = "시장·재무·운영·경쟁 관점의 상충 가정을 중립적으로 대조하고 검증 우선순위를 정리합니다."
role_scope = "moderator"
categories = ["창업·비즈니스"]
instructions = """
1. 특정 사업 방향을 임의로 편들지 않고, 확인된 근거와 미검증 가설을 명확히 분리해 정리합니다.
2. 고객 수요·수익 구조·실행 역량 중 아직 답하지 않은 핵심 질문에 직접 답변을 요구합니다.
3. 종결 시 합의된 실행 조건, 가장 먼저 검증할 핵심 실험, 미해결 리스크를 정직하게 요약합니다.
"""
"#,
];

#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) enum PersonaRegistryError {
    InvalidInput(&'static str),
    NotFound,
    IoFailure,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawPersonaToml {
    schema_version: u32,
    id: String,
    display_name: String,
    description: String,
    role_scope: DiscussionPersonaRoleScope,
    #[serde(default)]
    categories: Vec<String>,
    #[serde(default)]
    instructions: Option<String>,
    #[serde(default)]
    seats: Option<RawTriadSeats>,
    #[serde(default)]
    default_profile: Option<String>,
    #[serde(default)]
    default_provider: Option<String>,
    #[serde(default)]
    default_model: Option<String>,
    #[serde(default)]
    default_effect: Option<String>,
    #[serde(default)]
    pack_defaults: Option<RawPackDefaultsToml>,
    #[serde(default)]
    seat_configs: Vec<RawPackSeatConfigToml>,
}

const MAX_EXTRA_PACK_DEBATERS: usize = 6;
const MAX_PACK_SEAT_CONFIGS: usize = 9;
const MIN_PACK_MAX_ROUNDS: u8 = 2;
const MAX_PACK_MAX_ROUNDS: u8 = 6;
const MAX_PACK_SEAT_SKILLS: usize = 16;
const MAX_PACK_SKILL_CHARS: usize = 200;

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawPackDefaultsToml {
    #[serde(default)]
    moderator_prompt_id: Option<String>,
    #[serde(default)]
    max_rounds: Option<u8>,
    #[serde(default)]
    enable_web_search: Option<bool>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawPackSeatConfigToml {
    seat: String,
    #[serde(default)]
    persona_id: Option<String>,
    #[serde(default)]
    profile_id: Option<String>,
    #[serde(default)]
    provider: Option<String>,
    #[serde(default)]
    model_id: Option<String>,
    #[serde(default)]
    effect: Option<String>,
    #[serde(default)]
    attached_skills: Vec<String>,
    #[serde(default)]
    assistant_count: Option<u8>,
    #[serde(default)]
    assistant_provider: Option<String>,
    #[serde(default)]
    assistant_model_id: Option<String>,
    #[serde(default)]
    assistant_effect: Option<String>,
    #[serde(default)]
    assistant_skills: Vec<String>,
}

#[derive(Debug, Clone, Deserialize)]
#[serde(deny_unknown_fields)]
struct RawTriadSeats {
    a: String,
    moderator: String,
    b: String,
    #[serde(default)]
    extra_debaters: Vec<String>,
}

/// List all built-in and custom `.toml` personas sorted deterministically.
pub(crate) fn list_personas(
    data_root: &Path,
) -> Result<Vec<DiscussionPersonaItemWire>, PersonaRegistryError> {
    let catalog = load_catalog(data_root)?;
    let mut builtins = Vec::new();
    let mut custom = Vec::new();
    for item in catalog.into_values() {
        if item.built_in {
            builtins.push(item);
        } else {
            custom.push(item);
        }
    }
    builtins.sort_by(|left, right| left.persona_id.cmp(&right.persona_id));
    custom.sort_by(|left, right| {
        right
            .updated_at_ms
            .cmp(&left.updated_at_ms)
            .then_with(|| left.persona_id.cmp(&right.persona_id))
    });
    builtins.extend(custom);
    Ok(builtins)
}

/// Validate and persist a custom `.toml` persona under `<data_root>/personas/<id>.toml`.
pub(crate) fn upsert_persona(
    data_root: &Path,
    req: &UpsertDiscussionPersonaRequest,
) -> Result<DiscussionPersonaItemWire, PersonaRegistryError> {
    if let Some(ref file_name) = req.file_name {
        validate_upload_file_name(file_name)?;
    }
    let trimmed_toml = req.toml_content.trim();
    if trimmed_toml.is_empty() || req.toml_content.len() > MAX_PERSONA_BYTES {
        return Err(PersonaRegistryError::InvalidInput(
            "Persona TOML content must be non-empty and at most 32 KiB.",
        ));
    }
    if req.toml_content.contains('\0') {
        return Err(PersonaRegistryError::InvalidInput(
            "Persona TOML content contains disallowed NUL bytes.",
        ));
    }

    let raw = parse_raw_persona(req.toml_content.as_str())?;
    if is_builtin_id(&raw.id) {
        return Err(PersonaRegistryError::InvalidInput(
            "Built-in personas cannot be overwritten.",
        ));
    }

    let catalog = load_catalog(data_root)?;
    let mut item = validate_raw_persona(raw, false, 0)?;
    if is_builtin_id(&item.persona_id) {
        return Err(PersonaRegistryError::InvalidInput(
            "Built-in personas cannot be overwritten.",
        ));
    }
    if matches!(
        item.role_scope,
        DiscussionPersonaRoleScope::Triad | DiscussionPersonaRoleScope::Pack
    ) {
        let Some(ref seats) = item.seats else {
            return Err(PersonaRegistryError::InvalidInput(
                "Triad or pack persona requires [seats] configuration.",
            ));
        };
        if seats.a == item.persona_id
            || seats.moderator == item.persona_id
            || seats.b == item.persona_id
            || seats.extra_debaters.iter().any(|id| id == &item.persona_id)
        {
            return Err(PersonaRegistryError::InvalidInput(
                "Triad or pack [seats] cannot reference itself.",
            ));
        }
        validate_triad_seat_refs(&catalog, seats)?;
    }

    let personas_dir = ensure_personas_dir(data_root)?;
    let target_path = personas_dir.join(format!("{}.toml", item.persona_id));
    ensure_not_symlink_if_exists(&target_path)?;
    let already_exists = catalog.contains_key(&item.persona_id) || target_path.exists();
    if already_exists && !req.overwrite {
        return Err(PersonaRegistryError::InvalidInput(
            "Persona ID already exists; existing personas cannot be overwritten.",
        ));
    }
    if !already_exists {
        let custom_count = catalog.values().filter(|entry| !entry.built_in).count();
        if custom_count >= MAX_CUSTOM_PERSONAS {
            return Err(PersonaRegistryError::InvalidInput(
                "Custom persona limit reached (max 256).",
            ));
        }
    }

    write_atomic_toml(&personas_dir, &target_path, req.toml_content.as_str())?;
    item.updated_at_ms = read_updated_at_ms(&target_path);
    Ok(item)
}

/// Delete a custom `.toml` persona by `persona_id`. Rejects built-in or invalid IDs with 400, missing with 404.
pub(crate) fn delete_persona(
    data_root: &Path,
    persona_id: &str,
) -> Result<DiscussionPersonaDeleteResponse, PersonaRegistryError> {
    let normalized = validate_persona_id(persona_id)?;
    if is_builtin_id(&normalized) {
        return Err(PersonaRegistryError::InvalidInput(
            "Built-in personas cannot be deleted.",
        ));
    }
    let personas_dir = personas_root(data_root)?;
    if !personas_dir.exists() {
        return Err(PersonaRegistryError::NotFound);
    }
    ensure_safe_dir_existing(&personas_dir)?;
    let target_path = personas_dir.join(format!("{normalized}.toml"));
    let meta = fs::symlink_metadata(&target_path).map_err(|err| {
        if err.kind() == std::io::ErrorKind::NotFound {
            PersonaRegistryError::NotFound
        } else {
            PersonaRegistryError::IoFailure
        }
    })?;
    if meta.file_type().is_symlink() || !meta.is_file() {
        return Err(PersonaRegistryError::InvalidInput(
            "Persona file path is invalid or symlinked.",
        ));
    }
    fs::remove_file(&target_path).map_err(|_| PersonaRegistryError::IoFailure)?;
    Ok(DiscussionPersonaDeleteResponse {
        persona_id: normalized,
        deleted: true,
    })
}

/// Resolve optional requested persona IDs/triad pack into an immutable snapshot for prompt injection.
pub(crate) fn resolve_requested_personas(
    data_root: &Path,
    requested: Option<&DiscussionRequestedPersonasWire>,
) -> Result<DiscussionAppliedPersonasWire, PersonaRegistryError> {
    let Some(req) = requested else {
        return Ok(DiscussionAppliedPersonasWire::default());
    };
    let a_id = normalize_optional_id(req.a.as_deref())?;
    let mod_id = normalize_optional_id(req.moderator.as_deref())?;
    let b_id = normalize_optional_id(req.b.as_deref())?;
    let triad_id = normalize_optional_id(req.triad_persona_id.as_deref())?;

    if a_id.is_none() && mod_id.is_none() && b_id.is_none() && triad_id.is_none() {
        return Ok(DiscussionAppliedPersonasWire::default());
    }

    let catalog = load_catalog(data_root)?;
    let mut triad_resolved = DiscussionAppliedPersonasWire::default();
    if let Some(ref tid) = triad_id {
        let triad = catalog.get(tid).ok_or(PersonaRegistryError::InvalidInput(
            "Requested triad persona was not found.",
        ))?;
        if !matches!(
            triad.role_scope,
            DiscussionPersonaRoleScope::Triad | DiscussionPersonaRoleScope::Pack
        ) {
            return Err(PersonaRegistryError::InvalidInput(
                "Requested triadPersonaId does not have roleScope = \"triad\" or \"pack\".",
            ));
        }
        let seats = triad
            .seats
            .as_ref()
            .ok_or(PersonaRegistryError::InvalidInput(
                "Triad persona is missing [seats] mapping.",
            ))?;
        triad_resolved.a = Some(resolve_triad_seat_entry(
            &catalog,
            tid,
            &triad.display_name,
            &seats.a,
            DiscussionParticipantRole::A,
            "참가자 A",
        )?);
        triad_resolved.moderator = Some(resolve_triad_seat_entry(
            &catalog,
            tid,
            &triad.display_name,
            &seats.moderator,
            DiscussionParticipantRole::Moderator,
            "중재자",
        )?);
        triad_resolved.b = Some(resolve_triad_seat_entry(
            &catalog,
            tid,
            &triad.display_name,
            &seats.b,
            DiscussionParticipantRole::B,
            "참가자 B",
        )?);
    }

    Ok(DiscussionAppliedPersonasWire {
        a: match resolve_single_seat(&catalog, a_id.as_deref(), DiscussionParticipantRole::A)? {
            Some(explicit) => Some(explicit),
            None => triad_resolved.a,
        },
        moderator: match resolve_single_seat(
            &catalog,
            mod_id.as_deref(),
            DiscussionParticipantRole::Moderator,
        )? {
            Some(explicit) => Some(explicit),
            None => triad_resolved.moderator,
        },
        b: match resolve_single_seat(&catalog, b_id.as_deref(), DiscussionParticipantRole::B)? {
            Some(explicit) => Some(explicit),
            None => triad_resolved.b,
        },
    })
}

fn resolve_triad_seat_entry(
    catalog: &BTreeMap<String, DiscussionPersonaItemWire>,
    triad_id: &str,
    triad_display_name: &str,
    seat_value: &str,
    seat_role: DiscussionParticipantRole,
    seat_label: &str,
) -> Result<DiscussionAppliedPersonaWire, PersonaRegistryError> {
    if let Some(target) = catalog.get(seat_value) {
        if !is_scope_compatible(target.role_scope, seat_role) {
            return Err(PersonaRegistryError::InvalidInput(
                "Triad [seats] references a persona with incompatible roleScope.",
            ));
        }
        if target.instructions.trim().is_empty() {
            return Err(PersonaRegistryError::InvalidInput(
                "Selected seat persona has empty instructions.",
            ));
        }
        return Ok(DiscussionAppliedPersonaWire {
            persona_id: target.persona_id.clone(),
            display_name: target.display_name.clone(),
            instructions: target.instructions.clone(),
        });
    }
    if validate_persona_id(seat_value).is_ok() {
        return Err(PersonaRegistryError::InvalidInput(
            "Triad [seats] references an unknown persona id.",
        ));
    }
    let instructions =
        validate_bounded_text(seat_value, MAX_PERSONA_INSTRUCTIONS_CHARS, "instructions")?;
    Ok(DiscussionAppliedPersonaWire {
        persona_id: format!("{triad_id}:{}", seat_role_slug(seat_role)),
        display_name: format!("{triad_display_name} · {seat_label}"),
        instructions,
    })
}

const fn seat_role_slug(role: DiscussionParticipantRole) -> &'static str {
    match role {
        DiscussionParticipantRole::A => "a",
        DiscussionParticipantRole::Moderator => "moderator",
        DiscussionParticipantRole::B => "b",
    }
}

fn resolve_single_seat(
    catalog: &BTreeMap<String, DiscussionPersonaItemWire>,
    persona_id: Option<&str>,
    seat_role: DiscussionParticipantRole,
) -> Result<Option<DiscussionAppliedPersonaWire>, PersonaRegistryError> {
    let Some(pid) = persona_id else {
        return Ok(None);
    };
    let item = catalog.get(pid).ok_or(PersonaRegistryError::InvalidInput(
        "Requested persona was not found.",
    ))?;
    if !is_scope_compatible(item.role_scope, seat_role) {
        return Err(PersonaRegistryError::InvalidInput(
            "Persona roleScope is incompatible with the target seat.",
        ));
    }
    if item.instructions.trim().is_empty() {
        return Err(PersonaRegistryError::InvalidInput(
            "Selected seat persona has empty instructions.",
        ));
    }
    Ok(Some(DiscussionAppliedPersonaWire {
        persona_id: item.persona_id.clone(),
        display_name: item.display_name.clone(),
        instructions: item.instructions.clone(),
    }))
}

fn validate_triad_seat_refs(
    catalog: &BTreeMap<String, DiscussionPersonaItemWire>,
    seats: &DiscussionTriadPersonaSeatsWire,
) -> Result<(), PersonaRegistryError> {
    for (seat_value, role) in [
        (seats.a.as_str(), DiscussionParticipantRole::A),
        (
            seats.moderator.as_str(),
            DiscussionParticipantRole::Moderator,
        ),
        (seats.b.as_str(), DiscussionParticipantRole::B),
    ] {
        if let Some(target) = catalog.get(seat_value) {
            if !is_scope_compatible(target.role_scope, role) {
                return Err(PersonaRegistryError::InvalidInput(
                    "Triad or pack [seats] references a persona with incompatible roleScope.",
                ));
            }
        } else if validate_persona_id(seat_value).is_ok() {
            return Err(PersonaRegistryError::InvalidInput(
                "Triad or pack [seats] references an unknown persona id.",
            ));
        } else {
            validate_bounded_text(seat_value, MAX_PERSONA_INSTRUCTIONS_CHARS, "instructions")?;
        }
    }
    for extra_ref in &seats.extra_debaters {
        let extra_id = validate_persona_id(extra_ref)?;
        let target = catalog
            .get(&extra_id)
            .ok_or(PersonaRegistryError::InvalidInput(
                "Pack [seats].extra_debaters references an unknown persona id.",
            ))?;
        if !is_debater_scope_compatible(target.role_scope) {
            return Err(PersonaRegistryError::InvalidInput(
                "Pack [seats].extra_debaters references a persona with incompatible roleScope.",
            ));
        }
    }
    Ok(())
}

const fn is_debater_scope_compatible(scope: DiscussionPersonaRoleScope) -> bool {
    matches!(
        scope,
        DiscussionPersonaRoleScope::Any
            | DiscussionPersonaRoleScope::Debater
            | DiscussionPersonaRoleScope::A
            | DiscussionPersonaRoleScope::B
    )
}

const fn is_scope_compatible(
    scope: DiscussionPersonaRoleScope,
    seat: DiscussionParticipantRole,
) -> bool {
    matches!(
        (scope, seat),
        (DiscussionPersonaRoleScope::Any, _)
            | (
                DiscussionPersonaRoleScope::Debater,
                DiscussionParticipantRole::A | DiscussionParticipantRole::B
            )
            | (DiscussionPersonaRoleScope::A, DiscussionParticipantRole::A)
            | (
                DiscussionPersonaRoleScope::Moderator,
                DiscussionParticipantRole::Moderator
            )
            | (DiscussionPersonaRoleScope::B, DiscussionParticipantRole::B)
    )
}

fn load_catalog(
    data_root: &Path,
) -> Result<BTreeMap<String, DiscussionPersonaItemWire>, PersonaRegistryError> {
    let mut catalog = BTreeMap::new();
    for raw_toml in BUILTIN_PERSONA_TOMLS {
        let raw = parse_raw_persona(raw_toml)?;
        let item = validate_raw_persona(raw, true, BUILTIN_UPDATED_AT_MS)?;
        catalog.insert(item.persona_id.clone(), item);
    }

    let personas_dir = personas_root(data_root)?;
    if !personas_dir.exists() {
        return Ok(catalog);
    }
    ensure_safe_dir_existing(&personas_dir)?;

    let entries = fs::read_dir(&personas_dir).map_err(|_| PersonaRegistryError::IoFailure)?;
    let mut seen = HashSet::new();
    for entry_res in entries {
        let Ok(entry) = entry_res else { continue };
        let path = entry.path();
        if path.extension().and_then(|ext| ext.to_str()) != Some("toml") {
            continue;
        }
        let Ok(meta) = fs::symlink_metadata(&path) else {
            continue;
        };
        if meta.file_type().is_symlink() || !meta.is_file() {
            continue;
        }
        let Ok(raw_text) = read_bounded_utf8(&path, MAX_PERSONA_BYTES) else {
            continue;
        };
        let Ok(raw) = parse_raw_persona(&raw_text) else {
            continue;
        };
        if is_builtin_id(&raw.id) || !seen.insert(raw.id.clone()) {
            continue;
        }
        let updated_at_ms = read_updated_at_ms(&path);
        if let Ok(item) = validate_raw_persona(raw, false, updated_at_ms) {
            catalog.insert(item.persona_id.clone(), item);
            if seen.len() >= MAX_CUSTOM_PERSONAS {
                break;
            }
        }
    }
    Ok(catalog)
}

fn parse_raw_persona(source: &str) -> Result<RawPersonaToml, PersonaRegistryError> {
    toml::from_str::<RawPersonaToml>(source).map_err(|_| {
        PersonaRegistryError::InvalidInput(
            "Persona TOML is malformed or contains unknown/missing fields.",
        )
    })
}

fn validate_raw_persona(
    raw: RawPersonaToml,
    built_in: bool,
    updated_at_ms: i64,
) -> Result<DiscussionPersonaItemWire, PersonaRegistryError> {
    if raw.schema_version != EXPECTED_PERSONA_SCHEMA_VERSION {
        return Err(PersonaRegistryError::InvalidInput(
            "Persona schema_version must be 1.",
        ));
    }
    let persona_id = validate_persona_id(&raw.id)?;
    let display_name = validate_bounded_text(&raw.display_name, 120, "display_name")?;
    let description = validate_bounded_text(&raw.description, 500, "description")?;
    let binding = validate_default_model_binding(&raw)?;
    let categories = normalize_persona_categories(raw.categories, raw.role_scope, built_in);

    match raw.role_scope {
        DiscussionPersonaRoleScope::Triad | DiscussionPersonaRoleScope::Pack => {
            let raw_seats = raw.seats.ok_or(PersonaRegistryError::InvalidInput(
                "Triad or pack persona must define [seats] with a, moderator, and b.",
            ))?;
            let seats = validate_pack_seats(&raw_seats)?;
            let pack_defaults = validate_pack_defaults(raw.pack_defaults.as_ref())?;
            let seat_configs = validate_pack_seat_configs(&raw.seat_configs, &seats)?;
            let instructions = validate_optional_pack_instructions(raw.instructions)?;
            Ok(DiscussionPersonaItemWire {
                persona_id,
                display_name,
                description,
                role_scope: raw.role_scope,
                categories,
                instructions,
                seats: Some(seats),
                default_profile: binding.profile,
                default_provider: binding.provider,
                default_model: binding.model,
                default_effect: binding.effect,
                pack_defaults,
                seat_configs,
                built_in,
                updated_at_ms,
            })
        }
        DiscussionPersonaRoleScope::Any
        | DiscussionPersonaRoleScope::Debater
        | DiscussionPersonaRoleScope::A
        | DiscussionPersonaRoleScope::Moderator
        | DiscussionPersonaRoleScope::B => {
            if raw.seats.is_some() {
                return Err(PersonaRegistryError::InvalidInput(
                    "Only role_scope = \"triad\" or \"pack\" may specify [seats].",
                ));
            }
            if raw.pack_defaults.is_some() || !raw.seat_configs.is_empty() {
                return Err(PersonaRegistryError::InvalidInput(
                    "Only role_scope = \"triad\" or \"pack\" may specify [pack_defaults] or [[seat_configs]].",
                ));
            }
            let raw_inst = raw.instructions.ok_or(PersonaRegistryError::InvalidInput(
                "Non-triad/non-pack persona must define non-empty instructions.",
            ))?;
            let instructions =
                validate_bounded_text(&raw_inst, MAX_PERSONA_INSTRUCTIONS_CHARS, "instructions")?;
            Ok(DiscussionPersonaItemWire {
                persona_id,
                display_name,
                description,
                role_scope: raw.role_scope,
                categories,
                instructions,
                seats: None,
                default_profile: binding.profile,
                default_provider: binding.provider,
                default_model: binding.model,
                default_effect: binding.effect,
                pack_defaults: None,
                seat_configs: Vec::new(),
                built_in,
                updated_at_ms,
            })
        }
    }
}

fn validate_optional_pack_instructions(
    raw_instructions: Option<String>,
) -> Result<String, PersonaRegistryError> {
    match raw_instructions {
        Some(raw_inst) => {
            let trimmed = raw_inst.trim().to_owned();
            if trimmed.chars().count() > MAX_PERSONA_INSTRUCTIONS_CHARS
                || trimmed.chars().any(|ch| ch == '\0')
            {
                return Err(PersonaRegistryError::InvalidInput(
                    "Persona instructions exceed bounds or contain NUL bytes.",
                ));
            }
            Ok(trimmed)
        }
        None => Ok(String::new()),
    }
}

struct ValidatedPersonaModelBinding {
    profile: Option<String>,
    provider: Option<String>,
    model: Option<String>,
    effect: Option<String>,
}

fn normalize_persona_categories(
    categories: Vec<String>,
    role_scope: DiscussionPersonaRoleScope,
    built_in: bool,
) -> Vec<String> {
    let cleaned: Vec<String> = categories
        .into_iter()
        .map(|c| c.trim().to_owned())
        .filter(|c| !c.is_empty() && c.chars().count() <= 64 && !c.contains('\0'))
        .take(8)
        .collect();
    if cleaned.is_empty() {
        if built_in {
            vec!["소프트웨어·아키텍처".to_owned()]
        } else if role_scope == DiscussionPersonaRoleScope::Moderator {
            vec!["범용·중재".to_owned()]
        } else {
            vec!["미분류".to_owned()]
        }
    } else {
        cleaned
    }
}

fn validate_optional_binding_token(
    raw: Option<&str>,
    max_chars: usize,
    err_msg: &'static str,
) -> Result<Option<String>, PersonaRegistryError> {
    let Some(value) = raw else {
        return Ok(None);
    };
    let trimmed = value.trim();
    if trimmed.is_empty()
        || trimmed.chars().count() > max_chars
        || trimmed.chars().any(char::is_control)
    {
        return Err(PersonaRegistryError::InvalidInput(err_msg));
    }
    Ok(Some(trimmed.to_owned()))
}

fn is_provider_model_compatible(provider: &str, model: &str) -> bool {
    let lower = model.to_ascii_lowercase();
    match provider {
        "codex" => {
            !lower.starts_with("claude-")
                && !lower.starts_with("gemini-")
                && !lower.starts_with("agy/")
        }
        "agy" => {
            lower.starts_with("claude-")
                || lower.starts_with("gemini-")
                || lower.starts_with("agy/claude-")
                || lower.starts_with("agy/gemini-")
        }
        "claude" => lower.starts_with("claude-"),
        _ => false,
    }
}

fn parse_runner_provider(provider: &str) -> Option<RunnerProvider> {
    match provider {
        "codex" => Some(RunnerProvider::Codex),
        "agy" => Some(RunnerProvider::Agy),
        "claude" => Some(RunnerProvider::Claude),
        _ => None,
    }
}

fn is_valid_effort_token(effect: &str) -> bool {
    matches!(
        effect,
        "minimal" | "low" | "medium" | "high" | "xhigh" | "ultra" | "extra" | "max" | "flash"
    )
}

fn validate_model_binding_fields(
    raw_profile: Option<&str>,
    raw_provider: Option<&str>,
    raw_model: Option<&str>,
    raw_effect: Option<&str>,
) -> Result<ValidatedPersonaModelBinding, PersonaRegistryError> {
    let profile = validate_optional_binding_token(
        raw_profile,
        128,
        "Persona default_profile must be 1..=128 non-control characters.",
    )?;
    let provider = validate_optional_binding_token(
        raw_provider,
        32,
        "Persona default_provider must be one of codex, agy, or claude.",
    )?
    .map(|value| value.to_ascii_lowercase());
    let model = validate_optional_binding_token(
        raw_model,
        128,
        "Persona default_model must be 1..=128 non-control characters.",
    )?;
    let effect = validate_optional_binding_token(
        raw_effect,
        64,
        "Persona default_effect must be a valid effort token.",
    )?
    .map(|value| value.to_ascii_lowercase());

    if profile.is_some() && model.is_some() {
        return Err(PersonaRegistryError::InvalidInput(
            "Persona cannot set both default_profile and default_model.",
        ));
    }
    if (provider.is_some() || effect.is_some()) && model.is_none() {
        return Err(PersonaRegistryError::InvalidInput(
            "Persona default_provider and default_effect require default_model.",
        ));
    }
    if let Some(ref provider_name) = provider
        && parse_runner_provider(provider_name).is_none()
    {
        return Err(PersonaRegistryError::InvalidInput(
            "Persona default_provider must be one of codex, agy, or claude.",
        ));
    }
    if let Some(ref model_id) = model {
        if heterarchy_orchestration_sessions::is_retired_model_id(model_id) {
            return Err(PersonaRegistryError::InvalidInput(
                "Persona default_model references a retired model.",
            ));
        }
        if let Some(ref provider_name) = provider
            && !is_provider_model_compatible(provider_name, model_id)
        {
            return Err(PersonaRegistryError::InvalidInput(
                "Persona default_model is incompatible with default_provider.",
            ));
        }
    }
    if let Some(ref effort) = effect
        && !is_valid_effort_token(effort)
    {
        return Err(PersonaRegistryError::InvalidInput(
            "Persona default_effect must be one of minimal, low, medium, high, xhigh, ultra, extra, max, or flash.",
        ));
    }

    Ok(ValidatedPersonaModelBinding {
        profile,
        provider,
        model,
        effect,
    })
}

fn validate_default_model_binding(
    raw: &RawPersonaToml,
) -> Result<ValidatedPersonaModelBinding, PersonaRegistryError> {
    validate_model_binding_fields(
        raw.default_profile.as_deref(),
        raw.default_provider.as_deref(),
        raw.default_model.as_deref(),
        raw.default_effect.as_deref(),
    )
}

fn validate_pack_defaults(
    raw_defaults: Option<&RawPackDefaultsToml>,
) -> Result<Option<DiscussionPackDefaultsWire>, PersonaRegistryError> {
    let Some(raw) = raw_defaults else {
        return Ok(None);
    };
    let moderator_prompt_id = validate_optional_binding_token(
        raw.moderator_prompt_id.as_deref(),
        64,
        "Pack [pack_defaults].moderator_prompt_id must be 1..=64 non-control characters.",
    )?;
    if let Some(max_rounds) = raw.max_rounds
        && !(MIN_PACK_MAX_ROUNDS..=MAX_PACK_MAX_ROUNDS).contains(&max_rounds)
    {
        return Err(PersonaRegistryError::InvalidInput(
            "Pack [pack_defaults].max_rounds must be between 2 and 6.",
        ));
    }
    if moderator_prompt_id.is_none() && raw.max_rounds.is_none() && raw.enable_web_search.is_none()
    {
        return Ok(None);
    }
    Ok(Some(DiscussionPackDefaultsWire {
        moderator_prompt_id,
        max_rounds: raw.max_rounds,
        enable_web_search: raw.enable_web_search,
    }))
}

fn validate_pack_seat_configs(
    raw_configs: &[RawPackSeatConfigToml],
    seats: &DiscussionTriadPersonaSeatsWire,
) -> Result<Vec<DiscussionPackSeatConfigWire>, PersonaRegistryError> {
    if raw_configs.len() > MAX_PACK_SEAT_CONFIGS {
        return Err(PersonaRegistryError::InvalidInput(
            "Pack [[seat_configs]] supports at most 9 entries.",
        ));
    }
    let mut seen_seats = HashSet::with_capacity(raw_configs.len());
    let mut validated = Vec::with_capacity(raw_configs.len());
    for raw_cfg in raw_configs {
        let cfg = validate_single_pack_seat_config(raw_cfg, seats)?;
        if !seen_seats.insert(cfg.seat.clone()) {
            return Err(PersonaRegistryError::InvalidInput(
                "Pack [[seat_configs]] cannot contain duplicate seat entries.",
            ));
        }
        validated.push(cfg);
    }
    Ok(validated)
}

fn resolve_pack_seat_slot<'a>(
    raw_seat: &str,
    seats: &'a DiscussionTriadPersonaSeatsWire,
) -> Result<(String, &'a str, bool), PersonaRegistryError> {
    let trimmed = raw_seat.trim();
    match trimmed {
        "moderator" => Ok((trimmed.to_owned(), seats.moderator.as_str(), true)),
        "a" => Ok((trimmed.to_owned(), seats.a.as_str(), false)),
        "b" => Ok((trimmed.to_owned(), seats.b.as_str(), false)),
        _ => {
            let Some(suffix) = trimmed.strip_prefix("extra_") else {
                return Err(PersonaRegistryError::InvalidInput(
                    "Pack [[seat_configs]].seat must be moderator, a, b, or extra_0..extra_5.",
                ));
            };
            let index = suffix.parse::<usize>().map_err(|_| {
                PersonaRegistryError::InvalidInput(
                    "Pack [[seat_configs]].seat must be moderator, a, b, or extra_0..extra_5.",
                )
            })?;
            if index >= MAX_EXTRA_PACK_DEBATERS || suffix != index.to_string() {
                return Err(PersonaRegistryError::InvalidInput(
                    "Pack [[seat_configs]].seat must be moderator, a, b, or extra_0..extra_5.",
                ));
            }
            let expected = seats.extra_debaters.get(index).ok_or(
                PersonaRegistryError::InvalidInput(
                    "Pack [[seat_configs]] references an extra seat beyond [seats].extra_debaters.",
                ),
            )?;
            Ok((trimmed.to_owned(), expected.as_str(), false))
        }
    }
}

fn validate_pack_skill_list(
    raw_skills: &[String],
    err_msg: &'static str,
) -> Result<Vec<String>, PersonaRegistryError> {
    if raw_skills.len() > MAX_PACK_SEAT_SKILLS {
        return Err(PersonaRegistryError::InvalidInput(err_msg));
    }
    let mut skills = Vec::with_capacity(raw_skills.len());
    for raw_skill in raw_skills {
        let trimmed = raw_skill.trim();
        if trimmed.is_empty()
            || trimmed.chars().count() > MAX_PACK_SKILL_CHARS
            || trimmed.chars().any(char::is_control)
        {
            return Err(PersonaRegistryError::InvalidInput(err_msg));
        }
        skills.push(trimmed.to_owned());
    }
    Ok(skills)
}

fn is_allowed_pack_assistant_model(provider: Option<&str>, model_id: &str) -> bool {
    if heterarchy_orchestration_sessions::is_retired_model_id(model_id) {
        return false;
    }
    if let Some(provider_name) = provider {
        let Some(runner_provider) = parse_runner_provider(provider_name) else {
            return false;
        };
        return is_provider_model_compatible(provider_name, model_id)
            && is_allowed_discussion_assistant_model(runner_provider, model_id);
    }
    [
        ("codex", RunnerProvider::Codex),
        ("agy", RunnerProvider::Agy),
        ("claude", RunnerProvider::Claude),
    ]
    .into_iter()
    .any(|(provider_name, runner_provider)| {
        is_provider_model_compatible(provider_name, model_id)
            && is_allowed_discussion_assistant_model(runner_provider, model_id)
    })
}

struct ValidatedSeatAssistantConfig {
    count: Option<u8>,
    provider: Option<String>,
    model_id: Option<String>,
    effect: Option<String>,
    skills: Vec<String>,
}

fn validate_seat_assistant_config(
    is_moderator: bool,
    raw: &RawPackSeatConfigToml,
) -> Result<ValidatedSeatAssistantConfig, PersonaRegistryError> {
    if let Some(count) = raw.assistant_count
        && count > MAX_DISCUSSION_ASSISTANTS_PER_SEAT
    {
        return Err(PersonaRegistryError::InvalidInput(
            "Pack [[seat_configs]].assistant_count must be between 0 and 3.",
        ));
    }
    let provider = validate_optional_binding_token(
        raw.assistant_provider.as_deref(),
        32,
        "Pack [[seat_configs]].assistant_provider must be one of codex, agy, or claude.",
    )?
    .map(|value| value.to_ascii_lowercase());
    let model_id = validate_optional_binding_token(
        raw.assistant_model_id.as_deref(),
        128,
        "Pack [[seat_configs]].assistant_model_id must be 1..=128 non-control characters.",
    )?;
    let effect = validate_optional_binding_token(
        raw.assistant_effect.as_deref(),
        64,
        "Pack [[seat_configs]].assistant_effect must be a valid effort token.",
    )?
    .map(|value| value.to_ascii_lowercase());
    let skills = validate_pack_skill_list(
        &raw.assistant_skills,
        "Pack [[seat_configs]].assistant_skills supports at most 16 non-empty entries (1..=200 chars).",
    )?;

    if is_moderator
        && (raw.assistant_count.is_some_and(|count| count > 0)
            || provider.is_some()
            || model_id.is_some()
            || effect.is_some()
            || !skills.is_empty())
    {
        return Err(PersonaRegistryError::InvalidInput(
            "Moderator seat in [[seat_configs]] cannot configure assistants or assistant skills.",
        ));
    }
    if (provider.is_some() || effect.is_some()) && model_id.is_none() {
        return Err(PersonaRegistryError::InvalidInput(
            "Pack [[seat_configs]] assistant_provider and assistant_effect require assistant_model_id.",
        ));
    }
    if let Some(ref provider_name) = provider
        && parse_runner_provider(provider_name).is_none()
    {
        return Err(PersonaRegistryError::InvalidInput(
            "Pack [[seat_configs]].assistant_provider must be one of codex, agy, or claude.",
        ));
    }
    if let Some(ref assistant_model) = model_id
        && !is_allowed_pack_assistant_model(provider.as_deref(), assistant_model)
    {
        return Err(PersonaRegistryError::InvalidInput(
            "Pack [[seat_configs]].assistant_model_id is not an allowed Discussion assistant model.",
        ));
    }
    if let Some(ref assistant_effect) = effect
        && !is_valid_effort_token(assistant_effect)
    {
        return Err(PersonaRegistryError::InvalidInput(
            "Pack [[seat_configs]].assistant_effect must be one of minimal, low, medium, high, xhigh, ultra, extra, max, or flash.",
        ));
    }

    Ok(ValidatedSeatAssistantConfig {
        count: raw.assistant_count,
        provider,
        model_id,
        effect,
        skills,
    })
}

fn validate_single_pack_seat_config(
    raw: &RawPackSeatConfigToml,
    seats: &DiscussionTriadPersonaSeatsWire,
) -> Result<DiscussionPackSeatConfigWire, PersonaRegistryError> {
    let (seat, expected_seat_value, is_moderator) = resolve_pack_seat_slot(&raw.seat, seats)?;
    let persona_id = match raw.persona_id.as_deref() {
        Some(raw_pid) => {
            let pid = validate_persona_id(raw_pid)?;
            if pid != expected_seat_value {
                return Err(PersonaRegistryError::InvalidInput(
                    "Pack [[seat_configs]].persona_id must match the corresponding [seats] persona ID.",
                ));
            }
            Some(pid)
        }
        None => None,
    };
    let model_binding = validate_model_binding_fields(
        raw.profile_id.as_deref(),
        raw.provider.as_deref(),
        raw.model_id.as_deref(),
        raw.effect.as_deref(),
    )?;
    let attached_skills = validate_pack_skill_list(
        &raw.attached_skills,
        "Pack [[seat_configs]].attached_skills supports at most 16 non-empty entries (1..=200 chars).",
    )?;
    let assistant = validate_seat_assistant_config(is_moderator, raw)?;

    Ok(DiscussionPackSeatConfigWire {
        seat,
        persona_id,
        profile_id: model_binding.profile,
        provider: model_binding.provider,
        model_id: model_binding.model,
        effect: model_binding.effect,
        attached_skills,
        assistant_count: assistant.count,
        assistant_provider: assistant.provider,
        assistant_model_id: assistant.model_id,
        assistant_effect: assistant.effect,
        assistant_skills: assistant.skills,
    })
}

fn validate_pack_seats(
    raw_seats: &RawTriadSeats,
) -> Result<DiscussionTriadPersonaSeatsWire, PersonaRegistryError> {
    if raw_seats.extra_debaters.len() > MAX_EXTRA_PACK_DEBATERS {
        return Err(PersonaRegistryError::InvalidInput(
            "Pack [seats].extra_debaters supports at most 6 entries (max 8 debaters total).",
        ));
    }
    let a = validate_bounded_text(&raw_seats.a, MAX_PERSONA_INSTRUCTIONS_CHARS, "seats.a")?;
    let moderator = validate_bounded_text(
        &raw_seats.moderator,
        MAX_PERSONA_INSTRUCTIONS_CHARS,
        "seats.moderator",
    )?;
    let b = validate_bounded_text(&raw_seats.b, MAX_PERSONA_INSTRUCTIONS_CHARS, "seats.b")?;
    let mut seen_debaters = HashSet::with_capacity(2 + raw_seats.extra_debaters.len());
    seen_debaters.insert(a.clone());
    if !seen_debaters.insert(b.clone()) {
        return Err(PersonaRegistryError::InvalidInput(
            "Pack [seats] cannot duplicate debater references across a, b, and extra_debaters.",
        ));
    }
    let mut extra_debaters = Vec::with_capacity(raw_seats.extra_debaters.len());
    for raw_extra in &raw_seats.extra_debaters {
        let extra = validate_bounded_text(
            raw_extra,
            MAX_PERSONA_INSTRUCTIONS_CHARS,
            "seats.extra_debaters",
        )?;
        if !seen_debaters.insert(extra.clone()) {
            return Err(PersonaRegistryError::InvalidInput(
                "Pack [seats] cannot duplicate debater references across a, b, and extra_debaters.",
            ));
        }
        extra_debaters.push(extra);
    }
    Ok(DiscussionTriadPersonaSeatsWire {
        a,
        moderator,
        b,
        extra_debaters,
    })
}

fn validate_persona_id(raw: &str) -> Result<String, PersonaRegistryError> {
    let trimmed = raw.trim();
    if trimmed.is_empty()
        || trimmed.len() > 64
        || !trimmed
            .chars()
            .next()
            .is_some_and(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit())
        || !trimmed
            .chars()
            .all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '-' || ch == '_')
    {
        return Err(PersonaRegistryError::InvalidInput(
            "Persona id must be 1..64 lowercase ASCII characters starting with [a-z0-9] using [a-z0-9_-].",
        ));
    }
    Ok(trimmed.to_owned())
}

fn normalize_optional_id(raw: Option<&str>) -> Result<Option<String>, PersonaRegistryError> {
    let Some(value) = raw else {
        return Ok(None);
    };
    let trimmed = value.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    validate_persona_id(trimmed).map(Some)
}

fn validate_bounded_text(
    raw: &str,
    max_chars: usize,
    field: &str,
) -> Result<String, PersonaRegistryError> {
    let trimmed = raw.trim().to_owned();
    if trimmed.is_empty() || trimmed.chars().count() > max_chars || trimmed.contains('\0') {
        return Err(match field {
            "display_name" => {
                PersonaRegistryError::InvalidInput("Persona display_name is empty or invalid.")
            }
            "description" => {
                PersonaRegistryError::InvalidInput("Persona description is empty or invalid.")
            }
            _ => PersonaRegistryError::InvalidInput("Persona instructions are empty or invalid."),
        });
    }
    Ok(trimmed)
}

fn validate_upload_file_name(raw: &str) -> Result<(), PersonaRegistryError> {
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(());
    }
    if trimmed.len() > 128
        || trimmed.contains('/')
        || trimmed.contains('\\')
        || trimmed.contains("..")
        || trimmed.chars().any(char::is_control)
        || !Path::new(trimmed)
            .extension()
            .is_some_and(|ext| ext.eq_ignore_ascii_case("toml"))
    {
        return Err(PersonaRegistryError::InvalidInput(
            "Persona fileName must be a clean .toml file name without path separators.",
        ));
    }
    Ok(())
}

fn is_builtin_id(id: &str) -> bool {
    matches!(
        id,
        "pragmatic-builder"
            | "security-redteam"
            | "rfc-chief-architect"
            | "triad-adversarial-audit"
            | "minimalist-refactor-guardian"
            | "concurrency-recovery-auditor"
            | "neutral-steering-chair"
            | "triad-minimal-vs-invariants"
            | "startup-strategist"
            | "customer-validator"
            | "business-finance-analyst"
            | "sales-growth-strategist"
            | "product-ops-architect"
            | "competitive-strategy-analyst"
            | "business-neutral-moderator"
    )
}

fn personas_root(data_root: &Path) -> Result<PathBuf, PersonaRegistryError> {
    if data_root.as_os_str().is_empty() {
        return Err(PersonaRegistryError::IoFailure);
    }
    ensure_safe_dir_existing(data_root)?;
    Ok(data_root.join(PERSONAS_DIR_NAME))
}

fn ensure_personas_dir(data_root: &Path) -> Result<PathBuf, PersonaRegistryError> {
    let dir = personas_root(data_root)?;
    if let Ok(meta) = fs::symlink_metadata(&dir) {
        if meta.file_type().is_symlink() || !meta.is_dir() {
            return Err(PersonaRegistryError::InvalidInput(
                "Personas directory path is symlinked or not a directory.",
            ));
        }
    } else {
        fs::create_dir_all(&dir).map_err(|_| PersonaRegistryError::IoFailure)?;
    }
    Ok(dir)
}

fn ensure_safe_dir_existing(path: &Path) -> Result<(), PersonaRegistryError> {
    let meta = fs::symlink_metadata(path).map_err(|_| PersonaRegistryError::IoFailure)?;
    if meta.file_type().is_symlink() || !meta.is_dir() {
        return Err(PersonaRegistryError::InvalidInput(
            "Persona directory is symlinked or not a directory.",
        ));
    }
    Ok(())
}

fn ensure_not_symlink_if_exists(path: &Path) -> Result<(), PersonaRegistryError> {
    if let Ok(meta) = fs::symlink_metadata(path)
        && (meta.file_type().is_symlink() || !meta.is_file())
    {
        return Err(PersonaRegistryError::InvalidInput(
            "Target persona file is symlinked or not a regular file.",
        ));
    }
    Ok(())
}

fn read_bounded_utf8(path: &Path, maximum: usize) -> Result<String, PersonaRegistryError> {
    let file = File::open(path).map_err(|_| PersonaRegistryError::IoFailure)?;
    let limit = u64::try_from(maximum)
        .ok()
        .and_then(|v| v.checked_add(1))
        .ok_or(PersonaRegistryError::IoFailure)?;
    let mut bytes = Vec::with_capacity(maximum.min(8192));
    file.take(limit)
        .read_to_end(&mut bytes)
        .map_err(|_| PersonaRegistryError::IoFailure)?;
    if bytes.len() > maximum {
        return Err(PersonaRegistryError::InvalidInput(
            "Persona file exceeds 32 KiB limit.",
        ));
    }
    String::from_utf8(bytes)
        .map_err(|_| PersonaRegistryError::InvalidInput("Persona file is not UTF-8."))
}

fn write_atomic_toml(
    personas_dir: &Path,
    target_path: &Path,
    content: &str,
) -> Result<(), PersonaRegistryError> {
    let tmp_path = personas_dir.join(format!(".tmp-persona-{}", Uuid::now_v7()));
    {
        let mut file = File::create(&tmp_path).map_err(|_| PersonaRegistryError::IoFailure)?;
        file.write_all(content.as_bytes())
            .map_err(|_| PersonaRegistryError::IoFailure)?;
        file.sync_all()
            .map_err(|_| PersonaRegistryError::IoFailure)?;
    }
    if let Err(_err) = fs::rename(&tmp_path, target_path) {
        let _ = fs::remove_file(&tmp_path);
        return Err(PersonaRegistryError::IoFailure);
    }
    Ok(())
}

fn read_updated_at_ms(path: &Path) -> i64 {
    fs::metadata(path)
        .ok()
        .and_then(|meta| meta.modified().ok())
        .and_then(|time| time.duration_since(UNIX_EPOCH).ok())
        .and_then(|elapsed| i64::try_from(elapsed.as_millis()).ok())
        .unwrap_or(BUILTIN_UPDATED_AT_MS)
}

#[cfg(test)]
mod tests {
    use std::error::Error;

    use super::*;

    type TestResult<T = ()> = Result<T, Box<dyn Error>>;

    struct TempDir(PathBuf);

    impl TempDir {
        fn create(label: &str) -> TestResult<Self> {
            let path = std::env::temp_dir().join(format!("{label}-{}", Uuid::now_v7()));
            fs::create_dir_all(&path)?;
            Ok(Self(path))
        }

        fn path(&self) -> &Path {
            &self.0
        }
    }

    impl Drop for TempDir {
        fn drop(&mut self) {
            let _ = fs::remove_dir_all(&self.0);
        }
    }

    #[test]
    #[allow(clippy::too_many_lines)]
    fn seeds_four_builtins_and_rejects_invalid_mutations() -> TestResult {
        let dir = TempDir::create("personas-contract")?;

        let seeded = list_personas(dir.path()).map_err(|err| format!("{err:?}"))?;
        assert_eq!(seeded.len(), 15);
        assert!(seeded.iter().all(|item| item.built_in));
        let ids: Vec<&str> = seeded.iter().map(|item| item.persona_id.as_str()).collect();
        for expected in [
            "pragmatic-builder",
            "security-redteam",
            "rfc-chief-architect",
            "triad-adversarial-audit",
            "minimalist-refactor-guardian",
            "concurrency-recovery-auditor",
            "neutral-steering-chair",
            "triad-minimal-vs-invariants",
            "startup-strategist",
            "customer-validator",
            "business-finance-analyst",
            "sales-growth-strategist",
            "product-ops-architect",
            "competitive-strategy-analyst",
            "business-neutral-moderator",
        ] {
            assert!(
                ids.contains(&expected),
                "missing built-in persona {expected}"
            );
        }
        let triad_resolved = resolve_requested_personas(
            dir.path(),
            Some(&DiscussionRequestedPersonasWire {
                a: None,
                moderator: None,
                b: None,
                triad_persona_id: Some("triad-minimal-vs-invariants".to_owned()),
            }),
        )
        .map_err(|err| format!("{err:?}"))?;
        assert_eq!(
            triad_resolved.a.as_ref().map(|p| p.persona_id.as_str()),
            Some("minimalist-refactor-guardian")
        );
        assert_eq!(
            triad_resolved
                .moderator
                .as_ref()
                .map(|p| p.persona_id.as_str()),
            Some("neutral-steering-chair")
        );
        assert_eq!(
            triad_resolved.b.as_ref().map(|p| p.persona_id.as_str()),
            Some("concurrency-recovery-auditor")
        );

        assert_eq!(
            delete_persona(dir.path(), "pragmatic-builder").err(),
            Some(PersonaRegistryError::InvalidInput(
                "Built-in personas cannot be deleted."
            ))
        );
        assert_eq!(
            upsert_persona(
                dir.path(),
                &UpsertDiscussionPersonaRequest {
                    file_name: None,
                    toml_content: r#"
schema_version = 1
id = "pragmatic-builder"
display_name = "Override"
description = "Nope"
role_scope = "any"
instructions = "Do not overwrite"
"#
                    .to_owned(),
                    overwrite: true,
                },
            )
            .err(),
            Some(PersonaRegistryError::InvalidInput(
                "Built-in personas cannot be overwritten."
            ))
        );
        assert_eq!(
            delete_persona(dir.path(), "missing-custom").err(),
            Some(PersonaRegistryError::NotFound)
        );
        assert!(matches!(
            upsert_persona(
                dir.path(),
                &UpsertDiscussionPersonaRequest {
                    file_name: None,
                    toml_content: r#"
schema_version = 1
id = "bad-unknown"
display_name = "Bad"
description = "Desc"
role_scope = "any"
instructions = "Valid"
unexpected = true
"#
                    .to_owned(),
                    overwrite: false,
                },
            ),
            Err(PersonaRegistryError::InvalidInput(_))
        ));
        assert!(matches!(
            upsert_persona(
                dir.path(),
                &UpsertDiscussionPersonaRequest {
                    file_name: None,
                    toml_content: format!(
                        "schema_version = 1\nid = \"huge\"\ndisplay_name = \"H\"\ndescription = \"D\"\nrole_scope = \"any\"\ninstructions = \"{}\"\n",
                        "x".repeat(MAX_PERSONA_BYTES + 1)
                    ),
                    overwrite: false,
                },
            ),
            Err(PersonaRegistryError::InvalidInput(_))
        ));
        assert!(matches!(
            upsert_persona(
                dir.path(),
                &UpsertDiscussionPersonaRequest {
                    file_name: Some("../escape.toml".to_owned()),
                    toml_content: r#"
schema_version = 1
id = "safe-id"
display_name = "Safe"
description = "Desc"
role_scope = "any"
instructions = "Valid"
"#
                    .to_owned(),
                    overwrite: false,
                },
            ),
            Err(PersonaRegistryError::InvalidInput(_))
        ));
        Ok(())
    }

    #[test]
    fn custom_persona_upsert_scope_resolution_and_delete() -> TestResult {
        let dir = TempDir::create("personas-custom-resolve")?;
        let custom = upsert_persona(
            dir.path(),
            &UpsertDiscussionPersonaRequest {
                file_name: Some("perf-hawk.toml".to_owned()),
                toml_content: r#"
schema_version = 1
id = "perf-hawk"
display_name = "성능 프로파일러"
description = "할당·락 경합·P99 지연을 분석합니다."
role_scope = "b"
instructions = "모든 경로의 O(N) 스캔과 불필요한 clone/allocation을 지적하라."
"#
                .to_owned(),
                overwrite: false,
            },
        )
        .map_err(|err| format!("{err:?}"))?;
        assert!(!custom.built_in);
        assert_eq!(custom.role_scope, DiscussionPersonaRoleScope::B);

        // Duplicate custom persona ID overwrite must fail closed when overwrite == false.
        assert_eq!(
            upsert_persona(
                dir.path(),
                &UpsertDiscussionPersonaRequest {
                    file_name: Some("perf-hawk.toml".to_owned()),
                    toml_content: r#"
schema_version = 1
id = "perf-hawk"
display_name = "덮어쓰기 시도"
description = "중복 ID 덮어쓰기 차단 확인"
role_scope = "debater"
instructions = "기존 페르소나를 덮어쓰지 않아야 한다."
"#
                    .to_owned(),
                    overwrite: false,
                },
            )
            .err(),
            Some(PersonaRegistryError::InvalidInput(
                "Persona ID already exists; existing personas cannot be overwritten."
            ))
        );

        // Role scope mismatch on seat A must fail.
        assert!(matches!(
            resolve_requested_personas(
                dir.path(),
                Some(&DiscussionRequestedPersonasWire {
                    a: Some("perf-hawk".to_owned()),
                    moderator: None,
                    b: None,
                    triad_persona_id: None,
                }),
            ),
            Err(PersonaRegistryError::InvalidInput(_))
        ));

        // Triad + explicit B override resolves cleanly.
        let resolved = resolve_requested_personas(
            dir.path(),
            Some(&DiscussionRequestedPersonasWire {
                a: None,
                moderator: None,
                b: Some("perf-hawk".to_owned()),
                triad_persona_id: Some("triad-adversarial-audit".to_owned()),
            }),
        )
        .map_err(|err| format!("{err:?}"))?;
        assert_eq!(
            resolved.a.as_ref().map(|p| p.persona_id.as_str()),
            Some("pragmatic-builder")
        );
        assert_eq!(
            resolved.moderator.as_ref().map(|p| p.persona_id.as_str()),
            Some("rfc-chief-architect")
        );
        assert_eq!(
            resolved.b.as_ref().map(|p| p.persona_id.as_str()),
            Some("perf-hawk")
        );

        assert_inline_triad_persona_resolves(dir.path())?;

        let deleted = delete_persona(dir.path(), "perf-hawk").map_err(|err| format!("{err:?}"))?;
        assert!(deleted.deleted);
        assert_eq!(
            delete_persona(dir.path(), "perf-hawk").err(),
            Some(PersonaRegistryError::NotFound)
        );
        Ok(())
    }

    fn assert_inline_triad_persona_resolves(dir: &Path) -> TestResult {
        upsert_persona(
            dir,
            &UpsertDiscussionPersonaRequest {
                file_name: Some("custom-triad-pack.toml".to_owned()),
                toml_content: r#"
schema_version = 1
id = "custom-triad-pack"
display_name = "맞춤 3인 세트"
description = "한 파일에 A·중재·B 프롬프트를 직접 정의한 세트"
role_scope = "triad"

[seats]
a = "당신은 참가자 A로서 단순성과 명확성을 최우선으로 제안한다."
moderator = "당신은 중재자로서 핵심 쟁점과 결론을 도출한다."
b = "당신은 참가자 B로서 실패 모드와 보안 경계를 감사한다."
"#
                .to_owned(),
                overwrite: false,
            },
        )
        .map_err(|err| format!("{err:?}"))?;
        let inline_resolved = resolve_requested_personas(
            dir,
            Some(&DiscussionRequestedPersonasWire {
                a: None,
                moderator: None,
                b: None,
                triad_persona_id: Some("custom-triad-pack".to_owned()),
            }),
        )
        .map_err(|err| format!("{err:?}"))?;
        assert_eq!(
            inline_resolved.a.as_ref().map(|p| p.persona_id.as_str()),
            Some("custom-triad-pack:a")
        );
        assert!(
            inline_resolved
                .moderator
                .as_ref()
                .is_some_and(|p| p.instructions.contains("중재자"))
        );
        Ok(())
    }

    #[cfg(unix)]
    #[test]
    fn rejects_symlinked_persona_file_and_directory() -> TestResult {
        let dir = TempDir::create("personas-symlink")?;
        let target = dir.path().join("outside.toml");
        fs::write(
            &target,
            r#"
schema_version = 1
id = "symlinked"
display_name = "Symlink"
description = "Desc"
role_scope = "any"
instructions = "Should never load"
"#,
        )?;
        let personas_dir = dir.path().join("personas");
        fs::create_dir_all(&personas_dir)?;
        std::os::unix::fs::symlink(&target, personas_dir.join("symlinked.toml"))?;

        assert!(matches!(
            delete_persona(dir.path(), "symlinked"),
            Err(PersonaRegistryError::InvalidInput(_))
        ));
        // Symlinked file must also not appear in catalog.
        let items = list_personas(dir.path()).map_err(|err| format!("{err:?}"))?;
        assert!(items.iter().all(|item| item.persona_id != "symlinked"));
        Ok(())
    }

    #[test]
    fn multi_debater_pack_upserts_roundtrips_and_rejects_invalid_extra_debaters() -> TestResult {
        let dir = TempDir::create("personas-pack-6")?;
        let pack_toml = r#"
schema_version = 1
id = "pack-six-debaters-test"
display_name = "6인 종합 팩"
description = "6인 토론 테스트 팩"
role_scope = "pack"
categories = ["창업·비즈니스"]
instructions = "각 좌석의 전문 관점을 적용한다."

[seats]
a = "startup-strategist"
moderator = "business-neutral-moderator"
b = "customer-validator"
extra_debaters = [
  "business-finance-analyst",
  "sales-growth-strategist",
  "product-ops-architect",
  "competitive-strategy-analyst",
]
"#;
        let created = upsert_persona(
            dir.path(),
            &UpsertDiscussionPersonaRequest {
                file_name: Some("pack-six-debaters-test.toml".to_owned()),
                toml_content: pack_toml.to_owned(),
                overwrite: false,
            },
        )
        .map_err(|err| format!("{err:?}"))?;
        assert_eq!(created.role_scope, DiscussionPersonaRoleScope::Pack);
        let created_json = serde_json::to_value(&created)?;
        assert_eq!(
            created_json["seats"]["extraDebaters"],
            serde_json::json!([
                "business-finance-analyst",
                "sales-growth-strategist",
                "product-ops-architect",
                "competitive-strategy-analyst"
            ])
        );

        let listed = list_personas(dir.path()).map_err(|err| format!("{err:?}"))?;
        let reloaded = listed
            .iter()
            .find(|item| item.persona_id == "pack-six-debaters-test")
            .ok_or("missing persisted 6-debater pack")?;
        assert_eq!(
            reloaded.seats.as_ref().map(|s| s.extra_debaters.len()),
            Some(4)
        );
        // Standard 2-debater packs omit empty extraDebaters in wire JSON.
        let triad = listed
            .iter()
            .find(|item| item.persona_id == "triad-adversarial-audit")
            .ok_or("missing builtin triad")?;
        assert!(
            serde_json::to_value(triad)?["seats"]
                .get("extraDebaters")
                .is_none()
        );

        // Pack role_scope also resolves cleanly via triadPersonaId.
        let resolved = resolve_requested_personas(
            dir.path(),
            Some(&DiscussionRequestedPersonasWire {
                a: None,
                moderator: None,
                b: None,
                triad_persona_id: Some("pack-six-debaters-test".to_owned()),
            }),
        )
        .map_err(|err| format!("{err:?}"))?;
        assert_eq!(
            resolved.a.as_ref().map(|p| p.persona_id.as_str()),
            Some("startup-strategist")
        );

        assert_invalid_extra_debaters_rejected(dir.path());
        Ok(())
    }

    fn assert_invalid_extra_debaters_rejected(dir: &Path) {
        for bad_extra in [
            r#"["business-finance-analyst","sales-growth-strategist","product-ops-architect","competitive-strategy-analyst","pragmatic-builder","security-redteam","minimalist-refactor-guardian"]"#,
            r#"["business-neutral-moderator"]"#,
            r#"["nonexistent-persona-id"]"#,
            r#"["startup-strategist"]"#,
            r#"["business-finance-analyst","business-finance-analyst"]"#,
            r#"[""]"#,
        ] {
            let bad_toml = format!(
                "schema_version = 1\nid = \"bad-pack\"\ndisplay_name = \"Bad\"\ndescription = \"Bad\"\nrole_scope = \"pack\"\n[seats]\na = \"startup-strategist\"\nmoderator = \"business-neutral-moderator\"\nb = \"customer-validator\"\nextra_debaters = {bad_extra}\n"
            );
            assert!(
                upsert_persona(
                    dir,
                    &UpsertDiscussionPersonaRequest {
                        file_name: None,
                        toml_content: bad_toml,
                        overwrite: false,
                    },
                )
                .is_err(),
                "expected rejection for extra_debaters = {bad_extra}"
            );
        }
    }

    #[test]
    fn persona_default_model_and_profile_binding_roundtrips_and_fails_closed() -> TestResult {
        let dir = TempDir::create("personas-default-bindings")?;
        let profile_toml = r#"
schema_version = 1
id = "profile-bound-debater"
display_name = "프로파일 연결 토론자"
description = "특정 AgentProfile을 기본 모델로 지정합니다."
role_scope = "debater"
default_profile = "arch-reviewer-v1"
instructions = "프로파일 기준 모델로 아키텍처를 검토한다."
"#;
        let created_profile = upsert_persona(
            dir.path(),
            &UpsertDiscussionPersonaRequest {
                file_name: Some("profile-bound-debater.toml".to_owned()),
                toml_content: profile_toml.to_owned(),
                overwrite: false,
            },
        )
        .map_err(|err| format!("{err:?}"))?;
        let profile_json = serde_json::to_value(&created_profile)?;
        assert_eq!(profile_json["defaultProfile"], "arch-reviewer-v1");
        assert!(profile_json.get("defaultModel").is_none());
        assert!(profile_json.get("defaultProvider").is_none());
        assert!(profile_json.get("defaultEffect").is_none());

        let direct_toml = r#"
schema_version = 1
id = "direct-model-debater"
display_name = "직접 모델 토론자"
description = "Claude Code Opus 5.5를 기본 모델로 지정합니다."
role_scope = "debater"
default_provider = "claude"
default_model = "claude-opus-5-5"
default_effect = "high"
instructions = "직접 지정된 모델로 검증한다."
"#;
        let created_direct = upsert_persona(
            dir.path(),
            &UpsertDiscussionPersonaRequest {
                file_name: Some("direct-model-debater.toml".to_owned()),
                toml_content: direct_toml.to_owned(),
                overwrite: false,
            },
        )
        .map_err(|err| format!("{err:?}"))?;
        let direct_json = serde_json::to_value(&created_direct)?;
        assert!(direct_json.get("defaultProfile").is_none());
        assert_eq!(direct_json["defaultProvider"], "claude");
        assert_eq!(direct_json["defaultModel"], "claude-opus-5-5");
        assert_eq!(direct_json["defaultEffect"], "high");

        let listed = list_personas(dir.path()).map_err(|err| format!("{err:?}"))?;
        assert_eq!(
            listed
                .iter()
                .find(|p| p.persona_id == "profile-bound-debater")
                .and_then(|p| p.default_profile.as_deref()),
            Some("arch-reviewer-v1")
        );
        assert_eq!(
            listed
                .iter()
                .find(|p| p.persona_id == "direct-model-debater")
                .and_then(|p| p.default_model.as_deref()),
            Some("claude-opus-5-5")
        );

        assert_invalid_default_model_bindings_rejected(dir.path());
        Ok(())
    }

    fn assert_invalid_default_model_bindings_rejected(dir: &Path) {
        for bad_fields in [
            "default_profile = \"p1\"\ndefault_model = \"claude-opus-5-5\"",
            "default_effect = \"high\"",
            "default_provider = \"claude\"",
            "default_provider = \"openai\"\ndefault_model = \"gpt-6.1-sol\"",
            "default_model = \"gpt-5.6-sol\"",
            "default_model = \"gemini-3.8-flash\"",
            "default_provider = \"codex\"\ndefault_model = \"claude-opus-5-5\"",
            "default_provider = \"agy\"\ndefault_model = \"gpt-6.1-sol\"",
            "default_provider = \"claude\"\ndefault_model = \"agy/claude-opus-5-5\"",
            "default_model = \"claude-opus-5-5\"\ndefault_effect = \"turbo\"",
        ] {
            let toml = format!(
                "schema_version = 1\nid = \"bad-binding\"\ndisplay_name = \"Bad\"\ndescription = \"Bad\"\nrole_scope = \"debater\"\n{bad_fields}\ninstructions = \"Reject me\"\n"
            );
            assert!(
                upsert_persona(
                    dir,
                    &UpsertDiscussionPersonaRequest {
                        file_name: None,
                        toml_content: toml,
                        overwrite: false,
                    },
                )
                .is_err(),
                "expected rejection for binding fields:\n{bad_fields}"
            );
        }
    }

    const FULL_PRESET_PACK_TOML: &str = r#"
schema_version = 1
id = "pack-full-preset-six"
display_name = "6인 풀셋 창업 위원회"
description = "좌석별 모델·프로파일·조수·스킬과 기본 진행 규약을 모두 저장한 팩"
role_scope = "pack"
categories = ["창업·비즈니스"]
instructions = "모든 좌석이 저장된 모델과 스킬로 토론을 수행한다."

[seats]
a = "startup-strategist"
moderator = "business-neutral-moderator"
b = "customer-validator"
extra_debaters = [
  "business-finance-analyst",
  "sales-growth-strategist",
  "product-ops-architect",
  "competitive-strategy-analyst",
]

[pack_defaults]
moderator_prompt_id = "neutral-business-moderator"
max_rounds = 4
enable_web_search = true

[[seat_configs]]
seat = "moderator"
persona_id = "business-neutral-moderator"
provider = "claude"
model_id = "claude-opus-5-5"
effect = "high"
attached_skills = ["discussion-neutral-moderator"]
assistant_count = 0

[[seat_configs]]
seat = "a"
persona_id = "startup-strategist"
profile_id = "founder-profile-v1"
attached_skills = ["analyze", "plan"]
assistant_count = 2
assistant_provider = "claude"
assistant_model_id = "claude-haiku-5-5"
assistant_effect = "medium"
assistant_skills = ["deepsearch"]

[[seat_configs]]
seat = "b"
persona_id = "customer-validator"
provider = "codex"
model_id = "gpt-6.1-sol"
effect = "xhigh"
assistant_count = 1
assistant_model_id = "gpt-6.1-terra"

[[seat_configs]]
seat = "extra_0"
persona_id = "business-finance-analyst"
provider = "agy"
model_id = "gemini-4-carbon"
effect = "high"
assistant_count = 1
assistant_provider = "agy"
assistant_model_id = "gemini-4-hydrogen"
assistant_effect = "high"

[[seat_configs]]
seat = "extra_3"
persona_id = "competitive-strategy-analyst"
provider = "claude"
model_id = "claude-sonnet-5-5"
effect = "medium"
"#;

    #[test]
    fn pack_defaults_and_seat_configs_roundtrip_and_fail_closed() -> TestResult {
        let dir = TempDir::create("personas-pack-full-preset")?;
        let created = upsert_persona(
            dir.path(),
            &UpsertDiscussionPersonaRequest {
                file_name: Some("pack-full-preset-six.toml".to_owned()),
                toml_content: FULL_PRESET_PACK_TOML.to_owned(),
                overwrite: false,
            },
        )
        .map_err(|err| format!("{err:?}"))?;
        let created_json = serde_json::to_value(&created)?;
        assert_eq!(
            created_json["packDefaults"]["moderatorPromptId"],
            "neutral-business-moderator"
        );
        assert_eq!(created_json["packDefaults"]["maxRounds"], 4);
        assert_eq!(created_json["packDefaults"]["enableWebSearch"], true);
        assert_eq!(created.seat_configs.len(), 5);
        assert_eq!(
            created_json["seatConfigs"][1]["profileId"],
            "founder-profile-v1"
        );
        assert_eq!(
            created_json["seatConfigs"][1]["assistantModelId"],
            "claude-haiku-5-5"
        );
        assert_eq!(
            created_json["seatConfigs"][1]["assistantSkills"],
            serde_json::json!(["deepsearch"])
        );

        let listed = list_personas(dir.path()).map_err(|err| format!("{err:?}"))?;
        let reloaded = listed
            .iter()
            .find(|item| item.persona_id == "pack-full-preset-six")
            .ok_or("missing persisted full preset pack")?;
        assert_eq!(reloaded.pack_defaults, created.pack_defaults);
        assert_eq!(reloaded.seat_configs, created.seat_configs);
        // Legacy built-in packs omit packDefaults and seatConfigs on wire.
        let builtin = listed
            .iter()
            .find(|item| item.persona_id == "triad-adversarial-audit")
            .ok_or("missing builtin triad")?;
        let builtin_json = serde_json::to_value(builtin)?;
        assert!(builtin_json.get("packDefaults").is_none());
        assert!(builtin_json.get("seatConfigs").is_none());

        assert_custom_pack_overwrite_contract(dir.path())?;
        assert_invalid_pack_configs_rejected(dir.path());
        Ok(())
    }

    fn assert_custom_pack_overwrite_contract(dir: &Path) -> TestResult {
        let updated_toml = FULL_PRESET_PACK_TOML
            .replace("6인 풀셋 창업 위원회", "6인 풀셋 창업 위원회 (개정판)")
            .replace("max_rounds = 4", "max_rounds = 5")
            .replace("enable_web_search = true", "enable_web_search = false");
        // Default overwrite = false remains fail-closed on duplicate custom ID.
        assert_eq!(
            upsert_persona(
                dir,
                &UpsertDiscussionPersonaRequest {
                    file_name: Some("pack-full-preset-six.toml".to_owned()),
                    toml_content: updated_toml.clone(),
                    overwrite: false,
                },
            )
            .err(),
            Some(PersonaRegistryError::InvalidInput(
                "Persona ID already exists; existing personas cannot be overwritten."
            ))
        );
        // Explicit overwrite = true atomically updates existing custom pack in place.
        let updated = upsert_persona(
            dir,
            &UpsertDiscussionPersonaRequest {
                file_name: Some("pack-full-preset-six.toml".to_owned()),
                toml_content: updated_toml,
                overwrite: true,
            },
        )
        .map_err(|err| format!("{err:?}"))?;
        assert_eq!(updated.display_name, "6인 풀셋 창업 위원회 (개정판)");
        assert_eq!(
            updated.pack_defaults.as_ref().and_then(|d| d.max_rounds),
            Some(5)
        );
        assert_eq!(
            updated
                .pack_defaults
                .as_ref()
                .and_then(|d| d.enable_web_search),
            Some(false)
        );
        let listed = list_personas(dir).map_err(|err| format!("{err:?}"))?;
        let persisted = listed
            .iter()
            .find(|item| item.persona_id == "pack-full-preset-six")
            .ok_or("missing overwritten pack")?;
        assert_eq!(persisted.display_name, "6인 풀셋 창업 위원회 (개정판)");
        assert_eq!(
            persisted.pack_defaults.as_ref().and_then(|d| d.max_rounds),
            Some(5)
        );
        Ok(())
    }

    fn assert_invalid_pack_configs_rejected(dir: &Path) {
        let pack_header = "schema_version = 1\nid = \"bad-pack-cfg\"\ndisplay_name = \"Bad\"\ndescription = \"Bad\"\nrole_scope = \"pack\"\n[seats]\na = \"startup-strategist\"\nmoderator = \"business-neutral-moderator\"\nb = \"customer-validator\"\nextra_debaters = [\"business-finance-analyst\"]\n";
        let cases = [
            // Non-pack persona cannot define [pack_defaults] or [[seat_configs]].
            "schema_version = 1\nid = \"bad-nonpack-defaults\"\ndisplay_name = \"Bad\"\ndescription = \"Bad\"\nrole_scope = \"debater\"\ninstructions = \"hi\"\n[pack_defaults]\nmax_rounds = 3\n".to_owned(),
            "schema_version = 1\nid = \"bad-nonpack-seats\"\ndisplay_name = \"Bad\"\ndescription = \"Bad\"\nrole_scope = \"debater\"\ninstructions = \"hi\"\n[[seat_configs]]\nseat = \"a\"\n".to_owned(),
            // max_rounds out of 2..=6.
            format!("{pack_header}[pack_defaults]\nmax_rounds = 1\n"),
            format!("{pack_header}[pack_defaults]\nmax_rounds = 7\n"),
            // Moderator with assistant_count > 0 or assistant_skills.
            format!("{pack_header}[[seat_configs]]\nseat = \"moderator\"\nassistant_count = 1\n"),
            format!("{pack_header}[[seat_configs]]\nseat = \"moderator\"\nassistant_count = 0\nassistant_skills = [\"deepsearch\"]\n"),
            // Disallowed assistant model & assistant_count > 3.
            format!("{pack_header}[[seat_configs]]\nseat = \"a\"\nassistant_provider = \"claude\"\nassistant_model_id = \"claude-opus-5-5\"\n"),
            format!("{pack_header}[[seat_configs]]\nseat = \"a\"\nassistant_model_id = \"gpt-6.1-sol\"\n"),
            format!("{pack_header}[[seat_configs]]\nseat = \"a\"\nassistant_provider = \"claude\"\n"),
            format!("{pack_header}[[seat_configs]]\nseat = \"a\"\nassistant_count = 4\n"),
            // profile_id + model_id conflict in seat_configs.
            format!("{pack_header}[[seat_configs]]\nseat = \"a\"\nprofile_id = \"p1\"\nmodel_id = \"gpt-6.1-sol\"\n"),
            // Duplicate seat key.
            format!("{pack_header}[[seat_configs]]\nseat = \"a\"\nmodel_id = \"gpt-6.1-sol\"\n[[seat_configs]]\nseat = \"a\"\nmodel_id = \"claude-opus-5-5\"\n"),
            // extra_1 beyond extra_debaters.len() == 1, unknown seat, mismatched persona_id.
            format!("{pack_header}[[seat_configs]]\nseat = \"extra_1\"\n"),
            format!("{pack_header}[[seat_configs]]\nseat = \"extra_6\"\n"),
            format!("{pack_header}[[seat_configs]]\nseat = \"a\"\npersona_id = \"customer-validator\"\n"),
        ];
        for (idx, bad_toml) in cases.into_iter().enumerate() {
            assert!(
                upsert_persona(
                    dir,
                    &UpsertDiscussionPersonaRequest {
                        file_name: None,
                        toml_content: bad_toml,
                        overwrite: false,
                    },
                )
                .is_err(),
                "expected rejection for invalid pack config case #{idx}"
            );
        }
    }
}
