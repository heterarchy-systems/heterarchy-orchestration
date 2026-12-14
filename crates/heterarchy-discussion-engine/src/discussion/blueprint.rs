//! Typed G1 DAG blueprint handoff contracts, parallel write-scope disjointness validation,
//! deterministic fallback synthesis, and 3-axis preflight goal-coverage evaluation.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt;

use heterarchy_orchestration_runtime::execution_supervisor::RunnerProvider;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use super::wire::{DiscussionModelsWire, DiscussionSeatSpecWire, DiscussionSessionResponse};

pub const MAX_BLUEPRINT_SLICES: usize = 24;
pub const MAX_BLUEPRINT_ROSTER_SLOTS: usize = 12;
pub const MAX_BLUEPRINT_SLICE_ID_CHARS: usize = 64;
pub const MAX_BLUEPRINT_TITLE_CHARS: usize = 160;
pub const MAX_BLUEPRINT_OBJECTIVE_CHARS: usize = 8_000;
pub const MAX_BLUEPRINT_WRITE_FILES: usize = 64;
pub const MAX_BLUEPRINT_ACCEPTANCE_CRITERIA: usize = 12;
pub const MAX_BLUEPRINT_CRITERION_TEXT_CHARS: usize = 400;
pub const MAX_BLUEPRINT_WAVE_INDEX: u8 = 32;
pub const MIN_CONVERGENCE_ROUNDS: u8 = 1;
pub const MAX_CONVERGENCE_ROUNDS: u8 = 12;
pub const DEFAULT_CONVERGENCE_ROUNDS: u8 = 3;
pub const MAX_PREFLIGHT_GOAL_CHARS: usize = 32_000;
pub const MAX_PREFLIGHT_ANSWERS: usize = 6;
pub const MAX_PREFLIGHT_ANSWER_CHARS: usize = 2_000;

/// Closed 6-role slice role accepted by `DagBlueprintHandoffWire.slices`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum BlueprintSliceRole {
    Coordinator,
    Researcher,
    Worker,
    Reviewer,
    Verifier,
    Synthesizer,
    Helper,
}

impl BlueprintSliceRole {
    /// Returns `true` when this slice role must not declare repository `writeFiles`.
    #[must_use]
    pub const fn is_read_only(self) -> bool {
        matches!(
            self,
            Self::Coordinator
                | Self::Researcher
                | Self::Reviewer
                | Self::Verifier
                | Self::Synthesizer
        )
    }

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Coordinator => "COORDINATOR",
            Self::Researcher => "RESEARCHER",
            Self::Worker => "WORKER",
            Self::Reviewer => "REVIEWER",
            Self::Verifier => "VERIFIER",
            Self::Synthesizer => "SYNTHESIZER",
            Self::Helper => "HELPER",
        }
    }
}

/// Closed role accepted by `recommendedRoster` (matching Gateway `ConsoleLaunchAgentSlotSchema`).
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum BlueprintRosterRole {
    Coordinator,
    Researcher,
    Worker,
    Reviewer,
    Verifier,
    Synthesizer,
    LeaderCandidate,
}

impl BlueprintRosterRole {
    /// Returns `true` when this roster slot role is read-only and cannot own `writeFiles`.
    #[must_use]
    pub const fn is_read_only(self) -> bool {
        matches!(
            self,
            Self::Coordinator
                | Self::Researcher
                | Self::Reviewer
                | Self::Verifier
                | Self::Synthesizer
        )
    }

    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::Coordinator => "COORDINATOR",
            Self::Researcher => "RESEARCHER",
            Self::Worker => "WORKER",
            Self::Reviewer => "REVIEWER",
            Self::Verifier => "VERIFIER",
            Self::Synthesizer => "SYNTHESIZER",
            Self::LeaderCandidate => "LEADER_CANDIDATE",
        }
    }
}

/// Closed CLI provider accepted by `recommendedRoster` slots.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum BlueprintRosterProvider {
    Codex,
    Agy,
    Claude,
    Auto,
}

impl From<RunnerProvider> for BlueprintRosterProvider {
    fn from(value: RunnerProvider) -> Self {
        match value {
            RunnerProvider::Codex => Self::Codex,
            RunnerProvider::Agy => Self::Agy,
            RunnerProvider::Claude => Self::Claude,
        }
    }
}

/// Closed G2 task-lane routing recommendation carried by typed blueprints and coverage preflight.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum BlueprintTaskLane {
    DeepArchitecture,
    VisualUi,
    QuickFix,
    SecurityAudit,
    ResearchSynthesis,
}

/// One node-scoped acceptance criterion item inside a typed DAG blueprint or preflight output.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BlueprintAcceptanceCriterionWire {
    pub id: String,
    pub text: String,
}

/// Bounded `Worker <-> Reviewer -> Verifier` convergence loop spec carried on `DagBlueprintHandoffWire`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BlueprintConvergenceLoopSpecWire {
    pub max_rounds: u8,
    #[serde(default = "default_true")]
    pub require_reviewer_gate: bool,
}

impl Default for BlueprintConvergenceLoopSpecWire {
    fn default() -> Self {
        Self {
            max_rounds: DEFAULT_CONVERGENCE_ROUNDS,
            require_reviewer_gate: true,
        }
    }
}

const fn default_true() -> bool {
    true
}

/// One typed execution slice inside `DagBlueprintHandoffWire`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BlueprintSliceWire {
    pub slice_id: String,
    pub title: String,
    #[serde(default)]
    pub wave_index: u8,
    pub role: BlueprintSliceRole,
    pub objective: String,
    #[serde(default)]
    pub write_files: Vec<String>,
    #[serde(default)]
    pub node_acceptance_criteria: Vec<BlueprintAcceptanceCriterionWire>,
}

/// One recommended 6-role roster slot matching Gateway `ConsoleLaunchAgentSlotSchema` 1:1.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct BlueprintRecommendedRosterSlotWire {
    pub role: BlueprintRosterRole,
    #[serde(default)]
    pub roster_name: Option<String>,
    pub provider: BlueprintRosterProvider,
    pub model_id: String,
    pub effect: String,
    #[serde(default)]
    pub objective: Option<String>,
    #[serde(default)]
    pub allow_subagents: bool,
    #[serde(default)]
    pub write_files: Option<Vec<String>>,
}

/// Complete typed Discussion-to-DAG blueprint emitted on `DiscussionPlanHandoffResponse`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct DagBlueprintHandoffWire {
    pub slices: Vec<BlueprintSliceWire>,
    #[serde(default)]
    pub node_acceptance_criteria: BTreeMap<String, Vec<BlueprintAcceptanceCriterionWire>>,
    pub recommended_roster: Vec<BlueprintRecommendedRosterSlotWire>,
    #[serde(default)]
    pub task_lane: Option<BlueprintTaskLane>,
    #[serde(default)]
    pub convergence_loop: BlueprintConvergenceLoopSpecWire,
}

/// Three mandatory preflight axes checked before autonomous DAG launch.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AutopilotCoverageAxis {
    ModificationScope,
    PreservationInvariants,
    AcceptanceCriteria,
}

impl AutopilotCoverageAxis {
    const ALL: [Self; 3] = [
        Self::ModificationScope,
        Self::PreservationInvariants,
        Self::AcceptanceCriteria,
    ];

    const fn id_prefix(self) -> &'static str {
        match self {
            Self::ModificationScope => "scope",
            Self::PreservationInvariants => "invariant",
            Self::AcceptanceCriteria => "verify",
        }
    }

    fn question_and_options(self) -> (&'static str, Vec<String>) {
        match self {
            Self::ModificationScope => (
                "어느 디렉터리 또는 모듈만 수정하도록 작업 범위를 제한할까요?",
                vec![
                    "지정한 대상 파일/모듈만 수정하고 타 저장소는 변경하지 않음".to_owned(),
                    "백엔드(Gateway/Orchestration) BFF 계약과 단위 테스트만 수정".to_owned(),
                    "프런트엔드 UI 컴포넌트와 대응 테스트만 수정".to_owned(),
                ],
            ),
            Self::PreservationInvariants => (
                "반드시 보존해야 하는 기존 계약이나 금지 조건은 무엇인가요?",
                vec![
                    "기존 API 하위 호환성과 읽기 전용 역할 권한을 그대로 보존".to_owned(),
                    "라이브 데몬 재시작 및 git commit/push 금지, 외부 의존성 추가 금지".to_owned(),
                    "기존 영속 스키마 및 인증/권한 경계 무변경".to_owned(),
                ],
            ),
            Self::AcceptanceCriteria => (
                "작업 완료를 기계적으로 판정할 검증 명령 또는 통과 기준을 선택하세요.",
                vec![
                    "lint, typecheck, harness-gate 및 대상 단위·통합 테스트 100% 통과".to_owned(),
                    "신규 계약 경계·실패 거부 회귀 테스트 추가 및 전체 스위트 통과".to_owned(),
                    "컴파일/빌드 성공 및 API 스키마 라운드트립 검증 통과".to_owned(),
                ],
            ),
        }
    }

    fn markers(self) -> &'static [&'static str] {
        match self {
            Self::ModificationScope => &[
                "/",
                ".py",
                ".rs",
                ".ts",
                ".tsx",
                "app/",
                "src/",
                "crates/",
                "module",
                "router",
                "schema",
                "endpoint",
                "모듈",
                "파일",
                "경로",
                "범위",
                "라우트",
                "컴포넌트",
            ],
            Self::PreservationInvariants => &[
                "must not",
                "do not",
                "never",
                "without breaking",
                "preserve",
                "backward compat",
                "compatible",
                "read-only",
                "read_only",
                "기존",
                "유지",
                "보존",
                "금지",
                "하위 호환",
                "깨지지",
                "호환성",
            ],
            Self::AcceptanceCriteria => &[
                "pytest",
                "cargo test",
                "vitest",
                "npm test",
                "make check",
                "ruff",
                "pyrefly",
                "typecheck",
                "verify",
                "assert",
                "pass",
                "검증",
                "테스트",
                "통과",
                "완료 기준",
                "확인",
            ],
        }
    }
}

/// Closed outcome status emitted by `evaluate_autopilot_preflight_coverage`.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AutopilotCoverageStatus {
    Complete,
    NeedsInterview,
    SkippedByExpert,
}

/// Single user interview answer closing one missing preflight axis.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AutopilotCoverageAnswerInput {
    pub axis: AutopilotCoverageAxis,
    pub answer: String,
}

/// Focused preflight coverage question surfaced when an axis is uncovered.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AutopilotCoverageQuestionWire {
    pub axis: AutopilotCoverageAxis,
    pub prompt: String,
    pub suggested_options: Vec<String>,
}

/// Input evaluated by `evaluate_autopilot_preflight_coverage`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct AutopilotPreflightCoverageRequest {
    pub goal_prompt: String,
    #[serde(default)]
    pub explicit_acceptance_criteria: Vec<BlueprintAcceptanceCriterionWire>,
    #[serde(default)]
    pub interview_answers: Vec<AutopilotCoverageAnswerInput>,
    #[serde(default)]
    pub skip_interview: bool,
    #[serde(default)]
    pub task_lane: Option<BlueprintTaskLane>,
}

/// Output returned by `evaluate_autopilot_preflight_coverage`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AutopilotPreflightCoverageResponse {
    pub status: AutopilotCoverageStatus,
    pub ready_to_launch: bool,
    pub covered_axes: Vec<AutopilotCoverageAxis>,
    pub missing_axes: Vec<AutopilotCoverageAxis>,
    pub interview_questions: Vec<AutopilotCoverageQuestionWire>,
    pub compiled_acceptance_criteria: Vec<BlueprintAcceptanceCriterionWire>,
    pub task_lane: Option<BlueprintTaskLane>,
}

/// Fail-closed validation rejection for G1 DAG blueprints or coverage requests.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum BlueprintValidationError {
    #[error("blueprint must declare between 1 and {MAX_BLUEPRINT_SLICES} slices (got {0})")]
    InvalidSliceCount(usize),
    #[error(
        "blueprint must declare between 1 and {MAX_BLUEPRINT_ROSTER_SLOTS} roster slots (got {0})"
    )]
    InvalidRosterCount(usize),
    #[error("duplicate blueprint sliceId '{0}'")]
    DuplicateSliceId(String),
    #[error("blueprint field '{0}' must be non-blank and within length bounds")]
    InvalidField(&'static str),
    #[error(
        "blueprint slice '{slice_id}' waveIndex {wave_index} exceeds {MAX_BLUEPRINT_WAVE_INDEX}"
    )]
    InvalidWaveIndex { slice_id: String, wave_index: u8 },
    #[error(
        "blueprint convergenceLoop.maxRounds must be within 1..={MAX_CONVERGENCE_ROUNDS} (got {0})"
    )]
    InvalidConvergenceRounds(u8),
    #[error("blueprint writeFiles entry '{0}' must be a clean workspace-relative POSIX path")]
    InvalidWritePath(String),
    #[error(
        "blueprint slice '{slice_id}' declares more than {MAX_BLUEPRINT_WRITE_FILES} writeFiles"
    )]
    TooManyWriteFiles { slice_id: String },
    #[error("read-only blueprint role '{role}' ('{slice_id}') must not declare writeFiles")]
    ReadOnlyRoleWriteFilesForbidden {
        slice_id: String,
        role: &'static str,
    },
    #[error(
        "wave {wave_index} parallel slices '{left_slice}' and '{right_slice}' declare overlapping writeFiles ('{left_path}' vs '{right_path}')"
    )]
    OverlappingParallelWriteFiles {
        wave_index: u8,
        left_slice: String,
        right_slice: String,
        left_path: String,
        right_path: String,
    },
    #[error("nodeAcceptanceCriteria references unknown sliceId '{0}'")]
    UnknownCriterionSliceId(String),
    #[error("acceptance criterion id '{0}' is invalid or duplicated")]
    InvalidAcceptanceCriterion(String),
    #[error("preflight request field '{0}' violates length or control-character rules")]
    InvalidPreflightInput(&'static str),
}

/// Normalize and validate one workspace-relative POSIX path matching Gateway `writeFiles` rules.
///
/// # Errors
/// Returns [`BlueprintValidationError::InvalidWritePath`] for blank, absolute, backslash,
/// control-character, `.`, or `..` path entries.
pub fn normalize_slice_write_path(raw_path: &str) -> Result<String, BlueprintValidationError> {
    if raw_path.chars().any(char::is_control) {
        return Err(BlueprintValidationError::InvalidWritePath(
            raw_path.to_owned(),
        ));
    }
    let trimmed = raw_path.trim();
    if trimmed.is_empty() || trimmed.starts_with('/') || trimmed.contains('\\') {
        return Err(BlueprintValidationError::InvalidWritePath(
            raw_path.to_owned(),
        ));
    }
    let without_dot = trimmed.strip_prefix("./").unwrap_or(trimmed);
    let normalized = without_dot.trim_end_matches('/');
    if normalized.is_empty()
        || normalized
            .split('/')
            .any(|seg| seg.is_empty() || seg == "." || seg == "..")
    {
        return Err(BlueprintValidationError::InvalidWritePath(
            raw_path.to_owned(),
        ));
    }
    Ok(normalized.to_owned())
}

/// Return `true` when two normalized relative POSIX paths are identical or nested.
#[must_use]
pub fn write_paths_overlap(left: &str, right: &str) -> bool {
    if left == right {
        return true;
    }
    is_nested_under(left, right) || is_nested_under(right, left)
}

fn is_nested_under(child: &str, parent: &str) -> bool {
    child
        .strip_prefix(parent)
        .is_some_and(|rest| rest.starts_with('/'))
}

fn is_valid_bounded_text(value: &str, max_chars: usize, reject_newlines: bool) -> bool {
    if reject_newlines && value.chars().any(char::is_control) {
        return false;
    }
    let trimmed = value.trim();
    !trimmed.is_empty() && trimmed.chars().count() <= max_chars
}

fn validate_non_blank_bounded(
    value: &str,
    max_chars: usize,
    reject_newlines: bool,
    label: &'static str,
) -> Result<(), BlueprintValidationError> {
    if !is_valid_bounded_text(value, max_chars, reject_newlines) {
        return Err(BlueprintValidationError::InvalidField(label));
    }
    Ok(())
}

fn is_valid_criterion_id(id: &str) -> bool {
    let mut chars = id.chars();
    let Some(first) = chars.next() else {
        return false;
    };
    if !first.is_ascii_lowercase() && !first.is_ascii_digit() {
        return false;
    }
    id.len() <= 32 && chars.all(|ch| ch.is_ascii_lowercase() || ch.is_ascii_digit() || ch == '-')
}

fn validate_criteria_list(
    criteria: &[BlueprintAcceptanceCriterionWire],
) -> Result<(), BlueprintValidationError> {
    if criteria.len() > MAX_BLUEPRINT_ACCEPTANCE_CRITERIA {
        return Err(BlueprintValidationError::InvalidField(
            "acceptanceCriteria.len",
        ));
    }
    let mut seen = BTreeSet::new();
    for item in criteria {
        if !is_valid_criterion_id(&item.id)
            || !seen.insert(item.id.as_str())
            || !is_valid_bounded_text(&item.text, MAX_BLUEPRINT_CRITERION_TEXT_CHARS, true)
        {
            return Err(BlueprintValidationError::InvalidAcceptanceCriterion(
                item.id.clone(),
            ));
        }
    }
    Ok(())
}

/// Fail-closed validation of `DagBlueprintHandoffWire` matching Gateway `DagBlueprintHandoffSchema`.
///
/// Enforces:
/// - `1..=24` slices with unique `sliceId`, valid `waveIndex` (`<= 32`), and bounded fields
/// - Read-only roles (`COORDINATOR | RESEARCHER | REVIEWER | VERIFIER | SYNTHESIZER`) declare no `writeFiles`
/// - All `writeFiles` normalize cleanly as workspace-relative POSIX paths (no `/`, `\`, `.`, `..`, control chars)
/// - Same-`waveIndex` parallel slices declare strictly disjoint non-overlapping/non-nested `writeFiles`
/// - Top-level `nodeAcceptanceCriteria` keys exist in `slices` and all criteria IDs are valid and unique
/// - `1..=12` `recommendedRoster` slots with non-blank `modelId`/`effect` and empty `writeFiles` for read-only roles
/// - `convergenceLoop.maxRounds` in `1..=12`
///
/// # Errors
/// Returns [`BlueprintValidationError`] on any contract violation.
pub fn validate_dag_blueprint(
    blueprint: &DagBlueprintHandoffWire,
) -> Result<(), BlueprintValidationError> {
    if blueprint.slices.is_empty() || blueprint.slices.len() > MAX_BLUEPRINT_SLICES {
        return Err(BlueprintValidationError::InvalidSliceCount(
            blueprint.slices.len(),
        ));
    }
    if blueprint.recommended_roster.is_empty()
        || blueprint.recommended_roster.len() > MAX_BLUEPRINT_ROSTER_SLOTS
    {
        return Err(BlueprintValidationError::InvalidRosterCount(
            blueprint.recommended_roster.len(),
        ));
    }
    if blueprint.convergence_loop.max_rounds < MIN_CONVERGENCE_ROUNDS
        || blueprint.convergence_loop.max_rounds > MAX_CONVERGENCE_ROUNDS
    {
        return Err(BlueprintValidationError::InvalidConvergenceRounds(
            blueprint.convergence_loop.max_rounds,
        ));
    }

    let (slice_ids, wave_paths) = validate_blueprint_slices(&blueprint.slices)?;
    validate_disjoint_wave_write_paths(&wave_paths)?;

    for (slice_id, criteria) in &blueprint.node_acceptance_criteria {
        if !slice_ids.contains(slice_id.as_str()) {
            return Err(BlueprintValidationError::UnknownCriterionSliceId(
                slice_id.clone(),
            ));
        }
        validate_criteria_list(criteria)?;
    }

    validate_blueprint_roster(&blueprint.recommended_roster)
}

type WaveWritePaths<'a> = BTreeMap<u8, Vec<(&'a str, Vec<String>)>>;

fn validate_blueprint_slices<'a>(
    slices: &'a [BlueprintSliceWire],
) -> Result<(BTreeSet<&'a str>, WaveWritePaths<'a>), BlueprintValidationError> {
    let mut slice_ids = BTreeSet::new();
    let mut wave_paths: WaveWritePaths<'a> = BTreeMap::new();

    for slice in slices {
        validate_non_blank_bounded(
            &slice.slice_id,
            MAX_BLUEPRINT_SLICE_ID_CHARS,
            true,
            "slice.sliceId",
        )?;
        if !slice_ids.insert(slice.slice_id.as_str()) {
            return Err(BlueprintValidationError::DuplicateSliceId(
                slice.slice_id.clone(),
            ));
        }
        validate_non_blank_bounded(&slice.title, MAX_BLUEPRINT_TITLE_CHARS, true, "slice.title")?;
        validate_non_blank_bounded(
            &slice.objective,
            MAX_BLUEPRINT_OBJECTIVE_CHARS,
            false,
            "slice.objective",
        )?;
        if slice.wave_index > MAX_BLUEPRINT_WAVE_INDEX {
            return Err(BlueprintValidationError::InvalidWaveIndex {
                slice_id: slice.slice_id.clone(),
                wave_index: slice.wave_index,
            });
        }
        if slice.write_files.len() > MAX_BLUEPRINT_WRITE_FILES {
            return Err(BlueprintValidationError::TooManyWriteFiles {
                slice_id: slice.slice_id.clone(),
            });
        }
        if slice.role.is_read_only() && !slice.write_files.is_empty() {
            return Err(BlueprintValidationError::ReadOnlyRoleWriteFilesForbidden {
                slice_id: slice.slice_id.clone(),
                role: slice.role.as_str(),
            });
        }
        let mut normalized_paths = Vec::with_capacity(slice.write_files.len());
        for raw_path in &slice.write_files {
            normalized_paths.push(normalize_slice_write_path(raw_path)?);
        }
        if !normalized_paths.is_empty() {
            wave_paths
                .entry(slice.wave_index)
                .or_default()
                .push((slice.slice_id.as_str(), normalized_paths));
        }
        validate_criteria_list(&slice.node_acceptance_criteria)?;
    }

    Ok((slice_ids, wave_paths))
}

fn validate_disjoint_wave_write_paths(
    wave_paths: &WaveWritePaths<'_>,
) -> Result<(), BlueprintValidationError> {
    for (&wave_index, entries) in wave_paths {
        for (left_idx, (left_slice, left_paths)) in entries.iter().enumerate() {
            for (right_slice, right_paths) in &entries[left_idx + 1..] {
                for left_path in left_paths {
                    for right_path in right_paths {
                        if write_paths_overlap(left_path, right_path) {
                            return Err(BlueprintValidationError::OverlappingParallelWriteFiles {
                                wave_index,
                                left_slice: (*left_slice).to_owned(),
                                right_slice: (*right_slice).to_owned(),
                                left_path: left_path.clone(),
                                right_path: right_path.clone(),
                            });
                        }
                    }
                }
            }
        }
    }
    Ok(())
}

fn validate_blueprint_roster(
    roster: &[BlueprintRecommendedRosterSlotWire],
) -> Result<(), BlueprintValidationError> {
    for slot in roster {
        validate_non_blank_bounded(&slot.model_id, 256, true, "recommendedRoster.modelId")?;
        validate_non_blank_bounded(&slot.effect, 64, true, "recommendedRoster.effect")?;
        if let Some(write_files) = &slot.write_files {
            if write_files.len() > MAX_BLUEPRINT_WRITE_FILES {
                return Err(BlueprintValidationError::InvalidField(
                    "recommendedRoster.writeFiles",
                ));
            }
            if slot.role.is_read_only() && !write_files.is_empty() {
                return Err(BlueprintValidationError::ReadOnlyRoleWriteFilesForbidden {
                    slice_id: slot
                        .roster_name
                        .clone()
                        .unwrap_or_else(|| "roster-slot".to_owned()),
                    role: slot.role.as_str(),
                });
            }
            for raw_path in write_files {
                let _ = normalize_slice_write_path(raw_path)?;
            }
        }
    }
    Ok(())
}

/// Extract clean, non-overlapping, workspace-relative POSIX write paths from cited references.
#[must_use]
pub fn clean_disjoint_write_paths_from_cited(cited_paths: &[String]) -> Vec<String> {
    let mut cleaned: Vec<String> = Vec::new();
    for raw in cited_paths {
        let stripped = strip_citation_decorations(raw);
        let Ok(normalized) = normalize_slice_write_path(stripped) else {
            continue;
        };
        if is_reserved_control_path(&normalized) {
            continue;
        }
        if cleaned
            .iter()
            .any(|existing| write_paths_overlap(existing, &normalized))
        {
            continue;
        }
        cleaned.push(normalized);
        if cleaned.len() >= MAX_BLUEPRINT_WRITE_FILES {
            break;
        }
    }
    cleaned
}

fn strip_citation_decorations(raw: &str) -> &str {
    let trimmed = raw.trim().trim_matches('`');
    if trimmed.starts_with("http://") || trimmed.starts_with("https://") {
        return "";
    }
    let without_fragment = trimmed.split('#').next().unwrap_or(trimmed);
    if let Some((path_part, suffix)) = without_fragment.rsplit_once(':')
        && !suffix.is_empty()
        && suffix
            .chars()
            .all(|ch| ch.is_ascii_digit() || ch == '-' || ch == ',')
    {
        return path_part;
    }
    without_fragment
}

fn is_reserved_control_path(normalized: &str) -> bool {
    matches!(
        normalized.split('/').next(),
        Some(".git" | ".agents" | ".codex" | ".codegraph")
    )
}

fn bounded_single_line(raw: &str, max_chars: usize) -> String {
    let mut out = String::new();
    let mut out_chars = 0usize;
    for word in raw.split_whitespace() {
        let clean: String = word.chars().filter(|ch| !ch.is_control()).collect();
        if clean.is_empty() {
            continue;
        }
        let clean_chars = clean.chars().count();
        let add_len = if out_chars == 0 {
            clean_chars
        } else {
            1 + clean_chars
        };
        if out_chars + add_len > max_chars {
            break;
        }
        if out_chars > 0 {
            out.push(' ');
        }
        out.push_str(&clean);
        out_chars += add_len;
    }
    out
}

fn seat_for_role(
    models: &DiscussionModelsWire,
    role: BlueprintRosterRole,
) -> &DiscussionSeatSpecWire {
    match role {
        BlueprintRosterRole::Coordinator
        | BlueprintRosterRole::Synthesizer
        | BlueprintRosterRole::LeaderCandidate => &models.moderator,
        BlueprintRosterRole::Researcher => models.c.as_ref().unwrap_or(&models.b),
        BlueprintRosterRole::Worker => &models.a,
        BlueprintRosterRole::Reviewer => &models.b,
        BlueprintRosterRole::Verifier => models.c.as_ref().unwrap_or(&models.moderator),
    }
}

fn build_roster_slot(
    role: BlueprintRosterRole,
    roster_name: &str,
    seat: &DiscussionSeatSpecWire,
    objective: &str,
    write_files: Option<Vec<String>>,
) -> BlueprintRecommendedRosterSlotWire {
    BlueprintRecommendedRosterSlotWire {
        role,
        roster_name: Some(roster_name.to_owned()),
        provider: BlueprintRosterProvider::from(seat.provider),
        model_id: seat.model_id.clone(),
        effect: seat.effect.clone(),
        objective: Some(objective.to_owned()),
        allow_subagents: false,
        write_files,
    }
}

/// Deterministically synthesize a valid 6-role disjoint `DagBlueprintHandoffWire` from Discussion state
/// when Moderator omits or emits an invalid `dagBlueprint` JSON block.
#[must_use]
pub fn synthesize_fallback_dag_blueprint(
    session: &DiscussionSessionResponse,
    plan_title: &str,
    plan_prompt: &str,
    cited_paths: &[String],
    task_lane: Option<BlueprintTaskLane>,
) -> DagBlueprintHandoffWire {
    let clean_title = non_empty_single_line(
        plan_title,
        MAX_BLUEPRINT_TITLE_CHARS,
        "구현 계획 실행 블루프린트",
    );
    let clean_excerpt = non_empty_single_line(plan_prompt, 500, &clean_title);
    let disjoint_paths = clean_disjoint_write_paths_from_cited(cited_paths);
    let verify_criterion = BlueprintAcceptanceCriterionWire {
        id: "verify-1".to_owned(),
        text: bounded_single_line(
            &format!("Verify scoped tests and lint pass for: {clean_title}"),
            MAX_BLUEPRINT_CRITERION_TEXT_CHARS,
        ),
    };

    let (worker_slices, worker_slots) = build_fallback_worker_slices_and_slots(
        session,
        &clean_title,
        &clean_excerpt,
        disjoint_paths,
    );
    let slices = assemble_fallback_slices(
        &clean_title,
        &clean_excerpt,
        worker_slices,
        verify_criterion.clone(),
    );
    let recommended_roster = assemble_fallback_roster(session, worker_slots);

    let mut node_acceptance_criteria = BTreeMap::new();
    node_acceptance_criteria.insert("verifier-gate".to_owned(), vec![verify_criterion]);

    DagBlueprintHandoffWire {
        slices,
        node_acceptance_criteria,
        recommended_roster,
        task_lane,
        convergence_loop: BlueprintConvergenceLoopSpecWire::default(),
    }
}

fn non_empty_single_line(raw: &str, max_chars: usize, fallback: &str) -> String {
    let line = bounded_single_line(raw, max_chars);
    if line.is_empty() {
        fallback.to_owned()
    } else {
        line
    }
}

fn build_fallback_worker_slices_and_slots(
    session: &DiscussionSessionResponse,
    clean_title: &str,
    clean_excerpt: &str,
    disjoint_paths: Vec<String>,
) -> (
    Vec<BlueprintSliceWire>,
    Vec<BlueprintRecommendedRosterSlotWire>,
) {
    if disjoint_paths.len() < 2 {
        let slice = BlueprintSliceWire {
            slice_id: "worker-impl-1".to_owned(),
            title: "Implement scoped changes".to_owned(),
            wave_index: 2,
            role: BlueprintSliceRole::Worker,
            objective: format!("Execute implementation steps cleanly: {clean_excerpt}"),
            write_files: disjoint_paths.clone(),
            node_acceptance_criteria: Vec::new(),
        };
        let slot = build_roster_slot(
            BlueprintRosterRole::Worker,
            "worker-1",
            seat_for_role(&session.models, BlueprintRosterRole::Worker),
            "Execute scoped implementation slice",
            Some(disjoint_paths),
        );
        return (vec![slice], vec![slot]);
    }

    let (mut left_files, mut right_files) = (Vec::new(), Vec::new());
    for (idx, path) in disjoint_paths.into_iter().enumerate() {
        if idx % 2 == 0 {
            left_files.push(path);
        } else {
            right_files.push(path);
        }
    }
    let slices = vec![
        BlueprintSliceWire {
            slice_id: "worker-impl-1".to_owned(),
            title: "Implement primary write slice".to_owned(),
            wave_index: 2,
            role: BlueprintSliceRole::Worker,
            objective: format!(
                "Implement scoped changes inside assigned writeFiles for: {clean_title}"
            ),
            write_files: left_files.clone(),
            node_acceptance_criteria: Vec::new(),
        },
        BlueprintSliceWire {
            slice_id: "worker-impl-2".to_owned(),
            title: "Implement secondary disjoint write slice".to_owned(),
            wave_index: 2,
            role: BlueprintSliceRole::Worker,
            objective: format!(
                "Implement disjoint secondary changes inside assigned writeFiles for: {clean_title}"
            ),
            write_files: right_files.clone(),
            node_acceptance_criteria: Vec::new(),
        },
    ];
    let slots = vec![
        build_roster_slot(
            BlueprintRosterRole::Worker,
            "worker-1",
            seat_for_role(&session.models, BlueprintRosterRole::Worker),
            "Execute primary disjoint write slice",
            Some(left_files),
        ),
        build_roster_slot(
            BlueprintRosterRole::Worker,
            "worker-2",
            session.models.d.as_ref().unwrap_or(&session.models.a),
            "Execute secondary disjoint write slice",
            Some(right_files),
        ),
    ];
    (slices, slots)
}

fn assemble_fallback_slices(
    clean_title: &str,
    clean_excerpt: &str,
    worker_slices: Vec<BlueprintSliceWire>,
    verify_criterion: BlueprintAcceptanceCriterionWire,
) -> Vec<BlueprintSliceWire> {
    let mut slices = vec![
        BlueprintSliceWire {
            slice_id: "coordinator-plan".to_owned(),
            title: "Plan coordination and slice framing".to_owned(),
            wave_index: 0,
            role: BlueprintSliceRole::Coordinator,
            objective: format!("Coordinate execution for: {clean_title}"),
            write_files: Vec::new(),
            node_acceptance_criteria: Vec::new(),
        },
        BlueprintSliceWire {
            slice_id: "researcher-scope".to_owned(),
            title: "Read-only codebase contract evidence check".to_owned(),
            wave_index: 1,
            role: BlueprintSliceRole::Researcher,
            objective: format!("Inspect referenced contracts read-only: {clean_excerpt}"),
            write_files: Vec::new(),
            node_acceptance_criteria: Vec::new(),
        },
    ];
    slices.extend(worker_slices);
    slices.push(BlueprintSliceWire {
        slice_id: "reviewer-audit".to_owned(),
        title: "Read-only diff-digest audit and fast-fail review".to_owned(),
        wave_index: 3,
        role: BlueprintSliceRole::Reviewer,
        objective: format!("Audit candidate diff strictly read-only for: {clean_title}"),
        write_files: Vec::new(),
        node_acceptance_criteria: Vec::new(),
    });
    slices.push(BlueprintSliceWire {
        slice_id: "verifier-gate".to_owned(),
        title: "Scoped verification and contract test gate".to_owned(),
        wave_index: 4,
        role: BlueprintSliceRole::Verifier,
        objective: format!("Run scoped checks/tests read-only for: {clean_title}"),
        write_files: Vec::new(),
        node_acceptance_criteria: vec![verify_criterion],
    });
    slices.push(BlueprintSliceWire {
        slice_id: "synthesizer-summary".to_owned(),
        title: "Settlement summary and memory admission synthesis".to_owned(),
        wave_index: 5,
        role: BlueprintSliceRole::Synthesizer,
        objective: format!(
            "Package final delivery summary and Alexandria admission candidates for: {clean_title}"
        ),
        write_files: Vec::new(),
        node_acceptance_criteria: Vec::new(),
    });
    slices
}

fn assemble_fallback_roster(
    session: &DiscussionSessionResponse,
    worker_slots: Vec<BlueprintRecommendedRosterSlotWire>,
) -> Vec<BlueprintRecommendedRosterSlotWire> {
    let mut roster = vec![
        build_roster_slot(
            BlueprintRosterRole::Coordinator,
            "coordinator",
            seat_for_role(&session.models, BlueprintRosterRole::Coordinator),
            "Coordinate DAG execution stages",
            Some(Vec::new()),
        ),
        build_roster_slot(
            BlueprintRosterRole::Researcher,
            "researcher",
            seat_for_role(&session.models, BlueprintRosterRole::Researcher),
            "Gather read-only source evidence",
            Some(Vec::new()),
        ),
    ];
    roster.extend(worker_slots);
    roster.push(build_roster_slot(
        BlueprintRosterRole::Reviewer,
        "reviewer",
        seat_for_role(&session.models, BlueprintRosterRole::Reviewer),
        "Audit candidate diff with fast-fail gate",
        Some(Vec::new()),
    ));
    roster.push(build_roster_slot(
        BlueprintRosterRole::Verifier,
        "verifier",
        seat_for_role(&session.models, BlueprintRosterRole::Verifier),
        "Verify scoped checks and acceptance criteria",
        Some(Vec::new()),
    ));
    roster.push(build_roster_slot(
        BlueprintRosterRole::Synthesizer,
        "synthesizer",
        seat_for_role(&session.models, BlueprintRosterRole::Synthesizer),
        "Emit final delivery summary and memory candidates",
        Some(Vec::new()),
    ));
    roster
}

/// Evaluate 3-axis goal coverage (`modification_scope`, `preservation_invariants`,
/// `acceptance_criteria`) and deterministically compile bounded DAG `acceptanceCriteria`.
///
/// Mirrors Gateway's `evaluate_autopilot_preflight_coverage` contract 1:1.
///
/// # Errors
/// Returns [`BlueprintValidationError`] when `goal_prompt`, `explicit_acceptance_criteria`, or
/// `interview_answers` fail input bounds or contain control characters.
pub fn evaluate_autopilot_preflight_coverage(
    request: &AutopilotPreflightCoverageRequest,
) -> Result<AutopilotPreflightCoverageResponse, BlueprintValidationError> {
    validate_preflight_request(request)?;

    let lower_prompt = request.goal_prompt.trim().to_ascii_lowercase();
    let mut answer_map: BTreeMap<AutopilotCoverageAxis, Vec<String>> = BTreeMap::new();
    for entry in &request.interview_answers {
        answer_map
            .entry(entry.axis)
            .or_default()
            .push(entry.answer.trim().to_owned());
    }

    let mut covered_axes = Vec::new();
    let mut missing_axes = Vec::new();
    let mut interview_questions = Vec::new();

    for axis in AutopilotCoverageAxis::ALL {
        let is_covered = answer_map.get(&axis).is_some_and(|v| !v.is_empty())
            || axis_is_covered_by_prompt(
                axis,
                &lower_prompt,
                request.explicit_acceptance_criteria.len(),
            );
        if is_covered {
            covered_axes.push(axis);
        } else {
            missing_axes.push(axis);
            let (prompt, suggested_options) = axis.question_and_options();
            interview_questions.push(AutopilotCoverageQuestionWire {
                axis,
                prompt: prompt.to_owned(),
                suggested_options,
            });
        }
    }

    if !missing_axes.is_empty() && !request.skip_interview {
        return Ok(AutopilotPreflightCoverageResponse {
            status: AutopilotCoverageStatus::NeedsInterview,
            ready_to_launch: false,
            covered_axes,
            missing_axes,
            interview_questions,
            compiled_acceptance_criteria: request.explicit_acceptance_criteria.clone(),
            task_lane: request.task_lane,
        });
    }

    let status = if !missing_axes.is_empty() && request.skip_interview {
        AutopilotCoverageStatus::SkippedByExpert
    } else {
        AutopilotCoverageStatus::Complete
    };
    let compiled_acceptance_criteria = compile_acceptance_criteria(
        &request.explicit_acceptance_criteria,
        &answer_map,
        &request.goal_prompt,
    );

    Ok(AutopilotPreflightCoverageResponse {
        status,
        ready_to_launch: true,
        covered_axes,
        missing_axes,
        interview_questions: Vec::new(),
        compiled_acceptance_criteria,
        task_lane: request.task_lane,
    })
}

fn validate_preflight_request(
    request: &AutopilotPreflightCoverageRequest,
) -> Result<(), BlueprintValidationError> {
    let trimmed_goal = request.goal_prompt.trim();
    if trimmed_goal.is_empty() || trimmed_goal.chars().count() > MAX_PREFLIGHT_GOAL_CHARS {
        return Err(BlueprintValidationError::InvalidPreflightInput(
            "goalPrompt",
        ));
    }
    validate_criteria_list(&request.explicit_acceptance_criteria)?;
    if request.interview_answers.len() > MAX_PREFLIGHT_ANSWERS {
        return Err(BlueprintValidationError::InvalidPreflightInput(
            "interviewAnswers",
        ));
    }
    for entry in &request.interview_answers {
        if !is_valid_bounded_text(&entry.answer, MAX_PREFLIGHT_ANSWER_CHARS, true) {
            return Err(BlueprintValidationError::InvalidPreflightInput(
                "interviewAnswers.answer",
            ));
        }
    }
    Ok(())
}

fn axis_is_covered_by_prompt(
    axis: AutopilotCoverageAxis,
    lower_prompt: &str,
    explicit_criteria_count: usize,
) -> bool {
    if axis == AutopilotCoverageAxis::AcceptanceCriteria && explicit_criteria_count > 0 {
        return true;
    }
    axis.markers()
        .iter()
        .any(|marker| lower_prompt.contains(marker))
}

fn compile_acceptance_criteria(
    explicit: &[BlueprintAcceptanceCriterionWire],
    answer_map: &BTreeMap<AutopilotCoverageAxis, Vec<String>>,
    goal_prompt: &str,
) -> Vec<BlueprintAcceptanceCriterionWire> {
    let mut compiled = explicit.to_vec();
    let mut used_ids: BTreeSet<String> = compiled.iter().map(|item| item.id.clone()).collect();

    for axis in AutopilotCoverageAxis::ALL {
        let Some(answers) = answer_map.get(&axis) else {
            continue;
        };
        for (idx, answer_text) in answers.iter().enumerate() {
            if compiled.len() >= MAX_BLUEPRINT_ACCEPTANCE_CRITERIA {
                break;
            }
            let mut seq = idx + 1;
            let mut candidate_id = format!("{}-{seq}", axis.id_prefix());
            while used_ids.contains(&candidate_id) {
                seq += 1;
                candidate_id = format!("{}-{seq}", axis.id_prefix());
            }
            used_ids.insert(candidate_id.clone());
            let clean = bounded_single_line(answer_text, MAX_BLUEPRINT_CRITERION_TEXT_CHARS);
            if !clean.is_empty() {
                compiled.push(BlueprintAcceptanceCriterionWire {
                    id: candidate_id,
                    text: clean,
                });
            }
        }
    }

    if compiled.is_empty() {
        compiled.push(BlueprintAcceptanceCriterionWire {
            id: "verify-1".to_owned(),
            text: bounded_single_line(
                &format!("Verify goal completion: {goal_prompt}"),
                MAX_BLUEPRINT_CRITERION_TEXT_CHARS,
            ),
        });
    }
    compiled.truncate(MAX_BLUEPRINT_ACCEPTANCE_CRITERIA);
    compiled
}

impl fmt::Display for BlueprintTaskLane {
    fn fmt(&self, f: &mut fmt::Formatter<'_>) -> fmt::Result {
        let s = match self {
            Self::DeepArchitecture => "deep_architecture",
            Self::VisualUi => "visual_ui",
            Self::QuickFix => "quick_fix",
            Self::SecurityAudit => "security_audit",
            Self::ResearchSynthesis => "research_synthesis",
        };
        f.write_str(s)
    }
}
