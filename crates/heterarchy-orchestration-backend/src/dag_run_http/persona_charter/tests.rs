use std::error::Error;
use std::fs;
use std::path::PathBuf;

use heterarchy_orchestration_runtime::TeamDagRunMemberCandidate;
use heterarchy_orchestration_sessions::{CliEngine, ExecutionPreference};
use uuid::Uuid;

use super::{
    MAX_PERSONA_CHARTER_BYTES, append_persona_charter_in, clamp_charter_body, has_persona_charter,
    resolve_persona_skill_id, strip_yaml_frontmatter,
};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

fn candidate(
    team_role: Option<&str>,
    profile_name: Option<&str>,
    exec_caps: &[&str],
    base_caps: &[&str],
) -> TestResult<TeamDagRunMemberCandidate> {
    let pref = if exec_caps.is_empty() {
        None
    } else {
        Some(ExecutionPreference::new(
            CliEngine::Agy,
            "gemini-4-hydrogen".to_owned(),
            Some("high".to_owned()),
            exec_caps.iter().map(|s| (*s).to_owned()).collect(),
            None,
        )?)
    };
    Ok(TeamDagRunMemberCandidate {
        participation_id: None,
        participant_id: Uuid::now_v7(),
        profile_id: None,
        profile_name: profile_name.map(str::to_owned),
        team_role: team_role.map(str::to_owned),
        execution_preference: pref,
        preferred_model: None,
        base_capabilities: base_caps.iter().map(|s| (*s).to_owned()).collect(),
    })
}

#[test]
fn rejects_path_traversal_and_malformed_persona_tags_fail_closed() -> TestResult {
    for bad in [
        "persona:../etc/passwd",
        "persona:foo/bar",
        "persona:foo\\bar",
        "persona:-leading-dash",
        "persona:UpperCase",
        "persona:",
    ] {
        // Even if team_role matches a keyword, an invalid explicit persona tag must fail closed.
        let exec_cand = candidate(Some("거시경제 분석"), None, &[bad], &[])?;
        assert_eq!(resolve_persona_skill_id(&exec_cand), None, "tag={bad}");
        let base_cand = candidate(Some("macro"), None, &[], &[bad])?;
        assert_eq!(resolve_persona_skill_id(&base_cand), None, "tag={bad}");
    }
    let overlong = format!("persona:{}", "a".repeat(65));
    let overlong_cand = candidate(Some("macro"), None, &[], &[&overlong])?;
    assert_eq!(resolve_persona_skill_id(&overlong_cand), None);
    Ok(())
}

#[test]
fn explicit_capability_overrides_role_text_and_maps_all_fourteen_quant_roles() -> TestResult {
    // Explicit execution_preference tag beats both base_capabilities and team_role.
    let exec_override = candidate(
        Some("거시경제 분석"),
        Some("성과 분석"),
        &["persona:persona-quant-ceo"],
        &["persona:persona-paper-trader"],
    )?;
    assert_eq!(
        resolve_persona_skill_id(&exec_override).as_deref(),
        Some("persona-quant-ceo")
    );

    // Explicit base_capabilities tag beats team_role.
    let base_override = candidate(
        Some("거시경제 분석"),
        None,
        &[],
        &["code", "persona:persona-risk-underwriter"],
    )?;
    assert_eq!(
        resolve_persona_skill_id(&base_override).as_deref(),
        Some("persona-risk-underwriter")
    );

    // All 14 canonical Korean / English role keywords resolve cleanly.
    let cases = [
        ("거시경제 분석", "persona-macro-economist"),
        ("미시구조 분석", "persona-micro-economist"),
        ("전략 설계", "persona-strategy-architect"),
        ("가설 검증 · 반증", "persona-hypothesis-verifier"),
        ("백테스트 엔지니어", "persona-quant-backtester"),
        ("파라미터 강건성", "persona-param-robustness"),
        ("모의투자 검증", "persona-paper-trader"),
        ("전략 심사 언더라이터", "persona-risk-underwriter"),
        ("자본 배분 매니저", "persona-capital-allocator"),
        ("손실 통제 스탑로스", "persona-loss-controller"),
        ("실거래 라이브 관제", "persona-live-operator"),
        ("주문 관리 체결", "persona-order-manager"),
        ("성과 분석 귀인", "persona-perf-attribution"),
        ("투자 총괄 CIO", "persona-quant-ceo"),
    ];
    for (role, expected) in cases {
        let by_role = candidate(Some(role), None, &[], &[])?;
        assert_eq!(
            resolve_persona_skill_id(&by_role).as_deref(),
            Some(expected),
            "role={role}"
        );
        let by_profile = candidate(None, Some(role), &[], &[])?;
        assert_eq!(
            resolve_persona_skill_id(&by_profile).as_deref(),
            Some(expected),
            "profile={role}"
        );
    }

    let unmatched = candidate(Some("general reviewer"), Some("Core Agent"), &[], &[])?;
    assert_eq!(resolve_persona_skill_id(&unmatched), None);
    Ok(())
}

#[test]
fn strips_frontmatter_clamps_utf8_safely_and_falls_back_when_absent() -> TestResult {
    let raw = "---\nname: persona-macro-economist\ndescription: \"test\"\n---\n\n# 거시 헌장\n핵심 원칙 1\n";
    assert_eq!(
        strip_yaml_frontmatter(raw).trim(),
        "# 거시 헌장\n핵심 원칙 1"
    );

    let repeated = "가나다라마바사아자차카타파하\n".repeat(160);
    let clamped = clamp_charter_body(&repeated, MAX_PERSONA_CHARTER_BYTES);
    assert!(clamped.len() <= MAX_PERSONA_CHARTER_BYTES);
    assert!(clamped.ends_with('…'));

    let tight = clamp_charter_body("한글문장테스트입니다", 10);
    assert!(tight.len() <= 10);
    assert!(tight.ends_with('…'));

    let tmp_root: PathBuf = std::env::temp_dir().join(format!(
        "heterarchy-persona-charter-test-{}",
        Uuid::now_v7()
    ));
    let skill_dir = tmp_root.join("persona-macro-economist");
    fs::create_dir_all(&skill_dir)?;
    fs::write(skill_dir.join("SKILL.md"), raw)?;

    let matched = candidate(Some("거시 분석"), None, &[], &[])?;
    let injected = append_persona_charter_in(
        "Execute worker slice.".to_owned(),
        &matched,
        std::slice::from_ref(&tmp_root),
    );
    assert!(has_persona_charter(&injected));
    assert!(injected.contains("[임무 페르소나 헌장 (Mission Persona: persona-macro-economist)]"));
    assert!(injected.contains("# 거시 헌장\n핵심 원칙 1"));
    assert!(!injected.contains("description:"));

    // Absent skill file falls back gracefully to unchanged base objective.
    let absent = candidate(Some("백테스트"), None, &[], &[])?;
    let unchanged = append_persona_charter_in(
        "Execute worker slice.".to_owned(),
        &absent,
        std::slice::from_ref(&tmp_root),
    );
    assert_eq!(unchanged, "Execute worker slice.");
    assert!(!has_persona_charter(&unchanged));

    let _ = fs::remove_dir_all(&tmp_root);
    Ok(())
}
