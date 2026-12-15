use std::error::Error;
use std::fs;
use std::path::PathBuf;

use heterarchy_orchestration_runtime::TeamDagRunMemberCandidate;
use heterarchy_orchestration_sessions::{CliEngine, ExecutionPreference};
use uuid::Uuid;

use super::{
    MAX_PERSONA_CHARTER_BYTES, append_available_persona_skills_catalog,
    append_persona_charter_by_id_in, append_persona_charter_in, clamp_charter_body,
    discover_installed_persona_skills, has_persona_charter, resolve_persona_skill_id,
    strip_yaml_frontmatter,
};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

fn candidate(
    team_role: Option<&str>,
    profile_name: Option<&str>,
    persona_skill_id: Option<&str>,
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
        persona_skill_id: persona_skill_id.map(str::to_owned),
        execution_preference: pref,
        preferred_model: None,
        base_capabilities: base_caps.iter().map(|s| (*s).to_owned()).collect(),
    })
}

#[test]
fn never_guesses_persona_from_role_or_profile_name_substrings() -> TestResult {
    for (role, name) in [
        (Some("Order API Developer"), Some("Backend Order Service")),
        (Some("Microservice Architect"), Some("Micro Core")),
        (Some("Packet Loss Diagnostics"), Some("Network Loss Agent")),
        (Some("거시경제 분석"), Some("거시 전략가")),
        (Some("백테스트 엔지니어"), Some("Quant Backtester")),
        (Some("투자 총괄 CIO"), Some("CEO Agent")),
        (Some("general reviewer"), Some("Core Agent")),
    ] {
        let cand = candidate(role, name, None, &[], &[])?;
        assert_eq!(
            resolve_persona_skill_id(&cand),
            None,
            "must never guess persona for role={role:?}, name={name:?}"
        );
    }
    Ok(())
}

#[test]
fn rejects_path_traversal_and_malformed_persona_bindings_fail_closed() -> TestResult {
    for bad in [
        "../etc/passwd",
        "foo/bar",
        "foo\\bar",
        "-leading-dash",
        "UpperCase",
    ] {
        // Invalid explicit persona_skill_id fails closed even when legacy tags are valid.
        let explicit_bad = candidate(
            Some("Order API Developer"),
            None,
            Some(bad),
            &["persona:persona-quant-ceo"],
            &["persona:persona-paper-trader"],
        )?;
        assert_eq!(resolve_persona_skill_id(&explicit_bad), None, "id={bad}");

        let tag = format!("persona:{bad}");
        let exec_cand = candidate(None, None, None, &[&tag], &[])?;
        assert_eq!(resolve_persona_skill_id(&exec_cand), None, "tag={tag}");
        let base_cand = candidate(None, None, None, &[], &[&tag])?;
        assert_eq!(resolve_persona_skill_id(&base_cand), None, "tag={tag}");
    }
    let empty_tag = candidate(None, None, None, &["persona:"], &[])?;
    assert_eq!(resolve_persona_skill_id(&empty_tag), None);

    let overlong = "a".repeat(65);
    let overlong_explicit = candidate(None, None, Some(&overlong), &[], &[])?;
    assert_eq!(resolve_persona_skill_id(&overlong_explicit), None);
    let overlong_tag = format!("persona:{overlong}");
    let overlong_cand = candidate(None, None, None, &[], &[&overlong_tag])?;
    assert_eq!(resolve_persona_skill_id(&overlong_cand), None);
    Ok(())
}

#[test]
fn explicit_persona_skill_id_takes_priority_over_legacy_capability_tags() -> TestResult {
    let explicit = candidate(
        Some("Order API Developer"),
        Some("Worker One"),
        Some("persona-custom-auditor"),
        &["persona:persona-quant-ceo"],
        &["persona:persona-paper-trader"],
    )?;
    assert_eq!(
        resolve_persona_skill_id(&explicit).as_deref(),
        Some("persona-custom-auditor")
    );

    // Legacy explicit persona:<skill-id> capability tags remain supported in priority order.
    let exec_tag = candidate(
        Some("Order API Developer"),
        None,
        None,
        &["persona:persona-quant-ceo"],
        &["persona:persona-paper-trader"],
    )?;
    assert_eq!(
        resolve_persona_skill_id(&exec_tag).as_deref(),
        Some("persona-quant-ceo")
    );

    let base_tag = candidate(
        None,
        None,
        None,
        &[],
        &["code", "persona:persona-risk-underwriter"],
    )?;
    assert_eq!(
        resolve_persona_skill_id(&base_tag).as_deref(),
        Some("persona-risk-underwriter")
    );
    Ok(())
}

#[test]
fn strips_frontmatter_clamps_utf8_and_injects_by_explicit_id_only() -> TestResult {
    let raw = "---\nname: persona-alpha-analyst\ndescription: \"test\"\n---\n\n# Alpha Charter\nPrinciple 1\n";
    assert_eq!(
        strip_yaml_frontmatter(raw).trim(),
        "# Alpha Charter\nPrinciple 1"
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
    let skill_dir = tmp_root.join("persona-alpha-analyst");
    fs::create_dir_all(&skill_dir)?;
    fs::write(skill_dir.join("SKILL.md"), raw)?;

    let matched = candidate(
        Some("Order API Developer"),
        None,
        Some("persona-alpha-analyst"),
        &[],
        &[],
    )?;
    let injected = append_persona_charter_in(
        "Execute worker slice.".to_owned(),
        &matched,
        std::slice::from_ref(&tmp_root),
    );
    assert!(has_persona_charter(&injected));
    assert!(injected.contains("[임무 페르소나 헌장 (Mission Persona: persona-alpha-analyst)]"));
    assert!(injected.contains("# Alpha Charter\nPrinciple 1"));
    assert!(!injected.contains("description:"));

    // Direct append_persona_charter_by_id_in is idempotent when charter is already present.
    let again = append_persona_charter_by_id_in(
        injected.clone(),
        "persona-alpha-analyst",
        std::slice::from_ref(&tmp_root),
    );
    assert_eq!(again, injected);

    // Absent skill file falls back gracefully to unchanged base objective.
    let absent = candidate(None, None, Some("persona-not-installed"), &[], &[])?;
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

#[test]
fn discovers_persona_skills_dynamically_with_dedup_sort_clamp_and_cap() -> TestResult {
    let base: PathBuf = std::env::temp_dir().join(format!(
        "heterarchy-persona-discovery-test-{}",
        Uuid::now_v7()
    ));
    let root_a = base.join("root-a");
    let root_b = base.join("root-b");
    fs::create_dir_all(&root_a)?;
    fs::create_dir_all(&root_b)?;

    // Non-persona skill and invalid names must be ignored.
    fs::create_dir_all(root_a.join("rust-contract-evolution"))?;
    fs::write(
        root_a.join("rust-contract-evolution/SKILL.md"),
        "---\ndescription: Non-persona skill\n---\nBody",
    )?;
    fs::create_dir_all(root_a.join("persona-UpperCase"))?;
    fs::write(
        root_a.join("persona-UpperCase/SKILL.md"),
        "---\ndescription: Invalid uppercase\n---\nBody",
    )?;

    // Duplicate across roots: earlier root wins.
    fs::create_dir_all(root_a.join("persona-beta"))?;
    fs::write(
        root_a.join("persona-beta/SKILL.md"),
        "---\nname: persona-beta\ndescription: \"Primary root beta description\"\n---\nBody",
    )?;
    fs::create_dir_all(root_b.join("persona-beta"))?;
    fs::write(
        root_b.join("persona-beta/SKILL.md"),
        "---\nname: persona-beta\ndescription: \"Secondary shadow description\"\n---\nBody",
    )?;

    // Multi-line folded description exceeding 120 chars must collapse and clamp cleanly.
    let long_desc = "word ".repeat(40);
    fs::create_dir_all(root_b.join("persona-alpha"))?;
    fs::write(
        root_b.join("persona-alpha/SKILL.md"),
        format!(
            "---\nname: persona-alpha\ndescription: >\n  {long_desc}\n  trailing line\n---\nBody"
        ),
    )?;

    // Seed 35 extra persona skills to verify deterministic 32-item cap + sorted order.
    for idx in 0..35 {
        let id = format!("persona-z-{idx:02}");
        fs::create_dir_all(root_b.join(&id))?;
        fs::write(
            root_b.join(&id).join("SKILL.md"),
            format!("---\ndescription: Skill {idx:02}\n---\nBody"),
        )?;
    }

    let skills = discover_installed_persona_skills(&[root_a, root_b]);
    assert_eq!(skills.len(), 32);
    assert_eq!(skills[0].0, "persona-alpha");
    assert!(skills[0].1.chars().count() <= 120);
    assert!(skills[0].1.ends_with('…'));
    assert!(!skills[0].1.contains('\n'));
    assert_eq!(
        skills[1],
        (
            "persona-beta".to_owned(),
            "Primary root beta description".to_owned()
        )
    );
    assert_eq!(skills[2].0, "persona-z-00");
    assert_eq!(skills[31].0, "persona-z-29");

    let rendered = append_available_persona_skills_catalog("Base".to_owned(), &skills[..2]);
    assert!(rendered.contains("Available Persona Skills (optional members[].personaSkillId):"));
    assert!(rendered.contains("- persona-beta: Primary root beta description"));
    assert_eq!(
        append_available_persona_skills_catalog("Base".to_owned(), &[]),
        "Base"
    );

    let _ = fs::remove_dir_all(&base);
    Ok(())
}
