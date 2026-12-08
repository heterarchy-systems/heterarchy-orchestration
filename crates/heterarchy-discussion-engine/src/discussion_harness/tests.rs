use std::error::Error;
use std::path::Path;

use super::*;

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

fn minimal_synthetic_toml(schema_version: u32, max_rounds: u32, gate_template: &str) -> String {
    format!(
        r#"
schema_version = {schema_version}
default_max_rounds = {max_rounds}

[system]
participant_preamble = "sys-preamble"
untrusted_turns_guard = "sys-guard"
citation_harness = "sys-cite"
injected_steering_prefix = "sys-steer"

[convergence_gate]
concluded_tag = "CONCLUDED"
continue_tag = "CONTINUE_ROUND"
gate_instruction_template = "{gate_template}"
final_synthesis_instruction = "final-synth"

[[initial_steps]]
round = 1
role = "a"
opening = true
short_label = "r1-a"
title = "t1-a"
instruction = "i1-a"

[[initial_steps]]
round = 1
role = "b"
short_label = "r1-b"
title = "t1-b"
instruction = "i1-b"

[[initial_steps]]
round = 1
role = "moderator"
short_label = "r1-m"
title = "t1-m"
instruction = "i1-m"

[[initial_steps]]
round = 2
role = "a"
short_label = "r2-a"
title = "t2-a"
instruction = "i2-a"

[[initial_steps]]
round = 2
role = "b"
short_label = "r2-b"
title = "t2-b"
instruction = "i2-b"

[[initial_steps]]
round = 2
role = "moderator"
convergence_gate = true
short_label = "r2-m"
title = "t2-m"
instruction = "i2-m"

[[adaptive_round_steps]]
role = "a"
short_label = "ad-{{round}}-a"
title = "ad-{{round}}-ta"
instruction = "ad-ia"

[[adaptive_round_steps]]
role = "b"
short_label = "ad-{{round}}-b"
title = "ad-{{round}}-tb"
instruction = "ad-ib"

[[adaptive_round_steps]]
role = "moderator"
convergence_gate = true
short_label = "ad-gate"
title = "ad-{{round}}-tm"
final_short_label = "ad-final"
final_title = "ad-final-title"
instruction = "ad-im"

[[human_followup_steps]]
role = "moderator"
short_label = "hf-m1"
title = "hf-tm1"
instruction = "hf-im1"

[[human_followup_steps]]
role = "a"
short_label = "hf-a"
title = "hf-ta"
instruction = "hf-ia"

[[human_followup_steps]]
role = "b"
short_label = "hf-b"
title = "hf-tb"
instruction = "hf-ib"

[[human_followup_steps]]
role = "moderator"
convergence_gate = true
short_label = "hf-m2"
title = "hf-tm2"
instruction = "hf-im2"

[injected_steering_step]
role = "moderator"
short_label = "inj-m"
title = "inj-tm"
instruction = "inj-im"
"#
    )
}

#[test]
fn loads_workspace_discussion_harness_toml_and_validates_structure() -> TestResult {
    let harness = load_default()?;
    assert_eq!(harness.schema_version, 1);
    assert_eq!(harness.default_max_rounds, 4);
    assert_eq!(harness.convergence_gate.concluded_tag, "CONCLUDED");
    assert_eq!(harness.convergence_gate.continue_tag, "CONTINUE_ROUND");
    assert!(
        harness
            .convergence_gate
            .gate_instruction_template
            .contains("{current_round}")
    );
    assert!(
        harness
            .convergence_gate
            .gate_instruction_template
            .contains("{max_rounds}")
    );
    assert_eq!(harness.initial_steps.len(), 6);
    assert!(harness.initial_steps[0].opening);
    assert!(!harness.initial_steps[0].convergence_gate);
    assert!(harness.initial_steps[5].convergence_gate);
    assert_eq!(harness.initial_steps[0].step_index, 0);
    assert_eq!(harness.initial_steps[5].step_index, 5);
    assert_eq!(harness.adaptive_round_steps.len(), 3);
    assert!(
        harness.adaptive_round_steps[0]
            .short_label
            .contains("{round}")
    );
    assert!(
        harness.adaptive_round_steps[1]
            .short_label
            .contains("{round}")
    );
    assert!(harness.adaptive_round_steps[2].convergence_gate);
    assert!(harness.adaptive_round_steps[2].final_short_label.is_some());
    assert!(harness.adaptive_round_steps[2].final_title.is_some());
    assert_eq!(harness.human_followup_steps.len(), 4);
    assert!(harness.human_followup_steps[3].convergence_gate);
    assert_eq!(
        harness.injected_steering_step.role,
        DiscussionParticipantRole::Moderator
    );
    Ok(())
}

#[test]
fn rejects_invalid_schema_versions_placeholders_and_unknown_fields() {
    let valid = minimal_synthetic_toml(
        1,
        4,
        "round {current_round}/{max_rounds} CONCLUDED CONTINUE_ROUND",
    );
    assert!(parse_and_validate(&valid).is_ok());

    let bad_version = minimal_synthetic_toml(
        2,
        4,
        "round {current_round}/{max_rounds} CONCLUDED CONTINUE_ROUND",
    );
    assert_eq!(
        parse_and_validate(&bad_version).err(),
        Some(DiscussionHarnessError::InvalidSchema)
    );

    let bad_rounds = minimal_synthetic_toml(
        1,
        1,
        "round {current_round}/{max_rounds} CONCLUDED CONTINUE_ROUND",
    );
    assert_eq!(
        parse_and_validate(&bad_rounds).err(),
        Some(DiscussionHarnessError::InvalidSchema)
    );

    let missing_placeholder = minimal_synthetic_toml(1, 4, "CONCLUDED CONTINUE_ROUND");
    assert_eq!(
        parse_and_validate(&missing_placeholder).err(),
        Some(DiscussionHarnessError::InvalidSchema)
    );

    let unknown_field = format!("{valid}\nextra_field = true\n");
    assert_eq!(
        parse_and_validate(&unknown_field).err(),
        Some(DiscussionHarnessError::InvalidToml)
    );

    assert_eq!(
        load_from_path(Path::new("")).err(),
        Some(DiscussionHarnessError::InvalidPath)
    );

    let half_blind = valid.replacen(
        "round = 1\nrole = \"a\"\nopening = true",
        "round = 1\nrole = \"a\"\nopening = true\nblind_parallel = true",
        1,
    );
    assert_eq!(
        parse_and_validate(&half_blind).err(),
        Some(DiscussionHarnessError::InvalidSchema)
    );
}

#[test]
fn discussion_harness_validates_tiered_timeouts_and_rejects_inverted_bounds() -> TestResult {
    let loaded = parse_and_validate(BUNDLED_DISCUSSION_HARNESS_TOML)?;
    assert_eq!(
        loaded.timeouts.turn_timeout_for("medium", false),
        std::time::Duration::from_mins(15)
    );
    assert_eq!(
        loaded.timeouts.turn_timeout_for("medium", true),
        std::time::Duration::from_mins(30)
    );
    assert_eq!(
        loaded.timeouts.turn_timeout_for("high", false),
        std::time::Duration::from_mins(30)
    );
    assert_eq!(
        loaded.timeouts.turn_timeout_for("xhigh", false),
        std::time::Duration::from_mins(45)
    );
    let wire_json = serde_json::to_value(&loaded)?;
    assert!(wire_json.get("timeouts").is_none());

    let inverted = BUNDLED_DISCUSSION_HARNESS_TOML.replace(
        "standard_turn_secs = 900\nhigh_turn_secs = 1800",
        "standard_turn_secs = 2000\nhigh_turn_secs = 1800",
    );
    assert_eq!(
        parse_and_validate(&inverted).err(),
        Some(DiscussionHarnessError::InvalidSchema)
    );
    Ok(())
}

#[test]
fn discussion_harness_context_budgets_do_not_alter_frozen_prompt_bundle_digest() -> TestResult {
    use crate::discussion::wire::{DiscussionFrozenPromptBundle, compute_prompt_bundle_sha256};

    let harness = parse_and_validate(BUNDLED_DISCUSSION_HARNESS_TOML)?;
    let harness_json = serde_json::to_value(&harness)?;
    assert!(
        harness_json.get("contextBudgets").is_none(),
        "DiscussionHarnessResponse must never serialize contextBudgets into frozen bundles"
    );

    let bundle =
        DiscussionFrozenPromptBundle::capture_current(&harness, None, false, 1_700_000_000_000);
    let legacy_json = serde_json::to_string(&bundle)?;
    assert!(!legacy_json.contains("contextBudgets"));
    let restored: DiscussionFrozenPromptBundle = serde_json::from_str(&legacy_json)?;
    assert_eq!(
        restored.bundle_sha256,
        compute_prompt_bundle_sha256(&restored)
    );

    let http_dto = DiscussionHarnessHttpResponse {
        harness,
        context_budgets: DiscussionHarnessContextBudgetsWire::canonical(),
    };
    let http_json = serde_json::to_value(&http_dto)?;
    assert_eq!(http_json["contextBudgets"]["perSkillCapTokens"], 16_000);
    assert_eq!(http_json["contextBudgets"]["maxAttachedSkills"], 32);
    Ok(())
}
