mod blueprint_contracts;
mod compaction_contracts;
mod gate_contracts;
mod roundtable_contracts;
mod upgrade_contracts;
mod v2_contracts;

use std::error::Error;
use std::path::{Path, PathBuf};

use serde_json::{Value, json};
use uuid::Uuid;

use super::prompt::{MAX_PROMPT_BYTES, PromptBuildInput, assemble_step_prompt};
use super::store::{DiscussionStore, NewSessionRecord};
use super::wire::{DiscussionSkillInstructionWire, DiscussionStepStatus, DiscussionStepWire};
use crate::discussion_harness::{DiscussionParticipantRole, load_default_preset};

type TestResult<T = ()> = Result<T, Box<dyn Error>>;

struct TempDir(PathBuf);

impl TempDir {
    fn create(label: &str) -> TestResult<Self> {
        let path = std::env::temp_dir().join(format!("{label}-{}", Uuid::now_v7()));
        std::fs::create_dir_all(&path)?;
        Ok(Self(path))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for TempDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

struct NonSsdWorkspaceDir(PathBuf);

impl NonSsdWorkspaceDir {
    fn create(label: &str) -> TestResult<Self> {
        let path = PathBuf::from("/tmp").join(format!("heterarchy-ws-{label}-{}", Uuid::now_v7()));
        std::fs::create_dir_all(&path)?;
        Ok(Self(path))
    }

    fn path(&self) -> &Path {
        &self.0
    }
}

impl Drop for NonSsdWorkspaceDir {
    fn drop(&mut self) {
        let _ = std::fs::remove_dir_all(&self.0);
    }
}

fn sample_create_payload(goal: &str) -> Value {
    json!({
        "requestId": "req-disc-1",
        "goal": goal,
        "presetId": "standard-debate",
        "maxRounds": 3,
        "models": {
            "a": { "id": "gpt-6.2-sol", "label": "Sol", "provider": "codex", "modelId": "gpt-6.2-sol", "effect": "xhigh" },
            "moderator": { "id": "gpt-6.2-astra", "label": "Astra", "provider": "codex", "modelId": "gpt-6.2-astra", "effect": "high" },
            "b": { "id": "gemini-4-hydrogen", "label": "Hydrogen", "provider": "agy", "modelId": "gemini-4-hydrogen", "effect": "high" }
        },
        "enableWebSearch": true,
        "attachedSkills": ["code-review"],
        "skillInstructions": [{
            "id": "code-review",
            "name": "Code Review",
            "content": "검증 가능한 근거 위주로 리뷰하라."
        }],
        "workspaceId": "ws-alpha",
        "workspaceName": "Alpha",
        "workspacePath": "/tmp/ws-alpha"
    })
}
