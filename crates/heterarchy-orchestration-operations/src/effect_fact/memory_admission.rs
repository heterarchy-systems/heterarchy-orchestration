//! Typed G5 `Synthesizer` settlement memory admission contracts, Vault-relative path guards,
//! deterministic `dag-memory:<dag_run_id>:<candidate_slug>` keys, and immutable DAG provenance.

use std::collections::BTreeSet;
use std::fmt::Write as _;

use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

pub const MAX_CANDIDATES_PER_SETTLEMENT: usize = 32;
pub(crate) const MAX_CANDIDATE_TITLE_CHARS: usize = 300;
pub(crate) const MAX_CANDIDATE_PATH_CHARS: usize = 512;
pub(crate) const MAX_CANDIDATE_FILENAME_CHARS: usize = 47; // Strict `< 48` chars invariant
pub(crate) const MAX_CANDIDATE_BODY_CHARS: usize = 131_072;
pub(crate) const MAX_CANDIDATE_RATIONALE_CHARS: usize = 1_000;
pub(crate) const MAX_CANDIDATE_PROJECT_CHARS: usize = 200;
pub(crate) const MAX_CANDIDATE_TYPE_CHARS: usize = 64;
pub(crate) const MAX_CANDIDATE_TAGS: usize = 32;
pub(crate) const MAX_CANDIDATE_SLUG_CHARS: usize = 64;

/// Closed three-tier memory admission verdict emitted at DAG settlement.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum MemoryAdmissionDisposition {
    AdmittedAuto,
    DeferredToDecisionInbox,
    RejectedEphemeral,
}

impl MemoryAdmissionDisposition {
    #[must_use]
    pub const fn as_str(self) -> &'static str {
        match self {
            Self::AdmittedAuto => "ADMITTED_AUTO",
            Self::DeferredToDecisionInbox => "DEFERRED_TO_DECISION_INBOX",
            Self::RejectedEphemeral => "REJECTED_EPHEMERAL",
        }
    }
}

/// Immutable run, converged Git commit, `#seq` window, and Verifier digest provenance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct MemorySettlementProvenance {
    pub dag_run_id: Uuid,
    pub workspace_id: Uuid,
    pub converged_commit_oid: String,
    pub event_seq_start: u64,
    pub event_seq_end: u64,
    pub verification_receipt_sha256: String,
}

impl MemorySettlementProvenance {
    /// Construct and validate immutable DAG settlement memory provenance.
    ///
    /// # Errors
    /// Rejects nil UUIDs, invalid commit OIDs, reversed or zero `#seq` windows, and
    /// non-lowercase-hex or zero `verification_receipt_sha256`.
    pub fn new(
        dag_run_id: Uuid,
        workspace_id: Uuid,
        converged_commit_oid: String,
        event_seq_start: u64,
        event_seq_end: u64,
        verification_receipt_sha256: String,
    ) -> Result<Self, MemoryAdmissionValidationError> {
        let provenance = Self {
            dag_run_id,
            workspace_id,
            converged_commit_oid,
            event_seq_start,
            event_seq_end,
            verification_receipt_sha256,
        };
        provenance.validate()?;
        Ok(provenance)
    }

    /// Validate all provenance identity, range, and cryptographic digest invariants.
    ///
    /// # Errors
    /// Returns [`MemoryAdmissionValidationError`] if any provenance field is invalid.
    pub fn validate(&self) -> Result<(), MemoryAdmissionValidationError> {
        if self.dag_run_id.is_nil() {
            return Err(MemoryAdmissionValidationError::NilIdentity("dagRunId"));
        }
        if self.workspace_id.is_nil() {
            return Err(MemoryAdmissionValidationError::NilIdentity("workspaceId"));
        }
        let oid = self.converged_commit_oid.trim();
        if !(40..=64).contains(&oid.len()) || !oid.bytes().all(|b| b.is_ascii_hexdigit()) {
            return Err(MemoryAdmissionValidationError::InvalidCommitOid);
        }
        if self.event_seq_start < 1 || self.event_seq_end < self.event_seq_start {
            return Err(MemoryAdmissionValidationError::InvalidEventSeqRange {
                start: self.event_seq_start,
                end: self.event_seq_end,
            });
        }
        if !is_nonzero_lowercase_sha256_hex(&self.verification_receipt_sha256) {
            return Err(MemoryAdmissionValidationError::InvalidVerificationDigest);
        }
        Ok(())
    }

    /// Format inclusive `#seq` range matching Gateway (`<start>..<end>`).
    #[must_use]
    pub fn event_seq_range(&self) -> String {
        format!("{}..{}", self.event_seq_start, self.event_seq_end)
    }
}

/// One typed `Synthesizer` settlement memory candidate tagged with admission disposition.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SettlementMemoryAdmissionCandidate {
    pub candidate_slug: String,
    pub title: String,
    pub target_path: String,
    #[serde(default)]
    pub project: Option<String>,
    #[serde(default)]
    pub tags: Vec<String>,
    pub markdown_body: String,
    pub disposition: MemoryAdmissionDisposition,
    pub rationale: String,
    #[serde(default = "default_alexandria_type")]
    pub alexandria_type: String,
}

fn default_alexandria_type() -> String {
    "implementation_history".to_owned()
}

impl SettlementMemoryAdmissionCandidate {
    /// Derive deterministic G5 Alexandria idempotency key `dag-memory:<dag_run_id>:<candidate_slug>`.
    #[must_use]
    pub fn idempotency_key(&self, dag_run_id: Uuid) -> String {
        format!("dag-memory:{dag_run_id}:{}", self.candidate_slug)
    }

    /// Annotate `markdown_body` with an immutable provenance block if not already present.
    #[must_use]
    pub fn compose_provenance_markdown(&self, provenance: &MemorySettlementProvenance) -> String {
        let marker = format!("`dagRunId`: `{}`", provenance.dag_run_id);
        if self.markdown_body.contains(&marker) {
            return self.markdown_body.clone();
        }
        let mut out = self.markdown_body.trim_end().to_owned();
        let _ = write!(
            out,
            "\n\n<!-- DAG-MEMORY-PROVENANCE:START -->\n\
             - `dagRunId`: `{}`\n\
             - `convergedCommitOid`: `{}`\n\
             - `eventSeqRange`: `{}`\n\
             - `verificationReceiptSha256`: `{}`\n\
             <!-- DAG-MEMORY-PROVENANCE:END -->\n",
            provenance.dag_run_id,
            provenance.converged_commit_oid.trim(),
            provenance.event_seq_range(),
            provenance.verification_receipt_sha256,
        );
        out
    }

    /// Validate slug syntax, bounded strings, and clean Vault-relative POSIX `targetPath`
    /// (enforcing strict `< 48`-char filename length).
    ///
    /// # Errors
    /// Returns [`MemoryAdmissionValidationError`] if any invariant fails.
    pub fn validate(&self) -> Result<(), MemoryAdmissionValidationError> {
        if !is_valid_candidate_slug(&self.candidate_slug) {
            return Err(MemoryAdmissionValidationError::InvalidCandidateSlug(
                self.candidate_slug.clone(),
            ));
        }
        validate_bounded_text(&self.title, MAX_CANDIDATE_TITLE_CHARS, true, "title")?;
        validate_vault_relative_target_path(&self.target_path)?;
        if let Some(project) = &self.project {
            validate_bounded_text(project, MAX_CANDIDATE_PROJECT_CHARS, true, "project")?;
        }
        if self.tags.len() > MAX_CANDIDATE_TAGS {
            return Err(MemoryAdmissionValidationError::TooManyTags(self.tags.len()));
        }
        for tag in &self.tags {
            validate_bounded_text(tag, 64, true, "tags[]")?;
        }
        validate_bounded_text(
            &self.markdown_body,
            MAX_CANDIDATE_BODY_CHARS,
            false,
            "markdownBody",
        )?;
        validate_bounded_text(
            &self.rationale,
            MAX_CANDIDATE_RATIONALE_CHARS,
            false,
            "rationale",
        )?;
        validate_bounded_text(
            &self.alexandria_type,
            MAX_CANDIDATE_TYPE_CHARS,
            true,
            "alexandriaType",
        )?;
        Ok(())
    }
}

/// Validated, deduplicated batch of G5 settlement memory admission candidates bound to provenance.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase", deny_unknown_fields)]
pub struct SettlementMemoryAdmissionBatch {
    pub provenance: MemorySettlementProvenance,
    pub candidates: Vec<SettlementMemoryAdmissionCandidate>,
}

impl SettlementMemoryAdmissionBatch {
    /// Construct and validate a complete G5 settlement admission batch (`1..=32` unique slugs).
    ///
    /// # Errors
    /// Rejects invalid provenance, empty or oversized batches, invalid candidate paths/slugs,
    /// and duplicate `candidateSlug` entries within the batch.
    pub fn new(
        provenance: MemorySettlementProvenance,
        candidates: Vec<SettlementMemoryAdmissionCandidate>,
    ) -> Result<Self, MemoryAdmissionValidationError> {
        provenance.validate()?;
        if candidates.is_empty() || candidates.len() > MAX_CANDIDATES_PER_SETTLEMENT {
            return Err(MemoryAdmissionValidationError::InvalidBatchSize(
                candidates.len(),
            ));
        }
        let mut seen_slugs = BTreeSet::new();
        for candidate in &candidates {
            candidate.validate()?;
            if !seen_slugs.insert(candidate.candidate_slug.as_str()) {
                return Err(MemoryAdmissionValidationError::DuplicateCandidateSlug(
                    candidate.candidate_slug.clone(),
                ));
            }
        }
        Ok(Self {
            provenance,
            candidates,
        })
    }

    /// Return deterministic idempotency keys (`dag-memory:<dag_run_id>:<candidate_slug>`)
    /// matching candidate order.
    #[must_use]
    pub fn idempotency_keys(&self) -> Vec<String> {
        self.candidates
            .iter()
            .map(|c| c.idempotency_key(self.provenance.dag_run_id))
            .collect()
    }

    /// Partition candidates by admission tier preserving batch order.
    #[must_use]
    pub fn partition_by_disposition(
        &self,
    ) -> (
        Vec<&SettlementMemoryAdmissionCandidate>,
        Vec<&SettlementMemoryAdmissionCandidate>,
        Vec<&SettlementMemoryAdmissionCandidate>,
    ) {
        let mut auto_admitted = Vec::new();
        let mut deferred = Vec::new();
        let mut rejected = Vec::new();
        for candidate in &self.candidates {
            match candidate.disposition {
                MemoryAdmissionDisposition::AdmittedAuto => auto_admitted.push(candidate),
                MemoryAdmissionDisposition::DeferredToDecisionInbox => deferred.push(candidate),
                MemoryAdmissionDisposition::RejectedEphemeral => rejected.push(candidate),
            }
        }
        (auto_admitted, deferred, rejected)
    }
}

/// Fail-closed validation rejection for G5 settlement memory admission provenance or candidates.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum MemoryAdmissionValidationError {
    #[error("memory provenance '{0}' must not be nil")]
    NilIdentity(&'static str),
    #[error("memory provenance convergedCommitOid must be 40..=64 hex characters")]
    InvalidCommitOid,
    #[error(
        "memory provenance eventSeq range {start}..{end} is invalid (requires 1 <= start <= end)"
    )]
    InvalidEventSeqRange { start: u64, end: u64 },
    #[error("memory provenance verificationReceiptSha256 must be nonzero 64-char lowercase hex")]
    InvalidVerificationDigest,
    #[error("memory candidateSlug '{0}' must match ^[a-z0-9][a-z0-9-]{{0,63}}$")]
    InvalidCandidateSlug(String),
    #[error("duplicate memory candidateSlug '{0}' in settlement batch")]
    DuplicateCandidateSlug(String),
    #[error("memory candidate targetPath '{0}' must be a clean Vault-relative POSIX path")]
    InvalidTargetPath(String),
    #[error("memory candidate targetPath filename '{0}' must be strictly fewer than 48 characters")]
    TargetFilenameTooLong(String),
    #[error("memory candidate field '{0}' must be non-blank and within length/control bounds")]
    InvalidField(&'static str),
    #[error("memory candidate tags count {0} exceeds max {MAX_CANDIDATE_TAGS}")]
    TooManyTags(usize),
    #[error("memory batch candidate count {0} must be within 1..={MAX_CANDIDATES_PER_SETTLEMENT}")]
    InvalidBatchSize(usize),
}

/// Validate a clean Vault-relative POSIX path and enforce filename `< 48` characters.
///
/// # Errors
/// Returns [`MemoryAdmissionValidationError::InvalidTargetPath`] on absolute/backslash/`.`/`..`/control
/// violations and [`MemoryAdmissionValidationError::TargetFilenameTooLong`] when the final filename
/// segment reaches or exceeds 48 characters.
pub fn validate_vault_relative_target_path(
    raw_path: &str,
) -> Result<String, MemoryAdmissionValidationError> {
    if raw_path.chars().any(char::is_control) {
        return Err(MemoryAdmissionValidationError::InvalidTargetPath(
            raw_path.to_owned(),
        ));
    }
    let trimmed = raw_path.trim();
    if trimmed.is_empty()
        || trimmed.chars().count() > MAX_CANDIDATE_PATH_CHARS
        || trimmed.starts_with('/')
        || trimmed.ends_with('/')
        || trimmed.contains('\\')
    {
        return Err(MemoryAdmissionValidationError::InvalidTargetPath(
            raw_path.to_owned(),
        ));
    }
    let mut last_segment = "";
    for segment in trimmed.split('/') {
        if segment.is_empty() || segment == "." || segment == ".." {
            return Err(MemoryAdmissionValidationError::InvalidTargetPath(
                raw_path.to_owned(),
            ));
        }
        last_segment = segment;
    }
    if last_segment == ".md" || last_segment.is_empty() {
        return Err(MemoryAdmissionValidationError::InvalidTargetPath(
            raw_path.to_owned(),
        ));
    }
    if last_segment.chars().count() > MAX_CANDIDATE_FILENAME_CHARS {
        return Err(MemoryAdmissionValidationError::TargetFilenameTooLong(
            last_segment.to_owned(),
        ));
    }
    Ok(trimmed.to_owned())
}

#[must_use]
pub fn is_valid_candidate_slug(slug: &str) -> bool {
    let mut bytes = slug.bytes();
    let Some(first) = bytes.next() else {
        return false;
    };
    if !(first.is_ascii_lowercase() || first.is_ascii_digit()) {
        return false;
    }
    slug.len() <= MAX_CANDIDATE_SLUG_CHARS
        && bytes.all(|b| b.is_ascii_lowercase() || b.is_ascii_digit() || b == b'-')
}

fn is_nonzero_lowercase_sha256_hex(hex: &str) -> bool {
    hex.len() == 64
        && hex.bytes().all(|b| matches!(b, b'0'..=b'9' | b'a'..=b'f'))
        && hex.bytes().any(|b| b != b'0')
}

fn validate_bounded_text(
    value: &str,
    max_chars: usize,
    reject_newlines: bool,
    label: &'static str,
) -> Result<(), MemoryAdmissionValidationError> {
    if reject_newlines && value.chars().any(char::is_control) {
        return Err(MemoryAdmissionValidationError::InvalidField(label));
    }
    if !reject_newlines
        && value
            .chars()
            .any(|ch| ch.is_control() && !matches!(ch, '\n' | '\r' | '\t'))
    {
        return Err(MemoryAdmissionValidationError::InvalidField(label));
    }
    let trimmed = value.trim();
    if trimmed.is_empty() || trimmed.chars().count() > max_chars {
        return Err(MemoryAdmissionValidationError::InvalidField(label));
    }
    Ok(())
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sample_provenance() -> MemorySettlementProvenance {
        MemorySettlementProvenance {
            dag_run_id: Uuid::from_u128(0xAA01_0000_0000_7000_8000_0000_0000_0001),
            workspace_id: Uuid::from_u128(0xAA02_0000_0000_7000_8000_0000_0000_0002),
            converged_commit_oid: "0123456789abcdef0123456789abcdef01234567".to_owned(),
            event_seq_start: 10,
            event_seq_end: 24,
            verification_receipt_sha256: "a".repeat(64),
        }
    }

    fn sample_candidate(slug: &str, path: &str) -> SettlementMemoryAdmissionCandidate {
        SettlementMemoryAdmissionCandidate {
            candidate_slug: slug.to_owned(),
            title: "Bounded settlement memory decision".to_owned(),
            target_path: path.to_owned(),
            project: Some("heterarchy".to_owned()),
            tags: vec!["dag".to_owned(), "settlement".to_owned()],
            markdown_body: "# Decision\nVerified contract boundaries.".to_owned(),
            disposition: MemoryAdmissionDisposition::DeferredToDecisionInbox,
            rationale: "ADR-grade architectural boundary decision".to_owned(),
            alexandria_type: "implementation_history".to_owned(),
        }
    }

    #[test]
    fn batch_enforces_provenance_slugs_vault_paths_48char_filename_and_idempotency_key()
    -> Result<(), Box<dyn std::error::Error>> {
        let provenance = sample_provenance();
        let dag_run_id = provenance.dag_run_id;
        let auto_cand = SettlementMemoryAdmissionCandidate {
            disposition: MemoryAdmissionDisposition::AdmittedAuto,
            ..sample_candidate("g5-auto-note", "Contexts/History/short-note.md")
        };
        let inbox_cand = sample_candidate("g5-adr-decision", "Contexts/ADR/decision-note.md");
        let batch =
            SettlementMemoryAdmissionBatch::new(provenance.clone(), vec![auto_cand, inbox_cand])?;

        assert_eq!(
            batch.idempotency_keys(),
            vec![
                format!("dag-memory:{dag_run_id}:g5-auto-note"),
                format!("dag-memory:{dag_run_id}:g5-adr-decision"),
            ]
        );
        let (auto, deferred, rejected) = batch.partition_by_disposition();
        assert_eq!(auto.len(), 1);
        assert_eq!(deferred.len(), 1);
        assert!(rejected.is_empty());

        let md = batch.candidates[0].compose_provenance_markdown(&provenance);
        assert!(md.contains(&format!("`dagRunId`: `{dag_run_id}`")));
        assert!(md.contains("`eventSeqRange`: `10..24`"));

        // Duplicate slug within batch rejected fail-closed.
        let dup_batch = SettlementMemoryAdmissionBatch::new(
            provenance.clone(),
            vec![
                sample_candidate("same-slug", "Contexts/a.md"),
                sample_candidate("same-slug", "Contexts/b.md"),
            ],
        );
        assert_eq!(
            dup_batch,
            Err(MemoryAdmissionValidationError::DuplicateCandidateSlug(
                "same-slug".to_owned()
            ))
        );

        // Filename >= 48 characters rejected fail-closed.
        let long_name = format!("Contexts/{}.md", "a".repeat(45));
        assert_eq!(long_name.rsplit('/').next().map(str::len), Some(48));
        let long_err = validate_vault_relative_target_path(&long_name);
        assert!(matches!(
            long_err,
            Err(MemoryAdmissionValidationError::TargetFilenameTooLong(_))
        ));

        // Path traversal / absolute / backslash / uppercase slug rejected fail-closed.
        for bad_path in ["/abs/path.md", "win\\path.md", "../escape.md", "a/./b.md"] {
            assert!(matches!(
                validate_vault_relative_target_path(bad_path),
                Err(MemoryAdmissionValidationError::InvalidTargetPath(_))
            ));
        }
        assert!(matches!(
            SettlementMemoryAdmissionBatch::new(
                provenance.clone(),
                vec![sample_candidate("Bad_Slug", "Contexts/ok.md")],
            ),
            Err(MemoryAdmissionValidationError::InvalidCandidateSlug(_))
        ));

        // Zero SHA-256 verification digest & reversed seq range rejected fail-closed.
        let zero_digest = MemorySettlementProvenance {
            verification_receipt_sha256: "0".repeat(64),
            ..provenance.clone()
        };
        assert_eq!(
            zero_digest.validate(),
            Err(MemoryAdmissionValidationError::InvalidVerificationDigest)
        );
        let bad_seq = MemorySettlementProvenance {
            event_seq_start: 30,
            event_seq_end: 20,
            ..provenance
        };
        assert_eq!(
            bad_seq.validate(),
            Err(MemoryAdmissionValidationError::InvalidEventSeqRange { start: 30, end: 20 })
        );
        Ok(())
    }
}
