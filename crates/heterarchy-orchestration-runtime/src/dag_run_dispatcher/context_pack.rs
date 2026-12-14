//! `G3` bounded turn-start context pack injection, per-member Round-2+
//! `(context_id, content_hash)` deduplication, and `<= 1.5s` fail-open assembly.

use std::collections::{BTreeMap, BTreeSet};
use std::fmt::Write as _;
use std::future::Future;
use std::time::Duration;

use serde::{Deserialize, Serialize};
use thiserror::Error;
use uuid::Uuid;

/// Hard UTF-8 byte ceiling for the injected `CodeGraph` slice (`12,000` bytes).
pub const MAX_CODEGRAPH_SLICE_BYTES: usize = 12_000;
/// Hard UTF-8 byte ceiling for the injected Alexandria brief slice (`16,000` bytes).
pub const MAX_ALEXANDRIA_BRIEF_BYTES: usize = 16_000;
/// Maximum active Alexandria brief records per turn context pack (`8`).
pub const MAX_ALEXANDRIA_RECORDS: usize = 8;
/// Strict fail-open auxiliary assembly timeout ceiling (`1,500ms`).
pub const TURN_CONTEXT_PACK_TIMEOUT_MS: u64 = 1_500;
/// Strict fail-open auxiliary assembly timeout duration (`1.5s`).
pub const TURN_CONTEXT_PACK_TIMEOUT: Duration = Duration::from_millis(TURN_CONTEXT_PACK_TIMEOUT_MS);
const MAX_TRACKED_CONTEXT_RUNS: usize = 256;
const MAX_TRACKED_DELIVERED_ENTRIES_PER_MEMBER: usize = 256;

/// Validation failures for inbound [`TurnContextPack`] payloads.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum ContextPackError {
    #[error("turnContextPack.packId must be a non-blank string <= 128 bytes")]
    InvalidPackId,
    #[error("turnContextPack.codeGraphSlice exceeds {MAX_CODEGRAPH_SLICE_BYTES} UTF-8 bytes")]
    CodeGraphBudgetExceeded,
    #[error(
        "turnContextPack.alexandriaBriefSlice exceeds {MAX_ALEXANDRIA_BRIEF_BYTES} UTF-8 bytes"
    )]
    AlexandriaBudgetExceeded,
    #[error("turnContextPack.alexandriaBriefSlice exceeds {MAX_ALEXANDRIA_RECORDS} entries")]
    AlexandriaRecordBudgetExceeded,
}

/// Member-scoped `(contextId, contentHash)` identity pair used for Round-2+ dedup.
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct DeliveredContextHash {
    pub context_id: String,
    pub content_hash: String,
}

/// Compact impacted `CodeGraph` symbol signature matching Gateway `CodeGraphSignatureRecordSchema`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CodeGraphSignatureRecord {
    pub symbol_name: String,
    pub qualified_name: String,
    pub kind: String,
    pub file_path: String,
    pub start_line: u32,
    pub signature: String,
    pub symbol_digest: String,
}

/// Compact 1-hop caller or callee relation matching Gateway `CodeGraphHopRelationSchema`.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CodeGraphHopRelation {
    pub direction: String,
    pub symbol_name: String,
    pub target_name: String,
    pub file_path: String,
    pub line: u32,
}

/// Bounded `CodeGraph` context slice capped strictly at `<= 12,000` UTF-8 bytes.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CodeGraphSlice {
    #[serde(default)]
    pub signatures: Vec<CodeGraphSignatureRecord>,
    #[serde(default)]
    pub hop_relations: Vec<CodeGraphHopRelation>,
    #[serde(default)]
    pub affected_tests: Vec<String>,
    #[serde(default)]
    pub rendered_markdown: String,
    #[serde(default = "default_codegraph_byte_budget")]
    pub byte_budget: usize,
    #[serde(default)]
    pub total_bytes: usize,
    #[serde(default)]
    pub truncated: bool,
}

const fn default_codegraph_byte_budget() -> usize {
    MAX_CODEGRAPH_SLICE_BYTES
}

impl Default for CodeGraphSlice {
    fn default() -> Self {
        Self {
            signatures: Vec::new(),
            hop_relations: Vec::new(),
            affected_tests: Vec::new(),
            rendered_markdown: String::new(),
            byte_budget: MAX_CODEGRAPH_SLICE_BYTES,
            total_bytes: 0,
            truncated: false,
        }
    }
}

/// Per-entry deduplication classification relative to previously delivered hashes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum AlexandriaDeliveryStatus {
    New,
    Changed,
    AlreadyDelivered,
}

/// One active ADR or CURRENT compact entry inside [`AlexandriaBriefSlice`].
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AlexandriaBriefEntry {
    pub context_id: String,
    pub title: String,
    #[serde(default)]
    pub score: f64,
    pub content_hash: String,
    #[serde(default = "default_delivery_status")]
    pub delivery_status: AlexandriaDeliveryStatus,
    pub summary_markdown: String,
    #[serde(default)]
    pub delivered_bytes: usize,
}

const fn default_delivery_status() -> AlexandriaDeliveryStatus {
    AlexandriaDeliveryStatus::New
}

/// Bounded HYBRID Alexandria brief capped at `16,000` UTF-8 bytes and `8` records.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct AlexandriaBriefSlice {
    #[serde(default = "default_alexandria_strategy")]
    pub strategy: String,
    #[serde(default = "default_alexandria_byte_budget")]
    pub byte_budget: usize,
    #[serde(default = "default_alexandria_record_budget")]
    pub record_budget: usize,
    #[serde(default)]
    pub total_bytes: usize,
    #[serde(default)]
    pub entries: Vec<AlexandriaBriefEntry>,
    #[serde(default)]
    pub suppressed_already_delivered: Vec<DeliveredContextHash>,
    #[serde(default)]
    pub omitted_context_ids: Vec<String>,
    #[serde(default)]
    pub context_brief_markdown: String,
    #[serde(default)]
    pub truncated: bool,
}

fn default_alexandria_strategy() -> String {
    "HYBRID".to_owned()
}

const fn default_alexandria_byte_budget() -> usize {
    MAX_ALEXANDRIA_BRIEF_BYTES
}

const fn default_alexandria_record_budget() -> usize {
    MAX_ALEXANDRIA_RECORDS
}

impl Default for AlexandriaBriefSlice {
    fn default() -> Self {
        Self {
            strategy: default_alexandria_strategy(),
            byte_budget: MAX_ALEXANDRIA_BRIEF_BYTES,
            record_budget: MAX_ALEXANDRIA_RECORDS,
            total_bytes: 0,
            entries: Vec::new(),
            suppressed_already_delivered: Vec::new(),
            omitted_context_ids: Vec::new(),
            context_brief_markdown: String::new(),
            truncated: false,
        }
    }
}

/// Auxiliary channel whose timeout or unavailability degraded fail-open during G3.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ContextPackDegradedSource {
    Codegraph,
    Alexandria,
}

/// Fail-open auxiliary degradation metadata explaining an empty or partial slice.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct ContextPackDegradedReason {
    pub source: ContextPackDegradedSource,
    pub reason_code: String,
    pub message: String,
}

/// Closed assembly outcome for a [`TurnContextPack`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum TurnContextPackStatus {
    Complete,
    PartialDegraded,
    DegradedEmpty,
}

/// Bounded, deduped turn-start context pack matching Gateway `TurnContextPackSchema` 1:1.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct TurnContextPack {
    pub pack_id: String,
    pub status: TurnContextPackStatus,
    #[serde(default)]
    pub code_graph_slice: CodeGraphSlice,
    #[serde(default)]
    pub alexandria_brief_slice: AlexandriaBriefSlice,
    #[serde(default)]
    pub delivered_context_hashes: Vec<DeliveredContextHash>,
    #[serde(default)]
    pub degraded_reasons: Vec<ContextPackDegradedReason>,
    #[serde(default)]
    pub rendered_prompt_section: String,
    #[serde(default)]
    pub total_bytes: usize,
    #[serde(default)]
    pub assembled_at_ms: u64,
}

impl TurnContextPack {
    /// Enforce strict `G3` byte ceilings (`<= 12KB` `CodeGraph`, `<= 16KB` & `<= 8` Alexandria).
    ///
    /// # Errors
    /// Rejects blank pack IDs or slices exceeding documented hard byte/record caps.
    pub fn validate(&self) -> Result<(), ContextPackError> {
        let pack_id = self.pack_id.trim();
        if pack_id.is_empty() || pack_id.len() > 128 {
            return Err(ContextPackError::InvalidPackId);
        }
        if self.code_graph_slice.byte_budget > MAX_CODEGRAPH_SLICE_BYTES
            || self.code_graph_slice.rendered_markdown.len() > MAX_CODEGRAPH_SLICE_BYTES
        {
            return Err(ContextPackError::CodeGraphBudgetExceeded);
        }
        if self.alexandria_brief_slice.byte_budget > MAX_ALEXANDRIA_BRIEF_BYTES
            || self.alexandria_brief_slice.context_brief_markdown.len() > MAX_ALEXANDRIA_BRIEF_BYTES
        {
            return Err(ContextPackError::AlexandriaBudgetExceeded);
        }
        if self.alexandria_brief_slice.entries.len() > MAX_ALEXANDRIA_RECORDS
            || self.alexandria_brief_slice.record_budget > MAX_ALEXANDRIA_RECORDS
        {
            return Err(ContextPackError::AlexandriaRecordBudgetExceeded);
        }
        Ok(())
    }
}

/// Rendered per-member prompt section after Round-2+ `(context_id, content_hash)` dedup.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RenderedMemberContextPack {
    pub pack_id: String,
    pub rendered_markdown: String,
    pub newly_delivered_count: usize,
    pub suppressed_already_delivered_count: usize,
}

/// Tracks delivered `(context_id, content_hash)` pairs per `(dag_run_id, member_id)`
/// across convergence rounds so Round 2+ replaces unchanged Alexandria notes with
/// compact `[already delivered in prior round]` citations instead of duplicating prose.
#[derive(Debug, Default)]
pub struct MemberContextDeliveryLedger {
    delivered_by_member: BTreeMap<(Uuid, Uuid), BTreeMap<String, String>>,
    run_packs: BTreeMap<Uuid, TurnContextPack>,
}

impl MemberContextDeliveryLedger {
    #[must_use]
    pub const fn new() -> Self {
        Self {
            delivered_by_member: BTreeMap::new(),
            run_packs: BTreeMap::new(),
        }
    }

    /// Register or replace the active [`TurnContextPack`] for `dag_run_id`.
    ///
    /// # Errors
    /// Rejects context packs that violate `G3` hard byte or record bounds.
    pub fn register_run_pack(
        &mut self,
        dag_run_id: Uuid,
        pack: TurnContextPack,
    ) -> Result<(), ContextPackError> {
        pack.validate()?;
        if self.run_packs.len() >= MAX_TRACKED_CONTEXT_RUNS
            && !self.run_packs.contains_key(&dag_run_id)
            && let Some(oldest_run) = self.run_packs.keys().next().copied()
        {
            self.clear_run(oldest_run);
        }
        self.run_packs.insert(dag_run_id, pack);
        Ok(())
    }

    /// Clear tracked context packs and member delivery hashes for a finished run.
    pub fn clear_run(&mut self, dag_run_id: Uuid) {
        self.run_packs.remove(&dag_run_id);
        self.delivered_by_member
            .retain(|(run_id, _), _| *run_id != dag_run_id);
    }

    /// Render the registered context pack for `(dag_run_id, member_id)`, if present.
    pub fn render_registered_for_member(
        &mut self,
        dag_run_id: Uuid,
        member_id: Uuid,
        max_bytes: usize,
    ) -> Option<RenderedMemberContextPack> {
        let pack = self.run_packs.get(&dag_run_id)?.clone();
        Some(self.render_for_member(dag_run_id, member_id, &pack, max_bytes))
    }

    /// Render `pack` for `(dag_run_id, member_id)`, deduplicating unchanged
    /// `(context_id, content_hash)` Alexandria records across rounds and clamping
    /// output strictly within `max_bytes`.
    pub fn render_for_member(
        &mut self,
        dag_run_id: Uuid,
        member_id: Uuid,
        pack: &TurnContextPack,
        max_bytes: usize,
    ) -> RenderedMemberContextPack {
        let member_history = self
            .delivered_by_member
            .entry((dag_run_id, member_id))
            .or_default();
        let mut out = String::new();
        let _ = writeln!(
            &mut out,
            "\n## Turn Context Pack (packId={}, status={:?})",
            pack.pack_id, pack.status
        );
        let cg_md = pack.code_graph_slice.rendered_markdown.trim();
        if !cg_md.is_empty() {
            let clamped_cg = clamp_utf8(cg_md, MAX_CODEGRAPH_SLICE_BYTES);
            let _ = writeln!(&mut out, "### CodeGraph Slice\n{clamped_cg}");
        }
        let (alex_section, newly_delivered_count, suppressed_already_delivered_count) =
            render_alexandria_entries_deduped(member_history, pack);
        if !alex_section.trim().is_empty() {
            let clamped_alex = clamp_utf8(alex_section.trim(), MAX_ALEXANDRIA_BRIEF_BYTES);
            let _ = writeln!(&mut out, "### Alexandria Brief Slice\n{clamped_alex}");
        }
        if !pack.degraded_reasons.is_empty() {
            out.push_str("### Auxiliary Context Degraded (Fail-Open)\n");
            for reason in &pack.degraded_reasons {
                let _ = writeln!(
                    &mut out,
                    "- {:?} ({}): {}",
                    reason.source, reason.reason_code, reason.message
                );
            }
        }
        RenderedMemberContextPack {
            pack_id: pack.pack_id.clone(),
            rendered_markdown: clamp_utf8(&out, max_bytes).to_owned(),
            newly_delivered_count,
            suppressed_already_delivered_count,
        }
    }
}

fn render_alexandria_entries_deduped(
    member_history: &mut BTreeMap<String, String>,
    pack: &TurnContextPack,
) -> (String, usize, usize) {
    let mut newly_delivered_count = 0usize;
    let mut suppressed_count = 0usize;
    let mut seen_ids = BTreeSet::new();
    let mut alex_section = String::new();

    for entry in pack
        .alexandria_brief_slice
        .entries
        .iter()
        .take(MAX_ALEXANDRIA_RECORDS)
    {
        let ctx_id = entry.context_id.trim();
        let content_hash = entry.content_hash.trim();
        if ctx_id.is_empty() {
            continue;
        }
        seen_ids.insert(ctx_id.to_owned());
        let already_delivered = !content_hash.is_empty()
            && member_history
                .get(ctx_id)
                .is_some_and(|prior| prior == content_hash);
        if already_delivered || entry.delivery_status == AlexandriaDeliveryStatus::AlreadyDelivered
        {
            suppressed_count = suppressed_count.saturating_add(1);
            let short_hash = clamp_utf8(content_hash, 12);
            let _ = writeln!(
                &mut alex_section,
                "- [already delivered in prior round] {} (contextId={}, contentHash={})",
                entry.title.trim(),
                ctx_id,
                short_hash
            );
            continue;
        }
        let candidate = format!(
            "#### {} (contextId={}, contentHash={})\n{}\n",
            entry.title.trim(),
            ctx_id,
            content_hash,
            entry.summary_markdown.trim()
        );
        if alex_section.len().saturating_add(candidate.len()) <= MAX_ALEXANDRIA_BRIEF_BYTES {
            alex_section.push_str(&candidate);
            newly_delivered_count = newly_delivered_count.saturating_add(1);
            if !content_hash.is_empty()
                && (member_history.contains_key(ctx_id)
                    || member_history.len() < MAX_TRACKED_DELIVERED_ENTRIES_PER_MEMBER)
            {
                member_history.insert(ctx_id.to_owned(), content_hash.to_owned());
            }
        }
    }

    for suppressed in &pack.alexandria_brief_slice.suppressed_already_delivered {
        if seen_ids.contains(&suppressed.context_id) {
            continue;
        }
        suppressed_count = suppressed_count.saturating_add(1);
        let short_hash = clamp_utf8(&suppressed.content_hash, 12);
        let _ = writeln!(
            &mut alex_section,
            "- [already delivered in prior round] (contextId={}, contentHash={})",
            suppressed.context_id, short_hash
        );
    }

    if alex_section.is_empty() {
        append_fallback_alexandria_markdown(
            member_history,
            pack,
            &mut alex_section,
            &mut newly_delivered_count,
            &mut suppressed_count,
        );
    }
    (alex_section, newly_delivered_count, suppressed_count)
}

fn append_fallback_alexandria_markdown(
    member_history: &mut BTreeMap<String, String>,
    pack: &TurnContextPack,
    alex_section: &mut String,
    newly_delivered_count: &mut usize,
    suppressed_count: &mut usize,
) {
    let fallback_md = pack.alexandria_brief_slice.context_brief_markdown.trim();
    if fallback_md.is_empty() {
        return;
    }
    let all_known = !pack.delivered_context_hashes.is_empty()
        && pack.delivered_context_hashes.iter().all(|h| {
            member_history
                .get(&h.context_id)
                .is_some_and(|prior| prior == &h.content_hash)
        });
    if all_known {
        for h in &pack.delivered_context_hashes {
            *suppressed_count = suppressed_count.saturating_add(1);
            let short_hash = clamp_utf8(&h.content_hash, 12);
            let _ = writeln!(
                alex_section,
                "- [already delivered in prior round] (contextId={}, contentHash={})",
                h.context_id, short_hash
            );
        }
    } else {
        alex_section.push_str(clamp_utf8(fallback_md, MAX_ALEXANDRIA_BRIEF_BYTES));
        alex_section.push('\n');
        for h in &pack.delivered_context_hashes {
            if member_history.contains_key(&h.context_id)
                || member_history.len() < MAX_TRACKED_DELIVERED_ENTRIES_PER_MEMBER
            {
                member_history.insert(h.context_id.clone(), h.content_hash.clone());
                *newly_delivered_count = newly_delivered_count.saturating_add(1);
            }
        }
    }
}

/// Assemble a local [`TurnContextPack`] with strict `<= 1.5s` fail-open timeout
/// isolation across independent `CodeGraph` and Alexandria futures.
///
/// Neither auxiliary timeout nor error ever fails dispatch: degraded channels
/// yield empty slices plus explicit [`ContextPackDegradedReason`] entries.
pub async fn assemble_local_turn_context_pack_bounded<CgFut, AlexFut>(
    pack_id: String,
    timeout: Duration,
    assembled_at_ms: u64,
    codegraph_fut: CgFut,
    alexandria_fut: AlexFut,
) -> TurnContextPack
where
    CgFut: Future<Output = Result<CodeGraphSlice, String>>,
    AlexFut: Future<Output = Result<AlexandriaBriefSlice, String>>,
{
    let effective_timeout = timeout.min(TURN_CONTEXT_PACK_TIMEOUT);
    let (cg_res, alex_res) = tokio::join!(
        tokio::time::timeout(effective_timeout, codegraph_fut),
        tokio::time::timeout(effective_timeout, alexandria_fut),
    );

    let mut degraded_reasons = Vec::new();
    let code_graph_slice =
        normalize_codegraph_assembly(cg_res, effective_timeout, &mut degraded_reasons);
    let alexandria_brief_slice =
        normalize_alexandria_assembly(alex_res, effective_timeout, &mut degraded_reasons);

    let status = match degraded_reasons.len() {
        0 => TurnContextPackStatus::Complete,
        1 => TurnContextPackStatus::PartialDegraded,
        _ => TurnContextPackStatus::DegradedEmpty,
    };
    let delivered_context_hashes: Vec<DeliveredContextHash> = alexandria_brief_slice
        .entries
        .iter()
        .map(|entry| DeliveredContextHash {
            context_id: entry.context_id.clone(),
            content_hash: entry.content_hash.clone(),
        })
        .collect();
    let mut rendered_prompt_section = String::new();
    if !code_graph_slice.rendered_markdown.trim().is_empty() {
        rendered_prompt_section.push_str(code_graph_slice.rendered_markdown.trim());
    }
    if !alexandria_brief_slice
        .context_brief_markdown
        .trim()
        .is_empty()
    {
        if !rendered_prompt_section.is_empty() {
            rendered_prompt_section.push_str("\n\n");
        }
        rendered_prompt_section.push_str(alexandria_brief_slice.context_brief_markdown.trim());
    }
    let total_bytes = rendered_prompt_section.len();

    TurnContextPack {
        pack_id,
        status,
        code_graph_slice,
        alexandria_brief_slice,
        delivered_context_hashes,
        degraded_reasons,
        rendered_prompt_section,
        total_bytes,
        assembled_at_ms,
    }
}

fn normalize_codegraph_assembly(
    outcome: Result<Result<CodeGraphSlice, String>, tokio::time::error::Elapsed>,
    effective_timeout: Duration,
    degraded_reasons: &mut Vec<ContextPackDegradedReason>,
) -> CodeGraphSlice {
    let mut slice = match outcome {
        Ok(Ok(slice)) => slice,
        Ok(Err(err)) => {
            degraded_reasons.push(ContextPackDegradedReason {
                source: ContextPackDegradedSource::Codegraph,
                reason_code: "CODEGRAPH_UNAVAILABLE".to_owned(),
                message: clamp_utf8(&err, 256).to_owned(),
            });
            CodeGraphSlice::default()
        }
        Err(_) => {
            degraded_reasons.push(ContextPackDegradedReason {
                source: ContextPackDegradedSource::Codegraph,
                reason_code: "CODEGRAPH_TIMEOUT".to_owned(),
                message: format!(
                    "codegraph assembly exceeded {}ms fail-open timeout",
                    effective_timeout.as_millis()
                ),
            });
            CodeGraphSlice::default()
        }
    };
    if slice.rendered_markdown.len() > MAX_CODEGRAPH_SLICE_BYTES {
        slice.rendered_markdown =
            clamp_utf8(&slice.rendered_markdown, MAX_CODEGRAPH_SLICE_BYTES).to_owned();
        slice.truncated = true;
    }
    slice.byte_budget = slice.byte_budget.min(MAX_CODEGRAPH_SLICE_BYTES);
    slice.total_bytes = slice.rendered_markdown.len();
    slice
}

fn normalize_alexandria_assembly(
    outcome: Result<Result<AlexandriaBriefSlice, String>, tokio::time::error::Elapsed>,
    effective_timeout: Duration,
    degraded_reasons: &mut Vec<ContextPackDegradedReason>,
) -> AlexandriaBriefSlice {
    let mut slice = match outcome {
        Ok(Ok(slice)) => slice,
        Ok(Err(err)) => {
            degraded_reasons.push(ContextPackDegradedReason {
                source: ContextPackDegradedSource::Alexandria,
                reason_code: "ALEXANDRIA_UNAVAILABLE".to_owned(),
                message: clamp_utf8(&err, 256).to_owned(),
            });
            AlexandriaBriefSlice::default()
        }
        Err(_) => {
            degraded_reasons.push(ContextPackDegradedReason {
                source: ContextPackDegradedSource::Alexandria,
                reason_code: "ALEXANDRIA_TIMEOUT".to_owned(),
                message: format!(
                    "alexandria assembly exceeded {}ms fail-open timeout",
                    effective_timeout.as_millis()
                ),
            });
            AlexandriaBriefSlice::default()
        }
    };
    if slice.entries.len() > MAX_ALEXANDRIA_RECORDS {
        slice.entries.truncate(MAX_ALEXANDRIA_RECORDS);
        slice.truncated = true;
    }
    if slice.context_brief_markdown.len() > MAX_ALEXANDRIA_BRIEF_BYTES {
        slice.context_brief_markdown =
            clamp_utf8(&slice.context_brief_markdown, MAX_ALEXANDRIA_BRIEF_BYTES).to_owned();
        slice.truncated = true;
    }
    slice.byte_budget = slice.byte_budget.min(MAX_ALEXANDRIA_BRIEF_BYTES);
    slice.record_budget = slice.record_budget.min(MAX_ALEXANDRIA_RECORDS);
    slice.total_bytes = slice.context_brief_markdown.len();
    slice
}

pub(super) fn clamp_utf8(raw: &str, max_bytes: usize) -> &str {
    if raw.len() <= max_bytes {
        return raw;
    }
    let mut end = max_bytes;
    while end > 0 && !raw.is_char_boundary(end) {
        end -= 1;
    }
    &raw[..end]
}
