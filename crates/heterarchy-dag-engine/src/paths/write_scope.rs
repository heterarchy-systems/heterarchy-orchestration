//! Pre-merge mechanical `write_files` scope auditor (`PreMergeWriteScopeAuditor`).
//!
//! Enforces zero-tolerance confinement before a `HandoffIntent` transitions
//! `Prepared -> Committed`: any modified, added, deleted, renamed, untracked,
//! or symlink-escaping path outside the node's declared `write_files` manifest
//! is rejected fail-closed with [`WriteScopeAuditError::OutOfDeclaredWriteScope`].

use std::collections::BTreeSet;
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::process::Command;

use heterarchy_contracts::validate_baseline_commit_oid;
use serde::{Deserialize, Serialize};
use thiserror::Error;

use super::{NormalizedRelativePath, WritePathError};

/// Kind of filesystem/Git change observed in a candidate worker worktree.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum CandidateChangeKind {
    Modified,
    Added,
    Deleted,
    Renamed,
    Untracked,
    Symlink,
}

/// One candidate path delta extracted from a worker worktree or diff manifest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct CandidatePathChange {
    pub path: String,
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub previous_path: Option<String>,
    pub kind: CandidateChangeKind,
}

impl CandidatePathChange {
    #[must_use]
    pub fn new(path: impl Into<String>, kind: CandidateChangeKind) -> Self {
        Self {
            path: path.into(),
            previous_path: None,
            kind,
        }
    }

    #[must_use]
    pub fn renamed(previous_path: impl Into<String>, path: impl Into<String>) -> Self {
        Self {
            path: path.into(),
            previous_path: Some(previous_path.into()),
            kind: CandidateChangeKind::Renamed,
        }
    }
}

/// Classification of a mechanical pre-merge write-scope violation.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(rename_all = "SCREAMING_SNAKE_CASE")]
pub enum WriteScopeViolationKind {
    OutOfDeclaredWriteScope,
    InvalidOrReservedPath,
    SymlinkEscape,
}

/// Concrete violation recorded by [`PreMergeWriteScopeAuditor`].
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WriteScopeViolation {
    pub path: String,
    pub kind: WriteScopeViolationKind,
    pub detail: String,
}

/// Evidence report returned when every candidate delta is strictly confined
/// inside the node's declared `write_files` manifest.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "camelCase")]
pub struct WriteScopeAuditReport {
    pub declared_write_files: Vec<NormalizedRelativePath>,
    pub audited_paths: Vec<NormalizedRelativePath>,
}

/// Fail-closed error returned by [`PreMergeWriteScopeAuditor`].
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum WriteScopeAuditError {
    #[error("declared write_files manifest is invalid: {0}")]
    InvalidDeclaredWritePath(#[from] WritePathError),
    #[error("OutOfDeclaredWriteScope: {violations_summary}")]
    OutOfDeclaredWriteScope {
        violations: Vec<WriteScopeViolation>,
        violations_summary: String,
    },
    #[error("worktree audit inspection failed: {detail}")]
    WorktreeInspection { detail: String },
}

/// Mechanical pre-merge auditor rejecting any candidate diff, untracked file,
/// rename, or symlink escape touching paths outside a node's declared `write_files`.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct PreMergeWriteScopeAuditor {
    declared_write_files: Vec<NormalizedRelativePath>,
}

impl PreMergeWriteScopeAuditor {
    /// Construct a [`PreMergeWriteScopeAuditor`] from raw workspace-relative `write_files`.
    ///
    /// # Errors
    /// Rejects malformed, escaping, or reserved-root paths (`target`, `.git`, `.heterarchy-forge*`).
    pub fn try_new<I, S>(declared_write_files: I) -> Result<Self, WritePathError>
    where
        I: IntoIterator<Item = S>,
        S: Into<String>,
    {
        let mut unique = BTreeSet::new();
        for raw in declared_write_files {
            let normalized = NormalizedRelativePath::try_new(raw)?;
            unique.insert(normalized);
        }
        Ok(Self {
            declared_write_files: unique.into_iter().collect(),
        })
    }

    /// Construct a [`PreMergeWriteScopeAuditor`] from already-normalized write paths.
    #[must_use]
    pub fn from_normalized(declared_write_files: Vec<NormalizedRelativePath>) -> Self {
        let unique: BTreeSet<NormalizedRelativePath> = declared_write_files.into_iter().collect();
        Self {
            declared_write_files: unique.into_iter().collect(),
        }
    }

    #[must_use]
    pub fn declared_write_files(&self) -> &[NormalizedRelativePath] {
        &self.declared_write_files
    }

    /// Returns `true` iff `candidate` is equal to or nested beneath one of the declared `write_files`.
    #[must_use]
    pub fn covers(&self, candidate: &NormalizedRelativePath) -> bool {
        self.declared_write_files
            .iter()
            .any(|allowed| allowed.contains(candidate))
    }

    /// Deterministically audit an extracted set of candidate path changes against `declared_write_files`.
    ///
    /// # Errors
    /// Returns [`WriteScopeAuditError::OutOfDeclaredWriteScope`] if even a single changed,
    /// untracked, renamed, or symlinked path falls outside `declared_write_files`.
    pub fn audit_changes(
        &self,
        changes: &[CandidatePathChange],
    ) -> Result<WriteScopeAuditReport, WriteScopeAuditError> {
        let mut violations = Vec::new();
        let mut audited = BTreeSet::new();

        for change in changes {
            if change.kind == CandidateChangeKind::Symlink {
                violations.push(WriteScopeViolation {
                    path: change.path.clone(),
                    kind: WriteScopeViolationKind::SymlinkEscape,
                    detail: "symlink entries are rejected by pre-merge write-scope audit"
                        .to_owned(),
                });
                continue;
            }
            self.check_single_candidate_path(&change.path, &mut audited, &mut violations);
            if let Some(prev) = &change.previous_path {
                self.check_single_candidate_path(prev, &mut audited, &mut violations);
            }
        }

        if !violations.is_empty() {
            return Err(build_out_of_scope_error(violations));
        }

        Ok(WriteScopeAuditReport {
            declared_write_files: self.declared_write_files.clone(),
            audited_paths: audited.into_iter().collect(),
        })
    }

    /// Inspect a real Git worktree against `baseline_commit_oid` (extracting tracked diffs,
    /// staged diffs, renames, deletions, untracked files, and symlink-escape checks) and
    /// mechanically reject any delta outside `declared_write_files`.
    ///
    /// # Errors
    /// Returns [`WriteScopeAuditError::OutOfDeclaredWriteScope`] when any delta or symlink
    /// escapes `declared_write_files`, or [`WriteScopeAuditError::WorktreeInspection`] when
    /// the worktree or baseline commit cannot be inspected.
    pub fn audit_git_worktree(
        &self,
        worktree_root: &Path,
        baseline_commit_oid: &str,
    ) -> Result<WriteScopeAuditReport, WriteScopeAuditError> {
        let normalized_oid = baseline_commit_oid.trim();
        validate_baseline_commit_oid(normalized_oid).map_err(|err| {
            WriteScopeAuditError::WorktreeInspection {
                detail: format!("invalid baseline_commit_oid: {err}"),
            }
        })?;
        let canonical_root = fs::canonicalize(worktree_root).map_err(|err| {
            WriteScopeAuditError::WorktreeInspection {
                detail: format!("cannot canonicalize worktree root: {err}"),
            }
        })?;
        if !canonical_root.is_dir() {
            return Err(WriteScopeAuditError::WorktreeInspection {
                detail: "worktree root is not a directory".to_owned(),
            });
        }

        let mut extracted_changes = Vec::new();
        let diff_worktree = run_git_bytes(
            &canonical_root,
            &["diff", "--name-status", "-z", "-M", normalized_oid],
        )?;
        parse_git_name_status_z(&diff_worktree, &mut extracted_changes)?;

        let diff_cached = run_git_bytes(
            &canonical_root,
            &[
                "diff",
                "--cached",
                "--name-status",
                "-z",
                "-M",
                normalized_oid,
            ],
        )?;
        parse_git_name_status_z(&diff_cached, &mut extracted_changes)?;

        let untracked = run_git_bytes(
            &canonical_root,
            &["ls-files", "--others", "--exclude-standard", "-z"],
        )?;
        parse_git_nul_paths(
            &untracked,
            CandidateChangeKind::Untracked,
            &mut extracted_changes,
        )?;

        let mut violations = Vec::new();
        let mut audited = BTreeSet::new();
        let mut checked_fs_paths = BTreeSet::new();

        for change in &extracted_changes {
            if checked_fs_paths.insert(change.path.clone()) {
                self.check_single_candidate_path(&change.path, &mut audited, &mut violations);
                self.inspect_filesystem_symlink_confinement(
                    &canonical_root,
                    &change.path,
                    &mut violations,
                );
            }
            if let Some(prev) = &change.previous_path
                && checked_fs_paths.insert(prev.clone())
            {
                self.check_single_candidate_path(prev, &mut audited, &mut violations);
                self.inspect_filesystem_symlink_confinement(&canonical_root, prev, &mut violations);
            }
        }

        if !violations.is_empty() {
            return Err(build_out_of_scope_error(violations));
        }

        Ok(WriteScopeAuditReport {
            declared_write_files: self.declared_write_files.clone(),
            audited_paths: audited.into_iter().collect(),
        })
    }

    fn check_single_candidate_path(
        &self,
        raw_path: &str,
        audited: &mut BTreeSet<NormalizedRelativePath>,
        violations: &mut Vec<WriteScopeViolation>,
    ) {
        match NormalizedRelativePath::try_new(raw_path) {
            Ok(normalized) => {
                if self.covers(&normalized) {
                    audited.insert(normalized);
                } else {
                    violations.push(WriteScopeViolation {
                        path: normalized.as_str().to_owned(),
                        kind: WriteScopeViolationKind::OutOfDeclaredWriteScope,
                        detail: format!(
                            "path '{}' is outside declared write_files manifest",
                            normalized.as_str()
                        ),
                    });
                }
            }
            Err(err) => {
                violations.push(WriteScopeViolation {
                    path: raw_path.to_owned(),
                    kind: WriteScopeViolationKind::InvalidOrReservedPath,
                    detail: err.to_string(),
                });
            }
        }
    }

    fn inspect_filesystem_symlink_confinement(
        &self,
        canonical_root: &Path,
        raw_rel_path: &str,
        violations: &mut Vec<WriteScopeViolation>,
    ) {
        let Ok(normalized) = NormalizedRelativePath::try_new(raw_rel_path) else {
            return;
        };
        let mut cursor = canonical_root.to_path_buf();
        for segment in normalized.as_str().split('/') {
            cursor.push(segment);
            let Ok(meta) = fs::symlink_metadata(&cursor) else {
                // Deleted file or non-existent intermediate component after deletion.
                break;
            };
            if meta.file_type().is_symlink() {
                let detail = inspect_symlink_escape_detail(canonical_root, &cursor, self);
                if let Some(reason) = detail {
                    violations.push(WriteScopeViolation {
                        path: normalized.as_str().to_owned(),
                        kind: WriteScopeViolationKind::SymlinkEscape,
                        detail: reason,
                    });
                    return;
                }
            }
        }
    }
}

fn inspect_symlink_escape_detail(
    canonical_root: &Path,
    symlink_path: &Path,
    auditor: &PreMergeWriteScopeAuditor,
) -> Option<String> {
    let Ok(target) = fs::read_link(symlink_path) else {
        return Some("unreadable symlink target".to_owned());
    };
    if target.is_absolute() {
        return Some(format!(
            "symlink target '{}' is an absolute path outside confined worktree",
            target.display()
        ));
    }
    let parent = symlink_path.parent().unwrap_or(canonical_root);
    let joined = parent.join(&target);
    let lexical = normalize_lexical_absolute(&joined);
    if !lexical.starts_with(canonical_root) {
        return Some(format!(
            "symlink target '{}' escapes worktree root",
            target.display()
        ));
    }
    let Ok(resolved) = fs::canonicalize(&joined) else {
        return Some(format!(
            "dangling or unresolvable symlink target '{}'",
            target.display()
        ));
    };
    if !resolved.starts_with(canonical_root) {
        return Some(format!(
            "symlink target '{}' resolves outside worktree root",
            target.display()
        ));
    }
    let Ok(rel_resolved) = resolved.strip_prefix(canonical_root) else {
        return Some("symlink target escapes worktree root".to_owned());
    };
    let rel_str = rel_resolved.to_string_lossy().replace('\\', "/");
    let Ok(rel_normalized) = NormalizedRelativePath::try_new(rel_str) else {
        return Some("symlink target resolves to reserved or invalid path".to_owned());
    };
    if !auditor.covers(&rel_normalized) {
        return Some(format!(
            "symlink target '{}' resolves to '{}' outside declared write_files",
            target.display(),
            rel_normalized.as_str()
        ));
    }
    None
}

fn normalize_lexical_absolute(path: &Path) -> PathBuf {
    let mut stack: Vec<std::ffi::OsString> = Vec::new();
    for component in path.components() {
        match component {
            Component::RootDir | Component::CurDir => {}
            Component::ParentDir => {
                let _ = stack.pop();
            }
            Component::Normal(part) => stack.push(part.to_os_string()),
            Component::Prefix(prefix) => stack.push(prefix.as_os_str().to_os_string()),
        }
    }
    let mut out = PathBuf::from("/");
    for part in stack {
        out.push(part);
    }
    out
}

fn build_out_of_scope_error(violations: Vec<WriteScopeViolation>) -> WriteScopeAuditError {
    let summary = violations
        .iter()
        .take(8)
        .map(|violation| format!("{} ({:?})", violation.path, violation.kind))
        .collect::<Vec<_>>()
        .join(", ");
    let violations_summary = if violations.len() > 8 {
        format!("{summary} (+{} more)", violations.len() - 8)
    } else {
        summary
    };
    WriteScopeAuditError::OutOfDeclaredWriteScope {
        violations,
        violations_summary,
    }
}

fn run_git_bytes(worktree_root: &Path, args: &[&str]) -> Result<Vec<u8>, WriteScopeAuditError> {
    let output = Command::new("git")
        .arg("-C")
        .arg(worktree_root)
        .args(args)
        .output()
        .map_err(|err| WriteScopeAuditError::WorktreeInspection {
            detail: format!("failed to spawn git {args:?}: {err}"),
        })?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(WriteScopeAuditError::WorktreeInspection {
            detail: format!(
                "git {:?} failed (exit {:?}): {}",
                args,
                output.status.code(),
                stderr.trim()
            ),
        });
    }
    Ok(output.stdout)
}

fn parse_git_name_status_z(
    bytes: &[u8],
    dest: &mut Vec<CandidatePathChange>,
) -> Result<(), WriteScopeAuditError> {
    let mut tokens = bytes.split(|&b| b == 0);
    while let Some(status_bytes) = tokens.next() {
        if status_bytes.is_empty() {
            continue;
        }
        let status = std::str::from_utf8(status_bytes).map_err(|_| {
            WriteScopeAuditError::WorktreeInspection {
                detail: "non-UTF-8 git diff status token".to_owned(),
            }
        })?;
        let first_char = status.chars().next().unwrap_or('M');
        match first_char {
            'R' | 'C' => {
                let Some(old_bytes) = tokens.next() else {
                    return Err(WriteScopeAuditError::WorktreeInspection {
                        detail: "truncated rename record in git diff -z".to_owned(),
                    });
                };
                let Some(new_bytes) = tokens.next() else {
                    return Err(WriteScopeAuditError::WorktreeInspection {
                        detail: "truncated rename destination in git diff -z".to_owned(),
                    });
                };
                let old_path = std::str::from_utf8(old_bytes).map_err(|_| {
                    WriteScopeAuditError::WorktreeInspection {
                        detail: "non-UTF-8 path in git diff".to_owned(),
                    }
                })?;
                let new_path = std::str::from_utf8(new_bytes).map_err(|_| {
                    WriteScopeAuditError::WorktreeInspection {
                        detail: "non-UTF-8 path in git diff".to_owned(),
                    }
                })?;
                dest.push(CandidatePathChange::renamed(old_path, new_path));
            }
            other => {
                let Some(path_bytes) = tokens.next() else {
                    return Err(WriteScopeAuditError::WorktreeInspection {
                        detail: "truncated path record in git diff -z".to_owned(),
                    });
                };
                let path = std::str::from_utf8(path_bytes).map_err(|_| {
                    WriteScopeAuditError::WorktreeInspection {
                        detail: "non-UTF-8 path in git diff".to_owned(),
                    }
                })?;
                let kind = match other {
                    'A' => CandidateChangeKind::Added,
                    'D' => CandidateChangeKind::Deleted,
                    _ => CandidateChangeKind::Modified,
                };
                dest.push(CandidatePathChange::new(path, kind));
            }
        }
    }
    Ok(())
}

fn parse_git_nul_paths(
    bytes: &[u8],
    kind: CandidateChangeKind,
    dest: &mut Vec<CandidatePathChange>,
) -> Result<(), WriteScopeAuditError> {
    for raw in bytes.split(|&b| b == 0) {
        if raw.is_empty() {
            continue;
        }
        let path =
            std::str::from_utf8(raw).map_err(|_| WriteScopeAuditError::WorktreeInspection {
                detail: "non-UTF-8 path in git ls-files".to_owned(),
            })?;
        dest.push(CandidatePathChange::new(path, kind));
    }
    Ok(())
}
