//! Real cryptographic worktree anchoring (`commit_oid`, `tree_blake3`) and
//! tree-delta diff digest computation for DAG runs.

use std::ffi::OsStr;
use std::fs::{self, File};
use std::io::Read;
use std::path::{Path, PathBuf};
use std::process::Command;
use std::time::UNIX_EPOCH;

use heterarchy_contracts::{
    RunAnchor, validate_baseline_commit_oid, validate_baseline_tree_blake3,
};
use heterarchy_orchestration_operations::DagRunCommitOid;
use heterarchy_orchestration_runtime::RuntimeError;

use crate::ApiError;

const TREE_HASH_DOMAIN: &[u8] = b"heterarchy.worktree.tree.v1\0";
const GIT_TREE_HASH_DOMAIN: &[u8] = b"heterarchy.worktree.git-tree.v1\0";
const HEAD_DERIVE_DOMAIN: &[u8] = b"heterarchy.worktree.head.v1\0";
const READONLY_ANCHOR_DOMAIN: &[u8] = b"heterarchy.worktree.readonly.v1\0";
const TREE_DIFF_DOMAIN: &[u8] = b"heterarchy.dag-run.tree-diff.v1\0";

const MAX_WALK_FILES: usize = 4_096;
const MAX_HASHED_CONTENT_BYTES: u64 = 64 * 1024 * 1024;
const MAX_SINGLE_FILE_HASH_BYTES: u64 = 4 * 1024 * 1024;

/// Capture a real cryptographic `(DagRunCommitOid, tree_blake3)` anchor for an existing
/// worktree directory.
///
/// - If `worktree` is inside a Git repository with a valid `HEAD`, captures the real
///   `git -C <worktree> rev-parse HEAD` OID and computes a fast deterministic BLAKE3
///   manifest combining `HEAD^{tree}` with dirty/untracked file contents.
/// - If `worktree` is an initialized non-Git directory (e.g. test temp dir or non-Git
///   workspace), walks files deterministically (skipping `.git`, `target`, `node_modules`,
///   `.venv`, `.heterarchy-forge*`) and derives a deterministic 64-hex `DagRunCommitOid`
///   from `BLAKE3("heterarchy.worktree.head.v1" || canonical_path || tree_blake3)`.
///
/// # Errors
/// Fails closed if `worktree` is not an existing directory or fails [`RunAnchor`] validation.
pub(crate) fn capture_worktree_anchor(
    worktree: &Path,
) -> Result<(DagRunCommitOid, [u8; 32]), ApiError> {
    if !worktree.is_dir() {
        return Err(ApiError::Runtime(RuntimeError::InvalidInput));
    }
    let canonical_path = fs::canonicalize(worktree).unwrap_or_else(|_| worktree.to_path_buf());
    let git_head = probe_git_head(&canonical_path);
    let tree_blake3 = if git_head.is_some() {
        hash_git_worktree_manifest(&canonical_path)
            .unwrap_or_else(|| hash_directory_manifest(&canonical_path))
    } else {
        hash_directory_manifest(&canonical_path)
    };
    let tree_blake3 = ensure_non_placeholder_tree_digest(tree_blake3);

    let commit_oid = match git_head {
        Some(oid) => oid,
        None => derive_non_git_commit_oid(&canonical_path, &tree_blake3)?,
    };

    RunAnchor::mutable_git_sealed(commit_oid.as_str(), tree_blake3)
        .map_err(|_| ApiError::Runtime(RuntimeError::InvalidInput))?;
    Ok((commit_oid, tree_blake3))
}

/// Async-safe wrapper running [`capture_worktree_anchor`] on Tokio's blocking pool.
///
/// # Errors
/// Propagates blocking-pool failures and [`capture_worktree_anchor`] errors.
pub(crate) async fn capture_worktree_anchor_async(
    worktree: PathBuf,
) -> Result<(DagRunCommitOid, [u8; 32]), ApiError> {
    tokio::task::spawn_blocking(move || capture_worktree_anchor(&worktree))
        .await
        .map_err(|_| ApiError::Unavailable)?
}

/// Derive a deterministic non-placeholder anchor for read-only runs whose configured
/// worktree path does not exist on disk.
///
/// # Errors
/// Fails closed if the derived anchor violates [`RunAnchor`] invariants.
pub(crate) fn derive_readonly_path_anchor(
    worktree: &Path,
) -> Result<(DagRunCommitOid, [u8; 32]), ApiError> {
    let mut tree_hasher = blake3::Hasher::new();
    tree_hasher.update(READONLY_ANCHOR_DOMAIN);
    tree_hasher.update(worktree.to_string_lossy().as_bytes());
    let tree_blake3 = ensure_non_placeholder_tree_digest(*tree_hasher.finalize().as_bytes());
    let commit_oid = derive_non_git_commit_oid(worktree, &tree_blake3)?;
    RunAnchor::mutable_git_sealed(commit_oid.as_str(), tree_blake3)
        .map_err(|_| ApiError::Runtime(RuntimeError::InvalidInput))?;
    Ok((commit_oid, tree_blake3))
}

/// Compute a real cryptographic non-zero BLAKE3 tree-diff digest linking baseline and
/// converged worktree tree hashes.
#[must_use]
pub(crate) fn compute_tree_diff_digest(
    baseline_tree_blake3: &[u8; 32],
    converged_tree_blake3: &[u8; 32],
) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(TREE_DIFF_DOMAIN);
    hasher.update(baseline_tree_blake3);
    hasher.update(converged_tree_blake3);
    let mut digest = *hasher.finalize().as_bytes();
    if digest == [0_u8; 32] {
        digest[31] = 1;
    }
    digest
}

fn derive_non_git_commit_oid(
    canonical_path: &Path,
    tree_blake3: &[u8; 32],
) -> Result<DagRunCommitOid, ApiError> {
    let mut hasher = blake3::Hasher::new();
    hasher.update(HEAD_DERIVE_DOMAIN);
    hasher.update(canonical_path.to_string_lossy().as_bytes());
    hasher.update(b"\0");
    hasher.update(tree_blake3);
    let mut hex = hasher.finalize().to_hex().to_string();
    if validate_baseline_commit_oid(&hex).is_err() {
        let mut fallback = blake3::Hasher::new();
        fallback.update(b"heterarchy.worktree.head.rehash.v1\0");
        fallback.update(hex.as_bytes());
        hex = fallback.finalize().to_hex().to_string();
    }
    DagRunCommitOid::new(hex).map_err(|_| ApiError::Runtime(RuntimeError::InvalidInput))
}

fn ensure_non_placeholder_tree_digest(mut digest: [u8; 32]) -> [u8; 32] {
    if validate_baseline_tree_blake3(&digest).is_err() {
        let mut rehash = blake3::Hasher::new();
        rehash.update(b"heterarchy.worktree.tree.rehash.v1\0");
        rehash.update(&digest);
        digest = *rehash.finalize().as_bytes();
        if validate_baseline_tree_blake3(&digest).is_err() {
            digest[0] = digest[0].wrapping_add(1);
            if digest[0] == digest[1] {
                digest[0] = digest[0].wrapping_add(1);
            }
        }
    }
    digest
}

fn run_git_stdout(worktree: &Path, args: &[&str]) -> Option<Vec<u8>> {
    let output = Command::new("git")
        .arg("-C")
        .arg(worktree)
        .args(args)
        .output()
        .ok()?;
    output.status.success().then_some(output.stdout)
}

fn probe_git_head(worktree: &Path) -> Option<DagRunCommitOid> {
    let stdout = run_git_stdout(worktree, &["rev-parse", "--verify", "HEAD"])?;
    let text = std::str::from_utf8(&stdout).ok()?.trim();
    validate_baseline_commit_oid(text).ok()?;
    DagRunCommitOid::new(text).ok()
}

fn hash_git_worktree_manifest(worktree: &Path) -> Option<[u8; 32]> {
    let tree_oid = run_git_stdout(worktree, &["rev-parse", "--verify", "HEAD^{tree}"])?;
    let toplevel_raw = run_git_stdout(worktree, &["rev-parse", "--show-toplevel"])?;
    let toplevel = PathBuf::from(std::str::from_utf8(&toplevel_raw).ok()?.trim());
    let prefix_raw = run_git_stdout(worktree, &["rev-parse", "--show-prefix"])?;
    let status_raw = run_git_stdout(
        worktree,
        &[
            "status",
            "--porcelain=v1",
            "-z",
            "--untracked-files=normal",
            "--",
            ".",
        ],
    )?;

    let mut hasher = blake3::Hasher::new();
    hasher.update(GIT_TREE_HASH_DOMAIN);
    hasher.update(tree_oid.trim_ascii());
    hasher.update(b"\0");
    hasher.update(prefix_raw.trim_ascii());
    hasher.update(b"\0");

    let mut budget = WalkBudget::default();
    let mut entries: Vec<(&[u8], &[u8])> = Vec::new();
    let mut parts = status_raw.split(|&b| b == 0).peekable();
    while let Some(record) = parts.next() {
        if record.len() < 4 {
            continue;
        }
        let xy = &record[..2];
        let path_bytes = &record[3..];
        // Rename/copy porcelain entries emit an extra NUL-terminated original path.
        if xy[0] == b'R' || xy[0] == b'C' || xy[1] == b'R' || xy[1] == b'C' {
            let _ = parts.next();
        }
        entries.push((xy, path_bytes));
    }
    entries.sort_unstable();

    let mut buffer = [0_u8; 16_384];
    for (xy, path_bytes) in entries {
        hasher.update(xy);
        hasher.update(b"\0");
        hasher.update(path_bytes);
        hasher.update(b"\0");
        if let Ok(rel_str) = std::str::from_utf8(path_bytes) {
            let full_path = toplevel.join(rel_str);
            if should_skip_path(&full_path) {
                continue;
            }
            if let Ok(meta) = fs::symlink_metadata(&full_path)
                && meta.file_type().is_file()
            {
                hash_regular_file(&full_path, &meta, &mut hasher, &mut budget, &mut buffer);
            }
        }
    }

    Some(*hasher.finalize().as_bytes())
}

#[derive(Default)]
struct WalkBudget {
    files_seen: usize,
    content_bytes_hashed: u64,
}

fn hash_directory_manifest(root: &Path) -> [u8; 32] {
    let mut hasher = blake3::Hasher::new();
    hasher.update(TREE_HASH_DOMAIN);
    let mut budget = WalkBudget::default();
    let mut buffer = [0_u8; 16_384];
    walk_directory_sorted(root, root, &mut hasher, &mut budget, &mut buffer);
    *hasher.finalize().as_bytes()
}

fn should_skip_entry_name(name: &OsStr) -> bool {
    let Some(text) = name.to_str() else {
        return false;
    };
    matches!(
        text,
        ".git" | "target" | "node_modules" | ".venv" | ".build" | "DerivedData" | ".DS_Store"
    ) || text.starts_with(".heterarchy-forge")
}

fn should_skip_path(path: &Path) -> bool {
    path.components()
        .any(|component| should_skip_entry_name(component.as_os_str()))
}

fn walk_directory_sorted(
    root: &Path,
    dir: &Path,
    hasher: &mut blake3::Hasher,
    budget: &mut WalkBudget,
    buffer: &mut [u8; 16_384],
) {
    let Ok(read_dir) = fs::read_dir(dir) else {
        return;
    };
    let mut entries: Vec<_> = read_dir.filter_map(Result::ok).collect();
    entries.sort_by_key(fs::DirEntry::file_name);

    for entry in entries {
        if budget.files_seen >= MAX_WALK_FILES {
            return;
        }
        let name = entry.file_name();
        if should_skip_entry_name(&name) {
            continue;
        }
        let path = entry.path();
        let Ok(file_type) = entry.file_type() else {
            continue;
        };
        let rel = path.strip_prefix(root).unwrap_or(&path);
        if file_type.is_dir() {
            hasher.update(b"D\0");
            hasher.update(rel.to_string_lossy().as_bytes());
            hasher.update(b"\0");
            walk_directory_sorted(root, &path, hasher, budget, buffer);
        } else if file_type.is_file() {
            budget.files_seen += 1;
            hasher.update(b"F\0");
            hasher.update(rel.to_string_lossy().as_bytes());
            hasher.update(b"\0");
            if let Ok(meta) = entry.metadata() {
                hash_regular_file(&path, &meta, hasher, budget, buffer);
            }
        } else if file_type.is_symlink() {
            budget.files_seen += 1;
            hasher.update(b"L\0");
            hasher.update(rel.to_string_lossy().as_bytes());
            hasher.update(b"\0");
        }
    }
}

fn hash_regular_file(
    path: &Path,
    meta: &fs::Metadata,
    hasher: &mut blake3::Hasher,
    budget: &mut WalkBudget,
    buffer: &mut [u8; 16_384],
) {
    let len = meta.len();
    hasher.update(&len.to_le_bytes());
    let can_hash_content = len <= MAX_SINGLE_FILE_HASH_BYTES
        && budget.content_bytes_hashed.saturating_add(len) <= MAX_HASHED_CONTENT_BYTES;
    if can_hash_content && let Ok(mut file) = File::open(path) {
        let mut remaining = len;
        while remaining > 0 {
            let chunk_limit = usize::try_from(remaining)
                .unwrap_or(buffer.len())
                .min(buffer.len());
            match file.read(&mut buffer[..chunk_limit]) {
                Ok(0) | Err(_) => break,
                Ok(read_bytes) => {
                    hasher.update(&buffer[..read_bytes]);
                    let read_u64 = u64::try_from(read_bytes).unwrap_or(0);
                    budget.content_bytes_hashed =
                        budget.content_bytes_hashed.saturating_add(read_u64);
                    remaining = remaining.saturating_sub(read_u64);
                }
            }
        }
        return;
    }
    let mtime_nanos = meta
        .modified()
        .ok()
        .and_then(|ts| ts.duration_since(UNIX_EPOCH).ok())
        .map_or(0_u128, |d| d.as_nanos());
    hasher.update(&mtime_nanos.to_le_bytes());
}

#[cfg(test)]
mod tests {
    use super::*;
    use uuid::Uuid;

    #[test]
    fn non_git_worktree_anchor_is_real_deterministic_and_changes_on_file_mutation()
    -> Result<(), Box<dyn std::error::Error>> {
        let dir = std::env::temp_dir().join(format!("het-anchor-test-{}", Uuid::now_v7()));
        fs::create_dir_all(dir.join("src"))?;
        fs::create_dir_all(dir.join("target"))?;
        fs::write(dir.join("src/lib.rs"), "pub fn v() -> u32 { 1 }\n")?;
        fs::write(dir.join("target/ignored.bin"), "ignored")?;

        let (oid1, tree1) = capture_worktree_anchor(&dir).map_err(|_| "anchor capture 1 failed")?;
        let (oid2, tree2) = capture_worktree_anchor(&dir).map_err(|_| "anchor capture 2 failed")?;
        assert_eq!(oid1, oid2);
        assert_eq!(tree1, tree2);
        assert!(RunAnchor::mutable_git_sealed(oid1.as_str(), tree1).is_ok());

        // Mutating an ignored directory does not perturb the tree hash.
        fs::write(dir.join("target/ignored.bin"), "changed-ignored")?;
        let (_, tree_after_ignored) =
            capture_worktree_anchor(&dir).map_err(|_| "anchor capture ignored failed")?;
        assert_eq!(tree1, tree_after_ignored);

        // Mutating a real file produces a distinct tree digest and diff digest.
        fs::write(dir.join("src/lib.rs"), "pub fn v() -> u32 { 2 }\n")?;
        let (_, tree3) = capture_worktree_anchor(&dir).map_err(|_| "anchor capture 3 failed")?;
        assert_ne!(tree1, tree3);
        let diff_noop = compute_tree_diff_digest(&tree1, &tree1);
        let diff_mutated = compute_tree_diff_digest(&tree1, &tree3);
        assert_ne!(diff_noop, [0_u8; 32]);
        assert_ne!(diff_mutated, [0_u8; 32]);
        assert_ne!(diff_noop, diff_mutated);

        fs::remove_dir_all(&dir)?;
        Ok(())
    }

    #[test]
    fn missing_worktree_directory_fails_closed() {
        let missing = std::env::temp_dir().join(format!("het-anchor-missing-{}", Uuid::now_v7()));
        assert!(capture_worktree_anchor(&missing).is_err());
    }
}
