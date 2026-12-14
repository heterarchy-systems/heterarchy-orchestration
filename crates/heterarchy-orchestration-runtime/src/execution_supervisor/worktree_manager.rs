//! SSD-backed isolated parallel worker Git worktree lifecycle manager (`S2`).
//!
//! Provisions lightweight detached Git worktrees under
//! `/Volumes/256.SSD/RustBuild/worktrees/<workspace_id>/<dag_run_id>/<member_id>`
//! while strictly enforcing the SSD shared-build-cache invariant:
//! every isolated worker worktree shares the canonical project `CARGO_TARGET_DIR`
//! and `TMPDIR` without ever duplicating a Rust `target/` directory inside the
//! worktree, and cleans up deterministically on settlement or abort.

use std::ffi::OsString;
use std::fs;
use std::path::{Component, Path, PathBuf};
use std::process::Command;

use forge_domain::WorkspaceId;
use heterarchy_orchestration_operations::{
    DagRunCommitOid, ForgeWorktreeRef, SSD_WORKER_WORKTREE_ROOT, SnapshotValidationError,
};
use thiserror::Error;
use uuid::Uuid;

/// Canonical external SSD root reserved for isolated parallel worker Git worktrees.
pub const DEFAULT_SSD_WORKTREE_ROOT: &str = SSD_WORKER_WORKTREE_ROOT;
/// Canonical external SSD `CARGO_TARGET_DIR` for `heterarchy-orchestration`.
pub const DEFAULT_SSD_ORCHESTRATION_TARGET_DIR: &str = "/Volumes/256.SSD/RustBuild/orchestration";
/// Canonical external SSD `TMPDIR`.
pub const DEFAULT_SSD_TMPDIR: &str = "/Volumes/256.SSD/RustBuild/tmp";

/// Fail-closed errors returned by [`WorkerWorktreeManager`].
#[derive(Debug, Error)]
pub enum WorktreeManagerError {
    #[error("invalid worktree manager path ({label}): {detail}")]
    InvalidPath {
        label: &'static str,
        detail: &'static str,
    },
    #[error("invalid worktree identity: {0}")]
    InvalidIdentity(&'static str),
    #[error(
        "target directory duplication forbidden: canonical CARGO_TARGET_DIR '{target_dir}' overlaps isolated worktree scope '{worktree_scope}'"
    )]
    TargetDirDuplicationForbidden {
        target_dir: PathBuf,
        worktree_scope: PathBuf,
    },
    #[error("worktree path '{path}' escapes configured worktree root '{root}'")]
    WorktreeRootEscape { path: PathBuf, root: PathBuf },
    #[error("isolated worker worktree path already exists: {0}")]
    WorktreeAlreadyExists(PathBuf),
    #[error("git command failed ({operation}): {detail}")]
    GitCommandFailed {
        operation: &'static str,
        detail: String,
    },
    #[error("filesystem operation failed ({operation}): {source}")]
    Io {
        operation: &'static str,
        #[source]
        source: std::io::Error,
    },
}

/// Receipt describing a provisioned isolated worker Git worktree and its shared
/// canonical SSD build environment (`CARGO_TARGET_DIR`, `TMPDIR`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct IsolatedWorkerWorktree {
    workspace_id: WorkspaceId,
    dag_run_id: Uuid,
    member_id: Uuid,
    repo_root: PathBuf,
    worktree_path: PathBuf,
    baseline_commit_oid: String,
    shared_cargo_target_dir: PathBuf,
    shared_tmpdir: PathBuf,
}

impl IsolatedWorkerWorktree {
    #[must_use]
    pub const fn workspace_id(&self) -> WorkspaceId {
        self.workspace_id
    }

    #[must_use]
    pub const fn dag_run_id(&self) -> Uuid {
        self.dag_run_id
    }

    #[must_use]
    pub const fn member_id(&self) -> Uuid {
        self.member_id
    }

    #[must_use]
    pub fn repo_root(&self) -> &Path {
        &self.repo_root
    }

    #[must_use]
    pub fn worktree_path(&self) -> &Path {
        &self.worktree_path
    }

    #[must_use]
    pub fn baseline_commit_oid(&self) -> &str {
        &self.baseline_commit_oid
    }

    /// Canonical project `CARGO_TARGET_DIR` shared across every isolated worker worktree.
    #[must_use]
    pub fn shared_cargo_target_dir(&self) -> &Path {
        &self.shared_cargo_target_dir
    }

    /// Canonical `TMPDIR` shared across every isolated worker worktree.
    #[must_use]
    pub fn shared_tmpdir(&self) -> &Path {
        &self.shared_tmpdir
    }

    /// Shared build-cache environment variables enforcing zero per-worktree target duplication.
    #[must_use]
    pub fn shared_build_env(&self) -> [(&'static str, OsString); 2] {
        [
            (
                "CARGO_TARGET_DIR",
                self.shared_cargo_target_dir.as_os_str().to_os_string(),
            ),
            ("TMPDIR", self.shared_tmpdir.as_os_str().to_os_string()),
        ]
    }

    /// Convert this isolated worktree path into a validated [`ForgeWorktreeRef`].
    ///
    /// # Errors
    /// Propagates [`SnapshotValidationError`] if the path violates worktree reference rules.
    pub fn forge_worktree_ref(&self) -> Result<ForgeWorktreeRef, SnapshotValidationError> {
        ForgeWorktreeRef::new(self.worktree_path.clone())
    }
}

/// Summary returned when cleaning up all isolated worktrees for a settled or aborted DAG run.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorktreeCleanupReport {
    pub removed_worktrees: Vec<PathBuf>,
    pub pruned_git_metadata: bool,
}

/// Deterministic lifecycle manager for parallel worker Git worktrees backed by the
/// external SSD staging root (`/Volumes/256.SSD/RustBuild/worktrees/...`).
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WorkerWorktreeManager {
    worktree_root: PathBuf,
    shared_cargo_target_dir: PathBuf,
    shared_tmpdir: PathBuf,
}

impl WorkerWorktreeManager {
    /// Construct a [`WorkerWorktreeManager`] rooted at [`DEFAULT_SSD_WORKTREE_ROOT`]
    /// sharing the caller's canonical SSD `CARGO_TARGET_DIR` and `TMPDIR`.
    ///
    /// # Errors
    /// Fails closed if any path is non-absolute, traverses `..`, or attempts to nest
    /// `CARGO_TARGET_DIR` inside the isolated worktree root (or vice versa).
    pub fn new(
        shared_cargo_target_dir: &Path,
        shared_tmpdir: &Path,
    ) -> Result<Self, WorktreeManagerError> {
        Self::with_roots(
            Path::new(DEFAULT_SSD_WORKTREE_ROOT),
            shared_cargo_target_dir,
            shared_tmpdir,
        )
    }

    /// Construct a [`WorkerWorktreeManager`] with explicit roots (preserving all
    /// confinement and shared-`CARGO_TARGET_DIR` non-duplication invariants).
    ///
    /// # Errors
    /// Rejects malformed/relative/traversing paths or overlapping `worktree_root` and
    /// `shared_cargo_target_dir`.
    pub fn with_roots(
        worktree_root: &Path,
        shared_cargo_target_dir: &Path,
        shared_tmpdir: &Path,
    ) -> Result<Self, WorktreeManagerError> {
        let normalized_root = normalize_clean_absolute("worktree_root", worktree_root)?;
        let normalized_target =
            normalize_clean_absolute("shared_cargo_target_dir", shared_cargo_target_dir)?;
        let normalized_tmp = normalize_clean_absolute("shared_tmpdir", shared_tmpdir)?;

        ensure_non_overlapping_target_dir(&normalized_target, &normalized_root)?;

        Ok(Self {
            worktree_root: normalized_root,
            shared_cargo_target_dir: normalized_target,
            shared_tmpdir: normalized_tmp,
        })
    }

    #[must_use]
    pub fn worktree_root(&self) -> &Path {
        &self.worktree_root
    }

    #[must_use]
    pub fn shared_cargo_target_dir(&self) -> &Path {
        &self.shared_cargo_target_dir
    }

    #[must_use]
    pub fn shared_tmpdir(&self) -> &Path {
        &self.shared_tmpdir
    }

    /// Compute the deterministic isolated worktree path
    /// `<worktree_root>/<workspace_id>/<dag_run_id>/<member_id>`.
    ///
    /// # Errors
    /// Rejects nil UUID identities.
    pub fn worker_worktree_path(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
        member_id: Uuid,
    ) -> Result<PathBuf, WorktreeManagerError> {
        validate_worktree_identities(workspace_id, dag_run_id, member_id)?;
        Ok(self
            .worktree_root
            .join(workspace_id.into_uuid().to_string())
            .join(dag_run_id.to_string())
            .join(member_id.to_string()))
    }

    /// Provision a detached Git worktree for `(workspace_id, dag_run_id, member_id)` pinned
    /// strictly to `baseline_commit_oid`, sharing `self.shared_cargo_target_dir` without
    /// duplicating any `target/` directory inside the worktree.
    ///
    /// # Errors
    /// Rejects invalid identities/commit OIDs, symlink-escaping roots, pre-existing worktrees,
    /// target-dir duplication, or Git execution failures.
    pub fn provision_worker_worktree(
        &self,
        repo_root: &Path,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
        member_id: Uuid,
        baseline_commit_oid: &str,
    ) -> Result<IsolatedWorkerWorktree, WorktreeManagerError> {
        let validated_oid = DagRunCommitOid::new(baseline_commit_oid)
            .map_err(|_| WorktreeManagerError::InvalidIdentity("invalid baseline_commit_oid"))?;
        let canonical_repo =
            fs::canonicalize(repo_root).map_err(|source| WorktreeManagerError::Io {
                operation: "canonicalize repo_root",
                source,
            })?;
        let resolved_baseline = resolve_git_commit(&canonical_repo, validated_oid.as_str())?;

        let worktree_path = self.worker_worktree_path(workspace_id, dag_run_id, member_id)?;
        ensure_non_overlapping_target_dir(&self.shared_cargo_target_dir, &worktree_path)?;

        ensure_confined_root(&self.worktree_root)?;
        let ws_dir = ensure_confined_subdir(
            &self.worktree_root,
            &workspace_id.into_uuid().to_string(),
            &self.worktree_root,
        )?;
        let _run_dir =
            ensure_confined_subdir(&ws_dir, &dag_run_id.to_string(), &self.worktree_root)?;

        match fs::symlink_metadata(&worktree_path) {
            Ok(meta) if meta.file_type().is_symlink() => {
                return Err(WorktreeManagerError::WorktreeRootEscape {
                    path: worktree_path,
                    root: self.worktree_root.clone(),
                });
            }
            Ok(_) => return Err(WorktreeManagerError::WorktreeAlreadyExists(worktree_path)),
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
            Err(source) => {
                return Err(WorktreeManagerError::Io {
                    operation: "symlink_metadata worktree_path",
                    source,
                });
            }
        }

        let worktree_str = worktree_path
            .to_str()
            .ok_or(WorktreeManagerError::InvalidPath {
                label: "worktree_path",
                detail: "non-UTF-8 worktree path",
            })?;
        run_git(
            &canonical_repo,
            "worktree add --detach",
            &[
                "worktree",
                "add",
                "--detach",
                worktree_str,
                &resolved_baseline,
            ],
        )?;

        let checked_out_head = run_git(&worktree_path, "rev-parse HEAD", &["rev-parse", "HEAD"])?;
        if !checked_out_head.eq_ignore_ascii_case(&resolved_baseline) {
            let _ = self.remove_worker_worktree(&canonical_repo, &worktree_path);
            return Err(WorktreeManagerError::GitCommandFailed {
                operation: "verify detached worktree HEAD",
                detail: format!(
                    "expected baseline {resolved_baseline}, observed {checked_out_head}"
                ),
            });
        }

        Ok(IsolatedWorkerWorktree {
            workspace_id,
            dag_run_id,
            member_id,
            repo_root: canonical_repo,
            worktree_path,
            baseline_commit_oid: resolved_baseline,
            shared_cargo_target_dir: self.shared_cargo_target_dir.clone(),
            shared_tmpdir: self.shared_tmpdir.clone(),
        })
    }

    /// Provision an isolated worker worktree wrapped in an RAII [`IsolatedWorkerWorktreeGuard`]
    /// that automatically removes the worktree on drop unless disarmed.
    ///
    /// # Errors
    /// Propagates [`Self::provision_worker_worktree`] failures.
    pub fn provision_guarded_worker_worktree(
        &self,
        repo_root: &Path,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
        member_id: Uuid,
        baseline_commit_oid: &str,
    ) -> Result<IsolatedWorkerWorktreeGuard, WorktreeManagerError> {
        let worktree = self.provision_worker_worktree(
            repo_root,
            workspace_id,
            dag_run_id,
            member_id,
            baseline_commit_oid,
        )?;
        Ok(IsolatedWorkerWorktreeGuard {
            manager: self.clone(),
            worktree,
            armed: true,
        })
    }

    /// Deterministically and idempotently remove one isolated worker worktree under
    /// `self.worktree_root` and prune Git worktree metadata plus empty run/workspace parents.
    ///
    /// Returns `Ok(true)` if a worktree directory was removed, `Ok(false)` if already absent.
    ///
    /// # Errors
    /// Refuses to remove any path escaping `self.worktree_root` or fails on unrecoverable I/O errors.
    pub fn remove_worker_worktree(
        &self,
        repo_root: &Path,
        worktree_path: &Path,
    ) -> Result<bool, WorktreeManagerError> {
        let normalized_target = normalize_clean_absolute("worktree_path", worktree_path)?;
        if !normalized_target.starts_with(&self.worktree_root)
            || normalized_target == self.worktree_root
        {
            return Err(WorktreeManagerError::WorktreeRootEscape {
                path: normalized_target,
                root: self.worktree_root.clone(),
            });
        }
        let meta = fs::symlink_metadata(&normalized_target).ok();
        let existed = meta.is_some();
        if existed {
            verify_confined_leaf_for_removal(&self.worktree_root, &normalized_target)?;
        }

        if meta.as_ref().is_some_and(|m| m.file_type().is_symlink()) {
            fs::remove_file(&normalized_target).map_err(|source| WorktreeManagerError::Io {
                operation: "remove confined worktree symlink",
                source,
            })?;
            prune_empty_ancestors(&self.worktree_root, &normalized_target);
            return Ok(true);
        }

        if repo_root.is_dir()
            && let Some(path_str) = normalized_target.to_str()
        {
            let _ = run_git(
                repo_root,
                "worktree remove --force",
                &["worktree", "remove", "--force", path_str],
            );
        }

        if fs::symlink_metadata(&normalized_target).is_ok() {
            verify_confined_directory_under_root(&self.worktree_root, &normalized_target)?;
            fs::remove_dir_all(&normalized_target).map_err(|source| WorktreeManagerError::Io {
                operation: "remove_dir_all residual worktree",
                source,
            })?;
        }
        if repo_root.is_dir() {
            let _ = run_git(repo_root, "worktree prune", &["worktree", "prune"]);
        }
        prune_empty_ancestors(&self.worktree_root, &normalized_target);
        Ok(existed)
    }

    /// Deterministically clean up every isolated worker worktree created for
    /// `(workspace_id, dag_run_id)` on settlement or abort.
    ///
    /// # Errors
    /// Rejects nil identities or confinement/I/O failures while removing worktrees.
    pub fn cleanup_dag_run_worktrees(
        &self,
        repo_root: &Path,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
    ) -> Result<WorktreeCleanupReport, WorktreeManagerError> {
        let children = self.list_run_worktrees(workspace_id, dag_run_id)?;
        let mut removed = Vec::new();
        for child in children {
            if self.remove_worker_worktree(repo_root, &child)? {
                removed.push(child);
            }
        }
        let run_dir = self
            .worktree_root
            .join(workspace_id.into_uuid().to_string())
            .join(dag_run_id.to_string());
        prune_empty_ancestors(&self.worktree_root, &run_dir.join("sentinel"));
        let pruned_git_metadata = if repo_root.is_dir() {
            run_git(repo_root, "worktree prune", &["worktree", "prune"]).is_ok()
        } else {
            false
        };
        Ok(WorktreeCleanupReport {
            removed_worktrees: removed,
            pruned_git_metadata,
        })
    }

    /// Enumerate all member worktree directories currently present for `(workspace_id, dag_run_id)`.
    ///
    /// # Errors
    /// Rejects nil identities, symlink escapes outside `self.worktree_root`, or unreadable directories.
    pub fn list_run_worktrees(
        &self,
        workspace_id: WorkspaceId,
        dag_run_id: Uuid,
    ) -> Result<Vec<PathBuf>, WorktreeManagerError> {
        if workspace_id.into_uuid().is_nil() {
            return Err(WorktreeManagerError::InvalidIdentity(
                "workspace_id cannot be nil",
            ));
        }
        if dag_run_id.is_nil() {
            return Err(WorktreeManagerError::InvalidIdentity(
                "dag_run_id cannot be nil",
            ));
        }
        match fs::symlink_metadata(&self.worktree_root) {
            Ok(_) => {}
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(source) => {
                return Err(WorktreeManagerError::Io {
                    operation: "symlink_metadata worktree_root",
                    source,
                });
            }
        }
        verify_confined_directory_under_root(&self.worktree_root, &self.worktree_root)?;

        let ws_dir = self
            .worktree_root
            .join(workspace_id.into_uuid().to_string());
        match fs::symlink_metadata(&ws_dir) {
            Ok(_) => verify_confined_directory_under_root(&self.worktree_root, &ws_dir)?,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(source) => {
                return Err(WorktreeManagerError::Io {
                    operation: "symlink_metadata workspace dir",
                    source,
                });
            }
        }

        let run_dir = ws_dir.join(dag_run_id.to_string());
        let run_meta = match fs::symlink_metadata(&run_dir) {
            Ok(meta) => meta,
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => return Ok(Vec::new()),
            Err(source) => {
                return Err(WorktreeManagerError::Io {
                    operation: "symlink_metadata run_dir",
                    source,
                });
            }
        };
        verify_confined_directory_under_root(&self.worktree_root, &run_dir)?;
        if !run_meta.file_type().is_dir() {
            return Ok(Vec::new());
        }

        let mut out = Vec::new();
        for entry in fs::read_dir(&run_dir).map_err(|source| WorktreeManagerError::Io {
            operation: "list_run_worktrees",
            source,
        })? {
            let entry = entry.map_err(|source| WorktreeManagerError::Io {
                operation: "list_run_worktrees entry",
                source,
            })?;
            out.push(entry.path());
        }
        out.sort();
        Ok(out)
    }
}

/// Drop-safe RAII guard ensuring an isolated worker Git worktree is deterministically
/// cleaned up on abort or panic unless explicitly settled/disarmed.
#[derive(Debug)]
pub struct IsolatedWorkerWorktreeGuard {
    manager: WorkerWorktreeManager,
    worktree: IsolatedWorkerWorktree,
    armed: bool,
}

impl IsolatedWorkerWorktreeGuard {
    #[must_use]
    pub const fn worktree(&self) -> &IsolatedWorkerWorktree {
        &self.worktree
    }

    /// Explicitly remove the worktree now and disarm drop cleanup.
    ///
    /// # Errors
    /// Propagates [`WorkerWorktreeManager::remove_worker_worktree`] errors.
    pub fn cleanup(mut self) -> Result<bool, WorktreeManagerError> {
        self.armed = false;
        self.manager
            .remove_worker_worktree(self.worktree.repo_root(), self.worktree.worktree_path())
    }

    /// Disarm automatic drop cleanup and return the owned [`IsolatedWorkerWorktree`] descriptor.
    #[must_use]
    pub fn disarm(mut self) -> IsolatedWorkerWorktree {
        self.armed = false;
        self.worktree.clone()
    }
}

impl Drop for IsolatedWorkerWorktreeGuard {
    fn drop(&mut self) {
        if self.armed {
            let _ = self
                .manager
                .remove_worker_worktree(self.worktree.repo_root(), self.worktree.worktree_path());
        }
    }
}

fn validate_worktree_identities(
    workspace_id: WorkspaceId,
    dag_run_id: Uuid,
    member_id: Uuid,
) -> Result<(), WorktreeManagerError> {
    if workspace_id.into_uuid().is_nil() {
        return Err(WorktreeManagerError::InvalidIdentity(
            "workspace_id cannot be nil",
        ));
    }
    if dag_run_id.is_nil() {
        return Err(WorktreeManagerError::InvalidIdentity(
            "dag_run_id cannot be nil",
        ));
    }
    if member_id.is_nil() {
        return Err(WorktreeManagerError::InvalidIdentity(
            "member_id cannot be nil",
        ));
    }
    Ok(())
}

fn normalize_clean_absolute(
    label: &'static str,
    raw: &Path,
) -> Result<PathBuf, WorktreeManagerError> {
    if raw.as_os_str().is_empty() {
        return Err(WorktreeManagerError::InvalidPath {
            label,
            detail: "path cannot be empty",
        });
    }
    if !raw.is_absolute() {
        return Err(WorktreeManagerError::InvalidPath {
            label,
            detail: "path must be absolute",
        });
    }
    let mut normalized = PathBuf::from("/");
    let mut has_normal = false;
    for component in raw.components() {
        match component {
            Component::RootDir => {}
            Component::Normal(part) => {
                if part.as_encoded_bytes().contains(&0) {
                    return Err(WorktreeManagerError::InvalidPath {
                        label,
                        detail: "path cannot contain NUL bytes",
                    });
                }
                normalized.push(part);
                has_normal = true;
            }
            Component::CurDir | Component::ParentDir | Component::Prefix(_) => {
                return Err(WorktreeManagerError::InvalidPath {
                    label,
                    detail: "path must not contain '.', '..' or prefix segments",
                });
            }
        }
    }
    if !has_normal {
        return Err(WorktreeManagerError::InvalidPath {
            label,
            detail: "path cannot be filesystem root '/'",
        });
    }
    Ok(normalized)
}

fn ensure_non_overlapping_target_dir(
    target_dir: &Path,
    worktree_scope: &Path,
) -> Result<(), WorktreeManagerError> {
    if target_dir.starts_with(worktree_scope) || worktree_scope.starts_with(target_dir) {
        return Err(WorktreeManagerError::TargetDirDuplicationForbidden {
            target_dir: target_dir.to_path_buf(),
            worktree_scope: worktree_scope.to_path_buf(),
        });
    }
    let canon_target = canonicalize_with_nonexistent_tail(target_dir)?;
    let canon_scope = canonicalize_with_nonexistent_tail(worktree_scope)?;
    if canon_target.starts_with(&canon_scope) || canon_scope.starts_with(&canon_target) {
        return Err(WorktreeManagerError::TargetDirDuplicationForbidden {
            target_dir: target_dir.to_path_buf(),
            worktree_scope: worktree_scope.to_path_buf(),
        });
    }
    Ok(())
}

fn canonicalize_with_nonexistent_tail(path: &Path) -> Result<PathBuf, WorktreeManagerError> {
    let mut missing_tail: Vec<OsString> = Vec::new();
    let mut cursor = path;
    loop {
        match fs::canonicalize(cursor) {
            Ok(mut resolved) => {
                for segment in missing_tail.iter().rev() {
                    resolved.push(segment);
                }
                return Ok(resolved);
            }
            Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
                let Some(file_name) = cursor.file_name() else {
                    return Ok(path.to_path_buf());
                };
                missing_tail.push(file_name.to_os_string());
                let Some(parent) = cursor.parent() else {
                    return Ok(path.to_path_buf());
                };
                cursor = parent;
            }
            Err(source) => {
                return Err(WorktreeManagerError::Io {
                    operation: "canonicalize non-overlapping path",
                    source,
                });
            }
        }
    }
}

fn ensure_confined_root(root: &Path) -> Result<(), WorktreeManagerError> {
    match fs::symlink_metadata(root) {
        Ok(meta) if meta.file_type().is_symlink() => {
            return Err(WorktreeManagerError::WorktreeRootEscape {
                path: root.to_path_buf(),
                root: root.to_path_buf(),
            });
        }
        Ok(meta) if !meta.file_type().is_dir() => {
            return Err(WorktreeManagerError::InvalidPath {
                label: "worktree_root",
                detail: "worktree_root exists and is not a directory",
            });
        }
        Ok(_) => return Ok(()),
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {}
        Err(source) => {
            return Err(WorktreeManagerError::Io {
                operation: "symlink_metadata worktree_root",
                source,
            });
        }
    }
    fs::create_dir_all(root).map_err(|source| WorktreeManagerError::Io {
        operation: "create_dir_all worktree_root",
        source,
    })?;
    let meta = fs::symlink_metadata(root).map_err(|source| WorktreeManagerError::Io {
        operation: "verify worktree_root after create",
        source,
    })?;
    if meta.file_type().is_symlink() {
        return Err(WorktreeManagerError::WorktreeRootEscape {
            path: root.to_path_buf(),
            root: root.to_path_buf(),
        });
    }
    Ok(())
}

fn ensure_confined_subdir(
    parent: &Path,
    child_name: &str,
    root: &Path,
) -> Result<PathBuf, WorktreeManagerError> {
    let next = parent.join(child_name);
    match fs::symlink_metadata(&next) {
        Ok(meta) if meta.file_type().is_symlink() => {
            return Err(WorktreeManagerError::WorktreeRootEscape {
                path: next,
                root: root.to_path_buf(),
            });
        }
        Ok(meta) if !meta.file_type().is_dir() => {
            return Err(WorktreeManagerError::InvalidPath {
                label: "worktree_path",
                detail: "ancestor path is not a directory",
            });
        }
        Ok(_) => {}
        Err(err) if err.kind() == std::io::ErrorKind::NotFound => {
            if let Err(source) = fs::create_dir(&next)
                && source.kind() != std::io::ErrorKind::AlreadyExists
            {
                return Err(WorktreeManagerError::Io {
                    operation: "create_dir confined worktree ancestor",
                    source,
                });
            }
        }
        Err(source) => {
            return Err(WorktreeManagerError::Io {
                operation: "symlink_metadata confined worktree ancestor",
                source,
            });
        }
    }
    verify_confined_directory_under_root(root, &next)?;
    Ok(next)
}

fn verify_confined_directory_under_root(
    root: &Path,
    dir: &Path,
) -> Result<(), WorktreeManagerError> {
    let canonical_root = fs::canonicalize(root).map_err(|source| WorktreeManagerError::Io {
        operation: "canonicalize worktree_root",
        source,
    })?;
    let meta = fs::symlink_metadata(dir).map_err(|source| WorktreeManagerError::Io {
        operation: "symlink_metadata worktree dir",
        source,
    })?;
    if meta.file_type().is_symlink() {
        return Err(WorktreeManagerError::WorktreeRootEscape {
            path: dir.to_path_buf(),
            root: root.to_path_buf(),
        });
    }
    let canonical_dir = fs::canonicalize(dir).map_err(|source| WorktreeManagerError::Io {
        operation: "canonicalize worktree dir",
        source,
    })?;
    if !canonical_dir.starts_with(&canonical_root) {
        return Err(WorktreeManagerError::WorktreeRootEscape {
            path: dir.to_path_buf(),
            root: root.to_path_buf(),
        });
    }
    Ok(())
}

fn verify_confined_leaf_for_removal(
    root: &Path,
    candidate: &Path,
) -> Result<(), WorktreeManagerError> {
    let meta = fs::symlink_metadata(candidate).map_err(|source| WorktreeManagerError::Io {
        operation: "symlink_metadata worktree candidate",
        source,
    })?;
    if meta.file_type().is_symlink() {
        let Some(parent) = candidate.parent() else {
            return Err(WorktreeManagerError::WorktreeRootEscape {
                path: candidate.to_path_buf(),
                root: root.to_path_buf(),
            });
        };
        return verify_confined_directory_under_root(root, parent);
    }
    verify_confined_directory_under_root(root, candidate)
}

fn prune_empty_ancestors(root: &Path, removed_leaf: &Path) {
    let mut cursor = removed_leaf.parent();
    while let Some(dir) = cursor {
        if dir == root || !dir.starts_with(root) {
            break;
        }
        if fs::remove_dir(dir).is_err() {
            break;
        }
        cursor = dir.parent();
    }
}

fn resolve_git_commit(repo_root: &Path, oid: &str) -> Result<String, WorktreeManagerError> {
    let spec = format!("{oid}^{{commit}}");
    run_git(
        repo_root,
        "rev-parse --verify commit",
        &["rev-parse", "--verify", &spec],
    )
}

fn run_git(
    repo_root: &Path,
    operation: &'static str,
    args: &[&str],
) -> Result<String, WorktreeManagerError> {
    let output = Command::new("git")
        .arg("-C")
        .arg(repo_root)
        .args(args)
        .output()
        .map_err(|source| WorktreeManagerError::Io { operation, source })?;
    if !output.status.success() {
        let stderr = String::from_utf8_lossy(&output.stderr);
        return Err(WorktreeManagerError::GitCommandFailed {
            operation,
            detail: stderr.trim().to_owned(),
        });
    }
    Ok(String::from_utf8_lossy(&output.stdout).trim().to_owned())
}
