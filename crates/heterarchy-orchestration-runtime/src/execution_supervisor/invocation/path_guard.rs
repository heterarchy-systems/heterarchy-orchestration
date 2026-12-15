//! Defense-in-depth filesystem, symlink-chain, `PATH`, executable, and
//! bearer-file path validation for local `CLI` worker execution.

use std::ffi::OsStr;
use std::fs;
use std::io::Read as _;
use std::path::{Component, Path, PathBuf};

use super::ExecutionSupervisorError;

const FORBIDDEN_SSD_COMPONENTS: [&str; 3] = ["Volumes", "256.SSD", "RustBuild"];
const MAX_SYMLINK_HOPS: usize = 40;
pub(super) const MAX_BEARER_FILE_BYTES: u64 = 4_096;

/// Maximum attached raster image files permitted per request or turn.
pub const MAX_ATTACHED_IMAGES: usize = 4;
/// Maximum raw byte size permitted for one attached image (`10 MiB`).
pub const MAX_IMAGE_FILE_BYTES: u64 = 10 * 1024 * 1024;
/// Maximum combined raw byte size permitted across all attached images per turn (`20 MiB`).
pub const MAX_TOTAL_IMAGE_BYTES: u64 = 20 * 1024 * 1024;

/// Validate and normalize an operator-supplied `excluded_build_root` string.
///
/// Empty or whitespace-only values clear the runtime override (`Ok(None)`).
/// Non-empty values must be clean absolute POSIX paths (`/` prefix, not `/`
/// itself, free of NUL/control bytes and `.`/`..` segments) and are normalized
/// without a trailing slash.
///
/// # Errors
/// Returns a static diagnostic message when the path violates safety rules.
pub fn parse_excluded_build_root_spec(raw: &str) -> Result<Option<PathBuf>, &'static str> {
    if raw.as_bytes().contains(&0) {
        return Err("excluded_build_root cannot contain NUL bytes");
    }
    let trimmed = raw.trim();
    if trimmed.is_empty() {
        return Ok(None);
    }
    if trimmed.bytes().any(|b| b < 0x20 || b == 0x7F) {
        return Err("excluded_build_root cannot contain control characters");
    }
    if !trimmed.starts_with('/') {
        return Err("excluded_build_root must be an absolute path starting with '/'");
    }
    if trimmed
        .split('/')
        .any(|segment| segment == "." || segment == "..")
    {
        return Err("excluded_build_root must not contain '.' or '..' segments");
    }
    let mut normalized = PathBuf::from("/");
    let mut has_normal = false;
    for component in Path::new(trimmed).components() {
        match component {
            Component::RootDir => {}
            Component::Normal(part) => {
                normalized.push(part);
                has_normal = true;
            }
            Component::CurDir | Component::ParentDir | Component::Prefix(_) => {
                return Err("excluded_build_root must be a clean absolute POSIX path");
            }
        }
    }
    if !has_normal {
        return Err("excluded_build_root cannot be '/'");
    }
    Ok(Some(normalized))
}

fn expand_optional_excluded_root(excluded_root: Option<&Path>) -> Vec<Vec<String>> {
    let Some(root) = excluded_root else {
        return Vec::new();
    };
    let Some(raw) = root.to_str() else {
        return Vec::new();
    };
    let Ok(Some(valid)) = parse_excluded_build_root_spec(raw) else {
        return Vec::new();
    };
    let mut out = Vec::new();
    let push_unique = |path: &Path, dest: &mut Vec<Vec<String>>| {
        let mut components = path.components();
        if !matches!(components.next(), Some(Component::RootDir)) {
            return;
        }
        let mut segs = Vec::new();
        for comp in components {
            match comp {
                Component::Normal(part) => segs.push(part.to_string_lossy().to_ascii_lowercase()),
                Component::CurDir => {}
                Component::RootDir | Component::ParentDir | Component::Prefix(_) => return,
            }
        }
        if !segs.is_empty() && !dest.contains(&segs) {
            dest.push(segs);
        }
    };
    push_unique(&valid, &mut out);
    for ancestor in valid.ancestors() {
        if ancestor == Path::new("/") || ancestor.as_os_str().is_empty() {
            break;
        }
        if let Ok(canon_anc) = fs::canonicalize(ancestor) {
            let resolved = match valid.strip_prefix(ancestor) {
                Ok(rel) if !rel.as_os_str().is_empty() => canon_anc.join(rel),
                _ => canon_anc,
            };
            if resolved != Path::new("/") {
                push_unique(&resolved, &mut out);
            }
            break;
        }
    }
    out
}

/// Check whether `path` resides lexically or via symlink/canonical resolution
/// under an optional runtime `excluded_root`.
#[must_use]
pub fn is_path_under_excluded_root(path: &Path, excluded_root: Option<&Path>) -> bool {
    let prefixes = expand_optional_excluded_root(excluded_root);
    if prefixes.is_empty() {
        return false;
    }
    for segments in &prefixes {
        let seg_refs: Vec<&str> = segments.iter().map(String::as_str).collect();
        if path_or_ancestor_reaches_forbidden_root(path, &seg_refs) {
            return true;
        }
        if let Ok(canonical) = fs::canonicalize(path)
            && has_forbidden_root_components(&canonical, &seg_refs)
        {
            return true;
        }
        if let Some(canon_anc) = path
            .ancestors()
            .find_map(|ancestor| fs::canonicalize(ancestor).ok())
            && has_forbidden_root_components(&canon_anc, &seg_refs)
        {
            return true;
        }
    }
    false
}

/// Return `true` iff `header` starts with PNG, JPEG, WebP, or GIF magic bytes.
#[must_use]
pub fn is_supported_image_magic(header: &[u8]) -> bool {
    let is_png = header.len() >= 8 && &header[..8] == b"\x89PNG\r\n\x1a\n";
    let is_jpeg = header.len() >= 3 && header[0] == 0xFF && header[1] == 0xD8 && header[2] == 0xFF;
    let is_webp = header.len() >= 12 && &header[..4] == b"RIFF" && &header[8..12] == b"WEBP";
    let is_gif = header.len() >= 6 && (&header[..6] == b"GIF87a" || &header[..6] == b"GIF89a");
    is_png || is_jpeg || is_webp || is_gif
}

/// Strictly validate local multimodal image attachment paths (at most 4 regular,
/// non-symlink PNG/JPEG/WebP/GIF files outside `/Volumes/256.SSD/RustBuild`,
/// `1..=10 MiB` each, `<= 20 MiB` combined) and return their canonicalized paths.
///
/// # Errors
/// Returns a static diagnostic string when any count, path, symlink, SSD-boundary,
/// byte-size, or magic-byte invariant is violated.
pub fn validate_attached_image_paths(paths: &[String]) -> Result<Vec<String>, &'static str> {
    validate_attached_image_paths_with_excluded(paths, None)
}

pub(in crate::execution_supervisor) fn validate_attached_image_paths_with_excluded(
    paths: &[String],
    excluded_root: Option<&Path>,
) -> Result<Vec<String>, &'static str> {
    if paths.is_empty() {
        return Ok(Vec::new());
    }
    if paths.len() > MAX_ATTACHED_IMAGES {
        return Err("At most 4 attached images are allowed per request.");
    }
    let mut total_bytes: u64 = 0;
    let mut canonical_paths = Vec::with_capacity(paths.len());
    for raw in paths {
        if raw.is_empty() || raw.trim() != raw || raw.bytes().any(|b| b < 0x20 || b == 0x7F) {
            return Err("Attached image path must be a clean NUL-free path.");
        }
        let path = Path::new(raw);
        if !path.is_absolute()
            || path
                .components()
                .any(|component| matches!(component, Component::ParentDir))
        {
            return Err("Attached image path must be a clean absolute path without '..'.");
        }
        if path_or_ancestor_reaches_forbidden_root(path, &FORBIDDEN_SSD_COMPONENTS)
            || is_path_under_excluded_root(path, excluded_root)
        {
            return Err("Attached image path cannot reside under an excluded build root.");
        }
        let metadata = fs::symlink_metadata(path)
            .map_err(|_| "Attached image file does not exist or cannot be inspected.")?;
        if metadata.file_type().is_symlink() {
            return Err("Attached image path cannot be a symlink.");
        }
        if !metadata.is_file() {
            return Err("Attached image path must be a regular file.");
        }
        let file_len = metadata.len();
        if !(1..=MAX_IMAGE_FILE_BYTES).contains(&file_len) {
            return Err("Each attached image must be between 1 byte and 10 MiB.");
        }
        total_bytes = total_bytes.saturating_add(file_len);
        if total_bytes > MAX_TOTAL_IMAGE_BYTES {
            return Err("Combined attached image size exceeds 20 MiB limit.");
        }
        let canonical = fs::canonicalize(path)
            .map_err(|_| "Attached image path could not be canonicalized.")?;
        if is_forbidden_ssd_path(&canonical)
            || is_path_under_excluded_root(&canonical, excluded_root)
        {
            return Err("Attached image path cannot reside under an excluded build root.");
        }
        let mut file =
            fs::File::open(&canonical).map_err(|_| "Attached image file could not be opened.")?;
        let mut header = [0_u8; 12];
        let mut read_len = 0_usize;
        while read_len < header.len() {
            let chunk = file
                .read(&mut header[read_len..])
                .map_err(|_| "Attached image header could not be read.")?;
            if chunk == 0 {
                break;
            }
            read_len += chunk;
        }
        if !is_supported_image_magic(&header[..read_len]) {
            return Err("Attached image must be a valid PNG, JPEG, WebP, or GIF file.");
        }
        let canonical_str = canonical
            .to_str()
            .ok_or("Attached image path must be valid UTF-8.")?
            .to_owned();
        canonical_paths.push(canonical_str);
    }
    Ok(canonical_paths)
}

/// Defense-in-depth validation of an execution worktree directory on disk.
///
/// # Errors
/// Returns [`ExecutionSupervisorError::InvalidWorktreePath`] for non-absolute
/// paths, [`ExecutionSupervisorError::ForbiddenSsdBuildWorktree`] when the
/// lexical or canonicalized path resides under `/Volumes/256.SSD/RustBuild`
/// (matched ASCII-case-insensitively across `APFS` variants and symlinks),
/// and [`ExecutionSupervisorError::MissingWorktreeDirectory`] when the path is
/// absent or not a directory.
pub fn validate_worktree_dir(path: &Path) -> Result<(), ExecutionSupervisorError> {
    validate_worktree_dir_with_excluded(path, None)
}

/// Defense-in-depth validation of an execution worktree directory against both
/// canonical build-root exclusions and an optional runtime `excluded_root`.
///
/// # Errors
/// Returns [`ExecutionSupervisorError::InvalidWorktreePath`],
/// [`ExecutionSupervisorError::ForbiddenSsdBuildWorktree`], or
/// [`ExecutionSupervisorError::MissingWorktreeDirectory`].
pub fn validate_worktree_dir_with_excluded(
    path: &Path,
    excluded_root: Option<&Path>,
) -> Result<(), ExecutionSupervisorError> {
    validate_worktree_dir_with_forbidden(path, &FORBIDDEN_SSD_COMPONENTS)?;
    if is_path_under_excluded_root(path, excluded_root) {
        return Err(ExecutionSupervisorError::ForbiddenSsdBuildWorktree(
            path.to_path_buf(),
        ));
    }
    Ok(())
}

pub(in crate::execution_supervisor) fn validate_worktree_dir_with_forbidden(
    path: &Path,
    forbidden_segments: &[&str],
) -> Result<(), ExecutionSupervisorError> {
    if !path.is_absolute() {
        return Err(ExecutionSupervisorError::InvalidWorktreePath(
            path.to_path_buf(),
        ));
    }
    let is_canonical_isolated_ssd_worktree =
        heterarchy_orchestration_operations::is_canonical_ssd_worker_worktree_path(path);
    if !is_canonical_isolated_ssd_worktree
        && path_or_ancestor_reaches_forbidden_root(path, forbidden_segments)
    {
        return Err(ExecutionSupervisorError::ForbiddenSsdBuildWorktree(
            path.to_path_buf(),
        ));
    }
    let Ok(metadata) = fs::metadata(path) else {
        return Err(ExecutionSupervisorError::MissingWorktreeDirectory(
            path.to_path_buf(),
        ));
    };
    if !metadata.is_dir() {
        return Err(ExecutionSupervisorError::MissingWorktreeDirectory(
            path.to_path_buf(),
        ));
    }
    let canonical = fs::canonicalize(path)?;
    if !heterarchy_orchestration_operations::is_canonical_ssd_worker_worktree_path(&canonical)
        && has_forbidden_root_components(&canonical, forbidden_segments)
    {
        return Err(ExecutionSupervisorError::ForbiddenSsdBuildWorktree(
            path.to_path_buf(),
        ));
    }
    Ok(())
}

/// Strictly validate a bearer-token file path without reading any token bytes.
///
/// Rejects empty, NUL-containing, relative, `/Volumes/256.SSD/RustBuild`-scoped,
/// missing, symlinked, non-regular, empty (`0`-byte), and oversized (`> 4096`-byte)
/// files using `std::fs::symlink_metadata` and canonicalization only.
pub(super) fn validate_bearer_file(path: &Path) -> Result<(), ExecutionSupervisorError> {
    validate_bearer_file_with_excluded(path, None)
}

pub(super) fn validate_bearer_file_with_excluded(
    path: &Path,
    excluded_root: Option<&Path>,
) -> Result<(), ExecutionSupervisorError> {
    if path.as_os_str().is_empty()
        || path.as_os_str().as_encoded_bytes().contains(&0)
        || !path.is_absolute()
    {
        return Err(ExecutionSupervisorError::InvalidExecutionContext(
            "bearer_file must be a non-empty NUL-free absolute path",
        ));
    }
    if path_or_ancestor_reaches_forbidden_root(path, &FORBIDDEN_SSD_COMPONENTS) {
        return Err(ExecutionSupervisorError::InvalidExecutionContext(
            "bearer_file cannot reside under /Volumes/256.SSD/RustBuild",
        ));
    }
    if is_path_under_excluded_root(path, excluded_root) {
        return Err(ExecutionSupervisorError::InvalidExecutionContext(
            "bearer_file cannot reside under an excluded build root",
        ));
    }
    let metadata = fs::symlink_metadata(path).map_err(|_| {
        ExecutionSupervisorError::InvalidExecutionContext(
            "bearer_file does not exist or cannot be inspected",
        )
    })?;
    if metadata.file_type().is_symlink() {
        return Err(ExecutionSupervisorError::InvalidExecutionContext(
            "bearer_file cannot be a symlink",
        ));
    }
    if !metadata.is_file() {
        return Err(ExecutionSupervisorError::InvalidExecutionContext(
            "bearer_file must be a regular file",
        ));
    }
    if !(1..=MAX_BEARER_FILE_BYTES).contains(&metadata.len()) {
        return Err(ExecutionSupervisorError::InvalidExecutionContext(
            "bearer_file must contain 1..=4096 bytes",
        ));
    }
    let canonical = fs::canonicalize(path).map_err(|_| {
        ExecutionSupervisorError::InvalidExecutionContext("bearer_file could not be canonicalized")
    })?;
    if is_forbidden_ssd_path(&canonical) {
        return Err(ExecutionSupervisorError::InvalidExecutionContext(
            "bearer_file cannot reside under /Volumes/256.SSD/RustBuild",
        ));
    }
    if is_path_under_excluded_root(&canonical, excluded_root) {
        return Err(ExecutionSupervisorError::InvalidExecutionContext(
            "bearer_file cannot reside under an excluded build root",
        ));
    }
    Ok(())
}

pub(super) fn validate_search_path_entries(
    search_path: &OsStr,
    worktree: &Path,
    canonical_worktree: &Path,
    excluded_root: Option<&Path>,
) -> Result<(), ExecutionSupervisorError> {
    if search_path.is_empty() {
        return Err(ExecutionSupervisorError::InvalidExecutablePath(
            PathBuf::new(),
        ));
    }
    for dir in std::env::split_paths(search_path) {
        if is_path_entry_forbidden(&dir, excluded_root) {
            return Err(ExecutionSupervisorError::ForbiddenSsdBuildExecutable(dir));
        }
    }
    for dir in std::env::split_paths(search_path) {
        if dir.as_os_str().is_empty()
            || !dir.is_absolute()
            || is_inside_worktree(&dir, worktree, canonical_worktree)
        {
            return Err(ExecutionSupervisorError::InvalidExecutablePath(dir));
        }
    }
    Ok(())
}

pub(super) fn is_path_entry_forbidden(dir: &Path, excluded_root: Option<&Path>) -> bool {
    if dir.as_os_str().is_empty() {
        return false;
    }
    if path_or_ancestor_reaches_forbidden_root(dir, &FORBIDDEN_SSD_COMPONENTS)
        || is_path_under_excluded_root(dir, excluded_root)
    {
        return true;
    }
    if let Ok(canonical_dir) = fs::canonicalize(dir)
        && (is_forbidden_ssd_path(&canonical_dir)
            || is_path_under_excluded_root(&canonical_dir, excluded_root))
    {
        return true;
    }
    if let Some(canonical_ancestor) = dir
        .ancestors()
        .find_map(|ancestor| fs::canonicalize(ancestor).ok())
        && (is_forbidden_ssd_path(&canonical_ancestor)
            || is_path_under_excluded_root(&canonical_ancestor, excluded_root))
    {
        return true;
    }
    false
}

pub(super) fn resolve_executable_target(
    program: &Path,
    worktree: &Path,
    canonical_worktree: &Path,
    effective_path: &OsStr,
    require_existing: bool,
    excluded_root: Option<&Path>,
) -> Result<PathBuf, ExecutionSupervisorError> {
    if program.as_os_str().is_empty()
        || program.as_os_str().as_encoded_bytes().ends_with(b"/")
        || program == Path::new(".")
        || program == Path::new("..")
    {
        return Err(ExecutionSupervisorError::InvalidExecutablePath(
            program.to_path_buf(),
        ));
    }
    if is_forbidden_or_lexically_ssd(program) || is_path_under_excluded_root(program, excluded_root)
    {
        return Err(ExecutionSupervisorError::ForbiddenSsdBuildExecutable(
            program.to_path_buf(),
        ));
    }
    if program.is_absolute() {
        return resolve_absolute_executable(
            program,
            worktree,
            canonical_worktree,
            require_existing,
            excluded_root,
        );
    }
    if is_bare_command_name(program) {
        return resolve_bare_executable(
            program,
            worktree,
            canonical_worktree,
            effective_path,
            require_existing,
            excluded_root,
        );
    }
    let resolved = worktree.join(program);
    validate_concrete_executable_target(&resolved, excluded_root)?;
    if canonical_worktree != worktree {
        validate_concrete_executable_target(&canonical_worktree.join(program), excluded_root)?;
    }
    Err(ExecutionSupervisorError::InvalidExecutablePath(
        program.to_path_buf(),
    ))
}

fn resolve_absolute_executable(
    program: &Path,
    worktree: &Path,
    canonical_worktree: &Path,
    require_existing: bool,
    excluded_root: Option<&Path>,
) -> Result<PathBuf, ExecutionSupervisorError> {
    validate_concrete_executable_target(program, excluded_root)?;
    if is_inside_worktree(program, worktree, canonical_worktree) {
        return Err(ExecutionSupervisorError::InvalidExecutablePath(
            program.to_path_buf(),
        ));
    }
    match fs::symlink_metadata(program) {
        Ok(_) => finalize_existing_executable(program, worktree, canonical_worktree, excluded_root),
        Err(err) if require_existing => Err(ExecutionSupervisorError::Io(err)),
        Err(_) => Ok(program.to_path_buf()),
    }
}

fn resolve_bare_executable(
    program: &Path,
    worktree: &Path,
    canonical_worktree: &Path,
    effective_path: &OsStr,
    require_existing: bool,
    excluded_root: Option<&Path>,
) -> Result<PathBuf, ExecutionSupervisorError> {
    let mut first_resolved: Option<PathBuf> = None;
    for dir in std::env::split_paths(effective_path) {
        let candidate = dir.join(program);
        validate_concrete_executable_target(&candidate, excluded_root)?;
        if fs::symlink_metadata(&candidate).is_ok() {
            if is_inside_worktree(&candidate, worktree, canonical_worktree) {
                return Err(ExecutionSupervisorError::InvalidExecutablePath(candidate));
            }
            let canonical = finalize_existing_executable(
                &candidate,
                worktree,
                canonical_worktree,
                excluded_root,
            )?;
            if first_resolved.is_none() {
                first_resolved = Some(canonical);
            }
        }
    }
    if let Some(canonical) = first_resolved {
        return Ok(canonical);
    }
    if require_existing {
        return Err(ExecutionSupervisorError::Io(std::io::Error::new(
            std::io::ErrorKind::NotFound,
            format!("CLI executable {} not found in PATH", program.display()),
        )));
    }
    Ok(program.to_path_buf())
}

fn finalize_existing_executable(
    target: &Path,
    worktree: &Path,
    canonical_worktree: &Path,
    excluded_root: Option<&Path>,
) -> Result<PathBuf, ExecutionSupervisorError> {
    use std::os::unix::fs::PermissionsExt as _;

    let canonical = fs::canonicalize(target)
        .map_err(|_| ExecutionSupervisorError::ForbiddenSsdBuildExecutable(target.to_path_buf()))?;
    if is_forbidden_ssd_path(&canonical) || is_path_under_excluded_root(&canonical, excluded_root) {
        return Err(ExecutionSupervisorError::ForbiddenSsdBuildExecutable(
            canonical,
        ));
    }
    if is_inside_worktree(&canonical, worktree, canonical_worktree)
        || is_untrusted_mutable_executable_path(&canonical)
    {
        return Err(ExecutionSupervisorError::InvalidExecutablePath(canonical));
    }
    let metadata = fs::symlink_metadata(&canonical)?;
    if !metadata.is_file() || (metadata.permissions().mode() & 0o022) != 0 {
        return Err(ExecutionSupervisorError::InvalidExecutablePath(canonical));
    }
    for ancestor in canonical.ancestors().skip(1) {
        let ancestor_meta = fs::symlink_metadata(ancestor)?;
        if !ancestor_meta.is_dir() || (ancestor_meta.permissions().mode() & 0o022) != 0 {
            return Err(ExecutionSupervisorError::InvalidExecutablePath(canonical));
        }
    }
    Ok(canonical)
}

fn is_untrusted_mutable_executable_path(canonical: &Path) -> bool {
    const UNTRUSTED_TEMP_PREFIXES: [&str; 6] = [
        "/tmp",
        "/private/tmp",
        "/var/tmp",
        "/private/var/tmp",
        "/var/folders",
        "/private/var/folders",
    ];
    if UNTRUSTED_TEMP_PREFIXES
        .iter()
        .any(|prefix| canonical.starts_with(Path::new(prefix)))
    {
        return true;
    }
    let temp_dir = std::env::temp_dir();
    if canonical.starts_with(&temp_dir) {
        return true;
    }
    if let Ok(canonical_temp) = fs::canonicalize(&temp_dir)
        && canonical.starts_with(&canonical_temp)
    {
        return true;
    }
    false
}

pub(in crate::execution_supervisor) fn is_inside_worktree(
    path: &Path,
    worktree: &Path,
    canonical_worktree: &Path,
) -> bool {
    if path.starts_with(worktree) || path.starts_with(canonical_worktree) {
        return true;
    }
    if let Some(normalized) = normalize_lexical_absolute(path)
        && (normalized.starts_with(worktree) || normalized.starts_with(canonical_worktree))
    {
        return true;
    }
    if let Ok(canonical) = fs::canonicalize(path)
        && (canonical.starts_with(worktree) || canonical.starts_with(canonical_worktree))
    {
        return true;
    }
    if let Some(canonical_ancestor) = path
        .ancestors()
        .find_map(|ancestor| fs::canonicalize(ancestor).ok())
        && (canonical_ancestor.starts_with(worktree)
            || canonical_ancestor.starts_with(canonical_worktree))
    {
        return true;
    }
    false
}

fn is_bare_command_name(program: &Path) -> bool {
    if program.is_absolute() || program.as_os_str().as_encoded_bytes().contains(&b'/') {
        return false;
    }
    let mut components = program.components();
    matches!(
        (components.next(), components.next()),
        (Some(Component::Normal(_)), None)
    )
}

fn validate_concrete_executable_target(
    target: &Path,
    excluded_root: Option<&Path>,
) -> Result<(), ExecutionSupervisorError> {
    if path_or_ancestor_reaches_forbidden_root(target, &FORBIDDEN_SSD_COMPONENTS)
        || is_path_under_excluded_root(target, excluded_root)
    {
        return Err(ExecutionSupervisorError::ForbiddenSsdBuildExecutable(
            target.to_path_buf(),
        ));
    }
    if fs::symlink_metadata(target).is_ok() {
        let canonical = fs::canonicalize(target).map_err(|_| {
            ExecutionSupervisorError::ForbiddenSsdBuildExecutable(target.to_path_buf())
        })?;
        if is_forbidden_ssd_path(&canonical)
            || is_path_under_excluded_root(&canonical, excluded_root)
        {
            return Err(ExecutionSupervisorError::ForbiddenSsdBuildExecutable(
                canonical,
            ));
        }
    } else if let Some(canonical_ancestor) = target
        .ancestors()
        .find_map(|ancestor| fs::canonicalize(ancestor).ok())
        && (is_forbidden_ssd_path(&canonical_ancestor)
            || is_path_under_excluded_root(&canonical_ancestor, excluded_root))
    {
        return Err(ExecutionSupervisorError::ForbiddenSsdBuildExecutable(
            target.to_path_buf(),
        ));
    }
    Ok(())
}

pub(in crate::execution_supervisor) fn is_allowed_tmpdir(path: &Path) -> bool {
    is_allowed_tmpdir_with_excluded(path, None)
}

pub(in crate::execution_supervisor) fn is_allowed_tmpdir_with_excluded(
    path: &Path,
    excluded_root: Option<&Path>,
) -> bool {
    if !path.is_absolute()
        || is_forbidden_ssd_path(path)
        || is_path_under_excluded_root(path, excluded_root)
        || path
            .components()
            .any(|component| matches!(component, Component::ParentDir))
    {
        return false;
    }
    if let Some(canonical) = path
        .ancestors()
        .find_map(|ancestor| fs::canonicalize(ancestor).ok())
        && (is_forbidden_ssd_path(&canonical)
            || is_path_under_excluded_root(&canonical, excluded_root))
    {
        return false;
    }
    true
}

pub(in crate::execution_supervisor) fn is_allowed_snapshot_persistence_dir(path: &Path) -> bool {
    if path.as_os_str().is_empty()
        || path.as_os_str().as_encoded_bytes().contains(&0)
        || !is_allowed_tmpdir(path)
        || path_or_ancestor_reaches_forbidden_root(path, &FORBIDDEN_SSD_COMPONENTS)
    {
        return false;
    }
    if let Ok(metadata) = fs::symlink_metadata(path)
        && (metadata.file_type().is_symlink() || !metadata.is_dir())
    {
        return false;
    }
    true
}

fn normalize_lexical_absolute(path: &Path) -> Option<PathBuf> {
    let mut normalized = PathBuf::new();
    let mut saw_root = false;
    for component in path.components() {
        match component {
            Component::RootDir => {
                normalized.push(Path::new("/"));
                saw_root = true;
            }
            Component::CurDir => {}
            Component::ParentDir => {
                if !saw_root {
                    return None;
                }
                let _ = normalized.pop();
                if normalized.as_os_str().is_empty() {
                    normalized.push(Path::new("/"));
                }
            }
            Component::Normal(part) => normalized.push(part),
            Component::Prefix(_) => return None,
        }
    }
    saw_root.then_some(normalized)
}

fn path_or_ancestor_reaches_forbidden_root(path: &Path, forbidden_segments: &[&str]) -> bool {
    is_forbidden_or_lexically_rooted(path, forbidden_segments)
        || path
            .ancestors()
            .any(|ancestor| symlink_chain_reaches_forbidden_root(ancestor, forbidden_segments))
}

fn is_forbidden_or_lexically_ssd(path: &Path) -> bool {
    is_forbidden_or_lexically_rooted(path, &FORBIDDEN_SSD_COMPONENTS)
}

fn is_forbidden_or_lexically_rooted(path: &Path, forbidden_segments: &[&str]) -> bool {
    if has_forbidden_root_components(path, forbidden_segments) {
        return true;
    }
    normalize_lexical_absolute(path)
        .is_some_and(|normalized| has_forbidden_root_components(&normalized, forbidden_segments))
}

fn symlink_chain_reaches_forbidden_root(start: &Path, forbidden_segments: &[&str]) -> bool {
    let mut current = start.to_path_buf();
    for _ in 0..MAX_SYMLINK_HOPS {
        if is_forbidden_or_lexically_rooted(&current, forbidden_segments) {
            return true;
        }
        let Ok(metadata) = fs::symlink_metadata(&current) else {
            return false;
        };
        if !metadata.file_type().is_symlink() {
            return false;
        }
        let Ok(link_target) = fs::read_link(&current) else {
            return true;
        };
        if is_forbidden_or_lexically_rooted(&link_target, forbidden_segments) {
            return true;
        }
        current = if link_target.is_absolute() {
            link_target
        } else {
            current
                .parent()
                .unwrap_or_else(|| Path::new("/"))
                .join(link_target)
        };
    }
    true
}

pub(in crate::execution_supervisor) fn is_forbidden_ssd_path(path: &Path) -> bool {
    has_forbidden_root_components(path, &FORBIDDEN_SSD_COMPONENTS)
}

pub(super) fn is_forbidden_mcp_command_path(path: &Path, excluded_root: Option<&Path>) -> bool {
    if is_forbidden_ssd_path(path)
        || path_or_ancestor_reaches_forbidden_root(path, &FORBIDDEN_SSD_COMPONENTS)
        || is_path_under_excluded_root(path, excluded_root)
    {
        return true;
    }
    if let Ok(canonical) = fs::canonicalize(path)
        && (is_forbidden_ssd_path(&canonical)
            || is_path_under_excluded_root(&canonical, excluded_root))
    {
        return true;
    }
    false
}

fn has_forbidden_root_components(path: &Path, forbidden_segments: &[&str]) -> bool {
    if forbidden_segments.is_empty() {
        return false;
    }
    let mut components = path.components();
    if !matches!(components.next(), Some(Component::RootDir)) {
        return false;
    }
    for expected in forbidden_segments {
        let Some(Component::Normal(actual)) = components.next() else {
            return false;
        };
        if !actual.eq_ignore_ascii_case(expected) {
            return false;
        }
    }
    true
}
