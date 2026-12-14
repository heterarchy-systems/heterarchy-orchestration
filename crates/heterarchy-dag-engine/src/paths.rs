//! Workspace-confined relative write-path normalization, reserved root component
//! rejection (`target`, `.git`, `.heterarchy-forge*`), and path-component overlap detection.

mod write_scope;

use std::fmt;

use serde::{Deserialize, Serialize};
use thiserror::Error;

pub use write_scope::{
    CandidateChangeKind, CandidatePathChange, PreMergeWriteScopeAuditor, WriteScopeAuditError,
    WriteScopeAuditReport, WriteScopeViolation, WriteScopeViolationKind,
};

/// Error returned when a declared workspace write path is malformed, escapes
/// workspace confinement, or targets a reserved root directory.
#[derive(Debug, Clone, PartialEq, Eq, Error)]
pub enum WritePathError {
    #[error("write path must be a non-empty confined workspace-relative path: '{path}'")]
    InvalidRelativePath { path: String },
    #[error("write path targets reserved workspace root component '{component}': '{path}'")]
    ReservedRootComponent { path: String, component: String },
}

/// Returns `true` if `component` is a reserved workspace root directory/entry
/// (`target`, `.git`, or `.heterarchy-forge*`).
#[must_use]
pub fn is_reserved_root_write_component(component: &str) -> bool {
    component == "target" || component == ".git" || component.starts_with(".heterarchy-forge")
}

/// Validated, workspace-confined, forward-slash-normalized relative path that
/// never targets a reserved root component (`target`, `.git`, `.heterarchy-forge*`).
#[derive(Debug, Clone, PartialEq, Eq, PartialOrd, Ord, Hash, Serialize, Deserialize)]
#[serde(try_from = "String", into = "String")]
pub struct NormalizedRelativePath(String);

impl NormalizedRelativePath {
    /// Parse and validate a workspace-relative write path.
    ///
    /// Rejects empty strings, NUL bytes, backslashes, leading `/`, Windows drive prefixes,
    /// `.` or `..` segments, empty interior segments (`a//b`), and reserved root components
    /// (`target`, `.git`, `.heterarchy-forge*`). A single trailing `/` on a directory path
    /// is stripped during normalization.
    ///
    /// # Errors
    /// Returns [`WritePathError`] when the path violates confinement or reserved-root rules.
    pub fn try_new(raw: impl Into<String>) -> Result<Self, WritePathError> {
        let original = raw.into();
        let invalid = || WritePathError::InvalidRelativePath {
            path: original.clone(),
        };

        if original.is_empty()
            || original.trim().is_empty()
            || original != original.trim()
            || original.contains('\0')
            || original.contains('\\')
            || original.starts_with('/')
        {
            return Err(invalid());
        }

        let trimmed = original.strip_suffix('/').unwrap_or(&original);
        if trimmed.is_empty() || trimmed.ends_with('/') {
            return Err(invalid());
        }

        let mut segments = Vec::new();
        for segment in trimmed.split('/') {
            if segment.is_empty() || segment == "." || segment == ".." {
                return Err(invalid());
            }
            segments.push(segment);
        }

        let Some(&first) = segments.first() else {
            return Err(invalid());
        };
        if first.contains(':') {
            return Err(invalid());
        }
        if is_reserved_root_write_component(first) {
            let component = first.to_owned();
            return Err(WritePathError::ReservedRootComponent {
                path: original,
                component,
            });
        }

        Ok(Self(segments.join("/")))
    }

    #[must_use]
    pub fn as_str(&self) -> &str {
        &self.0
    }

    #[must_use]
    pub fn first_component(&self) -> &str {
        self.0.split('/').next().unwrap_or(&self.0)
    }

    /// Returns `true` if `self` and `other` denote the same path or if one is a
    /// path-component prefix (ancestor directory) of the other.
    ///
    /// For example, `"src/foo"` overlaps `"src/foo/bar.rs"` and `"src/foo"`,
    /// but does **not** overlap `"src/foobar"`.
    #[must_use]
    pub fn overlaps(&self, other: &Self) -> bool {
        paths_overlap(&self.0, &other.0)
    }

    /// Returns `true` iff `candidate` is identical to `self` or strictly nested beneath
    /// `self` at a `/` component boundary (asymmetric write-scope containment).
    ///
    /// For example, `"src/foo"` contains `"src/foo/bar.rs"`, whereas `"src/foo/bar.rs"`
    /// does **not** contain `"src/foo"` or `"src/foo/baz.rs"`.
    #[must_use]
    pub fn contains(&self, candidate: &Self) -> bool {
        self.0 == candidate.0
            || candidate
                .0
                .strip_prefix(self.0.as_str())
                .is_some_and(|rest| rest.starts_with('/'))
    }
}

impl fmt::Display for NormalizedRelativePath {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter.write_str(&self.0)
    }
}

impl TryFrom<String> for NormalizedRelativePath {
    type Error = WritePathError;

    fn try_from(value: String) -> Result<Self, Self::Error> {
        Self::try_new(value)
    }
}

impl From<NormalizedRelativePath> for String {
    fn from(value: NormalizedRelativePath) -> Self {
        value.0
    }
}

/// Returns `true` if two already-normalized relative paths match or nest at a `/` boundary.
#[must_use]
pub fn paths_overlap(left: &str, right: &str) -> bool {
    if left == right {
        return true;
    }
    let left_prefix_of_right = right
        .strip_prefix(left)
        .is_some_and(|rest| rest.starts_with('/'));
    let right_prefix_of_left = left
        .strip_prefix(right)
        .is_some_and(|rest| rest.starts_with('/'));
    left_prefix_of_right || right_prefix_of_left
}

/// Find the first overlapping `(left_path, right_path)` pair across two sorted write-sets.
#[must_use]
pub fn find_write_set_overlap<'a>(
    left: &'a [NormalizedRelativePath],
    right: &'a [NormalizedRelativePath],
) -> Option<(&'a NormalizedRelativePath, &'a NormalizedRelativePath)> {
    for left_path in left {
        for right_path in right {
            if left_path.overlaps(right_path) {
                return Some((left_path, right_path));
            }
        }
    }
    None
}
