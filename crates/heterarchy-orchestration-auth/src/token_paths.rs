//! Token authority paths owned by Orchestration, retaining installed identities.

use std::ffi::{OsStr, OsString};
use std::io;
use std::path::{Component, Path, PathBuf};
use thiserror::Error;

use crate::pepper_store::DEFAULT_PEPPER_FILE_NAME;

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct TokenAuthorityPaths {
    application_support: PathBuf,
    pepper_file: Option<PathBuf>,
}

#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub enum TokenPathError {
    #[error("token authority home directory is unavailable or invalid")]
    InvalidHome,
    #[error("configured MCP token pepper file path is invalid")]
    InvalidPepperFile,
    #[error("token authority paths are unsupported on this platform")]
    UnsupportedPlatform,
}

impl TokenAuthorityPaths {
    /// Environment variable selecting an explicit private file for the token hash pepper.
    pub const PEPPER_FILE_ENV: &str = "HETERARCHY_ORCHESTRATION_PEPPER_FILE";
    const DATA_DIR_ENV: &str = "HETERARCHY_ORCHESTRATION_DATA_DIR";

    /// Discover the historical per-user credential directory and any configured
    /// file-backed pepper path without creating missing state.
    ///
    /// # Errors
    /// Rejects missing, relative or unavailable home directories, invalid
    /// explicit pepper paths, and unsupported hosts.
    pub fn discover() -> Result<Self, TokenPathError> {
        let home = std::env::var_os("HOME")
            .map(PathBuf::from)
            .ok_or(TokenPathError::InvalidHome)?;
        let pepper_env = std::env::var_os(Self::PEPPER_FILE_ENV);
        let data_dir_env = std::env::var_os(Self::DATA_DIR_ENV);
        Self::from_home_and_env(&home, pepper_env.as_deref(), data_dir_env.as_deref())
    }

    fn from_home_and_env(
        home: &Path,
        pepper_env: Option<&OsStr>,
        data_dir_env: Option<&OsStr>,
    ) -> Result<Self, TokenPathError> {
        let mut paths = Self::from_home(home)?;
        if let Some(raw_pepper) = pepper_env {
            let candidate = PathBuf::from(raw_pepper);
            Self::validate_pepper_file_path(&candidate)?;
            paths.pepper_file = Some(candidate);
        } else if let Some(raw_data_dir) = data_dir_env
            && !raw_data_dir.is_empty()
        {
            let data_dir = Path::new(raw_data_dir);
            if data_dir.is_absolute() {
                let candidate = data_dir.join(DEFAULT_PEPPER_FILE_NAME);
                match std::fs::symlink_metadata(&candidate) {
                    Ok(_) => {
                        Self::validate_pepper_file_path(&candidate)?;
                        paths.pepper_file = Some(candidate);
                    }
                    Err(error) if error.kind() == io::ErrorKind::NotFound => {}
                    Err(_) => return Err(TokenPathError::InvalidPepperFile),
                }
            }
        }
        Ok(paths)
    }

    fn from_home(home: &Path) -> Result<Self, TokenPathError> {
        if !home.is_absolute()
            || !home.is_dir()
            || home
                .canonicalize()
                .map_err(|_| TokenPathError::InvalidHome)?
                != home
        {
            return Err(TokenPathError::InvalidHome);
        }
        #[cfg(target_os = "macos")]
        let base = home.join("Library").join("Application Support");
        #[cfg(all(unix, not(target_os = "macos")))]
        let base = match std::env::var_os("XDG_DATA_HOME").map(PathBuf::from) {
            Some(path) if path.is_absolute() => path,
            _ => home.join(".local").join("share"),
        };
        #[cfg(not(unix))]
        return Err(TokenPathError::UnsupportedPlatform);
        #[cfg(unix)]
        Ok(Self {
            application_support: base.join("Heterarchy Forge"),
            pepper_file: None,
        })
    }

    /// Validate that `path` is a non-empty canonical-form absolute file path
    /// (without `.` / `..`, trailing slash, or root-level placement).
    ///
    /// # Errors
    /// Returns [`TokenPathError::InvalidPepperFile`] when the path syntax is unsafe.
    pub fn validate_pepper_file_path(path: &Path) -> Result<(), TokenPathError> {
        split_pepper_components(path).map(|_| ())
    }

    /// Override the configured private pepper file path.
    ///
    /// # Errors
    /// Rejects empty, relative, root-level, trailing-slash, or traversal paths.
    pub fn with_pepper_file(mut self, pepper_file: PathBuf) -> Result<Self, TokenPathError> {
        Self::validate_pepper_file_path(&pepper_file)?;
        self.pepper_file = Some(pepper_file);
        Ok(self)
    }

    /// Preserved directory containing the existing token catalog.
    #[must_use]
    pub fn application_support(&self) -> &Path {
        &self.application_support
    }

    /// Explicit private pepper file configured via environment, data directory,
    /// or caller override.
    #[must_use]
    pub fn pepper_file(&self) -> Option<&Path> {
        self.pepper_file.as_deref()
    }

    #[cfg(all(test, unix))]
    pub(crate) fn for_application_support(application_support: PathBuf) -> Self {
        Self {
            application_support,
            pepper_file: None,
        }
    }
}

pub(crate) fn split_pepper_components(
    path: &Path,
) -> Result<(Vec<OsString>, OsString), TokenPathError> {
    let raw_bytes = path.as_os_str().as_encoded_bytes();
    if raw_bytes.is_empty() || raw_bytes.ends_with(b"/") || !path.is_absolute() {
        return Err(TokenPathError::InvalidPepperFile);
    }
    let mut components = path
        .components()
        .filter_map(|component| match component {
            Component::RootDir => None,
            Component::Normal(value) => Some(Ok(value.to_owned())),
            Component::CurDir | Component::ParentDir | Component::Prefix(_) => {
                Some(Err(TokenPathError::InvalidPepperFile))
            }
        })
        .collect::<Result<Vec<_>, _>>()?;
    let Some(file_name) = components.pop() else {
        return Err(TokenPathError::InvalidPepperFile);
    };
    if components.is_empty() || file_name == OsStr::new(".") || file_name == OsStr::new("..") {
        return Err(TokenPathError::InvalidPepperFile);
    }
    Ok((components, file_name))
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;

    #[test]
    fn discovery_preserves_installed_identity_without_creating_catalog_state()
    -> Result<(), Box<dyn std::error::Error>> {
        let home = std::env::temp_dir().join(format!("token-home-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&home)?;
        let canonical_home = home.canonicalize()?;
        let paths = TokenAuthorityPaths::from_home(&canonical_home)?;
        #[cfg(target_os = "macos")]
        let expected_suffix = "Library/Application Support/Heterarchy Forge";
        #[cfg(not(target_os = "macos"))]
        let expected_suffix = "Heterarchy Forge";
        assert!(paths.application_support().ends_with(expected_suffix));
        assert!(paths.pepper_file().is_none());
        assert!(!paths.application_support().exists());
        assert!(TokenAuthorityPaths::from_home(Path::new("relative-home")).is_err());
        let alias = home.with_extension("alias");
        std::os::unix::fs::symlink(&canonical_home, &alias)?;
        assert!(TokenAuthorityPaths::from_home(&alias).is_err());
        std::fs::remove_file(alias)?;
        std::fs::remove_dir_all(home)?;
        Ok(())
    }

    #[test]
    fn pepper_file_env_data_dir_and_override_enforce_canonical_paths()
    -> Result<(), Box<dyn std::error::Error>> {
        let root =
            std::env::temp_dir().join(format!("token-pepper-paths-{}", uuid::Uuid::now_v7()));
        std::fs::create_dir_all(&root)?;
        let canonical_root = root.canonicalize()?;
        let home = canonical_root.join("home");
        let data_dir = canonical_root.join("data");
        std::fs::create_dir(&home)?;
        std::fs::create_dir(&data_dir)?;

        let explicit = canonical_root.join("auth").join("mcp-token-pepper-v1");
        let with_explicit = TokenAuthorityPaths::from_home_and_env(
            &home,
            Some(explicit.as_os_str()),
            Some(data_dir.as_os_str()),
        )?;
        assert_eq!(with_explicit.pepper_file(), Some(explicit.as_path()));

        for bad in [
            "",
            "relative/pepper",
            "/tmp/dir/",
            "/tmp/../pepper",
            "/pepper",
        ] {
            assert!(
                matches!(
                    TokenAuthorityPaths::from_home_and_env(&home, Some(OsStr::new(bad)), None),
                    Err(TokenPathError::InvalidPepperFile)
                ),
                "unexpectedly accepted invalid pepper path {bad:?}"
            );
        }

        let absent_data_pepper =
            TokenAuthorityPaths::from_home_and_env(&home, None, Some(data_dir.as_os_str()))?;
        assert!(absent_data_pepper.pepper_file().is_none());

        let data_pepper = data_dir.join(DEFAULT_PEPPER_FILE_NAME);
        std::fs::write(&data_pepper, [0x42; 32])?;
        let discovered_data_pepper =
            TokenAuthorityPaths::from_home_and_env(&home, None, Some(data_dir.as_os_str()))?;
        assert_eq!(
            discovered_data_pepper.pepper_file(),
            Some(data_pepper.as_path())
        );

        let overridden = discovered_data_pepper.with_pepper_file(explicit.clone())?;
        assert_eq!(overridden.pepper_file(), Some(explicit.as_path()));
        assert!(matches!(
            overridden.with_pepper_file(PathBuf::from("relative")),
            Err(TokenPathError::InvalidPepperFile)
        ));

        std::fs::remove_dir_all(root)?;
        Ok(())
    }
}
