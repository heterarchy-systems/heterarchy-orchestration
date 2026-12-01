//! Unix private-file adapter for the local MCP bearer-token hash pepper.

use std::ffi::OsString;
use std::fs::File;
use std::io::{Read, Write};
use std::os::unix::fs::MetadataExt;
use std::path::Path;

use rustix::fs::{
    AtFlags, Mode, OFlags, RenameFlags, fchmod, mkdirat, openat, renameat_with, unlinkat,
};
use rustix::io::Errno;
use rustix::process::geteuid;

use super::pepper_store::{McpTokenPepper, McpTokenPepperError};
use super::token_paths::split_pepper_components;

const PRIVATE_DIRECTORY_MODE: u32 = 0o700;
const PRIVATE_FILE_MODE_RW: u32 = 0o600;
const PRIVATE_FILE_MODE_RO: u32 = 0o400;
const PRIVATE_DIRECTORY_RUSTIX_MODE: Mode = Mode::RWXU;
const PRIVATE_FILE_RW_RUSTIX_MODE: Mode = Mode::RUSR.union(Mode::WUSR);
const MAX_TEMPORARY_CREATE_ATTEMPTS: usize = 8;

/// Store one fixed-width hash pepper at a canonical, owner-private Unix file path.
pub(super) struct FileMcpTokenPepperStore {
    directory: File,
    file_name: OsString,
}

impl FileMcpTokenPepperStore {
    /// Open or explicitly create the private parent directory for `pepper_file` without following links.
    ///
    /// # Errors
    /// Rejects relative or non-canonical paths, symlink traversal, unsafe ownership or
    /// permissions, and filesystem failures.
    pub(super) fn prepare_file(
        pepper_file: &Path,
        initialize: bool,
    ) -> Result<Self, McpTokenPepperError> {
        let (parent_components, file_name) = split_pepper_file_path(pepper_file)?;
        let directory = open_private_directory(&parent_components, initialize)?;
        let result = Self {
            directory,
            file_name,
        };
        Ok(result)
    }

    /// Read the fixed-width pepper without following a final symlink.
    ///
    /// # Errors
    /// Rejects missing, linked, shared, wrongly owned, or malformed secret files.
    pub(super) fn load(&self) -> Result<Option<McpTokenPepper>, McpTokenPepperError> {
        let descriptor = match openat(
            &self.directory,
            self.file_name.as_os_str(),
            OFlags::RDONLY | OFlags::NONBLOCK | OFlags::CLOEXEC | OFlags::NOFOLLOW,
            Mode::empty(),
        ) {
            Ok(descriptor) => descriptor,
            Err(error) if error == Errno::NOENT => return Ok(None),
            Err(error) if error == Errno::LOOP => {
                return Err(McpTokenPepperError::FileSecurity);
            }
            Err(error) => return Err(file_io(error)),
        };
        let mut file = File::from(descriptor);
        let metadata = file.metadata().map_err(file_io)?;
        validate_secret_file(&metadata, false)?;
        if metadata.len() != 32 {
            return Err(McpTokenPepperError::CorruptLength {
                actual: usize::try_from(metadata.len()).unwrap_or(usize::MAX),
                expected: 32,
            });
        }
        let mut bytes = [0_u8; 32];
        file.read_exact(&mut bytes).map_err(file_io)?;
        let mut trailing = [0_u8; 1];
        if file.read(&mut trailing).map_err(file_io)? != 0 {
            return Err(McpTokenPepperError::CorruptLength {
                actual: 33,
                expected: 32,
            });
        }
        // A concurrent initializer may have just published this file. Make the
        // observed directory entry durable before its caller can create SQLite.
        self.directory.sync_all().map_err(file_io)?;
        let result = Some(McpTokenPepper::new(bytes));
        Ok(result)
    }

    /// Atomically publish a caller-generated pepper without replacing an existing key.
    ///
    /// # Errors
    /// Returns `AlreadyExists` for a concurrent or prior creator and fails when durable
    /// publication or exact readback cannot be confirmed.
    pub(super) fn store_if_absent(
        &self,
        pepper: &McpTokenPepper,
    ) -> Result<(), McpTokenPepperError> {
        if self.load()?.is_some() {
            return Err(McpTokenPepperError::AlreadyExists);
        }

        let (temporary_name, mut temporary_file) = self.create_temporary_file()?;
        let write_result = (|| {
            temporary_file
                .write_all(pepper.as_bytes())
                .map_err(file_io)?;
            temporary_file.sync_all().map_err(file_io)
        })();
        drop(temporary_file);
        if let Err(error) = write_result {
            self.remove_temporary_file(&temporary_name);
            return Err(error);
        }

        match renameat_with(
            &self.directory,
            temporary_name.as_str(),
            &self.directory,
            self.file_name.as_os_str(),
            RenameFlags::NOREPLACE,
        ) {
            Ok(()) => {}
            Err(error) if error == Errno::EXIST => {
                self.remove_temporary_file(&temporary_name);
                return Err(McpTokenPepperError::AlreadyExists);
            }
            Err(error) => {
                self.remove_temporary_file(&temporary_name);
                return Err(file_io(error));
            }
        }
        self.directory.sync_all().map_err(file_io)?;

        match self.load()? {
            Some(stored) if stored == *pepper => Ok(()),
            Some(_) => Err(McpTokenPepperError::ConcurrentReplacement),
            None => Err(McpTokenPepperError::WriteUnconfirmed),
        }
    }

    fn create_temporary_file(&self) -> Result<(String, File), McpTokenPepperError> {
        for _attempt in 0..MAX_TEMPORARY_CREATE_ATTEMPTS {
            let mut random = [0_u8; 16];
            getrandom::fill(&mut random).map_err(McpTokenPepperError::Randomness)?;
            let temporary_name =
                format!(".mcp-token-pepper.{:032x}.tmp", u128::from_be_bytes(random));
            let descriptor = match openat(
                &self.directory,
                temporary_name.as_str(),
                OFlags::WRONLY | OFlags::CREATE | OFlags::EXCL | OFlags::CLOEXEC | OFlags::NOFOLLOW,
                PRIVATE_FILE_RW_RUSTIX_MODE,
            ) {
                Ok(descriptor) => descriptor,
                Err(error) if error == Errno::EXIST => continue,
                Err(error) => return Err(file_io(error)),
            };
            let file = File::from(descriptor);
            if let Err(error) = fchmod(&file, PRIVATE_FILE_RW_RUSTIX_MODE) {
                drop(file);
                self.remove_temporary_file(&temporary_name);
                return Err(file_io(error));
            }
            let metadata = match file.metadata() {
                Ok(metadata) => metadata,
                Err(error) => {
                    drop(file);
                    self.remove_temporary_file(&temporary_name);
                    return Err(file_io(error));
                }
            };
            if let Err(error) = validate_secret_file(&metadata, true) {
                drop(file);
                self.remove_temporary_file(&temporary_name);
                return Err(error);
            }
            let result = (temporary_name, file);
            return Ok(result);
        }
        Err(McpTokenPepperError::FileSecurity)
    }

    fn remove_temporary_file(&self, name: &str) {
        let _result = unlinkat(&self.directory, name, AtFlags::empty());
    }
}

pub(super) fn split_pepper_file_path(
    path: &Path,
) -> Result<(Vec<OsString>, OsString), McpTokenPepperError> {
    split_pepper_components(path).map_err(|_| McpTokenPepperError::PathSecurity)
}

fn open_private_directory(
    components: &[OsString],
    initialize: bool,
) -> Result<File, McpTokenPepperError> {
    let Some(last_index) = components.len().checked_sub(1) else {
        return Err(McpTokenPepperError::PathSecurity);
    };

    let mut current = File::open("/").map_err(file_io)?;
    let mut previous_dev = current.metadata().map_err(file_io)?.dev();
    for (index, component) in components.iter().enumerate() {
        let is_target_directory = index == last_index;
        let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::CLOEXEC | OFlags::NOFOLLOW;
        let next = match openat(&current, component, flags, Mode::empty()) {
            Ok(descriptor) => File::from(descriptor),
            Err(error) if error == Errno::NOENT && initialize => {
                let created = match mkdirat(&current, component, PRIVATE_DIRECTORY_RUSTIX_MODE) {
                    Ok(()) => true,
                    Err(error) if error == Errno::EXIST => false,
                    Err(error) => return Err(file_io(error)),
                };
                let descriptor =
                    openat(&current, component, flags, Mode::empty()).map_err(file_io)?;
                let directory = File::from(descriptor);
                if created {
                    let metadata = directory.metadata().map_err(file_io)?;
                    if !metadata.is_dir() || metadata.uid() != geteuid().as_raw() {
                        return Err(McpTokenPepperError::PathSecurity);
                    }
                    fchmod(&directory, PRIVATE_DIRECTORY_RUSTIX_MODE).map_err(file_io)?;
                    directory.sync_all().map_err(file_io)?;
                    current.sync_all().map_err(file_io)?;
                }
                directory
            }
            Err(error) if error == Errno::LOOP => {
                return Err(McpTokenPepperError::PathSecurity);
            }
            Err(error) => return Err(file_io(error)),
        };
        let next_dev = validate_directory(&next, is_target_directory, previous_dev)?;
        previous_dev = next_dev;
        current = next;
    }
    let result = current;
    Ok(result)
}

fn validate_directory(
    directory: &File,
    target_directory: bool,
    previous_dev: u64,
) -> Result<u64, McpTokenPepperError> {
    let metadata = directory.metadata().map_err(file_io)?;
    if !metadata.is_dir() {
        return Err(McpTokenPepperError::PathSecurity);
    }
    let owner = metadata.uid();
    let mode = metadata.mode() & 0o7777;
    let effective_uid = geteuid().as_raw();
    let is_mount_root = metadata.dev() != previous_dev;
    if target_directory {
        if owner != effective_uid || mode != PRIVATE_DIRECTORY_MODE {
            return Err(McpTokenPepperError::PathSecurity);
        }
        return Ok(metadata.dev());
    }
    let bad_owner = owner != effective_uid && owner != 0;
    let non_sticky_root_or_user = owner != 0 || mode & 0o1000 == 0;
    let bad_world_write = mode & 0o002 != 0 && non_sticky_root_or_user;
    let bad_group_write =
        mode & 0o020 != 0 && non_sticky_root_or_user && !(is_mount_root && owner == effective_uid);
    if bad_owner || bad_world_write || bad_group_write {
        return Err(McpTokenPepperError::PathSecurity);
    }
    Ok(metadata.dev())
}

fn validate_secret_file(
    metadata: &std::fs::Metadata,
    require_writable: bool,
) -> Result<(), McpTokenPepperError> {
    let mode = metadata.mode() & 0o7777;
    let mode_allowed = if require_writable {
        mode == PRIVATE_FILE_MODE_RW
    } else {
        matches!(mode, PRIVATE_FILE_MODE_RW | PRIVATE_FILE_MODE_RO)
    };
    if !metadata.is_file()
        || metadata.uid() != geteuid().as_raw()
        || !mode_allowed
        || metadata.nlink() != 1
    {
        return Err(McpTokenPepperError::FileSecurity);
    }
    Ok(())
}

fn file_io(error: impl Into<std::io::Error>) -> McpTokenPepperError {
    McpTokenPepperError::Io(error.into())
}

#[cfg(test)]
mod tests {
    use std::fs;
    use std::os::unix::fs::{MetadataExt, PermissionsExt, symlink};
    use std::path::PathBuf;
    use std::process::{Command, Stdio};
    use std::thread;
    use std::time::{Duration, Instant};

    use uuid::Uuid;

    use super::*;
    use crate::pepper_store::DEFAULT_PEPPER_FILE_NAME;

    fn temporary_root() -> Result<PathBuf, Box<dyn std::error::Error>> {
        let base = std::env::temp_dir().canonicalize()?;
        let path = base.join(format!("orch-token-pepper-{}", Uuid::now_v7()));
        fs::create_dir(&path)?;
        Ok(path)
    }

    #[test]
    fn private_pepper_is_fixed_width_persistent_and_accepts_0600_or_0400()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = temporary_root()?;
        let auth_dir = root.join("support").join("auth");
        let secret_path = auth_dir.join("custom-pepper-v1");
        let store = FileMcpTokenPepperStore::prepare_file(&secret_path, true)?;
        let expected = McpTokenPepper::new([0x2a; 32]);

        assert_eq!(store.load()?, None);
        store.store_if_absent(&expected)?;
        assert_eq!(store.load()?, Some(expected.clone()));
        assert_eq!(fs::metadata(&auth_dir)?.mode() & 0o7777, 0o700);
        let metadata = fs::metadata(&secret_path)?;
        assert_eq!(metadata.mode() & 0o7777, 0o600);
        assert_eq!(metadata.uid(), geteuid().as_raw());
        assert_eq!(metadata.nlink(), 1);
        assert_eq!(metadata.len(), 32);

        fs::set_permissions(&secret_path, fs::Permissions::from_mode(0o400))?;
        let reopened = FileMcpTokenPepperStore::prepare_file(&secret_path, false)?;
        assert_eq!(reopened.load()?, Some(expected));
        assert!(matches!(
            reopened.store_if_absent(&McpTokenPepper::new([0x4b; 32])),
            Err(McpTokenPepperError::AlreadyExists)
        ));

        fs::set_permissions(&secret_path, fs::Permissions::from_mode(0o600))?;
        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn creation_competition_never_replaces_the_published_pepper()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = temporary_root()?;
        let secret_path = root.join("Heterarchy Forge").join(DEFAULT_PEPPER_FILE_NAME);
        let first = FileMcpTokenPepperStore::prepare_file(&secret_path, true)?;
        let second = FileMcpTokenPepperStore::prepare_file(&secret_path, false)?;
        let first_pepper = McpTokenPepper::new([0x11; 32]);
        let second_pepper = McpTokenPepper::new([0x22; 32]);

        let first_thread = thread::spawn(move || first.store_if_absent(&first_pepper));
        let second_thread = thread::spawn(move || second.store_if_absent(&second_pepper));
        let outcomes = [
            first_thread.join().map_err(|_| "first creator panicked")?,
            second_thread
                .join()
                .map_err(|_| "second creator panicked")?,
        ];
        assert_eq!(outcomes.iter().filter(|result| result.is_ok()).count(), 1);
        assert_eq!(
            outcomes
                .iter()
                .filter(|result| matches!(result, Err(McpTokenPepperError::AlreadyExists)))
                .count(),
            1
        );
        let reader = FileMcpTokenPepperStore::prepare_file(&secret_path, false)?;
        assert!(reader.load()?.is_some());

        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn directory_alias_and_insecure_existing_directory_fail_closed()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = temporary_root()?;
        let target = root.join("private");
        fs::create_dir(&target)?;
        fs::set_permissions(&target, fs::Permissions::from_mode(0o755))?;
        assert!(matches!(
            FileMcpTokenPepperStore::prepare_file(&target.join(DEFAULT_PEPPER_FILE_NAME), false),
            Err(McpTokenPepperError::PathSecurity)
        ));

        let link = root.join("linked");
        symlink(&target, &link)?;
        let linked_secret = link
            .join("nested")
            .join("Heterarchy Forge")
            .join(DEFAULT_PEPPER_FILE_NAME);
        assert!(matches!(
            FileMcpTokenPepperStore::prepare_file(&linked_secret, true),
            Err(McpTokenPepperError::PathSecurity | McpTokenPepperError::Io(_))
        ));

        let shared_ancestor = root.join("shared-ancestor");
        let private_leaf = shared_ancestor.join("leaf");
        fs::create_dir(&shared_ancestor)?;
        fs::set_permissions(&shared_ancestor, fs::Permissions::from_mode(0o775))?;
        fs::create_dir(&private_leaf)?;
        fs::set_permissions(&private_leaf, fs::Permissions::from_mode(0o700))?;
        assert!(matches!(
            FileMcpTokenPepperStore::prepare_file(
                &private_leaf.join(DEFAULT_PEPPER_FILE_NAME),
                false
            ),
            Err(McpTokenPepperError::PathSecurity)
        ));

        for bad in [
            Path::new(""),
            Path::new("relative/pepper"),
            Path::new("/tmp/trailing-slash/"),
            Path::new("/tmp/../pepper"),
            Path::new("/pepper-in-root"),
        ] {
            assert!(
                matches!(
                    FileMcpTokenPepperStore::prepare_file(bad, false),
                    Err(McpTokenPepperError::PathSecurity)
                ),
                "unexpectedly accepted path {bad:?}"
            );
        }

        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn linked_hardlinked_and_shared_pepper_files_are_rejected()
    -> Result<(), Box<dyn std::error::Error>> {
        let root = temporary_root()?;
        let secret_path = root.join("Heterarchy Forge").join(DEFAULT_PEPPER_FILE_NAME);
        let store = FileMcpTokenPepperStore::prepare_file(&secret_path, true)?;
        fs::write(&secret_path, [0x31; 32])?;
        fs::set_permissions(&secret_path, fs::Permissions::from_mode(0o600))?;
        let hard_link = root.join("hardlink");
        fs::hard_link(&secret_path, &hard_link)?;
        assert!(matches!(
            store.load(),
            Err(McpTokenPepperError::FileSecurity)
        ));
        fs::remove_file(&secret_path)?;
        fs::remove_file(&hard_link)?;

        for bad_mode in [0o640, 0o440, 0o700, 0o644] {
            fs::write(&secret_path, [0x32; 32])?;
            fs::set_permissions(&secret_path, fs::Permissions::from_mode(bad_mode))?;
            assert!(
                matches!(store.load(), Err(McpTokenPepperError::FileSecurity)),
                "unexpectedly accepted mode {bad_mode:#o}"
            );
            fs::remove_file(&secret_path)?;
        }

        let linked_target = root.join("linked-target");
        fs::write(&linked_target, [0x33; 32])?;
        fs::set_permissions(&linked_target, fs::Permissions::from_mode(0o600))?;
        symlink(&linked_target, &secret_path)?;
        assert!(matches!(
            store.load(),
            Err(McpTokenPepperError::FileSecurity | McpTokenPepperError::Io(_))
        ));

        fs::remove_dir_all(root)?;
        Ok(())
    }

    #[test]
    fn fifo_pepper_path_is_rejected_without_blocking() -> Result<(), Box<dyn std::error::Error>> {
        const CHILD_FILE_ENV: &str = "HETERARCHY_ORCHESTRATION_FIFO_PEPPER_TEST_FILE";
        if let Some(secret_file) = std::env::var_os(CHILD_FILE_ENV) {
            let store = FileMcpTokenPepperStore::prepare_file(Path::new(&secret_file), false)?;
            assert!(matches!(
                store.load(),
                Err(McpTokenPepperError::FileSecurity)
            ));
            return Ok(());
        }

        let root = temporary_root()?;
        let secret_path = root.join("Heterarchy Forge").join(DEFAULT_PEPPER_FILE_NAME);
        let store = FileMcpTokenPepperStore::prepare_file(&secret_path, true)?;
        let fifo_status = Command::new("/usr/bin/mkfifo")
            .args(["-m", "0600"])
            .arg(&secret_path)
            .status()?;
        assert!(fifo_status.success(), "mkfifo failed: {fifo_status}");
        let test_binary = std::env::current_exe()?;
        let mut child = Command::new(test_binary)
            .args([
                "--exact",
                "file_pepper_store::tests::fifo_pepper_path_is_rejected_without_blocking",
            ])
            .env(CHILD_FILE_ENV, secret_path.as_os_str())
            .stdout(Stdio::null())
            .stderr(Stdio::piped())
            .spawn()?;
        let deadline = Instant::now() + Duration::from_secs(5);
        let status = loop {
            if let Some(status) = child.try_wait()? {
                break Ok(status);
            }
            if Instant::now() >= deadline {
                child.kill()?;
                break Err(child.wait_with_output()?);
            }
            thread::sleep(Duration::from_millis(10));
        };
        drop(store);
        fs::remove_dir_all(root)?;
        match status {
            Ok(status) => assert!(status.success(), "FIFO reader child failed: {status}"),
            Err(output) => {
                return Err(format!(
                    "FIFO open exceeded the deadline and child was terminated: {}",
                    String::from_utf8_lossy(&output.stderr)
                )
                .into());
            }
        }
        Ok(())
    }
}
