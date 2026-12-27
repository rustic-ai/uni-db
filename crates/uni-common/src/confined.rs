//! Opening files whose path was checked against an allow-list.
//!
//! A check of a path says nothing about the file a later `open` of the same
//! path reaches: a link may stand there, or be put there in between. The
//! functions here split the work so that the check holds:
//!
//! 1. [`resolve`] follows every link and returns the real path, refusing a
//!    link whose target does not exist.
//! 2. The caller checks that path.
//! 3. [`read`] and [`write()`] open it without following any link, so whatever
//!    replaced a component since step 1 is refused, not followed.
//!
//! On Unix step 3 walks from `/`, opening each component relative to the
//! directory opened before it. On other platforms only the last component is
//! opened without following a link; a directory replaced between the steps is
//! not noticed there.
//!
//! What this does not cover: a hard link inside the allowed directory to a
//! file elsewhere, a mount over a directory in it, and a directory moved out
//! of it while the file is being opened. Each needs write access to the
//! allowed directory by other means, or privileges.

// Rust guideline compliant

use std::ffi::OsString;
use std::fs::File;
use std::io::{self, Read as _, Write as _};
use std::path::{Component, Path, PathBuf};

fn refused(message: impl Into<String>) -> io::Error {
    io::Error::new(io::ErrorKind::PermissionDenied, message.into())
}

/// The path that `path` really names, links followed.
///
/// The last component may be missing, for a file about to be created; its
/// directory must exist.
///
/// # Errors
///
/// Returns an error when a directory of `path` does not exist or cannot be
/// read, when `path` has no file name, and when it is a link whose target does
/// not exist: creating the file would create that target.
pub fn resolve(path: &Path) -> io::Result<PathBuf> {
    let missing = match path.canonicalize() {
        Ok(real) => return Ok(real),
        Err(e) if e.kind() == io::ErrorKind::NotFound => e,
        Err(e) => return Err(e),
    };
    match path.symlink_metadata() {
        Ok(_) => {
            return Err(refused(format!(
                "`{}` is a link to a path that does not exist",
                path.display()
            )));
        }
        Err(e) if e.kind() == io::ErrorKind::NotFound => {}
        Err(e) => return Err(e),
    }
    let Some(name) = path.file_name() else {
        return Err(missing);
    };
    // The parent of a bare file name is the empty path.
    let parent = match path.parent() {
        Some(parent) if parent.as_os_str().is_empty() => Path::new("."),
        Some(parent) => parent,
        None => return Err(missing),
    };
    Ok(parent.canonicalize()?.join(name))
}

/// Reads the regular file at a path returned by [`resolve`].
///
/// # Errors
///
/// Returns an error when a component of `resolved` is a link, when it is not a
/// regular file, and when it cannot be opened or read.
pub fn read(resolved: &Path) -> io::Result<Vec<u8>> {
    let mut file = open(resolved, Access::Read)?;
    let mut bytes = Vec::new();
    file.read_to_end(&mut bytes)?;
    Ok(bytes)
}

/// Creates or replaces the regular file at a path returned by [`resolve`].
///
/// # Errors
///
/// Returns an error when a component of `resolved` is a link, when it exists
/// and is not a regular file, and when it cannot be opened or written. The
/// file is not truncated before it is known to be a regular one.
pub fn write(resolved: &Path, bytes: &[u8]) -> io::Result<()> {
    let mut file = open(resolved, Access::Write)?;
    file.set_len(0)?;
    file.write_all(bytes)
}

#[derive(Clone, Copy, PartialEq, Eq)]
enum Access {
    Read,
    /// Creates the file when it is missing; never truncates.
    Write,
}

fn open(resolved: &Path, access: Access) -> io::Result<File> {
    let file = open_no_follow(resolved, access)?;
    if !file.metadata()?.is_file() {
        return Err(refused(format!(
            "`{}` is not a regular file",
            resolved.display()
        )));
    }
    Ok(file)
}

/// Splits a resolved path into its directories and its file name.
#[cfg_attr(not(unix), expect(dead_code, reason = "only Unix walks the path"))]
fn split(resolved: &Path) -> io::Result<(Vec<OsString>, OsString)> {
    let mut components = resolved.components();
    let mut names = Vec::new();
    let rooted = components.next() == Some(Component::RootDir);
    for component in components {
        match component {
            Component::Normal(name) => names.push(name.to_owned()),
            _ => return Err(refused(format!("`{}` is not resolved", resolved.display()))),
        }
    }
    match (rooted, names.pop()) {
        (true, Some(name)) => Ok((names, name)),
        _ => Err(refused(format!(
            "`{}` is not the path of a file",
            resolved.display()
        ))),
    }
}

#[cfg(unix)]
fn open_no_follow(resolved: &Path, access: Access) -> io::Result<File> {
    use rustix::fs::{Mode, OFlags, open, openat};
    use rustix::io::Errno;

    let (directories, name) = split(resolved)?;
    // A link answers ELOOP, or ENOTDIR where a directory is asked for.
    let explain = |errno: Errno| match errno {
        Errno::LOOP | Errno::MLINK => refused(format!(
            "a link stands in `{}` where none was when it was checked",
            resolved.display()
        )),
        errno => errno.into(),
    };
    // `O_PATH` needs no permission to list the directory.
    #[cfg(any(target_os = "linux", target_os = "android"))]
    let search = OFlags::PATH;
    #[cfg(not(any(target_os = "linux", target_os = "android")))]
    let search = OFlags::RDONLY;
    let search = search | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;

    let mut directory = open("/", search, Mode::empty())?;
    for part in &directories {
        directory = openat(&directory, part, search, Mode::empty()).map_err(explain)?;
    }
    // `O_NONBLOCK` keeps a FIFO from blocking the open; it means nothing for
    // the regular files that pass the check after it.
    let flags = OFlags::NOFOLLOW | OFlags::CLOEXEC | OFlags::NONBLOCK | OFlags::NOCTTY;
    let flags = flags
        | match access {
            Access::Read => OFlags::RDONLY,
            Access::Write => OFlags::WRONLY | OFlags::CREATE,
        };
    let file = openat(&directory, &name, flags, Mode::from_raw_mode(0o666)).map_err(explain)?;
    Ok(File::from(file))
}

#[cfg(not(unix))]
fn open_no_follow(resolved: &Path, access: Access) -> io::Result<File> {
    let mut options = std::fs::OpenOptions::new();
    match access {
        Access::Read => options.read(true),
        Access::Write => options.write(true).create(true).truncate(false),
    };
    #[cfg(windows)]
    {
        use std::os::windows::fs::OpenOptionsExt as _;
        /// Opens a link itself; it then fails the regular-file check.
        const FILE_FLAG_OPEN_REPARSE_POINT: u32 = 0x0020_0000;
        options.custom_flags(FILE_FLAG_OPEN_REPARSE_POINT);
    }
    options.open(resolved)
}

#[cfg(all(test, unix))]
mod tests {
    use super::*;
    use std::os::unix::fs::symlink;

    /// A directory whose own path has no links.
    fn root() -> (tempfile::TempDir, PathBuf) {
        let dir = tempfile::tempdir().unwrap();
        let path = dir.path().canonicalize().unwrap();
        (dir, path)
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri has no O_PATH, O_DIRECTORY or O_NOFOLLOW")]
    fn writes_replaces_and_reads_a_file() {
        let (_dir, root) = root();
        let file = resolve(&root.join("f")).unwrap();
        write(&file, b"longer").unwrap();
        write(&file, b"new").unwrap();
        assert_eq!(read(&file).unwrap(), b"new");
    }

    #[test]
    fn resolve_follows_links_and_refuses_a_dangling_one() {
        let (_dir, root) = root();
        std::fs::write(root.join("target"), "").unwrap();
        symlink(root.join("target"), root.join("link")).unwrap();
        symlink(root.join("nowhere"), root.join("dangling")).unwrap();
        assert_eq!(resolve(&root.join("link")).unwrap(), root.join("target"));
        let err = resolve(&root.join("dangling")).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied, "{err}");
        assert!(resolve(&root.join("missing/f")).is_err());
    }

    /// What stands at a checked path may have changed since.
    #[test]
    #[cfg_attr(miri, ignore = "Miri has no O_PATH, O_DIRECTORY or O_NOFOLLOW")]
    fn a_link_that_appears_after_the_check_is_refused() {
        let (_dir, root) = root();
        std::fs::create_dir(root.join("out")).unwrap();
        std::fs::write(root.join("out/f"), "secret").unwrap();
        symlink(root.join("out/f"), root.join("file_link")).unwrap();
        symlink(root.join("out"), root.join("dir_link")).unwrap();
        for path in [root.join("file_link"), root.join("dir_link/f")] {
            assert!(read(&path).is_err(), "read {}", path.display());
            assert!(write(&path, b"x").is_err(), "wrote {}", path.display());
        }
        assert_eq!(std::fs::read(root.join("out/f")).unwrap(), b"secret");
    }

    #[test]
    #[cfg_attr(miri, ignore = "Miri has no O_PATH, O_DIRECTORY or O_NOFOLLOW")]
    fn only_regular_files_are_opened() {
        let (_dir, root) = root();
        assert!(read(&root).is_err());
        assert!(write(&root, b"x").is_err());
        assert!(read(Path::new("/dev/null")).is_err());
        assert!(read(Path::new("relative")).is_err());
        assert!(read(&root.join("../f")).is_err());
    }
}
