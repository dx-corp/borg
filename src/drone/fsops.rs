//! File operations on directories the job user owns.
//!
//! Work and cache directories belong to the job user so jobs can write them,
//! which means the drone daemon (a different user) cannot create, clone or
//! delete inside them directly. With a job user configured these operations run
//! as that user through [`JobExec`](crate::drone::jobuser::JobExec); without
//! one they are plain in-process file operations.

use std::fs;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::Arc;

use crate::drone::exec::Exec;

pub trait FsOps: Send + Sync {
    fn mkdir_p(&self, path: &Path) -> io::Result<()>;
    /// Replace `path` with `content` (via a temporary file and rename).
    fn write_file(&self, path: &Path, content: &str) -> io::Result<()>;
    /// Delete a file or directory tree; a missing path is fine. A tree that
    /// holds another mounted filesystem is an error and that filesystem's
    /// contents are left alone: a slot is the job's to fill, and a mount a
    /// container job left in it is somebody else's data.
    fn remove_all(&self, path: &Path) -> io::Result<()>;
    /// Recreate `src` under `dst`, hard-linking files where possible.
    fn clone_tree(&self, src: &Path, dst: &Path) -> io::Result<()>;
}

/// Plain in-process file operations.
pub struct LocalFs;

/// Directory contents may be read-only (module caches); make them removable.
fn make_writable(path: &Path) {
    #[cfg(unix)]
    {
        use std::os::unix::fs::PermissionsExt;
        let mut stack = vec![path.to_owned()];
        while let Some(p) = stack.pop() {
            let Ok(meta) = fs::symlink_metadata(&p) else {
                continue;
            };
            if meta.is_dir() {
                let _ = fs::set_permissions(&p, fs::Permissions::from_mode(0o755));
                if let Ok(rd) = fs::read_dir(&p) {
                    stack.extend(rd.flatten().map(|e| e.path()));
                }
            }
        }
    }
}

/// A mount point from one `/proc/self/mountinfo` line: the fifth field,
/// with its octal escapes (`\040` for a space) undone.
fn mount_point(line: &str) -> Option<PathBuf> {
    let field = line.split(' ').nth(4)?;
    let mut bytes = Vec::with_capacity(field.len());
    let mut rest = field.as_bytes();
    while let Some((&b, tail)) = rest.split_first() {
        let octal = (b == b'\\')
            .then(|| tail.get(..3))
            .flatten()
            .and_then(|d| std::str::from_utf8(d).ok())
            .and_then(|d| u8::from_str_radix(d, 8).ok());
        match octal {
            Some(byte) => {
                bytes.push(byte);
                rest = &tail[3..];
            }
            None => {
                bytes.push(b);
                rest = tail;
            }
        }
    }
    Some(PathBuf::from(String::from_utf8_lossy(&bytes).into_owned()))
}

/// The first filesystem `mountinfo` lists as mounted inside `tree`.
fn mount_inside(mountinfo: &str, tree: &Path) -> Option<PathBuf> {
    mountinfo
        .lines()
        .filter_map(mount_point)
        .find(|mount| mount != tree && mount.starts_with(tree))
}

/// `Err` when a filesystem is mounted inside `tree`. Only Linux lists its
/// mounts in a file; elsewhere nothing is known and nothing is refused.
fn refuse_mounts_inside(tree: &Path) -> io::Result<()> {
    let Ok(mountinfo) = fs::read_to_string("/proc/self/mountinfo") else {
        return Ok(());
    };
    let tree = fs::canonicalize(tree).unwrap_or_else(|_| tree.to_owned());
    match mount_inside(&mountinfo, &tree) {
        Some(mount) => Err(io::Error::other(format!(
            "{} is another filesystem mounted inside {}; not removing across it",
            mount.display(),
            tree.display()
        ))),
        None => Ok(()),
    }
}

impl FsOps for LocalFs {
    fn mkdir_p(&self, path: &Path) -> io::Result<()> {
        fs::create_dir_all(path)
    }

    fn write_file(&self, path: &Path, content: &str) -> io::Result<()> {
        if let Some(parent) = path.parent() {
            fs::create_dir_all(parent)?;
        }
        let tmp = path.with_extension("borg-tmp");
        fs::write(&tmp, content)?;
        fs::rename(&tmp, path)
    }

    fn remove_all(&self, path: &Path) -> io::Result<()> {
        let is_dir = match fs::symlink_metadata(path) {
            Ok(m) => m.is_dir(),
            Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(()),
            Err(e) => return Err(e),
        };
        if is_dir {
            refuse_mounts_inside(path)?;
        }
        let attempt = |p: &Path| {
            if is_dir {
                fs::remove_dir_all(p)
            } else {
                fs::remove_file(p)
            }
        };
        match attempt(path) {
            Err(e) if e.kind() == io::ErrorKind::PermissionDenied && is_dir => {
                make_writable(path);
                attempt(path)
            }
            other => other,
        }
    }

    fn clone_tree(&self, src: &Path, dst: &Path) -> io::Result<()> {
        crate::drone::runner::clone_tree(src, dst)
    }
}

/// File operations carried out by commands run through `exec` (the job user).
pub struct ExecFs {
    exec: Arc<dyn Exec>,
}

/// The `rm` flag that keeps a recursive removal on one filesystem: GNU
/// coreutils on Linux, BSD `rm` elsewhere.
pub(crate) const ONE_FILE_SYSTEM: &str = if cfg!(target_os = "linux") {
    "--one-file-system"
} else {
    "-x"
};

impl ExecFs {
    pub fn new(exec: Arc<dyn Exec>) -> Self {
        Self { exec }
    }

    fn run_dirs_writable(&self, path: &Path) -> io::Result<()> {
        self.run(
            "find",
            &[
                &path.to_string_lossy(),
                "-xdev",
                "-type",
                "d",
                "-exec",
                "chmod",
                "u+w",
                "{}",
                "+",
            ],
        )
    }

    /// Best effort: a missing path or a failed chmod must not block removal.
    fn make_dirs_writable(&self, path: &Path) {
        let _ = self.run_dirs_writable(path);
    }

    fn run(&self, program: &str, args: &[&str]) -> io::Result<()> {
        let out = self.exec.run(program, args)?;
        if out.success {
            Ok(())
        } else {
            Err(io::Error::other(format!(
                "`{program} {}` failed",
                args.join(" ")
            )))
        }
    }
}

impl FsOps for ExecFs {
    fn mkdir_p(&self, path: &Path) -> io::Result<()> {
        self.run("mkdir", &["-p", "--", &path.to_string_lossy()])
    }

    fn write_file(&self, path: &Path, content: &str) -> io::Result<()> {
        // $1 = content, $2 = path: nothing is interpolated into the script.
        self.run(
            "sh",
            &[
                "-c",
                "mkdir -p -- \"$(dirname -- \"$2\")\" && printf '%s' \"$1\" > \"$2.borg-tmp\" && mv -f -- \"$2.borg-tmp\" \"$2\"",
                "sh",
                content,
                &path.to_string_lossy(),
            ],
        )
    }

    fn remove_all(&self, path: &Path) -> io::Result<()> {
        // Cloned slot directories keep the runner tree's read-only modes; a
        // read-only directory cannot have its entries removed. Directories
        // only: files are hard links shared with the pinned runner install.
        self.make_dirs_writable(path);
        // A filesystem mounted inside the tree is skipped and reported as a
        // failure, never emptied.
        self.run(
            "rm",
            &["-rf", ONE_FILE_SYSTEM, "--", &path.to_string_lossy()],
        )
    }

    fn clone_tree(&self, src: &Path, dst: &Path) -> io::Result<()> {
        if let Some(parent) = dst.parent() {
            self.mkdir_p(parent)?;
        }
        // GNU cp: archive mode, hard links where the filesystem allows.
        self.run(
            "cp",
            &["-al", "--", &src.to_string_lossy(), &dst.to_string_lossy()],
        )?;
        // The runner writes `run-helper.sh`, `_diag` and `_work` into the
        // slot, so its directories must be writable (the pinned install's are not).
        self.run_dirs_writable(dst)
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::drone::cleanup::testing::FakeExec;

    #[test]
    fn local_fs_round_trip() {
        let dir = tempfile::tempdir().unwrap();
        let fs = LocalFs;
        let file = dir.path().join("a/b/c.txt");
        fs.write_file(&file, "hello").unwrap();
        assert_eq!(std::fs::read_to_string(&file).unwrap(), "hello");
        fs.write_file(&file, "again").unwrap();
        assert_eq!(std::fs::read_to_string(&file).unwrap(), "again");
        fs.remove_all(&dir.path().join("a")).unwrap();
        assert!(!dir.path().join("a").exists());
        fs.remove_all(&dir.path().join("a")).unwrap();
    }

    #[test]
    fn exec_fs_issues_argument_only_commands() {
        let fake = Arc::new(FakeExec::default());
        let fs = ExecFs::new(fake.clone());
        fs.mkdir_p(Path::new("/c/git")).unwrap();
        fs.remove_all(Path::new("/w/slot-0")).unwrap();
        fs.clone_tree(Path::new("/r"), Path::new("/w/slot-0"))
            .unwrap();
        fs.write_file(Path::new("/h/.bazelrc"), "common --x\n; rm -rf /")
            .unwrap();
        let calls = fake.calls();
        assert_eq!(calls[0], "mkdir -p -- /c/git");
        assert_eq!(
            calls[1],
            "find /w/slot-0 -xdev -type d -exec chmod u+w {} +"
        );
        assert_eq!(calls[2], format!("rm -rf {ONE_FILE_SYSTEM} -- /w/slot-0"));
        assert_eq!(calls[3], "mkdir -p -- /w");
        assert_eq!(calls[4], "cp -al -- /r /w/slot-0");
        assert_eq!(
            calls[5],
            "find /w/slot-0 -xdev -type d -exec chmod u+w {} +"
        );
        assert!(calls[6].starts_with("sh -c "), "{}", calls[6]);
        assert!(
            calls[6].ends_with("sh common --x\n; rm -rf / /h/.bazelrc"),
            "content is an argument, not script text: {}",
            calls[6]
        );
    }

    #[test]
    fn a_failing_command_is_an_error() {
        let fake = Arc::new(FakeExec::default());
        fake.fail(&format!("rm -rf {ONE_FILE_SYSTEM} -- /w"));
        assert!(ExecFs::new(fake).remove_all(Path::new("/w")).is_err());
    }

    #[test]
    fn a_tree_holding_another_filesystem_is_not_removed_across_it() {
        // Lines as the kernel writes them; the mount point is field five.
        let mountinfo = "\
36 25 0:31 / /var/lib/borg-job/work/slot-1/_work/mnt rw,relatime - tmpfs none rw\n\
37 25 8:1 / /var/lib/borg-job rw,relatime shared:1 - ext4 /dev/sda1 rw\n\
38 25 0:32 / /var/lib/borg-job/work/slot-2/a\\040b rw - tmpfs none rw\n\
39 25 0:33 / /var/lib/borg-job/work/slot-30 rw - tmpfs none rw\n";
        let inside = |tree: &str| mount_inside(mountinfo, Path::new(tree));
        assert_eq!(
            inside("/var/lib/borg-job/work/slot-1"),
            Some(PathBuf::from("/var/lib/borg-job/work/slot-1/_work/mnt"))
        );
        assert_eq!(
            inside("/var/lib/borg-job/work/slot-2"),
            Some(PathBuf::from("/var/lib/borg-job/work/slot-2/a b"))
        );
        assert_eq!(inside("/var/lib/borg-job/work/slot-0"), None);
        assert_eq!(
            inside("/var/lib/borg-job/work/slot-3"),
            None,
            "slot-30 is not inside slot-3"
        );
        assert_eq!(
            inside("/var/lib/borg-job"),
            Some(PathBuf::from("/var/lib/borg-job/work/slot-1/_work/mnt")),
            "the tree's own mount is not inside it"
        );
    }
}
