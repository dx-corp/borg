//! Reap detached lease processes without ever signaling a recycled numeric PID.
//! The helper runs with the job user's credentials, not the drone's authority.

use std::io;
use std::path::Path;

use super::exec::Exec;

pub(crate) const LEASE_MARK: &str = "BORG_LEASE_MARK";

pub(crate) fn lease_mark(lease_id: &str, lease_dir: &Path) -> String {
    format!("{lease_id}:{}", lease_dir.display())
}

/// Use the ordinary job-user executor when leases run as a separate account.
/// Never move /proc inspection or signal authority into the privileged drone.
pub(crate) fn kill_lease_leftovers(
    exec: &dyn Exec,
    proc_root: &Path,
    mark: &str,
    separate_job_user: bool,
) -> io::Result<u32> {
    if !cfg!(target_os = "linux") || proc_root != Path::new("/proc") {
        return Ok(0);
    }
    if !separate_job_user {
        return reap_marked_processes(mark);
    }
    let binary = std::env::current_exe()?;
    let binary = binary
        .to_str()
        .ok_or_else(|| io::Error::other("non-UTF-8 drone executable path"))?;
    let output = exec.run(binary, &["drone", "reap-lease-processes", "--mark", mark])?;
    if !output.success {
        return Err(io::Error::other("job-user lease reaper failed"));
    }
    output
        .stdout
        .trim()
        .parse()
        .map_err(|_| io::Error::other("invalid lease reaper count"))
}

#[cfg(not(target_os = "linux"))]
pub fn reap_marked_processes(_mark: &str) -> io::Result<u32> {
    Ok(0)
}

#[cfg(target_os = "linux")]
mod linux {
    use std::fs;
    use std::io::{self, Read};

    use rustix::fd::OwnedFd;
    use rustix::process::{Pid, PidfdFlags, Signal, pidfd_open, pidfd_send_signal};

    use super::LEASE_MARK;

    // Bounded even if a process has an unusually large environment. Truncation
    // is not evidence of a full, NUL-terminated environment entry.
    const MAX_ENV_BYTES: u64 = 4 * 1024 * 1024;

    fn exact_entry(bytes: &[u8], entry: &[u8]) -> bool {
        bytes.last() == Some(&0) && bytes.split(|b| *b == 0).any(|part| part == entry)
    }

    /// What one look at a process found.
    enum Seen {
        /// Its environment carries the mark; the handle is that process.
        Marked(OwnedFd),
        /// It is gone, unreadable, or its environment does not carry the mark.
        Unmarked,
        /// A live program whose environment reads empty. A process in the
        /// middle of `execve` reads so: the kernel has installed the new
        /// program and released the old memory, and records where the new
        /// environment lies only once the program is loaded. A marked
        /// process that starts another program at that moment would pass
        /// for unmarked, so the scan looks again.
        Unsettled,
    }

    // formal: begin borg_lease_pidfd/LeasePidfd.OpenThenRead
    fn inspect(pid: Pid, entry: &[u8]) -> Seen {
        // Open the process identity before reading /proc/<numeric PID>. If it
        // exits and that PID is recycled during the read, the old handle can
        // only signal the exited process (ESRCH), never the new occupant.
        let Ok(handle) = pidfd_open(pid, PidfdFlags::empty()) else {
            return Seen::Unmarked;
        };
        let mut bytes = Vec::new();
        let read = fs::File::open(format!("/proc/{}/environ", pid.as_raw_pid()))
            .and_then(|file| file.take(MAX_ENV_BYTES + 1).read_to_end(&mut bytes));
        if read.is_err() {
            return Seen::Unmarked;
        }
        if bytes.is_empty() {
            // A kernel thread and an exited process read empty too; neither
            // has a program, so neither has this link.
            let program = fs::read_link(format!("/proc/{}/exe", pid.as_raw_pid()));
            return if program.is_ok() {
                Seen::Unsettled
            } else {
                Seen::Unmarked
            };
        }
        if bytes.len() as u64 <= MAX_ENV_BYTES && exact_entry(&bytes, entry) {
            Seen::Marked(handle)
        } else {
            Seen::Unmarked
        }
    }

    fn signal_marked_handle(handle: OwnedFd) -> rustix::io::Result<()> {
        pidfd_send_signal(handle, Signal::KILL)
    }
    // formal: end borg_lease_pidfd/LeasePidfd.OpenThenRead

    pub(super) fn reap(mark: &str) -> io::Result<u32> {
        if mark.is_empty() || mark.contains('\0') {
            return Err(io::Error::new(
                io::ErrorKind::InvalidInput,
                "invalid lease mark",
            ));
        }
        // A procfs mounted for another PID namespace can present PIDs that
        // this process cannot safely interpret. Never substitute fake roots.
        if fs::read_link("/proc/self")? != std::path::Path::new(&std::process::id().to_string()) {
            return Err(io::Error::other("procfs PID namespace mismatch"));
        }
        let self_pid = rustix::process::getpid();
        // Probe support before scanning. No numeric kill fallback is allowed.
        pidfd_open(self_pid, PidfdFlags::empty())?;
        let entry = format!("{LEASE_MARK}={mark}");
        let mut killed = 0u32;
        // At most three scans: a further one after any that signaled a
        // process (it may have started others meanwhile) or that met a
        // process whose environment was not readable yet.
        for _ in 0..3 {
            let mut signaled = 0u32;
            let mut unsettled = false;
            for file in fs::read_dir("/proc")?.flatten() {
                let Some(pid) = file
                    .file_name()
                    .to_str()
                    .and_then(|name| name.parse::<i32>().ok())
                    .filter(|pid| *pid > 0)
                    .and_then(Pid::from_raw)
                    .filter(|pid| *pid != self_pid)
                else {
                    continue;
                };
                match inspect(pid, entry.as_bytes()) {
                    Seen::Marked(handle) => match signal_marked_handle(handle) {
                        Ok(()) => signaled += 1,
                        Err(rustix::io::Errno::SRCH) => {} // Exited after inspection.
                        Err(error) => return Err(error.into()),
                    },
                    Seen::Unsettled => unsettled = true,
                    Seen::Unmarked => {}
                }
            }
            killed += signaled;
            if signaled == 0 && !unsettled {
                break;
            }
        }
        Ok(killed)
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use std::io::{BufRead, BufReader};
        use std::process::{Child, Command, Stdio};

        struct ChildGuard(Child);
        impl Drop for ChildGuard {
            fn drop(&mut self) {
                if matches!(self.0.try_wait(), Ok(None)) {
                    let _ = self.0.kill();
                    let _ = self.0.wait();
                }
            }
        }

        /// A process that carries `mark`, or no environment at all, and has
        /// finished starting: it wrote a line, so its program is loaded and
        /// its environment is in place. `spawn` returns earlier than that,
        /// while the kernel is still installing the program, and
        /// `/proc/<pid>/environ` reads empty until it is done; a test that
        /// looked at once found no mark on a loaded machine. The process
        /// then waits on its input, which stays open until the guard drops.
        fn child(mark: Option<&str>) -> ChildGuard {
            #[allow(
                clippy::disallowed_methods,
                reason = "private process fixture: fixed shell command with a unique synthetic lease marker"
            )]
            let mut command = Command::new("/bin/sh");
            command
                .args(["-c", "echo ready; read _"])
                .stdin(Stdio::piped())
                .stdout(Stdio::piped());
            match mark {
                Some(mark) => command.env(LEASE_MARK, mark),
                None => command.env_clear(),
            };
            let mut child = ChildGuard(command.spawn().unwrap());
            let mut line = String::new();
            BufReader::new(child.0.stdout.take().unwrap())
                .read_line(&mut line)
                .unwrap();
            assert_eq!(line, "ready\n");
            child
        }

        fn marked(mark: &str) -> ChildGuard {
            child(Some(mark))
        }

        #[test]
        fn exact_nul_marker_is_required() {
            let entry = b"BORG_LEASE_MARK=lease:slot";
            assert!(exact_entry(
                b"PATH=x\0BORG_LEASE_MARK=lease:slot\0HOME=x\0",
                entry
            ));
            assert!(!exact_entry(b"BORG_LEASE_MARK=lease:slot1\0", entry));
            assert!(!exact_entry(b"OTHER=BORG_LEASE_MARK=lease:slot\0", entry));
            assert!(!exact_entry(b"BORG_LEASE_MARK=lease:slot", entry));
        }

        #[test]
        fn an_exited_identity_cannot_signal_a_replacement() {
            let dir = tempfile::tempdir().unwrap();
            let mark = format!("test:{}", dir.path().display());
            let entry = format!("{LEASE_MARK}={mark}");
            let mut original = marked(&mark);
            let pid = Pid::from_child(&original.0);
            let Seen::Marked(handle) = inspect(pid, entry.as_bytes()) else {
                panic!("the marked process was not matched");
            };
            // Deterministically force the exit/reap between check and send.
            // A different child models the live replacement; TLC separately
            // exercises literal numeric PID reuse, which needs kernel control.
            original.0.kill().unwrap();
            original.0.wait().unwrap();
            let mut replacement = marked(&format!("{mark}-adjacent"));
            assert_eq!(signal_marked_handle(handle), Err(rustix::io::Errno::SRCH));
            assert!(replacement.0.try_wait().unwrap().is_none());
        }

        #[test]
        fn reap_kills_only_its_own_mark_and_repeats_safely() {
            let dir = tempfile::tempdir().unwrap();
            let mark = format!("test:{}", dir.path().display());
            let mut leftover = marked(&mark);
            let mut other = marked(&format!("{mark}-adjacent"));
            // A later scan in the same call can still see the exiting process.
            assert!(reap(&mark).unwrap() >= 1);
            assert!(!leftover.0.wait().unwrap().success());
            assert!(other.0.try_wait().unwrap().is_none());
            assert_eq!(reap(&mark).unwrap(), 0);
        }

        #[test]
        fn a_live_process_with_an_empty_environment_is_looked_at_again_and_never_signaled() {
            // What a process in the middle of `execve` looks like, held
            // still: a live program whose environment reads empty.
            let dir = tempfile::tempdir().unwrap();
            let mark = format!("test:{}", dir.path().display());
            let entry = format!("{LEASE_MARK}={mark}");
            let mut bare = child(None);
            let pid = Pid::from_child(&bare.0);
            assert!(matches!(inspect(pid, entry.as_bytes()), Seen::Unsettled));
            // The scan repeats for it a bounded number of times and ends.
            assert_eq!(reap(&mark).unwrap(), 0);
            assert!(bare.0.try_wait().unwrap().is_none());
            // Once it has exited it has no program: nothing to look at again.
            bare.0.kill().unwrap();
            bare.0.wait().unwrap();
            assert!(matches!(inspect(pid, entry.as_bytes()), Seen::Unmarked));
        }
    }
}

/// Internal CLI entry point: runs under the caller's existing UID/capabilities.
#[cfg(target_os = "linux")]
pub fn reap_marked_processes(mark: &str) -> io::Result<u32> {
    linux::reap(mark)
}

#[cfg(all(test, target_os = "linux"))]
mod job_user_tests {
    use super::*;
    use crate::drone::cleanup::testing::FakeExec;

    #[test]
    fn separate_job_user_uses_existing_executor_and_never_falls_back() {
        let backend = FakeExec::default();
        let binary = std::env::current_exe().unwrap();
        let mark = "fixture:slot";
        let key = format!(
            "{} drone reap-lease-processes --mark {mark}",
            binary.display()
        );
        backend.fail(&key);
        assert!(kill_lease_leftovers(&backend, Path::new("/proc"), mark, true).is_err());
        assert_eq!(backend.calls(), vec![key.clone()]);
        backend.on(&key, "2");
        assert_eq!(
            kill_lease_leftovers(&backend, Path::new("/proc"), mark, true).unwrap(),
            2
        );
        assert_eq!(backend.calls(), vec![key.clone(), key]);
        assert_eq!(
            kill_lease_leftovers(&backend, Path::new("/not-proc"), mark, true).unwrap(),
            0
        );
        assert_eq!(backend.calls().len(), 2);
    }
}
