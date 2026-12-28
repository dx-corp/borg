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

    // formal: begin borg_lease_pidfd/LeasePidfd.OpenThenRead
    fn marked_handle(pid: Pid, entry: &[u8]) -> Option<OwnedFd> {
        // Open the process identity before reading /proc/<numeric PID>. If it
        // exits and that PID is recycled during the read, the old handle can
        // only signal the exited process (ESRCH), never the new occupant.
        let handle = pidfd_open(pid, PidfdFlags::empty()).ok()?;
        let mut bytes = Vec::new();
        fs::File::open(format!("/proc/{}/environ", pid.as_raw_pid()))
            .ok()?
            .take(MAX_ENV_BYTES + 1)
            .read_to_end(&mut bytes)
            .ok()?;
        (bytes.len() as u64 <= MAX_ENV_BYTES && exact_entry(&bytes, entry)).then_some(handle)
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
        for _ in 0..3 {
            let mut signaled = 0u32;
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
                if let Some(handle) = marked_handle(pid, entry.as_bytes()) {
                    match signal_marked_handle(handle) {
                        Ok(()) => signaled += 1,
                        Err(rustix::io::Errno::SRCH) => {} // Exited after inspection.
                        Err(error) => return Err(error.into()),
                    }
                }
            }
            killed += signaled;
            if signaled == 0 {
                break;
            }
        }
        Ok(killed)
    }

    #[cfg(test)]
    mod tests {
        use super::*;
        use std::process::{Child, Command};

        struct ChildGuard(Child);
        impl Drop for ChildGuard {
            fn drop(&mut self) {
                if matches!(self.0.try_wait(), Ok(None)) {
                    let _ = self.0.kill();
                    let _ = self.0.wait();
                }
            }
        }

        fn child(mark: &str) -> ChildGuard {
            #[allow(
                clippy::disallowed_methods,
                reason = "private process fixture: fixed sleep command with a unique synthetic lease marker"
            )]
            let child = Command::new("sleep")
                .arg("30")
                .env(LEASE_MARK, mark)
                .spawn()
                .unwrap();
            ChildGuard(child)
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
            let mut original = child(&mark);
            let pid = Pid::from_child(&original.0);
            let handle = marked_handle(pid, entry.as_bytes()).expect("open matched process");
            // Deterministically force the exit/reap between check and send.
            // A different child models the live replacement; TLC separately
            // exercises literal numeric PID reuse, which needs kernel control.
            original.0.kill().unwrap();
            original.0.wait().unwrap();
            let mut replacement = child(&format!("{mark}-adjacent"));
            assert_eq!(signal_marked_handle(handle), Err(rustix::io::Errno::SRCH));
            assert!(replacement.0.try_wait().unwrap().is_none());
        }

        #[test]
        fn reap_kills_only_its_own_mark_and_repeats_safely() {
            let dir = tempfile::tempdir().unwrap();
            let mark = format!("test:{}", dir.path().display());
            let mut marked = child(&mark);
            let mut other = child(&format!("{mark}-adjacent"));
            // A later scan in the same call can still see the exiting process.
            assert!(reap(&mark).unwrap() >= 1);
            assert!(!marked.0.wait().unwrap().success());
            assert!(other.0.try_wait().unwrap().is_none());
            assert_eq!(reap(&mark).unwrap(), 0);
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
