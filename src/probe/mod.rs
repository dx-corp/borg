//! Host probe: what this machine can lend to the fleet.
//!
//! Every host interaction goes through the [`Host`] trait so detection logic
//! is tested against fake filesystems and command outputs.

pub mod system;

use std::collections::BTreeMap;
use std::path::Path;
use std::sync::{Arc, Mutex};

use serde::{Deserialize, Serialize};

use crate::drone::exec::Exec;
use crate::envcontract::{EnvFacts, PROBE_TOOLS, TOOL_MISSING};

/// What kind of machine the drone runs on.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "lowercase")]
pub enum HostKind {
    Wsl,
    Lxc,
    Vm,
    Bare,
}

/// Read-only view of the machine. Reads and commands return `None` on any
/// failure; the probe degrades field by field rather than failing.
pub trait Host {
    fn read_to_string(&self, path: &Path) -> Option<String>;
    fn exists(&self, path: &Path) -> bool;
    /// Run `program` and return trimmed stdout if it exited 0.
    fn run(&self, program: &str, args: &[&str]) -> Option<String>;
    /// Operating system, as in `std::env::consts::OS` (`linux`, `macos`).
    fn os(&self) -> &'static str;
    /// CPU architecture, as in `std::env::consts::ARCH`.
    fn arch(&self) -> &'static str;
    /// CPUs this process may use (honours cgroup quotas).
    fn available_parallelism(&self) -> Option<u32>;
}

/// The capacity record a drone reports to the queen.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Capacity {
    pub hostname: String,
    pub os: String,
    pub arch: String,
    pub kind: HostKind,
    pub vcpu: u32,
    pub mem_mib: u64,
    /// Free space on the filesystem holding the work directory.
    pub free_disk_mib: Option<u64>,
    /// `docker info` reached a daemon as the service user. This is inventory;
    /// job-user execution proof lives in `EnvFacts::capabilities`.
    pub docker_usable: bool,
    pub mise_version: Option<String>,
    pub git_version: Option<String>,
}

/// Directory whose filesystem free space is reported.
const DISK_PROBE_PATH: &str = "/";

pub fn probe(host: &dyn Host) -> Capacity {
    probe_at(host, Path::new(DISK_PROBE_PATH))
}

/// Capacity of the filesystem actually used for leases.
pub fn probe_at(host: &dyn Host, work_root: &Path) -> Capacity {
    Capacity {
        hostname: hostname(host),
        os: host.os().to_owned(),
        arch: host.arch().to_owned(),
        kind: host_kind(host),
        vcpu: host.available_parallelism().unwrap_or(1).max(1),
        mem_mib: mem_mib(host).unwrap_or(0),
        free_disk_mib: free_disk_mib_at(host, work_root),
        docker_usable: host
            .run("docker", &["info", "--format", "{{.ServerVersion}}"])
            .is_some(),
        mise_version: host.run("mise", &["--version"]),
        git_version: host.run("git", &["--version"]),
    }
}

/// Build-environment facts that need no tooling: memory available and CPU
/// pressure. Sent on every heartbeat; the admission rule reads the pressure.
pub fn env_facts(host: &dyn Host, now: i64) -> EnvFacts {
    EnvFacts {
        observed_at: now,
        mem_available_mib: mem_available_mib(host),
        cpu_psi_some_avg10_pm: cpu_psi_pm(host),
        load_per_cpu_pm: load_per_cpu_pm(host),
        mem_psi_some_avg10_pm: mem_psi_pm(host),
        mem_headroom_mib: cgroup_headroom_mib(host),
        ..EnvFacts::default()
    }
}

/// The higher `memory some avg10` in permille of the drone's view and its
/// cgroup. A container's node is read separately; see
/// [`crate::drone::hostview`].
fn mem_psi_pm(host: &dyn Host) -> Option<u16> {
    if host.os() == "macos" {
        return macos_memory_pressure_pm(host);
    }
    ["/proc/pressure/memory", "/sys/fs/cgroup/memory.pressure"]
        .iter()
        .filter_map(|path| parse_psi_some_avg10_pm(&host.read_to_string(Path::new(path))?))
        .max()
}

/// macOS has no PSI. The kernel's own memory pressure level
/// (`kern.memorystatus_vm_pressure_level`: 1 normal, 2 warning, 4 critical)
/// is reported on the PSI scale the queen's thresholds use: normal is 0,
/// warning sits between the default light-only (100) and hard (250)
/// thresholds, and critical is the maximum.
pub(crate) const MACOS_PRESSURE_WARNING_PM: u16 = 150;

fn macos_memory_pressure_pm(host: &dyn Host) -> Option<u16> {
    match host
        .run("sysctl", &["-n", "kern.memorystatus_vm_pressure_level"])?
        .trim()
    {
        "1" => Some(0),
        "2" => Some(MACOS_PRESSURE_WARNING_PM),
        "4" => Some(1000),
        _ => None,
    }
}

/// The 1-minute load average: `/proc/loadavg` on Linux, `sysctl -n
/// vm.loadavg` (`{ 3.21 2.97 2.80 }`) on macOS.
fn load_1m(host: &dyn Host) -> Option<f64> {
    let text = if host.os() == "macos" {
        host.run("sysctl", &["-n", "vm.loadavg"])?
    } else {
        host.read_to_string(Path::new("/proc/loadavg"))?
    };
    text.split_whitespace()
        .find_map(|field| field.parse::<f64>().ok())
        .filter(|l| l.is_finite() && *l >= 0.0)
}

/// The 1-minute load average per usable CPU, in permille.
pub(crate) fn load_per_cpu_pm(host: &dyn Host) -> Option<u32> {
    let load = load_1m(host)?;
    let cpus = f64::from(host.available_parallelism()?.max(1));
    Some((load / cpus * 1000.0).round().min(f64::from(u32::MAX)) as u32)
}

/// Threads in this pid namespace that are runnable now (state `R`), counted
/// from `<proc_root>/<pid>/task/<tid>/stat`; `None` when `proc_root` cannot
/// be listed or holds no process.
///
/// Inside an LXC this is the container's own CPU demand. `/proc/loadavg`
/// there is not: where lxcfs does not virtualize it, it is the node's figure,
/// raised by every other guest on the node. Threads in uninterruptible sleep
/// (`D`), which the kernel's load average also counts, are left out: they
/// wait on I/O and use no CPU, and memory and I/O stalls are gated by the
/// pressure figures. The thread doing the count is itself runnable and is
/// counted.
pub fn runnable_threads(proc_root: &Path) -> Option<u32> {
    fn numeric(name: &std::ffi::OsStr) -> bool {
        let name = name.as_encoded_bytes();
        !name.is_empty() && name.iter().all(u8::is_ascii_digit)
    }
    let mut processes = 0u32;
    let mut running = 0u32;
    for entry in std::fs::read_dir(proc_root).ok()?.flatten() {
        if !numeric(&entry.file_name()) {
            continue;
        }
        // A process that exits between the listing and the read is skipped.
        let Ok(tasks) = std::fs::read_dir(entry.path().join("task")) else {
            continue;
        };
        processes = processes.saturating_add(1);
        for task in tasks.flatten() {
            if !numeric(&task.file_name()) {
                continue;
            }
            if let Ok(stat) = std::fs::read_to_string(task.path().join("stat"))
                && task_state(&stat) == Some('R')
            {
                running = running.saturating_add(1);
            }
        }
    }
    (processes > 0).then_some(running)
}

/// The state letter of a `stat` line: the first field after the command,
/// which is parenthesised and may itself hold spaces and parentheses.
pub(crate) fn task_state(stat: &str) -> Option<char> {
    stat.rsplit_once(')')?
        .1
        .split_whitespace()
        .next()?
        .chars()
        .next()
}

/// How long a tools probe is reused before the tools are looked up again.
const TOOLS_TTL_SECS: i64 = 60;
/// Longest version string reported for a tool.
const TOOL_VERSION_MAX: usize = 80;

/// The first line of a tool's `--version` output, trimmed and clipped to
/// `TOOL_VERSION_MAX` characters; `"unknown"` when there is no output.
pub fn tool_version_line(output: &str) -> String {
    let line = output.lines().map(str::trim).find(|l| !l.is_empty());
    match line {
        Some(l) => l.chars().take(TOOL_VERSION_MAX).collect(),
        None => "unknown".to_owned(),
    }
}

/// For each tool in [`PROBE_TOOLS`], its version line, or `"missing"` when the
/// shell cannot find it on `PATH`. `exec` runs as the job user, so this is the
/// `PATH` a job gets. A tool that exists but prints no version is `"unknown"`.
pub fn tool_versions(exec: &dyn Exec) -> BTreeMap<String, String> {
    PROBE_TOOLS
        .iter()
        .map(|&tool| {
            let found = exec
                .run(
                    "sh",
                    &["-c", "command -v \"$1\" >/dev/null 2>&1", "sh", tool],
                )
                .is_ok_and(|o| o.success);
            let value = if found {
                // `go` has no `--version` flag.
                let args: &[&str] = if tool == "go" {
                    &["version"]
                } else {
                    &["--version"]
                };
                match exec.run(tool, args) {
                    Ok(o) if o.success => tool_version_line(&o.stdout),
                    _ => "unknown".to_owned(),
                }
            } else {
                TOOL_MISSING.to_owned()
            };
            (tool.to_owned(), value)
        })
        .collect()
}

/// The last tools probe, reused for `TOOLS_TTL_SECS`.
#[derive(Clone, Default)]
pub struct ToolsCache(Arc<Mutex<Option<ToolsProbe>>>);

/// When the tools were probed, and what was found.
type ToolsProbe = (i64, BTreeMap<String, String>);

impl ToolsCache {
    /// The cached tools if they are under a minute old, else a fresh probe.
    pub fn get(&self, exec: &dyn Exec, now: i64) -> Option<BTreeMap<String, String>> {
        let mut slot = self.0.lock().ok()?;
        if let Some((at, tools)) = slot.as_ref()
            && (0..TOOLS_TTL_SECS).contains(&(now - at))
        {
            return Some(tools.clone());
        }
        let tools = tool_versions(exec);
        *slot = Some((now, tools.clone()));
        Some(tools)
    }
}

pub(crate) fn mem_available_mib(host: &dyn Host) -> Option<u64> {
    if host.os() == "macos" {
        return parse_vm_stat_available_mib(&host.run("vm_stat", &[])?);
    }
    meminfo_available_mib(host, Path::new("/proc/meminfo"))
}

/// Memory macOS can hand out without swapping, from `vm_stat`: the free,
/// inactive and speculative pages times the page size the header names.
/// Inactive pages are reclaimable file cache and idle anonymous memory, as in
/// Linux `MemAvailable`. `None` unless the page size and all three counts
/// parse, so a changed format reads as "not measured", never as zero.
fn parse_vm_stat_available_mib(text: &str) -> Option<u64> {
    let page_bytes = text
        .lines()
        .next()?
        .split_once("page size of ")?
        .1
        .split_whitespace()
        .next()?
        .parse::<u64>()
        .ok()
        .filter(|bytes| *bytes > 0)?;
    let pages = |name: &str| {
        text.lines().find_map(|line| {
            let (key, value) = line.split_once(':')?;
            (key.trim() == name)
                .then(|| value.trim().trim_end_matches('.').parse::<u64>().ok())
                .flatten()
        })
    };
    let available = pages("Pages free")?
        .checked_add(pages("Pages inactive")?)?
        .checked_add(pages("Pages speculative")?)?;
    Some(available.checked_mul(page_bytes)? / (1024 * 1024))
}

/// The least room (MiB) any memory-limited cgroup v2 ancestor of this
/// process leaves: its `memory.max` less its working set (`memory.current`
/// less `inactive_file`). A drone inside a slice it shares with other work
/// (a `build.slice` capped below the host) can see plenty of host
/// `MemAvailable` while the slice is nearly full, and a job there stops at
/// the slice: Rust Hawk's memory probe and the kernel's OOM killer both
/// measure it this way. `None` when no ancestor sets a limit or the
/// hierarchy cannot be read.
fn cgroup_headroom_mib(host: &dyn Host) -> Option<u64> {
    let own = host.read_to_string(Path::new("/proc/self/cgroup"))?;
    let path = own
        .lines()
        .find_map(|line| line.strip_prefix("0::"))?
        .trim();
    let root = Path::new("/sys/fs/cgroup");
    let mut dir = root.join(path.trim_start_matches('/'));
    let mut least: Option<u64> = None;
    loop {
        if let Some(room) = cgroup_room_bytes(host, &dir) {
            least = Some(least.map_or(room, |l| l.min(room)));
        }
        if dir == root || !dir.pop() || !dir.starts_with(root) {
            break;
        }
    }
    least.map(|bytes| bytes / (1024 * 1024))
}

/// `memory.max` less the working set of the cgroup at `dir`; `None` when it
/// sets no limit (`max`) or a file is missing.
fn cgroup_room_bytes(host: &dyn Host, dir: &Path) -> Option<u64> {
    let read = |name: &str| host.read_to_string(&dir.join(name));
    let max = read("memory.max")?.trim().parse::<u64>().ok()?;
    let current = read("memory.current")?.trim().parse::<u64>().ok()?;
    let inactive = read("memory.stat")
        .and_then(|stat| {
            stat.lines()
                .find_map(|l| l.strip_prefix("inactive_file "))
                .and_then(|v| v.trim().parse::<u64>().ok())
        })
        .unwrap_or(0);
    Some(max.saturating_sub(current.saturating_sub(inactive)))
}

/// `MemAvailable` in MiB from a `meminfo` file at `path`.
fn meminfo_available_mib(host: &dyn Host, path: &Path) -> Option<u64> {
    let meminfo = host.read_to_string(path)?;
    let kib = meminfo
        .lines()
        .find_map(|l| l.strip_prefix("MemAvailable:"))?
        .split_whitespace()
        .next()?
        .parse::<u64>()
        .ok()?;
    Some(kib / 1024)
}

/// The higher of the host-wide and the cgroup `cpu some avg10`, in permille.
/// Inside an LXC container `/proc/pressure/cpu` is the host's or the
/// container's depending on lxcfs, so both files are read.
fn cpu_psi_pm(host: &dyn Host) -> Option<u16> {
    ["/proc/pressure/cpu", "/sys/fs/cgroup/cpu.pressure"]
        .iter()
        .filter_map(|path| parse_psi_some_avg10_pm(&host.read_to_string(Path::new(path))?))
        .max()
}

/// `some avg10=1.23 ...` (percent) as permille, clamped to 1000.
fn parse_psi_some_avg10_pm(text: &str) -> Option<u16> {
    let line = text.lines().find(|l| l.starts_with("some "))?;
    let pct = line
        .split_whitespace()
        .find_map(|f| f.strip_prefix("avg10="))?
        .parse::<f64>()
        .ok()?;
    pct.is_finite()
        .then(|| (pct * 10.0).round().clamp(0.0, 1000.0) as u16)
}

fn hostname(host: &dyn Host) -> String {
    host.read_to_string(Path::new("/proc/sys/kernel/hostname"))
        .or_else(|| host.run("hostname", &[]))
        .map(|h| h.trim().to_owned())
        .filter(|h| !h.is_empty())
        .unwrap_or_else(|| "unknown".to_owned())
}

/// Detect WSL, then LXC, then a hypervisor guest, else bare metal.
pub fn host_kind(host: &dyn Host) -> HostKind {
    if is_wsl(host) {
        HostKind::Wsl
    } else if is_lxc(host) {
        HostKind::Lxc
    } else if is_vm(host) {
        HostKind::Vm
    } else {
        HostKind::Bare
    }
}

fn is_wsl(host: &dyn Host) -> bool {
    host.exists(Path::new("/proc/sys/fs/binfmt_misc/WSLInterop"))
        || host.exists(Path::new("/run/WSL"))
        || host
            .read_to_string(Path::new("/proc/version"))
            .is_some_and(|v| {
                let v = v.to_ascii_lowercase();
                v.contains("microsoft") || v.contains("wsl")
            })
}

fn is_lxc(host: &dyn Host) -> bool {
    if host
        .read_to_string(Path::new("/run/systemd/container"))
        .is_some_and(|c| c.trim().starts_with("lxc"))
    {
        return true;
    }
    host.read_to_string(Path::new("/proc/1/environ"))
        .is_some_and(|env| env.split('\0').any(|kv| kv.starts_with("container=lxc")))
}

fn is_vm(host: &dyn Host) -> bool {
    if host.os() == "macos" {
        return host
            .run("sysctl", &["-n", "kern.hv_vmm_present"])
            .as_deref()
            == Some("1");
    }
    const VM_MARKERS: [&str; 7] = [
        "qemu",
        "kvm",
        "vmware",
        "virtualbox",
        "xen",
        "microsoft corporation",
        "bochs",
    ];
    let dmi = ["product_name", "sys_vendor"].iter().any(|field| {
        host.read_to_string(&Path::new("/sys/class/dmi/id").join(field))
            .is_some_and(|v| {
                let v = v.to_ascii_lowercase();
                VM_MARKERS.iter().any(|m| v.contains(m))
            })
    });
    dmi || host
        .read_to_string(Path::new("/proc/cpuinfo"))
        .is_some_and(|c| {
            c.lines()
                .any(|l| l.starts_with("flags") && l.split_whitespace().any(|f| f == "hypervisor"))
        })
}

/// Total memory in MiB, clamped by any cgroup limit (LXC and containers
/// report the host's `MemTotal` unless lxcfs is mounted).
pub(crate) fn mem_mib(host: &dyn Host) -> Option<u64> {
    let total = if host.os() == "macos" {
        host.run("sysctl", &["-n", "hw.memsize"])?
            .parse::<u64>()
            .ok()
            .map(|bytes| bytes / (1024 * 1024))?
    } else {
        let meminfo = host.read_to_string(Path::new("/proc/meminfo"))?;
        let kib = meminfo
            .lines()
            .find_map(|l| l.strip_prefix("MemTotal:"))?
            .split_whitespace()
            .next()?
            .parse::<u64>()
            .ok()?;
        kib / 1024
    };
    Some(match cgroup_mem_limit_mib(host) {
        Some(limit) if limit < total => limit,
        _ => total,
    })
}

fn cgroup_mem_limit_mib(host: &dyn Host) -> Option<u64> {
    [
        "/sys/fs/cgroup/memory.max",
        "/sys/fs/cgroup/memory/memory.limit_in_bytes",
    ]
    .iter()
    .find_map(|path| {
        host.read_to_string(Path::new(path))?
            .trim()
            .parse::<u64>()
            .ok()
    })
    .map(|bytes| bytes / (1024 * 1024))
}

/// Fresh available blocks on the configured job filesystems (which may differ).
pub fn job_disk_space(
    host: &dyn Host,
    work_root: &Path,
    cache_root: &Path,
) -> (Option<u64>, Option<u64>) {
    (
        free_disk_mib_at(host, work_root),
        free_disk_mib_at(host, cache_root).map(|mib| mib.saturating_mul(1 << 20)),
    )
}

/// Free space, in MiB, on the filesystem holding `path`.
/// Whether the kernel forwards IPv4 (`/proc/sys/net/ipv4/ip_forward`), which
/// every container on a Docker bridge needs to reach the network. `None`
/// off Linux or when unreadable.
///
/// GCE images ship `/etc/sysctl.d/60-gce-network-security.conf` with
/// `net.ipv4.ip_forward=0`. Docker turns forwarding on when it starts, but a
/// later `systemd-sysctl` run (package upgrades) turns it off again: on
/// internal-runner-burst-01 that happened on 2026-10-23, and on 2026-11-02 a
/// platform-api publish spent 58 minutes failing `apt-get` inside its image
/// build while holding the publish concurrency group, stalling the prod
/// deploy lane for 23 minutes.
pub(crate) fn ipv4_forwarding(host: &dyn Host) -> Option<bool> {
    if host.os() != "linux" {
        return None;
    }
    match host
        .read_to_string(Path::new("/proc/sys/net/ipv4/ip_forward"))?
        .trim()
    {
        "1" => Some(true),
        "0" => Some(false),
        _ => None,
    }
}

pub fn free_disk_mib_at(host: &dyn Host, path: &Path) -> Option<u64> {
    // POSIX `df -Pk`: header line, then `fs blocks used avail cap mount`.
    let out = host.run("df", &["-Pk", &path.to_string_lossy()])?;
    let avail_kib = out
        .lines()
        .nth(1)?
        .split_whitespace()
        .nth(3)?
        .parse::<u64>()
        .ok()?;
    Some(avail_kib / 1024)
}

#[cfg(test)]
mod tests {
    use std::collections::HashMap;

    use super::*;

    #[derive(Default)]
    struct FakeHost {
        files: HashMap<&'static str, &'static str>,
        commands: HashMap<&'static str, &'static str>,
        os: &'static str,
        cpus: Option<u32>,
    }

    impl Host for FakeHost {
        fn read_to_string(&self, path: &Path) -> Option<String> {
            self.files.get(path.to_str()?).map(|s| (*s).to_owned())
        }
        fn exists(&self, path: &Path) -> bool {
            path.to_str().is_some_and(|p| self.files.contains_key(p))
        }
        fn run(&self, program: &str, args: &[&str]) -> Option<String> {
            // A command is looked up by its last argument first (a `df`
            // path, a `sysctl` key), then by its program name.
            let key = args
                .last()
                .copied()
                .filter(|arg| self.commands.contains_key(arg))
                .unwrap_or(program);
            self.commands.get(key).map(|s| (*s).to_owned())
        }
        fn os(&self) -> &'static str {
            self.os
        }
        fn arch(&self) -> &'static str {
            "x86_64"
        }
        fn available_parallelism(&self) -> Option<u32> {
            self.cpus
        }
    }

    #[test]
    fn job_disk_probes_use_each_configured_filesystem_and_preserve_unknown() {
        let host = FakeHost {
            commands: HashMap::from([
                (
                    "/",
                    "fs blocks used available cap mount\nroot 999999999 0 999999999 0% /",
                ),
                (
                    "/work",
                    "fs blocks used available cap mount\nwork 99999999 0 8388608 0% /work",
                ),
                (
                    "/cache",
                    "fs blocks used available cap mount\ncache 99999999 0 52428800 0% /cache",
                ),
            ]),
            ..linux()
        };
        assert_eq!(
            probe_at(&host, Path::new("/work")).free_disk_mib,
            Some(8192)
        );
        assert_eq!(
            job_disk_space(&host, Path::new("/work"), Path::new("/cache")),
            (Some(8192), Some(50 << 30))
        );
        assert_eq!(
            job_disk_space(&host, Path::new("/missing"), Path::new("/cache")),
            (None, Some(50 << 30))
        );
    }

    #[test]
    fn ipv4_forwarding_reads_the_kernel_switch_and_is_unknown_elsewhere() {
        let with = |v: &'static str| FakeHost {
            files: HashMap::from([("/proc/sys/net/ipv4/ip_forward", v)]),
            ..linux()
        };
        // internal-runner-burst-01 after systemd-sysctl re-applied GCE's file.
        assert_eq!(ipv4_forwarding(&with("0\n")), Some(false));
        assert_eq!(ipv4_forwarding(&with("1\n")), Some(true));
        assert_eq!(ipv4_forwarding(&with("garbage")), None);
        assert_eq!(ipv4_forwarding(&linux()), None);
        let mac = FakeHost {
            os: "macos",
            ..with("0")
        };
        assert_eq!(ipv4_forwarding(&mac), None);
    }

    fn linux() -> FakeHost {
        FakeHost {
            os: "linux",
            cpus: Some(16),
            ..FakeHost::default()
        }
    }

    struct FakeExec {
        calls: Mutex<Vec<String>>,
    }

    impl Exec for FakeExec {
        fn run(&self, program: &str, args: &[&str]) -> std::io::Result<crate::drone::exec::Output> {
            self.calls
                .lock()
                .unwrap()
                .push(format!("{program} {}", args.join(" ")));
            let ok = |stdout: &str| {
                Ok(crate::drone::exec::Output {
                    success: true,
                    stdout: stdout.to_owned(),
                })
            };
            let no = || {
                Ok(crate::drone::exec::Output {
                    success: false,
                    stdout: String::new(),
                })
            };
            match (program, args) {
                ("sh", [_, _, _, tool]) => {
                    if ["git", "gh", "go", "jq"].contains(tool) {
                        ok("")
                    } else {
                        no()
                    }
                }
                ("git", ["--version"]) => ok("git version 2.45.0\nbuilt from source"),
                ("gh", ["--version"]) => {
                    ok("\n  gh version 2.50.0 (2026-01-01)  \nhttps://example.test")
                }
                ("go", ["version"]) => ok("go version go1.25.0 linux/amd64"),
                _ => no(),
            }
        }
    }

    #[test]
    fn version_lines_are_the_first_non_empty_line_trimmed_and_clipped() {
        assert_eq!(
            tool_version_line("git version 2.45.0\nmore"),
            "git version 2.45.0"
        );
        assert_eq!(tool_version_line("\n  v22.1.0  \n"), "v22.1.0");
        assert_eq!(tool_version_line("   \n"), "unknown");
        assert_eq!(tool_version_line(&"x".repeat(200)).len(), 80);
    }

    #[test]
    fn tools_are_found_on_path_then_asked_for_their_version() {
        let exec = FakeExec {
            calls: Mutex::default(),
        };
        let t = tool_versions(&exec);
        assert_eq!(t.len(), PROBE_TOOLS.len());
        assert_eq!(t["git"], "git version 2.45.0");
        assert_eq!(t["gh"], "gh version 2.50.0 (2026-01-01)");
        assert_eq!(t["go"], "go version go1.25.0 linux/amd64");
        // On PATH but silent: present, version unknown.
        assert_eq!(t["jq"], "unknown");
        assert_eq!(t["node"], "missing");
        assert_eq!(t["cosign"], "missing");
        // A missing tool is never executed.
        assert!(
            !exec
                .calls
                .lock()
                .unwrap()
                .iter()
                .any(|c| c.starts_with("node "))
        );
    }

    #[test]
    fn the_tools_probe_is_cached_for_a_minute() {
        let exec = FakeExec {
            calls: Mutex::default(),
        };
        let cache = ToolsCache::default();
        let first = cache.get(&exec, 1000).unwrap();
        let n = exec.calls.lock().unwrap().len();
        assert_eq!(cache.get(&exec, 1059).unwrap(), first);
        assert_eq!(exec.calls.lock().unwrap().len(), n);
        cache.get(&exec, 1060).unwrap();
        assert!(exec.calls.lock().unwrap().len() > n);
    }

    #[test]
    fn load_per_cpu_is_permille_of_usable_cpus() {
        let mut h = linux();
        assert_eq!(load_per_cpu_pm(&h), None);
        h.files
            .insert("/proc/loadavg", "93.40 78.56 69.31 90/3277 3570264\n");
        assert_eq!(load_per_cpu_pm(&h), Some(5838));
        assert_eq!(env_facts(&h, 1).load_per_cpu_pm, Some(5838));
        h.files.insert("/proc/loadavg", "garbage");
        assert_eq!(load_per_cpu_pm(&h), None);
    }

    #[test]
    fn runnable_threads_counts_r_tasks_of_every_process_and_nothing_else() {
        let proc_root = tempfile::tempdir().unwrap();
        let task = |pid: &str, tid: &str, stat: &str| {
            let dir = proc_root.path().join(pid).join("task").join(tid);
            std::fs::create_dir_all(&dir).unwrap();
            std::fs::write(dir.join("stat"), stat).unwrap();
        };
        assert_eq!(runnable_threads(proc_root.path()), None);
        // A command with spaces and a parenthesis does not shift the state.
        task("10", "10", "10 (rustc) R 1 10 10 0 -1");
        task("10", "11", "11 (rustc) R 1 10 10 0 -1");
        task("10", "12", "12 (rustc) S 1 10 10 0 -1");
        task("20", "20", "20 (cargo (x) R) S 1 20 20 0 -1");
        task("30", "30", "30 (ld) D 1 30 30 0 -1");
        task("40", "40", "40 (sh) R 1 40 40 0 -1");
        std::fs::create_dir_all(proc_root.path().join("self-not-a-pid")).unwrap();
        std::fs::write(
            proc_root.path().join("loadavg"),
            "70.60 68.38 67.56 44/3159 1",
        )
        .unwrap();
        assert_eq!(runnable_threads(proc_root.path()), Some(3));
        assert_eq!(task_state("1 (a) b) Z 0"), Some('Z'));
        assert_eq!(task_state("garbage"), None);
    }

    #[test]
    fn psi_is_the_higher_of_host_and_cgroup_pressure() {
        let mut h = linux();
        h.files.insert(
            "/proc/pressure/cpu",
            "some avg10=12.34 avg60=1.00 avg300=1.00 total=1\nfull avg10=0.00\n",
        );
        assert_eq!(cpu_psi_pm(&h), Some(123));
        h.files.insert(
            "/sys/fs/cgroup/cpu.pressure",
            "some avg10=45.60 avg60=1.00 avg300=1.00 total=1\n",
        );
        assert_eq!(cpu_psi_pm(&h), Some(456));
        assert_eq!(cpu_psi_pm(&linux()), None);
        assert_eq!(parse_psi_some_avg10_pm("full avg10=5.00\n"), None);
        assert_eq!(
            parse_psi_some_avg10_pm("some avg10=100.00 avg60=0\n"),
            Some(1000)
        );
    }

    #[test]
    fn memory_pressure_is_the_higher_of_the_drone_and_its_cgroup() {
        let mut h = linux();
        assert_eq!(env_facts(&h, 7).mem_psi_some_avg10_pm, None);
        h.files
            .insert("/proc/pressure/memory", "some avg10=0.00 avg60=0\n");
        h.files.insert(
            "/sys/fs/cgroup/memory.pressure",
            "some avg10=6.18 avg60=3.11 avg300=3.44 total=1\nfull avg10=3.38\n",
        );
        let f = env_facts(&h, 7);
        assert_eq!(f.mem_psi_some_avg10_pm, Some(62));
        assert_eq!((f.host_mem_available_mib, f.host_key), (None, None));
    }

    #[test]
    fn headroom_is_the_least_room_any_limited_cgroup_ancestor_leaves() {
        let gib = |n: u64| n * 1024 * 1024 * 1024;
        let mut h = linux();
        assert_eq!(cgroup_headroom_mib(&h), None);
        h.files
            .insert("/proc/self/cgroup", "0::/build.slice/borg-drone.service\n");
        // No ancestor sets a limit: unknown, not zero.
        h.files.insert(
            "/sys/fs/cgroup/build.slice/borg-drone.service/memory.max",
            "max\n",
        );
        assert_eq!(cgroup_headroom_mib(&h), None);
        // The shared slice: 35 GiB cap, 26 GiB in use of which 2 GiB is
        // inactive file cache, so 11 GiB of room.
        let cap = gib(35).to_string().leak();
        let used = gib(26).to_string().leak();
        let inactive = format!("active_file 1\ninactive_file {}\n", gib(2)).leak();
        h.files.insert("/sys/fs/cgroup/build.slice/memory.max", cap);
        h.files
            .insert("/sys/fs/cgroup/build.slice/memory.current", used);
        h.files
            .insert("/sys/fs/cgroup/build.slice/memory.stat", inactive);
        assert_eq!(cgroup_headroom_mib(&h), Some(11 * 1024));
        assert_eq!(env_facts(&h, 1).mem_headroom_mib, Some(11 * 1024));
        // A tighter limit lower down wins.
        let leaf_cap = gib(20).to_string().leak();
        let leaf_used = gib(12).to_string().leak();
        h.files.insert(
            "/sys/fs/cgroup/build.slice/borg-drone.service/memory.max",
            leaf_cap,
        );
        h.files.insert(
            "/sys/fs/cgroup/build.slice/borg-drone.service/memory.current",
            leaf_used,
        );
        assert_eq!(cgroup_headroom_mib(&h), Some(8 * 1024));
        // A container's own root limit counts too.
        let mut c = linux();
        c.files.insert("/proc/self/cgroup", "0::/\n");
        c.files
            .insert("/sys/fs/cgroup/memory.max", gib(16).to_string().leak());
        c.files
            .insert("/sys/fs/cgroup/memory.current", gib(4).to_string().leak());
        assert_eq!(cgroup_headroom_mib(&c), Some(12 * 1024));
    }

    const MEMINFO_28G: &str = "MemTotal:       29360128 kB\nMemFree: 1 kB\n";

    #[test]
    fn detects_wsl_from_interop_or_kernel_string() {
        let mut h = linux();
        h.files.insert("/proc/sys/fs/binfmt_misc/WSLInterop", "");
        assert_eq!(host_kind(&h), HostKind::Wsl);

        let mut h = linux();
        h.files.insert(
            "/proc/version",
            "Linux version 5.15.0-microsoft-standard-WSL2",
        );
        assert_eq!(host_kind(&h), HostKind::Wsl);
    }

    #[test]
    fn detects_lxc_from_systemd_or_init_environ() {
        let mut h = linux();
        h.files.insert("/run/systemd/container", "lxc\n");
        assert_eq!(host_kind(&h), HostKind::Lxc);

        let mut h = linux();
        h.files
            .insert("/proc/1/environ", "PATH=/bin\0container=lxc\0TERM=linux\0");
        assert_eq!(host_kind(&h), HostKind::Lxc);
    }

    #[test]
    fn detects_vm_from_dmi_or_hypervisor_flag() {
        let mut h = linux();
        h.files.insert("/sys/class/dmi/id/sys_vendor", "QEMU\n");
        assert_eq!(host_kind(&h), HostKind::Vm);

        let mut h = linux();
        h.files.insert(
            "/proc/cpuinfo",
            "processor : 0\nflags : fpu vme hypervisor lm\n",
        );
        assert_eq!(host_kind(&h), HostKind::Vm);
    }

    #[test]
    fn detects_macos_vm_and_bare() {
        let mut h = FakeHost {
            os: "macos",
            cpus: Some(8),
            ..FakeHost::default()
        };
        assert_eq!(host_kind(&h), HostKind::Bare);
        h.commands.insert("sysctl", "1");
        assert_eq!(host_kind(&h), HostKind::Vm);
    }

    #[test]
    fn bare_metal_is_the_fallback_and_wsl_wins_over_vm() {
        assert_eq!(host_kind(&linux()), HostKind::Bare);

        let mut h = linux();
        h.files.insert("/run/WSL", "");
        h.files.insert("/proc/cpuinfo", "flags : hypervisor\n");
        assert_eq!(host_kind(&h), HostKind::Wsl);
    }

    #[test]
    fn memory_comes_from_meminfo() {
        let mut h = linux();
        h.files.insert("/proc/meminfo", MEMINFO_28G);
        assert_eq!(mem_mib(&h), Some(28672));
    }

    #[test]
    fn cgroup_limit_clamps_memory_but_max_does_not() {
        let mut h = linux();
        h.files.insert("/proc/meminfo", MEMINFO_28G);
        h.files.insert("/sys/fs/cgroup/memory.max", "8589934592\n");
        assert_eq!(mem_mib(&h), Some(8192));

        h.files.insert("/sys/fs/cgroup/memory.max", "max\n");
        assert_eq!(mem_mib(&h), Some(28672));
    }

    #[test]
    fn macos_memory_comes_from_sysctl() {
        let mut h = FakeHost {
            os: "macos",
            cpus: Some(8),
            ..FakeHost::default()
        };
        h.commands.insert("sysctl", "17179869184");
        assert_eq!(mem_mib(&h), Some(16384));
    }

    /// `vm_stat` on a 128 GiB Apple Silicon Mac (16 KiB pages).
    const VM_STAT: &str = "Mach Virtual Memory Statistics: (page size of 16384 bytes)\n\
        Pages free:                                   879946.\n\
        Pages active:                                3048311.\n\
        Pages inactive:                              2985008.\n\
        Pages speculative:                             61022.\n\
        Pages wired down:                             515200.\n\
        Pages purgeable:                               16666.\n";

    fn macos() -> FakeHost {
        FakeHost {
            os: "macos",
            cpus: Some(16),
            ..FakeHost::default()
        }
    }

    #[test]
    fn macos_reports_load_available_memory_and_pressure_without_procfs() {
        let mut h = macos();
        h.commands.insert("vm.loadavg", "{ 57.25 72.90 71.38 }");
        h.commands.insert("vm_stat", VM_STAT);
        h.commands
            .insert("kern.memorystatus_vm_pressure_level", "2");
        let facts = env_facts(&h, 7);
        // 57.25 runnable over 16 CPUs.
        assert_eq!(facts.load_per_cpu_pm, Some(3578));
        // (879946 + 2985008 + 61022) pages of 16 KiB.
        assert_eq!(facts.mem_available_mib, Some(61343));
        assert_eq!(facts.mem_psi_some_avg10_pm, Some(MACOS_PRESSURE_WARNING_PM));
        // No PSI on macOS: admission falls back to the load estimate.
        assert_eq!(facts.cpu_psi_some_avg10_pm, None);
    }

    #[test]
    fn macos_pressure_levels_map_onto_the_psi_scale() {
        let level = |v: &'static str| {
            let mut h = macos();
            h.commands.insert("kern.memorystatus_vm_pressure_level", v);
            mem_psi_pm(&h)
        };
        assert_eq!(level("1"), Some(0));
        assert_eq!(level("2\n"), Some(150));
        assert_eq!(level("4"), Some(1000));
        // An unknown level is "not measured", never "fine".
        assert_eq!(level("3"), None);
        assert_eq!(mem_psi_pm(&macos()), None);
    }

    #[test]
    fn an_unreadable_vm_stat_is_not_measured_rather_than_zero() {
        assert_eq!(parse_vm_stat_available_mib(""), None);
        assert_eq!(
            parse_vm_stat_available_mib("Mach Virtual Memory Statistics:\nPages free: 1.\n"),
            None
        );
        // A count missing from the output leaves the whole reading unknown.
        let partial = VM_STAT.replace("Pages speculative", "Pages guessed");
        assert_eq!(parse_vm_stat_available_mib(&partial), None);
        let mut h = macos();
        h.commands.insert("vm_stat", "garbage");
        assert_eq!(mem_available_mib(&h), None);
        assert_eq!(load_per_cpu_pm(&h), None);
    }

    #[test]
    fn free_disk_parses_posix_df() {
        let mut h = linux();
        h.commands.insert(
            "df",
            "Filesystem 1024-blocks Used Available Capacity Mounted on\n/dev/sda1 100000000 1000000 52428800 2% /",
        );
        assert_eq!(free_disk_mib_at(&h, Path::new("/")), Some(51200));
    }

    #[test]
    fn probe_assembles_capacity_and_degrades_per_field() {
        let mut h = linux();
        h.files.insert("/proc/meminfo", MEMINFO_28G);
        h.files.insert("/proc/sys/kernel/hostname", "host-a\n");
        h.commands.insert("docker", "27.0.1");
        h.commands.insert("git", "git version 2.45.0");

        let c = probe(&h);
        assert_eq!(c.hostname, "host-a");
        assert_eq!((c.vcpu, c.mem_mib), (16, 28672));
        assert!(c.docker_usable);
        assert_eq!(c.git_version.as_deref(), Some("git version 2.45.0"));
        assert_eq!(c.mise_version, None);
        assert_eq!(c.free_disk_mib, None);
        assert_eq!(c.kind, HostKind::Bare);
    }

    #[test]
    fn probe_of_an_empty_host_still_reports_something() {
        let c = probe(&FakeHost {
            os: "linux",
            ..FakeHost::default()
        });
        assert_eq!((c.hostname.as_str(), c.vcpu, c.mem_mib), ("unknown", 1, 0));
        assert!(!c.docker_usable);
    }

    #[test]
    fn capacity_serializes_as_json() {
        let c = probe(&linux());
        let v: serde_json::Value = serde_json::to_value(&c).unwrap();
        assert_eq!(v["kind"], "bare");
        assert_eq!(v["vcpu"], 16);
    }
}
