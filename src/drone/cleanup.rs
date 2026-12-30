//! Unconditional per-lease cleanup: the work directory (with its `_diag`) and
//! the job's docker containers, networks and volumes. Tool caches live outside
//! the work root and are never touched.
//!
//! Docker removal is conservative because other workloads share some hosts: a
//! resource is removed only after `docker inspect` confirms it belongs to the
//! lease (label or exact name prefix). There is no global prune.
//!
//! Container jobs leave root-owned files in their slot (`_work/_tool/node`,
//! `_work/_temp/<uuid>`, `_work/.pnpm-store`) that the job user cannot
//! delete. On 2026-12-01 that fouled all 16 slots of build-heavy-1 and
//! gha-heavy-pve50-1 and 8 of 11 on build-medium-1 for about eight hours
//! while 150 jobs queued. A directory the job user cannot remove is fouled,
//! and the retry beside the heartbeats ([`RootRemover`]) empties it as root
//! in a container so the job user can remove what is left.

use std::collections::BTreeMap;
use std::io;
use std::path::{Path, PathBuf};
use std::sync::{Arc, Mutex};
use std::time::{Duration, Instant};

use sha2::{Digest, Sha256};

use crate::drone::exec::{Exec, Output};
use crate::drone::fsops::FsOps;

/// Label that marks a resource as belonging to a lease.
pub const LEASE_LABEL: &str = "borg.lease";
const COMPOSE_PROJECT_LABEL: &str = "com.docker.compose.project";
const PREFIX: &str = "borg-";

/// Lease ids come from the queen; accept only a filesystem- and docker-safe
/// alphabet before using one in a path or a docker filter.
pub fn valid_lease_id(id: &str) -> bool {
    !id.is_empty()
        && id.len() <= 64
        && id
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || b == b'-' || b == b'_')
}

/// The name prefix jobs should give their docker resources (also exported as
/// `COMPOSE_PROJECT_NAME`).
pub fn docker_prefix(lease_id: &str) -> String {
    format!("{PREFIX}{lease_id}")
}

/// Which resources a cleanup may remove.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum Scope<'a> {
    /// Resources of one lease.
    Lease(&'a str),
    /// Resources of any borg lease (startup sweep after a crash).
    AnyLease,
}

fn is_hex12(s: &str) -> bool {
    s.len() == 12
        && s.bytes()
            .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
}

/// `name` is `prefix` itself or `prefix` followed by `-` or `_`.
fn name_has_prefix(name: &str, prefix: &str) -> bool {
    name.strip_prefix(prefix)
        .is_some_and(|rest| rest.is_empty() || rest.starts_with('-') || rest.starts_with('_'))
}

pub(crate) fn belongs(scope: Scope<'_>, name: &str, labels: &BTreeMap<String, String>) -> bool {
    match scope {
        Scope::Lease(id) => {
            let prefix = docker_prefix(id);
            labels.get(LEASE_LABEL).is_some_and(|v| v == id)
                || labels
                    .get(COMPOSE_PROJECT_LABEL)
                    .is_some_and(|p| *p == prefix)
                || name_has_prefix(name, &prefix)
        }
        Scope::AnyLease => {
            let project_ok = labels
                .get(COMPOSE_PROJECT_LABEL)
                .and_then(|p| p.strip_prefix(PREFIX))
                .is_some_and(is_hex12);
            let name_ok = name.strip_prefix(PREFIX).is_some_and(|rest| {
                rest.get(..12).is_some_and(is_hex12)
                    && rest
                        .get(12..)
                        .is_some_and(|tail| tail.is_empty() || tail.starts_with(['-', '_']))
            });
            labels.contains_key(LEASE_LABEL) || project_ok || name_ok
        }
    }
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
enum Kind {
    Container,
    Network,
    Volume,
}

impl Kind {
    fn list_args(self) -> &'static [&'static str] {
        match self {
            Self::Container => &["ps", "-aq"],
            Self::Network => &["network", "ls", "-q", "--no-trunc"],
            Self::Volume => &["volume", "ls", "-q"],
        }
    }

    fn inspect_args(self) -> (&'static [&'static str], &'static str) {
        match self {
            Self::Container => (&["inspect"], "{{.Name}}\t{{json .Config.Labels}}"),
            Self::Network => (&["network", "inspect"], "{{.Name}}\t{{json .Labels}}"),
            Self::Volume => (&["volume", "inspect"], "{{.Name}}\t{{json .Labels}}"),
        }
    }

    fn remove_args(self) -> &'static [&'static str] {
        match self {
            Self::Container => &["rm", "-f", "-v"],
            Self::Network => &["network", "rm"],
            Self::Volume => &["volume", "rm", "-f"],
        }
    }
}

/// What a docker cleanup did.
#[derive(Debug, Default, PartialEq, Eq)]
pub struct DockerReport {
    pub removed: Vec<String>,
    /// Listed by a filter but not provably ours, so left alone.
    pub skipped: Vec<String>,
    pub errors: Vec<String>,
}

fn filters(scope: Scope<'_>) -> Vec<String> {
    match scope {
        Scope::Lease(id) => {
            let prefix = docker_prefix(id);
            vec![
                format!("label={LEASE_LABEL}={id}"),
                format!("label={COMPOSE_PROJECT_LABEL}={prefix}"),
                format!("name={prefix}"),
            ]
        }
        Scope::AnyLease => vec![format!("label={LEASE_LABEL}"), format!("name={PREFIX}")],
    }
}

fn parse_inspect(line: &str) -> Option<(String, BTreeMap<String, String>)> {
    let (name, labels) = line.split_once('\t')?;
    let labels: Option<BTreeMap<String, String>> = serde_json::from_str(labels.trim()).ok()?;
    Some((
        name.trim_start_matches('/').to_owned(),
        labels.unwrap_or_default(),
    ))
}

/// Remove the docker containers, networks and volumes of `scope`.
pub fn cleanup_docker(exec: &dyn Exec, docker: &str, scope: Scope<'_>) -> DockerReport {
    let mut report = DockerReport::default();
    if let Scope::Lease(id) = scope
        && !valid_lease_id(id)
    {
        report
            .errors
            .push(format!("refusing unsafe lease id {id:?}"));
        return report;
    }
    for kind in [Kind::Container, Kind::Network, Kind::Volume] {
        let mut candidates: Vec<String> = Vec::new();
        for filter in filters(scope) {
            let mut args: Vec<&str> = kind.list_args().to_vec();
            args.extend(["--filter", &filter]);
            match exec.run(docker, &args) {
                Ok(out) if out.success => {
                    for id in out.stdout.lines().map(str::trim).filter(|l| !l.is_empty()) {
                        if !candidates.iter().any(|c| c == id) {
                            candidates.push(id.to_owned());
                        }
                    }
                }
                Ok(_) => report.errors.push(format!("failed to list {kind:?}")),
                Err(e) => {
                    report.errors.push(format!("{docker}: {e}"));
                    return report;
                }
            }
        }
        for id in candidates {
            let (inspect, format) = kind.inspect_args();
            let mut args: Vec<&str> = inspect.to_vec();
            args.extend(["--format", format, &id]);
            let owned = match exec.run(docker, &args) {
                Ok(out) if out.success => {
                    parse_inspect(&out.stdout).is_some_and(|(n, l)| belongs(scope, &n, &l))
                }
                _ => false,
            };
            if !owned {
                report.skipped.push(id);
                continue;
            }
            let mut args: Vec<&str> = kind.remove_args().to_vec();
            args.push(&id);
            match exec.run(docker, &args) {
                Ok(out) if out.success => report.removed.push(id),
                Ok(_) => report.errors.push(format!("failed to remove {id}")),
                Err(e) => report.errors.push(format!("{docker}: {e}")),
            }
        }
    }
    report
}

/// How long one removal as root may take before its container is killed.
const ROOT_REMOVE_LIMIT: Duration = Duration::from_secs(300);
/// How long a pull of the cleanup image may take.
const IMAGE_PULL_LIMIT: Duration = Duration::from_secs(180);
/// How long after a failed pull the next one is tried: retries run on every
/// heartbeat, and registries count failed pulls too.
const IMAGE_PULL_RETRY: Duration = Duration::from_secs(600);
/// Seconds a docker query or `docker rm` may take (`timeout <secs> docker`).
const DOCKER_QUERY_SECS: &str = "30";
const DOCKER_RM_SECS: &str = "60";
/// Where the work root is mounted in the removal container.
const ROOT_REMOVE_MOUNT: &str = "/work";
/// Label on every removal container: `<work root key>.<directory name>`.
const ROOT_REMOVE_LABEL: &str = "borg.slot-rm";
/// The multi-platform index of `busybox:1.37` (1.37.0-glibc) as Docker Hub
/// served it on 2026-12-01. The cleanup image is run only as this content.
/// To update, pull the tag from Docker Hub and copy its `RepoDigests` entry.
const CLEANUP_IMAGE_DIGEST: &str =
    "sha256:a7dbc319b1438115a207e11930dc4bb3e643dcb3ec0bdd694bb36cd8fad289ec";

/// What the removal container runs. `$1` is the device and inode of the work
/// root the drone checked, `$2` the directory to empty. Once `cd` has entered
/// the mount, `.` is one directory whatever happens to paths afterwards, and
/// nothing is deleted unless it is the directory the drone opened. `find`
/// does not follow `$2` or anything under it when it is a symlink.
const ROOT_REMOVE_SCRIPT: &str = r#"cd /work || exit 70
[ "$(stat -c %d:%i .)" = "$1" ] || exit 71
exec find "./$2" -xdev -mindepth 1 -delete"#;
/// What the removal container runs for a volume, which Docker mounts by name.
const VOLUME_EMPTY_SCRIPT: &str = "cd /work && exec find . -xdev -mindepth 1 -delete";

fn is_sha256(s: &str) -> bool {
    s.strip_prefix("sha256:").is_some_and(|hex| {
        hex.len() == 64
            && hex
                .bytes()
                .all(|b| b.is_ascii_digit() || (b'a'..=b'f').contains(&b))
    })
}

/// The cleanup image as `(reference, digest)`. A probe image the operator
/// pinned by digest is used as it is; otherwise it is the probe image's
/// repository (so a registry mirror keeps working) at the digest pinned
/// here. A tag is never trusted: jobs share the Docker image store and can
/// point `busybox:1.37` at an image of their own.
fn cleanup_image(probe_image: &str) -> (String, String) {
    if let Some((_, digest)) = probe_image.rsplit_once('@')
        && is_sha256(digest)
    {
        return (probe_image.to_owned(), digest.to_owned());
    }
    let repository = probe_image.split('@').next().unwrap_or(probe_image);
    // A tag is the part after a colon in the last path segment; a colon
    // before that is a registry port.
    let repository = match repository.rsplit_once(':') {
        Some((repo, tag)) if !tag.contains('/') => repo,
        _ => repository,
    };
    (
        format!("{repository}@{CLEANUP_IMAGE_DIGEST}"),
        CLEANUP_IMAGE_DIGEST.to_owned(),
    )
}

/// Whether only root can change what `stat` describes.
fn root_only(stat: &rustix::fs::Stat) -> bool {
    use rustix::fs::Mode;
    stat.st_uid == 0 && !Mode::from_raw_mode(stat.st_mode).intersects(Mode::WGRP | Mode::WOTH)
}

/// Open the directory at `path` and return it with its `device:inode`.
///
/// The job user owns the work root and, as installed, its parent, so it can
/// swap either for a symlink to any host directory, and Docker follows a
/// symlink at a mount source. Every component is therefore opened relative
/// to the one before it and never through a symlink, except a symlink in a
/// directory that only root can change all the way down from `/` (an
/// operator's `/var/lib/borg-job -> /mnt/disk/borg-job`). What comes back is
/// a directory that sat at `path` as a real directory, not somewhere a job
/// pointed it at. The descriptor keeps the inode from being reused while the
/// caller holds it.
fn open_work_root(path: &Path) -> Result<(std::os::fd::OwnedFd, String), String> {
    use rustix::fs::{AtFlags, FileType, Mode, OFlags, fstat, open, openat, readlinkat, statat};
    use std::path::Component;

    let refuse = |why: String| format!("work root {}: {why}", path.display());
    let sys = |what: &Path, e: rustix::io::Errno| {
        format!("work root {}: {}: {e}", path.display(), what.display())
    };
    // `O_PATH` needs search permission only, as a path walk does.
    #[cfg(target_os = "linux")]
    let flags = OFlags::PATH | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;
    #[cfg(not(target_os = "linux"))]
    let flags = OFlags::RDONLY | OFlags::DIRECTORY | OFlags::NOFOLLOW | OFlags::CLOEXEC;

    let mut todo = path.to_path_buf();
    // Each pass walks `todo` from `/`; a trusted symlink starts another.
    for _ in 0..16 {
        if !todo.is_absolute() {
            return Err(refuse("is not absolute".to_owned()));
        }
        let mut walked = PathBuf::from("/");
        let mut dir = open("/", flags, Mode::empty()).map_err(|e| sys(&walked, e))?;
        let mut stat = fstat(&dir).map_err(|e| sys(&walked, e))?;
        let mut trusted = root_only(&stat);
        let mut rest = todo.components().peekable();
        let mut link: Option<PathBuf> = None;
        while let Some(component) = rest.next() {
            let name = match component {
                Component::RootDir | Component::CurDir => continue,
                Component::Normal(name) => name,
                Component::ParentDir | Component::Prefix(_) => {
                    return Err(refuse(format!("{} has a `..`", todo.display())));
                }
            };
            let at = walked.join(name);
            let seen = statat(&dir, name, AtFlags::SYMLINK_NOFOLLOW).map_err(|e| sys(&at, e))?;
            match FileType::from_raw_mode(seen.st_mode) {
                FileType::Directory => {
                    let next = openat(&dir, name, flags, Mode::empty()).map_err(|e| sys(&at, e))?;
                    let opened = fstat(&next).map_err(|e| sys(&at, e))?;
                    if (opened.st_dev, opened.st_ino) != (seen.st_dev, seen.st_ino) {
                        return Err(refuse(format!(
                            "{} changed while it was checked",
                            at.display()
                        )));
                    }
                    trusted &= root_only(&opened);
                    (dir, stat, walked) = (next, opened, at);
                }
                FileType::Symlink if trusted => {
                    let target = readlinkat(&dir, name, Vec::new()).map_err(|e| sys(&at, e))?;
                    let target = PathBuf::from(target.to_string_lossy().into_owned());
                    // `walked` holds no symlink, so `..` in a relative
                    // target is resolved by the next pass refusing it.
                    let mut next = walked.join(target);
                    next.extend(rest.by_ref());
                    link = Some(next);
                    break;
                }
                FileType::Symlink => {
                    return Err(refuse(format!(
                        "{} is a symlink in a directory the job user can change; \
                         refusing to follow it as root",
                        at.display()
                    )));
                }
                _ => return Err(refuse(format!("{} is not a directory", at.display()))),
            }
        }
        match link {
            Some(next) => todo = next,
            None => return Ok((dir, format!("{}:{}", stat.st_dev, stat.st_ino))),
        }
    }
    Err(refuse("too many symlinks".to_owned()))
}

/// Deletes what the job user cannot, as root in a container: the drone has
/// no root of its own, and the Docker daemon it already drives does.
///
/// **Which directory.** The container gets the whole work root, not the
/// directory to empty, and deletes nothing unless the directory it was given
/// is the one the drone opened (`open_work_root`, `ROOT_REMOVE_SCRIPT`):
/// a job that swaps the work root or its parent for a symlink between the
/// drone's check and Docker's mount gets a container that exits. Inside the
/// container `find` never follows a symlink, and a symlink that leads out of
/// the mount ends in the container's own read-only filesystem.
///
/// **Which image.** Jobs share the Docker image store and can retag, load
/// and delete images through their endpoint, so a tag proves nothing. The
/// image is named by digest (`cleanup_image`), pulled by that digest when
/// it is missing, accepted only when Docker reports that digest for it, and
/// run by its image id. A drone that has run one id refuses another.
///
/// **Other filesystems.** Nothing on another filesystem is deleted. The
/// mount is not recursive (`bind-recursive=disabled`, Docker 25 or newer), so
/// a filesystem mounted inside a slot is not in the container at all: `find`
/// sees the empty directory under it and removes that, which detaches the
/// stale mount on the host and leaves its contents alone. `-xdev` alone does
/// not do this: busybox ignores it under `-delete` and emptied a tmpfs
/// mounted in a slot when this was tried with a recursive mount.
///
/// **The container.** It is killed after `ROOT_REMOVE_LIMIT`. A removal
/// counts only when no removal container for the directory is left: one that
/// outlived its client would go on deleting under the next lease.
pub struct RootRemover {
    exec: Arc<dyn Exec>,
    docker: String,
    /// `repository@sha256:...`
    image: String,
    digest: String,
    /// The image id this drone has run as the cleanup image.
    image_id: Mutex<Option<String>>,
    failed_pull: Mutex<Option<Instant>>,
}

impl RootRemover {
    /// `probe_image` is `host_invariants.probe_image`; see `cleanup_image`.
    pub fn new(exec: Arc<dyn Exec>, docker: &str, probe_image: &str) -> Self {
        let (image, digest) = cleanup_image(probe_image);
        Self {
            exec,
            docker: docker.to_owned(),
            image,
            digest,
            image_id: Mutex::new(None),
            failed_pull: Mutex::new(None),
        }
    }

    /// `timeout <secs> docker <args>`: a docker client that hangs on its
    /// daemon must not hold a slot's cleanup forever.
    fn docker(&self, secs: &str, args: &[&str]) -> Result<Output, String> {
        let mut full = vec![secs, self.docker.as_str()];
        full.extend(args);
        self.exec
            .run("timeout", &full)
            .map_err(|e| format!("could not run `timeout {secs} {}`: {e}", self.docker))
    }

    /// The id of the local image named by the pinned digest. `Ok(None)` when
    /// there is none; `Err` when Docker's answer does not carry the digest.
    fn local_image(&self) -> Result<Option<String>, String> {
        let out = self.docker(
            DOCKER_QUERY_SECS,
            &[
                "image",
                "inspect",
                "--format",
                "{{.Id}}\t{{json .RepoDigests}}",
                &self.image,
            ],
        )?;
        if !out.success {
            return Ok(None);
        }
        let (id, digests) = out.stdout.trim().split_once('\t').unwrap_or_default();
        let digests: Vec<String> = serde_json::from_str(digests).unwrap_or_default();
        // The containerd image store reports the digest as the id; the
        // classic store reports it in `RepoDigests`, which only a verified
        // pull or push writes.
        let carries = id == self.digest
            || digests
                .iter()
                .any(|d| d.rsplit_once('@').is_some_and(|(_, d)| d == self.digest));
        if !is_sha256(id) || !carries {
            return Err(format!(
                "the local image {} has id {id:?} and digests {digests:?}, not {}; \
                 refusing to run it as root",
                self.image, self.digest
            ));
        }
        Ok(Some(id.to_owned()))
    }

    /// The image id to run: the pinned digest's, pulled by digest when it is
    /// not on the host, and the same one this drone ran before.
    fn trusted_image(&self) -> Result<String, String> {
        let id = match self.local_image()? {
            Some(id) => id,
            None => {
                self.pull()?;
                self.local_image()?
                    .ok_or_else(|| format!("{} is not on this host after a pull", self.image))?
            }
        };
        let mut ran = self
            .image_id
            .lock()
            .map_err(|_| "cleanup image state is poisoned".to_owned())?;
        match ran.as_deref() {
            Some(before) if before != id => Err(format!(
                "the cleanup image {} had id {before} and now has {id}; refusing to run it \
                 as root until the drone restarts",
                self.image
            )),
            _ => {
                *ran = Some(id.clone());
                Ok(id)
            }
        }
    }

    /// Pull by digest, which Docker verifies against the content.
    fn pull(&self) -> Result<(), String> {
        let mut failed = self
            .failed_pull
            .lock()
            .map_err(|_| "cleanup image state is poisoned".to_owned())?;
        if let Some(at) = *failed
            && at.elapsed() < IMAGE_PULL_RETRY
        {
            return Err(format!(
                "image {} is not on this host and its last pull failed; the next is tried \
                 {}s after it (or run `{} pull {}`)",
                self.image,
                IMAGE_PULL_RETRY.as_secs(),
                self.docker,
                self.image
            ));
        }
        let pulled = self.exec.run_timed(
            &self.docker,
            &["pull", "--quiet", &self.image],
            IMAGE_PULL_LIMIT,
        );
        match pulled {
            Ok(out) if out.success => {
                *failed = None;
                Ok(())
            }
            other => {
                *failed = Some(Instant::now());
                Err(format!(
                    "image {} is not on this host and `{} pull` of it failed{}; a host \
                     without Docker Hub access needs host_invariants.probe_image set to a \
                     mirror repository",
                    self.image,
                    self.docker,
                    other.err().map(|e| format!(": {e}")).unwrap_or_default()
                ))
            }
        }
    }

    /// The containers carrying `label`; `Ok(None)` when Docker cannot be run
    /// at all (no `timeout` or no docker binary), so this drone started none.
    fn listed(&self, label: &str) -> Result<Option<Vec<String>>, String> {
        let filter = format!("label={label}");
        let listed = self.exec.run_diagnosed(
            "timeout",
            &[
                DOCKER_QUERY_SECS,
                &self.docker,
                "ps",
                "-aq",
                "--no-trunc",
                "--filter",
                &filter,
            ],
        );
        match listed {
            Err(e) if e.kind() == io::ErrorKind::NotFound => Ok(None),
            Err(e) => Err(format!("could not run `timeout`: {e}")),
            Ok(d) if d.output.success => Ok(Some(
                d.output
                    .stdout
                    .split_whitespace()
                    .map(str::to_owned)
                    .collect(),
            )),
            // `timeout` could not find or execute the docker binary.
            Ok(d) if matches!(d.code, Some(126 | 127)) => Ok(None),
            Ok(d) => Err(format!(
                "`{} ps` failed or did not answer within {DOCKER_QUERY_SECS}s{}",
                self.docker,
                d.stderr
                    .lines()
                    .next()
                    .map(|l| format!(": {l}"))
                    .unwrap_or_default()
            )),
        }
    }

    /// Remove every removal container carrying `label`. `Ok` only when a
    /// listing afterwards shows none. A removal counts only then: a
    /// container that outlived its client would go on deleting under the
    /// next lease in the slot.
    fn none_left(&self, label: &str) -> Result<(), String> {
        let Some(ids) = self.listed(label)? else {
            return Ok(());
        };
        if ids.is_empty() {
            return Ok(());
        }
        let mut args = vec!["rm", "-f", "-v"];
        args.extend(ids.iter().map(String::as_str));
        let removed = self.docker(DOCKER_RM_SECS, &args)?;
        let left = self.listed(label)?.unwrap_or_default();
        if left.is_empty() {
            return Ok(());
        }
        Err(format!(
            "removal container {} is still there after `{} rm -f` ({}); it may still be deleting",
            left.join(" "),
            self.docker,
            if removed.success {
                "which reported success"
            } else {
                "which failed or timed out"
            }
        ))
    }

    /// Names this work root among the drones sharing a Docker daemon.
    fn root_key(work_root: &Path) -> String {
        hex::encode(&Sha256::digest(work_root.to_string_lossy().as_bytes())[..6])
    }

    fn dir_label(work_root: &Path, name: &str) -> String {
        format!("{ROOT_REMOVE_LABEL}={}.{name}", Self::root_key(work_root))
    }

    /// `Ok` when no removal container for `<work_root>/<name>` exists, after
    /// removing any there was. Until then the directory is not removed by
    /// anyone and its slot stays fouled.
    fn none_left_for(&self, work_root: &Path, name: &str) -> Result<(), String> {
        self.none_left(&Self::dir_label(work_root, name))
    }

    /// `Ok` when no removal container for any directory of `work_root`
    /// exists, after removing any a previous run of the drone left.
    pub fn none_left_under(&self, work_root: &Path) -> Result<(), String> {
        self.none_left(&format!(
            "{ROOT_REMOVE_LABEL}.root={}",
            Self::root_key(work_root)
        ))
    }

    /// Delete everything inside `<work_root>/<name>`, leaving the directory.
    /// `Err` says why it cannot be relied on: the container did not run to
    /// completion, or one could not be confirmed gone.
    fn empty_dir(&self, work_root: &Path, name: &str) -> Result<(), String> {
        if !valid_lease_id(name) {
            return Err(format!("refusing unsafe directory name {name:?}"));
        }
        // The path is one field of a comma-separated `--mount` value.
        let source = work_root
            .to_str()
            .filter(|s| !s.contains(','))
            .ok_or_else(|| {
                format!(
                    "work root {} cannot be a docker mount source",
                    work_root.display()
                )
            })?;
        // Held until the container is gone, so the inode it is compared
        // with cannot be freed and reused.
        let (_work_root, identity) = open_work_root(work_root)?;
        let image = self.trusted_image()?;
        let mount =
            format!("type=bind,source={source},target={ROOT_REMOVE_MOUNT},bind-recursive=disabled");
        let label = Self::dir_label(work_root, name);
        let root_label = format!("{ROOT_REMOVE_LABEL}.root={}", Self::root_key(work_root));
        let ran = self.run_removal(
            name,
            &[&label, &root_label],
            &mount,
            &image,
            &[ROOT_REMOVE_SCRIPT, "borg-slot-rm", &identity, name],
        )?;
        match ran {
            Ok(out) if out.success => Ok(()),
            Ok(_) => Err(format!(
                "the cleanup container ({}) failed: the work root was not the directory the \
                 drone checked, or Docker is older than 25 (no bind-recursive=disabled) or \
                 its root is not the host's root",
                self.image
            )),
            Err(e) => Err(format!("could not run {}: {e}", self.docker)),
        }
    }

    /// Delete everything inside a volume no container uses, leaving the
    /// volume. `docker volume rm` deletes the files while it holds the lock
    /// every volume needs, so removing a large database that way stopped
    /// every job on the host from starting a container for minutes. An empty
    /// volume goes at once. `Ok(false)`: out of time, with files left.
    pub(super) fn empty_volume(&self, name: &str) -> Result<bool, String> {
        // The name is one field of a comma-separated `--mount` value.
        if !name
            .bytes()
            .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'_' | b'.' | b'-'))
        {
            return Err(format!("refusing unsafe volume name {name:?}"));
        }
        let image = self.trusted_image()?;
        let mount = format!("type=volume,source={name},target={ROOT_REMOVE_MOUNT},volume-nocopy");
        let label = format!("{ROOT_REMOVE_LABEL}=volume.{name}");
        match self.run_removal("volume", &[&label], &mount, &image, &[VOLUME_EMPTY_SCRIPT])? {
            Ok(out) if out.success => Ok(true),
            Ok(_) => Err(format!("the cleanup container ({}) failed", self.image)),
            Err(e) if e.kind() == io::ErrorKind::TimedOut => Ok(false),
            Err(e) => Err(format!("could not run {}: {e}", self.docker)),
        }
    }

    /// Run `sh -c <command>` in a removal container over `mount`, and confirm
    /// that no container with the first label is left. The outer error says
    /// that one may be.
    fn run_removal(
        &self,
        name: &str,
        labels: &[&str],
        mount: &str,
        image: &str,
        command: &[&str],
    ) -> Result<io::Result<Output>, String> {
        // Not the `borg-` prefix lease cleanup lists.
        let container = format!("borg.slot-rm.{name}.{:016x}", rand::random::<u64>());
        let mut args = vec![
            "run",
            "--rm",
            "--pull=never",
            "--network=none",
            "--user=0:0",
            "--read-only",
            "--cap-drop=ALL",
            // Enter and unlink in directories of any owner and mode,
            // sticky ones included; nothing else.
            "--cap-add=DAC_OVERRIDE",
            "--cap-add=FOWNER",
            "--security-opt=no-new-privileges",
            "--name",
            &container,
        ];
        args.extend(labels.iter().flat_map(|l| ["--label", *l]));
        args.extend(["--mount", mount, "--entrypoint=sh", image, "-c"]);
        args.extend(command);
        let ran = self.exec.run_timed(&self.docker, &args, ROOT_REMOVE_LIMIT);
        // `run_timed` ends the docker client, not the container, and `--rm`
        // covers only a container that finished.
        if let Some(label) = labels.first() {
            self.none_left(label)?;
        }
        Ok(ran)
    }
}

/// Delete `<work_root>/<name>` (a symlink at that path is unlinked, never
/// followed). When the job user cannot, `root` empties the directory first.
/// Without `root`, or when Docker cannot do it either, the error says so and
/// the directory stays. Returns whether anything was there to remove.
pub fn remove_lease_dir(
    fs: &dyn FsOps,
    root: Option<&RootRemover>,
    work_root: &Path,
    name: &str,
) -> io::Result<bool> {
    if !valid_lease_id(name) {
        return Err(io::Error::new(
            io::ErrorKind::InvalidInput,
            "unsafe directory name",
        ));
    }
    let path = work_root.join(name);
    let meta = match std::fs::symlink_metadata(&path) {
        Ok(meta) => meta,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(false),
        Err(e) => return Err(e),
    };
    if let Some(root) = root {
        // Before anything is removed, by anyone: an earlier removal
        // container that outlived its client would still be deleting here
        // when the next lease takes the slot.
        root.none_left_for(work_root, name).map_err(|why| {
            io::Error::other(format!(
                "a removal container for it could not be confirmed gone: {why}"
            ))
        })?;
    }
    let first = match fs.remove_all(&path) {
        Ok(()) => return Ok(true),
        Err(e) => e,
    };
    // Only a real directory holds files of another owner. The job user's
    // `rm -rf` reports a bare failure, not a permission error, so any failed
    // removal of one is retried as root.
    let Some(root) = root.filter(|_| meta.is_dir()) else {
        return Err(first);
    };
    if let Err(why) = root.empty_dir(work_root, name) {
        // Nothing more is removed: a removal container that cannot be
        // confirmed gone may still be deleting here.
        return Err(io::Error::new(
            first.kind(),
            format!("{first}; removal as root through docker failed: {why}"),
        ));
    }
    fs.remove_all(&path).map(|()| true).map_err(|last| {
        io::Error::new(
            last.kind(),
            format!("{first}; emptied as root through docker, and still: {last}"),
        )
    })
}

/// What a sweep of the work root did.
#[derive(Debug, Default)]
pub struct Sweep {
    pub removed: Vec<String>,
    /// `(name, why)` for every entry still there.
    pub failed: Vec<(String, String)>,
}

/// Delete every lease directory under `work_root` (startup: the drone holds
/// no leases yet). An entry that cannot be removed does not stop the sweep.
/// Never as root: that can take minutes a slot, and a drone that has just
/// updated must heartbeat within the updater's health deadline. What is left
/// is fouled and removed as root by the retry beside the heartbeats.
pub fn sweep_work_root(fs: &dyn FsOps, work_root: &Path) -> io::Result<Sweep> {
    let mut sweep = Sweep::default();
    let entries = match std::fs::read_dir(work_root) {
        Ok(e) => e,
        Err(e) if e.kind() == io::ErrorKind::NotFound => return Ok(sweep),
        Err(e) => return Err(e),
    };
    for entry in entries {
        let name = entry?.file_name().to_string_lossy().into_owned();
        match remove_lease_dir(fs, None, work_root, &name) {
            Ok(true) => sweep.removed.push(name),
            Ok(false) => {}
            Err(e) => sweep.failed.push((name, e.to_string())),
        }
    }
    Ok(sweep)
}

#[cfg(test)]
pub(crate) mod testing {
    use std::collections::HashMap;
    use std::io;
    use std::sync::Mutex;

    use crate::drone::exec::{Diagnosed, Exec, Output};

    /// Scripted commands: key is the program plus space-joined args; any key
    /// not present is a successful command with empty output. `diagnosed`
    /// scripts `run_diagnosed` (exit code and stderr) and falls back to
    /// `script`.
    #[derive(Default)]
    pub struct FakeExec {
        pub script: Mutex<HashMap<String, Output>>,
        pub diagnosed: Mutex<HashMap<String, Diagnosed>>,
        pub calls: Mutex<Vec<String>>,
    }

    impl FakeExec {
        pub fn on(&self, key: &str, stdout: &str) {
            self.script.lock().unwrap().insert(
                key.to_owned(),
                Output {
                    success: true,
                    stdout: stdout.to_owned(),
                },
            );
        }
        pub fn fail(&self, key: &str) {
            self.script.lock().unwrap().insert(
                key.to_owned(),
                Output {
                    success: false,
                    stdout: String::new(),
                },
            );
        }
        pub fn calls(&self) -> Vec<String> {
            self.calls.lock().unwrap().clone()
        }
    }

    impl Exec for FakeExec {
        fn run(&self, program: &str, args: &[&str]) -> io::Result<Output> {
            let key = format!("{program} {}", args.join(" "));
            self.calls.lock().unwrap().push(key.clone());
            Ok(self
                .script
                .lock()
                .unwrap()
                .get(&key)
                .cloned()
                .unwrap_or(Output {
                    success: true,
                    stdout: String::new(),
                }))
        }

        fn run_diagnosed(&self, program: &str, args: &[&str]) -> io::Result<Diagnosed> {
            let key = format!("{program} {}", args.join(" "));
            let scripted = self.diagnosed.lock().unwrap().get(&key).cloned();
            match scripted {
                Some(d) => {
                    self.calls.lock().unwrap().push(key);
                    Ok(d)
                }
                None => self.run(program, args).map(|output| Diagnosed {
                    output,
                    code: None,
                    stderr: String::new(),
                }),
            }
        }
    }
}

#[cfg(test)]
pub(crate) mod root_owned {
    //! A work root whose directories hold root-owned files: the job user's
    //! removal is denied until a `docker run` as root has emptied them.

    use std::io;
    use std::path::Path;
    use std::sync::atomic::{AtomicBool, Ordering};
    use std::sync::{Arc, Mutex};
    use std::time::Duration;

    use super::testing::FakeExec;
    use super::{CLEANUP_IMAGE_DIGEST, RootRemover};
    use crate::drone::exec::{Exec, Output};
    use crate::drone::fsops::{FsOps, LocalFs};

    /// The probe image as configured, and what the drone runs for it.
    pub const PROBE_IMAGE: &str = "busybox:1.37";
    pub const IMAGE_ID: &str =
        "sha256:1111111111111111111111111111111111111111111111111111111111111111";

    pub fn image() -> String {
        format!("busybox@{CLEANUP_IMAGE_DIGEST}")
    }

    pub fn image_inspect_key() -> String {
        format!(
            "timeout 30 docker image inspect --format {{{{.Id}}}}\t{{{{json .RepoDigests}}}} {}",
            image()
        )
    }

    #[derive(Default)]
    pub struct Host {
        /// Files only root can delete are present.
        pub root_owned: AtomicBool,
        /// The removal container exits non-zero.
        pub container_fails: AtomicBool,
        /// The removal container runs into its time limit.
        pub container_slow: AtomicBool,
        /// The docker binary cannot be started.
        pub no_docker: AtomicBool,
        /// Every other docker command, scripted by its full command line.
        pub docker: FakeExec,
        /// `docker run` and `docker pull` argument lists, in order.
        pub timed: Mutex<Vec<Vec<String>>>,
        /// The removal container outlives its client and `docker rm -f`.
        pub container_stuck: AtomicBool,
    }

    impl Host {
        /// A host with root-owned files and the pinned image pulled.
        pub fn fouled() -> Arc<Self> {
            let host = Arc::new(Self::default());
            host.root_owned.store(true, Ordering::SeqCst);
            host.docker.on(
                &image_inspect_key(),
                &format!("{IMAGE_ID}\t[\"{}\"]", image()),
            );
            host
        }

        pub fn remover(self: &Arc<Self>) -> RootRemover {
            RootRemover::new(Arc::clone(self) as Arc<dyn Exec>, "docker", PROBE_IMAGE)
        }

        /// The `docker run` invocations, as argument lists.
        pub fn runs(&self) -> Vec<Vec<String>> {
            let timed = self.timed.lock().unwrap();
            timed.iter().filter(|a| a[0] == "run").cloned().collect()
        }

        pub fn pulls(&self) -> usize {
            let timed = self.timed.lock().unwrap();
            timed.iter().filter(|a| a[0] == "pull").count()
        }
    }

    impl Exec for Host {
        fn run(&self, program: &str, args: &[&str]) -> io::Result<Output> {
            let out = self.docker.run(program, args)?;
            if args.contains(&"ps")
                && self.container_stuck.load(Ordering::SeqCst)
                && !self.runs().is_empty()
            {
                return Ok(Output {
                    success: true,
                    stdout: "c1".to_owned(),
                });
            }
            Ok(out)
        }

        fn run_timed(&self, program: &str, args: &[&str], _: Duration) -> io::Result<Output> {
            if self.no_docker.load(Ordering::SeqCst) {
                return Err(io::Error::new(io::ErrorKind::NotFound, "no such file"));
            }
            self.timed
                .lock()
                .unwrap()
                .push(args.iter().map(|a| (*a).to_owned()).collect());
            let mut out = self.docker.run(program, &args[..1])?;
            if args[0] == "run" && self.container_slow.load(Ordering::SeqCst) {
                return Err(io::Error::new(io::ErrorKind::TimedOut, "too slow"));
            }
            if args[0] == "pull" && out.success {
                self.docker.on(
                    &image_inspect_key(),
                    &format!("{IMAGE_ID}\t[\"{}\"]", image()),
                );
            }
            if args[0] == "run" {
                if self.container_fails.load(Ordering::SeqCst) {
                    out.success = false;
                } else {
                    self.root_owned.store(false, Ordering::SeqCst);
                }
            }
            Ok(out)
        }
    }

    impl FsOps for Host {
        fn mkdir_p(&self, path: &Path) -> io::Result<()> {
            LocalFs.mkdir_p(path)
        }
        fn write_file(&self, path: &Path, content: &str) -> io::Result<()> {
            LocalFs.write_file(path, content)
        }
        fn remove_all(&self, path: &Path) -> io::Result<()> {
            if self.root_owned.load(Ordering::SeqCst) {
                return Err(io::Error::new(
                    io::ErrorKind::PermissionDenied,
                    "rm: cannot remove '_work/_tool/node': Permission denied",
                ));
            }
            LocalFs.remove_all(path)
        }
        fn clone_tree(&self, src: &Path, dst: &Path) -> io::Result<()> {
            LocalFs.clone_tree(src, dst)
        }
    }
}

#[cfg(test)]
mod tests {
    use super::root_owned::{Host, IMAGE_ID, image, image_inspect_key};
    use std::sync::atomic::Ordering;

    use super::testing::FakeExec;
    use super::*;
    use crate::drone::fsops::LocalFs;

    const ID: &str = "0123456789ab";

    fn inspect_key(prefix: &str, id: &str) -> String {
        format!("docker {prefix}--format {{{{.Name}}}}\t{{{{json .Config.Labels}}}} {id}")
    }

    #[test]
    fn removes_only_containers_that_provably_belong_to_the_lease() {
        let x = FakeExec::default();
        // The name filter is a substring match, so it also lists lookalikes.
        x.on(
            &format!("docker ps -aq --filter name=borg-{ID}"),
            "c-ours\nc-lookalike\nc-longer-id\nc-other-label\nc-broken",
        );
        x.on(
            &inspect_key("inspect ", "c-ours"),
            &format!("/borg-{ID}-db-1\tnull"),
        );
        x.on(
            &inspect_key("inspect ", "c-lookalike"),
            &format!("/xborg-{ID}-db-1\t{{}}"),
        );
        x.on(
            &inspect_key("inspect ", "c-longer-id"),
            &format!("/borg-{ID}9-db-1\t{{}}"),
        );
        x.on(
            &inspect_key("inspect ", "c-other-label"),
            "/dev-db\t{\"borg.lease\":\"fedcba987654\"}",
        );
        x.on(&inspect_key("inspect ", "c-broken"), "not json");
        let r = cleanup_docker(&x, "docker", Scope::Lease(ID));
        assert_eq!(r.removed, ["c-ours"]);
        assert_eq!(
            r.skipped,
            ["c-lookalike", "c-longer-id", "c-other-label", "c-broken"]
        );
        let calls = x.calls();
        assert!(calls.contains(&"docker rm -f -v c-ours".to_owned()));
        assert!(
            !calls
                .iter()
                .any(|c| c.contains("rm -f -v c-lookalike") || c.contains("prune")),
            "{calls:?}"
        );
    }

    #[test]
    fn label_and_compose_project_matches_are_removed_even_with_other_names() {
        let x = FakeExec::default();
        x.on(
            &format!("docker ps -aq --filter label=borg.lease={ID}"),
            "c1",
        );
        x.on(
            &format!("docker ps -aq --filter label=com.docker.compose.project=borg-{ID}"),
            "c2",
        );
        x.on(
            &inspect_key("inspect ", "c1"),
            &format!("/svc\t{{\"borg.lease\":\"{ID}\"}}"),
        );
        x.on(
            &inspect_key("inspect ", "c2"),
            &format!("/svc2\t{{\"com.docker.compose.project\":\"borg-{ID}\"}}"),
        );
        assert_eq!(
            cleanup_docker(&x, "docker", Scope::Lease(ID)).removed,
            ["c1", "c2"]
        );
    }

    #[test]
    fn networks_and_volumes_are_removed_with_their_own_commands() {
        let x = FakeExec::default();
        x.on(
            &format!("docker network ls -q --no-trunc --filter name=borg-{ID}"),
            "n1",
        );
        x.on(
            &format!("docker volume ls -q --filter name=borg-{ID}"),
            "v1",
        );
        let net = "docker network inspect --format {{.Name}}\t{{json .Labels}} n1";
        let vol = "docker volume inspect --format {{.Name}}\t{{json .Labels}} v1";
        x.on(net, &format!("borg-{ID}_default\tnull"));
        x.on(vol, &format!("borg-{ID}_data\t{{}}"));
        let r = cleanup_docker(&x, "docker", Scope::Lease(ID));
        assert_eq!(r.removed, ["n1", "v1"]);
        let calls = x.calls();
        assert!(calls.contains(&"docker network rm n1".to_owned()));
        assert!(calls.contains(&"docker volume rm -f v1".to_owned()));
    }

    #[test]
    fn unsafe_lease_ids_make_no_docker_calls() {
        let x = FakeExec::default();
        let r = cleanup_docker(&x, "docker", Scope::Lease("a b; rm"));
        assert!(x.calls().is_empty());
        assert_eq!(r.errors.len(), 1);
    }

    #[test]
    fn startup_sweep_matches_any_borg_lease_but_not_other_workloads() {
        let x = FakeExec::default();
        x.on("docker ps -aq --filter label=borg.lease", "a\nb");
        x.on("docker ps -aq --filter name=borg-", "b\nc\nd");
        x.on(
            &inspect_key("inspect ", "a"),
            "/job-a\t{\"borg.lease\":\"0123456789ab\"}",
        );
        x.on(
            &inspect_key("inspect ", "b"),
            "/borg-aaaaaaaaaaaa-web-1\t{}",
        );
        x.on(&inspect_key("inspect ", "c"), "/borg-queen-backup\t{}");
        x.on(&inspect_key("inspect ", "d"), "/borg-aaaaaaaaaaaaZ\tnull");
        let r = cleanup_docker(&x, "docker", Scope::AnyLease);
        assert_eq!(r.removed, ["a", "b"]);
        assert_eq!(r.skipped, ["c", "d"]);
    }

    #[test]
    fn docker_errors_are_reported_not_fatal() {
        let x = FakeExec::default();
        x.on(&format!("docker ps -aq --filter name=borg-{ID}"), "c1");
        x.on(&inspect_key("inspect ", "c1"), &format!("/borg-{ID}\tnull"));
        x.fail("docker rm -f -v c1");
        let r = cleanup_docker(&x, "docker", Scope::Lease(ID));
        assert!(r.removed.is_empty());
        assert_eq!(r.errors, ["failed to remove c1"]);
    }

    #[test]
    fn lease_dir_removal_is_contained_and_leaves_caches_alone() {
        let root = tempfile::tempdir().unwrap();
        let work = root.path().join("work");
        let cache = root.path().join("cache/sccache");
        std::fs::create_dir_all(work.join(ID).join("_diag")).unwrap();
        std::fs::write(work.join(ID).join("_diag/log"), "x").unwrap();
        std::fs::create_dir_all(&cache).unwrap();
        std::fs::write(cache.join("entry"), "x").unwrap();
        std::fs::create_dir_all(work.join("keep-me")).unwrap();

        assert!(remove_lease_dir(&LocalFs, None, &work, ID).unwrap());
        assert!(!work.join(ID).exists());
        assert!(
            !remove_lease_dir(&LocalFs, None, &work, ID).unwrap(),
            "second removal is a no-op"
        );
        assert!(cache.join("entry").exists());
        assert!(work.join("keep-me").exists());
        assert!(remove_lease_dir(&LocalFs, None, &work, "../cache").is_err());
        assert!(remove_lease_dir(&LocalFs, None, &work, "").is_err());
    }

    #[cfg(unix)]
    #[test]
    fn a_symlinked_lease_dir_is_unlinked_not_followed() {
        let root = tempfile::tempdir().unwrap();
        let work = root.path().join("work");
        let target = root.path().join("precious");
        std::fs::create_dir_all(&work).unwrap();
        std::fs::create_dir_all(&target).unwrap();
        std::fs::write(target.join("f"), "x").unwrap();
        std::os::unix::fs::symlink(&target, work.join(ID)).unwrap();
        assert!(remove_lease_dir(&LocalFs, None, &work, ID).unwrap());
        assert!(target.join("f").exists());
    }

    #[test]
    fn sweep_removes_every_lease_dir() {
        let root = tempfile::tempdir().unwrap();
        for id in ["aaa", "bbb"] {
            std::fs::create_dir_all(root.path().join(id).join("x")).unwrap();
        }
        let mut sweep = sweep_work_root(&LocalFs, root.path()).unwrap();
        sweep.removed.sort();
        assert_eq!(sweep.removed, ["aaa", "bbb"]);
        assert!(sweep.failed.is_empty());
        assert!(
            sweep_work_root(&LocalFs, &root.path().join("missing"))
                .unwrap()
                .removed
                .is_empty()
        );
    }

    #[test]
    fn a_sweep_carries_on_past_an_entry_it_cannot_remove() {
        // An unsafe name used to end the sweep with the later slots untouched.
        let root = tempfile::tempdir().unwrap();
        for name in ["slot-0", "not a lease", "slot-1"] {
            std::fs::create_dir_all(root.path().join(name)).unwrap();
        }
        let mut sweep = sweep_work_root(&LocalFs, root.path()).unwrap();
        sweep.removed.sort();
        assert_eq!(sweep.removed, ["slot-0", "slot-1"]);
        assert_eq!(sweep.failed.len(), 1);
        assert_eq!(sweep.failed[0].0, "not a lease");
        assert!(root.path().join("not a lease").exists());
    }

    #[test]
    fn a_sweep_never_removes_as_root() {
        // A drone that has just updated must reach its first heartbeat
        // within the updater's health deadline: no container at startup.
        let work = tempfile::tempdir().unwrap();
        slot_with_root_owned_files(work.path());
        let host = Host::fouled();
        let sweep = sweep_work_root(host.as_ref(), work.path()).unwrap();
        assert!(sweep.removed.is_empty());
        assert_eq!(sweep.failed.len(), 1);
        assert!(host.docker.calls().is_empty() && host.runs().is_empty());
    }

    fn slot_with_root_owned_files(work: &Path) {
        std::fs::create_dir_all(work.join("slot-0/_work/_tool/node")).unwrap();
        std::fs::write(work.join("slot-0/_work/_tool/node/bin"), "x").unwrap();
    }

    fn remove_slot(host: &Arc<Host>, remover: &RootRemover, work: &Path) -> io::Result<bool> {
        remove_lease_dir(host.as_ref(), Some(remover), work, "slot-0")
    }

    #[cfg(unix)]
    fn device_and_inode(dir: &Path) -> String {
        use std::os::unix::fs::MetadataExt;
        let meta = std::fs::metadata(dir).unwrap();
        format!("{}:{}", meta.dev(), meta.ino())
    }

    #[cfg(unix)]
    #[test]
    fn a_denied_removal_is_finished_as_root_through_docker() {
        // build-heavy-1 on 2026-12-01: `_work/_tool/node` was root's.
        let work = tempfile::tempdir().unwrap();
        slot_with_root_owned_files(work.path());
        let host = Host::fouled();
        assert!(remove_slot(&host, &host.remover(), work.path()).unwrap());
        assert!(!work.path().join("slot-0").exists());

        let runs = host.runs();
        assert_eq!(runs.len(), 1, "{runs:?}");
        let run = &runs[0];
        for flag in [
            "--rm",
            "--pull=never",
            "--network=none",
            "--user=0:0",
            "--read-only",
            "--cap-drop=ALL",
            "--security-opt=no-new-privileges",
            "--entrypoint=sh",
        ] {
            assert!(run.iter().any(|a| a == flag), "{flag} in {run:?}");
        }
        assert!(!run.iter().any(|a| a == "--privileged"), "{run:?}");
        // Not recursive: a filesystem mounted inside a slot stays out of the
        // container.
        let mount = &run[run.iter().position(|a| a == "--mount").unwrap() + 1];
        assert_eq!(
            *mount,
            format!(
                "type=bind,source={},target=/work,bind-recursive=disabled",
                work.path().display()
            )
        );
        // The image is run by its id, never by a tag a job can move, and the
        // container deletes only inside the directory the drone opened.
        let image = run.iter().position(|a| a == IMAGE_ID).unwrap();
        assert!(!run.iter().any(|a| a.contains("busybox")), "{run:?}");
        assert_eq!(
            run[image + 1..],
            [
                "-c",
                ROOT_REMOVE_SCRIPT,
                "borg-slot-rm",
                &device_and_inode(work.path()),
                "slot-0"
            ]
        );
        assert!(ROOT_REMOVE_SCRIPT.contains(r#"[ "$(stat -c %d:%i .)" = "$1" ] || exit 71"#));
        // No removal container for the slot before the job user's removal
        // or after the container's.
        let label = &run[run.iter().position(|a| a == "--label").unwrap() + 1];
        let listed = format!("timeout 30 docker ps -aq --no-trunc --filter label={label}");
        assert!(label.starts_with("borg.slot-rm=") && label.ends_with(".slot-0"));
        let calls = host.docker.calls();
        assert_eq!(
            calls.iter().filter(|c| **c == listed).count(),
            2,
            "{calls:?}"
        );
        assert_eq!(calls.last().unwrap(), &listed, "{calls:?}");
    }

    #[test]
    fn a_removal_the_job_user_can_do_never_starts_a_container() {
        let work = tempfile::tempdir().unwrap();
        slot_with_root_owned_files(work.path());
        let host = Arc::new(Host::default());
        assert!(remove_slot(&host, &host.remover(), work.path()).unwrap());
        assert!(host.runs().is_empty());
        // Only the listing that shows no earlier removal container is left.
        let calls = host.docker.calls();
        assert_eq!(calls.len(), 1, "{calls:?}");
        assert!(
            calls[0].starts_with("timeout 30 docker ps -aq "),
            "{calls:?}"
        );
    }

    #[test]
    fn a_failed_docker_removal_leaves_the_directory_and_says_why() {
        let work = tempfile::tempdir().unwrap();
        slot_with_root_owned_files(work.path());

        // The container ran and failed.
        let host = Host::fouled();
        host.container_fails.store(true, Ordering::SeqCst);
        let err = remove_slot(&host, &host.remover(), work.path()).unwrap_err();
        assert_eq!(err.kind(), io::ErrorKind::PermissionDenied);
        let text = err.to_string();
        assert!(text.contains("Permission denied"), "{text}");
        assert!(
            text.contains("removal as root through docker failed: the cleanup container"),
            "{text}"
        );

        // No docker binary: today's behaviour, with the reason.
        let host = Host::fouled();
        host.no_docker.store(true, Ordering::SeqCst);
        let text = remove_slot(&host, &host.remover(), work.path())
            .unwrap_err()
            .to_string();
        assert!(
            text.contains("could not run docker: no such file"),
            "{text}"
        );

        // No remover at all: the first error, unchanged.
        let host = Host::fouled();
        let err = remove_lease_dir(host.as_ref(), None, work.path(), "slot-0").unwrap_err();
        assert!(!err.to_string().contains("docker"), "{err}");
        assert!(host.docker.calls().is_empty());

        assert!(work.path().join("slot-0/_work/_tool/node/bin").exists());
    }

    #[test]
    fn a_container_not_confirmed_gone_keeps_the_directory() {
        // The client timed out and `docker rm -f` did not remove the
        // container: it may still be deleting, so the slot is not reused.
        let work = tempfile::tempdir().unwrap();
        slot_with_root_owned_files(work.path());
        let host = Host::fouled();
        host.container_stuck.store(true, Ordering::SeqCst);
        let text = remove_slot(&host, &host.remover(), work.path())
            .unwrap_err()
            .to_string();
        assert!(
            text.contains("removal container c1 is still there after `docker rm -f`"),
            "{text}"
        );
        assert!(
            host.docker
                .calls()
                .contains(&"timeout 60 docker rm -f -v c1".to_owned())
        );
        // The fake container emptied the slot, and it is still not removed.
        assert!(!host.root_owned.load(Ordering::SeqCst));
        assert!(work.path().join("slot-0").exists());
        // The job user could remove the slot now, and must not: the next
        // attempt removes nothing and starts no second container.
        let again = remove_slot(&host, &host.remover(), work.path())
            .unwrap_err()
            .to_string();
        assert!(again.contains("could not be confirmed gone"), "{again}");
        assert!(work.path().join("slot-0").exists());
        assert_eq!(host.runs().len(), 1);
        // Once it is gone the slot is removed.
        host.container_stuck.store(false, Ordering::SeqCst);
        assert!(remove_slot(&host, &host.remover(), work.path()).unwrap());
    }

    #[test]
    fn the_cleanup_image_is_named_by_digest_whatever_the_probe_image() {
        let pinned = |repo: &str| {
            (
                format!("{repo}@{CLEANUP_IMAGE_DIGEST}"),
                CLEANUP_IMAGE_DIGEST.to_owned(),
            )
        };
        assert!(is_sha256(CLEANUP_IMAGE_DIGEST));
        assert_eq!(cleanup_image("busybox:1.37"), pinned("busybox"));
        assert_eq!(cleanup_image("busybox"), pinned("busybox"));
        assert_eq!(
            cleanup_image("mirror.example:5000/library/busybox:1.37"),
            pinned("mirror.example:5000/library/busybox")
        );
        assert_eq!(
            cleanup_image("mirror.example:5000/library/busybox"),
            pinned("mirror.example:5000/library/busybox")
        );
        // An operator's digest is the operator's choice of content.
        let theirs = format!("mirror.example/busybox-probe@sha256:{}", "ab".repeat(32));
        assert_eq!(
            cleanup_image(&theirs),
            (theirs.clone(), format!("sha256:{}", "ab".repeat(32)))
        );
        // A malformed digest is not one.
        assert_eq!(cleanup_image("busybox@sha256:abcd"), pinned("busybox"));
    }

    #[test]
    fn an_image_that_does_not_carry_the_pinned_digest_is_never_run() {
        let work = tempfile::tempdir().unwrap();
        slot_with_root_owned_files(work.path());
        let other = format!("sha256:{}", "22".repeat(32));

        // What Docker returns for the reference is some other content.
        for answer in [
            format!("{other}\t[]"),
            format!("{other}\t[\"busybox@{other}\"]"),
            format!("{other}\tnull"),
            "busybox:1.37\t[]".to_owned(),
            String::new(),
        ] {
            let host = Host::fouled();
            host.docker.on(&image_inspect_key(), &answer);
            let text = remove_slot(&host, &host.remover(), work.path())
                .unwrap_err()
                .to_string();
            assert!(
                text.contains("refusing to run it as root"),
                "{answer:?}: {text}"
            );
            assert!(host.runs().is_empty() && host.pulls() == 0, "{answer:?}");
        }

        // The containerd image store reports the digest as the id.
        let host = Host::fouled();
        host.docker
            .on(&image_inspect_key(), &format!("{CLEANUP_IMAGE_DIGEST}\t[]"));
        assert!(remove_slot(&host, &host.remover(), work.path()).unwrap());
        assert!(host.runs()[0].iter().any(|a| a == CLEANUP_IMAGE_DIGEST));
    }

    #[test]
    fn a_missing_image_is_pulled_by_digest_and_a_failed_pull_is_not_repeated() {
        let work = tempfile::tempdir().unwrap();
        slot_with_root_owned_files(work.path());

        // A job deleted or retagged it: the digest reference is gone.
        let host = Host::fouled();
        host.docker.fail(&image_inspect_key());
        assert!(remove_slot(&host, &host.remover(), work.path()).unwrap());
        let timed = host.timed.lock().unwrap().clone();
        assert_eq!(timed[0], ["pull", "--quiet", image().as_str()]);
        assert_eq!(timed[1][0], "run");
        assert!(timed[1].iter().any(|a| a == IMAGE_ID));

        // The registry is unreachable: one pull, then none for ten minutes.
        slot_with_root_owned_files(work.path());
        let host = Host::fouled();
        host.docker.fail(&image_inspect_key());
        host.docker.fail("docker pull");
        let remover = host.remover();
        let first = remove_slot(&host, &remover, work.path())
            .unwrap_err()
            .to_string();
        assert!(first.contains("`docker pull` of it failed"), "{first}");
        let second = remove_slot(&host, &remover, work.path())
            .unwrap_err()
            .to_string();
        assert!(second.contains("its last pull failed"), "{second}");
        assert_eq!(host.pulls(), 1);
        assert!(host.runs().is_empty());
    }

    #[test]
    fn a_cleanup_image_whose_id_changes_is_refused() {
        let work = tempfile::tempdir().unwrap();
        slot_with_root_owned_files(work.path());
        let host = Host::fouled();
        let remover = host.remover();
        assert!(remove_slot(&host, &remover, work.path()).unwrap());

        slot_with_root_owned_files(work.path());
        host.root_owned.store(true, Ordering::SeqCst);
        let other = format!("sha256:{}", "33".repeat(32));
        host.docker
            .on(&image_inspect_key(), &format!("{other}\t[\"{}\"]", image()));
        let text = remove_slot(&host, &remover, work.path())
            .unwrap_err()
            .to_string();
        assert!(text.contains("and now has"), "{text}");
        assert_eq!(host.runs().len(), 1);
    }

    #[test]
    fn unsafe_names_never_reach_docker() {
        let work = tempfile::tempdir().unwrap();
        let host = Host::fouled();
        let remover = host.remover();
        for name in ["", "..", "../etc", "slot-0/..", "a b", "slot-0,target=/"] {
            assert_eq!(
                remove_lease_dir(host.as_ref(), Some(&remover), work.path(), name)
                    .unwrap_err()
                    .kind(),
                io::ErrorKind::InvalidInput,
                "{name:?}"
            );
            assert!(remover.empty_dir(work.path(), name).is_err(), "{name:?}");
        }
        // A work root that would add a field to the mount, is relative, or
        // climbs.
        for root in ["/w,readonly", "work", "/tmp/../etc"] {
            assert!(remover.empty_dir(Path::new(root), "slot-0").is_err());
        }
        assert!(host.docker.calls().is_empty(), "{:?}", host.docker.calls());
        assert!(host.runs().is_empty());
    }

    #[cfg(unix)]
    #[test]
    fn a_symlinked_slot_is_never_handed_to_docker() {
        let root = tempfile::tempdir().unwrap();
        let work = root.path().join("work");
        let target = root.path().join("precious");
        std::fs::create_dir_all(&work).unwrap();
        std::fs::create_dir_all(&target).unwrap();
        std::fs::write(target.join("f"), "x").unwrap();
        std::os::unix::fs::symlink(&target, work.join("slot-0")).unwrap();
        let host = Host::fouled();
        assert!(remove_slot(&host, &host.remover(), &work).is_err());
        assert!(host.runs().is_empty());
        assert!(target.join("f").exists());
    }

    #[cfg(unix)]
    #[test]
    fn a_work_root_or_parent_swapped_for_a_symlink_is_refused() {
        // As installed the job user owns the work root's parent
        // (`/var/lib/borg-job`), so a job can rename the work root away and
        // put a symlink to any host directory in its place.
        use std::os::unix::fs::symlink;
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        let work = home.join("work");
        let precious = root.path().join("precious");
        slot_with_root_owned_files(&work);
        slot_with_root_owned_files(&precious.join("work"));
        slot_with_root_owned_files(&precious);

        let host = Host::fouled();
        let remover = host.remover();
        let refused = |what: &str| {
            let text = remove_slot(&host, &remover, &work).unwrap_err().to_string();
            assert!(
                text.contains("is a symlink in a directory the job user can change"),
                "{what}: {text}"
            );
            assert!(host.runs().is_empty(), "{what}");
            assert!(precious.join("slot-0/_work/_tool/node/bin").exists());
            assert!(precious.join("work/slot-0/_work/_tool/node/bin").exists());
        };

        // The work root itself.
        std::fs::rename(&work, home.join("work.real")).unwrap();
        symlink(&precious, &work).unwrap();
        refused("work root");
        std::fs::remove_file(&work).unwrap();
        std::fs::rename(home.join("work.real"), &work).unwrap();

        // Its parent.
        std::fs::rename(&home, root.path().join("home.real")).unwrap();
        symlink(&precious, &home).unwrap();
        refused("parent");
        std::fs::remove_file(&home).unwrap();
        std::fs::rename(root.path().join("home.real"), &home).unwrap();

        // Put back, it is the real directory again and is cleaned.
        let (_, identity) = open_work_root(&work).unwrap();
        assert_eq!(identity, device_and_inode(&work));
        assert!(remove_slot(&host, &remover, &work).unwrap());
        assert_eq!(host.runs()[0].last().unwrap(), "slot-0");
        assert!(host.runs()[0].contains(&identity));
    }

    #[cfg(unix)]
    #[test]
    fn opening_the_work_root_refuses_what_is_not_a_plain_directory_path() {
        let root = tempfile::tempdir().unwrap();
        std::fs::write(root.path().join("file"), "x").unwrap();
        for bad in [
            root.path().join("file"),
            root.path().join("file/work"),
            root.path().join("missing"),
            PathBuf::from("relative/work"),
            root.path().join("../etc"),
        ] {
            assert!(open_work_root(&bad).is_err(), "{}", bad.display());
        }
        let (_, identity) = open_work_root(root.path()).unwrap();
        assert_eq!(identity, device_and_inode(root.path()));
    }

    /// Against a real dockerd and real ownership, opt-in: `BORG_DOCKER_IT=1`
    /// on a Linux host where this user is not root and can run `docker`, and
    /// where the system temporary directory is on the daemon's host (a drone,
    /// or inside the Docker VM). A container leaves files in a slot that
    /// this user cannot delete; the removal the drone performs must empty
    /// it, must leave a host directory a symlink points at alone, and must
    /// refuse a work root swapped for a symlink.
    #[cfg(target_os = "linux")]
    #[test]
    fn against_a_real_dockerd_root_owned_files_are_removed() {
        use crate::drone::exec::SystemExec;
        use crate::drone::fsops::ExecFs;
        use std::os::unix::fs::symlink;

        if std::env::var("BORG_DOCKER_IT").as_deref() != Ok("1") {
            return;
        }
        let exec: Arc<dyn Exec> = Arc::new(SystemExec);
        let docker = |args: &[&str]| {
            let out = exec.run("docker", args).unwrap();
            assert!(out.success, "docker {args:?}");
            out.stdout
        };
        let root = tempfile::tempdir().unwrap();
        let home = root.path().join("home");
        let work = home.join("work");
        let precious = root.path().join("precious");
        std::fs::create_dir_all(work.join("slot-0/_work/checkout")).unwrap();
        std::fs::create_dir_all(work.join("slot-1/keep")).unwrap();
        std::fs::create_dir_all(precious.join("slot-0")).unwrap();
        std::fs::write(work.join("slot-0/_work/checkout/mine"), "x").unwrap();
        std::fs::write(work.join("slot-1/keep/f"), "x").unwrap();
        std::fs::write(precious.join("f"), "x").unwrap();

        // What a container job leaves: root's files, another uid's private
        // directory, a sticky directory and symlinks out of the slot. The
        // same in `precious/slot-0`, which stands for a host directory this
        // user cannot empty.
        let remover = RootRemover::new(Arc::clone(&exec), "docker", "busybox:1.37");
        docker(&["pull", "--quiet", &remover.image]);
        let leave = format!(
            "mkdir -p /s/_work/_tool/node /s/_work/_temp/uuid /s/_work/.pnpm-store/v3 /s/_work/other \
             && echo x > /s/_work/_tool/node/bin && echo y > /s/_work/.pnpm-store/v3/f \
             && chmod 700 /s/_work/_temp/uuid && touch /s/_work/other/f \
             && chown -R 1234:1234 /s/_work/other && chmod 700 /s/_work/other \
             && chmod 1777 /s/_work/_temp && ln -s {} /s/_work/_tool/escape \
             && ln -s /etc /s/_work/_tool/etc",
            precious.display()
        );
        for slot in [work.join("slot-0"), precious.join("slot-0")] {
            let bind = format!("{}:/s", slot.display());
            let image = remover.image.as_str();
            docker(&[
                "run", "--rm", "--user", "0", "-v", &bind, image, "sh", "-c", &leave,
            ]);
        }
        let victim = precious.join("slot-0/_work/_tool/node/bin");

        // The job user's own removal fails.
        let fs = ExecFs::new(Arc::clone(&exec));
        assert!(
            remove_lease_dir(&fs, None, &work, "slot-0").is_err(),
            "this user can delete root's files: run the test as an unprivileged user"
        );
        assert!(work.join("slot-0/_work/_tool/node/bin").exists());

        // A work root swapped for a symlink is refused: root deletes
        // nothing behind it.
        std::fs::rename(&work, home.join("work.real")).unwrap();
        symlink(&precious, &work).unwrap();
        let refused = remove_lease_dir(&fs, Some(&remover), &work, "slot-0").unwrap_err();
        assert!(refused.to_string().contains("symlink"), "{refused}");
        assert!(victim.exists());
        std::fs::remove_file(&work).unwrap();
        std::fs::rename(home.join("work.real"), &work).unwrap();

        // The real one is emptied as root and removed by this user.
        assert!(remove_lease_dir(&fs, Some(&remover), &work, "slot-0").unwrap());
        assert!(!work.join("slot-0").exists());
        assert!(
            precious.join("f").exists() && victim.exists(),
            "a symlink's target is not followed"
        );
        assert!(
            work.join("slot-1/keep/f").exists(),
            "another slot is not touched"
        );
        assert!(Path::new("/etc/passwd").exists());

        // Remove what root left in `precious` so the directory can go.
        let bind = format!("{}:/s", precious.display());
        let image = remover.image.as_str();
        docker(&[
            "run",
            "--rm",
            "--user",
            "0",
            "-v",
            &bind,
            image,
            "rm",
            "-rf",
            "/s/slot-0",
        ]);
        let left = docker(&[
            "ps",
            "-aq",
            "--filter",
            &format!("label={ROOT_REMOVE_LABEL}"),
        ]);
        assert!(left.is_empty(), "no removal container is left: {left}");
    }
}
