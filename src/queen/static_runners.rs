//! The organization's runners that borg did not mint: online ones by label,
//! offline ones with the time this queen first saw them offline.

use std::collections::BTreeMap;

use serde::Serialize;

use crate::github::Runner;

/// Runners in the organization that borg did not mint, for one label.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq, Serialize)]
pub struct StaticRunners {
    pub online: u32,
    /// Online and not running a job: able to take a queued job right now.
    pub idle: u32,
}

/// Group the organization's non-borg online runners by label.
pub(super) fn static_runners(
    runners: &[Runner],
    borg_prefix: &str,
) -> BTreeMap<String, StaticRunners> {
    let mut out: BTreeMap<String, StaticRunners> = BTreeMap::new();
    for r in runners
        .iter()
        .filter(|r| !r.name.starts_with(borg_prefix) && r.status == "online")
    {
        for l in &r.labels {
            let e = out.entry(l.name.clone()).or_default();
            e.online += 1;
            if !r.busy {
                e.idle += 1;
            }
        }
    }
    out
}

/// A non-borg runner that GitHub lists as offline.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
pub struct OfflineRunner {
    pub(crate) name: String,
    /// Custom labels only (`self-hosted`, `Linux` and the like are dropped).
    pub(crate) labels: Vec<String>,
    /// Unix time this queen first saw it offline (resets on a queen restart).
    pub(crate) offline_since: i64,
}

/// Labels GitHub assigns to every self-hosted runner.
const BUILTIN_LABELS: [&str; 6] = ["self-hosted", "Linux", "macOS", "Windows", "X64", "ARM64"];

/// The organization's non-borg runners that are offline, oldest first.
/// `seen` carries first-seen times between passes and forgets runners that
/// came back or were deleted.
pub(super) fn offline_static_runners(
    runners: &[Runner],
    borg_prefix: &str,
    now: i64,
    seen: &mut BTreeMap<String, i64>,
) -> Vec<OfflineRunner> {
    let offline: Vec<&Runner> = runners
        .iter()
        .filter(|r| !r.name.starts_with(borg_prefix) && r.status == "offline")
        .collect();
    seen.retain(|name, _| offline.iter().any(|r| &r.name == name));
    let mut out: Vec<OfflineRunner> = offline
        .into_iter()
        .map(|r| OfflineRunner {
            name: r.name.clone(),
            labels: r
                .labels
                .iter()
                .map(|l| l.name.clone())
                .filter(|l| !BUILTIN_LABELS.contains(&l.as_str()))
                .collect(),
            offline_since: *seen.entry(r.name.clone()).or_insert(now),
        })
        .collect();
    out.sort_by(|a, b| (a.offline_since, &a.name).cmp(&(b.offline_since, &b.name)));
    out
}
