//! Bounds on what a drone reports in its heartbeat, applied before the queen
//! stores it.

use crate::envcontract::EnvFacts;

/// Bound the free text a drone reports; the observation time cannot be in the
/// future.
pub(super) fn facts(f: &EnvFacts, now: i64) -> EnvFacts {
    let clip = |s: &String| {
        s.chars()
            .filter(|c| !c.is_control())
            .take(300)
            .collect::<String>()
    };
    let mut out = f.clone();
    out.observed_at = out.observed_at.min(now);
    out.cpu_busy_pm = out.cpu_busy_pm.map(|b| b.min(1000));
    out.cpu_psi_some_avg10_pm = out.cpu_psi_some_avg10_pm.map(|p| p.min(1000));
    out.mem_psi_some_avg10_pm = out.mem_psi_some_avg10_pm.map(|p| p.min(1000));
    out.host_key = out.host_key.filter(|k| {
        !k.is_empty()
            && k.len() <= 64
            && k.chars()
                .all(|c| c.is_ascii_alphanumeric() || matches!(c, '-' | '.' | '_'))
    });
    for fact in out.capabilities.values_mut() {
        fact.observed_at = fact.observed_at.min(now);
    }
    out.rustc_wrapper = out.rustc_wrapper.as_ref().map(clip);
    out.host_invariant_failures.truncate(16);
    for f in &mut out.host_invariant_failures {
        f.check = f
            .check
            .chars()
            .filter(|c| c.is_ascii_alphanumeric() || *c == '_')
            .take(40)
            .collect();
        f.detail = clip(&f.detail);
    }
    out.sccache_dir = out.sccache_dir.as_ref().map(clip);
    if let Some(list) = &mut out.toolchains {
        list.truncate(32);
        for t in list {
            t.channel = clip(&t.channel);
            t.rustc_version = clip(&t.rustc_version);
        }
    }
    // Only probe-list names, with bounded printable versions.
    out.tools = out.tools.as_ref().map(|m| {
        m.iter()
            .filter(|(k, _)| crate::envcontract::PROBE_TOOLS.contains(&k.as_str()))
            .map(|(k, v)| {
                (
                    k.clone(),
                    v.chars().filter(|c| !c.is_control()).take(80).collect(),
                )
            })
            .collect()
    });
    out
}

/// A drone-reported version is shown in metric labels, so accept only short
/// printable ASCII.
pub(super) fn version(v: Option<&str>) -> Option<&str> {
    v.filter(|v| !v.is_empty() && v.len() <= 64 && v.bytes().all(|b| b.is_ascii_graphic()))
}

/// Bound version names and accept only updater outcome states from the wire
/// contract. Never retain the updater's free-text detail.
pub(super) fn update_outcome(
    report: &super::UpdateReport,
    running_version: Option<&str>,
    received_at_unix_ms: i64,
) -> Option<super::UpdateOutcome> {
    use super::{UpdateOutcome, UpdateOutcomeSource, UpdateOutcomeState};
    fn release_name(v: Option<&str>) -> Option<String> {
        version(v)
            .filter(|v| {
                v.bytes()
                    .all(|b| b.is_ascii_alphanumeric() || matches!(b, b'.' | b'-' | b'+' | b'_'))
            })
            .map(str::to_owned)
    }
    let state = match report.state.as_str() {
        "installed" => UpdateOutcomeState::Installed,
        "runner_updated" => UpdateOutcomeState::RunnerUpdated,
        "up_to_date" => UpdateOutcomeState::UpToDate,
        "rolled_back" => UpdateOutcomeState::RolledBack,
        "failed" => UpdateOutcomeState::Failed,
        _ => return None,
    };
    Some(UpdateOutcome {
        source: UpdateOutcomeSource::DroneHeartbeat,
        target: release_name(Some(&report.target))?,
        state,
        running_version: match running_version {
            Some(v) => Some(release_name(Some(v))?),
            None => None,
        },
        received_at_unix_ms,
    })
}
