//! The lease messages drones and the queen exchange: a grant and its result.

use serde::{Deserialize, Serialize};

use crate::classes::{Class, Scope};
use crate::drone::memlimit::LeaseMemory;
use crate::hostdiag::LeaseHostReport;
use crate::secret::Secret;
use crate::telemetry::JobTelemetry;

#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct LeaseGrant {
    pub lease_id: String,
    pub class: Class,
    pub scope: Scope,
    pub labels: Vec<String>,
    pub runner_name: String,
    pub jit_config: Secret,
    pub expires_at: i64,
    /// The class's free-disk floor, sent with a standby so the drone holds
    /// it (and keeps it across a restart) for fail-open: a standby never
    /// starts below its class's floor while the queen is unreachable. Older
    /// queens omit it and the drone uses the global floor alone.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub min_free_disk_bytes: Option<u64>,
    /// The lease's memory limit (its class size plus the queen's headroom);
    /// see [`crate::drone::memlimit`]. Older queens omit it: no limit.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub memory: Option<LeaseMemory>,
    /// Memory the queen holds for this lease, MiB, when it sized the lease by
    /// the queued jobs instead of its class ([`crate::jobmem`]). A drone with
    /// local admission reserves this in its ledger, so both count the same
    /// number. Absent: the class's memory, by the drone's own table.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub reserve_mem_mib: Option<u64>,
}

/// What a lease the drone already runs reserves now: the queen sizes a lease
/// again once it knows the job its runner took.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct LeaseReserve {
    pub lease_id: String,
    /// MiB; absent for the class's memory, by the drone's own table.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub mem_mib: Option<u64>,
}

#[derive(Debug, Serialize, Deserialize)]
pub struct ResultRequest {
    /// Older drones cannot confirm cleanup for reuse during the current tick.
    #[serde(default)]
    pub cleanup_complete: bool,
    pub exit_code: i32,
    pub duration_secs: u64,
    #[serde(default)]
    pub peak_rss_mib: Option<u64>,
    /// Peak memory outside the droppable page cache; older drones send none.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peak_held_mib: Option<u64>,
    /// Allocated space in this lease's private runner work directories.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peak_work_disk_mib: Option<u64>,
    /// Allocated space in this lease slot's retained cache directories.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub peak_cache_slot_disk_mib: Option<u64>,
    /// Compact per-job summary; see [`crate::telemetry`] for the wire format.
    #[serde(default)]
    pub telemetry: Option<JobTelemetry>,
    /// The drone stopped the job because the queen preempted the lease.
    #[serde(default)]
    pub preempted: bool,
    /// The kernel OOM-killed a process of the job at its memory limit. The
    /// job's own outcome, never a host failure. None means this result did not
    /// report the signal (for example, an older drone).
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub oom_killed: Option<bool>,
    /// The kernel OOM-killed a process in the drone's container while this
    /// lease ran, and the lease has no cgroup of its own to say whose it
    /// was ([`crate::drone::memlimit::container_oom_kills`]). The host ran
    /// out of memory with this job on it: the queen records the lease as
    /// OOM-killed, so later runs of its job reserve more. Older drones omit
    /// it.
    #[serde(default, skip_serializing_if = "std::ops::Not::not")]
    pub host_oom: bool,
    /// Host load when the runner started and when it exited; see
    /// [`crate::hostdiag`].
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub(crate) host: Option<LeaseHostReport>,
}

#[cfg(test)]
mod tests {
    use super::ResultRequest;

    #[test]
    fn absent_oom_field_stays_unknown_but_explicit_false_is_retained() {
        let mut payload = serde_json::json!({"exit_code": 0, "duration_secs": 0});
        let absent: ResultRequest = serde_json::from_value(payload.clone()).unwrap();
        assert_eq!(absent.oom_killed, None);
        assert!(
            serde_json::to_value(absent)
                .unwrap()
                .get("oom_killed")
                .is_none()
        );

        payload["oom_killed"] = serde_json::json!(false);
        let explicit: ResultRequest = serde_json::from_value(payload).unwrap();
        assert_eq!(explicit.oom_killed, Some(false));
    }
}
