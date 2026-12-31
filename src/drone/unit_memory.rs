//! How much memory a work unit's command used, read the way a GitHub job's is.
//!
//! The command runs in a cgroup of its own, and
//! [`supervise`](crate::drone::runner::supervise) samples that cgroup every
//! two seconds as it does a lease's, so the two peaks compare. A spike that
//! starts and ends between two samples is missed. A summed RSS would not do:
//! it counts shared pages once per process and misses every process that
//! started a group of its own, which `cargo nextest` does for each test.
//!
//! The cgroup only measures. It has no memory limit, leaves the OOM score
//! alone, and on close hands any process still in it back to the drone's
//! cgroup, where it would have been without it. On a drone without delegated
//! cgroups the peak falls back to the process group's RSS, as a lease's does,
//! and `held_mib` stays empty.
//!
//! Like a lease's peak, it leaves out containers dockerd runs elsewhere and
//! compiles done by a cache server that another job started.

use crate::drone::memlimit::{LeaseCgroup, LeaseCgroups};
use crate::drone::runner::RunOutcome;

/// A unit's highest sampled memory; see [`RunOutcome`] for the two readings.
#[derive(Debug, Clone, Copy, Default, PartialEq, Eq)]
pub(super) struct Peaks {
    pub rss_mib: Option<u64>,
    pub held_mib: Option<u64>,
}

/// Measures one unit across every run of its command.
#[derive(Debug, Default)]
pub(super) struct UnitMemory {
    cgroup: Option<LeaseCgroup>,
    peaks: Peaks,
}

impl UnitMemory {
    pub fn open(cgroups: Option<&LeaseCgroups>, unit_id: &str) -> Self {
        let cgroup = cgroups.and_then(|c| {
            c.measure(unit_id)
                .map_err(|e| tracing::warn!("unit {unit_id}: no memory cgroup: {e}"))
                .ok()
        });
        Self {
            cgroup,
            peaks: Peaks::default(),
        }
    }

    /// Move the just-started command `pid` into the cgroup and return it for
    /// sampling; `None` when there is none or the move failed. The drone moves
    /// it, so the command line, and the error when it cannot start, are
    /// what they would be without the cgroup.
    pub fn attach(&self, pid: Option<u32>) -> Option<&LeaseCgroup> {
        let (cgroup, pid) = (self.cgroup.as_ref()?, pid?);
        cgroup
            .add(pid)
            .map_err(|e| tracing::warn!("process {pid} did not join its memory cgroup: {e}"))
            .ok()?;
        Some(cgroup)
    }

    pub fn observe(&mut self, outcome: &RunOutcome) {
        self.peaks.rss_mib = self.peaks.rss_mib.max(outcome.peak_rss_mib);
        self.peaks.held_mib = self.peaks.held_mib.max(outcome.peak_held_mib);
    }

    /// Remove the cgroup, killing nothing, and return the peaks.
    pub async fn close(self) -> Peaks {
        if let Some(cgroup) = self.cgroup {
            let released = tokio::task::spawn_blocking(move || cgroup.release()).await;
            if !matches!(released, Ok(true)) {
                tracing::warn!("a unit's memory cgroup could not be removed");
            }
        }
        self.peaks
    }
}
