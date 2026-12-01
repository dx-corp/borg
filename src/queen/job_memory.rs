//! Learned per-job memory in the queen's pass: refresh the profiles, size
//! each lease by its job, and work out what a runner minted now reserves.
//! The rules are in [`crate::jobmem`].

use std::collections::{BTreeMap, HashMap};
use std::sync::Arc;

use super::Queen;
use crate::allocator::{ClassIdle, DroneState, MintMem};
use crate::classes::Class;
use crate::github::{QueuedJob, WorkflowJob};
use crate::jobmem::{
    ClassReserved, JobMemoryProfiles, JobMemoryView, bound_reserve, build_job_memory, mint_mem,
};
use crate::store::{LeaseRow, LeaseStatus};
use crate::telemetry::MAX_REPORT_ROWS;
use crate::units::{Unit, UnitState};

/// What one pass learned about job memory.
#[derive(Debug, Default)]
pub(super) struct PassMemory {
    /// What a runner minted now reserves, where under its class size.
    mint: MintMem,
    /// Whether `mint` and the lease reservations are in force.
    applied: bool,
    pub(super) view: JobMemoryView,
}

impl PassMemory {
    /// The mint sizes this pass places by: empty unless applied.
    pub(super) fn applied_mint(&self) -> MintMem {
        if self.applied {
            self.mint.clone()
        } else {
            MintMem::new()
        }
    }
}

/// Idle slots as the burst rule weighs them against unmet work. Runners are
/// minted at their learned size, so `idle` counts room by it; a queued work
/// unit is placed at its class size and fits none of the room that only a
/// learned-size runner would. For a class with units queued the slots are
/// counted at the class size (`class_sized`), so the rule never deducts a
/// unit that has nowhere to run and delays the drone it needs.
pub(super) fn burst_idle(
    idle: &[ClassIdle],
    class_sized: impl FnOnce() -> Vec<ClassIdle>,
    queued_units: &[Unit],
) -> Vec<ClassIdle> {
    let waits = |class: Class| {
        queued_units
            .iter()
            .any(|u| u.class == class && u.state == UnitState::Queued && !u.awaiting_bundle)
    };
    if !Class::ALL.into_iter().any(waits) {
        return idle.to_vec();
    }
    let class_sized = class_sized();
    idle.iter()
        .map(|i| {
            class_sized
                .iter()
                .find(|c| c.class == i.class && waits(i.class))
                .map_or(*i, |c| ClassIdle {
                    class: i.class,
                    idle_slots: i.idle_slots.min(c.idle_slots),
                })
        })
        .collect()
}

impl Queen {
    /// Give OOM-killed leases with no known job the job GitHub lists on
    /// their runner. The drone's result names no job, and telemetry is
    /// collected after placement, so a job that started and was killed
    /// between two passes would otherwise teach nothing before its retry is
    /// sized. Only this pass's listing is read: no extra GitHub call.
    async fn bind_killed_jobs(&self, since: i64, observed: &[(&str, WorkflowJob)]) {
        let killed = match self.store.unidentified_oom_leases(since).await {
            Ok(killed) => killed,
            Err(e) => {
                tracing::warn!("reading OOM-killed leases without a job failed: {e}");
                return;
            }
        };
        for lease in killed {
            // Both runner coordinates, as telemetry collection matches them.
            let Some((repo, job)) = observed.iter().find(|(_, j)| {
                j.runner_id == Some(lease.runner_id)
                    && j.runner_name.as_deref() == Some(lease.runner_name.as_str())
            }) else {
                continue;
            };
            if let Err(e) = self
                .store
                .bind_lease_host_job(&lease, repo, job.run_id, job.id, &job.name)
                .await
            {
                tracing::warn!(
                    "binding OOM-killed lease {} to its job failed: {e}",
                    lease.id
                );
            }
        }
    }

    /// Learned per-job memory, recomputed from finished leases at most every
    /// `job_memory.refresh_secs`, and at once when an OOM kill has gained its
    /// job since (from `observed`, a drone's telemetry or GitHub's). `None`
    /// when off.
    async fn job_memory(
        &self,
        now: i64,
        observed: &[(&str, WorkflowJob)],
    ) -> Option<Arc<JobMemoryProfiles>> {
        let settings = &self.cfg.job_memory;
        if !settings.enabled {
            return None;
        }
        let since = now.saturating_sub(i64::from(settings.window_days) * 86_400);
        self.bind_killed_jobs(since, observed).await;
        let refresh = i64::try_from(settings.refresh_secs).unwrap_or(i64::MAX);
        let cached = self
            .job_memory_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
            .clone();
        // An unreadable count keeps the cached profiles until they age out.
        let kills = match self.store.identified_oom_kills(since).await {
            Ok(kills) => kills,
            Err(e) => {
                tracing::warn!("counting OOM kills failed: {e}");
                cached.as_ref().map_or(0, |(_, kills, _)| *kills)
            }
        };
        if let Some((at, learned_kills, profiles)) = &cached
            && (0..refresh).contains(&(now - at))
            && *learned_kills == kills
        {
            return Some(Arc::clone(profiles));
        }
        match self.store.job_memory_samples(since, MAX_REPORT_ROWS).await {
            Ok(samples) => {
                let profiles =
                    Arc::new(build_job_memory(&samples, &self.cfg.classes, settings, now));
                *self
                    .job_memory_cache
                    .lock()
                    .unwrap_or_else(std::sync::PoisonError::into_inner) =
                    Some((now, kills, Arc::clone(&profiles)));
                Some(profiles)
            }
            Err(e) => {
                tracing::warn!("job memory refresh failed: {e}");
                cached.map(|(_, _, p)| p)
            }
        }
    }

    /// Learn from the next pass on: a lease was OOM-killed, and the retry of
    /// its job must not be sized by what was learned before the kill.
    pub(crate) fn forget_job_memory(&self) {
        *self
            .job_memory_cache
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner) = None;
    }

    /// The memory limit a lease of `class` is granted, MiB, if limits are on.
    fn limit_mib(&self, class: Class) -> Option<u64> {
        let class_mem = self.cfg.classes.spec(class).mem_mib;
        self.cfg
            .lease_memory
            .as_ref()
            .map(|m| m.limit(class_mem).max_bytes >> 20)
    }

    /// Make `lease` reserve `wanted` (its class size for `None`), in the
    /// store and in the row, if it does not already.
    async fn reserve(&self, lease: &mut LeaseRow, wanted: Option<u64>, job: Option<(&str, &str)>) {
        if wanted == lease.reserve_mib {
            return;
        }
        match self.store.set_lease_reserve(&lease.id, wanted).await {
            Ok(true) => {
                tracing::info!(
                    "lease {} ({} on {}) reserves {} MiB{}",
                    lease.id,
                    lease.class,
                    lease.drone,
                    wanted.unwrap_or(self.cfg.classes.spec(lease.class).mem_mib),
                    job.map_or(String::new(), |(repo, name)| format!(
                        " for {repo} job {name:?}"
                    )),
                );
                lease.reserve_mib = wanted;
            }
            // The lease ended since it was read.
            Ok(false) => {}
            Err(e) => tracing::warn!("sizing lease {} failed: {e}", lease.id),
        }
    }

    /// Size every active lease by its job and say what a runner minted now
    /// reserves:
    ///
    /// - a lease whose job GitHub reports in progress on its runner reserves
    ///   what that job is known to need (its class size if nothing is known);
    /// - a pending lease with no job yet reserves what a runner of its class
    ///   and scope minted now would, since it takes one of the same queued
    ///   jobs;
    /// - a standby, and a busy lease whose job is not in the listing, keep
    ///   what they hold.
    ///
    /// Changes are written to the store and to `active`. In dry-run nothing
    /// is written and the view reports what would be reserved.
    pub(super) async fn size_leases(
        &self,
        now: i64,
        active: &mut [LeaseRow],
        observed: &[(&str, WorkflowJob)],
        queued: &[QueuedJob],
        drones: &[DroneState],
    ) -> PassMemory {
        let settings = &self.cfg.job_memory;
        let Some(profiles) = self.job_memory(now, observed).await else {
            // Off: a lease sized while it was on goes back to its class.
            for lease in active.iter_mut().filter(|l| l.reserve_mib.is_some()) {
                self.reserve(lease, None, None).await;
            }
            return PassMemory::default();
        };
        let classes = &self.cfg.classes;
        let mint = mint_mem(
            &profiles,
            classes,
            queued.iter().filter_map(|j| {
                let (class, scope) = j.labels.iter().find_map(|l| classes.parse_label(l))?;
                Some((class, scope, j.repo.as_str(), j.name.as_str()))
            }),
        );
        let running: HashMap<&str, (&str, &str)> = observed
            .iter()
            .filter(|(_, j)| j.status == "in_progress")
            .filter_map(|(repo, j)| Some((j.runner_name.as_deref()?, (*repo, j.name.as_str()))))
            .collect();
        let budgets: HashMap<&str, u64> =
            drones.iter().map(|d| (d.id.as_str(), d.mem_mib)).collect();
        let applied = settings.applies();
        let mut by_class: BTreeMap<Class, ClassReserved> = BTreeMap::new();
        for lease in active.iter_mut() {
            let class_mem = classes.spec(lease.class).mem_mib;
            let job = running.get(lease.runner_name.as_str()).copied();
            let wanted = match (job, lease.state) {
                (Some(job), _) => bound_reserve(
                    &profiles,
                    class_mem,
                    (
                        self.limit_mib(lease.class),
                        budgets.get(lease.drone.as_str()).copied(),
                    ),
                    job,
                ),
                (None, LeaseStatus::Pending) => mint.get(&(lease.class, lease.scope)).copied(),
                (None, _) => lease.reserve_mib,
            };
            // Dry-run holds class sizes, like off.
            self.reserve(lease, wanted.filter(|_| applied), job).await;
            let e = by_class.entry(lease.class).or_insert(ClassReserved {
                class: lease.class,
                leases: 0,
                learned_leases: 0,
                class_mib: 0,
                learned_mib: 0,
            });
            e.leases += 1;
            e.learned_leases +=
                u32::from(job.is_some_and(|(r, n)| profiles.reserve_for(r, n).is_some()));
            e.class_mib = e.class_mib.saturating_add(class_mem);
            // Applied: what the lease holds. Dry-run: what it would.
            let reserved = if applied { lease.reserve_mib } else { wanted };
            e.learned_mib = e.learned_mib.saturating_add(reserved.unwrap_or(class_mem));
        }
        PassMemory {
            view: JobMemoryView::of(settings, &profiles, &mint, by_class.into_values().collect()),
            mint,
            applied,
        }
    }
}
