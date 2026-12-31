//! The queen's view of each drone's admission: the CPU pressure window it
//! averages, the state each drone settled in last pass (for hysteresis), and
//! the live memory facts the allocator sizes drones by.

use std::collections::HashMap;

use super::{Queen, platform_of};
use crate::allocator::{AdmissionState, DroneAdmission, HostMemory, LiveFacts};
use crate::config::AdmissionSettings;
use crate::envcontract::EnvFacts;
use crate::probe::Capacity;

/// Whether drone `id` may be given a work unit for `platform`: it runs that
/// platform and its last heartbeat said it runs units. An older drone build
/// never says so and would leave the unit unstarted until it runs out of
/// attempts, so a rollout's mixed fleet only places units on new drones.
pub(super) fn unit_host(
    id: &str,
    capacities: &HashMap<String, Capacity>,
    rows: &HashMap<&str, &crate::store::DroneRow>,
    platform: &str,
) -> bool {
    capacities
        .get(id)
        .is_some_and(|c| platform_of(c) == platform)
        && rows.get(id).is_some_and(|r| r.runs_units)
}

/// Samples kept per drone: 10 s heartbeats over a 180 s window need 18.
const CPU_PRESSURE_SAMPLES: usize = 64;

/// The mean of the samples observed within `max_age_secs` of `now`, rounded
/// to permille, or `None` without one. A drone reports `some avg10`, a 10 s
/// window that a reclaim scan, container teardown or a git fetch pushes past
/// the thresholds for one or two heartbeats; the queen samples it once a
/// tick, so a drone with nothing running could flip to `light_only` or
/// `closed` on a burst (10/23 explain history: gha-heavy-pve50-1 changed
/// state at nearly every 300 s tick). Admission answers whether the host is
/// oversubscribed for minutes, so it reads the window mean.
pub(super) fn pressure_window_mean(
    samples: &[(i64, u16)],
    now: i64,
    max_age_secs: i64,
) -> Option<u16> {
    let fresh = samples
        .iter()
        .filter(|(at, _)| (0..=max_age_secs).contains(&(now - at)))
        .map(|&(_, pm)| u64::from(pm.min(1000)));
    let (sum, n) = fresh.fold((0u64, 0u64), |(s, n), pm| (s + pm, n + 1));
    (n > 0).then(|| u16::try_from((sum + n / 2) / n).unwrap_or(1000))
}

/// How recent a reading must be to show that the pressure is still there.
const CPU_PRESSURE_NOW_SECS: i64 = 60;

/// The pressure admission judges: the window mean, or the mean of the last
/// [`CPU_PRESSURE_NOW_SECS`] when that is lower. The window keeps a burst of a
/// heartbeat or two from closing a drone; by itself it also kept one closed
/// for minutes after a longer burst had ended (2026-12-31: gcp-build-1 refused
/// pull-request units at 467 permille with 20 of 32 vCPU unreserved, while
/// the two minutes before had averaged under 184). So work is shed only for
/// pressure that lasted and is still there.
pub(super) fn standing_pressure(
    samples: &[(i64, u16)],
    now: i64,
    max_age_secs: i64,
) -> Option<u16> {
    let window = pressure_window_mean(samples, now, max_age_secs)?;
    let recent = pressure_window_mean(samples, now, max_age_secs.min(CPU_PRESSURE_NOW_SECS));
    Some(recent.map_or(window, |recent| recent.min(window)))
}

impl Queen {
    /// Record a heartbeat's CPU pressure reading for the admission window.
    /// Without a reading nothing is recorded: the window then empties and
    /// admission falls back to the load estimate.
    pub(crate) fn note_cpu_pressure(&self, drone: &str, observed_at: i64, psi_pm: Option<u16>) {
        let Some(pm) = psi_pm else { return };
        let mut all = self.cpu_pressure.lock().expect("cpu pressure lock");
        let samples = all.entry(drone.to_owned()).or_default();
        if samples.back().is_some_and(|&(at, _)| at >= observed_at) {
            return;
        }
        samples.push_back((observed_at, pm));
        while samples.len() > CPU_PRESSURE_SAMPLES {
            samples.pop_front();
        }
    }

    /// The admission state `drone` settled in on the previous pass.
    fn admission_prev(&self, drone: &str) -> Option<AdmissionState> {
        self.admission_prev
            .lock()
            .expect("admission state lock")
            .get(drone)
            .copied()
    }

    /// Remember this pass's states; drones absent from it are forgotten.
    pub(super) fn note_admission(&self, admission: &[DroneAdmission]) {
        *self.admission_prev.lock().expect("admission state lock") = admission
            .iter()
            .map(|a| (a.drone_id.clone(), a.state))
            .collect();
    }

    /// The drone's admission pressure from its readings within
    /// `max_age_secs`, see [`standing_pressure`].
    pub(super) fn cpu_pressure(&self, drone: &str, now: i64, max_age_secs: i64) -> Option<u16> {
        let all = self.cpu_pressure.lock().expect("cpu pressure lock");
        let samples: Vec<(i64, u16)> = all.get(drone)?.iter().copied().collect();
        standing_pressure(&samples, now, max_age_secs)
    }

    /// Load `drone`'s fresh pressure and live memory readings into `state`,
    /// the inputs CPU-pressure admission, live memory accounting and the
    /// node memory pool need. The allocation pass and `/status` both call
    /// this, so status free slots follow the room a pass would place in. No
    /// admission settings, or facts older than `facts_max_age_secs`, leave
    /// the inputs unset.
    pub(crate) fn load_live_admission(
        &self,
        state: &mut crate::allocator::DroneState,
        drone: &crate::store::DroneRow,
        cap: &Capacity,
        now_ts: i64,
    ) {
        let Some(a) = &self.cfg.admission else {
            return;
        };
        let Some(f) = drone
            .env_facts
            .as_ref()
            .filter(|f| now_ts - f.observed_at <= a.facts_max_age_secs)
        else {
            return;
        };
        state.cpu_psi_pm = self
            .cpu_pressure(&drone.name, now_ts, a.facts_max_age_secs)
            .or(f.cpu_psi_some_avg10_pm);
        state.cpu_load_pm = crate::allocator::load_pressure_pm(f.load_per_cpu_pm, f.cpu_busy_pm);
        state.live = self.live_facts(drone, cap, f, a, state.mem_mib);
    }

    /// What fresh `facts` say about `drone`'s memory; see [`LiveFacts`].
    /// `budget_mib` is the drone's memory budget (net of reserve and caps).
    pub(super) fn live_facts(
        &self,
        drone: &crate::store::DroneRow,
        cap: &Capacity,
        facts: &EnvFacts,
        settings: &AdmissionSettings,
        budget_mib: u64,
    ) -> LiveFacts {
        LiveFacts {
            mem_used_mib: facts
                .mem_available_mib
                .map(|a| used_within_budget(cap.mem_mib, a, budget_mib)),
            host: facts
                .host_key
                .clone()
                .zip(facts.host_mem_available_mib)
                .map(|(key, available_mib)| HostMemory {
                    key,
                    available_mib,
                    reserve_mib: settings.host_reserve_mem_mib,
                }),
            mem_psi_pm: facts.mem_psi_some_avg10_pm,
            admission_prev: self.admission_prev(&drone.name),
            mem_headroom_mib: facts.mem_headroom_mib,
        }
    }
}

/// Host memory in use that eats into a drone's budget. The reading is the
/// whole host's (total less available), and the budget is only part of the
/// host: the OS reserve and, on a capped drone, the memory the cap lends to
/// nothing (`total - budget` together) are there for the host's own use, so
/// host use up to that much costs the budget nothing. Only use beyond it
/// shrinks the room leases can take.
/// (2026-11-16: wsl-desktop, 48 GiB VM, 15 GiB budget, 3.3 GiB of VM-wide use
/// charged against the budget left 12 GiB, so a heavy job never fit.
/// 2026-12-21: build-heavy-1, 23023 MiB VM, 2048 MiB reserve, 20975 MiB
/// budget, 1783 MiB of system use charged against the budget left an idle
/// drone 19192 MiB, under the 20480 MiB heavy class, so it held no heavy lease
/// for hours while 300+ heavy jobs queued.)
pub(crate) fn used_within_budget(total_mib: u64, available_mib: u64, budget_mib: u64) -> u64 {
    let used = total_mib.saturating_sub(available_mib);
    let outside_budget = total_mib.saturating_sub(budget_mib);
    used.saturating_sub(outside_budget)
}

#[cfg(test)]
mod tests {
    use super::{standing_pressure, used_within_budget};

    #[test]
    fn pressure_counts_while_it_lasts_and_no_longer() {
        // Heartbeats every 10 s; the burst runs from 0 to 80.
        let burst = |until: i64| -> Vec<(i64, u16)> {
            (-10..=until / 10)
                .map(|i| i * 10)
                .map(|at| (at, if (0..80).contains(&at) { 950 } else { 50 }))
                .collect()
        };
        let at = |now| standing_pressure(&burst(now), now, 180).unwrap();
        // One or two high heartbeats do not shed work.
        assert!(at(10) < 300, "{}", at(10));
        // A minute and more of it does.
        assert!(at(70) >= 300, "{}", at(70));
        // A minute after it ended the drone is open again. The window mean
        // alone still read over 300 then.
        assert_eq!(at(140), 50);
        assert!(super::pressure_window_mean(&burst(140), 140, 180).unwrap() >= 300);
        // Lasting pressure is never discounted, nor is a drone whose last
        // reading is older than the short window.
        let steady: Vec<(i64, u16)> = (0..=18).map(|i| (i * 10, 700)).collect();
        assert_eq!(standing_pressure(&steady, 180, 180), Some(700));
        assert_eq!(standing_pressure(&steady, 250, 180), Some(700));
        assert_eq!(standing_pressure(&[], 0, 180), None);
    }

    #[test]
    fn a_capped_drone_is_charged_only_host_use_beyond_what_its_budget_leaves_free() {
        // wsl-desktop on 2026-11-16: 48174 MiB VM, 15360 MiB budget, 3323 MiB
        // in use VM-wide. All of it fits in the 32814 MiB outside the budget,
        // so the budget keeps its full room.
        assert_eq!(used_within_budget(48174, 48174 - 3323, 15360), 0);
        // Host use beyond what lies outside the budget is charged: 36814 MiB
        // in use, 4000 over.
        assert_eq!(used_within_budget(48174, 48174 - 36814, 15360), 4000);
    }

    #[test]
    fn an_uncapped_drone_keeps_its_budget_while_the_system_stays_in_its_reserve() {
        // build-heavy-1 on 2026-12-21: 23023 MiB VM, 2048 MiB reserve, so a
        // 20975 MiB budget. Idle, its system used 1783 MiB, inside the
        // reserve: the budget keeps its whole room and an idle drone holds
        // the 20480 MiB heavy class.
        assert_eq!(used_within_budget(23023, 23023 - 1783, 20975), 0);
        // System and job use beyond the reserve is charged: 9000 MiB in use
        // with a 2048 MiB reserve leaves 6952 MiB against the budget.
        assert_eq!(used_within_budget(32768, 32768 - 9000, 30720), 6952);
        // A budget larger than the host never underflows.
        assert_eq!(used_within_budget(4096, 0, 30720), 4096);
    }
}
