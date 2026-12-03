//! Learned per-job memory at the API: the memory limit a grant carries, what
//! a heartbeat tells a drone its running leases reserve, and the gauges
//! `/metrics` reports. The rules are in [`crate::jobmem`].

use super::wire::LeaseReserve;
use crate::classes::Class;
use crate::drone::memlimit::LeaseMemory;
use crate::jobmem::JobMemoryView;
use crate::queen::Queen;
use crate::store::StoreError;

/// The memory limit a lease of `class` runs under, if limits are on: its
/// class's memory plus the headroom. A lease minted under its class size
/// (`reserve_mib`) keeps the class's limit, since the runner may take any
/// queued job of the class. One minted over it, for a queued job known to
/// outgrow the class, gets that size plus the headroom: the limit never
/// falls below what the lease reserves.
pub(super) fn lease_memory(
    queen: &Queen,
    class: Class,
    reserve_mib: Option<u64>,
) -> Option<LeaseMemory> {
    let cfg = queen.config();
    let mem = cfg.classes.spec(class).mem_mib;
    cfg.lease_memory
        .as_ref()
        .map(|m| m.limit(mem.max(applied_reserve(queen, reserve_mib).unwrap_or(0))))
}

/// The health event text for an OOM-killed lease: the kill was the job's own
/// (`own`, read from the lease's cgroup or made by the host memory guard),
/// or one in its drone's container while it ran.
pub(super) fn kill_reason(id: &str, own: bool) -> String {
    if own {
        format!("lease {id}: a job process was OOM-killed at its memory limit")
    } else {
        format!("lease {id}: a process in its drone's container was OOM-killed while it ran")
    }
}

/// What a lease is granted and told it reserves: its stored reservation
/// while learned sizes are applied, else its class size. With `job_memory`
/// off or in dry-run a size stored while it was on is ignored at once, before
/// the next pass clears it.
pub(super) fn applied_reserve(queen: &Queen, reserve_mib: Option<u64>) -> Option<u64> {
    reserve_mib.filter(|_| queen.config().job_memory.applies())
}

/// What each lease `drone` lists as active reserves now, so the drone's local
/// admission ledger follows the queen's sizing of each job. With `job_memory`
/// off or in dry-run every lease is listed at its class size: a drone that
/// was told a learned size while it was on goes back to its own class table,
/// instead of keeping the smaller number until the lease ends.
pub(super) async fn lease_reserves(
    queen: &Queen,
    drone: &str,
    active: &[String],
) -> Result<Vec<LeaseReserve>, StoreError> {
    if active.is_empty() {
        return Ok(Vec::new());
    }
    Ok(queen
        .store()
        .active_leases()
        .await?
        .into_iter()
        .filter(|l| l.drone == drone && active.contains(&l.id))
        .map(|l| LeaseReserve {
            mem_mib: applied_reserve(queen, l.reserve_mib),
            lease_id: l.id,
        })
        .collect())
}

/// `v` as a gauge value: exact below 2^53, which MiB-seconds of a day's
/// leases stay far under. Built from the two 32-bit halves, each of which
/// converts to `f64` without loss.
fn gauge_value(v: u64) -> f64 {
    let half = |bits: u64| f64::from(u32::try_from(bits).unwrap_or(u32::MAX));
    half(v >> 32) * 4_294_967_296.0 + half(v & u64::from(u32::MAX))
}

/// Learned per-job memory as gauges: what is reserved against what the class
/// sizes would reserve and what jobs used, how many leases run on a learned
/// reservation, and OOM kills.
pub(super) fn metrics(m: &JobMemoryView, gauge: &mut impl FnMut(&str, &str, Vec<(String, f64)>)) {
    let f = gauge_value;
    let class = |c: Class, rest: &str| format!("class=\"{c}\"{rest}");
    gauge(
        "borg_job_memory_applied",
        "1 while leases reserve learned per-job memory (job_memory on and not dry-run).",
        vec![(String::new(), f64::from(u8::from(m.enabled && !m.dry_run)))],
    );
    gauge(
        "borg_job_memory_jobs_learned",
        "Jobs with a learned memory reservation.",
        vec![(
            String::new(),
            f(u64::try_from(m.jobs_learned).unwrap_or(u64::MAX)),
        )],
    );
    gauge(
        "borg_job_memory_mint_mib",
        "Memory a runner minted at the last pass for a class and scope reserved, where under its class size (dry-run: would have).",
        m.mint
            .iter()
            .map(|s| {
                (
                    class(s.class, &format!(",scope=\"{}\"", s.scope.as_str())),
                    f(s.mem_mib),
                )
            })
            .collect(),
    );
    gauge(
        "borg_job_memory_active_leases",
        "Active leases at the last pass; coverage=\"learned\" counts those running a job with a learned reservation.",
        m.active
            .iter()
            .flat_map(|a| {
                [
                    (class(a.class, ",coverage=\"all\""), f64::from(a.leases)),
                    (
                        class(a.class, ",coverage=\"learned\""),
                        f64::from(a.learned_leases),
                    ),
                ]
            })
            .collect(),
    );
    gauge(
        "borg_job_memory_active_reserved_mib",
        "Memory the active leases reserve by sizing: their class sizes, and learned per-job reservations (in force, or what they would be in dry-run).",
        m.active
            .iter()
            .flat_map(|a| {
                [
                    (class(a.class, ",sizing=\"class\""), f(a.class_mib)),
                    (class(a.class, ",sizing=\"learned\""), f(a.learned_mib)),
                ]
            })
            .collect(),
    );
    gauge(
        "borg_job_memory_recent_mib_seconds",
        "Memory-time of leases finished in the last day: reserved, what class sizes would have reserved, and used (at each lease's peak).",
        m.recent
            .iter()
            .flat_map(|u| {
                [
                    (class(u.class, ",kind=\"reserved\""), f(u.reserved_mib_secs)),
                    (class(u.class, ",kind=\"class\""), f(u.class_mib_secs)),
                    (class(u.class, ",kind=\"used\""), f(u.used_mib_secs)),
                ]
            })
            .collect(),
    );
    gauge(
        "borg_job_memory_recent_leases",
        "Leases with a known job finished in the last day; coverage=\"learned\" counts those that ended on a learned reservation.",
        m.recent
            .iter()
            .flat_map(|u| {
                [
                    (class(u.class, ",coverage=\"all\""), f(u.leases)),
                    (class(u.class, ",coverage=\"learned\""), f(u.learned_leases)),
                ]
            })
            .collect(),
    );
    gauge(
        "borg_job_memory_recent_oom_kills",
        "Leases with a known job OOM-killed in the last day.",
        m.recent
            .iter()
            .map(|u| (class(u.class, ""), f(u.oom_kills)))
            .collect(),
    );
}

#[cfg(test)]
mod tests {
    use super::gauge_value;

    #[test]
    fn gauge_values_are_exact_across_the_32_bit_boundary() {
        assert_eq!(gauge_value(0).to_bits(), 0.0_f64.to_bits());
        assert_eq!(gauge_value(12_288).to_bits(), 12_288.0_f64.to_bits());
        let edge = u64::from(u32::MAX);
        assert_eq!(gauge_value(edge).to_bits(), 4_294_967_295.0_f64.to_bits());
        assert_eq!(
            gauge_value(edge + 1).to_bits(),
            4_294_967_296.0_f64.to_bits()
        );
        // A day of five heavy leases, in MiB-seconds.
        let day = 5 * 20_480 * 86_400;
        assert_eq!(gauge_value(day).to_bits(), 8_847_360_000.0_f64.to_bits());
    }
}
