//! Replays two recorded days of CI demand through [`plan`] with the committed
//! queen config, with and without `burst.pacing`.
//!
//! `replay/<day>.txt` is read from the queen's own history (`github_job_queue`
//! joined to `job_telemetry`, and `burst_vms`). Its rows are:
//!
//! * `day <unix start> <owned units> <owned light slots> <recorded minutes>`
//! * `vm <drone> <created minute> <ended minute>`: a deploy drone as it ran, or
//!   a shared or light one left over from the day before (ended -1: the rule
//!   under test decides)
//! * `<minute> <class and scope> <jobs> <mean seconds>`: jobs created in the
//!   ten minutes from `<minute>`, short (under ten minutes) and long apart
//!
//! Only jobs that ran are recorded. Jobs cancelled while they queued have no
//! class in the history, so both sides of the comparison leave them out and
//! waits in the starved hours read low. 2026-12-21 is recorded to 20:07 UTC.
//! A heavy job takes 4 units, a medium one 2, a light one 1.

use super::*;

/// What one burst drone runs at once: 184 GiB of 20 GiB heavy jobs, or 15
/// light ones.
const SHARED_UNITS: u32 = 38;
const LIGHT_UNITS: u32 = 15;
/// Creation to first lease, as measured on the current image.
const BOOT_SECS: i64 = 120;

#[derive(Clone)]
struct Job {
    at: i64,
    class: Class,
    scope: Scope,
    secs: i64,
}

fn units(class: Class) -> u32 {
    match class {
        Class::Heavy => 4,
        Class::Medium => 2,
        Class::Light => 1,
    }
}

struct Day {
    start: i64,
    recorded_secs: i64,
    owned: u32,
    owned_light: u32,
    vms: Vec<BurstVm>,
    jobs: Vec<Job>,
}

fn parse(text: &str) -> Day {
    let mut day = Day {
        start: 0,
        recorded_secs: 0,
        owned: 0,
        owned_light: 0,
        vms: Vec::new(),
        jobs: Vec::new(),
    };
    for line in text.lines() {
        let f: Vec<&str> = line.split(' ').collect();
        let int = |i: usize| f[i].parse::<i64>().unwrap();
        match f[0] {
            "day" => {
                day.start = int(1);
                day.owned = u32::try_from(int(2)).unwrap();
                day.owned_light = u32::try_from(int(3)).unwrap();
                day.recorded_secs = int(4) * 60;
            }
            "vm" => {
                let mut v = vm(f[1], "us-central1-a", day.start + int(2) * 60);
                v.enrolled_at = Some(v.created_at + BOOT_SECS);
                v.ended_at = (int(3) >= 0).then_some(day.start + int(3) * 60);
                day.vms.push(v);
            }
            minute => {
                let class = match &f[1][..1] {
                    "H" => Class::Heavy,
                    "M" => Class::Medium,
                    _ => Class::Light,
                };
                let scope = if f[1].ends_with('m') {
                    Scope::Main
                } else {
                    Scope::Pr
                };
                let from = day.start + minute.parse::<i64>().unwrap() * 60;
                for k in 0..int(2) {
                    day.jobs.push(Job {
                        at: from + k * 600 / int(2),
                        class,
                        scope,
                        secs: int(3),
                    });
                }
            }
        }
    }
    day.jobs.sort_by_key(|j| j.at);
    day
}

/// A place jobs run: an owned machine group or one burst drone.
struct Host {
    drone: Option<String>,
    units: u32,
    light_only: bool,
    /// (ends at, units)
    running: Vec<(i64, u32)>,
}

impl Host {
    fn used(&self) -> u32 {
        self.running.iter().map(|(_, u)| u).sum()
    }
}

struct Outcome {
    /// Heavy and medium jobs by hour of creation: minutes each waited. A job
    /// still queued at the end counts what it had waited by then.
    waits: Vec<Vec<f64>>,
    /// Shared-pool machine-hours in each hour.
    shared: Vec<f64>,
    spent: SpendUsd,
    hard_drains: usize,
    line_reached: Option<i64>,
}

fn replay(cfg: &BurstSettings, day: &Day) -> Outcome {
    let mut st = BurstState::default();
    let end = day.start + day.recorded_secs;
    let mut out = Outcome {
        waits: vec![Vec::new(); 24],
        shared: vec![0.0; 24],
        spent: SpendUsd {
            day: 0.0,
            month: 0.0,
        },
        hard_drains: 0,
        line_reached: None,
    };
    let host = |drone: Option<String>, units, light_only| Host {
        drone,
        units,
        light_only,
        running: Vec::new(),
    };
    let mut hosts = vec![
        host(None, day.owned, false),
        host(None, day.owned_light, true),
    ];
    let is_deploy = |v: &BurstVm| v.drone.starts_with("gcp-deploy-");
    let for_vm = |v: &BurstVm| {
        let light = v.drone.starts_with("gcp-light-");
        host(
            Some(v.drone.clone()),
            if light { LIGHT_UNITS } else { SHARED_UNITS },
            light,
        )
    };
    let mut vms: Vec<BurstVm> = Vec::new();
    let mut arriving = day.jobs.iter().peekable();
    let mut queue: Vec<Job> = Vec::new();
    let mut names = 0;
    let hour = |at: i64| usize::try_from((at - day.start).max(0) / 3600).unwrap();
    for v in day.vms.iter().filter(|v| !is_deploy(v)) {
        hosts.push(for_vm(v));
        vms.push(v.clone());
    }

    let mut now = day.start;
    while now < end {
        for h in &mut hosts {
            h.running.retain(|(ends, _)| *ends > now);
        }
        while let Some(j) = arriving.next_if(|j| j.at <= now) {
            queue.push(j.clone());
        }
        // Main first, then pull requests, oldest first; one pull request per
        // three main jobs once one has waited 15 minutes (`pr_fairness`).
        let (main, pr): (Vec<Job>, Vec<Job>) =
            queue.drain(..).partition(|j| j.scope == Scope::Main);
        let turns = pr.first().is_some_and(|j| now - j.at >= 900);
        let (mut main, mut pr) = (main.into_iter(), pr.into_iter());
        let mut order: Vec<Job> = Vec::new();
        loop {
            let before = order.len();
            order.extend(main.by_ref().take(if turns { 3 } else { usize::MAX }));
            order.extend(pr.by_ref().take(if turns { 1 } else { usize::MAX }));
            if order.len() == before {
                break;
            }
        }
        for j in order {
            let need = units(j.class);
            // Owned machines first, then the emptiest burst drone.
            let slot = hosts
                .iter_mut()
                .filter(|h| h.used() + need <= h.units)
                .filter(|h| !h.light_only || j.class == Class::Light)
                .filter(|h| {
                    h.drone.as_ref().is_none_or(|d| {
                        vms.iter().any(|v| {
                            &v.drone == d
                                && v.draining_at.is_none()
                                && v.ended_at.is_none()
                                && now >= v.created_at + BOOT_SECS
                        })
                    })
                })
                .min_by_key(|h| (h.drone.is_some(), h.used()));
            if let Some(h) = slot {
                h.running.push((now + j.secs, need));
                if j.class != Class::Light {
                    out.waits[hour(j.at)].push(secs_f64((now - j.at).max(0)) / 60.0);
                }
            } else {
                queue.push(j);
            }
        }
        queue.sort_by_key(|j| j.at);

        let mut seen = vms.clone();
        for v in day.vms.iter().filter(|v| is_deploy(v)) {
            if v.created_at <= now {
                let mut v = v.clone();
                v.ended_at = v.ended_at.filter(|e| *e <= now);
                seen.push(v);
            }
        }
        let drones: Vec<ObservedDrone> = seen
            .iter()
            .filter(|v| v.ended_at.is_none() && now >= v.created_at + BOOT_SECS)
            .map(|v| {
                let held = hosts
                    .iter()
                    .find(|h| h.drone.as_ref() == Some(&v.drone))
                    .map_or(1, |h| h.running.len());
                drone(&v.drone, true, u32::try_from(held).unwrap())
            })
            .collect();
        let mut need = Vec::new();
        for class in [Class::Light, Class::Medium, Class::Heavy] {
            for scope in [Scope::Main, Scope::Pr] {
                let n = queue
                    .iter()
                    .filter(|j| j.class == class && j.scope == scope)
                    .count();
                if n > 0 {
                    need.push(unmet(class, scope, u32::try_from(n).unwrap()));
                }
            }
        }
        let cfg = cfg.at(now);
        let p = run(&cfg, &mut st, now, &need, &drones, &seen);
        out.spent = p.spend_usd;
        if p.pools[0].outcome == "over_budget" {
            out.line_reached.get_or_insert(now - day.start);
        }
        for a in &p.actions {
            match a {
                Action::Create { pool, .. } => {
                    names += 1;
                    let v = vm(&format!("gcp-{pool}-r{names}"), "us-central1-a", now);
                    hosts.push(for_vm(&v));
                    vms.push(v);
                }
                Action::Drain { drone, why } => {
                    if let Some(v) = vms.iter_mut().find(|v| &v.drone == drone) {
                        v.draining_at = Some(now);
                        if *why == "budget spent" {
                            out.hard_drains += 1;
                            out.line_reached.get_or_insert(now - day.start);
                        }
                    }
                }
                Action::Undrain { drone } => {
                    if let Some(v) = vms.iter_mut().find(|v| &v.drone == drone) {
                        v.draining_at = None;
                    }
                }
                Action::Delete { drone, .. } => {
                    if let Some(v) = vms.iter_mut().find(|v| &v.drone == drone) {
                        v.ended_at = Some(now);
                    }
                }
                Action::Scrub { .. } => {}
            }
        }
        let shared = vms
            .iter()
            .filter(|v| v.drone.starts_with("gcp-shared-") && v.ended_at.is_none())
            .count();
        out.shared[hour(now)] += count_f64(shared) / 60.0;
        now += 60;
    }
    for j in queue.iter().filter(|j| j.class != Class::Light) {
        out.waits[hour(j.at)].push(secs_f64(end - j.at.max(day.start)) / 60.0);
    }
    out
}

fn mean(v: &[f64]) -> f64 {
    if v.is_empty() {
        return 0.0;
    }
    v.iter().sum::<f64>() / count_f64(v.len())
}

/// Mean minutes heavy and medium jobs waited, by UTC hour of creation.
fn by_hour(o: &Outcome) -> String {
    let cell = |w: &Vec<f64>| format!("{:4.0}", mean(w));
    o.waits.iter().map(cell).collect()
}

/// 15:00 to 24:00 UTC, 07:00 to 16:00 Pacific.
fn working_day(o: &Outcome) -> f64 {
    mean(&o.waits[15..].concat())
}

#[test]
fn pacing_keeps_the_shared_pool_running_into_the_working_day() {
    let text = include_str!("../../../../../../config/borg/queen.json");
    let paced = crate::config::QueenConfig::from_json(text)
        .unwrap()
        .burst
        .unwrap();
    assert!(paced.pacing.is_some());
    // The recorded demand predates the longer merge build. Reproduce the
    // original unpaced budget window with its 130-minute retirement margin.
    // Never use that shorter margin for the committed policy comparison.
    let mut historical = paced.clone();
    historical.scale_down.retire_margin_secs = 130 * 60;
    for (name, text) in [
        ("2026-12-20", include_str!("replay/2026-12-20.txt")),
        ("2026-12-21", include_str!("replay/2026-12-21.txt")),
    ] {
        let day = parse(text);
        let (reached, _) = compare_pacing(name, &historical, &day);
        assert!((15 * 3600..20 * 3600).contains(&reached), "{name}");

        // Earlier retirement changes the unpaced spend curve. Both
        // traces still exhaust the pool during the recorded working day.
        // With current pacing the pool must last through both recordings.
        let (reached, paced_limit) = compare_pacing(name, &paced, &day);
        assert!((15 * 3600..day.recorded_secs).contains(&reached), "{name}");
        assert_eq!(paced_limit, None, "{name} exhausted the paced budget");
    }
}

fn compare_pacing(name: &str, paced: &BurstSettings, day: &Day) -> (i64, Option<i64>) {
    let mut unpaced = paced.clone();
    unpaced.pacing = None;
    let (before, after) = (replay(&unpaced, day), replay(paced, day));
    for (label, o) in [("before", &before), ("after", &after)] {
        println!(
            "{name} margin={}s {label}: {:.0} USD, line reached at minute {:?}, {} drained by it, mean wait {:.1} min, 15-24Z {:.1} min",
            paced.scale_down.retire_margin_secs,
            o.spent.day,
            o.line_reached.map(|s| s / 60),
            o.hard_drains,
            mean(&o.waits.concat()),
            working_day(o),
        );
        println!("  wait     {}", by_hour(o));
        let cell = |m: &f64| format!("{m:4.1}");
        let machines: String = o.shared.iter().map(cell).collect();
        println!("  machines {machines}");
        assert!(o.spent.day <= 300.0, "{name} {label}: {}", o.spent.day);
    }
    let reached = before.line_reached.expect("the line is reached");
    assert!(before.hard_drains > 0, "{name}");
    assert!(after.line_reached.is_none_or(|at| at > reached), "{name}");
    assert!(after.hard_drains <= before.hard_drains, "{name}");
    assert!(working_day(&after) < working_day(&before) / 2.0, "{name}");
    assert!(
        mean(&after.waits.concat()) < mean(&before.waits.concat()),
        "{name}"
    );
    (reached, after.line_reached)
}
