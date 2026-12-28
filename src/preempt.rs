//! Preemption: a pure choice of running leases to cancel for starving demand.
//!
//! Demand of a `(class, scope)` that the allocator could not place and that has
//! waited at least `after_secs` may displace a running lease of a strictly
//! lower-priority scope, provided freeing that lease leaves its drone room for
//! the starving class and the drone could then take it (accepting, and its
//! [`Trust`] admits the starving scope). Priority is the [`Scope`] ordering:
//! smaller outranks. `for_scopes` narrows which starving scopes may preempt at
//! all, so a fleet can let deploy demand reclaim a deploy-trust drone from main
//! CI without main demand cancelling pull-request jobs.
//!
//! [`Trust`]: crate::classes::Trust

use std::collections::BTreeSet;

use serde::Deserialize;

use crate::allocator::{
    ActiveLease, DroneState, LeaseState, MintMem, QueueAge, Unmet, free_room, free_slots, mint_spec,
};
use crate::classes::{Class, Classes, Scope};

#[derive(Debug, Clone, PartialEq, Eq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PreemptSettings {
    /// Starving demand must have waited this long.
    pub after_secs: u64,
    /// Most leases cancelled in one queen pass.
    pub max_per_pass: u32,
    /// A lease younger than this is never cancelled.
    pub min_victim_age_secs: u64,
    /// Starving demand of these scopes may preempt; other scopes only wait.
    /// Default: every scope.
    #[serde(default = "all_scopes")]
    pub(crate) for_scopes: Vec<Scope>,
}

fn all_scopes() -> Vec<Scope> {
    Scope::ALL.to_vec()
}

impl PreemptSettings {
    pub fn validate(&self) -> Result<(), String> {
        if self.after_secs == 0 || self.max_per_pass == 0 || self.min_victim_age_secs == 0 {
            return Err(
                "preemption after_secs, max_per_pass and min_victim_age_secs must be positive"
                    .to_owned(),
            );
        }
        if self.for_scopes.is_empty() {
            return Err("preemption for_scopes must name at least one scope".to_owned());
        }
        Ok(())
    }

    fn preempts_for(&self, scope: Scope) -> bool {
        self.for_scopes.contains(&scope)
    }
}

/// A running lease whose job is known, so it can be cancelled.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Running {
    pub lease_id: String,
    pub drone: String,
    pub class: Class,
    pub scope: Scope,
    pub started_at: i64,
    /// Already told to stop; its drone is not yet free.
    pub preempted: bool,
    /// What the lease reserves when the queen sized it by its job; `None`
    /// is its class size. See [`ActiveLease::mem_mib`].
    pub mem_mib: Option<u64>,
    /// What its job may still write; see [`ActiveLease::disk_mib`].
    pub disk_mib: Option<u64>,
}

#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Victim {
    pub lease_id: String,
    pub drone: String,
    pub class: Class,
    pub scope: Scope,
    /// The starving demand this cancellation is for.
    pub for_class: Class,
    pub for_scope: Scope,
}

pub struct PreemptInput<'a> {
    pub classes: &'a Classes,
    pub settings: &'a PreemptSettings,
    pub drones: &'a [DroneState],
    /// Every active lease that is not in `running` (pending, unit-placed, or
    /// running with no known job); they hold capacity and are never victims.
    pub others: &'a [ActiveLease],
    pub running: &'a [Running],
    /// Demand the allocator could not place this pass.
    pub unmet: &'a [Unmet],
    /// What a runner minted now for the starving demand reserves, where
    /// under its class size: the size the allocator would place it at.
    pub mint: &'a MintMem,
    pub queue_ages: &'a [QueueAge],
    pub now: i64,
}

/// Capacity held by each lease: `Some(i)` marks `running[i]`.
type Held = Vec<(Option<usize>, ActiveLease)>;

/// Whether `running[i]`'s drone could hold a `class` lease of `scope` once it
/// is gone: it must still take leases, its trust must admit the scope (a
/// shared drone never runs deploy work, so cancelling there frees nothing the
/// starving demand can use), and the remaining room must fit the class.
/// Every other lease keeps what it reserves, which for a job that outgrew
/// its class is more than the class size: cancelling beside such a job frees
/// less than class sizes suggest. The starving runner is sized as the
/// allocator would mint it, on a drone whose budget fits its whole class.
fn frees_room_for(
    input: &PreemptInput<'_>,
    held: &Held,
    i: usize,
    class: Class,
    scope: Scope,
) -> bool {
    let Some(drone) = input.drones.iter().find(|d| d.id == input.running[i].drone) else {
        return false;
    };
    if !drone.accepting || !drone.trust.admits(scope) {
        return false;
    }
    let rest: Vec<ActiveLease> = held
        .iter()
        .filter(|(c, _)| *c != Some(i))
        .map(|(_, l)| l.clone())
        .collect();
    let room = free_room(drone, &rest, input.classes);
    // Disk is judged with the victim still counted. Ending it returns none
    // of what it wrote, and its running reserve is an estimate of writes to
    // come, not space in hand: a disk shortage is never cancelled away.
    let all: Vec<ActiveLease> = held.iter().map(|(_, l)| l.clone()).collect();
    let spec = mint_spec(input.classes, input.mint, class, scope);
    !drone.blocked_classes.contains(&class)
        && drone.mem_mib >= input.classes.spec(class).mem_mib
        && free_slots(drone, &room, class, &spec) > 0
        && drone.disk_admits(&all, class)
}

/// Up to `max_per_pass` leases to cancel. Deterministic.
pub fn select(input: &PreemptInput<'_>) -> Vec<Victim> {
    let s = input.settings;
    let min_age = i64::try_from(s.min_victim_age_secs).unwrap_or(i64::MAX);
    let mut held: Held = input
        .others
        .iter()
        .map(|l| (None, l.clone()))
        .chain(input.running.iter().enumerate().map(|(i, r)| {
            (
                Some(i),
                ActiveLease {
                    drone_id: r.drone.clone(),
                    class: r.class,
                    scope: r.scope,
                    state: LeaseState::Running,
                    disk_mib: r.disk_mib,
                    mem_mib: r.mem_mib,
                    mem_floor_mib: None,
                    own_labels: Vec::new(),
                },
            )
        }))
        .collect();

    let mut starving: Vec<(Scope, Class)> = input
        .unmet
        .iter()
        .filter(|u| u.count > 0 && s.preempts_for(u.scope))
        .filter(|u| {
            input.queue_ages.iter().any(|a| {
                a.class == u.class && a.scope == u.scope && a.oldest_age_secs >= s.after_secs
            })
        })
        .map(|u| (u.scope, u.class))
        .collect();
    starving.sort_by_key(|&(scope, class)| (scope, std::cmp::Reverse(class)));
    starving.dedup();

    let mut out = Vec::new();
    let mut picked = BTreeSet::new();
    for (scope, class) in starving {
        if out.len() >= s.max_per_pass as usize {
            break;
        }
        // A cancellation already under way that frees room for this demand
        // covers it; cancelling more would take another job for nothing.
        let covered = input
            .running
            .iter()
            .enumerate()
            .any(|(i, r)| r.preempted && frees_room_for(input, &held, i, class, scope));
        if covered {
            continue;
        }
        let best = input
            .running
            .iter()
            .enumerate()
            .filter(|(i, r)| {
                !r.preempted
                    && !picked.contains(i)
                    && r.scope > scope
                    && input.now - r.started_at >= min_age
                    && frees_room_for(input, &held, *i, class, scope)
            })
            .min_by(|(_, a), (_, b)| {
                b.scope
                    .cmp(&a.scope)
                    .then(a.class.cmp(&b.class))
                    .then(b.started_at.cmp(&a.started_at))
                    .then(a.lease_id.cmp(&b.lease_id))
            });
        let Some((i, r)) = best else {
            continue;
        };
        picked.insert(i);
        // The freed room now belongs to the starving demand.
        if let Some((owner, lease)) = held.iter_mut().find(|(c, _)| *c == Some(i)) {
            *owner = None;
            lease.class = class;
            lease.scope = scope;
            let spec = mint_spec(input.classes, input.mint, class, scope);
            let on_drone = input.drones.iter().find(|d| d.id == lease.drone_id);
            lease.mem_mib = Some(on_drone.map_or(spec, |d| d.sized(&spec)).mem_mib);
        }
        out.push(Victim {
            lease_id: r.lease_id.clone(),
            drone: r.drone.clone(),
            class: r.class,
            scope: r.scope,
            for_class: class,
            for_scope: scope,
        });
    }
    out
}

#[cfg(test)]
mod tests {
    use super::*;

    const NOW: i64 = 10_000;

    fn settings() -> PreemptSettings {
        PreemptSettings {
            after_secs: 600,
            max_per_pass: 1,
            min_victim_age_secs: 60,
            for_scopes: Scope::ALL.to_vec(),
        }
    }

    fn trusted(mut d: DroneState, trust: crate::classes::Trust) -> DroneState {
        d.trust = trust;
        d
    }

    fn drone(id: &str, mem_mib: u64, vcpu: u32) -> DroneState {
        DroneState {
            id: id.to_owned(),
            vcpu,
            mem_mib,
            docker: true,
            accepting: true,
            max_leases: None,
            class_caps: std::collections::BTreeMap::new(),
            profiles: Vec::new(),
            blocked_classes: Vec::new(),
            trust: crate::classes::Trust::Shared,
            cpu_psi_pm: None,
            cpu_load_pm: None,
            cost_permille: crate::allocator::OWNED_COST_PERMILLE,
            live: crate::allocator::LiveFacts::default(),
            work_free_mib: None,
            disk_floor_mib: std::collections::BTreeMap::new(),
            disk_reserve_mib: std::collections::BTreeMap::new(),
        }
    }

    /// A drone sized for `n` leases of `class`.
    fn sized_for(id: &str, class: Class, n: u32) -> DroneState {
        let classes = Classes::default();
        let spec = classes.spec(class);
        drone(id, spec.mem_mib * u64::from(n), spec.vcpu * n)
    }

    fn run(id: &str, drone: &str, class: Class, scope: Scope, started_at: i64) -> Running {
        Running {
            lease_id: id.to_owned(),
            drone: drone.to_owned(),
            class,
            scope,
            started_at,
            preempted: false,
            mem_mib: None,
            disk_mib: None,
        }
    }

    type Demand = (Vec<Unmet>, Vec<QueueAge>);

    fn starving(keys: &[(Class, Scope)], age: u64) -> Demand {
        (
            keys.iter()
                .map(|&(class, scope)| Unmet {
                    class,
                    scope,
                    count: 1,
                })
                .collect(),
            keys.iter()
                .map(|&(class, scope)| QueueAge {
                    class,
                    scope,
                    oldest_age_secs: age,
                })
                .collect(),
        )
    }

    fn pick(
        settings: &PreemptSettings,
        drones: &[DroneState],
        running: &[Running],
        demand: &Demand,
    ) -> Vec<String> {
        pick_minted(settings, drones, running, demand, &MintMem::new())
    }

    fn pick_minted(
        settings: &PreemptSettings,
        drones: &[DroneState],
        running: &[Running],
        demand: &Demand,
        mint: &MintMem,
    ) -> Vec<String> {
        select(&PreemptInput {
            classes: &Classes::default(),
            settings,
            drones,
            others: &[],
            running,
            unmet: &demand.0,
            mint,
            queue_ages: &demand.1,
            now: NOW,
        })
        .into_iter()
        .map(|v| v.lease_id)
        .collect()
    }

    #[test]
    fn a_job_is_not_cancelled_when_what_the_others_reserve_leaves_no_room() {
        // 36 GiB: a heavy main job and a light pull-request job. By class
        // sizes (24 + 2.5 GiB) cancelling the light job leaves the starving
        // medium main job (12 GiB) its room.
        let classes = Classes::default();
        let drones = [drone("a", 36 * 1024, 16)];
        let heavy = run("heavy", "a", Class::Heavy, Scope::Main, 0);
        let light = run("light", "a", Class::Light, Scope::Pr, 0);
        let demand = starving(&[MEDIUM_MAIN], 900);
        let by_class = [heavy.clone(), light.clone()];
        assert_eq!(pick(&settings(), &drones, &by_class, &demand), ["light"]);
        // The heavy job is known to need 34 GiB and the light one 1 GiB:
        // cancelling the light job leaves 2 GiB, so it is not cancelled.
        let sized = [
            Running {
                mem_mib: Some(34 * 1024),
                ..heavy
            },
            Running {
                mem_mib: Some(1024),
                ..light.clone()
            },
        ];
        assert!(pick(&settings(), &drones, &sized, &demand).is_empty());
        // Sizes under the class cut the other way: beside a heavy job known
        // to need 4 GiB, class sizes hid room a cancellation does free.
        let tight = [drone(
            "a",
            classes.heavy.mem_mib + classes.light.mem_mib,
            16,
        )];
        let small_heavy = Running {
            mem_mib: Some(4 * 1024),
            ..run("heavy", "a", Class::Heavy, Scope::Main, 0)
        };
        let sized = [
            small_heavy,
            Running {
                mem_mib: Some(10 * 1024),
                ..light
            },
        ];
        assert_eq!(pick(&settings(), &tight, &sized, &demand), ["light"]);
    }

    #[test]
    fn starving_demand_is_sized_as_its_runner_would_be_minted() {
        // 26 GiB beside a heavy job (24 GiB): cancelling the light
        // pull-request job (2.5 GiB) leaves 2 GiB, no room for a medium job
        // at its class size.
        let drones = [drone("a", 26 * 1024, 16)];
        let running = [
            run("heavy", "a", Class::Heavy, Scope::Main, 0),
            run("light", "a", Class::Light, Scope::Pr, 0),
        ];
        let demand = starving(&[MEDIUM_MAIN], 900);
        assert!(pick(&settings(), &drones, &running, &demand).is_empty());
        // The queued medium main jobs are known to need 2 GiB: it fits.
        let mint = MintMem::from([(MEDIUM_MAIN, 2048)]);
        assert_eq!(
            pick_minted(&settings(), &drones, &running, &demand, &mint),
            ["light"]
        );
        // A drone under the medium class size hosts none, whatever the
        // mint size: the runner may be handed a job that needs it all.
        let small = [drone("a", 8 * 1024, 16)];
        let alone = [run("light", "a", Class::Light, Scope::Pr, 0)];
        assert!(pick_minted(&settings(), &small, &alone, &demand, &mint).is_empty());
    }

    const MEDIUM_MAIN: (Class, Scope) = (Class::Medium, Scope::Main);

    #[test]
    fn nothing_starves_before_the_threshold_or_without_unmet_demand() {
        let drones = [sized_for("host-a", Class::Medium, 1)];
        let running = [run("a", "host-a", Class::Medium, Scope::Pr, 0)];
        assert!(
            pick(
                &settings(),
                &drones,
                &running,
                &starving(&[MEDIUM_MAIN], 599)
            )
            .is_empty()
        );
        assert!(pick(&settings(), &drones, &running, &(vec![], vec![])).is_empty());
        let unplaced_but_not_queued = (starving(&[MEDIUM_MAIN], 9000).0, vec![]);
        assert!(pick(&settings(), &drones, &running, &unplaced_but_not_queued).is_empty());
    }

    #[test]
    fn starving_main_displaces_a_running_pr_lease() {
        let drones = [sized_for("host-a", Class::Medium, 1)];
        let running = [run("a", "host-a", Class::Medium, Scope::Pr, 0)];
        assert_eq!(
            pick(
                &settings(),
                &drones,
                &running,
                &starving(&[MEDIUM_MAIN], 600)
            ),
            ["a"]
        );
    }

    #[test]
    fn a_disk_shortage_is_never_cancelled_away() {
        // The drone's free disk is below medium's floor. A running lease's
        // writes are already in that reading, so cancelling it frees none.
        let mut d = sized_for("host-a", Class::Medium, 1);
        d.work_free_mib = Some(5 * 1024);
        d.disk_floor_mib = [(Class::Medium, 10 * 1024)].into_iter().collect();
        let running = [run("a", "host-a", Class::Medium, Scope::Pr, 0)];
        let demand = starving(&[MEDIUM_MAIN], 600);
        assert!(pick(&settings(), &[d.clone()], &running, &demand).is_empty());
        d.work_free_mib = Some(20 * 1024);
        assert_eq!(pick(&settings(), &[d.clone()], &running, &demand), ["a"]);
        // The victim's running reserve is not space in hand either: with
        // 12 GiB free and 4 GiB reserved, 8 GiB is under the floor whether
        // or not the lease is cancelled.
        d.work_free_mib = Some(12 * 1024);
        d.disk_reserve_mib = [(Class::Medium, 4 * 1024)].into_iter().collect();
        assert!(pick(&settings(), &[d], &running, &demand).is_empty());
    }

    #[test]
    fn equal_or_higher_priority_leases_are_never_victims() {
        let drones = [sized_for("host-a", Class::Medium, 1)];
        let main = [run("a", "host-a", Class::Medium, Scope::Main, 0)];
        let demand = starving(&[MEDIUM_MAIN], 9000);
        assert!(pick(&settings(), &drones, &main, &demand).is_empty());
        let demand = starving(&[(Class::Medium, Scope::Pr)], 9000);
        assert!(pick(&settings(), &drones, &main, &demand).is_empty());
    }

    #[test]
    fn no_victim_when_freeing_it_would_not_fit_the_class() {
        // The drone fits one heavy lease; a medium Main lease stays beside the
        // light Pr one, so removing the light one cannot make room.
        let drones = [sized_for("host-a", Class::Heavy, 1)];
        let running = [
            run("a", "host-a", Class::Light, Scope::Pr, 0),
            run("b", "host-a", Class::Medium, Scope::Main, 0),
        ];
        let demand = starving(&[(Class::Heavy, Scope::Main)], 9000);
        assert!(pick(&settings(), &drones, &running, &demand).is_empty());
    }

    #[test]
    fn prefers_lowest_priority_scope_then_smallest_class_then_newest() {
        let drones = [sized_for("host-a", Class::Heavy, 4)];
        let demand = starving(&[MEDIUM_MAIN], 9000);
        let running = [
            run("main-light", "host-a", Class::Light, Scope::Main, 900),
            run("old-pr", "host-a", Class::Light, Scope::Pr, 100),
            run("new-pr", "host-a", Class::Light, Scope::Pr, 500),
            run("medium-pr", "host-a", Class::Medium, Scope::Pr, 900),
        ];
        assert_eq!(pick(&settings(), &drones, &running, &demand), ["new-pr"]);
    }

    #[test]
    fn respects_the_minimum_victim_age() {
        let drones = [sized_for("host-a", Class::Medium, 1)];
        let demand = starving(&[MEDIUM_MAIN], 9000);
        let young = [run("a", "host-a", Class::Medium, Scope::Pr, NOW - 59)];
        assert!(pick(&settings(), &drones, &young, &demand).is_empty());
        let old = [run("a", "host-a", Class::Medium, Scope::Pr, NOW - 60)];
        assert_eq!(pick(&settings(), &drones, &old, &demand), ["a"]);
    }

    #[test]
    fn respects_max_per_pass_and_never_reuses_freed_room() {
        let drones = [
            sized_for("host-a", Class::Medium, 1),
            sized_for("host-b", Class::Medium, 1),
        ];
        let running = [
            run("a", "host-a", Class::Medium, Scope::Pr, 0),
            run("b", "host-b", Class::Medium, Scope::Pr, 0),
        ];
        let two = PreemptSettings {
            max_per_pass: 2,
            ..settings()
        };
        // One starving key claims one drone, whatever the cap.
        let one_key = starving(&[MEDIUM_MAIN], 9000);
        assert_eq!(pick(&two, &drones, &running, &one_key), ["a"]);
        let two_keys = starving(&[MEDIUM_MAIN, (Class::Light, Scope::Main)], 9000);
        assert_eq!(pick(&two, &drones, &running, &two_keys), ["a", "b"]);
        assert_eq!(pick(&settings(), &drones, &running, &two_keys), ["a"]);
    }

    #[test]
    fn a_cancellation_under_way_covers_the_demand() {
        let drones = [sized_for("host-a", Class::Medium, 2)];
        let mut stopping = run("a", "host-a", Class::Medium, Scope::Pr, 0);
        stopping.preempted = true;
        let running = [stopping, run("b", "host-a", Class::Medium, Scope::Pr, 0)];
        let demand = starving(&[MEDIUM_MAIN], 9000);
        assert!(pick(&settings(), &drones, &running, &demand).is_empty());
    }

    #[test]
    fn only_listed_scopes_preempt() {
        use crate::classes::Trust;
        let deploy_only = PreemptSettings {
            for_scopes: vec![Scope::Deploy],
            ..settings()
        };
        // Main demand starving against a Pr lease: with every scope listed it
        // preempts; limited to deploy it waits like any other demand.
        let shared = [sized_for("host-a", Class::Medium, 1)];
        let pr = [run("a", "host-a", Class::Medium, Scope::Pr, 0)];
        let main_demand = starving(&[MEDIUM_MAIN], 9000);
        assert_eq!(pick(&settings(), &shared, &pr, &main_demand), ["a"]);
        assert!(pick(&deploy_only, &shared, &pr, &main_demand).is_empty());
        // Deploy demand still reclaims a deploy-trust drone from main CI.
        let deploy = [trusted(sized_for("dep", Class::Heavy, 1), Trust::Deploy)];
        let main = [run("m", "dep", Class::Heavy, Scope::Main, 0)];
        let deploy_demand = starving(&[(Class::Heavy, Scope::Deploy)], 9000);
        assert_eq!(pick(&deploy_only, &deploy, &main, &deploy_demand), ["m"]);
    }

    #[test]
    fn deploy_demand_never_cancels_a_lease_on_a_drone_that_cannot_run_deploy_work() {
        use crate::classes::Trust;
        // A shared drone running a Pr job: freeing it gives deploy nothing.
        let shared = [sized_for("host-a", Class::Heavy, 1)];
        let pr = [run("a", "host-a", Class::Heavy, Scope::Pr, 0)];
        let demand = starving(&[(Class::Heavy, Scope::Deploy)], 9000);
        assert!(pick(&settings(), &shared, &pr, &demand).is_empty());
        // The same lease on a deploy-trust drone is the victim.
        let deploy = [trusted(sized_for("host-a", Class::Heavy, 1), Trust::Deploy)];
        let main = [run("a", "host-a", Class::Heavy, Scope::Main, 0)];
        assert_eq!(pick(&settings(), &deploy, &main, &demand), ["a"]);
        // A cancellation under way on a shared drone does not cover deploy
        // demand either, so the deploy-trust drone's lease is still taken.
        let both = [
            sized_for("shared", Class::Heavy, 1),
            trusted(sized_for("dep", Class::Heavy, 1), Trust::Deploy),
        ];
        let mut stopping = run("s", "shared", Class::Heavy, Scope::Pr, 0);
        stopping.preempted = true;
        let running = [stopping, run("d", "dep", Class::Heavy, Scope::Main, 0)];
        assert_eq!(pick(&settings(), &both, &running, &demand), ["d"]);
    }

    #[test]
    fn a_drone_that_stopped_accepting_is_not_freed() {
        let mut d = sized_for("host-a", Class::Medium, 1);
        d.accepting = false;
        let running = [run("a", "host-a", Class::Medium, Scope::Pr, 0)];
        let demand = starving(&[MEDIUM_MAIN], 9000);
        assert!(pick(&settings(), &[d], &running, &demand).is_empty());
    }

    #[test]
    fn settings_reject_zero_values() {
        assert!(settings().validate().is_ok());
        for bad in [
            PreemptSettings {
                after_secs: 0,
                ..settings()
            },
            PreemptSettings {
                max_per_pass: 0,
                ..settings()
            },
            PreemptSettings {
                min_victim_age_secs: 0,
                ..settings()
            },
            PreemptSettings {
                for_scopes: vec![],
                ..settings()
            },
        ] {
            assert!(bad.validate().is_err());
        }
    }
}
