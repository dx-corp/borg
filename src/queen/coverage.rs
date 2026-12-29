//! Which held leases cover queued demand: undelivered leases a drone's
//! heartbeat withholds, and the standbys to start.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use crate::allocator::{
    ActiveLease, DiskLedger, DroneState, LeaseState, MintMem, Promotion, ServedAge, StandbyStarts,
    Unmet, admissible_slots, max_slots,
};
use crate::classes::{Class, Classes, Scope, disk_labels_mib, mem_labels_mib};
use crate::probe::Capacity;
use crate::store::{LeaseRow, LeaseStatus};

/// A lease row as the allocator sees it; its disk labels set its floor and
/// its job's learned reservation, if it has one, its memory. Once it runs,
/// what its job has written is in the drone's free reading, so only the rest
/// of what was asked for is still its own.
///
/// What was asked for is the running job's own `borg-disk-<N>g`, once the
/// queen has seen that job ([`LeaseRow::job_disk_mib`]), not the runner's.
/// GitHub hands a runner any job whose labels it carries, so a runner minted
/// for a disk-labelled job also takes the unlabelled jobs of its class, and
/// most do while older unlabelled jobs are queued. Such a job holds what it
/// holds on any other runner, the running reserve. On 2026-12-29 the six
/// 48-vCPU cloud drones each refused every class for disk with 100 to 150
/// GiB free and 10 to 30 vCPU idle: their running jobs had asked for no disk
/// and were charged the 48 GiB of the runners that took them.
pub(crate) fn as_active(l: &LeaseRow) -> ActiveLease {
    let minted = disk_labels_mib(&l.labels);
    // Until the job is known the runner's label stands: the larger hold.
    let asked = match (l.state, l.job_disk_mib) {
        (LeaseStatus::Running, Some(job)) => (job > 0).then_some(job),
        _ => minted,
    };
    ActiveLease {
        drone_id: l.drone.clone(),
        class: l.class,
        scope: l.scope,
        state: match l.state {
            LeaseStatus::Running => LeaseState::Running,
            LeaseStatus::Standby => LeaseState::Standby,
            _ => LeaseState::Pending,
        },
        disk_mib: match l.state {
            LeaseStatus::Running => asked
                .zip(l.work_disk_mib)
                .map(|(asked, written)| asked.saturating_sub(written)),
            _ => asked,
        },
        mem_mib: l.reserve_mib,
        mem_floor_mib: mem_labels_mib(&l.labels),
        own_labels: Vec::new(),
    }
}

/// A lease as placement sees it. A pending lease not yet delivered to a
/// drone whose heartbeat withholds it (`withheld`) can take no job until that
/// ends: it keeps its room but covers no queued demand, so a healthy drone
/// gets the job instead.
pub(super) fn as_placed(l: &LeaseRow, withheld: &HashMap<String, Vec<Class>>) -> ActiveLease {
    let mut a = as_active(l);
    if a.state == LeaseState::Pending
        && l.jit_config.is_some()
        && withheld
            .get(&l.drone)
            .is_some_and(|classes| classes.contains(&l.class))
    {
        a.state = LeaseState::Held;
    }
    a
}

/// Every active lease as placement sees it ([`as_placed`]), then the placed
/// `units`. A pending lease not yet delivered is also held, covering no
/// demand, while its drone's disk no longer admits it: the heartbeat asks the
/// same ledger in the same order and keeps it back
/// ([`DiskLedger::for_starts`]), so the job it was minted for goes elsewhere.
/// Units not yet acknowledged are judged first, then leases oldest first,
/// each against what the ones before it took. Last, a pending runner minted
/// for pinned deploy jobs alone is held with the labels it can serve
/// ([`ActiveLease::own_labels`]).
pub(super) fn placed(
    classes: &Classes,
    active: &[LeaseRow],

    withheld: &HashMap<String, Vec<Class>>,
    drones: &[DroneState],
    units: &[ActiveLease],
) -> Vec<ActiveLease> {
    let undelivered = |l: &LeaseRow| l.state == LeaseStatus::Pending && l.jit_config.is_some();
    let mut placed: Vec<ActiveLease> = active.iter().map(|l| as_placed(l, withheld)).collect();
    let started: Vec<ActiveLease> = active
        .iter()
        .filter(|l| !undelivered(l))
        .map(as_active)
        .chain(
            units
                .iter()
                .filter(|u| u.state == LeaseState::Running)
                .cloned(),
        )
        .collect();
    for drone in drones {
        let mut disk = DiskLedger::for_starts(drone, &started);
        for unit in units
            .iter()
            .filter(|u| u.drone_id == drone.id && u.state != LeaseState::Running)
        {
            disk.take(unit.disk_need_on(drone));
        }
        let mut waiting: Vec<usize> = (0..active.len())
            .filter(|&i| active[i].drone == drone.id && undelivered(&active[i]))
            .collect();
        waiting.sort_by_key(|&i| (active[i].created_at, &active[i].id));
        for i in waiting {
            if !disk.take(placed[i].disk_need_on(drone)) && placed[i].state == LeaseState::Pending {
                placed[i].state = LeaseState::Held;
            }
        }
    }
    for (lease, row) in placed.iter_mut().zip(active) {
        let general = classes.job_label(lease.class, Scope::Deploy);
        if lease.state == LeaseState::Pending
            && lease.scope == Scope::Deploy
            && !row.labels.iter().any(|l| l.eq_ignore_ascii_case(&general))
        {
            lease.own_labels = row
                .labels
                .iter()
                .filter(|l| classes.parse_label(l).is_some())
                .cloned()
                .collect();
            if !lease.own_labels.is_empty() {
                lease.state = LeaseState::Held;
            }
        }
    }
    placed.extend(units.iter().cloned());
    placed
}

/// The standby leases to start now: per promoted class, the oldest standby
/// leases on fresh drones that accept work of that class (not one in its
/// host-lost cool-down or below the class's disk floor, which the heartbeat
/// would not hand the start to), and never more on a drone than its class
/// cap has room to start ([`StandbyStarts`]) given everything it holds in
/// `held` (the allocator's leases, units included and this tick's grants)
/// among the accepting `drones`: a cap lowered below the
/// standbys a drone already holds leaves the extra ones unstarted.
///
/// `pinned` promotions come first and start only standbys on their group's
/// drones, whose runners carry the labels the pinned jobs ask for; class
/// `promote` then takes from the standbys left.
pub(super) fn promotions(
    pinned: &[PinnedPromotion],
    promote: &[Promotion],
    active: &[LeaseRow],
    held: &[ActiveLease],
    fresh: &HashMap<String, Capacity>,
    drones: &[DroneState],
) -> BTreeSet<String> {
    let accepting: BTreeMap<&str, &DroneState> = drones
        .iter()
        .filter(|d| d.accepting)
        .map(|d| (d.id.as_str(), d))
        .collect();
    let mut starts = StandbyStarts::new(held);
    let mut out = BTreeSet::new();
    let wanted = pinned
        .iter()
        .map(|p| (p.promote, Some(&p.drones)))
        .chain(promote.iter().map(|p| (*p, None)));
    for (p, on) in wanted {
        let mut standby: Vec<(&LeaseRow, &DroneState)> = active
            .iter()
            .filter(|l| {
                l.state == LeaseStatus::Standby
                    && l.scope == Scope::Deploy
                    && l.class == p.class
                    && fresh.contains_key(&l.drone)
                    && on.is_none_or(|on| on.contains(&l.drone))
                    && !out.contains(&l.id)
            })
            .filter_map(|l| {
                let drone = *accepting.get(l.drone.as_str())?;
                (!drone.blocked_classes.contains(&l.class)).then_some((l, drone))
            })
            .collect();
        standby.sort_by(|(a, _), (b, _)| (a.created_at, &a.id).cmp(&(b.created_at, &b.id)));
        let started: Vec<String> = standby
            .into_iter()
            .filter(|(l, drone)| starts.take(drone, l.class))
            .take(usize::try_from(p.count).unwrap_or(usize::MAX))
            .map(|(l, _)| l.id.clone())
            .collect();
        out.extend(started);
    }
    out
}

/// Standbys to start for pinned deploy demand: only those on `drones`, the
/// group's drones, carry the labels its jobs ask for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PinnedPromotion {
    pub(super) drones: BTreeSet<String>,
    pub(super) promote: Promotion,
}

/// Whether `drone` could run deploy work of a class this pass left unmet: it
/// serves deploy work and the class fits it when empty. Such a drone holds no
/// new standby while that work waits; its room goes to the queued job.
pub(super) fn awaits_deploy(drone: &DroneState, unmet: &[Unmet], classes: &Classes) -> bool {
    drone.trust.serves_deploy()
        && unmet.iter().any(|u| {
            u.scope == Scope::Deploy
                && !drone.blocked_classes.contains(&u.class)
                && max_slots(drone, u.class, classes.spec(u.class)) > 0
        })
}

/// The drones topped up with standbys this pass: those serving deploy work
/// that no unmet deploy work could use ([`awaits_deploy`]).
pub(super) fn standby_hosts(
    serves_deploy: &BTreeSet<String>,
    drones: &[DroneState],
    unmet: &[Unmet],
    classes: &Classes,
) -> BTreeSet<String> {
    serves_deploy
        .iter()
        .filter(|id| {
            drones
                .iter()
                .find(|d| &d.id == *id)
                .is_none_or(|d| !awaits_deploy(d, unmet, classes))
        })
        .cloned()
        .collect()
}

/// How long ago borg last served each key, from `last` (updated in place). A
/// lease still pending or running counts as served at its creation, so the
/// first pass after a queen restart already knows what the fleet runs.
pub(super) fn served_ages(
    last: &mut BTreeMap<(Class, Scope), i64>,
    now: i64,
    active: &[LeaseRow],
) -> Vec<ServedAge> {
    for l in active
        .iter()
        .filter(|l| matches!(l.state, LeaseStatus::Pending | LeaseStatus::Running))
    {
        let at = last.entry((l.class, l.scope)).or_insert(l.created_at);
        *at = (*at).max(l.created_at);
    }
    last.iter()
        .map(|(&(class, scope), &at)| ServedAge {
            class,
            scope,
            since_granted_secs: u64::try_from(now.saturating_sub(at)).unwrap_or(0),
        })
        .collect()
}

/// Standby leases to end so deploy work of another class gets their room.
///
/// A standby is a warm deploy runner for a class with nothing queued: it runs
/// nothing but holds its class's room. On 2026-11-22 borg-deploy-1 (30 GiB)
/// ran one heavy publish (20 GiB) and held a medium standby (8 GiB), so the
/// light-deploy IaC apply (2 GiB) did not fit and waited behind heavy builds
/// for hours. When deploy work of class `k` is unmet after a pass, a deploy
/// drone with no room for `k` that would have room once its idle standbys of
/// other classes are gone ends just enough of them, largest first; the next
/// pass places `k` there. Kept: standbys of a class with queued deploy work
/// (`queued`, they are being promoted) and any whose runner `idle` says has
/// come online or taken a job. Nothing is ended where it would not make room.
/// Room is counted at the size a deploy runner of `k` is minted at (`mint`),
/// as the allocator places it, on a drone whose budget fits the whole class.
/// `held` is every lease after this pass's grants; it is updated in place.
pub(super) fn standbys_to_yield(
    unmet: &[Unmet],
    queued: &BTreeSet<Class>,
    active: &[LeaseRow],
    drones: &[DroneState],
    held: &mut Vec<ActiveLease>,
    (classes, mint): (&Classes, &MintMem),
    idle: impl Fn(&LeaseRow) -> bool,
) -> Vec<(String, Class)> {
    // The waiting job is a deploy runner's: sized as the allocator mints one.
    let mint: MintMem = mint
        .iter()
        .filter(|((_, scope), _)| *scope == Scope::Deploy)
        .map(|(&key, &mib)| (key, mib))
        .collect();
    // Jobs per class still to make room for: one release covers the slots
    // it opens, so one waiting job never empties several drones.
    let mut left: BTreeMap<Class, u32> = BTreeMap::new();
    for u in unmet.iter().filter(|u| u.scope == Scope::Deploy) {
        *left.entry(u.class).or_default() += u.count;
    }
    let slots = |drone: &DroneState, held: &[ActiveLease], k: Class| {
        admissible_slots(drone, held, k, (classes, &mint))
    };
    let mut ended: Vec<(String, Class)> = Vec::new();
    for drone in drones.iter().filter(|d| d.trust.serves_deploy()) {
        for (&k, want) in &mut left {
            if *want == 0
                || drone.blocked_classes.contains(&k)
                || max_slots(drone, k, classes.spec(k)) == 0
                || slots(drone, held, k) > 0
            {
                continue;
            }
            let mut spare: Vec<&LeaseRow> = active
                .iter()
                .filter(|l| {
                    l.state == LeaseStatus::Standby
                        && l.scope == Scope::Deploy
                        && l.drone == drone.id
                        && l.class != k
                        && !queued.contains(&l.class)
                        && !ended.iter().any(|(id, _)| id == &l.id)
                        && idle(l)
                })
                .collect();
            spare.sort_by(|a, b| (b.class, &a.id).cmp(&(a.class, &b.id)));
            let mut trial = held.clone();
            let mut take = Vec::new();
            for l in spare {
                let Some(i) = trial.iter().position(|h| {
                    h.drone_id == l.drone
                        && h.class == l.class
                        && h.scope == Scope::Deploy
                        && h.state == LeaseState::Standby
                }) else {
                    continue;
                };
                trial.remove(i);
                take.push((l.id.clone(), k));
                let opened = slots(drone, &trial, k);
                if opened > 0 {
                    *held = trial;
                    ended.append(&mut take);
                    *want = want.saturating_sub(opened);
                    break;
                }
            }
        }
    }
    ended
}

/// `unmet` less one deploy job per standby released for its class (`freed`).
pub(super) fn less_freed(unmet: &[Unmet], freed: &[Class]) -> Vec<Unmet> {
    unmet
        .iter()
        .filter_map(|u| {
            let n = freed
                .iter()
                .filter(|&&c| u.scope == Scope::Deploy && c == u.class)
                .count();
            let count = u.count.saturating_sub(u32::try_from(n).unwrap_or(u32::MAX));
            (count > 0).then_some(Unmet { count, ..*u })
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::{LiveFacts, OWNED_COST_PERMILLE};
    use crate::allocator::{free_room, free_slots};
    use crate::classes::{ClassSpec, Trust};

    fn classes() -> Classes {
        let spec = |mem_mib, vcpu, docker| ClassSpec {
            mem_mib,
            vcpu,
            docker,
        };
        Classes {
            light: spec(2048, 1, false),
            medium: spec(8192, 2, true),
            heavy: spec(20480, 4, true),
            ..Classes::default()
        }
    }

    /// borg-deploy-1 on 2026-11-22.
    fn deploy_1() -> DroneState {
        DroneState {
            id: "borg-deploy-1".into(),
            vcpu: 8,
            mem_mib: 30_045,
            docker: true,
            accepting: true,
            max_leases: None,
            class_caps: BTreeMap::new(),
            profiles: vec![],
            blocked_classes: vec![],
            trust: Trust::DeployOnly,
            cpu_psi_pm: None,
            cpu_load_pm: None,
            cost_permille: OWNED_COST_PERMILLE,
            live: LiveFacts::default(),
            work_free_mib: None,
            disk_floor_mib: BTreeMap::new(),
            disk_reserve_mib: BTreeMap::new(),
        }
    }

    fn row(id: &str, class: Class, state: LeaseStatus) -> LeaseRow {
        LeaseRow {
            id: id.into(),
            drone: "borg-deploy-1".into(),
            class,
            scope: Scope::Deploy,
            labels: vec![],
            runner_name: format!("borg-borg-deploy-1-{id}"),
            runner_id: 1,
            jit_config: None,
            state,
            created_at: 0,
            expires_at: i64::MAX,
            reserve_mib: None,
            work_disk_mib: None,
            job_disk_mib: None,
        }
    }

    #[test]
    fn a_running_lease_holds_only_the_disk_its_job_has_not_written() {
        let hold = |state, work_disk_mib| {
            as_active(&LeaseRow {
                labels: vec!["borg-disk-72g".into()],
                work_disk_mib,
                ..row("rust", Class::Heavy, state)
            })
            .disk_mib
        };
        let gib = |n: u64| Some(n * 1024);
        assert_eq!(hold(LeaseStatus::Pending, None), gib(72));
        assert_eq!(hold(LeaseStatus::Running, gib(0)), gib(72));
        assert_eq!(hold(LeaseStatus::Running, gib(50)), gib(22));
        assert_eq!(hold(LeaseStatus::Running, gib(80)), gib(0));
        assert_eq!(hold(LeaseStatus::Running, None), None);
    }

    #[test]
    fn a_running_lease_holds_what_its_job_asked_for_not_what_its_runner_was_minted_with() {
        // A runner minted for a `borg-disk-48g` job. GitHub hands it any
        // heavy job, and the drone has seen 2 GiB written under the lease.
        let hold = |state, job_disk_mib| {
            as_active(&LeaseRow {
                labels: vec!["borg-disk-48g".into()],
                work_disk_mib: Some(2 * 1024),
                job_disk_mib,
                ..row("rust", Class::Heavy, state)
            })
            .disk_mib
        };
        let gib = |n: u64| Some(n * 1024);
        // The queen has not seen its job yet: the runner's label stands.
        assert_eq!(hold(LeaseStatus::Running, None), gib(46));
        // The job asked for the same 48 GiB: what it has not written.
        assert_eq!(hold(LeaseStatus::Running, gib(48)), gib(46));
        // A smaller ask of its own is what the job keeps.
        assert_eq!(hold(LeaseStatus::Running, gib(32)), gib(30));
        // The job asked for no disk: it keeps its class's running reserve
        // alone, like the same job on a runner without the label.
        assert_eq!(hold(LeaseStatus::Running, Some(0)), None);
        // Not started, the runner can still take the job it was minted for.
        assert_eq!(hold(LeaseStatus::Pending, Some(0)), gib(48));
        assert_eq!(hold(LeaseStatus::Standby, None), gib(48));
    }

    fn unmet(class: Class) -> Unmet {
        Unmet {
            class,
            scope: Scope::Deploy,
            count: 1,
        }
    }

    /// A heavy cap lowered to the one heavy lease already running: the heavy
    /// standby minted before that is not started. With room under the cap,
    /// the oldest standbys are, up to the room.
    #[test]
    fn promotions_never_start_a_standby_past_its_drones_class_cap() {
        let capacity = Capacity {
            hostname: "h".into(),
            os: "linux".into(),
            arch: "x86_64".into(),
            kind: crate::probe::HostKind::Wsl,
            vcpu: 8,
            mem_mib: 30_045,
            free_disk_mib: None,
            docker_usable: true,
            mise_version: None,
            git_version: None,
        };
        let fresh = HashMap::from([("borg-deploy-1".to_owned(), capacity)]);
        let active = vec![
            row("heavy", Class::Heavy, LeaseStatus::Running),
            row("s1", Class::Heavy, LeaseStatus::Standby),
            row("s2", Class::Heavy, LeaseStatus::Standby),
        ];
        let promote = [Promotion {
            class: Class::Heavy,
            count: 2,
        }];
        let started = |cap: Option<u32>| {
            let mut drone = deploy_1();
            drone.class_caps = cap.map(|n| (Class::Heavy, n)).into_iter().collect();
            let held: Vec<ActiveLease> = active.iter().map(as_active).collect();
            promotions(&[], &promote, &active, &held, &fresh, &[drone])
        };
        assert_eq!(started(Some(1)), BTreeSet::new());
        assert_eq!(started(Some(0)), BTreeSet::new());
        assert_eq!(started(Some(2)), BTreeSet::from(["s1".to_owned()]));
        assert_eq!(
            started(None),
            BTreeSet::from(["s1".to_owned(), "s2".to_owned()])
        );
    }

    /// A work unit fills host A's medium cap; A holds the older standby and
    /// host B a newer one with room. The one start goes to B: the units the
    /// allocator counted are counted here too.
    #[test]
    fn promotions_count_work_units_against_the_class_cap() {
        let capacity = || Capacity {
            hostname: "h".into(),
            os: "linux".into(),
            arch: "x86_64".into(),
            kind: crate::probe::HostKind::Wsl,
            vcpu: 8,
            mem_mib: 30_045,
            free_disk_mib: None,
            docker_usable: true,
            mise_version: None,
            git_version: None,
        };
        let on = |drone: &str, id: &str, created_at: i64| LeaseRow {
            drone: drone.into(),
            created_at,
            ..row(id, Class::Medium, LeaseStatus::Standby)
        };
        let active = vec![on("a", "older", 1), on("b", "newer", 2)];
        let fresh = HashMap::from([("a".to_owned(), capacity()), ("b".to_owned(), capacity())]);
        let drone = |id: &str| {
            let mut d = deploy_1();
            d.id = id.into();
            d.class_caps = [(Class::Medium, 1)].into();
            d
        };
        let drones = [drone("a"), drone("b")];
        let mut held: Vec<ActiveLease> = active.iter().map(as_active).collect();
        held.push(ActiveLease {
            drone_id: "a".into(),
            class: Class::Medium,
            scope: Scope::Deploy,
            state: LeaseState::Held,
            disk_mib: None,
            mem_mib: None,
            mem_floor_mib: None,
            own_labels: Vec::new(),
        });
        let promote = [Promotion {
            class: Class::Medium,
            count: 1,
        }];
        assert_eq!(
            promotions(&[], &promote, &active, &held, &fresh, &drones),
            BTreeSet::from(["newer".to_owned()])
        );
    }

    /// A pinned job's standby is started on a drone carrying its labels, the
    /// older standby elsewhere goes to class demand, and none starts twice.
    #[test]
    fn pinned_promotions_start_standbys_only_on_their_groups_drones() {
        let capacity = || Capacity {
            hostname: "h".into(),
            os: "linux".into(),
            arch: "x86_64".into(),
            kind: crate::probe::HostKind::Wsl,
            vcpu: 8,
            mem_mib: 30_045,
            free_disk_mib: None,
            docker_usable: true,
            mise_version: None,
            git_version: None,
        };
        let on = |drone: &str, id: &str, created_at: i64| LeaseRow {
            drone: drone.into(),
            created_at,
            ..row(id, Class::Medium, LeaseStatus::Standby)
        };
        let active = vec![on("plain", "older", 1), on("gcp", "pinned", 2)];
        let fresh = HashMap::from([
            ("plain".to_owned(), capacity()),
            ("gcp".to_owned(), capacity()),
        ]);
        let drone = |id: &str| {
            let mut d = deploy_1();
            d.id = id.into();
            d
        };
        let drones = [drone("plain"), drone("gcp")];
        let held: Vec<ActiveLease> = active.iter().map(as_active).collect();
        let medium = Promotion {
            class: Class::Medium,
            count: 1,
        };
        let pinned = [PinnedPromotion {
            drones: BTreeSet::from(["gcp".to_owned()]),
            promote: medium,
        }];
        assert_eq!(
            promotions(&pinned, &[], &active, &held, &fresh, &drones),
            BTreeSet::from(["pinned".to_owned()])
        );
        assert_eq!(
            promotions(&pinned, &[medium], &active, &held, &fresh, &drones),
            BTreeSet::from(["older".to_owned(), "pinned".to_owned()])
        );
    }

    /// A heavy publish known to need 24 GiB and a light standby leave 3.4
    /// GiB. Ending the standby leaves 5.4 GiB: no medium slot at its class
    /// size (8 GiB), but room for the medium deploy runner the allocator
    /// mints at 4 GiB for the queued job.
    #[test]
    fn an_idle_standby_yields_room_that_fits_the_waiting_job_at_its_mint_size() {
        let active = vec![
            LeaseRow {
                reserve_mib: Some(24 * 1024),
                ..row("heavy", Class::Heavy, LeaseStatus::Running)
            },
            row("standby", Class::Light, LeaseStatus::Standby),
        ];
        let drones = [deploy_1()];
        let yielded = |mint: &MintMem| {
            let mut held: Vec<ActiveLease> = active.iter().map(as_active).collect();
            standbys_to_yield(
                &[unmet(Class::Medium)],
                &BTreeSet::from([Class::Medium]),
                &active,
                &drones,
                &mut held,
                (&classes(), mint),
                |_| true,
            )
        };
        assert!(yielded(&MintMem::new()).is_empty());
        // A main runner's mint size says nothing about a deploy runner's.
        let main = MintMem::from([((Class::Medium, Scope::Main), 4096)]);
        assert!(yielded(&main).is_empty());
        let deploy = MintMem::from([((Class::Medium, Scope::Deploy), 4096)]);
        assert_eq!(yielded(&deploy), [("standby".to_owned(), Class::Medium)]);
    }

    /// The live shape: one heavy publish running and a medium standby leave
    /// 1373 MiB, short of a light lease. The standby is ended, which makes
    /// room for the light-deploy job; the running build is never touched.
    #[test]
    fn an_idle_standby_yields_its_room_to_unmet_light_deploy_work() {
        let active = vec![
            row("heavy", Class::Heavy, LeaseStatus::Running),
            row("standby", Class::Medium, LeaseStatus::Standby),
        ];
        let mut held: Vec<ActiveLease> = active.iter().map(as_active).collect();
        let drones = [deploy_1()];
        let ended = standbys_to_yield(
            &[unmet(Class::Light)],
            &BTreeSet::from([Class::Heavy, Class::Light]),
            &active,
            &drones,
            &mut held,
            (&classes(), &MintMem::new()),
            |_| true,
        );
        assert_eq!(ended, [("standby".to_owned(), Class::Light)]);
        assert_eq!(held.len(), 1);
        let room = free_room(&drones[0], &held, &classes());
        assert!(
            free_slots(
                &drones[0],
                &room,
                Class::Light,
                classes().spec(Class::Light)
            ) > 0
        );
        // With the standby gone the drone no longer holds one for medium
        // while light deploy work is unmet.
        assert!(awaits_deploy(
            &drones[0],
            &[unmet(Class::Light)],
            &classes()
        ));
    }

    #[test]
    fn standbys_are_kept_when_they_cover_queued_work_or_would_not_make_room() {
        let drones = [deploy_1()];
        let standby = || {
            vec![
                row("heavy", Class::Heavy, LeaseStatus::Running),
                row("standby", Class::Medium, LeaseStatus::Standby),
            ]
        };
        let run = |active: &[LeaseRow], unmet: &[Unmet], queued: &[Class], idle: bool| {
            let mut held: Vec<ActiveLease> = active.iter().map(as_active).collect();
            standbys_to_yield(
                unmet,
                &queued.iter().copied().collect(),
                active,
                &drones,
                &mut held,
                (&classes(), &MintMem::new()),
                |_| idle,
            )
        };
        // Medium deploy work is queued: its standby is being promoted.
        assert!(run(&standby(), &[unmet(Class::Light)], &[Class::Medium], true).is_empty());
        // The standby's runner came online: the drone may have started it.
        assert!(run(&standby(), &[unmet(Class::Light)], &[], false).is_empty());
        // Nothing deploy is unmet.
        assert!(run(&standby(), &[], &[], true).is_empty());
        // Heavy is unmet, but even without the standby a second heavy does not
        // fit beside the running one: ending it would only cost a re-mint.
        assert!(run(&standby(), &[unmet(Class::Heavy)], &[], true).is_empty());
        // Light already fits: nothing to end.
        let roomy = vec![row("standby", Class::Medium, LeaseStatus::Standby)];
        assert!(run(&roomy, &[unmet(Class::Light)], &[], true).is_empty());
        // A standby of the unmet class itself is not ended for it.
        let own = vec![
            row("heavy", Class::Heavy, LeaseStatus::Running),
            row("standby", Class::Light, LeaseStatus::Standby),
            row("medium", Class::Medium, LeaseStatus::Running),
        ];
        assert!(run(&own, &[unmet(Class::Light)], &[], true).is_empty());
    }

    #[test]
    fn a_drone_that_cannot_run_the_unmet_class_holds_its_standbys() {
        let mut shared = deploy_1();
        shared.trust = Trust::Shared;
        assert!(!awaits_deploy(&shared, &[unmet(Class::Light)], &classes()));
        let mut no_docker = deploy_1();
        no_docker.docker = false;
        assert!(!awaits_deploy(
            &no_docker,
            &[unmet(Class::Heavy)],
            &classes()
        ));
        assert!(awaits_deploy(
            &no_docker,
            &[unmet(Class::Light)],
            &classes()
        ));
    }

    /// borg-deploy-1 with `free_gib` free, the live floors and a 4 GiB
    /// running reserve.
    fn deploy_1_with_disk(free_gib: u64) -> DroneState {
        let mut drone = deploy_1();
        drone.work_free_mib = Some(free_gib * 1024);
        drone.disk_floor_mib = [
            (Class::Light, 10 * 1024),
            (Class::Medium, 10 * 1024),
            (Class::Heavy, 32 * 1024),
        ]
        .into();
        drone.disk_reserve_mib = Class::ALL.into_iter().map(|c| (c, 4 * 1024)).collect();
        drone
    }

    #[test]
    fn a_standby_is_promoted_only_while_the_disk_admits_it_beside_running_work() {
        // The running medium job keeps 4 GiB: at 35 GiB free the heavy
        // standby has 31, under its 32 GiB floor; at 36 it starts.
        let capacity = Capacity {
            hostname: "h".into(),
            os: "linux".into(),
            arch: "x86_64".into(),
            kind: crate::probe::HostKind::Wsl,
            vcpu: 8,
            mem_mib: 30_045,
            free_disk_mib: None,
            docker_usable: true,
            mise_version: None,
            git_version: None,
        };
        let fresh = HashMap::from([("borg-deploy-1".to_owned(), capacity)]);
        let active = vec![
            row("m", Class::Medium, LeaseStatus::Running),
            row("s", Class::Heavy, LeaseStatus::Standby),
        ];
        let held: Vec<ActiveLease> = active.iter().map(as_active).collect();
        let promote = [Promotion {
            class: Class::Heavy,
            count: 1,
        }];
        let started = |free| {
            promotions(
                &[],
                &promote,
                &active,
                &held,
                &fresh,
                &[deploy_1_with_disk(free)],
            )
        };
        assert_eq!(started(35), BTreeSet::new());
        assert_eq!(started(36), BTreeSet::from(["s".to_owned()]));
    }

    #[test]
    fn an_undelivered_lease_the_disk_no_longer_admits_covers_no_demand() {
        // Two light jobs run (8 GiB kept), one delivered light runner holds
        // its 10 GiB, and two more wait for the heartbeat to hand them over.
        // 40 GiB leaves 22 for both; 35 leaves 17, the older one only; 25
        // leaves 7, neither. A lease already delivered is never held back.
        let waiting = |id: &str, at: i64| LeaseRow {
            jit_config: Some(crate::secret::Secret::new("jit")),
            created_at: at,
            ..row(id, Class::Light, LeaseStatus::Pending)
        };
        let active = vec![
            row("r1", Class::Light, LeaseStatus::Running),
            row("r2", Class::Light, LeaseStatus::Running),
            waiting("newer", 2),
            waiting("older", 1),
            row("delivered", Class::Light, LeaseStatus::Pending),
        ];
        let states = |free| {
            placed(
                &Classes::default(),
                &active,
                &HashMap::new(),
                &[deploy_1_with_disk(free)],
                &[],
            )
            .into_iter()
            .map(|l| l.state)
            .collect::<Vec<_>>()
        };
        use LeaseState::{Held, Pending, Running};
        assert_eq!(states(40), [Running, Running, Pending, Pending, Pending]);
        assert_eq!(states(35), [Running, Running, Held, Pending, Pending]);
        assert_eq!(states(25), [Running, Running, Held, Held, Pending]);
        // A unit placed and not yet acknowledged is handed over first.
        let unit = ActiveLease {
            state: Held,
            ..ActiveLease::running("borg-deploy-1".into(), Class::Light, Scope::Pr)
        };
        let with_unit = placed(
            &Classes::default(),
            &active,
            &HashMap::new(),
            &[deploy_1_with_disk(35)],
            &[unit],
        );
        assert_eq!(with_unit.len(), 6);
        assert!(with_unit[2..4].iter().all(|l| l.state == Held));
    }

    #[test]
    fn one_waiting_job_empties_one_standby_not_every_drone() {
        let mut d2 = deploy_1();
        d2.id = "borg-deploy-2".into();
        let drones = [deploy_1(), d2];
        let on = |drone: &str, id: &str, class, state| LeaseRow {
            drone: drone.into(),
            ..row(id, class, state)
        };
        let active = vec![
            on("borg-deploy-1", "h1", Class::Heavy, LeaseStatus::Running),
            on("borg-deploy-1", "s1", Class::Medium, LeaseStatus::Standby),
            on("borg-deploy-2", "h2", Class::Heavy, LeaseStatus::Running),
            on("borg-deploy-2", "s2", Class::Medium, LeaseStatus::Standby),
        ];
        let mut held: Vec<ActiveLease> = active.iter().map(as_active).collect();
        let ended = standbys_to_yield(
            &[unmet(Class::Light)],
            &BTreeSet::new(),
            &active,
            &drones,
            &mut held,
            (&classes(), &MintMem::new()),
            |_| true,
        );
        assert_eq!(ended.len(), 1, "{ended:?}");
        assert_eq!(held.len(), 3);
        // Preemption no longer counts the job the release made room for.
        let freed: Vec<Class> = ended.iter().map(|(_, c)| *c).collect();
        assert!(less_freed(&[unmet(Class::Light)], &freed).is_empty());
    }

    #[test]
    fn a_standby_holding_the_disk_floor_yields_it() {
        let mut drone = deploy_1();
        drone.work_free_mib = Some(15 * 1024);
        drone.disk_floor_mib = [(Class::Light, 10 * 1024), (Class::Medium, 10 * 1024)].into();
        let drones = [drone];
        let active = vec![row("standby", Class::Medium, LeaseStatus::Standby)];
        let run = |drones: &[DroneState]| {
            let mut held: Vec<ActiveLease> = active.iter().map(as_active).collect();
            standbys_to_yield(
                &[unmet(Class::Light)],
                &BTreeSet::new(),
                &active,
                drones,
                &mut held,
                (&classes(), &MintMem::new()),
                |_| true,
            )
        };
        // Memory and CPU fit light beside the standby; its disk floor does not.
        assert_eq!(run(&drones).len(), 1);
        // Too little disk even without the standby: it is kept.
        let mut tight = drones[0].clone();
        tight.work_free_mib = Some(8 * 1024);
        assert!(run(&[tight]).is_empty());
    }
}
