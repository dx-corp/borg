//! Queued jobs that ask for a label only some drones add to their runners
//! (`extra_labels` in the drone config, for example a high-memory host's
//! `highmem`).
//!
//! GitHub hands a runner a job only when the runner carries every label the
//! job asks for. The allocator places demand by class alone, so a pinned job
//! counted as ordinary class demand gets its runner minted on whichever drone
//! scores best, which then cannot take it: the job waits until a lease happens
//! to land on a drone with the label, and every runner minted for it elsewhere
//! idles or takes some other job. Pinned demand is therefore split out of the
//! class demand and placed on the drones whose labels cover it.

use std::collections::{BTreeMap, BTreeSet, HashMap};

use time::OffsetDateTime;

use crate::allocator::{
    ActiveLease, AllocatorInput, Demand, Grant, LeaseState, PlacementDecision, QueueAge,
    Reservation, allocate_pinned,
};
use crate::burst::PinnedUnmet;
use crate::classes::{Class, Classes, Scope, is_resource_label, parse_disk_label, parse_mem_label};
use crate::github::QueuedJob;

use super::coverage::PinnedPromotion;

/// `Queen::summarize` of some jobs: its queue, demand, ages and families.
type Summary<Q, F> = (Q, Vec<Demand>, Vec<QueueAge>, F);

/// The full label set a JIT runner is registered with: the labels GitHub
/// assigns to every self-hosted runner, then the grant's class labels. They
/// are sent explicitly because the API documents only "custom" labels.
pub fn jit_labels(os: &str, arch: &str, extra: &[String], class_labels: &[String]) -> Vec<String> {
    let mut labels = vec!["self-hosted".to_owned()];
    match os {
        "linux" => labels.push("Linux".to_owned()),
        "macos" => labels.push("macOS".to_owned()),
        "windows" => labels.push("Windows".to_owned()),
        _ => {}
    }
    match arch {
        "x86_64" | "x86" => labels.push("X64".to_owned()),
        "aarch64" | "arm64" => labels.push("ARM64".to_owned()),
        "arm" => labels.push("ARM".to_owned()),
        _ => {}
    }
    labels.extend(extra.iter().cloned());
    labels.extend(class_labels.iter().cloned());
    labels
}

/// Split pinned jobs out of the class `demand` and `ages` summarized from
/// every job: the class demand and ages of the rest, and the pinned groups.
pub(super) fn split_demand<Q, F>(
    jobs: &[QueuedJob],
    classes: &Classes,
    extra_labels: &HashMap<String, Vec<String>>,
    pool_labels: &[String],
    (demand, ages): (Vec<Demand>, Vec<QueueAge>),
    now: OffsetDateTime,
    summarize: impl Fn(&[QueuedJob]) -> Summary<Q, F>,
) -> (Vec<Demand>, Vec<QueueAge>, BTreeMap<PinKey, PinnedGroup>) {
    let (unpinned, groups) = split(jobs, classes, extra_labels, pool_labels);
    if groups.is_empty() {
        return (demand, ages, groups);
    }
    tracing::info!("pinned demand: {}", describe(&groups, now));
    let (_, demand, ages, _) = summarize(&unpinned);
    (demand, ages, groups)
}

/// Place each pinned group with the allocator over the drones that carry its
/// labels. Runs after deploy and unit claims and before class demand: the
/// grants are added to `input` as running leases, which hold room in the class
/// pass but never count as cover for class demand. Pinned demand left unmet is
/// not wake demand, and is burst demand only for a burst pool whose drones
/// enroll with every label the group asks for (returned as `PinnedUnmet`):
/// no other new drone would carry them.
pub(super) struct JobFitSeed {
    pub(super) input: AllocatorInput,
    pub(super) reservations: Vec<Reservation>,
    /// Only these drones may be fit candidates; all others remain for shared memory accounting.
    pub(super) candidate_drone_ids: BTreeSet<String>,
    pub(super) turn: crate::allocator::JobFitTurn,
}

#[cfg(test)]
pub(super) fn place<Q, F>(
    groups: &BTreeMap<PinKey, PinnedGroup>,
    input: &mut AllocatorInput,
    reserved: &[Reservation],
    summarize: impl Fn(&[QueuedJob]) -> Summary<Q, F>,
) -> Placed {
    place_with_fit_seed(groups, input, reserved, None, summarize).0
}

pub(super) fn place_with_fit_seed<Q, F>(
    groups: &BTreeMap<PinKey, PinnedGroup>,
    input: &mut AllocatorInput,
    reserved: &[Reservation],
    fit_job: Option<&crate::allocator::JobFitRequest>,
    summarize: impl Fn(&[QueuedJob]) -> Summary<Q, F>,
) -> (Placed, Option<JobFitSeed>) {
    let mut grants = Vec::new();
    let mut decisions = Vec::new();
    let mut unmet = Vec::new();
    let mut promote = Vec::new();
    let mut fit_seed = None;
    let mut pending = BTreeSet::new();
    for group in groups.values() {
        let (_, demand, ages, _) = summarize(&group.jobs);
        let mut sub = input.clone();
        sub.drones.retain(|d| group.drones.contains(&d.id));
        if let Some(sizes) = &group.sizes {
            sub.mint_mem_mib.clone_from(&sizes.mint);
            sub.mint_fit.clone_from(&sizes.fit);
        }
        let disk_need = group.disk_gib.map(|gib| gib << 10);
        let mem_need = group.mem_gib.map(|gib| gib << 10);
        // A waiting deploy runner covers these jobs only when GitHub could
        // hand it no other work: see `PinnedGroup::asks`.
        if !group.wants.is_empty() {
            for l in &mut sub.leases {
                if l.scope != Scope::Deploy {
                    continue;
                }
                if l.own_labels.iter().any(|own| group.asks(own)) {
                    l.state = LeaseState::Pending;
                } else if l.state == LeaseState::Pending
                    && !group.asks(&input.classes.job_label(l.class, Scope::Deploy))
                {
                    l.state = LeaseState::Held;
                }
            }
        }
        // Only an idle runner minted for this disk and memory floor carries
        // the labels these jobs ask for. Any other pending runner, and every
        // deploy standby, cannot take them: it holds its room and disk
        // without covering them, so they get a runner of their own.
        if disk_need.is_some() || mem_need.is_some() {
            for l in &mut sub.leases {
                if matches!(l.state, LeaseState::Pending | LeaseState::Standby)
                    && ((disk_need.is_some() && l.disk_mib != disk_need)
                        || (mem_need.is_some() && l.mem_floor_mib != mem_need))
                {
                    l.state = LeaseState::Held;
                }
            }
        }
        // A memory label is the least a grant for these jobs reserves,
        // whatever the queen learned they use: every grant of the group is
        // sized at least that, so the allocator places it only on a drone
        // with that much room.
        if let Some(need) = mem_need {
            // A grant is never sized over its drone's whole budget
            // (`DroneState::sized`), so a drone whose budget is under the
            // floor could only take it short: it is no candidate. Nor is one
            // whose cgroups leave less than the floor: a slice the drone
            // shares with other work fills without the queen's leases, and
            // the job's own memory probe measures the slice.
            sub.drones.retain(|d| {
                d.mem_mib >= need && d.live.mem_headroom_mib.is_none_or(|room| room >= need)
            });
            raise_mint_floor(&mut sub, need);
        }
        // A disk label raises every class's floor on these drones for this
        // group; the allocator charges it per grant.
        if let Some(need) = disk_need {
            for d in &mut sub.drones {
                for class in Class::ALL {
                    let floor = d.disk_floor_mib.entry(class).or_default();
                    *floor = (*floor).max(need);
                }
            }
        }
        sub.demand = demand;
        sub.queue_ages = ages;
        sub.warm_floors = Vec::new();
        let (mut placed, credited) = allocate_pinned(&sub, reserved);
        // Groups see the same pending runners as before. An earlier broad
        // group must not take a narrower group's only carrier. Collect the
        // union of their matches, without assigning jobs between groups.
        pending.extend(credited);
        if fit_seed.is_none()
            && let Some(request) = fit_job.filter(|request| {
                group.jobs.iter().any(|job| {
                    job.repo == request.repo
                        && job.run_id == request.run_id
                        && job.id == request.job_id
                })
            })
        {
            let candidate_drone_ids = sub.drones.iter().map(|drone| drone.id.clone()).collect();
            let mut fit_input = sub.clone();
            fit_input.drones = input.drones.clone();
            for drone in &mut fit_input.drones {
                if let Some(candidate) =
                    sub.drones.iter().find(|candidate| candidate.id == drone.id)
                {
                    *drone = candidate.clone();
                }
            }
            fit_seed = Some(JobFitSeed {
                input: fit_input,
                reservations: reserved.to_vec(),
                candidate_drone_ids,
                turn: crate::allocator::JobFitTurn::before(&placed, request),
            });
        }
        if !group.wants.is_empty() {
            unmet.extend(placed.unmet.iter().map(|u| PinnedUnmet {
                labels: group.wants.clone(),
                unmet: *u,
            }));
        }
        // The runner carries the job's disk labels as the job spells them
        // (GitHub matches labels by name, case-insensitively), so GitHub
        // hands it the job.
        for g in &mut placed.grants {
            g.labels.extend(group.disk_labels.iter().cloned());
            g.labels.extend(group.mem_labels.iter().cloned());
            if g.scope == Scope::Deploy && !group.wants.is_empty() {
                g.labels.retain(|l| group.asks(l));
            }
        }
        let held: Vec<ActiveLease> = placed
            .grants
            .iter()
            // Not started: holds its room and the group's disk floor, in
            // this tick's class pass and, from its labels, after.
            .map(|g| ActiveLease::of_grant(g, LeaseState::Held))
            .collect();
        input.leases.extend(held);
        grants.extend(placed.grants);
        decisions.extend(placed.decisions);
        // Standbys on the group's drones carry its labels and cover its
        // deploy jobs in this pass, so it mints nothing for them: start them,
        // or the jobs wait behind runners that never start.
        promote.extend(placed.promote.into_iter().map(|p| PinnedPromotion {
            drones: group.drones.clone(),
            promote: p,
        }));
    }
    ((grants, decisions, unmet, promote, pending), fit_seed)
}

/// Only for ordinary allocation. Group filtering never changes lease order,
/// and placed() preserves the active prefix across the unit refresh.
pub(super) fn hold_pending(input: &mut AllocatorInput, pending: &BTreeSet<usize>) {
    for &index in pending {
        input.leases[index].state = LeaseState::Held;
    }
}

/// How long a main job pinned to labelled drones may wait before one of
/// those drones is held for it.
pub(super) const HOLD_AFTER_SECS: i64 = 30 * 60;

/// How long a deploy job pinned to labelled drones may wait before one of
/// those drones is held for it. Deploy work keeps first claim and pages at 15
/// minutes queued (`BorgDeployJobQueuedNoRunner`), so its hold comes sooner.
pub(super) const DEPLOY_HOLD_AFTER_SECS: i64 = 5 * 60;

/// Split `groups` by the scope of each job's class label: the groups with
/// only their `scope` jobs, and the groups with the rest. A group left with
/// no job is not returned on that side. Deploy work keeps first claim on the
/// fleet, and that includes a deploy job pinned to a few labelled drones:
/// placed after the scope-wide deploy pass, it found its only carriers
/// already filled with deploy work any other deploy drone could take
/// (2026-12-21: the Dex live gate, pinned by `cgroup-host-ns` to
/// borg-deploy-pve50, queued 15 to 17 minutes at a time while light deploy
/// checks took every slot that freed there and three GCE deploy drones had
/// room).
///
/// A group pinned by the label of a burst pool that runs `scope` work
/// (`pool_labels`) stays whole in the rest: every drone of that pool carries
/// it, so it is not scarce, and the hundreds of publish jobs that ask for one
/// would otherwise all go before the deploy work any deploy drone can take.
// formal: begin borg_pinned_carrier/Carrier.FirstClaim
pub(super) fn split_scope(
    groups: &BTreeMap<PinKey, PinnedGroup>,
    classes: &Classes,
    pool_labels: &[String],
    scope: Scope,
) -> (BTreeMap<PinKey, PinnedGroup>, BTreeMap<PinKey, PinnedGroup>) {
    let mut matching = BTreeMap::new();
    let mut rest = BTreeMap::new();
    for (key, group) in groups {
        if pool_labels
            .iter()
            .any(|l| group.wants.contains(&l.to_ascii_lowercase()))
        {
            rest.insert(key.clone(), group.clone());
            continue;
        }
        let (in_scope, others): (Vec<QueuedJob>, Vec<QueuedJob>) =
            group.jobs.iter().cloned().partition(|j| {
                j.labels
                    .iter()
                    .find_map(|l| classes.parse_label(l))
                    .is_some_and(|(_, s)| s == scope)
            });
        for (side, jobs) in [(&mut matching, in_scope), (&mut rest, others)] {
            if !jobs.is_empty() {
                side.insert(
                    key.clone(),
                    PinnedGroup {
                        jobs,
                        ..group.clone()
                    },
                );
            }
        }
    }
    (matching, rest)
}
// formal: end borg_pinned_carrier/Carrier.FirstClaim

/// Hold a drone for each pinned group whose `scope` job has waited
/// `after_secs` ([`HOLD_AFTER_SECS`] for main, [`DEPLOY_HOLD_AFTER_SECS`] for
/// deploy) with no runner minted for it. Run after
/// [`place_with_fit_seed`] and before class demand: the held drone takes no
/// class this pass (its `blocked_classes` is every class), so its room is not refilled with other
/// work as its leases finish, and the next pinned pass places the job on it
/// once it fits. Without this, the rust Hawk partition (`cgroup-host-ns`,
/// `borg-mem-18g`) queued for over three hours on 2026-12-08 behind smaller
/// leases on its three carriers, and held the main platform-ci run with it.
///
/// The drone held is the largest the group's jobs can run on (by memory
/// budget, then vCPU, then name, so the choice is stable across passes): it
/// frees the room soonest. For a disk label, a drone whose free reading has
/// the room the job needs to start comes first, then one with no reading,
/// then one known to be short: that one stays short when its leases finish,
/// unless reclaim happens to run. A group a
/// pending or held lease already covers, such as one [`place_with_fit_seed`]
/// granted this pass, is not held for; only a runner minted for the group's
/// disk and memory labels covers it. Returns the holds as reservations, for `/status` and unit placement.
pub(super) fn hold(
    groups: &BTreeMap<PinKey, PinnedGroup>,
    input: &mut AllocatorInput,
    now: OffsetDateTime,
    (scope, after_secs): (Scope, i64),
) -> Vec<Reservation> {
    let mut holds: Vec<Reservation> = Vec::new();
    // The largest disk request first: a drone that fits it fits every smaller
    // one, so a smaller one going first could take the only drone it can use.
    let mut largest_disk_first: Vec<&PinnedGroup> = groups.values().collect();
    largest_disk_first.sort_by_key(|group| std::cmp::Reverse(group.disk_gib));
    for group in largest_disk_first {
        let Some(class) = group
            .jobs
            .iter()
            .filter(|j| (now - j.created_at).whole_seconds() >= after_secs)
            .filter_map(|j| j.labels.iter().find_map(|l| input.classes.parse_label(l)))
            .filter(|&(_, s)| s == scope)
            .map(|(class, _)| class)
            .max()
        else {
            continue;
        };
        let disk_need = group.disk_gib.map(|gib| gib << 10);
        let mem_need = group.mem_gib.map(|gib| gib << 10);
        let covered = input.leases.iter().any(|l| {
            group.drones.contains(&l.drone_id)
                && matches!(l.state, LeaseState::Pending | LeaseState::Held)
                && l.scope == scope
                && l.class == class
                && (disk_need.is_none() || l.disk_mib == disk_need)
                && (mem_need.is_none() || l.mem_floor_mib == mem_need)
        });
        if covered {
            continue;
        }
        let spec = input.classes.spec(class);
        // Known to fit, then no reading, then known short. The raw reading:
        // the hold waits for the leases on the drone to finish.
        let disk_rank = |d: &crate::allocator::DroneState| {
            disk_need.map(|need| match d.work_free_mib {
                Some(free) if free >= need.max(d.disk_need(class)) => 2,
                None => 1,
                Some(_) => 0,
            })
        };
        let target = input
            .drones
            .iter()
            .filter(|d| {
                group.drones.contains(&d.id)
                    && d.accepting
                    && d.trust.admits(scope)
                    && !d.blocked_classes.contains(&class)
                    && d.vcpu >= spec.vcpu
                    && d.mem_mib >= mem_need.unwrap_or(spec.mem_mib)
            })
            .max_by(|a, b| {
                (disk_rank(a), a.mem_mib, a.vcpu)
                    .cmp(&(disk_rank(b), b.mem_mib, b.vcpu))
                    .then_with(|| b.id.cmp(&a.id))
            })
            .map(|d| d.id.clone());
        let Some(id) = target else { continue };
        if let Some(d) = input.drones.iter_mut().find(|d| d.id == id) {
            d.blocked_classes = Class::ALL.to_vec();
        }
        tracing::info!(
            "pinned hold: {id} held for {} ({class:?} {}, waited over {after_secs}s)",
            describe_key(&group.wants, &group.mem_labels, &group.disk_labels),
            scope.as_str(),
        );
        holds.push(Reservation {
            drone_id: id,
            class,
            scope,
        });
    }
    holds
}

fn describe_key(
    wants: &BTreeSet<String>,
    mem: &BTreeSet<String>,
    disk: &BTreeSet<String>,
) -> String {
    let all: Vec<&str> = wants
        .iter()
        .chain(mem)
        .chain(disk)
        .map(String::as_str)
        .collect();
    format!("[{}]", all.join(","))
}

/// Grants, decisions, unmet work, promotions and credited pending leases.
pub(super) type Placed = (
    Vec<Grant>,
    Vec<PlacementDecision>,
    Vec<PinnedUnmet>,
    Vec<PinnedPromotion>,
    BTreeSet<usize>,
);

/// The labels a pinned group asks for (lower case, as GitHub compares them).
pub(super) type PinKey = BTreeSet<String>;

/// Split `jobs` into the ones class demand covers and, per label set, the
/// ones pinned to the drones carrying those labels.
///
/// A job is pinned by the labels it asks for that some fresh drone offers in
/// `extra_labels` (already sanitized: never a class label), or that a burst
/// pool's drones enroll with (`pool_labels`), so the job is not counted as
/// class demand that a runner without the label would never take. A label no
/// drone or pool offers pins nothing (`self-hosted`, `Linux`, `X64`, or a static runner's
/// own lane label), so such jobs keep today's class placement. A pinned job
/// whose labels no single drone covers is dropped from demand: no runner
/// borg can mint would be handed it.
// formal: begin pinned_labels/check_pinned.eligible
pub(super) fn split(
    jobs: &[QueuedJob],
    classes: &Classes,
    extra_labels: &HashMap<String, Vec<String>>,
    pool_labels: &[String],
) -> (Vec<QueuedJob>, BTreeMap<PinKey, PinnedGroup>) {
    let carried: BTreeMap<&str, BTreeSet<String>> = extra_labels
        .iter()
        .map(|(drone, labels)| {
            (
                drone.as_str(),
                labels.iter().map(|l| l.to_ascii_lowercase()).collect(),
            )
        })
        .collect();
    let pooled: BTreeSet<String> = classes
        .sanitize_extra_labels(pool_labels)
        .iter()
        .map(|l| l.to_ascii_lowercase())
        .collect();
    let offered: BTreeSet<&String> = carried.values().flatten().chain(&pooled).collect();
    let mut unpinned = Vec::new();
    let mut groups: BTreeMap<PinKey, PinnedGroup> = BTreeMap::new();
    for job in jobs {
        let wants: PinKey = job
            .labels
            .iter()
            .filter(|l| classes.parse_label(l).is_none() && !is_resource_label(l))
            .map(|l| l.to_ascii_lowercase())
            .filter(|l| offered.contains(l))
            .collect();
        // A disk label is never offered: it pins the job to no drone, only
        // to a disk floor (see `place`).
        let disk_labels: BTreeSet<String> = job
            .labels
            .iter()
            .filter(|l| parse_disk_label(l).is_some())
            .map(|l| l.to_ascii_lowercase())
            .collect();
        let disk_gib = disk_labels.iter().filter_map(|l| parse_disk_label(l)).max();
        // A memory label is never offered either: it sets the least the
        // job's runner reserves, wherever it runs.
        let mem_labels: BTreeSet<String> = job
            .labels
            .iter()
            .filter(|l| parse_mem_label(l).is_some())
            .map(|l| l.to_ascii_lowercase())
            .collect();
        let mem_gib = mem_labels.iter().filter_map(|l| parse_mem_label(l)).max();
        if wants.is_empty() && disk_gib.is_none() && mem_gib.is_none() {
            unpinned.push(job.clone());
            continue;
        }
        let mut key = wants.clone();
        key.extend(disk_labels.iter().cloned());
        key.extend(mem_labels.iter().cloned());
        let group = groups.entry(key).or_insert_with(|| PinnedGroup {
            drones: carried
                .iter()
                .filter(|(_, has)| wants.is_subset(has))
                .map(|(drone, _)| (*drone).to_owned())
                .collect(),
            wants: wants.clone(),
            disk_gib,
            disk_labels: disk_labels.clone(),
            mem_gib,
            mem_labels: mem_labels.clone(),
            sizes: None,
            jobs: Vec::new(),
        });
        group.jobs.push(job.clone());
    }
    (unpinned, groups)
}
// formal: end pinned_labels/check_pinned.eligible

/// Jobs pinned to one label set and the drones that can serve them.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(super) struct PinnedGroup {
    /// Fresh drones whose runners carry every label of the group.
    pub(super) drones: BTreeSet<String>,
    /// The offered labels the jobs ask for (lower case), disk labels aside.
    pub(super) wants: BTreeSet<String>,
    /// Free work disk the group's jobs ask for (`borg-disk-<N>g`), GiB: the
    /// largest of their disk labels.
    pub(super) disk_gib: Option<u64>,
    /// The disk labels the group's jobs carry, lower case. Their runners
    /// carry every one, since GitHub requires each label a job names.
    pub(super) disk_labels: BTreeSet<String>,
    /// Memory the group's jobs declare (`borg-mem-<N>g`), GiB: the largest
    /// of their memory labels. Each grant reserves at least this.
    pub(super) mem_gib: Option<u64>,
    /// The memory labels the group's jobs carry, lower case; their runners
    /// carry every one.
    pub(super) mem_labels: BTreeSet<String>,
    /// What the group's runners are sized by when they carry a disk or
    /// memory label ([`size_labelled`]); `None` sizes them as any other.
    sizes: Option<super::job_memory::MintSizes>,
    pub(super) jobs: Vec<QueuedJob>,
}

impl PinnedGroup {
    /// Whether a job of the group asks for `label`. A deploy runner minted for
    /// the group carries only such labels: GitHub hands a runner to any queued
    /// job whose labels it covers, so one that also carried its class's other
    /// labels went to ordinary deploy work (2026-12-27: two of three runners
    /// minted on borg-deploy-pve50 for release smoke tests ran UI checks any
    /// deploy drone could take, and the smoke tests stayed queued).
    // formal: begin borg_pinned_carrier/Carrier.Mint
    fn asks(&self, label: &str) -> bool {
        self.jobs
            .iter()
            .any(|j| j.labels.iter().any(|l| l.eq_ignore_ascii_case(label)))
    }
    // formal: end borg_pinned_carrier/Carrier.Mint
}

/// Size each labelled group by the resource labels its grants carry.
pub(super) fn size_labelled(
    groups: &mut BTreeMap<PinKey, PinnedGroup>,
    mut sizes: impl FnMut(BTreeSet<String>) -> super::job_memory::MintSizes,
) {
    for group in groups.values_mut() {
        if group.disk_gib.is_some() || group.mem_gib.is_some() {
            group.sizes = Some(sizes(&group.disk_labels | &group.mem_labels));
        }
    }
}

/// Size every grant of `input` at least `need_mib`: the mint size of each
/// class and scope, and the least each sized grant may be
/// ([`crate::allocator::MintFit::floor_mib`]).
pub(super) fn raise_mint_floor(input: &mut AllocatorInput, need_mib: u64) {
    for class in Class::ALL {
        let class_mem = input.classes.spec(class).mem_mib;
        for scope in crate::classes::Scope::ALL {
            let mint = input
                .mint_mem_mib
                .entry((class, scope))
                .or_insert(class_mem);
            *mint = (*mint).max(need_mib);
        }
    }
    for fit in input.mint_fit.values_mut() {
        fit.floor_mib = fit.floor_mib.max(need_mib);
    }
}

/// One line per group for the tick log: labels, drones, queued jobs.
pub(super) fn describe(groups: &BTreeMap<PinKey, PinnedGroup>, now: OffsetDateTime) -> String {
    groups
        .iter()
        .map(|(labels, g)| {
            let oldest = g
                .jobs
                .iter()
                .map(|j| (now - j.created_at).whole_seconds().max(0))
                .max()
                .unwrap_or(0);
            format!(
                "[{}] on {{{}}}: {} queued, oldest {oldest}s",
                labels.iter().cloned().collect::<Vec<_>>().join(","),
                g.drones.iter().cloned().collect::<Vec<_>>().join(","),
                g.jobs.len(),
            )
        })
        .collect::<Vec<_>>()
        .join("; ")
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::allocate_reserved;

    fn job(id: u64, labels: &[&str]) -> QueuedJob {
        QueuedJob {
            listed_at: None,
            workflow_id: None,
            id,
            repo: "dx-corp/mono".to_owned(),
            run_id: 0,
            name: format!("job {id}"),
            labels: labels.iter().map(|l| (*l).to_owned()).collect(),
            created_at: OffsetDateTime::UNIX_EPOCH,
        }
    }

    fn fleet() -> HashMap<String, Vec<String>> {
        HashMap::from([
            ("heavy-1".to_owned(), vec!["highmem".to_owned()]),
            ("vm-1".to_owned(), vec!["on-prem".to_owned()]),
            (
                "vm-2".to_owned(),
                vec!["on-prem".to_owned(), "highmem".to_owned()],
            ),
            ("plain".to_owned(), vec![]),
        ])
    }

    #[test]
    fn class_only_jobs_and_unoffered_labels_stay_class_demand() {
        let jobs = [
            job(1, &["ci-heavy"]),
            job(2, &["self-hosted", "Linux", "X64", "ci-medium-pr"]),
            job(3, &["internal-arc", "some-static-lane"]),
        ];
        let (unpinned, groups) = split(&jobs, &Classes::default(), &fleet(), &[]);
        assert_eq!(unpinned, jobs);
        assert!(groups.is_empty());
    }

    #[test]
    fn an_offered_label_pins_the_job_to_the_drones_that_carry_it() {
        let jobs = [
            job(1, &["ci-heavy", "HighMem"]),
            job(2, &["ci-heavy"]),
            job(3, &["ci-heavy", "highmem"]),
        ];
        let (unpinned, groups) = split(&jobs, &Classes::default(), &fleet(), &[]);
        assert_eq!(unpinned, [jobs[1].clone()]);
        let key: PinKey = ["highmem".to_owned()].into();
        let g = &groups[&key];
        assert_eq!(
            g.drones,
            ["heavy-1".to_owned(), "vm-2".to_owned()]
                .into_iter()
                .collect()
        );
        assert_eq!(g.jobs, [jobs[0].clone(), jobs[2].clone()]);
    }

    #[test]
    fn several_labels_need_one_drone_carrying_all_of_them() {
        let jobs = [job(1, &["ci-medium", "on-prem", "highmem"])];
        let (_, groups) = split(&jobs, &Classes::default(), &fleet(), &[]);
        let g = groups.values().next().unwrap();
        assert_eq!(g.drones, ["vm-2".to_owned()].into_iter().collect());

        let mut no_single = fleet();
        no_single.remove("vm-2");
        let (unpinned, groups) = split(&jobs, &Classes::default(), &no_single, &[]);
        assert!(unpinned.is_empty(), "no runner borg mints could take it");
        assert!(groups.values().next().unwrap().drones.is_empty());
    }

    fn drone(id: &str, work_free_gib: u64) -> crate::allocator::DroneState {
        let mut d: crate::allocator::DroneState = serde_json::from_value(serde_json::json!({
            "id": id, "vcpu": 16, "mem_mib": 28672, "docker": true,
            "accepting": true, "max_leases": null,
        }))
        .unwrap();
        d.work_free_mib = Some(work_free_gib << 10);
        // The queen's floors: 10 GiB for light and medium, 32 GiB for heavy.
        d.disk_floor_mib = [
            (Class::Light, 10 << 10),
            (Class::Medium, 10 << 10),
            (Class::Heavy, 32 << 10),
        ]
        .into_iter()
        .collect();
        d
    }

    fn fit_job(id: u64, class: Class, scope: Scope, extra_labels: &[&str]) -> QueuedJob {
        let mut job = job(id, &[]);
        job.labels.push(Classes::default().job_label(class, scope));
        job.labels
            .extend(extra_labels.iter().map(|label| (*label).to_owned()));
        job
    }

    fn fit_request(job: &QueuedJob) -> crate::allocator::JobFitRequest {
        let classes = Classes::default();
        let (class, scope) = job
            .labels
            .iter()
            .find_map(|label| classes.parse_label(label))
            .unwrap();
        crate::allocator::JobFitRequest {
            repo: job.repo.clone(),
            run_id: job.run_id,
            job_id: job.id,
            class,
            scope,
            requested: *classes.spec(class),
            requested_disk_mib: job
                .labels
                .iter()
                .filter_map(|label| parse_disk_label(label))
                .max()
                .map(|gib| gib << 10),
            age_secs: 1,
        }
    }

    fn fit_summary(jobs: &[QueuedJob]) -> ((), Vec<Demand>, Vec<QueueAge>, ()) {
        let classes = Classes::default();
        let demand = jobs
            .iter()
            .filter_map(|job| {
                job.labels
                    .iter()
                    .find_map(|label| classes.parse_label(label))
            })
            .map(|(class, scope)| Demand {
                class,
                scope,
                count: 1,
            })
            .collect();
        ((), demand, Vec::new(), ())
    }

    fn place_for_fit_job(
        job: &QueuedJob,
        input: &mut AllocatorInput,
        extra: &HashMap<String, Vec<String>>,
    ) -> (Placed, Option<JobFitSeed>) {
        let classes = Classes::default();
        let (unpinned, groups) = split(std::slice::from_ref(job), &classes, extra, &[]);
        input.demand = fit_summary(&unpinned).1;
        place_with_fit_seed(&groups, input, &[], Some(&fit_request(job)), fit_summary)
    }

    #[test]
    fn fit_probe_uses_capacity_before_its_pinned_grant() {
        let job = fit_job(101, Class::Heavy, Scope::Main, &["borg-disk-32g"]);
        let extra = HashMap::from([("only".to_owned(), Vec::new())]);
        let mut input = hold_input(vec![drone("only", 32)], Vec::new());
        let request = fit_request(&job);

        let (placed, seed) = place_for_fit_job(&job, &mut input, &extra);
        assert_eq!(placed.0.len(), 1, "the queued job received the last slot");
        let after_grant = crate::allocator::diagnose_job_fits(input, &[], Some(&request), 100, 1);
        assert_eq!(
            after_grant.observations[0].status,
            crate::allocator::JobFitStatus::Incompatible
        );

        let seed = seed.expect("the sampled job belongs to this pinned group");
        let report = crate::allocator::diagnose_job_fits_at_turn(
            seed.input,
            &seed.reservations,
            Some(&request),
            100,
            1,
            Some(&seed.candidate_drone_ids),
            seed.turn,
        );
        assert_eq!(
            report.observations[0].status,
            crate::allocator::JobFitStatus::Compatible
        );
    }

    #[test]
    fn fit_probe_ignores_larger_pinned_demand_already_covered_by_pending_runner() {
        let larger = fit_job(105, Class::Heavy, Scope::Main, &["highmem"]);
        let smaller = fit_job(106, Class::Light, Scope::Main, &["highmem"]);
        let jobs = [larger, smaller.clone()];
        let extra = HashMap::from([("only".to_owned(), vec!["highmem".to_owned()])]);
        let mut pending = ActiveLease::running("only".into(), Class::Heavy, Scope::Main);
        pending.state = LeaseState::Pending;
        let mut only = drone("only", 64);
        only.mem_mib = 64 * 1024;
        only.vcpu = 64;
        let mut input = hold_input(vec![only], vec![pending]);
        let classes = Classes::default();
        let (_, groups) = split(&jobs, &classes, &extra, &[]);
        let ((placed, ..), seed) = place_with_fit_seed(
            &groups,
            &mut input,
            &[],
            Some(&fit_request(&smaller)),
            fit_summary,
        );
        assert!(placed.iter().any(|grant| grant.class == Class::Light));

        let seed = seed.expect("the smaller sampled job belongs to this pinned group");
        assert_eq!(
            seed.input
                .demand
                .iter()
                .map(|demand| demand.class)
                .collect::<BTreeSet<_>>(),
            BTreeSet::from([Class::Heavy, Class::Light])
        );
        let request = fit_request(&smaller);
        let report = crate::allocator::diagnose_job_fits_at_turn(
            seed.input,
            &seed.reservations,
            Some(&request),
            100,
            2,
            Some(&seed.candidate_drone_ids),
            seed.turn,
        );
        assert_eq!(
            report.observations[0].status,
            crate::allocator::JobFitStatus::Compatible
        );
    }

    #[test]
    fn fit_probe_accounts_for_larger_pinned_grant_made_before_light_job() {
        let larger = fit_job(107, Class::Heavy, Scope::Main, &["highmem"]);
        let smaller = fit_job(108, Class::Light, Scope::Main, &["highmem"]);
        let jobs = [larger, smaller.clone()];
        let extra = HashMap::from([("only".to_owned(), vec!["highmem".to_owned()])]);
        let mut only = drone("only", 64);
        only.mem_mib = 48 * 1024;
        only.vcpu = 64;
        let mut input = hold_input(vec![only], Vec::new());
        let classes = Classes::default();
        let (_, groups) = split(&jobs, &classes, &extra, &[]);
        let ((placed, ..), seed) = place_with_fit_seed(
            &groups,
            &mut input,
            &[],
            Some(&fit_request(&smaller)),
            fit_summary,
        );
        assert!(placed.iter().any(|grant| grant.class == Class::Heavy));
        assert!(placed.iter().any(|grant| grant.class == Class::Light));

        let seed = seed.expect("the sampled Light job belongs to this pinned group");
        let request = fit_request(&smaller);
        let report = crate::allocator::diagnose_job_fits_at_turn(
            seed.input,
            &seed.reservations,
            Some(&request),
            100,
            2,
            Some(&seed.candidate_drone_ids),
            seed.turn,
        );
        assert_eq!(
            report.observations[0].status,
            crate::allocator::JobFitStatus::Compatible
        );
        assert_eq!(report.allocator_probes, 1);
    }

    #[test]
    fn fit_probe_restricts_host_pinned_jobs_to_labelled_drones() {
        let job = fit_job(102, Class::Heavy, Scope::Main, &["highmem"]);
        let extra = HashMap::from([
            ("labelled".to_owned(), vec!["highmem".to_owned()]),
            ("plain".to_owned(), Vec::new()),
        ]);
        let mut labelled = drone("labelled", 200);
        labelled.accepting = false;
        let mut plain = drone("plain", 200);
        plain.mem_mib = 120 * 1024;
        plain.vcpu = 64;
        let mut input = hold_input(vec![plain, labelled], Vec::new());
        let request = fit_request(&job);
        let unrestricted =
            crate::allocator::diagnose_job_fits(input.clone(), &[], Some(&request), 100, 1);
        assert_eq!(
            unrestricted.observations[0].status,
            crate::allocator::JobFitStatus::Compatible
        );

        let (_, seed) = place_for_fit_job(&job, &mut input, &extra);
        let seed = seed.expect("the sampled job belongs to this pinned group");
        let report = crate::allocator::diagnose_job_fits_at_turn(
            seed.input,
            &seed.reservations,
            Some(&request),
            100,
            1,
            Some(&seed.candidate_drone_ids),
            seed.turn,
        );
        assert_eq!(
            report.observations[0].status,
            crate::allocator::JobFitStatus::Incompatible
        );
    }

    #[test]
    fn fit_probe_keeps_shared_memory_commitments_from_other_drones() {
        let job = fit_job(104, Class::Heavy, Scope::Main, &["highmem"]);
        let extra = HashMap::from([
            ("labelled".to_owned(), vec!["highmem".to_owned()]),
            ("plain".to_owned(), Vec::new()),
        ]);
        let mut labelled = drone("labelled", 64);
        labelled.mem_mib = 64 * 1024;
        labelled.vcpu = 64;
        let mut plain = drone("plain", 64);
        plain.mem_mib = 64 * 1024;
        plain.vcpu = 64;
        for host in [&mut labelled, &mut plain] {
            host.live.mem_used_mib = Some(0);
            host.live.host = Some(crate::allocator::HostMemory {
                key: "node-1".into(),
                available_mib: 64 * 1024,
                reserve_mib: 4 * 1024,
            });
        }
        let mut lease = ActiveLease::running("plain".into(), Class::Heavy, Scope::Main);
        lease.mem_mib = Some(48 * 1024);
        let mut input = hold_input(vec![plain, labelled], vec![lease]);
        let request = fit_request(&job);

        let (_, seed) = place_for_fit_job(&job, &mut input, &extra);
        let seed = seed.expect("the sampled job belongs to this pinned group");
        assert_eq!(seed.input.drones.len(), 2);
        assert_eq!(
            seed.candidate_drone_ids,
            BTreeSet::from(["labelled".to_owned()])
        );
        let report = crate::allocator::diagnose_job_fits_at_turn(
            seed.input,
            &seed.reservations,
            Some(&request),
            100,
            1,
            Some(&seed.candidate_drone_ids),
            seed.turn,
        );
        assert_eq!(
            report.observations[0].status,
            crate::allocator::JobFitStatus::Incompatible
        );
        assert!(
            report.observations[0]
                .rejection_reasons
                .contains(&crate::allocator::Rejection::HostMemory)
        );
    }

    #[test]
    fn fit_probe_does_not_count_pending_runner_without_requested_disk_label() {
        let job = fit_job(103, Class::Heavy, Scope::Main, &["borg-disk-32g"]);
        let extra = HashMap::from([("only".to_owned(), Vec::new())]);
        let mut pending = ActiveLease::running("only".into(), Class::Heavy, Scope::Main);
        pending.state = LeaseState::Pending;
        let mut input = hold_input(vec![drone("only", 32)], vec![pending]);
        let request = fit_request(&job);
        let unrestricted =
            crate::allocator::diagnose_job_fits(input.clone(), &[], Some(&request), 100, 1);
        assert_eq!(
            unrestricted.observations[0].unknown_reason,
            Some(crate::allocator::JobFitUnknownReason::CoveredByExistingRunner)
        );

        let (_, seed) = place_for_fit_job(&job, &mut input, &extra);
        let seed = seed.expect("the sampled job belongs to this pinned group");
        assert_eq!(seed.input.leases[0].state, LeaseState::Held);
        let report = crate::allocator::diagnose_job_fits_at_turn(
            seed.input,
            &seed.reservations,
            Some(&request),
            100,
            1,
            Some(&seed.candidate_drone_ids),
            seed.turn,
        );
        assert_eq!(
            report.observations[0].status,
            crate::allocator::JobFitStatus::Incompatible
        );
        assert!(
            report.observations[0]
                .rejection_reasons
                .contains(&crate::allocator::Rejection::Disk)
        );
    }

    fn placed(jobs: &[QueuedJob], drones: Vec<crate::allocator::DroneState>) -> Vec<Grant> {
        placed_with(jobs, drones, Vec::new())
    }

    fn placed_with(
        jobs: &[QueuedJob],
        drones: Vec<crate::allocator::DroneState>,
        leases: Vec<ActiveLease>,
    ) -> Vec<Grant> {
        let extra: HashMap<String, Vec<String>> =
            drones.iter().map(|d| (d.id.clone(), Vec::new())).collect();
        placed_full(jobs, drones, leases, &extra, &[]).0
    }

    /// Split and place `jobs` on `drones` carrying `extra` labels, with burst
    /// pools offering `pool_labels`: every grant and the pinned unmet demand.
    fn placed_full(
        jobs: &[QueuedJob],
        drones: Vec<crate::allocator::DroneState>,
        leases: Vec<ActiveLease>,
        extra: &HashMap<String, Vec<String>>,
        pool_labels: &[String],
    ) -> (Vec<Grant>, Vec<PinnedUnmet>) {
        placed_minted(jobs, drones, leases, extra, pool_labels, Default::default())
    }

    /// [`placed_full`] with runners minted at `mint` (learned job memory).
    fn placed_minted(
        jobs: &[QueuedJob],
        drones: Vec<crate::allocator::DroneState>,
        leases: Vec<ActiveLease>,
        extra: &HashMap<String, Vec<String>>,
        pool_labels: &[String],
        mint: crate::allocator::MintMem,
    ) -> (Vec<Grant>, Vec<PinnedUnmet>) {
        let classes = Classes::default();
        let (unpinned, groups) = split(jobs, &classes, extra, pool_labels);
        let summarize = |jobs: &[QueuedJob]| {
            let demand: Vec<Demand> = jobs
                .iter()
                .filter_map(|j| j.labels.iter().find_map(|l| classes.parse_label(l)))
                .map(|(class, scope)| Demand {
                    class,
                    scope,
                    count: 1,
                })
                .collect();
            ((), demand, Vec::new(), ())
        };
        let mut input = AllocatorInput {
            classes: classes.clone(),
            demand: summarize(&unpinned).1,
            drones,
            leases,
            warm_floors: Vec::new(),
            queue_ages: Vec::new(),
            served: Vec::new(),
            starvation_after_secs: None,
            weights: crate::bid::ScoreWeights::default(),
            admission: None,
            pr_turn: crate::allocator::PrTurn::default(),
            larger_hold: crate::allocator::LargerHold::default(),
            mint_mem_mib: mint,
            mint_fit: Default::default(),
        };
        let (mut grants, _, unmet, _, pending) = place(&groups, &mut input, &[], summarize);
        hold_pending(&mut input, &pending);
        grants.extend(allocate_reserved(&input, &[]).grants);
        (grants, unmet)
    }

    fn hold_input(
        drones: Vec<crate::allocator::DroneState>,
        leases: Vec<ActiveLease>,
    ) -> AllocatorInput {
        AllocatorInput {
            classes: Classes::default(),
            demand: Vec::new(),
            drones,
            leases,
            warm_floors: Vec::new(),
            queue_ages: Vec::new(),
            served: Vec::new(),
            starvation_after_secs: None,
            weights: crate::bid::ScoreWeights::default(),
            admission: None,
            pr_turn: crate::allocator::PrTurn::default(),
            larger_hold: crate::allocator::LargerHold::default(),
            mint_mem_mib: Default::default(),
            mint_fit: Default::default(),
        }
    }

    /// The 2026-12-08 shape: the rust Hawk partition asks for
    /// `cgroup-host-ns` and `borg-mem-18g`, carried by a small and a large
    /// drone, and has waited past the hold threshold.
    fn hawk_fleet() -> (
        Vec<QueuedJob>,
        BTreeMap<PinKey, PinnedGroup>,
        Vec<crate::allocator::DroneState>,
    ) {
        let jobs = vec![job(1, &["borg-ci-heavy", "cgroup-host-ns", "borg-mem-18g"])];
        let extra: HashMap<String, Vec<String>> = [
            ("small".to_owned(), vec!["cgroup-host-ns".to_owned()]),
            ("big".to_owned(), vec!["cgroup-host-ns".to_owned()]),
            ("plain".to_owned(), Vec::new()),
        ]
        .into();
        let (_, groups) = split(&jobs, &Classes::default(), &extra, &[]);
        let mut big = drone("big", 200);
        big.mem_mib = 122_880;
        let drones = vec![drone("small", 200), big, drone("plain", 200)];
        (jobs, groups, drones)
    }

    const MAIN: (Scope, i64) = (Scope::Main, HOLD_AFTER_SECS);

    fn after(secs: i64) -> OffsetDateTime {
        OffsetDateTime::UNIX_EPOCH + time::Duration::seconds(secs)
    }

    #[test]
    fn a_main_job_pinned_past_the_threshold_holds_the_largest_carrier_from_class_work() {
        let (_, groups, drones) = hawk_fleet();
        let mut input = hold_input(drones, Vec::new());
        let holds = hold(&groups, &mut input, after(HOLD_AFTER_SECS), MAIN);
        assert_eq!(
            holds,
            [Reservation {
                drone_id: "big".into(),
                class: Class::Heavy,
                scope: Scope::Main,
            }]
        );
        let blocked = |id: &str| {
            input
                .drones
                .iter()
                .find(|d| d.id == id)
                .unwrap()
                .blocked_classes
                .clone()
        };
        assert_eq!(blocked("big"), Class::ALL.to_vec());
        assert!(blocked("small").is_empty());
        assert!(blocked("plain").is_empty());
        // The class pass hands the held drone no smaller work: light main
        // demand lands only on the other drones.
        input.demand = vec![Demand {
            class: Class::Light,
            scope: Scope::Main,
            count: 6,
        }];
        let grants = allocate_reserved(&input, &[]).grants;
        assert!(!grants.is_empty());
        assert!(grants.iter().all(|g| g.drone_id != "big"), "{grants:?}");
    }

    #[test]
    fn no_hold_before_the_threshold_for_pull_requests_or_when_a_runner_covers_the_job() {
        let (_, groups, drones) = hawk_fleet();
        // Younger than the threshold.
        let mut input = hold_input(drones.clone(), Vec::new());
        assert!(hold(&groups, &mut input, after(HOLD_AFTER_SECS - 1), MAIN).is_empty());
        assert!(input.drones.iter().all(|d| d.blocked_classes.is_empty()));
        // A runner minted for it (pending, with its memory floor) covers it.
        let pending = ActiveLease {
            drone_id: "small".into(),
            class: Class::Heavy,
            scope: Scope::Main,
            state: LeaseState::Pending,
            disk_mib: None,
            mem_mib: Some(18 << 10),
            mem_floor_mib: Some(18 << 10),
            own_labels: Vec::new(),
        };
        let mut input = hold_input(drones.clone(), vec![pending]);
        assert!(hold(&groups, &mut input, after(HOLD_AFTER_SECS), MAIN).is_empty());
        // Pull-request work never holds a drone.
        let pr = [job(
            2,
            &["borg-ci-heavy-pr", "cgroup-host-ns", "borg-mem-18g"],
        )];
        let extra: HashMap<String, Vec<String>> =
            [("big".to_owned(), vec!["cgroup-host-ns".to_owned()])].into();
        let (_, pr_groups) = split(&pr, &Classes::default(), &extra, &[]);
        let mut input = hold_input(drones, Vec::new());
        assert!(hold(&pr_groups, &mut input, after(10 * HOLD_AFTER_SECS), MAIN).is_empty());
    }

    #[test]
    fn a_disk_job_holds_a_drone_with_the_disk_and_only_its_own_runner_covers_it() {
        let jobs = [job(1, &["borg-ci-heavy", "borg-disk-72g"])];
        let extra: HashMap<String, Vec<String>> =
            [("full".to_owned(), vec![]), ("roomy".to_owned(), vec![])].into();
        let (_, groups) = split(&jobs, &Classes::default(), &extra, &[]);
        let mut full = drone("full", 60);
        full.mem_mib = 122_880;
        let drones = vec![full, drone("roomy", 200)];
        let held = |drones: &[crate::allocator::DroneState], leases| {
            let mut input = hold_input(drones.to_vec(), leases);
            hold(&groups, &mut input, after(HOLD_AFTER_SECS), MAIN)
                .into_iter()
                .map(|r| r.drone_id)
                .collect::<Vec<_>>()
        };
        // The larger drone has too little free disk for the job.
        assert_eq!(held(&drones, Vec::new()), ["roomy"]);
        // With no drone that has it, the largest is held as before.
        let short = [drones[0].clone(), drone("roomy", 60)];
        assert_eq!(held(&short, Vec::new()), ["full"]);
        // A drone with no reading comes after one known to fit, and before one
        // known to be short, whatever its size.
        let mut unread = drones[0].clone();
        unread.id = "unread".into();
        unread.work_free_mib = None;
        let hold_of = |drones: Vec<crate::allocator::DroneState>| {
            let extra: HashMap<String, Vec<String>> =
                drones.iter().map(|d| (d.id.clone(), vec![])).collect();
            let (_, groups) = split(&jobs, &Classes::default(), &extra, &[]);
            let mut input = hold_input(drones, Vec::new());
            hold(&groups, &mut input, after(HOLD_AFTER_SECS), MAIN)[0]
                .drone_id
                .clone()
        };
        assert_eq!(hold_of(vec![unread.clone(), drones[1].clone()]), "roomy");
        let mut larger_short = drones[0].clone();
        larger_short.mem_mib *= 2;
        assert_eq!(hold_of(vec![unread, larger_short]), "unread");
        // The class's own floor counts when it is over the label.
        let mut floored = drones[0].clone();
        floored.work_free_mib = Some(80 << 10);
        floored.disk_floor_mib.insert(Class::Heavy, 96 << 10);
        assert_eq!(hold_of(vec![floored, drones[1].clone()]), "roomy");
        // A plain heavy runner lacks the disk label, so GitHub never hands it
        // this job; one minted for the label does cover it.
        let pending = |disk_mib| ActiveLease {
            state: LeaseState::Pending,
            disk_mib,
            ..ActiveLease::running("roomy".into(), Class::Heavy, Scope::Main)
        };
        assert_eq!(held(&drones, vec![pending(None)]), ["roomy"]);
        assert!(held(&drones, vec![pending(Some(72 << 10))]).is_empty());
    }

    #[test]
    fn a_smaller_disk_job_leaves_the_only_fitting_drone_to_a_larger_one() {
        let jobs = [
            job(1, &["borg-ci-heavy", "borg-disk-48g"]),
            job(2, &["borg-ci-heavy", "borg-disk-72g"]),
        ];
        // From the most memory to the least.
        let drones: Vec<_> = [("a", 40, 3), ("b", 80, 2), ("c", 60, 1)]
            .into_iter()
            .map(|(id, free, size)| {
                let mut d = drone(id, free);
                d.mem_mib = 61_440 * size;
                d
            })
            .collect();
        let extra: HashMap<String, Vec<String>> =
            drones.iter().map(|d| (d.id.clone(), vec![])).collect();
        let (_, groups) = split(&jobs, &Classes::default(), &extra, &[]);
        let mut input = hold_input(drones, Vec::new());
        let held: Vec<_> = hold(&groups, &mut input, after(HOLD_AFTER_SECS), MAIN)
            .into_iter()
            .map(|r| r.drone_id)
            .collect();
        // 72 GiB fits only on `b`; 48 GiB then goes to `c`, not to `a`.
        assert_eq!(held, ["b", "c"]);
    }

    #[test]
    fn deploy_jobs_split_from_their_group_and_hold_a_deploy_carrier_sooner() {
        let jobs = [
            job(1, &["borg-ci-medium-deploy", "cgroup-host-ns"]),
            job(2, &["borg-ci-heavy", "cgroup-host-ns"]),
        ];
        let extra: HashMap<String, Vec<String>> = [
            ("pve".to_owned(), vec!["cgroup-host-ns".to_owned()]),
            ("shared".to_owned(), vec!["cgroup-host-ns".to_owned()]),
        ]
        .into();
        let (_, groups) = split(&jobs, &Classes::default(), &extra, &[]);
        let (deploy, rest) = split_scope(&groups, &Classes::default(), &[], Scope::Deploy);
        let only = |g: &BTreeMap<PinKey, PinnedGroup>| -> Vec<u64> {
            g.values()
                .flat_map(|g| g.jobs.iter().map(|j| j.id))
                .collect()
        };
        assert_eq!(only(&deploy), [1]);
        assert_eq!(only(&rest), [2]);
        assert_eq!(deploy.values().next().unwrap().drones.len(), 2);

        // Only the deploy-trusted carrier can be held for the deploy job.
        let mut pve = drone("pve", 200);
        pve.trust = crate::classes::Trust::Deploy;
        let mut shared = drone("shared", 200);
        shared.mem_mib = 122_880;
        let deploy_rule = (Scope::Deploy, DEPLOY_HOLD_AFTER_SECS);
        let mut input = hold_input(vec![pve.clone(), shared.clone()], Vec::new());
        assert!(
            hold(
                &deploy,
                &mut input,
                after(DEPLOY_HOLD_AFTER_SECS - 1),
                deploy_rule
            )
            .is_empty()
        );
        let mut input = hold_input(vec![pve, shared], Vec::new());
        assert_eq!(
            hold(
                &deploy,
                &mut input,
                after(DEPLOY_HOLD_AFTER_SECS),
                deploy_rule
            ),
            [Reservation {
                drone_id: "pve".into(),
                class: Class::Medium,
                scope: Scope::Deploy,
            }]
        );
        let pve = input.drones.iter().find(|d| d.id == "pve").unwrap();
        assert_eq!(pve.blocked_classes, Class::ALL.to_vec());
    }

    #[test]
    fn a_burst_pools_own_label_gives_its_deploy_jobs_no_first_claim() {
        let jobs = [
            job(1, &["borg-ci-medium-deploy", "GCP-usc1"]),
            job(2, &["borg-ci-medium-deploy", "cgroup-host-ns"]),
        ];
        let pool = ["GCP-usc1".to_owned()];
        let extra: HashMap<String, Vec<String>> = [
            ("gce".to_owned(), vec!["gcp-usc1".to_owned()]),
            ("pve".to_owned(), vec!["cgroup-host-ns".to_owned()]),
        ]
        .into();
        let (_, groups) = split(&jobs, &Classes::default(), &extra, &pool);
        let (first, rest) = split_scope(&groups, &Classes::default(), &pool, Scope::Deploy);
        let ids = |g: &BTreeMap<PinKey, PinnedGroup>| -> Vec<u64> {
            g.values()
                .flat_map(|g| g.jobs.iter().map(|j| j.id))
                .collect()
        };
        assert_eq!(ids(&first), [2]);
        assert_eq!(ids(&rest), [1]);
    }

    #[test]
    fn a_burst_pool_label_pins_its_jobs_and_reports_them_unmet_until_a_drone_carries_it() {
        // A medium deploy job asking for the deploy pool's label, no drone
        // carrying it: no runner is minted on the plain drone (GitHub would
        // never hand it the job), and the job is pinned unmet demand for a
        // pool with that label.
        let jobs = [job(1, &["borg-ci-medium-deploy", "GCP-usc1"])];
        let pool = ["gcp-usc1".to_owned()];
        let plain: HashMap<String, Vec<String>> = [("plain".to_owned(), Vec::new())].into();
        let (unpinned, groups) = split(&jobs, &Classes::default(), &plain, &pool);
        assert!(unpinned.is_empty());
        assert!(groups.values().next().unwrap().drones.is_empty());
        let (grants, unmet) =
            placed_full(&jobs, vec![drone("plain", 69)], Vec::new(), &plain, &pool);
        assert!(grants.is_empty(), "{grants:?}");
        assert_eq!(
            unmet,
            [PinnedUnmet {
                labels: ["gcp-usc1".to_owned()].into(),
                unmet: crate::allocator::Unmet {
                    class: Class::Medium,
                    scope: crate::classes::Scope::Deploy,
                    count: 1,
                },
            }]
        );
        // Without the pool the label pins nothing: today's class demand.
        let (unpinned, groups) = split(&jobs, &Classes::default(), &plain, &[]);
        assert_eq!(unpinned.len(), 1);
        assert!(groups.is_empty());
    }

    #[test]
    fn a_standby_on_a_labelled_drone_is_promoted_for_pinned_deploy_jobs() {
        // The deploy drone carrying the pool's label holds a medium deploy
        // standby: it covers the pinned job, so nothing is minted or left
        // unmet, and the group promotes it rather than leave the job queued.
        let jobs = [job(1, &["borg-ci-medium-deploy", "gcp-usc1"])];
        let extra: HashMap<String, Vec<String>> =
            [("gcp-deploy-q1".to_owned(), vec!["gcp-usc1".to_owned()])].into();
        let classes = Classes::default();
        let (_, groups) = split(&jobs, &classes, &extra, &["gcp-usc1".to_owned()]);
        let summarize = |_: &[QueuedJob]| {
            let demand = vec![Demand {
                class: Class::Medium,
                scope: crate::classes::Scope::Deploy,
                count: 1,
            }];
            ((), demand, Vec::new(), ())
        };
        let mut input = AllocatorInput {
            classes,
            demand: Vec::new(),
            drones: vec![drone("gcp-deploy-q1", 69)],
            leases: vec![ActiveLease {
                drone_id: "gcp-deploy-q1".into(),
                class: Class::Medium,
                scope: crate::classes::Scope::Deploy,
                state: LeaseState::Standby,
                disk_mib: None,
                mem_mib: None,
                mem_floor_mib: None,
                own_labels: Vec::new(),
            }],
            warm_floors: Vec::new(),
            queue_ages: Vec::new(),
            served: Vec::new(),
            starvation_after_secs: None,
            weights: crate::bid::ScoreWeights::default(),
            admission: None,
            pr_turn: crate::allocator::PrTurn::default(),
            larger_hold: crate::allocator::LargerHold::default(),
            mint_mem_mib: Default::default(),
            mint_fit: Default::default(),
        };
        let (grants, _, unmet, promote, _) = place(&groups, &mut input, &[], summarize);
        assert!(grants.is_empty(), "{grants:?}");
        assert!(unmet.is_empty(), "{unmet:?}");
        assert_eq!(
            promote,
            [PinnedPromotion {
                drones: ["gcp-deploy-q1".to_owned()].into(),
                promote: crate::allocator::Promotion {
                    class: Class::Medium,
                    count: 1,
                },
            }]
        );
    }

    #[test]
    fn pinned_jobs_are_placed_only_on_drones_carrying_the_label() {
        // Once a drone carries the pool's label, the job goes only there.
        let jobs = [job(1, &["borg-ci-medium-pr", "gcp-usc1"])];
        let extra: HashMap<String, Vec<String>> = [
            ("plain".to_owned(), Vec::new()),
            ("gcp-deploy-q1".to_owned(), vec!["gcp-usc1".to_owned()]),
        ]
        .into();
        let (grants, unmet) = placed_full(
            &jobs,
            vec![drone("plain", 69), drone("gcp-deploy-q1", 69)],
            Vec::new(),
            &extra,
            &["gcp-usc1".to_owned()],
        );
        assert_eq!(grants.len(), 1, "{grants:?}");
        assert_eq!(grants[0].drone_id, "gcp-deploy-q1");
        assert!(unmet.is_empty());
    }

    #[test]
    fn a_disk_label_is_never_offered_and_groups_the_job_on_every_drone() {
        let jobs = [
            job(1, &["borg-ci-medium-pr", "borg-disk-32g"]),
            job(2, &["borg-ci-medium-pr"]),
        ];
        let (unpinned, groups) = split(&jobs, &Classes::default(), &fleet(), &[]);
        assert_eq!(unpinned, [jobs[1].clone()]);
        let g = &groups[&PinKey::from(["borg-disk-32g".to_owned()])];
        assert_eq!(g.disk_gib, Some(32));
        assert_eq!(g.drones.len(), fleet().len());
        // A drone cannot advertise it as one of its own labels.
        let labels = Classes::default()
            .sanitize_extra_labels(&["borg-disk-32g".to_owned(), "highmem".to_owned()]);
        assert_eq!(labels, ["highmem"]);
    }

    #[test]
    fn a_32g_medium_job_goes_only_where_32_gib_of_work_disk_is_free() {
        let jobs = [job(1, &["borg-ci-medium-pr", "borg-disk-32g"])];
        // 15 GiB free: medium's own 10 GiB floor would admit it; 32g refuses.
        assert!(placed(&jobs, vec![drone("small", 15)]).is_empty());
        let grants = placed(&jobs, vec![drone("small", 15), drone("big", 69)]);
        assert_eq!(grants.len(), 1, "{grants:?}");
        assert_eq!(grants[0].drone_id, "big");
        assert!(grants[0].labels.contains(&"borg-disk-32g".to_owned()));
        assert!(grants[0].labels.contains(&"borg-ci-medium-pr".to_owned()));
    }

    #[test]
    fn a_memory_label_is_never_offered_and_groups_the_job_on_every_drone() {
        let jobs = [
            job(1, &["borg-ci-medium-pr", "BORG-MEM-18G"]),
            job(2, &["borg-ci-medium-pr"]),
        ];
        let (unpinned, groups) = split(&jobs, &Classes::default(), &fleet(), &[]);
        assert_eq!(unpinned, [jobs[1].clone()]);
        let g = &groups[&PinKey::from(["borg-mem-18g".to_owned()])];
        assert_eq!(g.mem_gib, Some(18));
        assert!(g.wants.is_empty());
        assert_eq!(g.drones.len(), fleet().len());
        // A drone cannot advertise it as one of its own labels.
        let labels = Classes::default()
            .sanitize_extra_labels(&["borg-mem-18g".to_owned(), "highmem".to_owned()]);
        assert_eq!(labels, ["highmem"]);
        assert_eq!(parse_mem_label("borg-mem-18g"), Some(18));
        for bad in ["borg-mem-0g", "borg-mem-g", "borg-mem-18", "borg-mem-9999g"] {
            assert_eq!(parse_mem_label(bad), None, "{bad}");
        }
    }

    #[test]
    fn a_memory_label_sizes_the_grant_over_its_learned_need_and_skips_a_drone_without_room() {
        // The queen learned the job needs 6 GiB, so runners of its key are
        // minted at 6 GiB. Its job declares 18 GiB.
        let mint: crate::allocator::MintMem =
            [((Class::Medium, crate::classes::Scope::Pr), 6 << 10)].into();
        let busy_lease = ActiveLease {
            drone_id: "busy".into(),
            class: Class::Medium,
            scope: crate::classes::Scope::Main,
            state: LeaseState::Running,
            disk_mib: None,
            mem_mib: Some(12 << 10),
            mem_floor_mib: None,
            own_labels: Vec::new(),
        };
        let extra = |ids: &[&str]| -> HashMap<String, Vec<String>> {
            ids.iter()
                .map(|id| ((*id).to_owned(), Vec::new()))
                .collect()
        };
        // Without the label the learned 6 GiB fits the busy drone's 16 GiB.
        let plain = [job(1, &["borg-ci-medium-pr"])];
        let (grants, _) = placed_minted(
            &plain,
            vec![drone("busy", 69)],
            vec![busy_lease.clone()],
            &extra(&["busy"]),
            &[],
            mint.clone(),
        );
        assert_eq!(grants.len(), 1, "{grants:?}");
        // With it, 16 GiB free is not enough: the busy drone is rejected.
        let floored = [job(1, &["borg-ci-medium-pr", "borg-mem-18g"])];
        let (grants, unmet) = placed_minted(
            &floored,
            vec![drone("busy", 69)],
            vec![busy_lease.clone()],
            &extra(&["busy"]),
            &[],
            mint.clone(),
        );
        assert!(grants.is_empty(), "{grants:?}");
        assert!(unmet.is_empty(), "{unmet:?}");
        // A drone with room takes it, at the declared 18 GiB, not the learned 6.
        let (grants, _) = placed_minted(
            &floored,
            vec![drone("busy", 69), drone("roomy", 69)],
            vec![busy_lease],
            &extra(&["busy", "roomy"]),
            &[],
            mint,
        );
        assert_eq!(grants.len(), 1, "{grants:?}");
        assert_eq!(grants[0].drone_id, "roomy");
        assert!(grants[0].mem_mib >= 18 << 10, "{}", grants[0].mem_mib);
        assert!(grants[0].labels.contains(&"borg-mem-18g".to_owned()));
        // The runner's labels declare the floor, so its lease keeps it.
        let held = ActiveLease::of_grant(&grants[0], LeaseState::Pending);
        assert_eq!(held.mem_floor_mib, Some(18 << 10));
    }

    #[test]
    fn a_memory_label_skips_a_drone_whose_cgroups_leave_less_than_the_floor() {
        // `shared` has the budget and no queen leases, but the slice it
        // shares with other work leaves 11 GiB: the job's own probe would
        // fail there. `roomy` reports 30 GiB of cgroup headroom; `unknown`
        // reports none (no limited ancestor) and stays a candidate.
        let floored = [job(1, &["borg-ci-medium-pr", "borg-mem-18g"])];
        let extra = |ids: &[&str]| -> HashMap<String, Vec<String>> {
            ids.iter()
                .map(|id| ((*id).to_owned(), Vec::new()))
                .collect()
        };
        let with_headroom = |name: &str, mib: Option<u64>| {
            let mut d = drone(name, 69);
            d.live.mem_headroom_mib = mib;
            d
        };
        let (grants, _) = placed_minted(
            &floored,
            vec![with_headroom("shared", Some(11 << 10))],
            Vec::new(),
            &extra(&["shared"]),
            &[],
            crate::allocator::MintMem::default(),
        );
        assert!(grants.is_empty(), "{grants:?}");
        let (grants, _) = placed_minted(
            &floored,
            vec![
                with_headroom("shared", Some(11 << 10)),
                with_headroom("roomy", Some(30 << 10)),
            ],
            Vec::new(),
            &extra(&["shared", "roomy"]),
            &[],
            crate::allocator::MintMem::default(),
        );
        assert_eq!(grants.len(), 1, "{grants:?}");
        assert_eq!(grants[0].drone_id, "roomy");
        let (grants, _) = placed_minted(
            &floored,
            vec![with_headroom("unknown", None)],
            Vec::new(),
            &extra(&["unknown"]),
            &[],
            crate::allocator::MintMem::default(),
        );
        assert_eq!(grants.len(), 1, "{grants:?}");
        // An unlabelled job ignores headroom: general admission is unchanged.
        let plain = [job(1, &["borg-ci-medium-pr"])];
        let (grants, _) = placed_minted(
            &plain,
            vec![with_headroom("shared", Some(2 << 10))],
            Vec::new(),
            &extra(&["shared"]),
            &[],
            crate::allocator::MintMem::default(),
        );
        assert_eq!(grants.len(), 1, "{grants:?}");
    }

    fn active(drone: &str, labels: &[&str], state: LeaseState) -> ActiveLease {
        let labels: Vec<String> = labels.iter().map(|l| (*l).to_owned()).collect();
        let (class, scope) = labels
            .iter()
            .find_map(|l| Classes::default().parse_label(l))
            .unwrap();
        ActiveLease {
            drone_id: drone.into(),
            class,
            scope,
            state,
            disk_mib: crate::classes::disk_labels_mib(&labels),
            mem_mib: None,
            mem_floor_mib: crate::classes::mem_labels_mib(&labels),
            own_labels: Vec::new(),
        }
    }

    #[test]
    fn pending_runner_covers_pinned_or_plain_demand_once() {
        use crate::allocator::{FitStep, MintFit};

        let labels = ["borg-ci-heavy-pr", "borg-mem-32g"];
        let jobs = [job(1, &labels), job(2, &labels[..1])];
        let mut host = drone("host", 128);
        host.mem_mib = 64 << 10;
        host.vcpu = 32;
        let mut pending = active("host", &labels, LeaseState::Pending);
        pending.mem_mib = Some(32 << 10);
        let mut input = hold_input(vec![host], vec![pending]);
        let extra = HashMap::from([("host".into(), Vec::new())]);
        let (plain, mut groups) = split(&jobs, &input.classes, &extra, &[]);
        let key = (Class::Heavy, Scope::Pr);
        let summarize = |jobs: &[QueuedJob]| {
            let demand = Demand {
                class: key.0,
                scope: key.1,
                count: jobs.len() as u32,
            };
            ((), vec![demand], Vec::new(), ())
        };
        input.demand = summarize(&plain).1;
        input.mint_mem_mib.insert(key, 12 << 10);
        let step = FitStep {
            family: "heavy".into(),
            need_mib: 12 << 10,
            age_secs: 1,
        };
        let fit = MintFit {
            floor_mib: 10 << 10,
            disk_mib: None,
            steps: vec![step.clone()],
        };
        input.mint_fit.insert(key, fit.clone());
        // A labelled ladder can include both jobs (count fallback) or
        // just the pinned job (exact fit). Neither grants a second credit.
        for steps in [vec![step.clone(), step.clone()], vec![step]] {
            let mut pass = input.clone();
            let mut labelled = fit.clone();
            labelled.steps = steps;
            size_labelled(&mut groups, |_| super::super::job_memory::MintSizes {
                mint: input.mint_mem_mib.clone(),
                fit: [(key, labelled.clone())].into(),
            });
            let (pinned, _, _, _, credits) = place(&groups, &mut pass, &[], summarize);
            hold_pending(&mut pass, &credits);
            assert!(pinned.is_empty());
            let allocation = allocate_reserved(&pass, &[]);
            assert_eq!(allocation.grants.len(), 1);
            assert_eq!(allocation.grants[0].mem_mib, 12 << 10);
            assert!(!allocation.grants[0].labels.contains(&labels[1].to_owned()));
            assert_eq!(pass.leases.len(), 1);
            assert_eq!(pass.leases[0].mem_mib, Some(32 << 10));

            // A second, equivalent pending lease still covers the plain job.
            let mut spare = input.clone();
            spare.drones[0].mem_mib = 96 << 10;
            spare.leases.push(input.leases[0].clone());
            let (pinned, _, _, _, credits) = place(&groups, &mut spare, &[], summarize);
            hold_pending(&mut spare, &credits);
            assert!(pinned.is_empty());
            assert!(allocate_reserved(&spare, &[]).grants.is_empty());
        }

        // Exact coverage must spend the actual match, not just the first
        // lease of this key. Only the larger runner fits the pinned job.
        let mut pass = input.clone();
        pass.drones[0].mem_mib = 128 << 10;
        let mut large = input.leases[0].clone();
        large.mem_mib = Some(48 << 10);
        pass.leases.push(large);
        let mut large_fit = fit;
        large_fit.steps[0].need_mib = 48 << 10;
        size_labelled(&mut groups, |_| super::super::job_memory::MintSizes {
            mint: [(key, 48 << 10)].into(),
            fit: [(key, large_fit.clone())].into(),
        });
        let (pinned, _, _, _, credits) = place(&groups, &mut pass, &[], summarize);
        hold_pending(&mut pass, &credits);
        assert!(pinned.is_empty());
        assert_eq!(pass.leases[0].state, LeaseState::Pending);
        assert_eq!(pass.leases[1].state, LeaseState::Held);
        assert!(allocate_reserved(&pass, &[]).grants.is_empty());
    }

    #[test]
    fn pending_pr_only_credit_does_not_spend_a_shared_runner_for_main() {
        let labels = ["borg-ci-medium-pr", "borg-mem-12g"];
        let jobs = [job(1, &labels), job(2, &["borg-ci-medium"])];
        let mut restricted = drone("pr", 128);
        restricted.trust = crate::classes::Trust::PrOnly;
        let mut leases = vec![active("pr", &labels, LeaseState::Pending)];
        let drones = vec![restricted, drone("shared", 128)];
        let grants = placed_with(&jobs, drones.clone(), leases.clone());
        assert_eq!(grants.len(), 1);
        assert_eq!(grants[0].scope, Scope::Main);
        leases.insert(0, active("shared", &labels, LeaseState::Pending));
        assert!(placed_with(&jobs, drones, leases).is_empty());
    }

    #[test]
    fn overlapping_pins_keep_their_carriers_and_leave_spares_for_plain_jobs() {
        let class = "borg-ci-medium-pr";
        let jobs = [
            job(1, &[class, "highmem"]),
            job(2, &[class, "highmem", "on-prem"]),
            job(3, &[class]),
        ];
        let pending = |id| active(id, &[class], LeaseState::Pending);
        let place_jobs = |jobs: &[QueuedJob], leases| {
            let drones = vec![
                drone("vm-2", 128),
                drone("heavy-1", 128),
                drone("plain", 128),
            ];
            placed_full(jobs, drones, leases, &fleet(), &[]).0
        };
        for ids in [["vm-2", "heavy-1"], ["heavy-1", "vm-2"]] {
            let mut leases = ids.map(pending).to_vec();
            assert!(place_jobs(&jobs[..2], leases.clone()).is_empty());
            leases.push(pending("plain"));
            assert!(place_jobs(&jobs, leases).is_empty());
        }
        // Both pinned groups can still count the same runner. The ordinary
        // queue cannot count it a third time.
        assert_eq!(place_jobs(&jobs, vec![pending("vm-2")]).len(), 1);
    }

    #[test]
    fn a_labelled_runner_still_holds_its_disk_on_later_ticks() {
        // A 32g runner minted on an earlier tick and not yet running holds 32
        // GiB, not medium's 10: of 69 GiB, 37 are left, room for one more.
        let job32 = |id| job(id, &["borg-ci-medium-pr", "borg-disk-32g"]);
        // Memory and vCPU for four medium leases, so disk is what binds.
        let mut big = drone("big", 69);
        big.mem_mib = 48 * 1024;
        big.vcpu = 16;
        let placed = |lease| placed_with(&[job32(1), job32(2)], vec![big.clone()], vec![lease]);
        let held = |state| {
            placed(active(
                "big",
                &["borg-ci-medium-pr", "borg-disk-32g"],
                state,
            ))
        };
        // Running: what it wrote is in the reading already. Once it wrote all
        // 32 GiB, both new jobs fit in 69; before it wrote any, only one does.
        let mut written = active(
            "big",
            &["borg-ci-medium-pr", "borg-disk-32g"],
            LeaseState::Running,
        );
        written.disk_mib = Some(0);
        assert_eq!(placed(written).len(), 2);
        assert_eq!(held(LeaseState::Running).len(), 1);
        // Pending (an earlier tick's grant, read back from its labels): it
        // still holds 32 GiB, so only one more fits.
        assert_eq!(held(LeaseState::Held).len(), 1);
        assert_eq!(held(LeaseState::Pending).len(), 1);
    }

    #[test]
    fn unlabelled_runners_and_standbys_never_cover_a_disk_job() {
        let job32 = [job(1, &["borg-ci-medium-pr", "borg-disk-32g"])];
        for cover in [
            active("big", &["borg-ci-medium-pr"], LeaseState::Pending),
            active("big", &["borg-ci-medium-deploy"], LeaseState::Standby),
        ] {
            let grants = placed_with(&job32, vec![drone("big", 69)], vec![cover.clone()]);
            assert_eq!(grants.len(), 1, "{cover:?} covered it: {grants:?}");
            assert!(grants[0].labels.contains(&"borg-disk-32g".to_owned()));
        }
        // An idle runner minted for the same floor does cover it.
        let same = active(
            "big",
            &["borg-ci-medium-pr", "borg-disk-32g"],
            LeaseState::Pending,
        );
        assert!(placed_with(&job32, vec![drone("big", 69)], vec![same]).is_empty());
    }

    #[test]
    fn the_runner_carries_every_disk_label_as_the_job_spells_it() {
        // GitHub matches each label a job names by name, so a runner labelled
        // only `borg-disk-32g` could not take a job asking `borg-disk-032g`.
        let jobs = [job(
            1,
            &["borg-ci-medium-pr", "borg-disk-032g", "BORG-DISK-16G"],
        )];
        let grants = placed(&jobs, vec![drone("small", 20), drone("big", 69)]);
        assert_eq!(grants.len(), 1, "{grants:?}");
        assert_eq!(
            grants[0].drone_id, "big",
            "the largest label sets the floor"
        );
        for l in ["borg-disk-032g", "borg-disk-16g"] {
            assert!(grants[0].labels.contains(&l.to_owned()), "{l}: {grants:?}");
        }
    }

    #[test]
    fn ordinary_medium_jobs_place_as_before() {
        let jobs = [job(1, &["borg-ci-medium-pr"])];
        let grants = placed(&jobs, vec![drone("small", 15)]);
        assert_eq!(grants.len(), 1);
        assert!(!grants[0].labels.iter().any(|l| l.starts_with("borg-disk-")));
    }

    #[test]
    fn disk_labels_parse_strictly() {
        assert_eq!(parse_disk_label("borg-disk-32g"), Some(32));
        assert_eq!(parse_disk_label("BORG-DISK-8G"), Some(8));
        for bad in [
            "borg-disk-0g",
            "borg-disk-g",
            "borg-disk-32",
            "borg-disk--1g",
            "borg-disk-9999g",
        ] {
            assert_eq!(parse_disk_label(bad), None, "{bad}");
        }
    }
}
