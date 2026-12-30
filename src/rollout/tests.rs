#[test]
fn build_metadata_is_ignored_unless_the_target_names_a_build() {
    use super::same_release;
    assert!(same_release("0.1.0+abcdef123456", "0.1.0"));
    assert!(same_release("0.1.0", "0.1.0"));
    assert!(!same_release("0.2.0+abcdef123456", "0.1.0"));
    assert!(same_release("0.1.0+abcdef123456", "0.1.0+abcdef123456"));
    assert!(!same_release("0.1.0+000000000000", "0.1.0+abcdef123456"));
    assert!(!same_release("0.1.0", "0.1.0+abcdef123456"));
}

use super::*;

pub(super) const NEW: &str = "2.0.0";
pub(super) const OLD: &str = "1.0.0";

pub(super) fn settings() -> RolloutSettings {
    RolloutSettings {
        previous_version: Some(OLD.into()),
        canary_jobs: 3,
        wave_jobs: 4,
        soak_secs: 100,
        update_timeout_secs: 60,
        min_baseline_jobs: 4,
        ..RolloutSettings::default()
    }
}

#[test]
fn a_drone_that_takes_no_leases_is_never_the_canary() {
    let s = settings();
    let fleet = [
        DroneView {
            runs_jobs: false,
            ..drone("a-dev-desktop", "linux", "0.1.0+old", 0)
        },
        drone("b", "linux", "0.1.0+old", 0),
    ];
    let a = advance(10, &s, "0.1.0+old", "0.1.0+new", None, &fleet, &[], &[]);
    assert_eq!(a.state.canaries, ["b"]);
    // With only a reclaim-only drone there is no canary yet.
    let a = advance(
        10,
        &s,
        "0.1.0+old",
        "0.1.0+new",
        None,
        &fleet[..1],
        &[],
        &[],
    );
    assert!(a.state.canaries.is_empty());
    assert!(a.waiting.is_some());
}

fn drone(name: &str, os: &str, version: &str, since: i64) -> DroneView {
    DroneView {
        trust: Trust::Shared,
        runs_jobs: true,
        burst: false,
        name: name.into(),
        os: os.into(),
        fresh: true,
        queen_blind: false,
        held: false,
        maintenance: false,
        has_active_leases: false,
        drain_eta_secs: 0,
        version: Some(version.into()),
        version_since: Some(since),
        slots: BTreeMap::new(),
        in_service: true,
        labels: BTreeSet::new(),
    }
}

fn job(drone: &str, at: i64, kind: OutcomeKind) -> Outcome {
    Outcome {
        drone: drone.into(),
        lease_id: format!("{drone}-{at}"),
        repo: "o/r".into(),
        run_id: u64::try_from(at).unwrap_or(0),
        job_name: "j".into(),
        finished_at: at,
        kind,
    }
}

/// Fleet: linux l1..l3, macos m1, m2, all on OLD.
fn fleet() -> Vec<DroneView> {
    vec![
        drone("l1", "linux", OLD, 0),
        drone("l2", "linux", OLD, 0),
        drone("l3", "linux", OLD, 0),
        drone("m1", "macos", OLD, 0),
        drone("m2", "macos", OLD, 0),
    ]
}

fn step(now: i64, st: Option<RolloutState>, fleet: &[DroneView], jobs: &[Outcome]) -> Advance {
    advance(now, &settings(), OLD, NEW, st, fleet, jobs, &[])
}

pub(super) fn set_version(fleet: &mut [DroneView], names: &[&str], version: &str, since: i64) {
    for d in fleet
        .iter_mut()
        .filter(|d| names.contains(&d.name.as_str()))
    {
        d.version = Some(version.into());
        d.version_since = Some(since);
    }
}

#[test]
fn the_first_pass_picks_one_canary_per_os_and_tells_only_them() {
    let a = step(100, None, &fleet(), &[]);
    assert_eq!(a.state.canaries, ["l1", "m1"]);
    assert_eq!(a.state.phase, Phase::Canary);
    assert_eq!(desired_for(&a.state, "l1"), NEW);
    assert_eq!(desired_for(&a.state, "m1"), NEW);
    assert_eq!(desired_for(&a.state, "l2"), OLD);
    assert!(a.events[0].contains("started"));
    // Waiting for the canaries to update.
    assert!(a.waiting.as_deref().unwrap().contains("update"));
}

#[test]
fn without_a_macos_host_the_canary_stage_waits_and_keeps_the_linux_pick() {
    let f: Vec<DroneView> = fleet().into_iter().filter(|d| d.os == "linux").collect();
    let a = step(100, None, &f, &[]);
    assert!(a.waiting.as_deref().unwrap().contains("macos"));
    assert_eq!(a.state.canaries, ["l1"]);
    // Later a macOS host appears: the stage proceeds with the same Linux pick.
    let b = step(110, Some(a.state), &fleet(), &[]);
    assert_eq!(b.state.canaries, ["l1", "m1"]);
}

#[test]
fn canaries_promote_to_the_first_wave_only_after_enough_successful_jobs_on_each() {
    let mut f = fleet();
    let a = step(100, None, &f, &[]);
    set_version(&mut f, &["l1", "m1"], NEW, 105);
    // Two successes on l1, none on m1: not enough.
    let mut jobs: Vec<Outcome> = (0..3)
        .map(|i| job("l1", 110 + i, OutcomeKind::Ok))
        .collect();
    jobs.push(job("m1", 120, OutcomeKind::Ok));
    let b = step(130, Some(a.state), &f, &jobs);
    assert_eq!(b.state.phase, Phase::Canary);
    assert!(b.waiting.as_deref().unwrap().contains("observing canaries"));
    // Jobs from before the drone got the new version do not count.
    jobs.push(job("m1", 50, OutcomeKind::Ok));
    jobs.push(job("m1", 51, OutcomeKind::Ok));
    let c = step(131, Some(b.state.clone()), &f, &jobs);
    assert_eq!(c.state.phase, Phase::Canary);
    jobs.push(job("m1", 121, OutcomeKind::Ok));
    jobs.push(job("m1", 122, OutcomeKind::Ok));
    let d = step(140, Some(b.state), &f, &jobs);
    assert_eq!(d.state.phase, Phase::Wave);
    assert_eq!(d.state.wave, 0);
    // 25% of 5 eligible drones, rounded up: 2 drones, the two canaries.
    assert_eq!(d.state.members, ["l1", "m1"]);
}

pub(super) fn promoted_to_wave() -> (Vec<DroneView>, RolloutState) {
    let mut f = fleet();
    let a = step(100, None, &f, &[]);
    set_version(&mut f, &["l1", "m1"], NEW, 105);
    let jobs: Vec<Outcome> = ["l1", "m1"]
        .iter()
        .flat_map(|d| (0..3).map(move |i| job(d, 110 + i, OutcomeKind::Ok)))
        .collect();
    let b = step(140, Some(a.state), &f, &jobs);
    assert_eq!(b.state.phase, Phase::Wave);
    (f, b.state)
}

#[test]
fn waves_need_a_soak_and_jobs_then_grow_the_set_and_finally_complete() {
    let (mut f, st) = promoted_to_wave();
    let jobs: Vec<Outcome> = (0..6)
        .map(|i| job("l1", 150 + i, OutcomeKind::Ok))
        .collect();
    // Soak (100s from 140) not over yet.
    let a = step(200, Some(st.clone()), &f, &jobs);
    assert_eq!(a.state.wave, 0);
    assert!(a.waiting.as_deref().unwrap().contains("soaking"));
    // Soaked and enough jobs: wave 2 (50% of 5 = 3 drones).
    let b = step(241, Some(st), &f, &jobs);
    assert_eq!((b.state.phase, b.state.wave), (Phase::Wave, 1));
    assert_eq!(b.state.members, ["l1", "m1", "l2"]);
    assert_eq!(desired_for(&b.state, "l2"), NEW);
    assert_eq!(desired_for(&b.state, "l3"), OLD);
    // Wave 3 is 100%: everyone is told.
    set_version(&mut f, &["l2"], NEW, 250);
    let jobs2: Vec<Outcome> = (0..6)
        .map(|i| job("l2", 260 + i, OutcomeKind::Ok))
        .collect();
    let c = step(400, Some(b.state), &f, &jobs2);
    assert_eq!((c.state.phase, c.state.wave), (Phase::Wave, 2));
    assert_eq!(c.state.members.len(), 5);
    // After the last wave soaks and passes: complete, new drones included.
    set_version(&mut f, &["l3", "m2"], NEW, 410);
    let jobs3: Vec<Outcome> = (0..6)
        .map(|i| job("l3", 420 + i, OutcomeKind::Ok))
        .collect();
    let d = step(520, Some(c.state), &f, &jobs3);
    assert_eq!(d.state.phase, Phase::Complete);
    assert_eq!(desired_for(&d.state, "brand-new"), NEW);
}

#[test]
fn a_host_failure_spike_on_the_new_version_halts_and_rolls_everyone_back() {
    let (f, st) = promoted_to_wave();
    let mut jobs: Vec<Outcome> = (0..4)
        .map(|i| job("l1", 150 + i, OutcomeKind::Ok))
        .collect();
    jobs.extend((0..3).map(|i| job("m1", 150 + i, OutcomeKind::HostFailure)));
    let a = step(160, Some(st), &f, &jobs);
    assert_eq!(a.state.phase, Phase::Halted);
    assert!(
        a.state
            .halted_reason
            .as_deref()
            .unwrap()
            .contains("host_failures")
    );
    assert_eq!(desired_for(&a.state, "l1"), OLD);
    assert_eq!(desired_for(&a.state, "l3"), OLD);
    assert!(a.events.last().unwrap().contains("HALTED"));
    // A halted rollout stays halted, whatever happens next.
    let b = step(10_000, Some(a.state.clone()), &f, &[]);
    assert_eq!(b.state, a.state);
}

#[test]
fn a_told_member_still_on_the_old_version_is_not_judged_as_the_new_one() {
    let (mut f, st) = promoted_to_wave();
    let ok: Vec<Outcome> = (0..6)
        .map(|i| job("l1", 150 + i, OutcomeKind::Ok))
        .collect();
    let b = step(241, Some(st), &f, &ok);
    assert_eq!(b.state.members, ["l1", "m1", "l2"]);
    // l2 is told but still drains on OLD, which it has run since 0, and
    // its jobs on OLD fail (its own workload, a bad day): no halt.
    let mut jobs = ok.clone();
    jobs.extend((0..8).map(|i| job("l2", 100 + i * 10, OutcomeKind::Other)));
    jobs.extend((0..4).map(|i| job("l3", 245 + i, OutcomeKind::Ok)));
    f.iter_mut()
        .find(|d| d.name == "l2")
        .unwrap()
        .has_active_leases = true;
    let c = step(250, Some(b.state.clone()), &f, &jobs);
    assert_eq!(c.state.phase, Phase::Wave, "{:?}", c.state.halted_reason);
    assert_eq!(c.new_group.jobs, 6, "only l1's jobs on NEW count");
    // Once l2 runs NEW, its failures on NEW do count.
    f.iter_mut()
        .find(|d| d.name == "l2")
        .unwrap()
        .has_active_leases = false;
    set_version(&mut f, &["l2"], NEW, 255);
    jobs.extend((0..8).map(|i| job("l2", 260 + i, OutcomeKind::Other)));
    let d = step(270, Some(b.state), &f, &jobs);
    assert_eq!(d.state.phase, Phase::Halted);
    assert!(
        d.state
            .halted_reason
            .as_deref()
            .unwrap()
            .contains("success_rate")
    );
}

#[test]
fn the_control_group_makes_the_comparison_fair() {
    // The whole fleet is failing equally (a bad day, not a bad version):
    // the new version is no worse than the control, so it is not halted.
    let (f, st) = promoted_to_wave();
    let mut jobs = Vec::new();
    for d in ["l1", "m1", "l2", "l3", "m2"] {
        jobs.push(job(d, 150, OutcomeKind::Ok));
        jobs.push(job(d, 151, OutcomeKind::Ok));
        jobs.push(job(d, 152, OutcomeKind::Other));
        jobs.push(job(d, 153, OutcomeKind::Other));
    }
    let a = step(160, Some(st.clone()), &f, &jobs);
    assert_eq!(a.state.phase, Phase::Wave);
    // The same failures only on the new version do halt it (success drop).
    let mut jobs: Vec<Outcome> = Vec::new();
    for d in ["l1", "m1"] {
        jobs.extend((0..4).map(|i| job(d, 150 + i, OutcomeKind::Other)));
    }
    for d in ["l2", "l3", "m2"] {
        jobs.extend((0..4).map(|i| job(d, 150 + i, OutcomeKind::Ok)));
    }
    let b = step(160, Some(st), &f, &jobs);
    assert_eq!(b.state.phase, Phase::Halted);
    assert!(
        b.state
            .halted_reason
            .as_deref()
            .unwrap()
            .contains("success_rate")
    );
}

fn named(drone: &str, at: i64, name: &str, kind: OutcomeKind) -> Outcome {
    Outcome {
        job_name: name.into(),
        ..job(drone, at, kind)
    }
}

#[test]
fn a_canary_that_draws_red_main_jobs_is_judged_job_for_job() {
    // 2026-12-03: the canary drew main's red UI shards (every lease exited
    // 0) while the control ran mostly other, passing work. Raw rates put
    // the canary at 400 permille against 946 and halted the rollout; job
    // for job, the red shard fails on both and the canary is no worse.
    let mut f = fleet();
    let a = step(100, None, &f, &[]);
    assert_eq!(a.state.canaries, ["l1", "m1"]);
    set_version(&mut f, &["l1", "m1"], NEW, 105);
    let mut jobs = Vec::new();
    for (i, d) in ["l1", "m1"].into_iter().enumerate() {
        let at = 110 + i64::try_from(i).unwrap() * 20;
        jobs.extend((0..6).map(|k| named(d, at + k, "ui-e2e", OutcomeKind::Other)));
        jobs.extend((0..4).map(|k| named(d, at + 10 + k, "lint", OutcomeKind::Ok)));
    }
    for d in ["l2", "l3", "m2"] {
        jobs.extend((0..20).map(|k| named(d, 110 + k, "other", OutcomeKind::Ok)));
        jobs.extend((0..2).map(|k| named(d, 140 + k, "ui-e2e", OutcomeKind::Other)));
        jobs.extend((0..3).map(|k| named(d, 145 + k, "lint", OutcomeKind::Ok)));
    }
    let b = step(160, Some(a.state.clone()), &f, &jobs);
    assert_ne!(b.state.phase, Phase::Halted, "{:?}", b.state.halted_reason);

    // The same mix where the canaries also fail a job the control passes
    // still halts: lint fails only on the new version.
    let jobs: Vec<Outcome> = jobs
        .into_iter()
        .map(|o| {
            if (o.drone == "l1" || o.drone == "m1") && o.job_name == "lint" {
                Outcome {
                    kind: OutcomeKind::Other,
                    ..o
                }
            } else {
                o
            }
        })
        .collect();
    let c = step(160, Some(a.state), &f, &jobs);
    assert_eq!(c.state.phase, Phase::Halted);
    assert!(
        c.state
            .halted_reason
            .as_deref()
            .unwrap()
            .contains("success_rate"),
        "{:?}",
        c.state.halted_reason
    );
}

#[test]
fn one_clean_canary_cannot_vouch_for_a_failing_one() {
    let mut f = fleet();
    let a = step(100, None, &f, &[]);
    set_version(&mut f, &["l1", "m1"], NEW, 105);
    let mut jobs: Vec<Outcome> = (0..8)
        .map(|i| job("l1", 110 + i, OutcomeKind::Ok))
        .collect();
    // m1: 3 host failures out of 3 jobs; aggregate 3/11 = 272 permille.
    jobs.extend((0..3).map(|i| job("m1", 110 + i, OutcomeKind::HostFailure)));
    let b = step(130, Some(a.state), &f, &jobs);
    assert_eq!(b.state.phase, Phase::Halted);
    assert!(
        b.state.halted_reason.as_deref().unwrap().contains("m1"),
        "{:?}",
        b.state.halted_reason
    );
}

#[test]
fn a_canary_that_never_updates_or_goes_silent_halts_after_the_timeout() {
    let f = fleet();
    let a = step(100, None, &f, &[]);
    // Within the timeout (60s): wait.
    let b = step(150, Some(a.state.clone()), &f, &[]);
    assert_eq!(b.state.phase, Phase::Canary);
    assert!(b.waiting.as_deref().unwrap().contains("update"));
    // Past it: halt.
    let c = step(170, Some(a.state.clone()), &f, &[]);
    assert_eq!(c.state.phase, Phase::Halted);
    assert!(
        c.state
            .halted_reason
            .as_deref()
            .unwrap()
            .contains("did not report")
    );
    // A quarantined canary halts immediately.
    let mut g = fleet();
    set_version(&mut g, &["l1", "m1"], NEW, 105);
    g[0].held = true;
    let d = step(110, Some(a.state), &g, &[]);
    assert_eq!(d.state.phase, Phase::Halted);
    assert!(
        d.state
            .halted_reason
            .as_deref()
            .unwrap()
            .contains("quarantined")
    );
}

fn set_maintenance(fleet: &mut [DroneView], name: &str) {
    for d in fleet.iter_mut().filter(|d| d.name == name) {
        d.held = true;
        d.maintenance = true;
    }
}

#[test]
fn a_canary_taken_out_for_maintenance_is_replaced_not_judged() {
    let mut f = fleet();
    let a = step(100, None, &f, &[]);
    assert_eq!(a.state.canaries, ["l1", "m1"]);
    set_version(&mut f, &["l1", "m1"], NEW, 105);
    set_maintenance(&mut f, "l1");
    let b = step(110, Some(a.state), &f, &[]);
    assert_eq!(b.state.phase, Phase::Canary, "{:?}", b.state.halted_reason);
    // Replaced in place by the next Linux host; the macOS canary stays.
    assert_eq!(b.state.canaries, ["l2", "m1"]);
    assert_eq!(b.state.members, ["l2", "m1"]);
    assert!(
        b.events.iter().any(|e| e.contains("l1 is in maintenance")),
        "{:?}",
        b.events
    );
    assert_eq!(desired_for(&b.state, "l1"), OLD);
    assert_eq!(desired_for(&b.state, "l2"), NEW);
    // A health quarantine on the target still halts.
    let mut g = f.clone();
    set_version(&mut g, &["l2"], NEW, 115);
    g.iter_mut()
        .filter(|d| d.name == "l2")
        .for_each(|d| d.held = true);
    let c = step(120, Some(b.state), &g, &[]);
    assert_eq!(c.state.phase, Phase::Halted);
    assert!(
        c.state
            .halted_reason
            .as_deref()
            .unwrap()
            .contains("l2 is quarantined")
    );
}

#[test]
fn a_canary_in_maintenance_with_no_replacement_holds_the_stage() {
    let mut f: Vec<DroneView> = fleet()
        .into_iter()
        .filter(|d| d.name == "l1" || d.os == "macos")
        .collect();
    let a = step(100, None, &f, &[]);
    set_version(&mut f, &["l1", "m1"], NEW, 105);
    set_maintenance(&mut f, "l1");
    // Long past the update timeout: still waiting, never halted. The
    // other canary has work, so it is not replaced as idle.
    let jobs = [job("m1", 10_000, OutcomeKind::Ok)];
    let b = step(100 + 10_000, Some(a.state), &f, &jobs);
    assert_eq!(b.state.phase, Phase::Canary, "{:?}", b.state.halted_reason);
    assert_eq!(b.state.canaries, ["l1", "m1"]);
    assert!(
        b.waiting
            .as_deref()
            .unwrap()
            .contains("l1 is in maintenance")
    );
}

/// A Linux-only fleet and the settings for it.
fn linux_only() -> (RolloutSettings, Vec<DroneView>) {
    let s = RolloutSettings {
        canary_oses: vec!["linux".into()],
        ..settings()
    };
    let f = fleet().into_iter().filter(|d| d.os == "linux").collect();
    (s, f)
}

fn burst(name: &str) -> DroneView {
    DroneView {
        burst: true,
        ..drone(name, "linux", OLD, 0)
    }
}

#[test]
fn a_burst_drone_is_never_chosen_as_a_canary() {
    let (s, mut f) = linux_only();
    // It sorts before every owned host and is the only one taking leases
    // (the owned hosts were just told to roll back).
    f.insert(0, burst("a-burst"));
    for d in f.iter_mut().filter(|d| !d.burst) {
        d.runs_jobs = false;
    }
    let a = advance(100, &s, OLD, NEW, None, &f, &[], &[]);
    assert!(a.state.canaries.is_empty(), "{:?}", a.state.canaries);
    assert!(a.waiting.as_deref().unwrap().contains("fresh linux host"));
    // Once an owned host takes leases again it is the canary.
    for d in f.iter_mut().filter(|d| d.name == "l2") {
        d.runs_jobs = true;
    }
    let b = advance(160, &s, OLD, NEW, Some(a.state), &f, &[], &[]);
    assert_eq!(b.state.canaries, ["l2"]);
    assert_eq!(desired_for(&b.state, "a-burst"), OLD);
}

#[test]
fn a_burst_canary_an_older_queen_chose_is_replaced_by_an_owned_host() {
    let (s, mut f) = linux_only();
    f.push(burst("gcp-burst-1"));
    let st = RolloutState {
        canaries: vec!["gcp-burst-1".into()],
        members: vec!["gcp-burst-1".into()],
        ..advance(100, &s, OLD, NEW, None, &f, &[], &[]).state
    };
    let a = advance(110, &s, OLD, NEW, Some(st), &f, &[], &[]);
    assert_eq!(a.state.canaries, ["l1"]);
    assert_eq!(a.state.members, ["l1"]);
    assert!(
        a.events
            .iter()
            .any(|e| e.contains("gcp-burst-1 is a burst drone")),
        "{:?}",
        a.events
    );
}

#[test]
fn a_canary_that_left_the_fleet_is_replaced_at_once() {
    let (s, f) = linux_only();
    let a = advance(100, &s, OLD, NEW, None, &f, &[], &[]);
    assert_eq!(a.state.canaries, ["l1"]);
    // The drone was removed: the queen has no row for it any more.
    let rest: Vec<DroneView> = f.iter().filter(|d| d.name != "l1").cloned().collect();
    let b = advance(160, &s, OLD, NEW, Some(a.state), &rest, &[], &[]);
    assert_eq!(b.state.phase, Phase::Canary);
    assert_eq!(b.state.canaries, ["l2"]);
    assert_eq!(b.state.members, ["l2"]);
    assert!(
        b.events.iter().any(|e| e.contains("l1 left the fleet")),
        "{:?}",
        b.events
    );
}

#[test]
fn a_canary_that_went_silent_before_updating_is_replaced_unless_the_queen_is_blind() {
    let (s, mut f) = linux_only();
    let a = advance(100, &s, OLD, NEW, None, &f, &[], &[]);
    f[0].fresh = false;
    // A queen that just restarted learns nothing from the silence.
    let mut blind = f.clone();
    blind[0].queen_blind = true;
    let b = advance(160, &s, OLD, NEW, Some(a.state.clone()), &blind, &[], &[]);
    assert_eq!(b.state.canaries, ["l1"]);
    let c = advance(160, &s, OLD, NEW, Some(a.state), &f, &[], &[]);
    assert_eq!(c.state.canaries, ["l2"]);
    assert!(
        c.events.iter().any(|e| e.contains("l1 went silent")),
        "{:?}",
        c.events
    );
}

#[test]
fn a_canary_that_is_gone_with_no_replacement_waits_then_halts() {
    let (s, f) = linux_only();
    let a = advance(100, &s, OLD, NEW, None, &f[..1], &[], &[]);
    assert_eq!(a.state.canaries, ["l1"]);
    let limit = 100 + secs(s.canary_idle_timeout_secs);
    let b = advance(limit, &s, OLD, NEW, Some(a.state), &[], &[], &[]);
    assert_eq!(b.state.phase, Phase::Canary, "{:?}", b.state.halted_reason);
    let why = b.waiting.clone().unwrap();
    assert!(why.contains("l1 left the fleet"), "{why}");
    // The gate says so instead of reporting every told drone healthy.
    assert_eq!(b.checks[0].detail, why);
    let c = advance(limit + 1, &s, OLD, NEW, Some(b.state), &[], &[], &[]);
    assert_eq!(c.state.phase, Phase::Halted);
    let reason = c.state.halted_reason.unwrap();
    assert!(reason.contains("l1 left the fleet"), "{reason}");
}

#[test]
fn a_canary_that_gets_no_jobs_is_replaced_by_the_next_host_and_then_the_rollout_halts() {
    let (s, mut f) = linux_only();
    let idle = secs(s.canary_idle_timeout_secs);
    let a = advance(100, &s, OLD, NEW, None, &f, &[], &[]);
    assert_eq!(a.state.canaries, ["l1"]);
    set_version(&mut f, &["l1"], NEW, 150);
    // Within the bound it waits for jobs.
    let b = advance(150 + idle, &s, OLD, NEW, Some(a.state), &f, &[], &[]);
    assert_eq!(b.state.canaries, ["l1"]);
    assert!(b.waiting.as_deref().unwrap().contains("observing canaries"));
    // Past it the next host takes over and the stage clock restarts.
    let t1 = 151 + idle;
    let c = advance(t1, &s, OLD, NEW, Some(b.state), &f, &[], &[]);
    assert_eq!(c.state.phase, Phase::Canary, "{:?}", c.state.halted_reason);
    assert_eq!(c.state.canaries, ["l2"]);
    assert_eq!(c.state.members, ["l2"]);
    assert_eq!(c.state.stage_started_at, t1);
    assert!(
        c.events.iter().any(|e| e.contains("l1 finished no job")),
        "{:?}",
        c.events
    );
    // l1 was told the previous version again and runs it.
    assert_eq!(desired_for(&c.state, "l1"), OLD);
    set_version(&mut f, &["l1"], OLD, t1 + 10);
    // Each later canary gets the same bound from when it got the target;
    // an earlier host is never tried again.
    set_version(&mut f, &["l2"], NEW, t1 + 20);
    let t2 = t1 + 21 + idle;
    let d = advance(t2, &s, OLD, NEW, Some(c.state), &f, &[], &[]);
    assert_eq!(d.state.canaries, ["l3"]);
    set_version(&mut f, &["l2"], OLD, t2 + 10);
    set_version(&mut f, &["l3"], NEW, t2 + 20);
    let e = advance(t2 + 20 + idle, &s, OLD, NEW, Some(d.state), &f, &[], &[]);
    assert_eq!(e.state.phase, Phase::Canary, "{:?}", e.state.halted_reason);
    let h = advance(t2 + 21 + idle, &s, OLD, NEW, Some(e.state), &f, &[], &[]);
    assert_eq!(h.state.phase, Phase::Halted);
    let reason = h.state.halted_reason.unwrap();
    assert!(
        reason.contains("l3 finished no job") && reason.contains("no other linux host"),
        "{reason}"
    );
}

#[test]
fn a_canary_with_work_is_not_idle() {
    let (s, mut f) = linux_only();
    let idle = secs(s.canary_idle_timeout_secs);
    let a = advance(100, &s, OLD, NEW, None, &f, &[], &[]);
    set_version(&mut f, &["l1"], NEW, 150);
    // A job that runs longer than the bound: the canary holds a lease.
    set_busy(&mut f, "l1", true);
    let b = advance(151 + idle, &s, OLD, NEW, Some(a.state), &f, &[], &[]);
    assert_eq!(b.state.canaries, ["l1"]);
    // It finished: the bound runs from the newest finished job.
    set_busy(&mut f, "l1", false);
    let done = 200 + idle;
    let jobs = [job("l1", done, OutcomeKind::Ok)];
    let c = advance(done + idle, &s, OLD, NEW, Some(b.state), &f, &jobs, &[]);
    assert_eq!(c.state.canaries, ["l1"]);
    let d = advance(done + idle + 1, &s, OLD, NEW, Some(c.state), &f, &jobs, &[]);
    assert_eq!(d.state.canaries, ["l2"]);
}

#[test]
fn a_newer_build_supersedes_a_canary_stage_that_only_swaps_canaries() {
    let (s, mut f) = linux_only();
    let s = RolloutSettings {
        // Shorter than the supersede delay, so a swap lands before it.
        canary_idle_timeout_secs: 300,
        ..s
    };
    let a = advance(100, &s, OLD, NEW, None, &f, &[], &[]);
    set_version(&mut f, &["l1"], NEW, 150);
    let b = advance(451, &s, OLD, NEW, Some(a.state), &f, &[], &[]);
    assert_eq!(b.state.canaries, ["l2"]);
    assert_eq!((b.state.started_at, b.state.stage_started_at), (100, 451));
    // Soak 100 plus the supersede delay, from the start of the rollout.
    let limit = 100 + 100 + secs(s.supersede_stalled_after_secs);
    assert_eq!(
        settled_target("3.0.0".into(), Some(&b.state), limit, &s),
        NEW
    );
    assert_eq!(
        settled_target("3.0.0".into(), Some(&b.state), limit + 1, &s),
        "3.0.0"
    );
    let c = advance(limit + 1, &s, OLD, "3.0.0", Some(b.state), &f, &[], &[]);
    assert_eq!(c.state.phase, Phase::Canary);
    assert!(
        c.events[0].contains("2.0.0 superseded by 3.0.0 in its canary stage"),
        "{:?}",
        c.events
    );
}

#[test]
fn a_wave_member_in_maintenance_is_skipped_until_released() {
    let (mut f, st) = promoted_to_wave();
    let jobs: Vec<Outcome> = (0..6)
        .map(|i| job("l1", 150 + i, OutcomeKind::Ok))
        .collect();
    let b = step(241, Some(st), &f, &jobs);
    assert_eq!(b.state.members, ["l1", "m1", "l2"]);
    // l2 never updates (it is in maintenance), far past the update timeout.
    set_maintenance(&mut f, "l2");
    let c = step(241 + 10_000, Some(b.state.clone()), &f, &jobs);
    assert_ne!(c.state.phase, Phase::Halted, "{:?}", c.state.halted_reason);
    assert!(
        c.state.members.contains(&"l2".to_owned()),
        "still told the target"
    );
}

#[test]
fn one_failed_job_does_not_halt_a_canary_but_a_failing_sample_does() {
    let mut f = fleet();
    let a = step(100, None, &f, &[]);
    set_version(&mut f, &["l1", "m1"], NEW, 105);
    // Control: other drones mostly succeed since the stage began.
    let mut jobs: Vec<Outcome> = (0..8)
        .map(|i| job("l2", 106 + i, OutcomeKind::Ok))
        .collect();
    jobs.push(job("l1", 110, OutcomeKind::Other));
    let b = step(120, Some(a.state.clone()), &f, &jobs);
    assert_ne!(b.state.phase, Phase::Halted, "{:?}", b.state.halted_reason);
    // Four failures on l1 (the minimum sample) still halt.
    jobs.extend((0..3).map(|i| job("l1", 111 + i, OutcomeKind::Other)));
    let c = step(130, Some(a.state), &f, &jobs);
    assert_eq!(c.state.phase, Phase::Halted, "{:?}", c.checks);
}

#[test]
fn silent_drones_are_neither_told_nor_waited_for() {
    let (mut f, st) = promoted_to_wave();
    // "a-gone" sorts first, so a wave would pick it before l2.
    let mut gone = drone("a-gone", "linux", OLD, 0);
    gone.fresh = false;
    f.push(gone);
    let jobs: Vec<Outcome> = (0..6)
        .map(|i| job("l1", 150 + i, OutcomeKind::Ok))
        .collect();
    // Wave 2 is 50% of the 5 fresh drones: 3, and never the silent one.
    let b = step(241, Some(st), &f, &jobs);
    assert_eq!((b.state.phase, b.state.wave), (Phase::Wave, 1));
    assert_eq!(b.state.members, ["l1", "m1", "l2"]);
    // A member told, then silent without ever reporting the target, is
    // skipped rather than halting the rollout past the update timeout.
    let mut told = b.state.clone();
    told.members.push("a-gone".into());
    let mut updated = f.clone();
    set_version(&mut updated, &["l2"], NEW, 250);
    let c = step(241 + 1000, Some(told), &updated, &jobs);
    assert_ne!(c.state.phase, Phase::Halted, "{:?}", c.state.halted_reason);
    // One that reported the target and then went silent still halts.
    let mut quiet = f.clone();
    set_version(&mut quiet, &["l2"], NEW, 250);
    quiet
        .iter_mut()
        .filter(|d| d.name == "l2")
        .for_each(|d| d.fresh = false);
    let d = step(241 + 1000, Some(b.state), &quiet, &jobs);
    assert_eq!(d.state.phase, Phase::Halted);
}

#[test]
fn canaries_come_from_shared_drones_before_deploy_only_ones() {
    let mut fleet = fleet();
    let mut deploy = drone("a-deploy", "linux", OLD, 0);
    deploy.trust = Trust::DeployOnly;
    fleet.push(deploy.clone());
    let a = step(1000, None, &fleet, &[]);
    assert!(
        a.state.canaries.iter().all(|c| c != "a-deploy"),
        "{:?}",
        a.state.canaries
    );
    // With nothing shared left, a deploy-only drone still serves.
    let a = step(1000, None, &[deploy], &[]);
    assert_eq!(a.state.canaries, vec!["a-deploy".to_owned()]);
}

#[test]
fn a_rollout_in_flight_keeps_its_target_until_done() {
    let fleet = fleet();
    let canary = step(1000, None, &fleet, &[]).state;
    assert_eq!(canary.phase, Phase::Canary);
    let s = settings();
    let hold = |stored: &RolloutState| settled_target("0.1.0+newer".into(), Some(stored), 1000, &s);
    for phase in [Phase::Canary, Phase::Wave] {
        let active = RolloutState {
            phase,
            ..canary.clone()
        };
        assert_eq!(hold(&active), active.target);
    }
    for phase in [Phase::Complete, Phase::Halted] {
        let done = RolloutState {
            phase,
            ..canary.clone()
        };
        assert_eq!(hold(&done), "0.1.0+newer");
    }
    assert_eq!(settled_target("x".into(), None, 1000, &s), "x");
}

#[test]
fn a_new_target_starts_a_fresh_rollout_even_after_a_halt() {
    let f = fleet();
    let a = step(100, None, &f, &[]);
    let halted = step(500, Some(a.state), &f, &[]);
    assert_eq!(halted.state.phase, Phase::Halted);
    let b = advance(
        600,
        &settings(),
        OLD,
        "3.0.0",
        Some(halted.state),
        &f,
        &[],
        &[],
    );
    assert_eq!(
        (b.state.phase, b.state.target.as_str()),
        (Phase::Canary, "3.0.0")
    );
}

fn set_busy(fleet: &mut [DroneView], name: &str, busy: bool) {
    for d in fleet.iter_mut().filter(|d| d.name == name) {
        d.has_active_leases = busy;
    }
}

#[test]
fn a_draining_wave_member_does_not_hold_the_wave_and_is_cordoned_after_the_drain_timeout() {
    let (mut f, st) = promoted_to_wave();
    let ok: Vec<Outcome> = (0..6)
        .map(|i| job("l1", 150 + i, OutcomeKind::Ok))
        .collect();
    let b = step(241, Some(st), &f, &ok);
    assert_eq!(b.state.members, ["l1", "m1", "l2"]);
    // l2 is told but always busy on OLD (a deploy drone).
    set_busy(&mut f, "l2", true);
    let c = step(250, Some(b.state), &f, &ok);
    assert_eq!(c.state.drain_started_at.get("l2"), Some(&250));
    assert!(c.state.cordoned.is_empty(), "inside the drain timeout");
    assert!(!cordoned(&c.state, "l2"));
    // Past the drain timeout (900s) it is cordoned, and never halted,
    // while l1 on NEW keeps running jobs.
    let ok: Vec<Outcome> = ok
        .iter()
        .cloned()
        .chain((0..6).map(|i| job("l1", 300 + i, OutcomeKind::Ok)))
        .collect();
    let d = step(250 + 901, Some(c.state), &f, &ok);
    assert_ne!(d.state.phase, Phase::Halted, "{:?}", d.state.halted_reason);
    assert_eq!(d.state.cordoned, ["l2"]);
    assert!(cordoned(&d.state, "l2"));
    assert!(!cordoned(&d.state, "l1"));
    // The members on NEW satisfied the wave meanwhile: it promoted to 100%.
    assert_eq!((d.state.phase, d.state.wave), (Phase::Wave, 2));
    let detail = &d.checks[0].detail;
    assert!(detail.contains("l2 (cordoned)"), "{detail}");
    // It drains and updates: no longer draining or cordoned.
    set_busy(&mut f, "l2", false);
    set_version(&mut f, &["l2"], NEW, 1200);
    let e = step(1210, Some(d.state), &f, &ok);
    assert!(e.state.drain_started_at.is_empty());
    assert!(e.state.cordoned.is_empty());
}

#[test]
fn a_soaked_wave_promotes_past_a_member_that_never_goes_idle() {
    // The stall seen live: the wave soaked, the updated members ran
    // enough jobs, and one member was always busy. It used to wait for
    // that member forever; it now promotes.
    let (mut f, st) = promoted_to_wave();
    let ok: Vec<Outcome> = (0..6)
        .map(|i| job("l1", 150 + i, OutcomeKind::Ok))
        .collect();
    let b = step(241, Some(st), &f, &ok);
    set_busy(&mut f, "l2", true);
    let more: Vec<Outcome> = ok
        .iter()
        .cloned()
        .chain((0..6).map(|i| job("m1", 250 + i, OutcomeKind::Ok)))
        .collect();
    let c = step(241 + 101, Some(b.state), &f, &more);
    assert_eq!((c.state.phase, c.state.wave), (Phase::Wave, 2));
    assert_eq!(c.waiting, None);
}

#[test]
fn a_draining_canary_still_holds_the_canary_stage_and_is_cordoned_after_the_timeout() {
    let mut f = fleet();
    let a = step(100, None, &f, &[]);
    set_busy(&mut f, "l1", true);
    set_version(&mut f, &["m1"], NEW, 105);
    let jobs: Vec<Outcome> = (0..3)
        .map(|i| job("m1", 110 + i, OutcomeKind::Ok))
        .collect();
    let b = step(200, Some(a.state), &f, &jobs);
    assert_eq!(b.state.phase, Phase::Canary);
    assert!(b.waiting.as_deref().unwrap().contains("l1 to drain"));
    assert!(b.state.cordoned.is_empty());
    let c = step(200 + 901, Some(b.state), &f, &jobs);
    assert_eq!(c.state.phase, Phase::Canary, "{:?}", c.state.halted_reason);
    assert_eq!(c.state.cordoned, ["l1"]);
    assert!(c.waiting.as_deref().unwrap().contains("l1 (cordoned)"));
    // A halt or completion lifts every cordon.
    let halted = RolloutState {
        phase: Phase::Halted,
        ..c.state.clone()
    };
    assert!(!cordoned(&halted, "l1"));
    let d = step(2000, Some(halted), &f, &jobs);
    assert!(d.state.cordoned.is_empty());
}

#[test]
fn a_chosen_canary_is_cordoned_on_time_while_another_os_has_no_host() {
    // Linux canary chosen and always busy; no macOS host at all.
    let mut f: Vec<DroneView> = fleet().into_iter().filter(|d| d.os == "linux").collect();
    // Every Linux host is busy, so the first by name is the canary.
    for name in ["l1", "l2", "l3"] {
        set_busy(&mut f, name, true);
    }
    let a = step(100, None, &f, &[]);
    assert_eq!(a.state.canaries, ["l1"]);
    assert!(a.waiting.as_deref().unwrap().contains("macos"));
    assert_eq!(a.state.drain_started_at.get("l1"), Some(&100));
    assert!(a.state.cordoned.is_empty());
    let b = step(100 + 901, Some(a.state), &f, &[]);
    assert_eq!(b.state.phase, Phase::Canary);
    assert!(b.waiting.as_deref().unwrap().contains("macos"));
    assert_eq!(b.state.cordoned, ["l1"]);
    assert!(cordoned(&b.state, "l1"));
    // Once it drains the cordon lifts, and the stage still waits.
    set_busy(&mut f, "l1", false);
    let c = step(1100, Some(b.state), &f, &[]);
    assert!(c.state.cordoned.is_empty() && c.state.drain_started_at.is_empty());
    assert_eq!(c.state.phase, Phase::Canary);
}

#[test]
fn a_newer_build_supersedes_only_a_stalled_rollout() {
    let s = settings();
    let (_, st) = promoted_to_wave();
    // The wave started at 140; soak 100 plus the supersede delay.
    let d = RolloutSettings::default();
    assert_eq!(
        d.soak_secs + d.supersede_stalled_after_secs,
        45 * 60,
        "a shorter soak does not let merges restart a rollout sooner"
    );
    let limit = 140 + 100 + 2400;
    assert_eq!(settled_target("3.0.0".into(), Some(&st), limit, &s), NEW);
    assert_eq!(
        settled_target("3.0.0".into(), Some(&st), limit + 1, &s),
        "3.0.0"
    );
    // The superseding pass starts a fresh canary from the stalled
    // rollout's previous version and says what it replaced.
    let prev = previous_for("3.0.0", Some(&st), &fleet()).unwrap();
    assert_eq!(prev, OLD);
    let a = advance(limit + 1, &s, &prev, "3.0.0", Some(st), &fleet(), &[], &[]);
    assert_eq!(a.state.phase, Phase::Canary);
    assert!(
        a.events[0].contains("2.0.0 superseded by 3.0.0 in its wave stage"),
        "{:?}",
        a.events
    );
    assert!(a.state.cordoned.is_empty() && a.state.drain_started_at.is_empty());
}

#[test]
fn the_pass_is_deterministic_and_settings_validate() {
    let f = fleet();
    assert_eq!(step(100, None, &f, &[]), step(100, None, &f, &[]));
    assert!(RolloutSettings::default().validate().is_ok());
    for bad in [
        RolloutSettings {
            waves_pct: vec![],
            ..RolloutSettings::default()
        },
        RolloutSettings {
            waves_pct: vec![50, 25, 100],
            ..RolloutSettings::default()
        },
        RolloutSettings {
            waves_pct: vec![25, 50],
            ..RolloutSettings::default()
        },
        RolloutSettings {
            canary_oses: vec![],
            ..RolloutSettings::default()
        },
        RolloutSettings {
            canary_jobs: 0,
            ..RolloutSettings::default()
        },
        RolloutSettings {
            drain_timeout_secs: 0,
            ..RolloutSettings::default()
        },
        RolloutSettings {
            canary_stuck_secs: 0,
            ..RolloutSettings::default()
        },
    ] {
        assert!(bad.validate().is_err());
    }
}

#[test]
fn previous_comes_from_the_rollout_history_then_the_fleet() {
    let fleet = [
        drone("a", "linux", "0.1.0+old", 0),
        drone("b", "linux", "0.1.0+old", 0),
        drone("c", "linux", "0.1.0+other", 0),
        drone("d", "linux", "0.1.0+new", 0),
        DroneView {
            fresh: false,
            ..drone("e", "linux", "0.1.0+stale", 0)
        },
    ];
    // No history: what most fresh drones run, never the target itself.
    assert_eq!(
        previous_for("0.1.0+new", None, &fleet).as_deref(),
        Some("0.1.0+old")
    );
    assert_eq!(previous_for("0.1.0+new", None, &fleet[3..]), None);
    let state = |target: &str, previous: &str, phase| RolloutState {
        target: target.into(),
        previous: previous.into(),
        phase,
        canaries: vec![],
        members: vec![],
        wave: 0,
        started_at: 0,
        stage_started_at: 0,
        update_started_at: BTreeMap::new(),
        drain_started_at: BTreeMap::new(),
        cordoned: Vec::new(),
        canary_replacements: Default::default(),
        canary_idle_tried: Vec::new(),
        released: Default::default(),
        deferred: Default::default(),
        halted_reason: None,
    };
    // The same rollout keeps the previous it started with, whatever the
    // fleet runs now.
    let running = state("0.1.0+new", "0.1.0+first", Phase::Wave);
    assert_eq!(
        previous_for("0.1.0+new", Some(&running), &fleet).as_deref(),
        Some("0.1.0+first")
    );
    // A new target starts from a completed rollout's target, or from a
    // halted one's previous (where it rolled the fleet back to).
    let done = state("0.1.0+mid", "0.1.0+first", Phase::Complete);
    assert_eq!(
        previous_for("0.1.0+new", Some(&done), &fleet).as_deref(),
        Some("0.1.0+mid")
    );
    let halted = state("0.1.0+mid", "0.1.0+first", Phase::Halted);
    assert_eq!(
        previous_for("0.1.0+new", Some(&halted), &fleet).as_deref(),
        Some("0.1.0+first")
    );
}

#[test]
fn a_drone_told_in_the_last_wave_is_checked_before_the_rollout_completes() {
    let (mut f, st) = promoted_to_wave();
    let jobs: Vec<Outcome> = (0..6)
        .map(|i| job("l1", 150 + i, OutcomeKind::Ok))
        .collect();
    let b = step(241, Some(st), &f, &jobs);
    set_version(&mut f, &["l2"], NEW, 250);
    let jobs2: Vec<Outcome> = (0..6)
        .map(|i| job("l2", 260 + i, OutcomeKind::Ok))
        .collect();
    let c = step(400, Some(b.state), &f, &jobs2);
    assert_eq!((c.state.phase, c.state.wave), (Phase::Wave, 2));
    set_version(&mut f, &["l3", "m2"], NEW, 410);
    // A drone joins on the old version as the last wave would complete:
    // it is told, and the wave waits to check it before completing.
    f.push(drone("l4", "linux", OLD, 0));
    let jobs3: Vec<Outcome> = (0..6)
        .map(|i| job("l3", 420 + i, OutcomeKind::Ok))
        .collect();
    let d = step(520, Some(c.state), &f, &jobs3);
    assert_eq!(d.state.phase, Phase::Wave);
    assert!(d.state.members.iter().any(|m| m == "l4"));
    assert!(
        d.waiting.as_deref().unwrap().contains("just told"),
        "{:?}",
        d.waiting
    );
    // Once it runs the target, the rollout completes.
    set_version(&mut f, &["l4"], NEW, 525);
    let e = step(530, Some(d.state), &f, &jobs3);
    assert_eq!(e.state.phase, Phase::Complete);
}

#[test]
fn telling_a_drone_already_out_of_service_takes_nothing_more_out() {
    // pve-a is still updating, so the capacity rule applies. borg-heavy-1
    // is not accepting work: its heavy slots are already out of service,
    // so telling it adds none and it is told; borg-heavy-2 then waits.
    let f = morning_fleet();
    let s = RolloutSettings {
        canary_oses: vec!["linux".into()],
        ..settings()
    };
    let a = advance(1000, &s, OLD, NEW, Some(last_wave(1000)), &f, &[], &[]);
    assert_eq!(told_heavy(&a.state, &f), ["borg-heavy-1"]);
}

/// The shared fleet on 2026-11-20 as the rollout saw it, with the slots
/// each drone holds when empty: borg-main-1 holds half the heavy slots and
/// borg-heavy-1 is not accepting work.
fn morning_fleet() -> Vec<DroneView> {
    let with = |name: &str, heavy: u32, medium: u32, light: u32| {
        let mut d = drone(name, "linux", OLD, 0);
        d.slots = [
            (Class::Heavy, heavy),
            (Class::Medium, medium),
            (Class::Light, light),
        ]
        .into_iter()
        .filter(|&(_, n)| n > 0)
        .collect();
        d
    };
    let mut idle = with("borg-heavy-1", 2, 4, 8);
    idle.runs_jobs = false;
    idle.in_service = false;
    vec![
        idle,
        with("borg-heavy-2", 2, 4, 8),
        with("borg-main-1", 5, 14, 32),
        with("gha-heavy", 1, 3, 8),
        with("pve-a", 0, 0, 3),
        with("pve-b", 0, 0, 3),
        with("pve-c", 0, 0, 3),
    ]
}

/// The last wave (100%) just started, with only `pve-a` told so far.
fn last_wave(at: i64) -> RolloutState {
    RolloutState {
        target: NEW.into(),
        previous: OLD.into(),
        phase: Phase::Wave,
        canaries: vec!["pve-a".into()],
        members: vec!["pve-a".into()],
        wave: 2,
        started_at: 0,
        stage_started_at: at,
        update_started_at: BTreeMap::new(),
        drain_started_at: BTreeMap::new(),
        cordoned: Vec::new(),
        canary_replacements: Default::default(),
        canary_idle_tried: Vec::new(),
        released: Default::default(),
        deferred: Default::default(),
        halted_reason: None,
    }
}

fn told_heavy(st: &RolloutState, fleet: &[DroneView]) -> Vec<String> {
    fleet
        .iter()
        .filter(|d| st.members.contains(&d.name) && d.slots.contains_key(&Class::Heavy))
        .filter(|d| d.version.as_deref() != Some(NEW))
        .map(|d| d.name.clone())
        .collect()
}

#[test]
fn a_wave_never_drains_the_last_busy_drone_of_a_scope() {
    // 12/05: borg-deploy-pve50, the only deploy-trusted drone, was told
    // while it held a long lease; every deploy job queued 70 minutes.
    let mut f = morning_fleet();
    set_version(&mut f, &["pve-a"], NEW, 0);
    let mut deploy = drone("borg-deploy", "linux", OLD, 0);
    deploy.trust = Trust::Deploy;
    deploy.has_active_leases = true;
    deploy.slots = [(Class::Heavy, 1), (Class::Medium, 2), (Class::Light, 4)].into();
    f.push(deploy);
    let s = RolloutSettings {
        canary_oses: vec!["linux".into()],
        ..settings()
    };
    let a = advance(1000, &s, OLD, NEW, Some(last_wave(1000)), &f, &[], &[]);
    assert!(!a.state.members.contains(&"borg-deploy".to_owned()));
    let why = a.waiting.as_deref().unwrap();
    assert!(
        why.contains("borg-deploy waits: it is the last drone in service"),
        "{why}"
    );

    // Another deploy drone in service (a GCP deploy-only drone) frees it.
    let mut gcp = burst("gcp-deploy-1");
    gcp.trust = Trust::DeployOnly;
    gcp.slots = [(Class::Heavy, 1), (Class::Medium, 3), (Class::Light, 3)].into();
    set_version(std::slice::from_mut(&mut gcp), &["gcp-deploy-1"], NEW, 0);
    let mut g = f.clone();
    g.push(gcp);
    let b = advance(1000, &s, OLD, NEW, Some(last_wave(1000)), &g, &[], &[]);
    assert!(
        b.state.members.contains(&"borg-deploy".to_owned()),
        "{:?}",
        b.waiting
    );

    // So does going idle: an idle drone updates at once.
    let last = f.len() - 1;
    f[last].has_active_leases = false;
    let c = advance(1000, &s, OLD, NEW, Some(last_wave(1000)), &f, &[], &[]);
    assert!(
        c.state.members.contains(&"borg-deploy".to_owned()),
        "{:?}",
        c.waiting
    );
}

#[test]
fn a_wave_never_drains_the_last_drone_carrying_a_label() {
    // 12/07: GCP deploy drones counted as another home for pve50's deploy
    // work, but only pve50 carries cgroup-host-ns, which the Dex gate and the
    // promotion smoke ask for. The wave cordoned it behind a finalizer that
    // waited on a gate only pve50 could run.
    let mut f = morning_fleet();
    set_version(&mut f, &["pve-a"], NEW, 0);
    let mut deploy = drone("borg-deploy", "linux", OLD, 0);
    deploy.trust = Trust::Deploy;
    deploy.has_active_leases = true;
    deploy.slots = [(Class::Medium, 2), (Class::Light, 4)].into();
    deploy.labels = ["cgroup-host-ns".to_owned()].into();
    f.push(deploy);
    let s = RolloutSettings {
        canary_oses: vec!["linux".into()],
        ..settings()
    };
    let gcp = |labels: &[&str]| {
        let mut g = burst("gcp-deploy-1");
        g.trust = Trust::DeployOnly;
        g.slots = [(Class::Medium, 3), (Class::Light, 3)].into();
        g.labels = labels.iter().map(|l| (*l).to_owned()).collect();
        set_version(std::slice::from_mut(&mut g), &["gcp-deploy-1"], NEW, 0);
        g
    };

    // A deploy drone without the label does not free it.
    let mut g = f.clone();
    g.push(gcp(&["gcp-usc1"]));
    let a = advance(1000, &s, OLD, NEW, Some(last_wave(1000)), &g, &[], &[]);
    assert!(!a.state.members.contains(&"borg-deploy".to_owned()));
    let why = a.waiting.as_deref().unwrap();
    assert!(
        why.contains("borg-deploy waits: it is the last drone in service"),
        "{why}"
    );

    // Nor does a shared drone that carries it: it runs main and pull request
    // work, never deploy work. 12/26: the shared burst pool carried the label,
    // so pve50 was cordoned behind a promotion that waited on a smoke test
    // only pve50 could run.
    let mut g = f.clone();
    let mut shared = gcp(&["cgroup-host-ns"]);
    shared.name = "gcp-shared-1".to_owned();
    shared.trust = Trust::Shared;
    g.push(shared);
    g.push(gcp(&["gcp-usc1"]));
    let a = advance(1000, &s, OLD, NEW, Some(last_wave(1000)), &g, &[], &[]);
    assert!(!a.state.members.contains(&"borg-deploy".to_owned()));
    let why = a.waiting.as_deref().unwrap();
    assert!(why.contains("carrying cgroup-host-ns"), "{why}");

    // One that carries it (and more) does.
    let mut g = f.clone();
    g.push(gcp(&["cgroup-host-ns", "gcp-usc1"]));
    let b = advance(1000, &s, OLD, NEW, Some(last_wave(1000)), &g, &[], &[]);
    assert!(
        b.state.members.contains(&"borg-deploy".to_owned()),
        "{:?}",
        b.waiting
    );
}

#[test]
fn a_wave_tells_heavy_capable_drones_one_at_a_time() {
    let mut f = morning_fleet();
    set_version(&mut f, &["pve-a"], NEW, 0);
    let s = RolloutSettings {
        canary_oses: vec!["linux".into()],
        ..settings()
    };
    let a = advance(1000, &s, OLD, NEW, Some(last_wave(1000)), &f, &[], &[]);
    // One drone is always allowed; the small ones fit the light budget;
    // no second heavy-capable drone goes out while borg-heavy-1 updates.
    assert_eq!(a.state.members, ["pve-a", "borg-heavy-1", "pve-b", "pve-c"]);
    assert_eq!(told_heavy(&a.state, &f), ["borg-heavy-1"]);
    let why = a.waiting.as_deref().unwrap();
    assert!(why.contains("capacity out of service"), "{why}");

    // Once they run the target, the next heavy-capable drone is told,
    // and only it.
    set_version(&mut f, &["borg-heavy-1", "pve-b", "pve-c"], NEW, 1010);
    let b = advance(1020, &s, OLD, NEW, Some(a.state), &f, &[], &[]);
    assert_eq!(told_heavy(&b.state, &f), ["borg-heavy-2"]);
    // The wave cannot complete until every drone is told.
    assert_eq!(b.state.phase, Phase::Wave);
}

#[test]
fn aged_queues_hold_back_drones_that_run_their_class_for_a_bounded_time() {
    let mut f = morning_fleet();
    set_version(&mut f, &["pve-a"], NEW, 0);
    // Busy drones: telling one would drain work.
    for d in &mut f {
        d.has_active_leases = true;
    }
    let s = RolloutSettings {
        canary_oses: vec!["linux".into()],
        ..settings()
    };
    let heavy_queue = [QueueAge {
        class: Class::Heavy,
        scope: crate::classes::Scope::Main,
        oldest_age_secs: 4877,
    }];
    let a = advance(
        1000,
        &s,
        OLD,
        NEW,
        Some(last_wave(1000)),
        &f,
        &[],
        &heavy_queue,
    );
    // Only drones that cannot run heavy work are told.
    assert_eq!(a.state.members, ["pve-a", "pve-b", "pve-c"]);
    assert!(
        a.waiting
            .as_deref()
            .unwrap()
            .contains("heavy jobs have queued")
    );
    // The pause lasts at most max_pause_secs into the stage.
    let late = 1000 + secs(s.max_pause_secs) + 1;
    let b = advance(
        late,
        &s,
        OLD,
        NEW,
        Some(last_wave(1000)),
        &f,
        &[],
        &heavy_queue,
    );
    assert_eq!(told_heavy(&b.state, &f), ["borg-heavy-1"]);
}

#[test]
fn an_idle_drone_updates_through_a_backlog_pause() {
    // 2026-11-27: wave 0 waited behind 600 s light queues while idle
    // drones could have updated without draining anything.
    let mut f = morning_fleet();
    set_version(&mut f, &["pve-a"], NEW, 0);
    for d in &mut f {
        d.has_active_leases = d.name != "borg-heavy-1";
    }
    let s = RolloutSettings {
        canary_oses: vec!["linux".into()],
        ..settings()
    };
    let heavy_queue = [QueueAge {
        class: Class::Heavy,
        scope: crate::classes::Scope::Main,
        oldest_age_secs: 4877,
    }];
    let a = advance(
        1000,
        &s,
        OLD,
        NEW,
        Some(last_wave(1000)),
        &f,
        &[],
        &heavy_queue,
    );
    // borg-heavy-1 holds no lease, so the heavy backlog does not hold it;
    // busy borg-heavy-2 still waits.
    assert_eq!(told_heavy(&a.state, &f), ["borg-heavy-1"]);
    assert!(
        a.waiting
            .as_deref()
            .unwrap()
            .contains("borg-heavy-2 waits: heavy jobs have queued")
    );
}

#[test]
fn canaries_are_chosen_as_before_whatever_the_queues() {
    let f = morning_fleet();
    let s = RolloutSettings {
        canary_oses: vec!["linux".into()],
        ..settings()
    };
    let heavy_queue = [QueueAge {
        class: Class::Heavy,
        scope: crate::classes::Scope::Main,
        oldest_age_secs: 4877,
    }];
    let a = advance(10, &s, OLD, NEW, None, &f, &[], &heavy_queue);
    assert_eq!(a.state.canaries, ["borg-heavy-2"]);
}

/// `name` holds work expected to go on for `eta` seconds.
fn set_draining(fleet: &mut [DroneView], name: &str, eta: u64) {
    for d in fleet.iter_mut().filter(|d| d.name == name) {
        d.has_active_leases = true;
        d.drain_eta_secs = eta;
    }
}

fn pick(s: &RolloutSettings, fleet: &[DroneView]) -> Vec<String> {
    advance(100, s, OLD, NEW, None, fleet, &[], &[])
        .state
        .canaries
}

#[test]
fn the_canary_is_the_host_that_can_update_soonest() {
    // 2026-12-01: the first Linux host by name held a mutation-testing
    // lease with hours to run, and the rollout waited on it.
    let (s, idle_fleet) = linux_only();
    let mut f = idle_fleet.clone();
    set_draining(&mut f, "l1", 20_000);
    assert_eq!(pick(&s, &f), ["l2"], "an idle host before a busy one");
    // An idle host is chosen whatever the busy one is expected to take:
    // a lease with no estimate is still held work.
    set_busy(&mut f, "l1", true);
    f[0].drain_eta_secs = 0;
    assert_eq!(pick(&s, &f), ["l2"]);
    // All busy: the one whose work ends soonest.
    set_draining(&mut f, "l1", 20_000);
    set_draining(&mut f, "l2", 600);
    set_draining(&mut f, "l3", 300);
    assert_eq!(pick(&s, &f), ["l3"]);
    // Every host draining slowly: still the soonest, so the stage starts.
    set_draining(&mut f, "l2", 9_000);
    set_draining(&mut f, "l3", 5_000);
    assert_eq!(pick(&s, &f), ["l3"]);
    // All idle: by name, as before.
    assert_eq!(pick(&s, &idle_fleet), ["l1"]);
}

#[test]
fn a_shared_host_is_still_chosen_first_unless_it_drains_slowly() {
    let (s, mut f) = linux_only();
    f[0].trust = Trust::DeployOnly;
    // l1 runs deploys only; l2 is busy for a minute: l2 proves more.
    set_draining(&mut f, "l2", 60);
    set_draining(&mut f, "l3", 120);
    assert_eq!(pick(&s, &f), ["l2"]);
    // Past the drain timeout the shared hosts would sit cordoned: the
    // idle deploy-only host is tried first.
    set_draining(&mut f, "l2", s.drain_timeout_secs + 1);
    set_draining(&mut f, "l3", s.drain_timeout_secs + 1);
    assert_eq!(pick(&s, &f), ["l1"]);
    set_draining(&mut f, "l3", s.drain_timeout_secs);
    assert_eq!(pick(&s, &f), ["l3"]);
}

/// l1 is the canary, told at 100, and picked up a long job before it
/// heard: the fleet, and the state at 110 when the queen first sees it
/// draining.
fn canary_on_a_long_lease() -> (RolloutSettings, Vec<DroneView>, RolloutState) {
    let (s, mut f) = linux_only();
    let a = advance(100, &s, OLD, NEW, None, &f, &[], &[]);
    assert_eq!(a.state.canaries, ["l1"]);
    set_draining(&mut f, "l1", 20_000);
    let b = advance(110, &s, OLD, NEW, Some(a.state), &f, &[], &[]);
    assert_eq!(b.state.drain_started_at.get("l1"), Some(&110));
    (s, f, b.state)
}

#[test]
fn a_canary_stuck_on_a_long_lease_is_released_for_a_host_that_is_free() {
    let (s, f, st) = canary_on_a_long_lease();
    let stuck = secs(s.canary_stuck_secs);
    // Cordoned after the drain timeout, and still the canary at the bound.
    let c = advance(110 + stuck, &s, OLD, NEW, Some(st), &f, &[], &[]);
    assert_eq!(c.state.canaries, ["l1"]);
    assert!(cordoned(&c.state, "l1"));
    assert!(c.events.is_empty(), "{:?}", c.events);
    assert!(c.state.canary_replacements.is_empty());
    // Past it l2, which holds nothing, takes its place.
    let t = 111 + stuck;
    let d = advance(t, &s, OLD, NEW, Some(c.state), &f, &[], &[]);
    assert_eq!(d.state.phase, Phase::Canary, "{:?}", d.state.halted_reason);
    assert_eq!(d.state.canaries, ["l2"]);
    assert_eq!(d.state.members, ["l2"]);
    // l1 is released: told the previous version it still runs, no longer
    // cordoned or timed, so it takes work again.
    assert_eq!(desired_for(&d.state, "l1"), OLD);
    assert_eq!(desired_for(&d.state, "l2"), NEW);
    assert!(!cordoned(&d.state, "l1"));
    assert!(d.state.cordoned.is_empty() && d.state.drain_started_at.is_empty());
    // Logged and counted with its reason.
    assert_eq!(d.events.len(), 1, "{:?}", d.events);
    let event = &d.events[0];
    assert!(
        event.contains("canary l1 still holds work 1800s after it began to drain")
            && event.contains("canary for linux: l2")
            && event.contains("reason stuck"),
        "{event}"
    );
    assert_eq!(d.state.canary_replacements.get("stuck"), Some(&1));
    // The rollout's own clock is kept, so a newer build is not put off;
    // the new canary gets a fresh stage.
    assert_eq!((d.state.started_at, d.state.stage_started_at), (100, t));
    // The pass is told what l1 holds and can only stop telling it.
    assert!(f[0].has_active_leases);

    // l2 updates and runs its jobs: the stage passes without l1.
    let mut f = f;
    set_version(&mut f, &["l2"], NEW, t + 10);
    let jobs: Vec<Outcome> = (0..3)
        .map(|i| job("l2", t + 20 + i, OutcomeKind::Ok))
        .collect();
    let e = advance(t + 30, &s, OLD, NEW, Some(d.state), &f, &jobs, &[]);
    assert_eq!(e.state.phase, Phase::Wave, "{:?}", e.waiting);
    assert_eq!(e.state.canary_replacements.get("stuck"), Some(&1));
}

#[test]
fn a_canary_that_drains_in_time_is_not_replaced() {
    let (s, mut f, st) = canary_on_a_long_lease();
    let stuck = secs(s.canary_stuck_secs);
    // Its job ends just inside the bound, and it starts to update.
    let c = advance(110 + stuck, &s, OLD, NEW, Some(st), &f, &[], &[]);
    set_busy(&mut f, "l1", false);
    let d = advance(111 + stuck, &s, OLD, NEW, Some(c.state), &f, &[], &[]);
    assert_eq!(d.state.canaries, ["l1"]);
    assert!(d.state.cordoned.is_empty());
    assert!(d.waiting.as_deref().unwrap().contains("l1 to update"));
    set_version(&mut f, &["l1"], NEW, 120 + stuck);
    let e = advance(130 + stuck, &s, OLD, NEW, Some(d.state), &f, &[], &[]);
    assert_eq!(e.state.canaries, ["l1"]);
    assert!(e.state.canary_replacements.is_empty());
    // A later job it picks up on the target is work, not a stuck drain.
    set_draining(&mut f, "l1", 20_000);
    let late = 130 + 3 * stuck;
    let g = advance(late, &s, OLD, NEW, Some(e.state), &f, &[], &[]);
    assert_eq!(g.state.canaries, ["l1"]);
    assert!(g.events.is_empty(), "{:?}", g.events);
}

#[test]
fn a_stuck_canary_is_kept_unless_another_host_is_free_sooner() {
    let (s, mut f, st) = canary_on_a_long_lease();
    let t = 111 + secs(s.canary_stuck_secs);
    // The other hosts hold work as long as the canary's: nothing to
    // gain. It is waited for, never halted.
    set_draining(&mut f, "l2", 20_000);
    set_draining(&mut f, "l3", 30_000);
    let c = advance(t, &s, OLD, NEW, Some(st.clone()), &f, &[], &[]);
    assert_eq!(c.state.phase, Phase::Canary, "{:?}", c.state.halted_reason);
    assert_eq!(c.state.canaries, ["l1"]);
    assert!(cordoned(&c.state, "l1"));
    let why = c.waiting.clone().unwrap();
    assert!(
        why.contains("canary l1 still holds work")
            && why.contains("no other linux host would be free sooner"),
        "{why}"
    );
    assert!(c.events.is_empty() && c.state.canary_replacements.is_empty());
    let later = advance(t + 50_000, &s, OLD, NEW, Some(c.state), &f, &[], &[]);
    assert_eq!(later.state.phase, Phase::Canary);
    assert_eq!(later.state.canaries, ["l1"]);
    // A host nearly done, but no sooner than the canary itself, is no gain.
    set_draining(&mut f, "l1", 200);
    set_draining(&mut f, "l2", 500);
    let d = advance(t, &s, OLD, NEW, Some(st.clone()), &f, &[], &[]);
    assert_eq!(d.state.canaries, ["l1"]);
    // Any host that ends its work sooner is, however long that is: a
    // six-hour drain gives way to a 16-minute one, past the cordon bound.
    let sixteen_min = 960;
    assert!(sixteen_min > s.drain_timeout_secs);
    set_draining(&mut f, "l1", 6 * 3600);
    set_draining(&mut f, "l2", sixteen_min);
    let e = advance(t, &s, OLD, NEW, Some(st), &f, &[], &[]);
    assert_eq!(e.state.canaries, ["l2"]);
    assert!(!cordoned(&e.state, "l1"));
}

#[test]
fn a_released_canary_on_a_superseded_build_keeps_it_and_stops_draining() {
    use crate::drone::selfupdate::{Plan, plan};
    // A rollout to MID stalled after l1 took it; the rollout to NEW rolls
    // back to OLD. Told OLD, l1 would go on draining to downgrade.
    const MID: &str = "1.5.0";
    let (s, mut f) = linux_only();
    set_version(&mut f, &["l1"], MID, 0);
    let a = advance(100, &s, OLD, NEW, None, &f, &[], &[]);
    assert_eq!(a.state.canaries, ["l1"]);
    set_draining(&mut f, "l1", 20_000);
    let b = advance(110, &s, OLD, NEW, Some(a.state), &f, &[], &[]);
    let t = 111 + secs(s.canary_stuck_secs);
    let c = advance(t, &s, OLD, NEW, Some(b.state), &f, &[], &[]);
    assert_eq!(c.state.canaries, ["l2"]);
    assert_eq!(desired_for(&c.state, "l1"), MID);
    assert_eq!(desired_for(&c.state, "l2"), NEW);
    assert_eq!(desired_for(&c.state, "l3"), OLD);
    // The drone, still holding its job, has nothing to drain for.
    assert_eq!(plan(Some(desired_for(&c.state, "l1")), MID, 1), Plan::Stay);
    assert_eq!(plan(Some(OLD), MID, 1), Plan::FinishJobsFirst);
    // Kept on later passes, while it runs that build.
    let d = advance(t + 10, &s, OLD, NEW, Some(c.state), &f, &[], &[]);
    assert_eq!(desired_for(&d.state, "l1"), MID);
    // A halt rolls it back with everyone.
    let halted = RolloutState {
        phase: Phase::Halted,
        ..d.state.clone()
    };
    assert_eq!(desired_for(&halted, "l1"), OLD);
    let h = advance(t + 20, &s, OLD, NEW, Some(halted), &f, &[], &[]);
    assert!(h.state.released.is_empty());
    // Told the target again (a wave), the target wins.
    let told = RolloutState {
        members: vec!["l2".into(), "l1".into()],
        ..d.state.clone()
    };
    assert_eq!(desired_for(&told, "l1"), NEW);
    let w = advance(t + 20, &s, OLD, NEW, Some(told), &f, &[], &[]);
    assert!(w.state.released.is_empty());
    // Once it runs another build the instruction is gone.
    set_version(&mut f, &["l1"], OLD, t + 15);
    let e = advance(t + 20, &s, OLD, NEW, Some(d.state), &f, &[], &[]);
    assert!(e.state.released.is_empty());
    assert_eq!(desired_for(&e.state, "l1"), OLD);
}

#[test]
fn an_idle_canary_is_followed_by_every_untried_host_whatever_the_stage_began_with() {
    // l1 and l2 are busy when the stage begins, so l3 is the canary. It
    // gets no jobs. The hosts before it by name were never tried.
    let (s, mut f) = linux_only();
    let idle = secs(s.canary_idle_timeout_secs);
    set_draining(&mut f, "l1", 300);
    set_draining(&mut f, "l2", 600);
    let a = advance(100, &s, OLD, NEW, None, &f, &[], &[]);
    assert_eq!(a.state.canaries, ["l3"]);
    set_busy(&mut f, "l1", false);
    set_busy(&mut f, "l2", false);
    set_version(&mut f, &["l3"], NEW, 150);
    let t1 = 151 + idle;
    let b = advance(t1, &s, OLD, NEW, Some(a.state), &f, &[], &[]);
    assert_eq!(b.state.phase, Phase::Canary, "{:?}", b.state.halted_reason);
    assert_eq!(b.state.canaries, ["l1"]);
    assert_eq!(b.state.canary_idle_tried, ["l3"]);
    // l1 then l2 get the same trial; l3 is not tried again, and only
    // then is the fleet exhausted.
    set_version(&mut f, &["l3"], OLD, t1 + 10);
    set_version(&mut f, &["l1"], NEW, t1 + 20);
    let t2 = t1 + 21 + idle;
    let c = advance(t2, &s, OLD, NEW, Some(b.state), &f, &[], &[]);
    assert_eq!(c.state.canaries, ["l2"]);
    set_version(&mut f, &["l1"], OLD, t2 + 10);
    set_version(&mut f, &["l2"], NEW, t2 + 20);
    let t3 = t2 + 21 + idle;
    let d = advance(t3, &s, OLD, NEW, Some(c.state), &f, &[], &[]);
    assert_eq!(d.state.phase, Phase::Halted);
    assert_eq!(d.state.canary_idle_tried, ["l3", "l1", "l2"]);
    let reason = d.state.halted_reason.unwrap();
    assert!(
        reason.contains("l2 finished no job") && reason.contains("no other linux host"),
        "{reason}"
    );
}

#[test]
fn replacements_are_counted_by_reason() {
    let (s, mut f) = linux_only();
    let a = advance(100, &s, OLD, NEW, None, &f, &[], &[]);
    set_maintenance(&mut f, "l1");
    let b = advance(110, &s, OLD, NEW, Some(a.state), &f, &[], &[]);
    assert_eq!(b.state.canaries, ["l2"]);
    // l2 leaves the fleet; l1 is still in maintenance.
    let left = [f[0].clone(), f[2].clone()];
    let c = advance(120, &s, OLD, NEW, Some(b.state), &left, &[], &[]);
    assert_eq!(c.state.canaries, ["l3"]);
    assert!(c.events[0].contains("reason gone"), "{:?}", c.events);
    let counts = &c.state.canary_replacements;
    assert_eq!(counts.get("maintenance"), Some(&1));
    assert_eq!(counts.get("gone"), Some(&1));
    assert!(
        counts
            .keys()
            .all(|k| CANARY_REPLACEMENT_REASONS.contains(&k.as_str()))
    );
    for fault in [
        CanaryFault::Maintenance,
        CanaryFault::Gone,
        CanaryFault::Burst,
        CanaryFault::Silent,
        CanaryFault::Idle,
        CanaryFault::Stuck,
    ] {
        assert!(CANARY_REPLACEMENT_REASONS.contains(&fault.reason()));
    }
    // A new rollout counts from nothing.
    let d = advance(130, &s, OLD, "3.0.0", Some(c.state), &f, &[], &[]);
    assert!(d.state.canary_replacements.is_empty());
}

/// The fleet on 2026-12-30 in small: six drones already on the target, and
/// three busy owned hosts no wave has told: `big` with 8 of the 22 heavy
/// slots, `heavy-1`, and `deploy`, the only deploy-trusted drone.
fn fleet_with_busy_owned_hosts() -> Vec<DroneView> {
    let mut f: Vec<DroneView> = (1..=6)
        .map(|i| {
            let mut d = drone(&format!("s{i}"), "linux", NEW, 0);
            d.slots = [(Class::Heavy, 2), (Class::Medium, 8), (Class::Light, 16)].into();
            d
        })
        .collect();
    let busy = |name: &str, slots: &[(Class, u32)]| {
        let mut d = drone(name, "linux", OLD, 0);
        d.has_active_leases = true;
        d.slots = slots.iter().copied().collect();
        d
    };
    f.push(busy("big", &[(Class::Heavy, 8)]));
    f.push(busy("heavy-1", &[(Class::Heavy, 2)]));
    let mut deploy = busy("deploy", &[(Class::Medium, 2), (Class::Light, 4)]);
    deploy.trust = Trust::Deploy;
    f.push(deploy);
    f
}

/// The last wave, soaked, with `members` told.
fn last_wave_told(members: &[&str]) -> RolloutState {
    let mut st = last_wave(0);
    st.canaries = vec!["s1".into()];
    st.members = members.iter().map(|m| (*m).to_owned()).collect();
    st
}

fn linux_settings() -> RolloutSettings {
    RolloutSettings {
        canary_oses: vec!["linux".into()],
        ..settings()
    }
}

#[test]
fn members_that_left_the_fleet_do_not_make_the_last_wave_told() {
    // 2026-12-30: the last wave had told 12 drones. Two were burst drones
    // since deleted and a third was quarantined for deletion, which left 12
    // drones able to update, three of them never told. 12 names for 12
    // drones read as a wave fully told: the rollout completed and the three,
    // most of the heavy capacity, were told in the same pass.
    let s = linux_settings();
    let mut f = fleet_with_busy_owned_hosts();
    let mut quarantined = burst("gcp-c");
    quarantined.held = true;
    quarantined.maintenance = true;
    set_version(std::slice::from_mut(&mut quarantined), &["gcp-c"], NEW, 0);
    f.push(quarantined);
    // Nine drones can update; nine names are told, three of them no longer
    // among the nine.
    let st = last_wave_told(&[
        "s1", "s2", "s3", "s4", "s5", "s6", "gcp-a", "gcp-b", "gcp-c",
    ]);
    let jobs: Vec<Outcome> = (0..6)
        .map(|i| job("s1", 500 + i, OutcomeKind::Ok))
        .collect();

    let a = advance(1000, &s, OLD, NEW, Some(st), &f, &jobs, &[]);
    assert_eq!(a.state.phase, Phase::Wave, "{:?}", a.events);
    // One drone may always be in flight: the first by name. The next
    // heavy-capable one waits for it, and the last deploy drone for its
    // own work; each says so.
    assert_eq!(desired_for(&a.state, "big"), NEW);
    assert_eq!(desired_for(&a.state, "heavy-1"), OLD);
    assert_eq!(desired_for(&a.state, "deploy"), OLD);
    let why = a.waiting.as_deref().unwrap();
    assert!(
        why.contains("heavy-1 waits: telling it now would take more than 25% of heavy"),
        "{why}"
    );
    assert!(
        why.contains("deploy waits: it is the last drone in service"),
        "{why}"
    );

    // `big` updates: `heavy-1` is told, and checked before anything else.
    set_version(&mut f, &["big"], NEW, 1010);
    set_busy(&mut f, "big", false);
    let b = advance(1020, &s, OLD, NEW, Some(a.state), &f, &jobs, &[]);
    assert_eq!(b.state.phase, Phase::Wave);
    assert_eq!(desired_for(&b.state, "heavy-1"), NEW);
    assert_eq!(desired_for(&b.state, "deploy"), OLD);

    // The last wave does not wait for `deploy`, which waits for its own
    // work: the rollout completes, and `deploy` still keeps its version,
    // with the reason shown. A new drone gets the target.
    let c = advance(1030, &s, OLD, NEW, Some(b.state), &f, &jobs, &[]);
    assert_eq!(c.state.phase, Phase::Complete, "{:?}", c.waiting);
    assert!(c.events.iter().any(|e| e.contains("complete")));
    assert_eq!(desired_for(&c.state, "heavy-1"), NEW);
    assert_eq!(desired_for(&c.state, "deploy"), OLD);
    assert_eq!(desired_for(&c.state, "brand-new"), NEW);
    let why = c.waiting.as_deref().unwrap();
    assert!(
        why.contains("deploy waits: it is the last drone in service"),
        "{why}"
    );

    // Once its work ends it is told: an idle drone updates at once.
    set_busy(&mut f, "deploy", false);
    let d = advance(1040, &s, OLD, NEW, Some(c.state), &f, &jobs, &[]);
    assert_eq!(d.state.phase, Phase::Complete);
    assert_eq!(desired_for(&d.state, "deploy"), NEW);
}

/// A complete rollout whose told drones all run the target.
fn complete_rollout() -> RolloutState {
    let mut st = last_wave_told(&["s1", "s2", "s3", "s4", "s5", "s6"]);
    st.phase = Phase::Complete;
    st
}

/// The six drones on the target and two busy hosts still on the old version,
/// each with 8 of the 28 heavy slots.
fn fleet_with_two_big_hosts() -> Vec<DroneView> {
    let mut f = fleet_with_busy_owned_hosts();
    f.retain(|d| d.name.starts_with('s'));
    for name in ["big-a", "big-b"] {
        let mut d = drone(name, "linux", OLD, 0);
        d.has_active_leases = true;
        d.slots = [(Class::Heavy, 8)].into();
        f.push(d);
    }
    f
}

#[test]
fn a_complete_rollout_tells_the_remaining_drones_within_the_capacity_limit() {
    // Two big hosts no wave told (quarantined or silent while it ran) are
    // back on the old version. Completion told both at once: 16 of 28 heavy
    // slots stopped taking work together.
    let s = linux_settings();
    let mut f = fleet_with_two_big_hosts();
    let a = advance(1000, &s, OLD, NEW, Some(complete_rollout()), &f, &[], &[]);
    assert_eq!(a.state.phase, Phase::Complete);
    assert_eq!(desired_for(&a.state, "big-a"), NEW);
    assert_eq!(desired_for(&a.state, "big-b"), OLD);
    let why = a.waiting.as_deref().unwrap();
    assert!(
        why.contains("big-b waits: telling it now would take more than 25% of heavy"),
        "{why}"
    );
    // The pass is stable while `big-a` drains: nothing more is told.
    let b = advance(1010, &s, OLD, NEW, Some(a.state.clone()), &f, &[], &[]);
    assert_eq!(desired_for(&b.state, "big-b"), OLD);
    // A drone that joins meanwhile is told the target, as before.
    assert_eq!(desired_for(&b.state, "brand-new"), NEW);

    // `big-a` runs the target: `big-b` is told.
    set_version(&mut f, &["big-a"], NEW, 1015);
    set_busy(&mut f, "big-a", false);
    let c = advance(1020, &s, OLD, NEW, Some(b.state), &f, &[], &[]);
    assert_eq!(desired_for(&c.state, "big-b"), NEW);
    set_version(&mut f, &["big-b"], NEW, 1025);
    let d = advance(1030, &s, OLD, NEW, Some(c.state), &f, &[], &[]);
    assert_eq!(d.waiting, None);
    for host in &f {
        assert_eq!(desired_for(&d.state, &host.name), NEW, "{}", host.name);
    }
}

#[test]
fn a_told_drone_that_never_updates_does_not_hold_the_others_back_after_completion() {
    // Nothing halts a complete rollout, so the capacity rule must not wait
    // for good on a drone that cannot update.
    let s = linux_settings();
    for gave_up in [false, true] {
        let mut f = fleet_with_two_big_hosts();
        let a = advance(1000, &s, OLD, NEW, Some(complete_rollout()), &f, &[], &[]);
        assert_eq!(desired_for(&a.state, "big-b"), OLD);
        for d in f.iter_mut().filter(|d| d.name == "big-a") {
            // Either it drained and its updater does nothing, or its updater
            // gave up on this target and it goes on taking work.
            d.has_active_leases = gave_up;
            d.in_service = gave_up;
        }
        let b = advance(1010, &s, OLD, NEW, Some(a.state), &f, &[], &[]);
        assert_eq!(desired_for(&b.state, "big-b"), OLD, "gave_up {gave_up}");
        // Past `update_timeout_secs` (60) it is no longer waited for.
        let c = advance(1080, &s, OLD, NEW, Some(b.state), &f, &[], &[]);
        assert_eq!(desired_for(&c.state, "big-b"), NEW, "gave_up {gave_up}");
        assert_eq!(desired_for(&c.state, "big-a"), NEW);
        let why = c.waiting.as_deref().unwrap();
        assert!(why.contains("big-a was told"), "{why}");
    }
}

#[test]
fn the_next_rollout_leaves_a_drone_the_last_one_had_not_told_on_its_build() {
    // `deploy` was still waiting when the next build arrived. That rollout's
    // previous version is the completed target, which `deploy` never ran:
    // told it, `deploy` would drain at once for a build already replaced.
    let s = linux_settings();
    let f = fleet_with_busy_owned_hosts();
    let mut st = last_wave_told(&["s1", "s2", "s3", "s4", "s5", "s6", "big", "heavy-1"]);
    st.phase = Phase::Complete;
    let a = advance(1000, &s, OLD, NEW, Some(st), &f, &[], &[]);
    assert_eq!(
        a.state.deferred.get("deploy").map(String::as_str),
        Some(OLD)
    );
    let b = advance(1010, &s, NEW, "3.0.0", Some(a.state), &f, &[], &[]);
    assert_eq!(b.state.phase, Phase::Canary);
    assert!(b.state.deferred.is_empty());
    assert_eq!(desired_for(&b.state, "deploy"), OLD);
    // A halt still rolls every drone back.
    let mut halted = b.state;
    halted.phase = Phase::Halted;
    assert_eq!(desired_for(&halted, "deploy"), NEW);
}
