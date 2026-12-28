//! What a rollout that supersedes a stalled one tells the hosts the stalled
//! rollout already updated.

use std::collections::BTreeMap;

use super::{DroneView, Phase, RolloutState, same_release};

/// The hosts a superseded rollout left on a build other than `previous` (its
/// target, or a build an earlier supersede already let them keep), each with
/// that build: the new rollout tells them to keep it until they are members
/// ([`RolloutState::released`]). Told `previous` instead, every host the
/// stalled rollout had updated stopped taking work to downgrade, including
/// the only deploy drone (2026-12-04: the 5a200a47 rollout, at 100%, was
/// superseded at 06:12Z and borg-deploy-pve50 took no lease for the next 25
/// minutes while platform-api publishes and promotions queued).
///
/// A member that had not updated yet keeps the build it runs too. Telling it
/// the target dropped its entry, so the next supersede sent it back to
/// `previous` (2026-12-27: borg-deploy-pve50, on 67477c65 and told 297aa41f,
/// drained to go back five releases).
// formal: begin borg_rollout_supersede/Supersede.Kept
pub(super) fn superseded_builds(
    old: Option<&RolloutState>,
    previous: &str,
    drones: &[DroneView],
) -> BTreeMap<String, String> {
    let Some(old) = old.filter(|o| matches!(o.phase, Phase::Canary | Phase::Wave)) else {
        return BTreeMap::new();
    };
    drones
        .iter()
        .filter_map(|d| {
            let version = d.version.as_deref()?;
            let kept = same_release(version, &old.target)
                || old.released.get(&d.name).is_some_and(|v| v == version)
                || old.members.contains(&d.name);
            (kept && !same_release(version, previous)).then(|| (d.name.clone(), version.to_owned()))
        })
        .collect()
}
// formal: end borg_rollout_supersede/Supersede.Kept

#[cfg(test)]
mod tests {
    use super::super::tests::{NEW, OLD, promoted_to_wave, set_version, settings};
    use super::super::{Phase, advance, desired_for, previous_for};

    #[test]
    fn a_supersede_keeps_a_member_that_had_not_updated_yet_on_its_build() {
        // 2026-12-27: borg-deploy-pve50 ran the build of one superseded
        // rollout, was told the next, and was still busy when a third came.
        // It was told `previous` and drained to downgrade.
        let s = settings();
        let (mut f, st) = promoted_to_wave();
        set_version(&mut f, &["l2"], NEW, 200);
        let limit = 140 + 100 + 2400 + 1;
        let a = advance(limit, &s, OLD, "3.0.0", Some(st), &f, &[], &[]);
        assert_eq!(desired_for(&a.state, "l2"), NEW);
        // A wave tells l2, which holds a job and stays on its build.
        let mut told = a.state;
        told.members.push("l2".to_owned());
        told.released.remove("l2");
        assert_eq!(desired_for(&told, "l2"), "3.0.0");
        let b = advance(limit + 2000, &s, OLD, "4.0.0", Some(told), &f, &[], &[]);
        assert_eq!(b.state.target, "4.0.0");
        assert!(!b.state.members.iter().any(|m| m == "l2"), "{:?}", b.state);
        assert_eq!(desired_for(&b.state, "l2"), NEW);
    }

    #[test]
    fn a_supersede_keeps_hosts_on_the_build_the_stalled_rollout_gave_them() {
        // 2026-12-04: superseding the 5a200a47 rollout told every host it had
        // updated to go back to `previous`, so they stopped taking work to
        // downgrade, the only deploy drone among them.
        let s = settings();
        let (mut f, st) = promoted_to_wave();
        // A wave also updated l2 before the rollout stalled.
        set_version(&mut f, &["l2"], NEW, 200);
        let limit = 140 + 100 + 2400 + 1;
        let prev = previous_for("3.0.0", Some(&st), &f).unwrap();
        assert_eq!(prev, OLD);
        let a = advance(limit, &s, &prev, "3.0.0", Some(st), &f, &[], &[]);
        assert_eq!(a.state.phase, Phase::Canary);
        for d in &f {
            let told = desired_for(&a.state, &d.name);
            if a.state.members.contains(&d.name) {
                assert_eq!(told, "3.0.0", "{}", d.name);
            } else {
                assert_eq!(
                    Some(told),
                    d.version.as_deref(),
                    "{} is told to change builds",
                    d.name
                );
            }
        }
        // l2 is no canary of the new rollout and keeps the stalled target.
        assert!(!a.state.members.iter().any(|m| m == "l2"), "{:?}", a.state);
        assert_eq!(desired_for(&a.state, "l2"), NEW);
        assert_eq!(desired_for(&a.state, "l3"), OLD);
        // A second supersede still keeps them on that build.
        let b = advance(
            limit + 2000,
            &s,
            &prev,
            "4.0.0",
            Some(a.state),
            &f,
            &[],
            &[],
        );
        for d in f.iter().filter(|d| !b.state.members.contains(&d.name)) {
            assert_eq!(
                Some(desired_for(&b.state, &d.name)),
                d.version.as_deref(),
                "{}",
                d.name
            );
        }
    }
}
