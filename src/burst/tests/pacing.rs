//! Pacing the day's dollars (`burst.pacing`).

use serde_json::json;

use super::*;

const DAY: i64 = 86_400;

/// 24 USD a day for the shared pools (1 USD per drone-hour each), 80%
/// released at 00:00 UTC, four hours covered.
fn paced() -> BurstSettings {
    pools_with(|v| {
        v["budget"]["max_estimated_usd_per_day"] = json!(24.0);
        v["budget"]["max_estimated_usd_per_month"] = json!(500.0);
        v["budget"]["drone_hours_per_day"] = json!(100);
        v["budget"]["drone_hours_per_month"] = json!(1000);
        v["budget"]["reserve_hours"] = json!(1);
        v["pools"][0]["hourly_cost_usd"] = json!(1.0);
        v["pacing"] = json!({"front_share": 0.8, "cover_hours": 4});
    })
    .unwrap()
}

/// The plan `at` seconds into a day on which shared drones ran `hours` in all
/// and are gone, and `running` more are up since a minute ago.
fn plan_at(c: &BurstSettings, at: i64, hours: i64, running: usize) -> Plan {
    let now = T0 - T0.rem_euclid(DAY) + at;
    let mut vms = Vec::new();
    // In stretches of eight hours: spend stops counting at the maximum run time.
    for (i, from) in (0..hours).step_by(8).enumerate() {
        let start = now - at + from * 3600;
        let mut past = vm(&format!("gcp-burst-past{i}"), "us-central1-a", start);
        past.enrolled_at = Some(start);
        past.ended_at = Some(start + (hours - from).min(8) * 3600);
        vms.push(past);
    }
    let mut drones = Vec::new();
    for i in 0..running {
        let mut v = vm(&format!("gcp-burst-{i}"), "us-central1-a", now - 60);
        v.enrolled_at = Some(now);
        drones.push(drone(&v.drone, true, 1));
        vms.push(v);
    }
    let need = [unmet(Class::Heavy, Scope::Pr, 60)];
    let mut st = BurstState::default();
    st.demand_since.insert("shared".to_owned(), now - 3600);
    run(c, &mut st, now, &need, &drones, &vms)
}

fn creates(p: &Plan) -> usize {
    p.actions
        .iter()
        .filter(|a| matches!(a, Action::Create { .. }))
        .count()
}

#[test]
fn a_drone_is_created_only_when_the_release_covers_it() {
    // At 10:00 the release covers 24 * (0.8 + 0.2 * 14/24) = 22 USD by 14:00.
    // Nine spent and four more hours fit.
    let mut c = paced();
    let at = 10 * 3600;
    assert_eq!(creates(&plan_at(&c, at, 9, 0)), 1);
    // At twice the rate 18 are spent and the four hours would make 26.
    c.pools.as_mut().unwrap()[0].hourly_cost_usd = 2.0;
    let p = plan_at(&c, at, 9, 0);
    assert_eq!(p.pools[0].outcome, "paced", "{}", p.pools[0].reason);
    assert_eq!(creates(&p), 0);
    // First come, first served would have created it.
    c.pacing = None;
    assert_eq!(creates(&plan_at(&c, at, 9, 0)), 1);
}

#[test]
fn pacing_never_drains_a_running_drone() {
    // 16 USD are spent by 16:00 and 23.2 are out by 20:00: one drone's four
    // hours fit, two drones' do not, though the cap would allow an hour.
    let p = plan_at(&paced(), 16 * 3600, 16, 1);
    assert_eq!(p.pools[0].outcome, "paced", "{}", p.pools[0].reason);
    assert!(drained(&p).is_empty(), "{:?}", p.actions);
}

#[test]
fn the_whole_line_is_released_before_the_day_ends() {
    let mut c = paced();
    c.pools.as_mut().unwrap()[0].hourly_cost_usd = 2.0;
    // 22 of 24 USD spent with 30 minutes left: one more drone costs 1 USD
    // today, though not the 4 USD that `reserve_hours` asks at other times.
    let at = DAY - 1800;
    assert_eq!(creates(&plan_at(&c, at, 11, 0)), 1);
    // The cap itself still holds.
    let p = plan_at(&c, at, 12, 0);
    assert_eq!((creates(&p), p.pools[0].outcome), (0, "over_budget"));
}

/// Request age is not proof of termination: provisioning can be delayed,
/// the VM can restart, and shutdown can take longer. Charge a retiring live
/// drone for the same full pacing horizon as its replacement.
#[test]
fn a_retiring_live_drone_requires_whole_horizon_pacing() {
    let c = paced();
    let now = T0 - T0.rem_euclid(DAY) + 10 * 3600;
    let plan = |earlier_hours: i64, remaining_from_request: i64, ended: bool| {
        let start = now - (c.gce.max_run_secs - remaining_from_request);
        let mut old = vm("gcp-burst-old", "us-central1-a", start);
        old.enrolled_at = Some(start + 600); // Delayed enrollment is not a runtime deadline.
        old.ended_at = ended.then_some(now);
        let mut past = vm("gcp-burst-past", "us-central1-a", now - 10 * 3600);
        past.enrolled_at = Some(now - 10 * 3600);
        past.ended_at = Some(now - (10 - earlier_hours) * 3600);
        let drones = if ended {
            vec![]
        } else {
            vec![drone("gcp-burst-old", true, 1)]
        };
        let need = [unmet(Class::Heavy, Scope::Pr, 60)];
        let mut st = BurstState::default();
        st.demand_since.insert("shared".to_owned(), now - 3600);
        run(&c, &mut st, now, &need, &drones, &[old, past])
    };
    // 16 spent, 22 released by 14:00. Two live drones for four hours
    // would cost 24. No credit from nearing the modeled request deadline.
    let p = plan(6, 1800, false);
    assert_eq!(
        (creates(&p), p.pools[0].outcome),
        (0, "paced"),
        "{}",
        p.pools[0].reason
    );
    // Still permits replacement when the whole horizon fits.
    assert_eq!(creates(&plan(3, 1800, false)), 1);
    // A recorded end removes the old VM from modeled live pacing, not its spend.
    assert_eq!(creates(&plan(6, 1800, true)), 1);
}

#[test]
fn pacing_values_are_checked() {
    let with = |front: f64, cover: f64| {
        pools_with(|v| {
            v["budget"]["max_estimated_usd_per_day"] = json!(24.0);
            v["budget"]["max_estimated_usd_per_month"] = json!(500.0);
            v["pacing"] = json!({"front_share": front, "cover_hours": cover});
        })
    };
    assert!(with(0.8, 4.0).is_ok());
    assert!(with(1.0, 24.0).is_ok());
    for (front, cover) in [(0.0, 4.0), (1.1, 4.0), (0.8, 0.0), (0.8, 25.0)] {
        assert!(with(front, cover).is_err(), "{front} {cover}");
    }
    let no_dollars = pools_with(|v| {
        for key in ["max_estimated_usd_per_day", "max_estimated_usd_per_month"] {
            v["budget"].as_object_mut().unwrap().remove(key);
        }
        v["pacing"] = json!({"front_share": 0.8, "cover_hours": 4});
    });
    let why = no_dollars.unwrap_err();
    assert!(why.contains("pacing needs"), "{why}");
}
