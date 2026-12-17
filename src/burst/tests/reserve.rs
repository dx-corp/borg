//! Pool reserves under the shared line.

use super::*;

#[test]
fn a_spent_pool_reserve_still_keeps_running_light_drones_to_the_end_of_the_day() {
    use serde_json::json;

    // 2026-12-14: the light pool spent its 40 USD reserve early in the day, so
    // the reserve held nothing back; at 22:51Z the shared line was reached and
    // every light drone drained with the shared ones while 255 pull request
    // light jobs queued until the UTC day turned over.
    let cfg = |reserve: Option<f64>| {
        pools_with(|v| {
            v["budget"]["max_estimated_usd_per_day"] = json!(12.0);
            if let Some(r) = reserve {
                v["pools"][1]["reserve_usd_per_day"] = json!(r);
            }
        })
        .unwrap()
    };
    let day_end = T0 - T0.rem_euclid(86_400) + 86_400;
    let now = day_end - 3600;
    let demand = [
        unmet(Class::Heavy, Scope::Pr, 30),
        unmet(Class::Light, Scope::Pr, 30),
    ];
    // About 11.7 USD by `now`: 7.48 shared, 4.2 light (well past its 1 USD
    // reserve), with three light drones still running.
    let vms = [
        vm("gcp-burst-a", "us-central1-a", now - 11 * 3600),
        vm("gcp-light-a", "us-central1-a", now - 10 * 3600),
        vm("gcp-light-b", "us-central1-a", now - 10 * 3600),
        vm("gcp-light-c", "us-central1-a", now - 10 * 3600),
    ];
    let drones = [
        drone("gcp-burst-a", true, 1),
        drone("gcp-light-a", true, 1),
        drone("gcp-light-b", true, 1),
        drone("gcp-light-c", true, 1),
    ];
    let plan_at = |c: &BurstSettings| {
        let mut st = BurstState::default();
        run(c, &mut st, now, &demand, &drones, &vms);
        run(c, &mut st, now + 600, &demand, &drones, &vms)
    };

    // The shared pool stops short of the line by what the running light
    // drones cost to the day's end, so the light drones keep taking jobs.
    let p = plan_at(&cfg(Some(1.0)));
    assert!(!p.over_budget, "the day's cap is not spent");
    assert_eq!(drained(&p), ["gcp-burst-a"], "{:?}", p.actions);
    assert_eq!(p.pools[0].outcome, "over_budget");
    assert_ne!(p.pools[1].outcome, "over_budget", "{}", p.pools[1].reason);

    // Without a reserve the same spend is under the line for every pool.
    let p = plan_at(&cfg(None));
    assert!(drained(&p).is_empty(), "{:?}", p.actions);

    // The hold never exceeds the reserve: a tiny reserve moves the shared
    // line by at most that much, so the shared pool keeps running here.
    let p = plan_at(&cfg(Some(0.05)));
    assert!(drained(&p).is_empty(), "{:?}", p.actions);
}
