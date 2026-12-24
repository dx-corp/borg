use super::*;

#[test]
fn idle_slots_ineligible_for_units_do_not_hide_their_demand() {
    let c = cfg();
    let mut st = BurstState::default();
    let unit_unmet = [unmet(Class::Medium, Scope::Main, 2)];
    let idle = [ClassIdle {
        class: Class::Medium,
        idle_slots: 2,
    }];
    let scope_idle = [ScopeIdle {
        class: Class::Medium,
        scope: Scope::Main,
        idle_slots: 2,
    }];
    let unit_idle = [ClassIdle {
        class: Class::Medium,
        idle_slots: 0,
    }];
    let unit_scope_idle = [ScopeIdle {
        class: Class::Medium,
        scope: Scope::Main,
        idle_slots: 0,
    }];
    let p = plan(
        &c,
        &mut st,
        &Observed {
            now: T0,
            unmet: &[],
            units: UnitBurstDemand {
                unmet: &unit_unmet,
                idle: &unit_idle,
                scope_idle: &unit_scope_idle,
            },
            pinned: &[],
            idle: &idle,
            scope_idle: &scope_idle,
            drones: &[],
            vms: &[],
            breakers: None,
        },
    );
    assert_eq!(p.demand.weighted_unmet, 6);
    assert!(p.demand.holds);
}

#[test]
fn unit_eligible_idle_slots_absorb_unit_demand() {
    let c = cfg();
    let mut st = BurstState::default();
    let unit_unmet = [unmet(Class::Medium, Scope::Main, 2)];
    let idle = [ClassIdle {
        class: Class::Medium,
        idle_slots: 2,
    }];
    let scope_idle = [ScopeIdle {
        class: Class::Medium,
        scope: Scope::Main,
        idle_slots: 2,
    }];
    let p = plan(
        &c,
        &mut st,
        &Observed {
            now: T0,
            unmet: &[],
            units: UnitBurstDemand {
                unmet: &unit_unmet,
                idle: &idle,
                scope_idle: &scope_idle,
            },
            pinned: &[],
            idle: &idle,
            scope_idle: &scope_idle,
            drones: &[],
            vms: &[],
            breakers: None,
        },
    );
    assert_eq!(p.demand.weighted_unmet, 0);
    assert!(!p.demand.holds);
}

#[test]
fn ineligible_idle_slots_still_absorb_runner_jobs() {
    let c = cfg();
    let mut st = BurstState::default();
    let runner_unmet = [unmet(Class::Medium, Scope::Main, 2)];
    let unit_unmet = [unmet(Class::Medium, Scope::Main, 2)];
    let idle = [ClassIdle {
        class: Class::Medium,
        idle_slots: 2,
    }];
    let scope_idle = [ScopeIdle {
        class: Class::Medium,
        scope: Scope::Main,
        idle_slots: 2,
    }];
    let unit_idle = [ClassIdle {
        class: Class::Medium,
        idle_slots: 0,
    }];
    let unit_scope_idle = [ScopeIdle {
        class: Class::Medium,
        scope: Scope::Main,
        idle_slots: 0,
    }];
    let p = plan(
        &c,
        &mut st,
        &Observed {
            now: T0,
            unmet: &runner_unmet,
            units: UnitBurstDemand {
                unmet: &unit_unmet,
                idle: &unit_idle,
                scope_idle: &unit_scope_idle,
            },
            pinned: &[],
            idle: &idle,
            scope_idle: &scope_idle,
            drones: &[],
            vms: &[],
            breakers: None,
        },
    );
    assert_eq!(p.demand.weighted_unmet, 6);
    assert!(p.demand.holds);
}
