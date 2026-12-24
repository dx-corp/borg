//! Idle slots per scope, which the burst rule weighs unmet work against.

use super::*;

#[test]
fn idle_by_scope_counts_a_deploy_only_drone_for_deploy_work_alone() {
    let deploy_only = DroneState {
        trust: Trust::DeployOnly,
        ..host("deploy")
    };
    let drones = [host("shared"), deploy_only];
    let classes = queen_classes();
    let mint = MintMem::new();
    let total = idle_after(&drones, &[], (&classes, &mint), None);
    let by_scope = idle_by_scope(&drones, &[], (&classes, &mint), None);
    let light = |scope| {
        by_scope
            .iter()
            .find(|i| i.class == Class::Light && i.scope == scope)
            .expect("light")
            .idle_slots
    };
    let all = total
        .iter()
        .find(|c| c.class == Class::Light)
        .expect("light")
        .idle_slots;
    // The class total counts both drones; pull-request and main work can
    // use the shared one only, deploy work the deploy-only one only.
    assert_eq!(light(Scope::Pr) * 2, all);
    assert_eq!(light(Scope::Main), light(Scope::Pr));
    assert_eq!(light(Scope::Deploy), light(Scope::Pr));
    assert!(light(Scope::Pr) > 0);
}

#[test]
fn class_and_scope_idle_can_exclude_drone_classes() {
    let drones = [host("wsl-desktop"), host("build-medium-1")];
    let classes = queen_classes();
    let mint = MintMem::new();
    let allow_units = |drone: &str, class: Class| drone != "wsl-desktop" || class == Class::Light;
    let all = idle_after(&drones, &[], (&classes, &mint), None);
    let unit = idle_after_with_filter(&drones, &[], (&classes, &mint), None, allow_units);
    let slots = |idle: &[ClassIdle], class| {
        idle.iter()
            .find(|i| i.class == class)
            .expect("class")
            .idle_slots
    };
    assert!(slots(&unit, Class::Medium) < slots(&all, Class::Medium));
    assert_eq!(slots(&unit, Class::Light), slots(&all, Class::Light));

    let all_scope = idle_by_scope(&drones, &[], (&classes, &mint), None);
    let unit_scope = idle_by_scope_with_filter(&drones, &[], (&classes, &mint), None, allow_units);
    let slots = |idle: &[ScopeIdle], class, scope| {
        idle.iter()
            .find(|i| i.class == class && i.scope == scope)
            .expect("class and scope")
            .idle_slots
    };
    assert!(
        slots(&unit_scope, Class::Medium, Scope::Pr) < slots(&all_scope, Class::Medium, Scope::Pr)
    );
    assert_eq!(
        slots(&unit_scope, Class::Light, Scope::Pr),
        slots(&all_scope, Class::Light, Scope::Pr)
    );
}

#[test]
fn excluded_drones_do_not_consume_shared_pool_idle_capacity() {
    let drones = [
        on_node("a-excluded", 20 * 1024),
        on_node("b-eligible", 20 * 1024),
    ];
    let classes = queen_classes();
    let mint = MintMem::new();
    let allow_units = |drone: &str, _class: Class| drone != "a-excluded";
    let all = idle_after(&drones, &[], (&classes, &mint), None);
    let unit = idle_after_with_filter(&drones, &[], (&classes, &mint), None, allow_units);
    let slots = |idle: &[ClassIdle]| {
        idle.iter()
            .find(|i| i.class == Class::Medium)
            .expect("medium")
            .idle_slots
    };
    assert_eq!(slots(&all), 2);
    assert_eq!(slots(&unit), 2);

    let held = [lease(
        "a-excluded",
        Class::Medium,
        Scope::Main,
        LeaseState::Running,
    )];
    let unit_with_held =
        idle_after_with_filter(&drones, &held, (&classes, &mint), None, allow_units);
    assert_eq!(slots(&unit_with_held), 1);

    let all_scope = idle_by_scope(&drones, &[], (&classes, &mint), None);
    let unit_scope = idle_by_scope_with_filter(&drones, &[], (&classes, &mint), None, allow_units);
    let scope_slots = |idle: &[ScopeIdle]| {
        idle.iter()
            .find(|i| i.class == Class::Medium && i.scope == Scope::Pr)
            .expect("medium PR")
            .idle_slots
    };
    assert_eq!(scope_slots(&all_scope), 2);
    assert_eq!(scope_slots(&unit_scope), 2);
    let unit_scope_with_held =
        idle_by_scope_with_filter(&drones, &held, (&classes, &mint), None, allow_units);
    assert_eq!(scope_slots(&unit_scope_with_held), 1);
}
