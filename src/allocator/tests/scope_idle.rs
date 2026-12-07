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
