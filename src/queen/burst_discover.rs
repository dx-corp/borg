//! Reconciling the queen's burst VM records with what Compute Engine runs.

use super::{BurstTick, Queen};
use crate::burst::{BurstSettings, Decision as BurstDecision};
use crate::gce::GceClient;
use crate::store::DroneRow;

impl Queen {
    /// Reconcile the VM records with the burst VMs Compute Engine actually
    /// runs (by label), so a VM the queen lost track of still counts toward
    /// `max_drones` and is cleaned up. A VM whose drone is enrolled but has
    /// no live record is adopted and then handled like any other. A VM whose
    /// drone is not enrolled can never serve (its token is gone or never
    /// existed) and is deleted now; it stays recorded, and counted, until a
    /// delete succeeds, and a failed delete is retried on the next pass.
    ///
    /// The reverse is an abandoned enrollment: a burst drone enrolled longer
    /// than the provisioning grace ago that never heartbeated, with no VM
    /// listed or recorded for it. A Queen demoted between enrolling a drone
    /// and sending its insert leaves one; nothing can ever present its token
    /// legitimately, so it is removed.
    pub(super) async fn discover_burst_vms(
        &self,
        cfg: &BurstSettings,
        gce: &GceClient,
        rows: &[DroneRow],
        tick: BurstTick,
    ) -> Vec<BurstDecision> {
        let listed = match gce.list_burst_instances().await {
            Ok(listed) => listed,
            Err(e) => {
                tracing::warn!("burst: list burst VMs failed: {e}");
                return vec![BurstDecision::new(
                    tick.now,
                    false,
                    "discover_failed",
                    None,
                    e.to_string().chars().take(300).collect(),
                )];
            }
        };
        let mut doomed: Vec<(String, crate::gce::ListedVm)> = Vec::new();
        let pools = cfg.pools();
        let owned = |drone: &str| crate::burst::pool_of(&pools, drone).is_some();
        let listed_drones: std::collections::HashSet<String> =
            listed.iter().map(|l| l.drone.clone()).collect();
        let abandoned: Vec<String>;
        {
            let mut sim = self.lock_burst();
            abandoned = rows
                .iter()
                .filter(|r| {
                    owned(&r.name)
                        && r.last_heartbeat.is_none()
                        && r.first_heartbeat.is_none()
                        && tick.now - r.enrolled_at >= cfg.provision_grace_secs()
                        && !listed_drones.contains(&r.name)
                        && !sim
                            .vms
                            .iter()
                            .any(|v| v.drone == r.name && v.ended_at.is_none())
                })
                .map(|r| r.name.clone())
                .collect();
            for l in listed {
                let tracked = sim.vms.iter().any(|v| v.vm == l.vm && v.ended_at.is_none());
                let ours = !l.drone.is_empty() && owned(&l.drone);
                let enrolled = ours && rows.iter().any(|r| r.name == l.drone);
                let drone = if ours { l.drone.clone() } else { l.vm.clone() };
                if !tracked {
                    let created = l.created_at.map_or(tick.now, |t| t.min(tick.now));
                    let mut vm =
                        crate::burst::new_vm(drone.clone(), l.vm.clone(), l.zone.clone(), created);
                    if !enrolled {
                        // Not provisioning: it never will. Draining also
                        // makes the rule delete it if the delete below fails.
                        vm.draining_at = Some(tick.now);
                    }
                    sim.vms.push(vm);
                    tracing::warn!(
                        "burst: found unrecorded VM {} in {} ({drone})",
                        l.vm,
                        l.zone
                    );
                }
                if !enrolled {
                    doomed.push((drone, l));
                }
            }
        }
        let mut out = Vec::new();
        for drone in abandoned {
            if !self.is_leader_epoch(tick.epoch) {
                return out;
            }
            let (action, detail) = match self.store.remove_drone(&drone).await {
                Ok(_) => (
                    "remove_enrollment",
                    "abandoned enrollment: no VM was created for it".to_owned(),
                ),
                Err(e) => (
                    "remove_enrollment_failed",
                    e.to_string().chars().take(300).collect(),
                ),
            };
            out.push(BurstDecision::new(
                tick.now,
                false,
                action,
                Some(drone),
                detail,
            ));
        }
        for (drone, l) in doomed {
            if !self.is_leader_epoch(tick.epoch) {
                break;
            }
            let (action, detail) = match gce.delete_instance(&l.zone, &l.vm).await {
                Ok(_) => {
                    if !self.is_leader_epoch(tick.epoch) {
                        break;
                    }
                    {
                        let mut sim = self.lock_burst();
                        for v in sim.vms.iter_mut().filter(|v| v.vm == l.vm) {
                            v.ended_at.get_or_insert(tick.now);
                        }
                    }
                    // Its tailnet device, if it ever joined, has the drone label's name.
                    if owned(&l.drone) {
                        crate::tskey::remove_device(cfg.gce(), &l.drone).await;
                        if !self.is_leader_epoch(tick.epoch) {
                            break;
                        }
                    }
                    (
                        "delete",
                        format!("orphan {} in {}: drone not enrolled", l.vm, l.zone),
                    )
                }
                Err(e) => (
                    "delete_failed",
                    format!(
                        "orphan {} in {}: {}",
                        l.vm,
                        l.zone,
                        e.to_string().chars().take(300).collect::<String>()
                    ),
                ),
            };
            out.push(BurstDecision::new(
                tick.now,
                false,
                action,
                Some(drone),
                detail,
            ));
        }
        out
    }
}
