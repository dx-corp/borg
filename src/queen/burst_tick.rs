//! Leader-fenced burst planning and cloud actions.

use super::Queen;
use crate::allocator::{ActiveLease, ClassIdle, LeaseState, Unmet};
use crate::burst::{
    Action as BurstAction, BurstSettings, BurstState, BurstView, BurstVm,
    Decision as BurstDecision, ObservedDrone, UnitBurstDemand, ZONE_COOLDOWN_SECS,
};
use crate::gce::{GceClient, GceError, SECRET_METADATA_KEYS, VmSpec};
use crate::store::DroneRow;
use time::OffsetDateTime;

#[derive(Clone, Copy)]
pub(super) struct BurstTick {
    pub(super) epoch: u64,
    pub(super) now: i64,
}

#[derive(Clone, Copy)]
pub(super) struct BurstPassInputs<'a> {
    pub(super) unmet: &'a [Unmet],
    pub(super) units: UnitBurstDemand<'a>,
    pub(super) pinned: &'a [crate::burst::PinnedUnmet],
    pub(super) idle: &'a [ClassIdle],
    pub(super) scope_idle: &'a [crate::allocator::ScopeIdle],
}

#[derive(Debug, Default)]
pub(super) struct BurstSim {
    pub(super) state: BurstState,
    pub(super) vms: Vec<BurstVm>,
    pub(super) loaded: bool,
}

impl Queen {
    /// Run the burst rule on this pass. Dry-run: log what it would do as
    /// `burst_would_<action>` health events and apply it to the simulated
    /// fleet. Live: carry the actions out on Compute Engine and the store,
    /// log `burst_<action>` events, and persist the VM list.
    #[allow(
        clippy::too_many_lines,
        reason = "one pass: load, plan, apply, persist, log; easier to audit whole"
    )]
    pub(super) async fn burst_pass(
        &self,
        tick: BurstTick,
        rows: &[DroneRow],
        leases: &[ActiveLease],
        inputs: BurstPassInputs<'_>,
    ) -> Option<BurstView> {
        let BurstPassInputs {
            unmet,
            units,
            pinned,
            idle,
            scope_idle,
        } = inputs;
        if !self.is_leader_epoch(tick.epoch) {
            return None;
        }
        let base = self.cfg.burst.as_ref()?;
        // Overrides are read every pass, so a control write applies at the
        // next one. Without them the rule cannot know whether an operator
        // turned burst off, so it does nothing this pass.
        let overrides = match self.control_overrides().await {
            Ok(o) => o,
            Err(e) => {
                tracing::warn!("burst: read control overrides failed: {e}");
                return None;
            }
        };
        // Apply dated budget layers before control overrides. Each layer
        // ends on its own at the first pass after `expires_at`.
        let effective = crate::control::effective(&base.at(tick.now), &overrides);
        let cfg = &effective;
        let max_run = cfg.gce.max_run_secs;
        let live = cfg.provisions();
        let pools = cfg.pools();
        // Without the breaker's state the rule cannot know whether creates
        // are allowed, so it does nothing this pass.
        let (breakers, breaker_version) = if live {
            match self.store.burst_breaker(&pools).await {
                Ok(b) => b,
                Err(e) => {
                    tracing::warn!("burst: read circuit breaker failed: {e}");
                    return None;
                }
            }
        } else {
            (crate::burst::Breakers::new(), 0)
        };
        if live && !self.lock_burst().loaded {
            match self.store.burst_vms().await {
                Ok(vms) => {
                    let mut sim = self.lock_burst();
                    sim.vms = vms;
                    sim.loaded = true;
                }
                Err(e) => {
                    tracing::warn!("burst: load VM records failed: {e}");
                    return None;
                }
            }
        }
        let discovered = match (live, self.gce.as_ref()) {
            (true, Some(gce)) => self.discover_burst_vms(cfg, gce, rows, tick).await,
            _ => Vec::new(),
        };
        let mut drones: Vec<ObservedDrone> = rows
            .iter()
            .filter(|d| crate::burst::pool_of(&pools, &d.name).is_some())
            .map(|d| ObservedDrone {
                name: d.name.clone(),
                alive: d
                    .last_heartbeat
                    .is_some_and(|t| tick.now - t <= self.cfg.drone_stale_secs),
                invariants_failing: d.env_facts.as_ref().is_some_and(|f| {
                    f.host_invariant_failures
                        .iter()
                        .any(|failure| failure.check != "disk")
                }),
                // A standby is an unstarted warm runner: it runs nothing, and
                // the queen tops every deploy-serving drone up with one, so
                // counting it kept the GCP deploy drones from ever going idle
                // (three n2d-standard-16 held all day on 2026-12-05). Deleting
                // a drone ends its standbys with it (`remove_drone`).
                leases: u32::try_from(
                    leases
                        .iter()
                        .filter(|l| l.drone_id == d.name && l.state != LeaseState::Standby)
                        .count(),
                )
                .unwrap_or(u32::MAX),
            })
            .collect();
        let (plan, before, mut vms) = {
            let mut sim = self.lock_burst();
            let BurstSim { state, vms, .. } = &mut *sim;
            crate::burst::prune(vms, max_run, tick.now);
            let held = rows.iter().filter(|r| r.quarantined);
            let held =
                held.filter_map(|r| Some((r.name.as_str(), r.quarantine_reason.as_deref()?)));
            crate::burst::adopt_interrupted_drains(vms, held, tick.now);
            let before = vms.clone();
            if live {
                for vm in vms
                    .iter_mut()
                    .filter(|v| v.ended_at.is_none() && v.enrolled_at.is_none())
                {
                    vm.enrolled_at = rows
                        .iter()
                        .find(|r| r.name == vm.drone)
                        .and_then(|r| r.first_heartbeat.or(r.last_heartbeat));
                }
            }
            if !live {
                // Simulated drones enroll after a typical provisioning time
                // and never hold a lease: they serve no demand, so dry-run
                // spend is the most the rule would allow, not what real
                // drones would cost.
                drones.extend(
                    vms.iter()
                        .filter(|v| v.ended_at.is_none() && !rows.iter().any(|r| r.name == v.drone))
                        .map(|v| {
                            ObservedDrone::new(
                                v.drone.clone(),
                                tick.now - v.created_at >= crate::burst::SIMULATED_PROVISION_SECS,
                                0,
                            )
                        }),
                );
            }
            let plan = crate::burst::plan(
                cfg,
                state,
                &crate::burst::Observed {
                    now: tick.now,
                    unmet,
                    units,
                    pinned,
                    idle,
                    scope_idle,
                    drones: &drones,
                    vms,
                    breakers: live.then_some(&breakers),
                },
            );
            (plan, before, vms.clone())
        };
        if !self.is_leader_epoch(tick.epoch) {
            return None;
        }
        let (decisions, failed_zones) = if live {
            let (applied, failed) = self
                .apply_burst_live(tick, cfg, &mut vms, &plan.actions, rows)
                .await;
            (discovered.into_iter().chain(applied).collect(), failed)
        } else {
            (
                crate::burst::apply_simulated(cfg, &mut vms, &plan.actions, tick.now),
                Vec::new(),
            )
        };
        if !self.is_leader_epoch(tick.epoch) {
            return None;
        }
        let view = {
            let mut sim = self.lock_burst();
            for (pool, zone) in &failed_zones {
                sim.state
                    .cool_zone(pool, zone, tick.now + ZONE_COOLDOWN_SECS);
            }
            sim.state.count(tick.now, plan.outcome);
            for d in &decisions {
                sim.state.record(d.clone());
            }
            sim.vms.clone_from(&vms);
            crate::burst::view(cfg, &sim.state, &vms, &plan, tick.now)
        };
        if live {
            let unhealthy: Vec<String> = plan
                .actions
                .iter()
                .filter_map(|a| match a {
                    BurstAction::Delete { drone, why }
                        if *why == crate::burst::INVARIANTS_FAILING =>
                    {
                        Some(drone.clone())
                    }
                    _ => None,
                })
                .collect();
            self.burst_breaker_pass(
                cfg,
                (breakers, breaker_version),
                (&before, &vms),
                &unhealthy,
                tick.now,
            )
            .await;
        }
        let (prefix, mode) = if live {
            ("burst_", "live")
        } else {
            ("burst_would_", "dry-run")
        };
        for d in decisions {
            let event = format!("{prefix}{}", d.action);
            let reason = format!(
                "{} {}: {} ({mode}; weighted unmet {}, {:.1}/{} drone-hours today, {:.1}/{} this month)",
                d.action,
                d.drone.as_deref().unwrap_or("-"),
                d.detail,
                view.demand.weighted_unmet,
                view.spend.day_hours,
                view.budget.drone_hours_per_day,
                view.spend.month_hours,
                view.budget.drone_hours_per_month,
            );
            if d.action.ends_with("_failed") {
                tracing::warn!("{event}: {reason}");
            } else {
                tracing::info!("{event}: {reason}");
            }
            if let Err(e) = self
                .store
                .record_health_event(tick.now, "burst", &event, &reason)
                .await
            {
                tracing::warn!("record {event} failed: {e}");
            }
        }
        Some(view)
    }

    pub(super) fn lock_burst(&self) -> std::sync::MutexGuard<'_, BurstSim> {
        // The state is plain data; a panic mid-pass leaves it usable.
        self.burst
            .lock()
            .unwrap_or_else(std::sync::PoisonError::into_inner)
    }

    /// Carry burst actions out for real. Each action becomes one decision,
    /// `<kind>` on success or `<kind>_failed` with the error; a failed action
    /// leaves the VM record as it was, so the next pass retries it. Returns
    /// the decisions and the pools and zones whose create failed.
    #[allow(
        clippy::too_many_lines,
        reason = "one arm per action; splitting hides the shared decision shape"
    )]
    async fn apply_burst_live(
        &self,
        tick: BurstTick,
        cfg: &BurstSettings,
        vms: &mut Vec<BurstVm>,
        actions: &[BurstAction],
        rows: &[DroneRow],
    ) -> (Vec<BurstDecision>, Vec<(String, String)>) {
        let short = |e: &dyn std::fmt::Display| e.to_string().chars().take(300).collect::<String>();
        let Some(gce) = self.gce.as_ref() else {
            let d = BurstDecision::new(
                tick.now,
                false,
                "skipped",
                None,
                "no compute client attached".to_owned(),
            );
            return (vec![d], Vec::new());
        };
        let mut out = Vec::new();
        let mut failed_zones = Vec::new();
        let pools = cfg.pools();
        for a in actions {
            if !self.is_leader_epoch(tick.epoch) {
                break;
            }
            let (action, drone, detail) = match a {
                BurstAction::Create { pool, zone } => {
                    let Some(pool) = pools.iter().find(|p| &p.name == pool) else {
                        continue;
                    };
                    let (drone, vm) = crate::burst::new_vm_names(pool, tick.now, |n| {
                        vms.iter().any(|v| v.drone == n) || rows.iter().any(|r| r.name == n)
                    });
                    let what = format!("pool {} ({})", pool.name, pool.machine_type);
                    match self
                        .create_burst_vm(tick, cfg, pool, gce, vms, (&drone, &vm, zone))
                        .await
                    {
                        Ok(None) => ("create", Some(drone), format!("{vm} in {zone}, {what}")),
                        Ok(Some(unconfirmed)) => (
                            "create",
                            Some(drone),
                            format!("{vm} in {zone}, {what}; create not confirmed: {unconfirmed}"),
                        ),
                        Err(e) => {
                            failed_zones.push((pool.name.clone(), zone.clone()));
                            ("create_failed", Some(drone), format!("{zone}, {what}: {e}"))
                        }
                    }
                }
                BurstAction::Drain { drone, why } => {
                    let reason = format!("{}{why}", crate::burst::DRAIN_REASON_PREFIX);
                    let invariant_detail = (*why == crate::burst::INVARIANTS_FAILING)
                        .then(|| invariant_failure_summary(rows, drone))
                        .flatten();
                    match self.store.set_quarantine(drone, Some(&reason)).await {
                        Ok(_) => {
                            crate::burst::set(vms, drone, |v| v.draining_at = Some(tick.now));
                            let detail = match invariant_detail {
                                Some(summary) => {
                                    tracing::warn!(
                                        drone = %drone,
                                        failures = %summary,
                                        "burst: draining drone for failing host invariants"
                                    );
                                    format!("{why}: {summary}")
                                }
                                None => (*why).to_owned(),
                            };
                            ("drain", Some(drone.clone()), detail)
                        }
                        Err(e) => ("drain_failed", Some(drone.clone()), short(&e)),
                    }
                }
                BurstAction::Undrain { drone } => {
                    match self.store.set_quarantine(drone, None).await {
                        Ok(_) => {
                            crate::burst::set(vms, drone, |v| v.draining_at = None);
                            ("undrain", Some(drone.clone()), "demand returned".to_owned())
                        }
                        Err(e) => ("undrain_failed", Some(drone.clone()), short(&e)),
                    }
                }
                BurstAction::Scrub { drone } => {
                    let Some((zone, vm)) = vms
                        .iter()
                        .find(|v| &v.drone == drone)
                        .map(|v| (v.zone.clone(), v.vm.clone()))
                    else {
                        continue;
                    };
                    match gce.scrub_metadata(&zone, &vm, &SECRET_METADATA_KEYS).await {
                        Ok(_) => {
                            crate::burst::set(vms, drone, |v| v.scrubbed_at = Some(tick.now));
                            (
                                "scrub",
                                Some(drone.clone()),
                                "bootstrap secrets removed from metadata".to_owned(),
                            )
                        }
                        Err(e) => ("scrub_failed", Some(drone.clone()), short(&e)),
                    }
                }
                BurstAction::Delete { drone, why } => {
                    let Some(record) = vms.iter_mut().find(|v| &v.drone == drone) else {
                        continue;
                    };
                    if record.enrolled_at.is_none() && record.draining_at.is_none() {
                        let stage = gce.bootstrap_stage(&record.zone, &record.vm).await;
                        match stage {
                            Ok(Some(stage)) => record.bootstrap_stage = Some(stage),
                            Ok(None) => {
                                record
                                    .bootstrap_stage
                                    .get_or_insert_with(|| "no startup marker".to_owned());
                            }
                            Err(GceError::Status { status, .. }) => {
                                record.bootstrap_stage.get_or_insert_with(|| {
                                    format!("serial read returned HTTP {status}")
                                });
                            }
                            Err(_) => {
                                record
                                    .bootstrap_stage
                                    .get_or_insert_with(|| "serial read unavailable".to_owned());
                            }
                        }
                        if let Err(e) = self.store.save_bootstrap_stage(record).await {
                            tracing::warn!("burst: persist bootstrap stage for {drone}: {e}");
                        }
                    }
                    if record.draining_at.is_none() {
                        match self.store.burst_heartbeat(drone).await {
                            Ok(Some((first, last))) => {
                                record.enrolled_at.get_or_insert(first);
                                if tick.now - last <= self.cfg.drone_stale_secs {
                                    continue;
                                }
                            }
                            Ok(None) => {}
                            Err(e) => {
                                tracing::warn!(
                                    "burst: recheck heartbeat before deleting {drone}: {e}"
                                );
                                continue;
                            }
                        }
                    }
                    if !self.is_leader_epoch(tick.epoch) {
                        break;
                    }
                    let invariant_detail = (*why == crate::burst::INVARIANTS_FAILING)
                        .then(|| invariant_failure_summary(rows, drone))
                        .flatten();
                    match gce.delete_instance(&record.zone, &record.vm).await {
                        Ok(existed) => {
                            if !self.is_leader_epoch(tick.epoch) {
                                break;
                            }
                            record.ended_at = Some(tick.now);
                            crate::tskey::remove_device(cfg.gce(), drone).await;
                            if !self.is_leader_epoch(tick.epoch) {
                                break;
                            }
                            if let Err(e) = self.store.remove_drone(drone).await {
                                tracing::warn!("burst: remove drone {drone}: {e}");
                            }
                            let gone = if existed { "" } else { " (VM already gone)" };
                            let detail = match invariant_detail {
                                Some(summary) => {
                                    tracing::warn!(
                                        drone = %drone,
                                        failures = %summary,
                                        "burst: deleted drone for failing host invariants{gone}"
                                    );
                                    format!("{why}{gone}: {summary}")
                                }
                                None => format!("{why}{gone}"),
                            };
                            ("delete", Some(drone.clone()), detail)
                        }
                        Err(e) => ("delete_failed", Some(drone.clone()), short(&e)),
                    }
                }
            };
            out.push(BurstDecision::new(tick.now, false, action, drone, detail));
        }
        (out, failed_zones)
    }

    /// Enroll `drone` and create its VM. Once the insert is accepted the VM
    /// may exist, so it is recorded and persisted before the wait: a wait that
    /// fails for any reason but a failed operation leaves the record and the
    /// enrollment in place (`Ok(Some(why))`), and the VM is then served,
    /// or deleted after the provisioning grace, like any other. When GCE
    /// says the create failed, no VM exists: the enrollment is undone so the
    /// name is free and no silent record lingers.
    async fn create_burst_vm(
        &self,
        tick: BurstTick,
        cfg: &BurstSettings,
        pool: &crate::burst::Pool,
        gce: &GceClient,
        vms: &mut Vec<BurstVm>,
        (drone, vm, zone): (&str, &str, &str),
    ) -> Result<Option<String>, String> {
        if !self.is_leader_epoch(tick.epoch) {
            return Err("leadership epoch changed".into());
        }
        let short = |e: &dyn std::fmt::Display| e.to_string().chars().take(300).collect::<String>();
        // formal: begin burst_allowance/check_allowance.create_site_guard
        // The plan never asks for a create without an allowance; this is the
        // last check before a VM can exist. It also checks the wall clock:
        // The tick's start is fixed, and an allowance may end mid-tick.
        let wall = OffsetDateTime::now_utc().unix_timestamp();
        if let Some(why) = cfg
            .create_refusal(tick.now)
            .or_else(|| cfg.create_refusal(wall.max(tick.now)))
        {
            tracing::warn!("burst: refused to create {zone}/{vm}: {why}");
            return Err(format!("refused: {why}"));
        }
        let g = cfg.gce();
        let authkey = crate::tskey::mint_for_vm(g, vm).await?;
        if !self.is_leader_epoch(tick.epoch) {
            return Err("leadership epoch changed".into());
        }
        // Read before enrolling: with no template the queen creates nothing.
        let (template_ref, template) = gce
            .burst_template(g, pool.instance_template.as_deref())
            .await?;
        if !self.is_leader_epoch(tick.epoch) {
            return Err("leadership epoch changed".into());
        }
        // Authenticate the insert before enrolling: a demotion during a slow
        // token refresh then leaves no enrollment behind. A demotion after
        // the enrollment cannot undo it (the successor owns the shared
        // authority); `discover_burst_vms` removes such an enrollment once
        // no VM carries it.
        gce.prepare_auth().await.map_err(|e| short(&e))?;
        if !self.is_leader_epoch(tick.epoch) {
            return Err("leadership epoch changed".into());
        }
        let token = crate::admin::enroll_drone(&self.store, drone, tick.now)
            .await
            .map_err(|e| format!("enroll {drone}: {e}"))?;
        let body = crate::gce::instance_body(
            g,
            &VmSpec {
                vm,
                drone,
                pool,
                tailscale_authkey: &authkey,
                enroll_token: &token,
            },
            &template,
        );
        let undo = || async {
            if let Err(e) = self.store.remove_drone(drone).await {
                tracing::warn!("burst: undo enrollment of {drone}: {e}");
            }
        };
        // The calls above took time and the insert may refresh its token: it
        // asks a fresh clock once authenticated, right before it is sent.
        // On the tick's clock (see `tick_clock`): its age is compared with
        // later ticks' clock, never with the wall clock.
        let mut requested_at = tick.now;
        let admit = || {
            requested_at = self.tick_clock(tick.now);
            if !self.is_leader_epoch(tick.epoch) {
                Some("leadership epoch changed".into())
            } else {
                cfg.create_refusal_on_wall_clock(tick.now)
            }
        };
        if !self.is_leader_epoch(tick.epoch) {
            undo().await;
            return Err("leadership epoch changed".into());
        }
        let op = match gce.insert_instance(zone, &template_ref, &body, admit).await {
            Ok(op) => op,
            Err(e) => {
                if self.is_leader_epoch(tick.epoch) {
                    undo().await;
                }
                return Err(short(&e));
            }
        };
        // formal: end burst_allowance/check_allowance.create_site_guard
        let record = crate::burst::new_vm(
            drone.to_owned(),
            vm.to_owned(),
            zone.to_owned(),
            requested_at,
        );
        if let Err(e) = self.store.record_burst_launch(&record).await {
            tracing::warn!("burst: persist VM record of {vm}: {e}");
        }
        vms.push(record);
        let Some(op) = op else {
            return Ok(None);
        };
        if !self.is_leader_epoch(tick.epoch) {
            return Ok(Some(
                "leadership epoch changed; successor will reconcile the created VM".into(),
            ));
        }
        match gce.wait_operation(zone, &op).await {
            Ok(()) => Ok(None),
            Err(e @ GceError::Operation(_)) => {
                if !self.is_leader_epoch(tick.epoch) {
                    return Ok(Some(
                        "leadership epoch changed; successor will reconcile the created VM".into(),
                    ));
                }
                crate::burst::set(vms, drone, |v| v.ended_at = Some(requested_at));
                undo().await;
                Err(short(&e))
            }
            Err(e) => {
                tracing::warn!("burst: create {zone}/{vm} not confirmed: {e}");
                Ok(Some(short(&e)))
            }
        }
    }
}

fn invariant_failure_summary(rows: &[DroneRow], drone: &str) -> Option<String> {
    let row = rows.iter().find(|r| r.name == drone)?;
    let facts = row.env_facts.as_ref()?;
    format_invariant_failures(&facts.host_invariant_failures)
}

fn format_invariant_failures(failures: &[crate::envcontract::InvariantFailure]) -> Option<String> {
    let parts: Vec<String> = failures
        .iter()
        .filter(|f| f.check != "disk")
        .map(|f| format!("{}: {}", f.check, f.detail))
        .collect();
    if parts.is_empty() {
        return None;
    }
    let joined = parts.join("; ");
    Some(joined.chars().take(300).collect())
}

#[cfg(test)]
mod invariant_summary_tests {
    use super::*;
    use crate::envcontract::InvariantFailure;

    #[test]
    fn summarizes_non_disk_invariant_failures_and_bounds_length() {
        let failures = vec![
            InvariantFailure {
                check: "disk".to_owned(),
                detail: "low free space".to_owned(),
            },
            InvariantFailure {
                check: "container_network".to_owned(),
                detail: "a container on the default bridge cannot resolve github.com".to_owned(),
            },
        ];
        assert_eq!(
            format_invariant_failures(&failures).as_deref(),
            Some("container_network: a container on the default bridge cannot resolve github.com")
        );
        assert_eq!(format_invariant_failures(&failures[..1]), None);
    }
}
