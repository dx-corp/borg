//! Release pending leases nobody needs any more.
//!
//! The queen mints a pending lease for a queued job. When that job goes away
//! before a runner takes it (a superseded PR revision cancelled, a rerun, or
//! another runner took it first), the runner comes online and sits idle. Until
//! now nothing ended such a lease short of `lease_max_secs` (6h): it held its
//! slot, and its drone never went idle, so the burst pool never scaled down.
//!
//! A pending lease whose runner has been online and idle past the grace
//! period is surplus when its `(class, scope)` has more such leases than
//! queued jobs plus the warm floor. Matching is by `(class, scope)`, the key
//! the allocator mints by, so a released lease is one the allocator would not
//! mint again on the next pass.

use std::collections::{BTreeMap, HashMap};

use time::OffsetDateTime;

use super::{Queen, QueenError};
use crate::allocator::{Demand, WarmFloor};
use crate::classes::{Class, Scope};
use crate::github::Runner;
use crate::store::{LeaseRow, LeaseStatus};

impl Queen {
    /// End the surplus idle pending leases of [`surplus_idle_pending`] and
    /// drop them from `active`. The runner is deleted first: GitHub refuses to
    /// delete a runner that has just taken a job, and such a lease stays.
    pub(super) async fn release_idle_pending(
        &self,
        ours: &HashMap<&str, &Runner>,
        active: &mut Vec<LeaseRow>,
        demand: &[Demand],
        now: OffsetDateTime,
        epoch: u64,
    ) -> Result<(), QueenError> {
        let now_ts = now.unix_timestamp();
        let schedule = self
            .cfg
            .warm_schedule
            .effective_floors(&self.cfg.warm_floors, now);
        let last = self.snapshot().warm_floors;
        let floors = max_floors(&[schedule.as_slice(), last.as_slice()]);
        let release = surplus_idle_pending(
            active,
            |l| {
                ours.get(l.runner_name.as_str())
                    .is_some_and(|r| r.status == "online" && !r.busy)
            },
            (demand, &floors),
            now_ts,
            self.cfg.idle_pending_release_secs,
        );
        for id in release {
            if !self.is_leader_epoch(epoch) {
                return Ok(());
            }
            let Some(at) = active.iter().position(|l| l.id == id) else {
                continue;
            };
            let lease = &active[at];
            let Some(r) = ours.get(lease.runner_name.as_str()) else {
                continue;
            };
            if let Err(e) = self.github.delete_runner(r.id).await {
                tracing::warn!("release idle runner {} failed: {e}", r.name);
                continue;
            }
            if !self.is_leader_epoch(epoch) {
                return Ok(());
            }
            tracing::info!(
                "releasing idle {} {} lease {id} on {}: no queued job left for it",
                lease.class,
                lease.scope.as_str(),
                lease.drone
            );
            self.store
                .set_state(&id, LeaseStatus::Expired, now_ts)
                .await?;
            active.remove(at);
        }
        Ok(())
    }
}

/// The ids of the pending leases to release, oldest first per
/// `(class, scope)`.
///
/// `idle_online` says whether a lease's runner is registered, online and not
/// busy. Only such leases older than `grace_secs` are released; a lease whose
/// runner has not come online is left to `lease_ttl_secs`. Each queued job and
/// each warm-floor slot of a key keeps one of that key's idle leases.
pub(super) fn surplus_idle_pending(
    active: &[LeaseRow],
    idle_online: impl Fn(&LeaseRow) -> bool,
    (demand, floors): (&[Demand], &[WarmFloor]),
    now: i64,
    grace_secs: i64,
) -> Vec<String> {
    let mut keep: BTreeMap<(Class, Scope), u32> = BTreeMap::new();
    for d in demand {
        *keep.entry((d.class, d.scope)).or_default() += d.count;
    }
    for f in floors {
        *keep.entry((f.class, f.scope)).or_default() += f.count;
    }
    let mut idle: BTreeMap<(Class, Scope), Vec<&LeaseRow>> = BTreeMap::new();
    for l in active {
        if l.state == LeaseStatus::Pending && now - l.created_at >= grace_secs && idle_online(l) {
            idle.entry((l.class, l.scope)).or_default().push(l);
        }
    }
    let mut release = Vec::new();
    for (key, mut leases) in idle {
        let kept = keep.get(&key).copied().unwrap_or(0) as usize;
        if leases.len() <= kept {
            continue;
        }
        leases.sort_by(|a, b| {
            a.created_at
                .cmp(&b.created_at)
                .then_with(|| a.id.cmp(&b.id))
        });
        let surplus = leases.len() - kept;
        release.extend(leases.into_iter().take(surplus).map(|l| l.id.clone()));
    }
    release
}

/// Merge floors per `(class, scope)`, keeping the larger count.
pub(super) fn max_floors(sets: &[&[WarmFloor]]) -> Vec<WarmFloor> {
    let mut by: BTreeMap<(Class, Scope), u32> = BTreeMap::new();
    for f in sets.iter().flat_map(|s| s.iter()) {
        let e = by.entry((f.class, f.scope)).or_default();
        *e = (*e).max(f.count);
    }
    by.into_iter()
        .map(|((class, scope), count)| WarmFloor {
            class,
            scope,
            count,
        })
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;

    const GRACE: i64 = 180;
    const NOW: i64 = 10_000;

    fn pending(id: &str, class: Class, scope: Scope, age: i64) -> LeaseRow {
        LeaseRow {
            created_at: NOW - age,
            ..LeaseRow::new(id, "d1", class, scope)
        }
    }

    fn demand(class: Class, scope: Scope, count: u32) -> Demand {
        Demand {
            class,
            scope,
            count,
        }
    }

    fn release(active: &[LeaseRow], demand: &[Demand], floors: &[WarmFloor]) -> Vec<String> {
        surplus_idle_pending(active, |_| true, (demand, floors), NOW, GRACE)
    }

    #[test]
    fn an_idle_lease_whose_job_went_away_is_released_after_the_grace() {
        let active = [
            pending("old", Class::Light, Scope::Pr, GRACE),
            pending("young", Class::Light, Scope::Pr, GRACE - 1),
        ];
        assert_eq!(release(&active, &[], &[]), vec!["old".to_owned()]);
    }

    #[test]
    fn queued_jobs_of_the_same_class_and_scope_keep_that_many_leases() {
        let active = [
            pending("a", Class::Light, Scope::Pr, 900),
            pending("b", Class::Light, Scope::Pr, 600),
            pending("c", Class::Light, Scope::Pr, 300),
        ];
        let queued = [
            demand(Class::Light, Scope::Pr, 1),
            // Other keys keep nothing of light-pr.
            demand(Class::Light, Scope::Main, 5),
            demand(Class::Heavy, Scope::Pr, 5),
        ];
        assert_eq!(
            release(&active, &queued, &[]),
            vec!["a".to_owned(), "b".to_owned()]
        );
        assert!(release(&active, &[demand(Class::Light, Scope::Pr, 3)], &[]).is_empty());
    }

    #[test]
    fn the_warm_floor_keeps_its_idle_leases() {
        let active = [
            pending("w1", Class::Light, Scope::Main, 3600),
            pending("w2", Class::Light, Scope::Main, 3600),
            pending("w3", Class::Light, Scope::Main, 3600),
        ];
        let floors = [WarmFloor {
            class: Class::Light,
            scope: Scope::Main,
            count: 2,
        }];
        assert_eq!(release(&active, &[], &floors), vec!["w1".to_owned()]);
    }

    #[test]
    fn only_pending_leases_with_an_idle_online_runner_are_released() {
        let mut running = pending("running", Class::Medium, Scope::Pr, 3600);
        running.state = LeaseStatus::Running;
        let mut standby = pending("standby", Class::Medium, Scope::Deploy, 3600);
        standby.state = LeaseStatus::Standby;
        let active = [
            running,
            standby,
            pending("offline", Class::Medium, Scope::Pr, 3600),
            pending("idle", Class::Medium, Scope::Pr, 3600),
        ];
        let got = surplus_idle_pending(&active, |l| l.id != "offline", (&[], &[]), NOW, GRACE);
        assert_eq!(got, vec!["idle".to_owned()]);
    }

    #[test]
    fn floors_merge_to_the_larger_count() {
        let a = [WarmFloor {
            class: Class::Light,
            scope: Scope::Main,
            count: 2,
        }];
        let b = [
            WarmFloor {
                class: Class::Light,
                scope: Scope::Main,
                count: 3,
            },
            WarmFloor {
                class: Class::Medium,
                scope: Scope::Main,
                count: 1,
            },
        ];
        let merged = max_floors(&[&a, &b]);
        assert_eq!(merged.len(), 2);
        assert!(merged.contains(&b[0]) && merged.contains(&b[1]));
    }
}
