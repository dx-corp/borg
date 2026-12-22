//! Where runner grants went, for `/status` `placement`: running totals since
//! the queen started, split by paid burst drones, and the newest allocator
//! decisions.

use std::collections::VecDeque;

use serde::Serialize;

use crate::allocator::{Grant, PlacementDecision, PlacementReason};
use crate::classes::{Class, Scope};

/// Decisions kept for `/status`.
const RECENT_DECISIONS: usize = 20;

/// One allocator decision as `/status` shows it: where a runner went and why.
#[derive(Debug, Clone, PartialEq, Eq, Serialize)]
struct Placed {
    at: i64,
    class: Class,
    scope: Scope,
    /// `None`: no drone was eligible (see `/explain` for each rejection).
    drone: Option<String>,
    reason: Option<PlacementReason>,
    score: Option<i64>,
}

/// Running totals since the queen started.
#[derive(Debug, Clone, Default, PartialEq, Eq, Serialize)]
pub struct PlacementView {
    pub(crate) burst_cost_permille: u32,
    /// First pass counted.
    since: Option<i64>,
    passes: u64,
    /// Runner grants the allocator made.
    grants: u64,
    /// Of those, on paid burst drones.
    burst_grants: u64,
    /// The newest allocator decisions, with the chosen drone and reason.
    placed: VecDeque<Placed>,
}

impl PlacementView {
    /// Keep the newest of this pass's decisions.
    pub(crate) fn record_decisions(&mut self, at: i64, decisions: &[PlacementDecision]) {
        for d in decisions {
            if self.placed.len() == RECENT_DECISIONS {
                self.placed.pop_front();
            }
            let score = d.winner.as_deref().and_then(|w| {
                d.candidates
                    .iter()
                    .find(|c| c.drone_id == w)
                    .and_then(|c| c.score)
            });
            self.placed.push_back(Placed {
                at,
                class: d.class,
                scope: d.scope,
                drone: d.winner.clone(),
                reason: d.reason,
                score,
            });
        }
    }

    /// Count one pass.
    pub(crate) fn record(&mut self, at: i64, grants: &[Grant], is_burst: impl Fn(&str) -> bool) {
        let n = |v: usize| u64::try_from(v).unwrap_or(u64::MAX);
        self.since.get_or_insert(at);
        self.passes += 1;
        self.grants += n(grants.len());
        self.burst_grants += n(grants.iter().filter(|g| is_burst(&g.drone_id)).count());
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn view_counts_every_grant_and_those_on_burst_drones() {
        let grant = |drone: &str| Grant {
            drone_id: drone.into(),
            class: Class::Medium,
            scope: Scope::Main,
            labels: vec![],
            mem_mib: 0,
            vcpu: 0,
        };
        let mut v = PlacementView::default();
        for at in 7..10 {
            v.record(at, &[grant("gcp-burst-a"), grant("wsl")], |d| {
                d.starts_with("gcp-burst-")
            });
        }
        assert_eq!(
            (v.since, v.passes, v.grants, v.burst_grants),
            (Some(7), 3, 6, 3)
        );
    }
}
