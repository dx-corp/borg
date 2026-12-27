//! Placement history captured by the allocator, rather than reconstructed from
//! today's fleet. Capacity and reservations change after each grant, so
//! `/status` cannot explain an earlier choice. The existing queen SQLite store
//! owns this bounded diagnostic history; it contains no argv, env or tokens.

use std::fmt::Write as _;

use serde::{Deserialize, Serialize};

use crate::allocator::PlacementDecision;
use crate::secret::Secret;

/// Both the row count and per-row size are bounded. Old decisions are deleted
/// transactionally on insert; dropping this table loses diagnostics only.
pub const MAX_HISTORY: i64 = 1000;
pub const MAX_DECISION_BYTES: usize = 128 * 1024;
pub const MAX_QUERY_ROWS: i64 = 20;

#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PlacementKind {
    Runner,
    Unit,
}

impl PlacementKind {
    pub fn as_str(self) -> &'static str {
        match self {
            Self::Runner => "runner",
            Self::Unit => "unit",
        }
    }
}

/// Allocator selection is not proof that minting or the persisted unit lease
/// succeeded. Record the result only after the owning operation finishes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum PlacementOutcome {
    Granted,
    Unplaced,
    Failed,
}

pub struct PlacementRecord<'a> {
    pub at: i64,
    pub kind: PlacementKind,
    pub key: &'a str,
    pub client: Option<&'a str>,
    pub outcome: PlacementOutcome,
    pub decision: &'a PlacementDecision,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct HistoryEntry {
    pub id: i64,
    pub at: i64,
    pub kind: PlacementKind,
    pub key: String,
    pub outcome: PlacementOutcome,
    pub decision: PlacementDecision,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct Explanation {
    pub key: String,
    /// Empty explicitly means no retained decision, not successful placement.
    pub history: Vec<HistoryEntry>,
    pub retention_limit: i64,
    /// For a runner label, while the burst enrollment circuit breaker is
    /// tripped: why no Compute Engine drone is being added for this demand.
    #[serde(default, skip_serializing_if = "Option::is_none")]
    pub burst_breaker: Option<String>,
}

impl Explanation {
    pub fn new(key: impl Into<String>, history: Vec<HistoryEntry>) -> Self {
        Self {
            key: key.into(),
            history,
            retention_limit: MAX_HISTORY,
            burst_breaker: None,
        }
    }
}

pub fn render_text(report: &Explanation) -> String {
    let mut out = String::new();
    if let Some(line) = &report.burst_breaker {
        let _ = writeln!(out, "{line}");
    }
    if report.history.is_empty() {
        let _ = writeln!(out, "{}: no retained placement decision", report.key);
        return out;
    }
    for row in &report.history {
        let d = &row.decision;
        let _ = writeln!(
            out,
            "{} {} at {}: {:?}, selected {} (grant order {}){}",
            row.kind.as_str(),
            row.key,
            row.at,
            row.outcome,
            d.winner.as_deref().unwrap_or("none"),
            d.grant_order,
            d.reason
                .map(|r| format!(", reason {r:?}"))
                .unwrap_or_default()
        );
        let _ = writeln!(
            out,
            "  {} {} needs {} vCPU / {} MiB; pressure {}",
            d.class,
            d.scope.as_str(),
            d.requested.vcpu,
            d.requested.mem_mib,
            d.pressure
        );
        if let Some(family) = &d.sized_for {
            let _ = writeln!(out, "  sized for {family}: {} MiB", d.requested.mem_mib);
        }
        for skip in &d.skipped {
            let _ = writeln!(
                out,
                "  skipped {}: needs {} MiB, drone has {} MiB{}",
                skip.family,
                skip.need_mib,
                skip.most_room_mib,
                skip.drone_id
                    .as_deref()
                    .map(|id| format!(" ({id})"))
                    .unwrap_or_default()
            );
            if let Some(host) = &skip.reserved {
                let _ = writeln!(
                    out,
                    "  reserved {host} for {} (needs {} MiB, waited {}s)",
                    skip.family, skip.need_mib, skip.waited_secs
                );
            }
        }
        for host in &d.candidates {
            let _ = writeln!(
                out,
                "  {}: {} / {} MiB, {} / {} vCPU free; lease slots {:?}; score {:?} (profile {}, host {}, cost {}); {:?}; reservation {:?}",
                host.drone_id,
                host.room.mem_mib,
                host.budget.mem_mib,
                host.room.vcpu,
                host.budget.vcpu,
                host.room.leases_left,
                host.score,
                host.profile_score,
                host.host_score,
                host.cost_score,
                host.rejection_reasons,
                host.reserved_for
            );
            if !host.environment_checks.is_empty() {
                let _ = writeln!(out, "    environment checks: {:?}", host.environment_checks);
            }
            if !host.capability_checks.is_empty() {
                let _ = writeln!(out, "    capability checks: {:?}", host.capability_checks);
            }
        }
        if d.candidates.len() < d.total_candidates {
            let _ = writeln!(
                out,
                "  showing {} of {} considered hosts",
                d.candidates.len(),
                d.total_candidates
            );
        }
        if let Some(host) = &d.reservation {
            let _ = writeln!(out, "  reserved {host} for this demand to free enough room");
        }
    }
    out
}

/// A compact summary of one recorded allocator decision for status output.
pub fn placement_summary(entry: &HistoryEntry) -> String {
    let d = &entry.decision;
    if entry.outcome == PlacementOutcome::Granted {
        return format!("placed on {}", d.winner.as_deref().unwrap_or("a drone"));
    }
    let mut out = format!(
        "needs {} vCPU / {} MiB",
        d.requested.vcpu, d.requested.mem_mib
    );
    if let Some(reason) = d.reason {
        let _ = write!(out, "; {reason:?}");
    }
    if d.candidates.is_empty() {
        out.push_str("; no host of its platform was considered");
    }
    for host in d.candidates.iter().take(4) {
        let _ = write!(
            out,
            "; {}: {} MiB and {} vCPU free, {:?}",
            host.drone_id, host.room.mem_mib, host.room.vcpu, host.rejection_reasons
        );
    }
    if d.candidates.len() > 4 {
        let _ = write!(
            out,
            "; and {} more hosts",
            d.total_candidates.saturating_sub(4)
        );
    }
    if let Some(host) = &d.reservation {
        let _ = write!(out, "; {host} is reserved for it");
    }
    out
}

/// Why no host can take the unit as things stand, from the allocator's
/// newest decision about it: it was not placed, and every host considered
/// was turned down for something that waiting does not change (its trust
/// does not admit the scope, the class needs Docker it lacks, or the class
/// is blocked on it by the build environment contract or
/// `units.drone_classes`), or no host was considered at all. `None` when the
/// unit was placed, when any host is only short of room or under pressure,
/// and when no decision is retained: none of those is a reason to stop
/// waiting.
pub fn unplaceable(explanation: &Explanation) -> Option<String> {
    use crate::allocator::Rejection;
    let newest = explanation
        .history
        .iter()
        .max_by_key(|entry| (entry.at, entry.id))?;
    if newest.outcome != PlacementOutcome::Unplaced {
        return None;
    }
    let d = &newest.decision;
    if d.total_candidates > d.candidates.len() {
        // Some considered hosts are not in the record; they may have room.
        return None;
    }
    let standing = |r: &Rejection| {
        matches!(
            r,
            Rejection::Trust | Rejection::Docker | Rejection::Environment
        )
    };
    if !d
        .candidates
        .iter()
        .all(|host| host.rejection_reasons.iter().any(standing))
    {
        return None;
    }
    if d.candidates.is_empty() {
        return Some("the queen considered no host for it".to_owned());
    }
    let mut out = String::new();
    for host in d.candidates.iter().take(4) {
        if !out.is_empty() {
            out.push_str("; ");
        }
        let _ = write!(out, "{}: {:?}", host.drone_id, host.rejection_reasons);
    }
    Some(out)
}

/// Fetch the same typed history the CLI reads locally. Unit keys require the
/// existing client bearer token; runner labels expose runner metadata only.
pub async fn fetch(
    queen: &str,
    key: &str,
    token: Option<&Secret>,
) -> Result<Explanation, reqwest::Error> {
    let url = format!("{}/explain", queen.trim_end_matches('/'));
    let client = reqwest::Client::builder()
        .timeout(std::time::Duration::from_secs(15))
        .build()?;
    let mut request = client.get(url).query(&[("key", key)]);
    if let Some(token) = token {
        request = request.bearer_auth(token.expose());
    }
    request.send().await?.error_for_status()?.json().await
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::allocator::{
        AllocatorInput, Demand, DroneState, HostCaps, LargerHold, PrTurn, Rejection, allocate,
    };
    use crate::bid::ScoreWeights;
    use crate::classes::{Class, Classes, Scope};
    use crate::probe::{Capacity, HostKind};

    /// The allocator's own decision for one heavy pull-request unit on a
    /// single 128 GiB Mac that has no usable Docker.
    fn explained(outcome: PlacementOutcome) -> Explanation {
        let capacity = Capacity {
            hostname: "mac".into(),
            os: "macos".into(),
            arch: "aarch64".into(),
            kind: HostKind::Bare,
            vcpu: 16,
            mem_mib: 131_072,
            free_disk_mib: Some(500_000),
            docker_usable: false,
            mise_version: None,
            git_version: None,
        };
        let decision = allocate(&AllocatorInput {
            classes: Classes::default(),
            demand: vec![Demand {
                class: Class::Heavy,
                scope: Scope::Pr,
                count: 1,
            }],
            drones: vec![DroneState::from_capacity(
                "mac",
                &capacity,
                &HostCaps::default(),
            )],
            leases: vec![],
            warm_floors: vec![],
            queue_ages: vec![],
            served: vec![],
            starvation_after_secs: None,
            weights: ScoreWeights::default(),
            admission: None,
            pr_turn: PrTurn::default(),
            larger_hold: LargerHold::default(),
            mint_mem_mib: Default::default(),
            mint_fit: Default::default(),
        })
        .decisions
        .remove(0);
        Explanation::new(
            "u-1",
            vec![HistoryEntry {
                id: 1,
                at: 100,
                kind: PlacementKind::Unit,
                key: "u-1".into(),
                outcome,
                decision,
            }],
        )
    }

    #[test]
    fn a_unit_no_host_can_ever_take_is_told_from_one_that_only_has_to_wait() {
        // Heavy work needs Docker by default; this Mac has none.
        let docker = explained(PlacementOutcome::Unplaced);
        let host = &docker.history[0].decision.candidates[0];
        assert!(
            host.rejection_reasons.contains(&Rejection::Docker),
            "{host:?}"
        );
        assert_eq!(unplaceable(&docker).as_deref(), Some("mac: [Docker]"));

        // The same host merely full: waiting is the right thing.
        let mut full = docker.clone();
        full.history[0].decision.candidates[0].rejection_reasons =
            vec![Rejection::Memory, Rejection::ClassCap];
        assert_eq!(unplaceable(&full), None);
        // One host that can never take it and one that is only full.
        let mut mixed = docker.clone();
        let mut second = mixed.history[0].decision.candidates[0].clone();
        second.drone_id = "mac-2".into();
        second.rejection_reasons = vec![Rejection::Memory];
        mixed.history[0].decision.candidates.push(second);
        mixed.history[0].decision.total_candidates = 2;
        assert_eq!(unplaceable(&mixed), None);
        // A class the queen keeps off the drone reads as an environment block.
        let mut blocked = docker.clone();
        blocked.history[0].decision.candidates[0].rejection_reasons =
            vec![Rejection::Environment, Rejection::Memory];
        assert_eq!(
            unplaceable(&blocked).as_deref(),
            Some("mac: [Environment, Memory]")
        );
        // No host of the platform at all.
        let mut none = docker.clone();
        none.history[0].decision.candidates.clear();
        none.history[0].decision.total_candidates = 0;
        assert_eq!(
            unplaceable(&none).as_deref(),
            Some("the queen considered no host for it")
        );
        // Hosts the record truncated may have room.
        let mut truncated = docker.clone();
        truncated.history[0].decision.total_candidates = 200;
        assert_eq!(unplaceable(&truncated), None);
        // Placed, or nothing retained: keep waiting.
        assert_eq!(unplaceable(&explained(PlacementOutcome::Granted)), None);
        assert_eq!(unplaceable(&Explanation::new("u-1", Vec::new())), None);
    }
}
