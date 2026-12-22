//! Placement score weights, the learned-profile term and demand pressure.
//!
//! Everything is integers (permille) so scoring is deterministic and `Eq`, and
//! the allocator ([`crate::allocator::allocate`]) stays a pure function.

use serde::{Deserialize, Serialize};

use crate::classes::Class;

/// 1.0 in permille.
pub const PERMILLE: u16 = 1000;

/// Weights of the score terms. Integers, so the result is exact.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ScoreWeights {
    /// Applied to the cost's excess over typical (permille); cheaper hosts
    /// score higher.
    pub cost: i64,
    /// Applied to a learned profile's speed excess over the fleet (permille),
    /// scaled by its confidence.
    pub profile_speed: i64,
    /// Applied to a learned profile's reliability shortfall (permille).
    pub profile_reliability: i64,
    /// Applied to the drone's current CPU pressure (permille; PSI, or the
    /// load estimate without PSI): a loaded host scores lower.
    pub(crate) host_pressure: i64,
    /// Applied to the share of the drone's vCPU budget still free (permille,
    /// divided by 1000) for medium and heavy work: an idle host scores higher
    /// than one already running builds.
    pub(crate) idle_share: i64,
    /// Applied to the share of a paid drone's vCPU budget in use (permille,
    /// divided by 1000), in place of the two terms above: fill one paid
    /// machine before using the next. Far below the cost term, so owned hosts
    /// still come first.
    pub(crate) paid_fill: i64,
}

impl Default for ScoreWeights {
    fn default() -> Self {
        Self {
            cost: 1,
            profile_speed: 1,
            profile_reliability: 3,
            host_pressure: 1,
            idle_share: 250,
            paid_fill: 1000,
        }
    }
}

/// What the queen has learned about a drone for one class, reduced to what the
/// score needs. See [`crate::profile`].
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ProfileScore {
    pub class: Class,
    /// 1000 = fleet speed.
    pub speed_permille: u32,
    pub speed_confidence_permille: u32,
    /// 1000 = no host-caused failures.
    pub reliability_permille: u32,
}

/// The score contribution of a learned profile: faster than the fleet adds (in
/// proportion to the evidence), host-caused failures subtract.
pub fn profile_term(p: &ProfileScore, w: &ScoreWeights) -> i64 {
    let speed = i64::from(p.speed_permille.clamp(500, 2000)) - 1000;
    let conf = i64::from(p.speed_confidence_permille.min(1000));
    let rel = i64::from(p.reliability_permille.min(1000)) - 1000;
    w.profile_speed * speed * conf / 1000 + w.profile_reliability * rel
}

/// Demand pressure for one class, as `/status` and `/explain` show it.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
pub struct ClassPressure {
    pub class: Class,
    /// 0 (nothing waiting for a runner) to 1000 (saturated or starving).
    pub pressure: u16,
}

/// Pressure (permille) from queued jobs that still need a runner
/// (`shortfall`), the idle slots the fleet has for the class, and whether any
/// queued job of the class has starved. 0 with no shortfall; 1000 when
/// starving or when the shortfall is at least twice the idle slots.
pub fn demand_pressure(shortfall: u32, idle_slots: u32, starving: bool) -> u16 {
    if shortfall == 0 {
        return 0;
    }
    if starving {
        return PERMILLE;
    }
    let p = u64::from(shortfall) * 500 / u64::from(idle_slots.max(1));
    u16::try_from(p.min(u64::from(PERMILLE))).unwrap_or(PERMILLE)
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn pressure_rises_with_shortfall_and_falls_with_idle_capacity() {
        assert_eq!(demand_pressure(0, 0, true), 0);
        assert_eq!(demand_pressure(1, 8, false), 62);
        assert_eq!(demand_pressure(4, 8, false), 250);
        assert_eq!(demand_pressure(1, 0, false), 500);
        assert_eq!(demand_pressure(2, 0, false), 1000);
        assert_eq!(demand_pressure(100, 1, false), 1000);
        assert_eq!(demand_pressure(1, 100, true), 1000);
    }

    #[test]
    fn profiles_add_for_speed_in_proportion_to_evidence_and_subtract_for_unreliability() {
        let w = ScoreWeights::default();
        let p = |speed, conf, rel| ProfileScore {
            class: Class::Light,
            speed_permille: speed,
            speed_confidence_permille: conf,
            reliability_permille: rel,
        };
        assert_eq!(profile_term(&p(1000, 1000, 1000), &w), 0);
        assert_eq!(profile_term(&p(1500, 1000, 1000), &w), 500);
        assert_eq!(profile_term(&p(1500, 500, 1000), &w), 250);
        assert_eq!(profile_term(&p(1500, 0, 1000), &w), 0);
        assert_eq!(profile_term(&p(1000, 1000, 800), &w), -600);
        assert_eq!(profile_term(&p(u32::MAX, 5000, u32::MAX), &w), 1000);
    }
}
