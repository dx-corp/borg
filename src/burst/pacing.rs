//! Spreading the day's dollars over the UTC budget day.
//!
//! The budget day resets at 00:00 UTC, 16:00 Pacific. Without pacing the
//! shared pools spend it first come, first served, and when the line is
//! reached every drone drains at once: on 2026-12-21 that was 15:15Z, 07:15
//! Pacific, and no shared machine ran for the rest of the working day while
//! 210 heavy pull-request jobs queued.
//!
//! With `burst.pacing`, `front_share` of a pool's line is there from the start
//! of the day and the rest is released evenly over it. A drone is created only
//! when what is released covers `cover_hours` more of every drone already
//! running and of the new one. So a pool nearing its line runs fewer drones for
//! longer instead of all of them until a sudden stop. What is not spent stays
//! released, and all of it is out by the end of the day.
//!
//! A drone past its retirement point is covered only until the cloud ends it,
//! so its replacement is not held back as if both ran the whole time.
//!
//! Pacing only holds back creates. It never drains a drone that is running;
//! only the caps in [`super::BudgetSettings`] do that. It applies inside those
//! caps and cannot raise them. Deploy-only pools are not paced, though what
//! they spend counts. A pool's own `reserve_usd_per_day` is already set aside
//! for it, so creates that fit inside it are not paced either.
//!
//! The replay in `tests/replay.rs` compares both rules on recorded days.

use serde::Deserialize;

use super::HOUR;

const DAY_SECS: i64 = 86_400;

/// `burst.pacing`: how the day's dollars are released.
#[derive(Debug, Clone, Copy, PartialEq, Deserialize)]
#[serde(deny_unknown_fields)]
pub struct PacingSettings {
    /// Share of the day's line available from 00:00 UTC, above 0 and at most 1.
    front_share: f64,
    /// Hours of every running drone, and of the new one, that must be covered
    /// before a create (less near the end of the day).
    cover_hours: f64,
}

impl PacingSettings {
    pub(super) fn problem(&self) -> Option<&'static str> {
        if !(self.front_share > 0.0 && self.front_share <= 1.0) {
            return Some("front_share must be above 0 and at most 1");
        }
        if !(self.cover_hours > 0.0 && self.cover_hours <= 24.0) {
            return Some("cover_hours must be above 0 and at most 24");
        }
        None
    }

    /// The share of the day's line released `secs` into the budget day.
    fn released(&self, secs: i64) -> f64 {
        let day = hours(secs.clamp(0, DAY_SECS)) / 24.0;
        self.front_share + (1.0 - self.front_share) * day
    }

    /// Hours a create at `now` must cover: `cover_hours`, or what is left of
    /// the budget day starting at `day`.
    pub(super) fn span(&self, (day, now): (i64, i64)) -> f64 {
        self.cover_hours.min(hours(day + DAY_SECS - now))
    }

    /// Whether `spent` dollars plus drones costing `rate` dollars an hour stay
    /// within what is released of `line`, `cover_hours` from `now` or at the
    /// end of the budget day starting at `day`, whichever is first.
    pub(super) fn covers(&self, line: f64, spent: f64, rate: f64, (day, now): (i64, i64)) -> bool {
        let span = self.span((day, now));
        let released = self.released(now - day) + (1.0 - self.front_share) * span / 24.0;
        spent + rate * span <= line * released
    }
}

/// Seconds within a day or so as hours, exactly.
fn hours(secs: i64) -> f64 {
    f64::from(i32::try_from(secs).unwrap_or(i32::MAX)) / HOUR
}
