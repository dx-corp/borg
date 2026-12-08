//! The time of a call within a tick, on the tick's own clock.

use super::Queen;

impl Queen {
    /// `now` plus the time since the tick that started at `now` began: the
    /// moment of a call within that tick, on the same clock as every `now` the
    /// queen later compares it with. A burst VM stamped on the wall clock
    /// instead never reached the provisioning grace whenever a tick's `now`
    /// trailed the wall clock (as in every simulated tick), so a VM that never
    /// enrolled was neither deleted nor counted by the enrollment breaker.
    /// Outside that tick, `now`.
    pub(super) fn tick_clock(&self, now: i64) -> i64 {
        match *self.tick_started.lock().expect("tick start lock") {
            Some((started, at)) if started == now => {
                now.saturating_add(i64::try_from(at.elapsed().as_secs()).unwrap_or(i64::MAX))
            }
            _ => now,
        }
    }
}
