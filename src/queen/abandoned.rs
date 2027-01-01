//! Dropping queued units nobody waits for any more.
//!
//! A client killed while its unit is queued cannot cancel it, and the unit
//! would then take a machine from work somebody wants. Only units whose
//! clients all said they stay connected are dropped (see
//! [`crate::units::SubmitUnit::attached`]); a detached submission never is.

use crate::store::StoreError;
use crate::units::CHECK_IN_SECS;

use super::Queen;

/// The longest gap between two passes that still counts as listening
/// throughout: after a longer one the queen was down, suspended or not the
/// leader, and its clients could not check in.
const LONGEST_GAP_SECS: i64 = 120;

/// An unbroken run of passes.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(super) struct Listening {
    since: i64,
    last: i64,
}

impl Listening {
    fn heard(before: Option<Self>, now: i64) -> Self {
        let since = before
            .filter(|b| now - b.last <= LONGEST_GAP_SECS)
            .map_or(now, |b| b.since);
        Self { since, last: now }
    }

    /// Silence proves something only after clients had this long to speak.
    fn long_enough(self) -> bool {
        self.last - self.since >= CHECK_IN_SECS
    }
}

impl Queen {
    pub(super) async fn drop_abandoned_units(&self, now: i64) -> Result<(), StoreError> {
        let listening = {
            let mut state = self.listening.lock().expect("listening lock");
            let heard = Listening::heard(*state, now);
            *state = Some(heard);
            heard
        };
        if !listening.long_enough() {
            return Ok(());
        }
        let dropped = self.store.drop_abandoned_units(now).await?;
        if !dropped.is_empty() {
            tracing::info!(?dropped, "dropped queued work units nobody waits for");
        }
        Ok(())
    }
}
