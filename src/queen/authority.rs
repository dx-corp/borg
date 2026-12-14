use super::Queen;
use time::OffsetDateTime;

impl Queen {
    pub fn store(&self) -> &crate::store::Store {
        &self.store
    }
}

pub(super) fn record_unready_tick(queen: &Queen, now: OffsetDateTime) -> bool {
    if queen.store.authority_ready() {
        return false;
    }
    queen.update_snapshot(|snapshot| {
        snapshot.last_tick_at = Some(now.unix_timestamp());
        snapshot.last_error = Some("shared authority is not ready".into());
    });
    true
}
