use super::Queen;
use time::OffsetDateTime;

impl Queen {
    #[must_use]
    pub fn with_local_leader(mut self, leader: crate::local_lead::LocalLeader) -> Self {
        self.local_leader = Some(leader);
        self
    }

    pub(super) fn check_mint_authority(&self) -> Result<(), crate::store::StoreError> {
        if self.shared_leadership.is_some() && !self.is_leader() {
            return Err(crate::store::StoreError::AuthorityNotReady);
        }
        if self
            .local_leader
            .as_ref()
            .is_some_and(|leader| !leader.is_current())
        {
            return Err(crate::store::StoreError::AuthorityNotReady);
        }
        if self
            .cfg
            .leadership
            .as_ref()
            .is_some_and(|settings| settings.enabled)
        {
            if self.local_leader.is_none() && self.shared_leadership.is_none() {
                return Err(crate::store::StoreError::AuthorityNotReady);
            }
            self.store.require_authority_ready()?;
        }
        Ok(())
    }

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
