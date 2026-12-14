//! Local SQLite leader elections. The kernel lock remains held while any
//! serving task has the Queen, even if shutdown abandoned a task. GitHub has
//! no conditional mint API, so a database epoch alone would not fence a mint
//! already in flight when the lease expires.

use std::fs::{File, OpenOptions, TryLockError};
use std::path::Path;
use std::sync::Arc;
use std::sync::atomic::{AtomicI64, Ordering};
use std::time::Duration;

use sqlx::Row;
use time::OffsetDateTime;

use crate::lead::{
    Generation, LeadSettings, Leader, LeaseRecord, LeaseStore, LeaseStoreError, Precondition, Role,
};
use crate::store::Store;
use crate::wake::BoxFuture;

pub struct LocalLeader {
    _guard: File,
    deadline: Arc<AtomicI64>,
    pub epoch: u64,
}

impl LocalLeader {
    pub fn is_current(&self) -> bool {
        self.valid_at(OffsetDateTime::now_utc().unix_timestamp())
    }

    fn valid_at(&self, now: i64) -> bool {
        now < self.deadline.load(Ordering::Acquire)
    }

    pub fn monitor(&self) -> LeaseMonitor {
        LeaseMonitor {
            deadline: self.deadline.clone(),
            epoch: self.epoch,
        }
    }

    /// Wait for both the old process and its lease to be gone.
    pub async fn acquire(
        db_path: &Path,
        store: &dyn LeaseStore,
        settings: &LeadSettings,
    ) -> anyhow::Result<(Self, Leader)> {
        let mut lock_path = db_path.canonicalize()?.into_os_string();
        lock_path.push(".leader-lock");
        let guard = OpenOptions::new()
            .create(true)
            .truncate(false)
            .write(true)
            .open(lock_path)?;
        let mut leader = Leader::new(crate::queen::new_unit_id(), settings.clone())?;
        loop {
            match guard.try_lock() {
                Ok(()) => break,
                Err(TryLockError::WouldBlock) => tokio::time::sleep(Duration::from_secs(1)).await,
                Err(TryLockError::Error(e)) => return Err(e.into()),
            }
        }
        loop {
            let now = OffsetDateTime::now_utc().unix_timestamp();
            if let Role::Leader { epoch } = leader.step(store, now).await {
                tracing::info!(epoch, "acquired local Queen leadership");
                return Ok((
                    Self {
                        _guard: guard,
                        deadline: Arc::new(AtomicI64::new(leader.held_expires_at().unwrap_or(0))),
                        epoch,
                    },
                    leader,
                ));
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }
}

/// Only a successful renewal of this same epoch extends the mint window.
/// Dropping the monitor fences a draining pass, even during clean shutdown.
pub struct LeaseMonitor {
    deadline: Arc<AtomicI64>,
    epoch: u64,
}

impl Drop for LeaseMonitor {
    fn drop(&mut self) {
        self.deadline.store(0, Ordering::Release);
    }
}

impl LeaseMonitor {
    fn observe(&self, leader: &Leader, now: i64) -> bool {
        let end = leader.held_expires_at().unwrap_or(0);
        if leader.role() != &(Role::Leader { epoch: self.epoch }) || now >= end {
            self.deadline.store(0, Ordering::Release);
            return false;
        }
        self.deadline.store(end, Ordering::Release);
        true
    }

    pub async fn leadership_lost(self, store: Arc<dyn LeaseStore>, mut leader: Leader) {
        loop {
            tokio::time::sleep(Duration::from_secs(1)).await;
            let now = OffsetDateTime::now_utc().unix_timestamp();
            if now >= self.deadline.load(Ordering::Acquire) {
                return;
            }
            leader.step(store.as_ref(), now).await;
            if !self.observe(&leader, OffsetDateTime::now_utc().unix_timestamp()) {
                return;
            }
        }
    }
}

impl LeaseStore for Store {
    fn read(&self) -> BoxFuture<'_, Result<Option<(LeaseRecord, Generation)>, LeaseStoreError>> {
        Box::pin(async {
            // sqlx-runtime-query: standalone-buildable SQLite store
            let row = sqlx::query("SELECT holder, epoch, expires_at, generation FROM queen_leader WHERE singleton = 1")
                .fetch_optional(&self.pool).await.map_err(|e| LeaseStoreError::Unavailable(e.to_string()))?;
            row.map(|row| {
                let record = LeaseRecord {
                    holder: row.get("holder"),
                    leader_url: None,
                    epoch: u64::try_from(row.get::<i64, _>("epoch"))
                        .map_err(|e| LeaseStoreError::Unavailable(e.to_string()))?,
                    expires_at: row.get("expires_at"),
                };
                Ok((
                    record,
                    Generation(row.get::<i64, _>("generation").to_string()),
                ))
            })
            .transpose()
        })
    }

    fn write<'a>(
        &'a self,
        record: &'a LeaseRecord,
        expected: Precondition,
    ) -> BoxFuture<'a, Result<Generation, LeaseStoreError>> {
        Box::pin(async move {
            let previous = match expected {
                Precondition::Absent => 0,
                Precondition::Generation(generation) => generation
                    .0
                    .parse::<i64>()
                    .map_err(|e| LeaseStoreError::Unavailable(e.to_string()))?,
            };
            let next = previous.checked_add(1).ok_or_else(|| {
                LeaseStoreError::Unavailable("leader generation exhausted".into())
            })?;
            // sqlx-runtime-query: standalone-buildable SQLite store
            let changed = sqlx::query(
                "INSERT INTO queen_leader (singleton, holder, epoch, expires_at, generation)
                 SELECT 1, ?1, ?2, ?3, ?4 WHERE ?5 = 0 OR EXISTS (
                    SELECT 1 FROM queen_leader WHERE singleton = 1 AND generation = ?5
                 )
                 ON CONFLICT(singleton) DO UPDATE SET holder = excluded.holder, epoch = excluded.epoch,
                    expires_at = excluded.expires_at, generation = excluded.generation
                 WHERE queen_leader.generation = ?5",
            )
            .bind(&record.holder).bind(i64::try_from(record.epoch).map_err(|e| LeaseStoreError::Unavailable(e.to_string()))?)
            .bind(record.expires_at).bind(next).bind(previous)
            .execute(&self.pool).await.map_err(|e| LeaseStoreError::Unavailable(e.to_string()))?;
            if changed.rows_affected() == 0 {
                return Err(LeaseStoreError::PreconditionFailed);
            }
            Ok(Generation(next.to_string()))
        })
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[tokio::test]
    async fn draining_pass_cannot_mint_under_an_expired_or_replaced_epoch() {
        let db = Store::open_in_memory().await.unwrap();
        let settings = LeadSettings {
            ttl_secs: 30,
            renew_secs: 10,
        };
        let mut driver = Leader::new("one", settings).unwrap();
        assert_eq!(driver.step(&db, 100).await, Role::Leader { epoch: 1 });
        let guard = LocalLeader {
            _guard: tempfile::tempfile().unwrap(),
            deadline: Arc::new(AtomicI64::new(130)),
            epoch: 1,
        };
        let monitor = guard.monitor();
        assert!(guard.valid_at(129));
        assert!(!guard.valid_at(130));
        driver.step(&db, 110).await;
        assert!(monitor.observe(&driver, 110));
        assert!(guard.valid_at(130));
        assert_eq!(driver.step(&db, 140).await, Role::Leader { epoch: 2 });
        assert!(!monitor.observe(&driver, 140));
        assert!(!guard.valid_at(140));
        assert!(!guard.valid_at(100));
    }

    #[test]
    fn stopping_renewal_fences_an_in_flight_pass() {
        let guard = LocalLeader {
            _guard: tempfile::tempfile().unwrap(),
            deadline: Arc::new(AtomicI64::new(130)),
            epoch: 1,
        };
        let monitor = guard.monitor();
        assert!(guard.valid_at(120));
        drop(monitor);
        assert!(!guard.valid_at(120));
    }

    #[test]
    fn expired_local_leadership_is_not_current() {
        let expired_at = OffsetDateTime::now_utc().unix_timestamp().saturating_sub(1);
        let guard = LocalLeader {
            _guard: tempfile::tempfile().unwrap(),
            deadline: Arc::new(AtomicI64::new(expired_at)),
            epoch: 1,
        };
        assert!(!guard.is_current());
    }
}
