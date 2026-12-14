//! Local SQLite leader elections. The kernel lock remains held while any
//! serving task has the Queen, even if shutdown abandoned a task. GitHub has
//! no conditional mint API, so a database epoch alone would not fence a mint
//! already in flight when the lease expires.

use std::fs::{File, OpenOptions, TryLockError};
use std::path::Path;
use std::sync::Arc;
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
    pub epoch: u64,
}

impl LocalLeader {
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
                        epoch,
                    },
                    leader,
                ));
            }
            tokio::time::sleep(Duration::from_secs(1)).await;
        }
    }
}

/// Drive renewals independently of reconciliation and stop the listener if
/// leadership lapses. The operating system lock still fences the successor
/// until shutdown drains or abandons all work.
pub async fn leadership_lost(store: Arc<dyn LeaseStore>, mut leader: Leader, epoch: u64) {
    loop {
        tokio::time::sleep(Duration::from_secs(1)).await;
        let role = leader
            .step(store.as_ref(), OffsetDateTime::now_utc().unix_timestamp())
            .await;
        if role != (Role::Leader { epoch }) {
            tracing::error!(?role, "local Queen leadership lost");
            return;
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
