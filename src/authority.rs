//! The deliberately small set of authority rows shared by Queens.

use std::collections::HashSet;
use std::sync::Arc;

use serde::{Deserialize, Serialize};
use tokio::sync::Mutex;

use crate::gcs_store::{GcsError, GcsObjectStore};
use crate::lead::{Generation, Precondition};
use crate::store::{AuthorityData, Store};
use crate::wake::BoxFuture;

pub(crate) const AUTHORITY_SCHEMA_VERSION: u32 = 1;
const AUTHORITY_OBJECT: &str = "queen-authority.json";

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct DroneTokenRecord {
    pub(crate) name: String,
    pub(crate) token_hash: String,
    pub(crate) enrolled_at: i64,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct ClientTokenRecord {
    pub(crate) name: String,
    pub(crate) token_hash: String,
    pub(crate) created_at: i64,
    pub(crate) max_scope: String,
    pub(crate) expires_at: Option<i64>,
}

#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub(crate) struct BurstBreakerRecord {
    pub(crate) failures: i64,
    pub(crate) tripped_at: Option<i64>,
    pub(crate) reason: Option<String>,
    pub(crate) updated_at: i64,
    pub(crate) version: i64,
    pub(crate) pools: Option<String>,
    pub(crate) pools_version: Option<i64>,
}

/// This is not a replica of the SQLite database: it contains only credentials,
/// operator overrides and the breaker state that cannot be reconstructed.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct AuthoritySnapshot {
    pub(crate) schema_version: u32,
    pub(crate) leader_epoch: u64,
    pub(crate) drone_tokens: Vec<DroneTokenRecord>,
    pub(crate) client_tokens: Vec<ClientTokenRecord>,
    pub(crate) control_overrides: Vec<crate::control::OverrideRow>,
    pub(crate) burst_breaker: Option<BurstBreakerRecord>,
}

impl AuthoritySnapshot {
    fn validate(&self) -> Result<(), AuthorityError> {
        if self.schema_version != AUTHORITY_SCHEMA_VERSION {
            return Err(AuthorityError::SchemaVersion(self.schema_version));
        }
        let mut drone_names = HashSet::new();
        let mut drone_hashes = HashSet::new();
        for record in &self.drone_tokens {
            if record.name.is_empty()
                || record.token_hash.is_empty()
                || !drone_names.insert(&record.name)
                || !drone_hashes.insert(&record.token_hash)
            {
                return Err(AuthorityError::Invalid(
                    "duplicate or empty drone token row".into(),
                ));
            }
        }
        let mut client_names = HashSet::new();
        let mut client_hashes = HashSet::new();
        for record in &self.client_tokens {
            if record.name.is_empty()
                || record.token_hash.is_empty()
                || !client_names.insert(&record.name)
                || !client_hashes.insert(&record.token_hash)
            {
                return Err(AuthorityError::Invalid(
                    "duplicate or empty client token row".into(),
                ));
            }
            if !crate::classes::Scope::ALL
                .iter()
                .any(|scope| scope.as_str() == record.max_scope.as_str())
            {
                return Err(AuthorityError::Invalid(
                    "client token has an invalid maximum scope".into(),
                ));
            }
        }
        crate::control::validate_authority_rows(&self.control_overrides)
            .map_err(AuthorityError::Invalid)?;
        if let Some(breaker) = &self.burst_breaker {
            if breaker.failures < 0
                || breaker.version < 0
                || breaker.version == i64::MAX
                || breaker.pools_version.is_some_and(|version| version < 0)
            {
                return Err(AuthorityError::Invalid(
                    "burst-breaker counters and versions must not be negative".into(),
                ));
            }
            if let Some(pools) = &breaker.pools {
                serde_json::from_str::<crate::burst::Breakers>(pools).map_err(|error| {
                    AuthorityError::Invalid(format!("burst-breaker pools are invalid: {error}"))
                })?;
            }
        }
        Ok(())
    }

    // An epoch-zero seed has no writer to mirror subsequent local revocations.
    // Only migrate permanent clients and already-inactive replay tombstones.
    fn validate_seed(&self) -> Result<(), AuthorityError> {
        if self.drone_tokens.is_empty() && self.client_tokens.is_empty() {
            return Err(AuthorityError::Invalid(
                "empty Queen enrollment database".into(),
            ));
        }
        let now = time::OffsetDateTime::now_utc().unix_timestamp();
        if self
            .client_tokens
            .iter()
            .any(|client| client.expires_at.is_some_and(|end| end > now))
        {
            return Err(AuthorityError::Invalid(
                "revoke active temporary clients or wait for expiry before bootstrap".into(),
            ));
        }
        Ok(())
    }

    fn with_epoch(mut self, leader_epoch: u64) -> Self {
        self.leader_epoch = leader_epoch;
        self
    }
}

impl From<AuthorityData> for AuthoritySnapshot {
    fn from(data: AuthorityData) -> Self {
        Self {
            schema_version: AUTHORITY_SCHEMA_VERSION,
            leader_epoch: 0,
            drone_tokens: data.drone_tokens,
            client_tokens: data.client_tokens,
            control_overrides: data.control_overrides,
            burst_breaker: data.burst_breaker,
        }
    }
}

impl From<AuthoritySnapshot> for AuthorityData {
    fn from(snapshot: AuthoritySnapshot) -> Self {
        Self {
            drone_tokens: snapshot.drone_tokens,
            client_tokens: snapshot.client_tokens,
            control_overrides: snapshot.control_overrides,
            burst_breaker: snapshot.burst_breaker,
        }
    }
}

#[derive(Debug, thiserror::Error)]
pub enum AuthorityError {
    #[error("shared authority object is not initialized")]
    NotInitialized,
    #[error("unsupported shared authority schema version {0}")]
    SchemaVersion(u32),
    #[error("shared authority epoch {stored} is newer than lease epoch {lease}")]
    StaleEpoch { stored: u64, lease: u64 },
    #[error("shared authority object changed during takeover")]
    PreconditionFailed,
    #[error("shared authority is invalid: {0}")]
    Invalid(String),
    #[error("shared authority store failed: {0}")]
    Store(String),
    #[error("local authority restore failed: {0}")]
    Local(String),
}

impl From<GcsError> for AuthorityError {
    fn from(error: GcsError) -> Self {
        match error {
            GcsError::PreconditionFailed => Self::PreconditionFailed,
            other => Self::Store(other.to_string()),
        }
    }
}

pub trait AuthorityObjectStore: Send + Sync {
    fn read<'a>(
        &'a self,
    ) -> BoxFuture<'a, Result<Option<(AuthoritySnapshot, Generation)>, AuthorityError>>;

    fn write<'a>(
        &'a self,
        snapshot: &'a AuthoritySnapshot,
        expected: Precondition,
    ) -> BoxFuture<'a, Result<Generation, AuthorityError>>;
}

pub(crate) trait AuthorityWriter: Send + Sync {
    fn write<'a>(
        &'a self,
        snapshot: &'a AuthoritySnapshot,
    ) -> BoxFuture<'a, Result<(), AuthorityError>>;
}

pub struct GcsAuthorityObjectStore {
    objects: Arc<GcsObjectStore>,
}

impl GcsAuthorityObjectStore {
    pub fn new(objects: Arc<GcsObjectStore>) -> Self {
        Self { objects }
    }
}

impl AuthorityObjectStore for GcsAuthorityObjectStore {
    fn read<'a>(
        &'a self,
    ) -> BoxFuture<'a, Result<Option<(AuthoritySnapshot, Generation)>, AuthorityError>> {
        Box::pin(async move {
            let value = self
                .objects
                .read::<AuthoritySnapshot>(AUTHORITY_OBJECT)
                .await?;
            if let Some((snapshot, _)) = &value {
                snapshot.validate()?;
            }
            Ok(value)
        })
    }

    fn write<'a>(
        &'a self,
        snapshot: &'a AuthoritySnapshot,
        expected: Precondition,
    ) -> BoxFuture<'a, Result<Generation, AuthorityError>> {
        Box::pin(async move {
            snapshot.validate()?;
            self.objects
                .write(AUTHORITY_OBJECT, snapshot, expected)
                .await
                .map_err(Into::into)
        })
    }
}

struct SharedAuthorityWriter {
    objects: Arc<dyn AuthorityObjectStore>,
    generation: Mutex<Generation>,
    leader_epoch: u64,
}

impl AuthorityWriter for SharedAuthorityWriter {
    fn write<'a>(
        &'a self,
        snapshot: &'a AuthoritySnapshot,
    ) -> BoxFuture<'a, Result<(), AuthorityError>> {
        Box::pin(async move {
            let mut generation = self.generation.lock().await;
            let snapshot = snapshot.clone().with_epoch(self.leader_epoch);
            let next = self
                .objects
                .write(&snapshot, Precondition::Generation(generation.clone()))
                .await?;
            *generation = next;
            Ok(())
        })
    }
}

/// One-time initialization from the existing authoritative SQLite database.
/// Normal Queen startup never creates a missing object from local state.
pub async fn bootstrap(
    objects: &dyn AuthorityObjectStore,
    store: &Store,
) -> Result<Generation, AuthorityError> {
    let snapshot = AuthoritySnapshot::from(
        store
            .authority_data()
            .await
            .map_err(|e| AuthorityError::Local(e.to_string()))?,
    );
    snapshot.validate()?;
    snapshot.validate_seed()?;
    objects.write(&snapshot, Precondition::Absent).await
}

/// A new lease holder must claim the authority object's generation before it
/// can restore state or accept any mutable traffic. The claim fences writers
/// from the previous epoch because their cached GCS generation is stale.
pub async fn take_over(
    objects: Arc<dyn AuthorityObjectStore>,
    store: &Store,
    leader_epoch: u64,
) -> Result<(), AuthorityError> {
    store.set_authority_ready(false);
    for _ in 0..8 {
        let Some((snapshot, generation)) = objects.read().await? else {
            return Err(AuthorityError::NotInitialized);
        };
        snapshot.validate()?;
        if snapshot.leader_epoch == 0 {
            snapshot.validate_seed()?;
        }
        if snapshot.leader_epoch > leader_epoch {
            return Err(AuthorityError::StaleEpoch {
                stored: snapshot.leader_epoch,
                lease: leader_epoch,
            });
        }
        let (snapshot, generation) = if snapshot.leader_epoch == leader_epoch {
            (snapshot, generation)
        } else {
            let claimed = snapshot.clone().with_epoch(leader_epoch);
            match objects
                .write(&claimed, Precondition::Generation(generation))
                .await
            {
                Ok(generation) => (claimed, generation),
                Err(AuthorityError::PreconditionFailed) => continue,
                Err(error) => return Err(error),
            }
        };
        store
            .replace_authority_data(&snapshot.clone().into())
            .await
            .map_err(|e| AuthorityError::Local(e.to_string()))?;
        let writer: Arc<dyn AuthorityWriter> = Arc::new(SharedAuthorityWriter {
            objects,
            generation: Mutex::new(generation),
            leader_epoch,
        });
        store.attach_authority_writer(writer).await;
        store.set_authority_ready(true);
        return Ok(());
    }
    Err(AuthorityError::PreconditionFailed)
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::classes::Scope;
    use crate::store::StoreError;

    #[derive(Default)]
    struct MemoryObjects {
        value: Mutex<Option<(AuthoritySnapshot, Generation)>>,
        preconditions: Mutex<Vec<Precondition>>,
    }

    impl AuthorityObjectStore for MemoryObjects {
        fn read<'a>(
            &'a self,
        ) -> BoxFuture<'a, Result<Option<(AuthoritySnapshot, Generation)>, AuthorityError>>
        {
            Box::pin(async move { Ok(self.value.lock().await.clone()) })
        }

        fn write<'a>(
            &'a self,
            snapshot: &'a AuthoritySnapshot,
            expected: Precondition,
        ) -> BoxFuture<'a, Result<Generation, AuthorityError>> {
            Box::pin(async move {
                self.preconditions.lock().await.push(expected.clone());
                let mut current = self.value.lock().await;
                let matches = match (&expected, current.as_ref()) {
                    (Precondition::Absent, None) => true,
                    (Precondition::Generation(expected), Some((_, actual))) => expected == actual,
                    _ => false,
                };
                if !matches {
                    return Err(AuthorityError::PreconditionFailed);
                }
                let next = current
                    .as_ref()
                    .map(|(_, generation)| generation.0.parse::<u64>().unwrap() + 1)
                    .unwrap_or(1);
                let generation = Generation(next.to_string());
                *current = Some((snapshot.clone(), generation.clone()));
                Ok(generation)
            })
        }
    }

    struct UnavailableObjects;

    impl AuthorityObjectStore for UnavailableObjects {
        fn read<'a>(
            &'a self,
        ) -> BoxFuture<'a, Result<Option<(AuthoritySnapshot, Generation)>, AuthorityError>>
        {
            Box::pin(async { Err(AuthorityError::Store("offline".into())) })
        }

        fn write<'a>(
            &'a self,
            _snapshot: &'a AuthoritySnapshot,
            _expected: Precondition,
        ) -> BoxFuture<'a, Result<Generation, AuthorityError>> {
            Box::pin(async { Err(AuthorityError::Store("offline".into())) })
        }
    }

    async fn seeded_store() -> (Store, AuthorityData) {
        let store = Store::open_in_memory().await.unwrap();
        let now = time::OffsetDateTime::now_utc().unix_timestamp();
        // sqlx-runtime-query: this standalone crate has no checked-in .sqlx metadata or build-time database
        sqlx::query("INSERT INTO drone_tokens (name, token_hash, enrolled_at) VALUES (?, ?, ?)")
            .bind("drone-a")
            .bind("drone-hash-a")
            .bind(now)
            .execute(&store.pool)
            .await
            .unwrap();
        // sqlx-runtime-query: this standalone crate has no checked-in .sqlx metadata or build-time database
        sqlx::query(
            "INSERT INTO clients (name, token_hash, created_at, max_scope, expires_at) \
             VALUES (?, ?, ?, ?, ?)",
        )
        .bind("client-a")
        .bind("client-hash-a")
        .bind(now)
        .bind(Scope::Deploy.as_str())
        .bind(None::<i64>)
        .execute(&store.pool)
        .await
        .unwrap();
        // sqlx-runtime-query: this standalone crate has no checked-in .sqlx metadata or build-time database
        sqlx::query(
            "INSERT INTO control_overrides (key, value, set_at, actor, reason) \
             VALUES ('burst.enabled', 'false', ?, 'operator', 'maintenance')",
        )
        .bind(now)
        .execute(&store.pool)
        .await
        .unwrap();
        let pools = serde_json::json!({
            "borg-gce-shared": {
                "failures": 3,
                "tripped_at": now,
                "reason": "bootstrap failure"
            }
        });
        // sqlx-runtime-query: this standalone crate has no checked-in .sqlx metadata or build-time database
        sqlx::query(
            "INSERT INTO burst_breaker \
             (id, failures, tripped_at, reason, updated_at, version, pools, pools_version) \
             VALUES (1, 3, ?, ?, ?, 8, ?, 8)",
        )
        .bind(now)
        .bind("bootstrap failure")
        .bind(now)
        .bind(pools.to_string())
        .execute(&store.pool)
        .await
        .unwrap();
        let authority = store.authority_data().await.unwrap();
        (store, authority)
    }

    #[tokio::test]
    async fn cutover_rejects_empty_sources_and_stale_temporary_access() {
        let objects = Arc::new(MemoryObjects::default());
        let empty = Store::open_in_memory().await.unwrap();
        assert!(matches!(
            bootstrap(objects.as_ref(), &empty).await,
            Err(AuthorityError::Invalid(_))
        ));
        let (source, data) = seeded_store().await;
        let mut seed = AuthoritySnapshot::from(data);
        seed.client_tokens[0].expires_at =
            Some(time::OffsetDateTime::now_utc().unix_timestamp() + 3600);
        source
            .replace_authority_data(&seed.clone().into())
            .await
            .unwrap();
        assert!(matches!(
            bootstrap(objects.as_ref(), &source).await,
            Err(AuthorityError::Invalid(_))
        ));
        assert!(objects.read().await.unwrap().is_none());

        // An old, already-published seed cannot undo a local revocation either.
        assert!(
            crate::client_registration::revoke(&source, "client-a")
                .await
                .unwrap()
        );
        let stale = Arc::new(MemoryObjects::default());
        stale.write(&seed, Precondition::Absent).await.unwrap();
        assert!(matches!(
            take_over(stale, &source, 1).await,
            Err(AuthorityError::Invalid(_))
        ));
        assert!(!source.authority_ready());
        assert_eq!(
            source.authority_data().await.unwrap().client_tokens[0].expires_at,
            Some(0)
        );

        bootstrap(objects.as_ref(), &source).await.unwrap();
        take_over(objects, &empty, 2).await.unwrap();
        assert_eq!(
            empty.authority_data().await.unwrap().client_tokens[0].expires_at,
            Some(0)
        );
        assert!(
            empty
                .client_for_token_hash("client-hash-a")
                .await
                .unwrap()
                .is_none()
        );
    }

    #[tokio::test]
    async fn takeover_loads_authority_before_readiness_and_cas_writes_each_change() {
        let (source, expected) = seeded_store().await;
        let objects = Arc::new(MemoryObjects::default());
        bootstrap(objects.as_ref(), &source).await.unwrap();

        let destination = Store::open_in_memory().await.unwrap();
        destination.set_authority_ready(false);
        let shared: Arc<dyn AuthorityObjectStore> = objects.clone();
        take_over(shared, &destination, 7).await.unwrap();

        assert!(destination.authority_ready());
        let restored = destination.authority_data().await.unwrap();
        assert_eq!(restored.drone_tokens, expected.drone_tokens);
        assert_eq!(restored.client_tokens, expected.client_tokens);
        assert_eq!(restored.control_overrides, expected.control_overrides);
        assert_eq!(restored.burst_breaker, expected.burst_breaker);
        assert_eq!(
            destination
                .drone_for_token_hash("drone-hash-a")
                .await
                .unwrap()
                .as_deref(),
            Some("drone-a")
        );
        assert_eq!(
            destination
                .client_for_token_hash("client-hash-a")
                .await
                .unwrap()
                .as_deref(),
            Some("client-a")
        );
        // sqlx-runtime-query: this standalone crate has no checked-in .sqlx metadata or build-time database
        let operational_rows: i64 = sqlx::query_scalar("SELECT COUNT(*) FROM drones")
            .fetch_one(&destination.pool)
            .await
            .unwrap();
        assert_eq!(
            operational_rows, 0,
            "takeover must not copy the full database"
        );

        destination
            .enroll("drone-b", "drone-hash-b", 42)
            .await
            .unwrap();
        let (snapshot, generation) = objects.read().await.unwrap().unwrap();
        assert_eq!(snapshot.leader_epoch, 7);
        assert_eq!(generation, Generation("3".into()));
        assert_eq!(snapshot.drone_tokens.len(), 2);
        assert_eq!(
            *objects.preconditions.lock().await,
            vec![
                Precondition::Absent,
                Precondition::Generation(Generation("1".into())),
                Precondition::Generation(Generation("2".into())),
            ]
        );
    }

    #[tokio::test]
    async fn failed_publish_signals_lease_release_and_keeps_authority_closed() {
        let (source, _) = seeded_store().await;
        let store = Store::open_in_memory().await.unwrap();
        let objects = Arc::new(MemoryObjects::default());
        bootstrap(objects.as_ref(), &source).await.unwrap();
        take_over(objects.clone(), &store, 1).await.unwrap();
        // Another writer has claimed the same object.
        let (snapshot, generation) = objects.read().await.unwrap().unwrap();
        objects
            .write(&snapshot, Precondition::Generation(generation))
            .await
            .unwrap();
        assert!(matches!(
            store.enroll("new", "new-hash", 42).await,
            Err(StoreError::Authority(_))
        ));
        tokio::time::timeout(std::time::Duration::from_secs(1), store.authority_failed())
            .await
            .unwrap();
        assert!(!store.authority_ready());
    }

    #[tokio::test]
    async fn failed_authority_load_keeps_store_follower_and_blocks_enrollment() {
        let store = Store::open_in_memory().await.unwrap();
        store.set_authority_ready(true);
        let result = take_over(Arc::new(UnavailableObjects), &store, 1).await;
        assert!(matches!(result, Err(AuthorityError::Store(_))));
        assert!(!store.authority_ready());
        assert!(matches!(
            store.enroll("drone-a", "hash-a", 1).await,
            Err(StoreError::AuthorityNotReady)
        ));
        assert!(matches!(
            store
                .enroll_client_scoped("client-a", "hash-a", Scope::Pr, 1)
                .await,
            Err(StoreError::AuthorityNotReady)
        ));
    }

    #[tokio::test]
    async fn invalid_authority_keeps_store_follower_and_blocks_enrollment() {
        let objects = Arc::new(MemoryObjects::default());
        *objects.value.lock().await = Some((
            AuthoritySnapshot {
                schema_version: AUTHORITY_SCHEMA_VERSION,
                leader_epoch: 0,
                drone_tokens: Vec::new(),
                client_tokens: vec![ClientTokenRecord {
                    name: "client-a".into(),
                    token_hash: "client-hash-a".into(),
                    created_at: 1,
                    max_scope: "unknown".into(),
                    expires_at: None,
                }],
                control_overrides: Vec::new(),
                burst_breaker: None,
            },
            Generation("1".into()),
        ));
        let store = Store::open_in_memory().await.unwrap();
        let result = take_over(objects, &store, 1).await;

        assert!(matches!(result, Err(AuthorityError::Invalid(_))));
        assert!(!store.authority_ready());
        assert!(matches!(
            store.enroll("drone-a", "hash-a", 1).await,
            Err(StoreError::AuthorityNotReady)
        ));
    }

    #[tokio::test]
    async fn restored_drone_token_can_be_revoked_before_its_first_heartbeat() {
        let (source, _) = seeded_store().await;
        let objects = Arc::new(MemoryObjects::default());
        bootstrap(objects.as_ref(), &source).await.unwrap();
        let destination = Store::open_in_memory().await.unwrap();
        destination.set_authority_ready(false);
        take_over(objects.clone(), &destination, 1).await.unwrap();

        assert!(destination.drones().await.unwrap().is_empty());
        assert_eq!(destination.remove_drone("drone-a").await.unwrap(), Some(0));
        assert!(
            destination
                .drone_for_token_hash("drone-hash-a")
                .await
                .unwrap()
                .is_none()
        );
        let (snapshot, _) = objects.read().await.unwrap().unwrap();
        assert!(snapshot.drone_tokens.is_empty());
    }
}
