//! Reconcile per-pool burst enrollment outcomes with durable breaker state.

use super::Queen;
use crate::burst::BurstVm;

impl Queen {
    /// Count this pass's enrollment failures and successes into the circuit
    /// breaker, persist it when it changed, and log a trip.
    pub(super) async fn burst_breaker_pass(
        &self,
        cfg: &crate::burst::BurstSettings,
        (old, version): (crate::burst::Breakers, i64),
        (before, after): (&[BurstVm], &[BurstVm]),
        unhealthy: &[String],
        now: i64,
    ) {
        let mut tripped = Vec::new();
        let mut breakers = old.clone();
        for pool in cfg.pools() {
            let mut breaker = old.get(&pool.name).cloned().unwrap_or_default();
            if crate::burst::update_breaker(
                &mut breaker,
                &pool,
                cfg.breaker_failures,
                (before, after),
                unhealthy,
                now,
            ) {
                tripped.push(pool.name.clone());
            }
            if breaker != crate::burst::Breaker::default() {
                breakers.insert(pool.name, breaker);
            } else {
                breakers.remove(&pool.name);
            }
        }
        let changed = (breakers != old).then_some((&breakers, version, now));
        match self.store.save_burst_pass(after, changed).await {
            Ok(true) => {}
            Ok(false) => {
                tracing::info!(
                    "burst: circuit breaker was reset during this pass; keeping the reset"
                );
                return;
            }
            Err(e) => {
                tracing::warn!("burst: persist VM records and enrollment breaker failed: {e}");
                // Re-read durable state before another pass. GCE reconciliation
                // will recover effects that already reached the provider.
                self.lock_burst().loaded = false;
                return;
            }
        }
        for pool in tripped {
            let breaker = &breakers[&pool];
            let reason = format!(
                "{pool}: {}; next probe VM at {} (borg queen-ctl burst reset-breaker closes it now)",
                breaker.reason.as_deref().unwrap_or_default(),
                breaker
                    .next_probe_at(cfg.breaker_retry_secs)
                    .map_or_else(String::new, crate::burst::utc_text),
            );
            tracing::warn!("burst_breaker_tripped: {reason}");
            if let Err(e) = self
                .store
                .record_health_event(now, "burst", "burst_breaker_tripped", &reason)
                .await
            {
                tracing::warn!("record burst_breaker_tripped failed: {e}");
            }
        }
    }
}
