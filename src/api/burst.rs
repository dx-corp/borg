//! Prometheus metrics for the legacy aggregate and per-pool breakers.

use super::label_value;
use crate::control::BreakerView;

pub(super) fn breaker_metrics(
    br: &BreakerView,
    gauge: &mut impl FnMut(&str, &str, Vec<(String, f64)>),
    num: impl Fn(i64) -> f64,
) {
    gauge(
        "borg_burst_breaker_tripped",
        "1 when any burst pool's enrollment breaker is tripped.",
        vec![(String::new(), f64::from(u8::from(br.summary.tripped)))],
    );
    gauge(
        "borg_burst_breaker_failures",
        "Consecutive burst VMs that never enrolled since the last enrollment or reset.",
        vec![(String::new(), f64::from(br.summary.failures))],
    );
    gauge(
        "borg_burst_breaker_threshold",
        "Consecutive never-enrolled burst VMs that trip the breaker.",
        vec![(String::new(), f64::from(br.summary.threshold))],
    );
    gauge(
        "borg_burst_pool_breaker_tripped",
        "1 while the pool's enrollment circuit breaker is tripped.",
        br.pools
            .iter()
            .map(|(pool, b)| {
                (
                    format!("pool=\"{}\"", label_value(pool)),
                    f64::from(u8::from(b.tripped)),
                )
            })
            .collect(),
    );
    gauge(
        "borg_burst_pool_breaker_failures",
        "Consecutive enrollment failures in the pool.",
        br.pools
            .iter()
            .map(|(pool, b)| {
                (
                    format!("pool=\"{}\"", label_value(pool)),
                    f64::from(b.failures),
                )
            })
            .collect(),
    );
    gauge(
        "borg_burst_pool_breaker_probe_due_timestamp_seconds",
        "When the pool's enrollment breaker next allows a probe VM.",
        br.pools
            .iter()
            .filter_map(|(pool, b)| {
                Some((
                    format!("pool=\"{}\"", label_value(pool)),
                    num(b.next_probe_at?),
                ))
            })
            .collect(),
    );
}
