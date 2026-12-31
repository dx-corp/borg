//! Peak memory of finished work units: recorded per unit and summed up by
//! class. Nothing here changes what a unit reserves.

use std::collections::BTreeMap;

use serde::{Deserialize, Serialize};
use sqlx::Row;

use crate::classes::{Class, Classes};
use crate::jobmem::percentile;
use crate::store::{Store, StoreError};

/// Measured peaks of one class of unit, over the units the queen still keeps.
#[derive(Debug, Clone, PartialEq, Eq, Serialize, Deserialize)]
pub struct UnitClassPeaks {
    pub class: Class,
    /// What every unit of the class reserves, MiB.
    pub reserved_mib: u64,
    /// Finished units with a peak.
    pub measured: u64,
    /// Those whose peak leaves out the droppable page cache; the rest report
    /// summed RSS.
    pub held: u64,
    /// Those whose peak was above `reserved_mib`.
    pub over_reserved: u64,
    pub p50_mib: u64,
    pub p95_mib: u64,
    pub max_mib: u64,
}

fn summarize(readings: &[(Class, u64, bool)], classes: &Classes) -> Vec<UnitClassPeaks> {
    let mut by_class: BTreeMap<Class, (Vec<u64>, u64)> = BTreeMap::new();
    for &(class, peak, held) in readings {
        let entry = by_class.entry(class).or_default();
        entry.0.push(peak);
        entry.1 += u64::from(held);
    }
    by_class
        .into_iter()
        .map(|(class, (mut peaks, held))| {
            peaks.sort_unstable();
            let reserved_mib = classes.spec(class).mem_mib;
            let over = peaks.iter().filter(|&&p| p > reserved_mib).count();
            UnitClassPeaks {
                class,
                reserved_mib,
                measured: u64::try_from(peaks.len()).unwrap_or(u64::MAX),
                held,
                over_reserved: u64::try_from(over).unwrap_or(u64::MAX),
                p50_mib: percentile(&peaks, 50),
                p95_mib: percentile(&peaks, 95),
                max_mib: percentile(&peaks, 100),
            }
        })
        .collect()
}

impl Store {
    /// Record the peaks `drone` measured for its unit `id`. A drone that
    /// measured nothing leaves the row alone.
    pub async fn record_unit_peaks(
        &self,
        id: &str,
        drone: &str,
        rss_mib: Option<u64>,
        held_mib: Option<u64>,
    ) -> Result<(), StoreError> {
        if rss_mib.is_none() && held_mib.is_none() {
            return Ok(());
        }
        let mib = |v: Option<u64>| v.map(|v| i64::try_from(v).unwrap_or(i64::MAX));
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        sqlx::query(
            "UPDATE units SET peak_rss_mib = ?, peak_held_mib = ? WHERE id = ? AND drone = ?",
        )
        .bind(mib(rss_mib))
        .bind(mib(held_mib))
        .bind(id)
        .bind(drone)
        .execute(&self.pool)
        .await?;
        Ok(())
    }

    /// Peaks by class over the finished units still kept. A cancelled unit was
    /// stopped early, so its peak says little and is left out.
    pub async fn unit_class_peaks(
        &self,
        classes: &Classes,
    ) -> Result<Vec<UnitClassPeaks>, StoreError> {
        // sqlx-runtime-query: standalone-buildable SQLite store; the query! macros need a build-time database
        let rows = sqlx::query(
            "SELECT class, COALESCE(peak_held_mib, peak_rss_mib) AS peak, peak_held_mib IS NOT NULL AS held
             FROM units
             WHERE state IN ('done', 'failed') AND cancel_requested = 0
               AND COALESCE(peak_held_mib, peak_rss_mib) IS NOT NULL",
        )
        .fetch_all(&self.pool)
        .await?;
        let readings = rows
            .iter()
            .map(|r| {
                let class: String = r.get("class");
                let class = serde_json::from_str(&format!("\"{class}\""))
                    .map_err(|e| StoreError::Corrupt(e.to_string()))?;
                let peak = u64::try_from(r.get::<i64, _>("peak")).unwrap_or(0);
                Ok((class, peak, r.get::<i64, _>("held") != 0))
            })
            .collect::<Result<Vec<_>, StoreError>>()?;
        Ok(summarize(&readings, classes))
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn peaks_are_summed_up_by_class_against_what_the_class_reserves() {
        let classes = Classes::default();
        let reserved = classes.spec(Class::Heavy).mem_mib;
        let readings = [
            (Class::Heavy, 9_000, true),
            (Class::Heavy, reserved + 1, true),
            (Class::Heavy, 4_000, false),
            (Class::Light, 100, true),
        ];
        let out = summarize(&readings, &classes);
        assert_eq!(out.len(), 2, "a class with no reading is not listed");
        let heavy = out.iter().find(|c| c.class == Class::Heavy).unwrap();
        assert_eq!((heavy.measured, heavy.held, heavy.over_reserved), (3, 2, 1));
        assert_eq!(
            (heavy.p50_mib, heavy.p95_mib, heavy.max_mib),
            (9_000, reserved + 1, reserved + 1)
        );
        assert_eq!(heavy.reserved_mib, reserved);
    }
}
