//! Which class of waiting unit goes first in a pass.

use std::collections::BTreeMap;

use crate::classes::{Class, Scope};
use crate::units::Unit;

/// How long each class of a scope has gone unserved once its oldest queued
/// unit is starving: that unit's age, capped by the time since a unit of the
/// class was last placed. Classes with waiting units so take turns, as deploy
/// classes do (`deploy_rank` in the allocator). With larger first only, heavy
/// units that keep arriving take the whole unit share and a medium unit is
/// never looked at (2026-12-31: a medium unit queued at 23:48 was still
/// waiting at 01:31 while heavy units queued after it had run).
pub(super) struct UnitTurns {
    now: i64,
    starvation_after_secs: Option<u64>,
    /// When the oldest queued unit of each key was submitted.
    oldest: BTreeMap<(Class, Scope), i64>,
    served: BTreeMap<(Class, Scope), i64>,
}

impl UnitTurns {
    pub(super) fn new(
        now: i64,
        starvation_after_secs: Option<u64>,
        queued: &[Unit],
        served: BTreeMap<(Class, Scope), i64>,
    ) -> Self {
        let mut oldest = BTreeMap::new();
        for u in queued {
            let at = oldest.entry((u.class, u.scope)).or_insert(u.created_at);
            *at = u.created_at.min(*at);
        }
        Self {
            now,
            starvation_after_secs,
            oldest,
            served,
        }
    }

    pub(super) fn starving(&self, created_at: i64) -> bool {
        self.starvation_after_secs
            .is_some_and(|after| self.since(created_at) >= after)
    }

    /// Seconds the class has gone unserved, higher first; 0 while none of its
    /// units is starving.
    pub(super) fn unserved_secs(&self, class: Class, scope: Scope) -> u64 {
        let key = (class, scope);
        let Some(&oldest) = self.oldest.get(&key).filter(|&&at| self.starving(at)) else {
            return 0;
        };
        self.since(self.served.get(&key).map_or(oldest, |&at| at.max(oldest)))
    }

    /// A unit of the class was placed in this pass.
    pub(super) fn placed(&mut self, class: Class, scope: Scope) {
        self.served.insert((class, scope), self.now);
    }

    fn since(&self, at: i64) -> u64 {
        u64::try_from(self.now.saturating_sub(at)).unwrap_or(0)
    }
}
