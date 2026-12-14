use std::sync::RwLock;

use serde::Serialize;

use super::Queen;

#[derive(Debug, Clone, Serialize)]
pub struct LeadershipStatus {
    pub role: &'static str,
    pub leader: Option<String>,
    pub epoch: u64,
}

#[derive(Clone)]
struct SharedRoleView {
    status: LeadershipStatus,
    leader_url: Option<String>,
    lease_expires_at: Option<i64>,
}

impl SharedRoleView {
    fn is_leader_at(&self, now: i64) -> bool {
        self.status.role == "leader" && self.lease_expires_at.is_some_and(|expires| now < expires)
    }

    fn holds_epoch_at(&self, epoch: u64, now: i64) -> bool {
        self.status.epoch == epoch && self.is_leader_at(now)
    }

    fn status_at(&self, now: i64) -> LeadershipStatus {
        let mut status = self.status.clone();
        if status.role == "leader" && !self.is_leader_at(now) {
            status.role = "follower";
            status.leader = None;
        }
        status
    }
}

pub(super) struct SharedLeadership {
    advertise_url: String,
    role: RwLock<SharedRoleView>,
}

impl Queen {
    pub(super) fn mint_runner_name(&self, prefix: &str, drone: &str, lease: &str) -> String {
        if self.local_leader.is_some() || self.shared_leadership.is_some() {
            crate::lead::runner_name(prefix, drone, self.leadership_epoch(), lease)
        } else {
            format!("{prefix}{drone}-{lease}")
        }
    }

    #[must_use]
    pub fn with_shared_leadership(mut self, advertise_url: String) -> Self {
        self.shared_leadership = Some(SharedLeadership {
            advertise_url,
            role: RwLock::new(SharedRoleView {
                status: LeadershipStatus {
                    role: "follower",
                    leader: None,
                    epoch: 0,
                },
                leader_url: None,
                lease_expires_at: None,
            }),
        });
        self
    }

    pub fn set_shared_role(&self, role: &crate::lead::Role) {
        self.set_shared_role_with_expiry(role, None);
    }

    pub(crate) fn set_shared_role_with_expiry(
        &self,
        role: &crate::lead::Role,
        lease_expires_at: Option<i64>,
    ) {
        let Some(shared) = &self.shared_leadership else {
            return;
        };
        let mut view = match role {
            crate::lead::Role::Leader { epoch } => SharedRoleView {
                status: LeadershipStatus {
                    role: "leader",
                    leader: Some(shared.advertise_url.clone()),
                    epoch: *epoch,
                },
                leader_url: Some(shared.advertise_url.clone()),
                lease_expires_at: None,
            },
            crate::lead::Role::Follower {
                leader,
                leader_url,
                epoch,
            } => SharedRoleView {
                status: LeadershipStatus {
                    role: "follower",
                    leader: leader_url.clone().or_else(|| leader.clone()),
                    epoch: *epoch,
                },
                leader_url: leader_url.clone(),
                lease_expires_at: None,
            },
        };
        if matches!(role, crate::lead::Role::Leader { .. }) {
            view.lease_expires_at = lease_expires_at;
        }
        if let Ok(mut current) = shared.role.write() {
            *current = view;
        }
    }

    pub fn is_leader(&self) -> bool {
        let now = time::OffsetDateTime::now_utc().unix_timestamp();
        if let Some(shared) = &self.shared_leadership {
            return shared
                .role
                .read()
                .is_ok_and(|current| current.is_leader_at(now));
        }
        self.local_leader
            .as_ref()
            .is_none_or(crate::local_lead::LocalLeader::is_current)
    }

    pub fn is_leader_epoch(&self, epoch: u64) -> bool {
        let now = time::OffsetDateTime::now_utc().unix_timestamp();
        if let Some(shared) = &self.shared_leadership {
            return shared
                .role
                .read()
                .is_ok_and(|current| current.holds_epoch_at(epoch, now));
        }
        self.is_leader() && self.leadership_epoch() == epoch
    }

    pub fn shared_leadership_enabled(&self) -> bool {
        self.shared_leadership.is_some()
    }

    pub fn leadership_status(&self) -> Option<LeadershipStatus> {
        self.shared_leadership
            .as_ref()?
            .role
            .read()
            .ok()
            .map(|current| current.status_at(time::OffsetDateTime::now_utc().unix_timestamp()))
    }

    pub fn follower_leader_url(&self) -> Option<String> {
        let shared = self.shared_leadership.as_ref()?;
        shared.role.read().ok().and_then(|current| {
            (current.status.role == "follower")
                .then(|| current.leader_url.clone())
                .flatten()
        })
    }

    pub fn leadership_epoch(&self) -> u64 {
        self.shared_leadership
            .as_ref()
            .and_then(|shared| shared.role.read().ok().map(|current| current.status.epoch))
            .or_else(|| self.local_leader.as_ref().map(|leader| leader.epoch))
            .unwrap_or(0)
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    #[test]
    fn shared_leader_expires_at_the_lease_deadline() {
        let view = SharedRoleView {
            status: LeadershipStatus {
                role: "leader",
                leader: Some("https://queen.example.test".into()),
                epoch: 7,
            },
            leader_url: Some("https://queen.example.test".into()),
            lease_expires_at: Some(100),
        };

        assert!(view.is_leader_at(99));
        assert!(!view.is_leader_at(100));
        assert_eq!(view.status_at(100).role, "follower");
        assert_eq!(view.status_at(100).leader, None);
    }

    #[test]
    fn former_leader_cannot_complete_work_under_a_successor_epoch() {
        let leader = SharedRoleView {
            status: LeadershipStatus {
                role: "leader",
                leader: Some("https://queen.example.test".into()),
                epoch: 7,
            },
            leader_url: Some("https://queen.example.test".into()),
            lease_expires_at: Some(100),
        };
        let successor = SharedRoleView {
            status: LeadershipStatus {
                role: "follower",
                leader: Some("https://successor.example.test".into()),
                epoch: 8,
            },
            leader_url: Some("https://successor.example.test".into()),
            lease_expires_at: None,
        };

        assert!(leader.holds_epoch_at(7, 99));
        assert!(!successor.holds_epoch_at(7, 99));
        assert!(!leader.holds_epoch_at(7, 100));
    }
}
