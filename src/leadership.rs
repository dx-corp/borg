use std::sync::Arc;
use std::time::Duration;

use crate::authority::AuthorityObjectStore;
use crate::lead::{LeadSettings, Leader, LeaseStore, Role};
use crate::queen::{Queen, new_unit_id};

pub async fn run_shared(
    queen: Arc<Queen>,
    settings: LeadSettings,
    advertise_url: String,
    lease_store: Arc<dyn LeaseStore>,
    authority_store: Arc<dyn AuthorityObjectStore>,
) -> &'static str {
    let mut leader = match Leader::new(new_unit_id(), settings.clone()) {
        Ok(leader) => leader.with_leader_url(advertise_url),
        Err(error) => {
            tracing::error!(%error, "invalid shared leadership settings");
            return "invalid shared leadership settings";
        }
    };
    let mut ticker = tokio::time::interval(Duration::from_secs((settings.renew_secs / 3).max(1)));
    ticker.set_missed_tick_behavior(tokio::time::MissedTickBehavior::Delay);
    let mut active_epoch = None;
    let mut retry_after = None;

    queen.store().set_authority_ready(false);
    queen.set_shared_role(&Role::Follower {
        leader: None,
        leader_url: None,
        epoch: 0,
    });

    loop {
        tokio::select! {
            _ = ticker.tick() => {}
            _ = queen.store().authority_failed() => {
                tracing::error!("shared authority publication failed; stopping the Queen");
                queen.store().set_authority_ready(false);
                queen.set_shared_role(&Role::Follower {
                    leader: None,
                    leader_url: None,
                    epoch: leader.seen_epoch(),
                });
                return "Queen authority publication failed";
            }
        }
        let now = time::OffsetDateTime::now_utc().unix_timestamp();
        if retry_after.is_some_and(|at| now < at) {
            continue;
        }
        retry_after = None;
        let role = leader.step(lease_store.as_ref(), now).await;
        match role {
            Role::Leader { epoch } if active_epoch == Some(epoch) => {
                queen.set_shared_role_with_expiry(&role, leader.held_expires_at());
            }
            Role::Leader { epoch } => {
                active_epoch = None;
                queen.store().set_authority_ready(false);
                queen.set_shared_role(&Role::Follower {
                    leader: None,
                    leader_url: None,
                    epoch,
                });
                match crate::authority::take_over(
                    Arc::clone(&authority_store),
                    queen.store(),
                    epoch,
                )
                .await
                {
                    Ok(()) => {
                        let verified = leader
                            .step(
                                lease_store.as_ref(),
                                time::OffsetDateTime::now_utc().unix_timestamp(),
                            )
                            .await;
                        if verified == (Role::Leader { epoch }) {
                            queen.store().set_authority_ready(true);
                            queen.set_shared_role_with_expiry(&verified, leader.held_expires_at());
                            active_epoch = Some(epoch);
                        } else {
                            queen.store().set_authority_ready(false);
                            queen.set_shared_role(&verified);
                        }
                    }
                    Err(error) => {
                        tracing::error!(%error, epoch, "shared authority unavailable; Queen remains a follower");
                        queen.store().set_authority_ready(false);
                        queen.set_shared_role(&Role::Follower {
                            leader: None,
                            leader_url: None,
                            epoch,
                        });
                        let retry_secs = i64::try_from(settings.ttl_secs)
                            .unwrap_or(i64::MAX)
                            .saturating_add(1);
                        retry_after = Some(now.saturating_add(retry_secs));
                    }
                }
            }
            follower @ Role::Follower { .. } => {
                active_epoch = None;
                queen.store().set_authority_ready(false);
                queen.set_shared_role(&follower);
            }
        }
    }
}
