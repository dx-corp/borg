use super::*;
use std::sync::atomic::{AtomicBool, Ordering};

#[tokio::test]
async fn heartbeat_fence_runs_after_the_preempted_active_read() {
    let epoch_is_current = Arc::new(AtomicBool::new(true));
    let read_started = Arc::new(tokio::sync::Notify::new());
    let release_read = Arc::new(tokio::sync::Notify::new());
    let current = Arc::clone(&epoch_is_current);
    let started = Arc::clone(&read_started);
    let release = Arc::clone(&release_read);
    let read = async move {
        started.notify_one();
        release.notified().await;
        Ok::<_, StoreError>(vec![("lease".into(), "drone".into())])
    };
    let check = tokio::spawn(async move {
        heartbeat_fence::preempted_active_for_epoch(read, move || current.load(Ordering::SeqCst))
            .await
    });

    read_started.notified().await;
    epoch_is_current.store(false, Ordering::SeqCst);
    release_read.notify_one();

    assert!(matches!(check.await.unwrap(), Err(ApiError::Unavailable)));
}
