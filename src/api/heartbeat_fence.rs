use super::{ApiError, StoreError};

pub(super) async fn preempted_active_for_epoch(
    read: impl std::future::Future<Output = Result<Vec<(String, String)>, StoreError>>,
    epoch_is_current: impl Fn() -> bool,
) -> Result<Vec<(String, String)>, ApiError> {
    let preempted = read.await?;
    if !epoch_is_current() {
        return Err(ApiError::Unavailable);
    }
    Ok(preempted)
}
