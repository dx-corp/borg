use crate::queen::Queen;

use super::ApiError;

pub(super) fn require_authority_ready(queen: &Queen) -> Result<(), ApiError> {
    if queen.store().authority_ready() {
        Ok(())
    } else {
        Err(ApiError::Unavailable)
    }
}
