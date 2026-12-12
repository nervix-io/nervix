//! A resolved helper's source contract follows it across crates.

pub async fn refused(duration: std::time::Duration) {
    callee::delay(duration).await;
}
