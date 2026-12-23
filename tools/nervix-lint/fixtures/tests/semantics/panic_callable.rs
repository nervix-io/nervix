//! A panic operation taken as a function value is refused where it is taken, not only where called.
pub fn rethrow_last(mut payloads: Vec<Box<dyn std::any::Any + Send>>) {
    let rethrow: fn(Box<dyn std::any::Any + Send>) -> ! = std::panic::resume_unwind;
    if let Some(payload) = payloads.pop() {
        rethrow(payload);
    }
}
