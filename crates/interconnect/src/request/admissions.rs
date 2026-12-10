//! The count of one transport direction's admitted requests of every kind.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The count of admitted, unresolved requests of each kind in one direction.
//! - **Depends on.** The primitive boundary's atomics.
//! - **Must not know.** What an admitted request carries, which peer it concerns, or which stream
//!   carries it.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use meticulous::OptionExt as _;
use nervix_primitives::sync::{
    Arc,
    atomic::{AtomicUsize, Ordering},
};
use strum::EnumCount as _;

use super::RequestSubquota;

/// The requests one direction admitted. Every request is admitted: the connection to its peer
/// bounds what is in flight with the stream slots of the request's class and kind, and a request
/// waits for one of them until its own deadline, so no count of this direction stands beside them.
pub(crate) struct RequestAdmissions {
    /// Requests admitted into each kind and not yet resolved, by subquota index, for observation.
    in_flight: [AtomicUsize; RequestSubquota::COUNT],
}

impl RequestAdmissions {
    pub(crate) fn new() -> Self {
        Self {
            in_flight: std::array::from_fn(|_| AtomicUsize::new(0)),
        }
    }

    /// Admits one `subquota` request into `admissions`, counted in flight until it resolves.
    pub(crate) fn admit(admissions: &Arc<Self>, subquota: RequestSubquota) -> RequestAdmission {
        update(&admissions.in_flight[subquota.index()], |count| {
            count.checked_add(1)
        })
        .verified(
            "every request in flight holds a task and its charged bytes, far fewer than usize",
        );
        RequestAdmission {
            admissions: Arc::clone(admissions),
            subquota,
        }
    }

    /// Requests admitted into each subquota and not yet resolved, by subquota index.
    pub(crate) fn in_flight(&self) -> [usize; RequestSubquota::COUNT] {
        std::array::from_fn(|index| self.in_flight[index].load(Ordering::Relaxed))
    }
}

/// One admitted request, counted in flight until it resolves.
pub(crate) struct RequestAdmission {
    admissions: Arc<RequestAdmissions>,
    subquota: RequestSubquota,
}

impl Drop for RequestAdmission {
    fn drop(&mut self) {
        update(&self.admissions.in_flight[self.subquota.index()], |count| {
            count.checked_sub(1)
        })
        .verified("an admission resolves exactly the one request it counted");
    }
}

/// Replaces `counter`'s value with what `change` makes of it, unless `change` refuses the value it
/// read, and returns the value it replaced.
fn update(counter: &AtomicUsize, change: impl Fn(usize) -> Option<usize>) -> Option<usize> {
    let mut current = counter.load(Ordering::Relaxed);
    loop {
        let next = change(current)?;
        match counter.compare_exchange_weak(current, next, Ordering::Relaxed, Ordering::Relaxed) {
            Ok(replaced) => return Some(replaced),
            Err(observed) => current = observed,
        }
    }
}
