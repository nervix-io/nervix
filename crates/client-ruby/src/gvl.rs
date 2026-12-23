//! The protected boundary for a blocking native call on its calling Ruby thread.
//!
//! Layer: edges.
//! - **Owns.** GVL release, call-local interruption, containing Ruby's unwinding, and keeping a
//!   Rust panic inside the client boundary.
//! - **Depends on.** Magnus protection, rb-sys's GVL API and host cancellation.
//! - **Must not know.** Sessions, commands, endpoint state or any Ruby callback from a worker.

use std::ffi::c_void;

use magnus::{
    Error, Ruby,
    rb_sys::{AsRawValue, protect},
};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_host::{Cancel, Failure, SessionBoundary};

/// What a panic in a blocking call names in the fatal failure.
const BLOCKING_CALL: &str = "a blocking call of the Ruby binding";

struct Call<'a, F, T> {
    work: Option<F>,
    result: Option<Result<T, Failure>>,
    cancel: &'a Cancel,
    session: Option<SessionBoundary>,
}

unsafe extern "C" fn run<F, T>(data: *mut c_void) -> *mut c_void
where
    F: FnOnce(&Cancel) -> Result<T, Failure> + Send,
    T: Send,
{
    // SAFETY: without_gvl keeps this exact Call alive, exclusively on the calling thread,
    // until rb_thread_call_without_gvl returns. The callback runs exactly once, synchronously.
    let call = unsafe { &mut *data.cast::<Call<'_, F, T>>() };
    // The client boundary keeps a panic from unwinding into Ruby's C frames: it becomes the fatal
    // failure and poisons the call's session.
    let result = nervix_client_host::enter(
        call.session.as_ref(),
        BLOCKING_CALL,
        |fatal| fatal,
        || {
            let work = call
                .work
                .take()
                .assured("Ruby invokes the native callback exactly once");
            work(call.cancel)
        },
    );
    call.result = Some(result);
    std::ptr::null_mut()
}

unsafe extern "C" fn interrupt(data: *mut c_void) {
    // SAFETY: The distinct immutable cancellation field outlives the callback. The host token
    // permits trigger from any thread and this function never accesses Ruby or mutable Call data.
    let cancel = unsafe { &*data.cast::<Cancel>() };
    cancel.trigger();
}

/// Work contains only Send native values. Ruby values cannot cross the released-GVL boundary. A
/// panic in the work poisons `session`, the session the call is made on, and raises `FatalError`.
pub(crate) fn without_gvl<F, T>(
    session: Option<SessionBoundary>,
    cancel: Option<Cancel>,
    work: F,
) -> Result<T, Error>
where
    F: FnOnce(&Cancel) -> Result<T, Failure> + Send,
    T: Send,
{
    let cancel = cancel.unwrap_or_default();
    let mut call = Call {
        work: Some(work),
        result: None,
        cancel: &cancel,
        session,
    };
    let interrupt_data = std::ptr::from_ref(&cancel).cast_mut().cast();
    let work_data = std::ptr::from_mut(&mut call).cast();
    let ruby = Ruby::get().assured("a native Ruby callback holds the GVL");
    let protected = protect(|| {
        // SAFETY: Both data pointers stay valid until this synchronous call returns; the work
        // callback lets no panic out and calls no Ruby, the unblock callback only triggers
        // cancellation, and magnus catches Ruby's interrupt before Rust owners are dropped.
        unsafe {
            rb_sys::rb_thread_call_without_gvl(
                Some(run::<F, T>),
                work_data,
                Some(interrupt),
                interrupt_data,
            );
        }
        ruby.qnil().as_raw()
    });
    let result = call.result.take();
    protected?;
    let result = result.assured("a successful Ruby GVL call invoked its native callback");
    result.map_err(crate::errors::raise)
}
