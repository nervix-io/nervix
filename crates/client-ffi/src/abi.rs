//! The C ABI boundary: reading what a host passes in and writing what it reads back.
//!
//! - **Owns.** Turning host pointers into borrowed Rust values, handing owned values out as
//!   handles and taking them back, and writing out-parameters.
//! - **Depends on.** Nothing beyond the failure a refused argument becomes.
//! - **Must not know.** What any handle holds.
//!
//! Every function here trusts the header's contract for the pointers it is given: a non-null
//! pointer points to what the header says, for as long as the header says. A null pointer is
//! checked wherever the contract allows a host to pass one by mistake.

use std::{ptr, slice};

use nervix_client_host::{Failure, FieldType, Part, SessionBoundary};
use nervix_primitives::sync::Arc;

/// Reads a field type a host passed as an `nx_type`.
pub(crate) fn field_type(field_type: i32) -> Result<FieldType, Failure> {
    FieldType::from_repr(field_type)
        .ok_or_else(|| Failure::invalid_argument("type", "is not an nx_type"))
}

/// Reads a part a host passed as an `nx_part`.
pub(crate) fn part(part: i32) -> Result<Part, Failure> {
    Part::from_repr(part).ok_or_else(|| Failure::invalid_argument("part", "is not an nx_part"))
}

/// Borrows a required UTF-8 argument.
///
/// # Safety
///
/// A non-null `text` points to `len` readable bytes that outlive `'a`.
pub(crate) unsafe fn text<'a>(
    text: *const u8,
    len: usize,
    argument: &'static str,
) -> Result<&'a str, Failure> {
    // SAFETY: the caller upholds this function's contract.
    let Some(text) = (unsafe { optional_text(text, len, argument) })? else {
        return Err(Failure::invalid_argument(argument, "is required"));
    };
    Ok(text)
}

/// Borrows an optional UTF-8 argument, absent when `text` is null.
///
/// # Safety
///
/// A non-null `text` points to `len` readable bytes that outlive `'a`.
pub(crate) unsafe fn optional_text<'a>(
    text: *const u8,
    len: usize,
    argument: &'static str,
) -> Result<Option<&'a str>, Failure> {
    if text.is_null() {
        return Ok(None);
    }
    // SAFETY: `text` is non-null, and the caller guarantees it addresses `len` readable bytes
    // that outlive `'a`.
    let bytes = unsafe { slice::from_raw_parts(text, len) };
    match std::str::from_utf8(bytes) {
        Ok(text) => Ok(Some(text)),
        Err(_) => Err(Failure::invalid_argument(argument, "is not UTF-8")),
    }
}

/// Borrows a handle the host passed in.
///
/// # Safety
///
/// A non-null `handle` points to a live `T` this library handed out, which outlives `'a`.
pub(crate) unsafe fn handle<'a, T>(
    handle: *const T,
    argument: &'static str,
) -> Result<&'a T, Failure> {
    // SAFETY: the caller upholds this function's contract.
    match unsafe { handle.as_ref() } {
        Some(handle) => Ok(handle),
        None => Err(Failure::invalid_argument(argument, "is required")),
    }
}

/// Borrows a handle the host passed in to a call that changes it.
///
/// # Safety
///
/// A non-null `handle` points to a live `T` this library handed out, which outlives `'a` and no
/// other thread uses meanwhile.
pub(crate) unsafe fn handle_mut<'a, T>(
    handle: *mut T,
    argument: &'static str,
) -> Result<&'a mut T, Failure> {
    // SAFETY: the caller upholds this function's contract.
    match unsafe { handle.as_mut() } {
        Some(handle) => Ok(handle),
        None => Err(Failure::invalid_argument(argument, "is required")),
    }
}

/// Borrows the elements of a buffer the host passed in. A null buffer is the empty one, and any
/// other null is refused.
///
/// # Safety
///
/// A non-null `data` points to `len` readable, aligned elements that outlive `'a`.
pub(crate) unsafe fn input_slice<'a, T>(
    data: *const T,
    len: usize,
    argument: &'static str,
) -> Result<&'a [T], Failure> {
    if data.is_null() {
        if len == 0 {
            return Ok(&[]);
        }
        return Err(Failure::invalid_argument(argument, "is required"));
    }
    // SAFETY: `data` is non-null and the caller guarantees `len` readable elements.
    Ok(unsafe { slice::from_raw_parts(data, len) })
}

/// Borrows a handle an infallible accessor reads, which the header requires to be valid.
///
/// # Safety
///
/// `handle` points to a live `T` this library handed out, which outlives `'a`.
pub(crate) unsafe fn accessor<'a, T>(handle: *const T) -> &'a T {
    // SAFETY: the caller upholds this function's contract.
    unsafe { &*handle }
}

/// Hands an owned value to the host as a handle it releases exactly once.
pub(crate) fn into_handle<T>(value: T) -> *mut T {
    Box::into_raw(Box::new(value))
}

/// Hands an owned value to the host as the first reference to a value it retains and releases.
pub(crate) fn into_shared<T>(value: T) -> *mut T {
    Arc::into_raw(Arc::new(value)).cast_mut()
}

/// Hands the host a new reference to a value the library already shares, such as the batch a
/// delivery keeps once it is decoded.
pub(crate) fn share<T>(shared: &Arc<T>) -> *mut T {
    Arc::into_raw(Arc::clone(shared)).cast_mut()
}

/// Takes back and drops a handle, doing nothing for a null one.
///
/// # Safety
///
/// A non-null `handle` came from [`into_handle`] and has not been released.
pub(crate) unsafe fn release<T>(handle: *mut T) {
    if handle.is_null() {
        return;
    }
    // SAFETY: the caller guarantees `handle` came from `into_handle` and is released once.
    drop(unsafe { Box::from_raw(handle) });
}

/// Writes an out-parameter.
///
/// # Safety
///
/// A non-null `out` points to writable memory for a `T`.
pub(crate) unsafe fn write<T>(out: *mut T, value: T) {
    if out.is_null() {
        return;
    }
    // SAFETY: `out` is non-null and the caller guarantees it is writable for a `T`.
    unsafe { ptr::write(out, value) };
}

/// Writes a borrowed byte string as a pointer and a length.
///
/// # Safety
///
/// Non-null `data` and `len` point to writable memory for their types.
pub(crate) unsafe fn write_bytes(data: *mut *const u8, len: *mut usize, bytes: &[u8]) {
    // SAFETY: the caller upholds this function's contract.
    unsafe {
        write(data, bytes.as_ptr());
        write(len, bytes.len());
    }
}

/// Checks that a fallible call's result pointer can be written before doing any work.
pub(crate) fn require_out<T>(out: *mut T, argument: &'static str) -> Result<(), Failure> {
    if out.is_null() {
        return Err(Failure::invalid_argument(argument, "is required"));
    }
    Ok(())
}

/// Borrows caller memory a column is written into.
///
/// # Safety
///
/// A non-null `data` points to `len` writable bytes that outlive `'a` and nothing else reads.
pub(crate) unsafe fn output_slice<'a, T>(
    data: *mut T,
    len: usize,
    argument: &'static str,
) -> Result<&'a mut [T], Failure> {
    if data.is_null() {
        return Err(Failure::invalid_argument(argument, "is required"));
    }
    // SAFETY: `data` is non-null and the caller guarantees `len` writable elements.
    Ok(unsafe { slice::from_raw_parts_mut(data, len) })
}

/// The return value of a fallible call: null on success, otherwise the failure the host owns.
pub(crate) fn outcome(result: Result<(), Failure>) -> *mut Failure {
    match result {
        Ok(()) => ptr::null_mut(),
        Err(failure) => into_handle(failure),
    }
}

/// What a panic in a call of this library names in the fatal failure.
const CALL: &str = "a call of the C binding";

/// Runs one fallible call of the C ABI under the client boundary: a call on a poisoned session
/// fails, and a panic in the call fails it with the fatal failure, poisoning `session` when the
/// call has one. A panic never crosses into the host.
pub(crate) fn guarded(
    session: Option<SessionBoundary>,
    call: impl FnOnce() -> *mut Failure,
) -> *mut Failure {
    let entered = nervix_client_host::enter(
        session.as_ref(),
        CALL,
        |fatal| fatal,
        || Ok::<_, Failure>(call()),
    );
    match entered {
        Ok(failure) => failure,
        Err(fatal) => outcome(Err(fatal)),
    }
}

/// Runs one call of the C ABI that has no failure to report under the client boundary: a panic in
/// the call returns the type's neutral value and poisons `session`, so the next call on it that
/// can fail reports the fatal failure.
pub(crate) fn guarded_value<T: Neutral>(
    session: Option<SessionBoundary>,
    call: impl FnOnce() -> T,
) -> T {
    nervix_client_host::enter_infallible(session.as_ref(), CALL, T::neutral(), call)
}

/// The session a call on `handle` is made on, when the handle is a live session or something
/// opened on one, and nothing for a null handle.
///
/// # Safety
///
/// A non-null `handle` is live, as the header requires of the call.
pub(crate) unsafe fn boundary_of<T: OnSession>(handle: *const T) -> Option<SessionBoundary> {
    // SAFETY: the caller upholds this function's contract.
    unsafe { handle.as_ref() }.map(OnSession::boundary)
}

/// A handle opened on a session, whose calls a panic poisons the session of.
pub(crate) trait OnSession {
    fn boundary(&self) -> SessionBoundary;
}

impl OnSession for nervix_client_host::Session {
    fn boundary(&self) -> SessionBoundary {
        nervix_client_host::Session::boundary(self)
    }
}

impl OnSession for nervix_client_host::Producer {
    fn boundary(&self) -> SessionBoundary {
        nervix_client_host::Producer::boundary(self)
    }
}

impl OnSession for nervix_client_host::Consumer {
    fn boundary(&self) -> SessionBoundary {
        nervix_client_host::Consumer::boundary(self)
    }
}

impl OnSession for nervix_client_host::Delivery {
    fn boundary(&self) -> SessionBoundary {
        nervix_client_host::Delivery::boundary(self)
    }
}

/// The value a call with no failure to report returns after a panic. Each is the most cautious
/// reading of its kind: nothing, closed, unknown, interrupted, suspended or failed.
pub(crate) trait Neutral {
    fn neutral() -> Self;
}

impl Neutral for () {
    fn neutral() -> Self {}
}

impl Neutral for bool {
    fn neutral() -> Self {
        false
    }
}

macro_rules! neutral_zero {
    ($($kind:ty),*) => {
        $(impl Neutral for $kind {
            fn neutral() -> Self {
                0
            }
        })*
    };
}
neutral_zero!(u32, u64, i64, usize);

impl<T> Neutral for *mut T {
    fn neutral() -> Self {
        ptr::null_mut()
    }
}

impl<T> Neutral for *const T {
    fn neutral() -> Self {
        ptr::null()
    }
}

macro_rules! neutral_kind {
    ($($kind:ident => $variant:ident),* $(,)?) => {
        $(impl Neutral for nervix_client_host::$kind {
            fn neutral() -> Self {
                Self::$variant
            }
        })*
    };
}
neutral_kind!(
    FailureKind => Fatal,
    EndpointState => Closed,
    SubmissionResult => OutcomeUnknown,
    StopEnding => Completed,
    SyncLevel => InMemoryToReplicas,
    SyncEnding => Failed,
    NoticeLevel => Error,
    NoticeKind => Runtime,
    EventKind => Interrupted,
    EntityLabelViewKind => Committed,
    Disposition => OutcomeUnknown,
    CompletionStatus => LookupFailed,
    ClockState => Stopped,
    ClockEventKind => Interrupted,
    Admission => Suspended,
    StateChangeOperation => Delete,
    UserInspectionKind => Refused,
    UserAccessStatus => Enabled,
    UserInspectionRefusal => ReplyTooLarge,
);
