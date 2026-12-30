//! `nx_connect_options`: owned connection policy a C host builds before opening a session.
//!
//! Layer: edges.
//!
//! - **Owns.** Copying credentials and CA bytes, parsing configured seed URLs, and projecting
//!   timeout, keepalive, receive window, HTTP/2 and connection limit and TLS choices into the Rust
//!   client's connection options.
//! - **Depends on.** The Rust client's connection options and the C ABI boundary.
//! - **Must not know.** How a session connects, validates endpoints, or retries them.

use std::time::Duration;

use nervix_client_core::{ConnectOptions, TlsRequirement};
use nervix_client_host::{Failure, Session};
use url::Url;

use crate::abi;

/// The host-owned connection policy. A session takes a snapshot when it connects.
#[derive(Debug, Default)]
pub struct ConnectionOptions(pub(crate) ConnectOptions);

impl Drop for ConnectionOptions {
    fn drop(&mut self) {
        self.0.clear_password();
    }
}

#[unsafe(no_mangle)]
pub extern "C" fn nx_connect_options_new() -> *mut ConnectionOptions {
    abi::guarded_value(None, || abi::into_handle(ConnectionOptions::default()))
}

/// # Safety
///
/// `options` is null or a live options handle that no other thread is using.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_connect_options_free(options: *mut ConnectionOptions) {
    abi::guarded_value(None, || {
        // SAFETY: the caller owns this handle and uses it from one thread at a time.
        unsafe { abi::release(options) };
    })
}

/// # Safety
///
/// `options` is a live, exclusively used handle; both text pointers address their lengths.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_connect_options_basic_auth(
    options: *mut ConnectionOptions,
    username: *const u8,
    username_len: usize,
    password: *const u8,
    password_len: usize,
) -> *mut Failure {
    abi::guarded(None, || {
        // SAFETY: the caller guarantees a live, exclusively used handle and readable input buffers.
        abi::outcome((|| unsafe {
            let username = abi::text(username, username_len, "username")?;
            let password = abi::text(password, password_len, "password")?;
            let options = abi::handle_mut(options, "options")?;
            options.0.username = Some(username.to_owned());
            options.0.password = Some(password.to_owned());
            Ok(())
        })())
    })
}

/// # Safety
///
/// `options` is a live, exclusively used handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_connect_options_tls_requirement(
    options: *mut ConnectionOptions,
    requirement: i32,
) -> *mut Failure {
    abi::guarded(None, || {
        // SAFETY: the caller guarantees a live, exclusively used options handle.
        abi::outcome((|| unsafe {
            let value = match requirement {
                1 => TlsRequirement::Preferred,
                2 => TlsRequirement::Required,
                _ => {
                    return Err(Failure::invalid_argument(
                        "requirement",
                        "is not an nx_tls_requirement",
                    ));
                }
            };
            abi::handle_mut(options, "options")?.0.tls_requirement = Some(value);
            Ok(())
        })())
    })
}

/// # Safety
///
/// `options` is a live, exclusively used handle; `pem` addresses `pem_len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_connect_options_ca_certificate(
    options: *mut ConnectionOptions,
    pem: *const u8,
    pem_len: usize,
) -> *mut Failure {
    abi::guarded(None, || {
        // SAFETY: the caller guarantees a live, exclusively used handle and readable PEM bytes.
        abi::outcome((|| unsafe {
            if pem.is_null() || pem_len == 0 {
                return Err(Failure::invalid_argument("pem", "is required"));
            }
            let bytes = abi::input_slice(pem, pem_len, "pem")?;
            abi::handle_mut(options, "options")?.0.ca_certificate_pem = Some(bytes.to_vec());
            Ok(())
        })())
    })
}

/// # Safety
///
/// `options` is a live, exclusively used handle; `server` addresses `server_len` readable bytes.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_connect_options_add_seed(
    options: *mut ConnectionOptions,
    server: *const u8,
    server_len: usize,
) -> *mut Failure {
    abi::guarded(None, || {
        // SAFETY: the caller guarantees a live, exclusively used handle and readable URL bytes.
        abi::outcome((|| unsafe {
            let text = abi::text(server, server_len, "server")?;
            let url = Url::parse(text)
                .map_err(|error| Failure::invalid_argument("server", &error.to_string()))?;
            let options = &mut abi::handle_mut(options, "options")?.0;
            if options.seed_servers.len() >= ConnectOptions::MAX_SEED_SERVERS {
                return Err(Failure::invalid_argument(
                    "server",
                    "exceeds the maximum seed count",
                ));
            }
            options.seed_servers.push(url);
            Ok(())
        })())
    })
}

/// # Safety
///
/// `options` is a live, exclusively used handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_connect_options_timeout(
    options: *mut ConnectionOptions,
    kind: i32,
    millis: u64,
) -> *mut Failure {
    abi::guarded(None, || {
        // SAFETY: the caller guarantees a live, exclusively used options handle.
        abi::outcome((|| unsafe {
            let options = &mut abi::handle_mut(options, "options")?.0;
            let timeout = Duration::from_millis(millis);
            match kind {
                1 => options.connect_timeout = timeout,
                2 => options.request_timeout = timeout,
                3 => options.retry_timeout = timeout,
                4 => options.backup_wait_timeout = timeout,
                5 => options.keepalive_interval = timeout,
                6 => options.keepalive_timeout = timeout,
                7 => options.reset_stream_duration = timeout,
                8 => options.connection_attempt_delay = timeout,
                _ => {
                    return Err(Failure::invalid_argument(
                        "kind",
                        "is not an nx_timeout_kind",
                    ));
                }
            }
            Ok(())
        })())
    })
}

/// Sets the stream (`1`) or connection (`2`) receive window, in bytes. A window that no `u32`
/// holds, zero included, is refused here; one outside its HTTP/2 bounds is refused when the
/// session connects, as every other option is.
///
/// # Safety
///
/// `options` is a live, exclusively used handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_connect_options_window(
    options: *mut ConnectionOptions,
    kind: i32,
    bytes: u64,
) -> *mut Failure {
    abi::guarded(None, || {
        // SAFETY: the caller guarantees a live, exclusively used options handle.
        abi::outcome((|| unsafe {
            let options = &mut abi::handle_mut(options, "options")?.0;
            let window = Session::byte_bound("bytes", bytes)?;
            match kind {
                1 => options.stream_window_bytes = window,
                2 => options.connection_window_bytes = window,
                _ => {
                    return Err(Failure::invalid_argument(
                        "kind",
                        "is not an nx_window_kind",
                    ));
                }
            }
            Ok(())
        })())
    })
}

/// Sets one of the connection's limits: the call queue capacity (`1`), the header list bytes
/// (`2`), the send buffer bytes (`3`), the error-reset streams (`4`), the remembered reset streams
/// (`5`), the data frame budget in thousandths of the connection window (`6`) or the empty DATA
/// frames (`7`). Zero, and a byte bound, count or share above `u32::MAX`, are refused here; a call
/// queue beyond the native channel limit is refused when the session connects, as every other
/// option is.
///
/// # Safety
///
/// `options` is a live, exclusively used handle.
#[unsafe(no_mangle)]
pub unsafe extern "C" fn nx_connect_options_limit(
    options: *mut ConnectionOptions,
    kind: i32,
    value: u64,
) -> *mut Failure {
    abi::guarded(None, || {
        // SAFETY: the caller guarantees a live, exclusively used options handle.
        abi::outcome((|| unsafe {
            let options = &mut abi::handle_mut(options, "options")?.0;
            match kind {
                1 => options.call_queue_capacity = Session::queue_capacity("value", value)?,
                2 => options.header_list_bytes = Session::byte_bound("value", value)?,
                3 => options.send_buffer_bytes = Session::byte_bound("value", value)?,
                4 => options.max_error_reset_streams = Session::stream_count("value", value)?,
                5 => options.remembered_reset_streams = Session::stream_count("value", value)?,
                6 => options.data_frame_budget_permille = Session::permille("value", value)?,
                7 => options.max_empty_data_frames = Session::frame_count("value", value)?,
                _ => {
                    return Err(Failure::invalid_argument("kind", "is not an nx_limit_kind"));
                }
            }
            Ok(())
        })())
    })
}
