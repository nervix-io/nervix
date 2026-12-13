//! Finite synchronization APIs identified by resolved definition and normalized receiver, and the
//! finite set of services a connector host handle hands over.
//! This is rule code; it contains no product-source classifications.

use crate::Acquisition;

/// Clock operations by defining module or inherent receiver. The same operation has the
/// same family across ordinary and model backends.
pub fn timer_family(owner: &str, operation: &str) -> Option<&'static str> {
    match operation {
        "sleep" | "sleep_until" | "interval" | "interval_at" | "timeout" | "timeout_at"
            if owner.starts_with("tokio::time::") || owner == "shuttle_tokio_impl_inner::time" =>
        {
            Some("async")
        }
        "sleep" | "park_timeout" | "park_timeout_ms"
            if owner == "std::thread"
                || owner.starts_with("std::thread::")
                || owner == "shuttle_std::thread"
                || owner == "shuttle::thread" =>
        {
            Some("thread")
        }
        "recv_timeout" | "recv_deadline"
            if matches!(
                owner,
                "std::sync::mpsc::Receiver"
                    | "std::sync::mpmc::Receiver"
                    | "crossbeam_channel::channel::Receiver"
                    | "shuttle_std::sync::mpsc::Receiver"
                    | "shuttle::sync::mpsc::Receiver"
            ) =>
        {
            Some("receive")
        }
        "wait_timeout" | "wait_timeout_ms" | "wait_timeout_while" | "wait_for"
        | "wait_while_for" | "wait_until" | "wait_while_until"
            if matches!(
                owner,
                "std::sync::poison::condvar::Condvar"
                    | "loom::sync::condvar::Condvar"
                    | "parking_lot::condvar::Condvar"
                    | "nervix_primitives::sync::blocking::tracked::Condvar"
                    | "shuttle_std::sync::condvar::Condvar"
                    | "shuttle::sync::condvar::Condvar"
            ) =>
        {
            Some("condition")
        }
        operation
            if owner == "web_sys::features::gen_Window::Window" && window_timer(operation) =>
        {
            Some("browser")
        }
        "set_interval_with_handle" if owner.starts_with("leptos_dom::helpers") => Some("browser"),
        "wait_time_seconds" | "set_wait_time_seconds"
            if owner == "aws_sdk_sqs::operation::receive_message::builders::ReceiveMessageFluentBuilder" =>
        {
            Some("driver")
        }
        "request_batch" if owner == "async_nats::jetstream::consumer::Consumer" => Some("driver"),
        "after" if owner == "nervix_server::runtime::branch_buffering::RuntimeWake" => {
            Some("runtime_wake")
        }
        "poll"
            if matches!(
                owner,
                "rdkafka::consumer::base_consumer::BaseConsumer"
                    | "rdkafka::consumer::stream_consumer::StreamConsumer"
                    | "rdkafka::consumer::base_consumer::PartitionQueue"
                    | "rdkafka::producer::base_producer::BaseProducer"
                    | "crossterm::event"
            ) =>
        {
            Some("driver")
        }
        _ => None,
    }
}

/// The Window binding generates one method for each supported handler and arity.
fn window_timer(operation: &str) -> bool {
    let Some(handler) = operation
        .strip_prefix("set_timeout_")
        .or_else(|| operation.strip_prefix("set_interval_"))
    else {
        return false;
    };
    if matches!(
        handler,
        "with_callback"
            | "with_str"
            | "with_callback_and_timeout_and_arguments"
            | "with_str_and_timeout_and_unused"
    ) {
        return true;
    }
    let arity = handler
        .strip_prefix("with_callback_and_timeout_and_arguments_")
        .or_else(|| handler.strip_prefix("with_str_and_timeout_and_unused_"));
    matches!(arity, Some("0" | "1" | "2" | "3" | "4" | "5" | "6" | "7"))
}

pub fn acquisition(receiver: &str, defining_crate: &str, operation: &str) -> Option<Acquisition> {
    // The resolved lock_api operation acquires the selected raw mutex, including parking_lot and Shuttle backends. Access through get_mut or a held guard adds no acquisition.
    if matches!(
        receiver,
        "lock_api::mutex::Mutex" | "lock_api::remutex::ReentrantMutex"
    ) && matches!(defining_crate, "lock_api")
    {
        return match operation {
            "lock" | "lock_arc" => Some(Acquisition::Exclusive),
            "try_lock" | "try_lock_for" | "try_lock_until" | "try_lock_arc"
            | "try_lock_arc_for" | "try_lock_arc_until" => Some(Acquisition::TryExclusive),
            _ => None,
        };
    }
    // Read and write guards acquire the selected raw RwLock. Upgradable guards reserve exclusive upgrade ownership. Try calls still attempt synchronization.
    if matches!(receiver, "lock_api::rwlock::RwLock") && matches!(defining_crate, "lock_api") {
        return match operation {
            "read" | "read_arc" => Some(Acquisition::Shared),
            "write" | "write_arc" | "upgradable_read" | "upgradable_read_arc" => {
                Some(Acquisition::Exclusive)
            }
            "try_read" | "try_read_arc" | "try_read_for" | "try_read_until" => {
                Some(Acquisition::TryShared)
            }
            "try_write"
            | "try_write_arc"
            | "try_write_for"
            | "try_write_until"
            | "try_upgradable_read"
            | "try_upgradable_read_for"
            | "try_upgradable_read_until"
            | "try_upgradable_read_arc"
            | "try_upgradable_read_arc_for"
            | "try_upgradable_read_arc_until" => Some(Acquisition::TryExclusive),
            _ => None,
        };
    }
    // Acquiring an async mutex or its owned guard synchronizes; creating the returned future defers acquisition until polling.
    if matches!(
        receiver,
        "tokio::sync::mutex::Mutex"
            | "shuttle_tokio_impl_inner::sync::mutex::Mutex"
            | "shuttle::future::mutex::Mutex"
    ) && matches!(
        defining_crate,
        "tokio" | "shuttle_tokio_impl_inner" | "shuttle"
    ) {
        return match operation {
            "lock" | "lock_owned" | "blocking_lock" | "blocking_lock_owned" => {
                Some(Acquisition::Exclusive)
            }
            "try_lock" | "try_lock_owned" => Some(Acquisition::TryExclusive),
            _ => None,
        };
    }
    // Async read/write guards acquire the corresponding side, including owned and try APIs.
    if matches!(
        receiver,
        "tokio::sync::rwlock::RwLock"
            | "shuttle_tokio_impl_inner::sync::rwlock::RwLock"
            | "shuttle::future::rwlock::RwLock"
    ) && matches!(
        defining_crate,
        "tokio" | "shuttle_tokio_impl_inner" | "shuttle"
    ) {
        return match operation {
            "read" | "read_owned" | "blocking_read" => Some(Acquisition::Shared),
            "write" | "write_owned" | "blocking_write" => Some(Acquisition::Exclusive),
            "try_read" | "try_read_owned" => Some(Acquisition::TryShared),
            "try_write" | "try_write_owned" => Some(Acquisition::TryExclusive),
            _ => None,
        };
    }
    // The concrete blocking mutex API acquires or tries to acquire its backend lock.
    if matches!(
        receiver,
        "std::sync::poison::mutex::Mutex"
            | "shuttle::sync::mutex::Mutex"
            | "loom::sync::mutex::Mutex"
    ) && matches!(defining_crate, "std" | "shuttle" | "loom")
    {
        return match operation {
            "lock" => Some(Acquisition::Exclusive),
            "try_lock" => Some(Acquisition::TryExclusive),
            _ => None,
        };
    }
    // The concrete blocking RwLock API acquires or tries to acquire its backend lock.
    if matches!(
        receiver,
        "std::sync::poison::rwlock::RwLock"
            | "shuttle::sync::rwlock::RwLock"
            | "loom::sync::rwlock::RwLock"
    ) && matches!(defining_crate, "std" | "shuttle" | "loom")
    {
        return match operation {
            "read" => Some(Acquisition::Shared),
            "write" => Some(Acquisition::Exclusive),
            "try_read" => Some(Acquisition::TryShared),
            "try_write" => Some(Acquisition::TryExclusive),
            _ => None,
        };
    }
    // DashMap borrowed reads and iteration take shard read guards; mutation takes shard write guards. Iteration acquires lazily while advancing; try calls are acquisition attempts. Held guards and consuming iteration do not add an acquisition.
    if matches!(
        receiver,
        "dashmap::DashMap" | "shuttle_dashmap_impl::DashMap"
    ) && matches!(defining_crate, "dashmap" | "shuttle_dashmap_impl")
    {
        return match operation {
            "get" | "contains_key" | "iter" | "len" | "is_empty" | "capacity" | "view"
            | "clone" | "into_iter" => Some(Acquisition::Shared),
            "get_mut" | "entry" | "insert" | "remove" | "remove_if" | "remove_if_mut"
            | "iter_mut" | "retain" | "clear" | "alter" | "alter_all" | "shrink_to_fit"
            | "extend" | "try_reserve" => Some(Acquisition::Exclusive),
            "try_get" => Some(Acquisition::TryShared),
            "try_get_mut" | "try_entry" => Some(Acquisition::TryExclusive),
            _ => None,
        };
    }
    // The deloxide mode's tracked mutex acquires Deloxide's lock, which the detector tracks; a held guard, get_mut and into_inner add no acquisition.
    if matches!(
        receiver,
        "nervix_primitives::sync::blocking::tracked::Mutex"
    ) && matches!(defining_crate, "nervix_primitives")
    {
        return match operation {
            "lock" => Some(Acquisition::Exclusive),
            "try_lock" => Some(Acquisition::TryExclusive),
            _ => None,
        };
    }
    // The deloxide mode's tracked read-write lock acquires the corresponding side of Deloxide's lock, including its try calls.
    if matches!(
        receiver,
        "nervix_primitives::sync::blocking::tracked::RwLock"
    ) && matches!(defining_crate, "nervix_primitives")
    {
        return match operation {
            "read" => Some(Acquisition::Shared),
            "write" => Some(Acquisition::Exclusive),
            "try_read" => Some(Acquisition::TryShared),
            "try_write" => Some(Acquisition::TryExclusive),
            _ => None,
        };
    }
    // The primitive Shuttle adapter forwards borrowed iteration to the modeled DashMap. Its authored caller creates a lazy shard-read iterator; consuming iteration is unavailable in this mode.
    if matches!(
        receiver,
        "nervix_primitives::collections::scheduled::DashMap"
    ) && matches!(defining_crate, "nervix_primitives")
    {
        return match operation {
            "into_iter" => Some(Acquisition::Shared),
            _ => None,
        };
    }
    None
}

pub fn may_acquire(operation: &str) -> bool {
    matches!(
        operation,
        "alter"
            | "alter_all"
            | "blocking_lock"
            | "blocking_lock_owned"
            | "blocking_read"
            | "blocking_write"
            | "capacity"
            | "clear"
            | "clone"
            | "contains_key"
            | "entry"
            | "extend"
            | "get"
            | "get_mut"
            | "insert"
            | "into_iter"
            | "is_empty"
            | "iter"
            | "iter_mut"
            | "len"
            | "lock"
            | "lock_arc"
            | "lock_owned"
            | "read"
            | "read_arc"
            | "read_owned"
            | "remove"
            | "remove_if"
            | "remove_if_mut"
            | "retain"
            | "shrink_to_fit"
            | "try_entry"
            | "try_get"
            | "try_get_mut"
            | "try_lock"
            | "try_lock_arc"
            | "try_lock_arc_for"
            | "try_lock_arc_until"
            | "try_lock_for"
            | "try_lock_owned"
            | "try_lock_until"
            | "try_read"
            | "try_read_arc"
            | "try_read_for"
            | "try_read_owned"
            | "try_read_until"
            | "try_reserve"
            | "try_upgradable_read"
            | "try_upgradable_read_arc"
            | "try_upgradable_read_arc_for"
            | "try_upgradable_read_arc_until"
            | "try_upgradable_read_for"
            | "try_upgradable_read_until"
            | "try_write"
            | "try_write_arc"
            | "try_write_for"
            | "try_write_owned"
            | "try_write_until"
            | "upgradable_read"
            | "upgradable_read_arc"
            | "view"
            | "write"
            | "write_arc"
            | "write_owned"
    )
}

/// Whether `name` is a service a connector host handle hands over, as the `host_service` and
/// `host_services` source contracts name it. A new service joins this list in the change that adds
/// the accessor handing it over.
pub fn host_service(name: &str) -> bool {
    matches!(
        name,
        "batch_failures"
            | "cancellation"
            | "dns"
            | "domain_offsets"
            | "executor"
            | "listener"
            | "metrics"
            | "pool"
            | "readiness"
            | "session_retirement"
            | "signaling"
            | "staging"
            | "status"
            | "tls_policy"
    )
}
