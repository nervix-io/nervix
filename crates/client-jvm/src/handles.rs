//! The allocations Java's Cleaner and short-lived native-call leases own.
//!
//! Layer: edges.
//! - **Owns.** Typed native handles, their shared leases and their exact release.
//! - **Depends on.** Host objects and the primitive boundary's shared ownership.
//! - **Must not know.** Session recovery or Java scheduling beyond the State monitor contract.
//!
//! A Java long is an external pointer encoding only here. State serializes borrowing and
//! release of each allocation, defers reentrant close until the active borrow ends, and refuses
//! nested native access to the same allocation. A blocking call borrows a distinct allocation holding a shared
//! host object, so release of the original cannot invalidate the call. Mutable drafts never
//! leave their State monitor; a field list passed to a blocking open is a complete snapshot.

use jni::sys::jlong;
use meticulous::ResultExt as _;
use nervix_client_host as host;
use nervix_primitives::sync::Arc;

use crate::{connection_options::ConnectionOptions, error::Error};

macro_rules! objects {
    ($($variant:ident => $accessor:ident: $ty:ty),* $(,)?) => {
        pub(crate) enum Value {
            $($variant(Arc<$ty>),)*
            Session(host::Session),
            Schema(host::Schema),
            Fields(host::Fields),
            Builder(host::BatchBuilder),
            /// Boxed, so a connection draft does not size every other handle.
            Options(Box<ConnectionOptions>),
        }

        impl Value {
            $(pub(crate) fn $accessor(&self) -> Result<&$ty, Error> {
                match self {
                    Self::$variant(value) => Ok(value),
                    _ => Err(Self::wrong_kind()),
                }
            })*

            pub(crate) fn duplicate(&self) -> Result<Self, Error> {
                match self {
                    $(Self::$variant(value) => Ok(Self::$variant(value.clone())),)*
                    Self::Session(value) => Ok(Self::Session(value.clone())),
                    Self::Schema(value) => Ok(Self::Schema(value.clone())),
                    Self::Fields(fields) => Ok(Self::Fields(Self::snapshot(fields)?)),
                    Self::Builder(_) => Err(Self::wrong_kind()),
                    Self::Options(value) => Ok(Self::Options(value.clone())),
                }
            }
        }
    };
}

objects! {
    Cancel => cancel: host::Cancel,
    Execution => execution: host::Execution,
    Outcome => outcome: host::Outcome,
    Inspection => inspection: host::Inspection,
    NodeInspection => node_inspection: host::NodeInspection,
    UserInspection => user_inspection: host::UserInspection,
    EntityLabels => entity_labels: host::EntityLabelsInspection,
    InspectionFrame => inspection_frame: host::InspectionFrame,
    Event => event: host::Event,
    ClockEvent => clock_event: host::ClockEvent,
    Clock => clock: host::DomainClock,
    Producer => producer: host::Producer,
    Consumer => consumer: host::Consumer,
    Delivery => delivery: host::Delivery,
    Batch => batch: host::Batch,
    Submission => submission: host::SubmissionOutcome,
    Suggestions => suggestions: host::Suggestions,
}

impl Value {
    fn wrong_kind() -> Error {
        host::Failure::new(
            host::FailureKind::Type,
            "the native handle has another kind",
        )
        .into()
    }

    /// The session a call on this value is made on, when it is a session or something opened on
    /// one.
    fn boundary(&self) -> Option<host::SessionBoundary> {
        match self {
            Self::Session(session) => Some(session.boundary()),
            Self::Producer(producer) => Some(producer.boundary()),
            Self::Consumer(consumer) => Some(consumer.boundary()),
            Self::Delivery(delivery) => Some(delivery.boundary()),
            _ => None,
        }
    }

    /// The session a native call on `handle` is made on. A closed handle belongs to none; the call
    /// itself reports it.
    ///
    /// # Safety
    /// The caller holds this allocation's Java State monitor or its independent native lease, and
    /// takes no mutable borrow of it until this returns.
    pub(crate) unsafe fn boundary_of(handle: jlong) -> Option<host::SessionBoundary> {
        // SAFETY: the caller keeps the allocation alive, and the borrow ends before this returns.
        match unsafe { Self::borrow(handle) } {
            Ok(value) => value.boundary(),
            Err(_closed) => None,
        }
    }

    pub(crate) fn session(&self) -> Result<&host::Session, Error> {
        match self {
            Self::Session(value) => Ok(value),
            _ => Err(Self::wrong_kind()),
        }
    }

    pub(crate) fn schema(&self) -> Result<&host::Schema, Error> {
        match self {
            Self::Schema(value) => Ok(value),
            _ => Err(Self::wrong_kind()),
        }
    }

    pub(crate) fn fields(&self) -> Result<&host::Fields, Error> {
        match self {
            Self::Fields(value) => Ok(value),
            _ => Err(Self::wrong_kind()),
        }
    }

    pub(crate) fn fields_mut(&mut self) -> Result<&mut host::Fields, Error> {
        match self {
            Self::Fields(value) => Ok(value),
            _ => Err(Self::wrong_kind()),
        }
    }

    pub(crate) fn builder_mut(&mut self) -> Result<&mut host::BatchBuilder, Error> {
        match self {
            Self::Builder(value) => Ok(value),
            _ => Err(Self::wrong_kind()),
        }
    }

    pub(crate) fn options(&self) -> Result<&ConnectionOptions, Error> {
        match self {
            Self::Options(value) => Ok(value),
            _ => Err(Self::wrong_kind()),
        }
    }

    pub(crate) fn options_mut(&mut self) -> Result<&mut ConnectionOptions, Error> {
        match self {
            Self::Options(value) => Ok(value),
            _ => Err(Self::wrong_kind()),
        }
    }

    /// Copies a completed description for an open without holding the Java draft's monitor.
    fn snapshot(fields: &host::Fields) -> Result<host::Fields, Error> {
        let mut snapshot = host::Fields::default();
        for field in fields.schema_fields()? {
            let levels = host::TypeLevels::of(&field.ty);
            for index in 0..levels.count() {
                let ty = levels.level(index)?;
                let length = match ty {
                    nervix_models::ParseAsType::Array { len, .. } => len.get(),
                    _ => 0,
                };
                let kind = host::FieldType::from(ty);
                // A decimal level names its digits, which only the decimal forms take.
                match (index, ty) {
                    (0, nervix_models::ParseAsType::Decimal(decimal)) => snapshot.add_decimal(
                        field.name.as_str(),
                        decimal.precision(),
                        decimal.scale(),
                        field.optional,
                        field.sensitive,
                    )?,
                    (0, _) => snapshot.add(
                        field.name.as_str(),
                        kind,
                        length,
                        field.optional,
                        field.sensitive,
                    )?,
                    (_, nervix_models::ParseAsType::Decimal(decimal)) => {
                        snapshot.element_decimal(decimal.precision(), decimal.scale())?
                    }
                    (_, _) => snapshot.element(kind, length)?,
                }
            }
        }
        Ok(snapshot)
    }

    pub(crate) fn into_handle(self) -> jlong {
        let address = Box::into_raw(Box::new(self)).expose_provenance();
        // JNI's long has 64 bits and preserves every pointer bit on the supported JVM targets.
        let bits = u64::try_from(address).assured("a supported JVM pointer has at most 64 bits");
        bits.cast_signed()
    }

    fn pointer(handle: jlong) -> Result<*mut Self, Error> {
        if handle == 0 {
            return Err(
                host::Failure::new(host::FailureKind::Closed, "the Java handle is closed").into(),
            );
        }
        let address = usize::try_from(handle.cast_unsigned())
            .map_err(|_| Error::argument("handle", "does not fit this JVM's pointer width"))?;
        Ok(std::ptr::with_exposed_provenance_mut(address))
    }

    /// # Safety
    /// The caller holds this allocation's Java State monitor or its independent native lease.
    pub(crate) unsafe fn borrow<'a>(handle: jlong) -> Result<&'a Self, Error> {
        // SAFETY: The caller keeps the allocation alive and excludes its mutable borrows.
        Ok(unsafe { &*Self::pointer(handle)? })
    }

    /// # Safety
    /// The caller holds the draft's Java State monitor, excluding every other access and release.
    pub(crate) unsafe fn borrow_mut<'a>(handle: jlong) -> Result<&'a mut Self, Error> {
        // SAFETY: The caller's monitor excludes every other access to this draft allocation.
        Ok(unsafe { &mut *Self::pointer(handle)? })
    }

    /// # Safety
    /// This is the sole release of the allocation, after its last borrow has ended.
    pub(crate) unsafe fn release(handle: jlong) -> Result<(), Error> {
        // SAFETY: The caller transferred the unique allocation from its State or lease.
        drop(unsafe { Box::from_raw(Self::pointer(handle)?) });
        Ok(())
    }
}
