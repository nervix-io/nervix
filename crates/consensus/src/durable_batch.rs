//! Bounded atomic consensus writes and their full synchronization barrier.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Bounded rkyv encoding, validated decoding, and the single data-and-metadata durable
//!   commit policy.
//! - **Depends on.** Fjall, rkyv, and an admitted execution reservation.
//! - **Must not know.** Raft scheduling, observers, or the meaning of a stored record.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]

use std::{
    io::{self, Write},
    num::NonZeroUsize,
};

use error_stack::{Report, ResultExt as _};
use fjall::{Database, Keyspace, PersistMode};
use nervix_execution::Reservation;
use nervix_models::RaftLogDurability;
use nervix_primitives::sync::Arc;
use rkyv::{
    Archive, Deserialize, Serialize,
    api::{access_with_context, deserialize_using, high::HighSerializer},
    de::pooling::Pool,
    rancor::Error as RkyvError,
    ser::{allocator::ArenaHandle, writer::IoWriter},
    util::AlignedVec,
    validation::{Validator, archive::ArchiveValidator, shared::SharedValidator},
};
use thiserror::Error;

/// The durable archive ceiling matches the standard interconnect decoder depth.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the current durable archive validation contract bounds decoder nesting at 64"
    )
)]
const STORAGE_ARCHIVE_MAX_DEPTH: usize = 64;
/// Enough alignment for every archived primitive in the durable record vocabulary.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the current archived primitive vocabulary requires at most 16-byte alignment"
    )
)]
const STORAGE_ARCHIVE_ALIGNMENT: usize = 16;

#[derive(Debug, Error)]
pub enum StorageFailure {
    #[error(
        "consensus state metadata cannot load as this build's shape; recreate the node's stored \
         state"
    )]
    StateMetadata(#[source] io::Error),
    #[error("consensus storage operation exceeds its admitted byte budget")]
    Capacity,
    #[error("consensus storage stopped after a failed write; restart the node to recover")]
    Stopped,
    #[error("invalid consensus record storage; recreate the node's stored state")]
    InvalidState,
    #[error("the snapshot generation this transfer was reading has been superseded")]
    SnapshotSuperseded,
    #[error("failed to encode consensus record")]
    Encode(#[source] RkyvError),
    #[error("consensus database write failed")]
    Write(#[source] fjall::Error),
}

/// The storage traits require I/O errors. Their carrier keeps the complete typed report and
/// renders its chain when a later report formats the I/O error as one of its own contexts.
#[derive(Debug, Error)]
#[error("{0:#}")]
pub(crate) struct StorageReport<C>(pub(crate) Report<C>);

pub(crate) fn storage_report_io<C>(report: Report<C>) -> io::Error
where
    C: std::error::Error + Send + Sync + 'static,
{
    io::Error::other(StorageReport(report))
}

pub(crate) enum Mutation {
    Put {
        keyspace: Keyspace,
        key: Vec<u8>,
        value: Vec<u8>,
    },
    Delete {
        keyspace: Keyspace,
        key: Vec<u8>,
    },
}

/// A value that can be written as the one current durable consensus archive shape.
pub(crate) trait StorageEncode {
    fn encode_record(&self, writer: RecordWriter) -> Result<RecordWriter, RkyvError>;
}

impl<T> StorageEncode for T
where
    T: for<'serializer> Serialize<
        HighSerializer<IoWriter<RecordWriter>, ArenaHandle<'serializer>, RkyvError>,
    >,
{
    fn encode_record(&self, writer: RecordWriter) -> Result<RecordWriter, RkyvError> {
        rkyv::api::high::to_bytes_in::<_, RkyvError>(self, IoWriter::new(writer))
            .map(IoWriter::into_inner)
    }
}

/// A value that can be recovered from a validated current durable consensus archive.
pub(crate) trait StorageDecode: Sized {
    fn decode_record(bytes: &[u8]) -> io::Result<Self>;
}

impl<T> StorageDecode for T
where
    T: Archive,
    T::Archived: for<'archive> rkyv::bytecheck::CheckBytes<
            rkyv::api::high::HighValidator<'archive, RkyvError>,
        > + Deserialize<T, rkyv::api::high::HighDeserializer<RkyvError>>,
{
    fn decode_record(bytes: &[u8]) -> io::Result<Self> {
        use meticulous::OptionExt as _;

        let decode = || {
            let max_depth = NonZeroUsize::new(STORAGE_ARCHIVE_MAX_DEPTH)
                .assured("the storage archive depth limit is nonzero");
            let mut aligned = AlignedVec::<STORAGE_ARCHIVE_ALIGNMENT>::with_capacity(bytes.len());
            aligned.extend_from_slice(bytes);
            let mut validator = Validator::new(
                ArchiveValidator::with_max_depth(&aligned, Some(max_depth)),
                SharedValidator::new(),
            );
            let archived =
                access_with_context::<T::Archived, _, RkyvError>(&aligned, &mut validator)
                    .change_context(StorageFailure::InvalidState)
                    .map_err(storage_report_io)?;
            let mut deserializer = Pool::default();
            deserialize_using::<T, _, RkyvError>(archived, &mut deserializer)
                .change_context(StorageFailure::InvalidState)
                .map_err(storage_report_io)
        };

        #[cfg(test)]
        {
            // Count the owning archive decoder, not the database recovery loop: Fjall may
            // retain caches and background work after a recovered state is dropped.
            drop(decode());
            let before = alloc_count::stats();
            drop(decode());
            let after = alloc_count::stats();
            let allocated = after
                .alloc_calls
                .checked_sub(before.alloc_calls)
                .assured("a thread's allocation count only grows");
            let freed = after
                .dealloc_calls
                .checked_sub(before.dealloc_calls)
                .assured("a thread's deallocation count only grows");
            assert_eq!(
                freed, allocated,
                "a consensus archive decoder retains no allocation"
            );
        }

        decode()
    }
}

impl Mutation {
    fn write(self, batch: &mut fjall::OwnedWriteBatch) {
        match self {
            Self::Put {
                keyspace,
                key,
                value,
            } => batch.insert(&keyspace, key, value),
            Self::Delete { keyspace, key } => batch.remove(&keyspace, key),
        }
    }
}

/// The backend accepts the complete atomic write and its required barrier together. Only the
/// batch owner selects the mode; tests can discard a backend's unsynchronized writes.
pub(crate) trait CommitBackend {
    fn commit(&self, mutations: Vec<Mutation>, mode: PersistMode) -> io::Result<()>;
}

impl CommitBackend for Database {
    fn commit(&self, mutations: Vec<Mutation>, mode: PersistMode) -> io::Result<()> {
        let mut batch = self.batch().durability(Some(mode));
        for mutation in mutations {
            mutation.write(&mut batch);
        }
        batch
            .commit()
            .map_err(|error| io::Error::other(StorageFailure::Write(error)))
    }
}

pub(crate) struct DurableBatch<'a> {
    mutations: Vec<Mutation>,
    used: usize,
    limit: usize,
    // The job retains the charge across encoding, the database write and fsync.
    _reservation: &'a Reservation,
}

impl<'a> DurableBatch<'a> {
    pub(crate) fn new(reservation: &'a Reservation) -> io::Result<Self> {
        Ok(Self {
            mutations: Vec::new(),
            used: 0,
            limit: Self::byte_limit(reservation)?,
            _reservation: reservation,
        })
    }

    /// The bytes one batch may charge against `reservation`. The other half is kept for Fjall's
    /// journal encoding and the moving batch descriptors.
    pub(crate) fn byte_limit(reservation: &Reservation) -> io::Result<usize> {
        usize::try_from(reservation.bytes() / 2)
            .map_err(|_| io::Error::other(StorageFailure::Capacity))
    }

    pub(crate) fn insert<T: StorageEncode>(
        &mut self,
        keyspace: &Keyspace,
        key: &[u8],
        value: &T,
    ) -> io::Result<()> {
        self.insert_measured(keyspace, key, value)?;
        Ok(())
    }

    /// Writes how the singleton record at `key` changed from `preceding` to `current`: the record
    /// when it was added or replaced, its removal when it was dropped, and nothing when the state
    /// still holds the same shared record.
    pub(crate) fn write_singleton<T: StorageEncode>(
        &mut self,
        keyspace: &Keyspace,
        key: &[u8],
        current: Option<&Arc<T>>,
        preceding: Option<&Arc<T>>,
    ) -> io::Result<()> {
        match (current, preceding) {
            (Some(current), Some(preceding)) if Arc::ptr_eq(current, preceding) => Ok(()),
            (Some(current), _) => self.insert(keyspace, key, current.as_ref()),
            (None, Some(_)) => self.remove(keyspace, key),
            (None, None) => Ok(()),
        }
    }

    /// Insert one record and report how many bytes it encoded to.
    pub(crate) fn insert_measured<T: StorageEncode>(
        &mut self,
        keyspace: &Keyspace,
        key: &[u8],
        value: &T,
    ) -> io::Result<u64> {
        self.charge_key(key)?;
        let writer = RecordWriter {
            bytes: Vec::new(),
            limit: self.remaining(),
        };
        let mut writer = value
            .encode_record(writer)
            .map_err(|error| io::Error::other(StorageFailure::Encode(error)))?;
        self.charge(writer.bytes.len())?;
        writer.bytes.shrink_to_fit();
        let encoded = u64::try_from(writer.bytes.len()).map_err(io::Error::other)?;
        self.mutations.push(Mutation::Put {
            keyspace: keyspace.clone(),
            key: key.to_vec(),
            value: writer.bytes,
        });
        Ok(encoded)
    }

    /// Write a value that is already encoded, such as one restored from a snapshot section.
    pub(crate) fn insert_encoded(
        &mut self,
        keyspace: &Keyspace,
        key: &[u8],
        value: Vec<u8>,
    ) -> io::Result<()> {
        let charged = Self::encoded_insert_bytes(key, value.len())?;
        self.charge(charged)?;
        self.mutations
            .try_reserve_exact(1)
            .map_err(io::Error::other)?;
        self.mutations.push(Mutation::Put {
            keyspace: keyspace.clone(),
            key: key.to_vec(),
            value,
        });
        Ok(())
    }

    /// Whether one already encoded record would cross this batch's reservation-backed limit.
    pub(crate) fn would_exceed_encoded_insert(&self, key: &[u8], value: &[u8]) -> io::Result<bool> {
        let charged = Self::encoded_insert_bytes(key, value.len())?;
        let used = self
            .used
            .checked_add(charged)
            .ok_or_else(|| io::Error::other(StorageFailure::Capacity))?;
        Ok(used > self.limit)
    }

    pub(crate) fn is_empty(&self) -> bool {
        self.mutations.is_empty()
    }

    /// The bytes this batch has charged against its limit so far.
    pub(crate) fn charged(&self) -> usize {
        self.used
    }

    pub(crate) fn remove(&mut self, keyspace: &Keyspace, key: &[u8]) -> io::Result<()> {
        self.charge_key(key)?;
        self.mutations.push(Mutation::Delete {
            keyspace: keyspace.clone(),
            key: key.to_vec(),
        });
        Ok(())
    }

    pub(crate) fn encode<T: StorageEncode>(value: &T, limit: u64) -> io::Result<Vec<u8>> {
        let limit =
            usize::try_from(limit).map_err(|_| io::Error::other(StorageFailure::Capacity))?;
        let writer = RecordWriter {
            bytes: Vec::new(),
            limit,
        };
        let mut writer = value
            .encode_record(writer)
            .map_err(|error| io::Error::other(StorageFailure::Encode(error)))?;
        writer.bytes.shrink_to_fit();
        Ok(writer.bytes)
    }

    /// Commits the batch with the synchronization [`crate::RAFT_LOG_DURABILITY`] promises, which
    /// is the promise this node publishes among its prerequisites.
    pub(crate) fn commit(self, backend: &impl CommitBackend) -> io::Result<()> {
        let mode = match crate::RAFT_LOG_DURABILITY {
            RaftLogDurability::FsyncEveryAppend => PersistMode::SyncAll,
        };
        backend.commit(self.mutations, mode)
    }

    fn charge_key(&mut self, key: &[u8]) -> io::Result<()> {
        self.charge(std::mem::size_of::<Mutation>())?;
        self.charge(key.len())?;
        self.mutations
            .try_reserve_exact(1)
            .map_err(io::Error::other)
    }

    fn encoded_insert_bytes(key: &[u8], value_len: usize) -> io::Result<usize> {
        let with_key = std::mem::size_of::<Mutation>()
            .checked_add(key.len())
            .ok_or_else(|| io::Error::other(StorageFailure::Capacity))?;
        with_key
            .checked_add(value_len)
            .ok_or_else(|| io::Error::other(StorageFailure::Capacity))
    }

    fn charge(&mut self, bytes: usize) -> io::Result<()> {
        let used = self
            .used
            .checked_add(bytes)
            .ok_or_else(|| io::Error::other(StorageFailure::Capacity))?;
        if used > self.limit {
            return Err(io::Error::other(StorageFailure::Capacity));
        }
        self.used = used;
        Ok(())
    }

    fn remaining(&self) -> usize {
        use meticulous::OptionExt as _;
        self.limit
            .checked_sub(self.used)
            .verified("charge never admits bytes beyond the batch limit")
    }
}

pub(crate) struct RecordWriter {
    bytes: Vec<u8>,
    limit: usize,
}

impl Write for RecordWriter {
    fn write(&mut self, input: &[u8]) -> io::Result<usize> {
        let length = self
            .bytes
            .len()
            .checked_add(input.len())
            .ok_or_else(|| io::Error::other(StorageFailure::Capacity))?;
        if length > self.limit {
            return Err(io::Error::other(StorageFailure::Capacity));
        }
        if length > self.bytes.capacity() {
            let doubled = match self.bytes.capacity().checked_mul(2) {
                Some(capacity) => capacity,
                None => self.limit,
            };
            let capacity = doubled.max(64).max(length).min(self.limit);
            let additional = capacity
                .checked_sub(self.bytes.len())
                .ok_or_else(|| io::Error::other(StorageFailure::Capacity))?;
            self.bytes
                .try_reserve_exact(additional)
                .map_err(io::Error::other)?;
        }
        self.bytes.extend_from_slice(input);
        Ok(input.len())
    }

    fn flush(&mut self) -> io::Result<()> {
        Ok(())
    }
}

#[cfg(test)]
mod tests {
    use error_stack::Report;
    use rkyv::rancor::Source as _;

    use super::*;

    #[test]
    fn a_record_decoding_cause_survives_its_io_and_outer_report_boundaries() {
        let failure = <u64 as StorageDecode>::decode_record(&[0xff])
            .expect_err("a byte cannot hold the current u64 archive");
        let typed = failure
            .get_ref()
            .and_then(|error| error.downcast_ref::<StorageReport<StorageFailure>>())
            .expect("the I/O boundary retains its typed report");
        assert!(matches!(
            typed.0.current_context(),
            StorageFailure::InvalidState
        ));
        assert!(typed.0.downcast_ref::<RkyvError>().is_some());
        let carried = format!("{failure:#}");
        let report = error_stack::Report::new(failure).change_context(StorageFailure::InvalidState);
        let rendered = format!("{report:#}");
        assert!(
            rendered.contains(&carried),
            "carried: {carried}; rendered: {rendered}"
        );
    }

    #[test]
    fn a_failed_write_or_encoding_names_its_cause_once_in_a_rendered_chain() {
        let database = fjall::Error::InvalidTrailer;
        let database_cause = database.to_string();
        let write = Report::new(io::Error::other(StorageFailure::Write(database)));
        let encoding = RkyvError::new(io::Error::other("the record does not fit its archive"));
        let encode = Report::new(io::Error::other(StorageFailure::Encode(encoding)));

        assert_eq!(
            format!("{write:#}"),
            format!("consensus database write failed: {database_cause}")
        );
        assert_eq!(
            format!("{encode:#}"),
            "failed to encode consensus record: the record does not fit its archive"
        );
    }
}
