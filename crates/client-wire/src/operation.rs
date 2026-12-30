//! Operations an operator requested that wait, as the domain list and a progress report show them.

use error_stack::{Report, ResultExt as _};
use flatbuffers::WIPOffset;
use nervix_models::{CommandExecutionReference, Timestamp, WaitingOperationKind};

use crate::{
    codec::{Decoder, Encoder, WireDecodeError, WireEncodeError, wire_enum},
    wire,
};

wire_enum!(ALL_WAITING_OPERATION_KINDS: WaitingOperationKind => wire::WaitingOperationKind { Stop, Sync });

/// One request for an operation that still waits.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct WaitingOperation {
    /// The id `CANCEL` and `ENFORCE` name: the execution reference the operation was requested
    /// under. A request Nervix made itself has none, and nothing calls it off. Its kind says whether
    /// it can be enforced.
    pub id: Option<CommandExecutionReference>,
    pub kind: WaitingOperationKind,
    /// When the request was made.
    pub since: Timestamp,
}

impl From<nervix_models::WaitingOperation> for WaitingOperation {
    fn from(operation: nervix_models::WaitingOperation) -> Self {
        Self {
            id: operation.id,
            kind: operation.kind,
            since: operation.since,
        }
    }
}

impl WaitingOperation {
    pub(crate) fn encode<'fbb>(
        &self,
        encoder: &mut Encoder<'fbb>,
    ) -> Result<WIPOffset<wire::WaitingOperation<'fbb>>, Report<WireEncodeError>> {
        let id = match &self.id {
            Some(id) => Some(encoder.text("WaitingOperation.id", id.as_str())?),
            None => None,
        };
        Ok(wire::WaitingOperation::create(
            encoder.fbb(),
            &wire::WaitingOperationArgs {
                id,
                kind: Some(self.kind.into()),
                since_unix_nanos: self.since.unix_nanos(),
            },
        ))
    }

    pub(crate) fn decode(
        decoder: Decoder<'_>,
        operation: wire::WaitingOperation<'_>,
    ) -> Result<Self, Report<WireDecodeError>> {
        let id = match operation.id() {
            Some(id) => {
                let id = decoder.check_text("WaitingOperation.id", id)?;
                let id = CommandExecutionReference::parse(id).change_context(
                    WireDecodeError::InvalidValue {
                        field: "WaitingOperation.id",
                        kind: "command execution reference",
                    },
                )?;
                Some(id)
            }
            None => None,
        };
        Ok(Self {
            id,
            kind: decoder.required_enumeration("WaitingOperation.kind", operation.kind())?,
            since: Timestamp::from_unix_nanos(operation.since_unix_nanos()),
        })
    }
}
