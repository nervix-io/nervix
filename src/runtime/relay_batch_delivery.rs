//! The delivery of one batch's rows to one other node along one channel: whole, or in smaller
//! deliveries one after another when all of them are too much for one.
//!
//! Layer: data plane.
//!
//! - **Owns.** Making a batch's rows ready and sending them, halving what goes in one delivery as
//!   long as the relay memory has no room for it or its body is longer than this node encodes for
//!   one delivery, the order and the contiguous rows of those deliveries, the records all of them
//!   stored, and what is left of the batch when one of them ends before its receiver admitted every
//!   row.
//! - **Depends on.** A delivery's one charge, the parts a receiver asks for within a delivery, and
//!   the records of the rows sent.
//! - **Must not know.** Branches, routes, relay units, what a row carries, or who is told what
//!   became of the rows.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the data plane boundary declared above")
)]
#![cfg_attr(
    nervix_lint,
    nervix::context(
        recurring,
        reason = "every relay batch goes to another node through a delivery made here"
    )
)]

use error_stack::Report;
use meticulous::OptionExt as _;
use nervix_relay_slicing::RelaySliceCursor;
use tracing::debug;

use super::{
    relay_delivery_charge::{
        DeliveryCourse, DeliveryPreparation, PayloadOf, PreparationStep, PreparedDelivery,
    },
    relay_refusal::RelayRefusal,
    relay_slicing::OutboundRelayBody,
    remote_ack_owner::RecordsReturn,
    remote_dispatch::{PendingRemoteAckDelivery, RemoteDispatchError, RemoteDispatcher},
};
use crate::{runtime_ack::AckSet, runtime_schema::RuntimeRecordBatch};

/// The records of the deliveries that took rows of one batch to their receiver, in the order of the
/// rows. The receiver admitted every row of each of them but the last, of which it can have admitted
/// only the first rows.
///
/// A delivery that reports no acknowledgements has none, and its rows are not counted here.
#[derive(Default)]
pub(super) struct BatchRecords {
    /// The deliveries before the last one. A batch that goes whole has none and allocates nothing.
    earlier: Vec<PendingRemoteAckDelivery>,
    last: Option<PendingRemoteAckDelivery>,
}

impl BatchRecords {
    /// Adds `records`, those of the delivery that took the rows after all the others here.
    fn add(&mut self, records: Option<PendingRemoteAckDelivery>) {
        let Some(records) = records else {
            return;
        };
        if let Some(before) = self.last.replace(records) {
            self.earlier.push(before);
        }
    }

    /// The deliveries, in the order of their rows.
    fn deliveries(&self) -> impl Iterator<Item = &PendingRemoteAckDelivery> {
        self.earlier.iter().chain(&self.last)
    }

    /// How many of the batch's first rows the receiver admitted.
    pub(super) fn admitted_rows(&self) -> usize {
        let mut admitted: usize = 0;
        for delivery in self.deliveries() {
            admitted = admitted
                .checked_add(delivery.admitted_rows())
                .assured("the deliveries carry distinct rows of one batch");
        }
        admitted
    }

    /// The return of the records each delivery stored, of those deliveries that still have any out.
    pub(super) fn returns(&self) -> impl Iterator<Item = RecordsReturn> {
        self.deliveries()
            .filter_map(PendingRemoteAckDelivery::records_return)
    }

    /// Has `dispatcher`, which stored them, give up the records of the rows the receiver did not
    /// admit, for whoever answers those rows itself.
    pub(super) fn clear_unadmitted(self, dispatcher: &RemoteDispatcher) {
        let Some(last) = self.last else {
            return;
        };
        for registration in last.registrations()[last.admitted_rows()..]
            .iter()
            .flatten()
        {
            dispatcher.clear_pending_ack(registration);
        }
    }

    /// Hands the records of the rows the receiver did not admit, or can still admit, back to the
    /// delivery that carries those rows next, as [`PendingRemoteAckDelivery::release_unadmitted`]
    /// does.
    pub(super) fn release_unadmitted(self) {
        if let Some(last) = self.last {
            last.release_unadmitted();
        }
    }
}

/// How the delivery of a batch's rows to one receiver ended.
pub(super) enum BatchDelivery {
    /// The receiver admitted every row.
    Admitted(BatchRecords),
    /// The delivery ended before that.
    Ended(Box<UndeliveredRows>),
}

/// What is left of a batch whose delivery ended before its receiver admitted every row.
pub(super) struct UndeliveredRows {
    /// The records of the rows that were sent, which count the first of them, those the receiver
    /// admitted.
    pub(super) records: BatchRecords,
    /// The shares of the rows no delivery stored the records of, unresolved: whatever ends the
    /// batch's delivery resolves them.
    pub(super) unstored: Vec<AckSet>,
    pub(super) end: DeliveryEnd,
}

/// Why a batch's delivery ended before its receiver admitted every row.
pub(super) enum DeliveryEnd {
    /// The delivery's channel or producer ended before the rows left to send were ready.
    Cancelled,
    /// A step of making the rows left to send ready failed.
    Unprepared {
        failure: Report<RemoteDispatchError>,
        step: PreparationStep,
    },
    /// Rows were sent and their receiver did not admit all of them.
    Refused(Report<RemoteDispatchError>),
}

impl DeliveryEnd {
    /// What the sources of the rows left to send are told.
    pub(super) fn reason(&self) -> String {
        match self {
            Self::Cancelled => RelayRefusal::ChannelLifetimeEnded.to_string(),
            Self::Unprepared { failure, .. } => format!("{failure:#}"),
            Self::Refused(failure) => format!("{failure:#}"),
        }
    }

    /// Why the rows left to send are refused.
    pub(super) fn into_refusal(self) -> Report<RelayRefusal> {
        match self {
            Self::Cancelled => Report::new(RelayRefusal::ChannelLifetimeEnded),
            Self::Unprepared { failure, step } => failure.change_context(step.refusal()),
            Self::Refused(failure) => failure.change_context(RelayRefusal::RemoteAdmission),
        }
    }
}

/// How sending rows in one delivery ended.
enum RowsSend {
    /// The receiver admitted every row.
    Admitted,
    /// The rows, which are more than one, are too much for one delivery, as
    /// [`DeliveryPreparation::TooMuchAtOnce`] says. Nothing was sent, and the shares of the rows
    /// come back unresolved.
    TooMuchAtOnce { unstored: Vec<AckSet> },
    /// The delivery ended before the receiver admitted every row, and `unstored` are the shares of
    /// the rows when it stored no records of them.
    Ended {
        unstored: Vec<AckSet>,
        end: DeliveryEnd,
    },
}

impl RemoteDispatcher {
    /// Delivers `outbound`'s rows, a whole batch, along `course`, whose sources wait for the
    /// acknowledgement shares `shares` when the delivery reports to them.
    ///
    /// The batch goes in one delivery when this node encodes all of its body for one and has room
    /// for all of it at once, or when its charge is no larger than a delivery waits for, and
    /// `outbound` keeps its body for the batch's next destination. Otherwise its rows go in smaller
    /// deliveries along the same course, in order and one after another: each takes its own charge,
    /// stores the records of its own rows and takes the channel's next position, and all of them
    /// share the course's bound. So a batch that needs much of this node's relay memory never waits
    /// for all of it behind work that has to finish first, which would in turn wait behind the
    /// batch.
    pub(super) async fn deliver_batch(
        &self,
        course: DeliveryCourse<'_>,
        outbound: &mut OutboundRelayBody<'_>,
        shares: Option<Vec<AckSet>>,
        payload_of: &PayloadOf<'_>,
    ) -> BatchDelivery {
        let mut records = BatchRecords::default();
        let sent = self
            .send_rows(course, outbound, shares, payload_of, &mut records)
            .await;
        match sent {
            RowsSend::Admitted => BatchDelivery::Admitted(records),
            RowsSend::Ended { unstored, end } => BatchDelivery::Ended(Box::new(UndeliveredRows {
                records,
                unstored,
                end,
            })),
            RowsSend::TooMuchAtOnce { unstored } => {
                debug!(
                    target_node = %course.node,
                    rows = outbound.rows().batch().num_rows(),
                    "relay batch goes to its receiver in smaller deliveries, as this node has no \
                     room for all of it at once or its body is too long for one"
                );
                // Few batches get here, so their way on waits on the heap, and no other delivery
                // keeps room for it.
                Box::pin(self.deliver_in_halves(course, outbound.rows(), unstored, payload_of))
                    .await
            }
        }
    }

    /// Delivers the rows of `batch`, which are too much for one delivery, along `course` as
    /// [`Self::deliver_batch`] says: first half of them, and whenever so many are too much for one
    /// delivery either, half as many from there on. A row too long on its own ends the delivery.
    /// `unsent` are the shares of the rows, none when the delivery reports no acknowledgements.
    async fn deliver_in_halves(
        &self,
        course: DeliveryCourse<'_>,
        batch: &RuntimeRecordBatch,
        mut unsent: Vec<AckSet>,
        payload_of: &PayloadOf<'_>,
    ) -> BatchDelivery {
        let mut records = BatchRecords::default();
        let mut cursor = RelaySliceCursor::new(batch.batch().num_rows());
        let mut too_much = true;
        while cursor.admitted_rows() < cursor.total_rows() {
            nervix_primitives::task::consume_budget().await;
            if too_much {
                assert!(
                    cursor.shrink(),
                    "a single row is sent or fails, so rows too much for one delivery are several"
                );
            }
            let part = match batch.slice(cursor.admitted_rows(), cursor.part_rows()) {
                Ok(part) => part,
                Err(error) => {
                    let failure = error.change_context(RemoteDispatchError::Send {
                        target: course.node.clone(),
                    });
                    return BatchDelivery::Ended(Box::new(UndeliveredRows {
                        records,
                        unstored: unsent,
                        end: DeliveryEnd::Unprepared {
                            failure,
                            step: PreparationStep::Encoding,
                        },
                    }));
                }
            };
            let mut outbound = OutboundRelayBody::of_part(&part, cursor.admitted_rows());
            // A delivery that reports no acknowledgements has no shares to divide.
            let mut later = unsent.split_off(cursor.part_rows().min(unsent.len()));
            let sent = self
                .send_rows(
                    course,
                    &mut outbound,
                    Some(unsent),
                    payload_of,
                    &mut records,
                )
                .await;
            match sent {
                RowsSend::Admitted => {
                    cursor.admit();
                    too_much = false;
                    unsent = later;
                }
                RowsSend::TooMuchAtOnce { mut unstored } => {
                    too_much = true;
                    unstored.append(&mut later);
                    unsent = unstored;
                }
                RowsSend::Ended { mut unstored, end } => {
                    unstored.append(&mut later);
                    return BatchDelivery::Ended(Box::new(UndeliveredRows {
                        records,
                        unstored,
                        end,
                    }));
                }
            }
        }
        BatchDelivery::Admitted(records)
    }

    /// Makes `outbound`'s rows ready and sends them along `course` as one delivery, and adds the
    /// records it stored for them to `records`. The room its question was written in goes back as
    /// the delivery ends, and what a part counts as held beside its records ends with it.
    async fn send_rows(
        &self,
        course: DeliveryCourse<'_>,
        outbound: &mut OutboundRelayBody<'_>,
        shares: Option<Vec<AckSet>>,
        payload_of: &PayloadOf<'_>,
        records: &mut BatchRecords,
    ) -> RowsSend {
        let prepared = self
            .prepare_delivery(course, outbound, shares, payload_of)
            .await;
        let PreparedDelivery {
            payload,
            records: mut stored,
            mut question,
            on_its_way: _on_its_way,
        } = match prepared {
            DeliveryPreparation::Prepared(prepared) => *prepared,
            DeliveryPreparation::TooMuchAtOnce { unstored } => {
                return RowsSend::TooMuchAtOnce { unstored };
            }
            DeliveryPreparation::Cancelled { unstored } => {
                return RowsSend::Ended {
                    unstored,
                    end: DeliveryEnd::Cancelled,
                };
            }
            DeliveryPreparation::Failed {
                unstored,
                failure,
                step,
            } => {
                return RowsSend::Ended {
                    unstored,
                    end: DeliveryEnd::Unprepared { failure, step },
                };
            }
        };
        let admission = self
            .dispatch_sliced_relay_payload(
                course,
                payload,
                outbound,
                &mut question,
                stored.as_mut(),
            )
            .await;
        records.add(stored);
        match admission {
            Ok(()) => RowsSend::Admitted,
            Err(refused) => RowsSend::Ended {
                unstored: Vec::new(),
                end: DeliveryEnd::Refused(refused),
            },
        }
    }
}
