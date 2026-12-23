//! Whole deliveries in parts, for any sizes of a batch's rows and any limits of its two nodes.
//!
//! Layer: test harness.
//!
//! - **Owns.** The claims over the parts a cursor selects until its batch is delivered or refused:
//!   they cover every row once and in order, none is above a limit, only a row too large by itself
//!   ends the delivery early, and the batch is cut a bounded number of times.
//! - **Depends on.** The production cursor.
//! - **Must not know.** What a row holds, how a batch is encoded or how its parts travel.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use std::{num::NonZeroU64, ops::Range};

use nervix_models::PeerReceiveBounds;

use super::{RelayPartFit, RelaySliceCursor};

/// What one row adds to each of the three sizes of a part.
#[derive(Clone, Copy)]
struct RowSizes {
    decoded: u64,
    body: u64,
    description: u64,
}

/// A batch by its sizes. Every body and every description also takes some bytes of its own,
/// however few rows it covers.
struct Batch {
    rows: Vec<RowSizes>,
    body_frame: u64,
    description_frame: u64,
}

impl Batch {
    fn decoded(&self, part: &Range<usize>) -> u64 {
        self.rows[part.clone()].iter().map(|row| row.decoded).sum()
    }

    fn body(&self, part: &Range<usize>) -> u64 {
        let rows: u64 = self.rows[part.clone()].iter().map(|row| row.body).sum();
        self.body_frame + rows
    }

    fn description(&self, part: &Range<usize>) -> u64 {
        let rows: u64 = self.rows[part.clone()]
            .iter()
            .map(|row| row.description)
            .sum();
        self.description_frame + rows
    }
}

/// What one run of the receiver takes at once.
struct Receiver {
    bounds: PeerReceiveBounds,
    description_limit: u64,
}

/// What a node answers to a part it does not take.
enum Refusal {
    Bounds(PeerReceiveBounds),
    Description,
}

/// The two nodes of a delivery. Another run of the receiver, with limits of its own, takes the
/// place of the first one once that one has answered `answers_of_first_run` parts.
struct Nodes {
    sender_description_limit: u64,
    receiver_runs: [Receiver; 2],
    answers_of_first_run: usize,
}

impl Nodes {
    fn receiver(&self, answered: usize) -> &Receiver {
        if answered < self.answers_of_first_run {
            &self.receiver_runs[0]
        } else {
            &self.receiver_runs[1]
        }
    }

    /// The sender describes a part before the receiver hears of it, and the receiver reads the
    /// description before it judges what the description says.
    fn refusal(&self, batch: &Batch, part: &Range<usize>, answered: usize) -> Option<Refusal> {
        let receiver = self.receiver(answered);
        let described = batch.description(part);
        if described > self.sender_description_limit || described > receiver.description_limit {
            return Some(Refusal::Description);
        }
        if batch.body(part) > receiver.bounds.relay_batch_bytes.get()
            || batch.decoded(part) > receiver.bounds.relay_decoded_bytes.get()
        {
            return Some(Refusal::Bounds(receiver.bounds));
        }
        None
    }
}

struct Delivery {
    batch: Batch,
    nodes: Nodes,
}

impl Delivery {
    fn from_bytes(bytes: &[u8]) -> Self {
        let mut bytes = bytes.iter().map(|byte| u64::from(*byte));
        let mut byte = || bytes.next().unwrap_or(0);
        // From below the size of one row to above the size of all of them.
        let limit = |seed: u64| NonZeroU64::MIN.saturating_add(seed * seed / 4);
        let mut receiver = || Receiver {
            bounds: PeerReceiveBounds {
                relay_batch_bytes: limit(byte()),
                relay_decoded_bytes: limit(byte()),
                bulk_chunk_bytes: NonZeroU64::MIN,
                bulk_window_bytes: NonZeroU64::MIN,
            },
            description_limit: limit(byte()).get(),
        };
        let receiver_runs = [receiver(), receiver()];
        let sender_description_limit = limit(byte()).get();
        let answers_of_first_run = usize::try_from(byte() % 16).expect("less than sixteen");
        let body_frame = byte();
        let description_frame = byte();
        let mut rows = Vec::new();
        while let Some(decoded) = bytes.next() {
            rows.push(RowSizes {
                decoded,
                body: bytes.next().unwrap_or(0),
                description: bytes.next().unwrap_or(0),
            });
        }
        Self {
            batch: Batch {
                rows,
                body_frame,
                description_frame,
            },
            nodes: Nodes {
                sender_description_limit,
                receiver_runs,
                answers_of_first_run,
            },
        }
    }

    /// Drives a cursor as the sending dispatcher does, and checks every part it selects.
    fn check(&self) {
        let total = self.batch.rows.len();
        let mut cursor = RelaySliceCursor::new(total);
        let mut delivered = 0;
        let mut answered = 0;
        let mut cuts = 0;
        let mut longest = total;
        while cursor.admitted_rows() < cursor.total_rows() {
            assert_eq!(
                cursor.admitted_rows(),
                delivered,
                "the next part starts at the first row no receiver took"
            );
            let part = delivered..delivered + cursor.part_rows();
            assert!(!part.is_empty(), "every part carries a row");
            assert!(part.end <= total, "a part never runs past the batch");
            assert!(part.len() <= longest, "a part never grows back");
            longest = part.len();

            let mut fit = cursor.fit_decoded(self.batch.decoded(&part));
            if fit == RelayPartFit::Fits {
                fit = cursor.fit_body(self.batch.body(&part));
            }
            match fit {
                RelayPartFit::Fits => {}
                RelayPartFit::Cut => {
                    assert!(cursor.part_rows() < part.len());
                    cuts += 1;
                    continue;
                }
                RelayPartFit::RowTooLarge => {
                    assert_eq!(part.len(), 1);
                    assert!(
                        self.nodes.receiver_runs.iter().any(|receiver| {
                            self.batch.body(&part) > receiver.bounds.relay_batch_bytes.get()
                                || self.batch.decoded(&part)
                                    > receiver.bounds.relay_decoded_bytes.get()
                        }),
                        "a row a receiver takes is never given up for its size"
                    );
                    return;
                }
            }
            let refusal = self.nodes.refusal(&self.batch, &part, answered);
            answered += 1;
            match refusal {
                None => {
                    delivered = part.end;
                    cursor.admit();
                }
                Some(Refusal::Bounds(bounds)) => cursor.refuse(bounds),
                Some(Refusal::Description) => {
                    if !cursor.shrink() {
                        assert_eq!(
                            part.len(),
                            1,
                            "only a row whose description is too long by itself ends the delivery"
                        );
                        return;
                    }
                    assert!(cursor.part_rows() < part.len());
                    cuts += 1;
                }
            }
            assert!(
                cuts <= total.ilog2(),
                "every cut halves the parts, whichever limit asked for it"
            );
        }
        assert_eq!(delivered, total, "the parts cover the whole batch");
        assert_eq!(cursor.admitted_rows(), total);
    }
}

#[test]
fn bolero_the_parts_of_any_batch_cover_every_row_once_in_order_within_every_limit() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(256)
        .for_each(|bytes: &[u8]| Delivery::from_bytes(bytes).check());
}
