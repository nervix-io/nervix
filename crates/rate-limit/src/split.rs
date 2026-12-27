//! Splitting one ingestor read against its unit's `RATE LIMIT` verdicts.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** The synchronous decision that walks a read's messages in order, separates accepted
//!   messages from consumed (`SKIP` or permanent) refusals, and stops at the first `PAUSE`
//!   refusal so that message and every message after it return to the transport unconsumed.
//! - **Depends on.** Checked index arithmetic and `meticulous` invariant annotations.
//! - **Must not know.** Connector drivers, async runtimes, allowances, clocks, metrics or graphs.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the pure read-split decision")
)]

use meticulous::OptionExt as _;

/// What judging one message of a read decided, in the order the transport returned the batch.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum ReadMessageVerdict<S, P> {
    /// Every clause admitted the message, so it enters the graph.
    Accepted,
    /// A `SKIP` clause refused the message, so it is consumed as a `THROTTLED` error and settled
    /// with the batch.
    Skipped(S),
    /// The message can never be admitted (its cost exceeds a clause's burst or its measure
    /// failed), so it is consumed and settled with the batch whatever the clause's behavior.
    NeverAdmissible(S),
    /// A `PAUSE` clause refused the message. Judging stops here: this message and every message
    /// after it go back to the transport unconsumed, and the ingestor waits for `P`.
    Paused(P),
}

/// One message of a read that was consumed as a rate-limit refusal rather than entering the graph.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SkippedMessage<S> {
    /// The message's zero-based position in the original read batch.
    pub index: usize,
    /// The refusal produced for this message.
    pub refusal: S,
}

/// The suffix of a read batch that returns to its transport unconsumed after a `PAUSE` refusal.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct ReturnedSuffix<P> {
    /// Zero-based index of the first message returned, which is the message `PAUSE` refused.
    pub start: usize,
    /// Number of returned messages (`batch_len - start`), always at least one.
    pub count: usize,
    /// The wait detail reported by the refusing `PAUSE` clause.
    pub pause: P,
}

/// The three disjoint parts of one read batch after judging its messages in order.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SplitRead<S, P> {
    /// Zero-based indices of accepted messages, in original read order.
    pub accepted: Vec<usize>,
    /// Consumed (`SKIP` and never-admissible) refusals, in original read order.
    pub skipped: Vec<SkippedMessage<S>>,
    /// The suffix returned unconsumed starting at the first `PAUSE` refusal, or `None` when no
    /// `PAUSE` clause refused any message of the read.
    pub returned: Option<ReturnedSuffix<P>>,
}

impl<S, P> SplitRead<S, P> {
    /// How many leading messages of the read were either accepted or consumed (`0..prefix_len`),
    /// leaving `prefix_len..batch_len` to return to the transport.
    pub fn prefix_len(&self) -> usize {
        self.accepted
            .len()
            .checked_add(self.skipped.len())
            .verified("accepted and skipped indices partition the prefix of the read")
    }
}

/// Judges the `count` messages of one read in order (`0..count`), delivering each accepted index
/// to `on_accepted` and each consumed refusal (`SKIP` or never-admissible) to `on_skipped`, and
/// stops at the first `PAUSE` refusal so that message and every message after it return to the
/// transport unconsumed.
///
/// Once `judge` returns [`ReadMessageVerdict::Paused`], `judge` is not called for any later index,
/// so nothing after the first `PAUSE` refusal is judged, charged, accepted or skipped.
#[cfg_attr(
    nervix_lint,
    nervix::dispatch(
        reason = "the caller supplies pure synchronous verdict and collection callbacks; local \
                  closure bodies remain analyzed"
    )
)]
pub fn split_read_into<S, P, E>(
    count: usize,
    mut judge: impl FnMut(usize) -> Result<ReadMessageVerdict<S, P>, E>,
    mut on_accepted: impl FnMut(usize),
    mut on_skipped: impl FnMut(SkippedMessage<S>),
) -> Result<Option<ReturnedSuffix<P>>, E> {
    for index in 0..count {
        match judge(index)? {
            ReadMessageVerdict::Accepted => on_accepted(index),
            ReadMessageVerdict::Skipped(refusal) | ReadMessageVerdict::NeverAdmissible(refusal) => {
                on_skipped(SkippedMessage { index, refusal });
            }
            ReadMessageVerdict::Paused(pause) => {
                let remaining = count
                    .checked_sub(index)
                    .verified("index is strictly less than count");
                return Ok(Some(ReturnedSuffix {
                    start: index,
                    count: remaining,
                    pause,
                }));
            }
        }
    }

    Ok(None)
}

/// Judges the `count` messages of one read in order (`0..count`) and splits them into accepted
/// messages, consumed refusals (`SKIP` and never-admissible), and the returned suffix beginning at
/// the first `PAUSE` refusal.
///
/// Once `judge` returns [`ReadMessageVerdict::Paused`], `judge` is not called for any later index,
/// so nothing after the first `PAUSE` refusal is judged, charged, accepted or skipped.
pub fn split_read<S, P, E>(
    count: usize,
    judge: impl FnMut(usize) -> Result<ReadMessageVerdict<S, P>, E>,
) -> Result<SplitRead<S, P>, E> {
    let mut accepted = Vec::with_capacity(count);
    let mut skipped = Vec::new();
    let returned = split_read_into(
        count,
        judge,
        |index| accepted.push(index),
        |message| skipped.push(message),
    )?;

    Ok(SplitRead {
        accepted,
        skipped,
        returned,
    })
}

#[cfg(test)]
mod tests {
    use std::convert::Infallible;

    use meticulous::ResultExt as _;

    use super::*;

    #[test]
    fn split_read_stops_judging_at_first_pause_and_keeps_order() {
        let verdicts = [
            ReadMessageVerdict::Accepted,
            ReadMessageVerdict::Skipped("skip-1"),
            ReadMessageVerdict::NeverAdmissible("limit-2"),
            ReadMessageVerdict::Accepted,
            ReadMessageVerdict::Paused("pause-4"),
            ReadMessageVerdict::Accepted,
            ReadMessageVerdict::Skipped("skip-6"),
        ];
        let mut judged = Vec::new();
        let split = split_read::<&str, &str, Infallible>(verdicts.len(), |index| {
            judged.push(index);
            Ok(verdicts[index].clone())
        })
        .assured("infallible test verdicts never fail");

        assert_eq!(judged, vec![0, 1, 2, 3, 4]);
        assert_eq!(split.accepted, vec![0, 3]);
        assert_eq!(
            split.skipped,
            vec![
                SkippedMessage {
                    index: 1,
                    refusal: "skip-1",
                },
                SkippedMessage {
                    index: 2,
                    refusal: "limit-2",
                },
            ]
        );
        assert_eq!(
            split.returned,
            Some(ReturnedSuffix {
                start: 4,
                count: 3,
                pause: "pause-4",
            })
        );
        assert_eq!(split.prefix_len(), 4);
    }

    #[test]
    fn split_read_handles_pause_at_first_message() {
        let mut judged = Vec::new();
        let split = split_read::<(), usize, Infallible>(4, |index| {
            judged.push(index);
            Ok(ReadMessageVerdict::Paused(index))
        })
        .assured("infallible test verdicts never fail");

        assert_eq!(judged, vec![0]);
        assert!(split.accepted.is_empty());
        assert!(split.skipped.is_empty());
        assert_eq!(
            split.returned,
            Some(ReturnedSuffix {
                start: 0,
                count: 4,
                pause: 0,
            })
        );
        assert_eq!(split.prefix_len(), 0);
    }

    #[test]
    fn split_read_returns_none_when_nothing_pauses() {
        let verdicts = [
            ReadMessageVerdict::Accepted,
            ReadMessageVerdict::Skipped(1usize),
            ReadMessageVerdict::NeverAdmissible(2usize),
        ];
        let split =
            split_read::<usize, (), Infallible>(
                verdicts.len(),
                |index| Ok(verdicts[index].clone()),
            )
            .assured("infallible test verdicts never fail");

        assert_eq!(split.accepted, vec![0]);
        assert_eq!(
            split.skipped,
            vec![
                SkippedMessage {
                    index: 1,
                    refusal: 1
                },
                SkippedMessage {
                    index: 2,
                    refusal: 2
                },
            ]
        );
        assert_eq!(split.returned, None);
        assert_eq!(split.prefix_len(), 3);
    }
}
