//! The producer registry routes each exchange's producer events to the producer they name, and
//! the retry backoff doubles up to its maximum.

use std::{num::NonZeroU64, time::Duration};

use nervix_client_wire::{ProducerAdmissionChanged, ProducerEnded, ProducerId, RequestId};
use nervix_models::{ClientProducerAdmission, ClientProducerEndReason};
use nervix_primitives::sync::Arc;

use super::{ProducerEnd, ProducerRegistry, SubmissionId, SubmissionOrder, next_backoff};

fn producer(id: u64) -> ProducerId {
    ProducerId::opened_by(RequestId::new(
        NonZeroU64::new(id).unwrap_or(NonZeroU64::MIN),
    ))
}

#[test]
fn events_reach_the_producer_of_their_own_exchange_only() {
    let registry = ProducerRegistry::default();
    let first = Arc::new(());
    let second = Arc::new(());
    registry.opened(&first, producer(5), ClientProducerAdmission::Open);
    registry.opened(&second, producer(5), ClientProducerAdmission::Suspended);
    let Some(first_signals) = registry.signals(&first, producer(5)) else {
        panic!("the first exchange's producer is registered");
    };
    let Some(second_signals) = registry.signals(&second, producer(5)) else {
        panic!("the second exchange's producer is registered under the same identity");
    };

    registry.admission(
        &first,
        ProducerAdmissionChanged {
            producer: producer(5),
            admission: ClientProducerAdmission::Suspended,
        },
    );
    assert_eq!(
        *first_signals.admission.borrow(),
        ClientProducerAdmission::Suspended
    );
    assert_eq!(
        *second_signals.admission.borrow(),
        ClientProducerAdmission::Suspended,
        "the second producer kept the state it opened with"
    );

    registry.ended(
        &second,
        ProducerEnded {
            producer: producer(5),
            reason: ClientProducerEndReason::Relocated,
            message: "moved".to_string(),
        },
    );
    assert_eq!(
        *second_signals.end.borrow(),
        Some(ProducerEnd::Ended {
            reason: ClientProducerEndReason::Relocated,
            message: "moved".to_string(),
        })
    );
    assert_eq!(*first_signals.end.borrow(), None);
    assert!(registry.signals(&second, producer(5)).is_none());

    registry.exchange_ended(&first);
    assert_eq!(*first_signals.end.borrow(), Some(ProducerEnd::SessionLost));
    assert!(registry.signals(&first, producer(5)).is_none());
}

#[test]
fn the_backoff_doubles_up_to_its_maximum() {
    let maximum = Duration::from_millis(500);
    let mut backoff = Duration::from_millis(100);
    let mut observed = Vec::new();
    for _ in 0..5 {
        backoff = next_backoff(backoff, maximum);
        observed.push(backoff);
    }
    assert_eq!(
        observed,
        vec![
            Duration::from_millis(200),
            Duration::from_millis(400),
            maximum,
            maximum,
            maximum,
        ]
    );
    assert_eq!(next_backoff(Duration::MAX, maximum), maximum);
}

#[test]
fn submission_order_keeps_continuations_and_retries_ahead_of_later_batches() {
    let order = SubmissionOrder::default();
    let first = SubmissionId::from(NonZeroU64::new(1).unwrap_or(NonZeroU64::MIN));
    let second = SubmissionId::from(NonZeroU64::new(2).unwrap_or(NonZeroU64::MIN));
    order.register(first);
    order.register(second);
    let guard_first = order.guard(first);
    let _guard_second = order.guard(second);

    // Before first sends its initial attempt, second must wait.
    assert!(!order.must_wait(first, false));
    assert!(order.must_wait(second, false));

    // Once first has sent its initial attempt, ACK PARALLEL lets second pipeline.
    order.mark_sent_initial(first);
    assert!(!order.must_wait(second, false));

    // If second is retrying after a suspension/refusal, it must wait for first to finish.
    assert!(order.must_wait(second, true));

    // If first enters a NotTaken continuation, second must wait even on its initial attempt.
    order.mark_continuing(first);
    assert!(order.must_wait(second, false));
    assert!(!order.must_wait(first, false));

    // Once first completes and drops its guard, second is free to proceed.
    drop(guard_first);
    assert!(!order.must_wait(second, false));
    assert!(!order.must_wait(second, true));
}

#[cfg(feature = "arrow")]
#[test]
fn slice_not_taken_ipc_slices_single_and_multi_batch_streams_and_rejects_non_suffix() {
    use arrow_array::{RecordBatch, UInt64Array};
    use arrow_schema::{DataType, Field, Schema};
    use nervix_primitives::sync::StdArc;

    use super::{ProducerBatch, slice_not_taken_ipc};

    let schema = StdArc::new(Schema::new(vec![Field::new("id", DataType::UInt64, false)]));
    let single = RecordBatch::try_new(
        schema.clone(),
        vec![StdArc::new(UInt64Array::from(vec![10, 20, 30, 40]))],
    )
    .expect("valid single batch");
    let ipc = ProducerBatch::from_record_batch(&single)
        .expect("encode single batch")
        .ipc;

    // Contiguous suffix [2, 3] yields [30, 40].
    let sliced = slice_not_taken_ipc(&ipc, &[2, 3], 4).expect("slice contiguous suffix");
    let reader =
        arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(&sliced), None).expect("ipc");
    let values: Vec<u64> = reader
        .flat_map(|batch| {
            let batch = batch.expect("batch");
            batch
                .column(0)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .expect("u64")
                .values()
                .to_vec()
        })
        .collect();
    assert_eq!(values, vec![30, 40]);

    // Non-suffix or non-contiguous indices are rejected.
    assert!(slice_not_taken_ipc(&ipc, &[0, 2], 4).is_none());
    assert!(slice_not_taken_ipc(&ipc, &[1, 2], 4).is_none());

    // Multi-RecordBatch IPC stream: [10, 20] + [30, 40, 50], suffix [1, 2, 3, 4] -> [20, 30, 40, 50].
    let part1 = RecordBatch::try_new(
        schema.clone(),
        vec![StdArc::new(UInt64Array::from(vec![10, 20]))],
    )
    .expect("part1");
    let part2 = RecordBatch::try_new(
        schema.clone(),
        vec![StdArc::new(UInt64Array::from(vec![30, 40, 50]))],
    )
    .expect("part2");
    let mut buf = Vec::new();
    let mut writer = arrow_ipc::writer::StreamWriter::try_new(&mut buf, &schema).expect("writer");
    writer.write(&part1).expect("write part1");
    writer.write(&part2).expect("write part2");
    writer.finish().expect("finish");
    let multi_ipc = bytes::Bytes::from(buf);

    let sliced_multi =
        slice_not_taken_ipc(&multi_ipc, &[1, 2, 3, 4], 5).expect("slice multi-batch suffix");
    let reader =
        arrow_ipc::reader::StreamReader::try_new(std::io::Cursor::new(&sliced_multi), None)
            .expect("multi ipc");
    let values: Vec<u64> = reader
        .flat_map(|batch| {
            let batch = batch.expect("batch");
            batch
                .column(0)
                .as_any()
                .downcast_ref::<UInt64Array>()
                .expect("u64")
                .values()
                .to_vec()
        })
        .collect();
    assert_eq!(values, vec![20, 30, 40, 50]);
}
