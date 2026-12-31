//! Tests for the public buffer declarations used in inspection.

use nervix_models::{
    BufferBound, BufferCapacity, BufferOverflow, ClientEmitterEntity, ClusterParameterKey,
    EmitterEntityCapabilities, EmitterEntityKind,
};

#[test]
fn retained_batches_use_the_consumer_session_limit() {
    let declaration =
        EmitterEntityCapabilities::of(EmitterEntityKind::Client(ClientEmitterEntity::Consumer));
    let [buffer] = declaration.bounds.buffers else {
        panic!("the client consumer declares its retained batches");
    };
    assert_eq!(
        buffer.bound,
        BufferBound::Bounded {
            capacity: BufferCapacity::ClusterParameter(
                ClusterParameterKey::ClientConsumerSessionBytes
            ),
            overflow: BufferOverflow::Backpressure,
        },
    );
}
