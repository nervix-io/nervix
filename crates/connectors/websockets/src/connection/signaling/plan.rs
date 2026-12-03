//! The typed plan of one signaling handshake, as the host hands it to this connector to compile.
//!
//! Layer: engines and infrastructure.
//!
//! - **Owns.** What a handshake does: its wire format with the message types the format speaks, its
//!   steps in the order they run, the matchers that end it, when received data becomes payload, and
//!   how long the whole of it may take.
//! - **Depends on.** Vocabulary names, the jaq wire formats and protobuf descriptors.
//! - **Must not know.** Configuration Models, how a declaration became a plan, resource stores,
//!   how a plan is compiled or how a handshake runs.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "owns the engines and infrastructure boundary declared above"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::input(plans, reason = "the host supplies a decided signaling plan")
)]

use std::time::Duration;

use nervix_jaq::JaqNativeFormat;
use nervix_models::SignalingProtocolName;
use prost_reflect::MessageDescriptor;

/// One signaling handshake, with its programs still the text its declaration wrote and its times
/// already read.
#[derive(Debug, Clone, PartialEq)]
pub struct SignalingPlan {
    /// The protocol the handshake belongs to, which a program that does not compile names.
    pub protocol: SignalingProtocolName,
    /// The format both peers write their signaling messages in.
    pub wire: SignalingWire,
    /// Whether received data is payload from the moment the connection opens.
    pub accept_data: bool,
    /// The steps, which run strictly in this order.
    pub steps: Vec<SignalingPlanStep>,
    /// The jaq matchers that end the handshake during any step.
    pub fail_matchers: Vec<String>,
    /// How long the whole handshake may take.
    pub timeout: Duration,
}

/// The format a handshake's messages travel in, with what that format needs to read and write
/// them.
#[derive(Debug, Clone, PartialEq)]
pub enum SignalingWire {
    /// A self-describing format jaq reads and writes itself.
    Native(JaqNativeFormat),
    /// Protobuf messages of the type each direction speaks.
    Protobuf(SignalingProtobufDescriptors),
}

/// The protobuf message types a signaling protocol speaks in each direction.
#[derive(Debug, Clone, PartialEq)]
pub struct SignalingProtobufDescriptors {
    pub send: MessageDescriptor,
    pub wait: MessageDescriptor,
}

/// One step of a handshake. A step completes before the next one starts.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SignalingPlanStep {
    /// The jaq programs whose outputs are sent, in this order.
    Send(Vec<String>),
    Wait(SignalingPlanWait),
}

/// What one step of a handshake waits for.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct SignalingPlanWait {
    /// The jaq matchers that must all be satisfied, in any arrival order, for the step to complete.
    pub matchers: Vec<String>,
    /// The jaq program whose output, read from the frame that completes the step, joins the
    /// handshake's state.
    pub capture: Option<String>,
    /// The jaq matchers that end the handshake while this step waits.
    pub fail_matchers: Vec<String>,
    /// Whether completing the step makes the data received after it payload.
    pub accept_data: bool,
}
