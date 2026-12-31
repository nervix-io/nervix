//! The retained memory warnings through the exported C ABI.

use std::num::NonZeroU16;

use nervix_models::{
    AwaitingMemory, ControlGroup, ControlGroupHierarchy, CrowdedParametrizer, MemoryRoom,
    ModelKind, ModelName, NodeRef, NodeShortfall, PlannedMemory, ServerShortfall,
};

use super::*;
use crate::{
    MemoryRoomBound, MemoryWarnings, PlanBasis, nx_memory_warnings_awaiting,
    nx_memory_warnings_awaiting_count, nx_memory_warnings_crowded,
    nx_memory_warnings_crowded_count, nx_memory_warnings_free, nx_memory_warnings_shortfall,
    nx_memory_warnings_shortfall_control_group, nx_memory_warnings_shortfall_count,
    nx_memory_warnings_shortfall_node, nx_memory_warnings_shortfall_node_elsewhere,
    nx_memory_warnings_shortfall_room, nx_outcome_memory_warnings,
};

const MIB: u64 = 1 << 20;

fn warned(warnings: Option<nervix_models::MemoryWarnings>) -> *mut Outcome {
    let mut outcome = command_outcome(
        CommandDisposition::Completed {
            already_existed: false,
        },
        false,
    );
    outcome.memory_warnings = warnings.map(Box::new);
    Box::into_raw(Box::new(Outcome::new(outcome)))
}

/// A change that adds a deduplicator without a size limit and two units of a relay to a server with
/// room for 1,024 MiB, brings an input that has not reported its partitions, and leaves a
/// parametrizer with more partitions than branches.
fn warnings() -> nervix_models::MemoryWarnings {
    let units = |units| NonZeroU64::new(units).assured("the test adds at least one unit");
    nervix_models::MemoryWarnings {
        shortfalls: vec![ServerShortfall {
            server: name("node-1"),
            room: MemoryRoom {
                bytes: 1024 * MIB,
                bound: nervix_models::MemoryRoomBound::ControlGroup(ControlGroup {
                    hierarchy: ControlGroupHierarchy::Unified,
                    path: "/orders/server".to_string(),
                }),
                missing: Vec::new(),
            },
            nodes: vec![
                NodeShortfall {
                    node: NodeRef::new(ModelKind::Deduplicator, name::<ModelName>("first_seen")),
                    units: units(1),
                    planned: PlannedMemory::AtLeast(2000 * MIB),
                    basis: nervix_models::PlanBasis::Maximum,
                    elsewhere: Some(name("node-2")),
                },
                NodeShortfall {
                    node: NodeRef::new(ModelKind::Relay, name::<ModelName>("notifications")),
                    units: units(2),
                    planned: PlannedMemory::Exactly(4 * MIB),
                    basis: nervix_models::PlanBasis::Request,
                    elsewhere: None,
                },
            ],
        }],
        awaiting: vec![AwaitingMemory {
            node: NodeRef::new(ModelKind::Ingestor, name::<ModelName>("orders")),
            planned: PlannedMemory::Exactly(6000 * MIB),
            basis: nervix_models::PlanBasis::Request,
        }],
        crowded: vec![CrowdedParametrizer {
            parametrizer: name("by_tenant"),
            partitions: NonZeroU16::new(5).assured("the test names a positive number"),
            max_branches: units(3),
        }],
    }
}

/// What the C ABI shows of one graph node a short server gets.
struct ShownNode {
    kind: &'static [u8],
    entity: &'static [u8],
    units: u64,
    planned: PlannedMemory,
    basis: PlanBasis,
    elsewhere: Option<&'static [u8]>,
}

/// The bytes a borrowing accessor wrote.
///
/// # Safety
/// `data` and `len` came from one accessor of a handle that is still live.
unsafe fn borrowed<'a>(data: *const u8, len: usize) -> &'a [u8] {
    // SAFETY: the caller passes one accessor's bytes, which its live handle owns.
    unsafe { slice::from_raw_parts(data, len) }
}

#[test]
fn every_memory_warning_enum_has_its_header_value() {
    for (basis, value) in [
        (nervix_models::PlanBasis::Request, 1),
        (nervix_models::PlanBasis::Maximum, 2),
    ] {
        assert_eq!(header_value(PlanBasis::from(basis)), value);
    }
    for (bound, value) in [
        (nervix_models::MemoryRoomBound::Data, 1),
        (nervix_models::MemoryRoomBound::AvailableRam, 2),
        (
            nervix_models::MemoryRoomBound::ControlGroup(ControlGroup {
                hierarchy: ControlGroupHierarchy::Unified,
                path: "/".to_string(),
            }),
            3,
        ),
    ] {
        assert_eq!(header_value(MemoryRoomBound::from(&bound)), value);
    }
}

#[test]
fn a_short_server_names_its_room_and_every_graph_node_after_its_outcome_is_freed() {
    let outcome = warned(Some(warnings()));
    let mut warnings: *mut MemoryWarnings = ptr::null_mut();
    let mut text = ptr::null();
    let mut text_len = 0;
    let mut other = ptr::null();
    let mut other_len = 0;
    let mut planned = 0_u64;
    let mut planned_at_least = false;
    let mut short_by = 0_u64;
    let mut short_by_at_least = false;
    let mut nodes = 0_usize;
    let mut basis = PlanBasis::Request;
    // SAFETY: handles are live, outputs writable, and each returned handle is freed once below.
    unsafe {
        succeeded(nx_outcome_memory_warnings(outcome, &mut warnings));
        nx_outcome_free(outcome);

        assert_eq!(nx_memory_warnings_shortfall_count(warnings), 1);
        assert!(nx_memory_warnings_shortfall(
            warnings,
            0,
            &mut text,
            &mut text_len,
            &mut planned,
            &mut planned_at_least,
            &mut short_by,
            &mut short_by_at_least,
            &mut nodes,
        ));
        assert_eq!(borrowed(text, text_len), b"node-1");
        assert_eq!((planned, planned_at_least), (2004 * MIB, true));
        assert_eq!((short_by, short_by_at_least), (980 * MIB, true));
        assert_eq!(nodes, 2);

        let mut room = 0_u64;
        let mut bound = MemoryRoomBound::Data;
        let mut complete = false;
        assert!(nx_memory_warnings_shortfall_room(
            warnings,
            0,
            &mut room,
            &mut bound,
            &mut complete,
        ));
        assert_eq!(
            (room, bound, complete),
            (1024 * MIB, MemoryRoomBound::ControlGroup, true)
        );
        assert!(nx_memory_warnings_shortfall_control_group(
            warnings,
            0,
            &mut text,
            &mut text_len,
        ));
        assert_eq!(borrowed(text, text_len), b"/orders/server");

        let mut units = 0_u64;
        for (index, expected) in [
            ShownNode {
                kind: b"DEDUPLICATOR",
                entity: b"first_seen",
                units: 1,
                planned: PlannedMemory::AtLeast(2000 * MIB),
                basis: PlanBasis::Maximum,
                elsewhere: Some(b"node-2"),
            },
            ShownNode {
                kind: b"RELAY",
                entity: b"notifications",
                units: 2,
                planned: PlannedMemory::Exactly(4 * MIB),
                basis: PlanBasis::Request,
                elsewhere: None,
            },
        ]
        .into_iter()
        .enumerate()
        {
            assert!(nx_memory_warnings_shortfall_node(
                warnings,
                0,
                index,
                &mut text,
                &mut text_len,
                &mut other,
                &mut other_len,
                &mut units,
                &mut planned,
                &mut planned_at_least,
                &mut basis,
            ));
            assert_eq!(borrowed(text, text_len), expected.kind);
            assert_eq!(borrowed(other, other_len), expected.entity);
            assert_eq!(units, expected.units);
            assert_eq!(planned, expected.planned.known_bytes());
            assert_eq!(planned_at_least, expected.planned.is_partial());
            assert_eq!(basis, expected.basis);
            let named = nx_memory_warnings_shortfall_node_elsewhere(
                warnings,
                0,
                index,
                &mut text,
                &mut text_len,
            );
            assert_eq!(named, expected.elsewhere.is_some());
            if let Some(server) = expected.elsewhere {
                assert_eq!(borrowed(text, text_len), server);
            }
        }
        nx_memory_warnings_free(warnings);
    }
}

#[test]
fn an_input_without_partitions_and_a_crowded_parametrizer_keep_their_figures() {
    let outcome = warned(Some(warnings()));
    let mut warnings: *mut MemoryWarnings = ptr::null_mut();
    let mut text = ptr::null();
    let mut text_len = 0;
    let mut other = ptr::null();
    let mut other_len = 0;
    let mut planned = 0_u64;
    let mut planned_at_least = true;
    let mut basis = PlanBasis::Maximum;
    let mut partitions = 0_u32;
    let mut max_branches = 0_u64;
    // SAFETY: handles are live, outputs writable, and each returned handle is freed once below.
    unsafe {
        succeeded(nx_outcome_memory_warnings(outcome, &mut warnings));
        assert_eq!(nx_memory_warnings_awaiting_count(warnings), 1);
        assert!(nx_memory_warnings_awaiting(
            warnings,
            0,
            &mut text,
            &mut text_len,
            &mut other,
            &mut other_len,
            &mut planned,
            &mut planned_at_least,
            &mut basis,
        ));
        assert_eq!(borrowed(text, text_len), b"INGESTOR");
        assert_eq!(borrowed(other, other_len), b"orders");
        assert_eq!(
            (planned, planned_at_least, basis),
            (6000 * MIB, false, PlanBasis::Request)
        );

        assert_eq!(nx_memory_warnings_crowded_count(warnings), 1);
        assert!(nx_memory_warnings_crowded(
            warnings,
            0,
            &mut text,
            &mut text_len,
            &mut partitions,
            &mut max_branches,
        ));
        assert_eq!(borrowed(text, text_len), b"by_tenant");
        assert_eq!((partitions, max_branches), (5, 3));
        nx_memory_warnings_free(warnings);
        nx_outcome_free(outcome);
    }
}

#[test]
fn an_index_outside_a_list_has_no_entry_and_every_out_parameter_is_optional() {
    let mut data = warnings();
    let [shortfall] = data.shortfalls.as_mut_slice() else {
        panic!("the test's change overloads one server");
    };
    shortfall.room.bound = nervix_models::MemoryRoomBound::Data;
    let outcome = warned(Some(data));
    let mut warnings: *mut MemoryWarnings = ptr::null_mut();
    let mut text = ptr::null();
    let mut text_len = 0;
    // SAFETY: handles are live, outputs writable or null, and each returned handle is freed once
    // below.
    unsafe {
        succeeded(nx_outcome_memory_warnings(outcome, &mut warnings));
        nx_outcome_free(outcome);
        for (index, listed) in [(0, true), (1, false)] {
            assert_eq!(
                nx_memory_warnings_shortfall(
                    warnings,
                    index,
                    ptr::null_mut(),
                    ptr::null_mut(),
                    ptr::null_mut(),
                    ptr::null_mut(),
                    ptr::null_mut(),
                    ptr::null_mut(),
                    ptr::null_mut(),
                ),
                listed
            );
            assert_eq!(
                nx_memory_warnings_shortfall_room(
                    warnings,
                    index,
                    ptr::null_mut(),
                    ptr::null_mut(),
                    ptr::null_mut(),
                ),
                listed
            );
            assert_eq!(
                nx_memory_warnings_awaiting(
                    warnings,
                    index,
                    ptr::null_mut(),
                    ptr::null_mut(),
                    ptr::null_mut(),
                    ptr::null_mut(),
                    ptr::null_mut(),
                    ptr::null_mut(),
                    ptr::null_mut(),
                ),
                listed
            );
            assert_eq!(
                nx_memory_warnings_crowded(
                    warnings,
                    index,
                    ptr::null_mut(),
                    ptr::null_mut(),
                    ptr::null_mut(),
                    ptr::null_mut(),
                ),
                listed
            );
            // Data bounds this server's room, so no control group does.
            assert!(!nx_memory_warnings_shortfall_control_group(
                warnings,
                index,
                &mut text,
                &mut text_len,
            ));
        }
        for (shortfall, index, listed) in [(0, 0, true), (0, 1, true), (0, 2, false), (1, 0, false)]
        {
            assert_eq!(
                nx_memory_warnings_shortfall_node(
                    warnings,
                    shortfall,
                    index,
                    ptr::null_mut(),
                    ptr::null_mut(),
                    ptr::null_mut(),
                    ptr::null_mut(),
                    ptr::null_mut(),
                    ptr::null_mut(),
                    ptr::null_mut(),
                    ptr::null_mut(),
                ),
                listed
            );
            // Another server has the room for the first graph node alone.
            assert_eq!(
                nx_memory_warnings_shortfall_node_elsewhere(
                    warnings,
                    shortfall,
                    index,
                    ptr::null_mut(),
                    ptr::null_mut(),
                ),
                shortfall == 0 && index == 0
            );
        }
        assert!(text.is_null());
        nx_memory_warnings_free(warnings);
    }
}

#[test]
fn an_outcome_without_a_memory_warning_refuses_to_show_one() {
    let outcome = warned(None);
    let mut warnings: *mut MemoryWarnings = ptr::null_mut();
    // SAFETY: the outcome is live until it is freed, and a missing handle is a refusal under test.
    unsafe {
        for failure in [
            nx_outcome_memory_warnings(outcome, &mut warnings),
            nx_outcome_memory_warnings(outcome, ptr::null_mut()),
            nx_outcome_memory_warnings(ptr::null(), &mut warnings),
        ] {
            assert_eq!(failure_kind(failure), FailureKind::InvalidArgument);
        }
        assert!(warnings.is_null());
        nx_memory_warnings_free(ptr::null_mut());
        nx_outcome_free(outcome);
    }
}
