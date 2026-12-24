//! The frame a reorderer copy is stored in: what it says about itself ahead of the rows it holds.
//!
//! Layer: data plane.
//! - **Owns.** The copy's magic, header and route table, their limits, and where each section of a
//!   copy lies.
//! - **Depends on.** The node's snapshot limits and the archived forms of names and timestamps.
//! - **Must not know.** What the containers behind the route table hold, or what a branch does with
//!   a copy.

#![cfg_attr(
    nervix_lint,
    nervix::layer(data_plane, reason = "owns the stored frame of held rows")
)]

use std::ops::Range;

use rkyv::{Archive, Deserialize as RkyvDeserialize, Serialize as RkyvSerialize};

use super::*;
use crate::runtime::materialized_snapshot::decode_aligned_rkyv;

const REORDERER_SNAPSHOT_MAGIC: [u8; 8] = *b"NVXREO64";
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the reorderer copy frame contains magic and one four-byte length"
    )
)]
const REORDERER_SNAPSHOT_FRAME_BYTES: usize = REORDERER_SNAPSHOT_MAGIC.len() + 4;

/// What a copy states about itself. Its size does not depend on what the branch held.
#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
struct CopyHeader {
    /// The revision the copy was published at.
    revision: u64,
    /// What the branch held, or nothing when it had ended, or handed over, what it held.
    branch: Option<CopiedBranchHeader>,
}

#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
struct CopiedBranchHeader {
    /// The lifetime of the branch key that held the rows.
    incarnation: u64,
    /// The arrival sequence the branch's next row takes.
    next_arrival_sequence: u64,
    /// How many rows each of the two containers holds.
    rows: u64,
    route_table_bytes: u64,
    rows_bytes: u64,
    order_bytes: u64,
}

/// What one route held: the newest `rows` of the branch's rows.
#[derive(Debug, Clone, PartialEq, Eq, Archive, RkyvSerialize, RkyvDeserialize)]
pub(super) struct CopiedRoute {
    pub(super) relay: RelayName,
    pub(super) rows: u64,
    pub(super) flush_at: Option<Timestamp>,
}

/// The sections of a copy ahead of its containers, and the bytes the containers take behind them.
pub(super) struct FramedSections {
    leading: Vec<u8>,
    container_bytes: u64,
}

impl FramedSections {
    /// The whole copy of a branch that holds nothing any more.
    pub(super) fn empty(revision: u64, executor: &Executor) -> SnapshotResult<Self> {
        let header = CopyHeader {
            revision,
            branch: None,
        };
        Ok(Self {
            leading: header.framed(executor)?,
            container_bytes: 0,
        })
    }

    /// The header and route table of `generation`, whose `rows` rows and their order take
    /// `rows_bytes` and `order_bytes` as containers.
    pub(super) fn of(
        generation: &ReordererGeneration,
        revision: u64,
        rows: u64,
        rows_bytes: u64,
        order_bytes: u64,
        executor: &Executor,
    ) -> SnapshotResult<Self> {
        let encode = |section| ReordererSnapshotError::Encode { section };
        let mut routes = Vec::with_capacity(generation.routes.len());
        for route in &generation.routes {
            routes.push(CopiedRoute {
                relay: route.relay.clone(),
                rows: route.rows,
                flush_at: route.flush_at,
            });
        }
        let table = rkyv::to_bytes::<rkyv::rancor::Error>(&routes)
            .change_context(encode(ReordererSnapshotSection::Routes))?;
        let route_table_bytes: u64 = table.len().arch_into();
        if route_table_bytes > executor.limits().snapshot_section_bytes.as_u64() {
            return Err(ReordererSnapshotIssue::RouteTableLimit.report());
        }
        let header = CopyHeader {
            revision,
            branch: Some(CopiedBranchHeader {
                incarnation: generation.incarnation,
                next_arrival_sequence: generation.next_arrival_sequence,
                rows,
                route_table_bytes,
                rows_bytes,
                order_bytes,
            }),
        };
        let mut leading = header.framed(executor)?;
        leading.extend_from_slice(&table);
        let container_bytes = rows_bytes
            .checked_add(order_bytes)
            .ok_or_else(|| ReordererSnapshotIssue::Length.report())?;
        Ok(Self {
            leading,
            container_bytes,
        })
    }

    /// The frame, the header and the route table.
    pub(super) fn leading(&self) -> &[u8] {
        &self.leading
    }

    /// The bytes of the whole copy.
    pub(super) fn length(&self) -> SnapshotResult<u64> {
        let leading: u64 = self.leading.len().arch_into();
        leading
            .checked_add(self.container_bytes)
            .ok_or_else(|| ReordererSnapshotIssue::Length.report())
    }
}

impl CopyHeader {
    /// The copy's magic, the header's length and the header itself.
    fn framed(&self, executor: &Executor) -> SnapshotResult<Vec<u8>> {
        let encode = ReordererSnapshotError::Encode {
            section: ReordererSnapshotSection::Header,
        };
        let header = rkyv::to_bytes::<rkyv::rancor::Error>(self).change_context(encode)?;
        let header_bytes: u64 = header.len().arch_into();
        if header_bytes > executor.limits().snapshot_header_bytes.as_u64() {
            return Err(ReordererSnapshotIssue::HeaderLimit.report());
        }
        let length = u32::try_from(header.len()).change_context(encode)?;
        let capacity = REORDERER_SNAPSHOT_FRAME_BYTES
            .checked_add(header.len())
            .assured("a header within its bounded limit fits beside the frame");
        let mut framed = Vec::with_capacity(capacity);
        framed.extend_from_slice(&REORDERER_SNAPSHOT_MAGIC);
        framed.extend_from_slice(&length.to_le_bytes());
        framed.extend_from_slice(&header);
        Ok(framed)
    }
}

/// A copy whose frame and header were read, and whose sections span exactly its bytes.
#[derive(Debug)]
pub(super) struct CopyFrame {
    pub(super) revision: u64,
    pub(super) branch: Option<CopiedBranch>,
}

/// What the header says the branch held, and where the copy keeps it.
#[derive(Debug)]
pub(super) struct CopiedBranch {
    pub(super) incarnation: u64,
    pub(super) next_arrival_sequence: u64,
    pub(super) row_count: u64,
    route_table: Range<usize>,
    pub(super) rows: Range<usize>,
    pub(super) order: Range<usize>,
}

impl CopyFrame {
    /// Check the frame of `payload` and read its header, which the node's header limit bounds.
    ///
    /// Every length the header states is checked against the bytes that are there, so a truncated
    /// or overstated copy is refused before any of its sections is opened.
    pub(super) fn read(payload: &[u8], executor: &Executor) -> SnapshotResult<Self> {
        let frame = || ReordererSnapshotIssue::Frame.report();
        let Some((magic, framed)) = payload.split_first_chunk::<8>() else {
            return Err(frame());
        };
        if *magic != REORDERER_SNAPSHOT_MAGIC {
            return Err(frame());
        }
        let Some((length, _)) = framed.split_first_chunk::<4>() else {
            return Err(frame());
        };
        let header_bytes = u32::from_le_bytes(*length);
        if u64::from(header_bytes) > executor.limits().snapshot_header_bytes.as_u64() {
            return Err(ReordererSnapshotIssue::HeaderLimit.report());
        }
        let mut sections = SectionCursor {
            payload,
            position: REORDERER_SNAPSHOT_FRAME_BYTES,
        };
        let header = sections.take(u64::from(header_bytes))?;
        let header = decode_aligned_rkyv::<CopyHeader>(&payload[header]).change_context(
            ReordererSnapshotError::Decode {
                section: ReordererSnapshotSection::Header,
            },
        )?;
        let branch = match header.branch {
            None => None,
            Some(branch) => {
                if branch.route_table_bytes > executor.limits().snapshot_section_bytes.as_u64() {
                    return Err(ReordererSnapshotIssue::RouteTableLimit.report());
                }
                Some(CopiedBranch {
                    incarnation: branch.incarnation,
                    next_arrival_sequence: branch.next_arrival_sequence,
                    row_count: branch.rows,
                    route_table: sections.take(branch.route_table_bytes)?,
                    rows: sections.take(branch.rows_bytes)?,
                    order: sections.take(branch.order_bytes)?,
                })
            }
        };
        sections.finish()?;
        Ok(Self {
            revision: header.revision,
            branch,
        })
    }
}

impl CopiedBranch {
    /// The route table, whose routes hold no more rows than the branch, and together all of them.
    pub(super) fn routes(&self, payload: &[u8]) -> SnapshotResult<Vec<CopiedRoute>> {
        let table = payload
            .get(self.route_table.clone())
            .ok_or_else(|| ReordererSnapshotIssue::Length.report())?;
        let routes = decode_aligned_rkyv::<Vec<CopiedRoute>>(table).change_context(
            ReordererSnapshotError::Decode {
                section: ReordererSnapshotSection::Routes,
            },
        )?;
        let mut held_by_a_route = 0_u64;
        for route in &routes {
            held_by_a_route = held_by_a_route.max(route.rows);
        }
        if held_by_a_route != self.row_count {
            return Err(ReordererSnapshotIssue::RouteRows.report());
        }
        Ok(routes)
    }
}

/// Hands out the sections of a copy in the order they lie.
struct SectionCursor<'a> {
    payload: &'a [u8],
    position: usize,
}

impl SectionCursor<'_> {
    /// Where the next `bytes` bytes lie, all of them present.
    fn take(&mut self, bytes: u64) -> SnapshotResult<Range<usize>> {
        let length = || ReordererSnapshotIssue::Length.report();
        let bytes = usize::try_from(bytes).map_err(|_| length())?;
        let end = self.position.checked_add(bytes).ok_or_else(length)?;
        if end > self.payload.len() {
            return Err(length());
        }
        let section = self.position..end;
        self.position = end;
        Ok(section)
    }

    /// Nothing follows the last section.
    fn finish(self) -> SnapshotResult<()> {
        if self.position != self.payload.len() {
            return Err(ReordererSnapshotIssue::Length.report());
        }
        Ok(())
    }
}
