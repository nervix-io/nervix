//! The memory a sending node needs to follow the rows of a delivery.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** What the records of a number of rows take, and how many rows' records a room holds.
//! - **Depends on.** Byte sizes and row counts.
//! - **Must not know.** What a record says, where records are stored or what else a delivery holds.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the arithmetic of a delivery's records")
)]

use std::num::NonZeroU64;

/// What following the rows of one delivery takes. A node that sends rows to another node keeps a
/// record of each until that node has said what became of the row.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct RecordSizes {
    /// The record of one row.
    pub row: NonZeroU64,
    /// What the delivery keeps beside its records, however many rows it has.
    pub beside_rows: u64,
}

impl RecordSizes {
    /// What following `rows` rows takes, or `None` when that is more bytes than a `u64` counts.
    pub fn of_rows(self, rows: u64) -> Option<u64> {
        let records = self.row.get().checked_mul(rows)?;
        records.checked_add(self.beside_rows)
    }

    /// What following the same rows to two receivers at once takes: the sizes of both deliveries.
    /// `None` when one of them is more bytes than a `u64` counts.
    pub fn and(self, other: Self) -> Option<Self> {
        let row = self.row.checked_add(other.row.get())?;
        let beside_rows = self.beside_rows.checked_add(other.beside_rows)?;
        Some(Self { row, beside_rows })
    }

    /// The most rows a node can follow in `room` bytes. None when it has no room for one.
    pub fn rows_within(self, room: u64) -> u64 {
        match room.checked_sub(self.beside_rows) {
            Some(for_rows) => for_rows / self.row,
            None => 0,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    fn sizes(row: u64, beside_rows: u64) -> RecordSizes {
        RecordSizes {
            row: NonZeroU64::new(row).expect("the case names a record of some bytes"),
            beside_rows,
        }
    }

    /// The room for a number of rows holds exactly them. One byte less holds one row fewer, and one
    /// more row needs all of its record's bytes.
    #[test]
    fn a_room_holds_the_rows_it_has_every_byte_for() {
        let records = sizes(94, 88);
        for rows in [1, 2, 347, 1 << 24] {
            let room = records.of_rows(rows).expect("the case fits in u64");
            assert_eq!(records.rows_within(room), rows);
            assert_eq!(records.rows_within(room - 1), rows - 1);
            assert_eq!(records.rows_within(room + 93), rows);
            assert_eq!(records.rows_within(room + 94), rows + 1);
        }
    }

    /// Without room for what a delivery keeps beside its rows, or for the record of one, a node
    /// follows none.
    #[test]
    fn a_room_smaller_than_one_followed_row_holds_none() {
        let records = sizes(94, 88);
        for room in [0, 87, 88, 181] {
            assert_eq!(records.rows_within(room), 0, "{room} bytes");
        }
        assert_eq!(records.rows_within(182), 1);
    }

    /// Following rows to two receivers at once takes what following them to each takes.
    #[test]
    fn two_deliveries_of_the_same_rows_take_the_sizes_of_both() {
        let (one, other) = (sizes(94, 88), sizes(118, 88));
        let both = one.and(other).expect("the case fits in u64");
        assert_eq!(both, sizes(212, 176));
        let each = [one, other].map(|records| records.of_rows(50).expect("the case fits in u64"));
        assert_eq!(both.of_rows(50), Some(each[0] + each[1]));
    }

    /// Sizes past the end of `u64` have no count, instead of the small number they would wrap to.
    #[test]
    fn sizes_too_large_to_count_have_no_count() {
        let largest = sizes(u64::MAX, 0);
        assert_eq!(largest.of_rows(1), Some(u64::MAX));
        assert_eq!(largest.of_rows(2), None);
        assert_eq!(sizes(1, 1).of_rows(u64::MAX), None);
        assert_eq!(largest.and(sizes(94, 88)), None);
        assert_eq!(sizes(1, u64::MAX).and(sizes(1, 1)), None);
    }
}
