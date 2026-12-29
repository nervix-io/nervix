//! A number of bytes, written the way Plexus writes a size or rounded for a person to compare.
//!
//! Layer: vocabulary.
//! - **Owns.** The one text of a byte count that Plexus reads back as the same count, and the one a
//!   person reads where that text is too long.
//! - **Depends on.** Nothing.
//! - **Must not know.** Which clause or report shows the size, or what the bytes hold.
//!
//! A size a statement keeps as its author wrote it has no need of this text. A size kept as a count
//! does: `64MiB` would otherwise come back as `67108864B`.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::fmt;

use meticulous::OptionExt as _;

/// A number of bytes, shown with the largest binary unit that divides it exactly. The text is
/// lossless, so a size that is no multiple of a unit is shown in bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ByteSize(pub u64);

impl ByteSize {
    /// This size for a person who compares it with others, for a figure that counts what is needed.
    /// The exact text can run to twenty digits, as in `1073725976B`. This one is `1023.99MiB` then.
    pub fn rounded_up(self) -> impl fmt::Display {
        RoundedByteSize {
            size: self,
            rounding: Rounding::Up,
        }
    }

    /// This size as [`Self::rounded_up`] shows it, for a figure that counts what there is.
    pub fn rounded_down(self) -> impl fmt::Display {
        RoundedByteSize {
            size: self,
            rounding: Rounding::Down,
        }
    }

    /// The largest unit that divides this size exactly.
    fn exact_unit(self) -> SizeUnit {
        let mut exact = SizeUnit::BYTE;
        for unit in SizeUnit::LARGER {
            if self.0 >= unit.bytes && self.0.is_multiple_of(unit.bytes) {
                exact = unit;
            }
        }
        exact
    }
}

impl fmt::Display for ByteSize {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let unit = self.exact_unit();
        write!(formatter, "{}{}", self.0 / unit.bytes, unit.name)
    }
}

/// A binary unit a size is written in.
#[derive(Debug, Clone, Copy)]
struct SizeUnit {
    bytes: u64,
    name: &'static str,
}

impl SizeUnit {
    const BYTE: Self = Self {
        bytes: 1,
        name: "B",
    };
    /// The other units, from the smallest.
    const LARGER: [Self; 4] = [
        Self {
            bytes: 1 << 10,
            name: "KiB",
        },
        Self {
            bytes: 1 << 20,
            name: "MiB",
        },
        Self {
            bytes: 1 << 30,
            name: "GiB",
        },
        Self {
            bytes: 1 << 40,
            name: "TiB",
        },
    ];
}

/// Which way a size that is not shown exactly is rounded.
#[derive(Debug, Clone, Copy)]
enum Rounding {
    Up,
    Down,
}

/// A size that is exact while its number has at most six digits. Any other has two decimals, in the
/// smallest unit that leaves at most four digits before them.
struct RoundedByteSize {
    size: ByteSize,
    rounding: Rounding,
}

impl fmt::Display for RoundedByteSize {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        let Self { size, rounding } = self;
        let bytes = size.0;
        if bytes / size.exact_unit().bytes < 1_000_000 {
            return size.fmt(formatter);
        }
        let mut shown = SizeUnit::BYTE;
        for unit in SizeUnit::LARGER {
            if bytes / shown.bytes >= 10_000 {
                shown = unit;
            }
        }
        let hundredths = u128::from(bytes)
            .checked_mul(100)
            .assured("a 64-bit count times one hundred fits in 128 bits");
        let unit = u128::from(shown.bytes);
        let hundredths = match rounding {
            Rounding::Up => hundredths.div_ceil(unit),
            Rounding::Down => hundredths / unit,
        };
        write!(
            formatter,
            "{}.{:02}{}",
            hundredths / 100,
            hundredths % 100,
            shown.name
        )
    }
}

#[cfg(test)]
mod tests {
    use super::ByteSize;

    #[test]
    fn a_size_takes_the_largest_unit_that_divides_it() {
        assert_eq!(ByteSize(67_108_864).to_string(), "64MiB");
        assert_eq!(ByteSize(1_024).to_string(), "1KiB");
        assert_eq!(ByteSize(1_073_741_824).to_string(), "1GiB");
        assert_eq!(ByteSize(1_099_511_627_776).to_string(), "1TiB");
        assert_eq!(
            ByteSize(2_097_152_000).to_string(),
            "2000MiB",
            "two thousand mebibytes are no whole number of gibibytes"
        );
    }

    #[test]
    fn a_size_no_unit_divides_is_shown_in_bytes() {
        assert_eq!(ByteSize(0).to_string(), "0B");
        assert_eq!(ByteSize(1).to_string(), "1B");
        assert_eq!(ByteSize(100_000).to_string(), "100000B");
        assert_eq!(ByteSize(1_048_577).to_string(), "1048577B");
        assert_eq!(ByteSize(u64::MAX).to_string(), "18446744073709551615B");
    }

    #[test]
    fn a_size_a_person_can_read_at_once_is_not_rounded() {
        for (bytes, text) in [
            (0, "0B"),
            (999_999, "999999B"),
            (2_049_024, "2001KiB"),
            (2_097_152_000, "2000MiB"),
            (104_857_600_000, "100000MiB"),
            (1 << 40, "1TiB"),
        ] {
            assert_eq!(ByteSize(bytes).rounded_up().to_string(), text);
            assert_eq!(ByteSize(bytes).rounded_down().to_string(), text);
        }
    }

    #[test]
    fn a_longer_size_has_two_decimals_rounded_to_the_side_it_was_asked_for() {
        for (bytes, down, up) in [
            (1_000_000, "976.56KiB", "976.57KiB"),
            (1_048_577, "1024.00KiB", "1024.01KiB"),
            (1_073_725_976, "1023.98MiB", "1023.99MiB"),
            (1_073_741_825, "1024.00MiB", "1024.01MiB"),
            (6_714_163_200, "6403.12MiB", "6403.13MiB"),
            (33_285_990_000, "30.99GiB", "31.00GiB"),
            (u64::MAX, "16777215.99TiB", "16777216.00TiB"),
        ] {
            assert_eq!(ByteSize(bytes).rounded_down().to_string(), down);
            assert_eq!(ByteSize(bytes).rounded_up().to_string(), up);
        }
    }

    #[test]
    fn bolero_a_size_reads_back_as_the_count_it_shows() {
        bolero::check!()
            .with_iterations(4_096)
            .with_type::<u64>()
            .for_each(|bytes| {
                let text = ByteSize(*bytes).to_string();
                let read = text
                    .parse::<ubyte::ByteUnit>()
                    .expect("the text is a size the Plexus lexer reads");
                assert_eq!(read.as_u64(), *bytes, "{text}");

                let bytes = i128::from(*bytes);
                let down = ShownSize::read(&ByteSize(read.as_u64()).rounded_down().to_string());
                let missing = bytes * 100 - down.hundredths_of_a_byte();
                assert!(
                    (0..down.widest_error()).contains(&missing),
                    "{text}: {down:?}"
                );
                let up = ShownSize::read(&ByteSize(read.as_u64()).rounded_up().to_string());
                let added = up.hundredths_of_a_byte() - bytes * 100;
                assert!((0..up.widest_error()).contains(&added), "{text}: {up:?}");
            });
    }

    /// A size read back from the text a person sees.
    #[derive(Debug)]
    struct ShownSize {
        /// The number, in hundredths of its unit.
        hundredths: i128,
        unit_bytes: i128,
        exact: bool,
    }

    impl ShownSize {
        fn read(text: &str) -> Self {
            let unit = text
                .find(|character: char| character.is_ascii_alphabetic())
                .expect("a size names its unit");
            let (number, unit) = text.split_at(unit);
            let unit_bytes = match unit {
                "B" => 1,
                "KiB" => 1 << 10,
                "MiB" => 1 << 20,
                "GiB" => 1 << 30,
                "TiB" => 1 << 40,
                _ => panic!("{text} has no unit of a size"),
            };
            let (whole, decimals) = number.split_once('.').unwrap_or((number, "00"));
            assert_eq!(decimals.len(), 2, "{text}");
            let hundredths = format!("{whole}{decimals}")
                .parse()
                .expect("a size is a number with its unit");
            Self {
                hundredths,
                unit_bytes,
                exact: !number.contains('.'),
            }
        }

        fn hundredths_of_a_byte(&self) -> i128 {
            self.hundredths * self.unit_bytes
        }

        /// What the text can be off by: nothing when it is exact, and otherwise less than a
        /// hundredth of its unit.
        fn widest_error(&self) -> i128 {
            if self.exact { 1 } else { self.unit_bytes }
        }
    }
}
