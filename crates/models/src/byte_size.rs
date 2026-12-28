//! A number of bytes, written the way Plexus writes a size.
//!
//! Layer: vocabulary.
//! - **Owns.** The one text of a byte count that Plexus reads back as the same count.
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

/// A number of bytes, shown with the largest binary unit that divides it exactly. The text is
/// lossless, so a size that is no multiple of a unit is shown in bytes.
#[derive(Debug, Clone, Copy, PartialEq, Eq, PartialOrd, Ord, Hash)]
pub struct ByteSize(pub u64);

impl fmt::Display for ByteSize {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        const UNITS: [(u64, &str); 4] = [
            (1 << 40, "TiB"),
            (1 << 30, "GiB"),
            (1 << 20, "MiB"),
            (1 << 10, "KiB"),
        ];
        let bytes = self.0;
        for (scale, unit) in UNITS {
            if bytes >= scale && bytes.is_multiple_of(scale) {
                return write!(formatter, "{}{unit}", bytes / scale);
            }
        }
        write!(formatter, "{bytes}B")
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
            });
    }
}
