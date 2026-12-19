//! A declared type reads back as itself from the Arrow data type it is carried as.
//!
//! The valid domain is every type a schema field declares, a conversion converts to or a total
//! returns: each scalar, and lists and fixed-length arrays of declared types nested up to the
//! generator's depth, with every array length Plexus reads, up to `i32::MAX`, the longest
//! fixed-size list Arrow carries. The inverse refuses every Arrow type no declared type is carried
//! as, which the vocabulary's own unit tests name.

use nervix_arbitrary::{Arbitrary, Domain};
use nervix_models::ParseAsType;

#[test]
fn bolero_declared_types_read_back_from_their_arrow_data_type() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(64)
        .for_each(|bytes: &[u8]| {
            let mut arbitrary = Arbitrary::new(bytes, Domain::Plexus);
            let declared = arbitrary.declared_type();
            assert_eq!(
                ParseAsType::of_arrow_data_type(&declared.arrow_data_type()),
                Some(declared.clone()),
                "{declared}"
            );
        });
}
