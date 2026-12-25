//! Source-contract compiler fixture refusing undeclared client-setting reads in a connector implementation.

#![cfg_attr(nervix_lint, nervix::layer(engine, reason = "implements the connector engine"))]
#![cfg_attr(nervix_lint, nervix::input(plans, reason = "receives a validated plan from the host"))]
#![cfg_attr(
    nervix_lint,
    nervix::connector(implementation, reason = "owns the connector implementation")
)]

type AliasKey = callee::Key;

macro_rules! raw_key {
    ($entry:expr) => {
        $entry.key.as_str()
    };
}

pub fn direct_field(entry: &callee::Entry) -> &str {
    entry.key.as_str()
}

pub fn deref_field(entry: Box<callee::Entry>) -> usize {
    entry.key.len()
}

pub fn destructured_field(entry: &callee::Entry) -> &str {
    let callee::Entry { key, .. } = entry;
    key.as_str()
}

pub fn struct_literal_key() -> callee::Key {
    callee::Key { name: "ad_hoc" }
}

pub fn builder_call_key() -> callee::Key {
    callee::Key::optional("ad_hoc")
}

pub fn aliased_fn_ref() -> fn(&'static str) -> callee::Key {
    AliasKey::optional
}

pub fn mutator_method_key() -> callee::Key {
    callee::Key::TIMEOUT.as_defaulted("5")
}

pub fn macro_raw_key(entry: &callee::Entry) -> &str {
    raw_key!(entry)
}

pub fn unfulfilled_expectation(entries: &[callee::Entry]) -> Option<&str> {
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::undeclared_client_config_read,
            reason = "fixture checks an unfulfilled expectation"
        )
    )]
    let value = callee::Reader::new(entries).optional(&callee::Key::TIMEOUT);
    value
}

pub fn widened_expectation(left: &callee::Entry, right: &callee::Entry) -> (usize, usize) {
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::undeclared_client_config_read,
            reason = "fixture checks a widened expectation over two reads"
        )
    )]
    let pair = (left.key.len(), right.key.len());
    pair
}
