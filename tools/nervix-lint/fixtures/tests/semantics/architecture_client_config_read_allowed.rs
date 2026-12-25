//! Source-contract compiler fixture for declared client-setting reads in a connector implementation.

#![cfg_attr(nervix_lint, nervix::layer(engine, reason = "implements the connector engine"))]
#![cfg_attr(nervix_lint, nervix::input(plans, reason = "receives a validated plan from the host"))]
#![cfg_attr(
    nervix_lint,
    nervix::connector(implementation, reason = "owns the connector implementation")
)]

pub struct Other {
    pub key: String,
}

pub struct Wrapper<T> {
    pub key: T,
}

pub fn read_declared(entries: &[callee::Entry]) -> Option<&str> {
    let name = callee::Key::TIMEOUT.name;
    let _ = callee::Key::TIMEOUT.validate(name);
    callee::Reader::new(entries).optional(&callee::Key::TIMEOUT)
}

pub fn read_value_only(entry: &callee::Entry) -> (&str, &str) {
    let callee::Entry { value, .. } = entry;
    (entry.value.as_str(), value.as_str())
}

pub fn unrelated_key_fields<'a>(
    other: &'a Other,
    wrapper: &'a Wrapper<callee::Entry>,
) -> (&'a str, &'a str) {
    (other.key.as_str(), wrapper.key.value.as_str())
}

pub fn reviewed_single_exception(entry: &callee::Entry) -> &str {
    #[cfg_attr(
        nervix_lint,
        expect(
            nervix::undeclared_client_config_read,
            reason = "fixture checks one narrow reviewed exception"
        )
    )]
    let raw = entry.key.as_str();
    raw
}

#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "unit tests construct and inspect test entries")
)]
pub mod harness_tests {
    pub fn inspect(entry: &callee::Entry) -> (&str, callee::Key, callee::Key) {
        let callee::Entry { key, .. } = entry;
        let constructed = callee::Key { name: "test" };
        let built = callee::Key::optional("test").as_defaulted("1");
        (key.as_str(), constructed, built)
    }
}
