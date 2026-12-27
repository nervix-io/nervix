//! Source-contract compiler fixture for a driver-free connector declaration crate.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        connector_declarations,
        reason = "owns the driver-free connector declarations"
    )
)]
#![cfg_attr(
    nervix_lint,
    nervix::connector(
        declaration,
        reason = "declares the connector's names without its driver"
    )
)]

#[cfg_attr(
    nervix_lint,
    nervix::value(
        client_config_entry,
        reason = "connector implementations read client settings through Reader and declared keys"
    )
)]
pub struct Entry {
    pub key: String,
    pub value: String,
}

#[cfg_attr(
    nervix_lint,
    nervix::value(
        client_config_key,
        reason = "connector implementations use declared key constants rather than minting new ones"
    )
)]
#[derive(Clone, Copy)]
pub struct Key {
    pub name: &'static str,
}

impl Key {
    pub const TIMEOUT: Self = Self::optional("timeout_ms");

    pub const fn optional(name: &'static str) -> Self {
        Self { name }
    }

    pub const fn as_defaulted(self, _default: &'static str) -> Self {
        self
    }

    pub fn validate(self, _value: &str) -> bool {
        true
    }
}

pub struct Reader<'a>(&'a [Entry]);

impl<'a> Reader<'a> {
    pub fn new(entries: &'a [Entry]) -> Self {
        Self(entries)
    }

    pub fn optional(&self, key: &Key) -> Option<&'a str> {
        self.0
            .iter()
            .find(|entry| entry.key == key.name)
            .map(|entry| entry.value.as_str())
    }
}
