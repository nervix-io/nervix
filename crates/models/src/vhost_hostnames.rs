//! The hostnames vhosts serve across domains, and a claim of one that another domain serves.
//!
//! Layer: vocabulary.
//!
//! - **Owns.** The form two vhost hostnames are compared in, the hostnames some domains serve with
//!   the vhost that serves each, and the first hostname a domain's new Models claim that one of
//!   those domains serves.
//! - **Depends on.** The vhost Model and the names of domains and vhosts.
//! - **Must not know.** Where the Models were read, or what refuses a claim.
//!
//! A hostname belongs to the one domain whose vhost serves it. The registry judges a change by
//! [`HostnameOwners::first_claim`] before planning it, and consensus judges the same change again
//! when it commits, so a claim that lost a race to another domain takes no effect.

#![cfg_attr(
    nervix_lint,
    nervix::layer(vocabulary, reason = "owns the vocabulary boundary declared above")
)]

use std::collections::{BTreeMap, BTreeSet};

use crate::{CreateVhost, DomainName, Model, VhostName};

/// The form two vhost hostnames are compared in: ASCII lowercase, as a request's `Host` is routed.
pub fn comparable_hostname(hostname: &str) -> String {
    hostname.to_ascii_lowercase()
}

/// The vhosts among `models`.
pub fn vhosts_among<'a>(
    models: impl IntoIterator<Item = &'a Model>,
) -> impl Iterator<Item = &'a CreateVhost> {
    models.into_iter().filter_map(|model| match model {
        Model::Vhost(vhost) => Some(vhost),
        _ => None,
    })
}

/// The vhost that serves a hostname, and the domain it belongs to.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostnameOwner {
    pub domain: DomainName,
    pub vhost: VhostName,
}

/// A hostname one domain's vhost claims while a vhost of another domain serves it.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct HostnameClaim {
    /// The vhost that claims the hostname.
    pub vhost: VhostName,
    /// The hostname as the claiming vhost writes it.
    pub hostname: String,
    /// The vhost that serves it.
    pub owner: HostnameOwner,
}

/// The owner of each hostname the vhosts of some domains serve: the vhost that serves it and
/// its domain.
///
/// State committed before a hostname belonged to one domain can let two domains serve it. The
/// first of them in name order answers for it, so every reader of the same domains finds the same
/// owner.
#[derive(Debug, Clone, Default, PartialEq, Eq)]
pub struct HostnameOwners {
    owners: BTreeMap<String, HostnameOwner>,
}

impl HostnameOwners {
    /// Records the hostnames `vhosts` of `domain` serve. A hostname already recorded keeps its
    /// owner, so domains recorded in name order leave each hostname with the first of them.
    pub fn record<'a>(
        &mut self,
        domain: &DomainName,
        vhosts: impl IntoIterator<Item = &'a CreateVhost>,
    ) {
        for vhost in vhosts {
            for hostname in &vhost.hostnames {
                self.owners
                    .entry(comparable_hostname(hostname))
                    .or_insert_with(|| HostnameOwner {
                        domain: domain.clone(),
                        vhost: vhost.name.clone(),
                    });
            }
        }
    }

    /// The vhost that serves `hostname`, in any letter case.
    pub fn owner_of(&self, hostname: &str) -> Option<&HostnameOwner> {
        self.owners.get(&comparable_hostname(hostname))
    }

    /// The first hostname that the vhosts `after` serve and the vhosts `before` did not, which one
    /// of these domains serves: the vhosts in name order, and each one's hostnames as it writes
    /// them. A hostname the domain served before is no claim, so a change that leaves a hostname
    /// where it was keeps it.
    pub fn first_claim<'a>(
        &self,
        before: impl IntoIterator<Item = &'a CreateVhost>,
        after: impl IntoIterator<Item = &'a CreateVhost>,
    ) -> Option<HostnameClaim> {
        if self.owners.is_empty() {
            return None;
        }
        let served_before = before
            .into_iter()
            .flat_map(|vhost| &vhost.hostnames)
            .map(|hostname| comparable_hostname(hostname))
            .collect::<BTreeSet<_>>();
        let mut after = after.into_iter().collect::<Vec<_>>();
        after.sort_unstable_by(|left, right| left.name.cmp(&right.name));
        after.into_iter().find_map(|vhost| {
            vhost.hostnames.iter().find_map(|hostname| {
                let comparable = comparable_hostname(hostname);
                if served_before.contains(&comparable) {
                    return None;
                }
                let owner = self.owners.get(&comparable)?;
                Some(HostnameClaim {
                    vhost: vhost.name.clone(),
                    hostname: hostname.clone(),
                    owner: owner.clone(),
                })
            })
        })
    }
}

#[cfg(test)]
#[path = "vhost_hostnames_tests.rs"]
mod tests;
