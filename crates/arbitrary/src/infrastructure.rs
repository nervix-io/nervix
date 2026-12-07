//! The Models other entities stand on: relays, parametrizers, virtual hosts, endpoints, signaling
//! protocols, lookups and placements.

use std::num::{NonZeroU16, NonZeroUsize};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_models::{
    CreateEndpoint, CreateLookup, CreateParametrizer, CreatePlacement, CreateRelay,
    CreateSignalingProtocol, CreateVhost, EndpointKind, MaterializedRelayState, ModelName,
    NodeRuleScope, ParametrizerEviction, ParametrizerPartitions, PlacementPolicy,
    RelayParametrization, RequestedResourceVersion, SignalingProtobufConfig,
    SignalingProtocolOnConnect, SignalingStep, SignalingWaitStep, SignalingWireFormat,
    VhostTlsResource,
};

use crate::Arbitrary;

/// The most items a generated list of hostnames, members, steps or programs holds.
const ITEMS: usize = 3;

/// The keywords that begin an `ALTER` operation. Inside an `ALTER`, a comma before one of them
/// written bare begins the next operation.
const ALTER_OPERATION_WORDS: [&str; 6] = ["add", "drop", "alter", "set", "replace", "rename"];

impl Arbitrary<'_> {
    /// A relay of either parametrization, with its capacity and optional materialized state.
    pub fn create_relay(&mut self) -> CreateRelay {
        let name = self.name();
        let schema = self.name();
        let capacity = self.entropy.boundary_biased(1..=u64::MAX);
        let capacity = usize::try_from(capacity).assured("supported targets address 64 bits");
        let parametrization = if self.entropy.flag() {
            RelayParametrization::ParametrizedBy {
                parametrizer: self.name(),
            }
        } else {
            RelayParametrization::Unparametrized
        };
        let materialized_state = if self.entropy.flag() {
            Some(MaterializedRelayState::LastByTimestamp)
        } else {
            None
        };
        CreateRelay {
            labels: Default::default(),
            name,
            schema,
            buffer: NonZeroUsize::new(capacity).verified("the range above starts at one"),
            parametrization,
            materialized_state,
        }
    }

    /// A parametrizer declaration of any partition count, with or without an LRU bound on its live
    /// instances.
    pub fn create_parametrizer(&mut self) -> CreateParametrizer {
        let name = self.name();
        let schema = self.name();
        let ttl = self.duration();
        let partitions = self.parametrizer_partitions();
        let eviction = if self.entropy.flag() {
            Some(ParametrizerEviction::Lru {
                max_branches: self.positive_u64(),
            })
        } else {
            None
        };
        CreateParametrizer {
            labels: Default::default(),
            name,
            schema,
            ttl,
            partitions,
            eviction,
        }
    }

    /// A current parametrizer declaration, including discovered and grouped inheritance.
    pub fn parametrizer_partitions(&mut self) -> ParametrizerPartitions {
        match self.entropy.up_to(2) {
            0 => ParametrizerPartitions::Direct(self.parametrizer_partition_count()),
            1 => ParametrizerPartitions::Inherited,
            _ => ParametrizerPartitions::InheritedGrouped(self.parametrizer_partition_count()),
        }
    }

    /// A resolved layout across the complete 16-bit count range.
    pub fn resolved_parametrizer_partitions(
        &mut self,
    ) -> nervix_models::ResolvedParametrizerPartitions {
        let count = self.parametrizer_partition_count();
        if self.entropy.flag() {
            nervix_models::ResolvedParametrizerPartitions::Inherited(count)
        } else {
            nervix_models::ResolvedParametrizerPartitions::Direct(count)
        }
    }

    fn parametrizer_partition_count(&mut self) -> NonZeroU16 {
        let count = self.entropy.boundary_biased(1..=u64::from(u16::MAX));
        let count = u16::try_from(count).verified("the range above ends at u16::MAX");
        NonZeroU16::new(count).verified("the range above starts at one")
    }

    /// A virtual host answering one or more hostnames, optionally with a TLS resource.
    pub fn create_vhost(&mut self) -> CreateVhost<RequestedResourceVersion> {
        let name = self.name();
        let count = self.entropy.positive_count(
            NonZeroUsize::new(ITEMS).assured("a vhost answers at least one hostname"),
        );
        let mut hostnames = Vec::with_capacity(count);
        for _ in 0..count {
            hostnames.push(self.hostname());
        }
        let tls = if self.entropy.flag() {
            Some(VhostTlsResource {
                resource: self.name(),
                version: self.requested_version(),
            })
        } else {
            None
        };
        CreateVhost {
            labels: Default::default(),
            name,
            hostnames,
            tls,
        }
    }

    /// A hostname: dot-separated labels, each of identifiers and whole numbers joined by hyphens.
    pub fn hostname(&mut self) -> String {
        self.hostname_within(usize::MAX)
    }

    /// A hostname whose identifier parts are each at most `part_bytes` long.
    pub(crate) fn hostname_within(&mut self, part_bytes: usize) -> String {
        let labels = self.entropy.positive_count(
            NonZeroUsize::new(ITEMS).assured("a hostname holds at least one label"),
        );
        let mut hostname = String::new();
        for label in 0..labels {
            if label > 0 {
                hostname.push('.');
            }
            let parts = self
                .entropy
                .positive_count(NonZeroUsize::new(2).assured("a label holds at least one part"));
            for part in 0..parts {
                if part > 0 {
                    hostname.push('-');
                }
                if self.entropy.flag() {
                    let number = self.entropy.boundary_biased(1..=u64::from(u16::MAX));
                    hostname.push_str(&number.to_string());
                } else {
                    let text = self.name_text();
                    let end = text.len().min(part_bytes);
                    hostname.push_str(&text[..end]);
                }
            }
        }
        hostname
    }

    /// An endpoint kind with signaling data only on its WebSockets variant.
    pub fn create_endpoint(&mut self) -> CreateEndpoint {
        let name = self.name();
        let on_vhost = self.name();
        let path = format!("/{}", self.string());
        let kind = if self.entropy.flag() {
            EndpointKind::Http
        } else {
            let signaling_protocol = if self.entropy.flag() {
                Some(self.name())
            } else {
                None
            };
            EndpointKind::Websockets { signaling_protocol }
        };
        CreateEndpoint {
            labels: Default::default(),
            name,
            on_vhost,
            path,
            kind,
        }
    }

    /// A signaling protocol: its wire format and the handshake it runs when a connection opens.
    pub fn create_signaling_protocol(
        &mut self,
    ) -> CreateSignalingProtocol<RequestedResourceVersion> {
        let name = self.name();
        let format = match self.entropy.byte() % 7 {
            0 => SignalingWireFormat::Json,
            1 => SignalingWireFormat::Yaml,
            2 => SignalingWireFormat::Toml,
            3 => SignalingWireFormat::Xml,
            4 => SignalingWireFormat::Cbor,
            5 => SignalingWireFormat::Raw,
            _ => SignalingWireFormat::Protobuf(SignalingProtobufConfig {
                resource: self.name(),
                resource_version: self.requested_version(),
                config: self.config_entries(),
                send_message: self.string(),
                wait_message: self.string(),
            }),
        };
        let accept_data = self.entropy.flag();
        let count = self.entropy.positive_count(
            NonZeroUsize::new(ITEMS).assured("a handshake takes at least one step"),
        );
        let mut steps = Vec::with_capacity(count);
        for _ in 0..count {
            let step = if self.entropy.flag() {
                SignalingStep::Send(self.programs(1))
            } else {
                let matchers = self.programs(1);
                let capture = if matchers.len() == 1 && self.entropy.flag() {
                    Some(self.string())
                } else {
                    None
                };
                SignalingStep::Wait(SignalingWaitStep {
                    matchers,
                    capture,
                    fail_matchers: self.programs(0),
                    accept_data: self.entropy.flag(),
                })
            };
            steps.push(step);
        }
        let fail_matchers = self.programs(0);
        let timeout = self.duration();
        CreateSignalingProtocol {
            labels: Default::default(),
            name,
            format,
            on_connect: SignalingProtocolOnConnect {
                accept_data,
                steps,
                fail_matchers,
                timeout,
            },
        }
    }

    /// At least `minimum` JAQ programs, each any string.
    fn programs(&mut self, minimum: usize) -> Vec<String> {
        let extra = ITEMS
            .checked_sub(minimum)
            .assured("a program list's minimum is within its bound");
        let count = minimum
            .checked_add(self.entropy.count(extra))
            .verified("the extra count is at most the bound minus the minimum");
        let mut programs = Vec::with_capacity(count);
        for _ in 0..count {
            programs.push(self.string());
        }
        programs
    }

    /// A lookup keyed by one field of the records a resource version holds.
    pub fn create_lookup(&mut self) -> CreateLookup<RequestedResourceVersion> {
        CreateLookup {
            labels: Default::default(),
            name: self.name(),
            key_field: self.name(),
            resource: self.name(),
            resource_version: self.requested_version(),
            path: self.string(),
            decode_using_codec: self.name(),
        }
    }

    /// A colocation rule, domain-wide or over a corridor with non-empty, distinct endpoint lists,
    /// or a node rule, domain-wide or over non-empty, distinct members, with any of its policies.
    ///
    /// `ALTER PLACEMENT` sets the same groups, and reads a comma before a bare operation keyword as
    /// the next operation, so in the Plexus domain no member is named like one.
    pub fn create_placement(&mut self) -> CreatePlacement {
        let name = self.name();
        let rank = if self.entropy.flag() {
            Some(self.positive_u64())
        } else {
            None
        };
        match self.entropy.byte() % 4 {
            0 => CreatePlacement::domain_wide(name, self.colocation_policy(), rank),
            1 => {
                let from = self.placement_members();
                let to = self.placement_members();
                CreatePlacement::new(name, from, to, self.colocation_policy(), rank)
                    .verified("both member lists are non-empty and hold each member once")
            }
            2 => {
                let members = self.placement_members();
                let policy = self.node_policy();
                CreatePlacement::node_rule(name, NodeRuleScope::Members(members), policy, rank)
                    .verified("the member list is non-empty and holds each member once")
            }
            _ => {
                let policy = self.node_policy();
                CreatePlacement::node_rule(name, NodeRuleScope::DomainWide, policy, rank)
                    .assured("a domain-wide node rule names no member list to validate")
            }
        }
    }

    /// Distinct placement members, none named like an `ALTER` operation keyword.
    pub(crate) fn placement_members(&mut self) -> Vec<ModelName> {
        self.distinct_names_refusing::<ModelName>(1, ITEMS, &ALTER_OPERATION_WORDS)
    }

    fn colocation_policy(&mut self) -> PlacementPolicy {
        self.entropy.pick([
            PlacementPolicy::RequireColocation,
            PlacementPolicy::PreferColocation,
            PlacementPolicy::Neutral,
            PlacementPolicy::SuggestSeparation,
        ])
    }
}
