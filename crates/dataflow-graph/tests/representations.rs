//! A described graph through the JSON form in which the console, the CLI and the API read it.
//!
//! Outside the layer order: a test harness.
//! - **Owns.** Bounded graphs of every role, edge kind and optional figure, and their round trip.
//! - **Depends on.** The public graph description and bounded test entropy.
//! - **Must not know.** How the registry builds a graph, or who measures its figures.

use nervix_arbitrary::{Arbitrary, Domain};
use nervix_dataflow_graph::{
    DataflowBranchStatistics, DataflowEdge, DataflowEdgeKind, DataflowGraph, DataflowInputSide,
    DataflowMetricRef, DataflowNode, DataflowNodeRole, DataflowNodeStatus, DataflowParametrization,
    DataflowProcessorKind, DataflowSchemaField, DataflowStatistics,
};

/// Builds graphs from the bytes the property receives.
struct Graphs<'bytes> {
    arbitrary: Arbitrary<'bytes>,
}

impl<'bytes> Graphs<'bytes> {
    fn new(bytes: &'bytes [u8]) -> Self {
        Self {
            arbitrary: Arbitrary::new(bytes, Domain::Vocabulary),
        }
    }

    fn graph(&mut self) -> DataflowGraph {
        DataflowGraph {
            domain: self.text(),
            statistics: self.statistics(),
            nodes: self.several(2, Self::node),
            edges: self.several(2, Self::edge),
        }
    }

    fn node(&mut self) -> DataflowNode {
        DataflowNode {
            id: self.text(),
            label: self.text(),
            role: self.role(),
            schema: self.optional(Self::text),
            schema_fields: self.several(2, Self::schema_field),
            status: self.arbitrary.entropy().pick([
                DataflowNodeStatus::Ok,
                DataflowNodeStatus::Waiting,
                DataflowNodeStatus::Error,
            ]),
            status_detail: self.optional(Self::text),
            reconnect_wait_millis: self.optional(Self::count),
            parametrization: self.optional(Self::parametrization),
            statistics: self.statistics(),
            branches: self.several(2, Self::branch),
        }
    }

    fn role(&mut self) -> DataflowNodeRole {
        match self.arbitrary.entropy().count(4) {
            0 => DataflowNodeRole::Relay,
            1 => DataflowNodeRole::Client {
                transport: self.text(),
            },
            2 => DataflowNodeRole::Ingestor {
                transport: self.text(),
            },
            3 => DataflowNodeRole::Emitter {
                transport: self.text(),
            },
            _ => DataflowNodeRole::Processor {
                processor: self.arbitrary.entropy().pick([
                    DataflowProcessorKind::Junction,
                    DataflowProcessorKind::Deduplicator,
                    DataflowProcessorKind::Correlator,
                    DataflowProcessorKind::Reorderer,
                    DataflowProcessorKind::WindowProcessor,
                    DataflowProcessorKind::WasmProcessor,
                    DataflowProcessorKind::Inferencer,
                    DataflowProcessorKind::Generator,
                    DataflowProcessorKind::Reingestor,
                ]),
            },
        }
    }

    fn schema_field(&mut self) -> DataflowSchemaField {
        DataflowSchemaField {
            name: self.text(),
            ty: self.text(),
            optional: self.arbitrary.entropy().flag(),
            sensitive: self.arbitrary.entropy().flag(),
        }
    }

    fn parametrization(&mut self) -> DataflowParametrization {
        DataflowParametrization {
            parametrizer: self.text(),
            key_schema: self.text(),
            key_fields: self.several(2, Self::text),
        }
    }

    fn edge(&mut self) -> DataflowEdge {
        DataflowEdge {
            source: self.text(),
            target: self.text(),
            kind: self.arbitrary.entropy().pick([
                DataflowEdgeKind::Data,
                DataflowEdgeKind::CorrelationTimeout,
                DataflowEdgeKind::MessageError,
                DataflowEdgeKind::StateLink,
            ]),
            input_side: self.optional(|graphs| {
                let sides = [DataflowInputSide::Left, DataflowInputSide::Right];
                graphs.arbitrary.entropy().pick(sides)
            }),
            routes: self.routes(),
            metric: self.optional(Self::metric),
            statistics: self.statistics(),
            branches: self.several(2, Self::branch),
        }
    }

    /// How many routes an edge stands for, which is never none.
    fn routes(&mut self) -> u32 {
        let routes = self
            .arbitrary
            .entropy()
            .boundary_biased(1..=u64::from(u32::MAX));
        u32::try_from(routes).expect("the range above ends at u32::MAX")
    }

    fn metric(&mut self) -> DataflowMetricRef {
        DataflowMetricRef {
            target_kind: self.text(),
            target: self.text(),
            direction: self.text(),
            relay: self.optional(Self::text),
        }
    }

    fn branch(&mut self) -> DataflowBranchStatistics {
        DataflowBranchStatistics {
            branch: self.text(),
            statistics: self.statistics(),
        }
    }

    fn statistics(&mut self) -> DataflowStatistics {
        DataflowStatistics {
            messages_per_second: self.figure(),
            bytes_per_second: self.figure(),
            batches_per_second: self.figure(),
            messages_total: self.count(),
            bytes_total: self.count(),
            batches_total: self.count(),
            relay_buffer_capacity: self.optional(Self::count),
            relay_buffer_len_p50: self.optional(Self::figure),
            relay_buffer_len_p90: self.optional(Self::figure),
            relay_buffer_len_p99: self.optional(Self::figure),
            relay_waiting_senders: self.optional(Self::count),
            relay_wait_seconds_p50: self.optional(Self::figure),
            relay_wait_seconds_p90: self.optional(Self::figure),
            relay_wait_seconds_p99: self.optional(Self::figure),
        }
    }

    /// A rate or a percentile. Each is finite and never negative, so equal ones have equal bits.
    fn figure(&mut self) -> f64 {
        let drawn = f64::from_bits(self.count()).abs();
        if drawn.is_finite() { drawn } else { 0.0 }
    }

    fn count(&mut self) -> u64 {
        self.arbitrary.entropy().any_u64()
    }

    fn text(&mut self) -> String {
        self.arbitrary.string()
    }

    fn optional<T>(&mut self, draw: impl FnOnce(&mut Self) -> T) -> Option<T> {
        if self.arbitrary.entropy().flag() {
            Some(draw(self))
        } else {
            None
        }
    }

    fn several<T>(&mut self, max: usize, draw: impl Fn(&mut Self) -> T) -> Vec<T> {
        let mut drawn = Vec::new();
        for _ in 0..self.arbitrary.entropy().count(max) {
            drawn.push(draw(self));
        }
        drawn
    }
}

#[test]
fn bolero_a_graph_keeps_everything_it_describes_through_json() {
    bolero::check!()
        .with_iterations(256)
        .with_max_len(1024)
        .for_each(|bytes: &[u8]| {
            let graph = Graphs::new(bytes).graph();

            let json = graph
                .serialize()
                .expect("a graph of finite figures has a JSON form");
            let read = DataflowGraph::deserialize(&json).expect("a graph's own JSON form reads");

            assert_eq!(read, graph);
        });
}
