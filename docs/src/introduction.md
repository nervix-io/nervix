# Introduction

*Plexus, the Nervix graph definition language.*

Nervix is experimental software in active development. It is intended for evaluation, local testing, and design exploration. It is not suitable for real production workloads.

Nervix is a realtime stream processing system with a robust declarative DSL for defining data-flow graphs.

Plexus declares the schemas, connections, runtime nodes, and external integrations that make up a Nervix graph:

- schemas
- wire schemas
- codecs
- parametrizers
- relays
- clients
- ingestors
- processors
- emitters
- vhosts
- endpoints

Plexus has reached alpha. Its period of rapid, broad experimentation is over, so large
backward-incompatible language changes are no longer expected. The language will continue to
evolve, however, and focused breaking changes may still occur. See
[Language Stability](./plexus-overview.md#language-stability) for the current compatibility policy.

The core runtime model is a graph of connected nodes:

- ingestors bring data into the system
- relays carry data between nodes, while processors, junctions, deduplicators, and reingestors
  transform it
- emitters push results out to external systems

Current built-in transport integrations include Kafka, Pulsar, HTTP, Prometheus,
RabbitMQ, Redis, MQTT, NATS, ZeroMQ, SQS, and WebSockets, with Sentry event-envelope emission over
HTTP.

The connections between nodes are expressed through `RELAY`s.

A single feed can mix orders for many customers. With
[parametrization](./parametrization.md), a route assigns each order a customer key and Nervix
processes it in that customer's branch of the graph. For example, a deduplicator in one branch
keeps its own order history. A customer's order cannot hide another customer's order with the
same number. [Parametrized Processing](./quickstart-parametrized-processing.md) builds this graph.

A [relay](./relay.md) moves records from producers to consumers. A parametrized relay has one
owner per partition. The owner holds the buffer and delivers batches for the keys in that
partition. An unparametrized relay has one owner and carries records without branch keys.

Nervix already runs clustered deployments, schedules graph nodes across multiple servers, executes codecs in the runtime, replicates selected runtime state, and supports multi-node failover scenarios. It is still evolving, but it is beyond a parser-only prototype.

This book is split into six sections:

- [Quickstart](./quickstart.md): running Nervix and building your first graphs step by step
- [Client Tools](./client-tools.md): the command line client and the browser console
- [Manual](./manual.md): how to use Nervix's public surface
- [Rust WASM Guest SDK](./wasm-guest-sdk.md): writing custom WASM processor guests in Rust
- [Architecture And Internals](./architecture-and-internals.md): control-plane, data-plane, and runtime implementation details
- [Developing Nervix](./developing-nervix.md): working on Nervix itself from a repository clone

Start with the quickstart if you are new to Nervix, and with the manual unless you are
specifically trying to understand internals. Agents can start with the portable
[Plexus Agent Skill](./plexus-agent-skill.md).

Nervix is licensed under the Fair Core License (FCL). See [License](./license.md).
