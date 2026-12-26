# Parametrized Processing

The orders feed contains records for many customers. This graph uses the customer ID as the key
and deduplicates orders within each customer's branch. Two customers can use the same order
number and both orders can pass. See [Parametrization](parametrization.md) for the model.

## Declare The Parametrizer

`by_customer` uses the `customer` field as the key. The example keeps room for 100 live branches
in its single partition and sets a five-minute idle lifetime. The relay and processor use that
lifetime for their parts of each branch. See [Relay TTL](relay.md#ttl).

```plexus
BEGIN;

CREATE SCHEMA customer_branch (
  customer STRING
);

CREATE PARAMETRIZER by_customer SCHEMA customer_branch TTL 5m MAX BRANCHES 100 EVICT LRU;

CREATE RELAY orders_by_customer SCHEMA order_record PARAMETRIZED BY by_customer;

CREATE RELAY orders_deduped SCHEMA order_record PARAMETRIZED BY by_customer;
```

## Construct The Branch Key

Only ingestors and reingestors construct branch keys. Since `orders` is already flowing, a
[reingestor](processors.md#reingestor) adds a customer key as it sends orders to a new relay.

```plexus
CREATE REINGESTOR partition_orders
  FROM orders
  TO orders_by_customer
    INHERIT ALL
    PARAMETRIZED BY by_customer SET customer = message.customer
    FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
```

`PARAMETRIZED BY by_customer SET customer = message.customer` builds the key from each order.
The first order for a customer starts that customer's path through the downstream nodes that use
`by_customer`. Later orders for the same customer carry the same key.

## Deduplicate Per Branch

A [deduplicator](processors.md#deduplicator) drops records whose key it has already seen within a
time window. Declared `PARAMETRIZED BY by_customer`, its history is branch-local:

```plexus
CREATE SCHEMA order_key (order_id STRING);

CREATE DEDUPLICATOR dedupe_orders
  FROM orders_by_customer
  DEDUPLICATE ON SCHEMA order_key INHERIT order_id
  MAX TIME 5m
  PARAMETRIZED BY by_customer
  TO orders_deduped
    INHERIT ALL
    FLUSH EACH 250ms MAX BATCH SIZE 1MiB;
```

## Emit The Deduplicated Stream

The emitter reads every branch of `orders_deduped` and sends the results to one Redis channel.
The branch key stays with each record until successful publication. See
[Emitter branch semantics](emitters.md#branch-semantics).

```plexus
CREATE REDIS PUBSUB EMITTER redis_deduped
  FROM orders_deduped
  TO redis_local CHANNEL 'orders_deduped_out'
    MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s
    ENCODE USING order_codec
  INHERIT ALL
  FLUSH EACH 100ms MAX BATCH SIZE 1MiB;

COMMIT;
```

## Prove The Isolation

Subscribe to `orders_deduped_out`, then produce the **same** `order_id` interleaved across two
customers:

```bash
docker exec redis redis-cli SUBSCRIBE orders_deduped_out
```

```json
{"order_id":"o-2001","customer":"acme","status":"new","amount":900,"quantity":1}
{"order_id":"o-2001","customer":"globex","status":"new","amount":900,"quantity":1}
{"order_id":"o-2001","customer":"acme","status":"new","amount":900,"quantity":1}
```

The first two records pass — `acme` and `globex` each have their own deduplication history. The
third is dropped as a duplicate inside the `acme` branch only. That is branch isolation: state,
batching, and routing for one group never interfere with another. For sizing parametrized graphs,
see [Capacity Planning For Parametrized Graphs](capacity-planning.md).

Next: [Error Routes](./quickstart-error-routes.md) handles records that fail instead of dropping
them.
