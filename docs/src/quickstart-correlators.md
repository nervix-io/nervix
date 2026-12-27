# Correlators

Orders arrive on one relay; payments arrive on another. A [correlator](processors.md#correlator)
joins two relay inputs by a key each side builds from its own records, holding unmatched records
until their partner arrives or a deadline passes. There is no ambiguous default input — a
correlator has explicit `LEFT` and `RIGHT` sides, and every expression reads through the `left.`
and `right.` scopes.

Parametrization is node-wide here too: the left relays, right relays, output relays, and timeout
targets must all share the correlator's exact parametrization. This one is fully unparametrized,
joining the Kafka-fed `orders` relay with a new payments feed.

## The Payments Feed

```plexus
BEGIN;

CREATE SCHEMA payment_record (
  order_id STRING,
  payment_id STRING,
  amount I64
);

CREATE WIRE JSON SCHEMA payment_wire MODE STRICT (
  order_id string,
  payment_id string,
  amount integer
);

CREATE WIRE JSON CODEC payment_codec
  FROM WIRE SCHEMA payment_wire
  TO SCHEMA payment_record;

CREATE RELAY payments SCHEMA payment_record UNPARAMETRIZED;

CREATE HTTP ENDPOINT payment_ingress ON edge PATH '/payments';

CREATE HTTP ENDPOINT INGESTOR payment_source
  FROM payment_ingress MODE NO ACK
  ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING payment_codec
  TO payments
    INHERIT ALL
    UNPARAMETRIZED
    FLUSH IMMEDIATE;
```

## The Correlator

An order and a payment pair when they name the same order. The `order_key` schema names what makes
them a pair, and each side fills it from its own record. Matched pairs become `paid_orders` records.
Orders that see no payment within `MAX TIME` are forwarded to `unpaid_orders` by the left side's
timeout action; unmatched payments are dropped by the right side's:

```plexus
CREATE SCHEMA order_key (order_id STRING);

CREATE SCHEMA paid_order (
  order_id STRING,
  customer STRING,
  amount I64,
  payment_id STRING
);

CREATE RELAY paid_orders SCHEMA paid_order UNPARAMETRIZED;

CREATE RELAY unpaid_orders SCHEMA order_record UNPARAMETRIZED;

CREATE CORRELATOR correlate_payments
  LEFT FROM orders
  RIGHT FROM payments
  CORRELATE BY SCHEMA order_key
    LEFT INHERIT order_id
    RIGHT INHERIT order_id
  MATCH EARLIEST
  MAX TIME 30s
  ON CORRELATION TIMEOUT SEND TO unpaid_orders, DROP
  UNPARAMETRIZED
  TO paid_orders
    SET order_id = left.order_id,
        customer = left.customer,
        amount = left.amount,
        payment_id = right.payment_id
    FLUSH IMMEDIATE;

COMMIT;
```

Reading the clauses:

- `CORRELATE BY SCHEMA order_key` names the key. `LEFT` and `RIGHT` each build it from their own
  record with `INHERIT`, `SET` or both, so the sides may read differently named fields or normalize
  them (`RIGHT INHERIT tenant SET order_id = lower(right.order_ref)`). Two records pair when every
  key field is equal; to also require an equal amount, add `amount` to the key on both sides.
- A record's key is computed once, as it arrives, and it looks only at the records waiting on the
  other side under an equal key.
- `MATCH EARLIEST` pairs an arriving record with the **oldest** pending candidate of its key on the
  other side (`LATEST` takes the newest). Matching is one-to-one and consuming: the chosen pair
  leaves the buffers, the other candidates of that key are acknowledged without a pair, and each
  record correlates at most once.
- `MAX TIME` bounds how long an unmatched record waits — and therefore the correlator's memory
  ([Capacity Planning For Parametrized Graphs](capacity-planning.md)).
- `ON CORRELATION TIMEOUT <left-action>, <right-action>` takes exactly two actions — `DROP` or
  `SEND TO <relay>`. A timeout forwards the **original record unchanged**, so the target relay's
  schema must be compatible with that side's schema — `unpaid_orders` reuses `order_record`.
- Routes are set-only: `INHERIT` is rejected, and every required field of `paid_order` must be
  assigned from `left.`, `right.`, or `output.` values
  ([Filters And Construction](processors.md#filters-and-construction)). In its error arms, a
  correlator exposes `left` and `right` instead of `input` ([Message
  Errors](processors.md#message-errors)).

## Pay An Order

Watch both outcomes:

```bash
nervix-cli --domain quickstart subscribe paid_watch paid_orders
nervix-cli --domain quickstart subscribe unpaid_watch unpaid_orders
```

Produce an order on the Kafka topic, then pay it over HTTP:

```json
{"order_id":"o-7001","customer":"acme","status":"new","amount":3000,"quantity":1}
```

```bash
curl -i -X POST http://127.0.0.1:8080/payments \
  -H 'Host: orders.example.com' \
  -H 'Content-Type: application/json' \
  -d '{"order_id":"o-7001","payment_id":"p-1","amount":3000}'
```

The joined record appears on `paid_orders`. Now produce order `o-7002` and pay nothing: thirty
seconds later the original order surfaces on `unpaid_orders` — the timeout path in action.

Next: change the running graph without tearing it down in
[Altering A Running Graph](./quickstart-altering.md).
