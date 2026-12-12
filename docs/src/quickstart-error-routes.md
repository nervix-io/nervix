# Error Routes

So far no route has handled its errors: a failing record is reported, and its source is told that it
failed. Nervix can instead capture a failing record as a structured error — with a stable reference,
class, message, and the partially constructed output — and send it to a dead-letter relay for
inspection or downstream handling. See [Message Errors](processors.md#message-errors).
The [Errors And Diagnostics](./errors-and-diagnostics.md) architecture chapter explains how a
runtime failure becomes this structured error and how sensitive data stays out of it.

To provoke real failures, this step computes a per-unit price: `amount / quantity` fails when a
record arrives with `quantity` of zero.

## The Dead-Letter Model

An error arm constructs an ordinary record on an ordinary relay. Fields taken from
`partial_output` must be `OPTIONAL` — the failed operation may not have produced them. The other
fields here are required, so the arm has to set each of them: Nervix refuses a statement whose arm
leaves a required field unset.

```plexus
BEGIN;

CREATE SCHEMA priced_order (
  order_id STRING,
  customer STRING,
  amount I64,
  quantity I64,
  unit_price I64
);

CREATE SCHEMA order_error (
  error_reference STRING,
  error_class STRING,
  error_message STRING,
  source_order STRING,
  attempted_price I64 OPTIONAL
);

CREATE RELAY priced_orders SCHEMA priced_order UNPARAMETRIZED;

CREATE RELAY order_errors SCHEMA order_error UNPARAMETRIZED;
```

## Send Failures To The Dead Letter

An error arm on the route handles its failed records: `ON ANY ERROR` handles every class of error,
and `SEND TO` stores a record of it in a relay. The arm can read the error (`error.*`), the original
input (`input.*`), and the partial output of the failed construction (`partial_output.*`):

```plexus
CREATE JUNCTION price_orders
  FROM orders
  UNPARAMETRIZED
  TO priced_orders
    INHERIT ALL EXCEPT status
    SET unit_price = input.amount / input.quantity
    FLUSH IMMEDIATE
    ON ANY ERROR SEND TO order_errors
      SET error_reference = error.reference,
          error_class = error.class,
          error_message = error.message,
          source_order = input.order_id,
          attempted_price = partial_output.unit_price;

COMMIT;
```

A record the arm stored counts as handled, so its source is told that it succeeded. Arms are tried
from top to bottom, so a route can treat one class of error differently from the next; see
[Message errors](processors.md#message-errors).

`INHERIT ALL EXCEPT status` inherits everything but the one field `priced_order` does not
declare. Error routes preserve the branch in which the failure executed — this junction is
unparametrized, so `order_errors` is unparametrized too. A failure before any route, such as one in
a junction's `FILTER WHERE`, goes to the arms the junction writes before its first `TO`
([Runtime Node Error Arms](plexus-overview.md#runtime-node-error-arms)).

## Trigger A Failure

Watch the dead-letter relay with a session subscription:

```bash
nervix-cli --domain quickstart subscribe errors order_errors
```

Produce one healthy record and one with `quantity` of zero:

```json
{"order_id":"o-3001","customer":"acme","status":"new","amount":900,"quantity":3}
{"order_id":"o-3002","customer":"acme","status":"new","amount":900,"quantity":0}
```

`o-3001` flows to `priced_orders` with `unit_price` of `300`. `o-3002` fails the division and
arrives on `order_errors` as a structured record: a stable `error_reference`, the machine-readable
`error_class` (`evaluation` for a failed expression), the human-readable `error_message`, and a null
`attempted_price` — the division never produced one. Hot-path errors never leak sensitive payload
values.

Next: add a second way into the graph in [HTTP Ingestion](./quickstart-http-ingestion.md).
