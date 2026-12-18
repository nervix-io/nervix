# Examples

Runnable end-to-end graphs live under `examples/`:

- `examples/iot/iot.plexus` implements MQTT smart-factory telemetry with branch-local quality gates,
  repartitioning, ordering, and alert emission.
- `examples/nats-factory-windows/nats_factory_windows.plexus` demonstrates NATS ingestion and
  route-local window aggregate construction.
- `examples/datalake/datalake.plexus` combines MQTT CBOR, NATS Protobuf, Kafka JSON, correlation,
  materialized lookup state, Rust WASM enrichment, Kafka/Redis output, and Iceberg tables.
- `examples/wasm-processors/wasm-dual.plexus` wires Rust and Go guests into set-only multi-route WASM
  processors.
- `examples/paced-simulation/paced_simulation.plexus` is the graph of two runnable applications, a
  Rust driver and a Python driver over the native Python package, that pace a sensor simulation by the
  domain clock through client ingestors and attached client emitters. [Paced Simulation
  Drivers](paced-simulation-drivers.md) describes the graph and how to run both programs.

The Docker Compose setup explicitly provisions the external bucket, catalog namespace, and tables
used by the datalake graph. Nervix never creates those external entities during node startup.

## Kafka ingestion with route-local parametrization

```plexus
CREATE SCHEMA user_id_branch (
  user_id U32
);

CREATE PARAMETRIZER by_user SCHEMA user_id_branch TTL 5m MAX BRANCHES 100 EVICT LRU;

CREATE SCHEMA notification (
  user_id U32,
  created_at DATETIME,
  payload STRING OPTIONAL
);

CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
  user_id integer,
  created_at string,
  payload string OPTIONAL
);

CREATE WIRE JSON CODEC notification_codec
  FROM WIRE SCHEMA notification_wire
  TO SCHEMA notification
  ENCODE created_at AS RFC3339;

CREATE RELAY notifications
  SCHEMA notification
  PARAMETRIZED BY by_user;

CREATE KAFKA CLIENT kafka_main
  CONFIG {
    'bootstrap.servers' = 'localhost:9092'
  };

CREATE KAFKA TOPIC INGESTOR kafka_notifications
  FROM kafka_main
  TOPIC 'notifications'
  OFFSET BY CONSUMER GROUP 'nervix_consumer' START AT LATEST
  MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
  ON QUIESCE SUSPEND DECODE USING notification_codec
  TO notifications
    INHERIT ALL
    PARAMETRIZED BY by_user SET user_id = message.user_id
    FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
```

The route output is explicitly inherited from the decoded input. The branch key is constructed only
after output finalization and route filtering.

## Transforming projection

```plexus
CREATE SCHEMA notification_key (tenant STRING, event_id STRING);

CREATE DEDUPLICATOR project_notifications
  FROM notifications WHERE input.active
  DEDUPLICATE ON SCHEMA notification_key INHERIT tenant, event_id
  MAX TIME 10m
  PARAMETRIZED BY by_tenant
  TO projected_notifications
    INHERIT ALL EXCEPT raw, active
    SET amount = amount + 1,
        normalized = lower(trim(input.raw))
    WHERE output.amount > 0
    FLUSH IMMEDIATE
    ON ANY ERROR SEND TO processing_errors
      SET error_reference = error.reference,
          error_class = error.class,
          source_id = input.event_id,
          attempted_amount = partial_output.amount;
```

`INHERIT` and `SET` belong to this route only. Assignments run left to right. `input.raw` is the
original record, while `output.amount` is the finalized route value.

## ONNX inference

Inferencers keep explicit tensor declarations and name the resource version they load. Their routes
are set-only and do not inherit the source row:

```plexus
CREATE INFERENCER score_message
  FROM input_features
  USING RESOURCE inference VERSION 1
  FILE 'score.onnx'
  WORKING MEMORY RELEASED
  INPUTS {
    "features" DENSE TENSOR<F32>[128] = input.features
  }
  OUTPUT SCHEMA {
    "scores" DENSE TENSOR<F32>[10]
  }
  PARAMETRIZED BY by_tenant
  TO scored_output
    SET tenant = branch.tenant,
        scores = scores
    FLUSH IMMEDIATE;
```

The `INPUTS` mapping may read the original row. Route construction sees immutable generated model
output, the branch, and declared materialized state, but not `input` or `message`.

For a model that carries state, name it with `STATE SCHEMA` and its `INITIALIZE` and `SAVE`
clauses between `INPUTS` and `OUTPUT SCHEMA`, and read each field into a model input with
`state.<field>`. [Carried state](processors.md#carried-state) contains a complete running-sum
declaration with independent state per branch, its initialization rules and its volatile lifetime.

## Window construction

```plexus
CREATE WINDOW PROCESSOR device_summary
  FROM device_measurements
  FILTER WHERE input.value >= 0.0
  WIDTH 5m DURATION
  STEP 1m DURATION
  PARAMETRIZED BY by_device
  TO device_windows
    SET device_id = branch.device_id,
        samples = COUNT(input.value),
        minimum = MIN(input.value),
        maximum = MAX(input.value),
        average = AVG(input.value)
    WHERE output.samples > 0;
```

Windows have no `AGGREGATE` or `FLUSH` clause. `input` is legal only inside aggregate arguments,
though aggregate calls may participate in larger scalar expressions.

## Generate from materialized state

```plexus
CREATE GENERATOR synth_notifications
  USING MATERIALIZED STATE notification_templates
  EACH 100ms
  PARAMETRIZED BY by_tenant
  TO generated_notifications
    SET tenant = branch.tenant,
        user_id = relay_state.notification_templates.user_id,
        amount = relay_state.notification_templates.amount
    FLUSH EACH 1s MAX BATCH SIZE 1MiB;
```

A generator declares exactly one materialized relay. Every materialized branch starts an
independent task, and every route sees the same immutable state snapshot for a tick.

## Codec emission with staged headers

```plexus
CREATE KAFKA TOPIC EMITTER kafka_notifications
  FROM notifications
  TO kafka_main TOPIC 'notifications_out'
    MODE ACK PARALLEL MAX 1000 ACK TIMEOUT 30s
      RETRY POLICY BACKOFF 250ms MAX 30s
    ENCODE USING notification_codec
  INHERIT ALL EXCEPT secret
  SET secret = leak_sensitive(input.secret)
  WHERE output.active
  INVOKE write_header('tenant', input.tenant),
         write_header('trace-id', input.trace_id)
  FLUSH EACH 100ms MAX BATCH SIZE 1MiB;
```

Header calls execute in order only after payload construction and filtering. Payload and header
publication are all-or-nothing for a route attempt.
