# Connector Capabilities

This reference is generated from the current declarations in Plexus, the Nervix graph definition language. Regenerate it with `just connector-matrix`; `just validate-connector-matrix` rejects drift in this chapter and the generated manual regions.

The tables describe the implemented surface. A connector Epic can extend a declaration and regenerate these tables in the same change. Modes below are complete bodies after `MODE`; options retain their declared order, exact value types, presence and defaults. Locator rule names identify the vocabulary's validator; see [External Names](ingestors.md#external-names).

[Verification of provisioned entities](connector-contract.md#verification-of-provisioned-entities) lists which resource each connector checks and the permission its lookup requires.

Ingest and emit are separate contracts: consuming a broker position and publishing a record need different acknowledgements. Each mirror column compares every declared entity of the same connector on the other side and explains transport differences. An absent capability requires reviewed explanatory prose; stale or missing explanations fail validation.

Client CONFIG keys below come from the same declaration used by validation, completion and public inspection. Nervix-owned keys whose names are Plexus words are written without quotes in exact lower case; driver-owned keys, delegated property namespaces, operator-named HTTP `secret.<name>` keys, and non-word keys (such as `oauth2-server-uri`) stay quoted. Every key occurs at most once; unknown, wrong-case, misplaced-block, repeated, and disallowed quoted keys are syntax errors at the key. Required keys, Nervix-owned value types and TLS identity pairs validate before storage. Driver property namespaces and address query options remain intentional pass-through; undeclared driver properties are confidential in public inspection. Kafka properties and Postgres, MySQL, Redis, RabbitMQ and NATS addresses also pass network-free driver checks before commit. Authentication, connectivity and checks requiring a remote service wait for initialization. Nervix-owned file values accept resource mount templates and must resolve to readable files; driver-owned file properties retain their native interpretation. HTTPS retains the driver's built-in trust roots; MQTT requires tls_ca_file exactly for mqtts and refuses its TLS files with a plaintext address, as its keys' conditional presence declares. tls_ca_file follows the connector's documented augmentation or replacement policy, and a client certificate requires its private key.

## Ingest

### CLIENT PRODUCER ingest

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | CLIENT PRODUCER | Compare `CLIENT CONSUMER`: modes, ingest metadata, ingest payload facts. Native Arrow batches cross an application session; producers submit batches and consumers explicitly acknowledge delivery attempts, with no broker envelope. |
| Reference | SCHEMA &lt;schema&gt; |  |
| Locator and validation rule | Not offered: The body references the native schema; there is no external topic, queue or table to locate. |  |
| Modes (complete bodies after MODE) | ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s<br>ACK PARALLEL MAX 8 ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s |  |
| Options in statement order | No entity-specific options. |  |
| Headers | Not offered: Native Arrow batches cross an application session; producers submit batches and consumers explicitly acknowledge delivery attempts, with no broker envelope. |  |
| Connector events | None declared. |  |
| Instancing | single |  |
| External partitions | No enumerable external partition set. |  |
| Quiesce (complete bodies after ON QUIESCE) | SUSPEND |  |
| RATE LIMIT | Accepts `PAUSE` in `ACK SEQUENTIAL`, `ACK PARALLEL`; accepts `SKIP` in `ACK SEQUENTIAL`, `ACK PARALLEL`. Returns read messages on `PAUSE`: the server answers every unaccepted row as not taken and releases its credit immediately, leaving those rows with the client library to resend once admission opens. |  |
| Metadata | metadata.user: STRING OPTIONAL |  |
| Payload facts | payload.bytes: U64<br>payload.rows: U64 |  |
| Every live node | no; scheduled owner |  |
| How the host runs it | application sessions submit batches to the node's client endpoint<br>input taken in while paused passes through the ingestor's quiesce control |  |
| Node resolver | not used |  |
| Position class | none |  |
| Acknowledgement confirmation | none |  |
| Buffers | `submitted_batches` (counted with the rest its ingestor or emitter holds, owned by client session): batches one producer submits ahead of their outcomes: at most 1024 batches per producer grant, within the limit set by cluster parameter `CLIENT_PRODUCER_SESSION_BYTES`; when full, holds back what fills it |  |
| Network waits | the acknowledgement of an admitted batch: `ACK TIMEOUT` |  |
| Driver limits | None declared. |  |
| Stalled-peer checks | None: no client deadline key bounds a wait. |  |

### HTTP REQUEST ingest

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | HTTP REQUEST | Compare `HTTP REQUEST`: options, modes, headers, ingest metadata, ingest payload facts. Both directions write their whole request head in the statement: a literal METHOD and HEADERS of literals or client secrets. Polling sends it to the client's endpoint URL as written. Emitting adds a literal PATH beneath an origin endpoint, which is emit-only, and sends each record's body with that one head. Polling reads the response's headers, status and due instant, while an emitter reads only whether its final response headers deliver, retry or reject the record. Both directions share one HTTP CLIENT transport: timeout_ms and the follow_redirects and proxy opt-ins. |
| Reference | HTTP client |  |
| Locator and validation rule | Not offered: The client's endpoint URL names the polled resource, its path and query included, so this body has no separate external-name locator. |  |
| Modes (complete bodies after MODE) | NO ACK |  |
| Options in statement order | `METHOD 'GET'` (string literal); required<br>`HEADERS { 'accept' = 'application/json' }` (named string literals or client secrets); optional; omitted when unset<br>`MAX BODY SIZE 1MiB` (byte size); optional; default 16MiB<br>`ON RESPONSE 2xx OK ON RESPONSE ANY RETRY` (ordered status arms ending with ANY); `RESPONSE FORMAT JSON ON RESPONSE 200 WHERE JAQ '.ok == false' REFUSED CODE JAQ '.error' ON RESPONSE 2xx OK ON RESPONSE ANY RETRY` (how a body is read, then ordered arms ending with ANY, some testing the body); required<br>`EVERY 1s` (duration); required |  |
| Headers | `read_header`, `read_headers`; `repeats_by_name`, lowercase names: every value of a name, together and in the order written; the order of different names is not declared; a name is recorded in ASCII lowercase, so names that differ only in letter case are one name |  |
| Connector events | None declared. |  |
| Instancing | single |  |
| External partitions | No enumerable external partition set. |  |
| Quiesce (complete bodies after ON QUIESCE) | SUSPEND<br>BUFFER MAX SIZE 64MiB ON OVERFLOW DROP OLDEST |  |
| RATE LIMIT | Refused: the entity reads on its `EVERY` cadence. |  |
| Metadata | metadata.status: U16 OPTIONAL<br>metadata.polled_at: DATETIME OPTIONAL |  |
| Payload facts | payload.bytes: U64; refused with a codec that reads the payload value by value |  |
| Every live node | no; scheduled owner |  |
| How the host runs it | the host polls once for each occurrence of the domain cadence `EVERY` names<br>the first poll is due as soon as the cadence binds<br>a poll answers at most one message<br>input taken in while paused passes through the ingestor's quiesce control |  |
| Node resolver | required; the connector resolves every host it dials through it |  |
| Position class | none |  |
| Acknowledgement confirmation | none |  |
| External outcomes | statement: the statement's arms name the outcome of every answer, in written order, the last arm every answer the others do not name; the entity declares no outcome of its own |  |
| Buffers | `response_window` (not measured, owned by operation): response data HTTP/2 flow control admits before the client reads it: http2_stream_window_bytes of each response, within http2_connection_window_bytes of its connection: set by http2_stream_window_bytes, 2097152 bytes when omitted, within the limit set by http2_connection_window_bytes, 5242880 bytes when omitted; when full, holds back what fills it<br>`response_body` (measured by itself, owned by operation): the response body, with a codec that reads it whole: set by MAX BODY SIZE; when exceeded, fails the poll; the next poll reads again<br>`response_body` (measured by itself, owned by operation): the response body, read whole for either codec where the ON RESPONSE arms test it with WHERE JAQ: set by MAX BODY SIZE; when exceeded, refuses the record or the poll it answers with a limit error<br>`response_body` (measured by itself, owned by operation): one value of the response body and the bytes the transport delivered after it, with a codec that reads it value by value: set by MAX BODY SIZE; when exceeded, ends the payload at that value as a decode rejection; the values before it stay sent and nothing after it is read<br>`response_body` (measured by itself, owned by operation): the body of an answer the ON RESPONSE arms refuse, read whole for its error's payload, with either codec: set by MAX BODY SIZE; when exceeded, the error reaches its arms without a payload<br>`pause_buffer` (counted with the rest its ingestor or emitter holds, owned by connector instance): response bodies retained during a BUFFER pause, per node and ingestor, a body read value by value read whole while it fits: set by ON QUIESCE BUFFER MAX SIZE; when full, drops and counts what does not fit |  |
| Network waits | a request and the redirects it follows: name resolution, connection, TLS and each response, up to the final response's head with a codec that reads the body value by value, and the whole body with one that reads it whole: `timeout_ms`; required<br>each next bytes of a body read value by value, not counting time Nervix is not reading: `idle_timeout_ms`; required<br>each next bytes of a body read whole: `idle_timeout_ms`; when omitted, what is left of timeout_ms bounds it |  |
| Driver limits | HTTP/1.1 response heads above 100 fields or 417,792 bytes, and HTTP/2 header lists of 16,384 bytes or more as HTTP/2 counts them, are refused.<br>Redirects and proxies require the client's explicit opt-in. |  |
| Stalled-peer checks | `STALLED PEER timeout_ms`<br>`STALLED PEER idle_timeout_ms` |  |

### HTTP ENDPOINT ingest

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | HTTP ENDPOINT | Compare `HTTP REQUEST`: options, modes, headers, reference, ingest metadata, ingest payload facts. An endpoint is the server side: every live node serves it, its requests carry no remote transport position, and their headers and method, path, query, peer socket address, IP without its port and host metadata describe what a client sent. The HTTP REQUEST emitter instead sends requests to an external endpoint through an HTTP CLIENT. See [Listener Bounds](node-settings.md#listener-bounds) for the shared HTTP transport and admission limits. |
| Reference | Http endpoint |  |
| Locator and validation rule | Not offered: The endpoint declaration owns the host and path this cluster serves; this body has no separate external-name locator. |  |
| Modes (complete bodies after MODE) | NO ACK<br>ACK MAX 8 ACK TIMEOUT 5s |  |
| Options in statement order | No entity-specific options. |  |
| Headers | `read_header`, `read_headers`; `repeats_by_name`, lowercase names: every value of a name, together and in the order written; the order of different names is not declared; a name is recorded in ASCII lowercase, so names that differ only in letter case are one name |  |
| Connector events | None declared. |  |
| Instancing | single |  |
| External partitions | No enumerable external partition set. |  |
| Quiesce (complete bodies after ON QUIESCE) | REJECT RETRY AFTER 5s<br>BUFFER MAX SIZE 64MiB RESPOND IMMEDIATE<br>BUFFER MAX SIZE 64MiB RESPOND AFTER RESUME |  |
| RATE LIMIT | Refuses `RATE LIMIT` in `NO ACK`, `ACK`. |  |
| Metadata | metadata.method: STRING OPTIONAL<br>metadata.path: STRING OPTIONAL<br>metadata.query: STRING OPTIONAL<br>metadata.remote_addr: STRING OPTIONAL<br>metadata.host: STRING OPTIONAL<br>metadata.remote_ip: STRING OPTIONAL |  |
| Payload facts | payload.bytes: U64 |  |
| Every live node | yes |  |
| How the host runs it | this node's listeners hand the host each request as it arrives<br>input taken in while paused passes through the ingestor's quiesce control |  |
| Node resolver | not used |  |
| Position class | none |  |
| Acknowledgement confirmation | none |  |
| Buffers | `request_head` (the node's shared listener, counted for no domain, owned by listener): a request head: set by node setting `--public-listener-http1-max-header-bytes`; when exceeded, refuses the request as too large; the same request sent again is refused again<br>`header_lines` (the node's shared listener, counted for no domain, owned by listener): the header lines of a request head: set by node setting `--public-listener-http1-max-headers`; when exceeded, refuses the request as too large; the same request sent again is refused again<br>`request_body` (counted with the rest its ingestor or emitter holds, owned by operation): a request body: set by node setting `--endpoint-http-max-request-body-bytes`; when exceeded, refuses the request as too large; the same request sent again is refused again<br>`connection_input` (the node's shared listener, counted for no domain, owned by listener): the request input of every HTTP endpoint connection on the node together, read buffers included: set by node setting `--execution-data-memory-bytes`; when full, holds back what fills it<br>`unresolved_requests` (holds no data in memory, owned by connector instance): unresolved requests under MODE ACK, per node and ingestor: set by MODE ACK MAX; when full, immediately refuses the request for its sender to retry<br>`pause_buffer` (counted with the rest its ingestor or emitter holds, owned by connector instance): request bodies and their metadata retained during a pause, per node and ingestor: set by ON QUIESCE BUFFER MAX SIZE; when full, immediately refuses the request for its sender to retry |  |
| Network waits | a client's request head: node setting `--public-listener-http1-request-head-timeout`; at the bound, closes the connection without an answer<br>a client's request body: node setting `--endpoint-http-request-body-timeout`; at the bound, refuses the request as timed out<br>graph acknowledgement under MODE ACK: `ACK TIMEOUT from complete body arrival, client disconnect, or intake ending`<br>HTTP MODE NO ACK response under RESPOND AFTER RESUME, or for a restarting ingestor: `resume, the ingestor's next run, client disconnect, or intake ending` |  |
| Driver limits | None declared. |  |
| Stalled-peer checks | None: no client deadline key bounds a wait. |  |

### KAFKA TOPIC ingest

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | KAFKA TOPIC | Compare `KAFKA TOPIC`: options, modes, headers, ingest metadata, ingest payload facts. Consumption tracks replayable log offsets and consumer groups, and ACK consumption waits for commit confirmation. Publication uses a producer queue or delivery report. Both directions use quoted, case-preserving topic names and keep header names, order and repeats. Nervix requires bootstrap.servers, reserves the client keys it manages and checks other driver properties offline under one accepted name each. Nervix disables topic auto-creation in both directions. The emitter checks its topic before sending and reports a confirmed missing topic by name as misconfigured. Provision input and output topics with the partitions and settings the graph needs. See the [Kafka ingestor manual](ingestors.md#kafka) and [Kafka publish outcomes](emitters.md#kafka-publish-outcomes). |
| Reference | KAFKA client |  |
| Locator and validation rule | TOPIC 'orders' (kafka_topic) |  |
| Modes (complete bodies after MODE) | NO ACK<br>ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s<br>ACK PARALLEL MAX 8 BATCH TIMEOUT 100ms ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s |  |
| Options in statement order | `OFFSET BY DOMAIN` (keyword choice); `OFFSET BY CONSUMER GROUP 'readers' START AT EARLIEST` (string literal checked by kafka_consumer_group); `OFFSET BY CONSUMER GROUP 'readers' START AT LATEST` (string literal checked by kafka_consumer_group); required<br>`INSTANCES 2` (positive count); `INSTANCES PER TRANSPORT PARTITION` (keyword choice); optional; default 1 |  |
| Headers | `read_header`, `read_headers`; `ordered_repeats`, exact names: every header in the order it was written; a repeated name keeps each of its values in its place; a name matches only a name spelled the same, letter case included. Nervix reads values as UTF-8, replacing each invalid sequence with U+FFFD. A null value reads as an empty string. Both keep the header in its original position. |  |
| Connector events | None declared. |  |
| Instancing | per_transport_partition (PER TRANSPORT PARTITION requires OFFSET BY DOMAIN) |  |
| External partitions | Enumerable; native coordinate from metadata.partition |  |
| Quiesce (complete bodies after ON QUIESCE) | SUSPEND |  |
| RATE LIMIT | Accepts `PAUSE` in `NO ACK`, `ACK SEQUENTIAL`, `ACK PARALLEL`; accepts `SKIP` in `NO ACK`, `ACK SEQUENTIAL`, `ACK PARALLEL`. Returns read messages on `PAUSE`: each assigned returned partition has been paused and sought back to its earliest returned record, consumer-group return floors hold that position across reassignments until a commit passes it, and no offset at or past the stop is stored or committed. |  |
| Metadata | metadata.topic: STRING OPTIONAL<br>metadata.partition: I32 OPTIONAL<br>metadata.offset: I64 OPTIONAL<br>metadata.key: BYTES OPTIONAL<br>metadata.timestamp: DATETIME OPTIONAL<br>metadata.timestamp_type: STRING OPTIONAL<br>metadata.tombstone: BOOL OPTIONAL |  |
| Payload facts | payload.bytes: U64 |  |
| Every live node | no; scheduled owner |  |
| How the host runs it | the host reads one batch after another<br>unacknowledged intake flushes once its ingest group is full or idle<br>input taken in while paused is dispatched, because a pause reads nothing further |  |
| Node resolver | not used |  |
| Position class | replayable |  |
| Acknowledgement confirmation | answered |  |
| External outcomes | `SASL_AUTHENTICATION_FAILED`: misconfigured<br>`_AUTHENTICATION`: misconfigured<br>`UNSUPPORTED_SASL_MECHANISM`: misconfigured<br>`ILLEGAL_SASL_STATE`: misconfigured<br>`TOPIC_AUTHORIZATION_FAILED`: misconfigured<br>`GROUP_AUTHORIZATION_FAILED`: misconfigured<br>`CLUSTER_AUTHORIZATION_FAILED`: misconfigured<br>`TRANSACTIONAL_ID_AUTHORIZATION_FAILED`: misconfigured<br>`DELEGATION_TOKEN_AUTHORIZATION_FAILED`: misconfigured<br>`UNKNOWN_TOPIC_OR_PART`: misconfigured<br>`UNKNOWN_TOPIC_ID`: misconfigured<br>`_UNKNOWN_TOPIC`: misconfigured<br>`_UNKNOWN_PARTITION`: misconfigured |  |
| Buffers | `unadmitted_position` (holds no data in memory, owned by connector instance): an inherited consumer group's unadmitted native partition position: at most 1 position per inherited group reader; when full, holds back what fills it<br>`read_failure` (holds no data in memory, owned by connector instance): a read failure report after a gathered prefix: at most 1 report per ingestor instance; when full, holds back what fills it<br>`prefetch_queue` (not measured, owned by consumer): messages librdkafka prefetches for one consumer across its partitions: queued.max.messages.kbytes (default 65536 kilobytes of 1000 bytes) and queued.min.messages per partition (default 100000); a fetch sent below the bound can overshoot it by one fetch response per broker, each at most fetch.max.bytes, which librdkafka derives as the queue bound capped at 52428800 and raised to message.max.bytes unless set: set by queued.max.messages.kbytes, 65536 kilobytes when omitted; when full, holds back what fills it<br>`rebalance` (holds no data in memory, owned by consumer): a consumer-group rebalance taken from the driver before its native reply: at most 1 partition list per Kafka consumer; when full, holds back what fills it<br>`control_jobs` (holds no data in memory, owned by connector instance): admitted synchronous control jobs waiting for or holding a connector worker: at most 2 jobs per Kafka client; when full, holds back what fills it |  |
| Network waits | connector admission and local TLS file reads during client creation: unbounded<br>librdkafka threads initializing during client creation: driver default, 60 s for the driver's threads to start<br>name resolution: unbounded<br>connection setup: TCP, TLS and SASL: driver default, socket.connection.setup.timeout.ms, 30 s<br>a fetch: driver default, socket.timeout.ms, 60 s<br>a consumer-group offset commit: fixed 30s<br>the driver giving up a commit whose deadline passed, or the last commit of a consumer it closes in MODE NO ACK: driver default, session.timeout.ms, 45 s, while it finds no coordinator, and socket.timeout.ms, 60 s, for each of at most 3 attempts to send the commit and have it answered<br>metadata, partition inspection, offset lookups, watermarks and seeks including executor admission: driver default, socket.timeout.ms, 60 s per control job<br>subscribe, assign, pause, resume fetches and unsubscribe: unbounded<br>taking up or giving up a consumer-group assignment, including connector admission: unbounded<br>destroying a consumer that joined its group, for its LeaveGroup answer: driver default, 5 s per LeaveGroup request |  |
| Driver limits | Kafka clients accept one name per property and refuse Nervix-owned keys. The ingestor supplies group.id, auto.offset.reset and enable.auto.commit, and disables enable.partition.eof. The client may set allow.auto.create.topics; otherwise librdkafka's consumer default is false.<br>librdkafka uses reconnect.backoff.ms (100 ms) and reconnect.backoff.max.ms (10 s) to schedule its own broker reconnects. The host's retry policy paces its next call.<br>An inherited consumer-group reader disables automatic offset storage and stores only positions in its committed external partition set. It pauses and rewinds an unadmitted partition through connector control execution, retaining its position until that work finishes. The broker confirms that exact unread starting offset before the reader can retire, so even a subsequent START AT LATEST join cannot skip it; replacing the reader after a topology commit admits the partition.<br>Connector control execution uses the node's connector semaphore. librdkafka sends a commit again by itself once the group has a reachable coordinator, and a commit still unanswered after its caller's 30 s deadline retains its worker and the ingestor's one in-flight commit until librdkafka ends it. Native subscribe, assign, pause, resume and unsubscribe from explicit control calls have no cancellable deadline; their caller waits socket.timeout.ms at most. A group rebalance yields its poll until the connector worker finishes the native assignment or revocation, with no separate timer and no new fetch in between.<br>While the host holds the loop, during a read allowance hold or while a payload waits for a data-path permit, a consumer-group ingestor services its group from half of max.poll.interval.ms after it last took a record, the cadence on which the driver's stream wakes a waiting reader. One job of the same control turn pauses fetching, and the ingestor then polls the stream as a read does. Each rebalance takes one more job, which also pauses what the group assigned. The driver can discard its own prefetched copies; the next admitted read resumes from its unread position. No record buffer is added.<br>A consumer whose last handle is gone is destroyed by one connector control job, which waits for a place rather than being refused; no Nervix key changes librdkafka's 5 s LeaveGroup timeout.<br>A fetch response is at most receive.message.max.bytes, which librdkafka derives as fetch.max.bytes + 512 and at least 100000000 unless set; a larger response fails the broker connection, which librdkafka reconnects. |  |
| Stalled-peer checks | None: no client deadline key bounds a wait. |  |

### PULSAR TOPIC ingest

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | PULSAR TOPIC | Compare `PULSAR TOPIC`: options, modes, headers, ingest metadata, ingest payload facts. Both directions use the same client configuration and quoted, case-preserving topic names. Topic creation follows the broker's namespace policy. SUBSCRIPTION and TYPE configure ingestion. An owned subscription's EARLIEST or LATEST position applies at creation. Existing subscriptions keep their cursors. Both directions can declare INSTANCES. Ingestion can assign readers by transport partition. The emitter writes its instance clause after its inputs. Emitters write TIMESTAMP and DELIVER AFTER. Ingestors select a received time with TIMESTAMP AT. Ingestion keeps all properties in wire order. Publication keeps the last value per exact property name. ACK publication waits for a broker receipt. NO ACK completes when the producer accepts the message. The emitter matches the two declared NotAllowedError reasons at the start of the broker's text. The client's maxMessageSize exceeded outcome carries no broker code. See the [Pulsar ingestor manual](ingestors.md#pulsar) and [Pulsar emitter manual](emitters.md#pulsar). |
| Reference | PULSAR client |  |
| Locator and validation rule | TOPIC 'orders' (pulsar_topic) |  |
| Modes (complete bodies after MODE) | NO ACK<br>ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s<br>ACK PARALLEL MAX 8 BATCH TIMEOUT 100ms ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s |  |
| Options in statement order | `SUBSCRIPTION 'readers' OWNED BY INGESTOR START AT EARLIEST` (string literal checked by pulsar_subscription); `SUBSCRIPTION 'readers' OWNED BY INGESTOR START AT LATEST` (string literal checked by pulsar_subscription); `SUBSCRIPTION 'readers' PROVISIONED` (string literal checked by pulsar_subscription); required<br>`TYPE SHARED` (keyword choice); `TYPE KEY_SHARED` (keyword choice); `TYPE FAILOVER` (keyword choice); `TYPE EXCLUSIVE` (keyword choice); required<br>`INSTANCES 2` (positive count); `INSTANCES PER TRANSPORT PARTITION` (keyword choice); optional; default 1 |  |
| Headers | `read_header`, `read_headers`; `ordered_repeats`, exact names: every header in the order it was written; a repeated name keeps each of its values in its place; a name matches only a name spelled the same, letter case included |  |
| Connector events | None declared. |  |
| Instancing | per_transport_partition (a count above one requires TYPE SHARED or KEY_SHARED) |  |
| External partitions | Enumerable; native coordinate from metadata.partition |  |
| Quiesce (complete bodies after ON QUIESCE) | SUSPEND |  |
| RATE LIMIT | Accepts `PAUSE` in `NO ACK`, `ACK SEQUENTIAL`, `ACK PARALLEL`; accepts `SKIP` in `NO ACK`, `ACK SEQUENTIAL`, `ACK PARALLEL`. Returns read messages on `PAUSE`: the consumer pauses flow permits so the broker sends no more messages while waiting, asks the broker to redeliver the returned unacknowledged message ids in one request per topic, and on FAILOVER or EXCLUSIVE subscriptions advances the consumer epoch and discards stale prefetched deliveries so accepted messages acknowledged before the request are not repeated. |  |
| Metadata | metadata.topic: STRING OPTIONAL<br>metadata.message_id: STRING OPTIONAL<br>metadata.publish_time: DATETIME OPTIONAL<br>metadata.event_time: DATETIME OPTIONAL<br>metadata.key: STRING OPTIONAL<br>metadata.ordering_key: BYTES OPTIONAL<br>metadata.producer_name: STRING OPTIONAL<br>metadata.sequence_id: I64 OPTIONAL<br>metadata.redelivery_count: I64 OPTIONAL<br>metadata.partition: I32 OPTIONAL |  |
| Payload facts | payload.bytes: U64 |  |
| Every live node | no; scheduled owner |  |
| How the host runs it | the host reads one batch after another<br>unacknowledged intake flushes once its ingest group is full or idle<br>input taken in while paused is dispatched, because a pause reads nothing further |  |
| Node resolver | not used |  |
| Position class | replayable |  |
| Acknowledgement confirmation | answered |  |
| External outcomes | `AuthenticationError`: misconfigured<br>`AuthorizationError`: misconfigured<br>`TopicNotFound`: misconfigured<br>`SubscriptionNotFound`: misconfigured |  |
| Buffers | `receive_frame` (not measured, owned by connection): the frame the broker is sending, held whole once its length is read: a message of up to max_message_size and 10 KiB of room for the frame's command and metadata: set by max_message_size plus 10240 bytes per frame; when exceeded, stops the instance using the client with a client error<br>`flow_permit_window` (not measured, owned by topic-partition consumer): messages the broker sends each partition consumer under its flow-permit window, in the driver's channels before the receiver queue; the driver asks for more once fewer than half its permits remain, stops sending flow permits while paused for a rate limit (leaving at most permits already granted before the pause in flight), and one batch entry can exceed the window: driver default, a flow-permit window of 1000 permits; when full, holds back what fills it<br>`receive_queue` (not measured, owned by topic-partition consumer): messages each partition consumer receives ahead of the host: driver default, a receiver queue of 1000 messages; when full, holds back what fills it |  |
| Network waits | name resolution: unbounded<br>connection: TCP, TLS and CONNECT: driver default, 10 s per address, one attempt<br>topic lookup and subscribe: driver default, 30 s, one attempt<br>partition topology observation, including resolution and connection: driver default, one operation timeout per connection or metadata lookup<br>the read of an instance dealt no partition topic: the host's cancellation of the read<br>an acknowledgement under ACK: driver default, 30 s operation timeout<br>close: unbounded |  |
| Driver limits | A broker that announces a larger maximum message size than the client's max_message_size, 5 MiB when it announces none, is refused whenever a connection opens, and the instance using the client stops with a client error naming both sizes. |  |
| Stalled-peer checks | None: no client deadline key bounds a wait. |  |

### MQTT TOPIC ingest

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | MQTT TOPIC | Compare `MQTT TOPIC`: locator, options, modes, ingest metadata, ingest payload facts. Both directions declare QOS 0, 1 or 2 independently of MODE. Consumption alone declares SESSION: NO ACK accepts every session/QoS pairing, while ACK SEQUENTIAL, ACK PARALLEL and SUSPEND require SESSION PERSISTENT with QOS 1 or 2. Every ingestor joins a Nervix-managed shared subscription, so its broker must support shared subscriptions. Publication pairs QOS 0 with NO ACK and QOS 1 or 2 with an ACK mode; its clean or persistent session follows QoS without a SESSION clause. Consumption reads the delivered packet's metadata and ordered, repeated user properties; publication writes RETAIN, exact MQTT 5 publish properties and ordered, repeated user properties. Both directions keep the written case of topic names. |
| Reference | MQTT client |  |
| Locator and validation rule | TOPIC 'devices/+/orders' (mqtt_topic_filter) |  |
| Modes (complete bodies after MODE) | NO ACK<br>ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s (requires SESSION PERSISTENT and QOS 1 or 2)<br>ACK PARALLEL MAX 8 BATCH TIMEOUT 100ms ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s (requires SESSION PERSISTENT and QOS 1 or 2) |  |
| Options in statement order | `INSTANCES 2` (positive count); optional; default 1<br>`SESSION CLEAN` (keyword choice); `SESSION PERSISTENT` (keyword choice); required<br>`QOS 0` (keyword choice); `QOS 1` (keyword choice); `QOS 2` (keyword choice); required |  |
| Headers | `read_header`, `read_headers`; `ordered_repeats`, exact names: every header in the order it was written; a repeated name keeps each of its values in its place; a name matches only a name spelled the same, letter case included |  |
| Connector events | None declared. |  |
| Instancing | instances |  |
| External partitions | No enumerable external partition set. |  |
| Quiesce (complete bodies after ON QUIESCE) | SUSPEND (requires SESSION PERSISTENT and QOS 1 or 2)<br>BUFFER MAX SIZE 64MiB ON OVERFLOW DROP OLDEST<br>DROP |  |
| RATE LIMIT | Accepts `SKIP` in `NO ACK`, `ACK SEQUENTIAL`, `ACK PARALLEL`. Refuses `PAUSE` elsewhere: A message that was read cannot go back to its sender. |  |
| Metadata | metadata.topic: STRING OPTIONAL<br>metadata.retain: BOOL OPTIONAL<br>metadata.qos: U8 OPTIONAL<br>metadata.duplicate: BOOL OPTIONAL<br>metadata.content_type: STRING OPTIONAL<br>metadata.response_topic: STRING OPTIONAL<br>metadata.correlation_data: BYTES OPTIONAL<br>metadata.message_expiry: U32 OPTIONAL |  |
| Payload facts | payload.bytes: U64 |  |
| Every live node | no; scheduled owner |  |
| How the host runs it | the host reads one batch after another<br>unacknowledged intake flushes after every intake of a mode that acknowledges; otherwise once its ingest group is full or idle<br>input taken in while paused passes through the ingestor's quiesce control |  |
| Node resolver | required; the connector resolves every host it dials through it |  |
| Position class | broker_redelivered |  |
| Acknowledgement confirmation | written |  |
| External outcomes | `CONNACK ProtocolError`: misconfigured<br>`CONNACK UnsupportedProtocolVersion`: misconfigured<br>`CONNACK ClientIdentifierNotValid`: misconfigured<br>`CONNACK BadUserNamePassword`: misconfigured<br>`CONNACK NotAuthorized`: misconfigured<br>`CONNACK ServerUnavailable`: transient<br>`CONNACK ServerBusy`: transient<br>`CONNACK Banned`: misconfigured<br>`CONNACK BadAuthenticationMethod`: misconfigured<br>`CONNACK QuotaExceeded`: transient<br>`CONNACK ConnectionRateExceeded`: transient<br>`CONNACK shared subscriptions unavailable`: misconfigured<br>`135`: misconfigured<br>`151`: transient<br>`158`: misconfigured |  |
| Buffers | `receive_frame` (not measured, owned by connection): each raw MQTT frame, bounded by the Maximum Packet Size advertised at CONNECT: at most 268435460 bytes; when full, its peer, told this capacity, discards what does not fit instead of sending it<br>`decoded_packet` (not measured, owned by operation): one decoded incoming packet, whose publish is taken only for an active read: at most 1 packet per driver read; when full, holds back what fills it<br>`read_reply` (not measured, owned by operation): the ingestor read's single reply, with admitted topic, payload and headers: set by max_packet_size, 10240 bytes when omitted; when full, drops and counts what does not fit<br>`unanswered_outcomes` (holds no data in memory, owned by connection): QoS 1 and QoS 2 outcomes the broker can have in flight; the driver tracks these by MQTT packet identifier without retaining their payloads: set by the advertised Receive Maximum: 1 under ACK SEQUENTIAL, ACK PARALLEL MAX up to 65,535 under ACK PARALLEL, 65,535 under NO ACK; when full, holds back what fills it<br>`discarded_packet` (holds no data in memory, owned by connection): a deferred or in-progress size rejection retained across reads: at most 1 discard; when full, holds back what fills it<br>`acknowledgement_requests` (holds no data in memory, owned by connection): SUBSCRIBE, PUBACK and PUBREC requests for the connection: set by the Receive Maximum, or 1 under NO ACK; when full, holds back what fills it |  |
| Network waits | connection: name resolution, TCP, TLS and CONNECT: driver default, 5 s<br>SUBACK: unbounded<br>retire a refused or downgraded subscription, or a session its preceding input left with another subscription, before subscribing: driver default, 5 s<br>ordinary and oversized-discard acknowledgements written to the connection: client key `keep_alive_ms`; one interval of it, or of the broker's Server Keep Alive; 60 s when omitted<br>a silent connection: client key `keep_alive_ms`; while reads can progress, two intervals, pinging after the first; uses the broker's Server Keep Alive when supplied, otherwise 60 s when omitted. While a publish waits for a read request, pings continue and the driver waits for demand before judging a missing reply |  |
| Driver limits | The driver reads one packet at a time, accepts no incoming topic aliases and leaves the next publish unread between host reads. A read interrupted during the handoff can take the same reply on its next read.<br>Nervix keeps writing keep-alive pings and requested acknowledgements while a publish waits. A reply behind that publish can be read only when the host asks for it.<br>An oversized publish is acknowledged before the ingestor counts its size rejection. The raw packet bound is MQTT's protocol maximum, separate from max_packet_size.<br>MQTT flow control only limits in-flight QoS 1 and 2. The TCP receive window holds the broker back when the socket fills. The broker's queue and session policies determine whether unread publishes remain available, including best-effort QoS 0. |  |
| Stalled-peer checks | None: no client deadline key bounds a wait. |  |

### NATS SUBJECT ingest

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | NATS SUBJECT | Compare `NATS SUBJECT`, `NATS STREAM`: locator, options, modes, ingest metadata, ingest payload facts. Core NATS on both sides. A subject ingestor joins a queue group, so the server hands each message to one of its members, and reads in NO ACK with no position to resume from; QUEUE GROUP and INSTANCES are ingest-only. A subject emitter publishes in NO ACK and completes once its client has flushed the write, without a server answer; REPLY TO is emit-only. JetStream is the NATS STREAM entity on each side: a stream also stores a Core publication to one of its subjects, and a subscription also receives a JetStream publication to its subject. Both directions use quoted, case-preserving subjects; publication subjects exclude subscription wildcards. |
| Reference | NATS client |  |
| Locator and validation rule | SUBJECT 'orders.created' (nats_subject) |  |
| Modes (complete bodies after MODE) | NO ACK |  |
| Options in statement order | `QUEUE GROUP 'workers'` (string literal checked by nats_queue_group); required<br>`INSTANCES 2` (positive count); required |  |
| Headers | `read_header`, `read_headers`; `ordered_repeats`, exact names: every header in the order it was written; a repeated name keeps each of its values in its place; a name matches only a name spelled the same, letter case included |  |
| Connector events | None declared. |  |
| Instancing | instances |  |
| External partitions | No enumerable external partition set. |  |
| Quiesce (complete bodies after ON QUIESCE) | BUFFER MAX SIZE 64MiB ON OVERFLOW DROP OLDEST<br>DROP |  |
| RATE LIMIT | Accepts `SKIP` in `NO ACK`. Refuses `PAUSE` elsewhere: The server pushes every message and keeps none. |  |
| Metadata | metadata.subject: STRING OPTIONAL<br>metadata.reply: STRING OPTIONAL |  |
| Payload facts | payload.bytes: U64 |  |
| Every live node | no; scheduled owner |  |
| How the host runs it | the host reads one batch after another<br>unacknowledged intake flushes once its ingest group is full or idle<br>input taken in while paused passes through the ingestor's quiesce control |  |
| Node resolver | not used |  |
| Position class | none |  |
| Acknowledgement confirmation | none |  |
| External outcomes | `Authorization Violation`: misconfigured<br>`text containing Permissions Violation for Subscription to`: misconfigured |  |
| Buffers | `receive_frame` (not measured, owned by connection): one incoming NATS protocol frame, including its line, headers and terminators: set by max_message_size per frame; when exceeded, stops the instance using the client with a client error<br>`receive_queue` (not measured, owned by consumer): messages the subscription holds ahead of the host: driver default, 65,536 messages; when full, drops what does not fit without counting it |  |
| Network waits | name resolution: unbounded<br>connection: driver default, 5 s per address<br>the subscription's flush: unbounded<br>a silent connection: driver default, a ping every 60 s; the connection ends after 2 go unanswered |  |
| Driver limits | A server that announces a larger max_payload than the client's max_message_size, when a connection opens or later on an open connection, is refused, and the instance using the client stops with a client error naming both sizes. |  |
| Stalled-peer checks | None: no client deadline key bounds a wait. |  |

### NATS STREAM ingest

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | NATS STREAM | Compare `NATS SUBJECT`, `NATS STREAM`: locator, options, modes, ingest metadata, ingest payload facts. JetStream on both sides. A stream ingestor reads an operator-provisioned stream through a durable pull consumer, which keeps the position, and settles each delivery with an acknowledgement or negative acknowledgement the server answers; CONSUMER is ingest-only. A stream emitter publishes to one literal subject its operator-provisioned stream captures, names that stream in each message's expected-stream header and waits for the PubAck that says the stream stored it; SUBJECT and MESSAGE ID are emit-only. Core NATS is the NATS SUBJECT entity on each side: a stream ingestor also reads what a subject emitter published to one of the stream's subjects, and a subject ingestor also receives what a stream emitter publishes to its subject. |
| Reference | NATS client |  |
| Locator and validation rule | STREAM 'orders' (nats_stream) |  |
| Modes (complete bodies after MODE) | ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s<br>ACK PARALLEL MAX 8 BATCH TIMEOUT 100ms ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s |  |
| Options in statement order | `CONSUMER 'nervix'` (string literal checked by nats_consumer); required |  |
| Headers | `read_header`, `read_headers`; `ordered_repeats`, exact names: every header in the order it was written; a repeated name keeps each of its values in its place; a name matches only a name spelled the same, letter case included |  |
| Connector events | None declared. |  |
| Instancing | single |  |
| External partitions | No enumerable external partition set. |  |
| Quiesce (complete bodies after ON QUIESCE) | SUSPEND<br>BUFFER MAX SIZE 64MiB ON OVERFLOW DROP OLDEST<br>DROP |  |
| RATE LIMIT | Accepts `PAUSE` in `ACK SEQUENTIAL`, `ACK PARALLEL`; accepts `SKIP` in `ACK SEQUENTIAL`, `ACK PARALLEL`. Returns read messages on `PAUSE`: each returned delivery has been negatively acknowledged and answered by the server, and no pull request remains outstanding while paused. |  |
| Metadata | metadata.subject: STRING OPTIONAL<br>metadata.reply: STRING OPTIONAL<br>metadata.stream: STRING OPTIONAL<br>metadata.consumer: STRING OPTIONAL<br>metadata.sequence: U64 OPTIONAL<br>metadata.timestamp: DATETIME OPTIONAL<br>metadata.delivered: U64 OPTIONAL |  |
| Payload facts | payload.bytes: U64 |  |
| Every live node | no; scheduled owner |  |
| How the host runs it | the host reads one batch after another<br>unacknowledged intake flushes once its ingest group is full or idle<br>input taken in while paused passes through the ingestor's quiesce control |  |
| Node resolver | not used |  |
| Position class | broker_redelivered |  |
| Acknowledgement confirmation | answered |  |
| External outcomes | `Authorization Violation`: misconfigured<br>`text containing Permissions Violation for Publish to`: misconfigured<br>`text containing Permissions Violation for Subscription to`: misconfigured<br>`10059`: misconfigured<br>`10014`: misconfigured |  |
| Buffers | `receive_frame` (not measured, owned by connection): one incoming NATS protocol frame, including its line, headers and terminators: set by max_message_size per frame; when exceeded, stops the instance using the client with a client error<br>`pulled_messages` (not measured, owned by operation): deliveries a pull request brought ahead of the host, including the original subject, acknowledgement subject, serialized headers and payload: set by max_pull_bytes; when full, holds back what fills it<br>`pulled_messages` (not measured, owned by operation): the pull's inbox subscription, which holds one request's deliveries and two completion statuses: set by ACK PARALLEL MAX plus 2, 3 under ACK SEQUENTIAL; when full, holds back what fills it |  |
| Network waits | name resolution: unbounded<br>connection: driver default, 5 s per address<br>the consumer lookup: driver default, 5 s request timeout<br>the answer to an acknowledgement, negative acknowledgement or terminal acknowledgement: driver default, 10 s request timeout<br>a pull request, and a silent connection: driver default, a ping every 60 s; the connection ends after 2 go unanswered<br>queueing the inbox drain on a live connection during release: `timeout_ms`; unbounded when omitted<br>taking deliveries until the driver closes the inbox during release: `timeout_ms`; unbounded when omitted<br>queueing negative acknowledgements on a live connection during release: `timeout_ms`; unbounded when omitted<br>flushing the negative acknowledgements to the socket during release: `timeout_ms`; unbounded when omitted |  |
| Driver limits | A pull request asks for at most the consumer's MaxRequestBatch and waits at most its MaxRequestExpires, where its operator set them.<br>The consumer's MaxRequestMaxBytes must be at least max_pull_bytes when it is set.<br>The driver holds at most 2^61 - 1 messages on a 64-bit node, including two completion statuses, so a pull request asks for at most 2^61 - 3 deliveries.<br>The release waits share one timeout_ms if set. Loss of the original connection also ends the release.<br>A server that announces a larger max_payload than the client's max_message_size, when a connection opens or later on an open connection, is refused, and the instance using the client stops with a client error naming both sizes. |  |
| Stalled-peer checks | `STALLED PEER timeout_ms` |  |

### RABBITMQ QUEUE ingest

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | RABBITMQ QUEUE | Compare `RABBITMQ QUEUE`, `RABBITMQ EXCHANGE`: locator, options, modes, ingest metadata, ingest payload facts. Consumption chooses automatic NO ACK or per-delivery acknowledgement with prefetch one under ACK SEQUENTIAL and MAX under ACK PARALLEL; prefetch is ingest-only and scoped to each instance. Queue publication uses the default exchange with the queue name as its routing key, and waits for a channel round trip under NO ACK or publisher confirms under ACK. PERSISTENT, MANDATORY, TIMESTAMP and PROPERTIES are emit-only; consumption reads the delivered envelope and properties through metadata. Both directions preserve quoted queue names and use sorted_by_name headers with exact names. |
| Reference | RABBITMQ client |  |
| Locator and validation rule | QUEUE 'orders' (rabbitmq_queue) |  |
| Modes (complete bodies after MODE) | NO ACK<br>ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s<br>ACK PARALLEL MAX 8 BATCH TIMEOUT 100ms ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s |  |
| Options in statement order | `INSTANCES 2` (positive count); optional; default 1 |  |
| Headers | `read_header`, `read_headers`; `sorted_by_name`, exact names: one value per name, the last one written for it; names in ascending byte order; a name matches only a name spelled the same, letter case included |  |
| Connector events | None declared. |  |
| Instancing | instances |  |
| External partitions | No enumerable external partition set. |  |
| Quiesce (complete bodies after ON QUIESCE) | SUSPEND |  |
| RATE LIMIT | Accepts `PAUSE` in `ACK SEQUENTIAL`, `ACK PARALLEL`; accepts `SKIP` in `NO ACK`, `ACK SEQUENTIAL`, `ACK PARALLEL`. Returns read messages on `PAUSE`: the consumer is cancelled so the broker stops pushing deliveries, every returned delivery and any unread buffered delivery is negatively acknowledged with requeue on the channel it arrived on, and the channel stays open for already-accepted deliveries and heartbeats. Refuses `PAUSE` elsewhere: In NO ACK the broker deletes a delivery when it sends it, so it cannot take one back. |  |
| Metadata | metadata.exchange: STRING OPTIONAL<br>metadata.routing_key: STRING OPTIONAL<br>metadata.delivery_tag: U64 OPTIONAL<br>metadata.redelivered: BOOL OPTIONAL<br>metadata.content_type: STRING OPTIONAL<br>metadata.content_encoding: STRING OPTIONAL<br>metadata.message_id: STRING OPTIONAL<br>metadata.correlation_id: STRING OPTIONAL<br>metadata.reply_to: STRING OPTIONAL<br>metadata.type: STRING OPTIONAL<br>metadata.app_id: STRING OPTIONAL<br>metadata.user_id: STRING OPTIONAL<br>metadata.priority: U8 OPTIONAL<br>metadata.expiration: STRING OPTIONAL<br>metadata.timestamp: DATETIME OPTIONAL |  |
| Payload facts | payload.bytes: U64 |  |
| Every live node | no; scheduled owner |  |
| How the host runs it | the host reads one batch after another<br>unacknowledged intake flushes once its ingest group is full or idle<br>input taken in while paused is dispatched, because a pause reads nothing further |  |
| Node resolver | required; the connector resolves every host it dials through it |  |
| Position class | broker_redelivered |  |
| Acknowledgement confirmation | written |  |
| External outcomes | `403`: misconfigured<br>`404`: misconfigured |  |
| Buffers | `frame_buffers` (not measured, owned by connection): Lapin's receive and send buffers, each starting at 64 KiB and grown to hold one frame, up to the negotiated frame_max; frame_max is the smaller of the URI's frame_max query and the broker's (RabbitMQ's default is 131,072 bytes), and at most 16 MiB where the URI leaves it out: set by one frame_max each way, at least 64 KiB; when full, holds back what fills it<br>`delivery_assembly` (not measured, owned by connection): the body of one delivery Lapin assembles frame by frame; a delivery whose content header announces a larger body is read past without being held, one frame at a time, then rejected without requeue in an acknowledged mode and reported as a LIMIT failure: set by max_message_size; when full, drops and counts what does not fit<br>`receive_queue` (not measured, owned by consumer): deliveries the broker sent that the host has not taken, in Lapin's consumer queue; broker prefetch also covers deliveries drained on a pause and metadata for oversized deliveries still awaiting rejection on that channel. Under NO ACK Lapin stops reading the connection once the queue is full and reads again once half of it is taken: set by no_ack_buffer_messages under NO ACK, 8 by default; 1 under ACK SEQUENTIAL; ACK PARALLEL MAX otherwise; when full, holds back what fills it<br>`gathered_deliveries` (not measured, owned by operation): deliveries gathered for one host read: set by 1 under NO ACK and ACK SEQUENTIAL; ACK PARALLEL MAX otherwise, at most 65,535; when full, holds back what fills it |  |
| Network waits | gathering further deliveries after the first under ACK PARALLEL; cancellation hands over every delivery already gathered: `BATCH TIMEOUT`<br>connection: name resolution, address attempts, TLS, the AMQP handshake, channel open and consume: `connect_timeout_ms`; 30s when omitted<br>closing or suspending the consumer: awaiting AMQP Connection.Close-Ok before shutting down the socket: `connect_timeout_ms`; 30s when omitted<br>cancelling or reopening the consumer around a RATE LIMIT PAUSE wait: `connect_timeout_ms`; 30s when omitted<br>a silent connection: driver default, twice the negotiated heartbeat |  |
| Driver limits | Consumer prefetch is 1 under ACK SEQUENTIAL and ACK PARALLEL MAX under ACK PARALLEL, at most 65,535; the broker holds back deliveries beyond that window.<br>NO ACK has no prefetch window: while the deliveries Lapin holds wait for the host, Lapin reads nothing more from the connection, so TCP holds the broker back and what the broker has not sent stays in the queue. Heartbeats continue, and the unread connection does not count as a silent broker. What TCP and the broker's flow control hold in flight is lost with the connection, as every NO ACK delivery is.<br>A frame above the negotiated frame_max ends the connection.<br>AMQP lets a client decline no message body, so the body of a delivery above max_message_size still crosses the network: Lapin reads it, one frame at a time, before the next delivery. The broker drops a rejected delivery, or routes it to the queue's dead-letter exchange where one is configured. |  |
| Stalled-peer checks | `STALLED PEER connect_timeout_ms` |  |

### REDIS PUBSUB ingest

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | REDIS PUBSUB | Compare `REDIS PUBSUB`: locator, modes, ingest metadata, ingest payload facts. Redis Pub/Sub carries a channel and a payload, and for a pattern subscription the pattern that matched, but no headers. A subscription has no acknowledgement; PUBLISH answers with a subscriber count rather than a delivery receipt. An ingestor subscribes to a quoted channel or channel pattern and an emitter publishes to a quoted channel, each case-preserving. |
| Reference | REDIS client |  |
| Locator and validation rule | CHANNEL 'orders' (redis_channel) \| PATTERN 'orders.*' (redis_channel_pattern) |  |
| Modes (complete bodies after MODE) | NO ACK |  |
| Options in statement order | No entity-specific options. |  |
| Headers | Not offered: Redis Pub/Sub carries a channel and a payload, and for a pattern subscription the pattern that matched, but no headers. A subscription has no acknowledgement; PUBLISH answers with a subscriber count rather than a delivery receipt. An ingestor subscribes to a quoted channel or channel pattern and an emitter publishes to a quoted channel, each case-preserving. |  |
| Connector events | None declared. |  |
| Instancing | single |  |
| External partitions | No enumerable external partition set. |  |
| Quiesce (complete bodies after ON QUIESCE) | BUFFER MAX SIZE 64MiB ON OVERFLOW DROP OLDEST<br>DROP |  |
| RATE LIMIT | Accepts `SKIP` in `NO ACK`. Refuses `PAUSE` elsewhere: The server pushes every message and keeps none. |  |
| Metadata | metadata.channel: STRING OPTIONAL<br>metadata.pattern: STRING OPTIONAL |  |
| Payload facts | payload.bytes: U64 |  |
| Every live node | no; scheduled owner |  |
| How the host runs it | the host reads one batch after another<br>unacknowledged intake flushes once its ingest group is full or idle<br>input taken in while paused passes through the ingestor's quiesce control |  |
| Node resolver | required; the connector resolves every host it dials through it |  |
| Position class | none |  |
| Acknowledgement confirmation | none |  |
| External outcomes | `NOAUTH`: misconfigured<br>`WRONGPASS`: misconfigured<br>`NOPERM`: misconfigured<br>`text containing called without any password configured for the default user`: misconfigured<br>`text containing client sent auth, but no password is set`: misconfigured |  |
| Buffers | `reply_decoder` (not measured, owned by connection): the message the reply decoder is reading, counted in bytes as Redis sends it with its channel, pattern and framing, plus one 8 KiB read; nothing is read while the host asks for no batch, and a longer message is discarded as it arrives: set by max_message_size; when full, drops and counts what does not fit |  |
| Network waits | subscription: name resolution, address attempts, TLS, Redis setup and SUBSCRIBE or PSUBSCRIBE: `connect_timeout_ms`; 30s when omitted<br>idle subscription activity, including its PING probe: `idle_timeout_ms`; required |  |
| Driver limits | Redis closes a subscription whose unsent messages pass the server's client-output-buffer-limit for Pub/Sub clients, by default 32 MiB at once or 8 MiB held for 60 seconds; the messages it held are lost. |  |
| Stalled-peer checks | `STALLED PEER connect_timeout_ms`<br>`STALLED PEER idle_timeout_ms` |  |

### PROMETHEUS QUERY ingest

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | PROMETHEUS QUERY | Compare `PROMETHEUS EXPOSITION`: options, modes, reference, ingest metadata, ingest payload facts. The Prometheus query API is polled for samples; Prometheus exposition is served on a domain PROMETHEUS ENDPOINT by PROMETHEUS EXPOSITION emitters rather than remote-write. |
| Reference | PROMETHEUS client |  |
| Locator and validation rule | Not offered: QUERY is a PromQL expression option rather than an external entity name. |  |
| Modes (complete bodies after MODE) | NO ACK |  |
| Options in statement order | `QUERY 'up'` (string literal); required<br>`MAX BODY SIZE 16MiB` (byte size); optional; default 16MiB<br>`EVERY 15s` (duration); required |  |
| Headers | Not offered: An HTTP response's headers describe a whole answer rather than one of its samples, and each sample's labels travel in its payload under metric, so a query ingestor reads no transport headers. |  |
| Connector events | None declared. |  |
| Instancing | single |  |
| External partitions | No enumerable external partition set. |  |
| Quiesce (complete bodies after ON QUIESCE) | SUSPEND<br>BUFFER MAX SIZE 64MiB ON OVERFLOW DROP OLDEST |  |
| RATE LIMIT | Refused: the entity reads on its `EVERY` cadence. |  |
| Metadata | metadata.query: STRING OPTIONAL<br>metadata.evaluated_at: DATETIME OPTIONAL |  |
| Payload facts | payload.bytes: U64 |  |
| Every live node | no; scheduled owner |  |
| How the host runs it | the host polls once for each occurrence of the domain cadence `EVERY` names<br>the first poll is due one period after the cadence binds<br>a poll's messages enter in batches of at most 1024 samples, or of one ingest group where that holds fewer<br>input taken in while paused passes through the ingestor's quiesce control |  |
| Node resolver | required; the connector resolves every host it dials through it |  |
| Position class | none |  |
| Acknowledgement confirmation | none |  |
| External outcomes | `401`: misconfigured<br>`403`: misconfigured<br>`bad_data`: misconfigured<br>`timeout`: transient<br>`canceled`: transient<br>`unavailable`: transient<br>`internal`: transient<br>`execution`: transient |  |
| Buffers | `response_window` (not measured, owned by operation): response data HTTP/2 flow control admits before the client reads it: http2_stream_window_bytes of each response, within http2_connection_window_bytes of its connection: set by http2_stream_window_bytes, 2097152 bytes when omitted, within the limit set by http2_connection_window_bytes, 5242880 bytes when omitted; when full, holds back what fills it<br>`query_response` (measured by itself, owned by operation): the query response: set by MAX BODY SIZE; when exceeded, fails the poll; the next poll reads again<br>`intake_batch` (counted with the rest its ingestor or emitter holds, owned by connector instance): samples the host takes in as one intake batch: at most 1024 samples; when full, holds back what fills it |  |
| Network waits | a query: name resolution, connection, TLS and the response: `timeout_ms`; required |  |
| Driver limits | HTTP/1.1 response heads above 100 fields or 417,792 bytes, and HTTP/2 header lists of 16,384 bytes or more as HTTP/2 counts them, are refused. |  |
| Stalled-peer checks | `STALLED PEER timeout_ms` |  |

### ZEROMQ PULL ingest

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | ZEROMQ PULL | Compare `ZEROMQ PUSH`: modes, ingest payload facts. The PULL listener receives payload frames and the PUSH socket sends them; neither has a broker acknowledgement or header map. |
| Reference | ZEROMQ client |  |
| Locator and validation rule | Not offered: The configured client owns the transport address; no separate external entity name is written in this body. |  |
| Modes (complete bodies after MODE) | NO ACK |  |
| Options in statement order | No entity-specific options. |  |
| Headers | Not offered: The PULL listener receives payload frames and the PUSH socket sends them; neither has a broker acknowledgement or header map. |  |
| Connector events | None declared. |  |
| Instancing | single |  |
| External partitions | No enumerable external partition set. |  |
| Quiesce (complete bodies after ON QUIESCE) | SUSPEND<br>BUFFER MAX SIZE 64MiB ON OVERFLOW DROP OLDEST<br>DROP |  |
| RATE LIMIT | Accepts `SKIP` in `NO ACK`. Refuses `PAUSE` elsewhere: A message that was read cannot go back to its sender. |  |
| Metadata | Not offered: The driver exposes no peer identity on receive. Only frame 0 is ingested, with no broker position or typed transport metadata namespace. |  |
| Payload facts | payload.bytes: U64 |  |
| Every live node | no; scheduled owner |  |
| How the host runs it | the host reads one batch after another<br>unacknowledged intake flushes once its ingest group is full or idle<br>input taken in while paused passes through the ingestor's quiesce control |  |
| Node resolver | not used |  |
| Position class | none |  |
| Acknowledgement confirmation | none |  |
| External outcomes | none: the peer answers nothing; every failed send or receive is transient, no answer rejects a record or reports a misconfiguration, and no external entity is verified |  |
| Buffers | `connections` (holds no data in memory, owned by connector instance): connections a listening socket holds from the peers that connect to it, each counted from its accept, handshake included, until it closes; one beyond the ceiling is accepted and closed at once, and one that has not completed its handshake within handshake_timeout_ms is closed then: set by max_connections; when full, immediately refuses the request for its sender to retry<br>`receive_frame` (not measured, owned by connection): the message a peer is sending, every frame of it with the driver's handle for each frame, per connection, across at most max_connections connections of a listening socket or the one connection of a connecting socket: set by max_message_size per frame; when exceeded, closes only that peer's session |  |
| Network waits | connecting, retried without limit: unbounded<br>the ZMTP handshake of a connecting socket: unbounded<br>the ZMTP handshake of a peer a listening socket accepted: `handshake_timeout_ms`; required<br>accepting again after an accept failed for a reason of the listening socket's own, such as running out of file descriptors: node setting `--listener-accept-retry-delay`; at the bound, accepts again<br>receiving the next message: unbounded |  |
| Driver limits | The driver has no heartbeat.<br>The driver retries a refused connection by itself, without limit and with no setting to turn it off: about 1.4 s after the first refusal, then at most about 5.4 s apart. Any other failure to connect ends the attempt.<br>A listening socket notices that a peer closed its connection while the ingestor reads, and only then frees the connection's place. |  |
| Stalled-peer checks | `STALLED PEER handshake_timeout_ms` |  |

### SQS QUEUE ingest

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | SQS QUEUE | Compare `SQS QUEUE`: options, modes, headers, ingest metadata, ingest payload facts. Receiving hides each message for the queue's visibility timeout, deletes it once it is acknowledged and makes it visible again at once when it is rejected; ACK PARALLEL MAX gathers up to ten messages from each receive and deletes them in batches, and this parallel receive is ingest-only. Publishing chooses its request shape with SEND SINGLE or SEND BATCH, which is emit-only, may declare a FIFO GROUP, and sets a per-message DELAY or DEDUPLICATION ID. Both directions treat message attributes as headers: an ingestor reads each value as text, while an emitter writes typed String, Number and Binary values. Both use the same quoted, case-preserving SQS queue names, including the .fifo suffix. |
| Reference | SQS client |  |
| Locator and validation rule | QUEUE 'orders' (sqs_queue) |  |
| Modes (complete bodies after MODE) | ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s<br>ACK PARALLEL MAX 10 BATCH TIMEOUT 100ms ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s |  |
| Options in statement order | `INSTANCES 2` (positive count); optional; default 1 |  |
| Headers | `read_header`, `read_headers`; `last_wins`, exact names: one value per name, the last one written for it; the order of names is not declared; a name matches only a name spelled the same, letter case included |  |
| Connector events | None declared. |  |
| Instancing | instances |  |
| External partitions | No enumerable external partition set. |  |
| Quiesce (complete bodies after ON QUIESCE) | SUSPEND |  |
| RATE LIMIT | Accepts `PAUSE` in `ACK SEQUENTIAL`, `ACK PARALLEL`; accepts `SKIP` in `ACK SEQUENTIAL`, `ACK PARALLEL`. Returns read messages on `PAUSE`: every returned message has been made visible again at once via ChangeMessageVisibilityBatch (up to ten per request) once the queue service answered, with no receive outstanding during the pause. |  |
| Metadata | metadata.message_id: STRING OPTIONAL<br>metadata.sent_at: DATETIME OPTIONAL<br>metadata.receive_count: U32 OPTIONAL<br>metadata.first_received_at: DATETIME OPTIONAL<br>metadata.group_id: STRING OPTIONAL<br>metadata.deduplication_id: STRING OPTIONAL<br>metadata.sequence_number: STRING OPTIONAL<br>metadata.sender_id: STRING OPTIONAL |  |
| Payload facts | payload.bytes: U64 |  |
| Every live node | no; scheduled owner |  |
| How the host runs it | the host reads one batch after another<br>unacknowledged intake flushes once its ingest group is full or idle<br>input taken in while paused is dispatched, because a pause reads nothing further |  |
| Node resolver | required; the connector resolves every host it dials through it |  |
| Position class | broker_redelivered |  |
| Acknowledgement confirmation | answered |  |
| External outcomes | `AccessDenied`: misconfigured<br>`AccessDeniedException`: misconfigured<br>`AWS.SimpleQueueService.NonExistentQueue`: misconfigured<br>`QueueDoesNotExist`: misconfigured<br>`KMS.AccessDeniedException`: misconfigured<br>`KmsAccessDenied`: misconfigured<br>`KMS.DisabledException`: misconfigured<br>`KmsDisabled`: misconfigured<br>`KMS.InvalidKeyUsageException`: misconfigured<br>`KmsInvalidKeyUsage`: misconfigured<br>`KMS.NotFoundException`: misconfigured<br>`KmsNotFound`: misconfigured<br>`KMS.OptInRequired`: misconfigured<br>`KmsOptInRequired`: misconfigured<br>`InvalidSecurity`: misconfigured<br>`InvalidClientTokenId`: misconfigured<br>`SignatureDoesNotMatch`: misconfigured<br>`UnrecognizedClientException`: misconfigured<br>`MissingAuthenticationToken`: misconfigured<br>`IncompleteSignature`: misconfigured<br>`ExpiredToken`: misconfigured<br>`RequestThrottled`: transient<br>`KMS.ThrottlingException`: transient<br>`KmsThrottled`: transient<br>`KMS.InvalidStateException`: transient<br>`KmsInvalidState`: transient<br>`RequestExpired`: transient<br>`OverLimit`: transient |  |
| Buffers | `receive_response` (not measured, owned by operation): one ReceiveMessage response, which the SDK reads whole before it is parsed; the service sends at most the messages it asks for, each at most 1 MiB: set by 1 message under ACK SEQUENTIAL; ACK PARALLEL MAX otherwise, at most 10, within the limit at most 1048576 bytes; when full, holds back what fills it<br>`gathered_messages` (not measured, owned by operation): messages gathered for one host read: set by 1 under ACK SEQUENTIAL; ACK PARALLEL MAX otherwise, at most 10; when full, holds back what fills it |  |
| Network waits | gathering further messages after the first under ACK PARALLEL; cancellation hands over every message already gathered: `BATCH TIMEOUT`<br>connection: name resolution, TCP and TLS: driver default, 3.1 s<br>the queue URL lookup, a deletion, a batch deletion and a batch visibility change: `timeout_ms`; unbounded when omitted<br>a receive, after the long poll of at most one second it asks the service to hold it for: `timeout_ms`; unbounded when omitted |  |
| Driver limits | A request that stalls below 1 byte a second for 5 s is cancelled. |  |
| Stalled-peer checks | `STALLED PEER timeout_ms` |  |

### WEBSOCKETS CONNECTION ingest

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | WEBSOCKETS CONNECTION | No emit entity is declared. An outbound connection or server endpoint receives frames. The declared emitter set has no WebSocket frame publisher; handshake signaling remains distinct from a frame payload. |
| Reference | WEBSOCKETS client |  |
| Locator and validation rule | Not offered: The configured client or endpoint owns the address and path; this body has no separate external-name locator. |  |
| Modes (complete bodies after MODE) | NO ACK |  |
| Options in statement order | `HEADERS { 'authorization' = 'Bearer token' }` (composed clause); optional; omitted when unset |  |
| Headers | `read_header`, `read_headers`; `repeats_by_name`, lowercase names: every value of a name, together and in the order written; the order of different names is not declared; a name is recorded in ASCII lowercase, so names that differ only in letter case are one name |  |
| Connector events | None declared. |  |
| Instancing | single |  |
| External partitions | No enumerable external partition set. |  |
| Quiesce (complete bodies after ON QUIESCE) | BUFFER MAX SIZE 64MiB ON OVERFLOW DROP OLDEST<br>DROP |  |
| RATE LIMIT | Accepts `SKIP` in `NO ACK`. Refuses `PAUSE` elsewhere: The server pushes every message and keeps none. |  |
| Metadata | metadata.frame_type: STRING OPTIONAL |  |
| Payload facts | payload.bytes: U64 |  |
| Every live node | no; scheduled owner |  |
| How the host runs it | the host reads one batch after another<br>unacknowledged intake flushes after every intake<br>input taken in while paused passes through the ingestor's quiesce control |  |
| Node resolver | required; the connector resolves every host it dials through it |  |
| Position class | none |  |
| Acknowledgement confirmation | none |  |
| External outcomes | `401`: misconfigured<br>`403`: misconfigured<br>`TLS failure`: misconfigured<br>`1008`: misconfigured<br>`1011`: transient<br>`1012`: transient<br>`1013`: transient |  |
| Buffers | `signaling_frames` (not measured, owned by connection): accepted signaling frames retained for ingestor reads: set by max_message_size, 67108864 bytes when omitted, within the limit set by handshake_buffer_capacity, 16 messages when omitted; when full, holds back what fills it<br>`handoff_frame` (not measured, owned by connection): one accepted frame waiting for handoff room: set by max_message_size, 67108864 bytes when omitted; when full, holds back what fills it<br>`read_ahead` (not measured, owned by connection): one data frame read while the host holds the ingestor's loop, which keeps the connection answering pings: set by max_message_size, 67108864 bytes when omitted; when full, holds back what fills it<br>`message_assembly` (not measured, owned by connection): the incoming message assembled by the transport, beside the frame being read, which is copied once out of the read buffer: set by max_frame_size per frame, 16777216 bytes when omitted, within the limit set by max_message_size, 67108864 bytes when omitted; when exceeded, fails the read and reconnects on the retry policy<br>`write_buffer` (not measured, owned by connection): outgoing frames the transport has not written yet: signaling messages, pings, pong replies and the Close: set by write_buffer_size bytes (default 131072), plus max_message_size bytes (default 67108864) or 125, whichever is larger, plus 14 bytes of frame header; when full, holds back what fills it |  |
| Network waits | connection: name resolution, address attempts, TLS and the opening upgrade: `connect_timeout_ms`; 30s when omitted<br>the signaling handshake: `the signaling protocol's TIMEOUT`<br>reading the next frame, including one catch-up response window after a missed client ping: `idle_timeout_ms`; when omitted, three ping_interval_ms intervals, or 30 s without configured pings<br>writing a configured ping: fixed 1s<br>close: fixed 1s |  |
| Driver limits | The opening upgrade response carries at most 124 header fields, and at most 64 KiB arrives before its head ends; a larger response fails that connection attempt.<br>The response head arrives within 512 reads that, after the 64th, average at least 128 bytes; a peer that trickles it fails that connection attempt. |  |
| Stalled-peer checks | `STALLED PEER connect_timeout_ms`<br>`STALLED PEER idle_timeout_ms` |  |

### WEBSOCKETS ENDPOINT ingest

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | WEBSOCKETS ENDPOINT | No emit entity is declared. An outbound connection or server endpoint receives frames. The declared emitter set has no WebSocket frame publisher; handshake signaling remains distinct from a frame payload. Endpoint metadata carries the peer socket address and its IP without the port separately. See [Listener Bounds](node-settings.md#listener-bounds) for the shared HTTP upgrade and connection limits. |
| Reference | Websockets endpoint |  |
| Locator and validation rule | Not offered: The configured client or endpoint owns the address and path; this body has no separate external-name locator. |  |
| Modes (complete bodies after MODE) | NO ACK<br>ACK MAX 8 ACK TIMEOUT 5s |  |
| Options in statement order | No entity-specific options. |  |
| Headers | `read_header`, `read_headers`; `repeats_by_name`, lowercase names: every value of a name, together and in the order written; the order of different names is not declared; a name is recorded in ASCII lowercase, so names that differ only in letter case are one name |  |
| Connector events | None declared. |  |
| Instancing | single |  |
| External partitions | No enumerable external partition set. |  |
| Quiesce (complete bodies after ON QUIESCE) | REJECT RETRY AFTER 5s<br>BUFFER MAX SIZE 64MiB RESPOND IMMEDIATE<br>BUFFER MAX SIZE 64MiB RESPOND AFTER RESUME |  |
| RATE LIMIT | Refuses `RATE LIMIT` in `NO ACK`, `ACK`. |  |
| Metadata | metadata.frame_type: STRING OPTIONAL<br>metadata.remote_addr: STRING OPTIONAL<br>metadata.path: STRING OPTIONAL<br>metadata.remote_ip: STRING OPTIONAL |  |
| Payload facts | payload.bytes: U64 |  |
| Every live node | yes |  |
| How the host runs it | this node's listeners hand the host each request as it arrives<br>input taken in while paused passes through the ingestor's quiesce control |  |
| Node resolver | not used |  |
| Position class | none |  |
| Acknowledgement confirmation | none |  |
| Buffers | `request_head` (the node's shared listener, counted for no domain, owned by listener): the upgrade request head: set by node setting `--public-listener-http1-max-header-bytes`; when exceeded, refuses the request as too large; the same request sent again is refused again<br>`header_lines` (the node's shared listener, counted for no domain, owned by listener): the header lines of the upgrade request head: set by node setting `--public-listener-http1-max-headers`; when exceeded, refuses the request as too large; the same request sent again is refused again<br>`frame_payload` (counted with the rest its ingestor or emitter holds, owned by connection): an incoming frame payload, per session: set by cluster parameter `ENDPOINT_WEBSOCKET_MAX_FRAME_BYTES`; when exceeded, closes only that peer's session<br>`message_assembly` (counted with the rest its ingestor or emitter holds, owned by connection): an incoming message assembled from frames, per session: set by cluster parameter `ENDPOINT_WEBSOCKET_MAX_MESSAGE_BYTES`; when exceeded, closes only that peer's session<br>`received_data` (counted with the rest its ingestor or emitter holds, owned by listener): incoming endpoint WebSocket data, including frame and assembly buffers, across all connections on the node: set by node setting `--execution-data-memory-bytes`; when full, holds back what fills it<br>`write_buffer` (not measured, owned by connection): outgoing frames collected before a write, per session: set by node setting `--public-listener-websocket-write-buffer-bytes`; when full, holds back what fills it<br>`unresolved_frames` (holds no data in memory, owned by connector instance): unresolved data frames under MODE ACK, per node and ingestor: set by MODE ACK MAX; when full, immediately refuses the request for its sender to retry<br>`pause_buffer` (counted with the rest its ingestor or emitter holds, owned by connector instance): data frames and their metadata retained during a pause, per node and ingestor: set by ON QUIESCE BUFFER MAX SIZE; when exceeded, closes only that peer's session<br>`waiting_frame` (counted with the rest its ingestor or emitter holds, owned by connection): a data frame under MODE ACK waiting for its paused or restarting ingestor: at most 1 frame per connection; when exceeded, closes only that peer's session<br>`waiting_frame` (counted with the rest its ingestor or emitter holds, owned by connection): a data frame under MODE NO ACK waiting for its restarting ingestor: at most 1 frame per connection; when full, holds back what fills it<br>`next_message` (counted with the rest its ingestor or emitter holds, owned by connection): a message read as the previous frame enters the graph: at most 1 message per connection; when full, holds back what fills it |  |
| Network waits | the upgrade request head: node setting `--public-listener-http1-request-head-timeout`; at the bound, closes the connection without an answer<br>the signaling handshake: `the signaling protocol's TIMEOUT`<br>reading the next frame: node setting `--public-listener-io-idle-timeout`; at the bound, closes that session after no read or write byte progress<br>graph acknowledgement under MODE ACK: `ACK TIMEOUT from complete frame arrival, client disconnect, or intake ending`<br>a data frame under MODE NO ACK for its restarting ingestor: `the ingestor's next run, or intake ending` |  |
| Driver limits | None declared. |  |
| Stalled-peer checks | None: no client deadline key bounds a wait. |  |

### SYSLOG LISTENER ingest

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | SYSLOG LISTENER | Compare `SYSLOG COLLECTOR`: modes, ingest metadata, ingest payload facts. A listener admits UDP datagrams or framed TCP/TLS input and exposes its peer socket address, IP without its port, transport and optional verified TLS client subject; a collector writes encoded syslog records. Syslog fields belong to the wire schema rather than a transport header map. |
| Reference | SYSLOG client |  |
| Locator and validation rule | Not offered: The configured client owns the transport address; no separate external entity name is written in this body. |  |
| Modes (complete bodies after MODE) | NO ACK |  |
| Options in statement order | No entity-specific options. |  |
| Headers | Not offered: A listener admits UDP datagrams or framed TCP/TLS input and exposes its peer socket address, IP without its port, transport and optional verified TLS client subject; a collector writes encoded syslog records. Syslog fields belong to the wire schema rather than a transport header map. |  |
| Connector events | None declared. |  |
| Instancing | single |  |
| External partitions | No enumerable external partition set. |  |
| Quiesce (complete bodies after ON QUIESCE) | SUSPEND<br>BUFFER MAX SIZE 64MiB ON OVERFLOW DROP OLDEST<br>DROP |  |
| RATE LIMIT | Accepts `SKIP` in `NO ACK`. Refuses `PAUSE` elsewhere: A message that was read cannot go back to its sender. |  |
| Metadata | metadata.peer_addr: STRING OPTIONAL<br>metadata.transport: STRING OPTIONAL<br>metadata.tls_peer: STRING OPTIONAL<br>metadata.remote_ip: STRING OPTIONAL |  |
| Payload facts | payload.bytes: U64 |  |
| Every live node | yes |  |
| How the host runs it | the host reads one batch after another<br>unacknowledged intake flushes once its ingest group is full or idle<br>input taken in while paused passes through the ingestor's quiesce control |  |
| Node resolver | not used |  |
| Position class | none |  |
| Acknowledgement confirmation | none |  |
| External outcomes | none: the peer answers nothing; every failed send or receive is transient, no answer rejects a record or reports a misconfiguration, and no external entity is verified |  |
| Buffers | `datagrams` (measured by itself, owned by connector instance): UDP datagrams admitted after a fixed 65,535-byte receive scratch buffer: set by max_message_size per frame, 131072 bytes when omitted; when full, drops and counts what does not fit<br>`connections` (holds no data in memory, owned by connector instance): TCP and TLS connections the listener holds; one beyond the ceiling is accepted and closed at once: set by max_connections; when full, immediately refuses the request for its sender to retry<br>`frame_assembly` (measured by itself, owned by connection): TCP and TLS frame assembly (max_message_size + 11 bytes per connection, across at most max_connections connections): set by max_message_size, 131072 bytes when omitted; when exceeded, closes only that peer's session<br>`completed_frames` (measured by itself, owned by connector instance): completed TCP and TLS frames waiting for the intake queue (one frame per connection, at most max_message_size bytes, across at most max_connections connections): set by max_message_size per frame, 131072 bytes when omitted; when full, holds back what fills it<br>`completed_frames` (measured by itself, owned by connector instance): frames read from TCP and TLS connections: set by node setting `--syslog-intake-queue-capacity`; when full, holds back what fills it |  |
| Network waits | the TLS handshake of an accepted connection: `connect_timeout_ms`; 30s when omitted<br>reading a connection: `idle_timeout_ms`; unbounded when omitted |  |
| Driver limits | Datagrams wait in the kernel's UDP receive buffer, which drops what does not fit. |  |
| Stalled-peer checks | `STALLED PEER connect_timeout_ms`<br>`STALLED PEER idle_timeout_ms` |  |

## Emit

### CLIENT CONSUMER emit

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | CLIENT CONSUMER | Compare `CLIENT PRODUCER`: modes. Native Arrow batches cross an application session; producers submit batches and consumers explicitly acknowledge delivery attempts, with no broker envelope. |
| Reference | SCHEMA &lt;schema&gt; |  |
| Locator and validation rule | Not offered: The body references the native schema; there is no external topic, queue or table to locate. |  |
| Modes (complete bodies after MODE) | ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s |  |
| Options in statement order | No entity-specific options. |  |
| Headers | Not offered: Native Arrow batches cross an application session; producers submit batches and consumers explicitly acknowledge delivery attempts, with no broker envelope. |  |
| Connector events | None declared. |  |
| Instancing | single: deliver through one consumer stream |  |
| Body | native Arrow output; no codec |  |
| BATCH | required |  |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |  |
| Batch transformation required | no |  |
| Envelope | Not offered: This implementation maps payloads; it declares no additional per-record envelope clauses for this entity. |  |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |  |
| External code (`error.external_code`) | Not offered: A consumer refuses a delivery with a reason of its own text, which carries no code. |  |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |  |
| Buffers | `retained_batches` (counted with the rest its ingestor or emitter holds, owned by client session): unacknowledged batches retained by one consumer session, until acknowledged or the session ends: set by cluster parameter `CLIENT_CONSUMER_SESSION_BYTES`; when full, holds back what fills it |  |
| Network waits | a delivery attempt: `ACK TIMEOUT` |  |
| Driver limits | None declared. |  |
| Stalled-peer checks | None: no client deadline key bounds a wait. |  |

### HTTP REQUEST emit

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | HTTP REQUEST | Compare `HTTP REQUEST`, `HTTP ENDPOINT`: options, modes, headers, reference. Both directions write their whole request head in the statement: a literal METHOD and HEADERS of literals or client secrets. Polling sends it to the client's endpoint URL as written. Emitting adds a literal PATH beneath an origin endpoint, which is emit-only, and sends each record's body with that one head. Polling reads the response's headers, status and due instant, while an emitter reads only whether its final response headers deliver, retry or reject the record. Both directions share one HTTP CLIENT transport: timeout_ms and the follow_redirects and proxy opt-ins. |
| Reference | HTTP client |  |
| Locator and validation rule | Not offered: The client's endpoint names the origin, and the statement's PATH names the target of every request beneath it; PATH is a request option rather than an external-name locator. |  |
| Modes (complete bodies after MODE) | ACK RETRY POLICY BACKOFF 1s MAX 30s |  |
| Options in statement order | `METHOD 'POST'` (string literal); required<br>`PATH '/events'` (string literal); required<br>`HEADERS { 'content-type' = 'application/json' }` (named string literals or client secrets); optional; omitted when unset<br>`ON RESPONSE 2xx OK ON RESPONSE ANY RETRY` (ordered status arms ending with ANY); `RESPONSE FORMAT JSON MAX RESPONSE SIZE 64KiB ON RESPONSE 200 WHERE JAQ '.ok == false' REFUSED CODE JAQ '.error' ON RESPONSE 2xx OK ON RESPONSE ANY RETRY` (how a body is read, then ordered arms ending with ANY, some testing the body); required |  |
| Headers | Not offered: The statement's HEADERS, literals or client secrets, are the fields of every request the emitter sends, so no record writes a header with write_header. |  |
| Connector events | None declared. |  |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |  |
| Body | ENCODE USING &lt;codec&gt; \| WITHOUT BODY |  |
| BATCH | unavailable: send one request per record |  |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |  |
| Batch transformation required | no |  |
| Envelope | Not offered: This implementation maps payloads and declared headers; it declares no additional per-record envelope clauses for this entity. |  |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |  |
| External code (`error.external_code`) | the HTTP status, or the service's own code where an arm takes it from the body: three decimal digits, or the service's own text of at most 128 bytes; for example `422` |  |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |  |
| External outcomes | statement: the statement's arms name the outcome of every answer, in written order, the last arm every answer the others do not name; the entity declares no outcome of its own |  |
| Buffers | `request_body` (not measured, owned by operation): the request of one record, held whole while it is sent: at most 1 record's request per attempt; when full, holds back what fills it<br>`response_window` (not measured, owned by operation): response data HTTP/2 flow control admits before the client reads it: http2_stream_window_bytes of each response, within http2_connection_window_bytes of its connection: set by http2_stream_window_bytes, 2097152 bytes when omitted, within the limit set by http2_connection_window_bytes, 5242880 bytes when omitted; when full, holds back what fills it<br>`response_body` (measured by itself, owned by operation): the body of one answer the ON RESPONSE arms test with WHERE JAQ, held whole until they judge it, per instance: set by MAX RESPONSE SIZE; when exceeded, refuses the record or the poll it answers with a limit error |  |
| Network waits | room to run a request when the client sets MAX REQUESTS: unbounded<br>a request and the redirects it follows: for each, name resolution within half of what is left, each address's connection within an equal share of what is left after it, the proxy's TLS and tunnel, TLS, writing it, its final response headers, and the body of an answer the ON RESPONSE arms test: `timeout_ms`; required<br>each next bytes of the body of an answer the ON RESPONSE arms test: `idle_timeout_ms`; when omitted, what is left of timeout_ms bounds it |  |
| Driver limits | HTTP/1.1 response heads above 100 fields or 417,792 bytes, and HTTP/2 header lists of 16,384 bytes or more as HTTP/2 counts them, are refused.<br>Redirects and proxies require the client's explicit opt-in. |  |
| Stalled-peer checks | `STALLED PEER timeout_ms`<br>`STALLED PEER idle_timeout_ms` |  |

### KAFKA TOPIC emit

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | KAFKA TOPIC | Compare `KAFKA TOPIC`: options, modes, headers, emit envelope/properties. Consumption tracks replayable log offsets and consumer groups, and ACK consumption waits for commit confirmation. Publication uses a producer queue or delivery report. Both directions use quoted, case-preserving topic names and keep header names, order and repeats. Nervix requires bootstrap.servers, reserves the client keys it manages and checks other driver properties offline under one accepted name each. Nervix disables topic auto-creation in both directions. The emitter checks its topic before sending and reports a confirmed missing topic by name as misconfigured. Provision input and output topics with the partitions and settings the graph needs. See the [Kafka ingestor manual](ingestors.md#kafka) and [Kafka publish outcomes](emitters.md#kafka-publish-outcomes). |
| Reference | KAFKA client |  |
| Locator and validation rule | TOPIC 'orders' (kafka_topic) |  |
| Modes (complete bodies after MODE) | NO ACK RETRY POLICY BACKOFF 1s MAX 30s<br>ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s |  |
| Options in statement order | No entity-specific options. |  |
| Headers | `write_header`; `ordered_repeats`, exact names: every header in the order it was written; a repeated name keeps each of its values in its place; a name matches only a name spelled the same, letter case included |  |
| Connector events | None declared. |  |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |  |
| Body | ENCODE USING &lt;codec&gt; |  |
| BATCH | optional |  |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |  |
| Batch transformation required | no |  |
| Envelope | KEY 'record-key'<br>PARTITION FROM BRANCH<br>TIMESTAMP occurred_at |  |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |  |
| External code (`error.external_code`) | Kafka broker error, by librdkafka's name: upper-case words joined by underscores, as rd_kafka_err2name names the code the broker answered with; for example `MSG_SIZE_TOO_LARGE` |  |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |  |
| External outcomes | `INVALID_MSG`: record rejection<br>`INVALID_MSG_SIZE`: record rejection<br>`MSG_SIZE_TOO_LARGE`: record rejection<br>`INVALID_TIMESTAMP`: record rejection<br>`INVALID_RECORD`: record rejection<br>`SASL_AUTHENTICATION_FAILED`: misconfigured<br>`_AUTHENTICATION`: misconfigured<br>`UNSUPPORTED_SASL_MECHANISM`: misconfigured<br>`ILLEGAL_SASL_STATE`: misconfigured<br>`TOPIC_AUTHORIZATION_FAILED`: misconfigured<br>`GROUP_AUTHORIZATION_FAILED`: misconfigured<br>`CLUSTER_AUTHORIZATION_FAILED`: misconfigured<br>`TRANSACTIONAL_ID_AUTHORIZATION_FAILED`: misconfigured<br>`DELEGATION_TOKEN_AUTHORIZATION_FAILED`: misconfigured<br>`UNKNOWN_TOPIC_OR_PART`: misconfigured<br>`UNKNOWN_TOPIC_ID`: misconfigured<br>`_UNKNOWN_TOPIC`: misconfigured<br>`_UNKNOWN_PARTITION`: misconfigured |  |
| Buffers | `metadata_response` (not measured, owned by operation): native topic metadata response for verification or PARTITION FROM BRANCH, at most receive.message.max.bytes (default 100000000): set by receive.message.max.bytes; when full, fails the publish for the host to retry<br>`send_queue` (not measured, owned by connector instance): records the producer queues under ACK: set by queue.buffering.max.kbytes, 1048576 kibibytes when omitted, within the limit set by queue.buffering.max.messages, driver default 100000 records; when full, holds back what fills it<br>`send_queue` (not measured, owned by connector instance): records the producer queues under NO ACK: set by queue.buffering.max.kbytes, 1048576 kibibytes when omitted, within the limit set by queue.buffering.max.messages, driver default 100000 records; when full, fails the publish for the host to retry<br>`unconfirmed_records` (holds no data in memory, owned by connector instance): records awaiting confirmation under ACK: set by ACK PARALLEL MAX; when full, holds back what fills it |  |
| Network waits | connector admission and local TLS file reads during client creation: unbounded<br>librdkafka threads initializing during client creation: driver default, 60 s for the driver's threads to start<br>commands memory and a connector worker before topic verification or PARTITION FROM BRANCH metadata (node backpressure): unbounded<br>the Kafka metadata call for topic verification or PARTITION FROM BRANCH: driver default, socket.timeout.ms (60 s by default, maximum 300 s)<br>a produce request: driver default, request.timeout.ms, 30 s<br>delivery under NO ACK: driver default, delivery.timeout.ms, 300 s<br>delivery under ACK: `ACK TIMEOUT`<br>a failed publish under ACK, for the reports of the records its purge gave up: `ACK TIMEOUT`<br>destroying a producer, for its polling thread and the reports of the records its purge failed: driver default, 100 ms poll, then a 500 ms flush |  |
| Driver limits | Kafka clients accept one name per property and refuse Nervix-owned keys. The emitter checks the topic with the producer's allow.auto.create.topics setting before publishing; librdkafka defaults it to true. MODE ACK sets delivery.timeout.ms from ACK TIMEOUT.<br>librdkafka uses reconnect.backoff.ms (100 ms) and reconnect.backoff.max.ms (10 s) to schedule its own broker reconnects. The host's retry policy paces its next call.<br>librdkafka can resend a failed produce request up to retries times, until the record's delivery.timeout.ms passes. Under ACK the emitter's RETRY POLICY can then retry unresolved records. Under NO ACK a record librdkafka gives up is lost. With idempotence off, a resend after a lost answer can store the same record twice. With more than one request in flight, a resend can also put one key's records out of order under NO ACK and ACK PARALLEL. enable.idempotence=true lets the broker discard resent copies from the same producer and preserves their order. max.in.flight.requests.per.connection=1 preserves order alone.<br>librdkafka ends an idempotent producer for good once it can no longer keep its promise, such as when the broker lost records it had confirmed or does not let the client write idempotently. The emitter opens another producer at its next attempt. Idempotence holds within one producer: under ACK a record the ended one sent without an answer can be stored twice; under NO ACK the records it queued are lost, and the first record through the next one waits for the broker's answer.<br>message.max.bytes 1000000<br>A record whose payload exceeds the whole queue.buffering.max.kbytes is rejected through the emitter's error arms.<br>A producer whose last handle is gone is destroyed by one connector control job, which waits for a place rather than being refused; no Nervix key changes rust-rdkafka's 100 ms poll or 500 ms flush, and librdkafka then joins its threads, a broker thread still resolving a name included. |  |
| Stalled-peer checks | None: no client deadline key bounds a wait. |  |

### PULSAR TOPIC emit

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | PULSAR TOPIC | Compare `PULSAR TOPIC`: options, modes, headers, emit envelope/properties. Both directions use the same client configuration and quoted, case-preserving topic names. Topic creation follows the broker's namespace policy. SUBSCRIPTION and TYPE configure ingestion. An owned subscription's EARLIEST or LATEST position applies at creation. Existing subscriptions keep their cursors. Both directions can declare INSTANCES. Ingestion can assign readers by transport partition. The emitter writes its instance clause after its inputs. Emitters write TIMESTAMP and DELIVER AFTER. Ingestors select a received time with TIMESTAMP AT. Ingestion keeps all properties in wire order. Publication keeps the last value per exact property name. ACK publication waits for a broker receipt. NO ACK completes when the producer accepts the message. The emitter matches the two declared NotAllowedError reasons at the start of the broker's text. The client's maxMessageSize exceeded outcome carries no broker code. See the [Pulsar ingestor manual](ingestors.md#pulsar) and [Pulsar emitter manual](emitters.md#pulsar). |
| Reference | PULSAR client |  |
| Locator and validation rule | TOPIC 'orders' (pulsar_topic) |  |
| Modes (complete bodies after MODE) | NO ACK RETRY POLICY BACKOFF 1s MAX 30s<br>ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s |  |
| Options in statement order | No entity-specific options. |  |
| Headers | `write_header`; `last_wins`, exact names: one value per name, the last one written for it; the order of names is not declared; a name matches only a name spelled the same, letter case included |  |
| Connector events | None declared. |  |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |  |
| Body | ENCODE USING &lt;codec&gt; |  |
| BATCH | optional |  |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |  |
| Batch transformation required | no |  |
| Envelope | KEY 'record-key'<br>PARTITION FROM BRANCH<br>TIMESTAMP occurred_at<br>DELIVER AFTER 5s |  |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |  |
| External code (`error.external_code`) | Pulsar protocol ServerError: the name of the ServerError value the broker answered with; for example `NotAllowedError` |  |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |  |
| External outcomes | `AuthenticationError`: misconfigured<br>`AuthorizationError`: misconfigured<br>`TopicNotFound`: misconfigured<br>`NotAllowedError with text containing Exceed maximum message size`: record rejection<br>`NotAllowedError with text containing Exceeds max allowed delivery delay`: record rejection<br>`maxMessageSize exceeded`: record rejection |  |
| Buffers | `receive_frame` (not measured, owned by connection): the frame the broker is sending, held whole once its length is read: a message of up to max_message_size and 10 KiB of room for the frame's command and metadata: set by max_message_size plus 10240 bytes per frame; when exceeded, stops the instance using the client with a client error<br>`receipts` (holds no data in memory, owned by connector instance): receipts held under NO ACK: at most 100 receipts; when full, holds back what fills it<br>`send_queue` (not measured, owned by connection): messages the driver queues for its broker connection, shared by the producers on that connection: at most 100 messages per broker connection; when full, fails the publish for the host to retry<br>`unconfirmed_records` (holds no data in memory, owned by connector instance): records awaiting confirmation under ACK: set by ACK PARALLEL MAX; when full, holds back what fills it |  |
| Network waits | name resolution: unbounded<br>connection: driver default, 10 s per address<br>topic lookup, producer creation and receipts: driver default, the operation timeout: ACK TIMEOUT under ACK, 30 s under NO ACK |  |
| Driver limits | Messages above the broker's announced maximum are rejected.<br>A broker that announces a larger maximum message size than the client's max_message_size, 5 MiB when it announces none, is refused whenever a connection opens, and the instance using the client stops with a client error naming both sizes. |  |
| Stalled-peer checks | None: no client deadline key bounds a wait. |  |

### RABBITMQ QUEUE emit

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | RABBITMQ QUEUE | Compare `RABBITMQ QUEUE`: options, modes, emit envelope/properties. Consumption chooses automatic NO ACK or per-delivery acknowledgement with prefetch one under ACK SEQUENTIAL and MAX under ACK PARALLEL; prefetch is ingest-only and scoped to each instance. Queue publication uses the default exchange with the queue name as its routing key, and waits for a channel round trip under NO ACK or publisher confirms under ACK. PERSISTENT, MANDATORY, TIMESTAMP and PROPERTIES are emit-only; consumption reads the delivered envelope and properties through metadata. Both directions preserve quoted queue names and use sorted_by_name headers with exact names. |
| Reference | RABBITMQ client |  |
| Locator and validation rule | QUEUE 'orders' (rabbitmq_queue) |  |
| Modes (complete bodies after MODE) | NO ACK RETRY POLICY BACKOFF 1s MAX 30s ON LOST IN FLIGHT RESEND<br>ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s |  |
| Options in statement order | No entity-specific options. |  |
| Headers | `write_header`; `sorted_by_name`, exact names: one value per name, the last one written for it; names in ascending byte order; a name matches only a name spelled the same, letter case included |  |
| Connector events | None declared. |  |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |  |
| Body | ENCODE USING &lt;codec&gt; |  |
| BATCH | optional |  |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |  |
| Batch transformation required | no |  |
| Envelope | PERSISTENT<br>MANDATORY<br>TIMESTAMP occurred_at |  |
| PROPERTIES keys and exact types | content_type: STRING<br>content_encoding: STRING<br>message_id: STRING<br>correlation_id: STRING<br>reply_to: STRING<br>expiration: STRING<br>priority: U8<br>type: STRING<br>app_id: STRING<br>user_id: STRING |  |
| External code (`error.external_code`) | AMQP reply code: a decimal number, the reply code of the broker's basic.return, or of the channel or connection close; for example `312` |  |
| ON LOST IN FLIGHT | Required in `MODE NO ACK`, refused elsewhere; the transfer unit is the messages of one write whose channel was lost or whose round-trip answer missed its deadline, including a partly written message; actions `RESEND`, `ASSUME DELIVERED`, `FAIL`. |  |
| External outcomes | `311`: record rejection<br>`312`: record rejection<br>`403`: misconfigured<br>`404`: misconfigured<br>`text containing PRECONDITION_FAILED - message size`: record rejection |  |
| Buffers | `frame_buffers` (not measured, owned by connection): Lapin's receive and send buffers, each starting at 64 KiB and grown to hold one frame, up to the negotiated frame_max; frame_max is the smaller of the URI's frame_max query and the broker's (RabbitMQ's default is 131,072 bytes), and at most 16 MiB where the URI leaves it out: set by one frame_max each way, at least 64 KiB; when full, holds back what fills it<br>`send_queue` (not measured, owned by connection): the frames of each publish Lapin queues for the connection, its whole payload: set by the publishes awaiting confirmation; when full, holds back what fills it<br>`unconfirmed_publishes` (not measured, owned by connection): publishes awaiting confirmation: set by ACK PARALLEL MAX, 1 under ACK SEQUENTIAL; when full, holds back what fills it<br>`returned_messages` (not measured, owned by operation): messages the broker returns unrouted under MANDATORY, until the write that published them reads them: set by the messages of one write; when full, holds back what fills it |  |
| Network waits | connection: name resolution, address attempts, TLS, the AMQP handshake, channel open, confirm select and the queue check: `connect_timeout_ms`; 30s when omitted<br>a publish: unbounded<br>a confirmation under ACK: `ACK TIMEOUT`<br>the round trip that ends a publish under NO ACK: `timeout_ms`; unbounded when omitted |  |
| Driver limits | A frame above the negotiated frame_max ends the connection. |  |
| Stalled-peer checks | `STALLED PEER timeout_ms`<br>`STALLED PEER connect_timeout_ms` |  |

### RABBITMQ EXCHANGE emit

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | RABBITMQ EXCHANGE | Compare `RABBITMQ QUEUE`: locator, options, modes, emit envelope/properties. No ingestor consumes an exchange: provision its bindings and consume a bound queue with RABBITMQ QUEUE. ROUTING KEY and MANDATORY are emit-only: each record computes its routing key, and MANDATORY rejects an unroutable message instead of letting the broker drop it. Publication shares the queue emitter's modes, persistence, timestamp, properties and sorted_by_name headers with exact names; consumer prefetch belongs only to the queue ingestor. |
| Reference | RABBITMQ client |  |
| Locator and validation rule | EXCHANGE 'events' (rabbitmq_exchange) |  |
| Modes (complete bodies after MODE) | NO ACK RETRY POLICY BACKOFF 1s MAX 30s ON LOST IN FLIGHT RESEND<br>ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s |  |
| Options in statement order | `ROUTING KEY input.category` (expression); required |  |
| Headers | `write_header`; `sorted_by_name`, exact names: one value per name, the last one written for it; names in ascending byte order; a name matches only a name spelled the same, letter case included |  |
| Connector events | None declared. |  |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |  |
| Body | ENCODE USING &lt;codec&gt; |  |
| BATCH | optional |  |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |  |
| Batch transformation required | no |  |
| Envelope | PERSISTENT<br>MANDATORY<br>TIMESTAMP occurred_at |  |
| PROPERTIES keys and exact types | content_type: STRING<br>content_encoding: STRING<br>message_id: STRING<br>correlation_id: STRING<br>reply_to: STRING<br>expiration: STRING<br>priority: U8<br>type: STRING<br>app_id: STRING<br>user_id: STRING |  |
| External code (`error.external_code`) | AMQP reply code: a decimal number, the reply code of the broker's basic.return, or of the channel or connection close; for example `312` |  |
| ON LOST IN FLIGHT | Required in `MODE NO ACK`, refused elsewhere; the transfer unit is the messages of one write whose channel was lost or whose round-trip answer missed its deadline, including a partly written message; actions `RESEND`, `ASSUME DELIVERED`, `FAIL`. |  |
| External outcomes | `311`: record rejection<br>`312`: record rejection<br>`403`: misconfigured<br>`404`: misconfigured<br>`text containing PRECONDITION_FAILED - message size`: record rejection |  |
| Buffers | `frame_buffers` (not measured, owned by connection): Lapin's receive and send buffers, each starting at 64 KiB and grown to hold one frame, up to the negotiated frame_max; frame_max is the smaller of the URI's frame_max query and the broker's (RabbitMQ's default is 131,072 bytes), and at most 16 MiB where the URI leaves it out: set by one frame_max each way, at least 64 KiB; when full, holds back what fills it<br>`send_queue` (not measured, owned by connection): the frames of each publish Lapin queues for the connection, its whole payload: set by the publishes awaiting confirmation; when full, holds back what fills it<br>`unconfirmed_publishes` (not measured, owned by connection): publishes awaiting confirmation: set by ACK PARALLEL MAX, 1 under ACK SEQUENTIAL; when full, holds back what fills it<br>`returned_messages` (not measured, owned by operation): messages the broker returns unrouted under MANDATORY, until the write that published them reads them: set by the messages of one write; when full, holds back what fills it |  |
| Network waits | connection: name resolution, address attempts, TLS, the AMQP handshake, channel open, confirm select and the exchange check: `connect_timeout_ms`; 30s when omitted<br>a publish: unbounded<br>a confirmation under ACK: `ACK TIMEOUT`<br>the round trip that ends a publish under NO ACK: `timeout_ms`; unbounded when omitted |  |
| Driver limits | A frame above the negotiated frame_max ends the connection.<br>A routing key longer than the 255 bytes an AMQP short string carries is not sent; its record is rejected. |  |
| Stalled-peer checks | `STALLED PEER timeout_ms`<br>`STALLED PEER connect_timeout_ms` |  |

### REDIS PUBSUB emit

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | REDIS PUBSUB | Compare `REDIS PUBSUB`: locator, modes. Redis Pub/Sub carries a channel and a payload, and for a pattern subscription the pattern that matched, but no headers. A subscription has no acknowledgement; PUBLISH answers with a subscriber count rather than a delivery receipt. An ingestor subscribes to a quoted channel or channel pattern and an emitter publishes to a quoted channel, each case-preserving. |
| Reference | REDIS client |  |
| Locator and validation rule | CHANNEL 'orders' (redis_channel) |  |
| Modes (complete bodies after MODE) | NO ACK RETRY POLICY BACKOFF 1s MAX 30s |  |
| Options in statement order | No entity-specific options. |  |
| Headers | Not offered: Redis Pub/Sub carries a channel and a payload, and for a pattern subscription the pattern that matched, but no headers. A subscription has no acknowledgement; PUBLISH answers with a subscriber count rather than a delivery receipt. An ingestor subscribes to a quoted channel or channel pattern and an emitter publishes to a quoted channel, each case-preserving. |  |
| Connector events | `published_without_subscribers` |  |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |  |
| Body | ENCODE USING &lt;codec&gt; |  |
| BATCH | optional |  |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |  |
| Batch transformation required | no |  |
| Envelope | Not offered: This implementation maps payloads; it declares no additional per-record envelope clauses for this entity. |  |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |  |
| External code (`error.external_code`) | Redis error prefix: the upper-case word the server's error reply begins with; for example `ERR` |  |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |  |
| External outcomes | `NOAUTH`: misconfigured<br>`WRONGPASS`: misconfigured<br>`NOPERM`: misconfigured<br>`text containing called without any password configured for the default user`: misconfigured<br>`text containing client sent auth, but no password is set`: misconfigured<br>`text containing protocol error: invalid bulk length`: record rejection<br>`text containing string exceeds maximum allowed size`: record rejection |  |
| Buffers | `connection_pool` (not measured, owned by client pool): connections the command pool holds: set by POOL SIZE MAX; when full, holds back what fills it |  |
| Network waits | room in the command pool: unbounded<br>opening or testing a command connection after a pool place is granted: PING, name resolution, connection, TLS and Redis setup: `connect_timeout_ms`; 30s when omitted<br>the answer to the checkout's PING and to the PUBLISH: `timeout_ms`; 500ms when omitted |  |
| Driver limits | A payload above the server's proto-max-bulk-len is rejected, and Redis then closes the connection that sent it.<br>The pool tries again to open a connection that failed, after 400 ms and then twice as long each time, at most half of connect_timeout_ms, and stops at the first failure after connect_timeout_ms has passed since its first try. A publish whose checkout ends without a connection fails, and RETRY POLICY decides the next attempt. |  |
| Stalled-peer checks | `STALLED PEER timeout_ms`<br>`STALLED PEER connect_timeout_ms` |  |

### MQTT TOPIC emit

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | MQTT TOPIC | Compare `MQTT TOPIC`: locator, options, modes, emit envelope/properties. Both directions declare QOS 0, 1 or 2 independently of MODE. Consumption alone declares SESSION: NO ACK accepts every session/QoS pairing, while ACK SEQUENTIAL, ACK PARALLEL and SUSPEND require SESSION PERSISTENT with QOS 1 or 2. Every ingestor joins a Nervix-managed shared subscription, so its broker must support shared subscriptions. Publication pairs QOS 0 with NO ACK and QOS 1 or 2 with an ACK mode; its clean or persistent session follows QoS without a SESSION clause. Consumption reads the delivered packet's metadata and ordered, repeated user properties; publication writes RETAIN, exact MQTT 5 publish properties and ordered, repeated user properties. Both directions keep the written case of topic names. |
| Reference | MQTT client |  |
| Locator and validation rule | TOPIC 'devices/Orders' (mqtt_topic) |  |
| Modes (complete bodies after MODE) | NO ACK RETRY POLICY BACKOFF 1s MAX 30s (requires QOS 0)<br>ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s (requires QOS 1 or 2) |  |
| Options in statement order | `QOS 0` (keyword choice); `QOS 1` (keyword choice); `QOS 2` (keyword choice); required |  |
| Headers | `write_header`; `ordered_repeats`, exact names: every header in the order it was written; a repeated name keeps each of its values in its place; a name matches only a name spelled the same, letter case included |  |
| Connector events | None declared. |  |
| Instancing | single: publish through one client identifier |  |
| Body | ENCODE USING &lt;codec&gt; |  |
| BATCH | optional |  |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |  |
| Batch transformation required | no |  |
| Envelope | RETAIN |  |
| PROPERTIES keys and exact types | content_type: STRING<br>message_expiry: U32<br>response_topic: STRING<br>correlation_data: BYTES |  |
| External code (`error.external_code`) | MQTT 5 reason code: a decimal number, the reason code byte of the broker's PUBACK, PUBREC or PUBCOMP; for example `135` |  |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |  |
| External outcomes | `CONNACK ProtocolError`: misconfigured<br>`CONNACK UnsupportedProtocolVersion`: misconfigured<br>`CONNACK ClientIdentifierNotValid`: misconfigured<br>`CONNACK BadUserNamePassword`: misconfigured<br>`CONNACK NotAuthorized`: misconfigured<br>`CONNACK ServerUnavailable`: transient<br>`CONNACK ServerBusy`: transient<br>`CONNACK Banned`: misconfigured<br>`CONNACK BadAuthenticationMethod`: misconfigured<br>`CONNACK QuotaExceeded`: transient<br>`CONNACK ConnectionRateExceeded`: transient<br>`135`: misconfigured<br>`144`: record rejection<br>`151`: transient<br>`153`: record rejection<br>`SessionReset`: transient<br>`RequestChannelFull`: transient |  |
| Buffers | `publish_queue` (not measured, owned by connection): publishes queued for the driver: set by 1 under NO ACK and ACK SEQUENTIAL, ACK PARALLEL MAX under ACK PARALLEL; when full, fails the publish for the host to retry<br>`unanswered_publishes` (not measured, owned by connection): QOS 1 and 2 publishes the driver keeps, whole, until the broker answers them, also after ACK TIMEOUT ended the emitter's wait: driver default, the broker's Receive Maximum, at most 65,535 publishes; when full, holds back what fills it<br>`receive_packet` (not measured, owned by connection): each packet the broker sends the emitter, decoded whole: an acknowledgement, ping or disconnect, within the Maximum Packet Size its CONNECT advertises: at most 10240 bytes; when full, its peer, told this capacity, discards what does not fit instead of sending it |  |
| Network waits | connection: name resolution, TCP, TLS and CONNECT: driver default, 5 s<br>answers to QOS 1 and 2 publishes: `ACK TIMEOUT`<br>writes to the connection: unbounded<br>a silent connection: client key `keep_alive_ms`; two intervals of it, pinging after the first, or of the broker's Server Keep Alive; 60 s when omitted |  |
| Driver limits | Packets above the broker's maximum packet size are rejected.<br>QOS 0 connects a clean session; QOS 1 and 2 connect a persistent one with the maximum Session Expiry Interval, and SESSION is not an emitter option: a publisher without acknowledgement needs no session, and an acknowledged one always keeps it.<br>At QOS 1 and 2 the client sends again by itself, after each reconnect whose CONNACK resumes its session, every publish the broker has not acknowledged, and at QOS 2 the PUBREL of every publish the broker answered with PUBREC. A CONNACK that resumes no session makes it fail them instead, for RETRY POLICY to retry their records. At QOS 0 it sends nothing again.<br>The client keeps a QOS 1 or 2 publish until the broker answers it, also after ACK TIMEOUT has ended the emitter's wait, so the broker can receive that record twice: the kept publish, answered late or sent again, and the new publish RETRY POLICY sends. At QOS 1 the broker also delivers again a publish it acknowledged when the connection lost that PUBACK; at QOS 2 the broker delivers a publish sent again under its packet identifier once.<br>A new client is refused while the broker keeps a session under its identity, since it holds no state to resume it with. |  |
| Stalled-peer checks | None: no client deadline key bounds a wait. |  |

### NATS SUBJECT emit

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | NATS SUBJECT | Compare `NATS SUBJECT`, `NATS STREAM`: locator, options, modes, emit envelope/properties. Core NATS on both sides. A subject ingestor joins a queue group, so the server hands each message to one of its members, and reads in NO ACK with no position to resume from; QUEUE GROUP and INSTANCES are ingest-only. A subject emitter publishes in NO ACK and completes once its client has flushed the write, without a server answer; REPLY TO is emit-only. JetStream is the NATS STREAM entity on each side: a stream also stores a Core publication to one of its subjects, and a subscription also receives a JetStream publication to its subject. Both directions use quoted, case-preserving subjects; publication subjects exclude subscription wildcards. |
| Reference | NATS client |  |
| Locator and validation rule | SUBJECT 'orders.Created' (nats_publish_subject) |  |
| Modes (complete bodies after MODE) | NO ACK RETRY POLICY BACKOFF 1s MAX 30s ON LOST IN FLIGHT RESEND |  |
| Options in statement order | No entity-specific options. |  |
| Headers | `write_header`; `ordered_repeats`, exact names: every header in the order it was written; a repeated name keeps each of its values in its place; a name matches only a name spelled the same, letter case included |  |
| Connector events | None declared. |  |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |  |
| Body | ENCODE USING &lt;codec&gt; |  |
| BATCH | optional |  |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |  |
| Batch transformation required | no |  |
| Envelope | REPLY TO reply_queue |  |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |  |
| External code (`error.external_code`) | Not offered: Core NATS answers no publish with a code: the server's notice that it refused a publish carries text only, and a record the client refuses itself carries no code. |  |
| ON LOST IN FLIGHT | Required in `MODE NO ACK`, refused elsewhere; the transfer unit is the records one Core NATS write handed to its client before its connection changed or its timeout_ms expired, with no completed flush; actions `RESEND`, `ASSUME DELIVERED`, `FAIL`. |  |
| External outcomes | `Authorization Violation`: misconfigured<br>`text containing Permissions Violation for Publish to`: misconfigured<br>`max_payload exceeded`: record rejection |  |
| Buffers | `receive_frame` (not measured, owned by connection): one incoming NATS protocol frame, including its line, headers and terminators: set by max_message_size per frame; when exceeded, stops the instance using the client with a client error<br>`command_queue` (not measured, owned by connection): commands queued for the connection: driver default, 2048 commands; when full, holds back what fills it |  |
| Network waits | name resolution: unbounded<br>connection: driver default, 5 s per address<br>a core publish and its flush to the client's socket, not a server round trip: `timeout_ms`; unbounded when omitted |  |
| Driver limits | Messages above the server's max_payload are rejected.<br>A server that announces a larger max_payload than the client's max_message_size, when a connection opens or later on an open connection, is refused, and the instance using the client stops with a client error naming both sizes. |  |
| Stalled-peer checks | `STALLED PEER timeout_ms` |  |

### NATS STREAM emit

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | NATS STREAM | Compare `NATS SUBJECT`, `NATS STREAM`: locator, options, modes, emit envelope/properties. JetStream on both sides. A stream ingestor reads an operator-provisioned stream through a durable pull consumer, which keeps the position, and settles each delivery with an acknowledgement or negative acknowledgement the server answers; CONSUMER is ingest-only. A stream emitter publishes to one literal subject its operator-provisioned stream captures, names that stream in each message's expected-stream header and waits for the PubAck that says the stream stored it; SUBJECT and MESSAGE ID are emit-only. Core NATS is the NATS SUBJECT entity on each side: a stream ingestor also reads what a subject emitter published to one of the stream's subjects, and a subject ingestor also receives what a stream emitter publishes to its subject. |
| Reference | NATS client |  |
| Locator and validation rule | STREAM 'orders' (nats_stream) |  |
| Modes (complete bodies after MODE) | ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 1s MAX 30s |  |
| Options in statement order | `SUBJECT 'orders.created'` (string literal checked by nats_publish_subject); required |  |
| Headers | `write_header`; `ordered_repeats`, exact names: every header in the order it was written; a repeated name keeps each of its values in its place; a name matches only a name spelled the same, letter case included |  |
| Connector events | None declared. |  |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |  |
| Body | ENCODE USING &lt;codec&gt; |  |
| BATCH | optional |  |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |  |
| Batch transformation required | no |  |
| Envelope | MESSAGE ID id |  |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; its MESSAGE ID envelope and written headers travel with the payload. |  |
| External code (`error.external_code`) | JetStream API error code: a decimal number, the err_code of the server's JetStream error; for example `10060` |  |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |  |
| External outcomes | `Authorization Violation`: misconfigured<br>`text containing Permissions Violation for Publish to`: misconfigured<br>`text containing Permissions Violation for Subscription to`: misconfigured<br>`10059`: misconfigured<br>`no responders`: misconfigured<br>`10060`: misconfigured<br>`10054`: record rejection<br>`max_payload exceeded`: record rejection |  |
| Buffers | `receive_frame` (not measured, owned by connection): one incoming NATS protocol frame, including its line, headers and terminators: set by max_message_size per frame; when exceeded, stops the instance using the client with a client error<br>`command_queue` (not measured, owned by connection): commands queued for the connection: driver default, 2048 commands; when full, holds back what fills it<br>`unsettled_answers` (holds no data in memory, owned by connection): PubAck answers awaiting settlement: set by ACK PARALLEL MAX, 1 under ACK SEQUENTIAL; when full, holds back what fills it |  |
| Network waits | name resolution: unbounded<br>connection: driver default, 5 s per address<br>the stream lookup: `ACK TIMEOUT`<br>a JetStream acknowledgement: `ACK TIMEOUT` |  |
| Driver limits | Messages above the server's max_payload are rejected.<br>A server that announces a larger max_payload than the client's max_message_size, when a connection opens or later on an open connection, is refused, and the instance using the client stops with a client error naming both sizes. |  |
| Stalled-peer checks | None: no client deadline key bounds a wait. |  |

### ZEROMQ PUSH emit

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | ZEROMQ PUSH | Compare `ZEROMQ PULL`: modes. The PULL listener receives payload frames and the PUSH socket sends them; neither has a broker acknowledgement or header map. |
| Reference | ZEROMQ client |  |
| Locator and validation rule | Not offered: The configured client owns the transport address; no separate external entity name is written in this body. |  |
| Modes (complete bodies after MODE) | NO ACK RETRY POLICY BACKOFF 1s MAX 30s |  |
| Options in statement order | No entity-specific options. |  |
| Headers | Not offered: The PULL listener receives payload frames and the PUSH socket sends them; neither has a broker acknowledgement or header map. |  |
| Connector events | None declared. |  |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |  |
| Body | ENCODE USING &lt;codec&gt; |  |
| BATCH | optional |  |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |  |
| Batch transformation required | no |  |
| Envelope | Not offered: The PUSH socket sends one payload frame. Multipart envelopes and additional per-record envelope clauses are not offered. |  |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |  |
| External code (`error.external_code`) | Not offered: A PUSH socket hands frames to its peer without any answer, so nothing refuses a record with a code. |  |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |  |
| External outcomes | none: the peer answers nothing; every failed send or receive is transient, no answer rejects a record or reports a misconfiguration, and no external entity is verified |  |
| Buffers | `outgoing_message` (not measured, owned by connection): the message being sent to a peer: the record's own payload, which the driver writes without copying, and its frame headers; each send waits until the driver has written it: at most 1 message; when full, holds back what fills it<br>`connections` (holds no data in memory, owned by connector instance): connections a listening socket holds from the peers that connect to it, each counted from its accept, handshake included, until it closes; one beyond the ceiling is accepted and closed at once, and one that has not completed its handshake within handshake_timeout_ms is closed then: set by max_connections; when full, immediately refuses the request for its sender to retry<br>`ready_command` (not measured, owned by connection): the READY command a peer sends in its handshake, per connection, across at most max_connections connections of a listening socket or the one connection of a connecting socket: set by max_message_size per frame; when exceeded, closes only that peer's session<br>`ping_command` (not measured, owned by connection): a PING command a peer sends for its heartbeats once its handshake is done, per connection, which the driver skips without answering; a frame that cannot be a PING closes that peer's connection from its first bytes: at most 32 bytes; when exceeded, closes only that peer's session |  |
| Network waits | connecting and the ZMTP handshake of a connecting socket: `connect_timeout_ms`; 30s when omitted<br>the ZMTP handshake of a peer a listening socket accepted: `handshake_timeout_ms`; required<br>accepting again after an accept failed for a reason of the listening socket's own, such as running out of file descriptors: node setting `--listener-accept-retry-delay`; at the bound, accepts again<br>a send: `timeout_ms`; unbounded when omitted |  |
| Driver limits | The driver sends no heartbeat and answers none: it skips the PING commands a peer sends, so a peer with heartbeats on closes its connection when no record reaches it within its heartbeat timeout after a PING.<br>Within `connect_timeout_ms` the driver retries a refused connection by itself, with no setting to turn it off: about 1.4 s after the first refusal, then at most about 5.4 s apart. Any other failure to connect ends the attempt. |  |
| Stalled-peer checks | `STALLED PEER timeout_ms`<br>`STALLED PEER connect_timeout_ms`<br>`STALLED PEER handshake_timeout_ms` |  |

### SQS QUEUE emit

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | SQS QUEUE | Compare `SQS QUEUE`: options, modes, headers, emit envelope/properties. Receiving hides each message for the queue's visibility timeout, deletes it once it is acknowledged and makes it visible again at once when it is rejected; ACK PARALLEL MAX gathers up to ten messages from each receive and deletes them in batches, and this parallel receive is ingest-only. Publishing chooses its request shape with SEND SINGLE or SEND BATCH, which is emit-only, may declare a FIFO GROUP, and sets a per-message DELAY or DEDUPLICATION ID. Both directions treat message attributes as headers: an ingestor reads each value as text, while an emitter writes typed String, Number and Binary values. Both use the same quoted, case-preserving SQS queue names, including the .fifo suffix. |
| Reference | SQS client |  |
| Locator and validation rule | QUEUE 'orders' (sqs_queue) |  |
| Modes (complete bodies after MODE) | ACK RETRY POLICY BACKOFF 1s MAX 30s |  |
| Options in statement order | `FIFO GROUP branch.tenant` (expression); optional; omitted when unset<br>`SEND SINGLE` (keyword choice); `SEND BATCH` (keyword choice); required |  |
| Headers | `write_header`; `last_wins`, exact names; STRING as String; U8, I8, U16, I16, U32, I32, U64, I64 as Number; BYTES as Binary: one value per name, the last one written for it; the order of names is not declared; a name matches only a name spelled the same, letter case included; a value's exact type decides the type it travels as |  |
| Connector events | None declared. |  |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |  |
| Body | ENCODE USING &lt;codec&gt; |  |
| BATCH | optional |  |
| Protocol batch maximum | 1MiB |  |
| Batch transformation required | no |  |
| Envelope | DELAY 5s<br>DEDUPLICATION ID id |  |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |  |
| External code (`error.external_code`) | queue service error code: the error code the queue service names a refused entry or a failed request with; for example `InvalidMessageContents` |  |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |  |
| External outcomes | `InvalidParameterValue with text containing deduplication`: transient<br>`InvalidMessageContents`: record rejection<br>`MessageTooLong`: record rejection<br>`InvalidParameterValue with text containing message body`: record rejection<br>`InvalidParameterValue with text containing message attribute`: record rejection<br>`InvalidParameterValue with text containing messagegroupid`: record rejection<br>`InvalidParameterValue with text containing message group id`: record rejection<br>`AccessDenied`: misconfigured<br>`AccessDeniedException`: misconfigured<br>`AWS.SimpleQueueService.NonExistentQueue`: misconfigured<br>`QueueDoesNotExist`: misconfigured<br>`KMS.AccessDeniedException`: misconfigured<br>`KmsAccessDenied`: misconfigured<br>`KMS.DisabledException`: misconfigured<br>`KmsDisabled`: misconfigured<br>`KMS.InvalidKeyUsageException`: misconfigured<br>`KmsInvalidKeyUsage`: misconfigured<br>`KMS.NotFoundException`: misconfigured<br>`KmsNotFound`: misconfigured<br>`KMS.OptInRequired`: misconfigured<br>`KmsOptInRequired`: misconfigured<br>`InvalidSecurity`: misconfigured<br>`InvalidClientTokenId`: misconfigured<br>`SignatureDoesNotMatch`: misconfigured<br>`UnrecognizedClientException`: misconfigured<br>`MissingAuthenticationToken`: misconfigured<br>`IncompleteSignature`: misconfigured<br>`ExpiredToken`: misconfigured<br>`RequestThrottled`: transient<br>`KMS.ThrottlingException`: transient<br>`KmsThrottled`: transient<br>`KMS.InvalidStateException`: transient<br>`KmsInvalidState`: transient<br>`RequestExpired`: transient |  |
| Buffers | `send_request` (not measured, owned by operation): the request being sent: the SDK's copies of the records it carries, and the same records serialized: at most 10 records per request, within the limit at most 1048576 bytes; when full, holds back what fills it |  |
| Network waits | connection: name resolution, TCP and TLS: driver default, 3.1 s<br>the queue URL lookup at start and a send: `timeout_ms`; unbounded when omitted |  |
| Driver limits | A batch request holds at most 10 entries and 1 MiB; a record above 1 MiB is rejected. |  |
| Stalled-peer checks | `STALLED PEER timeout_ms` |  |

### SENTRY EVENT emit

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | SENTRY EVENT | No ingest entity is declared. The Sentry envelope API accepts one encoded event per request; this connector declares no event-reading ingestor. |
| Reference | SENTRY client |  |
| Locator and validation rule | Not offered: The configured client owns the transport address; no separate external entity name is written in this body. |  |
| Modes (complete bodies after MODE) | ACK RETRY POLICY BACKOFF 1s MAX 30s |  |
| Options in statement order | `PLATFORM 'python'` (string literal); optional; default other |  |
| Headers | Not offered: An event is encoded inside its Sentry envelope; arbitrary per-event HTTP header writes are not supported. |  |
| Connector events | None declared. |  |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |  |
| Body | ENCODE USING &lt;codec&gt; |  |
| BATCH | optional |  |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |  |
| Batch transformation required | yes |  |
| Envelope | Not offered: This implementation maps payloads; it declares no additional per-record envelope clauses for this entity. |  |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |  |
| External code (`error.external_code`) | HTTP status code: three decimal digits; for example `400` |  |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |  |
| External outcomes | `400`: record rejection<br>`413`: record rejection<br>`422`: record rejection<br>`401`: misconfigured<br>`403`: misconfigured<br>`404`: misconfigured<br>`429`: transient |  |
| Buffers | `response_window` (not measured, owned by operation): response data HTTP/2 flow control admits before the client reads it: http2_stream_window_bytes of each response, within http2_connection_window_bytes of its connection: set by http2_stream_window_bytes, 2097152 bytes when omitted, within the limit set by http2_connection_window_bytes, 5242880 bytes when omitted; when full, holds back what fills it |  |
| Network waits | a request: name resolution, connection, TLS and the response headers: `timeout_ms`; required |  |
| Driver limits | An event above 1,000,000 bytes is rejected. |  |
| Stalled-peer checks | `STALLED PEER timeout_ms` |  |

### SYSLOG COLLECTOR emit

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | SYSLOG COLLECTOR | Compare `SYSLOG LISTENER`: modes. A listener admits UDP datagrams or framed TCP/TLS input and exposes its peer socket address, IP without its port, transport and optional verified TLS client subject; a collector writes encoded syslog records. Syslog fields belong to the wire schema rather than a transport header map. |
| Reference | SYSLOG client |  |
| Locator and validation rule | Not offered: The configured client owns the transport address; no separate external entity name is written in this body. |  |
| Modes (complete bodies after MODE) | NO ACK RETRY POLICY BACKOFF 1s MAX 30s |  |
| Options in statement order | No entity-specific options. |  |
| Headers | Not offered: A listener admits UDP datagrams or framed TCP/TLS input and exposes its peer socket address, IP without its port, transport and optional verified TLS client subject; a collector writes encoded syslog records. Syslog fields belong to the wire schema rather than a transport header map. |  |
| Connector events | None declared. |  |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |  |
| Body | ENCODE USING &lt;codec&gt; |  |
| BATCH | optional |  |
| Protocol batch maximum | A batch is written as one frame within the frame limits below; general BATCH limits still apply. |  |
| Frame limits | udp: one datagram carries at most 65507 payload bytes<br>tcp and tls with octet-counting framing: an octet count has at most 10 digits, so a frame carries at most 9999999999 payload bytes<br>tcp with non-transparent framing: a payload cannot contain `\n`, which ends each frame |  |
| Batch transformation required | no |  |
| Envelope | Not offered: This implementation maps payloads; it declares no additional per-record envelope clauses for this entity. |  |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |  |
| External code (`error.external_code`) | Not offered: A syslog collector answers no record, so nothing refuses one with a code. |  |
| ON LOST IN FLIGHT | Required in `MODE NO ACK` over a client whose `protocol` is `tcp` or `tls`, refused elsewhere; the transfer unit is the frames of the current batch written on the broken connection, a partly written frame included; actions `RESEND`, `ASSUME DELIVERED`, `FAIL`. |  |
| External outcomes | none: the peer answers nothing; every failed send or receive is transient, no answer rejects a record or reports a misconfiguration, and no external entity is verified |  |
| Buffers | The connector holds no buffer between its transport and the host. |  |
| Network waits | connection: name resolution, address attempts and TLS: `connect_timeout_ms`; 30s when omitted<br>writing and flushing a frame: `timeout_ms`; unbounded when omitted |  |
| Driver limits | None declared. |  |
| Stalled-peer checks | `STALLED PEER timeout_ms`<br>`STALLED PEER connect_timeout_ms` |  |

### PROMETHEUS EXPOSITION emit

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | PROMETHEUS EXPOSITION | Compare `PROMETHEUS QUERY`: options, modes, reference. PROMETHEUS EXPOSITION exposes counter, gauge, and histogram families on a domain PROMETHEUS ENDPOINT for scraping; PROMETHEUS QUERY polls an external Prometheus HTTP query API. |
| Reference | PROMETHEUS endpoint |  |
| Locator and validation rule | Not offered: The referenced PROMETHEUS ENDPOINT owns the host and path scraped by Prometheus, and METRIC names the exposed metric family; this body has no separate external-name locator. |  |
| Modes (complete bodies after MODE) | None (no MODE clause) |  |
| Options in statement order | `METRIC 'orders_total' HELP 'Completed orders' COUNTER` (composed clause); `METRIC 'queue_depth' HELP 'Queue depth' GAUGE` (composed clause); `METRIC 'latency_seconds' HELP 'Request latency' HISTOGRAM BUCKETS (0.005, 0.01, 0.025, 0.05, 0.1, 0.25, 0.5, 1, 2.5, 5, 10)` (composed clause); required<br>`MAX SERIES 10000` (positive count); required<br>`LABELS {'region' = region}` (named expressions); optional; omitted when unset |  |
| Headers | Not offered: Exposition metrics carry labeled numeric samples in Prometheus text format on a domain PROMETHEUS ENDPOINT; transport headers are not a per-record mapping. |  |
| Connector events | None declared. |  |
| Instancing | single: expose one metric family per emitter |  |
| Body | VALUES { &lt;field&gt; = &lt;expression&gt;, ... } |  |
| BATCH | unavailable: update in-memory exposition series directly |  |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |  |
| Batch transformation required | no |  |
| Envelope | Not offered: This implementation updates in-memory Prometheus series directly from VALUES and LABELS; it declares no per-record envelope clauses. |  |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; metric values and labels are declared in VALUES and LABELS. |  |
| External code (`error.external_code`) | Not offered: Rows are validated and applied in memory to the endpoint's Prometheus registry; no external service answers with a code. |  |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |  |
| External outcomes | none: the peer answers nothing; every failed send or receive is transient, no answer rejects a record or reports a misconfiguration, and no external entity is verified |  |
| Buffers | `exposed_series` (not measured, owned by connector instance): the series held for exposition (for histograms, MAX SERIES × (buckets + 3) samples): set by MAX SERIES; when full, rejects a row that would create a new series under the emitter's message-error policy; existing series keep updating |  |
| Network waits | The connector waits on no network peer of its own. |  |
| Driver limits | None declared. |  |
| Stalled-peer checks | None: no client deadline key bounds a wait. |  |

### OTEL LOGS emit

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | OTEL LOGS | No ingest entity is declared. The OTLP export API accepts typed logs, traces or metrics with value, attribute and resource mappings. This connector declares no OTLP receiver. On HTTP `413`, Nervix rejects a one-record request and keeps a request with several records for retry as a misconfiguration. See [OTEL export outcomes](emitters.md#otel-export-outcomes). |
| Reference | OTEL client |  |
| Locator and validation rule | Not offered: The configured client owns the transport address; no separate external entity name is written in this body. |  |
| Modes (complete bodies after MODE) | ACK RETRY POLICY BACKOFF 1s MAX 30s |  |
| Options in statement order | `ATTRIBUTES {'tenant' = 'eu'}` (named expressions); optional; omitted when unset<br>`RESOURCE {'service.name' = 'nervix'}` (named expressions); optional; omitted when unset<br>`SCOPE 'nervix' VERSION '1.0'` (composed clause); optional; omitted when unset |  |
| Headers | Not offered: The protocol writes structured values or rows; transport headers are not a per-record mapping in this entity. |  |
| Connector events | None declared. |  |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |  |
| Body | VALUES { &lt;field&gt; = &lt;expression&gt;, ... } |  |
| BATCH | required |  |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |  |
| Batch transformation required | no |  |
| Envelope | Not offered: This implementation maps payloads; it declares no additional per-record envelope clauses for this entity. |  |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |  |
| External code (`error.external_code`) | OTLP transport status code: the three-digit HTTP status under the http/protobuf protocol, or the decimal gRPC status code under grpc; for example `400` |  |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |  |
| External outcomes | `400`: record rejection<br>`413`: record rejection<br>`401`: misconfigured<br>`403`: misconfigured<br>`404`: misconfigured<br>`429`: transient<br>`3`: record rejection<br>`16`: misconfigured<br>`7`: misconfigured<br>`5`: misconfigured<br>`12`: misconfigured<br>`1`: transient<br>`4`: transient<br>`8`: transient<br>`10`: transient<br>`11`: transient<br>`14`: transient<br>`15`: transient |  |
| Buffers | `export_request` (measured by itself, owned by connector instance): encoded requests waiting to be sent and the one being sent. BATCH MAX SIZE bounds each request before compression: set by BATCH MAX SIZE for one request; when full, holds back what fills it<br>`response_window` (not measured, owned by operation): response data HTTP/2 flow control admits before the client reads it: http2_stream_window_bytes of each response, within http2_connection_window_bytes of its connection: set by http2_stream_window_bytes, 2097152 bytes when omitted, within the limit set by http2_connection_window_bytes, 5242880 bytes when omitted; when full, holds back what fills it<br>`export_response` (measured by itself, owned by operation): an OTLP/HTTP Export response, read as it arrives, including after decompression: at most 4194304 bytes; when exceeded, reports the export's records as unavailable without resending them<br>`grpc_response` (not measured, owned by operation): a decoded OTLP/gRPC Export response, including after decompression: at most 4194304 bytes; when exceeded, reports the export's records as unavailable without resending them |  |
| Network waits | an export: name resolution, connection, TLS and the response: `timeout_ms`; required |  |
| Driver limits | gRPC responses above 4 MiB fail the export without a collector status or automatic resend. |  |
| Stalled-peer checks | `STALLED PEER timeout_ms` |  |
| VALUES fields, exact types and constraints | LOGS `time`: DATETIME; required; not before the Unix epoch<br>LOGS `severity_text`: STRING; optional; no additional value constraint<br>LOGS `severity_number`: I32; optional; 0..=24<br>LOGS `body`: STRING; required; no additional value constraint<br>LOGS `trace_id`: STRING; optional; 32 hexadecimal characters; not all zero<br>LOGS `span_id`: STRING; optional; 16 hexadecimal characters; not all zero |  |
| ATTRIBUTES values | a string, boolean, number, datetime or an ARRAY or VEC of those; DATETIME becomes RFC 3339 text; ARRAY and VEC may nest; NULL attributes are omitted; BYTES and maps are refused |  |
| RESOURCE values | a literal string, boolean, I64, F64, null or ARRAY; literal expressions only, including nested literal arrays; one resource for the emitter |  |
| Unsupported OTLP features and reasons | exponential histograms and summaries: METRIC declares only GAUGE, SUM and explicit HISTOGRAM<br>per-record resource and scope: RESOURCE is literal-only and SCOPE is fixed for the emitter<br>span events and links: the closed span VALUES table has no event or link mapping<br>trace_state: the closed span VALUES table does not map trace state<br>log event_name and flags: the closed log VALUES table maps neither field<br>exemplars: metric points expose values and attributes without exemplar mappings<br>non-string log bodies: the log body field requires STRING<br>bytes_value and map attributes: attributes admit scalars and nested ARRAY or VEC values; BYTES and maps are unavailable<br>scope attributes: SCOPE declares only a name and optional version<br>OTLP/JSON: the client declares only grpc and http/protobuf |  |

### OTEL TRACES emit

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | OTEL TRACES | No ingest entity is declared. The OTLP export API accepts typed logs, traces or metrics with value, attribute and resource mappings. This connector declares no OTLP receiver. On HTTP `413`, Nervix rejects a one-record request and keeps a request with several records for retry as a misconfiguration. See [OTEL export outcomes](emitters.md#otel-export-outcomes). |
| Reference | OTEL client |  |
| Locator and validation rule | Not offered: The configured client owns the transport address; no separate external entity name is written in this body. |  |
| Modes (complete bodies after MODE) | ACK RETRY POLICY BACKOFF 1s MAX 30s |  |
| Options in statement order | `ATTRIBUTES {'tenant' = 'eu'}` (named expressions); optional; omitted when unset<br>`RESOURCE {'service.name' = 'nervix'}` (named expressions); optional; omitted when unset<br>`SCOPE 'nervix' VERSION '1.0'` (composed clause); optional; omitted when unset |  |
| Headers | Not offered: The protocol writes structured values or rows; transport headers are not a per-record mapping in this entity. |  |
| Connector events | None declared. |  |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |  |
| Body | VALUES { &lt;field&gt; = &lt;expression&gt;, ... } |  |
| BATCH | required |  |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |  |
| Batch transformation required | no |  |
| Envelope | Not offered: This implementation maps payloads; it declares no additional per-record envelope clauses for this entity. |  |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |  |
| External code (`error.external_code`) | OTLP transport status code: the three-digit HTTP status under the http/protobuf protocol, or the decimal gRPC status code under grpc; for example `400` |  |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |  |
| External outcomes | `400`: record rejection<br>`413`: record rejection<br>`401`: misconfigured<br>`403`: misconfigured<br>`404`: misconfigured<br>`429`: transient<br>`3`: record rejection<br>`16`: misconfigured<br>`7`: misconfigured<br>`5`: misconfigured<br>`12`: misconfigured<br>`1`: transient<br>`4`: transient<br>`8`: transient<br>`10`: transient<br>`11`: transient<br>`14`: transient<br>`15`: transient |  |
| Buffers | `export_request` (measured by itself, owned by connector instance): encoded requests waiting to be sent and the one being sent. BATCH MAX SIZE bounds each request before compression: set by BATCH MAX SIZE for one request; when full, holds back what fills it<br>`response_window` (not measured, owned by operation): response data HTTP/2 flow control admits before the client reads it: http2_stream_window_bytes of each response, within http2_connection_window_bytes of its connection: set by http2_stream_window_bytes, 2097152 bytes when omitted, within the limit set by http2_connection_window_bytes, 5242880 bytes when omitted; when full, holds back what fills it<br>`export_response` (measured by itself, owned by operation): an OTLP/HTTP Export response, read as it arrives, including after decompression: at most 4194304 bytes; when exceeded, reports the export's records as unavailable without resending them<br>`grpc_response` (not measured, owned by operation): a decoded OTLP/gRPC Export response, including after decompression: at most 4194304 bytes; when exceeded, reports the export's records as unavailable without resending them |  |
| Network waits | an export: name resolution, connection, TLS and the response: `timeout_ms`; required |  |
| Driver limits | gRPC responses above 4 MiB fail the export without a collector status or automatic resend. |  |
| Stalled-peer checks | `STALLED PEER timeout_ms` |  |
| VALUES fields, exact types and constraints | TRACES `trace_id`: STRING; required; 32 hexadecimal characters; not all zero<br>TRACES `span_id`: STRING; required; 16 hexadecimal characters; not all zero<br>TRACES `parent_span_id`: STRING; optional; 16 hexadecimal characters; not all zero<br>TRACES `name`: STRING; required; no additional value constraint<br>TRACES `kind`: STRING; optional; SERVER, CLIENT, INTERNAL, PRODUCER or CONSUMER; case-sensitive<br>TRACES `start_time`: DATETIME; required; not before the Unix epoch<br>TRACES `end_time`: DATETIME; required; not before the Unix epoch<br>TRACES `status_code`: STRING; optional; OK, ERROR or UNSET; case-sensitive<br>TRACES `status_message`: STRING; optional; no additional value constraint |  |
| ATTRIBUTES values | a string, boolean, number, datetime or an ARRAY or VEC of those; DATETIME becomes RFC 3339 text; ARRAY and VEC may nest; NULL attributes are omitted; BYTES and maps are refused |  |
| RESOURCE values | a literal string, boolean, I64, F64, null or ARRAY; literal expressions only, including nested literal arrays; one resource for the emitter |  |
| Unsupported OTLP features and reasons | exponential histograms and summaries: METRIC declares only GAUGE, SUM and explicit HISTOGRAM<br>per-record resource and scope: RESOURCE is literal-only and SCOPE is fixed for the emitter<br>span events and links: the closed span VALUES table has no event or link mapping<br>trace_state: the closed span VALUES table does not map trace state<br>log event_name and flags: the closed log VALUES table maps neither field<br>exemplars: metric points expose values and attributes without exemplar mappings<br>non-string log bodies: the log body field requires STRING<br>bytes_value and map attributes: attributes admit scalars and nested ARRAY or VEC values; BYTES and maps are unavailable<br>scope attributes: SCOPE declares only a name and optional version<br>OTLP/JSON: the client declares only grpc and http/protobuf |  |

### OTEL METRICS emit

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | OTEL METRICS | No ingest entity is declared. The OTLP export API accepts typed logs, traces or metrics with value, attribute and resource mappings. This connector declares no OTLP receiver. On HTTP `413`, Nervix rejects a one-record request and keeps a request with several records for retry as a misconfiguration. See [OTEL export outcomes](emitters.md#otel-export-outcomes). |
| Reference | OTEL client |  |
| Locator and validation rule | Not offered: The configured client owns the transport address; no separate external entity name is written in this body. |  |
| Modes (complete bodies after MODE) | ACK RETRY POLICY BACKOFF 1s MAX 30s |  |
| Options in statement order | `METRIC 'temperature' UNIT 'Cel' GAUGE` (composed clause); `METRIC 'requests' UNIT '1' SUM MONOTONIC DELTA` (composed clause); `METRIC 'latency' UNIT 'ms' HISTOGRAM CUMULATIVE` (composed clause); required<br>`ATTRIBUTES {'tenant' = 'eu'}` (named expressions); optional; omitted when unset<br>`RESOURCE {'service.name' = 'nervix'}` (named expressions); optional; omitted when unset<br>`SCOPE 'nervix' VERSION '1.0'` (composed clause); optional; omitted when unset |  |
| Headers | Not offered: The protocol writes structured values or rows; transport headers are not a per-record mapping in this entity. |  |
| Connector events | None declared. |  |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |  |
| Body | VALUES { &lt;field&gt; = &lt;expression&gt;, ... } |  |
| BATCH | required |  |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |  |
| Batch transformation required | no |  |
| Envelope | Not offered: This implementation maps payloads; it declares no additional per-record envelope clauses for this entity. |  |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |  |
| External code (`error.external_code`) | OTLP transport status code: the three-digit HTTP status under the http/protobuf protocol, or the decimal gRPC status code under grpc; for example `400` |  |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |  |
| External outcomes | `400`: record rejection<br>`413`: record rejection<br>`401`: misconfigured<br>`403`: misconfigured<br>`404`: misconfigured<br>`429`: transient<br>`3`: record rejection<br>`16`: misconfigured<br>`7`: misconfigured<br>`5`: misconfigured<br>`12`: misconfigured<br>`1`: transient<br>`4`: transient<br>`8`: transient<br>`10`: transient<br>`11`: transient<br>`14`: transient<br>`15`: transient |  |
| Buffers | `export_request` (measured by itself, owned by connector instance): encoded requests waiting to be sent and the one being sent. BATCH MAX SIZE bounds each request before compression: set by BATCH MAX SIZE for one request; when full, holds back what fills it<br>`response_window` (not measured, owned by operation): response data HTTP/2 flow control admits before the client reads it: http2_stream_window_bytes of each response, within http2_connection_window_bytes of its connection: set by http2_stream_window_bytes, 2097152 bytes when omitted, within the limit set by http2_connection_window_bytes, 5242880 bytes when omitted; when full, holds back what fills it<br>`export_response` (measured by itself, owned by operation): an OTLP/HTTP Export response, read as it arrives, including after decompression: at most 4194304 bytes; when exceeded, reports the export's records as unavailable without resending them<br>`grpc_response` (not measured, owned by operation): a decoded OTLP/gRPC Export response, including after decompression: at most 4194304 bytes; when exceeded, reports the export's records as unavailable without resending them |  |
| Network waits | an export: name resolution, connection, TLS and the response: `timeout_ms`; required |  |
| Driver limits | gRPC responses above 4 MiB fail the export without a collector status or automatic resend. |  |
| Stalled-peer checks | `STALLED PEER timeout_ms` |  |
| VALUES fields, exact types and constraints | GAUGE / SUM `time`: DATETIME; required; not before the Unix epoch<br>GAUGE / SUM `start_time`: DATETIME; required for DELTA; optional otherwise; not before the Unix epoch<br>GAUGE / SUM `value`: an integer-family, F32, or F64 value; required; integer values must fit I64; floating-point values use OTLP as_double<br>HISTOGRAM `time`: DATETIME; required; not before the Unix epoch<br>HISTOGRAM `start_time`: DATETIME; required for DELTA; optional otherwise; not before the Unix epoch<br>HISTOGRAM `count`: U64; required; the complete U64 range<br>HISTOGRAM `sum`: F32 or F64; optional; no additional value constraint<br>HISTOGRAM `bucket_counts`: a U64 ARRAY or VEC; required; no NULL elements; length equals explicit_bounds length plus one<br>HISTOGRAM `explicit_bounds`: an F32 or F64 ARRAY or VEC; required; no NULL elements<br>HISTOGRAM `min`: F32 or F64; optional; no additional value constraint<br>HISTOGRAM `max`: F32 or F64; optional; no additional value constraint |  |
| ATTRIBUTES values | a string, boolean, number, datetime or an ARRAY or VEC of those; DATETIME becomes RFC 3339 text; ARRAY and VEC may nest; NULL attributes are omitted; BYTES and maps are refused |  |
| RESOURCE values | a literal string, boolean, I64, F64, null or ARRAY; literal expressions only, including nested literal arrays; one resource for the emitter |  |
| Unsupported OTLP features and reasons | exponential histograms and summaries: METRIC declares only GAUGE, SUM and explicit HISTOGRAM<br>per-record resource and scope: RESOURCE is literal-only and SCOPE is fixed for the emitter<br>span events and links: the closed span VALUES table has no event or link mapping<br>trace_state: the closed span VALUES table does not map trace state<br>log event_name and flags: the closed log VALUES table maps neither field<br>exemplars: metric points expose values and attributes without exemplar mappings<br>non-string log bodies: the log body field requires STRING<br>bytes_value and map attributes: attributes admit scalars and nested ARRAY or VEC values; BYTES and maps are unavailable<br>scope attributes: SCOPE declares only a name and optional version<br>OTLP/JSON: the client declares only grpc and http/protobuf |  |

### CLICKHOUSE TABLE emit

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | CLICKHOUSE TABLE | No ingest entity is declared. The ClickHouse connector inserts mapped rows into an existing table; its client declares TCP keep-alive and HTTP pool idle-reuse intervals. It declares no change-data-capture or query ingestor. |
| Reference | CLICKHOUSE client |  |
| Locator and validation rule | TABLE 'sales.Orders' (clickhouse_table) |  |
| Modes (complete bodies after MODE) | ACK RETRY POLICY BACKOFF 1s MAX 30s ON LOST IN FLIGHT RESEND |  |
| Options in statement order | No entity-specific options. |  |
| Headers | Not offered: The protocol writes structured values or rows; transport headers are not a per-record mapping in this entity. |  |
| Connector events | None declared. |  |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |  |
| Body | VALUES { '&lt;field&gt;' = &lt;expression&gt;, ... } |  |
| BATCH | required |  |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |  |
| Batch transformation required | no |  |
| Envelope | Not offered: This implementation maps payloads; it declares no additional per-record envelope clauses for this entity. |  |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |  |
| External code (`error.external_code`) | ClickHouse exception name: upper-case words joined by underscores, the exception ClickHouse refused a row or the write with; for example `VIOLATED_CONSTRAINT` |  |
| ON LOST IN FLIGHT | Required in `MODE ACK`, refused elsewhere; the transfer unit is the rows of one insert whose upload began before its connection broke or its timeout_ms expired without an answer; actions `RESEND`, `ASSUME DELIVERED`, `FAIL`. |  |
| External outcomes | `text containing (CANNOT_PARSE_TEXT)`: record rejection<br>`text containing (CANNOT_PARSE_ESCAPE_SEQUENCE)`: record rejection<br>`text containing (CANNOT_PARSE_QUOTED_STRING)`: record rejection<br>`text containing (CANNOT_PARSE_INPUT_ASSERTION_FAILED)`: record rejection<br>`text containing (CANNOT_PARSE_DATE)`: record rejection<br>`text containing (CANNOT_PARSE_DATETIME)`: record rejection<br>`text containing (CANNOT_PARSE_NUMBER)`: record rejection<br>`text containing (CANNOT_PARSE_UUID)`: record rejection<br>`text containing (CANNOT_PARSE_DOMAIN_VALUE_FROM_STRING)`: record rejection<br>`text containing (CANNOT_PARSE_BOOL)`: record rejection<br>`text containing (CANNOT_PARSE_IPV4)`: record rejection<br>`text containing (CANNOT_PARSE_IPV6)`: record rejection<br>`text containing (CANNOT_INSERT_NULL_IN_ORDINARY_COLUMN)`: record rejection<br>`text containing (TOO_LARGE_STRING_SIZE)`: record rejection<br>`text containing (VIOLATED_CONSTRAINT)`: record rejection<br>`text containing 413 Payload Too Large`: record rejection<br>`text containing 413 Request Entity Too Large`: record rejection<br>`text containing (AUTHENTICATION_FAILED)`: misconfigured<br>`text containing (REQUIRED_PASSWORD)`: misconfigured<br>`text containing (ACCESS_DENIED)`: misconfigured<br>`text containing (READONLY)`: misconfigured<br>`text containing (UNKNOWN_DATABASE)`: misconfigured<br>`text containing (UNKNOWN_TABLE)`: misconfigured<br>`text containing (NO_SUCH_COLUMN_IN_TABLE)`: misconfigured<br>`text containing (INCORRECT_DATA)`: transient<br>`text containing (TYPE_MISMATCH)`: transient |  |
| Buffers | `encoded_rows` (not measured, owned by operation): the rows of one write, encoded whole in the insert's format before the first insert that carries them is sent: set by MAX BATCH SIZE of the emitter's FLUSH, which counts the rows before they are encoded; FLUSH IMMEDIATE sends a write of any size; when full, holds back what fills it |  |
| Network waits | room to run a request when the client sets MAX REQUESTS: unbounded<br>an insert: connection, TLS, upload and the response: `timeout_ms`; required<br>the table's column description, a DESCRIBE TABLE query: connection, TLS and the response: `timeout_ms`; required |  |
| Driver limits | None declared. |  |
| Stalled-peer checks | `STALLED PEER timeout_ms` |  |
| VALUES held at the top level | `BOOL`: Bool; every value<br>`U8`: UInt8; every value<br>`I8`: Int8; every value<br>`U16`: UInt16; every value<br>`I16`: Int16; every value<br>`U32`: UInt32; every value<br>`I32`: Int32; every value<br>`U64`: UInt64; every value<br>`I64`: Int64; every value<br>`F32`: Float32, including NaN and infinities; every value<br>`F64`: Float64, including NaN and infinities; every value<br>`STRING`: UTF-8 bytes in String; every value<br>`BYTES`: raw octets in String; every value<br>`DATETIME`: DateTime64, checked against the destination column's precision; every value<br>`DURATION`: refused when the statement is created: no ClickHouse column holds a DURATION losslessly<br>`DECIMAL`: Decimal(P, S); values that fit the destination column's precision and scale exactly. A value outside that range refuses its row |  |
| VALUES held in a list (ClickHouse Array) | `BOOL`: Bool; every value<br>`U8`: UInt8; every value<br>`I8`: Int8; every value<br>`U16`: UInt16; every value<br>`I16`: Int16; every value<br>`U32`: UInt32; every value<br>`I32`: Int32; every value<br>`U64`: UInt64; every value<br>`I64`: Int64; every value<br>`F32`: Float32, including NaN and infinities; every value<br>`F64`: Float64, including NaN and infinities; every value<br>`STRING`: UTF-8 bytes in String; every value<br>`BYTES`: raw octets in String; every value<br>`DATETIME`: DateTime64, checked against the destination column's precision; every value<br>`DURATION`: refused when the statement is created: no ClickHouse column holds a DURATION losslessly<br>`DECIMAL`: Decimal(P, S); values that fit the destination column's precision and scale exactly. A value outside that range refuses its row |  |

### BIGQUERY TABLE emit

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | BIGQUERY TABLE | No ingest entity is declared. The BigQuery connector appends mapped rows to an existing table through the Storage Write API `_default` stream and verifies table metadata through REST `tables.get`. It signs in with an access token from a mounted file, or with one it obtains for a Google service account. It declares no query or change-data ingestor. |
| Reference | BIGQUERY client |  |
| Locator and validation rule | TABLE 'Readings' (bigquery_table) |  |
| Modes (complete bodies after MODE) | ACK RETRY POLICY BACKOFF 1s MAX 30s |  |
| Options in statement order | No entity-specific options. |  |
| Headers | Not offered: The protocol writes structured values or rows; transport headers are not a per-record mapping in this entity. |  |
| Connector events | None declared. |  |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |  |
| Body | VALUES { '&lt;field&gt;' = &lt;expression&gt;, ... } |  |
| BATCH | required |  |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |  |
| Batch transformation required | no |  |
| Envelope | Not offered: This implementation maps payloads; it declares no additional per-record envelope clauses for this entity. |  |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |  |
| External code (`error.external_code`) | BigQuery gRPC status, Google REST error reason or Storage Write row error code: canonical Google reason, gRPC status name or Storage Write row error code; for example `FIELDS_ERROR` |  |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |  |
| External outcomes | `text containing FIELDS_ERROR`: record rejection<br>`text containing ROW_ERROR_CODE_UNSPECIFIED`: record rejection<br>`text containing INVALID_VALUE`: record rejection<br>`text containing PAYLOAD_TOO_LARGE`: record rejection<br>`text containing UNAUTHENTICATED`: misconfigured<br>`text containing PERMISSION_DENIED`: misconfigured<br>`text containing NOT_FOUND`: misconfigured<br>`text containing FAILED_PRECONDITION`: misconfigured<br>`text containing SCHEMA_MISMATCH`: misconfigured<br>`text containing authError`: misconfigured<br>`text containing accessDenied`: misconfigured<br>`text containing forbidden`: misconfigured<br>`text containing billingNotEnabled`: misconfigured<br>`text containing notFound`: misconfigured<br>`text containing RESOURCE_EXHAUSTED`: transient<br>`text containing UNAVAILABLE`: transient<br>`text containing DEADLINE_EXCEEDED`: transient<br>`text containing ABORTED`: transient<br>`text containing INTERNAL`: transient<br>`text containing rateLimitExceeded`: transient<br>`text containing userRateLimitExceeded`: transient<br>`text containing quotaExceeded`: transient<br>`text containing backendError`: transient<br>`text containing internalError`: transient |  |
| Buffers | `append_request` (measured by itself, owned by operation): serialized proto2 row allocations while sizing, packing and sending an AppendRows request, including the rows held in the outbound stream channel: set by BATCH MAX SIZE for one request, up to 19999999 bytes, within the limit at most 2 requests queued for AppendRows; when full, holds back what fills it<br>`response_window` (not measured, owned by operation): BigQuery response bytes admitted by HTTP/2 flow control before the gRPC or REST client consumes them: at most 262144 bytes, within the limit at most 524288 bytes; when full, holds back what fills it<br>`grpc_response` (not measured, owned by operation): a decoded Storage Write API AppendRowsResponse, bounded by the gRPC client's max decoding message size: at most 4194304 bytes; when full, fails the publish for the host to retry<br>`table_metadata` (not measured, owned by operation): a REST tables.get metadata response read while verifying the destination table: at most 4194304 bytes; when full, fails the publish for the host to retry<br>`sign_in_reply` (holds no data in memory, owned by operation): a reply of Google's metadata server or IAM service, read while a client that names workload_service_account signs in; the token of the machine's own identity is forgotten when the sign-in ends: at most 16384 bytes; when full, fails the publish for the host to retry<br>`sign_in_token` (holds no data in memory, owned by client pool): the access token of the client's workload_service_account, no longer than the reply it came in, which the client's emitters on a node share until it is renewed: at most 16384 bytes; when full, fails the publish for the host to retry |  |
| Network waits | a client place under the required MAX REQUESTS ceiling: unbounded<br>DNS resolution, TCP connect and TLS handshake for REST and gRPC endpoints, and for each Google service a client that names workload_service_account signs in at: `connect_timeout_ms`; required<br>one sign-in as the client's workload_service_account, its own or the one another emitter of the client is carrying out: the answers of Google's metadata server and IAM service together: `timeout_ms`; required<br>one Storage Write API AppendRows attempt or tables.get metadata verification: `timeout_ms`; required |  |
| Driver limits | None declared. |  |
| Stalled-peer checks | `STALLED PEER timeout_ms`<br>`STALLED PEER connect_timeout_ms` |  |
| VALUES held at the top level | `BOOL`: BOOL; every value<br>`U8`, `I8`, `U16`, `I16`, `U32`, `I32`: INT64; every value<br>`U64`: NUMERIC (scale-zero decimal digits, no floating-point step); every value<br>`I64`: INT64; every value<br>`F32`: refused when the statement is created: BigQuery has no 32-bit float column; cast explicitly to F64<br>`F64`: FLOAT64; exact finite values, subnormals and infinities; negative zero and NaN are refused<br>`STRING`: STRING; every value<br>`BYTES`: BYTES; every value<br>`DATETIME`: TIMESTAMP; whole microseconds; finer values are refused<br>`DURATION`: refused when the statement is created: no BigQuery column holds a DURATION losslessly<br>`DECIMAL`: NUMERIC or BIGNUMERIC (checked against column precision and scale); values that fit the destination column's precision and scale exactly. A value outside that range refuses its row |  |
| VALUES held in a list (BigQuery REPEATED field (or STRUCT&lt;items ARRAY&lt;...&gt;&gt; for optional and nested lists)) | `BOOL`: BOOL; every value<br>`U8`, `I8`, `U16`, `I16`, `U32`, `I32`: INT64; every value<br>`U64`: NUMERIC (scale-zero decimal digits, no floating-point step); every value<br>`I64`: INT64; every value<br>`F32`: refused when the statement is created: BigQuery has no 32-bit float column; cast explicitly to F64<br>`F64`: FLOAT64; exact finite values, subnormals and infinities; negative zero and NaN are refused<br>`STRING`: STRING; every value<br>`BYTES`: BYTES; every value<br>`DATETIME`: TIMESTAMP; whole microseconds; finer values are refused<br>`DURATION`: refused when the statement is created: no BigQuery column holds a DURATION losslessly<br>`DECIMAL`: NUMERIC or BIGNUMERIC (checked against column precision and scale); values that fit the destination column's precision and scale exactly. A value outside that range refuses its row |  |

### POSTGRES TABLE emit

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | POSTGRES TABLE | No ingest entity is declared. The Postgres connector inserts mapped rows and handles declared conflicts; it declares no replication-slot or query ingestor. |
| Reference | POSTGRES client |  |
| Locator and validation rule | TABLE 'sales.Orders' (postgres_table) |  |
| Modes (complete bodies after MODE) | ACK RETRY POLICY BACKOFF 1s MAX 30s |  |
| Options in statement order | `ON CONFLICT DO NOTHING` (keyword choice); `ON CONFLICT ('id') DO UPDATE` (composed clause); optional; omitted when unset |  |
| Headers | Not offered: The protocol writes structured values or rows; transport headers are not a per-record mapping in this entity. |  |
| Connector events | None declared. |  |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |  |
| Body | VALUES { '&lt;field&gt;' = &lt;expression&gt;, ... } |  |
| BATCH | required |  |
| Protocol batch maximum | 1073741822B |  |
| Batch transformation required | no |  |
| Envelope | Not offered: This implementation maps payloads; it declares no additional per-record envelope clauses for this entity. |  |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |  |
| External code (`error.external_code`) | SQLSTATE: five characters, as PostgreSQL documents them; for example `23505` |  |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |  |
| External outcomes | `3D000`: misconfigured<br>`3F000`: misconfigured<br>`42501`: misconfigured<br>`42P01`: misconfigured<br>`42703`: misconfigured<br>`class 21`: record rejection<br>`class 22`: record rejection<br>`class 23`: record rejection<br>`class 28`: misconfigured<br>`class 08`: transient<br>`class 40`: transient<br>`class 53`: transient<br>`class 57`: transient |  |
| Buffers | `connection_pool` (not measured, owned by client pool): connections the pool holds: set by POOL SIZE MAX; when full, holds back what fills it |  |
| Network waits | room in the client pool: unbounded<br>name resolution, connection, TLS, authentication and the borrow test after a pool place is granted: `pool_acquire_timeout_ms`; 30s when omitted<br>each catalog query and each insert: `timeout_ms`; unbounded when omitted<br>closing an interrupted query connection: driver default, SQLx close-on-drop timeout, 5 s<br>testing a connection returned to the pool, which keeps its place until the server answers: unbounded |  |
| Driver limits | timeout_ms accepts at most 2147483647 milliseconds, PostgreSQL's statement_timeout maximum.<br>Without timeout_ms, catalog queries and inserts have no Nervix response deadline.<br>The pool tries again to open a connection the server refuses, by refusing the TCP connection or answering SQLSTATE 53300 (too_many_connections) or 57P03 (cannot_connect_now), after 10 ms and then twice as long each time, at most a fifth of what remained of pool_acquire_timeout_ms at its first try, and stops when pool_acquire_timeout_ms has passed since the checkout or the pool's opening began. Any other failure to connect ends that checkout or opening at once. A publish whose checkout ends without a connection fails, and RETRY POLICY decides the next attempt. |  |
| Stalled-peer checks | `STALLED PEER timeout_ms`<br>`STALLED PEER pool_acquire_timeout_ms` |  |
| VALUES held at the top level | `BOOL`: boolean; every value<br>`U8`, `I8`: smallint; every value<br>`U16`: integer; every value<br>`I16`: smallint; every value<br>`U32`: bigint; every value<br>`I32`: integer; every value<br>`U64`: bigint; values up to the signed 64-bit maximum; larger ones are refused<br>`I64`: bigint; every value<br>`F32`: real, including NaN and infinities; every value<br>`F64`: double precision, including NaN and infinities; every value<br>`STRING`: UTF-8 text; every value<br>`BYTES`: bytea; every value<br>`DATETIME`: timestamptz, in microseconds; whole microseconds; finer values are refused<br>`DURATION`: refused when the statement is created: no PostgreSQL column holds a DURATION losslessly<br>`DECIMAL`: numeric; values that fit the destination column's precision and scale exactly. A value outside that range refuses its row |  |
| VALUES held in a list (native PostgreSQL array) | `BOOL`: boolean; every value<br>`U8`, `I8`: smallint; every value<br>`U16`: integer; every value<br>`I16`: smallint; every value<br>`U32`: bigint; every value<br>`I32`: integer; every value<br>`U64`: bigint; values up to the signed 64-bit maximum; larger ones are refused<br>`I64`: bigint; every value<br>`F32`: real, including NaN and infinities; every value<br>`F64`: double precision, including NaN and infinities; every value<br>`STRING`: UTF-8 text; every value<br>`BYTES`: bytea; every value<br>`DATETIME`: timestamptz, in microseconds; whole microseconds; finer values are refused<br>`DURATION`: refused when the statement is created: no PostgreSQL column holds a DURATION losslessly<br>`DECIMAL`: numeric; values that fit the destination column's precision and scale exactly. A value outside that range refuses its row |  |

### MYSQL TABLE emit

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | MYSQL TABLE | No ingest entity is declared. The MySQL connector inserts mapped rows and handles declared conflicts; its client declares checkout, idle/max-age and minimum-maintenance policy. It declares no binlog or query ingestor. |
| Reference | MYSQL client |  |
| Locator and validation rule | TABLE 'Orders' (mysql_table) |  |
| Modes (complete bodies after MODE) | ACK RETRY POLICY BACKOFF 1s MAX 30s |  |
| Options in statement order | `ON CONFLICT DO NOTHING` (keyword choice); `ON CONFLICT DO UPDATE` (keyword choice); optional; omitted when unset |  |
| Headers | Not offered: The protocol writes structured values or rows; transport headers are not a per-record mapping in this entity. |  |
| Connector events | None declared. |  |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |  |
| Body | VALUES { '&lt;field&gt;' = &lt;expression&gt;, ... } |  |
| BATCH | required |  |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |  |
| Batch transformation required | no |  |
| Envelope | Not offered: This implementation maps payloads; it declares no additional per-record envelope clauses for this entity. |  |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |  |
| External code (`error.external_code`) | MySQL server error number and SQLSTATE: the error number, then the SQLSTATE in parentheses, as MySQL writes an error; for example `1062 (23000)` |  |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |  |
| External outcomes | `1153`: record rejection<br>`1265`: record rejection<br>`1366`: record rejection<br>`3819`: record rejection<br>`1044`: misconfigured<br>`1045`: misconfigured<br>`1049`: misconfigured<br>`1054`: misconfigured<br>`1142`: misconfigured<br>`1143`: misconfigured<br>`1146`: misconfigured<br>`1364`: misconfigured<br>`1471`: misconfigured<br>`1862`: misconfigured<br>`3105`: misconfigured<br>`3118`: misconfigured<br>`1205`: transient<br>`1213`: transient<br>`class 22`: record rejection<br>`class 23`: record rejection<br>`class 08`: transient |  |
| Buffers | `connection_pool` (not measured, owned by client pool): connections the pool holds: set by POOL SIZE MAX; when full, holds back what fills it |  |
| Network waits | room in the client pool: unbounded<br>opening or testing a connection after a pool place is granted, including authentication; timeout_ms also applies when shorter: `pool_acquire_timeout_ms`; when omitted, the client's declared pool_acquire_timeout_ms default<br>initial validation, preparing the insert, reading the table's columns, each insert and each command that holds decimal column definitions through a write; also bounds opening or testing a connection when shorter: `timeout_ms`; unbounded when omitted |  |
| Driver limits | Without timeout_ms, initial validation after checkout, the table check and commands of an insert have no operation deadline.<br>Maximum connection age is checked on reuse, return and the driver's idle scan; active inserts are not interrupted.<br>TLS identity keys use the driver's RSA PKCS#1 private-key format.<br>A prepared insert binds at most 65,535 placeholders; mapped column count narrows its row limit. |  |
| Stalled-peer checks | `STALLED PEER timeout_ms`<br>`STALLED PEER pool_acquire_timeout_ms` |  |
| VALUES held at the top level | `BOOL`: integer 0 or 1; every value<br>`U8`, `I8`, `U16`, `I16`, `U32`, `I32`: signed 64-bit integer; every value<br>`U64`: signed integer through i64::MAX, unsigned integer above it; every value<br>`I64`: signed 64-bit integer; every value<br>`F32`: double, widened from F32; finite values; NaN and infinities are refused<br>`F64`: double; finite values; NaN and infinities are refused<br>`STRING`: UTF-8 bytes; every value<br>`BYTES`: original octets; every value<br>`DATETIME`: MySQL datetime in microseconds; whole microseconds; finer values are refused<br>`DURATION`: refused when the statement is created: no MySQL column holds a DURATION losslessly<br>`DECIMAL`: decimal; values that fit the destination column's precision and scale exactly. A value outside that range refuses its row |  |
| VALUES held in a list (recursive JSON text) | `BOOL`: JSON boolean; every value<br>`U8`, `I8`, `U16`, `I16`, `U32`, `I32`, `U64`, `I64`: JSON integer number, through the full U64 range; every value<br>`F32`: JSON number, widened to F64 first; finite values; NaN and infinities are refused<br>`F64`: JSON number; finite values; NaN and infinities are refused<br>`STRING`: JSON string; every value<br>`BYTES`: padded base64 JSON string; every value<br>`DATETIME`: RFC 3339 JSON string with every nanosecond digit; every value<br>`DURATION`: refused when the statement is created: no JSON value holds a DURATION losslessly<br>`DECIMAL`: exact JSON number in a text column; every value |  |

### MONGODB COLLECTION emit

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | MONGODB COLLECTION | No ingest entity is declared. The MongoDB connector writes mapped documents to a collection; MongoDB can create it on the first write. The connector declares no change-stream ingestor. |
| Reference | MONGODB client |  |
| Locator and validation rule | COLLECTION 'Orders' (mongodb_collection) |  |
| Modes (complete bodies after MODE) | ACK RETRY POLICY BACKOFF 1s MAX 30s |  |
| Options in statement order | `ON CONFLICT ('id') DO NOTHING` (keyword choice); `ON CONFLICT ('id') DO UPDATE` (keyword choice); optional; omitted when unset |  |
| Headers | Not offered: The protocol writes structured values or rows; transport headers are not a per-record mapping in this entity. |  |
| Connector events | None declared. |  |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |  |
| Body | VALUES { '&lt;field&gt;' = &lt;expression&gt;, ... } |  |
| BATCH | required |  |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |  |
| Batch transformation required | no |  |
| Envelope | Not offered: This implementation maps payloads; it declares no additional per-record envelope clauses for this entity. |  |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |  |
| External code (`error.external_code`) | MongoDB error code: a decimal number; for example `11000` |  |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |  |
| External outcomes | `13`: misconfigured<br>`18`: misconfigured<br>`26`: misconfigured<br>`121`: record rejection<br>`10334`: record rejection<br>`11000`: record rejection |  |
| Buffers | `connection_pool` (not measured, owned by client pool): connections held in a separate pool for each database server known to the driver: set by POOL SIZE MAX per database server; when full, holds back what fills it |  |
| Network waits | connection: name resolution, TCP and TLS: driver default, connectTimeoutMS, 10 s<br>server selection: driver default, 30 s<br>the handshake, a pool wait, and a write: unbounded |  |
| Driver limits | A document above the declared BSON document limit is rejected.<br>The driver sends a write again by itself: once after a network error or a retryable server error on a replica set or sharded cluster, and up to twice with its own backoff after an error the server labels as overload. A resent write carries the same transaction number, so the server applies each document once. The connection string's retryWrites, retryReads and maxAdaptiveRetries change this, and RETRY POLICY retries what the driver leaves unresolved. |  |
| Stalled-peer checks | None: no client deadline key bounds a wait. |  |
| VALUES held at the top level | `BOOL`: Boolean; every value<br>`U8`, `I8`, `U16`, `I16`: Int32; every value<br>`U32`: Int64; every value<br>`I32`: Int32; every value<br>`U64`: Int64; values up to the signed 64-bit maximum; larger ones are refused<br>`I64`: Int64; every value<br>`F32`: Double, widened from F32, including NaN and infinities; every value<br>`F64`: Double, including NaN and infinities; every value<br>`STRING`: String; every value<br>`BYTES`: Binary with the Generic subtype; every value<br>`DATETIME`: Date, in Unix milliseconds; whole milliseconds; finer values are refused<br>`DURATION`: refused when the statement is created: no BSON type holds a DURATION losslessly<br>`DECIMAL`: Decimal128; types of up to 34 digits. CREATE and ALTER refuse wider types |  |
| VALUES held in a list (Array) | `BOOL`: Boolean; every value<br>`U8`, `I8`, `U16`, `I16`: Int32; every value<br>`U32`: Int64; every value<br>`I32`: Int32; every value<br>`U64`: Int64; values up to the signed 64-bit maximum; larger ones are refused<br>`I64`: Int64; every value<br>`F32`: Double, widened from F32, including NaN and infinities; every value<br>`F64`: Double, including NaN and infinities; every value<br>`STRING`: String; every value<br>`BYTES`: Binary with the Generic subtype; every value<br>`DATETIME`: Date, in Unix milliseconds; whole milliseconds; finer values are refused<br>`DURATION`: refused when the statement is created: no BSON type holds a DURATION losslessly<br>`DECIMAL`: Decimal128; types of up to 34 digits. CREATE and ALTER refuse wider types |  |

### SNOWFLAKE TABLE emit

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | SNOWFLAKE TABLE | No ingest entity is declared. The Snowflake connector appends mapped rows to an existing table, one statement of the Snowflake SQL API for each batch. It declares no query or stream ingestor. See [Snowflake emission](emitters.md#snowflake). |
| Reference | SNOWFLAKE client |  |
| Locator and validation rule | TABLE 'Measurements' (snowflake_table) |  |
| Modes (complete bodies after MODE) | ACK RETRY POLICY BACKOFF 1s MAX 30s |  |
| Options in statement order | No entity-specific options. |  |
| Headers | Not offered: The protocol writes structured values or rows; transport headers are not a per-record mapping in this entity. |  |
| Connector events | None declared. |  |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |  |
| Body | VALUES { '&lt;field&gt;' = &lt;expression&gt;, ... } |  |
| BATCH | required |  |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |  |
| Batch transformation required | no |  |
| Envelope | Not offered: This implementation maps payloads; it declares no additional per-record envelope clauses for this entity. |  |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |  |
| External code (`error.external_code`) | Snowflake error code and SQLSTATE, or the HTTP status of a refused request: Snowflake's six-digit code, then the SQLSTATE in parentheses, as Snowflake writes an error, or the three-digit HTTP status of a request it refused without a code; for example `100072 (22000)` |  |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |  |
| External outcomes | `100072`: record rejection<br>`100078`: record rejection<br>`22001`: record rejection<br>`22003`: record rejection<br>`22007`: record rejection<br>`22008`: record rejection<br>`22018`: record rejection<br>`413`: record rejection<br>`000606`: misconfigured<br>`002003`: misconfigured<br>`002043`: misconfigured<br>`090073`: misconfigured<br>`090105`: misconfigured<br>`090106`: misconfigured<br>`390186`: misconfigured<br>`390201`: misconfigured<br>`class 42`: misconfigured<br>`400`: misconfigured<br>`401`: misconfigured<br>`403`: misconfigured<br>`404`: misconfigured<br>`405`: misconfigured<br>`415`: misconfigured<br>`class 57`: transient<br>`429`: transient<br>`500`: transient<br>`503`: transient<br>`504`: transient |  |
| Buffers | `statement_request` (counted with the rest its ingestor or emitter holds, owned by operation): one statement request while it is sent: the insert's SQL text, its bound values and the statement's context as one JSON document, at most BATCH MAX SIZE bytes: set by BATCH MAX SIZE for one request; when full, holds back what fills it<br>`response_window` (not measured, owned by operation): response data HTTP/2 flow control admits before the client reads it: http2_stream_window_bytes of each response, within http2_connection_window_bytes of its connection: set by http2_stream_window_bytes, 2097152 bytes when omitted, within the limit set by http2_connection_window_bytes, 5242880 bytes when omitted; when full, holds back what fills it<br>`statement_answer` (counted with the rest its ingestor or emitter holds, owned by operation): an answer of the SQL API, read as it arrives, including after decompression: at most 8388608 bytes; when full, fails the publish for the host to retry |  |
| Network waits | room to run a statement within the client's MAX REQUESTS: unbounded<br>a new connection to the account: name resolution, TCP and TLS: `connect_timeout_ms`; required<br>an insert: connection, submission, the status reads of a statement that is still running, and the answer: `timeout_ms`; required<br>each lookup that checks the table: connection, submission, status reads and the answer: `timeout_ms`; required<br>the next status read of a statement that is still running: client key `status_interval_ms`; one interval of it before each status read, within the timeout_ms of the statement it asks about<br>the cancellation of a statement that outlived timeout_ms, and the status reads that learn how it ended: `timeout_ms`; required |  |
| Driver limits | One statement takes at most 200,000 elements of one list column, counted over all its rows. A batch with more is divided, and a row that alone holds more is refused. |  |
| Stalled-peer checks | `STALLED PEER timeout_ms`<br>`STALLED PEER connect_timeout_ms` |  |
| VALUES held at the top level | `BOOL`: BOOLEAN; every value<br>`U8`, `I8`, `U16`, `I16`, `U32`, `I32`, `U64`, `I64`: NUMBER with scale 0; every value<br>`F32`: refused when the statement is created: Snowflake holds every float as a 64-bit one; convert the value to F64 or DECIMAL in VALUES<br>`F64`: FLOAT, including NaN and infinities; every value<br>`STRING`: VARCHAR; every value<br>`BYTES`: BINARY; every value<br>`DATETIME`: TIMESTAMP_LTZ, checked against the destination column's precision; every value<br>`DURATION`: refused when the statement is created: no Snowflake column holds a DURATION losslessly<br>`DECIMAL`: NUMBER(P, S); types of up to 38 digits with a scale of up to 37, and of them the values that fit the destination column's precision and scale exactly. CREATE and ALTER refuse wider types. A value that does not fit refuses its row |  |
| VALUES held in a list (native structured ARRAY, with at most 32 lists inside one another) | `BOOL`: BOOLEAN; every value<br>`U8`, `I8`, `U16`, `I16`, `U32`, `I32`, `U64`, `I64`: NUMBER with scale 0; every value<br>`F32`: refused when the statement is created: Snowflake holds every float as a 64-bit one; convert the value to F64 or DECIMAL in VALUES<br>`F64`: FLOAT, including NaN and infinities; every value<br>`STRING`: VARCHAR; every value<br>`BYTES`: BINARY; every value<br>`DATETIME`: TIMESTAMP_LTZ, checked against the destination column's precision; every value<br>`DURATION`: refused when the statement is created: no Snowflake column holds a DURATION losslessly<br>`DECIMAL`: NUMBER(P, S); types of up to 38 digits with a scale of up to 37, and of them the values that fit the destination column's precision and scale exactly. CREATE and ALTER refuse wider types. A value that does not fit refuses its row |  |

### ICEBERG TABLE emit

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | ICEBERG TABLE | No ingest entity is declared. The Iceberg connector stages data files and commits through an object store and catalog; it declares no table-scanning ingestor. |
| Reference | S3 \| GCS \| AZURE_BLOB store and catalog clients |  |
| Locator and validation rule | TABLE 'Orders' (iceberg_table) |  |
| Modes (complete bodies after MODE) | ACK RETRY POLICY BACKOFF 1s MAX 30s |  |
| Options in statement order | `NAMESPACE 'Analytics.Events'` (string literal); required<br>`LOCATION 's3://warehouse/orders'` (string literal); required<br>`CATALOG catalog` (ICEBERG_REST client); required<br>`COMMIT EACH 10s MAX SIZE 64MiB` (composed clause); required |  |
| Headers | Not offered: The protocol writes structured values or rows; transport headers are not a per-record mapping in this entity. |  |
| Connector events | None declared. |  |
| Instancing | single: commit through one table writer |  |
| Body | VALUES { '&lt;field&gt;' = &lt;expression&gt;, ... } |  |
| BATCH | optional |  |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |  |
| Batch transformation required | no |  |
| Envelope | Not offered: This implementation maps payloads; it declares no additional per-record envelope clauses for this entity. |  |
| PROPERTIES keys and exact types | Not offered: This entity declares no typed PROPERTIES block; any encoded record fields belong to its payload or VALUES mapping. |  |
| External code (`error.external_code`) | Iceberg REST, OAuth and object storage: HTTP status or named failure; for example `403` |  |
| ON LOST IN FLIGHT | Not taken: its statements write no `ON LOST IN FLIGHT`. |  |
| External outcomes | `401`: misconfigured<br>`403`: misconfigured<br>`503`: transient<br>`invalid_client`: misconfigured<br>`unauthorized_client`: misconfigured<br>`NamespaceNotFound`: misconfigured<br>`TableNotFound`: misconfigured<br>`CredentialInvalid`: misconfigured<br>`PermissionDenied`: misconfigured<br>`ConfigInvalid`: misconfigured<br>`CatalogCommitConflicts`: transient<br>`RateLimited`: transient<br>whole_operation: every answer judges a whole operation, never a single record: no answer rejects a record, and an answer no declared outcome names is transient |  |
| Buffers | `staged_records` (holds no data in memory, owned by connector instance): records staged on disk until a commit: set by COMMIT EACH ... MAX SIZE; when full, holds back what fills it<br>`data_file_writer` (not measured, owned by operation): rows a commit has read back from disk, laid out as the table's columns and encoded into the row group of the data file being written: driver default, a Parquet row group of 1048576 rows; when full, holds back what fills it |  |
| Network waits | catalog requests: unbounded<br>object-store metadata operations: stat, directory creation, rename and presign: `timeout_ms`; 1m when omitted<br>object-store reads, writes, lists, copies and deletes: `timeout_ms`; 10s when omitted |  |
| Driver limits | None declared. |  |
| Stalled-peer checks | `STALLED PEER timeout_ms` |  |
| VALUES held at the top level | `BOOL`: boolean; every value<br>`U8`, `I8`, `U16`, `I16`: int; every value<br>`U32`: long; every value<br>`I32`: int; every value<br>`U64`: refused when the statement is created: Iceberg has no unsigned 64-bit type<br>`I64`: long; every value<br>`F32`: float, including NaN and infinities; every value<br>`F64`: double, including NaN and infinities; every value<br>`STRING`: string; every value<br>`BYTES`: binary; every value<br>`DATETIME`: timestamptz, in microseconds; whole microseconds; finer values are refused<br>`DURATION`: refused when the statement is created: no Iceberg type holds a DURATION losslessly<br>`DECIMAL`: decimal(P, S); types of up to 38 digits. CREATE and ALTER refuse wider types |  |
| VALUES held in a list (list) | `BOOL`: boolean; every value<br>`U8`, `I8`, `U16`, `I16`: int; every value<br>`U32`: long; every value<br>`I32`: int; every value<br>`U64`: refused when the statement is created: Iceberg has no unsigned 64-bit type<br>`I64`: long; every value<br>`F32`: float, including NaN and infinities; every value<br>`F64`: double, including NaN and infinities; every value<br>`STRING`: string; every value<br>`BYTES`: binary; every value<br>`DATETIME`: timestamptz, in microseconds; whole microseconds; finer values are refused<br>`DURATION`: refused when the statement is created: no Iceberg type holds a DURATION losslessly<br>`DECIMAL`: decimal(P, S); types of up to 38 digits. CREATE and ALTER refuse wider types |  |

### ELASTICSEARCH INDEX emit

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | ELASTICSEARCH INDEX | No ingest entity is declared. Nervix appends to a provisioned index and settles each Bulk create independently. See [Elasticsearch emission](emitters.md#elasticsearch). |
| Reference | ELASTICSEARCH client |  |
| Locator and validation rule | INDEX 'device-readings' (elasticsearch_index) |  |
| Modes (complete bodies after MODE) | ACK RETRY POLICY BACKOFF 1s MAX 30s ON LOST IN FLIGHT RESEND |  |
| Options in statement order | `PROVISIONED` (required keyword); required<br>`DOCUMENT ID input.event_id` (required STRING expression); optional; omitted when unset |  |
| Headers | Not offered: The emitter uses the named client's mounted credential. Field mappings contain document data. |  |
| Connector events | `elasticsearch_create_with_shard_shortfall` |  |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |  |
| Body | VALUES { '&lt;field&gt;' = &lt;expression&gt;, ... } |  |
| BATCH | required |  |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |  |
| Batch transformation required | no |  |
| Envelope | Not offered: DOCUMENT ID supplies create metadata separately from document VALUES. |  |
| PROPERTIES keys and exact types | Not offered: Document fields belong in VALUES. |  |
| External code (`error.external_code`) | Elasticsearch error type: the structured error type identifier; for example `version_conflict_engine_exception` |  |
| ON LOST IN FLIGHT | Required in `MODE ACK`, refused elsewhere; the transfer unit is Elasticsearch documents the HTTP client took for upload and the bulk reply did not settle; actions `RESEND`, `ASSUME DELIVERED`, `FAIL`. |  |
| External outcomes | `text containing version_conflict_engine_exception`: record rejection<br>`text containing content_too_long_exception`: record rejection<br>`text containing request_entity_too_large_exception`: record rejection<br>`text containing document_parsing_exception`: record rejection<br>`text containing mapper_parsing_exception`: record rejection<br>`text containing invalid_index_name_exception`: misconfigured<br>`text containing index_not_found_exception`: misconfigured<br>`text containing resource_not_found_exception`: misconfigured<br>`text containing security_exception`: misconfigured<br>`text containing cluster_block_exception`: misconfigured<br>`text containing strict_dynamic_mapping_exception`: misconfigured<br>`text containing es_rejected_execution_exception`: transient<br>`text containing too_many_requests_exception`: transient<br>`text containing circuit_breaking_exception`: transient<br>`text containing unavailable_shards_exception`: transient |  |
| Buffers | `bulk_request` (counted with the rest its ingestor or emitter holds, owned by operation): one encoded bulk request and its document positions: set by BATCH MAX SIZE for one request, within the limit set by BATCH MAX MESSAGES for one request; when exceeded, refuses the request as too large; the same request sent again is refused again<br>`bulk_reply` (counted with the rest its ingestor or emitter holds, owned by operation): one bulk reply and its checked item results: at most 16777216 bytes; when full, fails the publish for the host to retry<br>`index_metadata` (counted with the rest its ingestor or emitter holds, owned by operation): one index metadata reply: at most 4194304 bytes; when full, fails the publish for the host to retry |  |
| Network waits | a place on the named client: unbounded<br>name resolution, connection and TLS negotiation: `connect_timeout_ms`; required<br>the entire metadata or bulk request through the last response byte: `timeout_ms`; required |  |
| Driver limits | A request holds only as many documents as can fit their verified answers into the 16 MiB reply limit. |  |
| Stalled-peer checks | `STALLED PEER timeout_ms`<br>`STALLED PEER connect_timeout_ms` |  |
| VALUES held at the top level | `BOOL`: boolean; every value<br>`U8`: short; every value<br>`I8`: byte; every value<br>`U16`: integer; every value<br>`I16`: short; every value<br>`U32`: long; every value<br>`I32`: integer; every value<br>`U64`: unsigned_long; every value<br>`I64`: long; every value<br>`F32`: finite float; every value<br>`F64`: finite double; every value<br>`STRING`: keyword or text with stored source; every value<br>`BYTES`: binary as standard padded base64; every value<br>`DATETIME`: date_nanos or a whole-millisecond date; every value<br>`DURATION`: refused when the statement is created: Elasticsearch has no exact DURATION field<br>`DECIMAL`: refused when the statement is created: Elasticsearch has no exact DECIMAL field |  |
| VALUES held in a list (Elasticsearch stored JSON arrays) | `BOOL`: boolean; every value<br>`U8`: short; every value<br>`I8`: byte; every value<br>`U16`: integer; every value<br>`I16`: short; every value<br>`U32`: long; every value<br>`I32`: integer; every value<br>`U64`: unsigned_long; every value<br>`I64`: long; every value<br>`F32`: finite float; every value<br>`F64`: finite double; every value<br>`STRING`: keyword or text with stored source; every value<br>`BYTES`: binary as standard padded base64; every value<br>`DATETIME`: date_nanos or a whole-millisecond date; every value<br>`DURATION`: refused when the statement is created: Elasticsearch has no exact DURATION field<br>`DECIMAL`: refused when the statement is created: Elasticsearch has no exact DECIMAL field |  |

### ELASTICSEARCH DATA STREAM emit

| Capability | Declaration | Mirror and transport reason |
| --- | --- | --- |
| Entity | ELASTICSEARCH DATA STREAM | No ingest entity is declared. Nervix appends timestamped documents to a provisioned standard data stream. Elasticsearch chooses the current write index. See [Elasticsearch data streams](emitters.md#elasticsearch-data-streams). |
| Reference | ELASTICSEARCH client |  |
| Locator and validation rule | DATA STREAM 'device-events' (elasticsearch_data_stream) |  |
| Modes (complete bodies after MODE) | ACK RETRY POLICY BACKOFF 1s MAX 30s ON LOST IN FLIGHT RESEND |  |
| Options in statement order | `PROVISIONED` (required keyword); required<br>`DOCUMENT ID input.event_id` (required STRING expression); optional; omitted when unset |  |
| Headers | Not offered: The emitter uses the named client's mounted credential. Field mappings contain document data. |  |
| Connector events | `elasticsearch_create_with_shard_shortfall` |  |
| Instancing | INSTANCES &lt;count&gt; \| INSTANCES PER PARTITION |  |
| Body | VALUES { '&lt;field&gt;' = &lt;expression&gt;, ... } |  |
| BATCH | required |  |
| Protocol batch maximum | No additional protocol maximum is declared; general BATCH limits still apply. |  |
| Batch transformation required | no |  |
| Envelope | Not offered: DOCUMENT ID supplies create metadata separately from document VALUES. |  |
| PROPERTIES keys and exact types | Not offered: Document fields belong in VALUES, including the required DATETIME @timestamp. |  |
| External code (`error.external_code`) | Elasticsearch error type: the structured error type identifier; for example `version_conflict_engine_exception` |  |
| ON LOST IN FLIGHT | Required in `MODE ACK`, refused elsewhere; the transfer unit is Elasticsearch documents the HTTP client took for upload and the bulk reply did not settle; actions `RESEND`, `ASSUME DELIVERED`, `FAIL`. |  |
| External outcomes | `text containing version_conflict_engine_exception`: record rejection<br>`text containing content_too_long_exception`: record rejection<br>`text containing request_entity_too_large_exception`: record rejection<br>`text containing document_parsing_exception`: record rejection<br>`text containing mapper_parsing_exception`: record rejection<br>`text containing invalid_index_name_exception`: misconfigured<br>`text containing index_not_found_exception`: misconfigured<br>`text containing resource_not_found_exception`: misconfigured<br>`text containing security_exception`: misconfigured<br>`text containing cluster_block_exception`: misconfigured<br>`text containing strict_dynamic_mapping_exception`: misconfigured<br>`text containing es_rejected_execution_exception`: transient<br>`text containing too_many_requests_exception`: transient<br>`text containing circuit_breaking_exception`: transient<br>`text containing unavailable_shards_exception`: transient |  |
| Buffers | `bulk_request` (counted with the rest its ingestor or emitter holds, owned by operation): one encoded bulk request and its document positions: set by BATCH MAX SIZE for one request, within the limit set by BATCH MAX MESSAGES for one request; when exceeded, refuses the request as too large; the same request sent again is refused again<br>`bulk_reply` (counted with the rest its ingestor or emitter holds, owned by operation): one bulk reply and its checked item results: at most 16777216 bytes; when full, fails the publish for the host to retry<br>`index_metadata` (counted with the rest its ingestor or emitter holds, owned by operation): one index metadata reply: at most 4194304 bytes; when full, fails the publish for the host to retry<br>`stream_metadata` (counted with the rest its ingestor or emitter holds, owned by operation): one data stream metadata reply, also while checking a bulk reply across rollover: at most 4194304 bytes; when full, fails the publish for the host to retry |  |
| Network waits | a place on the named client: unbounded<br>name resolution, connection and TLS negotiation: `connect_timeout_ms`; required<br>the entire metadata or bulk request through the last response byte: `timeout_ms`; required |  |
| Driver limits | A request holds only as many documents as can fit their verified answers into the 16 MiB reply limit. |  |
| Stalled-peer checks | `STALLED PEER timeout_ms`<br>`STALLED PEER connect_timeout_ms` |  |
| VALUES held at the top level | `BOOL`: boolean; every value<br>`U8`: short; every value<br>`I8`: byte; every value<br>`U16`: integer; every value<br>`I16`: short; every value<br>`U32`: long; every value<br>`I32`: integer; every value<br>`U64`: unsigned_long; every value<br>`I64`: long; every value<br>`F32`: finite float; every value<br>`F64`: finite double; every value<br>`STRING`: keyword or text with stored source; every value<br>`BYTES`: binary as standard padded base64; every value<br>`DATETIME`: date_nanos or a whole-millisecond date; every value<br>`DURATION`: refused when the statement is created: Elasticsearch has no exact DURATION field<br>`DECIMAL`: refused when the statement is created: Elasticsearch has no exact DECIMAL field |  |
| VALUES held in a list (Elasticsearch stored JSON arrays) | `BOOL`: boolean; every value<br>`U8`: short; every value<br>`I8`: byte; every value<br>`U16`: integer; every value<br>`I16`: short; every value<br>`U32`: long; every value<br>`I32`: integer; every value<br>`U64`: unsigned_long; every value<br>`I64`: long; every value<br>`F32`: finite float; every value<br>`F64`: finite double; every value<br>`STRING`: keyword or text with stored source; every value<br>`BYTES`: binary as standard padded base64; every value<br>`DATETIME`: date_nanos or a whole-millisecond date; every value<br>`DURATION`: refused when the statement is created: Elasticsearch has no exact DURATION field<br>`DECIMAL`: refused when the statement is created: Elasticsearch has no exact DECIMAL field |  |

## Clients

### HTTP client

| Capability | Declaration |
| --- | --- |
| Kind | HTTP |
| Connection pooling | unpooled |
| CONFIG owner class | Nervix |
| Statement options | `MAX REQUESTS 16` (positive count); optional; omitted when unset |

| Key | Written | Block | Readers | Presence | Value | Owner | Confidential | File role |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `endpoint` | without quotes | `CONFIG` | every use of this block | required | URL (http or https) | Nervix; strict | no | none |
| `follow_redirects` | without quotes | `CONFIG` | every use of this block | optional | boolean | Nervix; strict | no | none |
| `http2_connection_window_bytes` | without quotes | `CONFIG` | every use of this block | optional; default `5242880` | positive integer of at most 2147483647 bytes | Nervix; strict | no | none |
| `http2_stream_window_bytes` | without quotes | `CONFIG` | every use of this block | optional; default `2097152` | positive integer of at most 2147483647 bytes | Nervix; strict | no | none |
| `idle_timeout_ms` | without quotes | `CONFIG` | every use of this block | optional | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `proxy` | without quotes | `CONFIG` | every use of this block | optional | URL (http or https) | Nervix; strict | no | none |
| `timeout_ms` | without quotes | `CONFIG` | every use of this block | required | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `tls_ca_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS trust; follows the connector's documented root policy |
| `tls_cert_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS certificate; requires tls_key_file |
| `tls_key_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS private key; requires tls_cert_file |

Delegated property namespaces: none. Reserved keys: none.

Secret keys an operator names: `secret.*`, each a confidential string a statement reads by its whole key. Nervix owns them; no driver reads them, and every other key must be declared.

### WEBSOCKETS client

| Capability | Declaration |
| --- | --- |
| Kind | WEBSOCKETS |
| Connection pooling | unpooled |
| CONFIG owner class | Nervix |
| Statement options | `WITH SIGNALING PROTOCOL signaling` (composed clause); optional; omitted when unset |

| Key | Written | Block | Readers | Presence | Value | Owner | Confidential | File role |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `connect_timeout_ms` | without quotes | `CONFIG` | every use of this block | optional | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `endpoint` | without quotes | `CONFIG` | every use of this block | required | URL (ws or wss) | Nervix; strict | no | none |
| `handshake_buffer_capacity` | without quotes | `CONFIG` | every use of this block | optional; default `16` | positive integer | Nervix; strict | no | none |
| `idle_timeout_ms` | without quotes | `CONFIG` | every use of this block | optional | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `max_frame_size` | without quotes | `CONFIG` | every use of this block | optional; default `16777216` | positive integer | Nervix; strict | no | none |
| `max_message_size` | without quotes | `CONFIG` | every use of this block | optional; default `67108864` | positive integer | Nervix; strict | no | none |
| `ping_interval_ms` | without quotes | `CONFIG` | every use of this block | optional | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `tls_ca_file` | without quotes | `CONFIG` | every use of this block | optional; requires `endpoint` to use `wss` | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS trust; follows the connector's documented root policy |
| `tls_cert_file` | without quotes | `CONFIG` | every use of this block | optional; requires `endpoint` to use `wss` | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS certificate; requires tls_key_file |
| `tls_key_file` | without quotes | `CONFIG` | every use of this block | optional; requires `endpoint` to use `wss` | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS private key; requires tls_cert_file |
| `write_buffer_size` | without quotes | `CONFIG` | every use of this block | optional; default `131072` | unsigned integer | Nervix; strict | no | none |

Delegated property namespaces: none; only declared keys are accepted. Reserved keys: none.

### KAFKA client

| Capability | Declaration |
| --- | --- |
| Kind | KAFKA |
| Connection pooling | unpooled |
| CONFIG owner class | declared keys and driver-delegated property namespaces |
| Statement options | No entity-specific options. |

| Key | Written | Block | Readers | Presence | Value | Owner | Confidential | File role |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `bootstrap.servers` | quoted | `CONFIG` | every use of this block | required | string | driver; best effort | no | none |
| `client.id` | quoted | `CONFIG` | every use of this block | optional | string | driver; best effort | no | none |
| `delivery.timeout.ms` | quoted | `EMITTER` | `KAFKA TOPIC` emitter | optional | unsigned integer | driver; best effort | no | none |
| `fetch.max.bytes` | quoted | `INGESTOR` | `KAFKA TOPIC` ingestor | optional | positive integer | driver; best effort | no | none |
| `fetch.wait.max.ms` | quoted | `INGESTOR` | `KAFKA TOPIC` ingestor | optional | unsigned integer | driver; best effort | no | none |
| `heartbeat.interval.ms` | quoted | `INGESTOR` | `KAFKA TOPIC` ingestor | optional | positive integer | driver; best effort | no | none |
| `linger.ms` | quoted | `EMITTER` | `KAFKA TOPIC` emitter | optional | unsigned integer | driver; best effort | no | none |
| `max.partition.fetch.bytes` | quoted | `INGESTOR` | `KAFKA TOPIC` ingestor | optional; default `1048576` | positive integer | driver; best effort | no | none |
| `message.max.bytes` | quoted | `CONFIG` | every use of this block | optional | positive integer | driver; best effort | no | none |
| `queue.buffering.max.kbytes` | quoted | `EMITTER` | `KAFKA TOPIC` emitter | optional; default `1048576` | positive integer | driver; best effort | no | none |
| `queue.buffering.max.messages` | quoted | `EMITTER` | `KAFKA TOPIC` emitter | optional | unsigned integer | driver; best effort | no | none |
| `queued.max.messages.kbytes` | quoted | `INGESTOR` | `KAFKA TOPIC` ingestor | optional; default `65536` | positive integer | driver; best effort | no | none |
| `queued.min.messages` | quoted | `INGESTOR` | `KAFKA TOPIC` ingestor | optional; default `100000` | positive integer | driver; best effort | no | none |
| `receive.message.max.bytes` | quoted | `CONFIG` | every use of this block | optional | positive integer | driver; best effort | no | none |
| `sasl.mechanism` | quoted | `CONFIG` | every use of this block | optional | string | driver; best effort | no | none |
| `sasl.oauthbearer.config` | quoted | `CONFIG` | every use of this block | optional | string | driver; best effort | yes | none |
| `sasl.password` | quoted | `CONFIG` | every use of this block | optional | string | driver; best effort | yes | none |
| `sasl.username` | quoted | `CONFIG` | every use of this block | optional | string | driver; best effort | yes | none |
| `security.protocol` | quoted | `CONFIG` | every use of this block | optional | string | driver; best effort | no | none |
| `session.timeout.ms` | quoted | `INGESTOR` | `KAFKA TOPIC` ingestor | optional | positive integer | driver; best effort | no | none |
| `socket.timeout.ms` | quoted | `CONFIG` | every use of this block | optional | positive, schedulable whole milliseconds | driver; best effort | no | none |
| `ssl.ca.location` | quoted | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | driver; best effort | no | driver file |
| `ssl.certificate.location` | quoted | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | driver; best effort | no | driver file |
| `ssl.key.location` | quoted | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | driver; best effort | no | driver file |
| `ssl.key.password` | quoted | `CONFIG` | every use of this block | optional | string | driver; best effort | yes | none |
| `ssl.key.pem` | quoted | `CONFIG` | every use of this block | optional | string | driver; best effort | yes | none |

Delegated property namespaces: all driver property names. Reserved keys: `auto.offset.reset`, `delivery.report.only.error`, `enable.auto.commit`, `enable.partition.eof`, `group.id`.

`auto.offset.reset` is set by a statement: write START AT on the consumer group of the KAFKA TOPIC ingestor.

A property the driver reads under more than one name is accepted under one; the client refuses the other.

| Refused driver name | Accepted name |
| --- | --- |
| `compression.codec` | `compression.type` |
| `fetch.message.max.bytes` | `max.partition.fetch.bytes` |
| `max.in.flight` | `max.in.flight.requests.per.connection` |
| `message.send.max.retries` | `retries` |
| `message.timeout.ms` | `delivery.timeout.ms` |
| `metadata.broker.list` | `bootstrap.servers` |
| `queue.buffering.max.ms` | `linger.ms` |
| `request.required.acks` | `acks` |
| `sasl.mechanisms` | `sasl.mechanism` |
| `sasl.oauthbearer.client.id` | `sasl.oauthbearer.client.credentials.client.id` |
| `sasl.oauthbearer.client.secret` | `sasl.oauthbearer.client.credentials.client.secret` |

The driver also strips its `topic.` prefix from a key that names none of its own properties and reads the rest as a property name, so the client refuses a key written under the prefix, except the driver's own properties whose names begin with it: `topic.blacklist`, `topic.metadata.propagation.max.ms`, `topic.metadata.refresh.fast.cnt`, `topic.metadata.refresh.fast.interval.ms`, `topic.metadata.refresh.interval.ms`, `topic.metadata.refresh.sparse`.

### PULSAR client

| Capability | Declaration |
| --- | --- |
| Kind | PULSAR |
| Connection pooling | unpooled |
| CONFIG owner class | Nervix |
| Statement options | No entity-specific options. |

| Key | Written | Block | Readers | Presence | Value | Owner | Confidential | File role |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `addr` | without quotes | `CONFIG` | every use of this block | required | URL (pulsar or pulsar+ssl) | Nervix; strict | no | none |
| `auth_token` | without quotes | `CONFIG` | every use of this block | optional | string | Nervix; strict | yes | none |
| `max_message_size` | without quotes | `CONFIG` | every use of this block | required | positive integer | Nervix; strict | no | none |
| `namespace` | without quotes | `CONFIG` | every use of this block | optional; default `public/default` | tenant/namespace | Nervix; strict | no | none |
| `tls_allow_insecure_connection` | without quotes | `CONFIG` | every use of this block | optional; requires `addr` to use `pulsar+ssl` | boolean | Nervix; strict | no | none |
| `tls_ca_file` | without quotes | `CONFIG` | every use of this block | optional; requires `addr` to use `pulsar+ssl` | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS trust; follows the connector's documented root policy |
| `tls_cert_file` | without quotes | `CONFIG` | every use of this block | optional; requires `addr` to use `pulsar+ssl` | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS certificate; requires tls_key_file |
| `tls_hostname_verification_enabled` | without quotes | `CONFIG` | every use of this block | optional; requires `addr` to use `pulsar+ssl` | boolean | Nervix; strict | no | none |
| `tls_key_file` | without quotes | `CONFIG` | every use of this block | optional; requires `addr` to use `pulsar+ssl` | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS private key; requires tls_cert_file |

Delegated property namespaces: none; only declared keys are accepted. Reserved keys: none.

### RABBITMQ client

| Capability | Declaration |
| --- | --- |
| Kind | RABBITMQ |
| Connection pooling | unpooled |
| CONFIG owner class | Nervix; address query delegated to driver |
| Statement options | No entity-specific options. |

| Key | Written | Block | Readers | Presence | Value | Owner | Confidential | File role |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `addr` | without quotes | `CONFIG` | every use of this block | required | driver address, including its delegated query options | Nervix; strict | no | none |
| `connect_timeout_ms` | without quotes | `CONFIG` | every use of this block | optional | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `max_message_size` | without quotes | `INGESTOR` | `RABBITMQ QUEUE` ingestor | required | positive integer | Nervix; strict | no | none |
| `no_ack_buffer_messages` | without quotes | `INGESTOR` | `RABBITMQ QUEUE` ingestor | optional; default `8` | positive integer | Nervix; strict | no | none |
| `timeout_ms` | without quotes | `CONFIG` | every use of this block | optional | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `tls_ca_file` | without quotes | `CONFIG` | every use of this block | optional; requires `addr` to use `amqps` | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS trust; follows the connector's documented root policy |
| `tls_cert_file` | without quotes | `CONFIG` | every use of this block | optional; requires `addr` to use `amqps` | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS certificate; requires tls_key_file |
| `tls_key_file` | without quotes | `CONFIG` | every use of this block | optional; requires `addr` to use `amqps` | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS private key; requires tls_cert_file |

Delegated property namespaces: none; only declared keys are accepted. Reserved keys: none.

### REDIS client

| Capability | Declaration |
| --- | --- |
| Kind | REDIS |
| Connection pooling | pooled; explicit POOL SIZE MIN &lt;minimum&gt; MAX &lt;maximum&gt; |
| CONFIG owner class | Nervix; address query delegated to driver |
| Statement options | No entity-specific options. |

| Key | Written | Block | Readers | Presence | Value | Owner | Confidential | File role |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `addr` | without quotes | `CONFIG` | every use of this block | required | driver address, including its delegated query options | Nervix; strict | no | none |
| `connect_timeout_ms` | without quotes | `CONFIG` | every use of this block | optional | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `idle_timeout_ms` | without quotes | `CONFIG` | every use of this block | optional | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `max_message_size` | without quotes | `CONFIG` | every use of this block | optional | positive integer | Nervix; strict | no | none |
| `pool_idle_timeout_ms` | without quotes | `CONFIG` | every use of this block | optional; default `600000` | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `pool_max_lifetime_ms` | without quotes | `CONFIG` | every use of this block | optional; default `1800000` | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `timeout_ms` | without quotes | `EMITTER` | `REDIS PUBSUB` emitter | optional | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `tls_ca_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS trust; follows the connector's documented root policy |
| `tls_cert_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS certificate; requires tls_key_file |
| `tls_key_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS private key; requires tls_cert_file |

Delegated property namespaces: none; only declared keys are accepted. Reserved keys: none.

### MQTT client

| Capability | Declaration |
| --- | --- |
| Kind | MQTT |
| Connection pooling | unpooled |
| CONFIG owner class | Nervix |
| Statement options | No entity-specific options. |

| Key | Written | Block | Readers | Presence | Value | Owner | Confidential | File role |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `addr` | without quotes | `CONFIG` | every use of this block | required | URL naming only a host and a port (mqtt or mqtts) | Nervix; strict | no | none |
| `client_id` | without quotes | `CONFIG` | every use of this block | optional | string | Nervix; strict | no | none |
| `keep_alive_ms` | without quotes | `CONFIG` | every use of this block | optional; default `60000` | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `max_packet_size` | without quotes | `INGESTOR` | `MQTT TOPIC` ingestor | optional; default `10240` | positive integer | Nervix; strict | no | none |
| `password` | without quotes | `CONFIG` | every use of this block | optional | string | Nervix; strict | yes | none |
| `tls_ca_file` | without quotes | `CONFIG` | every use of this block | required when `addr` uses `mqtts`; refused otherwise | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS trust; follows the connector's documented root policy |
| `tls_cert_file` | without quotes | `CONFIG` | every use of this block | optional; requires `addr` to use `mqtts` | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS certificate; requires tls_key_file |
| `tls_key_file` | without quotes | `CONFIG` | every use of this block | optional; requires `addr` to use `mqtts` | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS private key; requires tls_cert_file |
| `username` | without quotes | `CONFIG` | every use of this block | optional | string | Nervix; strict | no | none |

Delegated property namespaces: none; only declared keys are accepted. Reserved keys: none.

### NATS client

| Capability | Declaration |
| --- | --- |
| Kind | NATS |
| Connection pooling | unpooled |
| CONFIG owner class | Nervix; address query delegated to driver |
| Statement options | No entity-specific options. |

| Key | Written | Block | Readers | Presence | Value | Owner | Confidential | File role |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `addr` | without quotes | `CONFIG` | every use of this block | required | driver address, including its delegated query options | Nervix; strict | no | none |
| `credentials_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | yes | driver file |
| `max_message_size` | without quotes | `CONFIG` | every use of this block | required | positive integer | Nervix; strict | no | none |
| `max_pull_bytes` | without quotes | `INGESTOR` | `NATS STREAM` ingestor | required | positive integer | Nervix; strict | no | none |
| `nkey_seed` | without quotes | `CONFIG` | every use of this block | optional | string | Nervix; strict | yes | none |
| `timeout_ms` | without quotes | `CONFIG` | `NATS STREAM` ingestor and `NATS SUBJECT` emitter | optional | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `tls_ca_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS trust; follows the connector's documented root policy |
| `tls_cert_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS certificate; requires tls_key_file |
| `tls_key_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS private key; requires tls_cert_file |
| `token` | without quotes | `CONFIG` | every use of this block | optional | string | Nervix; strict | yes | none |

Delegated property namespaces: none; only declared keys are accepted. Reserved keys: none.

| Capability | Declaration |
| --- | --- |
| Additional declared constraints | Mutually exclusive CONFIG keys: credentials_file, nkey_seed, token. |

### ZEROMQ client

| Capability | Declaration |
| --- | --- |
| Kind | ZEROMQ |
| Connection pooling | unpooled |
| CONFIG owner class | Nervix |
| Statement options | No entity-specific options. |

| Key | Written | Block | Readers | Presence | Value | Owner | Confidential | File role |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `addr` | without quotes | `CONFIG` | every use of this block | required | string | Nervix; strict | no | none |
| `bind` | without quotes | `CONFIG` | every use of this block | optional | boolean | Nervix; strict | no | none |
| `connect_timeout_ms` | without quotes | `CONFIG` | every use of this block | optional | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `handshake_timeout_ms` | without quotes | `CONFIG` | every use of this block | required when `bind` is true | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `max_connections` | without quotes | `CONFIG` | every use of this block | required when `bind` is true | positive integer | Nervix; strict | no | none |
| `max_message_size` | without quotes | `CONFIG` | every use of this block | required | positive integer | Nervix; strict | no | none |
| `timeout_ms` | without quotes | `CONFIG` | every use of this block | optional | positive, schedulable whole milliseconds | Nervix; strict | no | none |

Delegated property namespaces: none; only declared keys are accepted. Reserved keys: none.

### SQS client

| Capability | Declaration |
| --- | --- |
| Kind | SQS |
| Connection pooling | unpooled |
| CONFIG owner class | Nervix |
| Statement options | No entity-specific options. |

| Key | Written | Block | Readers | Presence | Value | Owner | Confidential | File role |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `access_key_id` | without quotes | `CONFIG` | every use of this block | required | string | Nervix; strict | yes | none |
| `endpoint` | without quotes | `CONFIG` | every use of this block | required | URL (http or https) | Nervix; strict | no | none |
| `region` | without quotes | `CONFIG` | every use of this block | required | string | Nervix; strict | no | none |
| `secret_access_key` | without quotes | `CONFIG` | every use of this block | required | string | Nervix; strict | yes | none |
| `session_token` | without quotes | `CONFIG` | every use of this block | optional | string | Nervix; strict | yes | none |
| `timeout_ms` | without quotes | `CONFIG` | every use of this block | optional | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `tls_ca_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS trust; follows the connector's documented root policy |

Delegated property namespaces: none; only declared keys are accepted. Reserved keys: none.

### SYSLOG client

| Capability | Declaration |
| --- | --- |
| Kind | SYSLOG |
| Connection pooling | unpooled |
| CONFIG owner class | Nervix |
| Statement options | No entity-specific options. |

| Key | Written | Block | Readers | Presence | Value | Owner | Confidential | File role |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `addr` | without quotes | `CONFIG` | every use of this block | required | host:port | Nervix; strict | no | none |
| `connect_timeout_ms` | without quotes | `CONFIG` | every use of this block | optional | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `framing` | without quotes | `CONFIG` | every use of this block | optional when `protocol` is tcp or tls | octet-counting or non-transparent | Nervix; strict | no | none |
| `idle_timeout_ms` | without quotes | `INGESTOR` | `SYSLOG LISTENER` ingestor | optional when `protocol` is tcp or tls | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `max_connections` | without quotes | `INGESTOR` | `SYSLOG LISTENER` ingestor | required when `protocol` is tcp or tls | positive integer | Nervix; strict | no | none |
| `max_message_size` | without quotes | `INGESTOR` | `SYSLOG LISTENER` ingestor | optional; default `131072` | positive integer | Nervix; strict | no | none |
| `protocol` | without quotes | `CONFIG` | every use of this block | required | udp or tcp or tls | Nervix; strict | no | none |
| `timeout_ms` | without quotes | `EMITTER` | `SYSLOG COLLECTOR` emitter | optional | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `tls_ca_file` | without quotes | `EMITTER` | `SYSLOG COLLECTOR` emitter | optional when `protocol` is tls | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS trust; follows the connector's documented root policy |
| `tls_cert_file` | without quotes | `CONFIG` | every use of this block | optional when `protocol` is tls | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS certificate; requires tls_key_file |
| `tls_client_ca_file` | without quotes | `INGESTOR` | `SYSLOG LISTENER` ingestor | optional when `protocol` is tls | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS trust; follows the connector's documented root policy |
| `tls_key_file` | without quotes | `CONFIG` | every use of this block | optional when `protocol` is tls | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS private key; requires tls_cert_file |

Delegated property namespaces: none; only declared keys are accepted. Reserved keys: none.

### PROMETHEUS client

| Capability | Declaration |
| --- | --- |
| Kind | PROMETHEUS |
| Connection pooling | unpooled |
| CONFIG owner class | Nervix |
| Statement options | No entity-specific options. |

| Key | Written | Block | Readers | Presence | Value | Owner | Confidential | File role |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `addr` | without quotes | `CONFIG` | every use of this block | required | URL (http or https) | Nervix; strict | no | none |
| `http2_connection_window_bytes` | without quotes | `CONFIG` | every use of this block | optional; default `5242880` | positive integer of at most 2147483647 bytes | Nervix; strict | no | none |
| `http2_stream_window_bytes` | without quotes | `CONFIG` | every use of this block | optional; default `2097152` | positive integer of at most 2147483647 bytes | Nervix; strict | no | none |
| `timeout_ms` | without quotes | `CONFIG` | every use of this block | required | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `tls_ca_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS trust; follows the connector's documented root policy |
| `tls_cert_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS certificate; requires tls_key_file |
| `tls_key_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS private key; requires tls_cert_file |

Delegated property namespaces: none; only declared keys are accepted. Reserved keys: none.

### SENTRY client

| Capability | Declaration |
| --- | --- |
| Kind | SENTRY |
| Connection pooling | unpooled |
| CONFIG owner class | Nervix |
| Statement options | No entity-specific options. |

| Key | Written | Block | Readers | Presence | Value | Owner | Confidential | File role |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `dsn` | without quotes | `CONFIG` | every use of this block | required | URL (http or https) | Nervix; strict | yes | none |
| `http2_connection_window_bytes` | without quotes | `CONFIG` | every use of this block | optional; default `5242880` | positive integer of at most 2147483647 bytes | Nervix; strict | no | none |
| `http2_stream_window_bytes` | without quotes | `CONFIG` | every use of this block | optional; default `2097152` | positive integer of at most 2147483647 bytes | Nervix; strict | no | none |
| `timeout_ms` | without quotes | `CONFIG` | every use of this block | required | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `tls_ca_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS trust; follows the connector's documented root policy |
| `tls_cert_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS certificate; requires tls_key_file |
| `tls_key_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS private key; requires tls_cert_file |

Delegated property namespaces: none; only declared keys are accepted. Reserved keys: none.

### OTEL client

| Capability | Declaration |
| --- | --- |
| Kind | OTEL |
| Connection pooling | unpooled |
| CONFIG owner class | Nervix |
| Statement options | No entity-specific options. |

| Key | Written | Block | Readers | Presence | Value | Owner | Confidential | File role |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `compression` | without quotes | `CONFIG` | every use of this block | optional | gzip | Nervix; strict | no | none |
| `endpoint` | without quotes | `CONFIG` | every use of this block | required | URL (http or https) | Nervix; strict | no | none |
| `headers` | without quotes | `CONFIG` | every use of this block | optional | comma-separated name=percent-encoded-value pairs | Nervix; strict | yes | none |
| `http2_connection_window_bytes` | without quotes | `CONFIG` | every use of this block | optional; default `5242880` | positive integer of at most 2147483647 bytes | Nervix; strict | no | none |
| `http2_stream_window_bytes` | without quotes | `CONFIG` | every use of this block | optional; default `2097152` | positive integer of at most 2147483647 bytes | Nervix; strict | no | none |
| `protocol` | without quotes | `CONFIG` | every use of this block | required | grpc or http/protobuf | Nervix; strict | no | none |
| `timeout_ms` | without quotes | `CONFIG` | every use of this block | required | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `tls_ca_file` | without quotes | `CONFIG` | every use of this block | optional; requires `endpoint` to use `https` | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS trust; follows the connector's documented root policy |
| `tls_cert_file` | without quotes | `CONFIG` | every use of this block | optional; requires `endpoint` to use `https` | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS certificate; requires tls_key_file |
| `tls_key_file` | without quotes | `CONFIG` | every use of this block | optional; requires `endpoint` to use `https` | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS private key; requires tls_cert_file |

Delegated property namespaces: none; only declared keys are accepted. Reserved keys: none.

| Capability | Declaration |
| --- | --- |
| Additional declared constraints | comma-separated key=value pairs; split at the first '='; trim surrounding whitespace; lowercase keys; percent-decode values once as UTF-8; keep literal plus signs; empty input means no headers<br>tls_ca_file, tls_cert_file and tls_key_file require an https endpoint for both grpc and http/protobuf; tls_cert_file and tls_key_file must occur together |

### CLICKHOUSE client

| Capability | Declaration |
| --- | --- |
| Kind | CLICKHOUSE |
| Connection pooling | unpooled |
| CONFIG owner class | Nervix |
| Statement options | `MAX REQUESTS 16` (positive count); optional; omitted when unset |

| Key | Written | Block | Readers | Presence | Value | Owner | Confidential | File role |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `addr` | without quotes | `CONFIG` | every use of this block | required | URL (http or https) | Nervix; strict | no | none |
| `database` | without quotes | `CONFIG` | every use of this block | optional | string | Nervix; strict | no | none |
| `password` | without quotes | `CONFIG` | every use of this block | optional | string | Nervix; strict | yes | none |
| `pool_idle_timeout_ms` | without quotes | `CONFIG` | every use of this block | optional; default `2000` | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `tcp_keepalive_ms` | without quotes | `CONFIG` | every use of this block | optional; default `60000` | whole seconds from 1000 through 32767000 milliseconds | Nervix; strict | no | none |
| `timeout_ms` | without quotes | `CONFIG` | every use of this block | required | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `tls_ca_file` | without quotes | `CONFIG` | every use of this block | required when `addr` uses `https` | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS trust; follows the connector's documented root policy |
| `tls_cert_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS certificate; requires tls_key_file |
| `tls_key_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS private key; requires tls_cert_file |
| `user` | without quotes | `CONFIG` | every use of this block | optional | string | Nervix; strict | no | none |

Delegated property namespaces: none; only declared keys are accepted. Reserved keys: none.

### BIGQUERY client

| Capability | Declaration |
| --- | --- |
| Kind | BIGQUERY |
| Connection pooling | unpooled |
| CONFIG owner class | Nervix |
| Statement options | `MAX REQUESTS 16` (positive count); required |

| Key | Written | Block | Readers | Presence | Value | Owner | Confidential | File role |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `connect_timeout_ms` | without quotes | `CONFIG` | every use of this block | required | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `dataset` | without quotes | `CONFIG` | every use of this block | required | string | Nervix; strict | no | none |
| `endpoint` | without quotes | `CONFIG` | every use of this block | required | origin URL with only a scheme, host and optional port (https) | Nervix; strict | no | none |
| `project` | without quotes | `CONFIG` | every use of this block | required | string | Nervix; strict | no | none |
| `timeout_ms` | without quotes | `EMITTER` | `BIGQUERY TABLE` emitter | required | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `tls_ca_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS trust; follows the connector's documented root policy; only from the resource the client mounts with MOUNT |
| `token_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | yes | access token; one line and nothing else; only from the resource the client mounts with MOUNT |
| `workload_service_account` | without quotes | `CONFIG` | every use of this block | optional | string | Nervix; strict | no | none |
| `write_endpoint` | without quotes | `EMITTER` | `BIGQUERY TABLE` emitter | required | origin URL with only a scheme, host and optional port (https) | Nervix; strict | no | none |

Delegated property namespaces: none; only declared keys are accepted. Reserved keys: none.

| Capability | Declaration |
| --- | --- |
| Additional declared constraints | workload_service_account is the e-mail address of one Google service account, such as writer@my-project.iam.gserviceaccount.com<br>a client that names workload_service_account sends its credential to Google alone: endpoint is https://bigquery.googleapis.com or https://bigquery.LOCATION.rep.googleapis.com, and write_endpoint is https://bigquerystorage.googleapis.com or https://bigquerystorage.LOCATION.rep.googleapis.com<br>Mutually exclusive CONFIG keys: tls_ca_file, workload_service_account.<br>Required CONFIG choice (exactly one complete group): `token_file` or `workload_service_account`.<br>Written for one use, with exactly one of these blocks: EMITTER. |

### POSTGRES client

| Capability | Declaration |
| --- | --- |
| Kind | POSTGRES |
| Connection pooling | pooled; explicit POOL SIZE MIN &lt;minimum&gt; MAX &lt;maximum&gt; |
| CONFIG owner class | Nervix; address query delegated to driver |
| Statement options | No entity-specific options. |

| Key | Written | Block | Readers | Presence | Value | Owner | Confidential | File role |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `addr` | without quotes | `CONFIG` | every use of this block | required | driver URL (postgres or postgresql); Nervix owns `sslmode` set once to disable or verify-full; the driver reads its other query options | Nervix; strict | no | none |
| `pool_acquire_timeout_ms` | without quotes | `CONFIG` | every use of this block | optional; default `30000` | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `pool_idle_timeout_ms` | without quotes | `CONFIG` | every use of this block | optional; default `600000` | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `pool_max_lifetime_ms` | without quotes | `CONFIG` | every use of this block | optional; default `1800000` | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `pool_test_before_acquire` | without quotes | `CONFIG` | every use of this block | optional; default `true` | boolean | Nervix; strict | no | none |
| `timeout_ms` | without quotes | `CONFIG` | every use of this block | optional | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `tls_ca_file` | without quotes | `CONFIG` | every use of this block | optional; requires `addr` to set `sslmode=verify-full` | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS trust; follows the connector's documented root policy |
| `tls_cert_file` | without quotes | `CONFIG` | every use of this block | optional; requires `addr` to set `sslmode=verify-full` | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS certificate; requires tls_key_file |
| `tls_key_file` | without quotes | `CONFIG` | every use of this block | optional; requires `addr` to set `sslmode=verify-full` | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS private key; requires tls_cert_file |

Delegated property namespaces: none; only declared keys are accepted. Reserved keys: none.

### MYSQL client

| Capability | Declaration |
| --- | --- |
| Kind | MYSQL |
| Connection pooling | pooled; explicit POOL SIZE MIN &lt;minimum&gt; MAX &lt;maximum&gt; |
| CONFIG owner class | Nervix; address query delegated to driver |
| Statement options | No entity-specific options. |

| Key | Written | Block | Readers | Presence | Value | Owner | Confidential | File role |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `addr` | without quotes | `CONFIG` | every use of this block | required | driver address, including its delegated query options | Nervix; strict | no | none |
| `pool_acquire_timeout_ms` | without quotes | `CONFIG` | every use of this block | optional; default `30000` | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `pool_idle_timeout_ms` | without quotes | `CONFIG` | every use of this block | optional; default `0` | nonnegative, schedulable whole milliseconds | Nervix; strict | no | none |
| `pool_maintenance_interval_ms` | without quotes | `CONFIG` | every use of this block | optional; default `1000` | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `pool_max_lifetime_ms` | without quotes | `CONFIG` | every use of this block | optional | positive, schedulable whole seconds written in milliseconds | Nervix; strict | no | none |
| `timeout_ms` | without quotes | `CONFIG` | every use of this block | optional | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `tls_ca_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS trust; follows the connector's documented root policy |
| `tls_cert_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS certificate; requires tls_key_file |
| `tls_key_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS private key; requires tls_cert_file |

Delegated property namespaces: none; only declared keys are accepted. Reserved keys: none.

### MONGODB client

| Capability | Declaration |
| --- | --- |
| Kind | MONGODB |
| Connection pooling | pooled; explicit POOL SIZE MIN &lt;minimum&gt; MAX &lt;maximum&gt; |
| CONFIG owner class | Nervix; address query delegated to driver |
| Statement options | No entity-specific options. |

| Key | Written | Block | Readers | Presence | Value | Owner | Confidential | File role |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `addr` | without quotes | `CONFIG` | every use of this block | required | driver address, including its delegated query options | Nervix; strict | no | none |
| `database` | without quotes | `CONFIG` | every use of this block | optional | string | Nervix; strict | no | none |
| `tls_ca_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS trust; follows the connector's documented root policy |
| `tls_cert_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS certificate; requires tls_key_file |
| `tls_key_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS private key; requires tls_cert_file |

Delegated property namespaces: none; only declared keys are accepted. Reserved keys: none.

### SNOWFLAKE client

| Capability | Declaration |
| --- | --- |
| Kind | SNOWFLAKE |
| Connection pooling | unpooled |
| CONFIG owner class | Nervix |
| Statement options | `MAX REQUESTS 16` (positive count); required |

| Key | Written | Block | Readers | Presence | Value | Owner | Confidential | File role |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `account` | without quotes | `CONFIG` | every use of this block | optional | string | Nervix; strict | no | none |
| `connect_timeout_ms` | without quotes | `CONFIG` | every use of this block | required | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `database` | without quotes | `CONFIG` | every use of this block | required | string | Nervix; strict | no | none |
| `endpoint` | without quotes | `CONFIG` | every use of this block | required | origin URL with only a scheme, host and optional port (https) | Nervix; strict | no | none |
| `http2_connection_window_bytes` | without quotes | `CONFIG` | every use of this block | optional; default `5242880` | positive integer of at most 2147483647 bytes | Nervix; strict | no | none |
| `http2_stream_window_bytes` | without quotes | `CONFIG` | every use of this block | optional; default `2097152` | positive integer of at most 2147483647 bytes | Nervix; strict | no | none |
| `private_key_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | yes | TLS private key; requires tls_cert_file; only from the resource the client mounts with MOUNT |
| `role` | without quotes | `CONFIG` | every use of this block | required | string | Nervix; strict | no | none |
| `schema` | without quotes | `CONFIG` | every use of this block | required | string | Nervix; strict | no | none |
| `status_interval_ms` | without quotes | `CONFIG` | every use of this block | required | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `timeout_ms` | without quotes | `EMITTER` | every use of this block | required | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `tls_ca_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS trust; follows the connector's documented root policy; only from the resource the client mounts with MOUNT |
| `token_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | yes | access token; one line and nothing else; only from the resource the client mounts with MOUNT |
| `user` | without quotes | `CONFIG` | every use of this block | optional | string | Nervix; strict | no | none |
| `warehouse` | without quotes | `CONFIG` | every use of this block | required | string | Nervix; strict | no | none |

Delegated property namespaces: none; only declared keys are accepted. Reserved keys: none.

| Capability | Declaration |
| --- | --- |
| Additional declared constraints | database, role, schema and warehouse each name one object exactly as Snowflake stores it, upper and lower case included<br>a Snowflake name of 1 through 255 characters, without a control character, two double quotes in a row or a backslash before a double quote<br>an explicit Snowflake account identifier of 1 through 255 ASCII characters (ORG-ACCOUNT, ORG.ACCOUNT or a bare account locator without a URL, region, cloud suffix or domain name)<br>an explicit Snowflake user name of 1 through 255 ASCII characters starting with a letter, digit or '_', using only letters, digits, '_', '$' or '-' (no periods, spaces or quotes)<br>Required CONFIG choice (exactly one complete group): `token_file` or (`account` + `private_key_file` + `user`).<br>Written for one use, with exactly one of these blocks: EMITTER. |

### S3 client

| Capability | Declaration |
| --- | --- |
| Kind | S3 |
| Connection pooling | unpooled |
| CONFIG owner class | declared keys and driver-delegated property namespaces |
| Statement options | No entity-specific options. |

| Key | Written | Block | Readers | Presence | Value | Owner | Confidential | File role |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `access_key_id` | without quotes | `CONFIG` | every use of this block | optional | string | Nervix; strict | yes | none |
| `allow_anonymous` | without quotes | `CONFIG` | every use of this block | optional | boolean | Nervix; strict | no | none |
| `client_region` | without quotes | `CONFIG` | every use of this block | optional | string | Nervix; strict | no | none |
| `disable_config_load` | without quotes | `CONFIG` | every use of this block | optional | boolean | Nervix; strict | no | none |
| `disable_ec2_metadata` | without quotes | `CONFIG` | every use of this block | optional | boolean | Nervix; strict | no | none |
| `endpoint` | without quotes | `CONFIG` | every use of this block | optional | URL (http or https) | Nervix; strict | no | none |
| `path_style_access` | without quotes | `CONFIG` | every use of this block | optional | boolean | Nervix; strict | no | none |
| `region` | without quotes | `CONFIG` | every use of this block | optional | string | Nervix; strict | no | none |
| `secret_access_key` | without quotes | `CONFIG` | every use of this block | optional | string | Nervix; strict | yes | none |
| `session_token` | without quotes | `CONFIG` | every use of this block | optional | string | Nervix; strict | yes | none |
| `timeout_ms` | without quotes | `CONFIG` | every use of this block | optional | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `tls_ca_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS trust; follows the connector's documented root policy |
| `tls_cert_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS certificate; requires tls_key_file |
| `tls_key_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS private key; requires tls_cert_file |

Delegated property namespaces: s3.*, client.*. Reserved keys: none.

### GCS client

| Capability | Declaration |
| --- | --- |
| Kind | GCS |
| Connection pooling | unpooled |
| CONFIG owner class | declared keys and driver-delegated property namespaces |
| Statement options | No entity-specific options. |

| Key | Written | Block | Readers | Presence | Value | Owner | Confidential | File role |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `allow_anonymous` | without quotes | `CONFIG` | every use of this block | optional | boolean | Nervix; strict | no | none |
| `credentials_json` | without quotes | `CONFIG` | every use of this block | optional | string | Nervix; strict | yes | none |
| `disable_config_load` | without quotes | `CONFIG` | every use of this block | optional | boolean | Nervix; strict | no | none |
| `disable_vm_metadata` | without quotes | `CONFIG` | every use of this block | optional | boolean | Nervix; strict | no | none |
| `no_auth` | without quotes | `CONFIG` | every use of this block | optional | boolean | Nervix; strict | no | none |
| `service_path` | without quotes | `CONFIG` | every use of this block | optional | URL (http or https) | Nervix; strict | no | none |
| `timeout_ms` | without quotes | `CONFIG` | every use of this block | optional | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `tls_ca_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS trust; follows the connector's documented root policy |
| `tls_cert_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS certificate; requires tls_key_file |
| `tls_key_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS private key; requires tls_cert_file |
| `token` | without quotes | `CONFIG` | every use of this block | optional | string | Nervix; strict | yes | none |

Delegated property namespaces: gcs.*. Reserved keys: none.

### AZURE_BLOB client

| Capability | Declaration |
| --- | --- |
| Kind | AZURE_BLOB |
| Connection pooling | unpooled |
| CONFIG owner class | declared keys and driver-delegated property namespaces |
| Statement options | No entity-specific options. |

| Key | Written | Block | Readers | Presence | Value | Owner | Confidential | File role |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `account_key` | without quotes | `CONFIG` | every use of this block | optional | string | Nervix; strict | yes | none |
| `account_name` | without quotes | `CONFIG` | every use of this block | optional | string | Nervix; strict | no | none |
| `authority_host` | without quotes | `CONFIG` | every use of this block | optional | string | Nervix; strict | no | none |
| `client_id` | without quotes | `CONFIG` | every use of this block | optional | string | Nervix; strict | no | none |
| `client_secret` | without quotes | `CONFIG` | every use of this block | optional | string | Nervix; strict | yes | none |
| `sas_token` | without quotes | `CONFIG` | every use of this block | optional | string | Nervix; strict | yes | none |
| `tenant_id` | without quotes | `CONFIG` | every use of this block | optional | string | Nervix; strict | no | none |
| `timeout_ms` | without quotes | `CONFIG` | every use of this block | optional | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `tls_ca_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS trust; follows the connector's documented root policy |
| `tls_cert_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS certificate; requires tls_key_file |
| `tls_key_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS private key; requires tls_cert_file |

Delegated property namespaces: adls.*. Reserved keys: none.

### ICEBERG_REST client

| Capability | Declaration |
| --- | --- |
| Kind | ICEBERG_REST |
| Connection pooling | unpooled |
| CONFIG owner class | declared keys and driver-delegated property namespaces |
| Statement options | No entity-specific options. |

| Key | Written | Block | Readers | Presence | Value | Owner | Confidential | File role |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `audience` | quoted | `CONFIG` | every use of this block | optional | string | driver; best effort | no | none |
| `credential` | quoted | `CONFIG` | every use of this block | optional | string | driver; best effort | yes | none |
| `disable-header-redaction` | quoted | `CONFIG` | every use of this block | optional | boolean | driver; best effort | no | none |
| `oauth2-server-uri` | quoted | `CONFIG` | every use of this block | optional | URL (http or https) | Nervix; strict | no | none |
| `prefix` | quoted | `CONFIG` | every use of this block | optional | string | driver; best effort | no | none |
| `resource` | quoted | `CONFIG` | every use of this block | optional | string | driver; best effort | no | none |
| `scope` | quoted | `CONFIG` | every use of this block | optional | string | driver; best effort | no | none |
| `tls_ca_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS trust; follows the connector's documented root policy |
| `tls_cert_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS certificate; requires tls_key_file |
| `tls_key_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS private key; requires tls_cert_file |
| `token` | quoted | `CONFIG` | every use of this block | optional | string | driver; best effort | yes | none |
| `uri` | without quotes | `CONFIG` | every use of this block | required | URL (http or https) | Nervix; strict | no | none |
| `warehouse` | without quotes | `CONFIG` | every use of this block | optional | string | Nervix; strict | no | none |

Delegated property namespaces: header.*, s3.*, client.*, gcs.*, adls.*. Reserved keys: none.

### ELASTICSEARCH client

| Capability | Declaration |
| --- | --- |
| Kind | ELASTICSEARCH |
| Connection pooling | unpooled |
| CONFIG owner class | Nervix |
| Statement options | `MAX REQUESTS 16` (positive count); required |

| Key | Written | Block | Readers | Presence | Value | Owner | Confidential | File role |
| --- | --- | --- | --- | --- | --- | --- | --- | --- |
| `api_key_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | yes | driver file; only from the resource the client mounts with MOUNT |
| `bearer_token_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | yes | access token; one line and nothing else; only from the resource the client mounts with MOUNT |
| `connect_timeout_ms` | without quotes | `CONFIG` | every use of this block | required | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `endpoint` | without quotes | `CONFIG` | every use of this block | required | origin URL with only a scheme, host and optional port (https) | Nervix; strict | no | none |
| `password_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | yes | driver file; only from the resource the client mounts with MOUNT |
| `timeout_ms` | without quotes | `EMITTER` | `ELASTICSEARCH INDEX` emitter and `ELASTICSEARCH DATA STREAM` emitter | required | positive, schedulable whole milliseconds | Nervix; strict | no | none |
| `tls_ca_file` | without quotes | `CONFIG` | every use of this block | optional | file path, with resource mount templates resolved before use | Nervix; strict | no | TLS trust; follows the connector's documented root policy; only from the resource the client mounts with MOUNT |
| `username` | without quotes | `CONFIG` | every use of this block | optional | string | Nervix; strict | no | none |

Delegated property namespaces: none; only declared keys are accepted. Reserved keys: none.

| Capability | Declaration |
| --- | --- |
| Additional declared constraints | Required CONFIG choice (exactly one complete group): `api_key_file` or (`password_file` + `username`) or `bearer_token_file`.<br>Written for one use, with exactly one of these blocks: EMITTER. |
