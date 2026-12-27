@ingestor_listener_replacement
Feature: An ingestor keeps listening while an alteration replaces its running copy
  A NATS subject and a Redis Pub/Sub channel send messages only to listeners present at publish
  time. A change to the decoder keeps the listener through the replacement. The pause mode keeps
  or counts what it receives, and retained readings go out before newly read ones.

  Scenario Outline: <kind> honors <mode> between copies on <nodes> nodes with the same subscription
    Given <broker> is running
    And a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( tenant STRING, seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( tenant string, seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE WIRE JSON CODEC next_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE SCHEMA tenant_key ( tenant STRING );
      CREATE PARAMETRIZER by_tenant SCHEMA tenant_key TTL 5m PARTITIONS 1 MAX BRANCHES 1024 EVICT LRU;
      CREATE RELAY events SCHEMA event PARAMETRIZED BY by_tenant;
      CREATE <client>;
      CREATE <kind> INGESTOR source FROM broker <input> MODE NO ACK
        ON QUIESCE <pause> DECODE USING event_codec
        TO events INHERIT ALL PARAMETRIZED BY by_tenant SET tenant = message.tenant
        FLUSH IMMEDIATE;
      START;
      CREATE SUBSCRIPTION observed TO events;
      """
    Then within "30s" DESCRIBE INGESTOR "source" on the leader node contains
      """
      ready: true
      """
    And the last command output owner is saved as placeholder "source_owner"
    When <message> is published to <address> "replace_{{test_id}}"
      """
      {"tenant":"acme","seq":1}
      """
    Then within "20s" the relay subscription receives the "seq" values of each "tenant" exactly once in order
      """
      acme: 1
      """
    Given the ingestor start of domain "{{domain}}" on node "{{source_owner}}" holds
    When these Plexus commands begin executing in the background
      """
      ALTER <kind> INGESTOR source SET DECODE USING next_codec;
      """
    Then the ingestor start of domain "{{domain}}" on node "{{source_owner}}" reaches its hold
    When <message> is published to <address> "replace_{{test_id}}"
      """
      {"tenant":"acme","seq":2}
      """
    Then within "15s" node "{{source_owner}}" eventually reports describe ingestor "source" as "nervix_ingestor_quiesce_<during>"
    When the ingestor start of domain "{{domain}}" on node "{{source_owner}}" leaves its hold
    Then within "90s" the background Plexus execution reaches a successful outcome
    And within "30s" node "{{source_owner}}" eventually reports describe ingestor "source" as "ready: true"
    When <message> is published to <address> "replace_{{test_id}}"
      """
      {"tenant":"acme","seq":3}
      """
    Then within "15s" the relay subscription receives the "seq" values of each "tenant" exactly once in order
      """
      acme: <received>
      """
    And within "10s" node "{{source_owner}}" eventually reports describe ingestor "source" as "nervix_ingestor_quiesce_dropped_total: <dropped>"
    And the relay subscription does not receive a payload within "1s"

    When "<broker>" publishes numbered readings to "replace_{{test_id}}" starting at 4 as these Plexus commands run
      """
      ALTER <kind> INGESTOR source SET DECODE USING event_codec;
      ALTER <kind> INGESTOR source SET DECODE USING next_codec;
      ALTER <kind> INGESTOR source SET DECODE USING event_codec;
      """
    Then within "30s" node "{{source_owner}}" eventually reports describe ingestor "source" as "ready: true"
    When <message> is published to <address> "replace_{{test_id}}"
      """
      {"tenant":"acme","seq":{{stream_end}}}
      """
    Then within "60s" the relay accounts for the stream from 4 under "<mode>" with <dropped> earlier drops
    And within "10s" node "{{source_owner}}" eventually reports describe ingestor "source" as "nervix_ingestor_quiesce_dropped_total: {{stream_drops}}"
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | nodes | broker | kind         | client                                                                                                                                  | input                                                                       | message           | address | mode   | pause                                        | during              | received | dropped |
      | 1     | NATS   | NATS SUBJECT | NATS CLIENT broker CONFIG { 'addr' = '{{nats_addr}}', 'max_message_size' = 1048576 }                                                    | SUBJECT 'replace_{{test_id}}' QUEUE GROUP 'replace_{{test_id}}' INSTANCES 1 | One NATS message  | subject | BUFFER | BUFFER MAX SIZE 1MiB ON OVERFLOW DROP OLDEST | buffered_records: 1 | 2 3      | 0       |
      | 3     | NATS   | NATS SUBJECT | NATS CLIENT broker CONFIG { 'addr' = '{{nats_addr}}', 'max_message_size' = 1048576 }                                                    | SUBJECT 'replace_{{test_id}}' QUEUE GROUP 'replace_{{test_id}}' INSTANCES 1 | One NATS message  | subject | BUFFER | BUFFER MAX SIZE 1MiB ON OVERFLOW DROP OLDEST | buffered_records: 1 | 2 3      | 0       |
      | 1     | NATS   | NATS SUBJECT | NATS CLIENT broker CONFIG { 'addr' = '{{nats_addr}}', 'max_message_size' = 1048576 }                                                    | SUBJECT 'replace_{{test_id}}' QUEUE GROUP 'replace_{{test_id}}' INSTANCES 1 | One NATS message  | subject | DROP   | DROP                                         | dropped_total: 1    | 3        | 1       |
      | 3     | NATS   | NATS SUBJECT | NATS CLIENT broker CONFIG { 'addr' = '{{nats_addr}}', 'max_message_size' = 1048576 }                                                    | SUBJECT 'replace_{{test_id}}' QUEUE GROUP 'replace_{{test_id}}' INSTANCES 1 | One NATS message  | subject | DROP   | DROP                                         | dropped_total: 1    | 3        | 1       |
      | 1     | Redis  | REDIS PUBSUB | REDIS CLIENT broker POOL SIZE MIN 1 MAX 1 CONFIG { 'addr' = '{{redis_addr}}', 'max_message_size' = 1048576, 'idle_timeout_ms' = 30000 } | CHANNEL 'replace_{{test_id}}'                                               | One Redis message | channel | BUFFER | BUFFER MAX SIZE 1MiB ON OVERFLOW DROP OLDEST | buffered_records: 1 | 2 3      | 0       |
      | 3     | Redis  | REDIS PUBSUB | REDIS CLIENT broker POOL SIZE MIN 1 MAX 1 CONFIG { 'addr' = '{{redis_addr}}', 'max_message_size' = 1048576, 'idle_timeout_ms' = 30000 } | CHANNEL 'replace_{{test_id}}'                                               | One Redis message | channel | BUFFER | BUFFER MAX SIZE 1MiB ON OVERFLOW DROP OLDEST | buffered_records: 1 | 2 3      | 0       |
      | 1     | Redis  | REDIS PUBSUB | REDIS CLIENT broker POOL SIZE MIN 1 MAX 1 CONFIG { 'addr' = '{{redis_addr}}', 'max_message_size' = 1048576, 'idle_timeout_ms' = 30000 } | CHANNEL 'replace_{{test_id}}'                                               | One Redis message | channel | DROP   | DROP                                         | dropped_total: 1    | 3        | 1       |
      | 3     | Redis  | REDIS PUBSUB | REDIS CLIENT broker POOL SIZE MIN 1 MAX 1 CONFIG { 'addr' = '{{redis_addr}}', 'max_message_size' = 1048576, 'idle_timeout_ms' = 30000 } | CHANNEL 'replace_{{test_id}}'                                               | One Redis message | channel | DROP   | DROP                                         | dropped_total: 1    | 3        | 1       |

  Scenario Outline: Redis closes the previous subscription before restarting on <nodes> nodes when <change>
    Given Redis is running
    And a <nodes> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE WIRE JSON CODEC next_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE REDIS CLIENT broker POOL SIZE MIN 1 MAX 1 CONFIG {
        'addr' = '{{redis_addr}}', 'max_message_size' = 1048576, 'idle_timeout_ms' = 30000
      };
      CREATE REDIS PUBSUB INGESTOR source FROM broker CHANNEL 'switch_{{test_id}}_sensor'
        MODE NO ACK <allowance> ON QUIESCE BUFFER MAX SIZE 1MiB ON OVERFLOW DROP OLDEST
        DECODE USING event_codec TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      START;
      CREATE SUBSCRIPTION observed TO events;
      """
    Then within "30s" DESCRIBE INGESTOR "source" on the leader node contains
      """
      ready: true
      """
    And the last command output owner is saved as placeholder "source_owner"
    When Redis message is published to channel "switch_{{test_id}}_sensor"
      """
      {"seq":1}
      """
    Then the relay subscription receives a payload
      """
      "seq":1
      """
    Given the ingestor start of domain "{{domain}}" on node "{{source_owner}}" holds
    When these Plexus commands begin executing in the background
      """
      ALTER REDIS PUBSUB INGESTOR source SET <alteration>;
      """
    Then the ingestor start of domain "{{domain}}" on node "{{source_owner}}" reaches its hold
    When Redis message is published to channel "switch_{{test_id}}_sensor" that no subscription receives
      """
      {"seq":2}
      """
    And the ingestor start of domain "{{domain}}" on node "{{source_owner}}" leaves its hold
    Then within "90s" the background Plexus execution reaches a successful outcome
    And within "30s" node "{{source_owner}}" eventually reports describe ingestor "source" as "ready: true"
    When Redis message is published to channel "switch_{{test_id}}_sensor"
      """
      {"seq":3}
      """
    Then the relay subscription receives a payload
      """
      "seq":3
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | nodes | change                                    | allowance                          | alteration                     |
      | 1     | the subscription changes                  |                                    | PATTERN 'switch_{{test_id}}_*' |
      | 3     | the subscription changes                  |                                    | PATTERN 'switch_{{test_id}}_*' |
      | 1     | the original copy has an input rate limit | RATE LIMIT 10 PER 1s BURST 10 SKIP | DECODE USING next_codec        |
