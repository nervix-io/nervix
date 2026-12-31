Feature: Resource-backed lookups
  Scenario Outline: Hash map lookups load resource records and answer direct queries
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has resource directory "zip_codes_dir" containing
      """
      {
        "lookup.jsonl": "{\"zip\":\"60601\",\"city\":\"Chicago\"}\n{\"zip\":\"10001\",\"city\":\"New York\"}\n"
      }
      """
    And the leader node is configured with these Plexus commands
      """
      CREATE DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE RESOURCE zip_codes;
      UPLOAD RESOURCE zip_codes VERSION '{{zip_codes_dir}}';
      """
    Then the last command output contains
      """
      uploaded resource version 1
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA zip_code_entry (
        zip STRING,
        city STRING
      );

      CREATE WIRE JSON SCHEMA zip_code_entry_wire MODE STRICT (
        zip string,
        city string
      );

      CREATE WIRE JSON CODEC zip_code_entry_codec
        FROM WIRE SCHEMA zip_code_entry_wire
        TO SCHEMA zip_code_entry;

      CREATE HASH MAP zip_codes_by_zip
        KEY zip
        FROM RESOURCE zip_codes VERSION 1
        PATH 'lookup.jsonl'
        DECODE USING zip_code_entry_codec;
      """
    When these Plexus commands are executed
      """
      DESCRIBE HASH MAP zip_codes_by_zip;
      """
    Then the last command output contains
      """
      hash map: zip_codes_by_zip
      kind: HASH MAP
      """
    And the last command output contains
      """
      key: zip
      resource: zip_codes@1
      path: lookup.jsonl
      codec: zip_code_entry_codec
      """
    And the last command output contains
      """
      owner: node-
      """
    And the last command output contains
      """
      replicas:
      """
    And the last command output contains
      """
      entries: 2
      """
    When these Plexus commands are executed
      """
      LOOKUP zip_codes_by_zip KEY '60601';
      """
    Then the last command output contains
      """
      "city":"Chicago"
      """
    And the last command output contains
      """
      "zip":"60601"
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  @command_completion
  Scenario: Malformed lookup records fail hash map creation
    Given a 1 node nervix cluster is started
    And node "node-1" has resource directory "malformed_lookup_dir" containing
      """
      {
        "lookup.jsonl": "{not-json}\n"
      }
      """
    And the leader node is configured with these Plexus commands
      """
      CREATE DOMAIN {{domain}};
      CREATE RESOURCE malformed_lookup;
      UPLOAD RESOURCE malformed_lookup VERSION '{{malformed_lookup_dir}}';
      CREATE SCHEMA malformed_entry ( key STRING, value STRING );
      CREATE WIRE JSON SCHEMA malformed_entry_wire MODE STRICT (
        key string,
        value string
      );
      CREATE WIRE JSON CODEC malformed_entry_codec
        FROM WIRE SCHEMA malformed_entry_wire
        TO SCHEMA malformed_entry;
      """
    When these Plexus commands fail with "failed to build domain execution for '{{domain}}': failed to load lookup 'malformed_by_key': failed to decode lookup 'malformed_by_key' line 1: failed to parse json payload for codec 'malformed_entry_codec'"
      """
      CREATE HASH MAP malformed_by_key
        KEY key
        FROM RESOURCE malformed_lookup VERSION 1
        PATH 'lookup.jsonl'
        DECODE USING malformed_entry_codec;
      """

  @execution_resource_plan
  Scenario: A missing lookup file fails its pinned binding before activation
    Given a 1 node nervix cluster is started
    And node "node-1" has resource directory "lookup_bundle_dir" containing
      """
      {
        "present.jsonl": "{\"key\":\"one\",\"value\":\"first\"}\n"
      }
      """
    And the leader node is configured with these Plexus commands
      """
      CREATE DOMAIN {{domain}};
      CREATE RESOURCE lookup_bundle;
      UPLOAD RESOURCE lookup_bundle VERSION '{{lookup_bundle_dir}}';
      CREATE SCHEMA lookup_entry ( key STRING, value STRING );
      CREATE WIRE JSON SCHEMA lookup_wire MODE STRICT (
        key string,
        value string
      );
      CREATE WIRE JSON CODEC lookup_codec
        FROM WIRE SCHEMA lookup_wire
        TO SCHEMA lookup_entry;
      """
    When these Plexus commands fail with "resource file 'missing.jsonl' in 'lookup_bundle@1' for HASH MAP 'by_key'"
      """
      CREATE HASH MAP by_key
        KEY key
        FROM RESOURCE lookup_bundle VERSION 1
        PATH 'missing.jsonl'
        DECODE USING lookup_codec;
      """

  Scenario Outline: Hash map lookups report a missing key clearly
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has resource directory "zip_codes_dir" containing
      """
      {
        "lookup.jsonl": "{\"zip\":\"60601\",\"city\":\"Chicago\"}\n"
      }
      """
    And the leader node is configured with these Plexus commands
      """
      CREATE DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE RESOURCE zip_codes;
      UPLOAD RESOURCE zip_codes VERSION '{{zip_codes_dir}}';
      """
    When these Plexus commands are executed on the leader node
      """

      CREATE SCHEMA zip_code_entry (
        zip STRING,
        city STRING
      );

      CREATE WIRE JSON SCHEMA zip_code_entry_wire MODE STRICT (
        zip string,
        city string
      );

      CREATE WIRE JSON CODEC zip_code_entry_codec
        FROM WIRE SCHEMA zip_code_entry_wire
        TO SCHEMA zip_code_entry;

      CREATE HASH MAP zip_codes_by_zip
        KEY zip
        FROM RESOURCE zip_codes VERSION 1
        PATH 'lookup.jsonl'
        DECODE USING zip_code_entry_codec;
      """
    When these Plexus commands fail with "hash map 'zip_codes_by_zip' has no entry for key '99999'"
      """
      LOOKUP zip_codes_by_zip KEY '99999';
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: Hash map lookup query over a remote owner returns a field-only record
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has resource directory "zip_codes_dir" containing
      """
      {
        "lookup.jsonl": "{\"zip\":\"60601\",\"city\":\"Chicago\"}\n{\"zip\":\"10001\",\"city\":\"New York\"}\n"
      }
      """
    And the leader node is configured with these Plexus commands
      """
      CREATE DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE RESOURCE zip_codes;
      UPLOAD RESOURCE zip_codes VERSION '{{zip_codes_dir}}';
      """
    When these Plexus commands are executed on the leader node
      """

      CREATE SCHEMA zip_code_entry (
        zip STRING,
        city STRING
      );

      CREATE WIRE JSON SCHEMA zip_code_entry_wire MODE STRICT (
        zip string,
        city string
      );

      CREATE WIRE JSON CODEC zip_code_entry_codec
        FROM WIRE SCHEMA zip_code_entry_wire
        TO SCHEMA zip_code_entry;

      CREATE HASH MAP zip_codes_by_zip
        KEY zip
        FROM RESOURCE zip_codes VERSION 1
        PATH 'lookup.jsonl'
        DECODE USING zip_code_entry_codec;
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE HASH MAP zip_codes_by_zip;
      """
    Then the last command output contains
      """
      owner: node-
      """
    When these Plexus commands are executed on a node that is not a holder of the last described hash map
      """
      LOOKUP zip_codes_by_zip KEY '60601';
      """
    Then the last command output contains
      """
      "city":"Chicago"
      """
    And the last command output contains
      """
      "zip":"60601"
      """
    And the last command output does not contain
      """
      ingested_at_low_watermark
      """
    And the last command output does not contain
      """
      ingested_at_high_watermark
      """

    Examples:
      | cluster_size | replica_count |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: Hash map lookups survive a cluster restart
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has resource directory "zip_codes_dir" containing
      """
      {
        "lookup.jsonl": "{\"zip\":\"60601\",\"city\":\"Chicago\"}\n{\"zip\":\"10001\",\"city\":\"New York\"}\n"
      }
      """
    And node "node-1" has resource directory "zip_codes_v2_dir" containing
      """
      {
        "lookup.jsonl": "{\"zip\":\"60601\",\"city\":\"Madison\"}\n{\"zip\":\"10001\",\"city\":\"New York\"}\n"
      }
      """
    And the leader node is configured with these Plexus commands
      """
      CREATE DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE RESOURCE zip_codes;
      UPLOAD RESOURCE zip_codes VERSION '{{zip_codes_dir}}';
      """
    When these Plexus commands are executed on the leader node
      """

      CREATE SCHEMA zip_code_entry (
        zip STRING,
        city STRING
      );

      CREATE WIRE JSON SCHEMA zip_code_entry_wire MODE STRICT (
        zip string,
        city string
      );

      CREATE WIRE JSON CODEC zip_code_entry_codec
        FROM WIRE SCHEMA zip_code_entry_wire
        TO SCHEMA zip_code_entry;

      CREATE HASH MAP zip_codes_by_zip
        KEY zip
        FROM RESOURCE zip_codes VERSION 1
        PATH 'lookup.jsonl'
        DECODE USING zip_code_entry_codec;

      START;
      """
    When these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE zip_codes VERSION '{{zip_codes_v2_dir}}';
      """
    When the cluster is restarted
    Then node "node-1" eventually observes a stable leader
    And node "node-1" eventually reports status containing "{{domain}} status=Running"
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE HASH MAP zip_codes_by_zip;
      """
    Then the last command output contains
      """
      resource: zip_codes@1
      """
    When these Plexus commands are executed on the leader node
      """
      LOOKUP zip_codes_by_zip KEY '60601';
      """
    Then the last command output contains
      """
      "city":"Chicago"
      """
    And the last command output contains
      """
      "zip":"60601"
      """
    And the last command output does not contain
      """
      "city":"Madison"
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
      | 3            | 1             |

  Scenario Outline: A hash map line decoded by a JAQ codec contributes one entry per unfolded message
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has resource directory "zip_batches_dir" containing
      """
      {
        "lookup.jsonl": "[{\"zip\":\"60601\",\"city\":\"Chicago\"},{\"zip\":\"10001\",\"city\":\"New York\"}]\n"
      }
      """
    And the leader node is configured with these Plexus commands
      """
      CREATE DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE RESOURCE zip_batches;
      UPLOAD RESOURCE zip_batches VERSION '{{zip_batches_dir}}';
      """
    Then the last command output contains
      """
      uploaded resource version 1
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA zip_code_entry (
        zip STRING,
        city STRING
      );

      CREATE JAQ JSON CODEC zip_batch_codec
        TO SCHEMA zip_code_entry
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';

      CREATE HASH MAP zip_codes_by_zip
        KEY zip
        FROM RESOURCE zip_batches VERSION 1
        PATH 'lookup.jsonl'
        DECODE USING zip_batch_codec;
      """
    When these Plexus commands are executed
      """
      DESCRIBE HASH MAP zip_codes_by_zip;
      """
    Then the last command output contains
      """
      entries: 2
      """
    When these Plexus commands are executed
      """
      LOOKUP zip_codes_by_zip KEY '60601';
      """
    Then the last command output contains
      """
      "city":"Chicago"
      """
    When these Plexus commands are executed
      """
      LOOKUP zip_codes_by_zip KEY '10001';
      """
    Then the last command output contains
      """
      "city":"New York"
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: A <format> lookup file is read value by value, so a value may span lines and a CBOR sequence loads
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has resource directory "zip_codes_dir" with <format> file "zip_codes.<extension>" holding these values
      """
      {
        "zip": "60601",
        "city": "Chicago"
      }
      {"zip": "10001",
       "city": "New York"}
      """
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE RESOURCE zip_codes;
      UPLOAD RESOURCE zip_codes VERSION '{{zip_codes_dir}}';
      """
    Then the last command output contains
      """
      uploaded resource version 1
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA zip_code_entry (
        zip STRING,
        city STRING
      );

      CREATE JAQ <format> CODEC zip_code_codec
        TO SCHEMA zip_code_entry
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';

      CREATE HASH MAP zip_codes_by_zip
        KEY zip
        FROM RESOURCE zip_codes VERSION 1
        PATH 'zip_codes.<extension>'
        DECODE USING zip_code_codec;

      CREATE SCHEMA order_in (
        tenant STRING,
        order_id STRING,
        zip STRING
      );

      CREATE SCHEMA order_out (
        tenant STRING,
        order_id STRING,
        zip STRING,
        city STRING OPTIONAL
      );

      CREATE WIRE JSON SCHEMA order_wire MODE STRICT (
        tenant string,
        order_id string,
        zip string
      );

      CREATE WIRE JSON CODEC order_codec
        FROM WIRE SCHEMA order_wire
        TO SCHEMA order_in;

      CREATE SCHEMA tenant_branch (
        tenant STRING
      );

      CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1024 EVICT LRU;

      CREATE RELAY orders SCHEMA order_in PARAMETRIZED BY by_tenant;
      CREATE RELAY enriched_orders SCHEMA order_out PARAMETRIZED BY by_tenant;

      CREATE VHOST edge http-{{test_id}}.example.com;

      CREATE HTTP ENDPOINT ingress
        ON edge
        PATH '/orders';

      CREATE HTTP ENDPOINT INGESTOR order_intake
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING order_codec
        TO orders
          INHERIT ALL
          PARAMETRIZED BY by_tenant
          SET tenant = message.tenant
          FLUSH IMMEDIATE;

      CREATE JUNCTION enrich_orders
        FROM orders
        PARAMETRIZED BY by_tenant
        TO enriched_orders
          INHERIT ALL
          SET city = LOOKUP_HASH_MAP("zip_codes_by_zip", input.zip, "city")
          FLUSH IMMEDIATE;

      CREATE SUBSCRIPTION enriched_orders_subscription TO enriched_orders;

      START;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"acme","order_id":"acme-1","zip":"60601"}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"globex","order_id":"globex-1","zip":"10001"}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"acme","order_id":"acme-2","zip":"10001"}
      """
    And http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/orders"
      """
      {"tenant":"globex","order_id":"globex-2","zip":"60601"}
      """
    Then within "10s" the relay subscription receives payloads
      """
      {"city":"Chicago","order_id":"acme-1","tenant":"acme","zip":"60601"}
      {"city":"New York","order_id":"globex-1","tenant":"globex","zip":"10001"}
      {"city":"New York","order_id":"acme-2","tenant":"acme","zip":"10001"}
      {"city":"Chicago","order_id":"globex-2","tenant":"globex","zip":"60601"}
      """
    When these Plexus commands are executed
      """
      DESCRIBE HASH MAP zip_codes_by_zip;
      """
    Then the last command output contains
      """
      entries: 2
      """

    Examples:
      | cluster_size | format | extension |
      | 1            | JSON   | json      |
      | 3            | JSON   | json      |
      | 1            | CBOR   | cbor      |
      | 3            | CBOR   | cbor      |

  Scenario Outline: A malformed value fails a lookup read value by value, naming the value and the line it starts on
    Given a <cluster_size> node nervix cluster is started
    And node "node-1" has resource directory "zip_codes_dir" with JSON file "zip_codes.json" holding these values
      """
      {"zip": "60601", "city": "Chicago"}

      {
        "zip": "10001",
        "city": "New York"
      }
      {
        "zip": "60602",
        "city":
      }
      """
    And the leader node is configured with these Plexus commands
      """
      CREATE DOMAIN {{domain}};
      CREATE RESOURCE zip_codes;
      UPLOAD RESOURCE zip_codes VERSION '{{zip_codes_dir}}';
      CREATE SCHEMA zip_code_entry ( zip STRING, city STRING );
      CREATE JAQ JSON CODEC zip_code_codec
        TO SCHEMA zip_code_entry
        WITH JAQ TRANSFORMATIONS ON INGESTION '.';
      """
    When these Plexus commands fail with "failed to load lookup 'zip_codes_by_zip': failed to decode lookup 'zip_codes_by_zip' value 2 starting on line 7"
      """
      CREATE HASH MAP zip_codes_by_zip
        KEY zip
        FROM RESOURCE zip_codes VERSION 1
        PATH 'zip_codes.json'
        DECODE USING zip_code_codec;
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @held_memory
  Scenario Outline: A lookup loaded from a long line counts until it is dropped
    # The note contains 256 KiB. Allow twice that for Arrow buffer growth and 16 KiB for the
    # other columns and allocation rounding.
    Given a <cluster_size> node nervix cluster is started
    And node "node-1" has resource directory "zip_codes_dir" with file "zip_codes.jsonl" holding these lines, "@PAD@" written as 256 KiB of padding
      """
      {"zip":"60601","city":"Chicago","note":"@PAD@"}
      {"zip":"10001","city":"New York","note":"short"}
      """
    And the leader node is configured with these Plexus commands
      """
      CREATE DOMAIN {{domain}};
      CREATE RESOURCE zip_codes;
      UPLOAD RESOURCE zip_codes VERSION '{{zip_codes_dir}}';
      CREATE SCHEMA zip_code_entry ( zip STRING, city STRING, note STRING );
      CREATE WIRE JSON SCHEMA zip_code_entry_wire MODE STRICT (
        zip string,
        city string,
        note string
      );
      CREATE WIRE JSON CODEC zip_code_entry_codec
        FROM WIRE SCHEMA zip_code_entry_wire
        TO SCHEMA zip_code_entry;
      CREATE HASH MAP zip_codes_by_zip
        KEY zip
        FROM RESOURCE zip_codes VERSION 1
        PATH 'zip_codes.jsonl'
        DECODE USING zip_code_entry_codec;
      """
    When these Plexus commands are executed
      """
      DESCRIBE HASH MAP zip_codes_by_zip;
      """
    Then the last command output contains
      """
      entries: 2
      """
    And the last command output owner is saved as placeholder "lookup_owner"
    And node "{{lookup_owner}}" eventually reports held memory "state" between 262144 and 540672 bytes
    And node "{{lookup_owner}}" eventually reports held memory "total" between 262144 and 540672 bytes
    And node "node-1" eventually describes node "{{lookup_owner}}" holding "state" between 262144 and 540672 bytes
    And node "node-1" eventually shows node "{{lookup_owner}}" holding "total" between 262144 and 540672 bytes
    When these Plexus commands are executed
      """
      LOOKUP zip_codes_by_zip KEY '10001';
      """
    Then the last command output contains
      """
      "city":"New York"
      """
    When these Plexus commands are executed on the leader node
      """
      DROP HASH MAP zip_codes_by_zip;
      """
    Then every node eventually reports held memory "state" between 0 and 0 bytes
    And every node eventually holds nothing in its total but the relay channel watermarks it retains
    And node "node-1" eventually describes every node holding "state" between 0 and 0 bytes
    And node "node-1" eventually shows every node holding nothing in its total but the relay channel watermarks it retains

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A lookup line Data could never hold is refused at once, naming the line
    # Data holds two relay operations and two HTTP bodies with their read scratch, so a 1 MiB Data
    # takes small ones.
    Given every node starts with execution-data-memory-bytes = 1MiB
    And node-1 starts with endpoint-websocket-max-frame-bytes = 64KiB
    And node-1 starts with endpoint-websocket-max-message-bytes = 64KiB
    And every node starts with execution-relay-encoded-bytes = 128KiB
    And every node starts with execution-relay-decoded-bytes = 128KiB
    And every node starts with execution-relay-scratch-bytes = 64KiB
    And every node starts with endpoint-http-max-request-body-bytes = 64KiB
    And every node starts with public-listener-http1-buffer-bytes = 8KiB
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has resource directory "zip_codes_dir" with file "zip_codes.jsonl" holding these lines, "@PAD@" written as 2048 KiB of padding
      """
      {"zip":"10001","city":"New York","note":"short"}
      {"zip":"60601","city":"Chicago","note":"@PAD@"}
      """
    And the leader node is configured with these Plexus commands
      """
      CREATE DOMAIN {{domain}};
      CREATE RESOURCE zip_codes;
      UPLOAD RESOURCE zip_codes VERSION '{{zip_codes_dir}}';
      CREATE SCHEMA zip_code_entry ( zip STRING, city STRING, note STRING );
      CREATE WIRE JSON SCHEMA zip_code_entry_wire MODE STRICT (
        zip string,
        city string,
        note string
      );
      CREATE WIRE JSON CODEC zip_code_entry_codec
        FROM WIRE SCHEMA zip_code_entry_wire
        TO SCHEMA zip_code_entry;
      """
    When these Plexus commands fail with "failed to load lookup 'zip_codes_by_zip': lookup 'zip_codes_by_zip' line 2 is larger than Data can ever hold: an operation of"
      """
      CREATE HASH MAP zip_codes_by_zip
        KEY zip
        FROM RESOURCE zip_codes VERSION 1
        PATH 'zip_codes.jsonl'
        DECODE USING zip_code_entry_codec;
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
