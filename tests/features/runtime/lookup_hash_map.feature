Feature: LOOKUP_HASH_MAP filter-map function
  Scenario Outline: Filter-map LOOKUP_HASH_MAP joins hash map matches, skips misses, and filters before lookup
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has resource directory "titles_dir" containing
      """
      {
        "lookup.jsonl": "{\"normalized_title\":\"mr\",\"city_name\":\"Chicago\",\"region_name\":\"IL\"}\n{\"normalized_title\":\"dr\",\"city_name\":\"Austin\",\"region_name\":\"TX\"}\n"
      }
      """
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE RESOURCE titles_data;
      UPLOAD RESOURCE titles_data VERSION '{{titles_dir}}';
      """
    Then the last command output contains
      """
      uploaded resource version 1
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification_in (
        id STRING,
        active BOOL,
        title STRING,
        legacy STRING
      );

      CREATE SCHEMA notification_out (
        id STRING,
        active BOOL,
        title_key STRING,
        city STRING OPTIONAL,
        region STRING OPTIONAL
      );

      CREATE SCHEMA title_lookup (
        normalized_title STRING,
        city_name STRING,
        region_name STRING
      );

      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        id string,
        active boolean,
        title string,
        legacy string
      );

      CREATE WIRE JSON SCHEMA title_lookup_wire MODE STRICT (
        normalized_title string,
        city_name string,
        region_name string
      );

      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification_in;

      CREATE WIRE JSON CODEC title_lookup_codec
        FROM WIRE SCHEMA title_lookup_wire
        TO SCHEMA title_lookup;

      CREATE RELAY incoming_logs SCHEMA notification_in UNPARAMETRIZED;
      CREATE RELAY enriched_logs SCHEMA notification_out UNPARAMETRIZED;

      CREATE HASH MAP titles_by_normalized
        KEY normalized_title
        FROM RESOURCE titles_data VERSION 1
        PATH 'lookup.jsonl'
        DECODE USING title_lookup_codec;

      CREATE VHOST edge http-{{test_id}}.example.com;

      CREATE HTTP ENDPOINT ingress
        ON edge
        PATH '/enrich';

      CREATE HTTP ENDPOINT INGESTOR ingestor_logs
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO incoming_logs
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE
          ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;

      CREATE DEDUPLICATOR enrich_titles
        FROM incoming_logs
        FILTER WHERE input.active
        DEDUPLICATE ON input.id
        MAX TIME 10m
        UNPARAMETRIZED
        TO enriched_logs
          INHERIT ALL EXCEPT title, legacy
          SET title_key = lower(input.title),
              city = LOOKUP_HASH_MAP("titles_by_normalized", lower(input.title), "city_name"),
              region = LOOKUP_HASH_MAP("titles_by_normalized", lower(input.title), "region_name")
          WHERE NOT is_null(LOOKUP_HASH_MAP("titles_by_normalized", lower(input.title), "city_name"))
          FLUSH IMMEDIATE
          ON MESSAGE ERROR LOG;

      CREATE SUBSCRIPTION enriched_logs_subscription TO enriched_logs;

      START;
      """
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/enrich"
      """
      {"id":"hit-1","active":true,"title":"MR","legacy":"old-hit"}
      """
    Then the relay subscription receives a payload
      """
      "id":"hit-1"
      """
    And the last relay subscription payload contains
      """
      title_key
      Chicago
      IL
      """
    And the last relay subscription payload does not contain "MR"
    And the last relay subscription payload does not contain "old-hit"
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/enrich"
      """
      {"id":"hit-2","active":true,"title":"DR","legacy":"old-hit-2"}
      """
    Then the relay subscription receives a payload
      """
      "id":"hit-2"
      """
    And the last relay subscription payload contains
      """
      title_key
      Austin
      TX
      """
    And the last relay subscription payload does not contain "DR"
    And the last relay subscription payload does not contain "old-hit-2"
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/enrich"
      """
      {"id":"miss-1","active":true,"title":"Unknown","legacy":"old-miss"}
      """
    Then the relay subscription does not receive a payload within "1s"
    When http payload is posted to node "node-1" with host "http-{{test_id}}.example.com" path "/enrich"
      """
      {"id":"filtered-1","active":false,"title":"MR","legacy":"old-filtered"}
      """
    Then the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: Filter-map LOOKUP_HASH_MAP validation rejects missing lookup fields
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has resource directory "titles_dir" containing
      """
      {
        "lookup.jsonl": "{\"normalized_title\":\"mr\"}\n"
      }
      """
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE RESOURCE titles_data;
      UPLOAD RESOURCE titles_data VERSION '{{titles_dir}}';

      CREATE SCHEMA notification_in (
        id STRING,
        title STRING
      );

      CREATE SCHEMA notification_out (
        id STRING,
        title_key STRING,
        city STRING OPTIONAL
      );

      CREATE SCHEMA title_lookup (
        normalized_title STRING
      );

      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        id string,
        title string
      );

      CREATE WIRE JSON SCHEMA title_lookup_wire MODE STRICT (
        normalized_title string
      );

      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification_in;

      CREATE WIRE JSON CODEC title_lookup_codec
        FROM WIRE SCHEMA title_lookup_wire
        TO SCHEMA title_lookup;

      CREATE RELAY incoming_logs SCHEMA notification_in UNPARAMETRIZED;
      CREATE RELAY enriched_logs SCHEMA notification_out UNPARAMETRIZED;

      CREATE HASH MAP titles_by_normalized
        KEY normalized_title
        FROM RESOURCE titles_data VERSION 1
        PATH 'lookup.jsonl'
        DECODE USING title_lookup_codec;
      """
    When these Plexus commands fail with "LOOKUP_HASH_MAP field 'missing_city' is missing from hash map 'titles_by_normalized' schema"
      """
      CREATE DEDUPLICATOR enrich_titles
        FROM incoming_logs
        DEDUPLICATE ON input.id
        MAX TIME 10m
        UNPARAMETRIZED
        TO enriched_logs
          INHERIT ALL EXCEPT title
          SET title_key = lower(input.title),
              city = LOOKUP_HASH_MAP("titles_by_normalized", lower(input.title), "missing_city")
          FLUSH IMMEDIATE
          ON MESSAGE ERROR LOG;
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: Filter-map LOOKUP_HASH_MAP validation rejects hash map and field names that are not string literals
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};

      CREATE SCHEMA notification_in (
        id STRING,
        title STRING
      );

      CREATE SCHEMA notification_out (
        id STRING,
        title_key STRING,
        city STRING OPTIONAL
      );

      CREATE RELAY incoming_logs SCHEMA notification_in UNPARAMETRIZED;
      CREATE RELAY enriched_logs SCHEMA notification_out UNPARAMETRIZED;
      """
    When these Plexus commands fail with "model 'enrich_titles' in domain '{{domain}}' is invalid: LOOKUP_HASH_MAP argument <argument> must be a string literal"
      """
      CREATE DEDUPLICATOR enrich_titles
        FROM incoming_logs
        DEDUPLICATE ON input.id
        MAX TIME 10m
        UNPARAMETRIZED
        TO enriched_logs
          INHERIT ALL EXCEPT title
          SET title_key = lower(input.title),
              city = <lookup>
          FLUSH IMMEDIATE
          ON MESSAGE ERROR LOG;
      """

    Examples:
      | cluster_size | replica_count | argument | lookup                                                                   |
      | 1            | 0             | 1        | LOOKUP_HASH_MAP(input.title, lower(input.title), "city")                 |
      | 1            | 0             | 3        | LOOKUP_HASH_MAP("titles_by_normalized", lower(input.title), input.title) |
      | 3            | 0             | 1        | LOOKUP_HASH_MAP(input.title, lower(input.title), "city")                 |
      | 3            | 0             | 3        | LOOKUP_HASH_MAP("titles_by_normalized", lower(input.title), input.title) |

  Scenario Outline: Output routes resolve LOOKUP_HASH_MAP calls independently per route
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has resource directory "titles_dir" containing
      """
      {
        "lookup.jsonl": "{\"normalized_title\":\"mr\",\"city_name\":\"Chicago\",\"region_name\":\"IL\"}\n{\"normalized_title\":\"dr\",\"city_name\":\"Austin\",\"region_name\":\"TX\"}\n{\"normalized_title\":\"ms\",\"city_name\":\"Denver\",\"region_name\":\"CO\"}\n"
      }
      """
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE RESOURCE titles_data;
      UPLOAD RESOURCE titles_data VERSION '{{titles_dir}}';
      """
    Then the last command output contains
      """
      uploaded resource version 1
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification_in (
        id STRING,
        title STRING,
        alternate STRING
      );

      CREATE SCHEMA notification_out (
        id STRING,
        city STRING OPTIONAL,
        region STRING OPTIONAL
      );

      CREATE SCHEMA title_lookup (
        normalized_title STRING,
        city_name STRING,
        region_name STRING
      );

      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        id string,
        title string,
        alternate string
      );

      CREATE WIRE JSON SCHEMA title_lookup_wire MODE STRICT (
        normalized_title string,
        city_name string,
        region_name string
      );

      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification_in;

      CREATE WIRE JSON CODEC title_lookup_codec
        FROM WIRE SCHEMA title_lookup_wire
        TO SCHEMA title_lookup;

      CREATE RELAY incoming_logs SCHEMA notification_in UNPARAMETRIZED;
      CREATE RELAY primary_logs SCHEMA notification_out UNPARAMETRIZED;
      CREATE RELAY mirrored_logs SCHEMA notification_out UNPARAMETRIZED;
      CREATE RELAY alternate_logs SCHEMA notification_out UNPARAMETRIZED;

      CREATE HASH MAP titles_by_normalized
        KEY normalized_title
        FROM RESOURCE titles_data VERSION 1
        PATH 'lookup.jsonl'
        DECODE USING title_lookup_codec;

      CREATE VHOST edge http-lookup-routes-{{test_id}}.example.com;

      CREATE HTTP ENDPOINT ingress
        ON edge
        PATH '/lookup-routes';

      CREATE HTTP ENDPOINT INGESTOR ingestor_logs
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO incoming_logs
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE
          ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;

      CREATE JUNCTION fan_out_lookups
        FROM incoming_logs
        UNPARAMETRIZED
        TO primary_logs
          INHERIT ALL EXCEPT title, alternate
          SET city = LOOKUP_HASH_MAP("titles_by_normalized", lower(input.title), "city_name"),
              region = LOOKUP_HASH_MAP("titles_by_normalized", lower(input.title), "region_name")
          FLUSH IMMEDIATE
          ON MESSAGE ERROR LOG
        TO mirrored_logs
          INHERIT ALL EXCEPT title, alternate
          SET city = LOOKUP_HASH_MAP("titles_by_normalized", lower(input.title), "city_name"),
              region = LOOKUP_HASH_MAP("titles_by_normalized", lower(input.title), "region_name")
          FLUSH IMMEDIATE
          ON MESSAGE ERROR LOG
        TO alternate_logs
          INHERIT ALL EXCEPT title, alternate
          SET city = LOOKUP_HASH_MAP("titles_by_normalized", lower(input.alternate), "city_name"),
              region = LOOKUP_HASH_MAP("titles_by_normalized", lower(input.alternate), "region_name")
          FLUSH IMMEDIATE
          ON MESSAGE ERROR LOG;

      CREATE SUBSCRIPTION primary_subscription TO primary_logs;
      CREATE SUBSCRIPTION mirrored_subscription TO mirrored_logs;
      CREATE SUBSCRIPTION alternate_subscription TO alternate_logs;

      START;
      """
    When http payload is posted to node "node-1" with host "http-lookup-routes-{{test_id}}.example.com" path "/lookup-routes"
      """
      {"id":"row-1","title":"MR","alternate":"DR"}
      """
    Then within "10s" the relay subscription receives payloads
      """
      {"city":"Chicago","id":"row-1","region":"IL"}
      {"city":"Chicago","id":"row-1","region":"IL"}
      {"city":"Austin","id":"row-1","region":"TX"}
      """
    When http payload is posted to node "node-1" with host "http-lookup-routes-{{test_id}}.example.com" path "/lookup-routes"
      """
      {"id":"row-2","title":"MS","alternate":"Unknown"}
      """
    Then within "10s" the relay subscription receives payloads
      """
      {"city":"Denver","id":"row-2","region":"CO"}
      {"city":"Denver","id":"row-2","region":"CO"}
      {"id":"row-2"}
      """

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |

  Scenario Outline: A LOOKUP_HASH_MAP key that fails for one row fails the junction's whole batch as one internal error
    Given runtime replication is configured with replica count <replica_count> and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And node "node-1" has resource directory "titles_dir" containing
      """
      {
        "lookup.jsonl": "{\"normalized_title\":\"mr\",\"city_name\":\"Chicago\",\"region_name\":\"IL\"}\n"
      }
      """
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE RESOURCE titles_data;
      UPLOAD RESOURCE titles_data VERSION '{{titles_dir}}';
      """
    Then the last command output contains
      """
      uploaded resource version 1
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification_in (
        id STRING,
        title STRING,
        width I64
      );

      CREATE SCHEMA notification_out (
        id STRING,
        city STRING OPTIONAL
      );

      CREATE SCHEMA title_lookup (
        normalized_title STRING,
        city_name STRING,
        region_name STRING
      );

      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (
        id string,
        title string,
        width integer
      );

      CREATE WIRE JSON SCHEMA title_lookup_wire MODE STRICT (
        normalized_title string,
        city_name string,
        region_name string
      );

      CREATE WIRE JSON CODEC notification_codec
        FROM WIRE SCHEMA notification_wire
        TO SCHEMA notification_in;

      CREATE WIRE JSON CODEC title_lookup_codec
        FROM WIRE SCHEMA title_lookup_wire
        TO SCHEMA title_lookup;

      CREATE RELAY incoming_logs SCHEMA notification_in UNPARAMETRIZED;
      CREATE RELAY enriched_logs SCHEMA notification_out UNPARAMETRIZED;

      CREATE HASH MAP titles_by_normalized
        KEY normalized_title
        FROM RESOURCE titles_data VERSION 1
        PATH 'lookup.jsonl'
        DECODE USING title_lookup_codec;

      CREATE VHOST edge http-lookup-failure-{{test_id}}.example.com;

      CREATE HTTP ENDPOINT ingress
        ON edge
        PATH '/lookup-failure';

      CREATE HTTP ENDPOINT INGESTOR ingestor_logs
        FROM ingress MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING notification_codec
        TO incoming_logs
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE
          ON MESSAGE ERROR LOG
        ON GENERAL ERROR LOG;

      CREATE JUNCTION enrich_titles
        FROM incoming_logs
        UNPARAMETRIZED
        TO enriched_logs
          INHERIT ALL EXCEPT title, width
          SET city = LOOKUP_HASH_MAP("titles_by_normalized", lower(left(input.title, 8 / input.width)), "city_name")
          FLUSH IMMEDIATE
          ON MESSAGE ERROR LOG;

      CREATE SUBSCRIPTION enriched_logs_subscription TO enriched_logs;

      START;
      """
    When http payload is posted to node "node-1" with host "http-lookup-failure-{{test_id}}.example.com" path "/lookup-failure"
      """
      {"id":"hit-1","title":"MR","width":1}
      """
    Then within "10s" the relay subscription receives payloads
      """
      {"city":"Chicago","id":"hit-1"}
      """
    When http payload is posted to node "node-1" with host "http-lookup-failure-{{test_id}}.example.com" path "/lookup-failure"
      """
      {"id":"failed-1","title":"MR","width":0}
      """
    Then within "10s" the active session observes a server error containing
      """
      junction 'enrich_titles' internal error in domain '{{domain}}': failed to prepare FILTER-MAP LOOKUP_HASH_MAP inputs: execute a VM key projection produced side error
      """
    And the relay subscription does not receive a payload within "1s"

    Examples:
      | cluster_size | replica_count |
      | 1            | 0             |
      | 3            | 0             |
