Feature: Clause keywords written inside expressions

  A statement reads each expression it embeds up to the keyword that begins its next clause. A
  keyword written as the name of a call belongs to the expression instead, so a processor may call
  `max`, `right` or `replace` in any expression, and SHOW CREATE writes Plexus that creates the same
  processor again.

  @clause_keyword_calls_show_create_roundtrip
  Scenario Outline: SHOW CREATE writes parenthesized calls named like clause keywords as Plexus that recreates them
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading ( id I64, name STRING, readings <readings_type> );
      CREATE SCHEMA suffix_key ( id I64, suffix STRING );
      CREATE RELAY sensors SCHEMA reading UNPARAMETRIZED;
      CREATE RELAY labels SCHEMA reading UNPARAMETRIZED;
      CREATE RELAY peaks SCHEMA reading UNPARAMETRIZED;
      CREATE RELAY matched SCHEMA reading UNPARAMETRIZED;
      CREATE JUNCTION peak_readings
        FROM sensors WHERE (max(input.readings) > 10)
        UNPARAMETRIZED
        TO peaks INHERIT ALL FLUSH IMMEDIATE;
      CREATE CORRELATOR suffix_matches
        LEFT FROM sensors WHERE (right(left.name, 2) = 'ab')
        RIGHT FROM labels
        CORRELATE BY SCHEMA suffix_key
          LEFT INHERIT id SET suffix = right(left.name, 2)
          RIGHT INHERIT id SET suffix = right(right.name, 2)
        MATCH EARLIEST
        MAX TIME 5s
        ON CORRELATION TIMEOUT DROP, DROP
        UNPARAMETRIZED
        TO matched SET id = left.id, name = right.name, readings = left.readings
          FLUSH IMMEDIATE;
      SHOW CREATE JUNCTION peak_readings;
      """
    Then the last command output contains
      """
      CREATE JUNCTION peak_readings
        FROM sensors WHERE max(input.readings) > 10
        ATTACHED
        UNPARAMETRIZED
        TO peaks
          INHERIT ALL
          FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE CORRELATOR suffix_matches;
      """
    Then the last command output contains
      """
      CREATE CORRELATOR suffix_matches
        LEFT FROM sensors WHERE right(left.name, 2) = 'ab'
        RIGHT FROM labels
        ATTACHED
        CORRELATE BY SCHEMA suffix_key
          LEFT INHERIT id SET suffix = right(left.name, 2)
          RIGHT INHERIT id SET suffix = right(right.name, 2)
        MATCH EARLIEST
        MAX TIME 5s
        ON CORRELATION TIMEOUT DROP, DROP
        UNPARAMETRIZED
        TO matched
          SET id = left.id,
              name = right.name,
              readings = left.readings
          FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      DROP JUNCTION peak_readings;
      DROP CORRELATOR suffix_matches;
      CREATE JUNCTION peak_readings
        FROM sensors WHERE max(input.readings) > 10
        ATTACHED
        UNPARAMETRIZED
        TO peaks
          INHERIT ALL
          FLUSH IMMEDIATE;
      CREATE CORRELATOR suffix_matches
        LEFT FROM sensors WHERE right(left.name, 2) = 'ab'
        RIGHT FROM labels
        ATTACHED
        CORRELATE BY SCHEMA suffix_key
          LEFT INHERIT id SET suffix = right(left.name, 2)
          RIGHT INHERIT id SET suffix = right(right.name, 2)
        MATCH EARLIEST
        MAX TIME 5s
        ON CORRELATION TIMEOUT DROP, DROP
        UNPARAMETRIZED
        TO matched
          SET id = left.id,
              name = right.name,
              readings = left.readings
          FLUSH IMMEDIATE;
      SHOW CREATE CORRELATOR suffix_matches;
      """
    Then the last command output contains
      """
      LEFT FROM sensors WHERE right(left.name, 2) = 'ab'
      """

    Examples:
      | cluster_size | readings_type |
      | 1            | VEC<I64>      |
      | 3            | VEC<I64>      |

  @clause_keyword_calls_in_processor_regions
  Scenario Outline: Calls named like clause keywords are read wherever a processor holds an expression
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading ( id I64, name STRING, readings <readings_type> );
      CREATE RELAY sensors SCHEMA reading UNPARAMETRIZED;
      CREATE RELAY peaks SCHEMA reading UNPARAMETRIZED;
      CREATE RELAY distinct_readings SCHEMA reading UNPARAMETRIZED;
      CREATE RELAY ordered_readings SCHEMA reading UNPARAMETRIZED;
      CREATE JUNCTION peak_readings
        FROM sensors
        FILTER WHERE max(input.readings) > 10
        UNPARAMETRIZED
        TO peaks INHERIT ALL FLUSH IMMEDIATE;
      CREATE SCHEMA peak_key (peak I64);
      CREATE DEDUPLICATOR distinct_peaks
        FROM sensors
        DEDUPLICATE ON SCHEMA peak_key
        SET peak = coalesce(max(input.readings), 0)
        MAX TIME 10m
        UNPARAMETRIZED
        TO distinct_readings INHERIT ALL FLUSH IMMEDIATE;
      CREATE REORDERER peaks_in_order
        FROM sensors
        BY SCHEMA peak_key
        SET peak = coalesce(max(input.readings), 0)
        MAX TIME 10s
        UNPARAMETRIZED
        TO ordered_readings INHERIT ALL FLUSH IMMEDIATE;
      SHOW CREATE DEDUPLICATOR distinct_peaks;
      """
    Then the last command output contains
      """
      CREATE DEDUPLICATOR distinct_peaks
        FROM sensors
        ATTACHED
        DEDUPLICATE ON SCHEMA peak_key
        SET peak = coalesce(max(input.readings), 0)
        MAX TIME 10m
        UNPARAMETRIZED
        TO distinct_readings
          INHERIT ALL
          FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE REORDERER peaks_in_order;
      """
    Then the last command output contains
      """
      CREATE REORDERER peaks_in_order
        FROM sensors
        ATTACHED
        BY SCHEMA peak_key
        SET peak = coalesce(max(input.readings), 0)
        MAX TIME 10s
        UNPARAMETRIZED
        TO ordered_readings
          INHERIT ALL
          FLUSH IMMEDIATE;
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER JUNCTION peak_readings
        SET FILTER WHERE concat(input.name, replace(input.name, 'a', 'b')) != '',
        SET DETACHED;
      SHOW CREATE JUNCTION peak_readings;
      """
    Then the last command output contains
      """
      CREATE JUNCTION peak_readings
        FROM sensors
        DETACHED
        FILTER WHERE concat(input.name, replace(input.name, 'a', 'b')) != ''
        UNPARAMETRIZED
        TO peaks
          INHERIT ALL
          FLUSH IMMEDIATE;
      """

    Examples:
      | cluster_size | readings_type |
      | 1            | VEC<I64>      |
      | 3            | VEC<I64>      |
