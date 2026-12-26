Feature: Web console visual schema and branch creation

  @visual_schema_create
  Scenario Outline: A schema and branch created from ordered controls are usable downstream
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN {{domain}};
      """
    And the web console is opened on the leader node
    Then selector ".domain-menu [data-domain='{{domain}}'].active" exists
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='schema']" is clicked
    And selector ".create-name" is filled with "visual_branch_key"
    And selector ".create-add-field" is clicked
    And selector ".create-field-name" is filled with "tenant_id"
    And selector ".create-field-type [data-type='U32']" is clicked
    Then selector ".create-preview" contains "CREATE SCHEMA visual_branch_key"
    When selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    And selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='parametrizer']" is clicked
    And selector ".create-name" is filled with "visual_by_tenant"
    And selector ".create-schema-ref .create-choice-search" is filled with "visual_branch_key"
    Then selector ".create-schema-ref [data-value='visual_branch_key']" exists
    When selector ".create-schema-ref [data-value='visual_branch_key']" is clicked
    And selector ".create-ttl" is filled with "5m"
    And selector ".create-max-branches" is filled with "1024"
    And selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    And selector ".prompt-row input" is filled with "SHOW CREATE PARAMETRIZER visual_by_tenant;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "CREATE PARAMETRIZER visual_by_tenant SCHEMA visual_branch_key TTL 5m MAX BRANCHES 1024 EVICT LRU;" exactly 2 times
    When selector ".prompt-row input" is filled with "CREATE RELAY visual_relay SCHEMA visual_branch_key PARAMETRIZED BY visual_by_tenant;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "CREATE RELAY visual_relay SCHEMA visual_branch_key PARAMETRIZED BY visual_by_tenant;"
    When selector ".prompt-row input" is filled with "SHOW CREATE RELAY visual_relay;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "CREATE RELAY visual_relay SCHEMA visual_branch_key PARAMETRIZED BY visual_by_tenant CAPACITY 1;"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @visual_wire_schema_create
  Scenario Outline: Each declared wire format has a complete visual create form
    Given a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN {{domain}};
      """
    And the web console is opened on the leader node
    Then selector ".domain-menu [data-domain='{{domain}}'].active" exists
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='<kind>']" is clicked
    And selector ".create-name" is filled with "visual_wire"
    And selector ".create-mode-options [data-value='LOOSE']" is clicked
    And selector ".create-add-field" is clicked
    And selector ".create-field-name" is filled with "payload"
    Then selector ".create-field-type button" has at most <type_count> elements
    When selector ".create-field-type [data-type='<type>']" is clicked
    And selector ".create-field-optional" is clicked
    Then selector ".create-preview" contains "CREATE WIRE <format> SCHEMA visual_wire MODE LOOSE"
    And selector ".create-preview" contains "payload <canonical_type> OPTIONAL"
    When selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    And selector ".prompt-row input" is filled with "SHOW CREATE WIRE <format> SCHEMA visual_wire;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "CREATE WIRE <format> SCHEMA visual_wire MODE LOOSE" exactly 2 times
    And selector ".terminal" contains "payload <canonical_type> OPTIONAL" exactly 2 times

    Examples:
      | kind             | format | type    | canonical_type | type_count |
      | wire-json-schema | JSON   | string  | STRING         | 5          |
      | wire-json-schema | JSON   | number  | NUMBER         | 5          |
      | wire-json-schema | JSON   | integer | INTEGER        | 5          |
      | wire-json-schema | JSON   | boolean | BOOLEAN        | 5          |
      | wire-json-schema | JSON   | array   | ARRAY          | 5          |
      | wire-cbor-schema | CBOR   | integer | INTEGER        | 7          |
      | wire-cbor-schema | CBOR   | float   | FLOAT          | 7          |
      | wire-cbor-schema | CBOR   | boolean | BOOLEAN        | 7          |
      | wire-cbor-schema | CBOR   | text    | TEXT           | 7          |
      | wire-cbor-schema | CBOR   | bytes   | BYTES          | 7          |
      | wire-cbor-schema | CBOR   | array   | ARRAY          | 7          |
      | wire-cbor-schema | CBOR   | decimal | DECIMAL        | 7          |
      | wire-avro-schema | AVRO   | boolean | BOOLEAN        | 8          |
      | wire-avro-schema | AVRO   | int     | INT            | 8          |
      | wire-avro-schema | AVRO   | long    | LONG           | 8          |
      | wire-avro-schema | AVRO   | float   | FLOAT          | 8          |
      | wire-avro-schema | AVRO   | double  | DOUBLE         | 8          |
      | wire-avro-schema | AVRO   | string  | STRING         | 8          |
      | wire-avro-schema | AVRO   | bytes   | BYTES          | 8          |

  @visual_wire_schema_create
  Scenario: The AVRO form builds an array from the item type it wraps
    Given a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN {{domain}};
      """
    And the web console is opened on the leader node
    Then selector ".domain-menu [data-domain='{{domain}}'].active" exists
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='wire-avro-schema']" is clicked
    And selector ".create-name" is filled with "visual_avro_arrays"
    And selector ".create-mode-options [data-value='STRICT']" is clicked
    And selector ".create-add-field" is clicked
    And selector ".create-field-name" is filled with "matrix"
    And selector ".create-field-type [data-type='double']" is clicked
    And selector ".create-add-wire-array" is clicked
    Then selector ".create-preview" contains "matrix ARRAY<DOUBLE>"
    When selector ".create-add-wire-array" is clicked
    Then selector ".create-preview" contains "matrix ARRAY<ARRAY<DOUBLE>>"
    When selector ".create-wire-array-layers [aria-label='Remove array layer 2']" is clicked
    Then selector ".create-preview" contains "matrix ARRAY<DOUBLE>"
    And selector ".create-preview" does not contain "ARRAY<ARRAY<DOUBLE>>"
    When selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    And selector ".prompt-row input" is filled with "SHOW CREATE WIRE AVRO SCHEMA visual_avro_arrays;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "matrix ARRAY<DOUBLE>" exactly 2 times

  @visual_wire_schema_create @decimal_wire_schemas
  Scenario: The AVRO form keeps decimal digits inside a wire array
    Given a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN {{domain}};
      """
    And the web console is opened on the leader node
    Then selector ".domain-menu [data-domain='{{domain}}'].active" exists
    And selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='wire-avro-schema']" is clicked
    And selector ".create-name" is filled with "visual_amounts"
    And selector ".create-mode-options [data-value='STRICT']" is clicked
    And selector ".create-add-field" is clicked
    And selector ".create-field-name" is filled with "amounts"
    And selector ".create-field-type [data-type='long']" is clicked
    And selector ".create-add-wire-array" is clicked
    Then selector ".create-preview" contains "amounts ARRAY<LONG>"
    And selector ".create-field-type [data-type='decimal']" exists
    When selector ".create-field-type [data-type='decimal']" is clicked
    And selector ".create-decimal-precision" is filled with "10"
    And selector ".create-decimal-scale" is filled with "11"
    And selector ".create-submit" is clicked
    Then selector ".create-validation" contains "needs a DECIMAL precision from 1 to 76 and a scale from 0 to the precision"
    When selector ".create-decimal-scale" is filled with "2"
    Then selector ".create-preview" contains "amounts ARRAY<DECIMAL<10, 2>>"
    When selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    And selector ".prompt-row input" is filled with "SHOW CREATE WIRE AVRO SCHEMA visual_amounts;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "amounts ARRAY<DECIMAL<10, 2>>" exactly 2 times

  Scenario: Wire formats retain separate identities when their names coincide
    Given a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN {{domain}};
      CREATE WIRE JSON SCHEMA same_name MODE STRICT (payload string);
      CREATE WIRE CBOR SCHEMA same_name MODE LOOSE (payload text);
      """
    And the web console is opened on the leader node
    Then selector ".domain-menu [data-domain='{{domain}}'].active" exists
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='wire-avro-schema']" is clicked
    And selector ".create-name" is filled with "same_name"
    And selector ".create-mode-options [data-value='STRICT']" is clicked
    And selector ".create-add-field" is clicked
    And selector ".create-field-name" is filled with "payload"
    And selector ".create-field-type [data-type='string']" is clicked
    And selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    And selector ".prompt-row input" is filled with "SHOW CREATE WIRE AVRO SCHEMA same_name;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "CREATE WIRE AVRO SCHEMA same_name MODE STRICT" exactly 2 times
    When selector ".prompt-row input" is filled with "SHOW CREATE WIRE JSON SCHEMA same_name;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "CREATE WIRE JSON SCHEMA same_name MODE STRICT"
    When selector ".prompt-row input" is filled with "SHOW CREATE WIRE CBOR SCHEMA same_name;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "CREATE WIRE CBOR SCHEMA same_name MODE LOOSE"

  Scenario: A branch form sees a schema staged earlier in its attached transaction
    Given a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN {{domain}};
      """
    And the web console is opened on the leader node
    Then selector ".domain-menu [data-domain='{{domain}}'].active" exists
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".prompt-row input" is filled with "BEGIN;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".prompt-row" contains "{{domain}} tx"
    When selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='schema']" is clicked
    And selector ".create-name" is filled with "staged_key"
    And selector ".create-add-field" is clicked
    And selector ".create-field-name" is filled with "tenant"
    And selector ".create-field-type [data-type='U32']" is clicked
    And selector ".create-submit" is clicked
    Then selector ".create-status" contains "Queued in transaction"
    When selector ".create-close" is clicked
    And selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='parametrizer']" is clicked
    And selector ".create-name" is filled with "staged_branch"
    And selector ".create-schema-ref .create-choice-search" is filled with "staged_key"
    Then selector ".create-schema-ref [data-value='staged_key']" exists
    When selector ".create-schema-ref [data-value='staged_key']" is clicked
    And selector ".create-ttl" is filled with "5m"
    And selector ".create-max-branches" is filled with "1024"
    And selector ".create-submit" is clicked
    Then selector ".create-status" contains "Queued in transaction"
    And selector ".create-status" contains "position 2"
    When selector ".create-close" is clicked
    And selector ".transaction-indicator" is clicked
    Then selector ".transaction-inspector .inspector-summary" contains "2 accepted"
    And selector ".transaction-inspector .inspector-summary" contains "COMPLETE"
    When selector ".transaction-inspector button[aria-label='Close transaction inspector']" is clicked
    And selector ".prompt-row input" is filled with "COMMIT;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".transaction-indicator" eventually disappears
    When selector ".prompt-row input" is filled with "SHOW CREATE PARAMETRIZER staged_branch;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "CREATE PARAMETRIZER staged_branch SCHEMA staged_key TTL 5m MAX BRANCHES 1024 EVICT LRU;" exactly 2 times

  Scenario: Duplicate fields remain editable and invalid branch keys report the registry reason
    Given a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN {{domain}};
      CREATE SCHEMA byte_key (payload BYTES);
      """
    And the web console is opened on the leader node
    Then selector ".domain-menu [data-domain='{{domain}}'].active" exists
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='schema']" is clicked
    And selector ".create-name" is filled with "duplicate_fields"
    And selector ".create-add-field" is clicked
    And selector ".create-field-entry:first-child .create-field-name" is filled with "same"
    And selector ".create-field-entry:first-child .create-field-type [data-type='U32']" is clicked
    And selector ".create-add-field" is clicked
    And selector ".create-field-entry:nth-child(2) .create-field-name" is filled with "same"
    And selector ".create-field-entry:nth-child(2) .create-field-type [data-type='U64']" is clicked
    And selector ".create-submit" is clicked
    Then selector ".create-validation" contains "same"
    And selector ".create-field-entry:nth-child(2) .create-field-name" has value "same"
    When selector ".create-close" is clicked
    And selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='parametrizer']" is clicked
    And selector ".create-name" is filled with "invalid_branch"
    And selector ".create-schema-ref .create-choice-search" is filled with "byte_key"
    Then selector ".create-schema-ref [data-value='byte_key']" exists
    When selector ".create-schema-ref [data-value='byte_key']" is clicked
    And selector ".create-ttl" is filled with "5m"
    And selector ".create-max-branches" is filled with "1024"
    And selector ".create-submit" is clicked
    Then selector ".create-status" contains "Failed"
    And selector ".create-error" contains "BYTES"
    And selector ".create-error" contains "payload"

  Scenario: Nested sensitive fields and bounded branches preserve their exact visual choices
    Given a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN {{domain}};
      CREATE SCHEMA tenant_key (tenant U32);
      """
    And the web console is opened on the leader node
    Then selector ".domain-menu [data-domain='{{domain}}'].active" exists
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='schema']" is clicked
    And selector ".create-name" is filled with "nested_payload"
    And selector ".create-add-field" is clicked
    And selector ".create-field-name" is filled with "samples"
    And selector ".create-field-type [data-type='F32']" is clicked
    And selector ".create-add-array" is clicked
    And selector ".create-array-length" is filled with "6"
    And selector ".create-add-vector" is clicked
    And selector ".create-field-optional" is clicked
    And selector ".create-field-sensitive" is clicked
    Then selector ".create-preview" contains "samples VEC<ARRAY<F32, 6>> OPTIONAL SENSITIVE"
    When selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    And selector ".prompt-row input" is filled with "SHOW CREATE SCHEMA nested_payload;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "samples VEC<ARRAY<F32, 6>> OPTIONAL SENSITIVE" exactly 2 times
    When selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='parametrizer']" is clicked
    And selector ".create-name" is filled with "bounded_tenants"
    And selector ".create-schema-ref .create-choice-search" is filled with "tenant_key"
    Then selector ".create-schema-ref [data-value='tenant_key']" exists
    When selector ".create-schema-ref [data-value='tenant_key']" is clicked
    And selector ".create-ttl" is filled with "5m"
    Then selector ".create-partitions" has value "1"
    When selector ".create-submit" is clicked
    Then selector ".create-validation" contains "Maximum branches must be a positive integer"
    When selector ".create-max-branches" is filled with "0"
    And selector ".create-submit" is clicked
    Then selector ".create-validation" contains "Maximum branches must be a positive integer"
    When selector ".create-partitions" is filled with "4"
    And selector ".create-max-branches" is filled with "3"
    And selector ".create-submit" is clicked
    Then selector ".create-validation" contains "Maximum branches must be at least the partition count, 4"
    When selector ".create-max-branches" is filled with "6"
    Then selector ".create-preview" contains "TTL 5m PARTITIONS 4 MAX BRANCHES 6 EVICT LRU"
    When selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    And selector ".prompt-row input" is filled with "SHOW CREATE PARAMETRIZER bounded_tenants;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "CREATE PARAMETRIZER bounded_tenants SCHEMA tenant_key TTL 5m PARTITIONS 4 MAX BRANCHES 6 EVICT LRU;" exactly 2 times

  Scenario: A decimal field states its precision and scale, and the stored schema keeps them
    Given a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN {{domain}};
      """
    And the web console is opened on the leader node
    Then selector ".domain-menu [data-domain='{{domain}}'].active" exists
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='schema']" is clicked
    And selector ".create-name" is filled with "priced"
    And selector ".create-add-field" is clicked
    And selector ".create-field-name" is filled with "price"
    And selector ".create-field-type [data-type='U32']" is clicked
    Then selector ".create-decimal-digits" does not exist
    When selector ".create-field-type [data-type='DECIMAL']" is clicked
    And selector ".create-submit" is clicked
    Then selector ".create-validation" contains "needs a DECIMAL precision from 1 to 76 and a scale from 0 to the precision"
    When selector ".create-decimal-precision" is filled with "10"
    And selector ".create-decimal-scale" is filled with "11"
    And selector ".create-submit" is clicked
    Then selector ".create-validation" contains "needs a DECIMAL precision from 1 to 76 and a scale from 0 to the precision"
    When selector ".create-decimal-scale" is filled with "2"
    Then selector ".create-preview" contains "price DECIMAL<10, 2>"
    When selector ".create-add-vector" is clicked
    Then selector ".create-preview" contains "price VEC<DECIMAL<10, 2>>"
    When selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    And selector ".prompt-row input" is filled with "SHOW CREATE SCHEMA priced;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "price VEC<DECIMAL<10, 2>>" exactly 2 times

  Scenario: A branch form declares inherited partitions and inherited partitions grouped into a count
    Given a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN {{domain}};
      CREATE SCHEMA tenant_key (tenant U32);
      """
    And the web console is opened on the leader node
    Then selector ".domain-menu [data-domain='{{domain}}'].active" exists
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='parametrizer']" is clicked
    And selector ".create-name" is filled with "observed_tenants"
    And selector ".create-schema-ref .create-choice-search" is filled with "tenant_key"
    Then selector ".create-schema-ref [data-value='tenant_key']" exists
    When selector ".create-schema-ref [data-value='tenant_key']" is clicked
    And selector ".create-ttl" is filled with "5m"
    And selector ".create-max-branches" is filled with "2"
    Then selector ".create-partitions-options [data-value='<count>'].active" exists
    And selector ".create-partitions" has value "1"
    When selector ".create-partitions" is filled with "8"
    And selector ".create-submit" is clicked
    Then selector ".create-validation" contains "Maximum branches must be at least the partition count, 8"
    When selector ".create-partitions-options [data-value='INHERITED']" is clicked
    Then selector ".create-partitions-options [data-value='INHERITED'].active" exists
    And selector ".create-partitions" does not exist
    And selector ".create-preview" contains "TTL 5m PARTITIONS INHERITED MAX BRANCHES 2 EVICT LRU"
    When selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    And selector ".prompt-row input" is filled with "SHOW CREATE PARAMETRIZER observed_tenants;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "CREATE PARAMETRIZER observed_tenants SCHEMA tenant_key TTL 5m PARTITIONS INHERITED MAX BRANCHES 2 EVICT LRU;" exactly 2 times
    # A reopened form keeps its draft, so the second parametrizer starts from the first one's choices.
    When selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='parametrizer']" is clicked
    Then selector ".create-partitions-options [data-value='INHERITED'].active" exists
    When selector ".create-name" is filled with "grouped_tenants"
    And selector ".create-partitions-options [data-value='<count> INHERITED']" is clicked
    Then selector ".create-partitions" has value "8"
    When selector ".create-partitions" is filled with "4"
    And selector ".create-max-branches" is filled with "3"
    And selector ".create-submit" is clicked
    Then selector ".create-validation" contains "Maximum branches must be at least the partition count, 4"
    When selector ".create-max-branches" is filled with "4"
    Then selector ".create-preview" contains "TTL 5m PARTITIONS 4 INHERITED MAX BRANCHES 4 EVICT LRU"
    When selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    And selector ".prompt-row input" is filled with "SHOW CREATE PARAMETRIZER grouped_tenants;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "CREATE PARAMETRIZER grouped_tenants SCHEMA tenant_key TTL 5m PARTITIONS 4 INHERITED MAX BRANCHES 4 EVICT LRU;" exactly 2 times

  Scenario: Changing a branch draft's domain retains and invalidates its selected schema
    Given a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN {{domain}};
      CREATE DOMAIN {{domain}}_other;
      CREATE SCHEMA tenant_key (tenant U32);
      """
    And the web console is opened on the leader node
    Then selector ".domain-menu [data-domain='{{domain}}'].active" exists
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='parametrizer']" is clicked
    And selector ".create-name" is filled with "retained_branch"
    And selector ".create-schema-ref .create-choice-search" is filled with "tenant_key"
    Then selector ".create-schema-ref [data-value='tenant_key']" exists
    When selector ".create-schema-ref [data-value='tenant_key']" is clicked
    And selector ".create-ttl" is filled with "5m"
    And selector ".create-close" is clicked
    And selector ".domain-select" is clicked
    And selector ".domain-menu [data-domain='{{domain}}_other']" is clicked
    And selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='parametrizer']" is clicked
    Then selector ".create-scope" contains "{{domain}}"
    And selector ".create-scope-change" exists
    When selector ".create-scope-change" is clicked
    Then selector ".create-scope" contains "{{domain}}_other"
    And selector ".create-selected-schema" contains "tenant_key"
    And selector ".create-reference-invalid" exists
    When selector ".create-submit" is clicked
    Then selector ".create-validation" contains "selected schema belongs to a changed context"

  Scenario: A selected branch schema remains usable after leader reconnection
    Given a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN {{domain}};
      CREATE SCHEMA reconnect_key (tenant U32);
      """
    Then the current leader node is saved as placeholder "old_leader"
    And a node other than placeholder "old_leader" is saved as placeholder "new_leader"
    When leadership is transferred from node "{{new_leader}}" to node "{{old_leader}}"
    And the web console is opened on node "{{old_leader}}"
    Then selector ".domain-menu [data-domain='{{domain}}'].active" exists
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='parametrizer']" is clicked
    And selector ".create-name" is filled with "reconnected_branch"
    And selector ".create-schema-ref .create-choice-search" is filled with "reconnect_key"
    Then selector ".create-schema-ref [data-value='reconnect_key']" exists
    When selector ".create-schema-ref [data-value='reconnect_key']" is clicked
    And selector ".create-ttl" is filled with "5m"
    And selector ".create-max-branches" is filled with "1024"
    And leadership is transferred from node "{{old_leader}}" to node "{{new_leader}}"
    Then node "{{old_leader}}" eventually reports leader "{{new_leader}}"
    And selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".create-selected-schema" contains "reconnect_key"
    When selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    And selector ".prompt-row input" is filled with "SHOW CREATE PARAMETRIZER reconnected_branch;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "CREATE PARAMETRIZER reconnected_branch SCHEMA reconnect_key TTL 5m MAX BRANCHES 1024 EVICT LRU;" exactly 2 times
