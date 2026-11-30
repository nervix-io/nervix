Feature: Web console visual codec and signaling protocol creation

  @visual_codec_create
  Scenario Outline: A schema codec created from exact wire and internal schema choices is usable
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN {{domain}};
      CREATE SCHEMA visual_payload (message STRING);
      CREATE WIRE JSON SCHEMA visual_payload_wire MODE STRICT (message string);
      """
    And the web console is opened on the leader node
    Then selector ".domain-menu [data-domain='{{domain}}'].active" exists
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='codec']" is clicked
    And selector ".create-name" is filled with "visual_payload_codec"
    Then selector ".create-codec-format [data-format='wire-json']" contains "WIRE JSON"
    And selector ".create-codec-format [data-format='wire-cbor']" contains "WIRE CBOR"
    And selector ".create-codec-format [data-format='wire-avro']" contains "WIRE AVRO"
    And selector ".create-codec-format [data-format='json']" contains "JAQ JSON"
    And selector ".create-codec-format [data-format='yaml']" contains "JAQ YAML"
    And selector ".create-codec-format [data-format='toml']" contains "JAQ TOML"
    And selector ".create-codec-format [data-format='xml']" contains "JAQ XML"
    And selector ".create-codec-format [data-format='cbor']" contains "JAQ CBOR"
    And selector ".create-codec-format [data-format='protobuf']" contains "PROTOBUF"
    And selector ".create-codec-format [data-format='syslog']" contains "SYSLOG"
    When selector ".create-codec-format [data-format='wire-json']" is clicked
    And selector ".create-codec-schema .create-choice-search" is filled with "visual_payload"
    Then selector ".create-codec-schema [data-value='visual_payload']" exists
    When selector ".create-codec-schema [data-value='visual_payload']" is clicked
    And selector ".create-codec-wire-schema .create-choice-search" is filled with "visual_payload_wire"
    Then selector ".create-codec-wire-schema [data-value='visual_payload_wire']" exists
    When selector ".create-codec-wire-schema [data-value='visual_payload_wire']" is clicked
    Then selector ".create-preview" contains "CREATE WIRE JSON CODEC visual_payload_codec"
    And selector ".create-preview" contains "FROM WIRE SCHEMA visual_payload_wire"
    When selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    And selector ".prompt-row input" is filled with "SHOW CREATE CODEC visual_payload_codec;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "CREATE WIRE JSON CODEC visual_payload_codec"
    And selector ".terminal" contains "FROM WIRE SCHEMA visual_payload_wire"
    When these Plexus commands are executed on the leader node
      """
      CREATE RELAY visual_inbox SCHEMA visual_payload UNPARAMETRIZED;
      CREATE VHOST visual_edge http-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT visual_ingest ON visual_edge PATH '/ingest';
      CREATE HTTP ENDPOINT INGESTOR visual_ingestor FROM visual_ingest MODE NO ACK ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING visual_payload_codec TO visual_inbox INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON MESSAGE ERROR LOG ON GENERAL ERROR LOG;
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @visual_codec_base64
  Scenario Outline: A visual codec declares BASE64 for byte text in a <format> string
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN {{domain}};
      CREATE SCHEMA visual_binary (payload BYTES);
      CREATE WIRE <format> SCHEMA visual_binary_wire MODE STRICT (payload string);
      """
    And the web console is opened on the leader node
    Then selector ".domain-menu [data-domain='{{domain}}'].active" exists
    And selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='codec']" is clicked
    And selector ".create-name" is filled with "visual_binary_codec"
    And selector ".create-codec-format [data-format='<kind>']" is clicked
    And selector ".create-codec-schema .create-choice-search" is filled with "visual_binary"
    Then selector ".create-codec-schema [data-value='visual_binary']" exists
    When selector ".create-codec-schema [data-value='visual_binary']" is clicked
    And selector ".create-codec-wire-schema .create-choice-search" is filled with "visual_binary_wire"
    Then selector ".create-codec-wire-schema [data-value='visual_binary_wire']" exists
    When selector ".create-codec-wire-schema [data-value='visual_binary_wire']" is clicked
    And selector ".create-codec-encoding-add" is clicked
    And selector ".create-codec-encoding-field" is filled with "payload"
    And selector ".create-codec-encoding-format [data-value='BASE64']" is clicked
    Then selector ".create-codec-encoding-format [data-value='BASE64'].active" exists
    And selector ".create-preview" contains "ENCODE payload AS BASE64"
    And selector ".create-preview" contains "CREATE WIRE <format> CODEC visual_binary_codec"
    When selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    And selector ".prompt-row input" is filled with "SHOW CREATE CODEC visual_binary_codec;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "ENCODE payload AS BASE64"

    Examples:
      | cluster_size | format | kind      |
      | 1            | JSON   | wire-json |
      | 3            | JSON   | wire-json |
      | 1            | AVRO   | wire-avro |
      | 3            | AVRO   | wire-avro |

  @visual_codec_duration
  Scenario Outline: A visual codec writes a DURATION as a rounded number of seconds in a <format> <wire_type>
    Given a <cluster_size> node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN {{domain}};
      CREATE SCHEMA visual_timed (wait DURATION);
      CREATE WIRE <format> SCHEMA visual_timed_wire MODE STRICT (wait <wire_type>);
      """
    And the web console is opened on the leader node
    Then selector ".domain-menu [data-domain='{{domain}}'].active" exists
    And selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='codec']" is clicked
    And selector ".create-name" is filled with "visual_timed_codec"
    And selector ".create-codec-format [data-format='<kind>']" is clicked
    And selector ".create-codec-schema .create-choice-search" is filled with "visual_timed"
    Then selector ".create-codec-schema [data-value='visual_timed']" exists
    When selector ".create-codec-schema [data-value='visual_timed']" is clicked
    And selector ".create-codec-wire-schema .create-choice-search" is filled with "visual_timed_wire"
    Then selector ".create-codec-wire-schema [data-value='visual_timed_wire']" exists
    When selector ".create-codec-wire-schema [data-value='visual_timed_wire']" is clicked
    And selector ".create-codec-encoding-add" is clicked
    And selector ".create-codec-encoding-field" is filled with "wait"
    And selector ".create-codec-encoding-format [data-value='SECONDS']" is clicked
    Then selector ".create-codec-encoding-format [data-value='SECONDS'].active" exists
    And selector ".create-codec-encoding-rounding [data-value='none'].active" exists
    And selector ".create-preview" contains "ENCODE wait AS SECONDS;"
    When selector ".create-codec-encoding-rounding [data-value='ROUND']" is clicked
    Then selector ".create-codec-encoding-rounding [data-value='ROUND'].active" exists
    And selector ".create-codec-encoding-format [data-value='SECONDS'].active" exists
    And selector ".create-preview" contains "ENCODE wait AS SECONDS ROUND"
    When selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    And selector ".prompt-row input" is filled with "SHOW CREATE CODEC visual_timed_codec;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "ENCODE wait AS SECONDS ROUND"

    Examples:
      | cluster_size | format | kind      | wire_type |
      | 1            | JSON   | wire-json | integer   |
      | 3            | JSON   | wire-json | integer   |
      | 1            | AVRO   | wire-avro | long      |
      | 3            | CBOR   | wire-cbor | float     |

  @visual_signaling_create
  Scenario: A multi-step signaling protocol retains its order and program text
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
    And selector ".create-menu [data-create-kind='signaling-protocol']" is clicked
    And selector ".create-name" is filled with "visual_handshake"
    And selector ".create-signaling-format [data-format='json']" is clicked
    And selector ".create-signaling-add-send" is clicked
    And selector ".create-signaling-step:nth-of-type(1) .create-signaling-send-program" is filled with "{id: 1}"
    And selector ".create-signaling-add-wait" is clicked
    And selector ".create-signaling-step:nth-of-type(2) .create-signaling-wait-matcher" is filled with ".id == 1"
    And selector ".create-signaling-step:nth-of-type(2) .create-signaling-capture-enabled" is clicked
    And selector ".create-signaling-step:nth-of-type(2) .create-signaling-capture" is filled with "{token: .token}"
    And selector ".create-signaling-step:nth-of-type(2) .create-signaling-wait-fail-list .create-signaling-program-add" is clicked
    And selector ".create-signaling-step:nth-of-type(2) .create-signaling-wait-fail" is filled with ".error"
    And selector ".create-signaling-fail-list .create-signaling-program-add" is clicked
    And selector ".create-signaling-fail" is filled with ".fatal"
    And selector ".create-signaling-step:nth-of-type(2) .create-signaling-accept-data" is clicked
    And selector ".create-signaling-timeout" is filled with "5s"
    Then selector ".create-preview" contains "SEND JAQ"
    And selector ".create-preview" contains "WAIT JAQ"
    And selector ".create-preview" contains "CAPTURE"
    When selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    And selector ".prompt-row input" is filled with "SHOW CREATE SIGNALING PROTOCOL visual_handshake;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "CREATE SIGNALING PROTOCOL visual_handshake"
    And selector ".terminal" contains "WAIT JAQ"
    When these Plexus commands are executed on the leader node
      """
      CREATE VHOST visual_edge ws-{{test_id}}.example.com;
      CREATE WEBSOCKETS ENDPOINT visual_socket ON visual_edge PATH '/ws' WITH SIGNALING PROTOCOL visual_handshake;
      """

  @visual_jaq_codec_create
  Scenario: A jaq codec keeps decode, encode and batch programs through canonical creation
    Given a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN {{domain}};
      CREATE SCHEMA visual_payload (message STRING);
      """
    And the web console is opened on the leader node
    Then selector ".domain-menu [data-domain='{{domain}}'].active" exists
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='codec']" is clicked
    And selector ".create-name" is filled with "visual_jaq_codec"
    And selector ".create-codec-format [data-format='json']" is clicked
    And selector ".create-codec-schema .create-choice-search" is filled with "visual_payload"
    Then selector ".create-codec-schema [data-value='visual_payload']" exists
    When selector ".create-codec-schema [data-value='visual_payload']" is clicked
    And selector ".create-codec-ingestion-enabled" is clicked
    And selector ".create-codec-ingestion-program" is filled with "."
    And selector ".create-codec-emitting-enabled" is clicked
    And selector ".create-codec-emitting-program" is filled with "{message: .message}"
    And selector ".create-codec-batch-enabled" is clicked
    And selector ".create-codec-batch-program" is filled with "{records: .}"
    Then selector ".create-preview" contains "ON EMITTING BATCH"
    And selector ".create-preview" contains "CREATE JAQ JSON CODEC visual_jaq_codec"
    When selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    And selector ".prompt-row input" is filled with "SHOW CREATE CODEC visual_jaq_codec;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "ON INGESTION"
    And selector ".terminal" contains "ON EMITTING BATCH"

  @visual_protobuf_create
  Scenario: A resource-backed codec selects a completed version and file explicitly
    Given a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    And node "node-1" has resource directory "visual_proto" containing
      """
      {
        "payload.proto": "syntax = \"proto3\"; package visual; message Payload { string message = 1; }"
      }
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE DOMAIN {{domain}};
      CREATE SCHEMA visual_payload (message STRING);
      CREATE RESOURCE visual_proto_bundle;
      UPLOAD RESOURCE visual_proto_bundle VERSION '{{visual_proto}}';
      """
    And the web console is opened on the leader node
    Then selector ".domain-menu [data-domain='{{domain}}'].active" exists
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='codec']" is clicked
    And selector ".create-name" is filled with "visual_proto_codec"
    And selector ".create-codec-format [data-format='protobuf']" is clicked
    And selector ".create-codec-schema .create-choice-search" is filled with "visual_payload"
    Then selector ".create-codec-schema [data-value='visual_payload']" exists
    When selector ".create-codec-schema [data-value='visual_payload']" is clicked
    And selector ".create-protobuf-resource .create-choice-search" is filled with "visual_proto_bundle"
    Then selector ".create-protobuf-resource [data-value='visual_proto_bundle']" exists
    When selector ".create-protobuf-resource [data-value='visual_proto_bundle']" is clicked
    Then selector ".create-protobuf-version [data-value='LATEST']" exists
    When selector ".create-protobuf-version [data-value='LATEST']" is clicked
    And selector ".create-protobuf-file" is filled with "payload.proto"
    And selector ".create-codec-message" is filled with "visual.Payload"
    And selector ".create-codec-ingestion-enabled" is clicked
    And selector ".create-codec-ingestion-program" is filled with "."
    Then selector ".create-preview" contains "VERSION LATEST"
    When selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    And selector ".prompt-row input" is filled with "SHOW CREATE CODEC visual_proto_codec;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "VERSION 1"
    And selector ".terminal" contains "payload.proto"

  @visual_invalid_codec
  Scenario: An invalid jaq program keeps the editable draft and never reports completion
    Given a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN {{domain}};
      CREATE SCHEMA visual_payload (message STRING);
      """
    And the web console is opened on the leader node
    Then selector ".domain-menu [data-domain='{{domain}}'].active" exists
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='codec']" is clicked
    And selector ".create-name" is filled with "visual_invalid_codec"
    And selector ".create-codec-format [data-format='json']" is clicked
    And selector ".create-codec-schema .create-choice-search" is filled with "visual_payload"
    Then selector ".create-codec-schema [data-value='visual_payload']" exists
    When selector ".create-codec-schema [data-value='visual_payload']" is clicked
    And selector ".create-codec-ingestion-enabled" is clicked
    And selector ".create-codec-ingestion-program" is filled with "["
    And selector ".create-submit" is clicked
    Then selector ".create-status" contains "Failed"
    And selector ".create-error" contains "invalid ingestion jaq transformation"
    And selector ".create-codec-ingestion-program" has value "["
    When selector ".create-codec-ingestion-program" is filled with "."
    And selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"

  @visual_codec_transaction
  Scenario: A codec can choose a wire schema staged earlier in its transaction
    Given a 1 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN {{domain}};
      CREATE SCHEMA visual_payload (message STRING);
      """
    And the web console is opened on the leader node
    Then selector ".domain-menu [data-domain='{{domain}}'].active" exists
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".prompt-row input" is filled with "BEGIN;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".prompt-row" contains "{{domain}} tx"
    When selector ".prompt-row input" is filled with "CREATE WIRE JSON SCHEMA staged_wire MODE STRICT (message string);"
    And selector ".prompt-row input" is pressed with "Enter"
    When selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='codec']" is clicked
    And selector ".create-name" is filled with "staged_codec"
    And selector ".create-codec-format [data-format='wire-json']" is clicked
    And selector ".create-codec-schema .create-choice-search" is filled with "visual_payload"
    Then selector ".create-codec-schema [data-value='visual_payload']" exists
    When selector ".create-codec-schema [data-value='visual_payload']" is clicked
    And selector ".create-codec-wire-schema .create-choice-search" is filled with "staged_wire"
    Then selector ".create-codec-wire-schema [data-value='staged_wire']" exists
    When selector ".create-codec-wire-schema [data-value='staged_wire']" is clicked
    And selector ".create-submit" is clicked
    Then selector ".create-status" contains "Queued in transaction"
    And selector ".create-status" contains "position 2"
    When selector ".create-close" is clicked
    And selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='signaling-protocol']" is clicked
    And selector ".create-name" is filled with "staged_handshake"
    And selector ".create-signaling-format [data-format='json']" is clicked
    And selector ".create-signaling-add-send" is clicked
    And selector ".create-signaling-step:nth-of-type(1) .create-signaling-send-program" is filled with "{id: 1}"
    And selector ".create-signaling-add-wait" is clicked
    And selector ".create-signaling-step:nth-of-type(2) .create-signaling-wait-matcher" is filled with ".id == 1"
    And selector ".create-signaling-timeout" is filled with "5s"
    And selector ".create-submit" is clicked
    Then selector ".create-status" contains "Queued in transaction"
    And selector ".create-status" contains "position 3"
    When selector ".create-close" is clicked
    And selector ".transaction-indicator" is clicked
    Then selector ".transaction-inspector .inspector-summary" contains "3 accepted"
    And selector ".transaction-inspector .inspector-summary" contains "COMPLETE"
    When selector ".transaction-inspector button[aria-label='Close transaction inspector']" is clicked
    And selector ".prompt-row input" is filled with "COMMIT;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".transaction-indicator" eventually disappears
    When selector ".prompt-row input" is filled with "SHOW CREATE CODEC staged_codec;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "FROM WIRE SCHEMA staged_wire"
    When selector ".prompt-row input" is filled with "SHOW CREATE SIGNALING PROTOCOL staged_handshake;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "CREATE SIGNALING PROTOCOL staged_handshake"

  @visual_codec_reconnect
  Scenario: Selected codec references survive a leader reconnection
    Given a 3 node nervix cluster is started
    And the active domain is "{{domain}}"
    When these Plexus commands are executed on the leader node
      """
      CREATE DOMAIN {{domain}};
      CREATE SCHEMA visual_payload (message STRING);
      CREATE WIRE JSON SCHEMA visual_payload_wire MODE STRICT (message string);
      """
    Then the current leader node is saved as placeholder "old_leader"
    And a node other than placeholder "old_leader" is saved as placeholder "new_leader"
    When leadership is transferred from node "{{new_leader}}" to node "{{old_leader}}"
    And the web console is opened on node "{{old_leader}}"
    Then selector ".domain-menu [data-domain='{{domain}}'].active" exists
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When selector ".create-menu-button" is clicked
    And selector ".create-menu [data-create-kind='codec']" is clicked
    And selector ".create-name" is filled with "reconnected_codec"
    And selector ".create-codec-format [data-format='wire-json']" is clicked
    And selector ".create-codec-schema .create-choice-search" is filled with "visual_payload"
    Then selector ".create-codec-schema [data-value='visual_payload']" exists
    When selector ".create-codec-schema [data-value='visual_payload']" is clicked
    And selector ".create-codec-wire-schema .create-choice-search" is filled with "visual_payload_wire"
    Then selector ".create-codec-wire-schema [data-value='visual_payload_wire']" exists
    When selector ".create-codec-wire-schema [data-value='visual_payload_wire']" is clicked
    And leadership is transferred from node "{{old_leader}}" to node "{{new_leader}}"
    Then node "{{old_leader}}" eventually reports leader "{{new_leader}}"
    And selector ".topbar-status .pill.ok" contains "CONNECTED"
    And selector ".create-preview" contains "FROM WIRE SCHEMA visual_payload_wire"
    When selector ".create-submit" is clicked
    Then selector ".create-status" contains "Completed"
    When selector ".create-close" is clicked
    And selector ".prompt-row input" is filled with "SHOW CREATE CODEC reconnected_codec;"
    And selector ".prompt-row input" is pressed with "Enter"
    Then selector ".terminal" contains "CREATE WIRE JSON CODEC reconnected_codec"
