Feature: Kafka sign-in over TLS
  A Kafka client signs in with a SCRAM-SHA-512 password, or with a token it fetches from an OIDC
  token endpoint, over TLS. A wrong credential is reported as an authentication failure and
  delivers nothing; once the operator corrects it, the same ingestor and emitter read and write
  through the client. A token endpoint's refusal is reported even when it gives no reason, and the
  client keeps asking, so it signs in by itself once the endpoint admits it.

  @kafka_scram_sign_in
  Scenario Outline: A Kafka client signs in with a SCRAM-SHA-512 password over TLS once the operator corrects a refused password on <cluster_size> nodes
    Given Kafka is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka SCRAM user "scram_reader_{{test_id}}" exists with password "scram-fixture-password"
    And Kafka topic "scram_input_{{test_id}}" exists with 1 partitions
    And Kafka topic "scram_output_{{test_id}}" exists with 1 partitions
    And Kafka topic "scram_output_{{test_id}}" is observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And node "node-1" has dev TLS resource directory "dev_tls"
    When these Plexus commands are executed
      """
      CREATE RESOURCE dev_tls;
      """
    And these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE dev_tls VERSION "{{dev_tls}}";
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_scram
        MOUNT dev_tls VERSION 1
        CONFIG {
          'bootstrap.servers' = '{{kafka_scram_addr}}',
          'security.protocol' = 'sasl_ssl',
          'ssl.ca.location' = '{{dev_tls}}/ca.pem',
          'sasl.mechanism' = 'SCRAM-SHA-512',
          'sasl.username' = 'scram_reader_{{test_id}}',
          'sasl.password' = 'refused-scram-password',
          'socket.timeout.ms' = '2000'
        };
      CREATE KAFKA TOPIC INGESTOR reading
        FROM kafka_scram TOPIC 'scram_input_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'scram_{{test_id}}' START AT EARLIEST
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE KAFKA TOPIC EMITTER publishing FROM events
        TO kafka_scram TOPIC 'scram_output_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 1s
        ENCODE USING event_codec INHERIT ALL FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "reading" on the leader node contains
      """
      misconfigured: Authentication (Local: Authentication failure)
      """
    And within "30s" DESCRIBE EMITTER "publishing" on the leader node contains
      """
      misconfigured: access to topic 'scram_output_{{test_id}}' was refused
      """
    When Kafka message is published to topic "scram_input_{{test_id}}"
      """
      {"seq":42}
      """
    And these Plexus commands are executed on the leader node
      """
      ALTER CLIENT kafka_scram SET CONFIG { 'sasl.password' = 'scram-fixture-password' };
      """
    Then within "30s" the observed broker receives exactly these payloads
      """
      {"seq":42}
      """
    And within "30s" DESCRIBE INGESTOR "reading" on the leader node contains
      """
      misconfigured: -
      """
    And within "30s" DESCRIBE EMITTER "publishing" on the leader node contains
      """
      misconfigured: -
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE CLIENT kafka_scram;
      """
    Then the last command output contains
      """
      'sasl.mechanism' = 'SCRAM-SHA-512'
      """
    And the last command output does not contain
      """
      scram-fixture-password
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @kafka_oauthbearer_sign_in
  Scenario Outline: A Kafka client signs in with an OIDC token over TLS once the operator corrects the client secret the token endpoint refused on <cluster_size> nodes
    Given Kafka is running
    And the Kafka token server is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the Kafka token server admits client "oidc_reader_{{test_id}}" with secret "token-fixture-secret"
    And Kafka topic "oidc_input_{{test_id}}" exists with 1 partitions
    And Kafka topic "oidc_output_{{test_id}}" exists with 1 partitions
    And Kafka topic "oidc_output_{{test_id}}" is observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And node "node-1" has dev TLS resource directory "dev_tls"
    When these Plexus commands are executed
      """
      CREATE RESOURCE dev_tls;
      """
    And these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE dev_tls VERSION "{{dev_tls}}";
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_oidc
        MOUNT dev_tls VERSION 1
        CONFIG {
          'bootstrap.servers' = '{{kafka_oauth_addr}}',
          'security.protocol' = 'sasl_ssl',
          'ssl.ca.location' = '{{dev_tls}}/ca.pem',
          'sasl.mechanism' = 'OAUTHBEARER',
          'sasl.oauthbearer.method' = 'oidc',
          'sasl.oauthbearer.token.endpoint.url' = '{{kafka_token_url}}',
          'https.ca.location' = '{{dev_tls}}/ca.pem',
          'sasl.oauthbearer.client.credentials.client.id' = 'oidc_reader_{{test_id}}',
          'sasl.oauthbearer.client.credentials.client.secret' = 'refused-token-secret',
          'sasl.oauthbearer.scope' = '{{kafka_token_scope}}',
          'socket.timeout.ms' = '2000'
        };
      CREATE KAFKA TOPIC INGESTOR reading
        FROM kafka_oidc TOPIC 'oidc_input_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'oidc_{{test_id}}' START AT EARLIEST
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE KAFKA TOPIC EMITTER publishing FROM events
        TO kafka_oidc TOPIC 'oidc_output_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 1s
        ENCODE USING event_codec INHERIT ALL FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "reading" on the leader node contains
      """
      misconfigured: Authentication (Local: Authentication failure)
      """
    And within "30s" DESCRIBE EMITTER "publishing" on the leader node contains
      """
      misconfigured: access to topic 'oidc_output_{{test_id}}' was refused
      """
    When Kafka message is published to topic "oidc_input_{{test_id}}"
      """
      {"seq":42}
      """
    And these Plexus commands are executed on the leader node
      """
      ALTER CLIENT kafka_oidc SET CONFIG {
        'sasl.oauthbearer.client.credentials.client.secret' = 'token-fixture-secret'
      };
      """
    Then within "30s" the observed broker receives exactly these payloads
      """
      {"seq":42}
      """
    And within "30s" DESCRIBE INGESTOR "reading" on the leader node contains
      """
      misconfigured: -
      """
    And within "30s" DESCRIBE EMITTER "publishing" on the leader node contains
      """
      misconfigured: -
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE CLIENT kafka_oidc;
      """
    Then the last command output contains
      """
      'sasl.mechanism' = 'OAUTHBEARER'
      """
    And the last command output does not contain
      """
      token-fixture-secret
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @kafka_oauthbearer_refused_token
  Scenario Outline: Kafka refuses an OIDC token issued for another audience, and the client signs in once the operator asks for the broker's audience on <cluster_size> nodes
    Given Kafka is running
    And the Kafka token server is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the Kafka token server admits client "oidc_audience_{{test_id}}" with secret "token-fixture-secret"
    And Kafka topic "audience_input_{{test_id}}" exists with 1 partitions
    And Kafka topic "audience_output_{{test_id}}" exists with 1 partitions
    And Kafka topic "audience_output_{{test_id}}" is observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And node "node-1" has dev TLS resource directory "dev_tls"
    When these Plexus commands are executed
      """
      CREATE RESOURCE dev_tls;
      """
    And these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE dev_tls VERSION "{{dev_tls}}";
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_oidc
        MOUNT dev_tls VERSION 1
        CONFIG {
          'bootstrap.servers' = '{{kafka_oauth_addr}}',
          'security.protocol' = 'sasl_ssl',
          'ssl.ca.location' = '{{dev_tls}}/ca.pem',
          'sasl.mechanism' = 'OAUTHBEARER',
          'sasl.oauthbearer.method' = 'oidc',
          'sasl.oauthbearer.token.endpoint.url' = '{{kafka_token_url}}',
          'https.ca.location' = '{{dev_tls}}/ca.pem',
          'sasl.oauthbearer.client.credentials.client.id' = 'oidc_audience_{{test_id}}',
          'sasl.oauthbearer.client.credentials.client.secret' = 'token-fixture-secret',
          'sasl.oauthbearer.scope' = 'another-audience',
          'socket.timeout.ms' = '2000'
        };
      CREATE KAFKA TOPIC INGESTOR reading
        FROM kafka_oidc TOPIC 'audience_input_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'audience_{{test_id}}' START AT EARLIEST
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE KAFKA TOPIC EMITTER publishing FROM events
        TO kafka_oidc TOPIC 'audience_output_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 1s
        ENCODE USING event_codec INHERIT ALL FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "reading" on the leader node contains
      """
      misconfigured: Authentication (Local: Authentication failure)
      """
    And within "30s" DESCRIBE EMITTER "publishing" on the leader node contains
      """
      misconfigured: access to topic 'audience_output_{{test_id}}' was refused
      """
    When Kafka message is published to topic "audience_input_{{test_id}}"
      """
      {"seq":42}
      """
    And these Plexus commands are executed on the leader node
      """
      ALTER CLIENT kafka_oidc SET CONFIG { 'sasl.oauthbearer.scope' = '{{kafka_token_scope}}' };
      """
    Then within "30s" the observed broker receives exactly these payloads
      """
      {"seq":42}
      """
    And within "30s" DESCRIBE INGESTOR "reading" on the leader node contains
      """
      misconfigured: -
      """
    And within "30s" DESCRIBE EMITTER "publishing" on the leader node contains
      """
      misconfigured: -
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @kafka_oauthbearer_unexplained_refusal
  Scenario Outline: A Kafka client reports a token refusal that gives no reason, and signs in by itself once the token endpoint admits it on <cluster_size> nodes
    Given Kafka is running
    And the Kafka token server is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And Kafka topic "unexplained_input_{{test_id}}" exists with 1 partitions
    And Kafka topic "unexplained_output_{{test_id}}" exists with 1 partitions
    And Kafka topic "unexplained_output_{{test_id}}" is observed
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And node "node-1" has dev TLS resource directory "dev_tls"
    When these Plexus commands are executed
      """
      CREATE RESOURCE dev_tls;
      """
    And these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE dev_tls VERSION "{{dev_tls}}";
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event ( seq I64 );
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT ( seq integer );
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE KAFKA CLIENT kafka_oidc
        MOUNT dev_tls VERSION 1
        CONFIG {
          'bootstrap.servers' = '{{kafka_oauth_addr}}',
          'security.protocol' = 'sasl_ssl',
          'ssl.ca.location' = '{{dev_tls}}/ca.pem',
          'sasl.mechanism' = 'OAUTHBEARER',
          'sasl.oauthbearer.method' = 'oidc',
          'sasl.oauthbearer.token.endpoint.url' = '{{kafka_unexplained_token_url}}',
          'https.ca.location' = '{{dev_tls}}/ca.pem',
          'sasl.oauthbearer.client.credentials.client.id' = 'oidc_waiting_{{test_id}}',
          'sasl.oauthbearer.client.credentials.client.secret' = 'token-fixture-secret',
          'sasl.oauthbearer.scope' = '{{kafka_token_scope}}',
          'socket.timeout.ms' = '2000'
        };
      CREATE KAFKA TOPIC INGESTOR reading
        FROM kafka_oidc TOPIC 'unexplained_input_{{test_id}}'
        OFFSET BY CONSUMER GROUP 'unexplained_{{test_id}}' START AT EARLIEST
        MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE KAFKA TOPIC EMITTER publishing FROM events
        TO kafka_oidc TOPIC 'unexplained_output_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 1s
        ENCODE USING event_codec INHERIT ALL FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "reading" on the leader node contains
      """
      misconfigured: Authentication (Local: Authentication failure)
      """
    And within "30s" DESCRIBE EMITTER "publishing" on the leader node contains
      """
      misconfigured: access to topic 'unexplained_output_{{test_id}}' was refused
      """
    When Kafka message is published to topic "unexplained_input_{{test_id}}"
      """
      {"seq":42}
      """
    And the Kafka token server admits client "oidc_waiting_{{test_id}}" with secret "token-fixture-secret"
    Then within "45s" the observed broker receives exactly these payloads
      """
      {"seq":42}
      """
    And within "30s" DESCRIBE INGESTOR "reading" on the leader node contains
      """
      misconfigured: -
      """
    And within "30s" DESCRIBE EMITTER "publishing" on the leader node contains
      """
      misconfigured: -
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
