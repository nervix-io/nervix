Feature: NATS client authentication and permissions
  Nervix uses each declared authentication method for both subscriptions and publications.
  The brokers enforce token, user nkey and account-signed credentials independently. A server that
  refuses a client's login, or a logged-in client's subject or lookup, refuses what the client's
  setup asks for: every NATS entity shows that refusal as misconfigured, keeps what it holds and
  retries from its initial delay, with further failures growing the delay up to its maximum.

  @nats_authentication @deloxide_stress
  Scenario Outline: NATS ingestors and emitters authenticate with <method>
    Given NATS authentication servers are running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And node "node-1" has NATS credentials in resource directory "nats_identity_path"
    When these Plexus commands are executed
      """
      CREATE RESOURCE nats_identity;
      """
    And these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE nats_identity VERSION "{{nats_identity_path}}";
      """
    And these Plexus commands are executed
      """
      CREATE SCHEMA notification (user_id I64);
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE RELAY delivered SCHEMA notification UNPARAMETRIZED;
      CREATE NATS CLIENT authenticated MOUNT nats_identity VERSION 1 CONFIG {
        'addr' = '{{nats_<method>_addr}}', '<key>' = '<value>', 'max_message_size' = 1048576
      };
      CREATE NATS SUBJECT INGESTOR intake
        FROM authenticated SUBJECT 'auth_in_{{test_id}}' QUEUE GROUP 'input' INSTANCES 1
        MODE NO ACK ON QUIESCE DROP DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE NATS SUBJECT EMITTER forward FROM notifications
        TO authenticated SUBJECT 'auth_out_{{test_id}}' MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ON LOST IN FLIGHT RESEND ENCODE USING notification_codec INHERIT ALL FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE NATS SUBJECT INGESTOR returning
        FROM authenticated SUBJECT 'auth_out_{{test_id}}' QUEUE GROUP 'output' INSTANCES 1
        MODE NO ACK ON QUIESCE DROP DECODE USING notification_codec
        TO delivered INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION received TO delivered;
      START;
      """
    Then within "30s" repeatedly publishing an authenticated NATS <method> message to subject "auth_in_{{test_id}}" yields a relay subscription payload
      """
      {"user_id":42}
      """
    And the last relay subscription payload contains '{"user_id":42}'
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE CLIENT authenticated;
      """
    Then the last command output contains
      """
      '<key>' = '********'
      """

    Examples:
      | cluster_size | method      | key              | value                        |
      | 1            | token       | token            | {{nats_token}}               |
      | 3            | token       | token            | {{nats_token}}               |
      | 1            | nkey        | nkey_seed        | {{nats_seed}}                |
      | 3            | nkey        | nkey_seed        | {{nats_seed}}                |
      | 1            | credentials | credentials_file | {{nats_identity}}/user.creds |
      | 3            | credentials | credentials_file | {{nats_identity}}/user.creds |

  # A server refuses a login without the identity it requires before the client is connected, so
  # every NATS entity of the client shows the server's answer as misconfigured.
  @nats_authentication_refusal @deloxide_stress
  Scenario Outline: A NATS broker refuses a client without its required <method> identity
    Given NATS authentication servers are running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE SCHEMA notification (user_id I64);
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE NATS CLIENT unauthenticated CONFIG { 'addr' = '{{nats_<method>_addr}}', 'max_message_size' = 1048576 };
      CREATE NATS CLIENT unauthenticated_stream CONFIG { 'addr' = '{{nats_<method>_addr}}', 'max_message_size' = 1048576 } INGESTOR { 'max_pull_bytes' = 1048576 };
      CREATE NATS SUBJECT INGESTOR refused
        FROM unauthenticated SUBJECT 'auth_{{test_id}}' QUEUE GROUP 'refused' INSTANCES 1
        MODE NO ACK ON QUIESCE DROP DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE NATS STREAM INGESTOR refused_stream
        FROM unauthenticated_stream STREAM 'auth_{{test_id}}' CONSUMER 'refused'
          MODE ACK SEQUENTIAL ACK TIMEOUT 10s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE NATS SUBJECT EMITTER refused_out FROM notifications
        TO unauthenticated SUBJECT 'auth_out_{{test_id}}' MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s
        ON LOST IN FLIGHT RESEND ENCODE USING notification_codec INHERIT ALL FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE NATS STREAM EMITTER refused_stream_out FROM notifications
        TO unauthenticated STREAM 'auth_out_{{test_id}}' SUBJECT 'auth_stream_out_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING notification_codec
        INHERIT ALL FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      """
    When these Plexus commands are executed
      """
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "refused" on the leader node contains
      """
      misconfigured: NATS answered: Authorization Violation
      """
    And within "30s" DESCRIBE INGESTOR "refused_stream" on the leader node contains
      """
      misconfigured: NATS answered: Authorization Violation
      """
    And within "30s" DESCRIBE EMITTER "refused_out" on the leader node contains
      """
      misconfigured: NATS answered: Authorization Violation
      """
    And within "30s" DESCRIBE EMITTER "refused_stream_out" on the leader node contains
      """
      misconfigured: NATS answered: Authorization Violation
      """
    And the last command output reports a reconnect backoff from "100ms" through "1s"

    Examples:
      | cluster_size | method      |
      | 1            | token       |
      | 3            | token       |
      | 1            | nkey        |
      | 3            | nkey        |
      | 1            | credentials |
      | 3            | credentials |

  # A logged-in client may still be refused the subject it subscribes or publishes to. The server
  # answers neither with anything but a notice of its own, after it read the subscription or the
  # publish: the ingestor's subscription receives nothing from then on, and the emitter holds every
  # write after the notice reached it.
  @nats_subject_permissions
  Scenario Outline: A NATS server's refusal of a subject is shown as misconfigured on the SUBJECT ingestor and emitter that use it
    Given a NATS server that refuses subjects and lookups is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification (user_id I64);
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA notification
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE RELAY posted SCHEMA notification UNPARAMETRIZED;
      CREATE VHOST edge refused-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT posted_endpoint ON edge PATH '/notifications';
      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM posted_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING ingest_codec
        TO posted INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE NATS CLIENT restricted CONFIG {
        'addr' = '{{nats_permissions_addr}}', 'max_message_size' = 1048576, 'nkey_seed' = '{{nats_subjects_seed}}'
      };
      CREATE NATS SUBJECT INGESTOR refused_in
        FROM restricted SUBJECT 'refused.in_{{test_id}}' QUEUE GROUP 'refused' INSTANCES 1
        MODE NO ACK ON QUIESCE DROP DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE NATS SUBJECT EMITTER refused_out FROM posted
        TO restricted SUBJECT 'refused.out_{{test_id}}' MODE NO ACK RETRY POLICY BACKOFF 1s MAX 1s
        ON LOST IN FLIGHT RESEND ENCODE USING notification_codec INHERIT ALL FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "refused_in" on the leader node contains
      """
      misconfigured: NATS answered: Permissions Violation for Subscription to "refused.in_{{test_id}}" using queue "refused"
      """
    # The NO ACK publish can clear the displayed error on its next attempt. Give this permission
    # check a full second to observe the refusal; retry growth is tested by the cadence scenarios.
    When http payloads are posted to host "refused-{{test_id}}.example.com" path "/notifications" until DESCRIBE EMITTER "refused_out" on the leader node reports it misconfigured
      """
      [{"user_id":7}]
      """
    Then the last command output contains
      """
      misconfigured: NATS answered: Permissions Violation for Publish to "refused.out_{{test_id}}"
      """
    And the last command output contains
      """
      reconnect backoff: 1s
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A client that may not look a JetStream stream or consumer up learns nothing about whether it
  # exists: the server answers the lookup with nothing but its notice. Both STREAM entities show
  # that their access was refused.
  @nats_lookup_permissions
  Scenario Outline: A NATS server's refusal of a JetStream lookup is shown as misconfigured on the STREAM ingestor and emitter
    Given a NATS server that refuses subjects and lookups is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification (user_id I64);
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE NATS CLIENT restricted CONFIG {
        'addr' = '{{nats_permissions_addr}}', 'max_message_size' = 1048576, 'nkey_seed' = '{{nats_lookups_seed}}'
      } INGESTOR { 'max_pull_bytes' = 1048576 };
      CREATE NATS STREAM INGESTOR unlooked_in
        FROM restricted STREAM 'unlooked_{{test_id}}' CONSUMER 'nervix_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 10s RETRY POLICY BACKOFF 100ms MAX 1s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE NATS STREAM EMITTER unlooked_out FROM notifications
        TO restricted STREAM 'unlooked_{{test_id}}' SUBJECT 'unlooked_out_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING notification_codec
        INHERIT ALL FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "unlooked_in" on the leader node contains
      """
      misconfigured: access to NATS consumer 'nervix_{{test_id}}' was refused: NATS answered: Permissions Violation for Publish to "$JS.API.CONSUMER.INFO.unlooked_{{test_id}}.nervix_{{test_id}}"
      """
    And within "30s" DESCRIBE EMITTER "unlooked_out" on the leader node contains
      """
      misconfigured: access to NATS stream 'unlooked_{{test_id}}' was refused: NATS answered: Permissions Violation for Publish to "$JS.API.STREAM.INFO.unlooked_{{test_id}}"
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A JetStream publish the server refuses gets no answer of its own: the emitter's stream exists
  # and was found, but the server drops what it publishes to a subject its user may not use. The
  # emitter keeps the message, shows the refusal and looks its stream up again before it sends more.
  @nats_stream_publish_permissions
  Scenario Outline: A NATS server's refusal of a JetStream publish holds the STREAM emitter's messages as misconfigured
    Given a NATS server that refuses subjects and lookups is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And NATS JetStream stream "refused_{{test_id}}" exists for subject "refused.stream_{{test_id}}" on the server that refuses subjects
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA notification (user_id I64);
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT (user_id integer);
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE JAQ JSON CODEC ingest_codec TO SCHEMA notification
        WITH JAQ TRANSFORMATIONS ON INGESTION '.[]';
      CREATE RELAY posted SCHEMA notification UNPARAMETRIZED;
      CREATE VHOST edge refused-stream-{{test_id}}.example.com;
      CREATE HTTP ENDPOINT posted_endpoint ON edge PATH '/notifications';
      CREATE HTTP ENDPOINT INGESTOR http_notifications
        FROM posted_endpoint MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING ingest_codec
        TO posted INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      CREATE NATS CLIENT restricted CONFIG {
        'addr' = '{{nats_permissions_addr}}', 'max_message_size' = 1048576, 'nkey_seed' = '{{nats_subjects_seed}}'
      };
      CREATE NATS STREAM EMITTER refused_stream_out FROM posted
        TO restricted STREAM 'refused_{{test_id}}' SUBJECT 'refused.stream_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING notification_codec
        INHERIT ALL FLUSH IMMEDIATE ON GENERAL ERROR LOG;
      START;
      """
    And http payload is posted to host "refused-stream-{{test_id}}.example.com" path "/notifications"
      """
      [{"user_id":11}]
      """
    Then within "20s" DESCRIBE EMITTER "refused_stream_out" on the leader node contains
      """
      misconfigured: NATS answered: Permissions Violation for Publish to "refused.stream_{{test_id}}"
      """
    And the last command output reports a reconnect backoff from "100ms" through "1s"

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: NATS clients refuse simultaneous authentication methods at CREATE
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands fail
      """
      CREATE NATS CLIENT ambiguous CONFIG {
        'addr' = 'nats://127.0.0.1:1', 'max_message_size' = 1048576, '<first>' = 'first', '<second>' = 'second'
      };
      """
    Then the last command error contains
      """
      mutually exclusive
      """

    Examples:
      | cluster_size | first            | second    |
      | 1            | credentials_file | token     |
      | 3            | credentials_file | token     |
      | 1            | credentials_file | nkey_seed |
      | 3            | credentials_file | nkey_seed |
      | 1            | nkey_seed        | token     |
      | 3            | nkey_seed        | token     |
