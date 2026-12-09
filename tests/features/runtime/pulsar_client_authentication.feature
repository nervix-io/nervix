Feature: Pulsar clients authenticate to their broker
  A Pulsar client presents a token, a client certificate or both, and both directions connect
  through the one client they share. These scenarios run against a broker that refuses every
  client without a credential, so a message that crosses it proves the credential reached it.

  Scenario Outline: A Pulsar client with <credential> reads and writes through a broker that requires it
    Given Pulsar with authentication is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And node "node-1" has dev TLS resource directory "dev_tls"
    And authenticated Pulsar topic "authenticated_out_{{test_id}}" is observed
    When these Plexus commands are executed
      """
      CREATE RESOURCE dev_tls;
      """
    And these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE dev_tls VERSION "{{dev_tls}}";
      """
    And these Plexus commands are executed
      """
      CREATE SCHEMA notification ( user_id I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE PULSAR CLIENT authenticated
        MOUNT dev_tls VERSION 1
        CONFIG { <client_config> };
      CREATE PULSAR TOPIC INGESTOR authenticated_in
        FROM authenticated TOPIC 'authenticated_in_{{test_id}}'
          SUBSCRIPTION 'authenticated_{{test_id}}' OWNED BY INGESTOR START AT EARLIEST TYPE SHARED
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE PULSAR TOPIC EMITTER authenticated_out FROM notifications
        TO authenticated TOPIC 'authenticated_out_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 250ms MAX 5s
          ENCODE USING notification_codec
        INHERIT ALL
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      START;
      """
    And authenticated Pulsar message is published to topic "authenticated_in_{{test_id}}"
      """
      {"user_id":42}
      """
    Then the observed broker receives a payload
      """
      {"user_id":42}
      """

    Examples:
      | cluster_size | credential                       | client_config                                                                                                                                                                                            |
      | 1            | a token                          | 'addr' = '{{pulsar_auth_addr}}', 'auth_token' = '{{pulsar_auth_token}}'                                                                                                                                  |
      | 3            | a token                          | 'addr' = '{{pulsar_auth_addr}}', 'auth_token' = '{{pulsar_auth_token}}'                                                                                                                                  |
      | 1            | a client certificate             | 'addr' = '{{pulsar_auth_tls_addr}}', 'tls_ca_file' = '{{dev_tls}}/ca.pem', 'tls_cert_file' = '{{dev_tls}}/node.pem', 'tls_key_file' = '{{dev_tls}}/node-key.pem'                                         |
      | 3            | a client certificate             | 'addr' = '{{pulsar_auth_tls_addr}}', 'tls_ca_file' = '{{dev_tls}}/ca.pem', 'tls_cert_file' = '{{dev_tls}}/node.pem', 'tls_key_file' = '{{dev_tls}}/node-key.pem'                                         |
      | 1            | a client certificate and a token | 'addr' = '{{pulsar_auth_tls_addr}}', 'auth_token' = '{{pulsar_auth_token}}', 'tls_ca_file' = '{{dev_tls}}/ca.pem', 'tls_cert_file' = '{{dev_tls}}/node.pem', 'tls_key_file' = '{{dev_tls}}/node-key.pem' |
      | 3            | a client certificate and a token | 'addr' = '{{pulsar_auth_tls_addr}}', 'auth_token' = '{{pulsar_auth_token}}', 'tls_ca_file' = '{{dev_tls}}/ca.pem', 'tls_cert_file' = '{{dev_tls}}/node.pem', 'tls_key_file' = '{{dev_tls}}/node-key.pem' |

  # An emitter that cannot connect reports why on whichever node runs it, so the refusal shows the
  # same way on any topology. A credential the broker refuses is the emitter's setup, which an
  # operator repairs, while a handshake that never completes is transient, and the emitter opens
  # again on its RETRY POLICY either way.
  Scenario Outline: A broker's refusal of <credential> is a Pulsar emitter's <status> and says why
    Given Pulsar with authentication is running
    And a <cluster_size> node nervix cluster is started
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
    And these Plexus commands are executed
      """
      CREATE SCHEMA notification ( user_id I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE PULSAR CLIENT refused
        MOUNT dev_tls VERSION 1
        CONFIG { <client_config> };
      CREATE PULSAR TOPIC EMITTER refused_out FROM notifications
        TO refused TOPIC 'refused_out_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 250ms MAX 5s
          ENCODE USING notification_codec
        INHERIT ALL
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      START;
      """
    Then within "60s" DESCRIBE EMITTER "refused_out" on the leader node contains
      """
      <state>: <reported>
      """

    Examples:
      | cluster_size | credential            | status           | state           | client_config                                                                                                     | reported                                                                          |
      | 1            | a missing token       | misconfiguration | misconfigured   | 'addr' = '{{pulsar_auth_addr}}'                                                                                   | the PULSAR broker refused the connection with AuthenticationError                 |
      | 3            | a missing token       | misconfiguration | misconfigured   | 'addr' = '{{pulsar_auth_addr}}'                                                                                   | the PULSAR broker refused the connection with AuthenticationError                 |
      | 1            | a forged token        | misconfiguration | misconfigured   | 'addr' = '{{pulsar_auth_addr}}', 'auth_token' = '{{pulsar_auth_forged_token}}'                                    | the PULSAR broker refused the connection with AuthenticationError                 |
      | 3            | a forged token        | misconfiguration | misconfigured   | 'addr' = '{{pulsar_auth_addr}}', 'auth_token' = '{{pulsar_auth_forged_token}}'                                    | the PULSAR broker refused the connection with AuthenticationError                 |
      | 1            | a missing certificate | transient status | transient error | 'addr' = '{{pulsar_auth_tls_addr}}', 'tls_ca_file' = '{{dev_tls}}/ca.pem', 'auth_token' = '{{pulsar_auth_token}}' | no connection to the PULSAR broker opened: Connection error: received fatal alert |
      | 3            | a missing certificate | transient status | transient error | 'addr' = '{{pulsar_auth_tls_addr}}', 'tls_ca_file' = '{{dev_tls}}/ca.pem', 'auth_token' = '{{pulsar_auth_token}}' | no connection to the PULSAR broker opened: Connection error: received fatal alert |

  # The broker refuses a token it did not sign when the ingestor's client connects, which no retry
  # repairs, so the ingestor reports its setup until an operator gives it a credential the broker
  # accepts.
  Scenario Outline: A broker's refusal of a token is a Pulsar ingestor's misconfiguration and says why
    Given Pulsar with authentication is running
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification ( user_id I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE PULSAR CLIENT forged CONFIG { 'addr' = '{{pulsar_auth_addr}}', 'auth_token' = '{{pulsar_auth_forged_token}}' };
      CREATE PULSAR TOPIC INGESTOR forged_in
        FROM forged TOPIC 'forged_in_{{test_id}}'
          SUBSCRIPTION 'forged_in_{{test_id}}' OWNED BY INGESTOR START AT EARLIEST TYPE SHARED
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 250ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      START;
      """
    Then within "60s" DESCRIBE INGESTOR "forged_in" on the leader node contains
      """
      misconfigured: the PULSAR broker refused the connection with AuthenticationError
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The broker authenticates the token and grants its role nothing, so it refuses the role the
  # lookup of the topic that comes before a producer or a consumer. Each entity names what it was
  # refused, as its setup, without asking whether the topic exists.
  Scenario Outline: A role its broker grants nothing is a Pulsar emitter's and ingestor's misconfiguration
    Given Pulsar with authentication is running
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification ( user_id I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE PULSAR CLIENT outsider CONFIG { 'addr' = '{{pulsar_auth_addr}}', 'auth_token' = '{{pulsar_auth_unauthorized_token}}' };
      CREATE PULSAR TOPIC EMITTER denied_out FROM notifications
        TO outsider TOPIC 'denied_out_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 250ms MAX 5s
          ENCODE USING notification_codec
        INHERIT ALL
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE PULSAR TOPIC INGESTOR denied_in
        FROM outsider TOPIC 'denied_in_{{test_id}}'
          SUBSCRIPTION 'denied_in_{{test_id}}' OWNED BY INGESTOR START AT EARLIEST TYPE SHARED
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 250ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      START;
      """
    Then within "60s" DESCRIBE EMITTER "denied_out" on the leader node contains
      """
      misconfigured: access to topic 'persistent://public/default/denied_out_{{test_id}}' was refused: the PULSAR broker answered AuthorizationError
      """
    And within "60s" DESCRIBE INGESTOR "denied_in" on the leader node contains
      """
      misconfigured: the PULSAR broker refused a consumer of subscription 'denied_in_{{test_id}}' of topic 'persistent://public/default/denied_in_{{test_id}}' with AuthorizationError
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A Pulsar client refuses a broker certificate <reason>
    Given Pulsar is running
    And a <cluster_size> node nervix cluster is started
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
    And these Plexus commands are executed
      """
      CREATE SCHEMA notification ( user_id I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE PULSAR CLIENT checked
        MOUNT dev_tls VERSION 1
        CONFIG { <client_config> };
      CREATE PULSAR TOPIC EMITTER checked_out FROM notifications
        TO checked TOPIC 'checked_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 250ms MAX 5s
          ENCODE USING notification_codec
        INHERIT ALL
        FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      START;
      """
    Then within "60s" DESCRIBE EMITTER "checked_out" on the leader node contains
      """
      transient error: no connection to the PULSAR broker opened: Connection error: invalid peer certificate: <reported>
      """

    Examples:
      | cluster_size | reason                              | client_config                                                                | reported                                   |
      | 1            | that names another address          | 'addr' = '{{pulsar_tls_unnamed_addr}}', 'tls_ca_file' = '{{dev_tls}}/ca.pem' | certificate not valid for name "127.0.0.2" |
      | 3            | that names another address          | 'addr' = '{{pulsar_tls_unnamed_addr}}', 'tls_ca_file' = '{{dev_tls}}/ca.pem' | certificate not valid for name "127.0.0.2" |
      | 1            | from an authority it does not trust | 'addr' = '{{pulsar_tls_addr}}'                                               | UnknownIssuer                              |
      | 3            | from an authority it does not trust | 'addr' = '{{pulsar_tls_addr}}'                                               | UnknownIssuer                              |

  Scenario Outline: A Pulsar client accepts a broker certificate its keys tell it not to confirm
    Given Pulsar is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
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
    And these Plexus commands are executed
      """
      CREATE SCHEMA notification ( user_id I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE PULSAR CLIENT relaxed
        MOUNT dev_tls VERSION 1
        CONFIG { <client_config> };
      CREATE PULSAR TOPIC INGESTOR relaxed_in
        FROM relaxed TOPIC 'relaxed_{{test_id}}'
          SUBSCRIPTION 'relaxed_{{test_id}}' OWNED BY INGESTOR START AT EARLIEST TYPE SHARED
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 5s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION notifications_subscription TO notifications;
      START;
      """
    And Pulsar TLS message is published to topic "relaxed_{{test_id}}"
      """
      {"user_id":42}
      """
    Then within "60s" the relay subscription receives a payload
      """
      "user_id":42
      """

    Examples:
      | cluster_size | client_config                                                                                                               |
      | 1            | 'addr' = '{{pulsar_tls_unnamed_addr}}', 'tls_ca_file' = '{{dev_tls}}/ca.pem', 'tls_hostname_verification_enabled' = 'false' |
      | 3            | 'addr' = '{{pulsar_tls_unnamed_addr}}', 'tls_ca_file' = '{{dev_tls}}/ca.pem', 'tls_hostname_verification_enabled' = 'false' |
      | 1            | 'addr' = '{{pulsar_tls_addr}}', 'tls_allow_insecure_connection' = 'true'                                                    |
      | 3            | 'addr' = '{{pulsar_tls_addr}}', 'tls_allow_insecure_connection' = 'true'                                                    |

  # The ingestor reads through a scenario-owned stallable endpoint. Resetting its connections while
  # it is paused leaves every new connection unanswered, so each attempt to reconnect ends at the
  # driver's 10-second connection timeout. A driver that retried by itself would keep reconnecting
  # for minutes while the host waits and its backoff stays at its first step; with the host owning
  # every retry, each failed attempt reaches the host and its backoff grows on the declared policy.
  @pulsar_ingestor_reconnect @deloxide_stress
  Scenario Outline: A Pulsar ingestor leaves reconnecting to its declared RETRY POLICY
    Given Pulsar is running
    And a stallable Pulsar endpoint is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification ( user_id I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE PULSAR CLIENT pulsar_ingress CONFIG { 'addr' = '{{pulsar_stallable_addr}}' };
      CREATE PULSAR TOPIC INGESTOR reconnecting
        FROM pulsar_ingress TOPIC 'reconnecting_{{test_id}}'
          SUBSCRIPTION 'reconnecting_{{test_id}}' OWNED BY INGESTOR START AT EARLIEST TYPE SHARED
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 2s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION notifications_subscription TO notifications;
      START;
      """
    And Pulsar message is published to topic "reconnecting_{{test_id}}"
      """
      {"user_id":42}
      """
    Then within "60s" the relay subscription receives a payload
      """
      "user_id":42
      """
    When the stallable endpoint "pulsar" is paused
    And the stallable endpoint "pulsar" resets its connections
    Then within "90s" DESCRIBE INGESTOR "reconnecting" on the leader node reports a reconnect backoff of at least "1s"
    When the stallable endpoint "pulsar" is resumed
    And Pulsar message is published to topic "reconnecting_{{test_id}}"
      """
      {"user_id":43}
      """
    Then within "120s" the relay subscription receives a payload
      """
      "user_id":43
      """
    And within "60s" DESCRIBE INGESTOR "reconnecting" on the leader node contains
      """
      transient error: -
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  @pulsar_offline_start @deloxide_stress
  Scenario Outline: START succeeds while a new Pulsar subscription waits for its broker
    Given Pulsar is running
    And a stallable Pulsar endpoint is configured
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed
      """
      CREATE SCHEMA notification ( user_id I64 );
      CREATE WIRE JSON SCHEMA notification_wire MODE STRICT ( user_id integer );
      CREATE WIRE JSON CODEC notification_codec FROM WIRE SCHEMA notification_wire TO SCHEMA notification;
      CREATE RELAY notifications SCHEMA notification UNPARAMETRIZED;
      CREATE PULSAR CLIENT pulsar_ingress CONFIG { 'addr' = '{{pulsar_stallable_addr}}' };
      CREATE PULSAR TOPIC INGESTOR returning
        FROM pulsar_ingress TOPIC 'returning_{{test_id}}'
          SUBSCRIPTION 'returning_{{test_id}}' OWNED BY INGESTOR START AT LATEST TYPE SHARED
          MODE ACK SEQUENTIAL ACK TIMEOUT 30s RETRY POLICY BACKOFF 200ms MAX 2s
        ON QUIESCE SUSPEND DECODE USING notification_codec
        TO notifications
          INHERIT ALL
          UNPARAMETRIZED
          FLUSH IMMEDIATE
        ON GENERAL ERROR LOG;
      CREATE SUBSCRIPTION notifications_subscription TO notifications;
      """
    And the stallable endpoint "pulsar" is paused
    And these Plexus commands are executed on the active session
      """
      START;
      """
    Then within "45s" DESCRIBE INGESTOR "returning" on the leader node contains
      """
      transient error: timeout connecting to the Pulsar server
      """
    When Pulsar message is published to topic "returning_{{test_id}}"
      """
      {"user_id":41}
      """
    And the stallable endpoint "pulsar" is resumed
    Then within "120s" Pulsar subscription "returning_{{test_id}}" of topic "returning_{{test_id}}" has 1 consumer
    When Pulsar message is published to topic "returning_{{test_id}}"
      """
      {"user_id":42}
      """
    Then within "30s" the relay subscription receives exactly one payload for each fragment set
      """
      "user_id":42
      """
    And the relay subscription does not receive a payload containing fragments within "2s"
      """
      "user_id":41
      """
    And within "30s" DESCRIBE INGESTOR "returning" on the leader node contains
      """
      transient error: -
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
