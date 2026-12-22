Feature: TLS files a client names and a node cannot use
  A client's configuration names its certificate and key files by path. When a node cannot read one
  of them, or can read it and finds it damaged, the ingestors and emitters that use the client show
  which file it is and what is wrong with it. Nothing a node shows or logs repeats what a file holds.

  # CREATE CLIENT opens each file a configuration names, so the file is removed after the clients
  # exist, as when a certificate never reached the server that runs an entity. Every entity fails
  # before it connects, so nothing has to listen at the addresses here. The RabbitMQ emitter
  # describes its own failure, step by step. The others show the file and the reason alone.
  Scenario Outline: An ingestor and an emitter show which TLS file they cannot read and why
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And node "node-1" has resource directory "trust" containing
      """
      {"ca.pem":"no entity reads this certificate authority before it is removed\n"}
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE MQTT CLIENT mqtt_main CONFIG {
        'addr' = 'mqtts://127.0.0.1:1', 'tls_ca_file' = '{{trust}}/ca.pem'
      };
      CREATE HTTP CLIENT http_main CONFIG {
        'endpoint' = 'https://127.0.0.1:1', 'timeout_ms' = 5000, 'tls_ca_file' = '{{trust}}/ca.pem'
      };
      CREATE REDIS CLIENT redis_main POOL SIZE MIN 0 MAX 1 CONFIG {
        'addr' = 'rediss://127.0.0.1:1', 'tls_ca_file' = '{{trust}}/ca.pem'
      };
      CREATE RABBITMQ CLIENT rabbitmq_main CONFIG {
        'addr' = 'amqps://127.0.0.1:1', 'tls_ca_file' = '{{trust}}/ca.pem'
      };
      """
    And the files of resource directory "trust" are removed
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (event_id I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (event_id integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE MQTT TOPIC INGESTOR mqtt_in
        FROM mqtt_main TOPIC 'events_in_{{test_id}}' SESSION CLEAN QOS 0 MODE NO ACK
        ON QUIESCE DROP DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE MQTT TOPIC EMITTER mqtt_out FROM events
        TO mqtt_main TOPIC 'events_out_{{test_id}}' QOS 0
          MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE;
      CREATE HTTP REQUEST EMITTER http_out FROM events
        TO http_main METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE;
      CREATE REDIS PUBSUB EMITTER redis_out FROM events
        TO redis_main CHANNEL 'events_{{test_id}}'
          MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE;
      CREATE RABBITMQ QUEUE EMITTER rabbitmq_out FROM events
        TO rabbitmq_main QUEUE 'events_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "mqtt_in" on the leader node contains
      """
      failed to read TLS CA certificate '{{trust}}/ca.pem': No such file or directory (os error 2)
      """
    And within "30s" DESCRIBE EMITTER "mqtt_out" on the leader node contains
      """
      failed to read TLS CA certificate '{{trust}}/ca.pem': No such file or directory (os error 2)
      """
    And within "30s" DESCRIBE EMITTER "http_out" on the leader node contains
      """
      failed to read TLS CA certificate '{{trust}}/ca.pem': No such file or directory (os error 2)
      """
    And within "30s" DESCRIBE EMITTER "redis_out" on the leader node contains
      """
      failed to read TLS CA certificate '{{trust}}/ca.pem': No such file or directory (os error 2)
      """
    And within "30s" DESCRIBE EMITTER "rabbitmq_out" on the leader node contains
      """
      failed to read TLS CA certificate '{{trust}}/ca.pem': No such file or directory (os error 2)
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # A tool that drops line breaks leaves a private key on one line. The PEM parser takes that line for
  # the label of a section that never ends or, when its last dash is lost too, for the start of a
  # section it cannot read, and the parser's own error repeats it. The keys here are made up, and a
  # check for how one starts also finds an answer that shows only a part of it. Every entity refuses
  # its file before it connects, so nothing has to listen at the addresses here.
  Scenario Outline: An ingestor and an emitter show which TLS file is damaged and how, and never what it holds
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And node "node-1" has TLS resource directory "identity" for hosts "localhost"
    And resource directory "identity" additionally contains
      """
      {
        "one-line.key": "-----BEGIN PRIVATE KEY-----MadeUpKeyNobodyMayRead-----END PRIVATE KEY-----",
        "dash-lost.key": "-----BEGIN PRIVATE KEY-----MadeUpKeyNobodyMayRead-----END PRIVATE KEY----"
      }
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (event_id I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (event_id integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE HTTP CLIENT http_main CONFIG {
        'endpoint' = 'https://127.0.0.1:1', 'timeout_ms' = 5000,
        'tls_cert_file' = '{{identity}}/tls.crt', 'tls_key_file' = '{{identity}}/one-line.key'
      };
      CREATE RABBITMQ CLIENT rabbitmq_main CONFIG {
        'addr' = 'amqps://127.0.0.1:1',
        'tls_cert_file' = '{{identity}}/tls.crt', 'tls_key_file' = '{{identity}}/one-line.key'
      } INGESTOR { 'max_message_size' = 1048576 };
      CREATE MQTT CLIENT mqtt_main CONFIG {
        'addr' = 'mqtts://127.0.0.1:1', 'tls_ca_file' = '{{identity}}/ca.crt',
        'tls_cert_file' = '{{identity}}/tls.crt', 'tls_key_file' = '{{identity}}/dash-lost.key'
      };
      CREATE S3 CLIENT s3_main CONFIG {
        'endpoint' = 'http://127.0.0.1:1', 'region' = 'us-east-1',
        'access_key_id' = 'nobody', 'secret_access_key' = 'nobody', 'path_style_access' = true
      };
      CREATE ICEBERG_REST CLIENT catalog_main CONFIG {
        'uri' = 'https://127.0.0.1:1', 'warehouse' = 's3://nervix-iceberg/warehouse',
        'tls_cert_file' = '{{identity}}/tls.crt', 'tls_key_file' = '{{identity}}/dash-lost.key'
      };
      CREATE RABBITMQ QUEUE INGESTOR rabbitmq_in
        FROM rabbitmq_main QUEUE 'events_in_{{test_id}}' MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE MQTT TOPIC INGESTOR mqtt_in
        FROM mqtt_main TOPIC 'events_in_{{test_id}}' SESSION CLEAN QOS 0 MODE NO ACK
        ON QUIESCE DROP DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP REQUEST EMITTER http_out FROM events
        TO http_main METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE;
      CREATE RABBITMQ QUEUE EMITTER rabbitmq_out FROM events
        TO rabbitmq_main QUEUE 'events_out_{{test_id}}'
          MODE ACK SEQUENTIAL ACK TIMEOUT 5s RETRY POLICY BACKOFF 100ms MAX 1s
          ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE;
      CREATE MQTT TOPIC EMITTER mqtt_out FROM events
        TO mqtt_main TOPIC 'events_out_{{test_id}}' QOS 0
          MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE;
      CREATE ICEBERG TABLE EMITTER iceberg_out FROM events
        TO s3_main TABLE 'events_{{test_id}}' NAMESPACE '{{domain}}'
          LOCATION 's3://nervix-iceberg/tables/events_{{test_id}}'
          CATALOG catalog_main COMMIT EACH 100ms MAX SIZE 1MiB
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          VALUES { 'event_id' = input.event_id }
        FLUSH IMMEDIATE;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "rabbitmq_in" on the leader node contains
      """
      TLS private key '{{identity}}/one-line.key' has a PEM section without an end
      """
    And the last command output shows neither "MadeUpKey" nor its bytes
    And within "30s" DESCRIBE INGESTOR "mqtt_in" on the leader node contains
      """
      TLS private key '{{identity}}/dash-lost.key' has a PEM section with a malformed start
      """
    And the last command output shows neither "MadeUpKey" nor its bytes
    And within "30s" DESCRIBE EMITTER "http_out" on the leader node contains
      """
      TLS private key '{{identity}}/one-line.key' has a PEM section without an end
      """
    And the last command output shows neither "MadeUpKey" nor its bytes
    And within "30s" DESCRIBE EMITTER "rabbitmq_out" on the leader node contains
      """
      TLS private key '{{identity}}/one-line.key' has a PEM section without an end
      """
    And the last command output shows neither "MadeUpKey" nor its bytes
    And within "30s" DESCRIBE EMITTER "mqtt_out" on the leader node contains
      """
      TLS private key '{{identity}}/dash-lost.key' has a PEM section with a malformed start
      """
    And the last command output shows neither "MadeUpKey" nor its bytes
    And within "30s" DESCRIBE EMITTER "iceberg_out" on the leader node contains
      """
      TLS private key '{{identity}}/dash-lost.key' has a PEM section with a malformed start
      """
    And the last command output shows neither "MadeUpKey" nor its bytes

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # These drivers read a client's files themselves. MongoDB's reads them as it opens its client, and
  # the others once a server offers them TLS, so those servers run here. What such a driver says of a
  # damaged file repeats what it read. The node looks at the files instead, and shows what it finds.
  Scenario Outline: An entity whose driver reads the TLS files itself shows which one is damaged and how, and never what it holds
    Given NATS TLS is running
    And Postgres is running
    And MySQL is running
    And runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And node "node-1" has TLS resource directory "identity" for hosts "localhost"
    And resource directory "identity" additionally contains
      """
      {
        "one-line.key": "-----BEGIN PRIVATE KEY-----MadeUpKeyNobodyMayRead-----END PRIVATE KEY-----",
        "dash-lost.key": "-----BEGIN PRIVATE KEY-----MadeUpKeyNobodyMayRead-----END PRIVATE KEY----"
      }
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA event (event_id I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (event_id integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE NATS CLIENT nats_main CONFIG {
        'addr' = '{{nats_tls_addr}}', 'max_message_size' = 1048576,
        'tls_cert_file' = '{{identity}}/tls.crt', 'tls_key_file' = '{{identity}}/one-line.key'
      };
      CREATE POSTGRES CLIENT postgres_main POOL SIZE MIN 1 MAX 2 CONFIG {
        'addr' = '{{postgres_tls_addr}}',
        'tls_cert_file' = '{{identity}}/tls.crt', 'tls_key_file' = '{{identity}}/one-line.key'
      };
      CREATE MYSQL CLIENT mysql_main POOL SIZE MIN 1 MAX 2 CONFIG {
        'addr' = '{{mysql_tls_addr}}',
        'tls_cert_file' = '{{identity}}/tls.crt', 'tls_key_file' = '{{identity}}/dash-lost.key'
      };
      CREATE MONGODB CLIENT mongodb_main POOL SIZE MIN 1 MAX 2 CONFIG {
        'addr' = 'mongodb://127.0.0.1:1/?tls=true', 'database' = 'nervix',
        'tls_cert_file' = '{{identity}}/tls.crt', 'tls_key_file' = '{{identity}}/dash-lost.key'
      };
      CREATE NATS SUBJECT INGESTOR nats_in
        FROM nats_main SUBJECT 'events_in_{{test_id}}' QUEUE GROUP 'events_{{test_id}}'
          INSTANCES 1 MODE NO ACK
        ON QUIESCE DROP DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE NATS SUBJECT EMITTER nats_out FROM events
        TO nats_main SUBJECT 'events_out_{{test_id}}'
          MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT RESEND
          ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE;
      CREATE POSTGRES TABLE EMITTER postgres_out FROM events
        TO postgres_main TABLE 'events_{{test_id}}'
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          VALUES { 'event_id' = input.event_id }
          BATCH MAX MESSAGES 2 MAX SIZE 1MiB
        FLUSH IMMEDIATE;
      CREATE MYSQL TABLE EMITTER mysql_out FROM events
        TO mysql_main TABLE 'events_{{test_id}}'
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          VALUES { 'event_id' = input.event_id }
          BATCH MAX MESSAGES 2 MAX SIZE 1MiB
        FLUSH IMMEDIATE;
      CREATE MONGODB COLLECTION EMITTER mongodb_out FROM events
        TO mongodb_main COLLECTION 'events_{{test_id}}'
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s
          VALUES { 'event_id' = input.event_id }
          BATCH MAX MESSAGES 2 MAX SIZE 1MiB
        FLUSH IMMEDIATE;
      START;
      """
    Then within "30s" DESCRIBE INGESTOR "nats_in" on the leader node contains
      """
      TLS private key '{{identity}}/one-line.key' has a PEM section without an end
      """
    And the last command output shows neither "MadeUpKey" nor its bytes
    And within "30s" DESCRIBE EMITTER "nats_out" on the leader node contains
      """
      TLS private key '{{identity}}/one-line.key' has a PEM section without an end
      """
    And the last command output shows neither "MadeUpKey" nor its bytes
    And within "30s" DESCRIBE EMITTER "postgres_out" on the leader node contains
      """
      TLS private key '{{identity}}/one-line.key' has a PEM section without an end
      """
    And the last command output shows neither "MadeUpKey" nor its bytes
    And within "30s" DESCRIBE EMITTER "mysql_out" on the leader node contains
      """
      TLS private key '{{identity}}/dash-lost.key' has a PEM section with a malformed start
      """
    And the last command output shows neither "MadeUpKey" nor its bytes
    And within "30s" DESCRIBE EMITTER "mongodb_out" on the leader node contains
      """
      TLS private key '{{identity}}/dash-lost.key' has a PEM section with a malformed start
      """
    And the last command output shows neither "MadeUpKey" nor its bytes

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # START installs a Syslog listener on every node before it answers, so its answer says what the
  # listener could not use.
  Scenario Outline: START names the damaged key file of a Syslog listener and never shows what it holds
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And node "node-1" has TLS resource directory "identity" for hosts "localhost"
    And resource directory "identity" additionally contains
      """
      {"one-line.key": "-----BEGIN PRIVATE KEY-----MadeUpKeyNobodyMayRead-----END PRIVATE KEY-----"}
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA syslog_message (message STRING);
      CREATE SYSLOG CODEC syslog_codec TO SCHEMA syslog_message;
      CREATE RELAY syslog_events SCHEMA syslog_message UNPARAMETRIZED;
      CREATE SYSLOG CLIENT syslog_main
        CONFIG {
          'protocol' = 'tls', 'addr' = '{{syslog_ingest_addr}}',
          'tls_cert_file' = '{{identity}}/tls.crt', 'tls_key_file' = '{{identity}}/one-line.key'
        } INGESTOR { 'max_connections' = '64' };
      CREATE SYSLOG LISTENER INGESTOR syslog_in
        FROM syslog_main MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING syslog_codec
        TO syslog_events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "invalid SYSLOG client config key 'tls_key_file': TLS server private key '{{identity}}/one-line.key' has a PEM section without an end"
      """
      START;
      """
    Then the last command error shows neither "MadeUpKey" nor its bytes

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # Every file here parses, so the TLS library is what refuses them: a certificate beside the key of
  # another one, and an authority that is no certificate.
  Scenario Outline: START says once why a Syslog listener cannot serve with the TLS files it read
    Given runtime replication is configured with replica count 0 and snapshot interval "100ms"
    And a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And node "node-1" has TLS resource directory "identity" for hosts "localhost"
    And node "node-1" has TLS resource directory "other" for hosts "localhost"
    And resource directory "identity" additionally contains
      """
      {"no-certificate.crt": "-----BEGIN CERTIFICATE-----\nAQ==\n-----END CERTIFICATE-----\n"}
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA syslog_message (message STRING);
      CREATE SYSLOG CODEC syslog_codec TO SCHEMA syslog_message;
      CREATE RELAY syslog_events SCHEMA syslog_message UNPARAMETRIZED;
      CREATE SYSLOG CLIENT syslog_main
        CONFIG {
          'protocol' = 'tls', 'addr' = '{{syslog_ingest_addr}}',
          'tls_cert_file' = '{{identity}}/tls.crt', 'tls_key_file' = '{{<key_from>}}/tls.key'
        } INGESTOR { 'max_connections' = '64', 'tls_client_ca_file' = '{{identity}}/<authority>' };
      CREATE SYSLOG LISTENER INGESTOR syslog_in
        FROM syslog_main MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING syslog_codec
        TO syslog_events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      """
    And these Plexus commands fail with "<refused>: <reason>"
      """
      START;
      """
    Then the last command error message contains "<reason>" exactly once

    Examples:
      | cluster_size | key_from | authority          | refused                                                                                 | reason                                  |
      | 1            | other    | ca.crt             | invalid SYSLOG TLS server identity                                                      | keys may not be consistent: KeyMismatch |
      | 3            | other    | ca.crt             | invalid SYSLOG TLS server identity                                                      | keys may not be consistent: KeyMismatch |
      | 1            | identity | no-certificate.crt | invalid SYSLOG client config key 'tls_client_ca_file' '{{identity}}/no-certificate.crt' | invalid peer certificate: BadEncoding   |
      | 3            | identity | no-certificate.crt | invalid SYSLOG client config key 'tls_client_ca_file' '{{identity}}/no-certificate.crt' | invalid peer certificate: BadEncoding   |

  # The node is one process with one log, so a single server process shows what an operator's filter
  # lets into it. The NATS driver reads the files itself and logs every failed attempt to connect at
  # debug, with what it read. The node withholds those lines, whatever the filter selects.
  Scenario Outline: The log of a node names a damaged TLS file and never shows what it holds under the trace filter "<filter>"
    Given NATS TLS is running
    And a nervix-server process is started with trace filter "<filter>"
    And the server process has resource directory "identity" containing
      """
      {
        "client.pem": "-----BEGIN CERTIFICATE-----\nAQ==\n-----END CERTIFICATE-----\n",
        "one-line.key": "-----BEGIN PRIVATE KEY-----MadeUpKeyNobodyMayRead-----END PRIVATE KEY-----"
      }
      """
    And the server process is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    And the server process is configured with these Plexus commands
      """
      CREATE SCHEMA event (event_id I64);
      CREATE WIRE JSON SCHEMA event_wire MODE STRICT (event_id integer);
      CREATE WIRE JSON CODEC event_codec FROM WIRE SCHEMA event_wire TO SCHEMA event;
      CREATE RELAY events SCHEMA event UNPARAMETRIZED;
      CREATE HTTP CLIENT http_main CONFIG {
        'endpoint' = 'https://127.0.0.1:1', 'timeout_ms' = 5000,
        'tls_cert_file' = '{{identity}}/client.pem', 'tls_key_file' = '{{identity}}/one-line.key'
      };
      CREATE RABBITMQ CLIENT rabbitmq_main CONFIG {
        'addr' = 'amqps://127.0.0.1:1',
        'tls_cert_file' = '{{identity}}/client.pem', 'tls_key_file' = '{{identity}}/one-line.key'
      } INGESTOR { 'max_message_size' = 1048576 };
      CREATE NATS CLIENT nats_main CONFIG {
        'addr' = '{{nats_tls_addr}}', 'max_message_size' = 1048576,
        'tls_cert_file' = '{{identity}}/client.pem', 'tls_key_file' = '{{identity}}/one-line.key'
      };
      CREATE RABBITMQ QUEUE INGESTOR rabbitmq_in
        FROM rabbitmq_main QUEUE 'events_in_{{test_id}}' MODE NO ACK
        ON QUIESCE SUSPEND DECODE USING event_codec
        TO events INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP REQUEST EMITTER http_out FROM events
        TO http_main METHOD 'POST' PATH '/events'
          ON RESPONSE 2xx OK
          ON RESPONSE ANY REFUSED
          MODE ACK RETRY POLICY BACKOFF 100ms MAX 1s ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE;
      CREATE NATS SUBJECT EMITTER nats_out FROM events
        TO nats_main SUBJECT 'events_out_{{test_id}}'
          MODE NO ACK RETRY POLICY BACKOFF 100ms MAX 1s ON LOST IN FLIGHT RESEND
          ENCODE USING event_codec
        INHERIT ALL FLUSH IMMEDIATE;
      START;
      """
    Then within "30s" DESCRIBE EMITTER "http_out" on the server process contains
      """
      TLS private key '{{identity}}/one-line.key' has a PEM section without an end
      """
    And within "30s" DESCRIBE EMITTER "nats_out" on the server process contains
      """
      TLS private key '{{identity}}/one-line.key' has a PEM section without an end
      """
    And the server process log eventually contains "has a PEM section without an end"
    When the server process receives SIGKILL
    Then the server process is terminated by SIGKILL within "30s" of the last signal
    And the server process log shows neither "MadeUpKey" nor its bytes

    Examples:
      | filter |
      | info   |
      | debug  |
