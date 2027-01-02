@bigquery_workload_identity
Feature: BigQuery sign-in with the machine's own Google identity
  A BigQuery client on Google Cloud can name a service account instead of a token file. Each server
  then asks Google for short-lived access to that account under the identity of the machine it runs
  on, and renews the access before it ends. The operator stores no credential in Nervix.

  Every server is a real process here, because it finds Google's services by their own names, under
  the trust store and the environment of its machine. The stand-ins behind those names check every
  token as Google does and pass what they admit on to the local BigQuery service.

  Background:
    Given BigQuery is running
    And Google Cloud is replaced by local stand-ins
    And BigQuery table "Readings_{{test_id}}" exists with schema
      """
      [
        {"name": "device_id", "type": "STRING", "mode": "REQUIRED"},
        {"name": "temperature", "type": "FLOAT64", "mode": "REQUIRED"}
      ]
      """
    And placeholder "writer" holds "writer@nervix-test.iam.gserviceaccount.com"
    And placeholder "intake" holds these lines
      """
      CREATE SCHEMA reading (device_id STRING, temperature F64);
      CREATE WIRE JSON SCHEMA reading_wire MODE STRICT (device_id string, temperature number);
      CREATE WIRE JSON CODEC reading_codec FROM WIRE SCHEMA reading_wire TO SCHEMA reading;
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE VHOST edge readings.example.com;
      CREATE HTTP ENDPOINT confirmed_readings ON edge PATH '/confirmed';
      CREATE HTTP ENDPOINT INGESTOR confirmed_readings_in
        FROM confirmed_readings MODE ACK MAX 8 ACK TIMEOUT 60s
        ON QUIESCE REJECT RETRY AFTER 1s DECODE USING reading_codec
        TO readings INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      CREATE HTTP ENDPOINT admitted_readings ON edge PATH '/admitted';
      CREATE HTTP ENDPOINT INGESTOR admitted_readings_in
        FROM admitted_readings MODE NO ACK
        ON QUIESCE BUFFER MAX SIZE 1MiB RESPOND IMMEDIATE DECODE USING reading_codec
        TO readings INHERIT ALL UNPARAMETRIZED FLUSH IMMEDIATE;
      """
    And placeholder "client" holds these lines
      """
      CREATE BIGQUERY CLIENT readings_writer MAX REQUESTS 4
        CONFIG {
          endpoint = 'https://bigquery.googleapis.com',
          project = '{{bigquery_project}}',
          dataset = '{{bigquery_dataset}}',
          workload_service_account = '{{writer}}',
          connect_timeout_ms = 5000
        }
        EMITTER {
          write_endpoint = 'https://bigquerystorage.googleapis.com',
          timeout_ms = 30000
        };
      """
    And placeholder "impatient_client" holds these lines
      """
      CREATE BIGQUERY CLIENT readings_writer MAX REQUESTS 1
        CONFIG {
          endpoint = 'https://bigquery.googleapis.com',
          project = '{{bigquery_project}}',
          dataset = '{{bigquery_dataset}}',
          workload_service_account = '{{writer}}',
          connect_timeout_ms = 1000
        }
        EMITTER {
          write_endpoint = 'https://bigquerystorage.googleapis.com',
          timeout_ms = 3000
        };
      """
    And placeholder "archive_readings" holds these lines
      """
      CREATE BIGQUERY TABLE EMITTER archive_readings
        FROM readings
        TO readings_writer TABLE 'Readings_{{test_id}}'
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s
          VALUES { 'device_id' = input.device_id, 'temperature' = input.temperature }
        BATCH MAX MESSAGES 1000 MAX SIZE 512KiB
        FLUSH IMMEDIATE;
      """

  # A token is renewed once less than 225 s of it are left, so the short life of the account's token
  # makes it due 5 s after it was issued. A metadata server gives its token out again while more than
  # 300 s of it are left, so the machine's own token is a new one after 6 s.
  Scenario Outline: A BigQuery writer renews its Google workload credentials on <nodes> servers
    Given BigQuery table "Mirrored_{{test_id}}" exists with schema
      """
      [
        {"name": "device_id", "type": "STRING", "mode": "REQUIRED"},
        {"name": "temperature", "type": "FLOAT64", "mode": "REQUIRED"}
      ]
      """
    And Google issues machine tokens for "306s" and account tokens for "230s"
    And Google lets every machine act as service account "{{writer}}"
    And BigQuery lets service account "{{writer}}" write
    And a <nodes> node nervix-server process cluster is started on Google Cloud
    And the server process cluster leader is saved as placeholder "leader"
    And the server process cluster is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      {{intake}}
      {{client}}
      {{archive_readings}}
      CREATE BIGQUERY TABLE EMITTER mirror_readings
        FROM readings
        TO readings_writer TABLE 'Mirrored_{{test_id}}'
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s
          VALUES { 'device_id' = input.device_id, 'temperature' = input.temperature }
        BATCH MAX MESSAGES 1000 MAX SIZE 512KiB
        FLUSH IMMEDIATE;
      START;
      """
    Then within "60s" the server process cluster describes the emitter "archive_readings" with
      """
      status: OK
      """
    And within "60s" the server process cluster describes the emitter "mirror_readings" with
      """
      status: OK
      """
    # Each server counts the one sign-in its writers of the client share, not one for each writer.
    And within "30s" the server process cluster describes the emitter "archive_readings" with
      """
      BIGQUERY TABLE sign_in_token: holds no graph data in memory | shared client readings_writer, 1 client pool
      """
    # Both writers use one client, so one renewal serves both of them wherever they share a server.
    When server process node "{{leader}}" acknowledges one http payload with host "readings.example.com" path "/confirmed"
      """
      {"device_id":"therm-1","temperature":20.0}
      """
    And less than "225s" of the newest account token is left
    And server process node "{{leader}}" acknowledges one http payload with host "readings.example.com" path "/confirmed"
      """
      {"device_id":"therm-2","temperature":18.5}
      """
    And less than "225s" of the newest account token is left
    And server process node "{{leader}}" acknowledges one http payload with host "readings.example.com" path "/confirmed"
      """
      {"device_id":"therm-1","temperature":21.0}
      """
    Then Google has issued at least 3 account tokens and 2 machine tokens
    # A write takes a token with at least 225 s left. The rest is room for a busy test machine.
    And every BigQuery append carried an account token with at least "200s" left
    And no server asked for two account tokens within "4s"
    # Google can also end a token early. The write that meets the refusal stored nothing, so it goes
    # out again under a new token, and no row is lost or repeated.
    When Google revokes every account token
    And server process node "{{leader}}" acknowledges one http payload with host "readings.example.com" path "/confirmed"
      """
      {"device_id":"therm-2","temperature":19.0}
      """
    And Google revokes every machine token
    And Google revokes every account token
    And server process node "{{leader}}" acknowledges one http payload with host "readings.example.com" path "/confirmed"
      """
      {"device_id":"therm-1","temperature":22.5}
      """
    Then the BigQuery table "Readings_{{test_id}}" eventually holds exactly these rows of "device_id, temperature"
      """
      therm-1 | 20
      therm-1 | 21
      therm-1 | 22.5
      therm-2 | 18.5
      therm-2 | 19
      """
    And the BigQuery table "Mirrored_{{test_id}}" eventually holds exactly these rows of "device_id, temperature"
      """
      therm-1 | 20
      therm-1 | 21
      therm-1 | 22.5
      therm-2 | 18.5
      therm-2 | 19
      """
    And Google was asked to act only as service account "{{writer}}" with exactly these scopes
      """
      https://www.googleapis.com/auth/bigquery.insertdata
      https://www.googleapis.com/auth/bigquery.readonly
      """
    And no token and no answer text of Google's is in a log, a metric or the output of these Plexus commands
      """
      SHOW CREATE CLIENT readings_writer;
      SHOW CREATE EMITTER archive_readings;
      DESCRIBE EMITTER archive_readings;
      DESCRIBE DOMAIN;
      """
    # A server keeps no token over a restart. It signs in anew.
    When all server process cluster nodes are killed by SIGKILL
    And all server process cluster nodes restart from their existing databases
    Given the server process cluster leader is saved as placeholder "leader"
    When server process node "{{leader}}" eventually acknowledges http payload with host "readings.example.com" path "/confirmed"
      """
      {"device_id":"therm-2","temperature":19.5}
      """
    Then only Google's local stand-ins were contacted, each with its own tokens alone

    Examples:
      | nodes |
      | 1     |
      | 3     |

  Scenario Outline: A client cannot use an unauthorized service account on <nodes> servers
    Given BigQuery lets service account "{{writer}}" write
    And a <nodes> node nervix-server process cluster is started on Google Cloud
    And the server process cluster leader is saved as placeholder "leader"
    And the server process cluster is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      {{intake}}
      {{client}}
      {{archive_readings}}
      START;
      """
    # The machine may not act as the account. BigQuery hears nothing of the attempt.
    When http payload is posted to server process node "{{leader}}" with host "readings.example.com" path "/admitted"
      """
      {"device_id":"therm-1","temperature":20.0}
      """
    Then Google is asked to act as service account "{{writer}}"
    And within "60s" the server process cluster describes the emitter "archive_readings" with
      """
      misconfigured: | access to service account '{{writer}}' was refused | PERMISSION_DENIED
      """
    And BigQuery has received no request
    When Google lets every machine act as service account "{{writer}}"
    Then the BigQuery table "Readings_{{test_id}}" eventually holds exactly these rows of "device_id, temperature"
      """
      therm-1 | 20
      """
    And within "30s" the server process cluster describes the emitter "archive_readings" with
      """
      status: OK
      misconfigured: -
      """
    # A refusal at the table reads differently, because another permission repairs it. Google keeps
    # the permission to write to a table apart from the one to read what it looks like.
    When BigQuery stops letting service account "{{writer}}" write
    And http payload is posted to server process node "{{leader}}" with host "readings.example.com" path "/admitted"
      """
      {"device_id":"therm-2","temperature":18.5}
      """
    Then within "30s" the server process cluster describes the emitter "archive_readings" with
      """
      misconfigured: | AppendRows | PERMISSION_DENIED
      """
    When BigQuery lets service account "{{writer}}" write
    Then the BigQuery table "Readings_{{test_id}}" eventually holds exactly these rows of "device_id, temperature"
      """
      therm-1 | 20
      therm-2 | 18.5
      """
    When BigQuery stops letting service account "{{writer}}" use the table at all
    And http payload is posted to server process node "{{leader}}" with host "readings.example.com" path "/admitted"
      """
      {"device_id":"therm-1","temperature":21.0}
      """
    Then within "30s" the server process cluster describes the emitter "archive_readings" with
      """
      misconfigured: | access to table 'Readings_{{test_id}}' was refused | accessDenied
      """
    When BigQuery lets service account "{{writer}}" write
    Then the BigQuery table "Readings_{{test_id}}" eventually holds exactly these rows of "device_id, temperature"
      """
      therm-1 | 20
      therm-1 | 21
      therm-2 | 18.5
      """
    And within "30s" the server process cluster describes the emitter "archive_readings" with
      """
      status: OK
      misconfigured: -
      """
    And no token and no answer text of Google's is in a log, a metric or the output of these Plexus commands
      """
      SHOW CREATE CLIENT readings_writer;
      DESCRIBE EMITTER archive_readings;
      """
    And only Google's local stand-ins were contacted, each with its own tokens alone

    Examples:
      | nodes |
      | 1     |
      | 3     |

  # Each reading here meets a client that has no usable token, while one of Google's services gives
  # none. The reading waits, the emitter says which service failed and how, and the reading goes out
  # once that service works again. A failure that can end by itself reads as a transient error, one
  # that an operator has to repair as a misconfiguration.
  Scenario: A reading waits out every answer of Google's metadata server that holds no usable token
    Given Google lets every machine act as service account "{{writer}}"
    And BigQuery lets service account "{{writer}}" write
    And a 1 node nervix-server process cluster is started on Google Cloud
    And the server process cluster is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      {{intake}}
      {{impatient_client}}
      {{archive_readings}}
      START;
      """
    When readings posted to server process node "node-1" with host "readings.example.com" path "/admitted" each meet one of these answers while emitter "archive_readings" signs in
      | service         | answer                        | outcome         | reason                                                                                                                                         |
      | metadata server | nothing                       | transient error | could not verify service account '{{writer}}': the request to Google's metadata server did not finish within timeout_ms 3s                     |
      | metadata server | unavailable                   | transient error | Google's metadata server answered HTTP 503                                                                                                     |
      | metadata server | too many requests, wait 2s    | transient error | Google's metadata server answered HTTP 429                                                                                                     |
      | metadata server | half an answer                | transient error | Google's metadata server sent an answer that is not a token                                                                                    |
      | metadata server | an expired token              | transient error | Google's metadata server sent a token that expires too soon to be used                                                                         |
      | metadata server | a redirect to another address | transient error | Google's metadata server answered HTTP 307                                                                                                     |
      | metadata server | an answer without its mark    | misconfigured   | access to service account '{{writer}}' was refused: Google's metadata server did not answer at its address, another service did                |
      | metadata server | no account on this machine    | misconfigured   | access to service account '{{writer}}' was refused: this machine has no service account of its own: Google's metadata server answered HTTP 404 |
      | metadata server | a token for other scopes      | misconfigured   | Google's IAM service answered HTTP 403 PERMISSION_DENIED (ACCESS_TOKEN_SCOPE_INSUFFICIENT)                                                     |
    Then the BigQuery table "Readings_{{test_id}}" eventually holds exactly these rows of "device_id, temperature"
      """
      reading-1 | 1
      reading-2 | 2
      reading-3 | 3
      reading-4 | 4
      reading-5 | 5
      reading-6 | 6
      reading-7 | 7
      reading-8 | 8
      reading-9 | 9
      """
    And no token and no answer text of Google's is in a log, a metric or the output of these Plexus commands
      """
      DESCRIBE EMITTER archive_readings;
      """
    And only Google's local stand-ins were contacted, each with its own tokens alone

  Scenario: A reading waits out every answer of Google's IAM service that holds no usable token
    Given Google lets every machine act as service account "{{writer}}"
    And BigQuery lets service account "{{writer}}" write
    And a 1 node nervix-server process cluster is started on Google Cloud
    And the server process cluster is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      {{intake}}
      {{impatient_client}}
      {{archive_readings}}
      START;
      """
    When readings posted to server process node "node-1" with host "readings.example.com" path "/admitted" each meet one of these answers while emitter "archive_readings" signs in
      | service     | answer                             | outcome         | reason                                                                                                                            |
      | IAM service | a handshake that never ends        | transient error | could not verify service account '{{writer}}': the connection to Google's IAM service did not finish within connect_timeout_ms 1s |
      | IAM service | a certificate nobody vouches for   | transient error | could not verify service account '{{writer}}': Google's IAM service could not be reached                                          |
      | IAM service | a connection that ends with a text | transient error | could not verify service account '{{writer}}': Google's IAM service could not be reached                                          |
      | IAM service | nothing                            | transient error | could not verify service account '{{writer}}': the request to Google's IAM service did not finish within timeout_ms 3s            |
      | IAM service | unavailable                        | transient error | Google's IAM service answered HTTP 503 UNAVAILABLE                                                                                |
      | IAM service | too many requests, wait 2s         | transient error | Google's IAM service answered HTTP 429 RESOURCE_EXHAUSTED (RATE_LIMIT_EXCEEDED)                                                   |
      | IAM service | half an answer                     | transient error | Google's IAM service sent an answer that is not a token                                                                           |
      | IAM service | an expired token                   | transient error | Google's IAM service sent a token that expires too soon to be used                                                                |
      | IAM service | a redirect to another address      | transient error | Google's IAM service answered HTTP 307                                                                                            |
      | IAM service | no such account                    | misconfigured   | service account '{{writer}}' does not exist                                                                                       |
    Then the BigQuery table "Readings_{{test_id}}" eventually holds exactly these rows of "device_id, temperature"
      """
      reading-1 | 1
      reading-2 | 2
      reading-3 | 3
      reading-4 | 4
      reading-5 | 5
      reading-6 | 6
      reading-7 | 7
      reading-8 | 8
      reading-9 | 9
      reading-10 | 10
      """
    And no token and no answer text of Google's is in a log, a metric or the output of these Plexus commands
      """
      DESCRIBE EMITTER archive_readings;
      """
    And only Google's local stand-ins were contacted, each with its own tokens alone

  # An operator who looks into a failing sign-in can turn on the levels of the log that the server
  # leaves off. The libraries of a sign-in then record what they send and what they read, and that
  # log must hold no token either.
  Scenario: No token is in the log of a server under the trace filter "trace"
    Given Google lets every machine act as service account "{{writer}}"
    And BigQuery lets service account "{{writer}}" write
    And a 1 node nervix-server process cluster is started on Google Cloud with trace filter "trace"
    And the server process cluster is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      {{intake}}
      {{client}}
      {{archive_readings}}
      START;
      """
    When server process node "node-1" eventually acknowledges http payload with host "readings.example.com" path "/confirmed"
      """
      {"device_id":"therm-1","temperature":20.0}
      """
    # Google no longer accepts the token the server holds, so the next write signs in again.
    And Google revokes every account token
    And server process node "node-1" acknowledges one http payload with host "readings.example.com" path "/confirmed"
      """
      {"device_id":"therm-1","temperature":21.0}
      """
    Then Google has issued at least 2 account tokens and 1 machine tokens
    And the log of server process node "node-1" holds lines of each of "reqsign_google, reqwest, hyper_util::client, rustls::client, h2, tonic::transport::channel"
    And no token and no answer text of Google's is in a log, a metric or the output of these Plexus commands
      """
      DESCRIBE EMITTER archive_readings;
      """
    And only Google's local stand-ins were contacted, each with its own tokens alone

  # A writer signs in as the machine of the server it runs on. After a move that is another machine,
  # and Google decides about each machine on its own.
  Scenario: A BigQuery writer that moves signs in as the machine of its new server
    Given BigQuery lets service account "{{writer}}" write
    And a 3 node nervix-server process cluster is started on Google Cloud
    And the server process cluster leader is saved as placeholder "first"
    And a server process cluster node other than placeholder "first" is saved as placeholder "second"
    And the server process cluster is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      {{intake}}
      {{client}}
      CREATE BIGQUERY TABLE EMITTER archive_readings
        FROM readings
        TO readings_writer TABLE 'Readings_{{test_id}}'
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 1s
          VALUES { 'device_id' = input.device_id, 'temperature' = input.temperature }
        BATCH MAX MESSAGES 1000 MAX SIZE 512KiB
        FLUSH EACH 1h MAX BATCH SIZE 1MiB;
      START;
      RELOCATE EMITTER archive_readings ONTO NODE {{first}} IGNORE PREFERENCES;
      """
    When Google lets the machine of server process node "{{first}}" act as service account "{{writer}}"
    And http payload is posted to server process node "{{first}}" with host "readings.example.com" path "/admitted"
      """
      {"device_id":"therm-1","temperature":20.0}
      """
    # The writer collects readings for an hour, so it still holds this one when it has to move. It
    # sends the reading before it leaves, as the machine it leaves.
    And these Plexus commands are executed on the server process cluster
      """
      RELOCATE EMITTER archive_readings ONTO NODE {{second}} IGNORE PREFERENCES;
      ALTER BIGQUERY TABLE EMITTER archive_readings SET FLUSH IMMEDIATE;
      """
    Then the BigQuery table "Readings_{{test_id}}" eventually holds exactly these rows of "device_id, temperature"
      """
      therm-1 | 20
      """
    And the newest BigQuery append came from server process node "{{first}}" as service account "{{writer}}"
    # Nobody has allowed the other machine to act as the account yet. The first machine's access
    # stays behind, so the next reading waits for that permission.
    When http payload is posted to server process node "{{first}}" with host "readings.example.com" path "/admitted"
      """
      {"device_id":"therm-2","temperature":18.5}
      """
    Then within "30s" the server process cluster describes the emitter "archive_readings" with
      """
      misconfigured: | access to service account '{{writer}}' was refused | PERMISSION_DENIED
      """
    When Google lets the machine of server process node "{{second}}" act as service account "{{writer}}"
    Then the BigQuery table "Readings_{{test_id}}" eventually holds exactly these rows of "device_id, temperature"
      """
      therm-1 | 20
      therm-2 | 18.5
      """
    And the newest BigQuery append came from server process node "{{second}}" as service account "{{writer}}"
    And only Google's local stand-ins were contacted, each with its own tokens alone

  # The account is part of the client, so ALTER replaces it as it replaces any other setting: the
  # domain pauses until the writes under way have ended, and the next write signs in as the new
  # account.
  Scenario Outline: ALTER changes the service account between two writes on <nodes> servers
    Given placeholder "archivist" holds "archivist@nervix-test.iam.gserviceaccount.com"
    And Google lets every machine act as service account "{{writer}}"
    And BigQuery lets service account "{{writer}}" write
    And BigQuery lets service account "{{archivist}}" write
    And a <nodes> node nervix-server process cluster is started on Google Cloud
    And the server process cluster leader is saved as placeholder "leader"
    And the server process cluster is configured with these Plexus commands
      """
      ALTER CLUSTER SET DOMAIN_DRAIN_TIMEOUT = 5s;
      CREATE UNPACED DOMAIN {{domain}};
      {{intake}}
      {{client}}
      {{archive_readings}}
      START;
      """
    When server process node "{{leader}}" acknowledges one http payload with host "readings.example.com" path "/confirmed"
      """
      {"device_id":"therm-1","temperature":20.0}
      """
    Then Google is asked to act as service account "{{writer}}"
    When these Plexus commands are executed on the server process cluster
      """
      ALTER BIGQUERY CLIENT readings_writer SET CONFIG { workload_service_account = '{{archivist}}' };
      """
    # No machine may act as the new account yet, so the next reading waits for that.
    And http payload is posted to server process node "{{leader}}" with host "readings.example.com" path "/admitted"
      """
      {"device_id":"therm-2","temperature":18.5}
      """
    Then within "30s" the server process cluster describes the emitter "archive_readings" with
      """
      misconfigured: | access to service account '{{archivist}}' was refused | PERMISSION_DENIED
      """
    # A change of the client waits for the reading that waits. It gives up at the domain's drain
    # limit, and the writer keeps its account and its reading.
    When these Plexus commands fail on the server process cluster with "timed out draining domain"
      """
      ALTER BIGQUERY CLIENT readings_writer SET CONFIG { workload_service_account = '{{writer}}' };
      """
    And Google lets every machine act as service account "{{archivist}}"
    Then the BigQuery table "Readings_{{test_id}}" eventually holds exactly these rows of "device_id, temperature"
      """
      therm-1 | 20
      therm-2 | 18.5
      """
    And the newest BigQuery append acted as service account "{{archivist}}"
    And only Google's local stand-ins were contacted, each with its own tokens alone

    Examples:
      | nodes |
      | 1     |
      | 3     |

  # Google's answer to a sign-in can come when nobody waits for it any more. It must not start a
  # write then.
  Scenario: A stop ends a sign-in Google has not answered, and the late answer writes nothing
    Given Google lets every machine act as service account "{{writer}}"
    And BigQuery lets service account "{{writer}}" write
    And Google's "IAM service" answers every request with "nothing"
    And a 1 node nervix-server process cluster is started on Google Cloud
    And the server process cluster is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      {{intake}}
      {{client}}
      {{archive_readings}}
      START;
      """
    When http payload is posted to server process node "node-1" with host "readings.example.com" path "/admitted"
      """
      {"device_id":"therm-1","temperature":20.0}
      """
    Then Google is asked to act as service account "{{writer}}"
    When these Plexus commands are executed on the server process cluster
      """
      STOP ENFORCE AFTER 1s;
      """
    And Google's "IAM service" works again
    And these Plexus commands are executed on the server process cluster
      """
      START;
      """
    Then within "30s" the server process cluster describes the emitter "archive_readings" with
      """
      status: OK
      """
    # The writer has looked at its table, as every start does, and written nothing.
    And BigQuery has received no append
    When server process node "node-1" eventually acknowledges http payload with host "readings.example.com" path "/confirmed"
      """
      {"device_id":"therm-2","temperature":18.5}
      """
    # The stop was told to cut the first reading off, and reported it.
    Then the BigQuery table "Readings_{{test_id}}" eventually holds exactly these rows of "device_id, temperature"
      """
      therm-2 | 18.5
      """
    And only Google's local stand-ins were contacted, each with its own tokens alone
