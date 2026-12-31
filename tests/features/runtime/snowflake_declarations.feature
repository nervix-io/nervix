@snowflake_declarations
Feature: Snowflake declarations
  A Snowflake client says which account Nervix signs in to, as whom, and with which token file. A
  table emitter says which columns get which values. Whatever is wrong with either and can be known
  without asking Snowflake is refused before the declaration is stored. No domain here is started,
  so nothing connects to an account.

  Background:
    Given placeholder "account" holds "endpoint = 'https://example-test.snowflakecomputing.com'"
    And placeholder "names" holds "database = 'LAB', schema = 'PUBLIC', warehouse = 'COMPUTE_WH', role = 'READINGS_WRITER'"
    And placeholder "timing" holds "connect_timeout_ms = 5000, status_interval_ms = 250"
    And placeholder "mounted" holds "MAX REQUESTS 4 MOUNT writer_identity VERSION 1"

  Scenario Outline: A Snowflake client that cannot sign in as written is refused before it is stored on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And node "node-1" has resource directory "writer_identity_path" containing
      """
      {
        "pat": "mounted-access-token\n",
        "empty": "",
        "two-lines": "mounted-access-token\nanother-access-token\n",
        "bad-key.p8": "-----BEGIN PRIVATE KEY-----\nnot-valid-base64-key\n-----END PRIVATE KEY-----\n",
        "encrypted-key.p8": "-----BEGIN ENCRYPTED PRIVATE KEY-----\nencrypted-payload\n-----END ENCRYPTED PRIVATE KEY-----\n"
      }
      """
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE writer_identity;
      """
    When these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE writer_identity VERSION "{{writer_identity_path}}";
      """
    # A client states how many requests it may have open, and the one thing it is used for.
    And each of these Plexus statements is refused with its diagnostic
      | statement                                                                                                                                                                                                                            | diagnostic                                                                                        |
      | CREATE SNOWFLAKE CLIENT refused MOUNT writer_identity VERSION 1 CONFIG { {{account}}, {{names}}, {{timing}}, token_file = '{{ writer_identity }}/pat' } EMITTER { timeout_ms = 30000 };                                              | expected MAX REQUESTS                                                                             |
      | CREATE SNOWFLAKE CLIENT refused MAX REQUESTS 0 MOUNT writer_identity VERSION 1 CONFIG { {{account}}, {{names}}, {{timing}}, token_file = '{{ writer_identity }}/pat' } EMITTER { timeout_ms = 30000 };                               | maximum requests must be greater than zero                                                        |
      | CREATE SNOWFLAKE CLIENT refused {{mounted}} CONFIG { {{account}}, {{names}}, {{timing}}, token_file = '{{ writer_identity }}/pat' };                                                                                                 | SNOWFLAKE CLIENT is written for one use; add EMITTER                                              |
      | CREATE SNOWFLAKE CLIENT refused {{mounted}} CONFIG { {{account}}, {{names}}, {{timing}}, token_file = '{{ writer_identity }}/pat' } EMITTER { };                                                                                     | missing required client config key 'timeout_ms' in EMITTER                                        |
      | CREATE SNOWFLAKE CLIENT refused {{mounted}} CONFIG { {{account}}, {{names}}, {{timing}}, token_file = '{{ writer_identity }}/pat' } EMITTER { timeout_ms = 30000 } QUERY { timeout_ms = 30000 };                                     | SNOWFLAKE CLIENT does not declare QUERY settings                                                  |
      | CREATE SNOWFLAKE CLIENT refused {{mounted}} CONFIG { {{account}}, {{names}}, {{timing}}, token_file = '{{ writer_identity }}/pat', timeout_ms = 30000 };                                                                             | client config key 'timeout_ms' belongs in EMITTER, found in CONFIG                                |
      | CREATE SNOWFLAKE CLIENT refused {{mounted}} CONFIG { {{account}}, {{names}}, {{timing}}, token_file = '{{ writer_identity }}/pat' } EMITTER { timeout_ms = 0 };                                                                      | invalid client config key 'timeout_ms': expected positive, schedulable whole milliseconds         |
      | CREATE SNOWFLAKE CLIENT refused {{mounted}} CONFIG { {{account}}, {{names}}, connect_timeout_ms = 0, status_interval_ms = 250, token_file = '{{ writer_identity }}/pat' } EMITTER { timeout_ms = 30000 };                            | invalid client config key 'connect_timeout_ms': expected positive, schedulable whole milliseconds |
      | CREATE SNOWFLAKE CLIENT refused {{mounted}} CONFIG { {{account}}, {{names}}, connect_timeout_ms = 5000, status_interval_ms = 0, token_file = '{{ writer_identity }}/pat' } EMITTER { timeout_ms = 30000 };                           | invalid client config key 'status_interval_ms': expected positive, schedulable whole milliseconds |
      | CREATE SNOWFLAKE CLIENT refused {{mounted}} CONFIG { {{account}}, {{names}}, connect_timeout_ms = 5000, token_file = '{{ writer_identity }}/pat' } EMITTER { timeout_ms = 30000 };                                                   | missing required client config key 'status_interval_ms'                                           |
      | CREATE SNOWFLAKE CLIENT refused {{mounted}} CONFIG { {{account}}, database = 'LAB', schema = 'PUBLIC', warehouse = 'COMPUTE_WH', {{timing}}, token_file = '{{ writer_identity }}/pat' } EMITTER { timeout_ms = 30000 };              | missing required client config key 'role'                                                         |
      | CREATE SNOWFLAKE CLIENT refused {{mounted}} CONFIG { {{account}}, {{names}}, role = 'ANOTHER_ROLE', {{timing}}, token_file = '{{ writer_identity }}/pat' } EMITTER { timeout_ms = 30000 };                                           | duplicate client config key 'role'                                                                |
      | CREATE SNOWFLAKE CLIENT refused {{mounted}} CONFIG { {{account}}, database = 'a""b', schema = 'PUBLIC', warehouse = 'COMPUTE_WH', role = 'R', {{timing}}, token_file = '{{ writer_identity }}/pat' } EMITTER { timeout_ms = 30000 }; | invalid client config key 'database': expected a Snowflake name of 1 through 255 characters       |
    # The access token goes to the account's own HTTPS address and nowhere else, so that address
    # holds no path, no sign-in and no other scheme.
    And each of these Plexus statements is refused with its diagnostic
      | statement                                                                                                                                                                                                                      | diagnostic                   |
      | CREATE SNOWFLAKE CLIENT refused {{mounted}} CONFIG { endpoint = 'http://example-test.snowflakecomputing.com', {{names}}, {{timing}}, token_file = '{{ writer_identity }}/pat' } EMITTER { timeout_ms = 30000 };                | client config key 'endpoint' |
      | CREATE SNOWFLAKE CLIENT refused {{mounted}} CONFIG { endpoint = 'https://example-test.snowflakecomputing.com/api', {{names}}, {{timing}}, token_file = '{{ writer_identity }}/pat' } EMITTER { timeout_ms = 30000 };           | client config key 'endpoint' |
      | CREATE SNOWFLAKE CLIENT refused {{mounted}} CONFIG { endpoint = 'https://reader:secret@example-test.snowflakecomputing.com', {{names}}, {{timing}}, token_file = '{{ writer_identity }}/pat' } EMITTER { timeout_ms = 30000 }; | client config key 'endpoint' |
      | CREATE SNOWFLAKE CLIENT refused {{mounted}} CONFIG { endpoint = 'https://example-test.snowflakecomputing.com?role=ADMIN', {{names}}, {{timing}}, token_file = '{{ writer_identity }}/pat' } EMITTER { timeout_ms = 30000 };    | client config key 'endpoint' |
    # The token comes from one file of the resource version the client mounts. It is never written
    # into the statement, and never read from a path of the server.
    And each of these Plexus statements is refused with its diagnostic
      | statement                                                                                                                                                                                                                                                         | diagnostic                                                                                                      |
      | CREATE SNOWFLAKE CLIENT refused {{mounted}} CONFIG { {{account}}, {{names}}, {{timing}}, token = 'inline-access-token' } EMITTER { timeout_ms = 30000 };                                                                                                          | unknown client config key 'token'                                                                               |
      | CREATE SNOWFLAKE CLIENT refused {{mounted}} CONFIG { {{account}}, {{names}}, {{timing}} } EMITTER { timeout_ms = 30000 };                                                                                                                                         | missing required client config choice: write 'token_file' or all of 'account', 'private_key_file', 'user'       |
      | CREATE SNOWFLAKE CLIENT refused {{mounted}} CONFIG { {{account}}, {{names}}, {{timing}}, token_file = '{{ writer_identity }}/pat', account = 'EXAMPLE-TEST' } EMITTER { timeout_ms = 30000 };                                                                     | mutually exclusive                                                                                              |
      | CREATE SNOWFLAKE CLIENT refused {{mounted}} CONFIG { {{account}}, {{names}}, {{timing}}, account = 'EXAMPLE-TEST', user = 'DEVICE_WRITER' } EMITTER { timeout_ms = 30000 };                                                                                       | requires 'private_key_file'                                                                                     |
      | CREATE SNOWFLAKE CLIENT refused {{mounted}} CONFIG { {{account}}, {{names}}, {{timing}}, account = 'EXAMPLE-TEST', private_key_file = '{{ writer_identity }}/bad-key.p8' } EMITTER { timeout_ms = 30000 };                                                        | requires 'user'                                                                                                 |
      | CREATE SNOWFLAKE CLIENT refused {{mounted}} CONFIG { {{account}}, {{names}}, {{timing}}, user = 'DEVICE_WRITER', private_key_file = '{{ writer_identity }}/bad-key.p8' } EMITTER { timeout_ms = 30000 };                                                          | requires 'account'                                                                                              |
      | CREATE SNOWFLAKE CLIENT refused {{mounted}} CONFIG { {{account}}, {{names}}, {{timing}}, account = 'https://example-test.snowflakecomputing.com', user = 'DEVICE_WRITER', private_key_file = '{{ writer_identity }}/bad-key.p8' } EMITTER { timeout_ms = 30000 }; | invalid client config key 'account'                                                                             |
      | CREATE SNOWFLAKE CLIENT refused {{mounted}} CONFIG { {{account}}, {{names}}, {{timing}}, account = 'EXAMPLE-TEST', user = 'device.writer', private_key_file = '{{ writer_identity }}/bad-key.p8' } EMITTER { timeout_ms = 30000 };                                | invalid client config key 'user'                                                                                |
      | CREATE SNOWFLAKE CLIENT refused {{mounted}} CONFIG { {{account}}, {{names}}, {{timing}}, account = 'EXAMPLE-TEST', user = 'DEVICE_WRITER', private_key_file = '{{writer_identity_path}}/bad-key.p8' } EMITTER { timeout_ms = 30000 };                             | client config file key 'private_key_file' must name a file in the resource the client mounts with MOUNT         |
      | CREATE SNOWFLAKE CLIENT refused {{mounted}} CONFIG { {{account}}, {{names}}, {{timing}}, account = 'EXAMPLE-TEST', user = 'DEVICE_WRITER', private_key_file = '{{ writer_identity }}/absent.p8' } EMITTER { timeout_ms = 30000 };                                 | client config file key 'private_key_file' is not a readable file                                                |
      | CREATE SNOWFLAKE CLIENT refused {{mounted}} CONFIG { {{account}}, {{names}}, {{timing}}, account = 'EXAMPLE-TEST', user = 'DEVICE_WRITER', private_key_file = '{{ writer_identity }}/bad-key.p8' } EMITTER { timeout_ms = 30000 };                                | client config key 'private_key_file' names a file that does not hold one unencrypted PKCS#8 PEM RSA signing key |
      | CREATE SNOWFLAKE CLIENT refused {{mounted}} CONFIG { {{account}}, {{names}}, {{timing}}, account = 'EXAMPLE-TEST', user = 'DEVICE_WRITER', private_key_file = '{{ writer_identity }}/encrypted-key.p8' } EMITTER { timeout_ms = 30000 };                          | client config key 'private_key_file' names a file that does not hold one unencrypted PKCS#8 PEM RSA signing key |
      | CREATE SNOWFLAKE CLIENT refused MAX REQUESTS 4 CONFIG { {{account}}, {{names}}, {{timing}}, token_file = '{{writer_identity_path}}/pat' } EMITTER { timeout_ms = 30000 };                                                                                         | client config file key 'token_file' must name a file in the resource the client mounts with MOUNT               |
      | CREATE SNOWFLAKE CLIENT refused {{mounted}} CONFIG { {{account}}, {{names}}, {{timing}}, token_file = '{{writer_identity_path}}/pat' } EMITTER { timeout_ms = 30000 };                                                                                            | client config file key 'token_file' must name a file in the resource the client mounts with MOUNT               |
      | CREATE SNOWFLAKE CLIENT refused {{mounted}} CONFIG { {{account}}, {{names}}, {{timing}}, token_file = '{{ writer_identity }}/absent' } EMITTER { timeout_ms = 30000 };                                                                                            | client config file key 'token_file' is not a readable file                                                      |
      | CREATE SNOWFLAKE CLIENT refused {{mounted}} CONFIG { {{account}}, {{names}}, {{timing}}, token_file = '{{ writer_identity }}/empty' } EMITTER { timeout_ms = 30000 };                                                                                             | client config key 'token_file' names a file that does not hold one access token: a single line of visible ASCII |
      | CREATE SNOWFLAKE CLIENT refused {{mounted}} CONFIG { {{account}}, {{names}}, {{timing}}, token_file = '{{ writer_identity }}/two-lines' } EMITTER { timeout_ms = 30000 };                                                                                         | client config key 'token_file' names a file that does not hold one access token: a single line of visible ASCII |
      | CREATE SNOWFLAKE CLIENT refused {{mounted}} CONFIG { {{account}}, {{names}}, {{timing}}, token_file = '{{ writer_identity }}/pat', tls_ca_file = '{{ writer_identity }}/pat' } EMITTER { timeout_ms = 30000 };                                                    | client config key 'tls_ca_file' holds no certificate                                                            |
      | CREATE SNOWFLAKE CLIENT refused {{mounted}} CONFIG { {{account}}, {{names}}, {{timing}}, token_file = '{{ writer_identity }}/pat', tls_ca_file = '{{writer_identity_path}}/pat' } EMITTER { timeout_ms = 30000 };                                                 | client config file key 'tls_ca_file' must name a file in the resource the client mounts with MOUNT              |

    When these Plexus commands are executed on the leader node
      """
      CREATE SNOWFLAKE CLIENT readings_writer {{mounted}}
        CONFIG { {{account}}, {{names}}, {{timing}}, token_file = '{{ writer_identity }}/pat' }
        EMITTER { timeout_ms = 30000 };
      """
    # A change is held to the same rules, and a refused one leaves the stored client as it was.
    And each of these Plexus statements is refused with its diagnostic
      | statement                                                                                                                                                      | diagnostic                                                                                |
      | ALTER SNOWFLAKE CLIENT readings_writer SET CONFIG { endpoint = 'http://example-test.snowflakecomputing.com' };                                                 | client config key 'endpoint'                                                              |
      | ALTER SNOWFLAKE CLIENT readings_writer SET CONFIG { token_file = '{{ writer_identity }}/empty' };                                                              | client config key 'token_file' names a file that does not hold one access token           |
      | ALTER SNOWFLAKE CLIENT readings_writer SET CONFIG { account = 'EXAMPLE-TEST', user = 'DEVICE_WRITER', private_key_file = '{{ writer_identity }}/bad-key.p8' }; | mutually exclusive                                                                        |
      | ALTER SNOWFLAKE CLIENT readings_writer SET EMITTER { timeout_ms = 0 };                                                                                         | invalid client config key 'timeout_ms': expected positive, schedulable whole milliseconds |
      | ALTER SNOWFLAKE CLIENT readings_writer SET MAX REQUESTS 0;                                                                                                     | maximum requests must be greater than zero                                                |
      | ALTER HTTP CLIENT readings_writer SET MAX REQUESTS 8;                                                                                                          | SNOWFLAKE                                                                                 |
    And these Plexus commands are executed on the leader node
      """
      SHOW CREATE CLIENT readings_writer;
      """
    Then the last command output contains
      """
      endpoint = 'https://example-test.snowflakecomputing.com'
      """
    And the last command output contains
      """
      MAX REQUESTS 4
      """
    And the last command output contains
      """
      timeout_ms = '30000'
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: A Snowflake table emitter that could not write its rows is refused before it is stored on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And node "node-1" has resource directory "writer_identity_path" containing
      """
      { "pat": "mounted-access-token\n" }
      """
    And placeholder "open_lists" holds 33 repetitions of "VEC< "
    And placeholder "close_lists" holds 33 repetitions of " >"
    And placeholder "long_name" holds 256 repetitions of "n"
    And placeholder "head" holds "CREATE SNOWFLAKE TABLE EMITTER refused FROM readings TO readings_writer TABLE 'Measurements' MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s"
    And placeholder "tail" holds "BATCH MAX MESSAGES 1000 MAX SIZE 512KiB FLUSH IMMEDIATE"
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE writer_identity;
      """
    When these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE writer_identity VERSION "{{writer_identity_path}}";
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading (
        device_id I64, temperature DECIMAL< 5, 2 >, access_code STRING SENSITIVE,
        ratio F32, elapsed DURATION, samples VEC< F32 >,
        total DECIMAL< 39, 0 >, share DECIMAL< 38, 38 >,
        deep {{open_lists}}I64{{close_lists}}
      );
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE SNOWFLAKE CLIENT readings_writer {{mounted}}
        CONFIG { {{account}}, {{names}}, {{timing}}, token_file = '{{ writer_identity }}/pat' }
        EMITTER { timeout_ms = 30000 };
      CREATE HTTP CLIENT collector CONFIG { endpoint = 'http://127.0.0.1:19080', timeout_ms = 5000 };
      """
    # A type no Snowflake column holds exactly is refused by its field, at any depth of a list. Only
    # the author can choose another type, with a conversion written in VALUES.
    And each of these Plexus statements is refused with its diagnostic
      | statement                                               | diagnostic                                                                                                                                                       |
      | {{head}} VALUES { 'Ratio' = input.ratio } {{tail}};     | VALUES key 'Ratio' is a F32, which SNOWFLAKE TABLE declares rejected: Snowflake holds every float as a 64-bit one; convert the value to F64 or DECIMAL in VALUES |
      | {{head}} VALUES { 'Elapsed' = input.elapsed } {{tail}}; | VALUES key 'Elapsed' is a DURATION, which SNOWFLAKE TABLE declares rejected: no Snowflake column holds a DURATION losslessly                                     |
      | {{head}} VALUES { 'Samples' = input.samples } {{tail}}; | VALUES key 'Samples' is a list of F32, which SNOWFLAKE TABLE declares rejected                                                                                   |
      | {{head}} VALUES { 'Total' = input.total } {{tail}};     | but SNOWFLAKE TABLE holds at most 38 decimal digits                                                                                                              |
      | {{head}} VALUES { 'Share' = input.share } {{tail}};     | but SNOWFLAKE TABLE holds at most 37 digits after the decimal point                                                                                              |
      | {{head}} VALUES { 'Deep' = input.deep } {{tail}};       | VALUES key 'Deep' nests 33 lists inside one another, but SNOWFLAKE TABLE writes at most 32                                                                       |
    # Each column is named once and exactly, and a sensitive value leaves only when the statement
    # says so.
    And each of these Plexus statements is refused with its diagnostic
      | statement                                                                                                                                                                          | diagnostic                                                                         |
      | {{head}} VALUES { 'Code' = input.access_code } {{tail}};                                                                                                                           | would emit sensitive data; use leak_sensitive(...) explicitly                      |
      | {{head}} VALUES { 'Device' = input.device_id, 'Device' = input.device_id } {{tail}};                                                                                               | duplicate VALUES key 'Device'                                                      |
      | {{head}} VALUES { '' = input.device_id } {{tail}};                                                                                                                                 | SNOWFLAKE TABLE VALUES key "" must not be empty                                    |
      | {{head}} VALUES { '{{long_name}}' = input.device_id } {{tail}};                                                                                                                    | is 256 characters long, longer than the 255 characters allowed                     |
      | {{head}} VALUES { 'a""b' = input.device_id } {{tail}};                                                                                                                             | holds two double quotes in a row, which it may not hold                            |
      | {{head}} VALUES { 'Device' = input.missing_field } {{tail}};                                                                                                                       | missing_field                                                                      |
      | CREATE SNOWFLAKE TABLE EMITTER refused FROM readings TO collector TABLE 'Measurements' MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES { 'Device' = input.device_id } {{tail}}; | SNOWFLAKE TABLE emitter requires a SNOWFLAKE client, found HTTP client 'collector' |
    # An insert is one statement that is stored whole or not at all, and it waits for its answer. So
    # there is no other mode, nothing to say about rows lost in flight, and no conflict action.
    And each of these Plexus statements is refused with its diagnostic
      | statement                                                                                                                                                                                   | diagnostic                                         |
      | CREATE SNOWFLAKE TABLE EMITTER refused FROM readings TO readings_writer TABLE 'Measurements' MODE NO ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES { 'Device' = input.device_id } {{tail}}; | expected ACK, found NO                             |
      | CREATE SNOWFLAKE TABLE EMITTER refused FROM readings TO readings_writer TABLE '' MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s VALUES { 'Device' = input.device_id } {{tail}};                | must not be empty                                  |
      | {{head}} ON LOST IN FLIGHT RESEND VALUES { 'Device' = input.device_id } {{tail}};                                                                                                           | SNOWFLAKE TABLE emitters take no ON LOST IN FLIGHT |
      | {{head}} ENCODE USING readings_codec INHERIT ALL {{tail}};                                                                                                                                  | expected GIVE UP AFTER \| VALUES, found ENCODE     |
      | {{head}} VALUES { } {{tail}};                                                                                                                                                               | found }                                            |
      | {{head}} VALUES { 'Device' = input.device_id } ON CONFLICT DO NOTHING {{tail}};                                                                                                             | found ON                                           |
      | {{head}} VALUES { 'Device' = input.device_id } INVOKE write_header('source', 'readings') {{tail}};                                                                                          | found INVOKE                                       |
      | {{head}} VALUES { 'Device' = input.device_id } FLUSH IMMEDIATE;                                                                                                                             | expected WHERE \| BATCH MAX MESSAGES, found FLUSH  |
      | {{head}} VALUES { 'Device' = input.device_id } BATCH MAX MESSAGES 1000 MAX SIZE 512KiB;                                                                                                     | FLUSH                                              |

    When these Plexus commands are executed on the leader node
      """
      CREATE SNOWFLAKE TABLE EMITTER archive_readings FROM readings
        TO readings_writer TABLE 'Measurements' MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s
        VALUES { 'Device' = input.device_id, 'Value' = input.temperature,
                 'Code' = leak_sensitive(input.access_code), 'Ratio' = CAST::< F64 >(input.ratio) }
        {{tail}};
      """
    # A change is held to the same rules, and a refused one leaves the stored emitter as it was.
    And each of these Plexus statements is refused with its diagnostic
      | statement                                                                              | diagnostic             |
      | ALTER SNOWFLAKE TABLE EMITTER archive_readings SET TABLE '';                           | must not be empty      |
      | ALTER SNOWFLAKE TABLE EMITTER archive_readings SET MODE NO ACK;                        | expected ACK, found NO |
      | ALTER SNOWFLAKE TABLE EMITTER archive_readings SET BATCH MAX MESSAGES 0 MAX SIZE 1MiB; | MAX MESSAGES           |
      | ALTER POSTGRES TABLE EMITTER archive_readings SET TABLE 'Archive';                     | SNOWFLAKE              |
    And these Plexus commands are executed on the leader node
      """
      SHOW CREATE EMITTER archive_readings;
      """
    Then the last command output contains
      """
      TABLE 'Measurements'
      """
    And the last command output contains
      """
      BATCH MAX MESSAGES 1000 MAX SIZE 512KiB
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario Outline: Snowflake declarations are shown as they were written and without the token file on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And node "node-1" has resource directory "writer_identity_path" containing
      """
      { "pat": "mounted-access-token\n" }
      """
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      CREATE RESOURCE writer_identity;
      """
    When these Plexus commands are executed through the client on the leader node
      """
      UPLOAD RESOURCE writer_identity VERSION "{{writer_identity_path}}";
      """
    And these Plexus commands are executed on the leader node
      """
      CREATE SCHEMA reading ( device_id I64, temperature DECIMAL< 5, 2 > );
      CREATE RELAY readings SCHEMA reading UNPARAMETRIZED;
      CREATE SNOWFLAKE CLIENT readings_writer {{mounted}}
        CONFIG { {{account}}, {{names}}, {{timing}}, token_file = '{{ writer_identity }}/pat' }
        EMITTER { timeout_ms = 30000 }
        LABELS { 'owner' = 'Platform' };
      CREATE SNOWFLAKE TABLE EMITTER archive_readings FROM readings
        TO readings_writer TABLE 'Orders of "today", café.v2'
          MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s GIVE UP AFTER 10m
          VALUES { 'Device' = input.device_id, 'Value °C' = input.temperature }
        BATCH MAX MESSAGES 1000 MAX SIZE 512KiB
        FLUSH EACH 1s MAX BATCH SIZE 1MiB;
      SHOW CREATE CLIENT readings_writer;
      """
    # Upper and lower case belong to a Snowflake name, so nothing changes the spelling.
    Then the last command output contains
      """
      CREATE SNOWFLAKE CLIENT readings_writer
      """
    And the last command output contains
      """
      MOUNT writer_identity VERSION 1
      """
    And the last command output contains
      """
      role = 'READINGS_WRITER'
      """
    And the last command output contains
      """
      token_file = '********'
      """
    And the last command output contains
      """
      'owner' = 'Platform'
      """
    And the last command output does not contain
      """
      /pat
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE CLIENT readings_writer;
      """
    Then the last command output contains
      """
      max requests: 4
      """
    And the last command output contains
      """
      token_file: ********
      """
    And the last command output does not contain
      """
      /pat
      """
    And the last command output does not contain
      """
      mounted-access-token
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE EMITTER archive_readings;
      """
    Then the last command output contains
      """
      CREATE SNOWFLAKE TABLE EMITTER archive_readings
      """
    And the last command output contains
      """
      TABLE 'Orders of "today", café.v2'
      """
    And the last command output contains
      """
      'Value °C' = input.temperature
      """
    And the last command output contains
      """
      MODE ACK RETRY POLICY BACKOFF 250ms MAX 30s GIVE UP AFTER 10m
      """
    When these Plexus commands are executed on the leader node
      """
      ALTER SNOWFLAKE CLIENT readings_writer SET MAX REQUESTS 2;
      ALTER SNOWFLAKE CLIENT readings_writer SET CONFIG { role = 'ANOTHER_WRITER' } EMITTER { timeout_ms = 45000 };
      ALTER SNOWFLAKE TABLE EMITTER archive_readings SET TABLE 'Archive';
      ALTER SNOWFLAKE TABLE EMITTER archive_readings SET MODE ACK RETRY POLICY BACKOFF 1s MAX 1m;
      ALTER SNOWFLAKE TABLE EMITTER archive_readings SET BATCH MAX MESSAGES 10 MAX SIZE 1MiB;
      SHOW CREATE CLIENT readings_writer;
      """
    Then the last command output contains
      """
      MAX REQUESTS 2
      """
    And the last command output contains
      """
      role = 'ANOTHER_WRITER'
      """
    And the last command output contains
      """
      timeout_ms = '45000'
      """
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE EMITTER archive_readings;
      """
    Then the last command output contains
      """
      TABLE 'Archive'
      """
    And the last command output contains
      """
      MODE ACK RETRY POLICY BACKOFF 1s MAX 1m
      """
    And the last command output contains
      """
      BATCH MAX MESSAGES 10 MAX SIZE 1MiB
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
