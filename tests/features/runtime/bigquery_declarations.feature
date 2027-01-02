@bigquery_declarations
Feature: BigQuery declarations
  A BigQuery client says which dataset Nervix writes to and how it signs in there: with an access
  token from a mounted file, or as a Google service account under the identity of the machine each
  server runs on. Whatever is wrong with that and can be known without asking Google is refused
  before the declaration is stored. No domain here is started, so nothing signs in anywhere.

  Background:
    Given placeholder "place" holds "project = 'nervix-test', dataset = 'lab', connect_timeout_ms = 5000"
    And placeholder "google" holds "endpoint = 'https://bigquery.googleapis.com'"
    And placeholder "account" holds "workload_service_account = 'writer@nervix-test.iam.gserviceaccount.com'"
    And placeholder "token" holds "token_file = '{{ writer_identity }}/access-token'"
    And placeholder "writes" holds "EMITTER { write_endpoint = 'https://bigquerystorage.googleapis.com', timeout_ms = 30000 }"
    And placeholder "mounted" holds "MAX REQUESTS 4 MOUNT writer_identity VERSION 1"

  Scenario Outline: A BigQuery client that cannot sign in as written is refused before it is stored on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And node "node-1" has resource directory "writer_identity_path" containing
      """
      { "access-token": "mounted-access-token\n" }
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
    # A client signs in one way. It names neither a second credential nor another place to get one.
    And each of these Plexus statements is refused with its diagnostic
      | statement                                                                                                                                                                 | diagnostic                                                                                |
      | CREATE BIGQUERY CLIENT refused MAX REQUESTS 4 CONFIG { {{google}}, {{place}} } {{writes}};                                                                                | missing required client config choice: write 'token_file' or 'workload_service_account'   |
      | CREATE BIGQUERY CLIENT refused {{mounted}} CONFIG { {{google}}, {{place}}, {{token}}, {{account}} } {{writes}};                                                           | client config keys 'token_file' and 'workload_service_account' are mutually exclusive     |
      | CREATE BIGQUERY CLIENT refused {{mounted}} CONFIG { {{google}}, {{place}}, {{account}}, tls_ca_file = '{{ writer_identity }}/access-token' } {{writes}};                  | client config keys 'tls_ca_file' and 'workload_service_account' are mutually exclusive    |
      | CREATE BIGQUERY CLIENT refused {{mounted}} CONFIG { {{google}}, {{place}}, {{account}}, 'service_account_file' = '{{ writer_identity }}/access-token' } {{writes}};       | unknown client config key 'service_account_file'                                          |
      | CREATE BIGQUERY CLIENT refused MAX REQUESTS 4 CONFIG { {{google}}, {{place}}, {{account}}, 'metadata_endpoint' = 'http://169.254.169.254' } {{writes}};                   | unknown client config key 'metadata_endpoint'                                             |
      | CREATE BIGQUERY CLIENT refused MAX REQUESTS 4 CONFIG { {{google}}, {{place}}, {{account}}, {{account}} } {{writes}};                                                      | duplicate client config key 'workload_service_account'                                    |
      | CREATE BIGQUERY CLIENT refused MAX REQUESTS 4 CONFIG { {{google}}, {{place}} } EMITTER { {{account}}, write_endpoint = 'https://bigquerystorage.googleapis.com', timeout_ms = 30000 }; | client config key 'workload_service_account' belongs in CONFIG, found in EMITTER          |
      | CREATE BIGQUERY CLIENT refused MAX REQUESTS 4 CONFIG { {{google}}, {{place}}, {{account}} } {{writes}} QUERY { timeout_ms = 30000 };                                     | BIGQUERY CLIENT does not declare QUERY settings                                           |
      | CREATE BIGQUERY CLIENT refused MAX REQUESTS 0 CONFIG { {{google}}, {{place}}, {{account}} } {{writes}};                                                                   | maximum requests must be greater than zero                                                |
    # The setting holds the address of one service account. A person, a group, a number or a token is
    # none.
    And each of these Plexus statements is refused with its diagnostic
      | statement                                                                                                                                                                        | diagnostic                                                                                                     |
      | CREATE BIGQUERY CLIENT refused MAX REQUESTS 4 CONFIG { {{google}}, {{place}}, workload_service_account = '' } {{writes}};                                                         | invalid client config key 'workload_service_account': expected the e-mail address of one Google service account |
      | CREATE BIGQUERY CLIENT refused MAX REQUESTS 4 CONFIG { {{google}}, {{place}}, workload_service_account = 'writer' } {{writes}};                                                   | invalid client config key 'workload_service_account': expected the e-mail address of one Google service account |
      | CREATE BIGQUERY CLIENT refused MAX REQUESTS 4 CONFIG { {{google}}, {{place}}, workload_service_account = 'writer@example.com' } {{writes}};                                       | invalid client config key 'workload_service_account': expected the e-mail address of one Google service account |
      | CREATE BIGQUERY CLIENT refused MAX REQUESTS 4 CONFIG { {{google}}, {{place}}, workload_service_account = '104729876543210987654' } {{writes}};                                    | invalid client config key 'workload_service_account': expected the e-mail address of one Google service account |
      | CREATE BIGQUERY CLIENT refused MAX REQUESTS 4 CONFIG { {{google}}, {{place}}, workload_service_account = 'writer@nervix-test.iam.gserviceaccount.com/../other' } {{writes}};      | invalid client config key 'workload_service_account': expected the e-mail address of one Google service account |
      | CREATE BIGQUERY CLIENT refused MAX REQUESTS 4 CONFIG { {{google}}, {{place}}, workload_service_account = 'serviceAccount:writer@nervix-test.iam.gserviceaccount.com' } {{writes}}; | invalid client config key 'workload_service_account': expected the e-mail address of one Google service account |
    # Google gives the machine's credential to Nervix, not to the author of the client. So it goes
    # to Google's own BigQuery services alone.
    And each of these Plexus statements is refused with its diagnostic
      | statement                                                                                                                                                                                                        | diagnostic                                                                                 |
      | CREATE BIGQUERY CLIENT refused MAX REQUESTS 4 CONFIG { endpoint = 'https://bigquery.example.com', {{place}}, {{account}} } {{writes}};                                                                            | invalid client config key 'endpoint': expected https://bigquery.googleapis.com             |
      | CREATE BIGQUERY CLIENT refused MAX REQUESTS 4 CONFIG { endpoint = 'https://bigquery.googleapis.com.example.com', {{place}}, {{account}} } {{writes}};                                                             | invalid client config key 'endpoint': expected https://bigquery.googleapis.com             |
      | CREATE BIGQUERY CLIENT refused MAX REQUESTS 4 CONFIG { endpoint = 'https://bigquery.googleapis.com:8443', {{place}}, {{account}} } {{writes}};                                                                    | invalid client config key 'endpoint': expected https://bigquery.googleapis.com             |
      | CREATE BIGQUERY CLIENT refused MAX REQUESTS 4 CONFIG { endpoint = 'https://storage.googleapis.com', {{place}}, {{account}} } {{writes}};                                                                          | invalid client config key 'endpoint': expected https://bigquery.googleapis.com             |
      | CREATE BIGQUERY CLIENT refused MAX REQUESTS 4 CONFIG { endpoint = 'http://bigquery.googleapis.com', {{place}}, {{account}} } {{writes}};                                                                          | invalid client config key 'endpoint'                                                       |
      | CREATE BIGQUERY CLIENT refused MAX REQUESTS 4 CONFIG { endpoint = 'https://bigquery.googleapis.com/v2', {{place}}, {{account}} } {{writes}};                                                                      | invalid client config key 'endpoint'                                                       |
      | CREATE BIGQUERY CLIENT refused MAX REQUESTS 4 CONFIG { {{google}}, {{place}}, {{account}} } EMITTER { write_endpoint = 'https://writes.example.com', timeout_ms = 30000 };                                        | invalid client config key 'write_endpoint': expected https://bigquerystorage.googleapis.com |
      | CREATE BIGQUERY CLIENT refused MAX REQUESTS 4 CONFIG { {{google}}, {{place}}, {{account}} } EMITTER { write_endpoint = 'https://bigquery.googleapis.com', timeout_ms = 30000 };                                   | invalid client config key 'write_endpoint': expected https://bigquerystorage.googleapis.com |

    When these Plexus commands are executed on the leader node
      """
      CREATE BIGQUERY CLIENT account_writer MAX REQUESTS 4
        CONFIG { {{google}}, {{place}}, {{account}} } {{writes}};
      CREATE BIGQUERY CLIENT token_writer {{mounted}}
        CONFIG { {{google}}, {{place}}, {{token}} } {{writes}};
      """
    # A change is held to the same rules, and a refused one leaves the stored client as it was. It
    # adds settings and replaces them, so it cannot move a client to the other way to sign in.
    And each of these Plexus statements is refused with its diagnostic
      | statement                                                                                                  | diagnostic                                                                                                      |
      | ALTER BIGQUERY CLIENT account_writer SET CONFIG { workload_service_account = 'writer@example.com' };       | invalid client config key 'workload_service_account': expected the e-mail address of one Google service account |
      | ALTER BIGQUERY CLIENT account_writer SET CONFIG { endpoint = 'https://bigquery.example.com' };             | invalid client config key 'endpoint': expected https://bigquery.googleapis.com                                  |
      | ALTER BIGQUERY CLIENT account_writer SET EMITTER { write_endpoint = 'https://writes.example.com' };        | invalid client config key 'write_endpoint': expected https://bigquerystorage.googleapis.com                     |
      | ALTER BIGQUERY CLIENT account_writer SET CONFIG { token_file = '/run/secrets/access-token' };              | client config keys 'token_file' and 'workload_service_account' are mutually exclusive                           |
      | ALTER BIGQUERY CLIENT token_writer SET CONFIG { {{account}} };                                             | client config keys 'token_file' and 'workload_service_account' are mutually exclusive                           |
    And these Plexus commands are executed on the leader node
      """
      SHOW CREATE CLIENT account_writer;
      """
    Then the last command output contains
      """
      workload_service_account = 'writer@nervix-test.iam.gserviceaccount.com'
      """
    And the last command output contains
      """
      endpoint = 'https://bigquery.googleapis.com'
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  # The address of a service account is no secret. It is what an operator looks for when a write is
  # refused, so every inspection shows it.
  Scenario Outline: A BigQuery client that names a service account is shown, changed and restored as written on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And the leader node is configured with these Plexus commands
      """
      CREATE UNPACED DOMAIN {{domain}};
      """
    When these Plexus commands are executed on the leader node
      """
      CREATE BIGQUERY CLIENT readings_writer MAX REQUESTS 4
        CONFIG { {{google}}, {{place}}, {{account}} } {{writes}}
        LABELS { 'owner' = 'Platform' };
      SHOW CREATE CLIENT readings_writer;
      """
    Then the last command output contains
      """
      CREATE BIGQUERY CLIENT readings_writer
      """
    And the last command output contains
      """
      workload_service_account = 'writer@nervix-test.iam.gserviceaccount.com'
      """
    And the last command output contains
      """
      'owner' = 'Platform'
      """
    And the last command output does not contain
      """
      MOUNT
      """
    And the last command output does not contain
      """
      token_file
      """
    When these Plexus commands are executed on the leader node
      """
      DESCRIBE CLIENT readings_writer;
      """
    Then the last command output contains
      """
      workload_service_account: writer@nervix-test.iam.gserviceaccount.com
      """
    And the current leader node is saved as placeholder "leader"
    # Google also has BigQuery services for one location, and a client may use those.
    When these Plexus commands are executed on the leader node
      """
      ALTER BIGQUERY CLIENT readings_writer
        SET CONFIG {
          endpoint = 'https://bigquery.europe-west3.rep.googleapis.com',
          workload_service_account = 'archivist@nervix-test.iam.gserviceaccount.com'
        }
        EMITTER { write_endpoint = 'https://bigquerystorage.europe-west3.rep.googleapis.com' };
      """
    And the CLI backs up "domain {{domain}}" from node "{{leader}}" into "workload.nvxb" reporting JSON
    Then the CLI backup succeeded with a JSON report naming domain "{{domain}}"
    When the CLI restores "domain {{domain}} --as {{domain}}_copy" from "workload.nvxb" on node "{{leader}}" reporting JSON
    Then the CLI restore succeeded, restoring domain "{{domain}}_copy" with 0 resource versions and 1 models
    Given the active domain is "{{domain}}_copy"
    When these Plexus commands are executed on the leader node
      """
      SHOW CREATE CLIENT readings_writer;
      """
    Then the last command output contains
      """
      workload_service_account = 'archivist@nervix-test.iam.gserviceaccount.com'
      """
    And the last command output contains
      """
      write_endpoint = 'https://bigquerystorage.europe-west3.rep.googleapis.com'
      """
    And the last command output contains
      """
      'owner' = 'Platform'
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
