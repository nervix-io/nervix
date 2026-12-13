Feature: Password profile

  Every Nervix build accepts only the passwords and costs that AWS-LC's FIPS module approves for
  PBKDF2 and NIST's guidance for password verifiers permits: at least 15 characters, counted as
  Unicode code points, at most 128 bytes, and at least 1,000 iterations. A password or cost outside
  that profile is refused before any credential exists, and a node refuses to start with one.

  Scenario Outline: Credentials outside the password profile are refused before they exist on <cluster_size> nodes
    Given a <cluster_size> node nervix cluster is started
    And client "admin" is connected to the leader node
    When client "admin" fails to execute these Plexus commands
      """
      CREATE USER short_user WITH PASSWORD 'éééééééééééééé';
      """
    Then the last command error contains
      """
      a password needs at least 15 characters
      """
    When client "admin" fails to execute these Plexus commands
      """
      CREATE USER long_user WITH PASSWORD 'ééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééx';
      """
    Then the last command error contains
      """
      a password may have at most 128 bytes
      """
    When client "admin" fails to execute these Plexus commands
      """
      ALTER CLUSTER SET USER_PASSWORD_PBKDF2_ITERATIONS = 999;
      """
    Then the last command error contains
      """
      must be between 1000 and 1000000, found 999
      """
    When these Plexus commands are executed through the client on the leader node
      """
      CREATE USER short_user WITH PASSWORD 'short-user-fixed-password';
      CREATE USER long_user WITH PASSWORD 'ééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééé';
      ALTER CLUSTER SET USER_PASSWORD_PBKDF2_ITERATIONS = 1000;
      CREATE USER minimum_user WITH PASSWORD 'ééééééééééééééé';
      """
    Then the last command output contains
      """
      created user 'minimum_user'
      """
    When the client connects to the leader node as user "short_user" with password "short-user-fixed-password"
    Then the last command output contains
      """
      raft.current_leader:
      """
    When the client connects to the leader node as user "long_user" with password "ééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééééé"
    Then the last command output contains
      """
      raft.current_leader:
      """
    When the client connects to the leader node as user "minimum_user" with password "ééééééééééééééé"
    Then the last command output contains
      """
      raft.current_leader:
      """
    And user "minimum_user" and missing user "missing_user" are refused alike with password "éééééééééééééé" on every node

    Examples:
      | cluster_size |
      | 1            |
      | 3            |

  Scenario: A server process given an initial default-user password outside the password profile refuses to start
    When a nervix-server process is started with command-line option "--initial-user-password" set to "fourteen-chars"
    Then the server process exits with status 1
    And the server process log contains "invalid --initial-user-password"
    And the server process log contains "a password needs at least 15 characters"

  Scenario: A server process seeded with a password cost below the module's floor refuses to bootstrap
    When a nervix-server process is started with command-line option "--user-password-pbkdf2-iterations" set to "999"
    Then the server process exits with status 1
    And the server process log contains "must be between 1000 and 1000000, found 999"
