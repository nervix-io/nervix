@password_privacy
Feature: User password privacy in CLI history, diagnostics, and browser console

  Scenario Outline: A password stays private when a user command succeeds or fails
    Given a <cluster_size> node nervix cluster is started
    Then the current leader node is saved as placeholder "leader"

    # Interactive CLI REPL: ordinary commands stay in history, password commands never do.
    When the CLI REPL is started on node "{{leader}}"
    And the CLI REPL runs "LIST DOMAINS;"
    Then the CLI REPL eventually displays "no domains registered"
    When the CLI REPL runs "CREATE USER sam_cli WITH PASSWORD 'synth-cli-ok-pass-901';"
    Then the CLI REPL eventually displays "created user 'sam_cli'"
    When the CLI REPL runs "CREATE USER bad_short WITH PASSWORD 'short-902';"
    Then the CLI REPL eventually displays "a password needs at least 15 characters"
    When the CLI REPL runs "CREATE USER bad_quote WITH PASSWORD 'synth-cli-esc\'903';"
    Then the CLI REPL eventually displays "lex error"
    When the CLI REPL runs "CREATE USER bad_unclosed WITH PASSWORD 'synth-cli-unclosed-904"
    Then the CLI REPL eventually displays "....["
    When the CLI REPL runs ";"
    Then the CLI REPL eventually displays "lex error"
    When the CLI REPL runs "exit"
    Then the CLI REPL ends successfully
    And the CLI REPL history file contains "LIST DOMAINS;"
    And the CLI REPL history file keeps secret marker "synth-cli-ok-pass-901" private
    And the CLI REPL history file keeps secret marker "short-902" private
    And the CLI REPL history file keeps secret marker "synth-cli-esc" private
    And the CLI REPL history file keeps secret marker "synth-cli-unclosed-904" private

    # Created user can sign in across the cluster.
    When the client connects to the leader node as user "sam_cli" with password "synth-cli-ok-pass-901"
    Then the last command output contains
      """
      raft.current_leader:
      """

    # One-shot CLI --command and --suggest: diagnostics report the failure without leaking passwords.
    When the CLI runs password-checked command "CREATE USER bad_cmd WITH PASSWORD 'synth-short9';" on node "{{leader}}"
    Then the last CLI output reports "a password needs at least 15 characters" and keeps secret marker "synth-short9" private
    When the CLI runs password-checked command "CREATE USER bad_syntax WITH PASSWORD 'synth-cmd-syn-905' EXTRA;" on node "{{leader}}"
    Then the last CLI output reports "error:" and keeps secret marker "synth-cmd-syn-905" private
    When the CLI runs password-checked command "CREATE USER bad_lex WITH PASSWORD 'synth-cmd-lex-906" on node "{{leader}}"
    Then the last CLI output reports "lex error" and keeps secret marker "synth-cmd-lex-906" private
    When the CLI suggests password-checked input "CREATE USER comp_user WITH PASSWORD 'synth-comp-907' LAB" on node "{{leader}}"
    Then the last CLI output reports "LABELS" and keeps secret marker "synth-comp-907" private
    When the CLI suggests password-checked input "CREATE USER comp_user WITH PASSWORD 'synth-comp-open-908" on node "{{leader}}"
    Then the last CLI output keeps secret marker "synth-comp-open-908" private

    # Retry semantics: repeating the same password joins the execution; a different password conflicts.
    Then retrying CREATE USER "retry_user" with password "synth-retry-pass-909" joins its execution while password "synth-retry-other-910" conflicts

    # Web console: REPL valid/invalid commands, Create dialog, ArrowUp recall, storage, and reload.
    When the web console is opened on the leader node
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    When the web console REPL submits "LIST DOMAINS;"
    Then selector ".terminal" contains "LIST DOMAINS;"
    When the web console REPL submits "CREATE USER sam_web WITH PASSWORD 'synth-web-ok-pass-911';"
    Then selector ".terminal" contains "created user 'sam_web'"
    And the web console keeps secret marker "synth-web-ok-pass-911" private across terminal, recall, and storage
    When the web console REPL submits "CREATE USER bad_web WITH PASSWORD 'synth-web-bad-912' EXTRA;"
    Then selector ".terminal" contains "parse error"
    And the web console keeps secret marker "synth-web-bad-912" private across terminal, recall, and storage
    When the web console page is reloaded
    Then selector ".topbar-status .pill.ok" contains "CONNECTED"
    And the web console keeps secret marker "synth-web-ok-pass-911" private across terminal, recall, and storage
    And the web console keeps secret marker "synth-web-bad-912" private across terminal, recall, and storage
    When the client connects to the leader node as user "sam_web" with password "synth-web-ok-pass-911"
    Then the last command output contains
      """
      raft.current_leader:
      """

    Examples:
      | cluster_size |
      | 1            |
      | 3            |
