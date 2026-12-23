@shutdown_qualification
Feature: A native panic ends the Nervix process at once

  A panic is a defect in Nervix's own code, and the code that panicked may have left shared or saved
  state half changed. Wherever the panic starts, the process writes one record of it and exits with
  failure: no job fails in its place, no stop saves work after it and no other owner continues.

  Scenario Outline: A panic with a message fixed in the source ends its node's process
    Given a <nodes> node process cluster can inject native panics
    When the "<owner>" of process node "<node>" panics
    Then process node "<node>" exits with failure within "10s" of the trigger
    And process node "<node>" recorded one native panic at "src/application/process/panic_testing.rs"
    And the native panic record of process node "<node>" shows its message "<message>"
    And process node "<node>" did nothing after its panic

    Examples:
      | nodes | node   | owner         | message                                  |
      | 1     | node-1 | detached task | injected native panic in a detached task |
      | 3     | node-3 | main thread   | injected native panic on the main thread |

  Scenario Outline: A job's panic ends its node's process instead of failing the job
    Given a <nodes> node process cluster can inject native panics
    When the "<owner>" of process node "<node>" panics
    Then process node "<node>" exits with failure within "10s" of the trigger
    And process node "<node>" recorded one native panic at "src/application/process/panic_testing.rs"
    And the native panic record of process node "<node>" withholds its message
    And process node "<node>" did nothing after its panic

    Examples:
      | nodes | node   | owner        |
      | 3     | node-2 | executor job |
      | 1     | node-1 | blocking job |

  Scenario Outline: A panic during an ordinary stop ends the process with failure
    Given a <nodes> node process cluster panics in its "<phase>" phase when it stops
    When process node "<node>" begins an ordinary stop
    Then process node "<node>" exits with failure within "30s" of the trigger
    And process node "<node>" recorded one native panic at "src/application/process/panic_testing.rs"
    And process node "<node>" did not finish its "<phase>" phase

    Examples:
      | nodes | node   | phase    |
      | 1     | node-1 | save     |
      | 3     | node-2 | teardown |

  Scenario: A full log pipe cannot keep a panicking node alive
    Given a process cluster can inject native panics and blocks its log sink before one
    When the "detached task" of process node "node-1" panics
    Then process node "node-1" exits with failure within "5s" of the trigger

  Scenario: Every leader that applies a command whose work panics ends in turn
    Given a 3 node process cluster whose leaders panic creating domain "doomed"
    When a client asks the process cluster to create domain "doomed"
    Then two process nodes in turn exit with failure within "60s", each recording one native panic at "src/application/process/panic_testing.rs"

  Scenario: A guest's trap stays the guest's own failure in a node that ends on a panic
    Given a 1 node process cluster can inject native panics
    When a WASM processor whose guest traps on every batch runs on process node "node-1"
    Then process node "node-1" reports the guest's trap and keeps running
