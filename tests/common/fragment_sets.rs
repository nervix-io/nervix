//! Expected subscription payload fragment-set validation and unordered matching.
//!
//! Layer: test harness.
//! - **Owns.** Checking that no expected fragment-set line is subsumed by a distinct line in the
//!   same list, and matching incoming subscription payloads against the remaining expected lines.
//! - **Depends on.** The Rust standard library and `meticulous` for invariant assertions.
//! - **Must not know.** Scenario state, active subscriptions, deadlines or product internals.

use std::fmt;

use meticulous::OptionExt as _;

/// Two distinct expected lines where every fragment of the broader line is contained in some
/// fragment of the narrower line, so any payload matching the narrower line would also match the
/// broader line if it arrived first.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct AmbiguousFragmentSets {
    broader_line: usize,
    broader: Vec<String>,
    narrower_line: usize,
    narrower: Vec<String>,
}

impl fmt::Display for AmbiguousFragmentSets {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        write!(
            formatter,
            "ambiguous expected fragment sets: line {} ({}) is contained in line {} ({}); every \
             payload matching line {} also matches line {}",
            self.broader_line,
            format_fragment_set(&self.broader),
            self.narrower_line,
            format_fragment_set(&self.narrower),
            self.narrower_line,
            self.broader_line,
        )
    }
}

/// Outcome of matching one observed subscription payload against the remaining expected lines.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub(crate) enum MatchResult {
    /// One remaining expected line matched the payload and was removed.
    Matched,
    /// No remaining expected line matched the payload.
    Unmatched,
}

/// Validated remaining fragment sets expected from a subscription.
#[derive(Debug, Clone)]
pub(crate) struct ExpectedFragmentSets {
    remaining: Vec<Vec<String>>,
}

impl ExpectedFragmentSets {
    /// Validates that no line in `expected` is subsumed by a distinct line in `expected`, while
    /// allowing identical lines that count duplicate deliveries.
    pub(crate) fn new(expected: Vec<Vec<String>>) -> Result<Self, AmbiguousFragmentSets> {
        // Bounded by one scenario step's expected lines; substring containment cannot be keyed by
        // exact equality.
        for (broader_index, broader) in expected.iter().enumerate() {
            for (narrower_index, narrower) in expected.iter().enumerate() {
                if broader_index == narrower_index || broader == narrower {
                    continue;
                }
                if every_fragment_contained_in(broader, narrower) {
                    let broader_line = broader_index
                        .checked_add(1)
                        .assured("a fragment-set index fits in 1-based line numbering");
                    let narrower_line = narrower_index
                        .checked_add(1)
                        .assured("a fragment-set index fits in 1-based line numbering");
                    return Err(AmbiguousFragmentSets {
                        broader_line,
                        broader: broader.clone(),
                        narrower_line,
                        narrower: narrower.clone(),
                    });
                }
            }
        }
        Ok(Self {
            remaining: expected,
        })
    }

    /// Returns whether every expected fragment set has been matched.
    pub(crate) fn is_empty(&self) -> bool {
        self.remaining.is_empty()
    }

    /// Returns how many expected fragment sets remain unmatched.
    pub(crate) fn len(&self) -> usize {
        self.remaining.len()
    }

    /// Returns the remaining unmatched fragment sets for diagnostics.
    pub(crate) fn remaining(&self) -> &[Vec<String>] {
        &self.remaining
    }

    /// Removes the first remaining fragment set whose fragments all appear in `payload`.
    pub(crate) fn take_match(&mut self, payload: &str) -> MatchResult {
        // Bounded by one scenario step's expected lines; each entry is a substring predicate.
        let mut matched_index = None;
        for (index, fragments) in self.remaining.iter().enumerate() {
            if payload_contains_all(payload, fragments) {
                matched_index = Some(index);
                break;
            }
        }
        let Some(index) = matched_index else {
            return MatchResult::Unmatched;
        };
        self.remaining.remove(index);
        MatchResult::Matched
    }
}

fn every_fragment_contained_in(broader: &[String], narrower: &[String]) -> bool {
    for expected_fragment in broader {
        let mut contained = false;
        for candidate_fragment in narrower {
            if candidate_fragment.contains(expected_fragment.as_str()) {
                contained = true;
                break;
            }
        }
        if !contained {
            return false;
        }
    }
    true
}

fn payload_contains_all(payload: &str, fragments: &[String]) -> bool {
    for fragment in fragments {
        if !payload.contains(fragment.as_str()) {
            return false;
        }
    }
    true
}

fn format_fragment_set(fragments: &[String]) -> String {
    if fragments.is_empty() {
        return "<empty>".to_owned();
    }
    fragments.join(" | ")
}
