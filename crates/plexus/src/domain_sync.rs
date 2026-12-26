//! `SYNC { DURABLE | IN MEMORY } TO { OWNER | <n> REPLICAS | ALL REPLICAS } [CANCEL AFTER
//! <duration>]` syntax.
//!
//! Layer: language.
//! - **Owns.** Parsing the request to save and copy the active domain's state now, and the words
//!   completion offers after a complete one.
//! - **Depends on.** Shared grammar primitives, the `CANCEL AFTER` clause and the `SYNC` Model.
//! - **Must not know.** How many replicas the cluster keeps, or how a state is saved or copied.

#![cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "parses the SYNC statement")
)]

use chumsky::prelude::*;
use nervix_models::{SyncDomain, SyncLevel, SyncReplicas, SyncTarget};

use crate::{
    lexer::{Identifier, Token},
    parser_support::{ParseError, kw, kw_phrase2, nonzero_u32_number, tok},
    wait_limit::{CANCEL_AFTER_CLAUSE, cancel_after_clause},
};

/// `<n> REPLICAS` or `ALL REPLICAS`.
fn replicas<'src>()
-> impl Parser<'src, &'src [Token], SyncReplicas, extra::Err<ParseError<'src>>> + Clone {
    let all = kw_phrase2(Identifier::All, Identifier::Replicas).to(SyncReplicas::All);
    let count = nonzero_u32_number(
        "replica_count",
        "SYNC counts at least 1 replica; write TO OWNER for a save without a copy",
    )
    .then_ignore(kw(Identifier::Replicas))
    .map(SyncReplicas::Count);
    choice((all, count)).boxed()
}

/// The level: what the counted copies are on, and which copies count. Neither half has a default.
fn level<'src>() -> impl Parser<'src, &'src [Token], SyncLevel, extra::Err<ParseError<'src>>> + Clone
{
    let owner = kw(Identifier::Owner).to(SyncTarget::Owner);
    let durable = kw(Identifier::Durable)
        .ignore_then(kw(Identifier::To))
        .ignore_then(choice((owner, replicas().map(SyncTarget::Replicas))))
        .map(SyncLevel::Durable);
    // The owner's memory is where the state already is, so this half offers replicas alone.
    let in_memory = kw_phrase2(Identifier::In, Identifier::Memory)
        .ignore_then(kw(Identifier::To))
        .ignore_then(replicas())
        .map(SyncLevel::InMemory);
    choice((durable, in_memory)).boxed()
}

pub(super) fn sync_domain_parser<'src>()
-> impl Parser<'src, &'src [Token], SyncDomain, extra::Err<ParseError<'src>>> + Clone {
    kw(Identifier::Sync)
        .ignore_then(level())
        .then(cancel_after_clause().or_not())
        .then_ignore(tok(Token::Semicolon).or_not())
        .map(|(level, cancel_after)| SyncDomain {
            level,
            cancel_after,
        })
}

/// What may still follow a complete `SYNC`, as completion offers it: one without a limit can still
/// take one.
pub(crate) fn sync_domain_tail(sync: &SyncDomain) -> Vec<String> {
    let mut tail = vec![";".to_string()];
    if sync.cancel_after.is_none() {
        tail.push(CANCEL_AFTER_CLAUSE.to_string());
    }
    tail
}

#[cfg(test)]
mod tests {
    use std::{num::NonZeroU32, time::Duration};

    use meticulous::OptionExt as _;
    use nervix_models::Statement;
    use rstest::rstest;

    use super::*;
    use crate::statement::{parse_statement, suggest_statement};

    fn count(count: u32) -> SyncReplicas {
        SyncReplicas::Count(NonZeroU32::new(count).assured("the test counts at least one"))
    }

    fn suggest(input: &str) -> Vec<String> {
        suggest_statement(input, input.len())
    }

    #[rstest]
    #[case::owner("SYNC DURABLE TO OWNER;", SyncLevel::Durable(SyncTarget::Owner), None)]
    #[case::durable_count(
        "SYNC DURABLE TO 2 REPLICAS;",
        SyncLevel::Durable(SyncTarget::Replicas(count(2))),
        None
    )]
    #[case::durable_all(
        "SYNC DURABLE TO ALL REPLICAS;",
        SyncLevel::Durable(SyncTarget::Replicas(SyncReplicas::All)),
        None
    )]
    #[case::memory_count("SYNC IN MEMORY TO 1 REPLICAS;", SyncLevel::InMemory(count(1)), None)]
    #[case::memory_all(
        "SYNC IN MEMORY TO ALL REPLICAS;",
        SyncLevel::InMemory(SyncReplicas::All),
        None
    )]
    #[case::limit(
        "SYNC DURABLE TO OWNER CANCEL AFTER 30s;",
        SyncLevel::Durable(SyncTarget::Owner),
        Some(Duration::from_secs(30))
    )]
    #[case::limit_at_once(
        "SYNC IN MEMORY TO ALL REPLICAS CANCEL AFTER 0s;",
        SyncLevel::InMemory(SyncReplicas::All),
        Some(Duration::ZERO)
    )]
    fn parses_every_level_and_keeps_its_canonical_text(
        #[case] source: &str,
        #[case] level: SyncLevel,
        #[case] cancel_after: Option<Duration>,
    ) {
        let expected = Statement::SyncDomain(SyncDomain {
            level,
            cancel_after,
        });
        let parsed = parse_statement(source).expect("the statement parses");
        assert_eq!(parsed, expected);
        assert_eq!(
            parsed
                .to_canonical_plexus()
                .expect("a SYNC has canonical text"),
            source
        );
        let lowercase = source.to_ascii_lowercase();
        assert_eq!(
            parse_statement(lowercase.trim_end_matches(';')).expect("keywords ignore case"),
            expected
        );
    }

    #[rstest]
    #[case::nothing_asked("SYNC;")]
    #[case::no_target("SYNC DURABLE;")]
    #[case::no_target_in_memory("SYNC IN MEMORY;")]
    #[case::no_level("SYNC TO OWNER;")]
    #[case::unfinished_target("SYNC DURABLE TO;")]
    #[case::owner_memory("SYNC IN MEMORY TO OWNER;")]
    #[case::zero_replicas("SYNC DURABLE TO 0 REPLICAS;")]
    #[case::zero_replicas_in_memory("SYNC IN MEMORY TO 0 REPLICAS;")]
    #[case::negative_replicas("SYNC DURABLE TO -1 REPLICAS;")]
    #[case::count_without_replicas("SYNC DURABLE TO 1;")]
    #[case::all_without_replicas("SYNC DURABLE TO ALL;")]
    #[case::enforce("SYNC DURABLE TO OWNER ENFORCE AFTER 5s;")]
    #[case::limit_without_duration("SYNC DURABLE TO OWNER CANCEL AFTER;")]
    #[case::named_domain("SYNC orders DURABLE TO OWNER;")]
    #[case::one_node("SYNC DURABLE TO OWNER ON NODE node_1;")]
    #[case::filter("SYNC DURABLE TO OWNER WHERE tenant = 'acme';")]
    #[case::two_levels("SYNC DURABLE IN MEMORY TO 1 REPLICAS;")]
    fn refuses_what_is_not_a_whole_request(#[case] source: &str) {
        assert!(
            parse_statement(source).is_err(),
            "'{source}' must be refused"
        );
    }

    #[rstest]
    #[case::owner_memory(
        "SYNC IN MEMORY TO OWNER;",
        "expected ALL REPLICAS | replica_count, found OWNER"
    )]
    #[case::unknown_word(
        "SYNC DURABLE TO node_1;",
        "expected OWNER | ALL REPLICAS | replica_count, found node_1"
    )]
    #[case::fraction("SYNC DURABLE TO 1.5 REPLICAS;", "invalid integer '1.5'")]
    fn a_target_that_does_not_exist_is_refused_beside_the_ones_that_do(
        #[case] source: &str,
        #[case] diagnostic: &str,
    ) {
        let refused = parse_statement(source)
            .expect_err("the text names no target of the level")
            .to_string();
        assert!(refused.contains(diagnostic), "{refused}");
    }

    #[test]
    fn a_count_of_zero_says_what_to_write_instead() {
        let refused = parse_statement("SYNC DURABLE TO 0 REPLICAS;")
            .expect_err("no replica is not a count")
            .to_string();
        assert!(
            refused.contains("SYNC counts at least 1 replica"),
            "{refused}"
        );
    }

    #[rstest]
    #[case::level("SYNC ", &["DURABLE", "IN MEMORY"])]
    #[case::durable_to("SYNC DURABLE ", &["TO"])]
    #[case::durable_target("SYNC DURABLE TO ", &["ALL REPLICAS", "OWNER", "replica_count"])]
    #[case::memory_to("SYNC IN MEMORY ", &["TO"])]
    #[case::memory_target("SYNC IN MEMORY TO ", &["ALL REPLICAS", "replica_count"])]
    #[case::count("SYNC DURABLE TO 1 ", &["REPLICAS"])]
    #[case::complete("SYNC DURABLE TO OWNER ", &[";", "CANCEL AFTER"])]
    #[case::limited("SYNC DURABLE TO OWNER CANCEL AFTER 5s ", &[";"])]
    fn completion_offers_each_missing_part(#[case] input: &str, #[case] expected: &[&str]) {
        assert_eq!(suggest(input), expected, "after {input:?}");
    }

    #[test]
    fn completion_offers_the_statement_itself() {
        assert!(suggest("SY").contains(&"SYNC".to_string()));
        assert!(suggest("").contains(&"SYNC".to_string()));
    }

    #[test]
    fn the_new_keywords_stay_ordinary_names() {
        parse_statement(
            "CREATE SCHEMA owner (sync STRING, durable BOOL, owner STRING, replicas I64);",
        )
        .expect("a keyword of SYNC still names a schema and its fields");
    }
}
