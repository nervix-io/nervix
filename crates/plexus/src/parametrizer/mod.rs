use std::num::NonZeroU64;

use chumsky::prelude::*;
use meticulous::OptionExt as _;
use nervix_models::{
    AlterParametrizer, AlterParametrizerOperation, CreateParametrizer, CreateStatement,
    ParametrizerPartitions,
};

use crate::{
    lexer::{Identifier, Token},
    parser_support::{
        LexedInput, ParseError, ParseFromSourceError, alter_op_separator, if_not_exists_clause,
        into_parse_error, kw, kw_phrase2, lex_input, nonzero_u16_value, nonzero_u64_value,
        parametrizer_definition_header, parametrizer_name, parametrizer_ref, suggest_from, tok,
    },
};

/// `MAX BRANCHES <n>`, the parametrizer's total of live branches, shared by CREATE and ALTER.
fn max_branches_count<'src>()
-> impl Parser<'src, &'src [Token], NonZeroU64, extra::Err<ParseError<'src>>> + Clone {
    kw_phrase2(Identifier::Max, Identifier::Branches).ignore_then(nonzero_u64_value(
        "max_branches",
        "MAX BRANCHES must be greater than 0",
    ))
}

fn max_branches<'src>()
-> impl Parser<'src, &'src [Token], NonZeroU64, extra::Err<ParseError<'src>>> + Clone {
    max_branches_count()
        .then_ignore(kw(Identifier::Evict))
        .then_ignore(kw(Identifier::Lru))
}

/// Direct counts and discovered or grouped external partitions, shared by CREATE and ALTER.
fn parametrizer_partitions<'src>()
-> impl Parser<'src, &'src [Token], ParametrizerPartitions, extra::Err<ParseError<'src>>> + Clone {
    let count = nonzero_u16_value("partition_count", "PARTITIONS must be greater than 0");
    kw(Identifier::Partitions).ignore_then(choice((
        kw(Identifier::Inherited).to(ParametrizerPartitions::Inherited),
        count
            .then(kw(Identifier::Inherited).or_not())
            .map(|(count, inherited)| {
                if inherited.is_some() {
                    ParametrizerPartitions::InheritedGrouped(count)
                } else {
                    ParametrizerPartitions::Direct(count)
                }
            }),
    )))
}

pub fn create_parametrizer_parser<'src>()
-> impl Parser<'src, &'src [Token], CreateStatement<CreateParametrizer>, extra::Err<ParseError<'src>>>
+ Clone {
    crate::labels::finish_creation({
        kw(Identifier::Create)
            .ignore_then(if_not_exists_clause())
            .then_ignore(kw(Identifier::Parametrizer))
            .then(parametrizer_name())
            .then(parametrizer_definition_header())
            .then(parametrizer_partitions().or_not())
            .then(max_branches())
            .map(
                |((((if_not_exists, name), (schema, ttl)), partitions), max_branches)| {
                    CreateStatement::new(
                        CreateParametrizer {
                            labels: Default::default(),
                            name,
                            schema,
                            ttl,
                            partitions: partitions.unwrap_or(ParametrizerPartitions::ONE),
                            max_branches,
                        },
                        if_not_exists,
                    )
                },
            )
    })
}

pub fn alter_parametrizer_parser<'src>()
-> impl Parser<'src, &'src [Token], AlterParametrizer, extra::Err<ParseError<'src>>> + Clone {
    let operation = kw(Identifier::Set)
        .ignore_then(choice((
            parametrizer_partitions()
                .map(|partitions| AlterParametrizerOperation::SetPartitions { partitions }),
            max_branches_count()
                .map(|max_branches| AlterParametrizerOperation::SetMaxBranches { max_branches }),
        )))
        .boxed();

    kw(Identifier::Alter)
        .ignore_then(kw(Identifier::Parametrizer))
        .ignore_then(parametrizer_ref())
        .then(
            operation
                .separated_by(alter_op_separator())
                .at_least(1)
                .collect::<Vec<_>>(),
        )
        .then_ignore(tok(Token::Semicolon).or_not())
        .map(|(parametrizer, operations)| AlterParametrizer {
            parametrizer,
            operations,
        })
}

pub fn parse_create_parametrizer_tokens(
    tokens: &[Token],
) -> Result<CreateStatement<CreateParametrizer>, Vec<ParseError<'_>>> {
    let out = create_parametrizer_parser()
        .then_ignore(end())
        .parse(tokens);
    if out.has_errors() {
        Err(out.into_errors())
    } else {
        Ok(out
            .into_output()
            .verified("has_errors returned false above, so this parse produced output"))
    }
}

pub fn parse_create_parametrizer(
    input: &str,
) -> error_stack::Result<CreateStatement<CreateParametrizer>, ParseFromSourceError> {
    let LexedInput {
        source,
        spanned_tokens,
        tokens,
    } = lex_input(input)?;
    parse_create_parametrizer_tokens(&tokens)
        .map_err(|errs| into_parse_error(source, &spanned_tokens, input.len(), errs))
}

pub fn parse_alter_parametrizer_tokens(
    tokens: &[Token],
) -> Result<AlterParametrizer, Vec<ParseError<'_>>> {
    let out = alter_parametrizer_parser().then_ignore(end()).parse(tokens);
    if out.has_errors() {
        Err(out.into_errors())
    } else {
        Ok(out
            .into_output()
            .verified("has_errors returned false above, so this parse produced output"))
    }
}

pub fn parse_alter_parametrizer(
    input: &str,
) -> error_stack::Result<AlterParametrizer, ParseFromSourceError> {
    let LexedInput {
        source,
        spanned_tokens,
        tokens,
    } = lex_input(input)?;
    parse_alter_parametrizer_tokens(&tokens)
        .map_err(|errs| into_parse_error(source, &spanned_tokens, input.len(), errs))
}

pub fn suggest_create_parametrizer(input: &str, cursor: usize) -> Vec<String> {
    suggest_from!(input, cursor, create_parametrizer_parser())
}

pub fn suggest_alter_parametrizer(input: &str, cursor: usize) -> Vec<String> {
    suggest_from!(input, cursor, alter_parametrizer_parser())
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU16;

    use nonzero_ext::nonzero;

    use super::*;
    use crate::lexer::lex;

    fn to_tokens(input: &str) -> Vec<Token> {
        lex(input)
            .expect("lexer should succeed")
            .into_iter()
            .map(|token| token.token)
            .collect()
    }

    #[test]
    fn parses_create_parametrizer_with_lru_eviction() {
        let input = "CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1000 \
                     EVICT LRU;";

        let parsed =
            parse_create_parametrizer_tokens(&to_tokens(input)).expect("parse should succeed");

        assert_eq!(parsed.name.as_str(), "by_tenant");
        assert_eq!(parsed.schema.as_str(), "tenant_branch");
        assert_eq!(parsed.ttl, "5m");
        assert_eq!(parsed.partitions, ParametrizerPartitions::ONE);
        assert_eq!(parsed.max_branches, nonzero!(1000u64));
    }

    #[test]
    fn rejects_a_parametrizer_without_a_maximum() {
        let input = "CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m;";
        let error = parse_create_parametrizer(input).expect_err("the maximum is required");
        assert!(format!("{error:#}").contains("MAX BRANCHES"), "{error:#}");
    }

    #[test]
    fn parses_inherited_partition_declarations_and_their_canonical_forms() {
        for (body, expected, canonical) in [
            ("inherited", ParametrizerPartitions::Inherited, "INHERITED"),
            (
                "4 inherited",
                ParametrizerPartitions::InheritedGrouped(nonzero!(4u16)),
                "4 INHERITED",
            ),
            (
                "65535 INHERITED",
                ParametrizerPartitions::InheritedGrouped(NonZeroU16::MAX),
                "65535 INHERITED",
            ),
        ] {
            let text = format!(
                "CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m PARTITIONS {body} MAX \
                 BRANCHES 10 EVICT LRU;"
            );
            let parsed =
                parse_create_parametrizer(&text).expect("the inherited declaration is valid");
            assert_eq!(parsed.partitions, expected);
            assert_eq!(
                parsed
                    .to_canonical_plexus()
                    .expect("the declaration renders"),
                format!(
                    "CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m PARTITIONS \
                     {canonical} MAX BRANCHES 10 EVICT LRU;"
                )
            );
        }
    }

    #[test]
    fn rejects_malformed_inherited_partition_declarations() {
        for body in [
            "0 INHERITED",
            "65536 INHERITED",
            "INHERITED 4",
            "4 INHERITED INHERITED",
        ] {
            let text = format!(
                "CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m PARTITIONS {body} MAX \
                 BRANCHES 10 EVICT LRU;"
            );
            assert!(parse_create_parametrizer(&text).is_err(), "{text}");
        }
    }

    #[test]
    fn parses_inherited_partition_alterations() {
        for (body, expected) in [
            ("inherited", ParametrizerPartitions::Inherited),
            (
                "4 inherited",
                ParametrizerPartitions::InheritedGrouped(nonzero!(4u16)),
            ),
        ] {
            let parsed = parse_alter_parametrizer(&format!(
                "ALTER PARAMETRIZER by_tenant SET PARTITIONS {body};"
            ))
            .expect("ALTER shares the complete partition declaration grammar");
            assert_eq!(parsed.requested_partitions(), Some(expected));
        }
    }

    #[test]
    fn parses_create_parametrizer_partitions_before_eviction() {
        let input = "CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m PARTITIONS 4 MAX \
                     BRANCHES 10 EVICT LRU;";

        let parsed =
            parse_create_parametrizer_tokens(&to_tokens(input)).expect("parse should succeed");

        assert_eq!(
            parsed.partitions,
            ParametrizerPartitions::Direct(nonzero!(4u16))
        );
        assert_eq!(parsed.max_branches, nonzero!(10u64));
    }

    #[test]
    fn parses_an_explicit_single_partition_as_the_default() {
        let input = "create parametrizer by_tenant schema tenant_branch ttl 5m partitions 1 max \
                     branches 1 evict lru;";

        let parsed =
            parse_create_parametrizer_tokens(&to_tokens(input)).expect("parse should succeed");

        assert_eq!(parsed.partitions, ParametrizerPartitions::ONE);
    }

    #[test]
    fn parses_the_largest_partition_count() {
        let input = format!(
            "CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m PARTITIONS {} MAX BRANCHES \
             {limit} EVICT LRU;",
            u16::MAX,
            limit = u64::MAX,
        );

        let parsed =
            parse_create_parametrizer_tokens(&to_tokens(&input)).expect("parse should succeed");

        assert_eq!(
            parsed.partitions,
            ParametrizerPartitions::Direct(NonZeroU16::MAX)
        );
        assert_eq!(parsed.max_branches, NonZeroU64::MAX);
    }

    #[test]
    fn rejects_zero_partitions() {
        let input = "CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m PARTITIONS 0 MAX \
                     BRANCHES 1 EVICT LRU;";

        let error = parse_create_parametrizer(input)
            .expect_err("a parametrizer has at least one partition");

        assert!(
            format!("{error:#}").contains("PARTITIONS must be greater than 0"),
            "the refusal names the bound: {error:#}"
        );
    }

    #[test]
    fn rejects_a_partition_count_beyond_the_u16_range() {
        let input = format!(
            "CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m PARTITIONS {} MAX BRANCHES \
             1 EVICT LRU;",
            u32::from(u16::MAX) + 1
        );

        let error = parse_create_parametrizer(&input)
            .expect_err("a partition count is bounded by its 16-bit Model");

        assert!(
            format!("{error:#}").contains("expected 0 through 65535"),
            "the refusal names the range: {error:#}"
        );
    }

    #[test]
    fn rejects_partitions_after_eviction() {
        let input = "CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 10 \
                     EVICT LRU PARTITIONS 4;";

        parse_create_parametrizer_tokens(&to_tokens(input))
            .expect_err("the partition count precedes the eviction clause");
    }

    #[test]
    fn rejects_partitions_without_a_count() {
        let input = "CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m PARTITIONS MAX \
                     BRANCHES 1 EVICT LRU;";

        parse_create_parametrizer_tokens(&to_tokens(input))
            .expect_err("PARTITIONS needs its count");
    }

    #[test]
    fn rejects_values_block() {
        let input = "CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch VALUES { tenant = \
                     notifications.tenant } TTL 5m MAX BRANCHES 1 EVICT LRU;";

        parse_create_parametrizer_tokens(&to_tokens(input))
            .expect_err("VALUES belongs to initiators");
    }

    #[test]
    fn rejects_lru_without_max_branches() {
        let input = "CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m EVICT LRU;";

        parse_create_parametrizer_tokens(&to_tokens(input)).expect_err("MAX BRANCHES is required");
    }

    #[test]
    fn rejects_max_branches_without_a_count() {
        let input =
            "CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES EVICT LRU;";

        parse_create_parametrizer_tokens(&to_tokens(input))
            .expect_err("MAX BRANCHES requires a positive count");
    }

    #[test]
    fn rejects_zero_max_branches() {
        let input =
            "CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 0 EVICT LRU;";

        let error = parse_create_parametrizer(input).expect_err("zero cannot bound live branches");
        assert!(format!("{error:#}").contains("MAX BRANCHES must be greater than 0"));
    }

    #[test]
    fn suggests_schema_after_parametrizer_name() {
        let input = "CREATE PARAMETRIZER by_tenant ";
        let suggestions = suggest_create_parametrizer(input, input.len());
        assert!(suggestions.contains(&"SCHEMA".to_string()));
    }

    #[test]
    fn suggests_evict_after_max_branches() {
        let input = "CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m MAX BRANCHES 1000 ";
        let suggestions = suggest_create_parametrizer(input, input.len());
        assert!(suggestions.contains(&"EVICT".to_string()));
    }

    #[test]
    fn suggests_the_partition_count_after_partitions() {
        let input = "CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m PARTITIONS ";
        let suggestions = suggest_create_parametrizer(input, input.len());
        assert!(suggestions.contains(&"partition_count".to_string()));
        assert!(suggestions.contains(&"INHERITED".to_string()));
    }

    #[test]
    fn suggests_inherited_after_a_count_and_keeps_the_completed_clause_closed() {
        for prefix in [
            "CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m PARTITIONS 4 I",
            "ALTER PARAMETRIZER by_tenant SET PARTITIONS 4 I",
        ] {
            let suggestions = if prefix.starts_with("CREATE") {
                suggest_create_parametrizer(prefix, prefix.len())
            } else {
                suggest_alter_parametrizer(prefix, prefix.len())
            };
            assert!(
                suggestions.contains(&"INHERITED".to_string()),
                "{suggestions:?}"
            );
        }
        let complete =
            "CREATE PARAMETRIZER by_tenant SCHEMA tenant_branch TTL 5m PARTITIONS INHERITED ";
        let suggestions = suggest_create_parametrizer(complete, complete.len());
        assert!(suggestions.contains(&"MAX BRANCHES".to_string()));
        assert!(!suggestions.contains(&"LABELS".to_string()));
        assert!(!suggestions.contains(&"partition_count".to_string()));
        assert!(!suggestions.contains(&"INHERITED".to_string()));
    }

    #[test]
    fn parses_alter_parametrizer_set_partitions() {
        let input = "ALTER PARAMETRIZER by_tenant SET PARTITIONS 8;";

        let parsed =
            parse_alter_parametrizer_tokens(&to_tokens(input)).expect("parse should succeed");

        assert_eq!(parsed.parametrizer.as_str(), "by_tenant");
        assert_eq!(
            parsed.operations,
            vec![AlterParametrizerOperation::SetPartitions {
                partitions: ParametrizerPartitions::Direct(nonzero!(8u16)),
            }]
        );
    }

    #[test]
    fn parses_alter_parametrizer_back_to_one_partition() {
        let input = "alter parametrizer by_tenant set partitions 1";

        let parsed =
            parse_alter_parametrizer_tokens(&to_tokens(input)).expect("parse should succeed");

        assert_eq!(
            parsed.operations,
            vec![AlterParametrizerOperation::SetPartitions {
                partitions: ParametrizerPartitions::ONE,
            }]
        );
    }

    #[test]
    fn rejects_alter_parametrizer_without_an_operation() {
        parse_alter_parametrizer_tokens(&to_tokens("ALTER PARAMETRIZER by_tenant;"))
            .expect_err("an alteration names at least one operation");
    }

    #[test]
    fn rejects_alter_parametrizer_set_zero_partitions() {
        let error = parse_alter_parametrizer("ALTER PARAMETRIZER by_tenant SET PARTITIONS 0;")
            .expect_err("a parametrizer has at least one partition");

        assert!(
            format!("{error:#}").contains("PARTITIONS must be greater than 0"),
            "the refusal names the bound: {error:#}"
        );
    }

    #[test]
    fn parses_alter_parametrizer_set_max_branches() {
        let input = "ALTER PARAMETRIZER by_tenant SET MAX BRANCHES 200;";

        let parsed =
            parse_alter_parametrizer_tokens(&to_tokens(input)).expect("parse should succeed");

        assert_eq!(parsed.parametrizer.as_str(), "by_tenant");
        assert_eq!(
            parsed.operations,
            vec![AlterParametrizerOperation::SetMaxBranches {
                max_branches: nonzero!(200u64),
            }]
        );
        assert_eq!(parsed.requested_partitions(), None);
        assert_eq!(
            parsed
                .to_canonical_plexus()
                .expect("an alteration renders its canonical text"),
            "ALTER PARAMETRIZER by_tenant SET MAX BRANCHES 200;"
        );
    }

    #[test]
    fn parses_a_partition_count_and_a_maximum_in_one_alteration() {
        let input = "alter parametrizer by_tenant set partitions 4, set max branches 8";

        let parsed =
            parse_alter_parametrizer_tokens(&to_tokens(input)).expect("parse should succeed");

        assert_eq!(
            parsed.operations,
            vec![
                AlterParametrizerOperation::SetPartitions {
                    partitions: ParametrizerPartitions::Direct(nonzero!(4u16)),
                },
                AlterParametrizerOperation::SetMaxBranches {
                    max_branches: nonzero!(8u64),
                },
            ]
        );
        assert_eq!(
            parsed.requested_partitions(),
            Some(ParametrizerPartitions::Direct(nonzero!(4u16)))
        );
        let canonical = parsed
            .to_canonical_plexus()
            .expect("an alteration renders its canonical text");
        assert_eq!(
            canonical,
            "ALTER PARAMETRIZER by_tenant SET PARTITIONS 4, SET MAX BRANCHES 8;"
        );
        assert_eq!(
            parse_alter_parametrizer(&canonical).expect("the canonical text parses"),
            parsed
        );
    }

    #[test]
    fn rejects_alter_parametrizer_set_zero_max_branches() {
        let error = parse_alter_parametrizer("ALTER PARAMETRIZER by_tenant SET MAX BRANCHES 0;")
            .expect_err("a parametrizer holds at least one branch");

        assert!(
            format!("{error:#}").contains("MAX BRANCHES must be greater than 0"),
            "the refusal names the bound: {error:#}"
        );
    }

    #[test]
    fn rejects_alter_parametrizer_operations_it_does_not_offer() {
        parse_alter_parametrizer_tokens(&to_tokens("ALTER PARAMETRIZER by_tenant SET TTL 5m;"))
            .expect_err("ALTER PARAMETRIZER changes only the partition count and the maximum");
        parse_alter_parametrizer_tokens(&to_tokens(
            "ALTER PARAMETRIZER by_tenant SET MAX BRANCHES 8 EVICT LRU;",
        ))
        .expect_err("the eviction policy is the declaration's and is not altered");
    }

    #[test]
    fn suggests_set_after_the_altered_parametrizer() {
        let input = "ALTER PARAMETRIZER by_tenant ";
        let suggestions = suggest_alter_parametrizer(input, input.len());
        assert_eq!(suggestions, vec!["SET".to_string()]);
    }

    #[test]
    fn suggests_partitions_and_the_maximum_after_set() {
        let input = "ALTER PARAMETRIZER by_tenant SET ";
        let mut suggestions = suggest_alter_parametrizer(input, input.len());
        suggestions.sort();
        assert_eq!(
            suggestions,
            vec!["MAX BRANCHES".to_string(), "PARTITIONS".to_string()]
        );
    }

    #[test]
    fn suggests_the_count_after_set_max_branches() {
        let input = "ALTER PARAMETRIZER by_tenant SET MAX BRANCHES ";
        let suggestions = suggest_alter_parametrizer(input, input.len());
        assert_eq!(suggestions, vec!["max_branches".to_string()]);
    }

    #[test]
    fn suggests_the_partition_count_after_set_partitions() {
        let input = "ALTER PARAMETRIZER by_tenant SET PARTITIONS ";
        let suggestions = suggest_alter_parametrizer(input, input.len());
        assert!(suggestions.contains(&"partition_count".to_string()));
        assert!(suggestions.contains(&"INHERITED".to_string()));
    }
}
