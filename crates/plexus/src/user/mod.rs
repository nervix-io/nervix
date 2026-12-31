//! Cluster user account creation, password protection, and read-only inspection grammars.
//!
//! Layer: language.
//! - **Owns.** `CREATE USER`, `SHOW USERS`, `SHOW CURRENT USER`, `DESCRIBE USER`, and
//!   `SHOW CREATE USER` statement grammars, completion head detection, and user password redaction.
//! - **Depends on.** Shared tokens, user-name parsers, inspection format parsers and vocabulary
//!   models.
//! - **Must not know.** Password hashing, consensus state, sessions or runtime execution.

#![cfg_attr(
    nervix_lint,
    nervix::layer(language, reason = "owns cluster user statement grammars")
)]

mod secret;

use chumsky::prelude::*;
use meticulous::OptionExt as _;
use nervix_models::{
    CreateStatement, CreateUser, DeleteUser, DescribeUser, EntityLabels, InspectionFormat,
    SetUserAccess, SetUserPassword, ShowCreateUser, ShowCurrentUser, ShowUsers, Statement,
    UserAccessStatus, UserDirectoryPageRequest,
};
pub use secret::{
    CompletionRedaction, REDACTED_USER_PASSWORD_MARKER, RedactedSource, SecretSourceProtection,
    classify_user_password_source, contains_user_password, redact_user_passwords,
    redact_user_passwords_for_completion, should_omit_from_history,
};

use crate::{
    labels::finish_creation,
    lexer::{Identifier, Token, Word},
    parser_support::{
        LexedInput, ParseError, ParseFromSourceError, if_not_exists_clause, inspection_format,
        into_parse_error, kw, kw_phrase2, kw_phrase3, lex_input, nonzero_u64_value, string_lit,
        tok, user_name, user_ref,
    },
};

#[derive(Clone, Copy, PartialEq, Eq)]
enum PasswordStatementKind {
    Create,
    Alter,
}

impl PasswordStatementKind {
    fn clause_prefix(self) -> Identifier {
        match self {
            Self::Create => Identifier::With,
            Self::Alter => Identifier::Set,
        }
    }
}

pub fn create_user_parser<'src>()
-> impl Parser<'src, &'src [Token], CreateStatement<CreateUser>, extra::Err<ParseError<'src>>> + Clone
{
    finish_creation(
        kw(Identifier::Create)
            .ignore_then(if_not_exists_clause())
            .then_ignore(kw(Identifier::User))
            .then(user_name())
            .then_ignore(kw(PasswordStatementKind::Create.clause_prefix()))
            .then_ignore(kw(Identifier::Password))
            .then(string_lit())
            .map(|((if_not_exists, name), password)| {
                let user = CreateUser {
                    name,
                    password,
                    labels: EntityLabels::default(),
                };
                CreateStatement::new(user, if_not_exists)
            }),
    )
}

#[derive(Clone)]
enum AlterUserAction {
    SetPassword(String),
    SetAccess(UserAccessStatus),
}

pub fn alter_user_parser<'src>()
-> impl Parser<'src, &'src [Token], Statement, extra::Err<ParseError<'src>>> + Clone {
    let action = choice((
        kw_phrase2(
            PasswordStatementKind::Alter.clause_prefix(),
            Identifier::Password,
        )
        .ignore_then(string_lit())
        .map(AlterUserAction::SetPassword),
        kw(Identifier::Disable).to(AlterUserAction::SetAccess(UserAccessStatus::Disabled)),
        kw(Identifier::Enable).to(AlterUserAction::SetAccess(UserAccessStatus::Enabled)),
    ));
    kw_phrase2(Identifier::Alter, Identifier::User)
        .ignore_then(user_ref())
        .then(action)
        .then_ignore(tok(Token::Semicolon).or_not())
        .map(|(name, action)| match action {
            AlterUserAction::SetPassword(password) => {
                Statement::SetUserPassword(SetUserPassword { name, password })
            }
            AlterUserAction::SetAccess(status) => {
                Statement::SetUserAccess(SetUserAccess { name, status })
            }
        })
}

pub fn delete_user_parser<'src>()
-> impl Parser<'src, &'src [Token], DeleteUser, extra::Err<ParseError<'src>>> + Clone {
    kw_phrase2(Identifier::Delete, Identifier::User)
        .ignore_then(user_ref())
        .then_ignore(tok(Token::Semicolon).or_not())
        .map(|name| DeleteUser { name })
}

fn optional_format<'src>()
-> impl Parser<'src, &'src [Token], InspectionFormat, extra::Err<ParseError<'src>>> + Clone {
    kw(Identifier::Format)
        .ignore_then(inspection_format())
        .or_not()
        .map(Option::unwrap_or_default)
}

pub fn show_users_parser<'src>()
-> impl Parser<'src, &'src [Token], ShowUsers, extra::Err<ParseError<'src>>> + Clone {
    let page = kw(Identifier::Limit)
        .ignore_then(nonzero_u64_value("user_limit", "LIMIT must be positive"))
        .then(kw(Identifier::After).ignore_then(user_ref()).or_not())
        .map(|(limit, after)| UserDirectoryPageRequest { limit, after });
    kw_phrase2(Identifier::Show, Identifier::Users)
        .ignore_then(page.or_not())
        .then(optional_format())
        .then_ignore(tok(Token::Semicolon).or_not())
        .map(|(page, format)| ShowUsers { page, format })
}

pub fn show_current_user_parser<'src>()
-> impl Parser<'src, &'src [Token], ShowCurrentUser, extra::Err<ParseError<'src>>> + Clone {
    kw_phrase3(Identifier::Show, Identifier::Current, Identifier::User)
        .ignore_then(optional_format())
        .then_ignore(tok(Token::Semicolon).or_not())
        .map(|format| ShowCurrentUser { format })
}

pub fn describe_user_parser<'src>()
-> impl Parser<'src, &'src [Token], DescribeUser, extra::Err<ParseError<'src>>> + Clone {
    kw_phrase2(Identifier::Describe, Identifier::User)
        .ignore_then(user_ref())
        .then(optional_format())
        .then_ignore(tok(Token::Semicolon).or_not())
        .map(|(name, format)| DescribeUser { name, format })
}

pub fn show_create_user_parser<'src>()
-> impl Parser<'src, &'src [Token], ShowCreateUser, extra::Err<ParseError<'src>>> + Clone {
    kw_phrase3(Identifier::Show, Identifier::Create, Identifier::User)
        .ignore_then(user_ref())
        .then(optional_format())
        .then_ignore(tok(Token::Semicolon).or_not())
        .map(|(name, format)| ShowCreateUser { name, format })
}

/// Whether `tokens` begin a cluster-user read statement that accepts optional trailing clauses
/// (`LIMIT`/`AFTER`/`FORMAT`), so the completion probe exposes those clauses from the composed
/// grammar.
pub(crate) fn has_inspection_head(tokens: &[Token]) -> bool {
    matches!(
        tokens,
        [
            Token::Word(Word::KnownWord {
                iden: Identifier::Show,
                ..
            }),
            Token::Word(Word::KnownWord {
                iden: Identifier::Users,
                ..
            }),
            ..
        ] | [
            Token::Word(Word::KnownWord {
                iden: Identifier::Show,
                ..
            }),
            Token::Word(Word::KnownWord {
                iden: Identifier::Current,
                ..
            }),
            Token::Word(Word::KnownWord {
                iden: Identifier::User,
                ..
            }),
            ..
        ] | [
            Token::Word(Word::KnownWord {
                iden: Identifier::Describe,
                ..
            }),
            Token::Word(Word::KnownWord {
                iden: Identifier::User,
                ..
            }),
            ..
        ] | [
            Token::Word(Word::KnownWord {
                iden: Identifier::Show,
                ..
            }),
            Token::Word(Word::KnownWord {
                iden: Identifier::Create,
                ..
            }),
            Token::Word(Word::KnownWord {
                iden: Identifier::User,
                ..
            }),
            ..
        ]
    )
}

pub fn parse_create_user(
    input: &str,
) -> error_stack::Result<CreateStatement<CreateUser>, ParseFromSourceError> {
    let LexedInput {
        source,
        spanned_tokens,
        tokens,
    } = lex_input(input)?;
    let out = create_user_parser()
        .then_ignore(end())
        .parse(tokens.as_slice());
    if out.has_errors() {
        Err(into_parse_error(
            source,
            &spanned_tokens,
            input.len(),
            out.into_errors(),
        ))
    } else {
        Ok(out
            .into_output()
            .verified("has_errors returned false above, so this parse produced output"))
    }
}

#[cfg(test)]
mod tests {
    use meticulous::ResultExt as _;
    use nervix_models::{InspectionFormat, SemanticReference, Statement};

    use super::{REDACTED_USER_PASSWORD_MARKER, parse_create_user};
    use crate::{
        client_statement::{CompletionExpectation, suggest_client_expectations},
        statement::{parse_statement, suggest_statement},
    };

    #[test]
    fn parses_create_user_with_password() {
        let create = parse_create_user("CREATE USER my_username WITH PASSWORD 'secret';")
            .expect("CREATE USER should parse");

        assert_eq!(create.name.as_str(), "my_username");
        assert_eq!(create.password, "secret");
    }

    #[test]
    fn password_change_and_access_control_share_alter_user_grammar_and_completion() {
        let change = parse_statement("ALTER USER sam SET PASSWORD 'sample-password';")
            .assured("the new password command is part of the top-level grammar");
        let Statement::SetUserPassword(change) = change else {
            panic!("ALTER USER SET PASSWORD must lower to a password change");
        };
        assert_eq!(change.name.as_str(), "sam");
        assert_eq!(change.password, "sample-password");

        let disable = parse_statement("ALTER USER Sam DISABLE;")
            .assured("ALTER USER DISABLE is part of the top-level grammar");
        let Statement::SetUserAccess(disable) = disable else {
            panic!("ALTER USER DISABLE must lower to SetUserAccess");
        };
        assert_eq!(disable.name.as_str(), "sam");
        assert_eq!(disable.status, nervix_models::UserAccessStatus::Disabled);

        let enable = parse_statement("ALTER USER SAM ENABLE;")
            .assured("ALTER USER ENABLE is part of the top-level grammar");
        let Statement::SetUserAccess(enable) = enable else {
            panic!("ALTER USER ENABLE must lower to SetUserAccess");
        };
        assert_eq!(enable.name.as_str(), "sam");
        assert_eq!(enable.status, nervix_models::UserAccessStatus::Enabled);

        for invalid in [
            "ALTER USER sam WITH PASSWORD 'sample-password';",
            "ALTER USER sam SET PASSWORD sample_password;",
            "ALTER USER sam DISABLE EXTRA;",
            "ALTER USER sam ENABLE 'unused';",
            "ALTER USER DISABLE;",
            "ALTER USER sam;",
        ] {
            assert!(
                parse_statement(invalid).is_err(),
                "{invalid} must be rejected"
            );
        }

        let after_alter_user = "ALTER USER ";
        let user_expectations =
            suggest_client_expectations(after_alter_user, after_alter_user.len());
        assert!(
            user_expectations.contains(&CompletionExpectation::Semantic(SemanticReference::User)),
            "ALTER USER should expect SemanticReference::User, got {user_expectations:?}"
        );

        let incomplete = "ALTER USER sam ";
        let suggestions = suggest_statement(incomplete, incomplete.len());
        assert!(suggestions.contains(&"SET PASSWORD".to_string()));
        assert!(suggestions.contains(&"DISABLE".to_string()));
        assert!(suggestions.contains(&"ENABLE".to_string()));
    }

    #[test]
    fn delete_user_parses_and_completes_without_leaking_state_delete() {
        let deleted = parse_statement("DELETE USER Sam;")
            .assured("DELETE USER is part of the top-level grammar");
        let Statement::DeleteUser(deleted) = deleted else {
            panic!("DELETE USER must lower to DeleteUser");
        };
        assert_eq!(deleted.name.as_str(), "sam");

        for invalid in [
            "DELETE USER;",
            "DELETE USER sam EXTRA;",
            "DELETE USER sam 'unused';",
            "DELETE USER sam WHERE x = 1;",
        ] {
            assert!(
                parse_statement(invalid).is_err(),
                "{invalid} must be rejected"
            );
        }

        let after_delete = "DELETE ";
        let delete_suggestions = suggest_statement(after_delete, after_delete.len());
        assert!(
            delete_suggestions.contains(&"USER".to_string()),
            "DELETE should suggest USER, got {delete_suggestions:?}"
        );

        let after_delete_user = "DELETE USER ";
        let user_expectations =
            suggest_client_expectations(after_delete_user, after_delete_user.len());
        assert!(
            user_expectations.contains(&CompletionExpectation::Semantic(SemanticReference::User)),
            "DELETE USER should expect SemanticReference::User, got {user_expectations:?}"
        );
    }

    #[test]
    fn create_user_participates_in_top_level_parser() {
        let statement =
            parse_statement("CREATE USER app WITH PASSWORD 'pw';").expect("statement should parse");

        let Statement::CreateUser(create) = statement else {
            panic!("expected CREATE USER statement");
        };
        assert_eq!(create.name.as_str(), "app");
    }

    #[test]
    fn create_user_rejects_missing_password_literal() {
        let err = parse_create_user("CREATE USER app WITH PASSWORD;")
            .expect_err("password literal is required");
        let diagnostics = match err.current_context() {
            crate::parser_support::ParseFromSourceError::Parse { diagnostics, .. } => diagnostics,
            crate::parser_support::ParseFromSourceError::Lex { .. } => {
                panic!("expected parse diagnostics")
            }
        };
        assert!(
            diagnostics
                .iter()
                .any(|diagnostic| diagnostic.message.contains("string_literal")),
            "expected string_literal diagnostic, got {diagnostics:?}"
        );
    }

    #[test]
    fn create_user_completion_suggests_password_keyword() {
        assert!(
            suggest_statement("CREATE USER app WITH ", "CREATE USER app WITH ".len())
                .contains(&"PASSWORD".to_string())
        );
    }

    #[test]
    fn parses_user_inspection_statements_with_default_and_explicit_formats() {
        let show_users = parse_statement("SHOW USERS;").expect("SHOW USERS parses");
        let Statement::ShowUsers(show) = show_users else {
            panic!("expected ShowUsers");
        };
        assert_eq!(show.page, None);
        assert_eq!(show.format, InspectionFormat::Text);

        let paged = parse_statement("SHOW USERS LIMIT 25 AFTER Sam FORMAT JSON;")
            .expect("paged SHOW USERS parses");
        let Statement::ShowUsers(show) = paged else {
            panic!("expected ShowUsers");
        };
        let page = show.page.expect("page clause");
        assert_eq!(page.limit.get(), 25);
        assert_eq!(page.after.expect("after name").as_str(), "sam");
        assert_eq!(show.format, InspectionFormat::Json);

        let current =
            parse_statement("SHOW CURRENT USER FORMAT JSON;").expect("SHOW CURRENT USER parses");
        let Statement::ShowCurrentUser(show) = current else {
            panic!("expected ShowCurrentUser");
        };
        assert_eq!(show.format, InspectionFormat::Json);

        let described = parse_statement("DESCRIBE USER Sam;").expect("DESCRIBE USER parses");
        let Statement::DescribeUser(describe) = described else {
            panic!("expected DescribeUser");
        };
        assert_eq!(describe.name.as_str(), "sam");
        assert_eq!(describe.format, InspectionFormat::Text);

        let show_create =
            parse_statement("SHOW CREATE USER SAM FORMAT JSON;").expect("SHOW CREATE USER parses");
        let Statement::ShowCreateUser(show) = show_create else {
            panic!("expected ShowCreateUser");
        };
        assert_eq!(show.name.as_str(), "sam");
        assert_eq!(show.format, InspectionFormat::Json);
    }

    #[test]
    fn rejects_invalid_user_inspection_forms() {
        for invalid in [
            "SHOW USERS LIMIT 0;",
            "SHOW USERS AFTER sam;",
            "SHOW USERS LIMIT -1;",
            "SHOW USERS FORMAT YAML;",
            "SHOW CURRENT USER sam;",
            "DESCRIBE USER;",
            "DESCRIBE USER sam LIMIT 1;",
            "SHOW CREATE USER;",
            "SHOW CREATE USER sam WITH PASSWORD <redacted>;",
            "CREATE USER sam WITH PASSWORD <redacted>;",
        ] {
            assert!(
                parse_statement(invalid).is_err(),
                "{invalid} must be rejected by the composed grammar"
            );
        }
    }

    #[test]
    fn user_inspection_completion_derives_phrases_clauses_and_user_references() {
        let after_show = suggest_statement("SHOW ", "SHOW ".len());
        assert!(after_show.contains(&"USERS".to_string()), "{after_show:?}");
        assert!(
            after_show.contains(&"CURRENT".to_string()),
            "{after_show:?}"
        );

        let after_show_users = suggest_statement("SHOW USERS ", "SHOW USERS ".len());
        assert!(
            after_show_users.contains(&"LIMIT".to_string()),
            "{after_show_users:?}"
        );
        assert!(
            after_show_users.contains(&"FORMAT".to_string()),
            "{after_show_users:?}"
        );

        let after_limit = suggest_statement("SHOW USERS LIMIT 5 ", "SHOW USERS LIMIT 5 ".len());
        assert!(
            after_limit.contains(&"AFTER".to_string()),
            "{after_limit:?}"
        );
        assert!(
            after_limit.contains(&"FORMAT".to_string()),
            "{after_limit:?}"
        );

        for input in [
            "DESCRIBE USER ",
            "SHOW CREATE USER ",
            "SHOW USERS LIMIT 5 AFTER ",
            "SHOW LABELS ON USER ",
            "SET LABELS ON USER ",
        ] {
            let expectations = suggest_client_expectations(input, input.len());
            assert!(
                expectations.contains(&CompletionExpectation::Semantic(SemanticReference::User)),
                "{input} should expect SemanticReference::User, got {expectations:?}"
            );
        }

        let after_create_user = suggest_client_expectations("CREATE USER ", "CREATE USER ".len());
        assert!(
            !after_create_user.contains(&CompletionExpectation::Semantic(SemanticReference::User)),
            "CREATE USER introduces a new name rather than an existing reference: \
             {after_create_user:?}"
        );
    }

    #[test]
    fn parse_and_lex_errors_on_user_passwords_never_echo_secret_in_text_message_or_debug() {
        let parse_err =
            parse_statement("CREATE USER app WITH PASSWORD 'secret-parse-leak-77' EXTRA;")
                .expect_err("unexpected trailing token must fail");
        let debug = format!("{parse_err:?}");
        let display = format!("{parse_err:#}");
        assert!(!debug.contains("secret-parse-leak-77"));
        assert!(!display.contains("secret-parse-leak-77"));

        let lex_err = parse_statement("CREATE USER app WITH PASSWORD 'secret-lex-leak-88")
            .expect_err("unterminated password must fail");
        let lex_debug = format!("{lex_err:?}");
        let lex_display = format!("{lex_err:#}");
        assert!(!lex_debug.contains("secret-lex-leak-88"));
        assert!(!lex_display.contains("secret-lex-leak-88"));

        let label_err = parse_statement(
            "CREATE USER app WITH PASSWORD 'secret-label-leak-99' LABELS { bad = };",
        )
        .expect_err("malformed labels must fail");
        let label_debug = format!("{label_err:?}");
        assert!(!label_debug.contains("secret-label-leak-99"));
        assert!(
            label_err
                .current_context()
                .source_text()
                .contains(REDACTED_USER_PASSWORD_MARKER)
        );
    }
}
