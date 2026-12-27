mod secret;

use chumsky::prelude::*;
use meticulous::OptionExt as _;
use nervix_models::{CreateStatement, CreateUser, EntityLabels, SetUserPassword};
pub use secret::{
    CompletionRedaction, REDACTED_USER_PASSWORD_MARKER, RedactedSource, SecretSourceProtection,
    classify_user_password_source, contains_user_password, redact_user_passwords,
    redact_user_passwords_for_completion, should_omit_from_history,
};

use crate::{
    labels::finish_creation,
    lexer::{Identifier, Token},
    parser_support::{
        LexedInput, ParseError, ParseFromSourceError, if_not_exists_clause, into_parse_error, kw,
        kw_phrase2, lex_input, string_lit, tok, user_name,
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

pub fn set_user_password_parser<'src>()
-> impl Parser<'src, &'src [Token], SetUserPassword, extra::Err<ParseError<'src>>> + Clone {
    kw_phrase2(Identifier::Alter, Identifier::User)
        .ignore_then(user_name())
        .then_ignore(kw_phrase2(
            PasswordStatementKind::Alter.clause_prefix(),
            Identifier::Password,
        ))
        .then(string_lit())
        .then_ignore(tok(Token::Semicolon).or_not())
        .map(|(name, password)| SetUserPassword { name, password })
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
    use nervix_models::Statement;

    use super::{REDACTED_USER_PASSWORD_MARKER, parse_create_user};
    use crate::statement::{parse_statement, suggest_statement};

    #[test]
    fn parses_create_user_with_password() {
        let create = parse_create_user("CREATE USER my_username WITH PASSWORD 'secret';")
            .expect("CREATE USER should parse");

        assert_eq!(create.name.as_str(), "my_username");
        assert_eq!(create.password, "secret");
    }

    #[test]
    fn password_change_has_its_own_operation_and_completion() {
        let change = parse_statement("ALTER USER sam SET PASSWORD 'sample-password';")
            .assured("the new password command is part of the top-level grammar");
        let Statement::SetUserPassword(change) = change else {
            panic!("ALTER USER SET PASSWORD must lower to a password change");
        };
        assert_eq!(change.name.as_str(), "sam");
        assert_eq!(change.password, "sample-password");
        assert!(parse_statement("ALTER USER sam WITH PASSWORD 'sample-password';").is_err());
        assert!(parse_statement("ALTER USER sam SET PASSWORD sample_password;").is_err());
        let incomplete = "ALTER USER sam ";
        assert!(
            suggest_statement(incomplete, incomplete.len()).contains(&"SET PASSWORD".to_string())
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
