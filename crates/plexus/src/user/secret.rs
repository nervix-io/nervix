//! Grammar-driven detection and redaction of user password positions in Plexus source.
//!
//! Layer: language.
//! - **Owns.** Identifying user password positions from the shared Plexus lexer and user grammar,
//!   producing redacted source text with span remapping for diagnostics, completion, previews, and
//!   history filtering, and protecting the whole submission whenever a password boundary cannot be
//!   cleanly recovered.
//! - **Depends on.** The shared Plexus lexer tokens and spans.
//! - **Must not know.** CLI history files, terminal editors, session transports, password hashing,
//!   or stored user records.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        language,
        reason = "owns user password source protection in the language layer"
    )
)]

use std::ops::Range;

use meticulous::OptionExt as _;

use super::PasswordStatementKind;
use crate::lexer::{Identifier, LexPrefix, SpannedToken, Token, Word, lex_prefix};

/// Visible placeholder that replaces a redacted user password in diagnostics, previews, and
/// debug output. It is intentionally not a valid Plexus string literal so a masked rendering can
/// never execute as a password or act as a runnable retry.
pub const REDACTED_USER_PASSWORD_MARKER: &str = "<redacted>";

/// Valid string-literal placeholder substituted only inside transient completion queries when the
/// cursor lies outside every password literal, so completion can continue after the password
/// without transmitting the real secret.
const COMPLETION_PASSWORD_PLACEHOLDER: &str = "'<redacted>'";

/// How Plexus source must be protected because of user password positions.
#[derive(Debug, Clone, PartialEq, Eq)]
pub enum SecretSourceProtection {
    /// No user password position appears in the source.
    Clean,
    /// Every password literal has an exact recovered byte range in the source.
    RedactSpans(Vec<Range<usize>>),
    /// A password position was entered whose boundary cannot be cleanly recovered (for example an
    /// unfinished quote, an escaped-quote spill, an unquoted password, or a malformed clause).
    /// Callers must protect the entire submission rather than exposing partial text.
    ProtectWholeSubmission,
}

impl SecretSourceProtection {
    /// Whether the source contains no user password position.
    #[must_use]
    pub fn is_clean(&self) -> bool {
        matches!(self, Self::Clean)
    }
}

#[derive(Debug, Clone, PartialEq, Eq)]
struct SpanReplacement {
    original: Range<usize>,
    redacted: Range<usize>,
}

/// Source text with every user password position protected, plus exact byte-span mapping between
/// the original source and the redacted projection.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct RedactedSource {
    text: String,
    whole_submission_redacted: bool,
    replacements: Vec<SpanReplacement>,
}

impl RedactedSource {
    /// The protected text safe for display, diagnostics, or debug formatting.
    #[must_use]
    pub fn text(&self) -> &str {
        &self.text
    }

    /// Whether the entire submission had to be redacted because a password boundary could not be
    /// cleanly recovered.
    #[must_use]
    pub fn whole_submission_redacted(&self) -> bool {
        self.whole_submission_redacted
    }

    /// Whether any part of the submission was redacted.
    #[must_use]
    pub fn is_redacted(&self) -> bool {
        self.whole_submission_redacted || !self.replacements.is_empty()
    }

    /// Whether `original` overlaps any protected password region.
    #[must_use]
    pub fn overlaps_secret(&self, original: &Range<usize>) -> bool {
        if self.whole_submission_redacted {
            return true;
        }
        for replacement in &self.replacements {
            if ranges_overlap(original, &replacement.original) {
                return true;
            }
        }
        false
    }

    /// Maps an original-source byte range into `self.text()`. Returns `None` when the whole
    /// submission is redacted so callers render the diagnostic message without a source excerpt.
    #[must_use]
    pub fn map_span(&self, original: Range<usize>) -> Option<Range<usize>> {
        if self.whole_submission_redacted {
            return None;
        }
        if self.replacements.is_empty() {
            return Some(original);
        }
        for replacement in &self.replacements {
            if ranges_overlap(&original, &replacement.original) {
                return Some(replacement.redacted.clone());
            }
        }
        let start = map_offset_forward(original.start, &self.replacements)?;
        let end = map_offset_forward(original.end, &self.replacements)?;
        if start <= end && self.text.is_char_boundary(start) && self.text.is_char_boundary(end) {
            Some(start..end)
        } else {
            None
        }
    }
}

/// Redacted completion input safe to send to a server, with bidirectional edit-span mapping.
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct CompletionRedaction {
    input: String,
    cursor: usize,
    replacements: Vec<SpanReplacement>,
}

impl CompletionRedaction {
    /// The redacted completion input text.
    #[must_use]
    pub fn input(&self) -> &str {
        &self.input
    }

    /// The UTF-8 byte cursor mapped into `self.input()`.
    #[must_use]
    pub fn cursor(&self) -> usize {
        self.cursor
    }

    /// Maps a completion edit span from `self.input()` back to the caller's original input buffer.
    /// Returns `None` if the edit touches a redacted password placeholder.
    #[must_use]
    pub fn map_edit_back(&self, redacted_edit: Range<usize>) -> Option<Range<usize>> {
        if self.replacements.is_empty() {
            return Some(redacted_edit);
        }
        for replacement in &self.replacements {
            if ranges_overlap(&redacted_edit, &replacement.redacted) {
                return None;
            }
        }
        let start = map_offset_backward(redacted_edit.start, &self.replacements)?;
        let end = map_offset_backward(redacted_edit.end, &self.replacements)?;
        (start <= end).then_some(start..end)
    }
}

/// Classifies whether `input` enters a user password position using the shared Plexus lexer and
/// user-command grammar rules.
///
#[must_use]
pub fn classify_user_password_source(input: &str) -> SecretSourceProtection {
    let LexPrefix {
        tokens,
        unlexed_from,
    } = lex_prefix(input);
    let statement_slices = split_statements(&tokens);
    let mut recovered_spans = Vec::new();
    let last_index = statement_slices.len().checked_sub(1);

    for (index, slice) in statement_slices.iter().enumerate() {
        let has_unlexed_tail = unlexed_from.is_some() && Some(index) == last_index;
        match classify_statement(slice, has_unlexed_tail) {
            StatementSecret::Clean => {}
            StatementSecret::RedactSpan(span) => recovered_spans.push(span),
            StatementSecret::ProtectWhole => return SecretSourceProtection::ProtectWholeSubmission,
        }
    }

    if recovered_spans.is_empty() {
        SecretSourceProtection::Clean
    } else {
        SecretSourceProtection::RedactSpans(recovered_spans)
    }
}

/// Whether `input` contains any user password position (recoverable or unrecoverable).
#[must_use]
pub fn contains_user_password(input: &str) -> bool {
    !classify_user_password_source(input).is_clean()
}

/// Whether a REPL line or buffered submission must be omitted from saved command history.
///
/// Omits every submission that contains a user password position as well as any unfinished
/// user-credential line that has already reached the `PASSWORD` keyword, so neither the password
/// nor a partial credential entry enters saved history, search, or hints.
#[must_use]
pub fn should_omit_from_history(input: &str) -> bool {
    if contains_user_password(input) {
        return true;
    }
    let LexPrefix { tokens, .. } = lex_prefix(input);
    for slice in split_statements(&tokens) {
        if password_statement_head(slice).is_some() && has_top_level_password_keyword(slice) {
            return true;
        }
    }
    false
}

/// Produces a redacted projection of `input` suitable for diagnostics, previews, and debug output.
#[must_use]
pub fn redact_user_passwords(input: &str) -> RedactedSource {
    match classify_user_password_source(input) {
        SecretSourceProtection::Clean => RedactedSource {
            text: input.to_string(),
            whole_submission_redacted: false,
            replacements: Vec::new(),
        },
        SecretSourceProtection::ProtectWholeSubmission => RedactedSource {
            text: REDACTED_USER_PASSWORD_MARKER.to_string(),
            whole_submission_redacted: true,
            replacements: Vec::new(),
        },
        SecretSourceProtection::RedactSpans(spans) => {
            apply_replacements(input, &spans, REDACTED_USER_PASSWORD_MARKER)
        }
    }
}

/// Redacts `input` for an autocomplete request at UTF-8 byte `cursor`.
///
/// Returns `None` when the password boundary cannot be recovered or when `cursor` lies inside a
/// password literal, signalling that the client must not transmit the input for completion.
#[must_use]
pub fn redact_user_passwords_for_completion(
    input: &str,
    cursor: usize,
) -> Option<CompletionRedaction> {
    let clamped_cursor = input.floor_char_boundary(cursor.min(input.len()));
    match classify_user_password_source(input) {
        SecretSourceProtection::Clean => Some(CompletionRedaction {
            input: input.to_string(),
            cursor: clamped_cursor,
            replacements: Vec::new(),
        }),
        SecretSourceProtection::ProtectWholeSubmission => None,
        SecretSourceProtection::RedactSpans(spans) => {
            for span in &spans {
                if clamped_cursor > span.start && clamped_cursor <= span.end {
                    return None;
                }
            }
            let replaced = apply_replacements(input, &spans, COMPLETION_PASSWORD_PLACEHOLDER);
            let mapped_cursor = map_offset_forward(clamped_cursor, &replaced.replacements)?;
            Some(CompletionRedaction {
                input: replaced.text,
                cursor: mapped_cursor,
                replacements: replaced.replacements,
            })
        }
    }
}

enum StatementSecret {
    Clean,
    RedactSpan(Range<usize>),
    ProtectWhole,
}

fn split_statements(tokens: &[SpannedToken]) -> Vec<&[SpannedToken]> {
    let mut statements = Vec::new();
    let mut start = 0usize;
    for (index, token) in tokens.iter().enumerate() {
        if token.token == Token::Semicolon {
            statements.push(&tokens[start..index]);
            start = index
                .checked_add(1)
                .verified("token index is strictly less than slice length");
        }
    }
    if start < tokens.len() || statements.is_empty() {
        statements.push(&tokens[start..]);
    }
    statements
}

fn classify_statement(tokens: &[SpannedToken], has_unlexed_tail: bool) -> StatementSecret {
    if let Some((kind, after_head)) = password_statement_head(tokens) {
        return classify_password_tail(kind, after_head, has_unlexed_tail);
    }
    if has_loose_password_clause(tokens) {
        return StatementSecret::ProtectWhole;
    }
    StatementSecret::Clean
}

/// Recognizes user credential statements and returns the tokens after `USER`.
fn password_statement_head(
    tokens: &[SpannedToken],
) -> Option<(PasswordStatementKind, &[SpannedToken])> {
    let (first, mut rest) = tokens.split_first()?;
    let kind = if first.token.is_keyword(Identifier::Create) {
        PasswordStatementKind::Create
    } else if first.token.is_keyword(Identifier::Alter) {
        PasswordStatementKind::Alter
    } else {
        return None;
    };
    if kind == PasswordStatementKind::Create
        && rest.len() >= 3
        && rest[0].token.is_keyword(Identifier::If)
        && rest[1].token.is_keyword(Identifier::Not)
        && rest[2].token.is_keyword(Identifier::Exists)
    {
        rest = &rest[3..];
    }
    let (user, tail) = rest.split_first()?;
    if user.token.is_keyword(Identifier::User) {
        Some((kind, tail))
    } else {
        None
    }
}

fn classify_password_tail(
    kind: PasswordStatementKind,
    after_user: &[SpannedToken],
    has_unlexed_tail: bool,
) -> StatementSecret {
    let Some((name_token, after_name)) = after_user.split_first() else {
        return if has_unlexed_tail {
            StatementSecret::ProtectWhole
        } else {
            StatementSecret::Clean
        };
    };
    if matches!(name_token.token, Token::StringLiteral(_)) {
        return StatementSecret::ProtectWhole;
    }
    let Some((first_clause, rest)) = after_name.split_first() else {
        return if has_unlexed_tail {
            StatementSecret::ProtectWhole
        } else {
            StatementSecret::Clean
        };
    };

    let prefix = kind.clause_prefix();
    if first_clause.token.is_keyword(prefix) {
        return classify_after_clause_prefix(kind, rest, has_unlexed_tail);
    }

    if kind == PasswordStatementKind::Alter
        && !has_unlexed_tail
        && (first_clause.token.is_keyword(Identifier::Disable)
            || first_clause.token.is_keyword(Identifier::Enable))
        && !has_top_level_password_keyword(rest)
        && !rest
            .iter()
            .any(|token| matches!(token.token, Token::StringLiteral(_)))
    {
        return StatementSecret::Clean;
    }

    // An unfinished clause keyword with nothing after it can be sent for completion.
    if !has_unlexed_tail
        && rest.is_empty()
        && (is_keyword_prefix(&first_clause.token, prefix.as_ref())
            || (kind == PasswordStatementKind::Alter
                && (is_keyword_prefix(&first_clause.token, Identifier::Disable.as_ref())
                    || is_keyword_prefix(&first_clause.token, Identifier::Enable.as_ref()))))
    {
        return StatementSecret::Clean;
    }

    // Any other form after `CREATE USER <name>` (such as `CREATE USER sam PASSWORD 'secret'`,
    // `CREATE USER sam PASSWRD 'secret'`, or an unlexed tail) may carry an unrecoverable password.
    StatementSecret::ProtectWhole
}

fn classify_after_clause_prefix(
    kind: PasswordStatementKind,
    after_prefix: &[SpannedToken],
    has_unlexed_tail: bool,
) -> StatementSecret {
    let Some((second, after_password)) = after_prefix.split_first() else {
        return if has_unlexed_tail {
            StatementSecret::ProtectWhole
        } else {
            StatementSecret::Clean
        };
    };

    if !second.token.is_keyword(Identifier::Password) {
        if !has_unlexed_tail
            && after_password.is_empty()
            && is_keyword_prefix(&second.token, "PASSWORD")
        {
            return StatementSecret::Clean;
        }
        return StatementSecret::ProtectWhole;
    }

    let Some((literal, trailing)) = after_password.split_first() else {
        return if has_unlexed_tail {
            StatementSecret::ProtectWhole
        } else {
            StatementSecret::Clean
        };
    };

    if has_unlexed_tail {
        return StatementSecret::ProtectWhole;
    }

    if !matches!(literal.token, Token::StringLiteral(_)) {
        return StatementSecret::ProtectWhole;
    }

    // Only an empty tail, a `LABELS ...` clause, or a whitespace-separated prefix of `LABELS`
    // being typed for completion can legitimately follow the password literal. Anything else (such
    // as a second string literal from a doubled quote `'a''b'`, or words from a backslash-escaped
    // quote) means the password boundary may have been broken.
    let trailing_safe = match trailing.first() {
        None => true,
        Some(next) if kind == PasswordStatementKind::Create => {
            (next.token.is_keyword(Identifier::Labels) && !has_top_level_password_keyword(trailing))
                || (trailing.len() == 1
                    && next.span.start > literal.span.end
                    && is_keyword_prefix(&next.token, "LABELS"))
        }
        Some(_) => false,
    };

    if trailing_safe {
        StatementSecret::RedactSpan(literal.span.into_range())
    } else {
        StatementSecret::ProtectWhole
    }
}

fn is_keyword_prefix(token: &Token, keyword: &str) -> bool {
    match token {
        Token::Word(Word::UnknownWord(raw)) => {
            !raw.is_empty()
                && raw.len() < keyword.len()
                && keyword.starts_with(&raw.to_ascii_uppercase())
        }
        Token::Word(Word::KnownWord { raw, .. }) => {
            !raw.is_empty()
                && raw.len() < keyword.len()
                && keyword.starts_with(&raw.to_ascii_uppercase())
        }
        _ => false,
    }
}

/// Detects top-level `WITH PASSWORD`, `SET PASSWORD`, or leading `PASSWORD` clauses outside
/// `{...}`, `[...]`, `(...)` blocks (and never matching `password = ...` assignments), so typos in
/// the statement head (e.g. `CREATE USRE sam WITH PASSWORD 'secret'`) or pasted password fragments
/// are still protected.
fn has_loose_password_clause(tokens: &[SpannedToken]) -> bool {
    let mut depth = 0usize;
    for (index, spanned) in tokens.iter().enumerate() {
        match spanned.token {
            Token::LBrace | Token::LBracket | Token::LParen => {
                depth = depth
                    .checked_add(1)
                    .verified("delimiter nesting depth cannot exceed token slice length");
            }
            Token::RBrace | Token::RBracket | Token::RParen => {
                if let Some(next_depth) = depth.checked_sub(1) {
                    depth = next_depth;
                }
            }
            _ if depth == 0 && spanned.token.is_keyword(Identifier::Password) => {
                let next_index = index
                    .checked_add(1)
                    .verified("token index is strictly less than slice length");
                let followed_by_eq = match tokens.get(next_index) {
                    Some(next) => next.token == Token::Eq,
                    None => false,
                };
                if followed_by_eq {
                    continue;
                }
                let Some(prev_index) = index.checked_sub(1) else {
                    return true;
                };
                let preceded_by_with_or_set = match tokens.get(prev_index) {
                    Some(prev) => {
                        prev.token.is_keyword(Identifier::With)
                            || prev.token.is_keyword(Identifier::Set)
                    }
                    None => false,
                };
                if preceded_by_with_or_set {
                    return true;
                }
            }
            _ => {}
        }
    }
    false
}

fn has_top_level_password_keyword(tokens: &[SpannedToken]) -> bool {
    let mut depth = 0usize;
    for spanned in tokens {
        match spanned.token {
            Token::LBrace | Token::LBracket | Token::LParen => {
                depth = depth
                    .checked_add(1)
                    .verified("delimiter nesting depth cannot exceed token slice length");
            }
            Token::RBrace | Token::RBracket | Token::RParen => {
                if let Some(next_depth) = depth.checked_sub(1) {
                    depth = next_depth;
                }
            }
            _ if depth == 0 && spanned.token.is_keyword(Identifier::Password) => return true,
            _ => {}
        }
    }
    false
}

fn apply_replacements(input: &str, spans: &[Range<usize>], placeholder: &str) -> RedactedSource {
    let mut out = String::with_capacity(input.len());
    let mut replacements = Vec::with_capacity(spans.len());
    let mut previous_end = 0usize;

    for span in spans {
        out.push_str(&input[previous_end..span.start]);
        let redacted_start = out.len();
        out.push_str(placeholder);
        let redacted_end = out.len();
        replacements.push(SpanReplacement {
            original: span.clone(),
            redacted: redacted_start..redacted_end,
        });
        previous_end = span.end;
    }
    out.push_str(&input[previous_end..]);

    RedactedSource {
        text: out,
        whole_submission_redacted: false,
        replacements,
    }
}

fn ranges_overlap(left: &Range<usize>, right: &Range<usize>) -> bool {
    if left.start == left.end {
        left.start >= right.start && left.start <= right.end
    } else if right.start == right.end {
        right.start >= left.start && right.start <= left.end
    } else {
        left.start < right.end && left.end > right.start
    }
}

fn map_offset_forward(original: usize, replacements: &[SpanReplacement]) -> Option<usize> {
    let mut mapped = original;
    for replacement in replacements {
        if replacement.original.end <= original {
            let orig_len = replacement
                .original
                .end
                .checked_sub(replacement.original.start)?;
            let red_len = replacement
                .redacted
                .end
                .checked_sub(replacement.redacted.start)?;
            mapped = mapped.checked_sub(orig_len)?.checked_add(red_len)?;
        }
    }
    Some(mapped)
}

fn map_offset_backward(redacted: usize, replacements: &[SpanReplacement]) -> Option<usize> {
    let mut mapped = redacted;
    for replacement in replacements {
        if replacement.redacted.end <= redacted {
            let orig_len = replacement
                .original
                .end
                .checked_sub(replacement.original.start)?;
            let red_len = replacement
                .redacted
                .end
                .checked_sub(replacement.redacted.start)?;
            mapped = mapped.checked_sub(red_len)?.checked_add(orig_len)?;
        }
    }
    Some(mapped)
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use super::*;
    use crate::statement::parse_statement;

    #[test]
    fn valid_create_user_redacts_only_password_span_and_maps_surrounding_spans() {
        let input =
            "CREATE USER sam WITH PASSWORD 'secret-passphrase-123' LABELS { team = 'ops' };";
        let redacted = redact_user_passwords(input);

        assert!(!redacted.whole_submission_redacted());
        assert_eq!(
            redacted.text(),
            "CREATE USER sam WITH PASSWORD <redacted> LABELS { team = 'ops' };"
        );
        assert!(!redacted.text().contains("secret-passphrase-123"));

        let labels_start = input.find("LABELS").expect("LABELS present");
        let mapped = redacted
            .map_span(labels_start..labels_start + "LABELS".len())
            .expect("span after password maps cleanly");
        assert_eq!(&redacted.text()[mapped], "LABELS");

        let pass_start = input.find("'secret").expect("password present");
        let mapped_pass = redacted
            .map_span(pass_start..pass_start + "'secret-passphrase-123'".len())
            .expect("password span maps to marker");
        assert_eq!(&redacted.text()[mapped_pass], REDACTED_USER_PASSWORD_MARKER);
    }

    #[test]
    fn dollar_quoted_and_multiline_passwords_are_redacted() {
        let input =
            "CREATE IF NOT EXISTS USER\n  sam\n  WITH PASSWORD $pw$line1\nline2-secret$pw$;";
        let redacted = redact_user_passwords(input);

        assert!(!redacted.whole_submission_redacted());
        assert!(!redacted.text().contains("line2-secret"));
        assert_eq!(
            redacted.text(),
            "CREATE IF NOT EXISTS USER\n  sam\n  WITH PASSWORD <redacted>;"
        );
    }

    #[test]
    fn unrecoverable_malformed_unfinished_and_escaped_inputs_protect_whole_submission() {
        let cases = [
            "CREATE USER sam WITH PASSWORD 'unclosed-secret",
            "CREATE USER sam WITH PASSWORD $pw$unclosed-dollar-secret",
            "CREATE USER sam WITH PASSWORD 'escaped\\'secret';",
            "CREATE USER sam WITH PASSWORD 'doubled''secret';",
            "CREATE USER sam WITH PASSWORD unquoted_secret;",
            "CREATE USER sam WITH PASSWORD 'secret-1' EXTRA;",
            "CREATE USER sam PASSWORD 'missing-with-secret';",
            "CREATE USER sam PASSWRD 'typo-keyword-secret';",
            "CREATE USRE sam WITH PASSWORD 'typo-head-secret';",
            "ALTER USER sam SET PASSWORD 'unclosed-change-secret",
            "ALTER USER sam SET PASSWORD 'changed''secret';",
            "ALTER USER sam SET PASSWORD 'secret-change' EXTRA;",
            "USE demo; CREATE USER sam WITH PASSWORD 'mixed-unclosed",
        ];

        for case in cases {
            let protection = classify_user_password_source(case);
            assert_eq!(
                protection,
                SecretSourceProtection::ProtectWholeSubmission,
                "case must protect whole submission: {case}"
            );
            let redacted = redact_user_passwords(case);
            assert!(redacted.whole_submission_redacted());
            assert_eq!(redacted.text(), REDACTED_USER_PASSWORD_MARKER);
            assert_eq!(redacted.map_span(0..4), None);
        }
    }

    #[test]
    fn password_changes_mask_the_literal_and_stay_out_of_history() {
        let query = "aLtEr USER sam SET PASSWORD $pw$new secret$pw$;";
        let redacted = redact_user_passwords(query);
        assert_eq!(redacted.text(), "aLtEr USER sam SET PASSWORD <redacted>;");
        assert!(should_omit_from_history(query));
        assert!(should_omit_from_history("ALTER USER sam SET PASSWORD "));
        assert!(parse_statement(redacted.text()).is_err());
        assert!(redact_user_passwords_for_completion(query, query.len() - 6).is_none());
    }

    #[test]
    fn non_secret_statements_and_client_config_passwords_remain_clean() {
        let clean_cases = [
            "LIST DOMAINS;",
            "CREATE SCHEMA accounts (password STRING);",
            "CREATE REDIS CLIENT cache CONFIG { password = 'redis-config' };",
            "SHOW LABELS ON USER sam;",
            "SET LABELS ON USER sam LABELS { team = 'ops' };",
            "CREATE USER sam",
            "CREATE USER sam W",
            "CREATE USER sam WITH ",
            "CREATE USER sam WITH P",
            "CREATE USER sam WITH PASSWORD ",
            "ALTER USER sam DISABLE;",
            "ALTER USER sam ENABLE;",
            "ALTER USER sam D",
            "ALTER USER sam EN",
        ];

        for case in clean_cases {
            assert_eq!(
                classify_user_password_source(case),
                SecretSourceProtection::Clean,
                "ordinary statement must stay clean: {case}"
            );
            assert_eq!(redact_user_passwords(case).text(), case);
            if !case.ends_with("PASSWORD ") {
                assert!(
                    !should_omit_from_history(case),
                    "non-secret statement should remain eligible for history: {case}"
                );
            }
        }
    }

    #[test]
    fn mixed_commands_keep_non_secret_diagnostic_locations() {
        let input = "USE demo; CREATE USER sam WITH PASSWORD 'secret-xyz-12345'; DROP BOGUS;";
        let redacted = redact_user_passwords(input);

        assert!(!redacted.whole_submission_redacted());
        assert!(!redacted.text().contains("secret-xyz-12345"));
        let bogus_start = input.find("BOGUS").expect("BOGUS present");
        let mapped = redacted
            .map_span(bogus_start..bogus_start + 5)
            .expect("BOGUS span maps");
        assert_eq!(&redacted.text()[mapped], "BOGUS");
    }

    #[test]
    fn completion_redaction_blocks_inside_password_and_maps_edits_after_password() {
        let inside = "CREATE USER sam WITH PASSWORD 'secret-12345'";
        let inside_cursor = inside.find("12345").expect("cursor inside password");
        assert!(redact_user_passwords_for_completion(inside, inside_cursor).is_none());

        let unclosed = "CREATE USER sam WITH PASSWORD 'secret-open";
        assert!(redact_user_passwords_for_completion(unclosed, unclosed.len()).is_none());

        let after = "CREATE USER sam WITH PASSWORD 'very-long-secret-password-999' LAB";
        let prepared =
            redact_user_passwords_for_completion(after, after.len()).expect("completion allowed");
        assert!(!prepared.input().contains("very-long-secret-password-999"));
        let lab_in_redacted = prepared.input().find("LAB").expect("LAB present");
        let mapped_back = prepared
            .map_edit_back(lab_in_redacted..lab_in_redacted + 3)
            .expect("edit maps back");
        assert_eq!(&after[mapped_back], "LAB");
    }

    #[test]
    fn redacted_rendering_cannot_parse_as_a_runnable_create_user() {
        let input = "CREATE USER sam WITH PASSWORD 'valid-secret-passphrase';";
        let redacted = redact_user_passwords(input);
        assert!(
            parse_statement(redacted.text()).is_err(),
            "redacted rendering must never parse as a runnable CREATE USER statement"
        );
    }

    #[test]
    fn bolero_user_password_redaction_never_leaks_and_maps_clean_spans() {
        bolero::check!()
            .with_type::<(u8, u8, String, bool)>()
            .for_each(|(form, quote_kind, raw_secret, with_trailing_bad)| {
                let secret: String = raw_secret
                    .chars()
                    .filter(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_'))
                    .take(40)
                    .collect();
                let marker = format!("secmark_{secret}_end");
                let literal = match quote_kind % 3 {
                    0 => format!("'{marker}'"),
                    1 => format!("\"{marker}\""),
                    _ => format!("$pw${marker}$pw$"),
                };
                let kind = form % 3;
                let head = match kind {
                    0 => "CREATE IF NOT EXISTS USER alice WITH PASSWORD",
                    1 => "CREATE USER alice WITH PASSWORD",
                    _ => "ALTER USER alice SET PASSWORD",
                };
                let source = if *with_trailing_bad {
                    format!("{head} {literal} EXTRA;")
                } else if kind == 2 {
                    format!("{head} {literal}; LIST DOMAINS;")
                } else {
                    format!("{head} {literal} LABELS {{ team = 'ops' }};")
                };

                let redacted = redact_user_passwords(&source);
                assert!(
                    !redacted.text().contains(&marker),
                    "redacted source must never contain password marker"
                );
                assert!(contains_user_password(&source));
                assert!(should_omit_from_history(&source));
                assert!(
                    parse_statement(redacted.text()).is_err(),
                    "redacted rendering must never parse as a runnable statement"
                );

                if *with_trailing_bad {
                    assert!(redacted.whole_submission_redacted());
                    assert!(redact_user_passwords_for_completion(&source, source.len()).is_none());
                } else {
                    assert!(!redacted.whole_submission_redacted());
                    let anchor = if kind == 2 { "LIST DOMAINS" } else { "LABELS" };
                    let start = source
                        .find(anchor)
                        .verified("the generated clean tail contains its anchor");
                    let mapped = redacted
                        .map_span(start..start + anchor.len())
                        .verified("the anchor is outside the password span");
                    assert_eq!(&redacted.text()[mapped], anchor);
                }
            });
    }

    #[test]
    fn bolero_malformed_password_fragments_never_leak_marker() {
        bolero::check!()
            .with_type::<(u8, String)>()
            .for_each(|(shape, raw_secret)| {
                let secret: String = raw_secret
                    .chars()
                    .filter(|ch| ch.is_ascii_alphanumeric() || matches!(ch, '-' | '_'))
                    .take(32)
                    .collect();
                let marker = format!("malmark_{secret}_end");
                let source = match shape % 8 {
                    0 => format!("CREATE USER bob WITH PASSWORD '{marker}"),
                    1 => format!("CREATE USER bob WITH PASSWORD '{marker}\\'tail';"),
                    2 => format!("CREATE USER bob WITH PASSWORD '{marker}''tail';"),
                    3 => format!("CREATE USER bob WITH PASSWORD {marker};"),
                    4 => format!("CREATE USRE bob WITH PASSWORD '{marker}';"),
                    5 => format!("ALTER USER bob SET PASSWORD '{marker}"),
                    6 => format!("ALTER USER bob SET PASSWORD '{marker}''tail';"),
                    _ => format!("ALTER USRE bob SET PASSWORD '{marker}';"),
                };
                let redacted = redact_user_passwords(&source);
                assert!(redacted.whole_submission_redacted());
                assert!(!redacted.text().contains(&marker));
                assert!(should_omit_from_history(&source));
                assert!(redact_user_passwords_for_completion(&source, source.len()).is_none());
            });
    }
}
