//! Rendering of parse failures as annotated source frames.

use ariadne::{Color, Label, Report, ReportKind, Source};
use nervix_plexus::schema::{Diagnostic, ParseFromSourceError};
use nervix_recovery::Discarded as _;

/// Renders an annotated frame for `error` into `writer`.
///
/// `origin` labels the frame, so a caret points into the file the reader named on the command
/// line rather than into anonymous text. When the entire source was redacted to protect a
/// credential boundary, each diagnostic prints its message without quoting source lines.
pub fn write_report(
    origin: &str,
    error: &ParseFromSourceError,
    mut writer: impl std::io::Write,
) -> std::io::Result<()> {
    /// A parse failure reduced to what the frame renders: the stage that failed, the source it
    /// failed in, and the spans to point at.
    struct RenderedFailure<'error> {
        kind: &'static str,
        source: &'error str,
        diagnostics: &'error [Diagnostic],
    }

    let failure = match error {
        ParseFromSourceError::Lex { text, diagnostics } => RenderedFailure {
            kind: "lex error",
            source: text,
            diagnostics,
        },
        ParseFromSourceError::Parse { text, diagnostics } => RenderedFailure {
            kind: "parse error",
            source: text,
            diagnostics,
        },
    };

    if failure.source.is_empty() {
        for diagnostic in failure.diagnostics {
            writeln!(writer, "{origin}: {}: {}", failure.kind, diagnostic.message)?;
        }
        return Ok(());
    }

    let offset = match failure.diagnostics.first() {
        Some(first) => first.span.start.min(failure.source.len()),
        None => 0,
    };
    let mut builder =
        Report::build(ReportKind::Error, (origin, offset..offset)).with_message(failure.kind);

    for diagnostic in failure.diagnostics {
        if failure.source.is_char_boundary(diagnostic.span.start)
            && failure.source.is_char_boundary(diagnostic.span.end)
            && diagnostic.span.start <= diagnostic.span.end
        {
            builder = builder.with_label(
                Label::new((origin, diagnostic.span.clone()))
                    .with_message(&diagnostic.message)
                    .with_color(Color::Red),
            );
        }
    }

    builder
        .finish()
        .write((origin, Source::from(failure.source)), writer)
}

/// Writes an annotated frame for `error` to standard error.
///
/// `origin` labels the frame, so a caret points into the file the reader named on the command
/// line rather than into anonymous text.
pub fn report(origin: &str, error: &ParseFromSourceError) {
    write_report(origin, error, std::io::stderr())
        .discarded("a diagnostic that cannot reach stderr leaves the exit status as the report");
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use super::*;

    #[test]
    fn formatter_diagnostics_redact_user_passwords_and_protect_malformed_input() {
        let mut buffer = Vec::new();
        let err = crate::format_source(
            "CREATE USER sam WITH PASSWORD 'fmt-secret-999' LABELS { bad = };",
        )
        .expect_err("malformed labels must fail");
        let parse_err = err
            .downcast_ref::<ParseFromSourceError>()
            .expect("parse error beneath FormatError::Parse");
        write_report("input.plexus", parse_err, &mut buffer).expect("write succeeds");
        let rendered = String::from_utf8(buffer).expect("utf-8");
        let plain = strip_ansi_escapes(&rendered);
        assert!(!rendered.contains("fmt-secret-999"));
        assert!(!plain.contains("fmt-secret-999"));
        assert!(
            plain.contains("CREATE USER sam WITH PASSWORD <redacted> LABELS { bad = };"),
            "expected redacted placeholder in formatter diagnostic, got:\n{plain}"
        );
        assert!(plain.contains("expected label_key"));

        let mut malformed_buffer = Vec::new();
        let malformed = crate::format_source("CREATE USER sam WITH PASSWORD 'fmt-unclosed-888")
            .expect_err("unclosed password must fail");
        let lex_err = malformed
            .downcast_ref::<ParseFromSourceError>()
            .expect("lex error beneath FormatError::Parse");
        write_report("input.plexus", lex_err, &mut malformed_buffer).expect("write succeeds");
        let malformed_rendered = String::from_utf8(malformed_buffer).expect("utf-8");
        assert!(!malformed_rendered.contains("fmt-unclosed-888"));
        assert!(malformed_rendered.contains("lex error"));
    }

    fn strip_ansi_escapes(text: &str) -> String {
        let mut out = String::with_capacity(text.len());
        let mut chars = text.chars().peekable();
        while let Some(ch) = chars.next() {
            if ch == '\x1b' && chars.peek() == Some(&'[') {
                chars.next();
                for next in chars.by_ref() {
                    if next.is_ascii_alphabetic() {
                        break;
                    }
                }
            } else {
                out.push(ch);
            }
        }
        out
    }
}
