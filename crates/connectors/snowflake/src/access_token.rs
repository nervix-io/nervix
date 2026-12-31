//! The programmatic access token a client signs its requests with.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** Reading the token from the file its client names, up to a fixed length, the form a
//!   token has to be sent, and clearing its text from memory when nothing needs it any more.
//! - **Depends on.** The filesystem and `zeroize`.
//! - **Must not know.** HTTP, which user a token belongs to, or what it admits.
//!
//! No error names the file or repeats what it holds, because a report can travel to a log, and a
//! damaged token is still a secret.

#![cfg_attr(
    nervix_lint,
    nervix::layer(engine, reason = "owns the access token of a Snowflake client")
)]

use std::{fmt, fs::File, io::Read as _};

use arch_into::ArchInto as _;
use error_stack::{Report, ResultExt as _};
use meticulous::ResultExt as _;
use thiserror::Error;
use zeroize::Zeroizing;

/// The longest file read. A programmatic access token has a few hundred characters.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "a request carries the token in one header, and HTTP servers commonly refuse a \
                  header of more than 8 KiB"
    )
)]
pub(crate) const MAX_FILE_BYTES: usize = 8 * 1024;

/// Why the file of a client holds no token.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Error)]
pub(crate) enum AccessTokenError {
    /// The filesystem's error is beneath.
    #[error("the access token file could not be read")]
    Unreadable,
    #[error("the access token file holds more than {limit} bytes")]
    TooLong { limit: usize },
    #[error("the access token file is empty")]
    Empty,
    #[error("the access token file does not hold exactly one line of visible ASCII characters")]
    NotOneLine,
}

/// A token as it is sent: visible ASCII characters only, and at least one.
pub(crate) struct AccessToken(Zeroizing<String>);

impl fmt::Debug for AccessToken {
    fn fmt(&self, formatter: &mut fmt::Formatter<'_>) -> fmt::Result {
        formatter
            .debug_struct("AccessToken")
            .finish_non_exhaustive()
    }
}

impl AccessToken {
    /// The memory reading a token takes.
    #[cfg_attr(
        nervix_lint,
        nervix::constant(
            fixed,
            reason = "reading one byte more than the bound shows that a file is longer"
        )
    )]
    pub(crate) const READ_BYTES: usize = MAX_FILE_BYTES + 1;

    /// Reads the token from the file at `path`, whose one line may end with a line break. This
    /// waits for the filesystem, so it runs where the node runs such calls.
    pub(crate) fn read(path: &str) -> error_stack::Result<Self, AccessTokenError> {
        let file = File::open(path).change_context(AccessTokenError::Unreadable)?;
        // Room for one byte more than a file may hold tells a longer file without reading all of
        // it, and lets the text grow in place, so no copy of it is left behind.
        let mut content = Zeroizing::new(Vec::with_capacity(Self::READ_BYTES));
        file.take(Self::READ_BYTES.arch_into())
            .read_to_end(&mut content)
            .change_context(AccessTokenError::Unreadable)?;
        Self::parse(content)
    }

    fn parse(mut content: Zeroizing<Vec<u8>>) -> error_stack::Result<Self, AccessTokenError> {
        if content.len() > MAX_FILE_BYTES {
            return Err(Report::new(AccessTokenError::TooLong {
                limit: MAX_FILE_BYTES,
            }));
        }
        if content.last() == Some(&b'\n') {
            content.pop();
            if content.last() == Some(&b'\r') {
                content.pop();
            }
        }
        if content.is_empty() {
            return Err(Report::new(AccessTokenError::Empty));
        }
        if !content.iter().all(u8::is_ascii_graphic) {
            return Err(Report::new(AccessTokenError::NotOneLine));
        }
        // The text keeps the allocation it was read into, which is cleared as a whole with it.
        let text = String::from_utf8(std::mem::take(&mut *content))
            .verified("every byte is a visible ASCII character, as checked above");
        Ok(Self(Zeroizing::new(text)))
    }

    pub(crate) fn as_str(&self) -> &str {
        &self.0
    }
}

#[cfg(test)]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "test module remains outside product execution")
)]
mod tests {
    use std::path::{Path, PathBuf};

    use nervix_arbitrary::Entropy;

    use super::*;

    fn file(directory: &Path, content: &[u8]) -> PathBuf {
        let path = directory.join("pat");
        std::fs::write(&path, content).expect("the fixture's directory is writable");
        path
    }

    fn read(content: &[u8]) -> error_stack::Result<AccessToken, AccessTokenError> {
        let directory = tempfile::tempdir().expect("the fixture has a directory");
        let path = file(directory.path(), content);
        AccessToken::read(path.to_str().expect("a temporary path is UTF-8"))
    }

    #[test]
    fn a_token_is_read_with_or_without_one_line_break_at_its_end() {
        for content in [
            "ver:1-hint.a+b/c==",
            "ver:1-hint.a+b/c==\n",
            "ver:1-hint.a+b/c==\r\n",
        ] {
            let token = read(content.as_bytes()).expect("the file holds one token");
            assert_eq!(token.as_str(), "ver:1-hint.a+b/c==");
        }
    }

    #[test]
    fn the_longest_file_is_read_and_a_longer_one_refused() {
        let longest = vec![b'a'; MAX_FILE_BYTES];
        let token = read(&longest).expect("the file is as long as one may be");
        assert_eq!(token.as_str().len(), MAX_FILE_BYTES);
        for length in [MAX_FILE_BYTES + 1, 3 * MAX_FILE_BYTES] {
            let refused = read(&vec![b'a'; length]).expect_err("the file is too long");
            assert_eq!(
                refused.current_context(),
                &AccessTokenError::TooLong {
                    limit: MAX_FILE_BYTES
                }
            );
        }
    }

    #[test]
    fn a_file_without_a_token_is_empty() {
        for content in ["", "\n", "\r\n"] {
            let refused = read(content.as_bytes()).expect_err("the file holds no token");
            assert_eq!(refused.current_context(), &AccessTokenError::Empty);
        }
    }

    #[test]
    fn anything_but_one_line_of_visible_characters_is_refused() {
        for content in [
            &b" token"[..],
            b"token ",
            b"to ken",
            b"token\n\n",
            b"\ntoken",
            b"one\ntwo",
            b"token\r",
            b"to\0ken",
            b"tok\xc3\xa9n",
            b"tok\xffn",
        ] {
            let refused = read(content).expect_err("the file holds something else than a token");
            assert_eq!(refused.current_context(), &AccessTokenError::NotOneLine);
        }
    }

    /// What a file is written with, and what does not belong into one.
    const PIECES: [&[u8]; 12] = [
        b"ver:1-hint",
        b"!",
        b"~",
        b"\n",
        b"\r\n",
        b"\r",
        b" ",
        b"\t",
        b"\0",
        b"\x7f",
        "é".as_bytes(),
        b"\xff",
    ];

    #[test]
    fn bolero_a_file_is_read_as_its_one_line_or_refused() {
        bolero::check!()
            .with_iterations(256)
            .with_max_len(64)
            .for_each(|bytes: &[u8]| {
                let mut entropy = Entropy::new(bytes);
                let mut content = Vec::new();
                if entropy.flag() {
                    // Long enough that what follows decides whether the file is too long.
                    content.resize(MAX_FILE_BYTES - entropy.count(24), b'a');
                }
                for _ in 0..entropy.count(8) {
                    // Every third piece belongs into a token, so some files hold nothing else.
                    let kinds = if entropy.flag() { 3 } else { PIECES.len() };
                    content.extend_from_slice(PIECES[usize::from(entropy.byte()) % kinds]);
                }
                if entropy.flag() {
                    content.extend_from_slice(entropy.pick([b"\n", b"\r\n"]));
                }

                let token = AccessToken::parse(Zeroizing::new(content.clone()));
                let mut lines = content.split(|byte| *byte == b'\n');
                let line = lines.next().expect("a text has at least one line");
                let ends = lines.next();
                let line = match (ends, line.strip_suffix(b"\r")) {
                    (Some(_), Some(line)) => line,
                    _ => line,
                };
                let is_one_line = ends.is_none_or(<[u8]>::is_empty) && lines.next().is_none();
                let is_visible = line.iter().all(|byte| (b'!'..=b'~').contains(byte));
                let expected = if content.len() > MAX_FILE_BYTES {
                    Err(AccessTokenError::TooLong {
                        limit: MAX_FILE_BYTES,
                    })
                } else if is_one_line && line.is_empty() {
                    Err(AccessTokenError::Empty)
                } else if is_one_line && is_visible {
                    Ok(line)
                } else {
                    Err(AccessTokenError::NotOneLine)
                };
                match (&token, expected) {
                    (Ok(token), Ok(line)) => assert_eq!(token.as_str().as_bytes(), line),
                    (Err(refused), Err(expected)) => {
                        assert_eq!(*refused.current_context(), expected);
                    }
                    (read, expected) => {
                        panic!("{content:?} is read as {read:?} in place of {expected:?}")
                    }
                }
            });
    }

    #[test]
    fn neither_a_token_nor_a_refusal_shows_the_file_or_what_it_holds() {
        let token = read(b"tok-secret").expect("the file holds one token");
        assert_eq!(format!("{token:?}"), "AccessToken { .. }");

        let refused = read(b"tok secret").expect_err("the file holds two words");
        for shown in [format!("{refused:#}"), format!("{refused:?}")] {
            assert!(!shown.contains("secret"), "{shown}");
        }

        let directory = tempfile::tempdir().expect("the fixture has a directory");
        let missing = directory.path().join("no-such-token");
        let refused = AccessToken::read(missing.to_str().expect("a temporary path is UTF-8"))
            .expect_err("there is no such file");
        assert_eq!(refused.current_context(), &AccessTokenError::Unreadable);
        assert!(refused.downcast_ref::<std::io::Error>().is_some());
        for shown in [format!("{refused:#}"), format!("{refused:?}")] {
            assert!(!shown.contains("no-such-token"), "{shown}");
        }
    }
}
