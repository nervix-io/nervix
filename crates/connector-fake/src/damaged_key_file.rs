//! Private key files a copy mistake damaged, and the check that a failure shows nothing they hold.

use std::{backtrace::Backtrace, panic::Location};

use error_stack::{AttachmentKind, FrameKind, Report};

/// A private key file a copy mistake damaged, in each way that makes the PEM parser's own error
/// repeat what it read.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum DamagedKeyFile {
    /// The line breaks are gone, so the parser takes everything between the outer dashes for the
    /// label of a section that never ends.
    OneLine,
    /// The line breaks and the last dash are gone, so the parser takes the whole line for the start
    /// of a section it cannot read.
    OneLineWithoutLastDash,
}

impl DamagedKeyFile {
    /// Every way a file is damaged.
    pub const ALL: [Self; 2] = [Self::OneLine, Self::OneLineWithoutLastDash];

    /// What stands for the key in the file. It is made up, so no fixture holds a real key.
    const KEY: &str = "MadeUpKeyNobodyMayRead";

    /// What the file holds.
    #[must_use]
    pub fn content(self) -> String {
        let closing_dashes = match self {
            Self::OneLine => "-----",
            Self::OneLineWithoutLastDash => "----",
        };
        format!(
            "-----BEGIN PRIVATE KEY-----{}-----END PRIVATE KEY{closing_dashes}",
            Self::KEY
        )
    }

    /// What an operator is told about the file, after its name.
    #[must_use]
    pub fn damage(self) -> &'static str {
        match self {
            Self::OneLine => "has a PEM section without an end",
            Self::OneLineWithoutLastDash => "has a PEM section with a malformed start",
        }
    }

    /// Fails the test when `text` shows the key, as text or as the numbers of its bytes.
    pub fn assert_absent_from(self, text: &str) {
        // A pretty rendering puts each number on a line of its own, so no space counts.
        let shown: String = text.split_whitespace().collect();
        let numbers = Self::KEY.bytes().map(|byte| byte.to_string());
        let numbers = numbers.collect::<Vec<_>>().join(",");
        assert!(
            !shown.contains(Self::KEY),
            "{self:?}: the key is shown: {text}"
        );
        assert!(
            !shown.contains(&numbers),
            "{self:?}: the key is shown as numbers: {text}"
        );
    }

    /// Fails the test when any rendering of `report`, or anything it holds, shows the key.
    pub fn assert_withheld_by<C>(self, report: &Report<C>) {
        for rendering in [
            format!("{report}"),
            format!("{report:#}"),
            format!("{report:?}"),
            format!("{report:#?}"),
        ] {
            self.assert_absent_from(&rendering);
        }
        for frame in report.frames() {
            match frame.kind() {
                FrameKind::Context(context) => {
                    self.assert_absent_from(&format!("{context}"));
                    self.assert_absent_from(&format!("{context:?}"));
                }
                FrameKind::Attachment(AttachmentKind::Printable(attachment)) => {
                    self.assert_absent_from(&format!("{attachment}"));
                    self.assert_absent_from(&format!("{attachment:?}"));
                }
                // Where a report was created is its own, and holds nothing a file held.
                FrameKind::Attachment(_) => assert!(
                    frame.is::<Location<'static>>() || frame.is::<Backtrace>(),
                    "{self:?}: what cannot be printed may hold the key: {report:?}"
                ),
            }
        }
    }
}
