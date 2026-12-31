//! The document boundary of one Elasticsearch HTTPS request body.
//!
//! Layer: engines and infrastructure.
//! - **Owns.** The prefix of documents handed to the HTTP client and the fence that closes the
//!   prefix at the end of an attempt, even if the client was still polling the body.
//! - **Depends on.** The connector's prepared bytes and the shared atomic synchronization types.
//! - **Must not know.** Whether Elasticsearch received a document or how an unknown create settles.

#![cfg_attr(
    nervix_lint,
    nervix::layer(
        engine,
        reason = "observes which document bodies the HTTP client takes"
    )
)]

use std::{io, ops::Range};

use bytes::Bytes;
use futures_util::stream;
use meticulous::OptionExt as _;
use nervix_primitives::sync::{
    StdArc,
    atomic::{AtomicUsize, Ordering},
};

/// The high bit closes the upload. The remaining bits store a count bounded by a `Vec` length.
#[cfg_attr(
    nervix_lint,
    nervix::constant(
        fixed,
        reason = "the high bit of the upload word is outside all valid document positions"
    )
)]
const CLOSED: usize = usize::MAX ^ (usize::MAX >> 1);

#[derive(Debug, Clone, Default)]
pub(super) struct UploadProgress(StdArc<AtomicUsize>);

impl UploadProgress {
    fn take_document(&self, position: usize) -> bool {
        let next = position
            .checked_add(1)
            .assured("a document position is inside the prepared vector");
        self.0
            .compare_exchange(position, next, Ordering::Relaxed, Ordering::Relaxed)
            .is_ok()
    }

    /// Prevent further handoffs and report how many documents the HTTP client already took.
    /// Each document that has not been taken stays pending. Taking bytes is no delivery proof.
    pub(super) fn finish(&self) -> usize {
        self.0.fetch_or(CLOSED, Ordering::Relaxed) & !CLOSED
    }

    pub(super) fn body(&self, bytes: Bytes, documents: Vec<Range<usize>>) -> reqwest::Body {
        let upload = BodyUpload {
            bytes,
            documents: documents.into_iter(),
            progress: self.clone(),
            position: 0,
        };
        reqwest::Body::wrap_stream(stream::unfold(upload, |mut upload| async move {
            let bytes = upload.next_document()?;
            Some((Ok::<_, io::Error>(bytes), upload))
        }))
    }
}

struct BodyUpload {
    bytes: Bytes,
    documents: std::vec::IntoIter<Range<usize>>,
    progress: UploadProgress,
    position: usize,
}

impl BodyUpload {
    fn next_document(&mut self) -> Option<Bytes> {
        let range = self.documents.next()?;
        if !self.progress.take_document(self.position) {
            return None;
        }
        self.position = self
            .position
            .checked_add(1)
            .assured("each position names one prepared document");
        Some(self.bytes.slice(range))
    }
}

#[cfg(all(test, not(any(feature = "loom", feature = "shuttle"))))]
mod tests {
    use super::*;

    #[test]
    fn finishing_before_during_and_after_upload_freezes_the_received_prefix() {
        for taken in 0..=3 {
            let progress = UploadProgress::default();
            let mut upload = BodyUpload {
                bytes: Bytes::from_static(b"abcdef"),
                documents: vec![0..1, 1..3, 3..6].into_iter(),
                progress: progress.clone(),
                position: 0,
            };
            for expected in [&b"a"[..], &b"bc"[..], &b"def"[..]].into_iter().take(taken) {
                let bytes = upload
                    .next_document()
                    .assured("the transport can take the next document");
                assert_eq!(bytes.as_ref(), expected);
            }
            assert_eq!(progress.finish(), taken);
            assert!(upload.next_document().is_none());
            assert_eq!(progress.finish(), taken);
        }
    }
}

#[cfg(all(test, feature = "loom"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "models request closure and body handoff racing")
)]
mod loom_models {
    use meticulous::ResultExt as _;
    use nervix_model_harness::{
        InvariantId,
        loom::{explore, spawn},
    };

    use super::*;

    #[test]
    fn loom_closing_an_upload_freezes_the_offered_document_prefix() {
        explore(
            InvariantId::new("elasticsearch.upload.close-prefix"),
            || {
                let upload = UploadProgress::default();
                let sender = upload.clone();
                let actor = spawn(move || {
                    (0..2)
                        .take_while(|position| sender.take_document(*position))
                        .count()
                });
                let offered = upload.finish();
                let handed_over = actor
                    .join()
                    .assured("the sender stops after two opportunities");
                assert_eq!(
                    offered, handed_over,
                    "the closed prefix missed an offered document"
                );
                assert_eq!(
                    upload.finish(),
                    offered,
                    "a closed prefix must keep its document count"
                );
            },
        );
    }
}

#[cfg(all(test, feature = "shuttle"))]
#[cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "checks upload handoff and cancellation")
)]
mod shuttle_checks {
    use meticulous::ResultExt as _;
    use nervix_model_harness::shuttle::check_dfs;

    use super::*;

    #[test]
    fn shuttle_finishing_an_attempt_during_an_upload_preserves_the_boundary() {
        check_dfs(
            || {
                let upload = UploadProgress::default();
                let sender = upload.clone();
                let sender = nervix_primitives::thread::spawn(move || {
                    (0..3)
                        .take_while(|position| sender.take_document(*position))
                        .count()
                });
                let prefix = upload.finish();
                assert_eq!(
                    sender
                        .join()
                        .assured("the body sender respects the closed boundary"),
                    prefix
                );
                assert!(!upload.take_document(prefix));
            },
            None,
        );
    }
}
