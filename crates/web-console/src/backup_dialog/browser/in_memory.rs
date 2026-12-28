//! An in-memory browser for the backup dialog's tests: scripted console connections, timers that
//! elapse at once, and archives, archive files and session storage held in memory.
//!
//! Test harness outside the product layer order.
//! - **Owns.** Connections that answer from a script after an opening that announces the pacing
//!   the test chose and record what was sent, timers that elapse at once, are recorded and move the
//!   browser's clock on, or that never run out, archives kept and saved in memory, archive files
//!   held as bytes that may stop being readable after a number of reads, and a storage map.
//! - **Depends on.** The browser traits the dialog's drivers and its pending backup record speak
//!   to.
//! - **Must not know.** What a download, a restore or a record decides.

use std::{
    cell::{Cell, RefCell},
    collections::{BTreeMap, VecDeque},
    future::{Future, pending},
    rc::Rc,
    time::Duration,
};

use meticulous::{OptionExt as _, ResultExt as _};
use nervix_client_wire::SessionPacing;
use nervix_models::Timestamp;

use super::{
    ArchiveFile, ArchiveSaveFailed, Browser, CallSocket, DownloadedArchive, Received,
    RecordStorage, SocketFailed,
};

/// One message a scripted server sends, once the connection has sent `after_sent` messages.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct Reply {
    pub(crate) after_sent: usize,
    pub(crate) received: Received,
}

/// How one connection the in-memory browser opens behaves.
#[derive(Debug, Default)]
pub(crate) struct Script {
    /// What the server sends, in order. A server that has nothing left to send stays silent.
    pub(crate) replies: VecDeque<Reply>,
    /// How many messages the connection takes before a send fails; `None` takes every one.
    pub(crate) accepted: Option<usize>,
    /// What the connection reports queued, one reading per look; once the readings run out,
    /// nothing is queued.
    pub(crate) buffered: VecDeque<u32>,
}

impl Script {
    /// A connection whose server sends `replies` once the client sent its first message.
    pub(crate) fn answering(replies: impl IntoIterator<Item = Received>) -> Self {
        let replies = replies
            .into_iter()
            .map(|received| Reply {
                after_sent: 1,
                received,
            })
            .collect();
        Self {
            replies,
            ..Self::default()
        }
    }
}

/// An archive the in-memory browser saved.
#[derive(Debug, Clone, PartialEq, Eq)]
pub(crate) struct SavedArchive {
    pub(crate) file_name: String,
    pub(crate) bytes: Vec<u8>,
}

/// What the in-memory browser saw a download or a restore do.
#[derive(Debug, Default)]
pub(crate) struct Observed {
    /// The address of every connection the browser was asked to open, in order.
    pub(crate) opened: Vec<String>,
    /// Every message sent on any connection, in order.
    pub(crate) sent: Vec<Vec<u8>>,
    /// Every timer that ran out, in order.
    pub(crate) waits: Vec<Duration>,
    /// The archive the browser saved, once it saved one.
    pub(crate) saved: Option<SavedArchive>,
}

/// The UTC the in-memory browser's clock starts at: the UUIDv7 time of the execution reference
/// the dialog's tests issue, so a download's retention and a restore's retry validity end a known
/// span after it.
pub(crate) fn clock_start() -> Timestamp {
    Timestamp::from_unix_nanos(1_730_148_596_534_000_000)
}

/// The browser the tests drive. Each connection it opens follows the next script, it refuses to
/// open one once the scripts run out, and every timer elapses at once and moves its clock on,
/// unless the test holds its timers.
pub(crate) struct InMemoryBrowser {
    scripts: RefCell<VecDeque<Script>>,
    observed: Rc<RefCell<Observed>>,
    /// Whether the browser refuses to save an archive, as one out of space does.
    refuses_saves: bool,
    /// What every scripted server announces when its connection opens.
    pacing: SessionPacing,
    /// The browser's UTC: [`clock_start`] and every timer that ran out since.
    clock: Rc<Cell<Timestamp>>,
    /// Whether no timer runs out, so only what a test does can end a wait.
    holds_timers: bool,
}

impl Default for InMemoryBrowser {
    fn default() -> Self {
        Self {
            scripts: RefCell::default(),
            observed: Rc::default(),
            refuses_saves: false,
            pacing: SessionPacing::default(),
            clock: Rc::new(Cell::new(clock_start())),
            holds_timers: false,
        }
    }
}

impl InMemoryBrowser {
    /// A browser whose connections follow `scripts`, one each.
    pub(crate) fn with_scripts(scripts: impl IntoIterator<Item = Script>) -> Self {
        Self {
            scripts: RefCell::new(scripts.into_iter().collect()),
            ..Self::default()
        }
    }

    /// The same browser, refusing to save an archive.
    pub(crate) fn refusing_saves(self) -> Self {
        Self {
            refuses_saves: true,
            ..self
        }
    }

    /// The same browser, whose scripted servers announce `pacing` when a connection opens.
    pub(crate) fn announcing(self, pacing: SessionPacing) -> Self {
        Self { pacing, ..self }
    }

    /// The same browser, whose timers never run out.
    pub(crate) fn holding_timers(self) -> Self {
        Self {
            holds_timers: true,
            ..self
        }
    }

    /// What the browser saw so far.
    pub(crate) fn observed(&self) -> std::cell::Ref<'_, Observed> {
        self.observed.borrow()
    }
}

impl Browser for InMemoryBrowser {
    type Socket = ScriptedSocket;
    type Archive = MemoryArchive;

    fn open(&self, url: &str) -> Option<ScriptedSocket> {
        self.observed.borrow_mut().opened.push(url.to_string());
        let mut script = self.scripts.borrow_mut().pop_front()?;
        let opening = nervix_client_wire::SessionOpened {
            credential_revision: nervix_models::CredentialRevision::at_revision(1),
            limits: nervix_client_wire::SessionLimits::DEFAULT,
            pacing: self.pacing,
        }
        .encode()
        .assured("the scripted server's complete numeric opening fits");
        script.replies.push_front(Reply {
            after_sent: 0,
            received: Received::Binary(opening.into_bytes().to_vec()),
        });
        Some(ScriptedSocket {
            replies: script.replies,
            accepted: script.accepted,
            buffered: RefCell::new(script.buffered),
            sent: 0,
            observed: Rc::clone(&self.observed),
        })
    }

    fn wait(&self, duration: Duration) -> impl Future<Output = ()> {
        let observed = Rc::clone(&self.observed);
        let clock = Rc::clone(&self.clock);
        let is_held = self.holds_timers;
        async move {
            if is_held {
                pending::<()>().await;
            }
            // Recorded as it elapses: a timer the caller drops unpolled never ran out.
            observed.borrow_mut().waits.push(duration);
            let now = clock
                .get()
                .checked_add(duration)
                .assured("a test's timers stay far inside the timestamp range");
            clock.set(now);
        }
    }

    fn now(&self) -> Timestamp {
        self.clock.get()
    }

    fn new_archive(&self) -> MemoryArchive {
        MemoryArchive {
            bytes: Vec::new(),
            refuses_saves: self.refuses_saves,
            observed: Rc::clone(&self.observed),
        }
    }
}

/// A connection that follows its script.
pub(crate) struct ScriptedSocket {
    replies: VecDeque<Reply>,
    accepted: Option<usize>,
    buffered: RefCell<VecDeque<u32>>,
    /// Messages this connection sent.
    sent: usize,
    observed: Rc<RefCell<Observed>>,
}

impl ScriptedSocket {
    /// The next reply, when the server sends it after what this connection already sent.
    fn arrived(&mut self) -> Option<Received> {
        let next = self.replies.front()?;
        if next.after_sent > self.sent {
            return None;
        }
        let reply = self.replies.pop_front()?;
        Some(reply.received)
    }
}

impl CallSocket for ScriptedSocket {
    async fn send(&mut self, payload: Vec<u8>) -> Result<(), SocketFailed> {
        if let Some(accepted) = self.accepted {
            let Some(left) = accepted.checked_sub(1) else {
                return Err(SocketFailed);
            };
            self.accepted = Some(left);
        }
        self.observed.borrow_mut().sent.push(payload);
        self.sent = self
            .sent
            .checked_add(1)
            .assured("a test connection sends far fewer than usize::MAX messages");
        Ok(())
    }

    async fn receive(&mut self) -> Received {
        match self.arrived() {
            Some(received) => received,
            // A server with nothing to send stays silent; the caller's timer decides.
            None => pending().await,
        }
    }

    fn try_receive(&mut self) -> Option<Received> {
        self.arrived()
    }

    fn buffered_amount(&self) -> u32 {
        self.buffered.borrow_mut().pop_front().unwrap_or(0)
    }
}

/// A downloaded archive kept in memory.
pub(crate) struct MemoryArchive {
    bytes: Vec<u8>,
    refuses_saves: bool,
    observed: Rc<RefCell<Observed>>,
}

impl DownloadedArchive for MemoryArchive {
    fn keep(&mut self, chunk: &[u8]) -> Result<(), ArchiveSaveFailed> {
        self.bytes.extend_from_slice(chunk);
        Ok(())
    }

    fn save(self, file_name: &str) -> Result<(), ArchiveSaveFailed> {
        if self.refuses_saves {
            return Err(ArchiveSaveFailed);
        }
        self.observed.borrow_mut().saved = Some(SavedArchive {
            file_name: file_name.to_string(),
            bytes: self.bytes,
        });
        Ok(())
    }
}

/// An archive file held as bytes, which may stop being readable after some reads, as a file does
/// when the operator changes or removes it after the browser read it.
pub(crate) struct MemoryFile {
    bytes: Vec<u8>,
    /// How many more reads succeed before every later one fails, or `None` when every read
    /// succeeds.
    readable_reads: Cell<Option<usize>>,
}

impl MemoryFile {
    /// A file every read of which succeeds.
    pub(crate) fn readable(bytes: Vec<u8>) -> Self {
        Self {
            bytes,
            readable_reads: Cell::new(None),
        }
    }

    /// A file every read of which fails.
    pub(crate) fn unreadable(bytes: Vec<u8>) -> Self {
        Self::readable_for(bytes, 0)
    }

    /// A file whose first `reads` reads succeed and every later one fails.
    pub(crate) fn readable_for(bytes: Vec<u8>, reads: usize) -> Self {
        Self {
            bytes,
            readable_reads: Cell::new(Some(reads)),
        }
    }
}

impl ArchiveFile for MemoryFile {
    fn size(&self) -> Option<u64> {
        u64::try_from(self.bytes.len()).ok()
    }

    async fn read(&self, start: u64, end: u64) -> Option<Vec<u8>> {
        if let Some(left) = self.readable_reads.get() {
            // A file that has served its last readable read fails this one and every later one.
            let left = left.checked_sub(1)?;
            self.readable_reads.set(Some(left));
        }
        let start = usize::try_from(start).ok()?;
        let end = usize::try_from(end).ok()?;
        let slice = self.bytes.get(start..end)?;
        Some(slice.to_vec())
    }
}

/// A session storage held in memory. Its clones share their entries, so a test reads what the
/// dialog it gave a clone to recorded.
#[derive(Debug, Clone, Default)]
pub(crate) struct MemoryStorage {
    entries: Rc<RefCell<BTreeMap<String, String>>>,
}

impl MemoryStorage {
    /// Every entry, by key.
    pub(crate) fn entries(&self) -> BTreeMap<String, String> {
        self.entries.borrow().clone()
    }
}

impl RecordStorage for MemoryStorage {
    fn get(&self, key: &str) -> Option<String> {
        self.entries.borrow().get(key).cloned()
    }

    fn set(&self, key: &str, value: &str) {
        self.entries
            .borrow_mut()
            .insert(key.to_string(), value.to_string());
    }

    fn remove(&self, key: &str) {
        self.entries.borrow_mut().remove(key);
    }
}
