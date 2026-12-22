//! Loading a web console page until its application runs.
//!
//! Layer: test harness.
//! - **Owns.** Loading the console into a browser page, telling a console that started from one
//!   still loading, and loading it again after a change of the machine's network cost it a file.
//! - **Depends on.** The page, and the start its connection recorder notes.
//! - **Must not know.** What the console does once it runs, or how a node serves its files.
//!
//! Chrome gives up every connection it is still setting up when an address of the machine appears
//! or goes away. Each container or container network another scenario starts or removes does that to
//! every browser on the machine. A plain connection over loopback is set up too quickly to be
//! caught, but one that still has its TLS handshake and its certificate to settle is not, and a page
//! that loses its script stays blank until somebody loads it again. A person would, so the harness
//! does. No node can cause that error, so loading the page again hides nothing a node did.

use std::time::Duration;

use nervix_primitives::{
    sync::{Arc, blocking::Mutex},
    time::{Instant, sleep},
};
use playwright_rs::Page;
use url::Url;

use super::{ScenarioWorld, WEB_CONSOLE_ASSERTION_TIMEOUT, append_cucumber_log_line};

/// What Chrome says of a request whose connection an address change of the machine ended.
const NETWORK_CHANGED: &str = "net::ERR_NETWORK_CHANGED";

/// What Playwright says of a load that an earlier one overtook. When the page's own request fails,
/// Chrome shows an error page in its place, and that page can arrive once the console is already
/// being loaded again. Nobody but the loader opens pages here, and it opens another only after a
/// change of the network, so this names no other failure.
const OVERTAKEN: &str = "is interrupted by another navigation to";

/// How often the page is asked whether its console started.
const START_POLL: Duration = Duration::from_millis(50);

/// How many failed requests of one load a failure names.
const NAMED_REQUESTS: usize = 8;

/// The first status a node answers a page with when it does not serve it.
const FIRST_ERROR_STATUS: u16 = 400;

/// Whether the console's application runs in the page.
const STARTED: &str = "() => window.__nervixConsoleConnections.started()";

/// The requests of a page that failed since it last began to load.
#[derive(Default)]
struct FailedRequests {
    /// The first [`NAMED_REQUESTS`] of them, each by its path and what Chrome says of it.
    named: Vec<String>,
    /// Whether a change of the machine's network ended one.
    network_changed: bool,
}

impl FailedRequests {
    fn note(&mut self, url: &str, failure: &str) {
        self.network_changed |= failure.contains(NETWORK_CHANGED);
        if self.named.len() < NAMED_REQUESTS {
            let path = match Url::parse(url) {
                Ok(url) => url.path().to_string(),
                Err(error) => format!("an address that does not parse ({error})"),
            };
            self.named.push(format!("{path}: {failure}"));
        }
    }
}

/// A page's address without its query, which carries the page's credentials.
fn without_credentials(address: &Url) -> Url {
    let mut shown = address.clone();
    shown.set_query(None);
    shown
}

/// A console page while it loads, and what a failure to load it says.
struct LoadingConsole<'a> {
    page: &'a Page,
    /// What the browser is told to open. Its query carries the page's credentials.
    address: Url,
    /// Where the page is, as a failure prints it.
    shown: Url,
    failed: Arc<Mutex<FailedRequests>>,
    deadline: Instant,
}

/// Loads the console at `url` into `page` and waits until its application started, within the bound
/// every console assertion has.
pub(super) async fn load_console(
    world: &ScenarioWorld,
    page: &Page,
    url: &str,
) -> Result<(), String> {
    let mut console = LoadingConsole::observe(page, url).await?;
    loop {
        nervix_primitives::task::consume_budget().await;
        if console.load().await? {
            return Ok(());
        }
        append_cucumber_log_line(&format!(
            "web console page loses a request to a change of the machine's network and is loaded \
             again: domain={}",
            world.domain
        ));
        if Instant::now() >= console.deadline {
            return Err(
                console.failure("did not load, because the machine's network kept changing")
            );
        }
    }
}

impl<'a> LoadingConsole<'a> {
    async fn observe(page: &'a Page, url: &str) -> Result<Self, String> {
        let address = Url::parse(url).map_err(|error| error.to_string())?;
        let shown = without_credentials(&address);
        let failed = Arc::new(Mutex::new(FailedRequests::default()));
        let noted = Arc::clone(&failed);
        page.on_request_failed(move |request| {
            let noted = Arc::clone(&noted);
            async move {
                let failure = request
                    .failure()
                    .unwrap_or_else(|| "Chrome names no cause".to_string());
                noted.lock().note(request.url(), &failure);
                Ok(())
            }
        })
        .await
        .map_err(|error| error.to_string())?;
        Ok(Self {
            page,
            address,
            shown,
            failed,
            deadline: Instant::now() + WEB_CONSOLE_ASSERTION_TIMEOUT,
        })
    }

    /// Loads the page once. `true` once its console runs, `false` when a change of the machine's
    /// network cost it a request.
    async fn load(&mut self) -> Result<bool, String> {
        *self.failed.lock() = FailedRequests::default();
        let response = match self.page.goto(self.address.as_str(), None).await {
            Ok(Some(response)) => response,
            Ok(None) => return Err(self.failure("was opened without a request for it")),
            Err(error) => {
                let error = error.to_string();
                if error.contains(NETWORK_CHANGED) || error.contains(OVERTAKEN) {
                    return Ok(false);
                }
                let error = error.replace(self.address.as_str(), self.shown.as_str());
                return Err(self.failure(&format!("could not be opened: {error}")));
            }
        };
        let arrived = Url::parse(response.url()).map_err(|error| error.to_string())?;
        self.shown = without_credentials(&arrived);
        let status = response.status();
        if status >= FIRST_ERROR_STATUS {
            return Err(self.failure(&format!("answered with HTTP status {status}")));
        }
        loop {
            nervix_primitives::task::consume_budget().await;
            let started = self
                .page
                .evaluate::<(), bool>(STARTED, None::<&()>)
                .await
                .map_err(|error| error.to_string())?;
            if self.failed.lock().network_changed {
                return Ok(false);
            }
            if started {
                return Ok(true);
            }
            if Instant::now() >= self.deadline {
                return Err(self.failure(&format!(
                    "answered with HTTP status {status}, but its console did not start within \
                     {WEB_CONSOLE_ASSERTION_TIMEOUT:?}"
                )));
            }
            sleep(START_POLL).await;
        }
    }

    /// What became of the page, with each request of its last load that failed.
    fn failure(&self, outcome: &str) -> String {
        let failed = self.failed.lock();
        if failed.named.is_empty() {
            format!(
                "the page at {} {outcome}; no request of it failed",
                self.shown
            )
        } else {
            format!(
                "the page at {} {outcome}; requests of it that failed: {}",
                self.shown,
                failed.named.join(", ")
            )
        }
    }
}
