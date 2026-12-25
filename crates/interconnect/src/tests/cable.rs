//! The network between two test transports, which a test can cut while both transports live on.
//!
//! Layer: test harness.
//!
//! - **Owns.** The connections forwarded to one transport, and their cut.
//! - **Depends on.** Loopback sockets.
//! - **Must not know.** What the connections carry, or who dials them.

#![cfg_attr(
    nervix_lint,
    nervix::layer(harness, reason = "owns the test harness boundary declared above")
)]

use nervix_primitives::sync::CancellationToken;

/// The network between two transports, which a test can cut while both transports live on.
pub(super) struct Cable {
    pub(super) port: u16,
    pub(super) cut: CancellationToken,
}

impl Cable {
    pub(super) async fn to(target: std::net::SocketAddr) -> Self {
        let listener = nervix_primitives::net::TcpListener::bind("127.0.0.1:0")
            .await
            .expect("the cable binds a free port");
        let port = listener
            .local_addr()
            .expect("the bound cable has an address")
            .port();
        let cut = CancellationToken::new();
        let is_cut = cut.clone();
        // Cancelling drops the listener and both ends of every connection.
        nervix_primitives::task::spawn(is_cut.run_until_cancelled_owned(async move {
            let mut connections = nervix_primitives::task::JoinSet::new();
            loop {
                nervix_primitives::task::consume_budget().await;
                let (mut near, _) = listener
                    .accept()
                    .await
                    .expect("the cable takes each connection");
                connections.spawn(async move {
                    let mut far = nervix_primitives::net::TcpStream::connect(target).await?;
                    tokio::io::copy_bidirectional(&mut near, &mut far).await
                });
            }
        }));
        Self { port, cut }
    }
}
