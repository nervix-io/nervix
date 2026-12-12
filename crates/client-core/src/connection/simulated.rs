//! The TCP connector for a client on a simulated host.
//!
//! Layer: edges.
//! - **Owns.** Connecting a simulated client to a Nervix session listener over TCP.
//! - **Depends on.** Tonic's connector interface, the node resolver and the primitive boundary.
//! - **Must not know.** Session commands, graph placement or the simulator's fault plan.

#![cfg_attr(
    nervix_lint,
    nervix::layer(edge, reason = "owns simulated client connection setup")
)]

use std::{
    future::Future,
    io,
    pin::Pin,
    task::{Context, Poll},
    time::Duration,
};

use hyper_util::rt::TokioIo;
use meticulous::OptionExt as _;
use nervix_dns::{DnsLookupReport, DnsResolver};
use nervix_primitives::net::TcpStream;
use tonic::codegen::http::Uri;
use tower_service::Service;

#[derive(Clone)]
pub(super) struct Dialer {
    dns: DnsResolver,
    deadline: Duration,
}

impl Dialer {
    pub(super) fn new(dns: DnsResolver, deadline: Duration) -> Self {
        Self { dns, deadline }
    }
}

impl Service<Uri> for Dialer {
    type Response = TokioIo<TcpStream>;
    type Error = io::Error;
    type Future = Pin<Box<dyn Future<Output = io::Result<Self::Response>> + Send>>;

    fn poll_ready(&mut self, _: &mut Context<'_>) -> Poll<io::Result<()>> {
        Poll::Ready(Ok(()))
    }

    fn call(&mut self, uri: Uri) -> Self::Future {
        let dns = self.dns.clone();
        let deadline = self.deadline;
        Box::pin(async move {
            let origin = uri
                .authority()
                .assured("the client validates the origin before dialling");
            let port = origin.port_u16().unwrap_or(80);
            let addresses = dns
                .resolve(origin.host(), port, deadline)
                .await
                .map_err(|report| io::Error::other(DnsLookupReport::from(report)))?;
            let address = addresses
                .into_iter()
                .next()
                .assured("the simulated resolver returns its one address on success");
            let stream = TcpStream::connect(address).await?;
            Ok(TokioIo::new(stream))
        })
    }
}
