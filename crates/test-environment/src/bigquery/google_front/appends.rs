//! Outside the layer order: BigQuery's write API as the front relays it.
//!
//! - **Owns.** Checking the token of every append, carrying admitted appends to the local service
//!   one at a time, and recording how each ended.
//! - **Depends on.** The local BigQuery service through its generated client, and tonic's server.
//! - **Must not know.** How the front's other services answer, or what the rows mean.

use futures_util::stream::{BoxStream, try_unfold};
use googleapis_tonic_google_cloud_bigquery_storage_v1::google::cloud::bigquery::storage::v1::{
    AppendRowsRequest, AppendRowsResponse, append_rows_request::Rows,
};
use hyper::{Method, Request, Response, body::Incoming};
use meticulous::{OptionExt as _, ResultExt as _};
use nervix_primitives::{
    stream::wrappers::ReceiverStream,
    sync::{Arc, mpsc},
    time::Instant,
};
use tonic::{
    Status, Streaming,
    body::Body,
    codegen::BoxFuture,
    server::{Grpc, StreamingService},
};
use tonic_prost::ProstCodec;

use super::{
    answers::{FrontState, Refusal, bearer},
    record::{AppendEnd, AppendRecord},
    service::{Fault, Service},
};
use crate::bigquery::authorize;

const APPEND_ROWS_PATH: &str = "/google.cloud.bigquery.storage.v1.BigQueryWrite/AppendRows";
/// BigQuery accepts an append of up to 20 MB, so the relay does too.
pub(super) const MAX_APPEND_BYTES: usize = 20 * 1024 * 1024;

impl FrontState {
    pub(super) async fn append_rows(
        state: &Arc<Self>,
        request: Request<Incoming>,
    ) -> Response<Body> {
        if request.method() != Method::POST || request.uri().path() != APPEND_ROWS_PATH {
            state.violation(format!(
                "BigQuery's write API was asked for {} {}",
                request.method(),
                request.uri()
            ));
            return Status::unimplemented("the stand-in serves AppendRows alone").into_http();
        }
        let bearer = bearer(request.headers());
        Grpc::new(ProstCodec::<AppendRowsResponse, AppendRowsRequest>::default())
            .max_decoding_message_size(MAX_APPEND_BYTES)
            .max_encoding_message_size(MAX_APPEND_BYTES)
            .streaming(
                AppendService {
                    state: state.clone(),
                    bearer,
                },
                request,
            )
            .await
    }

    /// Admit one append, or say why BigQuery refuses it. BigQuery checks the token of every append,
    /// not only the first of a stream, so a stream cannot outlive the token that opened it.
    fn begin_append(
        state: &Arc<Self>,
        bearer: Option<&str>,
        message: &AppendRowsRequest,
    ) -> Result<PendingAppend, Status> {
        let token = match state.admit(Service::BigQueryStorage, bearer) {
            Ok(token) => token,
            Err(refusal) => {
                let mut inner = state.inner.lock();
                inner.record.refused_appends = inner
                    .record
                    .refused_appends
                    .checked_add(1)
                    .assured("a scenario sends far fewer than 2^64 appends");
                drop(inner);
                return Err(state.append_refusal(&refusal));
            }
        };
        let rows = match &message.rows {
            Some(Rows::ProtoRows(data)) => match &data.rows {
                Some(rows) => rows.serialized_rows.len(),
                None => 0,
            },
            Some(Rows::ArrowRows(_)) | None => 0,
        };
        let mut inner = state.inner.lock();
        let index = inner.record.appends.len();
        inner.record.appends.push(AppendRecord {
            token: token.value,
            rows,
            remaining: token.expires.saturating_duration_since(Instant::now()),
            end: AppendEnd::Pending,
        });
        drop(inner);
        Ok(PendingAppend {
            state: state.clone(),
            index,
            end: AppendEnd::Abandoned,
        })
    }

    /// A refusal as BigQuery's write API words it.
    fn append_refusal(&self, refusal: &Refusal) -> Status {
        match refusal {
            Refusal::Unauthenticated => Status::unauthenticated(
                self.answer_text("Request had invalid authentication credentials."),
            ),
            Refusal::Scope => Status::permission_denied(
                self.answer_text("Request had insufficient authentication scopes."),
            ),
            Refusal::Permission { account } => {
                Status::permission_denied(self.answer_text(&format!(
                    "Permission 'TABLES_UPDATE_DATA' denied on the table for {account} (or it may \
                     not exist)."
                )))
            }
        }
    }
}

/// An append whose end the record learns when this drops: a client that leaves before the answer
/// drops it unanswered.
struct PendingAppend {
    state: Arc<FrontState>,
    index: usize,
    end: AppendEnd,
}

impl PendingAppend {
    fn answered(mut self) {
        self.end = AppendEnd::Answered;
    }
}

impl Drop for PendingAppend {
    fn drop(&mut self) {
        let mut inner = self.state.inner.lock();
        if let Some(append) = inner.record.appends.get_mut(self.index) {
            append.end = self.end;
        }
    }
}

struct AppendService {
    state: Arc<FrontState>,
    bearer: Option<String>,
}

impl StreamingService<AppendRowsRequest> for AppendService {
    type Response = AppendRowsResponse;
    type ResponseStream = BoxStream<'static, Result<AppendRowsResponse, Status>>;
    type Future = BoxFuture<tonic::Response<Self::ResponseStream>, Status>;

    fn call(&mut self, request: tonic::Request<Streaming<AppendRowsRequest>>) -> Self::Future {
        let relay = AppendRelay {
            state: self.state.clone(),
            bearer: self.bearer.clone(),
            appends: request.into_inner(),
            local: None,
        };
        Box::pin(async move {
            let replies = try_unfold(relay, |mut relay| async move {
                let reply = relay.next().await?;
                Ok(reply.map(|reply| (reply, relay)))
            });
            let replies: Self::ResponseStream = Box::pin(replies);
            Ok(tonic::Response::new(replies))
        })
    }
}

/// One client stream and the stream that carries its admitted appends to the local service.
struct AppendRelay {
    state: Arc<FrontState>,
    bearer: Option<String>,
    appends: Streaming<AppendRowsRequest>,
    local: Option<LocalStream>,
}

struct LocalStream {
    appends: mpsc::Sender<AppendRowsRequest>,
    replies: Streaming<AppendRowsResponse>,
}

impl AppendRelay {
    /// Relay the next append and return its answer. BigQuery answers the appends of a stream one by
    /// one and in order, so the relay holds one at a time.
    async fn next(&mut self) -> Result<Option<AppendRowsResponse>, Status> {
        let Some(append) = self.appends.message().await? else {
            return Ok(None);
        };
        match self.state.fault(Service::BigQueryStorage).await {
            // These meet only new connections, and this one is open.
            None | Some(Fault::HandshakeHeld | Fault::Untrusted | Fault::EndsConnection) => {}
            Some(Fault::Throttled { .. }) => {
                return Err(Status::resource_exhausted(
                    self.state.answer_text("Exceeded rate limits."),
                ));
            }
            Some(_) => {
                return Err(Status::unavailable(
                    self.state
                        .answer_text("The service is currently unavailable."),
                ));
            }
        }
        let pending = FrontState::begin_append(&self.state, self.bearer.as_deref(), &append)?;
        let answer = self.answer_of_local_service(append).await;
        pending.answered();
        answer
    }

    /// The local service's answer to an append it gets under its own token.
    async fn answer_of_local_service(
        &mut self,
        append: AppendRowsRequest,
    ) -> Result<Option<AppendRowsResponse>, Status> {
        if let Some(local) = &mut self.local {
            if local.appends.send(append).await.is_err() {
                return Err(Status::unavailable(
                    "the local BigQuery service ended the stream",
                ));
            }
            return local.replies.message().await;
        }
        let (appends, relayed) = mpsc::channel(1);
        // The local service sends its headers with the first answer, so the first append has to be
        // in the channel before the stream opens.
        appends
            .send(append)
            .await
            .assured("the receiving half is still held here");
        let mut request = tonic::Request::new(ReceiverStream::new(relayed));
        authorize(&mut request);
        let mut replies = self
            .state
            .writer
            .clone()
            .append_rows(request)
            .await?
            .into_inner();
        let reply = replies.message().await?;
        self.local = Some(LocalStream { appends, replies });
        Ok(reply)
    }
}
