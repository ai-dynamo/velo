// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The hub client: registration, discovery, and extension calls over HTTP.
//! Ported from kvbm-hub `src/client.rs`.
//!
//! ```text
//! HubClient    one registration (credential, epoch, hub velo id); HTTP to both
//!              listeners; dropping the last clone sends DELETE
//! HubDiscovery PeerDiscovery for velo; shares the HTTP client, holds no
//!              registration, so velo keeping it does not keep a registration
//! HubServices  ServiceDiscovery: list, get, watch (services.rs, sse.rs)
//! HubServiceRegistration  one per name the client serves; the names follow
//!              the registration
//! ExtClient    JSON calls under /v1/ext/{name}; control calls carry the credential
//! TypedExtClient<P>  ExtClient for protocol P, plus P's reply in the
//!              registration the client holds (ReplyWatch<P> to follow it)
//! ```
//!
//! A typical program:
//!
//! ```no_run
//! # async fn run() -> anyhow::Result<()> {
//! use velo_hub::client::HubClient;
//! let hub = HubClient::builder().host("hub.example").build()?;
//! let velo = hub.velo_builder().build().await?;
//! hub.register(&velo, Default::default()).await?;
//! // ... velo finds every other registered peer through the hub ...
//! hub.unregister().await?;
//! # Ok(())
//! # }
//! ```

use std::collections::BTreeSet;
use std::sync::atomic::{AtomicU64, Ordering};
use std::sync::{Arc, Weak};
use std::time::{Duration, SystemTime, UNIX_EPOCH};

use futures::future::BoxFuture;
use reqwest::{Method, StatusCode, Url};
use serde::Serialize;
use serde::de::DeserializeOwned;
use velo::discovery::PeerDiscovery;
use velo::{Handler, InstanceId, PeerInfo, Velo, VeloBuilder, WorkerId};

mod services;
mod sse;
mod typed;

pub use services::{HubServiceRegistration, HubServices};
pub use typed::{Extensions, ReplyWatch, TypedExtClient};

use crate::protocol::{
    self, CREDENTIAL_HEADER, Credential, DEFAULT_CONTROL_PORT, DEFAULT_PUBLIC_PORT, ErrorBody,
    ErrorCode, ExtensionProtocol, HEARTBEAT_HANDLER, HeartbeatAck, HeartbeatRequest,
    HeartbeatResponse, HubDescriptor, PeerLookupResponse, RegisterRequest, RegisterResponse,
    ReplyError, ServicesProtocol,
};

/// A failed hub call.
#[derive(Debug, thiserror::Error)]
pub enum ClientError {
    /// The hub answered with an [`ErrorBody`]. Act on [`code`](Self::code):
    /// `busy` means retry, `register_again` means register without a
    /// credential.
    #[error("hub answered {status}: {code:?}: {message}")]
    Hub {
        /// The HTTP status.
        status: StatusCode,
        /// The hub's error code.
        code: ErrorCode,
        /// The hub's message.
        message: String,
    },
    /// The hub answered an error without an [`ErrorBody`] (not a velo hub,
    /// or a proxy in between).
    #[error("hub answered {status}: {body}")]
    Unexpected {
        /// The HTTP status.
        status: StatusCode,
        /// The start of the body.
        body: String,
    },
    /// The request did not complete, or the answer did not decode.
    #[error("hub request failed: {0}")]
    Transport(#[from] reqwest::Error),
    /// The call needs a registration and the client holds none.
    #[error("the client holds no registration")]
    NotRegistered,
    /// The client holds a registration of another instance.
    #[error("the client already holds the registration of instance {0}")]
    AlreadyRegistered(InstanceId),
    /// The hub URL is not valid.
    #[error("invalid hub url: {0}")]
    InvalidUrl(String),
    /// Not a service name: see [`protocol::SERVICE_NAME_RULE`].
    #[error("{0:?} is not a service name: {rule}", rule = protocol::SERVICE_NAME_RULE)]
    InvalidServiceName(String),
    /// The client already serves this service; it holds one guard per name.
    #[error("the client already serves {0:?}")]
    AlreadyServing(String),
    /// The local velo instance refused a step (installing the heartbeat
    /// handler).
    #[error("velo: {0:#}")]
    Velo(anyhow::Error),
    /// The registration the client holds has no reply of the extension
    /// asked for, or it does not decode.
    #[error(transparent)]
    Reply(#[from] ReplyError),
}

impl ClientError {
    /// The hub's error code, if the hub answered one.
    pub fn code(&self) -> Option<ErrorCode> {
        match self {
            Self::Hub { code, .. } => Some(*code),
            _ => None,
        }
    }
}

/// Builder for [`HubClient`]. Only the host is required.
#[derive(Debug, Clone)]
pub struct HubClientBuilder {
    host: Option<String>,
    scheme: String,
    public_port: u16,
    control_port: u16,
    http: Option<reqwest::Client>,
}

impl Default for HubClientBuilder {
    fn default() -> Self {
        Self {
            host: None,
            scheme: "http".to_string(),
            public_port: DEFAULT_PUBLIC_PORT,
            control_port: DEFAULT_CONTROL_PORT,
            http: None,
        }
    }
}

impl HubClientBuilder {
    /// Scheme, host and public port from the hub's public URL (for example
    /// `http://hub:1337`). The control port keeps its default unless set.
    pub fn from_url(url: &str) -> Result<Self, ClientError> {
        let parsed =
            Url::parse(url).map_err(|error| ClientError::InvalidUrl(format!("{url}: {error}")))?;
        let host = parsed
            .host_str()
            .filter(|host| !host.is_empty())
            .ok_or_else(|| ClientError::InvalidUrl(format!("{url}: no host")))?
            .to_string();
        Ok(Self::default()
            .scheme(parsed.scheme())
            .host(host)
            .public_port(
                parsed
                    .port_or_known_default()
                    .unwrap_or(DEFAULT_PUBLIC_PORT),
            ))
    }

    /// The hub's host name or address. Required.
    pub fn host(mut self, host: impl Into<String>) -> Self {
        self.host = Some(host.into());
        self
    }

    /// URL scheme, `http` by default.
    pub fn scheme(mut self, scheme: impl Into<String>) -> Self {
        self.scheme = scheme.into();
        self
    }

    /// Port of the public listener (discovery, public extension routes).
    pub fn public_port(mut self, port: u16) -> Self {
        self.public_port = port;
        self
    }

    /// Port of the control listener (registration, control extension routes).
    pub fn control_port(mut self, port: u16) -> Self {
        self.control_port = port;
        self
    }

    /// A configured `reqwest::Client` (TLS, proxies, timeouts). It keeps its
    /// own timeouts: without one, a call to a hub that is gone waits for
    /// ever. It also serves service watches, where a total request timeout
    /// ends every watch after that long; prefer a read timeout. Without
    /// this, the client uses [`DEFAULT_CONNECT_TIMEOUT`] and
    /// [`DEFAULT_REQUEST_TIMEOUT`], and [`DEFAULT_WATCH_IDLE_TIMEOUT`] for
    /// watches.
    pub fn http_client(mut self, http: reqwest::Client) -> Self {
        self.http = Some(http);
        self
    }

    /// Build the client. It holds no registration yet.
    pub fn build(self) -> Result<HubClient, ClientError> {
        let host = self
            .host
            .ok_or_else(|| ClientError::InvalidUrl("no host".to_string()))?;
        // An IPv6 literal needs brackets in a URL.
        let host = if host.contains(':') && !host.starts_with('[') {
            format!("[{host}]")
        } else {
            host
        };
        let url = |port: u16| {
            Url::parse(&format!("{}://{host}:{port}", self.scheme))
                .map_err(|error| ClientError::InvalidUrl(format!("{host}:{port}: {error}")))
        };
        // A watch is one long response, so the default watch client has no
        // total timeout, only an idle one longer than the hub's keep-alive.
        let (http, watch) = match self.http {
            Some(http) => (http.clone(), http),
            None => (
                reqwest::Client::builder()
                    .connect_timeout(DEFAULT_CONNECT_TIMEOUT)
                    .timeout(DEFAULT_REQUEST_TIMEOUT)
                    .build()?,
                reqwest::Client::builder()
                    .connect_timeout(DEFAULT_CONNECT_TIMEOUT)
                    .read_timeout(DEFAULT_WATCH_IDLE_TIMEOUT)
                    .build()?,
            ),
        };
        let endpoints = Arc::new(Endpoints {
            http,
            watch,
            public: url(self.public_port)?,
            control: url(self.control_port)?,
        });
        Ok(HubClient {
            inner: Arc::new(Inner {
                endpoints,
                op: tokio::sync::Mutex::new(()),
                shared: Arc::new(Shared::default()),
                hub_peer: parking_lot::Mutex::new(None),
            }),
        })
    }
}

/// Connect timeout of the client's default HTTP client.
pub const DEFAULT_CONNECT_TIMEOUT: Duration = Duration::from_secs(5);

/// Request timeout of the client's default HTTP client. Longer than a
/// registration can take on a hub with default settings and up to two
/// extensions of its own: 5 s for the lock, then 5 s for each of `2n + 3`
/// steps, where `n` counts the built-in service directory too.
pub const DEFAULT_REQUEST_TIMEOUT: Duration = Duration::from_secs(60);

/// Idle timeout of a service watch on the default client: no bytes for
/// this long (the hub sends a keep-alive every 10 s) ends the watch with
/// `Disconnected`.
pub const DEFAULT_WATCH_IDLE_TIMEOUT: Duration = Duration::from_secs(30);

/// The HTTP clients and the two listener URLs, shared by every handle.
#[derive(Debug)]
struct Endpoints {
    http: reqwest::Client,
    /// For service watches: no total timeout.
    watch: reqwest::Client,
    public: Url,
    control: Url,
}

impl Endpoints {
    fn join(base: &Url, path: &str) -> Result<Url, ClientError> {
        base.join(path)
            .map_err(|error| ClientError::InvalidUrl(format!("{base}{path}: {error}")))
    }

    async fn call<B: Serialize + ?Sized, T: DeserializeOwned>(
        &self,
        method: Method,
        url: Url,
        credential: Option<&Credential>,
        body: Option<&B>,
    ) -> Result<T, ClientError> {
        let mut request = self.http.request(method, url);
        if let Some(credential) = credential {
            request = request.header(CREDENTIAL_HEADER, credential.to_header_value());
        }
        if let Some(body) = body {
            request = request.json(body);
        }
        decode(request.send().await?).await
    }

    async fn lookup(&self, path: String) -> Result<PeerInfo, ClientError> {
        let url = Self::join(&self.public, &path)?;
        let found: PeerLookupResponse = self.call::<(), _>(Method::GET, url, None, None).await?;
        Ok(found.peer)
    }
}

/// Decode a hub answer. A success with an empty body (204) decodes as JSON
/// `null`, so `T = ()` reads it; use `serde::de::IgnoredAny` to ignore any
/// body.
async fn decode<T: DeserializeOwned>(response: reqwest::Response) -> Result<T, ClientError> {
    let status = response.status();
    let bytes = response.bytes().await?;
    if status.is_success() {
        let body: &[u8] = if bytes.is_empty() { b"null" } else { &bytes };
        return serde_json::from_slice(body).map_err(|error| ClientError::Unexpected {
            status,
            body: format!("undecodable success body: {error}"),
        });
    }
    match serde_json::from_slice::<ErrorBody>(&bytes) {
        Ok(error) => Err(ClientError::Hub {
            status,
            code: error.code,
            message: error.message,
        }),
        Err(_) => Err(ClientError::Unexpected {
            status,
            body: String::from_utf8_lossy(&bytes[..bytes.len().min(256)]).into_owned(),
        }),
    }
}

/// The registration, as the client knows it. One cell, so no reader sees
/// two copies disagree.
#[derive(Debug, Default)]
struct State {
    /// The hub's answer to the registration the client holds. Write it
    /// with [`set_response`](Self::set_response) only.
    response: Option<RegisterResponse>,
    /// Watchers of `response`, fed by `set_response`, so they see the same
    /// writes in the same order, losses included. Here, not in [`Shared`],
    /// because an in-flight call keeps `Shared` alive: `Inner::drop` must
    /// be able to close the watch.
    watch: Option<tokio::sync::watch::Sender<Option<RegisterResponse>>>,
    /// A register call is running. The hub may commit before the client
    /// sees the answer, and its first probe may arrive first.
    acquiring: bool,
    /// The hub refused a register without a credential: it holds a
    /// registration of this instance that the client never got. Until a
    /// register succeeds, the handler answers not ok even while a call is
    /// in flight, so retries cannot keep that registration alive.
    orphaned: bool,
    /// Counts the decisions on [`Shared::recovered`]; see
    /// [`decide_recovered`](Self::decide_recovered).
    recovered_seq: u64,
    /// The last decision, published or still waiting to be.
    recovered: bool,
}

/// A value for [`Shared::recovered`], decided under the state lock and
/// published by [`Shared::publish_recovered`] after it is released.
#[must_use]
struct RecoveredUpdate {
    seq: u64,
    value: bool,
}

impl State {
    /// Set the registration the client holds and tell its watchers.
    /// Returns the one it replaced.
    fn set_response(&mut self, response: Option<RegisterResponse>) -> Option<RegisterResponse> {
        // `send_replace` stores the value even with no receiver, so a
        // watcher that subscribes later starts from the truth. It waits for
        // the watch's write lock under the state lock, so no receiver may
        // hold a borrow: the crate hands out none, and copies out of each.
        if let Some(watch) = &self.watch {
            watch.send_replace(response.clone());
        }
        std::mem::replace(&mut self.response, response)
    }

    /// Decide the `recovered` flag. The state lock orders the decisions,
    /// so a probe that saw the old hub cannot set the flag on a
    /// registration that cleared it after. Publish the result once the
    /// lock is released: an observer may hold a borrow of `recovered`
    /// while it waits for the state lock, and `send_replace` waits for
    /// that borrow.
    fn decide_recovered(&mut self, value: bool) -> RecoveredUpdate {
        self.recovered_seq += 1;
        self.recovered = value;
        RecoveredUpdate {
            seq: self.recovered_seq,
            value,
        }
    }

    /// The heartbeat handler's answer.
    fn answer_ok(&self) -> bool {
        self.response.is_some() || (self.acquiring && !self.orphaned)
    }
}

/// What the client's handles share: the registration and what the
/// heartbeat handler records. The heartbeat handler and [`ExtClient`] hold
/// it weakly, so neither keeps the registration alive.
#[derive(Debug)]
struct Shared {
    state: parking_lot::Mutex<State>,
    /// Set when a heartbeat comes from a hub other than the one that
    /// answered the registration: the hub restarted. Cleared by the next
    /// successful registration.
    recovered: tokio::sync::watch::Sender<bool>,
    /// The sequence number of the last value sent on `recovered`. Only
    /// [`publish_recovered`](Self::publish_recovered) takes it, never under
    /// the state lock.
    recovered_sent: parking_lot::Mutex<u64>,
    /// The services this client serves, one guard each.
    serving: parking_lot::Mutex<BTreeSet<String>>,
    /// The services the hub holds for the registration, as far as the
    /// client knows: set by each registration (which carries `serving`),
    /// then moved toward `serving` by `sync_services`, one request at a
    /// time. Empty without a registration.
    confirmed: parking_lot::Mutex<BTreeSet<String>>,
    /// Names whose last request got no answer from the hub (a dropped
    /// future, a timeout, a proxy's 504): the hub may or may not have
    /// applied it. `sync_services` sends these first, as `serving` says.
    unsettled: parking_lot::Mutex<BTreeSet<String>>,
    seq: AtomicU64,
    at_unix_ms: AtomicU64,
}

impl Default for Shared {
    fn default() -> Self {
        Self {
            state: parking_lot::Mutex::new(State {
                watch: Some(tokio::sync::watch::Sender::new(None)),
                ..State::default()
            }),
            recovered: tokio::sync::watch::Sender::new(false),
            recovered_sent: parking_lot::Mutex::new(0),
            serving: parking_lot::Mutex::default(),
            confirmed: parking_lot::Mutex::default(),
            unsettled: parking_lot::Mutex::default(),
            seq: AtomicU64::default(),
            at_unix_ms: AtomicU64::default(),
        }
    }
}

impl Shared {
    /// Send `update` on `recovered`, unless a later decision went out
    /// first. Call it without the state lock.
    fn publish_recovered(&self, update: RecoveredUpdate) {
        let mut sent = self.recovered_sent.lock();
        if update.seq > *sent {
            *sent = update.seq;
            self.recovered.send_replace(update.value);
        }
    }

    /// Decide and publish `recovered`.
    fn set_recovered(&self, value: bool) {
        let update = self.state.lock().decide_recovered(value);
        self.publish_recovered(update);
    }

    /// A watch of [`State::response`]. Once the client is dropped, it is
    /// closed and reads `None`.
    fn watch_registration(&self) -> tokio::sync::watch::Receiver<Option<RegisterResponse>> {
        match &self.state.lock().watch {
            Some(watch) => watch.subscribe(),
            None => tokio::sync::watch::channel(None).1,
        }
    }

    fn credential(&self) -> Option<(InstanceId, Credential)> {
        self.state
            .lock()
            .response
            .as_ref()
            .map(|response| (response.instance_id, response.credential.clone()))
    }

    /// Drop the registration if it is still the one with `credential`: a
    /// concurrent re-registration may have replaced it.
    fn forget(&self, credential: &Credential) {
        let mut state = self.state.lock();
        self.forget_locked(&mut state, credential);
    }

    /// [`forget`](Self::forget) under a state lock the caller holds.
    fn forget_locked(&self, state: &mut State, credential: &Credential) {
        if state
            .response
            .as_ref()
            .is_some_and(|response| &response.credential == credential)
        {
            state.set_response(None);
            self.confirmed.lock().clear();
            self.unsettled.lock().clear();
        }
    }

    /// One call that presents the registration's credential. The one place
    /// that applies the rule every such call follows: an answer that says
    /// the hub does not accept the credential drops the registration, and
    /// on a core route so does `not_found` (on an extension route a 404 can
    /// be the extension's own miss).
    async fn credentialed<B: Serialize + ?Sized, T: DeserializeOwned>(
        &self,
        endpoints: &Endpoints,
        method: Method,
        url: Url,
        body: Option<&B>,
        route: Route,
    ) -> Result<T, ClientError> {
        let (_, credential) = self.credential().ok_or(ClientError::NotRegistered)?;
        let answer = endpoints.call(method, url, Some(&credential), body).await;
        if let Err(error) = &answer {
            // The hub restarted and holds this registration from before:
            // not a rejection; the app registers again with the credential.
            if error.code() == Some(ErrorCode::Recovered) {
                self.set_recovered(true);
            }
            let dead = match route {
                Route::Core => owns_nothing(error),
                Route::Extension => credential_rejected(error),
            };
            if dead {
                self.forget(&credential);
            }
        }
        answer
    }
}

/// Which kind of route a credentialed call goes to; see
/// [`Shared::credentialed`].
#[derive(Clone, Copy)]
enum Route {
    Core,
    Extension,
}

/// One register call. Its `Drop` runs on every exit, also when the future
/// is dropped: it clears [`State::acquiring`], and if the call presented a
/// credential and got no answer, it drops the registration. The hub may
/// have committed the re-registration and rotated the credential, so the
/// client cannot know whether it still holds anything; holding a dead
/// credential would answer the hub's probes ok for a registration nobody
/// can use. Failing closed lets the hub free it.
struct Acquiring<'a> {
    shared: &'a Shared,
    presented: Option<Credential>,
    answered: bool,
}

impl<'a> Acquiring<'a> {
    fn start(shared: &'a Shared, presented: Option<Credential>) -> Self {
        shared.state.lock().acquiring = true;
        Self {
            shared,
            presented,
            answered: false,
        }
    }
}

impl Drop for Acquiring<'_> {
    fn drop(&mut self) {
        // One lock for both writes, so no probe sees the flag still set on
        // a registration already dropped.
        let mut state = self.shared.state.lock();
        if !self.answered
            && let Some(credential) = &self.presented
        {
            self.shared.forget_locked(&mut state, credential);
        }
        state.acquiring = false;
    }
}

/// An answer that says the hub does not accept this credential (any more).
fn credential_rejected(error: &ClientError) -> bool {
    match error {
        ClientError::Hub { code, .. } => {
            matches!(code, ErrorCode::Unauthorized | ErrorCode::RegisterAgain)
        }
        ClientError::Unexpected { status, .. } => *status == StatusCode::UNAUTHORIZED,
        _ => false,
    }
}

/// An answer on a core route that says this credential owns nothing on the
/// hub: rejected, or the instance is unknown (404). Not for extension
/// routes, where a 404 can be the extension's own miss.
fn owns_nothing(error: &ClientError) -> bool {
    credential_rejected(error) || error.code() == Some(ErrorCode::NotFound)
}

struct Inner {
    endpoints: Arc<Endpoints>,
    /// Serializes register and unregister calls; holds no data.
    op: tokio::sync::Mutex<()>,
    shared: Arc<Shared>,
    /// The (client velo, hub velo) instance ids of the hub peer that
    /// [`HubClient::register`] last registered.
    hub_peer: parking_lot::Mutex<Option<(InstanceId, InstanceId)>>,
}

impl Drop for Inner {
    fn drop(&mut self) {
        let taken = {
            let mut state = self.shared.state.lock();
            let taken = match state.response {
                Some(_) => state.set_response(None),
                None => None,
            };
            // Close the watch now. A call still in flight holds `Shared`,
            // and the watch would stay open for as long as it runs.
            state.watch = None;
            taken
        };
        let Some(response) = taken else {
            return;
        };
        // Best effort: a program that can await calls `unregister`. Without
        // a runtime there is nothing to send the request on, and a runtime
        // that shuts down drops the task.
        let Ok(runtime) = tokio::runtime::Handle::try_current() else {
            return;
        };
        let endpoints = Arc::clone(&self.endpoints);
        runtime.spawn(async move {
            let _ = delete(&endpoints, response.instance_id, &response.credential).await;
        });
    }
}

/// `DELETE` the registration. Ok when this credential owns nothing there
/// any more: deleted now, unknown to the hub (404), or no longer this
/// credential's (401). In the 401 case the hub may still hold a later
/// registration of the peer whose answer this client lost; the hub's probes
/// remove it, because the client then answers them not ok.
async fn delete(
    endpoints: &Endpoints,
    instance_id: InstanceId,
    credential: &Credential,
) -> Result<(), ClientError> {
    let url = Endpoints::join(&endpoints.control, &protocol::instance_by_id(instance_id))?;
    match endpoints
        .call::<(), ()>(Method::DELETE, url, Some(credential), None)
        .await
    {
        Err(error) if owns_nothing(&error) => Ok(()),
        other => other,
    }
}

/// A client of one hub. Cheap to clone; every clone shares the one
/// registration, and dropping the last clone unregisters it in the
/// background, best effort. Prefer [`unregister`](Self::unregister) where
/// you can await.
#[derive(Clone)]
pub struct HubClient {
    inner: Arc<Inner>,
}

impl std::fmt::Debug for HubClient {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("HubClient")
            .field("public", &self.inner.endpoints.public.as_str())
            .field("control", &self.inner.endpoints.control.as_str())
            .field("registered", &self.is_registered())
            .finish()
    }
}

impl HubClient {
    /// A builder; only the host is required.
    pub fn builder() -> HubClientBuilder {
        HubClientBuilder::default()
    }

    /// The public listener's base URL.
    pub fn public_url(&self) -> &Url {
        &self.inner.endpoints.public
    }

    /// The control listener's base URL.
    pub fn control_url(&self) -> &Url {
        &self.inner.endpoints.control
    }

    /// Peer discovery through this hub, for [`VeloBuilder::discovery`]. It
    /// holds no registration.
    pub fn discovery(&self) -> HubDiscovery {
        HubDiscovery {
            endpoints: Arc::clone(&self.inner.endpoints),
        }
    }

    /// A [`VeloBuilder`] whose discovery is this hub. Add transports, build,
    /// then [`register`](Self::register).
    pub fn velo_builder(&self) -> VeloBuilder {
        Velo::builder().discovery(Arc::new(self.discovery()))
    }

    /// Register `velo` with the hub. First installs the heartbeat handler
    /// on `velo` (replacing one installed before), so the hub's probes are
    /// answered as soon as the hub answers this call. Then as
    /// [`register_peer`](Self::register_peer). Then registers the hub's velo
    /// peer with `velo`, so that `velo` can call the hub by instance id at
    /// once. velo does not ask discovery for such a call. If this step
    /// fails, the client logs a warning and keeps the registration.
    pub async fn register(
        &self,
        velo: &Velo,
        extensions: Extensions,
    ) -> Result<RegisterResponse, ClientError> {
        self.check_peer(velo.instance_id())?;
        velo.register_handler(heartbeat_handler(Arc::downgrade(&self.inner.shared)))
            .map_err(ClientError::Velo)?;
        let response = self.register_peer(velo.peer_info(), extensions).await?;
        if let Some(hub) = response.hub_instance_id {
            self.register_hub_peer(velo, hub).await;
        }
        Ok(response)
    }

    /// Register the hub's velo peer `hub` with `velo`, once for each pair of
    /// ids. One velo instance id names one process, so the same pair has
    /// the same address. A transport can reset its state for a peer that is
    /// registered again (UCX revalidates its endpoints). A hub that
    /// restarted has a new id, so the client registers its peer. The
    /// register answer has the id of the hub but not its address, so this
    /// looks up the address on the public listener. The hub puts its own
    /// entry there when it starts.
    async fn register_hub_peer(&self, velo: &Velo, hub: InstanceId) {
        let pair = (velo.instance_id(), hub);
        if *self.inner.hub_peer.lock() == Some(pair) {
            return;
        }
        let registered = match self
            .inner
            .endpoints
            .lookup(protocol::peers_by_instance(hub))
            .await
        {
            Ok(peer) => velo.register_peer(peer),
            Err(error) => Err(error.into()),
        };
        match registered {
            Ok(()) => *self.inner.hub_peer.lock() = Some(pair),
            // Keep the registration. It is good, and the hub's first probe
            // registers the hub's peer with `velo` (the velo handshake
            // registers the sender). The next `register` tries again.
            Err(error) => tracing::warn!(
                hub = %hub,
                error = %format!("{error:#}"),
                "registered with the hub, but could not register the hub's velo peer"
            ),
        }
    }

    /// Refuse a peer other than the one the client holds.
    fn check_peer(&self, peer: InstanceId) -> Result<Option<Credential>, ClientError> {
        match self.inner.shared.credential() {
            Some((held, _)) if held != peer => Err(ClientError::AlreadyRegistered(held)),
            Some((_, credential)) => Ok(Some(credential)),
            None => Ok(None),
        }
    }

    /// Register `peer`. If the client already holds a registration of this
    /// peer, it presents that credential and the hub replaces the
    /// registration: a new credential and a new epoch, and the old
    /// credential stops working. An answer that says the credential owns
    /// nothing (`unauthorized`, `register_again`) drops the registration
    /// the client held, so the next call registers afresh.
    ///
    /// The registration carries the services the client serves (the
    /// `services` payload; one the caller sets is replaced). It answers
    /// `Ok` once the registration is held: a failure to sync services
    /// changed during the call is left for [`sync_services`](Self::sync_services).
    ///
    /// Cancellation: if this future is dropped, the hub may still commit
    /// the registration. The client then holds nothing, answers the hub's
    /// probes not ok, and the hub removes that registration after
    /// `heartbeat_max_failures` probes; register again after that.
    pub async fn register_peer(
        &self,
        peer: PeerInfo,
        mut extensions: Extensions,
    ) -> Result<RegisterResponse, ClientError> {
        let response = {
            let _op = self.inner.op.lock().await;
            let presented = self.check_peer(peer.instance_id())?;
            let shared = &self.inner.shared;
            // The registration carries the names this client serves, and
            // the hub sets the owner's services to exactly these: after any
            // registration (fresh, re-registered, or on a restarted hub) the
            // hub's set is the client's.
            let serving: <ServicesProtocol as ExtensionProtocol>::Registration =
                shared.serving.lock().clone();
            extensions.insert(
                ServicesProtocol::NAME.to_string(),
                serde_json::to_value(&serving).expect("names serialize"),
            );
            let endpoints = &self.inner.endpoints;
            let url = Endpoints::join(&endpoints.control, protocol::paths::INSTANCES)?;
            let request = RegisterRequest {
                peer,
                extensions: extensions.into_inner(),
            };
            // From here to the answer, no early return: a drop of `call`
            // without an answer means "the request may have reached the hub".
            let mut call = Acquiring::start(shared, presented.clone());
            let answer: Result<RegisterResponse, ClientError> = endpoints
                .call(Method::POST, url, presented.as_ref(), Some(&request))
                .await;
            // Answered means the hub answered (any `ErrorBody`), or the
            // request provably never left (could not connect). Anything else,
            // a timeout, a broken connection, a proxy's 502 or 504, a body
            // that does not decode, may hide a commit the client cannot read:
            // that is no answer, and the guard fails closed.
            call.answered = match &answer {
                Ok(_) | Err(ClientError::Hub { .. }) => true,
                Err(ClientError::Transport(error)) => error.is_connect() || error.is_builder(),
                Err(_) => false,
            };
            match answer {
                Ok(response) => {
                    // Set before `call` clears `acquiring`, so a probe never
                    // finds neither.
                    let cleared = {
                        let mut state = shared.state.lock();
                        state.set_response(Some(response.clone()));
                        state.orphaned = false;
                        *shared.confirmed.lock() = serving;
                        shared.unsettled.lock().clear();
                        state.decide_recovered(false)
                    };
                    shared.publish_recovered(cleared);
                    response
                }
                Err(error) => {
                    if error.code() == Some(ErrorCode::Recovered) {
                        shared.set_recovered(true);
                    }
                    if credential_rejected(&error) {
                        match &presented {
                            Some(credential) => shared.forget(credential),
                            None => shared.state.lock().orphaned = true,
                        }
                    }
                    return Err(error);
                }
            }
        };
        // Names added or dropped while the request ran. The registration is
        // held either way; a failure here stays in the diff for the next
        // pass (`sync_services`).
        let _ = self.sync_services().await;
        Ok(response)
    }

    /// Unregister. Without a registration this does nothing. On failure the
    /// client keeps the registration, so a retry, or the drop, sends the
    /// `DELETE` again.
    pub async fn unregister(&self) -> Result<(), ClientError> {
        let _op = self.inner.op.lock().await;
        let shared = &self.inner.shared;
        let Some((instance_id, credential)) = shared.credential() else {
            return Ok(());
        };
        let endpoints = &self.inner.endpoints;
        let url = Endpoints::join(&endpoints.control, &protocol::instance_by_id(instance_id))?;
        match shared
            .credentialed::<(), ()>(endpoints, Method::DELETE, url, None, Route::Core)
            .await
        {
            Ok(()) => {
                shared.forget(&credential);
                Ok(())
            }
            // Owns nothing there any more; `credentialed` dropped it.
            Err(error) if owns_nothing(&error) => Ok(()),
            Err(error) => Err(error),
        }
    }

    /// Whether the client holds a registration.
    pub fn is_registered(&self) -> bool {
        self.inner.shared.state.lock().response.is_some()
    }

    /// The hub's answer to the registration the client holds: instance id,
    /// the hub's velo instance id, credential and epoch.
    pub fn registration(&self) -> Option<RegisterResponse> {
        self.inner.shared.state.lock().response.clone()
    }

    /// Refresh the registration's liveness over HTTP. The hub's own velo
    /// heartbeat does this for a client registered with
    /// [`register`](Self::register); this is for a hub without velo. An
    /// answer that says the hub no longer has the registration drops it.
    pub async fn send_heartbeat(&self) -> Result<(), ClientError> {
        let shared = &self.inner.shared;
        let (instance_id, _) = shared.credential().ok_or(ClientError::NotRegistered)?;
        let endpoints = &self.inner.endpoints;
        let url = Endpoints::join(
            &endpoints.control,
            &protocol::instance_heartbeat(instance_id),
        )?;
        let answer: HeartbeatResponse = shared
            .credentialed::<(), _>(endpoints, Method::POST, url, None, Route::Core)
            .await?;
        if !answer.acknowledged {
            return Err(ClientError::Unexpected {
                status: StatusCode::OK,
                body: "heartbeat not acknowledged".to_string(),
            });
        }
        Ok(())
    }

    /// Whether the hub restarted since this client registered: a heartbeat
    /// came from another hub id. The hub then holds the registration from
    /// before the restart, and its routes answer `recovered`; call
    /// [`register`](Self::register) again, which presents the credential,
    /// starts a new epoch on the new hub and puts the services back. The
    /// flag clears when a registration succeeds. Wait for it with the
    /// receiver's `wait_for(|restarted| *restarted)` (`changed` would miss a
    /// flag set before the subscription). Copy the value out of a borrow
    /// before you call the client: a client call that changes the flag
    /// waits for every borrow to end.
    pub fn recovered(&self) -> tokio::sync::watch::Receiver<bool> {
        self.inner.shared.recovered.subscribe()
    }

    /// The last hub heartbeat the handler installed by
    /// [`register`](Self::register) answered: its sequence number and when
    /// it arrived. `None` before the first.
    pub fn last_hub_heartbeat(&self) -> Option<(u64, SystemTime)> {
        let shared = &self.inner.shared;
        let at = shared.at_unix_ms.load(Ordering::Acquire);
        (at != 0).then(|| {
            (
                shared.seq.load(Ordering::Acquire),
                UNIX_EPOCH + Duration::from_millis(at),
            )
        })
    }

    /// The hub's descriptor: its id, its velo instance, its extensions.
    pub async fn describe(&self) -> Result<HubDescriptor, ClientError> {
        let endpoints = &self.inner.endpoints;
        let url = Endpoints::join(&endpoints.public, protocol::paths::HUB)?;
        endpoints.call::<(), _>(Method::GET, url, None, None).await
    }

    /// Calls to the routes of the extension named `name`. The `ExtClient`
    /// does not keep the registration alive: once every `HubClient` clone
    /// is dropped, its control calls answer [`ClientError::NotRegistered`].
    pub fn ext(&self, name: &str) -> ExtClient {
        ExtClient {
            endpoints: Arc::clone(&self.inner.endpoints),
            registration: Arc::downgrade(&self.inner.shared),
            root: protocol::extension_root(name),
        }
    }

    /// Calls to the routes of extension `P`, and `P`'s reply in the
    /// registration the client holds. Like [`ext`](Self::ext), it does not
    /// keep the registration alive.
    pub fn ext_typed<P: ExtensionProtocol>(&self) -> TypedExtClient<P> {
        TypedExtClient::new(self.ext(P::NAME), self.inner.shared.watch_registration())
    }
}

/// The client's velo heartbeat handler. It answers ok only while the client
/// holds or is getting a registration, so the hub removes one the client
/// never got. It holds the client's state weakly: velo keeping the handler
/// keeps no registration alive, and a dropped client answers not ok.
///
/// It runs where velo's own tasks run, so a peer on a dedicated runtime
/// answers while its application holds every worker. So nothing in it may
/// wait for the application. It takes the state lock, which no application
/// code runs under. The `recovered` watch is different: a write waits for
/// every borrow, so a task on the application's runtime makes it. That task
/// can wait long for a worker, so it holds the state weakly too.
fn heartbeat_handler(shared: Weak<Shared>) -> Handler {
    Handler::typed_unary_async::<HeartbeatRequest, HeartbeatAck, _, _>(
        HEARTBEAT_HANDLER,
        move |ctx| {
            let shared = shared.clone();
            async move {
                let seq = ctx.input.seq;
                let Some(shared) = shared.upgrade() else {
                    return Ok(HeartbeatAck { seq, ok: false });
                };
                let now = SystemTime::now()
                    .duration_since(UNIX_EPOCH)
                    .map_or(1, |since| since.as_millis().max(1) as u64);
                shared.seq.store(seq, Ordering::Release);
                shared.at_unix_ms.store(now, Ordering::Release);
                let (ok, restarted) = {
                    let mut state = shared.state.lock();
                    let restarted = matches!(
                        (&state.response, ctx.input.hub_id),
                        (Some(response), Some(hub)) if response.hub_id != hub
                    );
                    // Decided under the state lock, as a registration clears
                    // it, so a late probe cannot set it on a fresh
                    // registration. Still ok: the hub holds the registration
                    // from before the restart, and the app re-registers with
                    // its credential. Once per restart: the hub repeats its
                    // probe, and each decision is a task that can wait long.
                    let restarted =
                        (restarted && !state.recovered).then(|| state.decide_recovered(true));
                    (state.answer_ok(), restarted)
                };
                if let Some(restarted) = restarted {
                    let publisher = Arc::downgrade(&shared);
                    ctx.msg.runtime().spawn(async move {
                        if let Some(shared) = publisher.upgrade() {
                            shared.publish_recovered(restarted);
                        }
                    });
                }
                Ok(HeartbeatAck { seq, ok })
            }
        },
    )
    .build()
    .on_task_runtime()
}

/// Peer discovery through a hub's public listener. Cheap to clone. Get one
/// from [`HubClient::discovery`].
#[derive(Debug, Clone)]
pub struct HubDiscovery {
    endpoints: Arc<Endpoints>,
}

impl PeerDiscovery for HubDiscovery {
    fn discover_by_worker_id(
        &self,
        worker_id: WorkerId,
    ) -> BoxFuture<'_, anyhow::Result<PeerInfo>> {
        Box::pin(async move {
            Ok(self
                .endpoints
                .lookup(protocol::peers_by_worker(worker_id))
                .await?)
        })
    }

    fn discover_by_instance_id(
        &self,
        instance_id: InstanceId,
    ) -> BoxFuture<'_, anyhow::Result<PeerInfo>> {
        Box::pin(async move {
            Ok(self
                .endpoints
                .lookup(protocol::peers_by_instance(instance_id))
                .await?)
        })
    }
}

/// JSON calls to one extension's routes, under `/v1/ext/{name}`. Paths are
/// relative to that root (`"/instances/{id}/publish"`). Calls on the
/// control listener carry the registration's credential. With the
/// extension's protocol type, use [`TypedExtClient`] instead. For a route
/// whose body you do not need, decode `serde::de::IgnoredAny`.
#[derive(Debug, Clone)]
pub struct ExtClient {
    endpoints: Arc<Endpoints>,
    registration: Weak<Shared>,
    root: String,
}

/// Which listener an [`ExtClient`] call goes to. Control calls always carry
/// the credential.
#[derive(Clone, Copy)]
enum Listener {
    Public,
    Control,
}

impl ExtClient {
    async fn request<B: Serialize + ?Sized, T: DeserializeOwned>(
        &self,
        method: Method,
        listener: Listener,
        path: &str,
        body: Option<&B>,
    ) -> Result<T, ClientError> {
        let path = format!("{}{path}", self.root);
        match listener {
            Listener::Public => {
                let url = Endpoints::join(&self.endpoints.public, &path)?;
                self.endpoints.call(method, url, None, body).await
            }
            Listener::Control => {
                let shared = self
                    .registration
                    .upgrade()
                    .ok_or(ClientError::NotRegistered)?;
                let url = Endpoints::join(&self.endpoints.control, &path)?;
                shared
                    .credentialed(&self.endpoints, method, url, body, Route::Extension)
                    .await
            }
        }
    }

    /// `GET` on the public listener.
    pub async fn get<T: DeserializeOwned>(&self, path: &str) -> Result<T, ClientError> {
        self.request::<(), _>(Method::GET, Listener::Public, path, None)
            .await
    }

    /// `POST` with a JSON body on the public listener.
    pub async fn post<B: Serialize + ?Sized, T: DeserializeOwned>(
        &self,
        path: &str,
        body: &B,
    ) -> Result<T, ClientError> {
        self.request(Method::POST, Listener::Public, path, Some(body))
            .await
    }

    /// `GET` on the control listener, with the credential.
    pub async fn control_get<T: DeserializeOwned>(&self, path: &str) -> Result<T, ClientError> {
        self.request::<(), _>(Method::GET, Listener::Control, path, None)
            .await
    }

    /// `POST` with a JSON body on the control listener, with the credential.
    pub async fn control_post<B: Serialize + ?Sized, T: DeserializeOwned>(
        &self,
        path: &str,
        body: &B,
    ) -> Result<T, ClientError> {
        self.request(Method::POST, Listener::Control, path, Some(body))
            .await
    }

    /// `DELETE` on the control listener, with the credential.
    pub async fn control_delete<T: DeserializeOwned>(&self, path: &str) -> Result<T, ClientError> {
        self.request::<(), _>(Method::DELETE, Listener::Control, path, None)
            .await
    }
}
