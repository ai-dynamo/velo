// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! The wire protocol of a velo hub: paths, request and response bodies,
//! errors, and ids. Serde types on `velo-ext` alone, so a program that speaks
//! the protocol does not build the velo runtime. `velo-hub` re-exports this
//! crate as `velo_hub::protocol`.
//!
//! A hub serves two listeners. The **public** listener carries peer
//! discovery. The **control** listener also carries registration, heartbeat
//! and probe. Extension routes live under [`paths::EXT`]`/{name}`, on the
//! listener the extension puts them on. Request and response bodies are
//! JSON, except the `ok` text of [`paths::HEALTH`] and the empty 204 of a
//! successful unregister. Every error body is an [`ErrorBody`].

use std::collections::{BTreeMap, BTreeSet};

use serde::{Deserialize, Serialize};
use velo_ext::{InstanceId, PeerInfo, WorkerId};

/// Default port of the public listener (peer discovery).
pub const DEFAULT_PUBLIC_PORT: u16 = 1337;

/// Default port of the control listener (registration, heartbeat, probe).
pub const DEFAULT_CONTROL_PORT: u16 = 8337;

/// Header that carries a registration's [`Credential`]. Credentials never
/// appear in URLs, so they do not reach access logs.
pub const CREDENTIAL_HEADER: &str = "x-velo-hub-credential";

/// Name of the velo handler a registrant installs so the hub can probe it.
pub const HEARTBEAT_HANDLER: &str = "velo_hub_heartbeat";

/// URL paths. Path parameters use axum's `{name}` syntax.
pub mod paths {
    /// `GET`: liveness of the hub process. Both listeners.
    pub const HEALTH: &str = "/v1/health";
    /// `GET`: the hub's ids and its extensions. Both listeners.
    pub const HUB: &str = "/v1/hub";
    /// `GET`: look a peer up by instance id. Both listeners.
    pub const PEERS_BY_INSTANCE: &str = "/v1/peers/instance/{instance_id}";
    /// `GET`: look a peer up by worker id. Both listeners.
    pub const PEERS_BY_WORKER: &str = "/v1/peers/worker/{worker_id}";
    /// `POST`: register. `GET`: list registrations. Control listener.
    pub const INSTANCES: &str = "/v1/instances";
    /// `DELETE`: unregister, with the credential. Control listener.
    pub const INSTANCE_BY_ID: &str = "/v1/instances/{instance_id}";
    /// `POST`: refresh liveness, with the credential. Control listener.
    pub const INSTANCE_HEARTBEAT: &str = "/v1/instances/{instance_id}/heartbeat";
    /// `POST`: the hub probes the instance over velo. Control listener.
    pub const INSTANCE_PROBE: &str = "/v1/instances/{instance_id}/probe";
    /// Prefix of every extension's routes: `/v1/ext/{name}/...`.
    pub const EXT: &str = "/v1/ext";
    /// `GET`: names of the services with at least one instance. Both
    /// listeners.
    pub const SERVICES: &str = "/v1/services";
    /// `GET`: the instances of one service. Both listeners.
    pub const SERVICE: &str = "/v1/services/{service}";
    /// `GET`: watch one service as server-sent events. Both listeners.
    pub const SERVICE_WATCH: &str = "/v1/services/{service}/watch";
    /// `PUT` / `DELETE`: add or remove an instance of a service, with the
    /// instance's credential. Control listener.
    pub const SERVICE_INSTANCE: &str = "/v1/services/{service}/instances/{instance_id}";
}

/// `/v1/services/{name}`.
pub fn service(name: &str) -> String {
    format!("/v1/services/{name}")
}

/// `/v1/services/{name}/watch`.
pub fn service_watch(name: &str) -> String {
    format!("/v1/services/{name}/watch")
}

/// `/v1/services/{name}/instances/{id}`.
pub fn service_instance(name: &str, id: InstanceId) -> String {
    format!("/v1/services/{name}/instances/{id}")
}

/// The name of the hub's built-in service directory. A registration's
/// payload under this name is the set of service names the registrant
/// serves; the hub sets the owner's services to exactly that set.
pub const SERVICES_EXTENSION: &str = "services";

/// The wire contract of the hub's built-in service directory. The hub's
/// directory and `velo_hub::client::HubClient` both name it.
pub struct ServicesProtocol;

impl ExtensionProtocol for ServicesProtocol {
    const NAME: &'static str = SERVICES_EXTENSION;
    /// The names the registrant serves, sent as a JSON array. The hub sets
    /// the owner's services to exactly these.
    type Registration = BTreeSet<String>;
    type Reply = ();
}

/// The rule for service names, as error messages state it.
pub const SERVICE_NAME_RULE: &str = "1 to 128 of A-Z a-z 0-9 . _ -, not . or ..";

/// Whether `name` is a valid service name: see [`SERVICE_NAME_RULE`]. A
/// valid name is always one URL path segment.
pub fn is_valid_service_name(name: &str) -> bool {
    // `.` and `..` are dot segments: a URL resolver removes them, so a
    // request for such a name would reach another route (`..` would turn a
    // service's DELETE into an unregister).
    name != "."
        && name != ".."
        && (1..=128).contains(&name.len())
        && name
            .bytes()
            .all(|byte| byte.is_ascii_alphanumeric() || matches!(byte, b'.' | b'_' | b'-'))
}

/// Names of the events of a service watch. Each event's data is JSON:
/// [`WATCH_INITIAL`] carries `[instance_id, ...]`, [`WATCH_ADDED`] and
/// [`WATCH_REMOVED`] one `instance_id`, [`WATCH_DISCONNECTED`] `null`.
pub const WATCH_INITIAL: &str = "initial";
/// See [`WATCH_INITIAL`].
pub const WATCH_ADDED: &str = "added";
/// See [`WATCH_INITIAL`].
pub const WATCH_REMOVED: &str = "removed";
/// See [`WATCH_INITIAL`]. The last event of a stream the hub ends early (the
/// watcher fell behind); the watcher treats its set as stale and watches
/// again.
pub const WATCH_DISCONNECTED: &str = "disconnected";

/// `/v1/peers/instance/{id}`.
pub fn peers_by_instance(id: InstanceId) -> String {
    format!("/v1/peers/instance/{id}")
}

/// `/v1/peers/worker/{id}`.
pub fn peers_by_worker(id: WorkerId) -> String {
    format!("/v1/peers/worker/{}", id.as_u64())
}

/// `/v1/instances/{id}`.
pub fn instance_by_id(id: InstanceId) -> String {
    format!("/v1/instances/{id}")
}

/// `/v1/instances/{id}/heartbeat`.
pub fn instance_heartbeat(id: InstanceId) -> String {
    format!("/v1/instances/{id}/heartbeat")
}

/// `/v1/instances/{id}/probe`.
pub fn instance_probe(id: InstanceId) -> String {
    format!("/v1/instances/{id}/probe")
}

/// `/v1/ext/{name}`, the root of one extension's routes.
pub fn extension_root(name: &str) -> String {
    format!("{}/{name}", paths::EXT)
}

/// The wire contract of one hub extension: its name, what a registrant
/// sends when it opts in, and what the extension answers.
///
/// The hub-side extension (`velo_hub::Extension::Protocol`) and every
/// client of it name the same type, so the two cannot drift apart. The
/// type is serde only, so a client crate needs this crate and not the velo
/// runtime. It is usually a unit struct:
///
/// ```
/// use serde::{Deserialize, Serialize};
/// use velo_hub_ext::ExtensionProtocol;
///
/// pub struct Counter;
///
/// #[derive(Serialize, Deserialize)]
/// pub struct CounterRegistration {
///     pub start: u64,
/// }
///
/// impl ExtensionProtocol for Counter {
///     const NAME: &'static str = "counter";
///     type Registration = CounterRegistration;
///     type Reply = ();
/// }
///
/// assert_eq!(velo_hub_ext::extension_root(Counter::NAME), "/v1/ext/counter");
/// ```
pub trait ExtensionProtocol {
    /// Wire name: 1 to 64 of `a-z 0-9 _ -`, so it is one URL path segment.
    /// The extension's routes mount at [`extension_root`]`(NAME)`, and a
    /// registrant's payload is keyed on it in [`RegisterRequest::extensions`].
    const NAME: &'static str;

    /// What a registrant sends when it opts in. Use `()` for "nothing"
    /// (sent as `null`).
    type Registration: Serialize + serde::de::DeserializeOwned + Send + 'static;

    /// What the extension answers a registrant that opted in, in
    /// [`RegisterResponse::extensions`] under [`NAME`](Self::NAME); read it
    /// with [`RegisterResponse::reply`]. It is
    /// the extension's state at the moment the registrant became a member.
    /// Use `()` for no answer.
    type Reply: Serialize + serde::de::DeserializeOwned + Send + 'static;
}

/// Bearer secret that authorizes the mutations one registration owns:
/// re-register, unregister, heartbeat, and extension mutations.
///
/// The hub mints a new one on every successful registration, and the
/// previous one stops working. The hub's store keeps only a digest of it.
/// `Debug` never prints it.
#[derive(Clone, Serialize, Deserialize)]
#[serde(transparent)]
pub struct Credential(uuid::Uuid);

impl Credential {
    /// A fresh random credential. Only a hub mints one: a client gets its
    /// credential from a registration.
    pub fn generate() -> Self {
        Self(uuid::Uuid::new_v4())
    }

    /// The raw bytes, for the hub's digest and constant-time comparison.
    /// Nothing else has a reason to read them.
    pub fn as_bytes(&self) -> &[u8; 16] {
        self.0.as_bytes()
    }

    /// Parse the value of a [`CREDENTIAL_HEADER`].
    pub fn from_header_str(value: &str) -> Result<Self, InvalidCredential> {
        uuid::Uuid::parse_str(value)
            .map(Self)
            .map_err(|_| InvalidCredential)
    }

    /// The value for a [`CREDENTIAL_HEADER`], marked sensitive so HTTP
    /// stacks that honor the flag keep it out of logs.
    pub fn to_header_value(&self) -> http::HeaderValue {
        let mut value = http::HeaderValue::from_str(&self.0.to_string())
            .expect("a UUID is a valid header value");
        value.set_sensitive(true);
        value
    }
}

/// Equality runs in constant time over the 16 bytes, so a remote caller
/// cannot learn a prefix of a live credential from response timing.
impl PartialEq for Credential {
    fn eq(&self, other: &Self) -> bool {
        let difference = self
            .0
            .as_bytes()
            .iter()
            .zip(other.0.as_bytes())
            .fold(0u8, |acc, (a, b)| acc | (a ^ b));
        difference == 0
    }
}

impl Eq for Credential {}

impl std::fmt::Debug for Credential {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("Credential([REDACTED])")
    }
}

/// A [`CREDENTIAL_HEADER`] value that is not a credential.
#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub struct InvalidCredential;

impl std::fmt::Display for InvalidCredential {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.write_str("invalid credential header")
    }
}

impl std::error::Error for InvalidCredential {}

/// Identity of one successful registration. Unlike the store incarnation it
/// is safe to hand to clients, and every registration gets a new one, so
/// extensions use it to fence state from an earlier registration of the
/// same instance.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, PartialOrd, Ord, Serialize, Deserialize)]
#[serde(transparent)]
pub struct RegistrationEpoch(uuid::Uuid);

impl RegistrationEpoch {
    /// A fresh random epoch.
    pub fn new() -> Self {
        Self(uuid::Uuid::new_v4())
    }

    /// Rebuild an epoch from its UUID, e.g. one read from a store.
    pub const fn from_uuid(value: uuid::Uuid) -> Self {
        Self(value)
    }

    /// The UUID inside.
    pub const fn as_uuid(&self) -> uuid::Uuid {
        self.0
    }
}

impl Default for RegistrationEpoch {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Display for RegistrationEpoch {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// Identity of one hub process, new at each start.
#[derive(Clone, Copy, Debug, PartialEq, Eq, Hash, Serialize, Deserialize)]
#[serde(transparent)]
pub struct HubId(uuid::Uuid);

impl HubId {
    /// A fresh random id.
    pub fn new() -> Self {
        Self(uuid::Uuid::new_v4())
    }
}

impl Default for HubId {
    fn default() -> Self {
        Self::new()
    }
}

impl std::fmt::Display for HubId {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        self.0.fmt(f)
    }
}

/// Body of `POST /v1/instances`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RegisterRequest {
    /// The registrant's velo identity and address.
    pub peer: PeerInfo,
    /// One payload per extension the registrant opts into, keyed by
    /// extension name. An extension that is not named here still sees the
    /// registration, with no payload.
    #[serde(default)]
    pub extensions: BTreeMap<String, serde_json::Value>,
}

/// Body of a successful `POST /v1/instances`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct RegisterResponse {
    /// The registered instance, echoed.
    pub instance_id: InstanceId,
    /// The hub's own velo instance, when the hub runs velo.
    /// `HubClient::register(&velo, ..)` in velo-hub registers this peer with
    /// `velo` itself. A client that registers with `register_peer`, or
    /// speaks the protocol without velo-hub, looks the peer up with
    /// [`peers_by_instance`] and registers it with its velo to reach the
    /// hub over velo.
    #[serde(default)]
    pub hub_instance_id: Option<InstanceId>,
    /// Authorizes this registration's mutations until the next registration.
    pub credential: Credential,
    /// This registration's epoch.
    pub epoch: RegistrationEpoch,
    /// The hub that answered. Its heartbeat probes carry the same id.
    pub hub_id: HubId,
    /// One reply per extension the registrant opted into that answered,
    /// keyed by extension name. Each is the JSON text that the extension's
    /// [`ExtensionProtocol::Reply`] serialized to, unchanged: decode it with
    /// `serde_json::from_str(reply.get())`. A `serde_json::Value` would
    /// change it: a `u128` above `u64::MAX` becomes a float, and a float
    /// can grow. The hub leaves the field out when it is empty, and an
    /// answer without it decodes as empty, so a client and a hub from
    /// before replies still work with each other.
    #[serde(default, skip_serializing_if = "BTreeMap::is_empty")]
    pub extensions: BTreeMap<String, Box<serde_json::value::RawValue>>,
}

impl RegisterResponse {
    /// The reply of extension `P`, decoded as [`ExtensionProtocol::Reply`]
    /// from the JSON text the hub sent.
    pub fn reply<P: ExtensionProtocol>(&self) -> Result<P::Reply, ReplyError> {
        let text = self
            .extensions
            .get(P::NAME)
            .ok_or(ReplyError::Missing { extension: P::NAME })?;
        serde_json::from_str(text.get()).map_err(|source| ReplyError::Decode {
            extension: P::NAME,
            source,
        })
    }
}

/// Why [`RegisterResponse::reply`] has no reply.
#[derive(Debug)]
#[non_exhaustive]
pub enum ReplyError {
    /// The answer has no reply from the extension: the hub is from before
    /// replies, the extension replied nothing, or the registrant did not
    /// opt in.
    Missing {
        /// The extension's name.
        extension: &'static str,
    },
    /// The reply is not the protocol's `Reply`: the client and the hub
    /// disagree on the extension's protocol.
    Decode {
        /// The extension's name.
        extension: &'static str,
        /// Why it did not decode.
        source: serde_json::Error,
    },
}

impl std::fmt::Display for ReplyError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        match self {
            Self::Missing { extension } => write!(
                f,
                "the register answer has no reply from extension {extension:?}"
            ),
            Self::Decode { extension, source } => write!(
                f,
                "the reply of extension {extension:?} does not decode: {source}"
            ),
        }
    }
}

impl std::error::Error for ReplyError {
    fn source(&self) -> Option<&(dyn std::error::Error + 'static)> {
        match self {
            Self::Missing { .. } => None,
            Self::Decode { source, .. } => Some(source),
        }
    }
}

/// Body of a successful peer lookup.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct PeerLookupResponse {
    /// The peer.
    pub peer: PeerInfo,
}

/// Body of a successful `POST /v1/instances/{id}/heartbeat`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct HeartbeatResponse {
    /// `true`: the hub refreshed the registration's liveness.
    pub acknowledged: bool,
}

/// Body of a successful `POST /v1/instances/{id}/probe`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ProbeResponse {
    /// Sequence number the instance echoed.
    pub seq: u64,
    /// Whether the instance reported itself healthy.
    pub ok: bool,
}

/// One registration in `GET /v1/instances`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct InstanceEntry {
    /// The registrant.
    pub peer: PeerInfo,
    /// The extensions it opted into, sorted.
    pub extensions: Vec<String>,
    /// `true` for the hub's own entry, which never expires.
    pub pinned: bool,
}

/// Body of `GET /v1/instances`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ListInstancesResponse {
    /// Every registration the hub holds, including its own.
    pub instances: Vec<InstanceEntry>,
}

/// One extension in `GET /v1/hub`.
#[derive(Debug, Clone, PartialEq, Serialize, Deserialize)]
pub struct ExtensionDescriptor {
    /// Wire name; its routes are under [`extension_root`].
    pub name: String,
    /// Hub-side extensions it needs.
    pub requires: Vec<String>,
    /// Extensions a registrant must also opt into when it opts into this one.
    pub registration_requires: Vec<String>,
    /// Extension-defined description, `null` if it has none.
    #[serde(default)]
    pub descriptor: serde_json::Value,
}

/// Body of `GET /v1/hub`.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct HubDescriptor {
    /// This hub process.
    pub hub_id: HubId,
    /// The hub's velo instance, when it runs velo.
    #[serde(default)]
    pub velo_instance_id: Option<InstanceId>,
    /// Extensions in start order.
    pub extensions: Vec<ExtensionDescriptor>,
}

/// Velo message the hub sends a registrant on each heartbeat probe.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct HeartbeatRequest {
    /// Sequence number, echoed in the ack.
    pub seq: u64,
    /// The probing hub. A registrant that registered with another hub id
    /// learns from it that the hub restarted, and registers again
    /// presenting its credential.
    #[serde(default)]
    pub hub_id: Option<HubId>,
}

/// A registrant's answer to a [`HeartbeatRequest`].
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct HeartbeatAck {
    /// The request's sequence number.
    pub seq: u64,
    /// `true` while the registrant holds a registration with this hub.
    /// `false` (it lost the registration's response, or dropped its client)
    /// counts as a failed probe: after `heartbeat_max_failures` the hub
    /// removes the entry, and the registrant can register again without a
    /// credential.
    pub ok: bool,
}

/// `GET /v1/services`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ServiceListResponse {
    /// Names with at least one instance, sorted.
    pub services: Vec<String>,
}

/// `GET /v1/services/{name}`.
#[derive(Debug, Clone, Default, Serialize, Deserialize)]
pub struct ServiceInstancesResponse {
    /// The instances, sorted. Empty for a name nobody serves.
    pub instances: Vec<InstanceId>,
}

/// Body of every non-2xx response.
#[derive(Debug, Clone, Serialize, Deserialize)]
pub struct ErrorBody {
    /// What a client should do about it.
    pub code: ErrorCode,
    /// Human-readable detail.
    pub message: String,
}

impl std::fmt::Display for ErrorBody {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}: {}", self.code, self.message)
    }
}

impl std::error::Error for ErrorBody {}

/// Stable error codes. Clients act on the code, not the HTTP status.
#[derive(Debug, Clone, Copy, PartialEq, Eq, Serialize, Deserialize)]
#[serde(rename_all = "snake_case")]
pub enum ErrorCode {
    /// 400: the request is malformed or an extension rejected its payload.
    BadRequest,
    /// 401: the credential is missing, stale, or another instance's.
    Unauthorized,
    /// 404: the instance or worker is not registered, or the route does
    /// not exist.
    NotFound,
    /// 405: the route exists, but not for this method.
    MethodNotAllowed,
    /// 409: the request conflicts with the hub's state, for example a
    /// worker id another instance holds, or an extension's rule. Retrying
    /// the same request does not help.
    Conflict,
    /// 409: another mutation of the same instance is in progress, or its
    /// removal is still being delivered. Retry.
    Busy,
    /// 409: the registration failed after the hub had recorded it, so the
    /// hub removed it, including the previous registration. Register again
    /// without a credential.
    RegisterAgain,
    /// 409: the hub restarted and holds this instance's registration from
    /// before, which the presented credential may own. Register again
    /// presenting the credential: the hub checks it against the stored
    /// record and starts a new epoch.
    Recovered,
    /// 503: the hub is starting, stopping, overloaded, or its store has
    /// lost continuity. Retry later.
    Unavailable,
    /// 502: the hub could not reach the instance over velo.
    BadGateway,
    /// 500: an unexpected failure in the hub.
    Internal,
}

impl ErrorCode {
    /// The HTTP status the hub answers with this code.
    pub fn status(self) -> http::StatusCode {
        use http::StatusCode;
        match self {
            Self::BadRequest => StatusCode::BAD_REQUEST,
            Self::Unauthorized => StatusCode::UNAUTHORIZED,
            Self::NotFound => StatusCode::NOT_FOUND,
            Self::MethodNotAllowed => StatusCode::METHOD_NOT_ALLOWED,
            Self::Conflict | Self::Busy | Self::RegisterAgain | Self::Recovered => {
                StatusCode::CONFLICT
            }
            Self::Unavailable => StatusCode::SERVICE_UNAVAILABLE,
            Self::BadGateway => StatusCode::BAD_GATEWAY,
            Self::Internal => StatusCode::INTERNAL_SERVER_ERROR,
        }
    }
}

#[cfg(test)]
mod tests {
    use super::*;
    use velo_ext::WorkerAddress;

    fn peer() -> PeerInfo {
        PeerInfo::new(
            InstanceId::new_v4(),
            WorkerAddress::from_encoded(b"addr".to_vec()),
        )
    }

    #[test]
    fn credential_debug_is_redacted() {
        let credential = Credential(uuid::Uuid::new_v4());
        let shown = format!("{credential:?}");
        assert_eq!(shown, "Credential([REDACTED])");
        assert!(!shown.contains(&credential.0.to_string()));
    }

    #[test]
    fn credential_header_round_trips_and_is_sensitive() {
        let credential = Credential(uuid::Uuid::new_v4());
        let header = credential.to_header_value();
        assert!(header.is_sensitive());
        let parsed = Credential::from_header_str(header.to_str().unwrap()).unwrap();
        assert_eq!(parsed, credential);
        assert_eq!(Credential::from_header_str("nope"), Err(InvalidCredential));
    }

    #[test]
    fn credential_equality_compares_every_byte() {
        let a = Credential(uuid::Uuid::from_u128(1));
        let b = Credential(uuid::Uuid::from_u128(1 << 120));
        assert_ne!(a, b);
        assert_eq!(a, a.clone());
    }

    /// A registrant that opts into no extension may omit the field.
    #[test]
    fn register_request_without_extensions_decodes() {
        let peer = peer();
        let json = format!(r#"{{"peer":{}}}"#, serde_json::to_string(&peer).unwrap());
        let request: RegisterRequest = serde_json::from_str(&json).unwrap();
        assert_eq!(request.peer, peer);
        assert!(request.extensions.is_empty());
    }

    const RESPONSE_UUID: &str = "67e55044-10b1-426f-9247-bb680e5fe0c8";

    fn response_json(extensions: &str) -> String {
        let peer = peer();
        format!(
            r#"{{"instance_id":"{id}","hub_instance_id":null,"credential":"{RESPONSE_UUID}","epoch":"{RESPONSE_UUID}","hub_id":"{RESPONSE_UUID}"{extensions}}}"#,
            id = peer.instance_id(),
        )
    }

    /// A hub from before extension replies sends no `extensions` field. A
    /// new client must still read its answer, with no replies in it. And a
    /// new hub that has no reply to send leaves the field out, so its
    /// answer is byte for byte what an old hub sent.
    #[test]
    fn a_register_response_from_a_hub_without_replies_decodes() {
        let response: RegisterResponse = serde_json::from_str(&response_json("")).unwrap();
        assert!(response.extensions.is_empty());
        let encoded = serde_json::to_string(&response).unwrap();
        assert!(
            !encoded.contains("extensions"),
            "an empty reply map is left out: {encoded}"
        );
    }

    /// A client from before extension replies decodes the answer into a
    /// struct with no `extensions` field. Serde ignores a field it does
    /// not know unless the struct says `deny_unknown_fields`, so an old
    /// client still registers with a new hub, and the copy below is the
    /// old struct, attribute for attribute.
    #[test]
    fn a_client_without_replies_decodes_a_response_that_has_them() {
        #[derive(Deserialize)]
        #[allow(dead_code)]
        struct OldRegisterResponse {
            instance_id: InstanceId,
            #[serde(default)]
            hub_instance_id: Option<InstanceId>,
            credential: Credential,
            epoch: RegistrationEpoch,
            hub_id: HubId,
        }

        let mut response: RegisterResponse = serde_json::from_str(&response_json("")).unwrap();
        response.extensions.insert(
            "tally".to_string(),
            serde_json::value::RawValue::from_string(r#"{"at":7}"#.to_string()).unwrap(),
        );
        let encoded = serde_json::to_string(&response).unwrap();
        assert!(encoded.contains(r#""extensions":{"tally":{"at":7}}"#));
        let old: OldRegisterResponse = serde_json::from_str(&encoded).unwrap();
        assert_eq!(old.instance_id, response.instance_id);
        assert_eq!(old.credential, response.credential);
        let new: RegisterResponse = serde_json::from_str(&encoded).unwrap();
        assert_eq!(new.extensions["tally"].get(), r#"{"at":7}"#);
    }

    #[test]
    fn handler_name_and_header_are_stable() {
        assert_eq!(HEARTBEAT_HANDLER, "velo_hub_heartbeat");
        assert_eq!(CREDENTIAL_HEADER, "x-velo-hub-credential");
    }

    #[test]
    fn heartbeat_messages_round_trip() {
        let request: HeartbeatRequest = serde_json::from_str(
            &serde_json::to_string(&HeartbeatRequest {
                seq: 99,
                hub_id: None,
            })
            .unwrap(),
        )
        .unwrap();
        assert_eq!(request.seq, 99);
        let ack: HeartbeatAck = serde_json::from_str(
            &serde_json::to_string(&HeartbeatAck { seq: 7, ok: true }).unwrap(),
        )
        .unwrap();
        assert_eq!((ack.seq, ack.ok), (7, true));
        assert_eq!(HeartbeatRequest::default().seq, 0);
        assert_eq!(HeartbeatAck::default().seq, 0);
        assert!(!HeartbeatAck::default().ok);
    }

    #[test]
    fn error_codes_use_snake_case_and_map_to_statuses() {
        assert_eq!(
            serde_json::to_string(&ErrorCode::RegisterAgain).unwrap(),
            r#""register_again""#
        );
        assert_eq!(ErrorCode::Busy.status(), http::StatusCode::CONFLICT);
        assert_eq!(
            ErrorCode::Unavailable.status(),
            http::StatusCode::SERVICE_UNAVAILABLE
        );
    }

    /// Moving the protocol into its own crate must not change a byte on the
    /// wire. The literals are what a hub and a client exchange today: a
    /// registration epoch is a bare UUID string, and an error body names its
    /// code in snake case. A field renamed or reordered here breaks every
    /// peer on the other version, so this fails first.
    #[test]
    fn wire_format_is_unchanged() {
        const UUID: &str = "67e55044-10b1-426f-9247-bb680e5fe0c8";
        let uuid = uuid::Uuid::parse_str(UUID).unwrap();

        let epoch = RegistrationEpoch::from_uuid(uuid);
        let epoch_json = format!(r#""{UUID}""#);
        assert_eq!(serde_json::to_string(&epoch).unwrap(), epoch_json);
        assert_eq!(
            serde_json::from_str::<RegistrationEpoch>(&epoch_json).unwrap(),
            epoch
        );

        let error = ErrorBody {
            code: ErrorCode::RegisterAgain,
            message: "registration expired".to_string(),
        };
        let error_json = r#"{"code":"register_again","message":"registration expired"}"#;
        assert_eq!(serde_json::to_string(&error).unwrap(), error_json);
        let decoded: ErrorBody = serde_json::from_str(error_json).unwrap();
        assert_eq!(decoded.code, ErrorCode::RegisterAgain);
        assert_eq!(decoded.message, "registration expired");

        let request = HeartbeatRequest {
            seq: 42,
            hub_id: Some(serde_json::from_str(&epoch_json).unwrap()),
        };
        let request_json = format!(r#"{{"seq":42,"hub_id":"{UUID}"}}"#);
        assert_eq!(serde_json::to_string(&request).unwrap(), request_json);
        let decoded: HeartbeatRequest = serde_json::from_str(&request_json).unwrap();
        assert_eq!(decoded.seq, 42);
        assert_eq!(decoded.hub_id, request.hub_id);
        // A probe from a hub that sends no id still decodes.
        let bare: HeartbeatRequest = serde_json::from_str(r#"{"seq":1}"#).unwrap();
        assert_eq!((bare.seq, bare.hub_id), (1, None));
    }

    #[test]
    fn paths_match_their_helpers() {
        let id = InstanceId::new_v4();
        assert_eq!(
            instance_heartbeat(id),
            paths::INSTANCE_HEARTBEAT.replace("{instance_id}", &id.to_string())
        );
        assert_eq!(extension_root("probe"), "/v1/ext/probe");
    }

    #[test]
    fn every_hub_wire_struct_ignores_unknown_json_keys() {
        fn check<T: Serialize + serde::de::DeserializeOwned>(name: &str, sample: &T) {
            let mut val = serde_json::to_value(sample).unwrap();
            val.as_object_mut()
                .expect(name)
                .insert("__velo_future_key".to_string(), serde_json::json!({"x": 1}));
            let reencoded = serde_json::to_string(&val).unwrap();
            let decoded: T = serde_json::from_str(&reencoded)
                .unwrap_or_else(|e| panic!("{name} rejected unknown key: {e}"));
            assert_eq!(
                serde_json::to_value(&decoded).unwrap(),
                serde_json::to_value(sample).unwrap(),
                "{name} changed value"
            );
        }

        let p = peer();
        let id = p.instance_id();
        let cred = Credential(uuid::Uuid::new_v4());
        let epoch = RegistrationEpoch::from_uuid(uuid::Uuid::new_v4());
        let hub_id = HubId::new();
        let entry = InstanceEntry {
            peer: p.clone(),
            extensions: vec!["svc".to_string()],
            pinned: false,
        };
        let ext = ExtensionDescriptor {
            name: "svc".to_string(),
            requires: vec![],
            registration_requires: vec![],
            descriptor: serde_json::Value::Null,
        };

        check(
            "RegisterRequest",
            &RegisterRequest {
                peer: p.clone(),
                extensions: BTreeMap::new(),
            },
        );
        check(
            "RegisterResponse",
            &RegisterResponse {
                instance_id: id,
                hub_instance_id: Some(id),
                credential: cred,
                epoch,
                hub_id,
                extensions: BTreeMap::from([(
                    "svc".to_string(),
                    serde_json::value::RawValue::from_string("7".to_string()).unwrap(),
                )]),
            },
        );
        check("PeerLookupResponse", &PeerLookupResponse { peer: p });
        check(
            "HeartbeatResponse",
            &HeartbeatResponse { acknowledged: true },
        );
        check("ProbeResponse", &ProbeResponse { seq: 1, ok: true });
        check("InstanceEntry", &entry);
        check(
            "ListInstancesResponse",
            &ListInstancesResponse {
                instances: vec![entry],
            },
        );
        check("ExtensionDescriptor", &ext);
        check(
            "HubDescriptor",
            &HubDescriptor {
                hub_id,
                velo_instance_id: Some(id),
                extensions: vec![ext],
            },
        );
        check(
            "HeartbeatRequest",
            &HeartbeatRequest {
                seq: 1,
                hub_id: Some(hub_id),
            },
        );
        check("HeartbeatAck", &HeartbeatAck { seq: 1, ok: true });
        check(
            "ServiceListResponse",
            &ServiceListResponse {
                services: vec!["a".to_string()],
            },
        );
        check(
            "ServiceInstancesResponse",
            &ServiceInstancesResponse {
                instances: vec![id],
            },
        );
        check(
            "ErrorBody",
            &ErrorBody {
                code: ErrorCode::Busy,
                message: "retry".to_string(),
            },
        );
    }

    /// A client crate defines an extension's wire contract with this crate
    /// alone, and puts its payload in a [`RegisterRequest`] by the
    /// protocol's name.
    #[test]
    fn a_protocol_keys_its_payload_by_name() {
        struct Tally;

        #[derive(Debug, PartialEq, Serialize, Deserialize)]
        struct Start {
            at: u64,
        }

        impl ExtensionProtocol for Tally {
            const NAME: &'static str = "tally";
            type Registration = Start;
            type Reply = ();
        }

        let mut extensions = BTreeMap::new();
        extensions.insert(
            Tally::NAME.to_string(),
            serde_json::to_value(Start { at: 7 }).unwrap(),
        );
        let request = RegisterRequest {
            peer: peer(),
            extensions,
        };
        let decoded: RegisterRequest =
            serde_json::from_str(&serde_json::to_string(&request).unwrap()).unwrap();
        let payload: <Tally as ExtensionProtocol>::Registration =
            serde_json::from_value(decoded.extensions[Tally::NAME].clone()).unwrap();
        assert_eq!(payload, Start { at: 7 });
        assert_eq!(extension_root(Tally::NAME), "/v1/ext/tally");
    }

    /// What the hub answers a member that opted into the "tally" extension.
    #[derive(Debug, PartialEq, Serialize, Deserialize)]
    struct Tallied {
        count: u64,
    }

    struct TallyReplies;

    impl ExtensionProtocol for TallyReplies {
        const NAME: &'static str = "tally";
        type Registration = ();
        type Reply = Tallied;
    }

    fn response_with(extensions: &str) -> RegisterResponse {
        serde_json::from_str(&response_json(extensions)).unwrap()
    }

    /// A client reads its reply as the protocol's `Reply`, by the
    /// protocol's name, and never names the extension by hand.
    #[test]
    fn a_reply_decodes_to_the_protocols_reply_type() {
        let response = response_with(r#","extensions":{"tally":{"count":3},"other":7}"#);
        assert_eq!(
            response.reply::<TallyReplies>().unwrap(),
            Tallied { count: 3 }
        );
    }

    /// No entry is not the same failure as an entry that does not decode.
    /// No entry means a hub from before replies, or an extension that
    /// replied nothing; the error names the extension so the caller can
    /// tell which one.
    #[test]
    fn a_missing_reply_names_the_extension() {
        let error = response_with("").reply::<TallyReplies>().unwrap_err();
        assert!(
            matches!(error, ReplyError::Missing { extension: "tally" }),
            "{error:?}"
        );
        assert!(error.to_string().contains("\"tally\""), "{error}");
    }

    /// An entry of the wrong shape (a client and a hub on two versions of
    /// the protocol) is a decode error, with serde's reason as its source.
    #[test]
    fn a_reply_that_does_not_decode_is_a_distinct_error() {
        let response = response_with(r#","extensions":{"tally":"three"}"#);
        let error = response.reply::<TallyReplies>().unwrap_err();
        assert!(
            matches!(
                error,
                ReplyError::Decode {
                    extension: "tally",
                    ..
                }
            ),
            "{error:?}"
        );
        assert!(std::error::Error::source(&error).is_some());
        assert!(error.to_string().contains("\"tally\""), "{error}");
    }

    /// What a hub answers with text that a `serde_json::Value` would change:
    /// an integer above `u64::MAX`, and raw JSON kept as written.
    #[derive(Debug, Serialize, Deserialize)]
    struct Exact {
        wide: u128,
        raw: Box<serde_json::value::RawValue>,
    }

    struct ExactReplies;

    impl ExtensionProtocol for ExactReplies {
        const NAME: &'static str = "exact";
        type Registration = ();
        type Reply = Exact;
    }

    /// `reply::<P>()` decodes the reply's own text. A trip through
    /// `serde_json::Value` would turn the `u128` into a float that does not
    /// decode, sort the raw object's keys, and rewrite `2.50` and `1e+13`.
    #[test]
    fn a_reply_decodes_from_its_exact_text() {
        let raw = r#"{"b":1e+13,"a":[1,2.50]}"#;
        let response = response_with(&format!(
            r#","extensions":{{"exact":{{"wide":18446744073709551617,"raw":{raw}}}}}"#
        ));
        let reply = response.reply::<ExactReplies>().unwrap();
        assert_eq!(reply.wide, u128::from(u64::MAX) + 2);
        assert_eq!(reply.raw.get(), raw);
    }

    /// The service directory's client and the hub both name
    /// [`ServicesProtocol`], and its payload stays a JSON array of names:
    /// clients that predate the protocol type send exactly these bytes.
    #[test]
    fn the_services_payload_is_a_list_of_names() {
        assert_eq!(ServicesProtocol::NAME, SERVICES_EXTENSION);
        let names: <ServicesProtocol as ExtensionProtocol>::Registration =
            ["workers".to_string(), "api".to_string()].into();
        let json = serde_json::to_string(&names).unwrap();
        assert_eq!(json, r#"["api","workers"]"#);
        let decoded: <ServicesProtocol as ExtensionProtocol>::Registration =
            serde_json::from_str(&json).unwrap();
        assert_eq!(decoded, names);
    }
}
