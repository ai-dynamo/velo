// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! Typed opt-in and extension calls: [`Extensions`], [`TypedExtClient`]
//! and [`ReplyWatch`].

use std::collections::BTreeMap;
use std::marker::PhantomData;

use serde::Serialize;
use serde::de::DeserializeOwned;

use super::{ClientError, ExtClient};
use crate::protocol::{ExtensionProtocol, RegisterResponse, RegistrationEpoch};

/// The extensions a registration opts into: one JSON payload per extension,
/// keyed by the extension's name. Build it with [`with`](Self::with) from an
/// extension's [`ExtensionProtocol`], so the name and the payload type come
/// from the protocol; [`insert`](Self::insert) is for a caller without it.
///
/// ```
/// # use velo_hub::protocol::ExtensionProtocol;
/// # struct Counter;
/// # impl ExtensionProtocol for Counter {
/// #     const NAME: &'static str = "counter";
/// #     type Registration = u64;
/// #     type Reply = u64;
/// # }
/// use velo_hub::client::Extensions;
/// let extensions = Extensions::new().with::<Counter>(7)?;
/// assert_eq!(extensions.get("counter"), Some(&serde_json::json!(7)));
/// # Ok::<(), serde_json::Error>(())
/// ```
#[derive(Debug, Clone, Default, PartialEq)]
pub struct Extensions(BTreeMap<String, serde_json::Value>);

impl Extensions {
    /// No extensions.
    pub fn new() -> Self {
        Self::default()
    }

    /// Opt into extension `P` with `payload`, under `P::NAME`. Replaces a
    /// payload set for that name before.
    ///
    /// # Errors
    ///
    /// The payload goes on the wire as a `serde_json::Value`, so this fails
    /// when the payload does not serialize to one. That includes a payload
    /// that serializes to JSON but holds a number a `Value` cannot hold.
    /// Without serde_json's `arbitrary_precision` feature, an integer above
    /// `u64::MAX` or below `i64::MIN` fails with serde_json's "number out of
    /// range" error. With that feature enabled anywhere in this build, a
    /// `Value` holds any JSON number, and `with` keeps such an integer
    /// exact. The hub reads the payload into its own `Value`, so the
    /// integer reaches the extension exactly only when the hub's build
    /// enables the feature too.
    pub fn with<P: ExtensionProtocol>(
        mut self,
        payload: P::Registration,
    ) -> Result<Self, serde_json::Error> {
        self.0
            .insert(P::NAME.to_string(), serde_json::to_value(payload)?);
        Ok(self)
    }

    /// Opt into extension `name` with a JSON payload. Returns the payload
    /// set for that name before.
    pub fn insert(
        &mut self,
        name: impl Into<String>,
        payload: serde_json::Value,
    ) -> Option<serde_json::Value> {
        self.0.insert(name.into(), payload)
    }

    /// The payload for extension `name`.
    pub fn get(&self, name: &str) -> Option<&serde_json::Value> {
        self.0.get(name)
    }

    /// The payloads by extension name, as
    /// [`RegisterRequest::extensions`](crate::protocol::RegisterRequest::extensions)
    /// carries them.
    pub fn into_inner(self) -> BTreeMap<String, serde_json::Value> {
        self.0
    }
}

impl From<BTreeMap<String, serde_json::Value>> for Extensions {
    fn from(payloads: BTreeMap<String, serde_json::Value>) -> Self {
        Self(payloads)
    }
}

/// [`ExtClient`] for the extension of protocol `P`, from
/// [`HubClient::ext_typed`](super::HubClient::ext_typed). It adds `P`'s
/// reply: the extension's state at the moment the client's registration
/// became a member.
pub struct TypedExtClient<P> {
    ext: ExtClient,
    registration: tokio::sync::watch::Receiver<Option<RegisterResponse>>,
    protocol: PhantomData<fn() -> P>,
}

// By hand: a derive would require `P: Clone + Debug`, and a protocol is
// usually a bare unit struct.
impl<P> Clone for TypedExtClient<P> {
    fn clone(&self) -> Self {
        Self {
            ext: self.ext.clone(),
            registration: self.registration.clone(),
            protocol: PhantomData,
        }
    }
}

impl<P: ExtensionProtocol> std::fmt::Debug for TypedExtClient<P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("TypedExtClient")
            .field("extension", &P::NAME)
            .finish_non_exhaustive()
    }
}

impl<P: ExtensionProtocol> TypedExtClient<P> {
    pub(super) fn new(
        ext: ExtClient,
        registration: tokio::sync::watch::Receiver<Option<RegisterResponse>>,
    ) -> Self {
        Self {
            ext,
            registration,
            protocol: PhantomData,
        }
    }

    /// The untyped client of the same extension.
    pub fn untyped(&self) -> &ExtClient {
        &self.ext
    }

    /// `P`'s reply in the registration the client holds now.
    /// [`ClientError::NotRegistered`] without a registration, and
    /// [`ClientError::Reply`] when the answer has no reply of `P` or it does
    /// not decode.
    pub fn reply(&self) -> Result<P::Reply, ClientError> {
        // Copy out first: the guard would live to the end of a statement
        // that decodes, and a decoder is the caller's code.
        let registration = self.registration.borrow().clone();
        decode_reply::<P>(registration)
    }

    /// The epoch of the registration the client holds now, `None` while it
    /// holds none. Like the reply, it reads the client's registration
    /// without holding it, so a caller can check that a push or a reply
    /// names the registration that the client still holds.
    pub fn epoch(&self) -> Option<RegistrationEpoch> {
        self.registration
            .borrow()
            .as_ref()
            .map(|registration| registration.epoch)
    }

    /// Follow `P`'s reply as the registration changes: a new registration
    /// (after a hub restart, say) brings a new reply, and a lost one shows
    /// as [`ClientError::NotRegistered`]. Its first
    /// [`changed`](ReplyWatch::changed) returns at once with the current
    /// reply, so a caller that read [`reply`](Self::reply) before cannot
    /// miss a registration made between the two calls.
    pub fn watch_reply(&self) -> ReplyWatch<P> {
        // Unseen, not "seen as of now": a clone would start from whatever
        // this client last saw, and "seen now" would hide a registration
        // that the caller's last `reply()` did not read.
        let mut registration = self.registration.clone();
        registration.mark_changed();
        ReplyWatch {
            registration,
            protocol: PhantomData,
        }
    }

    /// `GET` on the public listener.
    pub async fn get<T: DeserializeOwned>(&self, path: &str) -> Result<T, ClientError> {
        self.ext.get(path).await
    }

    /// `POST` with a JSON body on the public listener.
    pub async fn post<B: Serialize + ?Sized, T: DeserializeOwned>(
        &self,
        path: &str,
        body: &B,
    ) -> Result<T, ClientError> {
        self.ext.post(path, body).await
    }

    /// `GET` on the control listener, with the credential.
    pub async fn control_get<T: DeserializeOwned>(&self, path: &str) -> Result<T, ClientError> {
        self.ext.control_get(path).await
    }

    /// `POST` with a JSON body on the control listener, with the credential.
    pub async fn control_post<B: Serialize + ?Sized, T: DeserializeOwned>(
        &self,
        path: &str,
        body: &B,
    ) -> Result<T, ClientError> {
        self.ext.control_post(path, body).await
    }

    /// `DELETE` on the control listener, with the credential.
    pub async fn control_delete<T: DeserializeOwned>(&self, path: &str) -> Result<T, ClientError> {
        self.ext.control_delete(path).await
    }
}

/// `P`'s reply as the client's registration changes, from
/// [`TypedExtClient::watch_reply`]. It holds no registration.
pub struct ReplyWatch<P> {
    registration: tokio::sync::watch::Receiver<Option<RegisterResponse>>,
    protocol: PhantomData<fn() -> P>,
}

impl<P> Clone for ReplyWatch<P> {
    fn clone(&self) -> Self {
        Self {
            registration: self.registration.clone(),
            protocol: PhantomData,
        }
    }
}

impl<P: ExtensionProtocol> std::fmt::Debug for ReplyWatch<P> {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        f.debug_struct("ReplyWatch")
            .field("extension", &P::NAME)
            .finish_non_exhaustive()
    }
}

impl<P: ExtensionProtocol> ReplyWatch<P> {
    /// The reply now, as [`TypedExtClient::reply`] reads it, and mark it
    /// seen.
    pub fn current(&mut self) -> Result<P::Reply, ClientError> {
        let registration = self.registration.borrow_and_update().clone();
        decode_reply::<P>(registration)
    }

    /// Wait until the registration changes, then read the reply as
    /// [`current`](Self::current) does. Changes that come quickly between
    /// two calls show as one, the last, so a registration can be skipped.
    /// `None` once every clone of the [`HubClient`](super::HubClient) is
    /// dropped. A client dropped while registered first drops its
    /// registration, so a watch that has not seen that yet gets
    /// [`ClientError::NotRegistered`] once before `None`.
    pub async fn changed(&mut self) -> Option<Result<P::Reply, ClientError>> {
        self.registration.changed().await.ok()?;
        Some(self.current())
    }
}

/// `P`'s reply in `registration`. The caller copies the registration out of
/// the watch first, so the decode holds no lock: a decoder that waits for
/// the client to drop would deadlock with the drop's write of the watch.
fn decode_reply<P: ExtensionProtocol>(
    registration: Option<RegisterResponse>,
) -> Result<P::Reply, ClientError> {
    Ok(registration
        .ok_or(ClientError::NotRegistered)?
        .reply::<P>()?)
}
