// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

//! One error type for every route, mapped to [`ErrorBody`], and the
//! refusal an extension route answers with.

use axum::Json;
use axum::response::{IntoResponse, Response};

use super::authority::AuthorityError;
use super::extension::Rejection;
use crate::protocol::{ErrorBody, ErrorCode};
use crate::store::StoreError;

/// A route's failure: an [`ErrorCode`] and a message. Extension routes may
/// return it too, but an extension that refuses a request returns
/// [`Refusal`].
#[derive(Debug, Clone)]
pub struct HubError {
    code: ErrorCode,
    message: String,
}

impl HubError {
    /// An error with `code`.
    pub fn new(code: ErrorCode, message: impl Into<String>) -> Self {
        Self {
            code,
            message: message.into(),
        }
    }

    /// 400.
    pub fn bad_request(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::BadRequest, message)
    }

    /// 404.
    pub fn not_found(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::NotFound, message)
    }

    /// 503.
    pub fn unavailable(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Unavailable, message)
    }

    /// 500.
    pub fn internal(message: impl Into<String>) -> Self {
        Self::new(ErrorCode::Internal, message)
    }

    /// The code.
    pub fn code(&self) -> ErrorCode {
        self.code
    }
}

impl std::fmt::Display for HubError {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "{:?}: {}", self.code, self.message)
    }
}

impl std::error::Error for HubError {}

impl From<AuthorityError> for HubError {
    fn from(error: AuthorityError) -> Self {
        let code = match error {
            AuthorityError::Unauthorized { .. } => ErrorCode::Unauthorized,
            AuthorityError::Busy { .. } => ErrorCode::Busy,
            AuthorityError::NotFound { .. } => ErrorCode::NotFound,
            AuthorityError::StateChanged { .. } => ErrorCode::RegisterAgain,
            AuthorityError::Recovered { .. } => ErrorCode::Recovered,
            AuthorityError::Unavailable => ErrorCode::Unavailable,
        };
        Self::new(code, error.to_string())
    }
}

impl From<StoreError> for HubError {
    fn from(error: StoreError) -> Self {
        let code = match error {
            StoreError::Conflict { .. } | StoreError::Stale { .. } => ErrorCode::Conflict,
            StoreError::NotFound(_) => ErrorCode::NotFound,
            StoreError::Indeterminate(_) => ErrorCode::Unavailable,
            StoreError::HookInstalled | StoreError::Backend(_) => ErrorCode::Internal,
        };
        Self::new(code, format!("store: {error}"))
    }
}

impl From<Rejection> for HubError {
    fn from(rejection: Rejection) -> Self {
        Self::new(rejection.code, rejection.message)
    }
}

impl IntoResponse for HubError {
    fn into_response(self) -> Response {
        (
            self.code.status(),
            Json(ErrorBody {
                code: self.code,
                message: self.message,
            }),
        )
            .into_response()
    }
}

/// An extension route's refusal: the hub answers 409 with an [`ErrorBody`]
/// whose code is `conflict` and whose message is the reason.
///
/// An extension's own refusals must not be 401 or 404. A client that gets
/// 401 on a call that presents its credential drops its registration,
/// because it cannot tell an extension's 401 from the hub's. A client reads
/// 404 as "no such item", so keep it for a real miss. [`HubError`] can
/// answer any code. This type answers only 409.
///
/// ```
/// use velo_hub::axum::Router;
/// use velo_hub::axum::routing::post;
/// use velo_hub::{Authorized, Refusal};
///
/// async fn take_slot(_auth: Authorized) -> Result<(), Refusal> {
///     Err(Refusal::new("the slot is taken"))
/// }
///
/// let routes: Router = Router::new().route("/instances/{instance_id}/slot", post(take_slot));
/// ```
#[derive(Debug, Clone, PartialEq, Eq)]
pub struct Refusal {
    reason: String,
}

impl Refusal {
    /// A refusal for `reason`, which the client reads as the error message.
    pub fn new(reason: impl Into<String>) -> Self {
        Self {
            reason: reason.into(),
        }
    }

    /// The reason.
    pub fn reason(&self) -> &str {
        &self.reason
    }
}

impl std::fmt::Display for Refusal {
    fn fmt(&self, f: &mut std::fmt::Formatter<'_>) -> std::fmt::Result {
        write!(f, "refused: {}", self.reason)
    }
}

impl std::error::Error for Refusal {}

impl From<Refusal> for HubError {
    fn from(refusal: Refusal) -> Self {
        Self::new(ErrorCode::Conflict, refusal.reason)
    }
}

impl IntoResponse for Refusal {
    fn into_response(self) -> Response {
        HubError::from(self).into_response()
    }
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The reason survives every form a route can return: the accessor,
    /// `Display`, and the `HubError` a `?` converts it into.
    #[test]
    fn a_refusal_keeps_its_reason_in_every_form() {
        let refusal = Refusal::new("the slot is taken");
        assert_eq!(refusal.reason(), "the slot is taken");
        assert_eq!(refusal.to_string(), "refused: the slot is taken");
        let error = HubError::from(refusal);
        assert_eq!(error.code(), ErrorCode::Conflict);
        assert_eq!(error.to_string(), "Conflict: the slot is taken");
    }

    /// The response is 409 with an `ErrorBody` the client decodes: code
    /// `conflict`, and the reason as the message.
    #[tokio::test]
    async fn a_refusal_answers_409_with_an_error_body() {
        let response = Refusal::new("the slot is taken").into_response();
        assert_eq!(response.status(), axum::http::StatusCode::CONFLICT);
        let bytes = axum::body::to_bytes(response.into_body(), usize::MAX)
            .await
            .unwrap();
        let body: ErrorBody = serde_json::from_slice(&bytes).unwrap();
        assert_eq!(body.code, ErrorCode::Conflict);
        assert_eq!(body.message, "the slot is taken");
    }
}
