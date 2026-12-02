// SPDX-FileCopyrightText: Copyright (c) 2025-2026 NVIDIA CORPORATION & AFFILIATES. All rights reserved.
// SPDX-License-Identifier: Apache-2.0

use super::common::{builder, make_peer, post_register, request_with};
use serde::Serialize;
use serde::de::DeserializeOwned;
use serde_json::Value;
use velo_hub::protocol::{ErrorBody, ErrorCode, ExtensionProtocol, RegisterResponse};
use velo_hub::store::Removal;
use velo_hub::{Committed, Extension, Rejection, Txn};

struct FixedReply<T>(T);

impl<T: Serialize + DeserializeOwned + Send + 'static> ExtensionProtocol for FixedReply<T> {
    const NAME: &'static str = "fixed";
    type Registration = ();
    type Reply = T;
}

impl<T: Clone + Serialize + DeserializeOwned + Send + Sync + 'static> Extension for FixedReply<T> {
    type Protocol = Self;
    type Staged = ();

    async fn prepare(&self, _: &Txn<'_>, _: Option<()>) -> Result<(), Rejection> {
        Ok(())
    }

    fn commit(&self, (): (), _: &Committed<'_>) -> Option<T> {
        Some(self.0.clone())
    }

    fn on_removed(&self, _: Removal) {}
}

async fn register_with<T: Clone + Serialize + DeserializeOwned + Send + Sync + 'static>(
    reply: T,
) -> reqwest::Response {
    let hub = builder()
        .extension(FixedReply(reply))
        .serve()
        .await
        .unwrap();
    let body = request_with(&make_peer(), &[(FixedReply::<T>::NAME, Value::Null)]);
    post_register(&hub, &body, None).await
}

async fn assert_reply_refused(response: reqwest::Response) {
    assert_eq!(response.status(), 409);
    let error: ErrorBody = response.json().await.unwrap();
    assert_eq!(error.code, ErrorCode::RegisterAgain);
    assert!(error.message.contains("fixed"), "{}", error.message);
}

#[tokio::test]
#[ignore = "F1: the hub converts a wide integer reply to a float"]
async fn a_wide_integer_reply_keeps_its_value_or_fails_registration() {
    let revision = u128::from(u64::MAX) + 2;
    let response = register_with(revision).await;
    if !response.status().is_success() {
        assert_reply_refused(response).await;
        return;
    }
    let answer: RegisterResponse = response.json().await.unwrap();
    let received = serde_json::from_value::<u128>(answer.extensions["fixed"].clone())
        .expect("a successful reply must decode as the protocol's u128");
    assert_eq!(received, revision);
}

#[tokio::test]
#[ignore = "F2: the reply passes the depth check but the register answer cannot decode"]
async fn a_successful_nested_reply_decodes_inside_the_register_answer() {
    let mut nested = Value::Null;
    for _ in 0..126 {
        nested = Value::Array(vec![nested]);
    }
    let response = register_with(nested.clone()).await;
    if !response.status().is_success() {
        assert_reply_refused(response).await;
        return;
    }
    let body = response.bytes().await.unwrap();
    let answer = serde_json::from_slice::<RegisterResponse>(&body)
        .expect("the client must be able to read a successful register answer");
    assert_eq!(answer.extensions["fixed"], nested);
}

#[tokio::test]
#[ignore = "F3: the reply grows past 64 KiB when the hub writes the answer"]
async fn each_reply_fits_the_size_limit_on_the_wire() {
    #[derive(serde::Deserialize)]
    struct WireAnswer {
        extensions: std::collections::BTreeMap<String, Box<serde_json::value::RawValue>>,
    }

    let samples = vec![1e13_f32; 4096];
    let response = register_with(samples).await;
    if !response.status().is_success() {
        assert_reply_refused(response).await;
        return;
    }
    let answer: WireAnswer = response.json().await.unwrap();
    let wire_bytes = answer.extensions["fixed"].get().len();
    assert!(
        wire_bytes <= 64 * 1024,
        "a successful register answer sent {wire_bytes} bytes for one extension"
    );
}
