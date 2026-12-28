//! `GET /v1/models`: the model names that a client can send, as JSON.
//!
//! A client derives this path and its completion paths from one base
//! URL, so the request port answers it, not the admin listener. The
//! body suits a client of either API: it has the fields of Anthropic's
//! list (`data`, `has_more`, `first_id`, `last_id`, and for each model
//! `type`, `id`, `display_name`, `created_at`) and of OpenAI's
//! (`object`, `data`, and for each model `object`, `id`, `created`,
//! `owned_by`).
//!
//! The list comes from the fleet state that the config stream sends:
//! each model name that a ready worker serves, and each alias that a
//! worker set declares for such a name. The router accepts both,
//! because an alias adds a name and the worker's own model name stays
//! routable. The list leaves out a model whose workers aren't ready
//! yet, and the models of an `InferenceProvider`.
//!
//! The answer names no worker set, worker or endpoint, so it is safe
//! to hand to a client. The handler ignores the paging parameters
//! (`limit`, `after_id`, `before_id`) and answers with the whole list.

use std::convert::Infallible;

use bytes::Bytes;
use gateway_state::{ClientModel, Store};
use http::header;
use http::{Method, Response, StatusCode};
use http_body_util::{BodyExt, Full};
use serde::Serialize;

use super::access::RequestOutcome;
use super::http::{ResponseBody, synthesize_status};
use crate::metrics::Reason;

/// Kinference doesn't know when a model was released, so every model
/// has the epoch in `created` and `created_at`.
const CREATED_AT: &str = "1970-01-01T00:00:00Z";

/// `GET /v1/models`, answered without a pick. `HEAD` gets the same
/// response; every other method gets a 405 that names `GET, HEAD`.
pub(super) fn serve(store: &Store, method: &Method) -> (Response<ResponseBody>, RequestOutcome) {
    if method == Method::GET || method == Method::HEAD {
        let list = model_list(store.fleet().client_models());
        (
            json_response(&list),
            RequestOutcome::short_circuit(Reason::Ok),
        )
    } else {
        (
            method_not_allowed(),
            RequestOutcome::short_circuit(Reason::NoRoute),
        )
    }
}

/// The `/v1/models` body.
#[derive(Debug, Serialize)]
struct ModelList {
    object: &'static str,
    /// Sorted by `id`.
    data: Vec<Model>,
    has_more: bool,
    first_id: Option<String>,
    last_id: Option<String>,
}

/// One name a client can send as `model`.
#[derive(Debug, Serialize)]
struct Model {
    id: String,
    /// Anthropic's discriminator.
    r#type: &'static str,
    /// OpenAI's discriminator.
    object: &'static str,
    display_name: String,
    created: u64,
    created_at: &'static str,
    owned_by: &'static str,
    /// The smallest `max_model_len`, in tokens, across the workers that
    /// serve the name, or `null` when no worker reported one.
    context_window: Option<u32>,
    /// `context_window` under the name that Anthropic's list gives it.
    max_input_tokens: Option<u32>,
}

fn model_list(models: Vec<ClientModel>) -> ModelList {
    let data: Vec<Model> = models
        .into_iter()
        .map(|m| Model {
            id: m.name.clone(),
            r#type: "model",
            object: "model",
            display_name: m.name,
            created: 0,
            created_at: CREATED_AT,
            owned_by: "kinference",
            context_window: m.context_window,
            max_input_tokens: m.context_window,
        })
        .collect();
    ModelList {
        object: "list",
        has_more: false,
        first_id: data.first().map(|m| m.id.clone()),
        last_id: data.last().map(|m| m.id.clone()),
        data,
    }
}

fn json_response(list: &ModelList) -> Response<ResponseBody> {
    let body = serde_json::to_vec(list).expect("the model list serializes");
    let body = Full::new(Bytes::from(body))
        .map_err(|never: Infallible| match never {})
        .boxed_unsync();
    Response::builder()
        .status(StatusCode::OK)
        .header(header::CONTENT_TYPE, "application/json")
        .body(body)
        .expect("synthesized response is well-formed")
}

fn method_not_allowed() -> Response<ResponseBody> {
    let mut resp = synthesize_status(StatusCode::METHOD_NOT_ALLOWED);
    resp.headers_mut()
        .insert(header::ALLOW, http::HeaderValue::from_static("GET, HEAD"));
    resp
}

#[cfg(test)]
mod tests {
    use super::*;

    /// The body suits an Anthropic client and an OpenAI client, and names
    /// nothing about the fleet behind a model.
    #[test]
    fn the_body_suits_an_anthropic_client_and_an_openai_client() {
        let list = model_list(vec![
            ClientModel {
                name: "gemma".into(),
                context_window: Some(8192),
            },
            ClientModel {
                name: "small".into(),
                context_window: None,
            },
        ]);
        let body = serde_json::to_value(&list).unwrap();
        assert_eq!(
            body,
            serde_json::json!({
                "object": "list",
                "data": [
                    {
                        "id": "gemma",
                        "type": "model",
                        "object": "model",
                        "display_name": "gemma",
                        "created": 0,
                        "created_at": "1970-01-01T00:00:00Z",
                        "owned_by": "kinference",
                        "context_window": 8192,
                        "max_input_tokens": 8192,
                    },
                    {
                        "id": "small",
                        "type": "model",
                        "object": "model",
                        "display_name": "small",
                        "created": 0,
                        "created_at": "1970-01-01T00:00:00Z",
                        "owned_by": "kinference",
                        "context_window": null,
                        "max_input_tokens": null,
                    },
                ],
                "has_more": false,
                "first_id": "gemma",
                "last_id": "small",
            })
        );
        assert!(!body.to_string().contains("a-worker-set"));
    }

    /// An empty fleet gives an empty list, with null ends.
    #[test]
    fn an_empty_fleet_gives_an_empty_list() {
        let body = serde_json::to_value(model_list(Vec::new())).unwrap();
        assert_eq!(body["data"], serde_json::json!([]));
        assert_eq!(body["first_id"], serde_json::Value::Null);
        assert_eq!(body["last_id"], serde_json::Value::Null);
    }
}
