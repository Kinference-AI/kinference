//! The calls of one request: the pick, then the first token, the final
//! token or an abort. A caller that picked must end the request with
//! `first_token` or `abort`, or the pick's in-flight state stays until the
//! sweep.

use std::time::{Duration, Instant};

use kinference_policy::provider_health::FailureKind;
use tracing::Instrument;

use super::*;
use crate::metrics::PickOutcome;
use crate::observations::FinalTokenReport;

/// What a caller knows about a request when it asks for a pick.
pub struct PickArgs<'a> {
    pub body: &'a [u8],
    pub client_request_id: Option<&'a str>,
    pub qos: Qos,
    pub api_call: ApiCall,
    /// `None` picks across every worker set that serves the model.
    pub pool: Option<&'a kinference_policy::PoolRef>,
    /// Verbatim, including "", which a policy can match.
    pub tenant: &'a str,
}

/// The outcome of a pick. Only `Worker` and `Provider` leave state behind.
#[derive(Debug)]
pub enum PickResult {
    Worker {
        endpoint: String,
        response_id: u64,
        /// The body to forward. `None` means the body that the caller passed.
        body: Option<Vec<u8>>,
        /// The model that the request resolved to.
        model: String,
        /// Why the pick used load alone, when it did.
        degraded: Option<String>,
    },
    Provider {
        pick: ProviderPick,
        response_id: u64,
        body: Vec<u8>,
    },
    /// No ready worker serves the model.
    NoWorkers { model: String },
    /// A policy refused the request.
    PolicyRejected { reason: String, model: String },
    /// The body is not a JSON object, or names no model.
    BadRequest { reason: String, model: String },
}

#[derive(Debug, Clone, Copy, PartialEq, Eq)]
pub enum AbortKind {
    Unspecified,
    /// The caller never sent the request to the destination.
    NotDispatched,
    PullFailed,
    BackendUnresolved,
    BackendUnauthorized,
}

impl AbortKind {
    pub(crate) fn as_label(self) -> &'static str {
        match self {
            Self::Unspecified => "unspecified",
            Self::NotDispatched => "not_dispatched",
            Self::PullFailed => "pull_failed",
            Self::BackendUnresolved => "backend_unresolved",
            Self::BackendUnauthorized => "backend_unauthorized",
        }
    }

    /// The provider failure that the kind reports, if any.
    fn provider_failure(self) -> Option<FailureKind> {
        match self {
            Self::BackendUnresolved => Some(FailureKind::Unresolved),
            Self::BackendUnauthorized => Some(FailureKind::Unauthorized),
            Self::Unspecified | Self::NotDispatched | Self::PullFailed => None,
        }
    }
}

#[derive(Debug, Clone, Copy)]
pub struct AbortReason<'a> {
    pub kind: AbortKind,
    pub detail: &'a str,
}

impl KinferenceService {
    /// Pick a destination for `args.body`, and count the pick.
    pub async fn pick(&self, args: PickArgs<'_>) -> PickResult {
        let start = Instant::now();
        let response_id = self.mint_response_id();
        let identity = kinference_policy::RequestIdentity {
            tenant: args.tenant.to_owned(),
        };
        // `model` is recorded once the pick resolves it.
        let span = tracing::info_span!(
            "pick",
            req = %args.client_request_id.unwrap_or("-"),
            response_id,
            model = tracing::field::Empty,
        );
        let outcome = self
            .pick_and_record(PickInput {
                body: args.body,
                request_id: response_id,
                client_request_id: args.client_request_id,
                qos: args.qos,
                api_call: args.api_call,
                pool_ref: args.pool,
                identity: &identity,
            })
            .instrument(span)
            .await;
        let latency_ms = start.elapsed().as_secs_f64() * 1000.0;

        // An empty body from `pick_and_record` means unchanged.
        let rewritten = |body: Vec<u8>| (!body.is_empty()).then_some(body);
        // A pick on load alone counts as a success: a worker was chosen.
        let (result, counted) = match outcome {
            PickAndRecordOutcome::Ok {
                endpoint,
                response_id,
                body,
                model,
            } => (
                PickResult::Worker {
                    endpoint,
                    response_id,
                    body: rewritten(body),
                    model,
                    degraded: None,
                },
                PickOutcome::Success,
            ),
            PickAndRecordOutcome::Degraded {
                endpoint,
                response_id,
                reason,
                body,
                model,
            } => (
                PickResult::Worker {
                    endpoint,
                    response_id,
                    body: rewritten(body),
                    model,
                    degraded: Some(reason),
                },
                PickOutcome::Success,
            ),
            PickAndRecordOutcome::Provider {
                pick,
                response_id,
                body,
            } => (
                PickResult::Provider {
                    pick,
                    response_id,
                    body,
                },
                PickOutcome::Success,
            ),
            PickAndRecordOutcome::NoWorkers { model } => {
                (PickResult::NoWorkers { model }, PickOutcome::NotFound)
            }
            PickAndRecordOutcome::PolicyRejected { reason, model } => (
                PickResult::PolicyRejected { reason, model },
                PickOutcome::NotFound,
            ),
            PickAndRecordOutcome::BadRequest { reason, model } => (
                PickResult::BadRequest { reason, model },
                PickOutcome::NoOpinion,
            ),
        };
        self.prom
            .record_pick(args.api_call, counted.as_label(), latency_ms);
        result
    }

    /// The first token of a picked request arrived, or its whole response
    /// for a request that does not stream. Releases the in-flight state.
    ///
    /// An `upstream_status` of 0 means no response at all, and releases the
    /// pick like an abort. Returns false for an unknown `response_id`.
    pub fn first_token(
        &self,
        response_id: u64,
        observed_ttft: Duration,
        upstream_status: u16,
    ) -> bool {
        let ttft_ms = u32::try_from(observed_ttft.as_millis()).unwrap_or(u32::MAX);
        let status = i32::from(upstream_status);
        // Before the release, which clears the label that names the provider.
        let was_provider =
            self.observations
                .record_provider_first_token(response_id, ttft_ms, status);
        let known = if upstream_status == 0 {
            tracing::debug!(response_id, "no upstream response; releasing the pick");
            self.abort_request(response_id).0
        } else {
            self.observations.finalize(response_id, ttft_ms, status)
        };
        // A provider pick holds no pending observation for `finalize` to find.
        known || was_provider
    }

    /// The response of a picked request ended. Records the usage and the
    /// inter-token latency. Returns false for an unknown `response_id`, and
    /// still records what it can.
    pub fn final_token(&self, response_id: u64, report: &FinalTokenReport) -> bool {
        self.observations.record_final_token(response_id, report)
    }

    /// Release the state of a picked request that will never complete.
    /// Idempotent: returns false for an unknown or released `response_id`.
    pub fn abort(&self, response_id: u64, reason: AbortReason<'_>) -> bool {
        // Before the release, which clears the label that names the provider.
        if let Some(kind) = reason.kind.provider_failure() {
            self.observations
                .record_provider_abort(response_id, kind, reason.detail);
        }
        let (released, bytes_released) = self.abort_request(response_id);
        self.prom.record_body_aborted(reason.kind.as_label());
        tracing::debug!(
            response_id,
            reason = reason.kind.as_label(),
            detail = %reason.detail,
            released,
            bytes_released,
            "request aborted"
        );
        released
    }
}
