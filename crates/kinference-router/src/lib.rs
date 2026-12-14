//! The router: the request path from a request body to a chosen endpoint.
//!
//! [`service::KinferenceService`] is built once from the pick settings and
//! the fleet's handles. `service::calls` holds the calls of one request. A
//! pick is five typed steps in `service::lifecycle`, and only its commit
//! writes state. The picker is pure.
//!
//! - [`error`][]: the router's error type.
//! - [`metrics`][]: `RouterMetrics` and the tenant label policy.
//! - [`observations`][]: per-pick state kept until the caller reports, and the
//!   predicted-versus-observed event.
//! - [`pick_body`][]: rewrites of the request body that a pick returns.
//! - [`picker`][]: the wait-time predictor and the top-K picker.
//! - [`service`][]: the service and its parts: scoring, the pick lifecycle,
//!   the policy driver and observations.
//! - [`tokenizer`][]: the `Tokenizer` trait and its backends: in-process,
//!   vLLM's `/render`, and the comparison of the two.
//! - `warn_once`: a latch that logs a repeating failure once per cause.

pub mod error;
pub mod metrics;
pub mod observations;
pub mod pick_body;
pub mod picker;
pub mod service;
pub mod tokenizer;
mod warn_once;

pub use error::Error;
