//! `FleetHandles`: the handles to the fleet's shared state.

use std::sync::Arc;

use crate::blocks::BlockSinks;
use crate::models::ModelIndex;
use crate::pool::PoolRegistry;
use crate::samples::MetricsRegistry;
use crate::workers::Membership;

/// What the router and the control plane read from the fleet.
#[derive(Clone)]
pub struct FleetHandles {
    pub pools: Arc<PoolRegistry>,
    pub models: Arc<ModelIndex>,
    pub scrape: Arc<MetricsRegistry>,
    pub membership: Membership,
    /// The readers of every pool's block events.
    pub block_sinks: BlockSinks,
}
