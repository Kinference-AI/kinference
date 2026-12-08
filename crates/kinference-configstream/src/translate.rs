//! From the `gateway` section to one snapshot for each configured gateway.
//! Pure: it takes data and returns data.

use std::collections::HashMap;

use crate::config::GatewayConfig;
use crate::error::Error;
use crate::snapshot::{GatewayId, Snapshot, parse_gateway_id};

/// Fails on a gateway name that is not `{namespace}/{name}`.
pub fn translate(cfg: &GatewayConfig) -> Result<HashMap<GatewayId, Snapshot>, Error> {
    cfg.gateways
        .iter()
        .map(|gw| Ok((parse_gateway_id(&gw.name)?, Snapshot::default())))
        .collect()
}

#[cfg(test)]
mod tests {
    use super::*;
    use crate::config::GatewayEntry;

    fn cfg(names: &[&str]) -> GatewayConfig {
        GatewayConfig {
            gateways: names
                .iter()
                .map(|name| GatewayEntry {
                    name: (*name).to_string(),
                    listeners: Vec::new(),
                })
                .collect(),
            ..GatewayConfig::default()
        }
    }

    #[test]
    fn each_configured_gateway_gets_an_empty_snapshot() {
        let world = translate(&cfg(&["edge/llm", "edge/batch"])).unwrap();
        assert_eq!(world.len(), 2);
        assert_eq!(
            world.get(&("edge".to_string(), "llm".to_string())),
            Some(&Snapshot::default()),
        );
    }

    #[test]
    fn a_malformed_gateway_name_is_an_error() {
        assert_eq!(
            translate(&cfg(&["llm"])),
            Err(Error::GatewayName("llm".to_string())),
        );
    }
}
