//! From the `gateway` section to one snapshot for each configured gateway.
//! Pure: it takes data and returns data.

use std::collections::HashMap;
use std::net::Ipv4Addr;

use gateway_cp_proto::v1 as pb;
use gateway_state::{BindKey, ListenerKey};

use crate::config::{GatewayConfig, GatewayEntry};
use crate::error::Error;
use crate::snapshot::{GatewayId, Snapshot, parse_gateway_id};

/// Fails on a gateway name that is not `{namespace}/{name}`.
pub fn translate(cfg: &GatewayConfig) -> Result<HashMap<GatewayId, Snapshot>, Error> {
    cfg.gateways
        .iter()
        .map(|gw| {
            let id = parse_gateway_id(&gw.name)?;
            let snapshot = gateway_snapshot(&id, gw);
            Ok((id, snapshot))
        })
        .collect()
}

/// One bind for each listener port, and one listener for each entry.
fn gateway_snapshot(id: &GatewayId, gw: &GatewayEntry) -> Snapshot {
    let mut snapshot = Snapshot::default();
    for l in &gw.listeners {
        let port = l.port.get();
        let bind = bind_name(id, port);
        snapshot
            .binds
            .entry(BindKey::new(&bind))
            .or_insert_with(|| pb::BindUpsert {
                name: bind.clone(),
                address: Ipv4Addr::UNSPECIFIED.to_string(),
                port: u32::from(port),
                bind_protocol: pb::BindProtocol::Http as i32,
            });
        snapshot.listeners.insert(
            ListenerKey::new(BindKey::new(&bind), &l.name),
            pb::ListenerUpsert {
                key: Some(pb::ListenerKey {
                    bind: bind.clone(),
                    name: l.name.clone(),
                }),
                hostname: l.hostname.clone().unwrap_or_default(),
                has_hostname: l.hostname.is_some(),
                tls: None,
            },
        );
    }
    snapshot
}

/// The colon keeps a bind name apart from a listener that is named after
/// a port.
fn bind_name(id: &GatewayId, port: u16) -> String {
    format!("{}/{}:{port}", id.0, id.1)
}

#[cfg(test)]
mod tests {
    use std::num::NonZeroU16;

    use super::*;
    use crate::config::ListenerEntry;

    fn listener(name: &str, port: u16, hostname: Option<&str>) -> ListenerEntry {
        ListenerEntry {
            name: name.to_string(),
            port: NonZeroU16::new(port).unwrap(),
            hostname: hostname.map(str::to_string),
            tls: None,
            pool: "prod/chat".to_string(),
        }
    }

    fn cfg(gateways: &[(&str, Vec<ListenerEntry>)]) -> GatewayConfig {
        GatewayConfig {
            gateways: gateways
                .iter()
                .map(|(name, listeners)| GatewayEntry {
                    name: (*name).to_string(),
                    listeners: listeners.clone(),
                })
                .collect(),
            ..GatewayConfig::default()
        }
    }

    fn id(ns: &str, name: &str) -> GatewayId {
        (ns.to_string(), name.to_string())
    }

    fn listener_key(bind: &str, name: &str) -> ListenerKey {
        ListenerKey::new(BindKey::new(bind), name)
    }

    #[test]
    fn a_gateway_without_listeners_gets_an_empty_snapshot() {
        let world = translate(&cfg(&[("edge/llm", vec![]), ("edge/batch", vec![])])).unwrap();
        assert_eq!(world.len(), 2);
        assert_eq!(world.get(&id("edge", "llm")), Some(&Snapshot::default()));
    }

    #[test]
    fn a_malformed_gateway_name_is_an_error() {
        assert_eq!(
            translate(&cfg(&[("llm", vec![])])),
            Err(Error::GatewayName("llm".to_string())),
        );
    }

    #[test]
    fn a_listener_gives_one_bind_and_one_listener() {
        let world = translate(&cfg(&[(
            "edge/llm",
            vec![listener("http", 8080, Some("llm.example.com"))],
        )]))
        .unwrap();
        let snapshot = &world[&id("edge", "llm")];

        assert_eq!(snapshot.binds.len(), 1);
        assert_eq!(
            snapshot.binds.get(&BindKey::new("edge/llm:8080")),
            Some(&pb::BindUpsert {
                name: "edge/llm:8080".to_string(),
                address: "0.0.0.0".to_string(),
                port: 8080,
                bind_protocol: pb::BindProtocol::Http as i32,
            }),
        );
        assert_eq!(snapshot.listeners.len(), 1);
        assert_eq!(
            snapshot
                .listeners
                .get(&listener_key("edge/llm:8080", "http")),
            Some(&pb::ListenerUpsert {
                key: Some(pb::ListenerKey {
                    bind: "edge/llm:8080".to_string(),
                    name: "http".to_string(),
                }),
                hostname: "llm.example.com".to_string(),
                has_hostname: true,
                tls: None,
            }),
        );
        assert!(snapshot.routes.is_empty());
    }

    #[test]
    fn listeners_on_one_port_share_one_bind() {
        let world = translate(&cfg(&[(
            "edge/llm",
            vec![
                listener("a", 8080, Some("a.example.com")),
                listener("b", 8080, Some("b.example.com")),
                listener("c", 8081, Some("a.example.com")),
            ],
        )]))
        .unwrap();
        let snapshot = &world[&id("edge", "llm")];

        assert_eq!(snapshot.binds.len(), 2);
        assert_eq!(snapshot.listeners.len(), 3);
        for (bind, name) in [
            ("edge/llm:8080", "a"),
            ("edge/llm:8080", "b"),
            ("edge/llm:8081", "c"),
        ] {
            assert!(
                snapshot.listeners.contains_key(&listener_key(bind, name)),
                "{bind} {name}",
            );
        }
    }

    #[test]
    fn a_listener_without_a_hostname_has_no_hostname() {
        let world = translate(&cfg(&[("edge/llm", vec![listener("http", 8080, None)])])).unwrap();
        let l = &world[&id("edge", "llm")].listeners[&listener_key("edge/llm:8080", "http")];
        assert!(!l.has_hostname);
        assert!(l.hostname.is_empty());
    }

    #[test]
    fn two_gateways_on_one_port_each_get_their_own_bind() {
        let world = translate(&cfg(&[
            ("edge/llm", vec![listener("http", 8080, None)]),
            ("edge/batch", vec![listener("http", 8080, None)]),
        ]))
        .unwrap();
        assert!(
            world[&id("edge", "llm")]
                .binds
                .contains_key(&BindKey::new("edge/llm:8080"))
        );
        assert!(
            world[&id("edge", "batch")]
                .binds
                .contains_key(&BindKey::new("edge/batch:8080"))
        );
    }
}
