//! The resources that every gatewayd of the release receives, grouped by
//! kind, and the difference between two snapshots.
//!
//! `diff` orders its passes secret, extension, worker set, worker,
//! inference pool. The order is a convention: the data plane's store
//! accepts the kinds in any order.

use std::collections::{HashMap, HashSet};
use std::hash::Hash;

use gateway_cp_proto::v1 as pb;
use gateway_state::{ExtensionKey, InferencePoolKey, SecretKey};
use kinference_policy::PoolKey;

#[derive(Debug, Default, Clone, PartialEq)]
pub struct Snapshot {
    pub secrets: HashMap<SecretKey, pb::SecretUpsert>,
    pub extensions: HashMap<ExtensionKey, pb::ExtensionUpsert>,
    pub inference_pools: HashMap<InferencePoolKey, pb::InferencePoolUpsert>,
    pub worker_sets: HashMap<PoolKey, pb::WorkerSetUpsert>,
    pub workers: HashMap<u64, pb::WorkerUpsert>,
}

impl Snapshot {
    /// Every resource as an upsert, in the order of `diff`.
    pub fn upserts(&self) -> Vec<pb::Upsert> {
        let mut upserts = Vec::new();
        let mut removes = Vec::new();
        diff_into(&Self::default(), self, &mut upserts, &mut removes);
        debug_assert!(removes.is_empty());
        upserts
    }
}

/// The one update that moves a data plane from `prev` to `next`, or `None`
/// when the snapshots are equal.
pub fn diff(prev: &Snapshot, next: &Snapshot) -> Option<pb::ConfigUpdate> {
    let mut upserts: Vec<pb::Upsert> = Vec::new();
    let mut removes: Vec<pb::Remove> = Vec::new();
    diff_into(prev, next, &mut upserts, &mut removes);

    if upserts.is_empty() && removes.is_empty() {
        return None;
    }
    Some(pb::ConfigUpdate {
        upserts,
        removes,
        sync_complete: false,
        block_batches: Vec::new(),
    })
}

fn diff_into(
    prev: &Snapshot,
    next: &Snapshot,
    upserts: &mut Vec<pb::Upsert>,
    removes: &mut Vec<pb::Remove>,
) {
    use pb::remove::Key;
    use pb::upsert::Body;

    diff_secrets(prev, next, upserts, removes);
    diff_extensions(prev, next, upserts, removes);

    let (ups, rms) = diff_map(&prev.worker_sets, &next.worker_sets);
    upserts.extend(ups.map(|s| upsert(Body::WorkerSet(s.clone()))));
    removes.extend(rms.map(|k| remove(Key::WorkerSet(worker_set_key(k)))));

    let (ups, rms) = diff_map(&prev.workers, &next.workers);
    upserts.extend(ups.map(|w| upsert(Body::Worker(w.clone()))));
    removes.extend(rms.map(|id| remove(Key::Worker(pb::WorkerKey { worker_id: *id }))));

    let (ups, rms) = diff_map(&prev.inference_pools, &next.inference_pools);
    upserts.extend(ups.map(|p| upsert(Body::InferencePool(p.clone()))));
    removes.extend(rms.map(|k| {
        remove(Key::InferencePool(pb::InferencePoolKey {
            namespace: k.namespace.clone(),
            name: k.name.clone(),
        }))
    }));
}

fn upsert(body: pb::upsert::Body) -> pb::Upsert {
    pb::Upsert { body: Some(body) }
}

fn remove(key: pb::remove::Key) -> pb::Remove {
    pb::Remove { key: Some(key) }
}

pub(crate) fn worker_set_key(key: &PoolKey) -> pb::WorkerSetKey {
    pb::WorkerSetKey {
        namespace: key.namespace.clone(),
        name: key.name.clone(),
    }
}

/// The values of `next` that `prev` lacks or holds with another value, and
/// the keys of `prev` that `next` lacks.
fn diff_map<'a, K: Eq + Hash, V: PartialEq>(
    prev: &'a HashMap<K, V>,
    next: &'a HashMap<K, V>,
) -> (impl Iterator<Item = &'a V>, impl Iterator<Item = &'a K>) {
    let upserts = next
        .iter()
        .filter(|(k, v)| prev.get(k) != Some(v))
        .map(|(_, v)| v);
    let removes = prev.keys().filter(|k| !next.contains_key(k));
    (upserts, removes)
}

fn diff_secrets(
    prev: &Snapshot,
    next: &Snapshot,
    upserts: &mut Vec<pb::Upsert>,
    removes: &mut Vec<pb::Remove>,
) {
    let keys: HashSet<&SecretKey> = prev.secrets.keys().chain(next.secrets.keys()).collect();
    for k in keys {
        match (prev.secrets.get(k), next.secrets.get(k)) {
            (Some(p), Some(n)) if p == n => {}
            (_, Some(n)) => upserts.push(pb::Upsert {
                body: Some(pb::upsert::Body::Secret(n.clone())),
            }),
            (Some(_), None) => removes.push(pb::Remove {
                key: Some(pb::remove::Key::Secret(pb::SecretKey {
                    namespace: k.namespace.clone(),
                    name: k.name.clone(),
                })),
            }),
            (None, None) => unreachable!(),
        }
    }
}

fn diff_extensions(
    prev: &Snapshot,
    next: &Snapshot,
    upserts: &mut Vec<pb::Upsert>,
    removes: &mut Vec<pb::Remove>,
) {
    let keys: HashSet<&ExtensionKey> = prev
        .extensions
        .keys()
        .chain(next.extensions.keys())
        .collect();
    for k in keys {
        match (prev.extensions.get(k), next.extensions.get(k)) {
            (Some(p), Some(n)) if p == n => {}
            (_, Some(n)) => upserts.push(pb::Upsert {
                body: Some(pb::upsert::Body::Extension(n.clone())),
            }),
            (Some(_), None) => removes.push(pb::Remove {
                key: Some(pb::remove::Key::Extension(pb::ExtensionKey {
                    namespace: k.namespace.clone(),
                    name: k.name.clone(),
                })),
            }),
            (None, None) => unreachable!(),
        }
    }
}

#[cfg(test)]
mod tests;
