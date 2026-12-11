//! Pure functions that turn the fleet kinds of `gateway_cp_proto::v1`
//! into the types that `gateway_state` holds: inference pools, worker
//! sets, workers and the settings of the pick.
//!
//! Like `convert`, each function fails on a missing or invalid field.

use std::sync::Arc;

use gateway_cp_proto::v1 as pb;
use gateway_state::{
    Destination, InferencePool, InferencePoolKey, PickSettings, TenantLabels, Worker, WorkerSet,
};
use kinference_fleet_state::pool::PoolSpec;
use kinference_fleet_state::profile::{PickerConfig, PredictorConfig, TokenizeMode};
use kinference_fleet_state::samples::ModelEntry;
use kinference_fleet_state::workers::{IndexedGroup, WorkerEntry};
use kinference_policy::PoolKey;
use kinference_policy::compile::CompiledPolicy;
use kinference_policy::crd::{ApiFormat, InferencePolicySpec, ModelAlias, ProviderModel};
use kinference_policy::engine::ObjectKey;
use kinference_policy::resolve::ResolvedProvider;

use crate::error::Error;

// ==================== Upserts ====================

/// Compiles the pool's policy from its source.
///
/// # Errors
/// Returns [`Error::MissingField`] for a missing key, policy or
/// destination kind, and [`Error::InvalidPolicy`] when the policy's spec
/// is not valid JSON of an `InferencePolicySpec`.
pub fn inference_pool(msg: pb::InferencePoolUpsert) -> Result<InferencePool, Error> {
    let key = inference_pool_key(
        msg.key
            .ok_or(Error::MissingField("InferencePoolUpsert.key"))?,
    );
    let (policy, policy_source) = match msg
        .policy
        .ok_or(Error::MissingField("InferencePoolUpsert.policy"))?
    {
        pb::inference_pool_upsert::Policy::ServeAsAsked(name) => {
            (CompiledPolicy::serve_as_asked(&name), None)
        }
        pb::inference_pool_upsert::Policy::Source(source) => {
            let spec: InferencePolicySpec =
                serde_json::from_str(&source.spec_json).map_err(|err| Error::InvalidPolicy {
                    pool: key.to_string(),
                    source: err,
                })?;
            (
                CompiledPolicy::compile(&source.name, &spec),
                Some(Arc::new(spec)),
            )
        }
    };
    let destinations = msg
        .destinations
        .into_iter()
        .map(destination)
        .collect::<Result<_, _>>()?;
    Ok(InferencePool {
        key,
        resource_version: msg.resource_version,
        policy: Arc::new(policy),
        policy_source,
        destinations,
    })
}

fn destination(msg: pb::Destination) -> Result<Destination, Error> {
    match msg.kind.ok_or(Error::MissingField("Destination.kind"))? {
        pb::destination::Kind::WorkerSet(key) => Ok(Destination::WorkerSet(worker_set_key(key))),
        pb::destination::Kind::Provider(p) => Ok(Destination::Provider(provider(p)?)),
    }
}

fn provider(msg: pb::ProviderDestination) -> Result<ResolvedProvider, Error> {
    let backend = msg
        .backend
        .ok_or(Error::MissingField("ProviderDestination.backend"))?
        .name;
    let Some((namespace, name)) = backend.split_once('/') else {
        return Err(Error::InvalidValue {
            field: "ProviderDestination.backend",
            value: backend,
        });
    };
    let api = match pb::ApiFormat::try_from(msg.api) {
        Ok(pb::ApiFormat::Openai) => ApiFormat::OpenAI,
        Ok(pb::ApiFormat::Anthropic) => ApiFormat::Anthropic,
        Ok(pb::ApiFormat::Bedrock) => ApiFormat::Bedrock,
        Ok(pb::ApiFormat::VertexAi) => ApiFormat::VertexAI,
        Ok(pb::ApiFormat::AzureOpenai) => ApiFormat::AzureOpenAI,
        Ok(pb::ApiFormat::Unspecified) | Err(_) => {
            return Err(Error::UnsupportedEnum {
                kind: "ApiFormat",
                value: msg.api,
            });
        }
    };
    Ok(ResolvedProvider {
        backend_ref: ObjectKey {
            namespace: namespace.to_string(),
            name: name.to_string(),
        },
        name: msg.name,
        namespace: msg.namespace,
        uid: None,
        labels: msg.labels.into_iter().collect(),
        api,
        path: msg.path,
        models: msg
            .models
            .into_iter()
            .map(|m| ProviderModel {
                name: m.name,
                aliases: m.aliases,
                context_window: m.context_window,
            })
            .collect(),
    })
}

/// # Errors
/// Returns [`Error::MissingField`] for a missing key, predictor or picker,
/// and [`Error::UnsupportedEnum`] for an unknown tokenize mode.
pub fn worker_set(msg: pb::WorkerSetUpsert) -> Result<WorkerSet, Error> {
    let key = worker_set_key(msg.key.ok_or(Error::MissingField("WorkerSetUpsert.key"))?);
    let tokenize_mode = match pb::TokenizeMode::try_from(msg.tokenize_mode) {
        Ok(pb::TokenizeMode::Render) => TokenizeMode::Render,
        Ok(pb::TokenizeMode::Local) => TokenizeMode::Local,
        Ok(pb::TokenizeMode::Compare) => TokenizeMode::Compare,
        Ok(pb::TokenizeMode::Unspecified) | Err(_) => {
            return Err(Error::UnsupportedEnum {
                kind: "TokenizeMode",
                value: msg.tokenize_mode,
            });
        }
    };
    Ok(WorkerSet {
        spec: PoolSpec {
            key,
            name: msg.name,
            profile: msg.profile,
            predictor: predictor(
                msg.predictor
                    .ok_or(Error::MissingField("WorkerSetUpsert.predictor"))?,
            ),
            picker: picker(
                msg.picker
                    .ok_or(Error::MissingField("WorkerSetUpsert.picker"))?,
            ),
            tokenize_mode,
            render_base_url: msg.render_base_url,
            // The control plane scrapes the models. The data plane takes
            // them from each worker's upsert.
            models_refresh_secs: None,
            static_models: None,
        },
        labels: msg.labels.into_iter().collect(),
        aliases: msg
            .aliases
            .into_iter()
            .map(|a| ModelAlias {
                name: a.name,
                aliases: a.aliases,
            })
            .collect(),
        service_name: msg.service_name,
        kv_events_declared: msg.kv_events_declared,
    })
}

// Destructured without `..`, so a new field of the message fails the
// build until the config has it.
fn predictor(msg: pb::Predictor) -> PredictorConfig {
    let pb::Predictor {
        base_ms,
        queue_ms_per_entry,
        attention_uncached_token_ms,
        attention_uncached_per_every_token_ms,
        cache_pressure_penalty_ms,
        saturated_cold_ms_per_entry,
        cache_pressure_saturated_threshold,
        q_running_penalty_peak_ms,
        q_running_penalty_peak_qr,
        q_running_penalty_falloff_qr,
        inflight_concurrent_capacity,
        forward_pass_ms,
        expected_overlap_alpha,
    } = msg;
    PredictorConfig {
        base_ms,
        queue_ms_per_entry,
        attention_uncached_token_ms,
        attention_uncached_per_every_token_ms,
        cache_pressure_penalty_ms,
        saturated_cold_ms_per_entry,
        cache_pressure_saturated_threshold,
        q_running_penalty_peak_ms,
        q_running_penalty_peak_qr,
        q_running_penalty_falloff_qr,
        inflight_concurrent_capacity,
        forward_pass_ms,
        expected_overlap_alpha,
    }
}

fn picker(msg: pb::Picker) -> PickerConfig {
    let pb::Picker {
        top_k_min,
        top_k_fraction,
        inflight_tracking,
        tie_tolerance_ms,
        replication_threshold_pct,
        replication_warm_target,
        replication_warm_threshold_fraction,
    } = msg;
    PickerConfig {
        top_k_min,
        top_k_fraction,
        inflight_tracking,
        tie_tolerance_ms,
        replication_threshold_pct,
        replication_warm_target,
        replication_warm_threshold_fraction,
    }
}

/// # Errors
/// Returns [`Error::MissingField`] when the worker names no worker set.
pub fn worker(msg: pb::WorkerUpsert) -> Result<Worker, Error> {
    let worker_set = worker_set_key(
        msg.worker_set
            .ok_or(Error::MissingField("WorkerUpsert.worker_set"))?,
    );
    let models: Vec<ModelEntry> = msg
        .models
        .into_iter()
        .map(|m| ModelEntry {
            name: m.name,
            max_model_len: m.context_length,
        })
        .collect();
    Ok(Worker {
        id: msg.worker_id,
        worker_set,
        entry: WorkerEntry {
            worker_id_str: msg.name,
            model_name_hint: None,
            current_models: models.iter().map(|m| m.name.clone()).collect(),
            http_url: msg.http_url,
            // The data plane reads only the block size of the group.
            indexed_group: msg.block_size.map(|block_size| IndexedGroup {
                group_idx: 0,
                kind: None,
                block_size,
            }),
            initial_sync_complete: msg.synced,
            kv_events_observed: false,
            score_addr: msg.score_addr,
            engine: None,
            pod_name: None,
            namespace: None,
            node_name: None,
            node_ip: None,
            pod_ip: None,
            availability_zone: None,
            instance_type: None,
        },
        models,
    })
}

/// # Errors
/// Returns [`Error::UnsupportedEnum`] for an unknown tenant label mode.
pub fn pick_settings(msg: pb::PickSettingsUpsert) -> Result<PickSettings, Error> {
    let tenant_labels = match pb::TenantLabelMode::try_from(msg.tenant_label_mode) {
        Ok(pb::TenantLabelMode::None) => TenantLabels::None,
        Ok(pb::TenantLabelMode::All) => TenantLabels::All,
        Ok(pb::TenantLabelMode::Allow) => TenantLabels::Allow(msg.tenant_label_allow),
        Ok(pb::TenantLabelMode::Unspecified) | Err(_) => {
            return Err(Error::UnsupportedEnum {
                kind: "TenantLabelMode",
                value: msg.tenant_label_mode,
            });
        }
    };
    Ok(PickSettings {
        tokenizer_mount_dir: msg.tokenizer_mount_dir,
        tokenizer_warmup: msg.tokenizer_warmup,
        render_pool_max_idle_per_host: msg.render_pool_max_idle_per_host,
        body_max_request_bytes: msg.body_max_request_bytes,
        body_max_total_bytes: msg.body_max_total_bytes,
        tenant_header: msg.tenant_header,
        tenant_labels,
        observation_ttl_secs: msg.observation_ttl_secs,
    })
}

// ==================== Remove keys ====================

pub fn inference_pool_key(msg: pb::InferencePoolKey) -> InferencePoolKey {
    InferencePoolKey::new(msg.namespace, msg.name)
}

pub fn worker_set_key(msg: pb::WorkerSetKey) -> PoolKey {
    PoolKey {
        namespace: msg.namespace,
        name: msg.name,
    }
}

#[cfg(test)]
mod tests;
