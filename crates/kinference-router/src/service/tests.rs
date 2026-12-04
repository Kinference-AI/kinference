use super::*;
use crate::service::test_support::{Render, ServiceBuilder, TestService};
use std::time::Duration;

use dynamo_kv_router::indexer::KvIndexerInterface;
use kinference_fleet::pool::{PoolRegistry, test_pool};

fn score(endpoint: &str, queue_waiting: u32) -> WorkerScore {
    WorkerScore {
        name: endpoint.to_string(),
        endpoint: endpoint.to_string(),
        matched_blocks: 0,
        offloaded_blocks: Default::default(),
        completion_rate_per_sec: 10.0,
        queue_waiting,
        queue_running: 0,
        queue_swapped: 0,
        kv_cache_usage: 0.0,
        block_size: Some(16),
        total_blocks: 4,
        input_tokens: 64,
    }
}

fn group(pool: Arc<Pool>, scores: Vec<WorkerScore>) -> ScoredGroup {
    ScoredGroup {
        pool,
        model: "gemma".to_string(),
        scores,
        side: ScoreSideData {
            hashes_by_block_size: HashMap::new(),
            tokens: Vec::new(),
        },
        input_tokens: None,
        degraded: None,
    }
}

/// With two worker sets serving one model, the no-policy path chooses on
/// predicted wait, so the deeper queue loses even when scored first.
#[tokio::test]
async fn the_less_loaded_pool_wins() {
    let busy = group(test_pool("busy"), vec![score("10.0.0.1:8000", 64)]);
    let idle = group(test_pool("idle"), vec![score("10.0.0.2:8000", 0)]);
    let winner = best_group(vec![busy, idle], None).expect("a pool must win");
    assert_eq!(winner.pool.name, "idle");
}

/// A group is ranked by its BEST endpoint, not its average: a pool with one
/// free worker and three saturated ones is a fine place to send a request.
#[tokio::test]
async fn a_pool_is_ranked_by_its_best_endpoint() {
    let mixed = group(
        test_pool("mixed"),
        vec![
            score("10.0.0.1:8000", 512),
            score("10.0.0.2:8000", 0),
            score("10.0.0.3:8000", 512),
        ],
    );
    let steady = group(test_pool("steady"), vec![score("10.0.0.4:8000", 8)]);
    // `steady` goes first, so returning the head or ranking on the mean
    // would both pick it.
    let winner = best_group(vec![steady, mixed], None).expect("a pool must win");
    assert_eq!(winner.pool.name, "mixed");
}

/// A pool that scored no workers cannot win, and doesn't shadow one that did.
#[tokio::test]
async fn a_pool_with_no_scores_is_skipped() {
    let empty = group(test_pool("empty"), Vec::new());
    let live = group(test_pool("live"), vec![score("10.0.0.1:8000", 4)]);
    let winner = best_group(vec![empty, live], None).expect("a pool must win");
    assert_eq!(winner.pool.name, "live");
    assert!(best_group(vec![group(test_pool("empty"), Vec::new())], None).is_none());
}

/// Ties keep the first group, and `resolve_pools` yields pool-id order, so
/// replicas agree.
#[tokio::test]
async fn a_tie_keeps_the_first_group() {
    let first = group(test_pool("first"), vec![score("10.0.0.1:8000", 3)]);
    let second = group(test_pool("second"), vec![score("10.0.0.2:8000", 3)]);
    let winner = best_group(vec![first, second], None).expect("a pool must win");
    assert_eq!(winner.pool.name, "first");
}

/// The two degradations have distinct labels and messages.
#[test]
fn the_two_degradations_are_told_apart() {
    assert_ne!(
        Degraded::Tokenize.as_label(),
        Degraded::PrefixIndex.as_label()
    );
    assert_ne!(Degraded::Tokenize.reason(), Degraded::PrefixIndex.reason());
    // Labels become a Prometheus label value; keep them metric-shaped.
    for d in [Degraded::Tokenize, Degraded::PrefixIndex] {
        assert!(
            d.as_label()
                .chars()
                .all(|c| c.is_ascii_lowercase() || c == '_'),
            "{} is not a usable metric label",
            d.as_label()
        );
    }
}

// --- alias fallback -------------------------------------------------
//
// The model index only holds names engines report, so a declared alias is
// translated before the "nothing serves this model" check.

fn ws(aliases: &[(&str, &str)]) -> kinference_policy::resolve::ResolvedWorkerSet {
    kinference_policy::resolve::ResolvedWorkerSet {
        name: "set-a".into(),
        namespace: "default".into(),
        labels: std::collections::BTreeMap::new(),
        pool_id: kinference_policy::PoolId::from_raw(0),
        service_name: "svc".into(),
        service_port: None,
        kv_events_declared: false,
        aliases: aliases
            .iter()
            // Fixtures pass (canonical, upstream); the canonical becomes an
            // alias of the upstream.
            .map(|(n, u)| kinference_policy::crd::ModelAlias {
                name: Some(u.to_string()),
                aliases: if n == u { vec![] } else { vec![n.to_string()] },
            })
            .collect(),
    }
}

#[test]
fn an_alias_resolves_to_the_upstream_an_engine_actually_serves() {
    let d = [ws(&[("qwen-simple", "Qwen/Qwen2.5-32B-Instruct-AWQ")])];
    let got = first_served_upstream(&[&d[0]], "qwen-simple", |m| {
        m == "Qwen/Qwen2.5-32B-Instruct-AWQ"
    });
    assert_eq!(got.as_deref(), Some("Qwen/Qwen2.5-32B-Instruct-AWQ"));
}

/// A declared alias whose upstream nothing serves is not rewritten.
#[test]
fn an_alias_whose_upstream_is_unserved_does_not_resolve() {
    let d = [ws(&[("qwen-simple", "Qwen/Qwen2.5-32B-Instruct-AWQ")])];
    assert_eq!(
        first_served_upstream(&[&d[0]], "qwen-simple", |_| false),
        None
    );
}

/// The canonical name itself, which `upstreams_for` appends, is never
/// returned.
#[test]
fn the_canonical_name_is_never_returned_as_its_own_upstream() {
    let d = [ws(&[])];
    assert_eq!(
        first_served_upstream(&[&d[0]], "some-model", |_| true),
        None
    );
}

/// Two upstream models sharing one alias resolve to one fixed choice, not
/// candidates the policy ranks.
#[test]
fn several_upstreams_take_the_first_that_is_served() {
    let d = [ws(&[("bar", "llama-70B"), ("bar", "llama-70B-FP8")])];
    // Only the FP8 build is up, so the first declared one is skipped: first
    // served, not first declared.
    assert_eq!(
        first_served_upstream(&[&d[0]], "bar", |m| m == "llama-70B-FP8").as_deref(),
        Some("llama-70B-FP8")
    );
    // Both up: the earlier alias wins, deterministically.
    assert_eq!(
        first_served_upstream(&[&d[0]], "bar", |_| true).as_deref(),
        Some("llama-70B")
    );
}

/// Aliases live per worker set, so a pool spanning several sets searches all
/// of them.
#[test]
fn aliases_on_a_later_destination_are_found() {
    let d = [ws(&[]), ws(&[("short", "vendor/long-name")])];
    assert_eq!(
        first_served_upstream(&[&d[0], &d[1]], "short", |m| m == "vendor/long-name").as_deref(),
        Some("vendor/long-name")
    );
}

// --- provider candidates and the health gate ---------------------------

fn resolved_provider(
    name: &str,
    models: &[(&str, &str, Option<u32>)],
) -> kinference_policy::resolve::ResolvedProvider {
    kinference_policy::resolve::ResolvedProvider {
        uid: None,
        name: name.into(),
        namespace: "default".into(),
        labels: std::collections::BTreeMap::new(),
        backend_ref: kinference_policy::engine::ObjectKey::new("default", format!("{name}-be")),
        api: kinference_policy::crd::ApiFormat::OpenAI,
        path: None,
        models: models
            .iter()
            // (canonical, upstream, ctx); the canonical becomes an alias of
            // the upstream.
            .map(|(n, u, ctx)| kinference_policy::crd::ProviderModel {
                name: Some(u.to_string()),
                aliases: if n == u { vec![] } else { vec![n.to_string()] },
                context_window: *ctx,
            })
            .collect(),
    }
}

/// Every per-endpoint signal is `None`, not a default.
#[test]
fn a_provider_candidate_carries_no_per_endpoint_signal() {
    let health = kinference_policy::provider_health::ProviderHealthStore::new();
    let prov = resolved_provider("together", &[("bar", "acme/llama-70b", Some(131072))]);
    let cands = provider_candidates_for(&health, &prov, "bar");
    assert_eq!(cands.len(), 1);
    let c = &cands[0];

    assert_eq!(c.canonical_model, "bar");
    // The vendor's own spelling.
    assert_eq!(c.upstream_model, "acme/llama-70b");
    assert_eq!(c.backend, "together");
    assert_eq!(
        c.backend_type(),
        kinference_policy::crd::BackendType::Provider
    );

    assert_eq!(c.attrs.predicted_ttft_ms, None);
    assert_eq!(c.attrs.prefix_cache_hit_ratio, None);
    assert_eq!(c.attrs.queued_prompts, None);
    assert_eq!(c.attrs.backend_ready_endpoints, None);
    // Declared rather than observed.
    assert_eq!(c.attrs.context_window, Some(131072));
}

/// The path is carried on the candidate, since `selection` only sees the
/// `CandidateTarget`.
#[test]
fn a_provider_candidate_carries_the_dispatch_path() {
    let health = kinference_policy::provider_health::ProviderHealthStore::new();
    let mut prov = resolved_provider("together", &[("bar", "up", None)]);
    prov.path = Some("/serving-endpoints/chat/completions".into());

    let target = &provider_candidates_for(&health, &prov, "bar")[0].target;
    let kinference_policy::engine::CandidateTarget::Provider { path, .. } = target else {
        panic!("a provider candidate");
    };
    assert_eq!(path.as_deref(), Some("/serving-endpoints/chat/completions"));

    // A provider that declares none leaves the path alone.
    prov.path = None;
    let target = &provider_candidates_for(&health, &prov, "bar")[0].target;
    let kinference_policy::engine::CandidateTarget::Provider { path, .. } = target else {
        panic!("a provider candidate");
    };
    assert_eq!(*path, None);
}

#[test]
fn a_declaration_the_crd_would_reject_yields_no_candidate() {
    let health = kinference_policy::provider_health::ProviderHealthStore::new();
    // A canonical name nobody declared.
    let prov = resolved_provider("together", &[("bar", "up", None)]);
    assert!(provider_candidates_for(&health, &prov, "other").is_empty());
}

#[test]
fn two_rows_under_one_name_are_two_candidates() {
    let health = kinference_policy::provider_health::ProviderHealthStore::new();
    let prov = resolved_provider(
        "together",
        &[("bar", "acme/v1", None), ("bar", "acme/v2", None)],
    );
    let cands = provider_candidates_for(&health, &prov, "bar");
    // Interchangeable upstream models become separate candidates.
    assert_eq!(cands.len(), 2);
}

/// A provider the caller keeps failing to reach stops being offered.
#[test]
fn a_suppressed_provider_produces_no_candidates_at_all() {
    use kinference_policy::provider_health::FailureKind;
    let health = kinference_policy::provider_health::ProviderHealthStore::new();
    let prov = resolved_provider("together", &[("bar", "up", None)]);
    let key = kinference_policy::engine::ObjectKey::new("default", "together");

    assert_eq!(provider_candidates_for(&health, &prov, "bar").len(), 1);

    for _ in 0..3 {
        health.record_failure(&key, FailureKind::Unresolved, "no such GatewayBackend");
    }
    assert!(
        provider_candidates_for(&health, &prov, "bar").is_empty(),
        "a provider the caller cannot dispatch to must not be a candidate"
    );

    // One success brings it back.
    health.record_success(&key, 200.0);
    assert_eq!(provider_candidates_for(&health, &prov, "bar").len(), 1);
}

#[test]
fn an_observed_provider_carries_its_p95_as_both_signal_and_objective() {
    let health = kinference_policy::provider_health::ProviderHealthStore::new();
    let prov = resolved_provider("together", &[("bar", "up", None)]);
    let key = kinference_policy::engine::ObjectKey::new("default", "together");
    health.record_success(&key, 840.0);

    let c = &provider_candidates_for(&health, &prov, "bar")[0];
    // Once as the `observedTTFTP95` a predicate compares against...
    assert_eq!(c.attrs.backend_observed_ttft_ms, Some(840.0));
    // ...and once as the value EstimatedTTFT ranks on, which must agree.
    assert_eq!(
        c.objective_ms(&kinference_policy::compile::Rank::MinimizeEstimatedTtft),
        Some(840.0)
    );
    // But never as PredictedTTFT, which is Local-only by construction.
    assert_eq!(
        c.objective_ms(&kinference_policy::compile::Rank::MinimizePredictedTtft),
        None
    );
}

/// `worker_score` maps every input to the field it names.
///
/// Five of its parameters are `u32`, so a transposition would type-check.
#[test]
fn worker_score_maps_each_input_to_its_own_field() {
    let entry = kinference_fleet::workers::WorkerEntry {
        worker_id_str: "w-7".into(),
        model_name_hint: None,
        current_models: vec![],
        http_url: None,
        // Must not be what lands in the score.
        indexed_group: Some(kinference_fleet::workers::IndexedGroup {
            group_idx: 0,
            kind: None,
            block_size: 999,
        }),
        initial_sync_complete: true,
        kv_events_observed: true,
        score_addr: "10.0.0.7:8000".into(),
        engine: None,
        pod_name: None,
        namespace: None,
        node_name: None,
        node_ip: None,
        pod_ip: None,
        availability_zone: None,
        instance_type: None,
    };
    // Distinct values throughout, so any swap changes the assertion that fails.
    let sample = kinference_fleet::scrape::MetricsSample {
        completion_rate_per_sec: 1.5,
        waiting: 11,
        running: 22,
        swapped: 33,
        kv_cache_usage: 0.75,
        ..Default::default()
    };

    let s = worker_score(&entry, &sample, Some(16), 44, Default::default(), 55, 66);

    assert_eq!(s.name, "w-7");
    assert_eq!(s.endpoint, "10.0.0.7:8000");
    assert_eq!(s.block_size, Some(16), "block_size comes from the argument");
    assert_eq!(s.matched_blocks, 44);
    assert_eq!(s.total_blocks, 55);
    assert_eq!(s.input_tokens, 66);
    assert_eq!(s.queue_waiting, 11);
    assert_eq!(s.queue_running, 22);
    assert_eq!(s.queue_swapped, 33);
    assert!((s.completion_rate_per_sec - 1.5).abs() < f32::EPSILON);
    assert!((s.kv_cache_usage - 0.75).abs() < f32::EPSILON);
}

/// Store the first `n_blocks` blocks of `tokens`, cut at `block_size`, for
/// `worker` in the pool's radix tree, as ingest does.
async fn store_prefix(pool: &Pool, worker: u64, tokens: &[u32], block_size: u32, n_blocks: u64) {
    use dynamo_kv_router::protocols::WorkerWithDpRank;
    use dynamo_kv_router::zmq_wire::{BlockHashValue, RawKvEvent, convert_event};

    let raw = RawKvEvent::BlockStored {
        block_hashes: (0..n_blocks)
            .map(|i| BlockHashValue::Unsigned(worker * 1000 + i))
            .collect(),
        parent_block_hash: None,
        token_ids: tokens.to_vec(),
        block_size: block_size as usize,
        medium: None,
        lora_name: None,
        block_mm_infos: None,
        is_eagle: None,
        group_idx: None,
        kv_cache_spec_kind: None,
        kv_cache_spec_sliding_window: None,
        cache_namespace: None,
        locality: None,
        ownership: None,
        session_id: None,
    };
    let event = convert_event(
        raw,
        0,
        block_size,
        WorkerWithDpRank::new(worker, 0),
        &Default::default(),
        None,
        None,
    )
    .and_then(|e| e.into_router_event())
    .expect("a stored event");
    pool.indexer.apply_event(event).await;
    pool.registry.set_indexed_group(
        worker,
        kinference_fleet::workers::IndexedGroup {
            group_idx: 0,
            kind: None,
            block_size,
        },
    );
}

/// Store the blocks `from..to` of `tokens`, cut at `block_size`, for
/// `worker` in the worker's offload index for `medium`, as ingest does
/// for a vLLM worker with `self_describing_kv_events`. The engine hashes
/// follow `store_prefix`: a block keeps one hash in both tiers, and each
/// worker names the block differently.
async fn store_offloaded(
    pool: &Pool,
    worker: u64,
    tokens: &[u32],
    block_size: u32,
    blocks: std::ops::Range<u64>,
    medium: &str,
) {
    use dynamo_kv_router::protocols::WorkerWithDpRank;
    use dynamo_kv_router::zmq_wire::{BlockHashValue, RawKvEvent, convert_event};

    let hash = |i: u64| BlockHashValue::Unsigned(worker * 1000 + i);
    let token_range =
        (blocks.start * block_size as u64) as usize..(blocks.end * block_size as u64) as usize;
    let raw = RawKvEvent::BlockStored {
        block_hashes: blocks.clone().map(hash).collect(),
        parent_block_hash: blocks.start.checked_sub(1).map(hash),
        token_ids: tokens[token_range].to_vec(),
        block_size: block_size as usize,
        medium: Some(medium.to_string()),
        lora_name: None,
        block_mm_infos: None,
        is_eagle: None,
        group_idx: None,
        kv_cache_spec_kind: None,
        kv_cache_spec_sliding_window: None,
        cache_namespace: None,
        locality: None,
        ownership: None,
        session_id: None,
    };
    let event = convert_event(
        raw,
        0,
        block_size,
        WorkerWithDpRank::new(worker, 0),
        &Default::default(),
        None,
        None,
    )
    .and_then(|e| e.into_router_event())
    .expect("a stored event");
    let offload = pool
        .offload
        .for_worker(worker)
        .get_or_create(event.storage_tier);
    offload.apply_event(event).await;
    offload.flush().await;
}

/// Scoring counts the blocks that a worker has offloaded from GPU memory
/// apart from the blocks in the radix tree, and only where they continue
/// the radix tree's match.
#[tokio::test]
async fn scoring_counts_offloaded_blocks_that_continue_the_match() {
    let t = ServiceBuilder::new()
        .pool(
            "qwen-ws",
            "qwen",
            &["10.0.0.1:8000", "10.0.0.2:8000", "10.0.0.3:8000"],
        )
        .build()
        .await;
    let pool = &t.pools[0];

    let tokens: Vec<u32> = (1..=128).collect();
    // Worker 1 holds blocks 0 and 1 in GPU memory, and has offloaded all
    // eight.
    store_prefix(pool, 1, &tokens[..32], 16, 2).await;
    store_offloaded(pool, 1, &tokens, 16, 0..8, "CPU").await;
    // Worker 2 holds nothing in GPU memory, and has offloaded blocks 0 to 2.
    store_prefix(pool, 2, &[], 16, 0).await;
    store_offloaded(pool, 2, &tokens, 16, 0..3, "CPU").await;
    // Worker 3 holds block 0 in GPU memory. Its offloaded blocks 4 to 7
    // don't continue that match, so the worker has to prefill blocks 1 to 3
    // and vLLM can't reuse what follows.
    store_prefix(pool, 3, &tokens[..16], 16, 1).await;
    store_offloaded(pool, 3, &tokens, 16, 4..8, "CPU").await;
    pool.indexer.flush().await;

    let (outcome, _side) = t
        .svc
        .scoring
        .score_workers(
            &*t.svc.tokenizer,
            pool,
            "qwen",
            ApiCall::ChatCompletions,
            ScoreInput::tokens(tokens),
            HashMap::new(),
        )
        .await;
    let ScoreOutcome::Ok(response) = outcome else {
        panic!("scoring degraded");
    };
    let blocks = |endpoint: &str| {
        let s = response
            .scores
            .iter()
            .find(|s| s.endpoint == endpoint)
            .unwrap();
        (s.matched_blocks, s.offloaded_blocks.total(), s.total_blocks)
    };
    assert_eq!(blocks("10.0.0.1:8000"), (2, 6, 8));
    assert_eq!(blocks("10.0.0.2:8000"), (0, 3, 8));
    assert_eq!(blocks("10.0.0.3:8000"), (1, 0, 8));
}

/// Scoring counts a worker's blocks on disk from where its match in host
/// memory ends, and keeps the two counts apart.
#[tokio::test]
async fn scoring_counts_disk_blocks_after_host_memorys() {
    let t = ServiceBuilder::new()
        .pool("qwen-ws", "qwen", &["10.0.0.1:8000", "10.0.0.2:8000"])
        .build()
        .await;
    let pool = &t.pools[0];

    let tokens: Vec<u32> = (1..=128).collect();
    // Worker 1 holds blocks 0 and 1 in GPU memory, blocks 0 to 4 in host
    // memory and all eight on disk.
    store_prefix(pool, 1, &tokens[..32], 16, 2).await;
    store_offloaded(pool, 1, &tokens, 16, 0..5, "CPU").await;
    store_offloaded(pool, 1, &tokens, 16, 0..8, "DISK").await;
    // Worker 2 holds blocks 0 to 3 on disk only.
    store_prefix(pool, 2, &[], 16, 0).await;
    store_offloaded(pool, 2, &tokens, 16, 0..4, "DISK").await;
    pool.indexer.flush().await;

    let (outcome, _side) = t
        .svc
        .scoring
        .score_workers(
            &*t.svc.tokenizer,
            pool,
            "qwen",
            ApiCall::ChatCompletions,
            ScoreInput::tokens(tokens),
            HashMap::new(),
        )
        .await;
    let ScoreOutcome::Ok(response) = outcome else {
        panic!("scoring degraded");
    };
    let blocks = |endpoint: &str| {
        let s = response
            .scores
            .iter()
            .find(|s| s.endpoint == endpoint)
            .unwrap();
        (
            s.matched_blocks,
            s.offloaded_blocks.host,
            s.offloaded_blocks.disk,
        )
    };
    assert_eq!(blocks("10.0.0.1:8000"), (2, 3, 3));
    assert_eq!(blocks("10.0.0.2:8000"), (0, 0, 4));
}

/// Scoring predicts reuse for two workers of one worker set that publish
/// different block sizes, each at the worker's own size. A worker without a
/// block size counts the prompt's blocks at the size that most of its peers
/// have, with none of them matched.
#[tokio::test]
async fn scoring_cuts_the_prompt_at_each_workers_block_size() {
    let t = ServiceBuilder::new()
        .pool("qwen-ws", "qwen", &["10.0.0.1:8000", "10.0.0.2:8000"])
        .build()
        .await;
    let pool = &t.pools[0];
    let unlearned = WorkerEntry {
        indexed_group: None,
        ..crate::tokenizer::test_support::worker("qwen", "10.0.0.3:8000", true, None)
    };
    pool.registry.register(3, unlearned);

    let tokens: Vec<u32> = (1..=128).collect();
    store_prefix(pool, 1, &tokens, 16, 4).await;
    store_prefix(pool, 2, &tokens, 64, 2).await;
    pool.indexer.flush().await;

    let (outcome, side) = t
        .svc
        .scoring
        .score_workers(
            &*t.svc.tokenizer,
            pool,
            "qwen",
            ApiCall::ChatCompletions,
            ScoreInput::tokens(tokens),
            HashMap::new(),
        )
        .await;
    let ScoreOutcome::Ok(response) = outcome else {
        panic!("scoring degraded");
    };
    let by_endpoint: HashMap<&str, &WorkerScore> = response
        .scores
        .iter()
        .map(|s| (s.endpoint.as_str(), s))
        .collect();
    let blocks = |endpoint: &str| {
        let s = by_endpoint[endpoint];
        (s.block_size, s.matched_blocks, s.total_blocks)
    };

    assert_eq!(blocks("10.0.0.1:8000"), (Some(16), 4, 8));
    assert_eq!(blocks("10.0.0.2:8000"), (Some(64), 2, 2));
    // One peer has each size, so the smaller size wins.
    assert_eq!(blocks("10.0.0.3:8000"), (Some(16), 0, 8));
    let uncached = |endpoint: &str| by_endpoint[endpoint].uncached_tokens();
    assert_eq!(uncached("10.0.0.1:8000"), 64);
    assert_eq!(uncached("10.0.0.2:8000"), 0);
    assert_eq!(uncached("10.0.0.3:8000"), 128);
    assert_eq!(side.hashes_by_block_size[&16].len(), 8);
    assert_eq!(side.hashes_by_block_size[&64].len(), 2);
}

/// In a worker set where no worker has a block size, scoring counts no
/// blocks for any worker.
#[tokio::test]
async fn scoring_counts_no_blocks_when_no_worker_has_a_block_size() {
    let t = ServiceBuilder::new().build().await;
    let pool = kinference_fleet::pool::test_pool("cold-ws");
    for (id, addr) in [(1, "10.0.0.1:8000"), (2, "10.0.0.2:8000")] {
        let unlearned = WorkerEntry {
            indexed_group: None,
            ..crate::tokenizer::test_support::worker("qwen", addr, true, None)
        };
        pool.registry.register(id, unlearned);
    }

    let (outcome, side) = t
        .svc
        .scoring
        .score_workers(
            &*t.svc.tokenizer,
            &pool,
            "qwen",
            ApiCall::ChatCompletions,
            ScoreInput::tokens((1..=128).collect()),
            HashMap::new(),
        )
        .await;
    let ScoreOutcome::Ok(response) = outcome else {
        panic!("scoring degraded");
    };
    assert_eq!(response.scores.len(), 2);
    for s in &response.scores {
        assert_eq!(
            (s.block_size, s.matched_blocks, s.total_blocks),
            (None, 0, 0)
        );
        assert_eq!(s.uncached_tokens(), 128);
    }
    assert!(side.hashes_by_block_size.is_empty());
}

/// The next pick on a worker without a block size waits for the first prefill.
#[tokio::test]
async fn a_pick_without_a_block_size_charges_the_next_pick_its_prefill() {
    let t = ServiceBuilder::new()
        .pool("qwen-ws", "qwen", &["10.0.0.1:8000"])
        .render(Render::Tokens((1..=8000).collect()))
        .build()
        .await;
    let registry = &t.pools[0].registry;
    let unlearned = WorkerEntry {
        indexed_group: None,
        ..registry.lookup(1).expect("the builder's worker")
    };
    assert!(registry.unregister(1));
    assert!(registry.register(1, unlearned));

    for id in [1, 2] {
        let out = t.pick(BODY, id, Qos::Interactive, None).await;
        assert!(matches!(out, PickAndRecordOutcome::Ok { .. }), "{out:?}");
    }

    let p = &t.pools[0].predictor;
    let cold = crate::picker::prefill_ms_for(p, 8000, 8000);
    let first = t.svc.observations.pending.take(1).expect("the first pick");
    assert_eq!(first.chosen_worker.block_size, None);
    assert_eq!(first.prediction.prefill_ms, cold);
    assert_eq!(first.prediction.q_ms, 0.0);

    // The first prefill takes seconds, so some of it remains.
    let second = t.svc.observations.pending.take(2).expect("the second pick");
    assert_eq!(second.inflight_workload_tokens, 8000);
    assert!(
        second.prediction.q_ms > 0.0 && second.prediction.q_ms <= cold,
        "{} of {cold}",
        second.prediction.q_ms
    );
}

/// A pick counts each offloaded block at the predictor's credit for the
/// block's tier: the worker reloads those blocks, and the predictor charges
/// the pick the prefill of the remainder.
#[tokio::test]
async fn a_pick_counts_offloaded_blocks_at_their_tiers_credit() {
    let tokens: Vec<u32> = (1..=8000).collect();
    let t = ServiceBuilder::new()
        .pool("qwen-ws", "qwen", &["10.0.0.1:8000"])
        .render(Render::Tokens(tokens.clone()))
        .build()
        .await;
    let pool = &t.pools[0];
    // The worker holds no block in GPU memory. It has offloaded the
    // prompt's 500 blocks: the first 300 to host memory, the rest to disk.
    store_prefix(pool, 1, &[], 16, 0).await;
    store_offloaded(pool, 1, &tokens, 16, 0..300, "CPU").await;
    store_offloaded(pool, 1, &tokens, 16, 300..500, "DISK").await;
    pool.indexer.flush().await;

    let out = t.pick(BODY, 1, Qos::Interactive, None).await;
    assert!(matches!(out, PickAndRecordOutcome::Ok { .. }), "{out:?}");

    let pick = t.svc.observations.pending.take(1).expect("the pick");
    assert_eq!(
        (
            pool.predictor.host_block_credit,
            pool.predictor.disk_block_credit
        ),
        (0.75, 0.25)
    );
    assert_eq!(pick.kv_blocks, 0);
    assert_eq!(
        pick.chosen_worker.offloaded_blocks,
        crate::picker::OffloadedBlocks {
            host: 300,
            disk: 200
        }
    );
    // 300 * 0.75 + 200 * 0.25 blocks, which leaves 8000 - 275 * 16 tokens.
    assert_eq!(pick.chosen_worker.matched_blocks, 275);
    assert_eq!(
        pick.prediction.prefill_ms,
        crate::picker::prefill_ms_for(&pool.predictor, 3600, 8000)
    );
}

// --- policy_select, end to end ----------------------------------------------
//
// Through the real service with live pools; the builder's fake `/render`
// tokenizes, so scoring yields a score per worker.

/// The scored group a pick starts with: `model` on `pool`, one score per
/// `(address, queued)`.
fn primary(pool: &Arc<Pool>, model: &str, workers: &[(&str, u32)]) -> ScoredGroup {
    ScoredGroup {
        pool: pool.clone(),
        model: model.into(),
        scores: workers
            .iter()
            .map(|(addr, queued)| crate::picker::WorkerScore {
                name: addr.to_string(),
                endpoint: addr.to_string(),
                matched_blocks: 0,
                offloaded_blocks: Default::default(),
                completion_rate_per_sec: 0.0,
                queue_waiting: *queued,
                queue_running: 0,
                queue_swapped: 0,
                kv_cache_usage: 0.0,
                block_size: Some(16),
                total_blocks: 4,
                input_tokens: 64,
            })
            .collect(),
        side: ScoreSideData {
            hashes_by_block_size: HashMap::new(),
            tokens: Vec::new(),
        },
        input_tokens: None,
        degraded: None,
    }
}

async fn select(
    svc: &KinferenceService,
    store: &Arc<kinference_policy::store::PolicyStore>,
    start: ScoredGroup,
    model: &str,
) -> Result<PolicySelection, PickAndRecordOutcome> {
    let pref = kinference_policy::PoolRef {
        namespace: "default".into(),
        name: "pool".into(),
        resource_version: String::new(),
    };
    let spare = Some(ScoreInput {
        input: Input::Messages(Arc::new(vec![
            serde_json::json!({"role": "user", "content": "hi"}),
        ])),
        chat_extras: ChatExtras::default(),
        raw_body: Some(RawBody {
            bytes: bytes::Bytes::from_static(b"{}"),
            model: "qwen".into(),
        }),
    });
    let attrs = kinference_policy::predicate::RequestAttrs {
        model: vec![model.into()],
        requested_model: model.into(),
        ..Default::default()
    };
    svc.policy_select(
        &pref,
        &store.snapshot(),
        Some(start),
        model,
        ApiCall::ChatCompletions,
        spare,
        attrs,
    )
    .await
}

/// When every matching rule falls through, the unmatched route serves the
/// requested model, not a group an earlier rule scored (here, `gemma`).
#[tokio::test]
async fn a_fall_through_serves_the_requested_model_only() {
    let t = ServiceBuilder::new()
        .pool("qwen-ws", "qwen", &["10.0.0.1:8000"])
        .pool("gemma-ws", "gemma", &["10.0.0.2:8000"])
        .policy(
            serde_json::json!({"rules": [{"name": "try-gemma", "route": {
            "consider": [{"models": {"names": ["gemma"]}}],
            "exclude": [{"name": "not-gemma", "drop": {"backend": {"name": "gemma-ws"}}}],
            "select": [{"minimize": "PredictedTTFT"}],
            "onEmpty": "FallThrough"}}]}),
        )
        .build()
        .await;
    // A deep queue on qwen, so gemma would win any comparison it was let into.
    let start = primary(&t.pools[0], "qwen", &[("10.0.0.1:8000", 60)]);
    let Ok(PolicySelection::Local { group, endpoint }) =
        select(&t.svc, t.store(), start, "qwen").await
    else {
        panic!("expected a local pick");
    };
    assert_eq!(group.model, "qwen");
    assert_eq!(endpoint, "10.0.0.1:8000");
}

/// A worker never scraped has no `queuedPrompts`, so a `drop` on it can't
/// fire. The scraped idle worker beside it is dropped.
#[tokio::test]
async fn an_unscraped_worker_has_no_saturation_signals() {
    let t = ServiceBuilder::new()
        .pool("qwen-ws", "qwen", &["10.0.0.1:8000", "10.0.0.2:8000"])
        .policy(
            serde_json::json!({"rules": [{"name": "busy-only", "route": {
            "exclude": [{"name": "idle", "drop": {
                "backend": {"type": "Local"}, "queuedPrompts": {"lessThan": 1}}}],
            "select": [{"minimize": "PredictedTTFT"}]}}]}),
        )
        .build()
        .await;
    // Worker 2 was scraped and is idle; worker 1 never was.
    t.svc.scoring.scrape.record_sample_for_test(
        2,
        kinference_fleet::scrape::MetricsSample {
            scraped_at: Some(Instant::now()),
            ..Default::default()
        },
    );
    let start = primary(
        &t.pools[0],
        "qwen",
        &[("10.0.0.1:8000", 0), ("10.0.0.2:8000", 0)],
    );
    let Ok(PolicySelection::Local { endpoint, .. }) =
        select(&t.svc, t.store(), start, "qwen").await
    else {
        panic!("the unscraped worker must survive the exclusion");
    };
    assert_eq!(endpoint, "10.0.0.1:8000");
}

/// `policy_select` for `qwen` on worker set `qwen-ws`, which declares it with
/// aliases `q` and `qwen-latest`. The request's `model` contains all three
/// names, as when `pick_and_record` builds it.
async fn select_aliased(
    spec: serde_json::Value,
) -> (TestService, Result<PolicySelection, PickAndRecordOutcome>) {
    let t = ServiceBuilder::new()
        .pool("qwen-ws", "qwen", &["10.0.0.1:8000", "10.0.0.2:8000"])
        .alias("qwen-ws", "qwen", &["q", "qwen-latest"])
        .policy(spec)
        .build()
        .await;
    let pref = TestService::pool_ref();
    let mut names = vec!["qwen".to_string()];
    names.extend(t.svc.declared_aliases(Some(&pref), "qwen"));
    assert_eq!(names, ["qwen", "q", "qwen-latest"], "the fixture's aliases");
    let start = primary(
        &t.pools[0],
        "qwen",
        &[("10.0.0.1:8000", 0), ("10.0.0.2:8000", 5)],
    );
    let spare = Some(ScoreInput {
        input: Input::Messages(Arc::new(vec![
            serde_json::json!({"role": "user", "content": "hi"}),
        ])),
        chat_extras: ChatExtras::default(),
        raw_body: Some(RawBody {
            bytes: bytes::Bytes::from_static(b"{}"),
            model: "qwen".into(),
        }),
    });
    let attrs = kinference_policy::predicate::RequestAttrs {
        model: names,
        requested_model: "qwen".into(),
        ..Default::default()
    };
    let out = t
        .svc
        .policy_select(
            &pref,
            &t.store().snapshot(),
            Some(start),
            "qwen",
            ApiCall::ChatCompletions,
            spare,
            attrs,
        )
        .await;
    (t, out)
}

/// A model that has several names yields one candidate per endpoint, not one
/// per name, so the router records each endpoint's prediction once.
#[tokio::test]
async fn an_aliased_model_is_one_candidate_per_endpoint() {
    let (t, out) = select_aliased(serde_json::json!({"rules": []})).await;
    let Ok(PolicySelection::Local { endpoint, .. }) = out else {
        panic!("expected a local pick");
    };
    assert_eq!(endpoint, "10.0.0.1:8000");
    let metrics = t.metrics();
    for worker in ["10.0.0.1:8000", "10.0.0.2:8000"] {
        let line =
            format!(r#"kinference_predicted_ttft_ms_count{{model="qwen",worker="{worker}"}} 1"#);
        assert!(metrics.contains(&line), "missing `{line}`:\n{metrics}");
    }
}

/// A `drop` on one alias removes the model under every name.
#[tokio::test]
async fn dropping_an_alias_drops_the_model_under_every_name() {
    let (_, out) = select_aliased(serde_json::json!({"rules": [{"name": "no-q", "route": {
        "exclude": [{"name": "q", "drop": {"model": {"name": "q"}}}],
        "select": [{"minimize": "PredictedTTFT"}]}}]}))
    .await;
    assert!(
        !matches!(out, Ok(PolicySelection::Local { .. })),
        "every endpoint answers to `q`, so none is left to pick"
    );
}

/// A provider that declares a model under two names yields one candidate, so a
/// `drop` on either name removes the provider.
#[tokio::test]
async fn dropping_an_alias_drops_a_provider_model_under_every_name() {
    let t = ServiceBuilder::new()
        .pool("qwen-ws", "qwen", &["10.0.0.1:8000"])
        .provider(
            "cloud",
            serde_json::json!([{"name": "vendor/qwen", "aliases": ["qwen", "q"]}]),
        )
        .policy(
            serde_json::json!({"rules": [{"name": "cloud-but-not-q", "route": {
            "consider": [{"type": "Provider"}],
            "exclude": [{"name": "q", "drop": {"model": {"name": "q"}}}],
            "select": [{"order": ["cloud"]}]}}]}),
        )
        .build()
        .await;
    let start = primary(&t.pools[0], "qwen", &[("10.0.0.1:8000", 0)]);
    let attrs = kinference_policy::predicate::RequestAttrs {
        model: vec!["qwen".into(), "q".into()],
        requested_model: "qwen".into(),
        ..Default::default()
    };
    let out = t
        .svc
        .policy_select(
            &TestService::pool_ref(),
            &t.store().snapshot(),
            Some(start),
            "qwen",
            ApiCall::ChatCompletions,
            None,
            attrs,
        )
        .await;
    assert!(
        !matches!(out, Ok(PolicySelection::Provider(_))),
        "the provider's one candidate answers to `q`, so it is dropped"
    );
}

/// Two worker sets that share the alias `coding`: `glm-ws` serves `glm-up` as
/// `glm`, `coding` and `coding-high`; `qwen-ws` serves `qwen-up` as `qwen`,
/// `coding` and `coding-low`. The policy has no rules, so every request takes
/// the unmatched route. `busy` is the set that gets a deep queue.
async fn shared_alias_fleet(busy: &str) -> TestService {
    let t = ServiceBuilder::new()
        .pool("glm-ws", "glm-up", &["10.0.0.1:8000"])
        .alias("glm-ws", "glm-up", &["glm", "coding", "coding-high"])
        .pool("qwen-ws", "qwen-up", &["10.0.0.2:8000"])
        .alias("qwen-ws", "qwen-up", &["qwen", "coding", "coding-low"])
        .policy(serde_json::json!({"rules": []}))
        .build()
        .await;
    let busy_worker = match busy {
        "glm-ws" => 1,
        "qwen-ws" => 2,
        other => panic!("no worker set {other}"),
    };
    t.svc.scoring.scrape.record_sample_for_test(
        busy_worker,
        kinference_fleet::scrape::MetricsSample {
            waiting: 60,
            scraped_at: Some(Instant::now()),
            ..Default::default()
        },
    );
    t
}

/// Pick `model` in a [`shared_alias_fleet`]: the endpoint that the router
/// chose, and the model in the forwarded body.
async fn pick_by_name(t: &TestService, model: &str) -> (String, String) {
    let body = serde_json::json!({"model": model, "messages": [{"role": "user", "content": "hi"}]})
        .to_string();
    let out = t
        .pick(
            body.as_bytes(),
            1,
            Qos::Interactive,
            Some(&TestService::pool_ref()),
        )
        .await;
    let (endpoint, wire) = match out {
        PickAndRecordOutcome::Ok { endpoint, body, .. }
        | PickAndRecordOutcome::Degraded { endpoint, body, .. } => (endpoint, body),
        other => panic!("{model}: expected a local pick, got {other:?}"),
    };
    // Empty when the router left the body unchanged.
    let sent = if wire.is_empty() {
        model_in(body.as_bytes())
    } else {
        model_in(&wire)
    };
    (endpoint, sent)
}

/// When only one worker set declares a name, the router sends requests for that
/// name to that set alone, even when the other set is faster and shares a
/// different alias with it.
#[tokio::test]
async fn a_name_one_set_declares_is_served_only_by_that_set() {
    let glm = ("10.0.0.1:8000".to_string(), "glm-up".to_string());
    let qwen = ("10.0.0.2:8000".to_string(), "qwen-up".to_string());

    let qwen_faster = shared_alias_fleet("glm-ws").await;
    for name in ["coding-high", "glm", "glm-up"] {
        assert_eq!(pick_by_name(&qwen_faster, name).await, glm, "{name}");
    }
    let glm_faster = shared_alias_fleet("qwen-ws").await;
    for name in ["coding-low", "qwen", "qwen-up"] {
        assert_eq!(pick_by_name(&glm_faster, name).await, qwen, "{name}");
    }
}

/// When both sets declare a name, both are eligible: the faster set wins, and
/// the router rewrites the body to that set's model, whichever upstream the
/// alias resolved to first.
#[tokio::test]
async fn a_name_both_sets_declare_is_served_by_either() {
    assert_eq!(
        pick_by_name(&shared_alias_fleet("glm-ws").await, "coding").await,
        ("10.0.0.2:8000".to_string(), "qwen-up".to_string())
    );
    assert_eq!(
        pick_by_name(&shared_alias_fleet("qwen-ws").await, "coding").await,
        ("10.0.0.1:8000".to_string(), "glm-up".to_string())
    );
}

/// If a provider serves its own build of a model under the alias that the
/// client asked for, the router can still send requests to it, even though the
/// alias resolved to the local build before any rule ran.
#[tokio::test]
async fn an_alias_reaches_a_provider_serving_its_own_build() {
    let t = ServiceBuilder::new()
        .pool("qwen-ws", "qwen-awq", &["10.0.0.1:8000"])
        .alias("qwen-ws", "qwen-awq", &["qwen-2.5"])
        .provider(
            "cloud",
            serde_json::json!([{"name": "vendor/qwen-turbo", "aliases": ["qwen-2.5"]}]),
        )
        .policy(serde_json::json!({"rules": [{"name": "to-cloud", "route": {
            "consider": [{"type": "Provider"}],
            "select": [{"order": ["cloud"]}]}}]}))
        .build()
        .await;
    let body = br#"{"model":"qwen-2.5","messages":[{"role":"user","content":"hi"}]}"#;
    let out = t
        .pick(body, 1, Qos::Interactive, Some(&TestService::pool_ref()))
        .await;
    let PickAndRecordOutcome::Provider { pick, body, .. } = out else {
        panic!("expected the provider, got {out:?}");
    };
    assert_eq!(pick.upstream_model, "vendor/qwen-turbo");
    assert_eq!(model_in(&body), "vendor/qwen-turbo");
}

/// A service where worker set `qwen-ws` serves `qwen`, the OpenAI provider
/// `openai` and the Anthropic provider `anthropic` both declare `qwen`, and
/// one rule sends every request to the providers.
async fn fleet_with_a_provider_of_each_api() -> TestService {
    ServiceBuilder::new()
        .pool("qwen-ws", "qwen", &["10.0.0.1:8000"])
        .provider(
            "openai",
            serde_json::json!([{"name": "openai/qwen", "aliases": ["qwen"]}]),
        )
        .anthropic_provider(
            "anthropic",
            serde_json::json!([{"name": "anthropic/qwen", "aliases": ["qwen"]}]),
        )
        .policy(serde_json::json!({"rules": [{"name": "to-cloud", "route": {
            "consider": [{"type": "Provider"}],
            "select": [{"order": ["anthropic", "openai"]}]}}]}))
        .build()
        .await
}

/// The provider that `policy_select` returns for `api_call` in
/// [`fleet_with_a_provider_of_each_api`].
async fn provider_for(api_call: ApiCall) -> String {
    let t = fleet_with_a_provider_of_each_api().await;
    let start = primary(&t.pools[0], "qwen", &[("10.0.0.1:8000", 0)]);
    let attrs = kinference_policy::predicate::RequestAttrs {
        model: vec!["qwen".into()],
        requested_model: "qwen".into(),
        ..Default::default()
    };
    let out = t
        .svc
        .policy_select(
            &TestService::pool_ref(),
            &t.store().snapshot(),
            Some(start),
            "qwen",
            api_call,
            None,
            attrs,
        )
        .await;
    match out {
        Ok(PolicySelection::Provider(pick)) => pick.upstream_model,
        _ => panic!("expected a provider for {api_call:?}"),
    }
}

/// The policy driver drops each provider that doesn't speak the format of
/// the API call, even when the policy orders that provider first.
#[tokio::test]
async fn a_pick_reaches_only_the_providers_of_its_api() {
    assert_eq!(provider_for(ApiCall::ChatCompletions).await, "openai/qwen");
    assert_eq!(provider_for(ApiCall::Messages).await, "anthropic/qwen");
    assert_eq!(
        provider_for(ApiCall::MessagesCountTokens).await,
        "anthropic/qwen"
    );
}

/// A chat-completion pick for a model that only an Anthropic provider
/// declares finds no destination.
#[tokio::test]
async fn a_chat_completion_pick_never_returns_an_anthropic_provider() {
    let t = ServiceBuilder::new()
        .pool("qwen-ws", "qwen", &["10.0.0.1:8000"])
        .anthropic_provider("anthropic", serde_json::json!([{"name": "claude"}]))
        .policy(serde_json::json!({"rules": [{"name": "to-cloud", "route": {
            "consider": [{"type": "Provider"}],
            "select": [{"order": ["anthropic"]}]}}]}))
        .build()
        .await;
    let pool = TestService::pool_ref();

    let body = br#"{"model":"claude","messages":[{"role":"user","content":"hi"}]}"#;
    let out = t.pick(body, 1, Qos::Interactive, Some(&pool)).await;
    assert!(
        matches!(out, PickAndRecordOutcome::NoWorkers { .. }),
        "got {out:?}"
    );

    let out = t.pick(BODY, 2, Qos::Interactive, Some(&pool)).await;
    assert!(
        matches!(out, PickAndRecordOutcome::PolicyRejected { .. }),
        "got {out:?}"
    );
}

/// A service where `qwen` is served by worker set `qwen-ws` and by provider
/// `cloud`, whose row names it `vendor/qwen`, after two picks for tenant
/// `acme`: response 1 interactive, which is unmatched and stays local, and
/// response 2 batch, which a rule sends to the provider. Returns the two
/// outcomes in that order.
async fn local_and_cloud_picks() -> (TestService, [PickAndRecordOutcome; 2]) {
    let t = ServiceBuilder::new()
        .pool("qwen-ws", "qwen", &["10.0.0.1:8000"])
        .provider(
            "cloud",
            serde_json::json!([{"name": "vendor/qwen", "aliases": ["qwen"]}]),
        )
        .policy(serde_json::json!({"rules": [{"name": "batch-to-cloud",
            "matches": [{"qos": ["batch"]}],
            "route": {"consider": [{"type": "Provider"}], "select": [{"order": ["cloud"]}]}}]}))
        .build()
        .await;
    let pool = TestService::pool_ref();

    let local = t.pick(BODY, 1, Qos::Interactive, Some(&pool)).await;
    let cloud = t.pick(BODY, 2, Qos::Batch, Some(&pool)).await;
    (t, [local, cloud])
}

/// Every pick that routes is counted by tenant and destination.
#[tokio::test]
async fn a_pick_is_counted_by_tenant_and_destination() {
    let (t, _) = local_and_cloud_picks().await;
    let out = t.metrics();
    for line in [
        r#"kinference_routed_requests_total{destination="qwen-ws",tenant="default",type="Local"} 1"#,
        r#"kinference_routed_requests_total{destination="cloud",tenant="default",type="Provider"} 1"#,
    ] {
        assert!(out.contains(line), "missing {line}:\n{out}");
    }
}

/// The token families' `model` is the name each body was SENT with: the
/// worker's model on a local pick, the provider row's `name` on a provider pick.
/// Not the alias the client asked for, nor what the report says.
#[tokio::test]
async fn token_metrics_name_the_model_each_body_was_sent_with() {
    use crate::proto::picker_server::Picker;

    let (t, _) = local_and_cloud_picks().await;
    for (response_id, prompt_tokens) in [(1, 10), (2, 7)] {
        t.svc
            .report_final_token(tonic::Request::new(crate::proto::ReportFinalTokenRequest {
                response_id,
                model: "what-the-vendor-said".into(),
                prompt_tokens,
                completion_tokens: 1,
                ..Default::default()
            }))
            .await
            .expect("report accepted");
    }
    let out = t.metrics();
    for line in [
        r#"kinference_prompt_tokens_total{model="qwen",qos="interactive",tenant="default"} 10"#,
        r#"kinference_prompt_tokens_total{model="vendor/qwen",qos="batch",tenant="default"} 7"#,
    ] {
        assert!(out.contains(line), "missing {line}:\n{out}");
    }
    assert!(!out.contains("what-the-vendor-said"), "{out}");
}

// --- the pick path, end to end ----------------------------------------------

/// An OpenAI chat request for `qwen`.
const BODY: &[u8] = br#"{"model":"qwen","messages":[{"role":"user","content":"hi"}]}"#;

/// The samples of counter `family` in `out` that are not zero. Families are
/// registered with every label up front, so absence must be checked by value.
fn nonzero<'a>(out: &'a str, family: &str) -> Vec<&'a str> {
    out.lines()
        .filter(|l| l.starts_with(&format!("{family}{{")) && !l.ends_with(" 0"))
        .collect()
}

/// The `model` a body names.
fn model_in(body: &[u8]) -> String {
    serde_json::from_slice::<serde_json::Value>(body).expect("a JSON body")["model"]
        .as_str()
        .expect("a string model")
        .to_string()
}

/// A good pick names the worker and reserves its in-flight state.
#[tokio::test]
async fn a_good_pick_returns_the_worker_and_reserves_its_state() {
    let t = ServiceBuilder::new()
        .pool("qwen-ws", "qwen", &["10.0.0.1:8000"])
        .build()
        .await;

    let out = t.pick(BODY, 7, Qos::Interactive, None).await;
    let PickAndRecordOutcome::Ok {
        endpoint,
        response_id,
        body,
        model,
    } = out
    else {
        panic!("{out:?}");
    };
    assert_eq!(endpoint, "10.0.0.1:8000");
    assert_eq!(response_id, 7);
    assert!(body.is_empty(), "an unchanged body comes back empty");
    assert_eq!(model, "qwen");
    assert_eq!(t.render_calls(), 1);

    // What ReportFirstToken and ReportFinalToken will find.
    assert_eq!(t.svc.observations.pending.len(), 1);
    let meta = t
        .svc
        .observations
        .labels
        .take(7)
        .expect("labels for the final report");
    assert_eq!(meta.model, "qwen");
    assert_eq!(meta.qos, Qos::Interactive);
    assert_eq!(meta.tenant, "acme");
    assert!(!meta.streaming);
    assert!(meta.provider.is_none());
    // What the next pick on this pool sees.
    assert_eq!(t.pools[0].inflight.get("10.0.0.1:8000"), 1);
    let dispatches = t.pools[0].inflight_prefixes.dispatches_for("10.0.0.1:8000");
    assert_eq!(dispatches.len(), 1);
    assert_eq!(dispatches[0].input_tokens, 32, "the prompt's token count");
    assert_eq!(dispatches[0].uncached_tokens, 32);

    let out = t.metrics();
    for line in [
        r#"kinference_routed_requests_total{destination="qwen-ws",tenant="default",type="Local"} 1"#,
        r#"kinference_prefix_requested_blocks_total{model="qwen",qos="interactive"} 2"#,
    ] {
        assert!(out.contains(line), "missing {line}:\n{out}");
    }
    assert!(nonzero(&out, "kinference_score_degraded_total").is_empty());
    assert!(nonzero(&out, "kinference_policy_decisions_total").is_empty());
}

/// A streaming request comes back rewritten with `stream_options.include_usage`
/// even though its model did not change.
#[tokio::test]
async fn a_streaming_pick_returns_the_rewritten_body() {
    let t = ServiceBuilder::new()
        .pool("qwen-ws", "qwen", &["10.0.0.1:8000"])
        .build()
        .await;
    let body = br#"{"model":"qwen","stream":true,"messages":[{"role":"user","content":"hi"}]}"#;

    let out = t.pick(body, 1, Qos::Interactive, None).await;
    let PickAndRecordOutcome::Ok { body, .. } = out else {
        panic!("{out:?}");
    };
    let rewritten: serde_json::Value = serde_json::from_slice(&body).expect("a JSON body");
    assert_eq!(rewritten["stream_options"]["include_usage"], true);
    assert_eq!(model_in(&body), "qwen");
    assert!(
        t.svc.observations.labels.take(1).expect("labels").streaming,
        "the labels remember that the request streams"
    );
}

/// A model nothing serves is refused without scoring.
#[tokio::test]
async fn an_unknown_model_yields_no_workers() {
    let t = ServiceBuilder::new()
        .pool("qwen-ws", "qwen", &["10.0.0.1:8000"])
        .build()
        .await;
    let body = br#"{"model":"llama","messages":[{"role":"user","content":"hi"}]}"#;

    let out = t.pick(body, 1, Qos::Interactive, None).await;
    let PickAndRecordOutcome::NoWorkers { model } = out else {
        panic!("{out:?}");
    };
    assert_eq!(model, "llama");
    assert_eq!(t.render_calls(), 0);
    assert_eq!(t.svc.observations.pending.len(), 0);
    assert_eq!(t.pools[0].inflight.get("10.0.0.1:8000"), 0);
    assert!(nonzero(&t.metrics(), "kinference_routed_requests_total").is_empty());
}

/// A body that is not a JSON object with a `model` is refused with the
/// reason, and nothing is reserved.
#[tokio::test]
async fn a_malformed_body_is_a_bad_request() {
    let t = ServiceBuilder::new()
        .pool("qwen-ws", "qwen", &["10.0.0.1:8000"])
        .build()
        .await;
    let cases: [(&[u8], &str); 4] = [
        (b"{not json", "body is not valid JSON: "),
        (b"[1,2]", "body is not a JSON object"),
        (
            br#"{"messages":[]}"#,
            "request body has an empty or absent `model`",
        ),
        (
            br#"{"model":"","messages":[]}"#,
            "request body has an empty or absent `model`",
        ),
    ];
    for (body, expected) in cases {
        let out = t.pick(body, 1, Qos::Interactive, None).await;
        let PickAndRecordOutcome::BadRequest { reason, model } = out else {
            panic!("{out:?}");
        };
        assert!(reason.starts_with(expected), "{reason}");
        assert_eq!(model, "");
    }
    assert_eq!(t.render_calls(), 0);
    assert_eq!(t.svc.observations.pending.len(), 0);
}

/// A policy that rejects the request leaves no state behind, though a worker
/// was available, and renders nothing when no rule can match.
#[tokio::test]
async fn a_policy_rejection_leaves_no_state() {
    let t = ServiceBuilder::new()
        .pool("qwen-ws", "qwen", &["10.0.0.1:8000"])
        .policy(serde_json::json!({"unmatched": "Reject"}))
        .build()
        .await;

    let out = t
        .pick(BODY, 1, Qos::Interactive, Some(&TestService::pool_ref()))
        .await;
    let PickAndRecordOutcome::PolicyRejected { reason, model } = out else {
        panic!("{out:?}");
    };
    assert_eq!(reason, "no rule matched and unmatched=Reject");
    assert_eq!(model, "qwen");
    assert_eq!(t.render_calls(), 0);
    assert_eq!(t.svc.observations.pending.len(), 0);
    assert_eq!(t.pools[0].inflight.get("10.0.0.1:8000"), 0);

    let out = t.metrics();
    assert!(out.contains(r#"kinference_policy_decisions_total{outcome="rejected_unmatched"} 1"#));
    assert!(nonzero(&out, "kinference_routed_requests_total").is_empty());
}

/// `inputTokens` is the prompt's token count, not a multiple of a block size:
/// a prompt of 40 tokens matches a rule for more than 32.
#[tokio::test]
async fn input_tokens_is_the_token_count_of_the_prompt() {
    let t = ServiceBuilder::new()
        .pool("qwen-ws", "qwen", &["10.0.0.1:8000"])
        .provider(
            "cloud",
            serde_json::json!([{"name": "vendor/qwen", "aliases": ["qwen"]}]),
        )
        .render(Render::Tokens((1..=40).collect()))
        .policy(serde_json::json!({"rules": [{"name": "long-to-cloud",
            "matches": [{"inputTokens": {"greaterThan": 32}}],
            "route": {"consider": [{"type": "Provider"}], "select": [{"order": ["cloud"]}]}}]}))
        .build()
        .await;

    let out = t
        .pick(BODY, 1, Qos::Interactive, Some(&TestService::pool_ref()))
        .await;
    assert!(
        matches!(out, PickAndRecordOutcome::Provider { .. }),
        "{out:?}"
    );
}

/// `auto` resolves to the one model the fleet serves, and the body is
/// rewritten to name it.
#[tokio::test]
async fn auto_resolves_to_the_only_model_and_rewrites_the_body() {
    let t = ServiceBuilder::new()
        .pool("qwen-ws", "qwen", &["10.0.0.1:8000"])
        .build()
        .await;
    let body = br#"{"model":"auto","messages":[{"role":"user","content":"hi"}]}"#;

    let out = t.pick(body, 1, Qos::Interactive, None).await;
    let PickAndRecordOutcome::Ok { model, body, .. } = out else {
        panic!("{out:?}");
    };
    assert_eq!(model, "qwen");
    assert_eq!(model_in(&body), "qwen");
    let rewritten: serde_json::Value = serde_json::from_slice(&body).expect("a JSON body");
    assert_eq!(rewritten["messages"][0]["content"], "hi");
    assert_eq!(
        t.svc.observations.labels.take(1).expect("labels").model,
        "qwen"
    );
    assert!(t.metrics().contains(
        r#"kinference_routed_requests_total{destination="qwen-ws",tenant="default",type="Local"} 1"#
    ));
}

/// Before any model is known, `auto` has nothing to resolve to.
#[tokio::test]
async fn auto_with_no_models_yields_no_workers() {
    let t = ServiceBuilder::new().build().await;
    let body = br#"{"model":"auto","messages":[{"role":"user","content":"hi"}]}"#;

    let out = t.pick(body, 1, Qos::Interactive, None).await;
    let PickAndRecordOutcome::NoWorkers { model } = out else {
        panic!("{out:?}");
    };
    assert_eq!(model, "auto");
}

/// A declared alias resolves to the upstream an engine serves, and the body is
/// rewritten to the upstream. Without the named pool there is no alias table.
#[tokio::test]
async fn an_alias_resolves_to_the_upstream_and_rewrites_the_body() {
    let t = ServiceBuilder::new()
        .pool("qwen-ws", "qwen", &["10.0.0.1:8000"])
        .alias("qwen-ws", "qwen", &["qwen-alias"])
        .policy(serde_json::json!({}))
        .build()
        .await;
    let body = br#"{"model":"qwen-alias","messages":[{"role":"user","content":"hi"}]}"#;

    let out = t
        .pick(body, 1, Qos::Interactive, Some(&TestService::pool_ref()))
        .await;
    let PickAndRecordOutcome::Ok {
        model,
        endpoint,
        body: rewritten,
        ..
    } = out
    else {
        panic!("{out:?}");
    };
    assert_eq!(model, "qwen");
    assert_eq!(endpoint, "10.0.0.1:8000");
    assert_eq!(model_in(&rewritten), "qwen");
    let out = t.metrics();
    assert!(out.contains(r#"kinference_policy_decisions_total{outcome="unmatched_served"} 1"#));
    assert!(out.contains(
        r#"kinference_routed_requests_total{destination="qwen-ws",tenant="default",type="Local"} 1"#
    ));

    let out = t.pick(body, 2, Qos::Interactive, None).await;
    let PickAndRecordOutcome::NoWorkers { model } = out else {
        panic!("{out:?}");
    };
    assert_eq!(model, "qwen-alias");
}

/// A pick whose tokenize failed: chosen on load alone, with the same state
/// reserved as a good pick, minus the prefix blocks.
async fn degraded_pick(render: Render) {
    let t = ServiceBuilder::new()
        .pool("qwen-ws", "qwen", &["10.0.0.1:8000"])
        .render(render)
        .build()
        .await;

    let out = t.pick(BODY, 1, Qos::Interactive, None).await;
    let PickAndRecordOutcome::Degraded {
        endpoint,
        response_id,
        reason,
        body,
        model,
    } = out
    else {
        panic!("{out:?}");
    };
    assert_eq!(endpoint, "10.0.0.1:8000");
    assert_eq!(response_id, 1);
    assert_eq!(reason, "tokenize unavailable across the fleet");
    assert!(body.is_empty());
    assert_eq!(model, "qwen");

    assert_eq!(t.svc.observations.pending.len(), 1);
    assert_eq!(t.pools[0].inflight.get("10.0.0.1:8000"), 1);
    let dispatches = t.pools[0].inflight_prefixes.dispatches_for("10.0.0.1:8000");
    assert_eq!(dispatches.len(), 1);
    assert_eq!(dispatches[0].input_tokens, 0, "no tokens, so no blocks");

    let out = t.metrics();
    for line in [
        r#"kinference_score_degraded_total{reason="tokenize"} 1"#,
        r#"kinference_tokenize_total{api="chat_completions",path="unavailable"} 1"#,
        r#"kinference_routed_requests_total{destination="qwen-ws",tenant="default",type="Local"} 1"#,
    ] {
        assert!(out.contains(line), "missing {line}:\n{out}");
    }
    assert!(nonzero(&out, "kinference_prefix_requested_blocks_total").is_empty());
}

/// `/render` answering with an error degrades the pick.
#[tokio::test]
async fn a_failing_render_degrades_to_a_load_only_pick() {
    degraded_pick(Render::Failing).await;
}

/// No worker to tokenize against degrades the pick the same way.
#[tokio::test]
async fn no_render_endpoint_degrades_to_a_load_only_pick() {
    degraded_pick(Render::Absent).await;
}

/// The rule for batch sends the request to the provider, with the body naming
/// the vendor's model and no pool state touched. The interactive request
/// before it stayed local.
#[tokio::test]
async fn a_batch_request_fails_over_to_the_provider() {
    let (t, [local, cloud]) = local_and_cloud_picks().await;
    assert!(
        matches!(local, PickAndRecordOutcome::Ok { .. }),
        "{local:?}"
    );
    let PickAndRecordOutcome::Provider {
        pick,
        response_id,
        body,
    } = cloud
    else {
        panic!("{cloud:?}");
    };
    assert_eq!(pick.provider.name, "cloud");
    assert_eq!(pick.upstream_model, "vendor/qwen");
    assert_eq!(pick.canonical_model, "qwen");
    assert_eq!(response_id, 2);
    assert_eq!(model_in(&body), "vendor/qwen");

    // Only the local pick reserved pool state.
    assert_eq!(t.svc.observations.pending.len(), 1);
    assert_eq!(t.pools[0].inflight.get("10.0.0.1:8000"), 1);
    let labels = t
        .svc
        .observations
        .labels
        .provider_pick_for(2)
        .expect("provider labels for the reports");
    assert_eq!(labels.provider.name, "cloud");
    assert_eq!(labels.model, "vendor/qwen");

    let out = t.metrics();
    for line in [
        r#"kinference_routed_requests_total{destination="cloud",tenant="default",type="Provider"} 1"#,
        r#"kinference_routed_requests_total{destination="qwen-ws",tenant="default",type="Local"} 1"#,
        r#"kinference_policy_decisions_total{outcome="chosen"} 1"#,
        r#"kinference_policy_decisions_total{outcome="unmatched_served"} 1"#,
        r#"kinference_policy_rule_matches_total{rule="batch-to-cloud"} 1"#,
    ] {
        assert!(out.contains(line), "missing {line}:\n{out}");
    }
}

/// A named pool the snapshot does not hold routes on load alone.
#[tokio::test]
async fn a_named_pool_the_snapshot_lacks_fails_open() {
    let t = ServiceBuilder::new()
        .pool("qwen-ws", "qwen", &["10.0.0.1:8000"])
        .build()
        .await;

    let out = t
        .pick(BODY, 1, Qos::Interactive, Some(&TestService::pool_ref()))
        .await;
    assert!(matches!(out, PickAndRecordOutcome::Ok { .. }), "{out:?}");
    assert_eq!(
        t.render_calls(),
        1,
        "the requested model, as without a policy"
    );
    let out = t.metrics();
    assert!(out.contains(r#"kinference_policy_decisions_total{outcome="unknown_pool"} 1"#));
    assert!(out.contains(
        r#"kinference_routed_requests_total{destination="qwen-ws",tenant="default",type="Local"} 1"#
    ));
}

/// With policy off, a named pool is ignored and no decision is recorded.
#[tokio::test]
async fn with_policy_off_a_named_pool_is_ignored() {
    let t = ServiceBuilder::new()
        .pool("qwen-ws", "qwen", &["10.0.0.1:8000"])
        .without_policy()
        .build()
        .await;

    let out = t
        .pick(BODY, 1, Qos::Interactive, Some(&TestService::pool_ref()))
        .await;
    assert!(matches!(out, PickAndRecordOutcome::Ok { .. }), "{out:?}");
    assert!(nonzero(&t.metrics(), "kinference_policy_decisions_total").is_empty());
}

/// A worker that has not finished its initial sync is not picked, though its
/// pool claims the model.
#[tokio::test]
async fn a_worker_still_syncing_is_not_picked() {
    let t = ServiceBuilder::new()
        .pool("qwen-ws", "qwen", &["10.0.0.1:8000"])
        .still_syncing()
        .build()
        .await;

    let out = t.pick(BODY, 1, Qos::Interactive, None).await;
    let PickAndRecordOutcome::NoWorkers { model } = out else {
        panic!("{out:?}");
    };
    assert_eq!(model, "qwen");
    assert_eq!(t.render_calls(), 0);
}

/// With no policy, when a model's render fails on one worker set, the
/// router renders the model on the next worker set and scores both from
/// those tokens.
#[tokio::test]
async fn without_a_policy_a_failed_render_falls_back_to_the_next_pool() {
    let t = ServiceBuilder::new()
        .render(Render::FailingFirst(1, (1..=32).collect()))
        .pool("qwen-ws", "qwen", &["10.0.0.1:8000"])
        .pool("qwen-ws-2", "qwen", &["10.0.0.2:8000"])
        .build()
        .await;
    make_busy(&t, 2);

    let out = t.pick(BODY, 1, Qos::Interactive, None).await;
    let PickAndRecordOutcome::Ok { endpoint, .. } = &out else {
        panic!("{out:?}");
    };
    assert_eq!(endpoint, "10.0.0.1:8000");
    assert_eq!(t.render_calls(), 2);
    let metrics = t.metrics();
    assert!(nonzero(&metrics, "kinference_score_degraded_total").is_empty());
    assert!(
        metrics.contains(r#"kinference_tokenize_failed_total{workerset="default/qwen-ws"} 1"#),
        "the failed render is still counted: {:?}",
        nonzero(&metrics, "kinference_tokenize_failed_total")
    );
}

/// With no policy, a model whose render fails on two worker sets renders on
/// no third one. Every worker set still competes on load alone.
#[tokio::test]
async fn without_a_policy_failed_renders_stop_after_one_fallback() {
    let t = ServiceBuilder::new()
        .render(Render::Failing)
        .pool("qwen-ws", "qwen", &["10.0.0.1:8000"])
        .pool("qwen-ws-2", "qwen", &["10.0.0.2:8000"])
        .pool("qwen-ws-3", "qwen", &["10.0.0.3:8000"])
        .build()
        .await;
    make_busy(&t, 1);
    make_busy(&t, 2);

    let out = t.pick(BODY, 1, Qos::Interactive, None).await;
    let PickAndRecordOutcome::Degraded { endpoint, .. } = &out else {
        panic!("{out:?}");
    };
    assert_eq!(endpoint, "10.0.0.3:8000");
    assert_eq!(t.render_calls(), 2);
}

/// Two worker sets serving one model: the pick goes to the one with the
/// shorter predicted wait, tokenizing once for both.
#[tokio::test]
async fn two_pools_serving_one_model_pick_the_less_loaded() {
    let t = ServiceBuilder::new()
        .pool("busy-ws", "qwen", &["10.0.0.1:8000"])
        .pool("idle-ws", "qwen", &["10.0.0.2:8000"])
        .build()
        .await;
    // Worker 1 was scraped with a deep queue; worker 2 reads as idle.
    t.svc.scoring.scrape.record_sample_for_test(
        1,
        kinference_fleet::scrape::MetricsSample {
            waiting: 64,
            scraped_at: Some(Instant::now()),
            ..Default::default()
        },
    );

    let out = t.pick(BODY, 1, Qos::Interactive, None).await;
    let PickAndRecordOutcome::Ok { endpoint, .. } = out else {
        panic!("{out:?}");
    };
    assert_eq!(endpoint, "10.0.0.2:8000");
    assert_eq!(t.render_calls(), 1, "the second pool reuses the tokens");
    assert!(t.metrics().contains(
        r#"kinference_routed_requests_total{destination="idle-ws",tenant="default",type="Local"} 1"#
    ));
}

/// `start` builds the service from empty handles, and `grpc::server`
/// serves it.
#[tokio::test]
async fn start_builds_from_empty_handles() {
    let registry = prometheus::Registry::new();
    let config = RouterConfig {
        tokenize: TokenizeConfig::default(),
        metrics: MetricsConfig::default(),
        bodies: BodyLimits {
            max_total_bytes: 1024,
            max_request_bytes: 512,
            ttl: Duration::from_secs(1),
            idle_timeout: Duration::from_secs(1),
        },
        observation_ttl: Duration::from_secs(1),
    };
    let fleet = FleetHandles {
        pools: PoolRegistry::new(),
        models: Arc::new(ModelIndex::new()),
        scrape: Arc::new(MetricsRegistry::new()),
    };
    let policy = PolicyHandles {
        store: None,
        provider_health: Arc::new(ProviderHealthStore::new()),
    };
    let service =
        KinferenceService::start(config, fleet, policy, &registry, CancellationToken::new())
            .expect("a service");
    assert!(service.policy.is_none());
    let _server = crate::grpc::server(service);
}

const MESSAGES_BODY: &[u8] = br#"{"model":"qwen","max_tokens":8,"stream":true,"system":"be brief","messages":[{"role":"user","content":"hi"}]}"#;

/// A Messages pick posts the pushed body unchanged to `/v1/messages/render`,
/// reserves the prefix blocks of the token ids, and adds no `stream_options`
/// to a streaming body.
#[tokio::test]
async fn a_messages_pick_renders_the_body_unchanged() {
    let t = ServiceBuilder::new()
        .pool("qwen-ws", "qwen", &["10.0.0.1:8000"])
        .build()
        .await;

    let out = t
        .pick_as(ApiCall::Messages, MESSAGES_BODY, 1, Qos::Interactive, None)
        .await;
    let PickAndRecordOutcome::Ok { endpoint, body, .. } = out else {
        panic!("{out:?}");
    };
    assert_eq!(endpoint, "10.0.0.1:8000");
    assert!(body.is_empty(), "the pushed body goes out unchanged");

    let seen = t.render_requests();
    assert_eq!(seen.len(), 1);
    assert_eq!(seen[0].path, "/v1/messages/render");
    assert_eq!(seen[0].body, MESSAGES_BODY);
    let dispatches = t.pools[0].inflight_prefixes.dispatches_for("10.0.0.1:8000");
    assert_eq!(dispatches[0].input_tokens, 32);
    assert_eq!(
        dispatches[0].remaining.len(),
        2,
        "32 tokens in blocks of 16"
    );
    assert!(
        t.svc.observations.labels.take(1).expect("labels").streaming,
        "the labels remember that the request streams"
    );
}

/// A Messages pick for an alias rewrites `model` alone, and `/render` sees
/// the rewritten body.
#[tokio::test]
async fn a_messages_pick_for_an_alias_rewrites_only_the_model() {
    let t = ServiceBuilder::new()
        .pool("qwen-ws", "qwen", &["10.0.0.1:8000"])
        .alias("qwen-ws", "qwen", &["sonnet"])
        .policy(serde_json::json!({"rules": []}))
        .build()
        .await;
    let pool = TestService::pool_ref();
    let pushed = br#"{"model":"sonnet","max_tokens":8,"stream":true,"messages":[]}"#;

    let out = t
        .pick_as(ApiCall::Messages, pushed, 1, Qos::Interactive, Some(&pool))
        .await;
    let PickAndRecordOutcome::Ok { body, .. } = out else {
        panic!("{out:?}");
    };
    let mut expected: serde_json::Value = serde_json::from_slice(pushed).expect("a JSON body");
    expected["model"] = "qwen".into();
    let rewritten: serde_json::Value = serde_json::from_slice(&body).expect("a JSON body");
    assert_eq!(rewritten, expected);
    assert_eq!(t.render_requests()[0].body, body);
}

/// A Messages pick whose render fails is chosen on load alone.
#[tokio::test]
async fn a_messages_pick_with_a_failing_render_is_degraded() {
    let t = ServiceBuilder::new()
        .pool("qwen-ws", "qwen", &["10.0.0.1:8000"])
        .render(Render::Failing)
        .build()
        .await;

    let out = t
        .pick_as(ApiCall::Messages, MESSAGES_BODY, 1, Qos::Interactive, None)
        .await;
    let PickAndRecordOutcome::Degraded { endpoint, .. } = out else {
        panic!("{out:?}");
    };
    assert_eq!(endpoint, "10.0.0.1:8000");
    assert_eq!(t.render_requests()[0].path, "/v1/messages/render");

    let out = t.metrics();
    for line in [
        r#"kinference_score_degraded_total{reason="tokenize"} 1"#,
        r#"kinference_tokenize_total{api="messages",path="unavailable"} 1"#,
    ] {
        assert!(out.contains(line), "missing {line}:\n{out}");
    }
}

/// A Messages pick for a model that only an Anthropic provider declares
/// returns that provider, with the body naming the vendor's model.
#[tokio::test]
async fn a_messages_pick_returns_an_anthropic_provider() {
    let t = ServiceBuilder::new()
        .pool("qwen-ws", "qwen", &["10.0.0.1:8000"])
        .anthropic_provider(
            "anthropic",
            serde_json::json!([{"name": "vendor/claude", "aliases": ["claude"]}]),
        )
        .policy(serde_json::json!({"rules": [{"name": "to-cloud", "route": {
            "consider": [{"type": "Provider"}],
            "select": [{"order": ["anthropic"]}]}}]}))
        .build()
        .await;
    let pool = TestService::pool_ref();
    let pushed = br#"{"model":"claude","max_tokens":8,"stream":true,"messages":[]}"#;

    let out = t
        .pick_as(ApiCall::Messages, pushed, 1, Qos::Interactive, Some(&pool))
        .await;
    let PickAndRecordOutcome::Provider { body, .. } = out else {
        panic!("{out:?}");
    };
    let rewritten: serde_json::Value = serde_json::from_slice(&body).expect("a JSON body");
    assert_eq!(rewritten["model"], "vendor/claude");
    assert!(rewritten.get("stream_options").is_none(), "{rewritten}");
    assert_eq!(t.render_calls(), 0);
}

const COUNT_TOKENS_BODY: &[u8] = br#"{"model":"qwen","messages":[{"role":"user","content":"hi"}]}"#;

/// A token-count pick is `Ok` on load alone and makes no render call,
/// whatever the render service would answer.
#[tokio::test]
async fn a_token_count_pick_makes_no_render_call() {
    for render in [Render::Tokens((1..=32).collect()), Render::Failing] {
        let t = ServiceBuilder::new()
            .pool("qwen-ws", "qwen", &["10.0.0.1:8000"])
            .render(render)
            .build()
            .await;

        let out = t
            .pick_as(
                ApiCall::MessagesCountTokens,
                COUNT_TOKENS_BODY,
                1,
                Qos::Interactive,
                None,
            )
            .await;
        let PickAndRecordOutcome::Ok { endpoint, body, .. } = out else {
            panic!("{out:?}");
        };
        assert_eq!(endpoint, "10.0.0.1:8000");
        assert!(body.is_empty(), "the pushed body goes out unchanged");
        assert_eq!(t.render_calls(), 0);

        let out = t.metrics();
        for family in [
            "kinference_tokenize_total",
            "kinference_score_degraded_total",
            "kinference_predicted_ttft_ms_count",
        ] {
            assert!(nonzero(&out, family).is_empty(), "{family}:\n{out}");
        }
    }
}

/// Two worker sets serving one model: a token-count pick goes to the less
/// loaded one, and neither set gets a render call.
#[tokio::test]
async fn a_token_count_pick_across_two_pools_makes_no_render_call() {
    let t = ServiceBuilder::new()
        .pool("busy-ws", "qwen", &["10.0.0.1:8000"])
        .pool("idle-ws", "qwen", &["10.0.0.2:8000"])
        .build()
        .await;
    t.svc.scoring.scrape.record_sample_for_test(
        1,
        kinference_fleet::scrape::MetricsSample {
            waiting: 64,
            scraped_at: Some(Instant::now()),
            ..Default::default()
        },
    );

    let out = t
        .pick_as(
            ApiCall::MessagesCountTokens,
            COUNT_TOKENS_BODY,
            1,
            Qos::Interactive,
            None,
        )
        .await;
    let PickAndRecordOutcome::Ok { endpoint, .. } = out else {
        panic!("{out:?}");
    };
    assert_eq!(endpoint, "10.0.0.2:8000");
    assert_eq!(t.render_calls(), 0);
}

/// A token-count pick gives the policy no input token count, so a rule on
/// `inputTokens` doesn't match and the request stays local.
#[tokio::test]
async fn a_token_count_pick_matches_no_input_tokens_rule() {
    let t = ServiceBuilder::new()
        .pool("qwen-ws", "qwen", &["10.0.0.1:8000"])
        .anthropic_provider(
            "anthropic",
            serde_json::json!([{"name": "vendor/qwen", "aliases": ["qwen"]}]),
        )
        .policy(serde_json::json!({"rules": [{"name": "short-to-cloud",
            "matches": [{"inputTokens": {"lessThan": 100}}],
            "route": {"consider": [{"type": "Provider"}], "select": [{"order": ["anthropic"]}]}}]}))
        .build()
        .await;
    let pool = TestService::pool_ref();

    let out = t
        .pick_as(
            ApiCall::MessagesCountTokens,
            COUNT_TOKENS_BODY,
            1,
            Qos::Interactive,
            Some(&pool),
        )
        .await;
    assert!(matches!(out, PickAndRecordOutcome::Ok { .. }), "{out:?}");
    assert_eq!(t.render_calls(), 0);

    let out = t.metrics();
    assert!(nonzero(&out, "kinference_policy_rule_matches_total").is_empty());
    assert!(nonzero(&out, "kinference_predicted_ttft_ms_count").is_empty());
}

/// A local token-count pick reserves no in-flight state and leaves nothing
/// for the reports, and the next pick sees an idle worker.
#[tokio::test]
async fn a_local_token_count_pick_writes_no_state() {
    let t = ServiceBuilder::new()
        .pool("qwen-ws", "qwen", &["10.0.0.1:8000"])
        .build()
        .await;

    let out = t
        .pick_as(
            ApiCall::MessagesCountTokens,
            COUNT_TOKENS_BODY,
            1,
            Qos::Interactive,
            None,
        )
        .await;
    assert!(matches!(out, PickAndRecordOutcome::Ok { .. }), "{out:?}");

    assert!(t.svc.observations.pending.is_empty());
    assert!(t.svc.observations.labels.take(1).is_none());
    assert_eq!(t.pools[0].inflight.get("10.0.0.1:8000"), 0);
    assert_eq!(t.pools[0].inflight_prefixes.len(), 0);

    let out = t.metrics();
    assert!(nonzero(&out, "kinference_prefix_requested_blocks_total").is_empty());
    let routed = r#"kinference_routed_requests_total{destination="qwen-ws",tenant="default",type="Local"} 1"#;
    assert!(out.contains(routed), "missing {routed}:\n{out}");
}

/// The provider pick for `api_call` from a service whose only destination
/// for `claude` is an Anthropic provider that declares `spec.path`.
async fn provider_pick_with_a_path(api_call: ApiCall) -> (TestService, ProviderPick) {
    let t = ServiceBuilder::new()
        .pool("qwen-ws", "qwen", &["10.0.0.1:8000"])
        .anthropic_provider(
            "anthropic",
            serde_json::json!([{"name": "vendor/claude", "aliases": ["claude"]}]),
        )
        .provider_path("/v1/messages")
        .policy(serde_json::json!({"rules": [{"name": "to-cloud", "route": {
            "consider": [{"type": "Provider"}],
            "select": [{"order": ["anthropic"]}]}}]}))
        .build()
        .await;
    let pool = TestService::pool_ref();
    let pushed = br#"{"model":"claude","messages":[]}"#;

    let out = t
        .pick_as(api_call, pushed, 1, Qos::Interactive, Some(&pool))
        .await;
    let PickAndRecordOutcome::Provider { pick, .. } = out else {
        panic!("{out:?}");
    };
    (t, pick)
}

/// A provider token-count pick has no path, where a Messages pick has the
/// path that the provider declares.
#[tokio::test]
async fn a_provider_token_count_pick_has_no_path() {
    let (_, pick) = provider_pick_with_a_path(ApiCall::Messages).await;
    assert_eq!(pick.path.as_deref(), Some("/v1/messages"));

    let (t, pick) = provider_pick_with_a_path(ApiCall::MessagesCountTokens).await;
    assert_eq!(pick.path, None);
    assert_eq!(t.render_calls(), 0);
}

/// The first-token report releases the record of a provider token-count
/// pick, where the record of a Messages pick stays for the final report.
#[tokio::test]
async fn the_first_token_report_releases_a_provider_token_count_pick() {
    let (t, _) = provider_pick_with_a_path(ApiCall::Messages).await;
    assert!(t.svc.observations.record_provider_first_token(1, 40, 200));
    assert!(t.svc.observations.labels.provider_pick_for(1).is_some());

    let (t, _) = provider_pick_with_a_path(ApiCall::MessagesCountTokens).await;
    assert!(t.svc.observations.labels.provider_pick_for(1).is_some());
    assert!(t.svc.observations.record_provider_first_token(1, 40, 200));
    assert!(t.svc.observations.labels.provider_pick_for(1).is_none());
}

/// A provider token-count pick whose body asks for a stream records no
/// time to first token, because the report has the total latency.
#[tokio::test]
async fn a_provider_token_count_pick_records_no_ttft() {
    let t = ServiceBuilder::new()
        .pool("qwen-ws", "qwen", &["10.0.0.1:8000"])
        .anthropic_provider(
            "anthropic",
            serde_json::json!([{"name": "vendor/claude", "aliases": ["claude"]}]),
        )
        .policy(serde_json::json!({"rules": [{"name": "to-cloud", "route": {
            "consider": [{"type": "Provider"}],
            "select": [{"order": ["anthropic"]}]}}]}))
        .build()
        .await;
    let pool = TestService::pool_ref();
    let pushed = br#"{"model":"claude","stream":true,"messages":[]}"#;

    let out = t
        .pick_as(
            ApiCall::MessagesCountTokens,
            pushed,
            1,
            Qos::Interactive,
            Some(&pool),
        )
        .await;
    assert!(
        matches!(out, PickAndRecordOutcome::Provider { .. }),
        "{out:?}"
    );
    assert!(t.svc.observations.record_provider_first_token(1, 40, 200));

    let provider = kinference_policy::engine::ObjectKey::new("default", "anthropic");
    assert_eq!(
        t.svc
            .observations
            .provider_health
            .observed_ttft_ms(&provider),
        None
    );
}

/// Four worker sets that all declare the alias `coding`, over three upstream
/// models: `glm-ws` serves `glm-up`, `qwen-ws` and `qwen-ws-2` both serve
/// `qwen-up`, and `llama-ws` serves `llama-up`. The policy has no rules, so
/// every request takes the unmatched route, which considers every set. Each
/// render takes 50ms.
async fn three_model_fleet() -> TestService {
    let sets = [
        ("glm-ws", "glm-up", "10.0.0.1:8000"),
        ("qwen-ws", "qwen-up", "10.0.0.2:8000"),
        ("qwen-ws-2", "qwen-up", "10.0.0.3:8000"),
        ("llama-ws", "llama-up", "10.0.0.4:8000"),
    ];
    let mut b = ServiceBuilder::new().render(Render::Delayed(
        (1..=32).collect(),
        Duration::from_millis(50),
    ));
    for (set, upstream, addr) in sets {
        b = b
            .pool(set, upstream, &[addr])
            .alias(set, upstream, &["coding"]);
    }
    b.policy(serde_json::json!({"rules": []})).build().await
}

/// The models that the fake `/render` was asked to render, sorted.
fn rendered_models(t: &TestService) -> Vec<String> {
    let mut models: Vec<String> = t
        .render_requests()
        .iter()
        .map(|r| model_in(&r.body))
        .collect();
    models.sort();
    models
}

/// When a policy scores a body against a model other than the one
/// that the body names, `/render` gets the body naming the model scored
/// there, since the render endpoint refuses a model that it does not serve.
#[tokio::test]
async fn an_openai_body_is_rendered_under_each_model_scored() {
    let t = shared_alias_fleet("glm-ws").await;
    let (endpoint, sent) = pick_by_name(&t, "coding").await;
    assert_eq!(endpoint, "10.0.0.2:8000");
    assert_eq!(sent, "qwen-up");

    let mut rendered: Vec<String> = t
        .render_requests()
        .iter()
        .map(|r| {
            assert_eq!(r.path, "/v1/chat/completions/render");
            model_in(&r.body)
        })
        .collect();
    // Concurrent, so in no particular order.
    rendered.sort();
    assert_eq!(rendered, ["glm-up", "qwen-up"]);
}

/// The router renders the body once per upstream model that the policy
/// considers, all at once: `glm-up`, `qwen-up` and `llama-up` render in one
/// round. `qwen-ws-2` scores from `qwen-up`'s tokens.
#[tokio::test]
async fn an_openai_body_renders_each_candidate_model_once_and_at_once() {
    let t = three_model_fleet().await;
    let body = br#"{"model":"coding","messages":[{"role":"user","content":"hi"}]}"#;

    let out = t
        .pick(body, 1, Qos::Interactive, Some(&TestService::pool_ref()))
        .await;
    assert!(matches!(out, PickAndRecordOutcome::Ok { .. }), "{out:?}");
    assert_eq!(rendered_models(&t), ["glm-up", "llama-up", "qwen-up"]);
    assert_eq!(t.render_peak_concurrency(), 3);
    assert!(nonzero(&t.metrics(), "kinference_score_degraded_total").is_empty());
}

const CODING: &[u8] = br#"{"model":"coding","messages":[{"role":"user","content":"hi"}]}"#;

/// `glm-ws` serving `glm-up` at worker 1 and `qwen-ws` serving `qwen-up` at
/// worker 2, both declaring `coding`, under `policy`.
async fn coding_fleet(render: Render, policy: serde_json::Value) -> TestService {
    ServiceBuilder::new()
        .render(render)
        .pool("glm-ws", "glm-up", &["10.0.0.1:8000"])
        .alias("glm-ws", "glm-up", &["coding"])
        .pool("qwen-ws", "qwen-up", &["10.0.0.2:8000"])
        .alias("qwen-ws", "qwen-up", &["coding"])
        .policy(policy)
        .build()
        .await
}

/// Whether the router sent one request to worker set `set`.
fn routed_locally_to(t: &TestService, set: &str) -> bool {
    t.metrics().contains(&format!(
        r#"kinference_routed_requests_total{{destination="{set}",tenant="default",type="Local"}} 1"#
    ))
}

/// Gives worker `id` a queue deep enough to lose on predicted wait.
fn make_busy(t: &TestService, id: u64) {
    t.svc.scoring.scrape.record_sample_for_test(
        id,
        kinference_fleet::scrape::MetricsSample {
            waiting: 60,
            scraped_at: Some(Instant::now()),
            ..Default::default()
        },
    );
}

/// Gives worker `id` a context window of `len` tokens for `model`.
fn set_context_window(t: &TestService, id: u64, model: &str, len: u32) {
    t.svc.scoring.scrape.record_models_for_test(
        id,
        kinference_fleet::scrape::ModelsInfo {
            models: vec![kinference_fleet::scrape::ModelEntry {
                name: model.into(),
                max_model_len: Some(len),
            }],
        },
    );
}

/// An `inputTokens` rule costs no extra round: the router renders every
/// model that a rule could use at once, then matches on the count.
#[tokio::test]
async fn an_input_tokens_rule_matches_after_one_round_of_renders() {
    let policy = serde_json::json!({"rules": [
        {"name": "long", "matches": [{"inputTokens": {"greaterThan": 20}}],
         "route": {"consider": [{"models": {"names": ["glm-up"]}}],
                   "select": [{"minimize": "PredictedTTFT"}]}},
        {"name": "short",
         "route": {"consider": [{"models": {"names": ["qwen-up"]}}],
                   "select": [{"minimize": "PredictedTTFT"}]}}
    ]});
    for (tokens, expected) in [(32, "glm-ws"), (8, "qwen-ws")] {
        let render = Render::Delayed((1..=tokens).collect(), Duration::from_millis(50));
        let t = coding_fleet(render, policy.clone()).await;
        let out = t
            .pick(CODING, 1, Qos::Interactive, Some(&TestService::pool_ref()))
            .await;
        assert!(matches!(out, PickAndRecordOutcome::Ok { .. }), "{out:?}");
        assert!(routed_locally_to(&t, expected), "{tokens} tokens");
        assert_eq!(rendered_models(&t), ["glm-up", "qwen-up"]);
        assert_eq!(t.render_peak_concurrency(), 2);
    }
}

/// A model whose render fails on its first pool renders on one more pool,
/// and on no pool after that. The first pool costs at most three attempts.
/// The model's pools still compete on load alone.
#[tokio::test]
async fn a_failed_render_scores_that_model_on_load_alone() {
    let render = Render::PerModel(
        [
            ("glm-up".to_string(), None),
            ("qwen-up".to_string(), Some((1..=32).collect())),
        ]
        .into(),
    );
    let t = ServiceBuilder::new()
        .render(render)
        .pool(
            "glm-ws",
            "glm-up",
            &[
                "10.0.0.1:8000",
                "10.0.0.2:8000",
                "10.0.0.3:8000",
                "10.0.0.4:8000",
            ],
        )
        .alias("glm-ws", "glm-up", &["coding"])
        .pool("glm-ws-2", "glm-up", &["10.0.0.5:8000"])
        .alias("glm-ws-2", "glm-up", &["coding"])
        .pool("glm-ws-3", "glm-up", &["10.0.0.6:8000"])
        .alias("glm-ws-3", "glm-up", &["coding"])
        .pool("qwen-ws", "qwen-up", &["10.0.0.7:8000"])
        .alias("qwen-ws", "qwen-up", &["coding"])
        .policy(serde_json::json!({"rules": []}))
        .build()
        .await;
    make_busy(&t, 7);

    let out = t
        .pick(CODING, 1, Qos::Interactive, Some(&TestService::pool_ref()))
        .await;
    let PickAndRecordOutcome::Degraded { model, .. } = &out else {
        panic!("{out:?}");
    };
    assert_eq!(model, "glm-up", "the busy qwen-ws loses on load");
    assert_eq!(
        rendered_models(&t),
        ["glm-up", "glm-up", "glm-up", "glm-up", "qwen-up"],
        "three attempts on glm-ws, one on glm-ws-2, none on glm-ws-3"
    );
}

/// Under a policy, when a model's render fails on one pool, the router
/// renders the model on the next pool, and scores both pools from those
/// tokens.
#[tokio::test]
async fn a_failed_render_falls_back_to_the_models_next_pool() {
    let t = ServiceBuilder::new()
        .render(Render::FailingFirst(1, (1..=32).collect()))
        .pool("qwen-ws", "qwen", &["10.0.0.1:8000"])
        .pool("qwen-ws-2", "qwen", &["10.0.0.2:8000"])
        .policy(serde_json::json!({"rules": []}))
        .build()
        .await;
    // The pool whose render failed wins only if it has a group to offer.
    make_busy(&t, 2);

    let out = t
        .pick(BODY, 1, Qos::Interactive, Some(&TestService::pool_ref()))
        .await;
    let PickAndRecordOutcome::Ok { endpoint, .. } = &out else {
        panic!("{out:?}");
    };
    assert_eq!(endpoint, "10.0.0.1:8000");
    assert_eq!(t.render_calls(), 2);
    let metrics = t.metrics();
    assert!(nonzero(&metrics, "kinference_score_degraded_total").is_empty());
    assert!(
        metrics.contains(r#"kinference_tokenize_failed_total{workerset="default/qwen-ws"} 1"#),
        "the failed render is still counted: {:?}",
        nonzero(&metrics, "kinference_tokenize_failed_total")
    );
}

/// A model's fallback render runs alongside the other models' renders:
/// `glm-up` fails on `glm-ws` without a request, and its render on
/// `glm-ws-2` overlaps the `qwen-up` render.
#[tokio::test]
async fn a_fallback_render_runs_alongside_the_other_models_renders() {
    let t = ServiceBuilder::new()
        .render(Render::Delayed(
            (1..=32).collect(),
            Duration::from_millis(50),
        ))
        .pool("glm-ws", "glm-up", &["10.0.0.1:8000"])
        .alias("glm-ws", "glm-up", &["coding"])
        .pool("glm-ws-2", "glm-up", &["10.0.0.2:8000"])
        .alias("glm-ws-2", "glm-up", &["coding"])
        .pool("qwen-ws", "qwen-up", &["10.0.0.3:8000"])
        .alias("qwen-ws", "qwen-up", &["coding"])
        .policy(serde_json::json!({"rules": []}))
        .build()
        .await;
    // With no `http_url`, the render on `glm-ws` fails at once.
    let glm_ws = &t.pools[0].registry;
    assert!(glm_ws.unregister(1));
    assert!(glm_ws.register(
        1,
        crate::tokenizer::test_support::worker("glm-up", "10.0.0.1:8000", true, None),
    ));

    let out = t
        .pick(CODING, 1, Qos::Interactive, Some(&TestService::pool_ref()))
        .await;
    assert!(matches!(out, PickAndRecordOutcome::Ok { .. }), "{out:?}");
    assert_eq!(rendered_models(&t), ["glm-up", "qwen-up"]);
    assert_eq!(t.render_peak_concurrency(), 2);
}

/// Once the token count rules a rule out, the router stops rendering the
/// models that only that rule uses. `glm-up` belongs to the rule `long`
/// alone, and its first render attempt fails after 300ms. The pick lasts
/// 1s, so a render that the router had not stopped would try the second
/// worker of `glm-ws`.
#[tokio::test]
async fn a_dropped_rules_models_stop_rendering() {
    let ms = Duration::from_millis;
    let ids: Vec<u32> = (1..=8).collect();
    let render = Render::Scripted(
        [
            ("glm-up".to_string(), (ms(300), None)),
            ("qwen-up".to_string(), (ms(0), Some(ids.clone()))),
            ("llama-up".to_string(), (ms(1000), Some(ids))),
        ]
        .into(),
    );
    let policy = serde_json::json!({"rules": [
        {"name": "long", "matches": [{"inputTokens": {"greaterThan": 20}}],
         "route": {"consider": [{"models": {"names": ["glm-up"]}}],
                   "select": [{"minimize": "PredictedTTFT"}]}},
        {"name": "short",
         "route": {"consider": [{"models": {"names": ["qwen-up", "llama-up"]}}],
                   "select": [{"minimize": "PredictedTTFT"}]}}
    ]});
    let mut b = ServiceBuilder::new().render(render);
    for (set, upstream, addrs) in [
        ("glm-ws", "glm-up", &["10.0.0.1:8000", "10.0.0.2:8000"][..]),
        ("qwen-ws", "qwen-up", &["10.0.0.3:8000"][..]),
        ("llama-ws", "llama-up", &["10.0.0.4:8000"][..]),
    ] {
        b = b
            .pool(set, upstream, addrs)
            .alias(set, upstream, &["coding"]);
    }
    let t = b.policy(policy).build().await;

    let out = t
        .pick(CODING, 1, Qos::Interactive, Some(&TestService::pool_ref()))
        .await;
    assert!(matches!(out, PickAndRecordOutcome::Ok { .. }), "{out:?}");
    let rendered = rendered_models(&t);
    assert!(rendered.contains(&"llama-up".to_string()), "{rendered:?}");
    assert!(
        rendered.iter().filter(|m| *m == "glm-up").count() <= 1,
        "no second attempt for a dropped rule: {rendered:?}"
    );
}

/// A model that both a dropped rule and a kept rule use keeps rendering:
/// the count from `glm-up` rules out `long`, and `short` then waits for the
/// one `qwen-up` render that the pick started.
#[tokio::test]
async fn a_kept_rules_model_keeps_rendering_when_another_rule_drops() {
    let ms = Duration::from_millis;
    let ids: Vec<u32> = (1..=8).collect();
    let render = Render::Scripted(
        [
            ("glm-up".to_string(), (ms(0), Some(ids.clone()))),
            ("qwen-up".to_string(), (ms(100), Some(ids))),
        ]
        .into(),
    );
    let policy = serde_json::json!({"rules": [
        {"name": "long", "matches": [{"inputTokens": {"greaterThan": 20}}],
         "route": {"consider": [{"models": {"names": ["glm-up", "qwen-up"]}}],
                   "select": [{"minimize": "PredictedTTFT"}]}},
        {"name": "short",
         "route": {"consider": [{"models": {"names": ["qwen-up"]}}],
                   "select": [{"minimize": "PredictedTTFT"}]}}
    ]});
    let t = coding_fleet(render, policy).await;

    let out = t
        .pick(CODING, 1, Qos::Interactive, Some(&TestService::pool_ref()))
        .await;
    assert!(matches!(out, PickAndRecordOutcome::Ok { .. }), "{out:?}");
    assert!(routed_locally_to(&t, "qwen-ws"));
    assert_eq!(rendered_models(&t), ["glm-up", "qwen-up"]);
}

/// A clone of a scoring input shares the prompt: the body bytes, the
/// messages and the tools. Each render takes a clone, so the prompt is in
/// memory once however many models render.
#[test]
fn a_cloned_score_input_shares_the_prompt() {
    let input = ScoreInput {
        input: Input::Messages(Arc::new(vec![
            serde_json::json!({"role": "user", "content": "hi"}),
        ])),
        chat_extras: ChatExtras {
            tools: Arc::new(vec![serde_json::json!({"type": "function"})]),
            ..Default::default()
        },
        raw_body: Some(RawBody {
            bytes: bytes::Bytes::from(br#"{"model":"qwen"}"#.to_vec()),
            model: "qwen".into(),
        }),
    };
    let copy = input.clone();

    let (Input::Messages(a), Input::Messages(b)) = (&input.input, &copy.input) else {
        panic!("both hold messages");
    };
    assert!(Arc::ptr_eq(a, b));
    assert!(Arc::ptr_eq(
        &input.chat_extras.tools,
        &copy.chat_extras.tools
    ));
    let (a, b) = (input.raw_body.unwrap(), copy.raw_body.unwrap());
    assert_eq!(a.bytes.as_ptr(), b.bytes.as_ptr());
}

/// A render for the model that the body names sends the body's own buffer.
/// A render for another model gets a new body that names that model.
#[test]
fn a_raw_body_is_copied_only_to_name_another_model() {
    let body = RawBody {
        bytes: bytes::Bytes::from(br#"{"model":"qwen","messages":[]}"#.to_vec()),
        model: "qwen".into(),
    };

    let same = body.clone().naming("qwen");
    assert_eq!(same.as_ptr(), body.bytes.as_ptr());

    let other = body.clone().naming("glm");
    assert_ne!(other.as_ptr(), body.bytes.as_ptr());
    assert_eq!(model_in(&other), "glm");
}

/// The router never checks a provider's declared context window.
#[tokio::test]
async fn a_provider_is_chosen_whatever_its_context_window() {
    let t = ServiceBuilder::new()
        .pool("qwen-ws", "qwen", &["10.0.0.1:8000"])
        .provider(
            "cloud",
            serde_json::json!([{"name": "vendor/qwen", "aliases": ["qwen"], "contextWindow": 1}]),
        )
        .policy(serde_json::json!({"rules": [{"name": "to-cloud",
            "route": {"consider": [{"type": "Provider"}], "select": [{"order": ["cloud"]}]}}]}))
        .build()
        .await;
    let body = br#"{"model":"qwen","max_tokens":64,"messages":[{"role":"user","content":"hi"}]}"#;

    let out = t
        .pick(body, 1, Qos::Interactive, Some(&TestService::pool_ref()))
        .await;
    assert!(
        matches!(out, PickAndRecordOutcome::Provider { .. }),
        "{out:?}"
    );
    assert!(t.metrics().contains(
        r#"kinference_routed_requests_total{destination="cloud",tenant="default",type="Provider"} 1"#
    ));
    assert_eq!(t.render_calls(), 0, "nothing renders for a provider");
}

/// A local model with no count of its own, because its render failed, is
/// taken to fit. With a count, the same window rules it out.
#[tokio::test]
async fn a_failed_render_skips_the_context_window_fit() {
    for (render, fits) in [
        (Render::Failing, true),
        (Render::Tokens((1..=32).collect()), false),
    ] {
        let t = ServiceBuilder::new()
            .render(render)
            .pool("qwen-ws", "qwen", &["10.0.0.1:8000"])
            .policy(serde_json::json!({"rules": []}))
            .build()
            .await;
        set_context_window(&t, 1, "qwen", 8);

        let out = t
            .pick(BODY, 1, Qos::Interactive, Some(&TestService::pool_ref()))
            .await;
        if fits {
            assert!(
                matches!(out, PickAndRecordOutcome::Degraded { .. }),
                "{out:?}"
            );
        } else {
            assert!(
                matches!(out, PickAndRecordOutcome::PolicyRejected { .. }),
                "{out:?}"
            );
        }
    }
}

/// Each local model is fitted with its own tokenizer's count: `glm-up`
/// renders the prompt to 40 tokens and `qwen-up` to 8, against a window of
/// 16, so the busier `qwen-ws` wins.
#[tokio::test]
async fn each_model_is_fitted_with_its_own_count() {
    let render = Render::PerModel(
        [
            ("glm-up".to_string(), Some((1..=40).collect())),
            ("qwen-up".to_string(), Some((1..=8).collect())),
        ]
        .into(),
    );
    let t = coding_fleet(render, serde_json::json!({"rules": []})).await;
    set_context_window(&t, 1, "glm-up", 16);
    set_context_window(&t, 2, "qwen-up", 16);
    make_busy(&t, 2);

    let out = t
        .pick(CODING, 1, Qos::Interactive, Some(&TestService::pool_ref()))
        .await;
    assert!(matches!(out, PickAndRecordOutcome::Ok { .. }), "{out:?}");
    assert!(routed_locally_to(&t, "qwen-ws"));
}

/// A slow model that only a fall-through route uses doesn't hold up a pick
/// that an earlier rule serves. The router starts its render with the others
/// but never waits for it.
#[tokio::test]
async fn a_pick_waits_only_for_the_renders_that_it_uses() {
    let render = Render::SlowFor {
        model: "glm-up".into(),
        delay: Duration::from_secs(3),
        ids: (1..=32).collect(),
    };
    let policy = serde_json::json!({"rules": [{"name": "qwen-first",
        "route": {"consider": [{"models": {"names": ["qwen-up"]}}],
                  "select": [{"minimize": "PredictedTTFT"}],
                  "onEmpty": "FallThrough"}}]});
    let t = coding_fleet(render, policy).await;

    let started = Instant::now();
    let out = t
        .pick(CODING, 1, Qos::Interactive, Some(&TestService::pool_ref()))
        .await;
    assert!(
        started.elapsed() < Duration::from_secs(1),
        "{:?}",
        started.elapsed()
    );
    assert!(matches!(out, PickAndRecordOutcome::Ok { .. }), "{out:?}");
    assert!(routed_locally_to(&t, "qwen-ws"));
    assert_eq!(rendered_models(&t), ["glm-up", "qwen-up"], "both started");
}
