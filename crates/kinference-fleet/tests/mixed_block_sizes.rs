//! Checks that one `KvIndexer` holds workers with different block sizes.
//!
//! Every event goes through dynamo's own normalizer and into dynamo's own
//! radix tree, and every lookup uses the hash function that scoring uses.
//! The indexer is built with block size 16, a size that no event has.

use std::collections::{BTreeMap, BTreeSet, HashMap};
use std::sync::Arc;

use dynamo_kv_router::indexer::{KvIndexer, KvIndexerInterface, KvIndexerMetrics};
use dynamo_kv_router::protocols::{
    BlockHashOptions, KvCacheEventData, WorkerWithDpRank, compute_block_hash_for_seq,
};
use dynamo_kv_router::zmq_wire::{BlockHashValue, KvCacheSpecKind, RawKvEvent, ZmqEventNormalizer};
use tokio_util::sync::CancellationToken;

/// Prompt A of kv-block-size-problem.md, 16 tokens.
const PROMPT_A: [u32; 16] = [101, 7, 7, 42, 9, 13, 5, 88, 3, 21, 60, 4, 77, 2, 2, 19];
/// Prompt B, 14 tokens. Its first 8 tokens equal prompt A's.
const PROMPT_B: [u32; 14] = [101, 7, 7, 42, 9, 13, 5, 88, 55, 8, 30, 1, 6, 6];

const INDEXER_BLOCK_SIZE: u32 = 16;

fn indexer() -> KvIndexer {
    KvIndexer::new(
        CancellationToken::new(),
        INDEXER_BLOCK_SIZE,
        Arc::new(KvIndexerMetrics::new_unregistered()),
    )
}

fn stored(hashes: &[u64], parent: Option<u64>, tokens: &[u32], block_size: usize) -> RawKvEvent {
    RawKvEvent::BlockStored {
        block_hashes: hashes
            .iter()
            .map(|h| BlockHashValue::Unsigned(*h))
            .collect(),
        parent_block_hash: parent.map(BlockHashValue::Unsigned),
        token_ids: tokens.to_vec(),
        block_size,
        medium: None,
        lora_name: None,
        block_mm_infos: None,
        is_eagle: None,
        group_idx: None,
        kv_cache_spec_kind: None,
        kv_cache_spec_sliding_window: None,
    }
}

fn removed(hashes: &[u64]) -> RawKvEvent {
    RawKvEvent::BlockRemoved {
        block_hashes: hashes
            .iter()
            .map(|h| BlockHashValue::Unsigned(*h))
            .collect(),
        medium: None,
        group_idx: None,
        kv_cache_spec_kind: None,
        kv_cache_spec_sliding_window: None,
    }
}

/// Sends one raw event from `worker` through a normalizer built with
/// `normalizer_size`, then into the indexer. Returns how many blocks the
/// normalizer produced for a `BlockStored` event.
async fn ingest(idx: &KvIndexer, worker: u64, normalizer_size: u32, raw: RawKvEvent) -> usize {
    let worker = WorkerWithDpRank::new(worker, 0);
    let mut normalizer = ZmqEventNormalizer::new(normalizer_size);
    let Some(event) = normalizer
        .normalize(raw, 0, worker)
        .and_then(|placement| placement.into_router_event())
    else {
        return 0;
    };
    let blocks = match &event.event.data {
        KvCacheEventData::Stored(d) => d.blocks.len(),
        _ => 0,
    };
    idx.apply_event(event).await;
    idx.flush().await;
    blocks
}

/// A full attention `BlockStored` event from KV cache group `group`.
fn stored_in_group(hashes: &[u64], tokens: &[u32], block_size: usize, group: u32) -> RawKvEvent {
    RawKvEvent::BlockStored {
        block_hashes: hashes
            .iter()
            .map(|h| BlockHashValue::Unsigned(*h))
            .collect(),
        parent_block_hash: None,
        token_ids: tokens.to_vec(),
        block_size,
        medium: None,
        lora_name: None,
        block_mm_infos: None,
        is_eagle: None,
        group_idx: Some(group),
        kv_cache_spec_kind: Some(KvCacheSpecKind::FullAttention),
        kv_cache_spec_sliding_window: None,
    }
}

/// Like `ingest`, with one normalizer that the caller keeps for the worker,
/// as the listener does. Returns `None` when the normalizer filters the
/// event, and the number of stored blocks otherwise.
async fn ingest_with(
    idx: &KvIndexer,
    normalizer: &mut ZmqEventNormalizer,
    worker: u64,
    raw: RawKvEvent,
) -> Option<usize> {
    let worker = WorkerWithDpRank::new(worker, 0);
    let raw = normalizer.preprocess(raw, worker)?;
    let event = normalizer
        .normalize_preprocessed(raw, 0, worker)
        .and_then(|placement| placement.into_router_event())?;
    let blocks = match &event.event.data {
        KvCacheEventData::Stored(d) => d.blocks.len(),
        _ => 0,
    };
    idx.apply_event(event).await;
    idx.flush().await;
    Some(blocks)
}

/// Dynamo's handling of a second main attention group with another block
/// size: the filter lets the event through by kind, and the conversion
/// then produces no blocks.
#[tokio::test]
async fn second_main_attention_group_with_another_size_is_dropped() {
    let idx = indexer();
    let mut normalizer = ZmqEventNormalizer::new(4);
    let first = stored_in_group(&[401, 402, 403, 404], &PROMPT_A, 4, 0);
    assert_eq!(ingest_with(&idx, &mut normalizer, 6, first).await, Some(4));
    let second = stored_in_group(&[402, 404], &PROMPT_A, 8, 1);
    assert_eq!(ingest_with(&idx, &mut normalizer, 6, second).await, Some(0));
    println!("second group with size 8 dropped:\n{}", tree(&idx).await);

    assert_eq!(lookup(&idx, &PROMPT_A, 4).await, BTreeMap::from([(6, 4)]));
    assert_eq!(lookup(&idx, &PROMPT_A, 8).await, BTreeMap::new());

    // A removal from the dropped group still passes the filter by kind and
    // removes the first group's block with the same engine hash.
    let removal = RawKvEvent::BlockRemoved {
        block_hashes: vec![BlockHashValue::Unsigned(404)],
        medium: None,
        group_idx: Some(1),
        kv_cache_spec_kind: None,
        kv_cache_spec_sliding_window: None,
    };
    assert_eq!(
        ingest_with(&idx, &mut normalizer, 6, removal).await,
        Some(0)
    );
    println!("after the dropped group removes 404:\n{}", tree(&idx).await);
    assert_eq!(lookup(&idx, &PROMPT_A, 4).await, BTreeMap::from([(6, 3)]));
}

/// Two main attention groups with the same block size send the same engine
/// hashes. Both land on the same nodes, and a removal from one group takes
/// the block away for both.
#[tokio::test]
async fn two_main_attention_groups_with_the_same_size_share_nodes() {
    let idx = indexer();
    let mut normalizer = ZmqEventNormalizer::new(4);
    for group in [0, 1] {
        let ev = stored_in_group(&[401, 402, 403, 404], &PROMPT_A, 4, group);
        assert_eq!(ingest_with(&idx, &mut normalizer, 7, ev).await, Some(4));
    }
    println!("two groups, same size:\n{}", tree(&idx).await);
    assert_eq!(lookup(&idx, &PROMPT_A, 4).await, BTreeMap::from([(7, 4)]));

    let removal = RawKvEvent::BlockRemoved {
        block_hashes: vec![BlockHashValue::Unsigned(404)],
        medium: None,
        group_idx: Some(1),
        kv_cache_spec_kind: None,
        kv_cache_spec_sliding_window: None,
    };
    assert_eq!(
        ingest_with(&idx, &mut normalizer, 7, removal).await,
        Some(0)
    );
    assert_eq!(lookup(&idx, &PROMPT_A, 4).await, BTreeMap::from([(7, 3)]));
}

/// Matched blocks for each worker, for `tokens` cut at `block_size`.
async fn lookup(idx: &KvIndexer, tokens: &[u32], block_size: u32) -> BTreeMap<u64, u32> {
    let hashes = compute_block_hash_for_seq(tokens, block_size, BlockHashOptions::default());
    idx.find_matches(hashes)
        .await
        .unwrap()
        .scores
        .into_iter()
        .map(|(w, n)| (w.worker_id, n))
        .collect()
}

/// A readable name for each local hash that the prompts produce at sizes 4,
/// 8 and 16: for example `4:A3` is block 3 of prompt A cut at 4 tokens.
fn local_names() -> HashMap<u64, String> {
    let mut names = HashMap::new();
    for size in [4u32, 8, 16] {
        for (prompt, tokens) in [("B", &PROMPT_B[..]), ("A", &PROMPT_A[..])] {
            let hashes = compute_block_hash_for_seq(tokens, size, BlockHashOptions::default());
            for (i, h) in hashes.iter().enumerate() {
                names.insert(h.0, format!("{size}:{prompt}{}", i + 1));
            }
        }
    }
    names
}

type Edge = (Option<u64>, u64, u64);

/// The tree as dynamo dumps it: (parent engine hash, local hash, engine
/// hash) of each node, with the node's workers.
async fn edges(idx: &KvIndexer) -> BTreeMap<Edge, BTreeSet<u64>> {
    let mut out: BTreeMap<Edge, BTreeSet<u64>> = BTreeMap::new();
    for ev in idx.dump_events().await.unwrap() {
        let KvCacheEventData::Stored(d) = ev.event.data else {
            continue;
        };
        let b = &d.blocks[0];
        out.entry((d.parent_hash.map(|p| p.0), b.tokens_hash.0, b.block_hash.0))
            .or_default()
            .insert(ev.worker_id);
    }
    out
}

fn render(
    edges: &BTreeMap<Edge, BTreeSet<u64>>,
    parent: Option<u64>,
    depth: usize,
    out: &mut String,
) {
    let names = local_names();
    if depth > 8 {
        out.push_str(&format!("{}...\n", "    ".repeat(depth)));
        return;
    }
    for ((p, local, engine), workers) in edges {
        if *p != parent {
            continue;
        }
        let name = names
            .get(local)
            .cloned()
            .unwrap_or_else(|| format!("{local:x}"));
        let workers: Vec<String> = workers.iter().map(|w| format!("w{w}")).collect();
        out.push_str(&format!(
            "{}--[{name}]--> engine hash {engine}, workers: {}\n",
            "    ".repeat(depth),
            workers.join(", ")
        ));
        render(edges, Some(*engine), depth + 1, out);
    }
}

async fn tree(idx: &KvIndexer) -> String {
    let mut out = String::from("root\n");
    render(&edges(idx).await, None, 1, &mut out);
    out
}

/// Workers with different block sizes share one indexer, and each lookup
/// matches only the workers that stored at the lookup's block size.
#[tokio::test]
async fn workers_with_different_block_sizes_share_one_tree() {
    let idx = indexer();

    // w1 publishes 4-token blocks and has served prompt A, in two events.
    assert_eq!(
        ingest(&idx, 1, 4, stored(&[401, 402], None, &PROMPT_A[..8], 4)).await,
        2
    );
    assert_eq!(
        ingest(
            &idx,
            1,
            4,
            stored(&[403, 404], Some(402), &PROMPT_A[8..], 4)
        )
        .await,
        2
    );
    println!("after w1 (block size 4, prompt A):\n{}", tree(&idx).await);

    // w2 publishes 8-token blocks and has served prompt A as well.
    assert_eq!(
        ingest(&idx, 2, 8, stored(&[801, 802], None, &PROMPT_A, 8)).await,
        2
    );
    println!("after w2 (block size 8, prompt A):\n{}", tree(&idx).await);

    // w3 publishes 4-token blocks and has served prompt B.
    assert_eq!(
        ingest(
            &idx,
            3,
            4,
            stored(&[401, 402, 413], None, &PROMPT_B[..12], 4)
        )
        .await,
        3
    );
    println!("after w3 (block size 4, prompt B):\n{}", tree(&idx).await);

    // Prompt A cut at 4 finds the 4-token workers only.
    assert_eq!(
        lookup(&idx, &PROMPT_A, 4).await,
        BTreeMap::from([(1, 4), (3, 2)])
    );
    // Prompt A cut at 8 finds the 8-token worker only.
    assert_eq!(lookup(&idx, &PROMPT_A, 8).await, BTreeMap::from([(2, 2)]));
    // Prompt B cut at 4: w3 holds 3 blocks, w1 holds the shared 2.
    assert_eq!(
        lookup(&idx, &PROMPT_B, 4).await,
        BTreeMap::from([(1, 2), (3, 3)])
    );
    // Prompt B cut at 8: w2 holds the first 8 tokens.
    assert_eq!(lookup(&idx, &PROMPT_B, 8).await, BTreeMap::from([(2, 1)]));
    // The size that the indexer was built with matches nothing.
    assert_eq!(
        lookup(&idx, &PROMPT_A, INDEXER_BLOCK_SIZE).await,
        BTreeMap::new()
    );

    // In matched tokens, w1 and w2 hold the same 16 tokens of prompt A.
    assert_eq!(lookup(&idx, &PROMPT_A, 4).await[&1] * 4, 16);
    assert_eq!(lookup(&idx, &PROMPT_A, 8).await[&2] * 8, 16);

    // A removal names engine hashes only, so it needs no block size.
    ingest(&idx, 2, 8, removed(&[802])).await;
    assert_eq!(lookup(&idx, &PROMPT_A, 8).await, BTreeMap::from([(2, 1)]));
    assert_eq!(
        lookup(&idx, &PROMPT_A, 4).await,
        BTreeMap::from([(1, 4), (3, 2)])
    );
    println!("after w2 removes engine hash 802:\n{}", tree(&idx).await);
}

/// Today's behaviour, for contrast: a normalizer built with another size
/// than the event's produces no blocks.
#[tokio::test]
async fn normalizer_with_another_size_indexes_nothing() {
    let idx = indexer();
    assert_eq!(
        ingest(&idx, 2, 4, stored(&[801, 802], None, &PROMPT_A, 8)).await,
        0
    );
    assert_eq!(lookup(&idx, &PROMPT_A, 4).await, BTreeMap::new());
    assert_eq!(lookup(&idx, &PROMPT_A, 8).await, BTreeMap::new());
    println!(
        "after an 8-token event through a normalizer of size 4:\n{}",
        tree(&idx).await
    );
}

/// One worker that publishes two block sizes with distinct engine hashes
/// gets one branch for each size.
#[tokio::test]
async fn one_worker_with_two_sizes_and_distinct_engine_hashes() {
    let idx = indexer();
    ingest(
        &idx,
        4,
        4,
        stored(&[401, 402, 403, 404], None, &PROMPT_A, 4),
    )
    .await;
    ingest(&idx, 4, 8, stored(&[801, 802], None, &PROMPT_A, 8)).await;
    println!(
        "one worker, sizes 4 and 8, distinct engine hashes:\n{}",
        tree(&idx).await
    );

    assert_eq!(lookup(&idx, &PROMPT_A, 4).await, BTreeMap::from([(4, 4)]));
    assert_eq!(lookup(&idx, &PROMPT_A, 8).await, BTreeMap::from([(4, 2)]));

    // AllBlocksCleared empties both branches.
    ingest(&idx, 4, 4, RawKvEvent::AllBlocksCleared).await;
    assert_eq!(lookup(&idx, &PROMPT_A, 4).await, BTreeMap::new());
    assert_eq!(lookup(&idx, &PROMPT_A, 8).await, BTreeMap::new());
}

/// The case that breaks. vLLM gives a group with 8-token blocks the engine
/// hashes of every second 4-token block (`BlockHashListWithBlockSize`), so
/// one worker sends the same engine hash for two different blocks. The
/// tree then links one node into both branches, and a removal for one
/// group takes the block away from the other group.
#[tokio::test]
async fn one_worker_with_two_sizes_and_shared_engine_hashes() {
    let idx = indexer();
    ingest(
        &idx,
        5,
        4,
        stored(&[401, 402, 403, 404], None, &PROMPT_A, 4),
    )
    .await;
    ingest(&idx, 5, 8, stored(&[402, 404], None, &PROMPT_A, 8)).await;
    println!(
        "one worker, sizes 4 and 8, shared engine hashes:\n{}",
        tree(&idx).await
    );

    assert_eq!(lookup(&idx, &PROMPT_A, 4).await, BTreeMap::from([(5, 4)]));
    assert_eq!(lookup(&idx, &PROMPT_A, 8).await, BTreeMap::from([(5, 2)]));

    // The 8-token group evicts its second block. The 4-token group still
    // holds all four of its blocks in the engine.
    ingest(&idx, 5, 8, removed(&[404])).await;
    println!("after the 8-token group removes 404:\n{}", tree(&idx).await);
    assert_eq!(lookup(&idx, &PROMPT_A, 8).await, BTreeMap::from([(5, 1)]));
    // Wrong: the index now says 3 blocks for the 4-token group.
    assert_eq!(lookup(&idx, &PROMPT_A, 4).await, BTreeMap::from([(5, 3)]));
}
