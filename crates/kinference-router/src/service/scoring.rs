//! Scoring: turning a pool's live workers into `WorkerScore` rows.
//!
//! `Scoring` is the read side of a pick: which pools serve a model, and the
//! registry each worker's load and prefix overlap are read from. It makes no
//! routing decision; `lifecycle` does. `load_only_response` is the same with
//! the prefix-cache values zeroed.

use super::*;

use dynamo_kv_router::protocols::StorageTier;

use crate::picker::OffloadedBlocks;

/// The read side of a pick: which pools serve a model, and each worker's
/// scraped load and prefix overlap.
pub(crate) struct Scoring {
    /// The pools this fleet manages. Each owns its own predictor, picker,
    /// block size, indexer and registry. Pools come and go, and the service is
    /// shared behind an `Arc`, so the set is swapped rather than edited.
    pub(crate) pools: Arc<kinference_fleet::pool::PoolRegistry>,
    /// Which pools serve each model, read on the pick hot path. Several pools
    /// may serve one model; the pick path ranks across them.
    pub(crate) models: Arc<ModelIndex>,
    /// The fleet's scrape samples and `/v1/models` answers.
    pub(crate) scrape: Arc<MetricsRegistry>,
    /// Which pools are degraded, and why, so each cause logs once. The API
    /// call is `None` for a cause that doesn't depend on it.
    degraded: WarnOnce<(kinference_policy::PoolId, Option<ApiCall>, Degraded)>,
}

impl Scoring {
    pub(crate) fn new(
        pools: Arc<kinference_fleet::pool::PoolRegistry>,
        models: Arc<ModelIndex>,
        scrape: Arc<MetricsRegistry>,
    ) -> Self {
        Self {
            pools,
            models,
            scrape,
            degraded: WarnOnce::default(),
        }
    }

    /// Every pool currently serving `model`, in stable id order.
    ///
    /// Empty when no pool has claimed the model yet, or every claiming pool has
    /// since been removed (ids that resolve to nothing are dropped). The
    /// returned handles keep their pools alive.
    pub(crate) fn resolve_pools(&self, model: &str) -> Vec<Arc<Pool>> {
        let ids = self.models.pools_for(model);
        if ids.is_empty() {
            return Vec::new();
        }
        let snapshot = self.pools.snapshot();
        ids.into_iter()
            .filter_map(|id| snapshot.get(id).cloned())
            .collect()
    }

    /// Resolve the `"auto"` pseudo-model to a concrete model for this prompt.
    ///
    /// For now, uniform random among the models any pool serves; `messages` is
    /// passed for future prompt-aware selection. `None` when no model is known
    /// yet, which the caller treats like an unknown model.
    pub(crate) fn choose_model_for_auto(&self, _messages: &[serde_json::Value]) -> Option<String> {
        let models = self.models.models();
        // Never route "auto" to itself.
        let candidates: Vec<&String> = models.iter().filter(|m| m.as_str() != AUTO_MODEL).collect();
        match candidates.len() {
            0 => None,
            1 => Some(candidates[0].clone()),
            n => {
                let mut buf = [0u8; 8];
                let idx = match getrandom::fill(&mut buf) {
                    Ok(()) => (u64::from_le_bytes(buf) as usize) % n,
                    Err(_) => 0,
                };
                Some(candidates[idx].clone())
            }
        }
    }

    /// Scores without a prefix-cache signal: load fields as usual, the block
    /// counts zeroed. With a nonzero `input_tokens`, every worker pays the
    /// prefill of the whole prompt.
    pub(crate) fn load_only_response(
        &self,
        workers: &[(u64, WorkerEntry)],
        input_tokens: u32,
    ) -> ScoreResponse {
        let mut scores = Vec::with_capacity(workers.len());
        for (num, entry) in workers {
            let sample = self.scrape.latest(*num);
            scores.push(worker_score(
                entry,
                &sample,
                entry.block_size(),
                0,
                OffloadedBlocks::default(),
                0,
                input_tokens,
            ));
        }
        ScoreResponse { scores }
    }

    /// Score one pool's workers for one model on load alone, for a model
    /// whose render already failed in this pick.
    pub(crate) fn score_load_only(&self, pool: &Pool, model: &str) -> ScoreOutcome {
        let workers = ready_workers(pool, model);
        if workers.is_empty() {
            return ScoreOutcome::NoWorkers;
        }
        ScoreOutcome::Unavailable(self.load_only_response(&workers, 0), Degraded::Tokenize)
    }

    /// Score one pool's workers for one model.
    ///
    /// `tokenizer` is passed in, since it is the service's own part.
    /// `chat_kwargs` applies to Chat and Messages input only.
    pub(crate) async fn score_workers(
        &self,
        tokenizer: &dyn crate::tokenizer::Tokenizer,
        pool: &Pool,
        model: &str,
        api_call: ApiCall,
        input: ScoreInput,
        chat_kwargs: HashMap<String, String>,
    ) -> (ScoreOutcome, ScoreSideData) {
        let mut side = ScoreSideData {
            tokens: Vec::new(),
            hashes_by_block_size: HashMap::new(),
        };

        // 1. Ready workers serving this model. None means `NoWorkers`,
        //    typically during cold start.
        let workers = ready_workers(pool, model);
        if workers.is_empty() {
            return (ScoreOutcome::NoWorkers, side);
        }
        // A token-count request never reaches the model, so the prompt's
        // prefix has no cache to match.
        if api_call == ApiCall::MessagesCountTokens {
            return (ScoreOutcome::Ok(self.load_only_response(&workers, 0)), side);
        }

        let ScoreInput {
            input,
            chat_extras,
            raw_body,
        } = input;
        let raw_body = raw_body.map(|b| b.naming(model));
        let ChatExtras {
            tools,
            tool_choice,
            add_generation_prompt,
        } = chat_extras;

        // 2. Get tokens, pre-supplied or by tokenizing. Total failure
        //    degrades rather than erroring.
        let token_source: TokenSource = match input {
            Input::Tokens(t) => TokenSource::Direct(t),
            Input::Raw(s) => TokenSource::NeedsTokenize(TokenizeInput::Raw(s)),
            Input::Chat(s) => TokenSource::NeedsTokenize(TokenizeInput::Chat {
                messages: Arc::new(vec![serde_json::json!({ "role": "user", "content": s })]),
                kwargs: chat_kwargs,
                tools,
                tool_choice,
                add_generation_prompt,
            }),
            Input::Messages(messages) => {
                // Already parsed by the caller.
                TokenSource::NeedsTokenize(TokenizeInput::Chat {
                    messages,
                    kwargs: chat_kwargs,
                    tools,
                    tool_choice,
                    add_generation_prompt,
                })
            }
        };

        let tokens: Vec<u32> = match token_source {
            TokenSource::Direct(t) => t,
            TokenSource::NeedsTokenize(tok_input) => {
                let tok_req = crate::tokenizer::TokenizeRequest {
                    mode: pool.tokenize_mode,
                    api_call,
                    render_base_url: pool.render_base_url.as_deref(),
                    workers: &workers,
                    workerset: &pool.name,
                    model,
                    input: tok_input,
                    raw_body: raw_body.as_ref(),
                };
                match tokenizer.tokenize(tok_req).await {
                    crate::tokenizer::TokenizeOutcome::Ok(tokens) => {
                        self.degraded
                            .clear(&(pool.id, Some(api_call), Degraded::Tokenize));
                        tokens
                    }
                    crate::tokenizer::TokenizeOutcome::Unavailable { reason, attempts } => {
                        if self
                            .degraded
                            .first(&(pool.id, Some(api_call), Degraded::Tokenize))
                        {
                            tracing::warn!(
                                workerset = %pool.name,
                                model,
                                api = api_call.as_label(),
                                attempts,
                                reason = %reason,
                                "tokenize failed; picking on load alone"
                            );
                        }
                        let degraded = self.load_only_response(&workers, 0);
                        return (
                            ScoreOutcome::Unavailable(degraded, Degraded::Tokenize),
                            side,
                        );
                    }
                }
            }
        };
        // So callers scoring the same model in other pools needn't re-tokenize.
        side.tokens = tokens.clone();

        // 3. Group workers by block size and score each group separately.
        //
        //    A worker without a learned block size borrows the size that
        //    most of its peers have, and matches no block at that size. When
        //    no worker has a block size, the workers count no blocks. The
        //    predictor counts prefill in tokens, so either worker pays the
        //    prefill of the whole prompt.
        let borrowed = most_common_block_size(workers.iter().map(|(_, w)| w));
        let mut by_block: HashMap<u32, Vec<(u64, &WorkerEntry)>> = HashMap::new();
        let mut out: HashMap<u64, WorkerScore> = HashMap::new();
        let input_tokens = tokens.len().min(u32::MAX as usize) as u32;
        for w in &workers {
            match w.1.block_size().or(borrowed) {
                Some(block_size) => by_block.entry(block_size).or_default().push((w.0, &w.1)),
                None => {
                    let sample = self.scrape.latest(w.0);
                    out.insert(
                        w.0,
                        worker_score(
                            &w.1,
                            &sample,
                            None,
                            0,
                            OffloadedBlocks::default(),
                            0,
                            input_tokens,
                        ),
                    );
                }
            }
        }

        for (block_size, group) in by_block {
            let hashes =
                compute_block_hash_for_seq(&tokens, block_size, BlockHashOptions::default());
            let total_blocks = hashes.len() as u32;

            // Keep the hashes for the pick path before `find_matches` consumes
            // them.
            let hashes_u64: Vec<u64> = hashes.iter().map(|h| h.0).collect();

            tracing::trace!(
                block_size,
                total_blocks,
                first_tokens = ?tokens.iter().take(8).collect::<Vec<_>>(),
                first_hashes = ?hashes_u64.iter().take(4).collect::<Vec<_>>(),
                "computed block hashes"
            );

            side.hashes_by_block_size.insert(block_size, hashes_u64);

            // Only a lookup for an offloading worker needs a second copy
            // of the hashes.
            let offloading = pool.offload.offloading_workers();
            let offload_hashes = (!offloading.is_empty()).then(|| hashes.clone());

            let details = match pool.indexer.find_match_details(hashes).await {
                Ok(o) => {
                    self.degraded.clear(&(pool.id, None, Degraded::PrefixIndex));
                    o
                }
                Err(e) => {
                    // Degrade to load-only, reported as a prefix-index (not
                    // tokenize) failure.
                    if self.degraded.first(&(pool.id, None, Degraded::PrefixIndex)) {
                        tracing::warn!(
                            workerset = %pool.name,
                            block_size,
                            error = &e as &dyn StdError,
                            "prefix index query failed; picking on load alone"
                        );
                    }
                    let degraded = self.load_only_response(&workers, input_tokens);
                    return (
                        ScoreOutcome::Unavailable(degraded, Degraded::PrefixIndex),
                        side,
                    );
                }
            };

            // A worker's offload indexes continue its match from where the
            // match in the tier above ends: GPU memory first, then host
            // memory, then disk.
            let mut offloaded: HashMap<u64, OffloadedBlocks> = HashMap::new();
            if let Some(hashes) = offload_hashes {
                for (worker_id, indexes) in offloading {
                    let tiers = query_lower_tiers_with_options(
                        &indexes,
                        &hashes,
                        &details,
                        LowerTierQueryOptions::default(),
                    );
                    let mut blocks = OffloadedBlocks::default();
                    for (tier, found) in &tiers {
                        let hits: usize = found
                            .hits
                            .iter()
                            .filter(|(worker, _)| worker.worker_id == worker_id)
                            .map(|(_, hits)| *hits)
                            .sum();
                        let hits = hits.min(u32::MAX as usize) as u32;
                        // Dynamo's router weighs external storage like disk.
                        match tier {
                            StorageTier::HostPinned => {
                                blocks.host = blocks.host.saturating_add(hits)
                            }
                            StorageTier::Disk | StorageTier::External => {
                                blocks.disk = blocks.disk.saturating_add(hits)
                            }
                            StorageTier::Device => {}
                        }
                    }
                    offloaded.insert(worker_id, blocks);
                }
            }

            let mut matched: HashMap<u64, u32> = HashMap::new();
            for (k, v) in details.overlap_scores.scores {
                *matched.entry(k.worker_id).or_insert(0) += v;
            }

            for (num, entry) in &group {
                let sample = self.scrape.latest(*num);

                // Raw radix-tree match; the pick path layers in expected
                // overlap later, inside `pick_lock`.
                let kv_match = matched.get(num).copied().unwrap_or(0);
                // Host memory's blocks come before disk's in the prompt.
                let mut offloaded_blocks = offloaded.get(num).copied().unwrap_or_default();
                let left = total_blocks.saturating_sub(kv_match);
                offloaded_blocks.host = offloaded_blocks.host.min(left);
                offloaded_blocks.disk = offloaded_blocks.disk.min(left - offloaded_blocks.host);

                out.insert(
                    *num,
                    worker_score(
                        entry,
                        &sample,
                        Some(block_size),
                        kv_match,
                        offloaded_blocks,
                        total_blocks,
                        input_tokens,
                    ),
                );
            }
        }

        let scores: Vec<WorkerScore> = out.into_values().collect();
        (ScoreOutcome::Ok(ScoreResponse { scores }), side)
    }
}

/// `pool`'s workers that serve `model` and are ready; see
/// `WorkerEntry::is_ready`.
fn ready_workers(pool: &Pool, model: &str) -> Vec<(u64, WorkerEntry)> {
    pool.registry
        .workers_for_model(model)
        .into_iter()
        .filter(|(_, w)| w.is_ready())
        .collect()
}
