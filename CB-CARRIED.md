# releases/cb-2026.12.12

Upstream `llm-d/llm-d-router` release `v1.1.0` plus the commits below: only what a CB production deployment needs.
Every pick of `releases/cb-2026.12.01` (#4466, #4416, #4462, #4807, #4781, #4813) is in v1.1.0 in its merged form.

Rules: add a fix with `git cherry-pick -x` and a row here; prefer commits that are merged or open upstream PRs.
When a row's PR is in the release this branch sits on, the next branch drops it.

| Commit | Upstream | Used by |
| --- | --- | --- |
| fix(screener): serve a forwarded revision the local Pod view does not cover yet | #4918, merged to main after v1.1.0 | P/D routers with `disaggregatedset-rollout-screener` revision gating on the decode EPP (GLM 5.3, DeepSeek V4.1 Flash): decode-EPP 503s at each engine rollout (#4917) |
| Exclude the last prompt token from prefix credit | [#4525](https://github.com/llm-d/llm-d-router/pull/4525) | vLLM must compute the last token for logits, even on an exact repeat. |
| Index sliding-window groups separately | [#3875](https://github.com/llm-d/llm-d-router/pull/3875) | Inkling can evict a sliding-window block while the full-attention prefix remains cached. |
| Check each cache group at the reuse boundary | [#5355](https://github.com/llm-d/llm-d-router/pull/5355) | Inkling can reuse a prefix only if every required group has the history it needs. |
| Use the full prompt length for draft windows | [#5428](https://github.com/llm-d/llm-d-router/pull/5428) | A partial block can supply enough draft history to make an Inkling prefix reusable. |
| Account for peer pulls in prefill load | [#5375](https://github.com/llm-d/llm-d-router/pull/5375) | GLM and DeepSeek prefill workers pay the transfer cost for pulled tokens and compute only the remaining suffix. |
| Shared sticky session table | [#5496](https://github.com/llm-d/llm-d-router/pull/5496), draft | Groundwork for the row below. |
| Keep keyed sessions on their first rollout revision (`revisionGating.affinity.sticky`) | [#5633](https://github.com/llm-d/llm-d-router/pull/5633), open; backported without trafficSplit (#5430) and StateTTL (#4739) | P/D routers with prefix revision affinity (GLM 5.3): live sessions stop moving to the new revision when its pods turn Ready (#5214). Proof of concept. |
| p2p-syncer implements `CrossReplicaPeerReader` | [#4854](https://github.com/llm-d/llm-d-router/pull/4854), merged to main after v1.1.0 | Sticky sessions need it to share the table over `p2p-syncer`; without it each replica keeps its own table. Also moves approx-prefix peer merging off the request path. |

Dropped from `releases/cb-2026.12.01`: the `filter` label on `llm_d_epp_prefix_gpu_miss_tokens_total`, proposed upstream
as llm-d/llm-d-router#5244. Without it the GLM wide-EP panel shows one "removed by a filter" line instead of one per filter.

## Moving a config from releases/cb-2026.12.01

- Coordinator `pipeline.use_openai_format` is deprecated (#4599); `true` is the default `worker_format: passthrough`, so delete it.
- EPP request bodies are capped (GHSA-5xfj-g3gh-h2jh): `--max-request-body-size` 32 MiB per request,
  `--request-body-memory-limit` GOMEMLIMIT/16 across requests (held while queued in flow control), `--request-body-timeout` 60s.
