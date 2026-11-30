# cb-v1.0.0-patches: what this branch carries on top of upstream v1.0.0

Branch `cb-v1.0.0-patches` of project-cb-lab/llm-d-router is upstream `llm-d/llm-d-router` `v1.0.0`
plus the commits below, built into `us.icr.io/llmd/llm-d-router-endpoint-picker:sha-<short>` by
curvebender-tools' `build-router.yaml`. Inkling-2-Small's router runs it.

Rules: add a fix as a commit (cherry-pick with `-x`) and a row here; prefer commits that are also
upstream PRs. Once a release after v1.0.0 has everything still needed, move to it and retire this branch.

| Commit | Upstream | What |
| --- | --- | --- |
| perf(openai-parser): decode only the envelope of /v1/responses payloads | #3494 (merged) | Responses parsing cost |
| fix(epp): buffer partial SSE lines before parsing response usage | fork | usage from split SSE lines |
| fix(picker): keep max-score tie-break round-robin per candidate pool | #3587 (merged) | tie-break fairness |
| fix(epp): tolerate round-off when flooring the weighted prefix match | #3576 (merged) | prefix-match rounding |
| tokenizer: drop an enabled thinking from the prefillOnly Messages copy | #3541 (merged) | Anthropic render |
| fix(epp): stop rejecting Anthropic blocks whose content is an object | #3459 (merged) | Anthropic requests |
| feat(kvevents): report snapshot load duration and live-only pods | fork | snapshot metrics |
| perf(kvblock): skip the index scan when clearing a pod it never held | fork | index clear cost |
| feat(disaggregatedset-rollout-screener): add prefix-keyed revision affinity | fork | P/D only |
| fix(epp): log and cap oversized SSE lines at end of stream | fork | SSE robustness |
| feat(disaggregatedset-rollout-screener): overflow a request off a full revision | fork | P/D only |
| Count p2p-source-producer decisions and predicted pulled tokens | fork | P/D only |
| Pair prefix-cache-affinity-filter outcomes with P2P decisions | fork | P/D only |
| Share decoded KV events through a data-layer source | fork | KV-event plumbing |
| Preserve session and storage-location fields in vLLM KV events | fork | KV-event fields |
| Release the prefill in-flight entry from the decode's KV events | fork | P/D only |
| Complete held prompts and shared-session requests from KV events | fork | P/D only |
| Start each test's completion metrics at zero | fork | tests |
| Require the vllm token backend for the KV-event release | fork | P/D only |
| feat(metrics): report the chosen endpoint's GPU miss tokens by reason | fork | metrics |
| feat(metrics): name the filter behind filtered GPU miss tokens | fork | metrics |
| director: release per-request producer state on early return | #3484 (merged) | leak fix |
| fix(epp): keep running independent data producers after one fails | #3670 (merged) | producer isolation |
| feat(epp): run selected data producers during request handling | #3812 (merged) | producer scheduling |
| feat(epp): serve aggregated engines from a P/D router | fork | aggregated engines |
| fix(epp): close half-open ext_proc connections with gRPC keepalive | #3711 (merged) | needed by the chart's Envoy |
| fix(kvevents): keep request keys when another tier stores mapped blocks | #4781 (open), backported | image blocks on the CPU tier keep their keys |
