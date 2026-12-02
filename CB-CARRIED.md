# releases/cb-2026.12.01

Upstream `llm-d/llm-d-router` main at `c4c19e6c` (2026-11-27) plus the commits below: every router
commit any CB deployment runs (GLM 5.3, DeepSeek V4.1 Flash, Inkling-2-Small, Muse-Spark-Open, Granite), and the
chart changes of `releases/cb-chart-2026.12.01`. It continues `releases/cb-2026.11` (the serving build `300c8a75`
plus #4781 and the aggregated-in-P/D commit) with #4807 and the two chart PRs. Of the 35 picks the v1.0.0-based
branches carry, 32 are merged upstream and in the base; the rest are in this table. Inventory as of 2026-12-01.

Rules: add a fix with `git cherry-pick -x` and a row here; prefer commits that are also upstream PRs. When a
row's PR merges, the next branch takes it from the base.

## Carried on top of the base

| Commit | Upstream | What |
| --- | --- | --- |
| perf(tokenizer): decode render responses from a pooled sized buffer | #4621, merged | render response allocations |
| fix(kvevents): chain sub-canonical stores from mid-block parents | #4466, open | engine blocks smaller than the index block |
| fix(kvevents): resume unanchored parents from the index | #4466, open | the same |
| Publish flow control queued work per priority band to peer replicas | #4243, merged | peer demand for active-active routers |
| Document non-endpoint IDs in CrossReplicaSyncer.Set | #4243, merged | docs |
| Hold lower bands while a peer replica queues higher priority work | #4416, open, `hold` | priority across replicas |
| Hold lower bands briefly after a peer's higher band empties | #4416, open, `hold` | the same |
| Count dispatched requests as band demand until they are placed | #4416, open, `hold` | the same |
| Count peer replicas' dispatched requests against concurrency capacity | #4462, open, `hold` | saturation across replicas |
| Report the saturation detector's peer demand use at startup | #4462, open, `hold` | the same |
| feat(metrics): name the filter behind filtered GPU miss tokens | none | `filter` label on the GPU miss counter |
| fix(kvevents): keep request keys when another tier stores mapped blocks | #4781, open | image blocks on the CPU tier keep their keys; not on #4466's anchored path |
| feat(epp): serve aggregated engines from a P/D router | none | `selfPrefillSelector`, `combinedRoles` |
| fix(coordinator): return the upstream error message for an upstream 4xx | #4807, open | the client sees the model server's message for a render or prefill 4xx |
| feat(chart): Envoy upstream idle timeout and extra routes | #4813, open | `router.proxy.upstreamIdleTimeout`, `router.proxy.extraRoutes` |
| feat(chart): coordinator for disaggregated serving in the standalone chart | #4821, open | `router.coordinator.*`, `router.epp.discoveryService.enabled`; the self ext_proc cluster keeps #4549's configured port |

## In the base, carried on v1.0.0 before

#3437, #3456, #3459, #3473, #3484, #3494, #3537, #3541, #3560, #3576, #3587, #3650, #3670, #3694, #3696,
#3706, #3711, #3812, #3910, #3911, #3926, #3927, #3975, #4077, #4108, #4117. The chart's image digests
(#4497) are in the base too.

## Moving a config from a v1.0.0 branch

- `inflight-load-producer`: `kvEventsSourceRef: <source>` replaces `prefillCompletionFromKVEvents: true`, and that
  source leaves `dataLayer.sources`. Startup fails otherwise.
- #4243, #4416 and #4462 act only with `flowControl.crossReplica` set.
