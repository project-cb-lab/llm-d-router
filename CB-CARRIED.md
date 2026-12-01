# releases/cb-2026.11

Upstream `llm-d/llm-d-router` main at `c4c19e6c` (2026-11-27) plus the commits below. It contains every
cherry-pick the v1.0.0-based branches carry: 32 of the 35 are merged upstream and in the base, the rest are
in this table. Inventory as of 2026-11-30.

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

## In the base, carried on v1.0.0 before

#3437, #3456, #3459, #3473, #3484, #3494, #3537, #3541, #3560, #3576, #3587, #3650, #3670, #3694, #3696,
#3706, #3711, #3812, #3910, #3911, #3926, #3927, #3975, #4077, #4108, #4117.

## Moving a config from a v1.0.0 branch

- `inflight-load-producer`: `kvEventsSourceRef: <source>` replaces `prefillCompletionFromKVEvents: true`, and that
  source leaves `dataLayer.sources`. Startup fails otherwise.
- #4243, #4416 and #4462 act only with `flowControl.crossReplica` set.
