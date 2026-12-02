# releases/cb-2026.12.01

Upstream `llm-d/llm-d-router` main at `c27d8e90` (2026-12-01) plus the commits below: only what a CB production
deployment uses (GLM 5.3, DeepSeek V4.1 Flash, Inkling-2-Small, Muse-Spark-Open). Every v1.0.0 pick, #4621 and #4243
are merged upstream and in the base. Inventory as of 2026-12-01.

Rules: add a fix with `git cherry-pick -x` and a row here; prefer commits that are also upstream PRs, at their
current head. When a row's PR merges, the next branch takes it from the base.

| Commit | Upstream | Used by |
| --- | --- | --- |
| fix(kvevents): chain sub-canonical stores from mid-block parents, and 3 more | #4466 (`d77a4ac8`), open | GLM: 64-token engine blocks in 512-token index blocks |
| Hold lower bands while a peer replica queues higher priority work, and 3 more | #4416 (`f5f93dc4`), open, `hold` | routers with `crossReplicaSyncerPluginRef`: GLM and DeepSeek coordinators, GLM `-v35`, Muse g1, Inkling g7 |
| Count peer replicas' dispatched requests against concurrency capacity, and 1 more | #4462 (`b26f3af5`), open, `hold` | the same |
| feat(metrics): name the filter behind filtered GPU miss tokens | none | `filter` label read by the GLM wide-EP dashboard |
| fix(coordinator): return the upstream error message for an upstream 4xx | #4807 (`a5af35fe`), open | GLM coordinator |
| feat(chart): Envoy upstream idle timeout and extra routes | #4813 (`4e6c4293`), open | Muse g1 and Inkling g7 values (`upstreamIdleTimeout`, `extraRoutes`) |
| fix(kvevents): keep request keys when another tier stores mapped blocks | #4781, open; conflict with #4466 resolved | Inkling: image blocks on the CPU tier keep their keys. Runs after #4466's anchored path, so it does not apply to 64-in-512 engines |

Dropped from `releases/cb-2026.11`: #4621 and #4243 (merged), serve aggregated engines from a P/D router (no config
sets `selfPrefillSelector` or `combinedRoles`) and #4821 (no values file enables `router.coordinator`).

## Moving a config from a v1.0.0 branch

- `inflight-load-producer`: `kvEventsSourceRef: <source>` replaces `prefillCompletionFromKVEvents: true`, and that
  source leaves `dataLayer.sources`. Startup fails otherwise.
- #4243, #4416 and #4462 act only with `crossReplicaSyncerPluginRef` set in flow control.
