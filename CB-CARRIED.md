# cb-chart-release-12.02.2026: what this branch carries on top of upstream main

Branch `cb-chart-release-12.02.2026` (continues `releases/cb-chart-2026.12.01` and `cb-chart`; tracked by its PR into `upstream-main-9eca888f`) of project-cb-lab/llm-d-router is upstream `llm-d/llm-d-router` main plus the chart
changes below, built and published to `oci://us.icr.io/llmd/charts` by curvebender-tools'
`build-router.yaml` (version `<release>-sha.<short>`).

Rules: every commit here is also an open upstream PR; rebase onto upstream main at least every two
weeks; drop a commit once its PR merges. When this list is empty, switch to an upstream release.

| Commit | Upstream PR | What |
| --- | --- | --- |
| feat(chart): pin router images by digest | llm-d/llm-d-router#4497 | `image.digest` on EPP, tokenizer and latency-predictor images |
| feat(chart): Envoy upstream idle timeout and extra routes | llm-d/llm-d-router#4813 | `router.proxy.upstreamIdleTimeout`, `router.proxy.extraRoutes` |
| feat(chart): coordinator for disaggregated serving in the standalone chart | llm-d/llm-d-router#4821 | `router.coordinator.*` (coordinator, Envoy gateway listener, `profileRouters`), `router.epp.discoveryService.enabled` |
| feat(chart): profile routers rendered in the coordinator release | not opened yet (follows #4821) | `router.coordinator.profileRouters[].router`: a profile's EPP (Deployment, config, pool, discovery Service, RBAC) rendered in the same release as `<release>-<profile>-epp*` |
| feat(chart): Envoy options for a fast exit of a dead EPP, TCP keepalive and a route idle timeout | not opened yet (llm-d/llm-d-router#4851 tracks the need) | `router.proxy.eppDiscovery.*` (DNS refresh, removal on leaving DNS, panic threshold) on every headless EPP cluster, `router.proxy.upstreamTcpKeepalive` (model servers, fail-open fallback, coordinator) |
| chart: simplify the profile-router and Envoy-option commits | squash into the two commits above at the next rebase | one EPP object list for the release and its profile routers (`_epp.tpl`); unused Envoy options dropped |
