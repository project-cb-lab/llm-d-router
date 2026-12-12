# cb-chart-release-12.12.2026: what this branch carries on top of v1.1.0

Branch `cb-chart-release-12.12.2026` of project-cb-lab/llm-d-router is the upstream `llm-d/llm-d-router` release
`v1.1.0` plus the chart changes below (continues `cb-chart-release-12.02.2026`), built and published to
`oci://us.icr.io/llmd/charts` by curvebender-tools' `build-router.yaml` (version `<release>-sha.<short>`).

Rules: every commit here is also an upstream PR, or follows one; drop a commit once its PR is in the release this
branch sits on. When this list is empty, switch to the upstream chart.

| What | Upstream | Values |
| --- | --- | --- |
| coordinator for disaggregated serving in the standalone chart | llm-d/llm-d-router#4821, open | `router.coordinator.*` (coordinator, Envoy gateway listener, `profileRouters`), `router.epp.discoveryService.enabled` |
| profile routers rendered in the coordinator release | not opened (follows #4821) | `router.coordinator.profileRouters[].router`: a profile's EPP rendered in the same release as `<release>-<profile>-epp*` |
| Envoy options for a fast exit of a dead EPP, TCP keepalive | llm-d/llm-d-router#4851; main's #4930 (after v1.1.0) hardcodes the same Envoy settings without knobs | `router.proxy.eppDiscovery.*`, `router.proxy.upstreamTcpKeepalive` |

Taken from v1.1.0 and dropped from the carry: image digest pinning (#4497), Envoy upstream idle timeout and extra
routes (#4813). The self `ext_proc` cluster of the coordinator/profile-router template now uses the configured EPP
port (#4549) instead of a fixed 9002.
