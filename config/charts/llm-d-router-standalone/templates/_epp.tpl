{{/*
Every object of one EPP and, when its values enable them, the proxy and coordinator: rendered once for the
release (templates/epp.yaml) and once more for each in-release profile router, whose values turn the proxy and
coordinator off. One list, so a profile router gets every object the release's EPP gets.
*/}}
{{- define "llm-d-router-standalone.epp" -}}
{{ include "llm-d-router.validations.epp" . }}
{{ include "llm-d-router.validations.standalone" . }}
{{ include "llm-d-router.validations.coordinator" . }}
{{ include "llm-d-epp.config" . }}
{{ include "llm-d-epp.deployment" . }}
{{ include "llm-d-epp.hpa" . }}
{{ include "llm-d-epp.latency-predictor-deployment" . }}
{{ include "llm-d-epp.latency-predictor-service" . }}
{{ include "llm-d-epp.proxy-deployment" . }}
{{ include "llm-d-epp.proxy-service" . }}
{{ include "llm-d-epp.proxy-fallback-service" . }}
{{ include "llm-d-epp.proxy-hpa" . }}
{{ include "llm-d-router.coordinator" . }}
{{ include "llm-d-epp.pod-disruption-budget" . }}
{{ include "llm-d-epp.proxy-pod-disruption-budget" . }}
{{ include "llm-d-router.gke" . }}
{{ include "llm-d-epp.leader-election-rbac" . }}
{{ include "llm-d-epp.sa-token-secret" . }}
{{ include "llm-d-epp.service" . }}
{{ include "llm-d-epp.service-monitor" . }}
{{ include "llm-d-router.rbac" . }}
{{ include "llm-d-router.inferencepool-resource" . }}
{{- end -}}
