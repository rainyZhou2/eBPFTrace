{{- define "etrace.name" -}}
{{- default .Chart.Name .Values.nameOverride | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "etrace.fullname" -}}
{{- if .Values.fullnameOverride -}}
{{- .Values.fullnameOverride | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- $name := default .Chart.Name .Values.nameOverride -}}
{{- if contains $name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name $name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{- define "etrace.chart" -}}
{{- printf "%s-%s" .Chart.Name .Chart.Version | replace "+" "_" | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "etrace.image" -}}
{{- $tag := default .Chart.AppVersion .Values.image.tag -}}
{{- printf "%s:%s" .Values.image.repository $tag -}}
{{- end -}}

{{- define "etrace.commonLabels" -}}
helm.sh/chart: {{ include "etrace.chart" . }}
app.kubernetes.io/part-of: etrace
app.kubernetes.io/managed-by: {{ .Release.Service }}
app.kubernetes.io/version: {{ .Chart.AppVersion | quote }}
{{- end -}}

{{- define "etrace.selectorLabels" -}}
app.kubernetes.io/name: {{ include "etrace.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
app.kubernetes.io/component: {{ .component }}
{{- end -}}

{{- define "etrace.componentLabels" -}}
{{ include "etrace.commonLabels" .root }}
{{ include "etrace.selectorLabels" (dict "Name" .root.Chart.Name "Chart" .root.Chart "Release" .root.Release "Values" .root.Values "component" .component) }}
{{- end -}}

{{- define "etrace.validateSecurity" -}}
{{- if and (not .Values.tls.enabled) (not .Values.tls.allowInsecure) -}}
{{- fail "Security baseline violation: tls.enabled is false without explicit tls.allowInsecure=true. Enable TLS/cert-manager or explicitly acknowledge plaintext transport." -}}
{{- end -}}
{{- end -}}

{{- define "etrace.authSecretName" -}}
{{- if .Values.auth.existingSecret -}}
{{- .Values.auth.existingSecret -}}
{{- else -}}
{{- printf "%s-auth" (include "etrace.fullname" .) -}}
{{- end -}}
{{- end -}}

{{- define "etrace.clickhouseConfig" -}}
{{- toJson (pick .Values.clickhouse "addresses" "database" "cluster" "ttlDays" "factTtlDays" "diagnosisTtlDays" "tlsCASecret" "migrationJob" "liveRoutes") -}}
{{- end -}}

{{- define "etrace.liveRoutes" -}}
{{- with .Values.clickhouse.liveRoutes }}
{{- if not $.Values.collector.retainBatchRef }}{{ fail "live routes require collector.retainBatchRef" }}{{ end }}
live_routes: {{ toJson . }}
{{- end }}
{{- end -}}

{{- define "etrace.clickhouseSecretName" -}}
{{- if .Values.clickhouse.existingSecret -}}
{{- .Values.clickhouse.existingSecret -}}
{{- else -}}
{{- printf "%s-clickhouse" (include "etrace.fullname" .) -}}
{{- end -}}
{{- end -}}

{{- define "etrace.collectorTlsSecret" -}}
{{- if .Values.tls.collector.existingSecret -}}
{{- .Values.tls.collector.existingSecret -}}
{{- else -}}
{{- printf "%s-collector-tls" (include "etrace.fullname" .) -}}
{{- end -}}
{{- end -}}

{{- define "etrace.queryTlsSecret" -}}
{{- if .Values.tls.query.existingSecret -}}
{{- .Values.tls.query.existingSecret -}}
{{- else -}}
{{- printf "%s-query-tls" (include "etrace.fullname" .) -}}
{{- end -}}
{{- end -}}

{{- define "etrace.agentTlsSecret" -}}
{{- if .Values.tls.agent.existingSecret -}}
{{- .Values.tls.agent.existingSecret -}}
{{- else -}}
{{- printf "%s-agent-tls" (include "etrace.fullname" .) -}}
{{- end -}}
{{- end -}}

{{- define "etrace.issuerName" -}}
{{- if .Values.tls.certManager.issuerRef.name -}}
{{- .Values.tls.certManager.issuerRef.name -}}
{{- else -}}
{{- printf "%s-ca-issuer" (include "etrace.fullname" .) -}}
{{- end -}}
{{- end -}}

{{/* Tier-derived replica counts */}}
{{- define "etrace.collectorReplicas" -}}
{{- if ne .Values.collector.replicas nil -}}
{{- int .Values.collector.replicas -}}
{{- else if eq .Values.global.clusterTier "small" -}}1
{{- else if eq .Values.global.clusterTier "large" -}}5
{{- else -}}3
{{- end -}}
{{- end -}}

{{- define "etrace.queryReplicas" -}}
{{- if ne .Values.query.replicas nil -}}
{{- int .Values.query.replicas -}}
{{- else if eq .Values.global.clusterTier "small" -}}1
{{- else if eq .Values.global.clusterTier "large" -}}3
{{- else -}}2
{{- end -}}
{{- end -}}

{{- define "etrace.graphWorkerReplicas" -}}
{{- if ne .Values.graphWorker.replicas nil -}}
{{- int .Values.graphWorker.replicas -}}
{{- else if eq .Values.global.clusterTier "small" -}}1
{{- else if eq .Values.global.clusterTier "large" -}}3
{{- else -}}2
{{- end -}}
{{- end -}}

{{- define "etrace.graphWorkerLeaseEnabled" -}}
{{- $reps := int (include "etrace.graphWorkerReplicas" .) -}}
{{- if or (gt $reps 1) .Values.graphWorker.lease.forceK8s -}}true{{- else -}}false{{- end -}}
{{- end -}}

{{- define "etrace.agentSpoolBytes" -}}
{{- if ne .Values.agent.spoolMaxBytes nil -}}
{{- int64 .Values.agent.spoolMaxBytes -}}
{{- else if eq .Values.global.clusterTier "small" -}}268435456
{{- else if eq .Values.global.clusterTier "large" -}}1073741824
{{- else -}}536870912
{{- end -}}
{{- end -}}

{{/* Tier-derived resource blocks */}}
{{- define "etrace.agentResources" -}}
{{- if .Values.agent.resources -}}
{{- toYaml .Values.agent.resources -}}
{{- else if eq .Values.global.clusterTier "small" -}}
requests:
  cpu: 50m
  memory: 128Mi
limits:
  cpu: 300m
  memory: 384Mi
{{- else if eq .Values.global.clusterTier "large" -}}
requests:
  cpu: 150m
  memory: 256Mi
limits:
  cpu: 1000m
  memory: 1Gi
{{- else -}}
requests:
  cpu: 100m
  memory: 192Mi
limits:
  cpu: 500m
  memory: 512Mi
{{- end -}}
{{- end -}}

{{- define "etrace.collectorResources" -}}
{{- if .Values.collector.resources -}}
{{- toYaml .Values.collector.resources -}}
{{- else if eq .Values.global.clusterTier "small" -}}
requests:
  cpu: 100m
  memory: 256Mi
limits:
  cpu: 500m
  memory: 512Mi
{{- else if eq .Values.global.clusterTier "large" -}}
requests:
  cpu: 1000m
  memory: 1Gi
limits:
  cpu: 4000m
  memory: 4Gi
{{- else -}}
requests:
  cpu: 500m
  memory: 512Mi
limits:
  cpu: 2000m
  memory: 2Gi
{{- end -}}
{{- end -}}

{{- define "etrace.graphWorkerResources" -}}
{{- if .Values.graphWorker.resources -}}
{{- toYaml .Values.graphWorker.resources -}}
{{- else if eq .Values.global.clusterTier "small" -}}
requests:
  cpu: 100m
  memory: 256Mi
limits:
  cpu: 500m
  memory: 512Mi
{{- else if eq .Values.global.clusterTier "large" -}}
requests:
  cpu: 500m
  memory: 512Mi
limits:
  cpu: 2000m
  memory: 2Gi
{{- else -}}
requests:
  cpu: 300m
  memory: 384Mi
limits:
  cpu: 1500m
  memory: 1Gi
{{- end -}}
{{- end -}}

{{- define "etrace.queryResources" -}}
{{- if .Values.query.resources -}}
{{- toYaml .Values.query.resources -}}
{{- else if eq .Values.global.clusterTier "small" -}}
requests:
  cpu: 100m
  memory: 128Mi
limits:
  cpu: 500m
  memory: 512Mi
{{- else if eq .Values.global.clusterTier "large" -}}
requests:
  cpu: 500m
  memory: 512Mi
limits:
  cpu: 2000m
  memory: 2Gi
{{- else -}}
requests:
  cpu: 200m
  memory: 256Mi
limits:
  cpu: 1000m
  memory: 1Gi
{{- end -}}
{{- end -}}
