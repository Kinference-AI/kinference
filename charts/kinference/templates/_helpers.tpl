{{/* Chart name. */}}
{{- define "kinference.name" -}}
{{- .Chart.Name -}}
{{- end -}}

{{/* Fully qualified name; also prefixes cluster-scoped objects. */}}
{{- define "kinference.fullname" -}}
{{- if contains .Chart.Name .Release.Name -}}
{{- .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- else -}}
{{- printf "%s-%s" .Release.Name .Chart.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}
{{- end -}}

{{/* Selector labels. The Deployment selector is immutable; keep this minimal. */}}
{{- define "kinference.selectorLabels" -}}
app.kubernetes.io/name: {{ include "kinference.name" . }}
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{/* Common labels. */}}
{{- define "kinference.labels" -}}
{{ include "kinference.selectorLabels" . }}
app.kubernetes.io/version: {{ .Values.image.tag | default .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version }}
{{- end -}}

{{/* Image reference. */}}
{{- define "kinference.image" -}}
{{- printf "%s:%s" .Values.image.repository (.Values.image.tag | default .Chart.AppVersion) -}}
{{- end -}}

{{/*
The rendered kinference config, as JSON: Helm reads every number in
values.yaml as a float64, and `toJson` still writes `1000` as `1000`.
*/}}
{{- define "kinference.config" -}}
{{- include "kinference.checkValues" . -}}
{{- $cfg := deepCopy (.Values.config | default dict) -}}
{{- $_ := set $cfg "admin_listen" (printf "0.0.0.0:%d" (int .Values.service.adminPort)) -}}
{{- /* Maps keyed by name become the lists kinference reads, so one entry (or
one field of it) can be overridden without restating the rest. A null entry
drops it. */ -}}
{{- range $from, $to := dict "profiles" "profile" "workersets" "workerset" -}}
{{- $items := list -}}
{{- range $name, $item := (get $cfg $from | default dict) -}}
{{- if $item -}}
{{- $items = append $items (set $item "name" $name) -}}
{{- end -}}
{{- end -}}
{{- $_ := unset $cfg $from -}}
{{- if $items -}}
{{- $_ := set $cfg $to $items -}}
{{- end -}}
{{- end -}}
{{- /* Namespaces: unset means the release namespace; "" means all namespaces
(kinference reads an absent key that way). */ -}}
{{- range $section := list "policy" "kubernetes" -}}
{{- $s := get $cfg $section -}}
{{- if kindIs "map" $s -}}
{{- if not (hasKey $s "namespace") -}}
{{- $_ := set $s "namespace" $.Release.Namespace -}}
{{- else if empty (get $s "namespace") -}}
{{- $_ := unset $s "namespace" -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- $gateway := get $cfg "gateway" | default dict -}}
{{- $_ := set $cfg "gateway" $gateway -}}
{{- $_ := set $gateway "enabled" true -}}
{{- $_ := set $gateway "listen" (printf "0.0.0.0:%d" (int .Values.service.gatewayPort)) -}}
{{- $_ := set $cfg "data_plane" (dict "inbound_port" (int .Values.dataPlane.inboundPort)) -}}
{{- toPrettyJson $cfg -}}
{{- end -}}

{{/*
The pick settings as gatewayd flags, one list item per flag. `int64` keeps
a large number out of float notation, and `kindIs` keeps a 0.
*/}}
{{- define "kinference.gatewayd.pickArgs" -}}
{{- $dp := .Values.dataPlane -}}
- --body-max-request-kb={{ int64 $dp.bodyMaxRequestKb }}
- --body-max-total-kb={{ int64 $dp.bodyMaxTotalKb }}
- --tokenizer-warmup={{ if $dp.tokenizerWarmup }}true{{ else }}false{{ end }}
- --tenant-labels={{ include "kinference.gatewayd.tenantLabels" . }}
- --observation-ttl-secs={{ int64 (dig "observation_ttl_secs" 600 (.Values.config | default dict)) }}
{{- if not (kindIs "invalid" $dp.renderPoolMaxIdlePerHost) }}
- --render-pool-max-idle-per-host={{ int64 $dp.renderPoolMaxIdlePerHost }}
{{- end }}
{{- if or .Values.tokenizers.existingClaim .Values.tokenizers.configMap }}
- --tokenizer-mount-dir=/etc/tokenizers
{{- end }}
{{- end -}}

{{/* `none`, `all`, or the tenants of a list with commas between them. */}}
{{- define "kinference.gatewayd.tenantLabels" -}}
{{- $labels := .Values.dataPlane.tenantLabels -}}
{{- if kindIs "slice" $labels -}}
{{- range $tenant := $labels -}}
{{- if or (has $tenant (list "none" "all")) (contains "," $tenant) -}}
{{- fail (printf "dataPlane.tenantLabels: a list can't hold the tenant %q" $tenant) -}}
{{- end -}}
{{- end -}}
{{- join "," $labels | default "none" -}}
{{- else if has $labels (list "none" "all") -}}
{{- $labels -}}
{{- else -}}
{{- fail "dataPlane.tenantLabels must be none, all or a list of tenants" -}}
{{- end -}}
{{- end -}}

{{/* Whether CRD-driven routing policy is on, which gates its RBAC. */}}
{{- define "kinference.policyEnabled" -}}
{{- if dig "policy" "enabled" false (.Values.config | default dict) -}}
true
{{- end -}}
{{- end -}}

{{/* Name of the gatewayd Deployment and Service. */}}
{{- define "kinference.gatewayd.fullname" -}}
{{- printf "%s-gatewayd" (include "kinference.fullname" . | trunc 54 | trimSuffix "-") -}}
{{- end -}}

{{/*
gatewayd selector labels. The name differs from kinference's, so the
kinference Service and PodMonitor don't select the gatewayd pod.
*/}}
{{- define "kinference.gatewayd.selectorLabels" -}}
app.kubernetes.io/name: {{ include "kinference.name" . }}-gatewayd
app.kubernetes.io/instance: {{ .Release.Name }}
{{- end -}}

{{/* gatewayd common labels. */}}
{{- define "kinference.gatewayd.labels" -}}
{{ include "kinference.gatewayd.selectorLabels" . }}
app.kubernetes.io/version: {{ .Values.image.tag | default .Chart.AppVersion | quote }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version }}
{{- end -}}

{{/*
Fails the render on a value that this chart no longer reads, and on a data
plane that gatewayd can't serve.
*/}}
{{- define "kinference.checkValues" -}}
{{- $moved := "the release serves its one pool on dataPlane.inboundPort; remove %s" -}}
{{- if hasKey .Values "gatewayd" -}}
{{- fail (printf $moved "the gatewayd block and set its values under dataPlane") -}}
{{- end -}}
{{- $cfg := .Values.config | default dict -}}
{{- $gateway := get $cfg "gateway" | default dict -}}
{{- range $key := list "enabled" "gateways" -}}
{{- if hasKey $gateway $key -}}
{{- fail (printf $moved (printf "config.gateway.%s" $key)) -}}
{{- end -}}
{{- end -}}
{{- if hasKey $cfg "data_plane" -}}
{{- fail (printf $moved "config.data_plane") -}}
{{- end -}}
{{- $flags := dict "body_max_request_kb" "dataPlane.bodyMaxRequestKb" "body_max_total_kb" "dataPlane.bodyMaxTotalKb" "metrics" "dataPlane.tenantLabels" "tokenize" "dataPlane.tokenizerWarmup and dataPlane.renderPoolMaxIdlePerHost, and the tokenizers values for the mount directory" -}}
{{- range $key, $value := $flags -}}
{{- if hasKey $cfg $key -}}
{{- fail (printf "gatewayd takes its pick settings from flags; remove config.%s and set %s" $key $value) -}}
{{- end -}}
{{- end -}}
{{- range $section := list "policy" "kubernetes" -}}
{{- if not (dig $section "enabled" false $cfg) -}}
{{- fail (printf "gatewayd needs config.%s.enabled" $section) -}}
{{- end -}}
{{- end -}}
{{- $port := int .Values.dataPlane.inboundPort -}}
{{- if lt $port 1024 -}}
{{- fail "dataPlane.inboundPort must be above 1023, because gatewayd runs as a non-root user" -}}
{{- end -}}
{{- if eq $port (int .Values.dataPlane.adminPort) -}}
{{- fail "dataPlane.inboundPort must differ from dataPlane.adminPort" -}}
{{- end -}}
{{- end -}}
