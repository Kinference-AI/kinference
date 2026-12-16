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
{{- if or .Values.tokenizers.existingClaim .Values.tokenizers.configMap -}}
{{- $tokenize := get $cfg "tokenize" | default dict -}}
{{- $_ := set $cfg "tokenize" $tokenize -}}
{{- $local := get $tokenize "local" | default dict -}}
{{- $_ := set $tokenize "local" $local -}}
{{- if not (hasKey $local "mount_dir") -}}
{{- $_ := set $local "mount_dir" "/etc/tokenizers" -}}
{{- end -}}
{{- end -}}
{{- toPrettyJson $cfg -}}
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
