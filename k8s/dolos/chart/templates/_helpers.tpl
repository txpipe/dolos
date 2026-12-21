{{- define "dolos.fullname" -}}
{{- .Values.fullnameOverride | default .Release.Name | trunc 63 | trimSuffix "-" -}}
{{- end -}}

{{- define "dolos.network" -}}
{{- required "network is required" .Values.network -}}
{{- end -}}

{{- define "dolos.selectorLabels" -}}
app.kubernetes.io/name: {{ .Chart.Name }}
app.kubernetes.io/instance: {{ include "dolos.fullname" . }}
{{- end -}}

{{- define "dolos.labels" -}}
helm.sh/chart: {{ printf "%s-%s" .Chart.Name .Chart.Version }}
{{ include "dolos.selectorLabels" . }}
app.kubernetes.io/managed-by: {{ .Release.Service }}
{{- end -}}

{{- define "dolos.serviceAccountName" -}}
{{- if and .Values.serviceAccount .Values.serviceAccount.create -}}
{{- .Values.serviceAccount.name | default (include "dolos.fullname" .) -}}
{{- else if .Values.serviceAccount -}}
{{- .Values.serviceAccount.name -}}
{{- end -}}
{{- end -}}

{{/*
repository@digest, repository:tag, or repository:tag@digest. With a digest
the pod pulls exactly that build whatever the tag says.
*/}}
{{- define "dolos.image" -}}
{{- $repo := required "image.repository is required" .Values.image.repository -}}
{{- $digest := .Values.image.digest -}}
{{- $tag := .Values.image.tag -}}
{{- if and (not $digest) (not $tag) -}}
{{- fail "image.digest or image.tag is required" -}}
{{- end -}}
{{- if and $digest (not (regexMatch "^sha256:[0-9a-f]{64}$" $digest)) -}}
{{- fail (printf "image.digest must be sha256:<64 hex>, got %q" $digest) -}}
{{- end -}}
{{- $repo -}}{{- with $tag -}}:{{ . }}{{- end -}}{{- with $digest -}}@{{ . }}{{- end -}}
{{- end -}}

{{/*
The serving tables of a rendered dolos.toml, in a fixed order.
*/}}
{{- define "dolos.apis" -}}
{{- list "grpc" "minibf" "minikupo" "trp" | toJson -}}
{{- end -}}

{{- define "dolos.config" -}}
{{- if .Values.dolosToml -}}
{{- include "dolos.checkVerbatimHealth" . -}}
{{- include "dolos.checkVerbatimBootstrap" . -}}
{{ .Values.dolosToml }}
{{- else -}}
{{- include "dolos.checkExtra" .Values.config.extra -}}
{{- $network := include "dolos.network" . -}}
compatibility = {{ required "config.compatibility is required when dolosToml is empty" .Values.config.compatibility | quote }}

[chain]
protocol = "cardano"
network = {{ $network | quote }}
{{- with .Values.config.upstreamPeer }}

[upstream]
peer_address = {{ . | quote }}
{{- end }}

[storage]
path = {{ printf "/var/data/%s/db" $network | quote }}

[mempool]
persistent = {{ .Values.config.mempoolPersistent }}
{{- range $api := include "dolos.apis" . | fromJsonArray }}
{{- $serve := index $.Values.serve $api }}
{{- if $serve.enabled }}

[serve.{{ $api }}]
listen_address = {{ printf "[::]:%d" (int $serve.port) | quote }}
{{- range $key, $value := $serve.settings }}
{{ $key }} = {{ include "dolos.tomlValue" $value }}
{{- end }}
{{- end }}
{{- end }}

[logging]
level = {{ .Values.config.logLevel | quote }}

[health]
max_lag_slots = {{ include "dolos.maxLagSlots" . }}
{{- range $key, $value := .Values.config.health }}
{{- if eq $key "max_lag_slots" }}
{{- fail "config.health.max_lag_slots is set by probes.maxLagSlots" }}
{{- end }}
{{ $key }} = {{ include "dolos.tomlValue" $value }}
{{- end }}
{{- if and .Values.telemetry .Values.telemetry.enabled }}
{{- $endpoint := required "telemetry.otlpEndpoint is required when telemetry.enabled is true" .Values.telemetry.otlpEndpoint }}
{{- $serviceName := .Values.telemetry.serviceName | default (include "dolos.fullname" .) }}

[telemetry]
otlp_endpoint = {{ $endpoint | quote }}
otlp_protocol = {{ .Values.telemetry.otlpProtocol | quote }}
service_name = {{ $serviceName | quote }}
metrics = {{ .Values.telemetry.metrics }}
metrics_interval_seconds = {{ int .Values.telemetry.metricsIntervalSeconds }}
{{- end }}
{{- if and .Values.snapshot .Values.snapshot.enabled }}
{{- $point := required "snapshot.point is required when snapshot.enabled is true" .Values.snapshot.point }}

[bootstrap.stelae]
{{- with .Values.snapshot.source }}
source = {{ . | toJson }}
{{- end }}
{{- if ne $point "latest" }}
point = {{ $point | toJson }}
{{- end }}
{{- if .Values.snapshot.insecure }}
insecure = true
{{- end }}
{{- with .Values.snapshot.scratchDir }}
scratch_dir = {{ . | toJson }}
{{- end }}
{{- if .Values.snapshot.skipSpaceCheck }}
skip_space_check = true
{{- end }}
{{- end }}
{{- $warm := .Values.cacheWarm | default dict }}
{{- $once := $warm.oncePerVolume | default list }}
{{- $every := $warm.everyStart | default list }}
{{- range $ns := $once }}
{{- if has $ns $every }}
{{- fail (printf "cacheWarm: %q cannot appear in both oncePerVolume and everyStart" $ns) }}
{{- end }}
{{- end }}
{{- if or (gt (len $once) 0) (gt (len $every) 0) }}

[bootstrap.cache]
{{- if gt (len $once) 0 }}
once = {{ include "dolos.tomlValue" $once }}
{{- end }}
{{- if gt (len $every) 0 }}
every_start = {{ include "dolos.tomlValue" $every }}
{{- end }}
{{- end }}
{{- with .Values.config.extra }}

{{ . | trim }}
{{- end }}
{{- end }}
{{- end -}}

{{/*
One TOML value: a string, a boolean, a number (whole numbers as integers,
since YAML and --set hand them over as floats) or a list of these.
*/}}
{{- define "dolos.tomlValue" -}}
{{- if kindIs "string" . -}}
{{- . | toJson -}}
{{- else if kindIs "bool" . -}}
{{- . -}}
{{- else if kindIs "float64" . -}}
{{- if eq (float64 (int64 .)) . -}}{{- int64 . -}}{{- else -}}{{- . -}}{{- end -}}
{{- else if or (kindIs "int" .) (kindIs "int64" .) -}}
{{- . -}}
{{- else if kindIs "slice" . -}}
[{{- range $i, $item := . -}}{{- if $i }}, {{ end -}}{{- include "dolos.tomlValue" $item -}}{{- end -}}]
{{- else -}}
{{- fail (printf "TOML value %v is not a string, boolean, number or list" .) -}}
{{- end -}}
{{- end -}}

{{- define "dolos.maxLagSlots" -}}
{{- if kindIs "invalid" .Values.probes.maxLagSlots -}}
{{- if eq (include "dolos.network" .) "mainnet" -}}300{{- else -}}600{{- end -}}
{{- else -}}
{{- int .Values.probes.maxLagSlots -}}
{{- end -}}
{{- end -}}

{{/*
`dolos health` reads the status file the daemon keeps under storage.path, so
the probe runs with the daemon's configuration and working directory.
*/}}
{{- define "dolos.health" -}}
exec:
  command:
    - dolos
    - -c
    - /etc/config/dolos.toml
    - health
    {{- range .args }}
    - {{ . | quote }}
    {{- end }}
{{- end -}}

{{/*
True when the pod should run the `dolos bootstrap` init container.
*/}}
{{- define "dolos.needInit" -}}
{{- if .Values.dolosToml -}}
{{- $toml := fromToml .Values.dolosToml -}}
{{- if hasKey $toml "bootstrap" -}}true{{- end -}}
{{- else -}}
{{- $snap := .Values.snapshot | default dict -}}
{{- $warm := .Values.cacheWarm | default dict -}}
{{- if or $snap.enabled (gt (len ($warm.oncePerVolume | default list)) 0) (gt (len ($warm.everyStart | default list)) 0) -}}true{{- end -}}
{{- end -}}
{{- end -}}

{{/*
Refuse keys in config.extra that the chart itself renders, naming the value
to set instead. Only applies to a rendered dolos.toml.
*/}}
{{- define "dolos.checkExtra" -}}
{{- if . -}}
{{- $toml := fromToml . -}}
{{- if hasKey $toml "Error" -}}
{{- fail (printf "config.extra is not valid TOML: %s" (get $toml "Error")) -}}
{{- end -}}
{{- $owned := list
  (dict "key" "compatibility" "label" "compatibility" "by" "config.compatibility")
  (dict "key" "chain" "label" "[chain]" "by" "network")
  (dict "key" "upstream" "label" "[upstream]" "by" "config.upstreamPeer")
  (dict "key" "storage" "sub" "path" "label" "[storage] path" "by" "the chart (/var/data/<network>/db)")
  (dict "key" "mempool" "label" "[mempool]" "by" "config.mempoolPersistent")
  (dict "key" "serve" "label" "[serve]" "by" "serve.<api>.settings")
  (dict "key" "logging" "label" "[logging]" "by" "config.logLevel")
  (dict "key" "health" "label" "[health]" "by" "config.health (and probes.maxLagSlots for max_lag_slots)")
  (dict "key" "telemetry" "label" "[telemetry]" "by" "telemetry.*")
  (dict "key" "bootstrap" "label" "[bootstrap]" "by" "snapshot.* and cacheWarm.*")
-}}
{{- range $rule := $owned -}}
{{- if hasKey $toml $rule.key -}}
{{- if hasKey $rule "sub" -}}
{{- $table := get $toml $rule.key -}}
{{- if and (kindIs "map" $table) (hasKey $table $rule.sub) -}}
{{- fail (printf "config.extra: %s is set by %s" $rule.label $rule.by) -}}
{{- end -}}
{{- else -}}
{{- fail (printf "config.extra: %s is set by %s" $rule.label $rule.by) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
Refuse a verbatim dolosToml paired with TOML-backed snapshot.* or cacheWarm.*
values; dolosToml owns [bootstrap].
*/}}
{{- define "dolos.checkVerbatimBootstrap" -}}
{{- $snap := .Values.snapshot | default dict -}}
{{- if $snap.source -}}
{{- fail "dolosToml owns [bootstrap]; move snapshot.source to [bootstrap.stelae] in dolosToml" -}}
{{- end -}}
{{- if and $snap.point (ne $snap.point "latest") -}}
{{- fail "dolosToml owns [bootstrap]; move snapshot.point to [bootstrap.stelae] in dolosToml" -}}
{{- end -}}
{{- if $snap.insecure -}}
{{- fail "dolosToml owns [bootstrap]; move snapshot.insecure to [bootstrap.stelae] in dolosToml" -}}
{{- end -}}
{{- if $snap.scratchDir -}}
{{- fail "dolosToml owns [bootstrap]; move snapshot.scratchDir to [bootstrap.stelae] in dolosToml" -}}
{{- end -}}
{{- if $snap.skipSpaceCheck -}}
{{- fail "dolosToml owns [bootstrap]; move snapshot.skipSpaceCheck to [bootstrap.stelae] in dolosToml" -}}
{{- end -}}
{{- $warm := .Values.cacheWarm | default dict -}}
{{- if gt (len ($warm.oncePerVolume | default list)) 0 -}}
{{- fail "dolosToml owns [bootstrap]; set cacheWarm.oncePerVolume: [] and configure [bootstrap.cache] in dolosToml" -}}
{{- end -}}
{{- if gt (len ($warm.everyStart | default list)) 0 -}}
{{- fail "dolosToml owns [bootstrap]; set cacheWarm.everyStart: [] and configure [bootstrap.cache] in dolosToml" -}}
{{- end -}}
{{- end -}}

{{/*
Refuse a verbatim dolosToml whose [health] max_lag_slots disagrees with the
readiness probe's --max-lag-slots.
*/}}
{{- define "dolos.checkVerbatimHealth" -}}
{{- $toml := fromToml .Values.dolosToml -}}
{{- if hasKey $toml "Error" -}}
{{- fail (printf "dolos.toml is not valid TOML: %s" (get $toml "Error")) -}}
{{- end -}}
{{- if hasKey $toml "health" -}}
{{- $health := get $toml "health" -}}
{{- if and (kindIs "map" $health) (hasKey $health "max_lag_slots") -}}
{{- $tomlLag := get $health "max_lag_slots" -}}
{{- $probeLag := include "dolos.maxLagSlots" . -}}
{{- if ne (toString $tomlLag) $probeLag -}}
{{- fail (printf "dolosToml sets [health] max_lag_slots = %v, which differs from probes.maxLagSlots (%s); set them equal or omit max_lag_slots from dolosToml" $tomlLag $probeLag) -}}
{{- end -}}
{{- end -}}
{{- end -}}
{{- end -}}

{{/*
Refuse values removed in 0.2.0, naming their replacements.
*/}}
{{- define "dolos.checkRemoved" -}}
{{- if hasKey .Values "services" -}}
{{- fail "services.<api> is now serve.<api>.service, and services.type / services.annotations are now service.type / service.annotations" -}}
{{- end -}}
{{- if hasKey .Values "stele" -}}
{{- fail "stele.* is now snapshot.*" -}}
{{- end -}}
{{- if and .Values.snapshot (hasKey .Values.snapshot "readAhead") -}}
{{- fail "snapshot.readAhead was removed: [bootstrap.stelae] has no read_ahead key and Dolos chooses its own adaptive read-ahead" -}}
{{- end -}}
{{- if and .Values.cacheWarm (hasKey .Values.cacheWarm "namespaces") -}}
{{- fail "cacheWarm.namespaces is now cacheWarm.oncePerVolume" -}}
{{- end -}}
{{- if and .Values.cacheWarm (hasKey .Values.cacheWarm "eachStart") -}}
{{- fail "cacheWarm.eachStart is now cacheWarm.everyStart" -}}
{{- end -}}
{{- end -}}
