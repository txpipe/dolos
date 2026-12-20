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
{{ .Values.dolosToml }}
{{- else -}}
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
{{- fail (printf "serve.*.settings: %v is not a string, boolean, number or list" .) -}}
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
The restore's source and point flags, shared by its --continue run and its
--skip-if-data fallback.
*/}}
{{- define "dolos.steleFlags" -}}
{{- with .Values.stele.source }}--source {{ include "dolos.shellQuote" . }} {{ end -}}
--point {{ required "stele.point is required" .Values.stele.point | include "dolos.shellQuote" }}
{{- if .Values.stele.insecure }} --insecure{{ end }}
{{- if .Values.stele.skipSpaceCheck }} --skip-space-check{{ end }}
{{- end -}}

{{/*
One word for the init shell, single-quoted so nothing in it expands.
*/}}
{{- define "dolos.shellQuote" -}}
'{{ . | toString | replace "'" "'\\''" }}'
{{- end -}}

{{/*
storage.path of the effective dolos.toml, Dolos's default when unset. A
relative path resolves against the working directory, /var/data, as in Dolos.
*/}}
{{- define "dolos.storagePath" -}}
{{- $toml := fromToml . -}}
{{- if hasKey $toml "Error" -}}
{{- fail (printf "dolos.toml is not valid TOML: %s" (get $toml "Error")) -}}
{{- end -}}
{{- $storage := get $toml "storage" | default dict -}}
{{- get $storage "path" | default "data" | toString -}}
{{- end -}}

{{/*
Refuse a warm list the configuration turns off: `cache warm` fails when the
cache is disabled, and for every namespace when rolling history prunes the
archive, which would crash-loop the init container after the restore.
*/}}
{{- define "dolos.checkCacheWarm" -}}
{{- if or .namespaces .eachStart -}}
{{- $toml := fromToml .config -}}
{{- if hasKey $toml "Error" -}}
{{- fail (printf "dolos.toml is not valid TOML: %s" (get $toml "Error")) -}}
{{- end -}}
{{- $storage := get $toml "storage" | default dict -}}
{{- $cache := get $storage "cache" | default dict -}}
{{- if and (hasKey $cache "enabled") (not (get $cache "enabled")) -}}
{{- fail "cacheWarm: dolos.toml sets [storage.cache] enabled = false, and cache warm needs the cache; set cacheWarm.namespaces: [] and cacheWarm.eachStart: []" -}}
{{- end -}}
{{- $history := get $toml "history" | default dict -}}
{{- if eq (get $history "mode" | toString) "rolling" -}}
{{- fail "cacheWarm: dolos.toml sets [history] mode = \"rolling\", under which cache warm refuses every namespace; set cacheWarm.namespaces: [] and cacheWarm.eachStart: []" -}}
{{- end -}}
{{- end -}}
{{- end -}}
