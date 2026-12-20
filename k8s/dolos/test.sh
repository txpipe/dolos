#!/bin/sh
# Checks for the dolos chart: lint, the schema's and templates' refusals, the
# render of values.example.yaml against its golden, and the init script run
# against a stub dolos to show each step runs once per volume.
# UPDATE_GOLDEN=1 rewrites the golden instead of comparing with it.
set -eu

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
CHART="$ROOT/chart"
VALUES="$ROOT/tests/values.yaml"
EXAMPLE="$CHART/values.example.yaml"
GOLDEN="$ROOT/tests/values.example.golden.yaml"
OUT=$(mktemp -d "${TMPDIR:-/tmp}/dolos-chart.XXXXXX")
OUTSIDE=$(mktemp -d "${TMPDIR:-/tmp}/dolos-chart-outside.XXXXXX")
[ -n "${KEEP_OUT:-}" ] || trap 'chmod -R u+w "$OUT" "$OUTSIDE" 2>/dev/null || true; rm -rf "$OUT" "$OUTSIDE"' EXIT

fail() {
    echo "FAIL: $*" >&2
    exit 1
}

# The render must fail, and its error must mention the given text.
refuses() {
    expected=$1
    shift
    if helm template t "$CHART" --values "$VALUES" "$@" >"$OUT/refused.yaml" 2>"$OUT/refused.err"; then
        fail "rendered with $*; expected a refusal mentioning: $expected"
    fi
    grep -Fq -- "$expected" "$OUT/refused.err" ||
        fail "refusal for $* does not mention '$expected': $(cat "$OUT/refused.err")"
}

# The dolos.toml a render carries.
config_of() {
    awk '/^---/ { f = 0 } f { sub(/^    /, ""); print } /^  dolos.toml: \|$/ { f = 1 }' "$1"
}

helm lint "$CHART" --values "$VALUES"
helm lint "$CHART" --values "$EXAMPLE"

# The golden: the example as a release named dolos-mainnet in namespace dolos.
helm template dolos-mainnet "$CHART" --namespace dolos --values "$EXAMPLE" >"$OUT/example.yaml"
if [ "${UPDATE_GOLDEN:-}" = 1 ]; then
    cp "$OUT/example.yaml" "$GOLDEN"
    echo "updated $GOLDEN"
elif ! diff -u "$GOLDEN" "$OUT/example.yaml"; then
    fail "the example render differs from $GOLDEN; rerun with UPDATE_GOLDEN=1 if intended"
fi

# Refusals: required values, malformed values, unknown keys.
refuses "network" --set network=
refuses "network" --set network=Main_Net
refuses "image" --set image.digest=
refuses "/image/digest" --set image.digest=sha256:abc
refuses "persistence" --set persistence.size=
refuses "config.compatibility" --set config.compatibility=
refuses "stele" --set stele.source=https://example.org
refuses "stele" --set stele.point=tip
refuses "cacheWarm" --set 'cacheWarm.namespaces={bad name}'
refuses "cacheWarm" --set 'cacheWarm.eachStart={bad name}'
refuses "/serve/minibf/settings" --set serve.minibf.settings.listen_address=x
refuses "className" --set persistence.className=fast

# A warm list the configuration turns off, structured or verbatim, is refused
# unless the list is empty.
cat >"$OUT/rolling.yaml" <<'EOF'
config:
  extra: |
    [history]
    mode = "rolling"
    window = { unit = "slot", value = 1000 }
EOF
cat >"$OUT/nocache.yaml" <<'EOF'
config:
  extra: |
    [storage.cache]
    enabled = false
EOF
cat >"$OUT/rolling-verbatim.yaml" <<'EOF'
dolosToml: |
  compatibility = "v2-beta.1"
  [history]
  mode = "rolling"
  window = { unit = "slot", value = 1000 }
EOF
refuses "cacheWarm.namespaces: []" --values "$OUT/rolling.yaml"
refuses "cacheWarm.namespaces: []" --values "$OUT/nocache.yaml"
refuses "cacheWarm.namespaces: []" --values "$OUT/rolling-verbatim.yaml"
refuses "cacheWarm.eachStart: []" --values "$OUT/rolling.yaml" \
    --set 'cacheWarm.namespaces=null' --set 'cacheWarm.eachStart={pool-offchain}'
refuses "cacheWarm.eachStart: []" --values "$OUT/nocache.yaml" \
    --set 'cacheWarm.namespaces=null' --set 'cacheWarm.eachStart={pool-offchain}'
for off in rolling nocache rolling-verbatim; do
    helm template t "$CHART" --values "$VALUES" --values "$OUT/$off.yaml" \
        --set 'cacheWarm.namespaces=null' >"$OUT/$off.out" ||
        fail "$off with no warm list"
    grep -Fq 'cache warm' "$OUT/$off.out" && fail "$off with no warm list still warms"
done

# A tag alone, and a tag with a digest.
helm template t "$CHART" --values "$VALUES" --set image.digest= --set image.tag=v2.0.0 >"$OUT/tag.yaml"
grep -Fxq '          image: ghcr.io/txpipe/dolos:v2.0.0' "$OUT/tag.yaml" || fail "tag-only image"
grep -Fq 'image: ghcr.io/txpipe/dolos:2.0.0-beta.2@sha256:' "$OUT/example.yaml" || fail "tag and digest image"

# Defaults: the official stele root, the 600-slot bound off mainnet, the
# headless Service plus all four API Services, no service-account token, no
# ready label in any selector, no PDB.
helm template t "$CHART" --values "$VALUES" >"$OUT/default.yaml"
grep -Fq "bootstrap stelae --continue --point 'latest'" "$OUT/default.yaml" || fail "default restore line"
grep -Fq -- '--source' "$OUT/default.yaml" && fail "default restore names a source"
grep -A1 -F -- '- "--max-lag-slots"' "$OUT/default.yaml" | grep -Fq '"600"' || fail "lag bound off mainnet"
grep -A1 -F -- '- "--max-lag-slots"' "$OUT/example.yaml" | grep -Fq '"300"' || fail "lag bound on mainnet"
config_of "$OUT/default.yaml" | grep -A1 -Fx '[health]' | grep -Fxq 'max_lag_slots = 600' || fail "rendered [health] max_lag_slots off mainnet"
config_of "$OUT/example.yaml" | grep -A1 -Fx '[health]' | grep -Fxq 'max_lag_slots = 300' || fail "rendered [health] max_lag_slots on mainnet"
test "$(grep -c '^kind: Service$' "$OUT/default.yaml")" = 5 || fail "expected five Services (headless + four APIs)"
grep -Fxq 'kind: PodDisruptionBudget' "$OUT/default.yaml" && fail "default render carries a PDB"
grep -Fxq '      automountServiceAccountToken: false' "$OUT/default.yaml" || fail "service-account token"
grep -Fxq '  podManagementPolicy: Parallel' "$OUT/default.yaml" || fail "pod management policy"
grep -Fxq '  updateStrategy:' "$OUT/default.yaml" || fail "default updateStrategy"
grep -Fxq '    type: RollingUpdate' "$OUT/default.yaml" || fail "default updateStrategy type"
grep -Fxq '      partition: 0' "$OUT/default.yaml" || fail "default updateStrategy partition"
grep -Fq '|| echo "warm of' "$OUT/default.yaml" && fail "default render carries an eachStart warm"

# Headless governing Service matches the StatefulSet's serviceName and carries
# clusterIP: None and publishNotReadyAddresses: true with no readyLabel.
sts_svc=$(awk '/^kind: StatefulSet$/{s=1} s && /^  serviceName: /{print $2; exit}' "$OUT/default.yaml")
test "$sts_svc" = "t" || fail "unexpected StatefulSet serviceName: $sts_svc"
awk -v expected="$sts_svc" '
    /^---/ { in_h=0; name=""; headless=0; pub=0 }
    /^kind: Service$/ { in_h=1; next }
    in_h && /^  name: / { name=$2 }
    in_h && /^  clusterIP: None$/ { headless=1 }
    in_h && /^  publishNotReadyAddresses: true$/ { pub=1 }
    in_h && name == expected && headless && pub { found=1 }
    END { exit (found ? 0 : 1) }
' "$OUT/default.yaml" || fail "headless Service does not match StatefulSet serviceName $sts_svc"

# A disabled API has no table, port or Service; a disabled Service keeps the API
# and its port on the headless Service.
helm template t "$CHART" --values "$VALUES" --set serve.trp.enabled=false --set serve.grpc.service.enabled=false >"$OUT/some.yaml"
config_of "$OUT/some.yaml" | grep -Fq '[serve.trp]' && fail "disabled API rendered its table"
grep -Fq 'containerPort: 8000' "$OUT/some.yaml" && fail "disabled API kept its port"
grep -Fq 'name: t-grpc' "$OUT/some.yaml" && fail "disabled Service rendered"
config_of "$OUT/some.yaml" | grep -Fq '[serve.grpc]' || fail "disabled Service dropped its API"
test "$(grep -c '^kind: Service$' "$OUT/some.yaml")" = 3 || fail "expected three Services (headless + minibf + minikupo)"
headless_ports=$(awk '
    /^---/ { if (in_h && headless) exit; in_h=0; headless=0; in_p=0; next }
    /^kind: Service$/ { in_h=1; next }
    in_h && /^  clusterIP: None$/ { headless=1 }
    in_h && headless && /^  ports:/ { in_p=1; next }
    in_p && /^    - name: / { print $3 }
' "$OUT/some.yaml" | tr '\n' ' ')
test "$headless_ports" = "grpc minibf minikupo " || fail "unexpected headless ports: $headless_ports"

# Per-API service overrides and annotation merging do not leak across Services.
cat >"$OUT/services-override.yaml" <<'EOF'
service:
  type: ClusterIP
  annotations:
    shared: "base"
    override-me: "default"
serve:
  grpc:
    service:
      type: LoadBalancer
      annotations:
        override-me: "grpc"
        grpc-only: "yes"
EOF
helm template t "$CHART" --values "$VALUES" --values "$OUT/services-override.yaml" >"$OUT/svc-override.yaml"
svc_field() {
    awk -v target="$1" -v key="$2" '
        /^---/ { in_s=0; name="" }
        /^kind: Service$/ { in_s=1; next }
        in_s && /^  name: / { name=$2 }
        in_s && name == target && index($0, key) { print; exit }
    ' "$OUT/svc-override.yaml"
}
svc_field "t-grpc" "  type: " | grep -Fxq '  type: LoadBalancer' || fail "per-API service type override"
svc_field "t-minibf" "  type: " | grep -Fxq '  type: ClusterIP' || fail "default service type leaked"
svc_field "t-grpc" "    shared: " | grep -Fxq '    shared: base' || fail "shared annotation missing on grpc"
svc_field "t-grpc" "    override-me: " | grep -Fxq '    override-me: grpc' || fail "per-API annotation did not win on grpc"
svc_field "t-grpc" "    grpc-only: " | grep -Fxq '    grpc-only: "yes"' || fail "per-API annotation missing on grpc"
svc_field "t-minibf" "    override-me: " | grep -Fxq '    override-me: default' || fail "grpc annotation leaked into minibf"
test -z "$(svc_field "t-minibf" "    grpc-only: ")" || fail "grpc-only annotation leaked into minibf"
test -z "$(svc_field "t" "    shared: ")" || fail "service.annotations leaked onto headless Service"

# Removed services.* keys are refused with a message naming their replacements.
refuses "services.<api> is now serve.<api>.service, and services.type / services.annotations are now service.type / service.annotations" \
    --set services.grpc.enabled=false
refuses "services.<api> is now serve.<api>.service, and services.type / services.annotations are now service.type / service.annotations" \
    --set services.type=NodePort

# R7: colliding keys in config.extra are refused, naming what sets them;
# non-colliding tables ([storage.cache], [history]) still render.
refuses "config.compatibility" --set-string 'config.extra=compatibility = "v2-beta.1"'
refuses "network" --set-string 'config.extra=[chain]
network = "preview"'
refuses "config.upstreamPeer" --set-string 'config.extra=[upstream]
peer_address = "127.0.0.1:3001"'
refuses "the chart (/var/data/<network>/db)" --set-string 'config.extra=[storage]
path = "/tmp/db"'
refuses "config.mempoolPersistent" --set-string 'config.extra=[mempool]
persistent = false'
refuses "serve.<api>.settings" --set-string 'config.extra=[serve]
foo = 1'
refuses "serve.<api>.settings" --set-string 'config.extra=[serve.minibf]
listen_address = "[::]:3000"'
refuses "config.logLevel" --set-string 'config.extra=[logging]
level = "debug"'
refuses "config.health" --set-string 'config.extra=[health]
max_stall_seconds = 900'
refuses "telemetry.*" --set-string 'config.extra=[telemetry]
otlp_endpoint = "http://localhost:4317"'
refuses "not valid TOML" --set-string 'config.extra=[history'
cat >"$OUT/extra-ok.yaml" <<'EOF'
config:
  extra: |
    [storage.cache]
    disk_mb = 256
    [history]
    mode = "full"
EOF
helm template t "$CHART" --values "$VALUES" --values "$OUT/extra-ok.yaml" >"$OUT/extra-ok.out" || fail "allowed config.extra failed"
config_of "$OUT/extra-ok.out" | grep -Fxq '[storage.cache]' || fail "[storage.cache] in config.extra dropped"
config_of "$OUT/extra-ok.out" | grep -Fxq '[history]' || fail "[history] in config.extra dropped"
# Verbatim dolosToml ignores config.extra completely.
helm template t "$CHART" --values "$VALUES" \
    --set-string 'config.extra=[chain]
network = "mainnet"' \
    --set-string 'dolosToml=compatibility = "v2-beta.1"' >"$OUT/verbatim-ignores-extra.yaml" ||
    fail "verbatim dolosToml should ignore config.extra"

# R14: telemetry renders [telemetry] with all five keys when enabled, requires
# otlpEndpoint, renders nothing when disabled, and adds no ServiceMonitor.
config_of "$OUT/default.yaml" | grep -Fq '[telemetry]' && fail "default render carries [telemetry]"
grep -Fxq 'kind: ServiceMonitor' "$OUT/default.yaml" && fail "default render carries a ServiceMonitor"
refuses "telemetry.otlpEndpoint" --set telemetry.enabled=true
refuses "/telemetry/otlpProtocol" --set telemetry.enabled=true --set telemetry.otlpEndpoint=http://otel:4317 --set telemetry.otlpProtocol=http
refuses "/telemetry/metricsIntervalSeconds" --set telemetry.enabled=true --set telemetry.otlpEndpoint=http://otel:4317 --set telemetry.metricsIntervalSeconds=0
refuses "telemetry" --set telemetry.extra=x

helm template t "$CHART" --values "$VALUES" \
    --set telemetry.enabled=true \
    --set telemetry.otlpEndpoint=http://otel-collector:4317 >"$OUT/telemetry-default.yaml"
grep -Fxq 'kind: ServiceMonitor' "$OUT/telemetry-default.yaml" && fail "telemetry render carries a ServiceMonitor"
cat >"$OUT/telemetry-default.toml" <<'EOF'
[telemetry]
otlp_endpoint = "http://otel-collector:4317"
otlp_protocol = "grpc"
service_name = "t"
metrics = true
metrics_interval_seconds = 60
EOF
config_of "$OUT/telemetry-default.yaml" | grep -A5 -Fx '[telemetry]' >"$OUT/telemetry-default.got"
diff -u "$OUT/telemetry-default.toml" "$OUT/telemetry-default.got" || fail "default rendered [telemetry]"

helm template t "$CHART" --values "$VALUES" \
    --set fullnameOverride=dolos-custom \
    --set telemetry.enabled=true \
    --set telemetry.otlpEndpoint=http://otel-collector:4317 >"$OUT/telemetry-fullname.yaml"
config_of "$OUT/telemetry-fullname.yaml" | grep -A5 -Fx '[telemetry]' | grep -Fxq 'service_name = "dolos-custom"' ||
    fail "telemetry service_name did not default to fullnameOverride"

helm template t "$CHART" --values "$VALUES" \
    --set telemetry.enabled=true \
    --set telemetry.otlpEndpoint=https://otel.example:4318 \
    --set telemetry.otlpProtocol=http-protobuf \
    --set telemetry.serviceName=my-dolos \
    --set telemetry.metrics=false \
    --set telemetry.metricsIntervalSeconds=15 >"$OUT/telemetry-custom.yaml"
cat >"$OUT/telemetry-custom.toml" <<'EOF'
[telemetry]
otlp_endpoint = "https://otel.example:4318"
otlp_protocol = "http-protobuf"
service_name = "my-dolos"
metrics = false
metrics_interval_seconds = 15
EOF
config_of "$OUT/telemetry-custom.yaml" | grep -A5 -Fx '[telemetry]' >"$OUT/telemetry-custom.got"
diff -u "$OUT/telemetry-custom.toml" "$OUT/telemetry-custom.got" || fail "custom rendered [telemetry]"

# Verbatim dolosToml ignores telemetry.enabled=true without otlpEndpoint.
helm template t "$CHART" --values "$VALUES" \
    --set telemetry.enabled=true \
    --set-string 'dolosToml=compatibility = "v2-beta.1"' >"$OUT/verbatim-ignores-telemetry.yaml" ||
    fail "verbatim dolosToml should ignore telemetry"

# R15: default pod/container hardening, tmp emptyDir volume and mounts on both
# containers, null opt-out, and serviceAccount options.
pod_header_of() {
    awk '/^    spec:$/{s=1; next} s && /^      initContainers:$/{exit} s' "$1"
}
container_section_of() {
    awk -v start="$1" -v end="$2" '$0 == start {s=1; next} s && $0 == end {exit} s' "$3"
}
volumes_section_of() {
    awk '/^      volumes:$/{s=1; next} s && /^  volumeClaimTemplates:$/{exit} s' "$1"
}
default_pod=$(pod_header_of "$OUT/default.yaml")
printf '%s\n' "$default_pod" | grep -Fxq '      automountServiceAccountToken: false' || fail "default automountServiceAccountToken"
printf '%s\n' "$default_pod" | grep -Fq 'serviceAccountName:' && fail "default render set serviceAccountName"
grep -Fxq 'kind: ServiceAccount' "$OUT/default.yaml" && fail "default render created a ServiceAccount"
printf '%s\n' "$default_pod" | awk '
    /^      securityContext:$/ { s = 1; print; next }
    s && /^        / { print; next }
    s { exit }
' >"$OUT/pod-sc.got"
cat >"$OUT/pod-sc.expected" <<'EOF'
      securityContext:
        fsGroup: 10001
        fsGroupChangePolicy: OnRootMismatch
        runAsGroup: 10001
        runAsNonRoot: true
        runAsUser: 10001
        seccompProfile:
          type: RuntimeDefault
EOF
diff -u "$OUT/pod-sc.expected" "$OUT/pod-sc.got" || fail "default podSecurityContext"

cat >"$OUT/container-sc.expected" <<'EOF'
          securityContext:
            allowPrivilegeEscalation: false
            capabilities:
              drop:
              - ALL
            readOnlyRootFilesystem: true
EOF
for cname in bootstrap dolos; do
    if [ "$cname" = bootstrap ]; then
        csec=$(container_section_of "        - name: bootstrap" "      containers:" "$OUT/default.yaml")
    else
        csec=$(container_section_of "        - name: dolos" "      volumes:" "$OUT/default.yaml")
    fi
    printf '%s\n' "$csec" | awk '
        /^          securityContext:$/ { s = 1; print; next }
        s && /^            / { print; next }
        s { exit }
    ' >"$OUT/container-sc-$cname.got"
    diff -u "$OUT/container-sc.expected" "$OUT/container-sc-$cname.got" || fail "default securityContext on $cname"
    printf '%s\n' "$csec" | grep -A2 -Fx '            - name: tmp' >"$OUT/tmp-mount-$cname.got"
    grep -Fxq '              mountPath: /tmp' "$OUT/tmp-mount-$cname.got" || fail "tmp mountPath missing on $cname"
    grep -Fq 'readOnly: true' "$OUT/tmp-mount-$cname.got" && fail "tmp mount must be writable on $cname"
done
volumes_section_of "$OUT/default.yaml" | grep -A1 -Fx '        - name: tmp' | grep -Fxq '          emptyDir: {}' ||
    fail "tmp emptyDir volume missing"

helm template t "$CHART" --values "$VALUES" \
    --set podSecurityContext=null --set securityContext=null >"$OUT/sc-null-set.yaml" ||
    fail "null securityContext opt-out via --set failed"
grep -Fq 'securityContext:' "$OUT/sc-null-set.yaml" && fail "null --set kept securityContext"

cat >"$OUT/sc-null.yaml" <<'EOF'
podSecurityContext: null
securityContext: null
EOF
helm template t "$CHART" --values "$VALUES" --values "$OUT/sc-null.yaml" >"$OUT/sc-null-file.yaml" ||
    fail "null securityContext opt-out via values file failed"
grep -Fq 'securityContext:' "$OUT/sc-null-file.yaml" && fail "null values file kept securityContext"

helm template t "$CHART" --values "$VALUES" --set serviceAccount.create=true >"$OUT/sa-default.yaml"
sa_doc=$(awk '/^---/{s=0} /^kind: ServiceAccount$/{s=1} s' "$OUT/sa-default.yaml")
test -n "$sa_doc" || fail "serviceAccount.create=true did not render a ServiceAccount"
printf '%s\n' "$sa_doc" | grep -Fxq '  name: t' || fail "default created ServiceAccount name"
printf '%s\n' "$sa_doc" | grep -Fxq 'automountServiceAccountToken: false' || fail "created ServiceAccount automountServiceAccountToken"
printf '%s\n' "$sa_doc" | grep -Fq 'annotations:' && fail "default created ServiceAccount has annotations"
pod_header_of "$OUT/sa-default.yaml" | grep -Fxq '      serviceAccountName: t' || fail "pod serviceAccountName for default SA"
pod_header_of "$OUT/sa-default.yaml" | grep -Fxq '      automountServiceAccountToken: false' || fail "pod automountServiceAccountToken with created SA"

helm template t "$CHART" --values "$VALUES" \
    --set serviceAccount.create=true \
    --set serviceAccount.name=custom-sa \
    --set 'serviceAccount.annotations.example\.org/role=arn:123' >"$OUT/sa-custom.yaml"
sa_custom=$(awk '/^---/{s=0} /^kind: ServiceAccount$/{s=1} s' "$OUT/sa-custom.yaml")
printf '%s\n' "$sa_custom" | grep -Fxq '  name: custom-sa' || fail "custom created ServiceAccount name"
printf '%s\n' "$sa_custom" | grep -Fxq '    example.org/role: arn:123' || fail "custom ServiceAccount annotation"
printf '%s\n' "$sa_custom" | grep -Fxq 'automountServiceAccountToken: false' || fail "custom created ServiceAccount automountServiceAccountToken"
pod_header_of "$OUT/sa-custom.yaml" | grep -Fxq '      serviceAccountName: custom-sa' || fail "pod serviceAccountName for custom SA"

helm template t "$CHART" --values "$VALUES" --set serviceAccount.name=existing-sa >"$OUT/sa-existing.yaml"
grep -Fxq 'kind: ServiceAccount' "$OUT/sa-existing.yaml" && fail "create=false created a ServiceAccount"
pod_header_of "$OUT/sa-existing.yaml" | grep -Fxq '      serviceAccountName: existing-sa' || fail "pod serviceAccountName for existing SA"
pod_header_of "$OUT/sa-existing.yaml" | grep -Fxq '      automountServiceAccountToken: false' || fail "pod automountServiceAccountToken with existing SA"

# R8: probes.maxLagSlots drives both the probe and [health] max_lag_slots;
# config.health renders extra keys and refuses max_lag_slots; verbatim
# dolosToml refuses a differing [health] max_lag_slots.
helm template t "$CHART" --values "$VALUES" --set probes.maxLagSlots=42 --set config.health.max_stall_seconds=900 >"$OUT/lag42.yaml"
grep -A1 -F -- '- "--max-lag-slots"' "$OUT/lag42.yaml" | grep -Fq '"42"' || fail "probe lag bound 42"
config_of "$OUT/lag42.yaml" | grep -A2 -Fx '[health]' | grep -Fxq 'max_lag_slots = 42' || fail "rendered [health] max_lag_slots 42"
config_of "$OUT/lag42.yaml" | grep -A2 -Fx '[health]' | grep -Fxq 'max_stall_seconds = 900' || fail "rendered [health] max_stall_seconds"
refuses "probes.maxLagSlots" --set config.health.max_lag_slots=100
refuses "100" --set-string 'dolosToml=[health]
max_lag_slots = 100'
refuses "600" --set-string 'dolosToml=[health]
max_lag_slots = 100'
helm template t "$CHART" --values "$VALUES" --set-string 'dolosToml=[health]
max_lag_slots = 600' >"$OUT/verbatim-health-ok.yaml" || fail "matching verbatim [health] max_lag_slots refused"
helm template t "$CHART" --values "$VALUES" --set probes.maxLagSlots=42 --set-string 'dolosToml=[health]
max_lag_slots = 42' >"$OUT/verbatim-health-42.yaml" || fail "matching verbatim [health] max_lag_slots=42 refused"

# R9: bootstrapEnv / bootstrapEnvFrom appear on the init container only, after
# extraEnv / envFrom.
cat >"$OUT/env.yaml" <<'EOF'
extraEnv:
  - name: SHARED_VAR
    value: "both"
envFrom:
  - configMapRef:
      name: shared-cm
bootstrapEnv:
  - name: DOLOS_STELAE_TOKEN
    value: "init-only"
bootstrapEnvFrom:
  - secretRef:
      name: registry-creds
EOF
helm template t "$CHART" --values "$VALUES" --values "$OUT/env.yaml" >"$OUT/env.out"
init_section=$(awk '/^        - name: bootstrap$/{s=1} /^      containers:/{s=0} s' "$OUT/env.out")
main_section=$(awk '/^        - name: dolos$/{s=1} /^      volumes:/{s=0} s' "$OUT/env.out")
printf '%s\n' "$init_section" | grep -Fq 'SHARED_VAR' || fail "SHARED_VAR missing on init container"
printf '%s\n' "$init_section" | grep -Fq 'DOLOS_STELAE_TOKEN' || fail "DOLOS_STELAE_TOKEN missing on init container"
printf '%s\n' "$init_section" | grep -Fq 'shared-cm' || fail "shared-cm missing on init container"
printf '%s\n' "$init_section" | grep -Fq 'registry-creds' || fail "registry-creds missing on init container"
shared_line=$(printf '%s\n' "$init_section" | grep -n 'SHARED_VAR' | cut -d: -f1)
boot_line=$(printf '%s\n' "$init_section" | grep -n 'DOLOS_STELAE_TOKEN' | cut -d: -f1)
test "$shared_line" -lt "$boot_line" || fail "bootstrapEnv must come after extraEnv"
printf '%s\n' "$main_section" | grep -Fq 'SHARED_VAR' || fail "SHARED_VAR missing on dolos container"
printf '%s\n' "$main_section" | grep -Fq 'shared-cm' || fail "shared-cm missing on dolos container"
printf '%s\n' "$main_section" | grep -Fq 'DOLOS_STELAE_TOKEN' && fail "bootstrapEnv leaked onto dolos container"
printf '%s\n' "$main_section" | grep -Fq 'registry-creds' && fail "bootstrapEnvFrom leaked onto dolos container"

# R13: rollout controls (podManagementPolicy, updateStrategy, PodDisruptionBudget).
helm template t "$CHART" --values "$VALUES" \
    --set podManagementPolicy=OrderedReady \
    --set updateStrategy.rollingUpdate.partition=1 >"$OUT/rollout.yaml"
grep -Fxq '  podManagementPolicy: OrderedReady' "$OUT/rollout.yaml" || fail "podManagementPolicy override"
grep -Fxq '      partition: 1' "$OUT/rollout.yaml" || fail "updateStrategy partition override"
helm template t "$CHART" --values "$VALUES" --set updateStrategy.type=OnDelete >"$OUT/ondelete.yaml"
grep -Fxq '    type: OnDelete' "$OUT/ondelete.yaml" || fail "updateStrategy OnDelete"
grep -Fq 'rollingUpdate:' "$OUT/ondelete.yaml" && fail "OnDelete should omit rollingUpdate"
helm template t "$CHART" --values "$VALUES" --set podDisruptionBudget.enabled=true >"$OUT/pdb-max.yaml"
grep -Fxq 'apiVersion: policy/v1' "$OUT/pdb-max.yaml" || fail "PDB apiVersion"
grep -Fxq 'kind: PodDisruptionBudget' "$OUT/pdb-max.yaml" || fail "PDB kind"
grep -Fxq '  maxUnavailable: 1' "$OUT/pdb-max.yaml" || fail "PDB maxUnavailable"
selector_of() {
    awk -v target="$1" '
        /^---/ { kind = ""; in_spec = 0; in_sel = 0; next }
        /^kind: / { kind = $2; next }
        kind == target && /^spec:$/ { in_spec = 1; next }
        in_spec && /^[^ ]/ { in_spec = 0; in_sel = 0 }
        in_spec && /^  selector:$/ { in_sel = 1; next }
        in_sel && /^  [^ ]/ { in_sel = 0 }
        in_sel && /^    / { print }
    ' "$2"
}
pod_labels_of() {
    awk '
        /^---/ { sts = 0; in_spec = 0; in_tpl = 0; in_meta = 0; in_lbl = 0; next }
        /^kind: / { sts = ($2 == "StatefulSet"); next }
        sts && /^spec:$/ { in_spec = 1; next }
        in_spec && /^[^ ]/ { in_spec = 0; in_tpl = 0; in_meta = 0; in_lbl = 0 }
        in_spec && /^  template:$/ { in_tpl = 1; next }
        in_tpl && /^  [^ ]/ { in_tpl = 0; in_meta = 0; in_lbl = 0 }
        in_tpl && /^    metadata:$/ { in_meta = 1; next }
        in_meta && /^    [^ ]/ { in_meta = 0; in_lbl = 0 }
        in_meta && /^      labels:$/ { in_lbl = 1; next }
        in_lbl && /^      [^ ]/ { in_lbl = 0 }
        in_lbl && /^        [^ ]/ { sub(/^        /, ""); print }
    ' "$1"
}
pdb_selector=$(selector_of PodDisruptionBudget "$OUT/pdb-max.yaml")
sts_selector=$(selector_of StatefulSet "$OUT/pdb-max.yaml")
test -n "$pdb_selector" || fail "PDB selector missing"
test "$pdb_selector" = "$sts_selector" || fail "PDB selector does not match StatefulSet selector"
printf '%s\n' "$pdb_selector" | awk '
    /^    matchLabels:$/ { in_ml = 1; next }
    in_ml && /^    [^ ]/ { in_ml = 0 }
    in_ml && /^      [^ ]/ { sub(/^      /, ""); print }
' >"$OUT/pdb-match-labels"
test -s "$OUT/pdb-match-labels" || fail "PDB selector has no matchLabels"
pod_labels_of "$OUT/pdb-max.yaml" >"$OUT/pod-labels"
while IFS= read -r label; do
    grep -Fxq -- "$label" "$OUT/pod-labels" ||
        fail "PDB selector label '$label' missing from StatefulSet pod template labels"
done <"$OUT/pdb-match-labels"
helm template t "$CHART" --values "$VALUES" \
    --set podDisruptionBudget.enabled=true \
    --set podDisruptionBudget.maxUnavailable=null \
    --set podDisruptionBudget.minAvailable=1 >"$OUT/pdb-min.yaml"
grep -Fxq '  minAvailable: 1' "$OUT/pdb-min.yaml" || fail "PDB minAvailable"
refuses "cannot both be set" --set podDisruptionBudget.enabled=true --set podDisruptionBudget.minAvailable=1
refuses "one of maxUnavailable or minAvailable is required" --set podDisruptionBudget.enabled=true --set podDisruptionBudget.maxUnavailable=null

# The ready label, with its value, joins every Service's selector, and is on
# no pod and in no StatefulSet selector.
helm template t "$CHART" --values "$VALUES" \
    --set readyLabel.key=example.org/ready --set readyLabel.value=admitted >"$OUT/ready.yaml"
selected=$(awk '
    /^kind: / { service = ($2 == "Service") }
    /^  selector:$/ { inside = service; next }
    inside && !/^    / { inside = 0 }
    inside && $0 == "    example.org/ready: \"admitted\"" { n++ }
    END { print n + 0 }
' "$OUT/ready.yaml")
test "$selected" = 4 || fail "ready label in Service selectors: $selected of 4"
grep -Fq 'example.org/ready' "$OUT/default.yaml" && fail "ready label without readyLabel.key"
test "$(grep -c 'example.org/ready' "$OUT/ready.yaml")" = 4 || fail "the ready label outside the Service selectors"

# A verbatim dolos.toml is carried as written, the init script looks for a
# restore's records under its storage.path (Dolos's relative default when
# unset), an invalid one is refused, and a config change rolls the pod.
helm template t "$CHART" --values "$VALUES" --set-string 'dolosToml=compatibility = "v2-beta.1"' >"$OUT/verbatim.yaml"
test "$(config_of "$OUT/verbatim.yaml")" = 'compatibility = "v2-beta.1"' || fail "verbatim dolos.toml"
grep -Fxq "              STORE='data'" "$OUT/verbatim.yaml" || fail "default storage.path"
helm template t "$CHART" --values "$VALUES" --set-string 'dolosToml=[storage]
path = "/srv/node"' >"$OUT/verbatim-path.yaml"
grep -Fxq "              STORE='/srv/node'" "$OUT/verbatim-path.yaml" || fail "verbatim storage.path"
grep -Fxq "              STORE='/var/data/preview/db'" "$OUT/default.yaml" || fail "rendered storage.path"
refuses "not valid TOML" --set-string 'dolosToml=compatibility ='
refuses "not valid TOML" --set-string 'dolosToml=compatibility =' --set 'cacheWarm.namespaces=null'
helm template t "$CHART" --values "$VALUES" --set config.logLevel=debug >"$OUT/debug.yaml"
sum() { grep -F 'checksum/config:' "$1"; }
test "$(sum "$OUT/default.yaml")" != "$(sum "$OUT/debug.yaml")" || fail "config change kept the checksum"
helm template t "$CHART" --values "$VALUES" --set podLabels.team=x >"$OUT/labels.yaml"
test "$(sum "$OUT/default.yaml")" = "$(sum "$OUT/labels.yaml")" || fail "a label changed the config checksum"

# The init script against a stub dolos over a scratch data dir: the restore
# and each warm run once, `sync status` every time, a failed restore leaves no
# marker, and a finished node the restore's resume refuses is kept.
mkdir -p "$OUT/bin" "$OUT/data" "$OUT/tmp" "$OUT/ro-home"
chmod 555 "$OUT/ro-home"
DATA_REAL=$(cd "$OUT/data" && pwd -P)
TMP_REAL=$(cd "$OUT/tmp" && pwd -P)

# Kernel-enforced write boundary: allow writes only inside DATA_REAL, TMP_REAL,
# and /dev/null. Fails loudly if confinement cannot be applied on this host.
PYTHON_BIN=$(command -v python3) || fail "python3 is required to verify Landlock ABI gating and write-boundary controls"
cat >"$OUT/confine.py" <<'EOF'
import ctypes
import os
import sys

SYS_LANDLOCK_CREATE_RULESET = 444
SYS_LANDLOCK_ADD_RULE = 445
SYS_LANDLOCK_RESTRICT_SELF = 446
LANDLOCK_CREATE_RULESET_VERSION = 1
LANDLOCK_RULE_PATH_BENEATH = 1
PR_SET_NO_NEW_PRIVS = 38
MIN_LANDLOCK_ABI = 3

WRITE_FILE = 1 << 1
REMOVE_DIR = 1 << 4
REMOVE_FILE = 1 << 5
MAKE_CHAR = 1 << 6
MAKE_DIR = 1 << 7
MAKE_REG = 1 << 8
MAKE_SOCK = 1 << 9
MAKE_FIFO = 1 << 10
MAKE_BLOCK = 1 << 11
MAKE_SYM = 1 << 12
REFER = 1 << 13
TRUNCATE = 1 << 14

HANDLED_DIR_RIGHTS = (
    WRITE_FILE | REMOVE_DIR | REMOVE_FILE | MAKE_CHAR | MAKE_DIR
    | MAKE_REG | MAKE_SOCK | MAKE_FIFO | MAKE_BLOCK | MAKE_SYM
    | REFER | TRUNCATE
)
ALLOWED_FILE_RIGHTS = WRITE_FILE | TRUNCATE

class RulesetAttr(ctypes.Structure):
    _fields_ = [("handled_access_fs", ctypes.c_uint64)]

class PathBeneathAttr(ctypes.Structure):
    _pack_ = 1
    _fields_ = [
        ("allowed_access", ctypes.c_uint64),
        ("parent_fd", ctypes.c_int32),
    ]

class ConfinementError(RuntimeError):
    pass

def die(msg):
    sys.stderr.write(f"landlock confinement failed: {msg}\n")
    sys.exit(99)

def required_rights_for_abi(abi, err=0):
    if abi < 1:
        detail = f"abi={abi}"
        if err:
            detail += f", errno={err}: {os.strerror(err)}"
        raise ConfinementError(
            f"Landlock unsupported ({detail}); ABI >= {MIN_LANDLOCK_ABI} (Linux >= 6.2) is required to enforce write and truncation boundaries"
        )
    if abi < MIN_LANDLOCK_ABI:
        raise ConfinementError(
            f"Landlock ABI {abi} is insufficient; ABI >= {MIN_LANDLOCK_ABI} (Linux >= 6.2) is required for file truncation enforcement (LANDLOCK_ACCESS_FS_TRUNCATE)"
        )
    return HANDLED_DIR_RIGHTS, ALLOWED_FILE_RIGHTS

def apply_landlock(
    data_dir,
    tmp_dir,
    *,
    syscall_fn=None,
    prctl_fn=None,
    get_errno_fn=None,
    open_fn=os.open,
    close_fn=os.close,
):
    if syscall_fn is None or prctl_fn is None or get_errno_fn is None:
        libc = ctypes.CDLL(None, use_errno=True)
        if syscall_fn is None:
            syscall_fn = libc.syscall
            syscall_fn.restype = ctypes.c_long
        if prctl_fn is None:
            prctl_fn = libc.prctl
            prctl_fn.argtypes = [ctypes.c_int, ctypes.c_ulong, ctypes.c_ulong, ctypes.c_ulong, ctypes.c_ulong]
            prctl_fn.restype = ctypes.c_int
        if get_errno_fn is None:
            get_errno_fn = ctypes.get_errno

    abi = syscall_fn(
        ctypes.c_long(SYS_LANDLOCK_CREATE_RULESET),
        ctypes.c_void_p(0),
        ctypes.c_size_t(0),
        ctypes.c_uint32(LANDLOCK_CREATE_RULESET_VERSION),
    )
    handled, file_rights = required_rights_for_abi(abi, get_errno_fn() if abi < 0 else 0)

    attr = RulesetAttr(handled_access_fs=handled)
    ruleset_fd = syscall_fn(
        ctypes.c_long(SYS_LANDLOCK_CREATE_RULESET),
        ctypes.byref(attr),
        ctypes.c_size_t(ctypes.sizeof(attr)),
        ctypes.c_uint32(0),
    )
    if ruleset_fd < 0:
        err = get_errno_fn()
        raise ConfinementError(f"landlock_create_ruleset failed (errno={err}: {os.strerror(err)})")

    try:
        open_flags = getattr(os, "O_PATH", 0x200000) | getattr(os, "O_CLOEXEC", 0x80000)
        for path, rights in ((data_dir, handled), (tmp_dir, handled), ("/dev/null", file_rights)):
            try:
                fd = open_fn(path, open_flags)
            except OSError as e:
                raise ConfinementError(f"open({path}) failed: {e}") from e
            try:
                rule = PathBeneathAttr(allowed_access=rights, parent_fd=fd)
                rc = syscall_fn(
                    ctypes.c_long(SYS_LANDLOCK_ADD_RULE),
                    ctypes.c_int(ruleset_fd),
                    ctypes.c_int(LANDLOCK_RULE_PATH_BENEATH),
                    ctypes.byref(rule),
                    ctypes.c_uint32(0),
                )
                if rc != 0:
                    err = get_errno_fn()
                    raise ConfinementError(f"landlock_add_rule({path}) failed (errno={err}: {os.strerror(err)})")
            finally:
                close_fn(fd)

        if prctl_fn(PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0) != 0:
            err = get_errno_fn()
            raise ConfinementError(f"prctl(PR_SET_NO_NEW_PRIVS) failed (errno={err}: {os.strerror(err)})")

        rc = syscall_fn(
            ctypes.c_long(SYS_LANDLOCK_RESTRICT_SELF),
            ctypes.c_int(ruleset_fd),
            ctypes.c_uint32(0),
        )
        if rc != 0:
            err = get_errno_fn()
            raise ConfinementError(f"landlock_restrict_self failed (errno={err}: {os.strerror(err)})")
    finally:
        close_fn(ruleset_fd)

def main():
    if len(sys.argv) < 5 or sys.argv[3] != "--":
        die("usage: confine.py <data_dir> <tmp_dir> -- <cmd> [args...]")
    data_dir, tmp_dir = sys.argv[1], sys.argv[2]
    cmd = sys.argv[4:]
    try:
        apply_landlock(data_dir, tmp_dir)
    except ConfinementError as e:
        die(str(e))
    os.execv(cmd[0], cmd)

if __name__ == "__main__":
    main()
EOF
python3 -B - "$OUT" <<'EOF' || fail "Landlock helper ABI-gate self-test failed"
import ctypes
import errno
import io
import os
import sys

sys.path.insert(0, sys.argv[1])
import confine

# Insufficient ABIs must fail closed before creating a ruleset, opening paths,
# setting NO_NEW_PRIVS, or calling restrict_self.
for abi, err, expected in (
    (-1, errno.ENOSYS, ("Landlock unsupported", "ABI >= 3")),
    (0, 0, ("Landlock unsupported", "ABI >= 3")),
    (1, 0, ("Landlock ABI 1 is insufficient", "ABI >= 3", "LANDLOCK_ACCESS_FS_TRUNCATE")),
    (2, 0, ("Landlock ABI 2 is insufficient", "ABI >= 3", "LANDLOCK_ACCESS_FS_TRUNCATE")),
):
    calls = []

    def fake_syscall(nr, *args, _abi=abi):
        calls.append(nr.value)
        if len(calls) != 1 or nr.value != confine.SYS_LANDLOCK_CREATE_RULESET:
            raise AssertionError(f"unexpected syscall after ABI check: {nr.value}")
        return _abi

    def fail_if_called(name):
        def inner(*args, **kwargs):
            raise AssertionError(f"{name} must not be called for ABI {abi}")
        return inner

    try:
        confine.apply_landlock(
            "/fake/data",
            "/fake/tmp",
            syscall_fn=fake_syscall,
            prctl_fn=fail_if_called("prctl"),
            get_errno_fn=lambda _err=err: _err,
            open_fn=fail_if_called("open"),
            close_fn=fail_if_called("close"),
        )
    except confine.ConfinementError as exc:
        msg = str(exc)
        for part in expected:
            assert part in msg, f"ABI {abi}: missing {part!r} in {msg!r}"
    else:
        raise AssertionError(f"ABI {abi} was unexpectedly accepted")

    assert calls == [confine.SYS_LANDLOCK_CREATE_RULESET], f"ABI {abi}: unexpected syscalls {calls}"

# Sufficient ABIs (>= 3) must create a ruleset requiring REFER and TRUNCATE,
# allow only WRITE_FILE | TRUNCATE on /dev/null, restrict self, and close fds.
for abi in (3, 4, 5):
    events = []
    opened_fds = []
    closed_fds = []
    fd_to_path = {}
    next_fd = [100]

    def fake_open(path, flags):
        fd = next_fd[0]
        next_fd[0] += 1
        opened_fds.append(fd)
        fd_to_path[fd] = path
        events.append(("open", path, fd))
        return fd

    def fake_close(fd):
        closed_fds.append(fd)
        events.append(("close", fd))

    def fake_prctl(*args):
        events.append(("prctl",) + args)
        return 0

    def fake_syscall(nr, *args, _abi=abi):
        if nr.value == confine.SYS_LANDLOCK_CREATE_RULESET and args[2].value == confine.LANDLOCK_CREATE_RULESET_VERSION:
            events.append(("version",))
            return _abi
        if nr.value == confine.SYS_LANDLOCK_CREATE_RULESET and args[2].value == 0:
            handled = args[0]._obj.handled_access_fs
            assert handled == confine.HANDLED_DIR_RIGHTS, f"ABI {abi}: wrong handled rights {handled:#x}"
            assert handled & confine.REFER, f"ABI {abi}: REFER missing"
            assert handled & confine.TRUNCATE, f"ABI {abi}: TRUNCATE missing"
            assert args[1].value == ctypes.sizeof(confine.RulesetAttr), f"ABI {abi}: wrong RulesetAttr size"
            opened_fds.append(77)
            events.append(("create", handled))
            return 77
        if nr.value == confine.SYS_LANDLOCK_ADD_RULE:
            assert args[0].value == 77
            assert args[1].value == confine.LANDLOCK_RULE_PATH_BENEATH
            rule = args[2]._obj
            events.append(("add_rule", fd_to_path[rule.parent_fd], rule.allowed_access))
            return 0
        if nr.value == confine.SYS_LANDLOCK_RESTRICT_SELF:
            assert args[0].value == 77
            events.append(("restrict", args[0].value))
            return 0
        raise AssertionError(f"ABI {abi}: unexpected syscall {nr.value}")

    confine.apply_landlock(
        "/fake/data",
        "/fake/tmp",
        syscall_fn=fake_syscall,
        prctl_fn=fake_prctl,
        get_errno_fn=lambda: 0,
        open_fn=fake_open,
        close_fn=fake_close,
    )
    order = [e[0] for e in events]
    assert order == [
        "version",
        "create",
        "open", "add_rule", "close",
        "open", "add_rule", "close",
        "open", "add_rule", "close",
        "prctl",
        "restrict",
        "close",
    ], f"ABI {abi}: unexpected event order {order}"
    rules = [(e[1], e[2]) for e in events if e[0] == "add_rule"]
    assert rules == [
        ("/fake/data", confine.HANDLED_DIR_RIGHTS),
        ("/fake/tmp", confine.HANDLED_DIR_RIGHTS),
        ("/dev/null", confine.WRITE_FILE | confine.TRUNCATE),
    ], f"ABI {abi}: unexpected rules {rules}"
    prctl_evt = next(e for e in events if e[0] == "prctl")
    assert prctl_evt == ("prctl", confine.PR_SET_NO_NEW_PRIVS, 1, 0, 0, 0), f"ABI {abi}: wrong prctl {prctl_evt}"
    assert sorted(closed_fds) == sorted(opened_fds), f"ABI {abi}: unclosed fds {opened_fds} vs {closed_fds}"

# CLI entrypoint must exit 99 and never exec when Landlock ABI is insufficient.
orig_argv = sys.argv
orig_stderr = sys.stderr
orig_apply = confine.apply_landlock
orig_execv = os.execv
buf = io.StringIO()
try:
    sys.argv = ["confine.py", "/fake/data", "/fake/tmp", "--", "/bin/true"]
    sys.stderr = buf
    confine.apply_landlock = lambda data_dir, tmp_dir: confine.required_rights_for_abi(2)

    def no_exec(*args):
        raise AssertionError("os.execv must not run when confinement fails")

    os.execv = no_exec
    try:
        confine.main()
    except SystemExit as exc:
        assert exc.code == 99, f"expected exit 99, got {exc.code}"
    else:
        raise AssertionError("confine.main() did not exit on insufficient ABI")
finally:
    sys.argv = orig_argv
    sys.stderr = orig_stderr
    confine.apply_landlock = orig_apply
    os.execv = orig_execv

assert "landlock confinement failed: Landlock ABI 2 is insufficient" in buf.getvalue(), buf.getvalue()
EOF

case "$(uname -s)" in
Darwin)
    command -v sandbox-exec >/dev/null 2>&1 || fail "sandbox-exec is required on macOS to enforce init write boundary"
    data_sb=$(printf '%s' "$DATA_REAL" | sed 's/\\/\\\\/g; s/"/\\"/g')
    tmp_sb=$(printf '%s' "$TMP_REAL" | sed 's/\\/\\\\/g; s/"/\\"/g')
    cat >"$OUT/sandbox.sb" <<EOF
(version 1)
(allow default)
(deny file-write*)
(allow file-write*
  (subpath "$data_sb")
  (subpath "$tmp_sb")
  (literal "/dev/null"))
EOF
    if ! sandbox-exec -f "$OUT/sandbox.sb" /bin/sh -c 'exit 0' 2>"$OUT/confine-probe.err"; then
        fail "sandbox-exec cannot enforce init write boundary (nested macOS sandbox?): $(cat "$OUT/confine-probe.err")"
    fi
    confine_exec() {
        sandbox-exec -f "$OUT/sandbox.sb" "$@"
    }
    ;;
Linux)
    if ! python3 -B "$OUT/confine.py" "$DATA_REAL" "$TMP_REAL" -- /bin/sh -c 'exit 0' 2>"$OUT/confine-probe.err"; then
        fail "Landlock cannot enforce init write boundary: $(cat "$OUT/confine-probe.err")"
    fi
    confine_exec() {
        python3 -B "$OUT/confine.py" "$DATA_REAL" "$TMP_REAL" -- "$@"
    }
    ;;
*)
    fail "unsupported OS for init write confinement: $(uname -s)"
    ;;
esac

# init_of <render> <script>: the init script, pointed at the scratch data dir.
init_of() {
    awk '
        /^        - name: bootstrap$/ { inside = 1 }
        inside && /^            - \|$/ { body = 1; next }
        body && /^          [a-zA-Z]/ { exit }
        body { sub(/^              /, ""); print }
    ' "$1" | sed "s#/var/data#$DATA_REAL#g" >"$2"
    grep -Fq 'bootstrap stelae' "$2" || fail "could not extract the init script from $1"
}
init_of "$OUT/example.yaml" "$OUT/init.local.sh"
cat >"$OUT/bin/dolos" <<'EOF'
#!/bin/sh
set -e
shift 2
printf '%s\n' "$*" >&3
case "$(pwd -P)" in
"$STUB_DATA") ;;
*) echo "stub ran in unexpected dir: $(pwd -P) (expected $STUB_DATA)" >&2; exit 98 ;;
esac
probe="$TMPDIR/.dolos-stub-probe.$$"
: >"$probe"
rm -f "$probe"
if touch "$HOME/.dolos-stub-probe.$$" 2>/dev/null; then
    echo "stub wrote into HOME ($HOME)" >&2
    exit 97
fi
case "$*" in
"bootstrap stelae --continue "*) exit "${STUB_CONTINUE_EXIT:-0}" ;;
"bootstrap --skip-if-data stelae "*) exit "${STUB_SKIP_EXIT:-0}" ;;
"cache warm --namespace pool-offchain "*|"cache warm --namespace drep-offchain "*|"cache warm --namespace proposal-offchain "*)
    exit "${STUB_EACH_START_EXIT:-0}" ;;
"sync recover") exit "${STUB_RECOVER_EXIT:-0}" ;;
"sync status") exit 1 ;;
esac
EOF
chmod +x "$OUT/bin/dolos"
# exec_confined <exit of --continue> <exit of --skip-if-data> <exit of sync recover> [exit of eachStart warm]
exec_confined() {
    : >"$OUT/calls"
    : >"$OUT/init.log"
    : >"$OUT/init.err"
    (
        cd "$DATA_REAL"
        export HOME="$OUT/ro-home"
        export TMPDIR="$TMP_REAL"
        export STUB_DATA="$DATA_REAL"
        export STUB_CONTINUE_EXIT="$1"
        export STUB_SKIP_EXIT="$2"
        export STUB_RECOVER_EXIT="$3"
        export STUB_EACH_START_EXIT="${4:-0}"
        export PATH="${STUB_BIN_PREFIX:+${STUB_BIN_PREFIX}:}$OUT/bin:$PATH"
        confine_exec /bin/sh -ec "$(cat "${INIT:-$OUT/init.local.sh}")"
    ) >"$OUT/init.log" 2>"$OUT/init.err" 3>"$OUT/calls"
}
# run_init <exit of --continue> <exit of --skip-if-data> <exit of sync recover> [exit of eachStart warm]
run_init() {
    rc=0
    exec_confined "$@" || rc=$?
    if [ -s "$OUT/init.err" ]; then
        fail "init or stub produced unexpected stderr: $(cat "$OUT/init.err")"
    fi
    test -z "$(ls -A "$OUT/ro-home")" || fail "init wrote into read-only HOME"
    return "$rc"
}
restored="$DATA_REAL/mainnet/.stele-restored"

# A restore that neither resumes nor holds a node, and a node whose WAL
# recovery refuses: no marker, and nothing warmed.
run_init 1 1 0 && fail "init passed a failed restore"
test -e "$restored" && fail "a failed restore left its marker"
run_init 1 0 1 && fail "init passed a failed WAL recovery"
test -e "$restored" && fail "a failed WAL recovery left the restore's marker"
grep -Fq 'cache warm' "$OUT/calls" && fail "warmed after a failed restore"

run_init 0 1 1
cat >"$OUT/first" <<'EOF'
bootstrap stelae --continue --point latest
cache warm --namespace totals --scan
cache warm --namespace assets --scan
sync status
EOF
diff -u "$OUT/first" "$OUT/calls" || fail "first init run"

run_init 1 1 1
echo "sync status" >"$OUT/second"
diff -u "$OUT/second" "$OUT/calls" || fail "second init run repeated a step"

# A restore that finished before its marker: --continue refuses it, the
# fallback keeps the node and recovers its WAL, and the warms follow.
rm -f "$DATA_REAL/mainnet/".stele-restored "$DATA_REAL/mainnet/".cache-warmed-*
run_init 1 0 0
cat >"$OUT/finished" <<'EOF'
bootstrap stelae --continue --point latest
bootstrap --skip-if-data stelae --point latest
sync recover
cache warm --namespace totals --scan
cache warm --namespace assets --scan
sync status
EOF
diff -u "$OUT/finished" "$OUT/calls" || fail "init over a finished node without its marker"
test -e "$restored" || fail "the kept node got no marker"

# A restore that stopped part-way leaves its records: a failed --continue over
# them stops the run, never reaching --skip-if-data and its advice to --force.
store="$DATA_REAL/mainnet/db"
echo "bootstrap stelae --continue --point latest" >"$OUT/partial"
for record in .snapshot-restore-source.json .snapshot-restore.json; do
    rm -f "$restored" "$OUT/data/mainnet/".cache-warmed-*
    mkdir -p "$store"
    : >"$store/$record"
    run_init 1 0 0 && fail "init passed a failed resume over $record"
    diff -u "$OUT/partial" "$OUT/calls" || fail "init over $record went past the resume"
    test -e "$restored" && fail "a failed resume over $record left its marker"
    grep -Fq 'the next start resumes it' "$OUT/init.log" || fail "no resume note over $record"
    rm -f "$store/$record"
done

# Values reach the init shell as single words, expanded by nothing.
source="oci://r.example/it's\$(echo x)\`echo y\`"
helm template t "$CHART" --values "$EXAMPLE" --set "stele.source=$source" >"$OUT/source.yaml"
init_of "$OUT/source.yaml" "$OUT/source.sh"
rm -f "$restored" "$OUT/data/mainnet/".cache-warmed-*
INIT="$OUT/source.sh" run_init 0 0 0
test "$(head -n 1 "$OUT/calls")" = "bootstrap stelae --continue --source $source --point latest" ||
    fail "stele.source reached the shell altered: $(head -n 1 "$OUT/calls")"

# cacheWarm.eachStart: rendered verbatim after the last .cache-warmed- block
# and before sync status with no marker, runs on every start, and its failures
# are logged without stopping the init container.
helm template t "$CHART" --values "$VALUES" \
    --set 'cacheWarm.eachStart={pool-offchain,drep-offchain,proposal-offchain}' >"$OUT/each-start.yaml"
init_of "$OUT/each-start.yaml" "$OUT/each-start.local.sh"
awk '
    /\.cache-warmed-/ { last = NR }
    { lines[NR] = $0 }
    /sync status/ { end = NR; exit }
    END {
        if (!last || !end || last >= end) exit 1
        for (i = last; i < end; i++) {
            if (lines[i] ~ /^fi$/) start = i + 1
        }
        if (!start || start >= end) exit 1
        for (i = start; i < end; i++) print lines[i]
    }
' "$OUT/each-start.local.sh" >"$OUT/each-start-section.sh" || fail "could not slice eachStart section"
cat >"$OUT/each-start-expected.sh" <<'EOF'
dolos -c "$CONFIG" cache warm --namespace pool-offchain --scan \
  || echo "warm of pool-offchain from the anchors archive failed (exit $?); the cell starts without it and tries at its next start"
dolos -c "$CONFIG" cache warm --namespace drep-offchain --scan \
  || echo "warm of drep-offchain from the anchors archive failed (exit $?); the cell starts without it and tries at its next start"
dolos -c "$CONFIG" cache warm --namespace proposal-offchain --scan \
  || echo "warm of proposal-offchain from the anchors archive failed (exit $?); the cell starts without it and tries at its next start"
EOF
diff -u "$OUT/each-start-expected.sh" "$OUT/each-start-section.sh" || fail "eachStart rendered commands"
for ns in pool-offchain drep-offchain proposal-offchain; do
    grep -Fq ".cache-warmed-$ns" "$OUT/each-start.yaml" && fail "eachStart created marker for $ns"
done

rm -rf "$DATA_REAL/preview"
INIT="$OUT/each-start.local.sh" run_init 0 1 1 0
cat >"$OUT/each-start-first" <<'EOF'
bootstrap stelae --continue --point latest
cache warm --namespace totals --scan
cache warm --namespace assets --scan
cache warm --namespace pool-offchain --scan
cache warm --namespace drep-offchain --scan
cache warm --namespace proposal-offchain --scan
sync status
EOF
diff -u "$OUT/each-start-first" "$OUT/calls" || fail "first init run with eachStart"

INIT="$OUT/each-start.local.sh" run_init 1 1 1 0
cat >"$OUT/each-start-second" <<'EOF'
cache warm --namespace pool-offchain --scan
cache warm --namespace drep-offchain --scan
cache warm --namespace proposal-offchain --scan
sync status
EOF
diff -u "$OUT/each-start-second" "$OUT/calls" || fail "second init run with eachStart"

INIT="$OUT/each-start.local.sh" run_init 1 1 1 42
diff -u "$OUT/each-start-second" "$OUT/calls" || fail "failed eachStart warms did not reach sync status"
for ns in pool-offchain drep-offchain proposal-offchain; do
    grep -Fxq "warm of $ns from the anchors archive failed (exit 42); the cell starts without it and tries at its next start" "$OUT/init.log" ||
        fail "missing failure warning for $ns"
done

# Negative controls: kernel confinement must reject forbidden writes across
# pre-existing files (outside and inside OUT), the call-log path itself,
# transient files, silenced appends, and direct writes from the init script.
# Clear INIT/STUB_BIN_PREFIX since POSIX sh persists prefix assignments on functions.
unset INIT STUB_BIN_PREFIX
mkdir -p "$OUT/neg-bin"
rm -f "$restored" "$DATA_REAL/mainnet/".cache-warmed-*
printf 'unchanged\n' >"$OUTSIDE/existing"
printf 'unchanged\n' >"$OUT/existing"

write_neg_stub() {
    cat >"$OUT/neg-bin/dolos"
    chmod +x "$OUT/neg-bin/dolos"
}

# 1. Pre-existing file outside OUT.
write_neg_stub <<EOF
#!/bin/sh
set -e
printf 'forbidden' >>'$OUTSIDE/existing'
exec '$OUT/bin/dolos' "\$@"
EOF
STUB_BIN_PREFIX="$OUT/neg-bin" exec_confined 0 1 1 && fail "negative control 1: write to existing file outside OUT succeeded"
test -s "$OUT/init.err" || fail "negative control 1: expected stderr on denied write"
test "$(cat "$OUTSIDE/existing")" = "unchanged" || fail "negative control 1: outside sentinel was modified"

# 2. Pre-existing file inside OUT (outside data and tmp).
write_neg_stub <<EOF
#!/bin/sh
set -e
printf 'forbidden' >>'$OUT/existing'
exec '$OUT/bin/dolos' "\$@"
EOF
STUB_BIN_PREFIX="$OUT/neg-bin" exec_confined 0 1 1 && fail "negative control 2: write to existing file inside OUT succeeded"
test -s "$OUT/init.err" || fail "negative control 2: expected stderr on denied write"
test "$(cat "$OUT/existing")" = "unchanged" || fail "negative control 2: inside sentinel was modified"

# 3. Call-log file opened by pathname (fd 3 logging must not weaken confinement).
write_neg_stub <<EOF
#!/bin/sh
set -e
printf 'bypass' >>'$OUT/calls'
exec '$OUT/bin/dolos' "\$@"
EOF
STUB_BIN_PREFIX="$OUT/neg-bin" exec_confined 0 1 1 && fail "negative control 3: write to call-log pathname succeeded"
test -s "$OUT/init.err" || fail "negative control 3: expected stderr on denied call-log write"
test ! -s "$OUT/calls" || fail "negative control 3: call-log file was written by pathname"

# 4. Transient file created and removed outside OUT.
write_neg_stub <<EOF
#!/bin/sh
set -e
: >'$OUTSIDE/transient'
rm -f '$OUTSIDE/transient'
exec '$OUT/bin/dolos' "\$@"
EOF
STUB_BIN_PREFIX="$OUT/neg-bin" exec_confined 0 1 1 && fail "negative control 4: transient write outside OUT succeeded"
test -s "$OUT/init.err" || fail "negative control 4: expected stderr on denied transient write"
test ! -e "$OUTSIDE/transient" || fail "negative control 4: transient file was created outside OUT"

# 5. Silenced write outside OUT must still leave the target untouched.
rm -f "$restored" "$DATA_REAL/mainnet/".cache-warmed-*
write_neg_stub <<EOF
#!/bin/sh
set -e
{ printf 'forbidden' >>'$OUTSIDE/existing'; } 2>/dev/null || true
exec '$OUT/bin/dolos' "\$@"
EOF
STUB_BIN_PREFIX="$OUT/neg-bin" run_init 0 1 1
test "$(cat "$OUTSIDE/existing")" = "unchanged" || fail "negative control 5: silenced write modified outside sentinel"

# 6. Direct write outside OUT from the init script itself.
cat >"$OUT/neg-init.sh" <<EOF
printf 'forbidden' >>'$OUTSIDE/existing'
EOF
INIT="$OUT/neg-init.sh" exec_confined 0 1 1 && fail "negative control 6: init script write outside OUT succeeded"
test -s "$OUT/init.err" || fail "negative control 6: expected stderr on denied init write"
test "$(cat "$OUTSIDE/existing")" = "unchanged" || fail "negative control 6: outside sentinel was modified by init script"

# Positive control: truncate(2) inside TMPDIR remains allowed.
printf 'ok\n' >"$TMP_REAL/.truncate-ok"
confine_exec "$PYTHON_BIN" -B -c 'import os, sys; os.truncate(sys.argv[1], 0)' "$TMP_REAL/.truncate-ok" ||
    fail "positive control: truncate inside TMPDIR failed"
test ! -s "$TMP_REAL/.truncate-ok" || fail "positive control: file inside TMPDIR was not truncated"
rm -f "$TMP_REAL/.truncate-ok"

# 7. truncate(2) on an existing file outside OUT must be rejected.
unset INIT
rm -f "$restored" "$DATA_REAL/mainnet/".cache-warmed-*
write_neg_stub <<EOF
#!/bin/sh
set -e
'$PYTHON_BIN' -B -c 'import os, sys; os.truncate(sys.argv[1], 0)' '$OUTSIDE/existing'
exec '$OUT/bin/dolos' "\$@"
EOF
STUB_BIN_PREFIX="$OUT/neg-bin" exec_confined 0 1 1 && fail "negative control 7: truncate outside OUT succeeded"
grep -Fq 'PermissionError' "$OUT/init.err" || fail "negative control 7: expected PermissionError on denied truncate: $(cat "$OUT/init.err")"
test "$(cat "$OUTSIDE/existing")" = "unchanged" || fail "negative control 7: outside sentinel was modified by truncate"

echo "dolos chart: all checks passed"
