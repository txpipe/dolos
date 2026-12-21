#!/bin/sh
# Checks for the dolos chart: lint, the schema's and templates' refusals,
# bootstrap rendering and init container contract, the render of
# values.example.yaml against its golden, and optional `dolos config check`
# on rendered configs when `dolos` is on PATH.
# UPDATE_GOLDEN=1 rewrites the golden instead of comparing with it.
set -eu

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
CHART="$ROOT/chart"
VALUES="$ROOT/tests/values.yaml"
EXAMPLE="$CHART/values.example.yaml"
GOLDEN="$ROOT/tests/values.example.golden.yaml"
OUT=$(mktemp -d "${TMPDIR:-/tmp}/dolos-chart.XXXXXX")
[ -n "${KEEP_OUT:-}" ] || trap 'rm -rf "$OUT"' EXIT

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

pod_header_of() {
    awk '/^    spec:$/{s=1; next} s && /^      (initContainers|containers):$/{exit} s' "$1"
}
container_section_of() {
    awk -v start="$1" -v end="$2" '$0 == start {s=1; next} s && $0 == end {exit} s' "$3"
}
assert_bootstrap_init() {
    _label=$1
    _file=$2
    grep -Fxq '      initContainers:' "$_file" || fail "$_label should render initContainers"
    _init=$(container_section_of "        - name: bootstrap" "      containers:" "$_file")
    test -n "$_init" || fail "$_label missing bootstrap init container"
    printf '%s\n' "$_init" | grep -Fxq '          command: [dolos]' || fail "$_label init container command must be [dolos]"
    printf '%s\n' "$_init" | grep -Fxq '          args: [-c, /etc/config/dolos.toml, bootstrap]' || fail "$_label init container args"
}
volumes_section_of() {
    awk '/^      volumes:$/{s=1; next} s && /^  volumeClaimTemplates:$/{exit} s' "$1"
}

# Extract a TOML table header and its key/value lines up to the next blank line or table.
toml_table_of() {
    awk -v hdr="$1" '
        $0 == hdr { f = 1; print; next }
        f && ($0 == "" || /^\[/) { exit }
        f { print }
    ' "$2"
}

helm lint "$CHART" --values "$VALUES"
helm lint "$CHART" --values "$EXAMPLE"

# Chart.yaml keeps version 0.2.0 and no appVersion.
grep -Fxq 'version: 0.2.0' "$CHART/Chart.yaml" || fail "Chart.yaml version must stay 0.2.0"
grep -Fq 'appVersion:' "$CHART/Chart.yaml" && fail "Chart.yaml must not declare appVersion"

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
refuses "snapshot" --set snapshot.source=https://example.org
refuses "snapshot" --set snapshot.point=tip
refuses "snapshot" --set snapshot.foo=bar
refuses "cacheWarm" --set 'cacheWarm.oncePerVolume={unknown}'
refuses "cacheWarm" --set 'cacheWarm.oncePerVolume={bad name}'
refuses "cacheWarm" --set 'cacheWarm.everyStart={unknown}'
refuses "cacheWarm" --set 'cacheWarm.everyStart={bad name}'
refuses "cacheWarm" --set 'cacheWarm.oncePerVolume={totals,totals}'
refuses "cacheWarm" --set 'cacheWarm.everyStart={pool-offchain,pool-offchain}'
refuses "cacheWarm" --set cacheWarm.anchorsSource=oci://example.org/anchors
refuses "cacheWarm" --set cacheWarm.onceOnError=warn
refuses "cacheWarm" --set cacheWarm.everyStartOnError=fail
refuses "cacheWarm" --set 'cacheWarm.oncePerVolume={totals}' --set 'cacheWarm.everyStart={totals}'
refuses "/serve/minibf/settings" --set serve.minibf.settings.listen_address=x
refuses "className" --set persistence.className=fast

# R16: removed 0.1.0/legacy keys refused with messages naming their replacements.
refuses "stele.* is now snapshot.*" --set stele.source=oci://example.org/a
refuses "cacheWarm.namespaces is now cacheWarm.oncePerVolume" --set 'cacheWarm.namespaces={totals}'
refuses "cacheWarm.eachStart is now cacheWarm.everyStart" --set 'cacheWarm.eachStart={pool-offchain}'
refuses "snapshot.readAhead" --set snapshot.readAhead=32
refuses "[bootstrap.stelae]" --set snapshot.readAhead=32
refuses "services.<api> is now serve.<api>.service, and services.type / services.annotations are now service.type / service.annotations" \
    --set services.grpc.enabled=false
refuses "services.<api> is now serve.<api>.service, and services.type / services.annotations are now service.type / service.annotations" \
    --set services.type=NodePort

# R2: grep finds "stele" only in values.schema.json and templates/_helpers.tpl (R16).
grep -rni "stele" "$CHART" >"$OUT/stele-hits.txt" || true
test -s "$OUT/stele-hits.txt" || fail "expected R16 refusal for stele in chart"
unexpected_stele=$(grep -v -E "^${CHART}/(values\.schema\.json|templates/_helpers\.tpl):" "$OUT/stele-hits.txt" || true)
test -z "$unexpected_stele" || fail "unexpected 'stele' occurrences in chart:
$unexpected_stele"

# A tag alone, and a tag with a digest.
helm template t "$CHART" --values "$VALUES" --set image.digest= --set image.tag=v2.0.0 >"$OUT/tag.yaml"
grep -Fxq '          image: ghcr.io/txpipe/dolos:v2.0.0' "$OUT/tag.yaml" || fail "tag-only image"
grep -Fq 'image: ghcr.io/txpipe/dolos:sha-470e9e7@sha256:bd8100047498211bb49d90be14a36af22e3a61cadc946fcf8dfe6477db48c8b5' "$OUT/example.yaml" || fail "tag and digest image"

# Defaults: [bootstrap.stelae] with defaults omitted, [bootstrap.cache] once only,
# direct `dolos bootstrap` init container (no shell, no markers, no sync status),
# 600-slot bound off mainnet, headless + 4 API Services, no PDB.
helm template t "$CHART" --values "$VALUES" >"$OUT/default.yaml"
config_of "$OUT/default.yaml" >"$OUT/default.toml"
config_of "$OUT/example.yaml" >"$OUT/example.toml"

printf '%s\n' '[bootstrap.stelae]' >"$OUT/default-stelae.expected"
toml_table_of '[bootstrap.stelae]' "$OUT/default.toml" >"$OUT/default-stelae.got"
diff -u "$OUT/default-stelae.expected" "$OUT/default-stelae.got" || fail "default [bootstrap.stelae] should omit default keys"

cat >"$OUT/default-cache.expected" <<'EOF'
[bootstrap.cache]
once = ["totals", "assets"]
EOF
toml_table_of '[bootstrap.cache]' "$OUT/default.toml" >"$OUT/default-cache.got"
diff -u "$OUT/default-cache.expected" "$OUT/default-cache.got" || fail "default [bootstrap.cache]"

# Init container contract: no shell, no marker files, no trailing sync status.
init_default=$(container_section_of "        - name: bootstrap" "      containers:" "$OUT/default.yaml")
printf '%s\n' "$init_default" | grep -Fxq '          command: [dolos]' || fail "init container command must be [dolos]"
printf '%s\n' "$init_default" | grep -Fxq '          args: [-c, /etc/config/dolos.toml, bootstrap]' || fail "init container args"
printf '%s\n' "$init_default" | grep -Fxq '          workingDir: /var/data' || fail "init container workingDir"
for forbidden in "/bin/sh" "command: [sh" ".stele-restored" ".cache-warmed-" "sync status"; do
    grep -Fq -- "$forbidden" "$OUT/default.yaml" && fail "default render contains forbidden init artifact: $forbidden"
    grep -Fq -- "$forbidden" "$OUT/example.yaml" && fail "example render contains forbidden init artifact: $forbidden"
done

# R1: full custom snapshot.* rendered into [bootstrap.stelae], file:// accepted,
# and snapshot.existingSecret mounted on init container only.
helm template t "$CHART" --values "$VALUES" \
    --set snapshot.source=oci://mirror.internal/cardano/preview \
    --set snapshot.point=epoch-540 \
    --set snapshot.insecure=true \
    --set snapshot.scratchDir=/var/data/scratch \
    --set snapshot.skipSpaceCheck=true \
    --set snapshot.existingSecret=stelae-creds \
    --set 'envFrom[0].configMapRef.name=shared-cm' \
    --set 'bootstrapEnvFrom[0].secretRef.name=extra-creds' >"$OUT/snapshot-full.yaml"
config_of "$OUT/snapshot-full.yaml" >"$OUT/snapshot-full.toml"
cat >"$OUT/snapshot-full.expected" <<'EOF'
[bootstrap.stelae]
source = "oci://mirror.internal/cardano/preview"
point = "epoch-540"
insecure = true
scratch_dir = "/var/data/scratch"
skip_space_check = true
EOF
toml_table_of '[bootstrap.stelae]' "$OUT/snapshot-full.toml" >"$OUT/snapshot-full.got"
diff -u "$OUT/snapshot-full.expected" "$OUT/snapshot-full.got" || fail "full [bootstrap.stelae]"
grep -Fq 'existingSecret' "$OUT/snapshot-full.toml" && fail "snapshot.existingSecret leaked into dolos.toml"
init_secret=$(container_section_of "        - name: bootstrap" "      containers:" "$OUT/snapshot-full.yaml")
main_secret=$(container_section_of "        - name: dolos" "      volumes:" "$OUT/snapshot-full.yaml")
printf '%s\n' "$init_secret" | grep -Fq 'name: stelae-creds' || fail "snapshot.existingSecret missing from init container envFrom"
printf '%s\n' "$init_secret" | grep -Fq 'name: shared-cm' || fail "envFrom missing from init container"
printf '%s\n' "$init_secret" | grep -Fq 'name: extra-creds' || fail "bootstrapEnvFrom missing from init container"
printf '%s\n' "$main_secret" | grep -Fq 'stelae-creds' && fail "snapshot.existingSecret leaked onto dolos container"

helm template t "$CHART" --values "$VALUES" \
    --set snapshot.source=file:///var/data/snapshots/preview >"$OUT/snapshot-file.yaml"
config_of "$OUT/snapshot-file.yaml" | grep -Fxq 'source = "file:///var/data/snapshots/preview"' ||
    fail "file:// snapshot.source not rendered"

# R4: both warm lists, isolated snapshot-only / oncePerVolume-only / everyStart-only
# activation, disabled init, and rolling history with off-chain everyStart (R5 moved to Dolos).
helm template t "$CHART" --values "$VALUES" \
    --set 'cacheWarm.oncePerVolume={totals,assets}' \
    --set 'cacheWarm.everyStart={pool-offchain,drep-offchain,proposal-offchain}' >"$OUT/warm-both.yaml"
config_of "$OUT/warm-both.yaml" >"$OUT/warm-both.toml"
cat >"$OUT/warm-both.expected" <<'EOF'
[bootstrap.cache]
once = ["totals", "assets"]
every_start = ["pool-offchain", "drep-offchain", "proposal-offchain"]
EOF
toml_table_of '[bootstrap.cache]' "$OUT/warm-both.toml" >"$OUT/warm-both.got"
diff -u "$OUT/warm-both.expected" "$OUT/warm-both.got" || fail "both warm lists in [bootstrap.cache]"

helm template t "$CHART" --values "$VALUES" \
    --set snapshot.enabled=true \
    --set-json 'cacheWarm.oncePerVolume=[]' \
    --set-json 'cacheWarm.everyStart=[]' >"$OUT/snapshot-only.yaml"
config_of "$OUT/snapshot-only.yaml" >"$OUT/snapshot-only.toml"
printf '%s\n' '[bootstrap.stelae]' >"$OUT/snapshot-only.expected"
toml_table_of '[bootstrap.stelae]' "$OUT/snapshot-only.toml" >"$OUT/snapshot-only.got"
diff -u "$OUT/snapshot-only.expected" "$OUT/snapshot-only.got" || fail "snapshot-only [bootstrap.stelae]"
grep -Fq '[bootstrap.cache]' "$OUT/snapshot-only.toml" && fail "snapshot-only rendered [bootstrap.cache]"
assert_bootstrap_init "snapshot-only" "$OUT/snapshot-only.yaml"

helm template t "$CHART" --values "$VALUES" \
    --set snapshot.enabled=false \
    --set 'cacheWarm.oncePerVolume={totals}' \
    --set-json 'cacheWarm.everyStart=[]' >"$OUT/warm-once-only.yaml"
config_of "$OUT/warm-once-only.yaml" >"$OUT/warm-once-only.toml"
grep -Fq '[bootstrap.stelae]' "$OUT/warm-once-only.toml" && fail "oncePerVolume-only rendered [bootstrap.stelae]"
cat >"$OUT/warm-once-only.expected" <<'EOF'
[bootstrap.cache]
once = ["totals"]
EOF
toml_table_of '[bootstrap.cache]' "$OUT/warm-once-only.toml" >"$OUT/warm-once-only.got"
diff -u "$OUT/warm-once-only.expected" "$OUT/warm-once-only.got" || fail "oncePerVolume-only [bootstrap.cache]"
assert_bootstrap_init "oncePerVolume-only" "$OUT/warm-once-only.yaml"

helm template t "$CHART" --values "$VALUES" \
    --set snapshot.enabled=false \
    --set-json 'cacheWarm.oncePerVolume=[]' \
    --set 'cacheWarm.everyStart={pool-offchain}' >"$OUT/warm-every-only.yaml"
config_of "$OUT/warm-every-only.yaml" >"$OUT/warm-every-only.toml"
grep -Fq '[bootstrap.stelae]' "$OUT/warm-every-only.toml" && fail "snapshot.enabled=false rendered [bootstrap.stelae]"
cat >"$OUT/warm-every-only.expected" <<'EOF'
[bootstrap.cache]
every_start = ["pool-offchain"]
EOF
toml_table_of '[bootstrap.cache]' "$OUT/warm-every-only.toml" >"$OUT/warm-every-only.got"
diff -u "$OUT/warm-every-only.expected" "$OUT/warm-every-only.got" || fail "everyStart-only [bootstrap.cache]"
assert_bootstrap_init "everyStart-only" "$OUT/warm-every-only.yaml"

helm template t "$CHART" --values "$VALUES" \
    --set snapshot.enabled=false \
    --set-json 'cacheWarm.oncePerVolume=[]' \
    --set-json 'cacheWarm.everyStart=[]' >"$OUT/no-init.yaml"
config_of "$OUT/no-init.yaml" >"$OUT/no-init.toml"
grep -Fq '[bootstrap' "$OUT/no-init.toml" && fail "disabled bootstrap rendered [bootstrap"
grep -Fq 'initContainers:' "$OUT/no-init.yaml" && fail "disabled bootstrap rendered initContainers"

cat >"$OUT/rolling-offchain.yaml" <<'EOF'
config:
  extra: |
    [history]
    mode = "rolling"
    window = { unit = "slot", value = 1000 }
cacheWarm:
  oncePerVolume: []
  everyStart: [pool-offchain]
EOF
helm template t "$CHART" --values "$VALUES" --values "$OUT/rolling-offchain.yaml" >"$OUT/rolling-offchain.out" ||
    fail "rolling history with off-chain everyStart should render (semantic check moved to Dolos)"
config_of "$OUT/rolling-offchain.out" >"$OUT/rolling-offchain.toml"
grep -Fxq 'every_start = ["pool-offchain"]' "$OUT/rolling-offchain.toml" || fail "rolling-offchain missing every_start"

# Probes, Services, PDB, automount defaults.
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

# R7: colliding keys in config.extra are refused, naming what sets them;
# non-colliding tables ([storage.cache], [history]) still render.
refuses "config.compatibility" --set-string 'config.extra=compatibility = "v2-beta.6"'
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
refuses "snapshot.* and cacheWarm.*" --set-string 'config.extra=[bootstrap]
'
refuses "snapshot.* and cacheWarm.*" --set-string 'config.extra=[bootstrap.stelae]
point = "latest"'
refuses "snapshot.* and cacheWarm.*" --set-string 'config.extra=[bootstrap.cache]
once = ["totals"]'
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
    --set-json 'cacheWarm.oncePerVolume=[]' \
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
    --set-json 'cacheWarm.oncePerVolume=[]' \
    --set telemetry.enabled=true \
    --set-string 'dolosToml=compatibility = "v2-beta.1"' >"$OUT/verbatim-ignores-telemetry.yaml" ||
    fail "verbatim dolosToml should ignore telemetry"

# R15: default pod/container hardening, tmp emptyDir volume and mounts on both
# containers, null opt-out, and serviceAccount options.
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
refuses "100" --set-json 'cacheWarm.oncePerVolume=[]' --set-string 'dolosToml=[health]
max_lag_slots = 100'
refuses "600" --set-json 'cacheWarm.oncePerVolume=[]' --set-string 'dolosToml=[health]
max_lag_slots = 100'
helm template t "$CHART" --values "$VALUES" --set-json 'cacheWarm.oncePerVolume=[]' --set-string 'dolosToml=[health]
max_lag_slots = 600' >"$OUT/verbatim-health-ok.yaml" || fail "matching verbatim [health] max_lag_slots refused"
helm template t "$CHART" --values "$VALUES" --set-json 'cacheWarm.oncePerVolume=[]' --set probes.maxLagSlots=42 --set-string 'dolosToml=[health]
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
init_section=$(container_section_of "        - name: bootstrap" "      containers:" "$OUT/env.out")
main_section=$(container_section_of "        - name: dolos" "      volumes:" "$OUT/env.out")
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

# Verbatim dolosToml owns [bootstrap]: renders init container when [bootstrap*]
# is present, omits it when absent or commented, allows snapshot.existingSecret,
# and refuses TOML-backed snapshot.* and non-empty cacheWarm.* values.
helm template t "$CHART" --values "$VALUES" \
    --set-json 'cacheWarm.oncePerVolume=[]' \
    --set snapshot.existingSecret=verbatim-creds \
    --set-string 'dolosToml=compatibility = "v2-beta.6"
[bootstrap.stelae]
point = "latest"' >"$OUT/verbatim-stelae.yaml"
grep -Fxq '      initContainers:' "$OUT/verbatim-stelae.yaml" || fail "verbatim [bootstrap.stelae] should render init container"
container_section_of "        - name: bootstrap" "      containers:" "$OUT/verbatim-stelae.yaml" |
    grep -Fq 'name: verbatim-creds' || fail "snapshot.existingSecret missing with verbatim [bootstrap.stelae]"

helm template t "$CHART" --values "$VALUES" \
    --set-json 'cacheWarm.oncePerVolume=[]' \
    --set-string 'dolosToml=compatibility = "v2-beta.6"
[bootstrap.cache]
every_start = ["pool-offchain"]' >"$OUT/verbatim-cache.yaml"
grep -Fxq '      initContainers:' "$OUT/verbatim-cache.yaml" || fail "verbatim [bootstrap.cache] should render init container"

helm template t "$CHART" --values "$VALUES" \
    --set-json 'cacheWarm.oncePerVolume=[]' \
    --set-string 'dolosToml=compatibility = "v2-beta.1"
# [bootstrap.stelae]' >"$OUT/verbatim-no-bootstrap.yaml"
test "$(config_of "$OUT/verbatim-no-bootstrap.yaml" | head -n 1)" = 'compatibility = "v2-beta.1"' || fail "verbatim dolos.toml"
grep -Fq 'initContainers:' "$OUT/verbatim-no-bootstrap.yaml" && fail "verbatim dolosToml without [bootstrap] should not render init container"

refuses "dolosToml owns [bootstrap]" --set-json 'cacheWarm.oncePerVolume=[]' --set snapshot.source=oci://mirror.internal/cardano/preview --set-string 'dolosToml=compatibility = "v2-beta.6"'
refuses "dolosToml owns [bootstrap]" --set-json 'cacheWarm.oncePerVolume=[]' --set snapshot.point=epoch-10 --set-string 'dolosToml=compatibility = "v2-beta.6"'
refuses "dolosToml owns [bootstrap]" --set-json 'cacheWarm.oncePerVolume=[]' --set snapshot.insecure=true --set-string 'dolosToml=compatibility = "v2-beta.6"'
refuses "dolosToml owns [bootstrap]" --set-json 'cacheWarm.oncePerVolume=[]' --set snapshot.scratchDir=/var/data/scratch --set-string 'dolosToml=compatibility = "v2-beta.6"'
refuses "dolosToml owns [bootstrap]" --set-json 'cacheWarm.oncePerVolume=[]' --set snapshot.skipSpaceCheck=true --set-string 'dolosToml=compatibility = "v2-beta.6"'
refuses "dolosToml owns [bootstrap]" --set-string 'dolosToml=compatibility = "v2-beta.6"'
refuses "dolosToml owns [bootstrap]" --set-json 'cacheWarm.oncePerVolume=[]' --set 'cacheWarm.everyStart={pool-offchain}' --set-string 'dolosToml=compatibility = "v2-beta.6"'

refuses "not valid TOML" --set-string 'dolosToml=compatibility ='
refuses "not valid TOML" --set-string 'dolosToml=compatibility =' --set-json 'cacheWarm.oncePerVolume=[]'

helm template t "$CHART" --values "$VALUES" --set config.logLevel=debug >"$OUT/debug.yaml"
sum() { grep -F 'checksum/config:' "$1"; }
test "$(sum "$OUT/default.yaml")" != "$(sum "$OUT/debug.yaml")" || fail "config change kept the checksum"
helm template t "$CHART" --values "$VALUES" --set podLabels.team=x >"$OUT/labels.yaml"
test "$(sum "$OUT/default.yaml")" = "$(sum "$OUT/labels.yaml")" || fail "a label changed the config checksum"

# Optional end-to-end validation with `dolos config check` when dolos is on PATH.
if command -v dolos >/dev/null 2>&1; then
    checked=0
    for cfg in example default snapshot-full warm-both snapshot-only warm-once-only warm-every-only no-init rolling-offchain; do
        dolos -c "$OUT/$cfg.toml" config check >/dev/null || fail "dolos config check failed for $cfg.toml"
        checked=$((checked + 1))
    done
    echo "dolos config check: passed on $checked rendered configs"
else
    echo "dolos not on PATH; skipping dolos config check"
fi

echo "dolos chart: all checks passed"
