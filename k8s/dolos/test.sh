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
refuses "/serve/minibf/settings" --set serve.minibf.settings.listen_address=x
refuses "className" --set persistence.className=fast

# A tag alone, and a tag with a digest.
helm template t "$CHART" --values "$VALUES" --set image.digest= --set image.tag=v2.0.0 >"$OUT/tag.yaml"
grep -Fxq '          image: ghcr.io/txpipe/dolos:v2.0.0' "$OUT/tag.yaml" || fail "tag-only image"
grep -Fq 'image: ghcr.io/txpipe/dolos:2.0.0-beta.2@sha256:' "$OUT/example.yaml" || fail "tag and digest image"

# Defaults: the official stele root, the 600-slot bound off mainnet, all four
# Services, no service-account token, no ready label in any selector.
helm template t "$CHART" --values "$VALUES" >"$OUT/default.yaml"
grep -Fq 'bootstrap stelae --continue --point "latest"' "$OUT/default.yaml" || fail "default restore line"
grep -Fq -- '--source' "$OUT/default.yaml" && fail "default restore names a source"
grep -A1 -F -- '- "--max-lag-slots"' "$OUT/default.yaml" | grep -Fq '"600"' || fail "lag bound off mainnet"
grep -A1 -F -- '- "--max-lag-slots"' "$OUT/example.yaml" | grep -Fq '"300"' || fail "lag bound on mainnet"
test "$(grep -c '^kind: Service$' "$OUT/default.yaml")" = 4 || fail "expected four Services"
grep -Fxq '      automountServiceAccountToken: false' "$OUT/default.yaml" || fail "service-account token"
grep -Fxq '  podManagementPolicy: Parallel' "$OUT/default.yaml" || fail "pod management policy"

# A disabled API has no table, port or Service; a disabled Service keeps the API.
helm template t "$CHART" --values "$VALUES" --set serve.trp.enabled=false --set services.grpc.enabled=false >"$OUT/some.yaml"
config_of "$OUT/some.yaml" | grep -Fq '[serve.trp]' && fail "disabled API rendered its table"
grep -Fq 'containerPort: 8000' "$OUT/some.yaml" && fail "disabled API kept its port"
grep -Fq 'name: t-grpc' "$OUT/some.yaml" && fail "disabled Service rendered"
config_of "$OUT/some.yaml" | grep -Fq '[serve.grpc]' || fail "disabled Service dropped its API"
test "$(grep -c '^kind: Service$' "$OUT/some.yaml")" = 2 || fail "expected two Services"

# The ready label joins every Service's selector and is on no pod.
helm template t "$CHART" --values "$VALUES" --set readyLabel.key=example.org/ready >"$OUT/ready.yaml"
test "$(grep -c '^    example.org/ready: "true"$' "$OUT/ready.yaml")" = 4 || fail "ready label in Service selectors"
grep -Fq '        example.org/ready' "$OUT/ready.yaml" && fail "the chart labelled the pod ready"

# A verbatim dolos.toml is carried as written, and a config change rolls the pod.
helm template t "$CHART" --values "$VALUES" --set-string 'dolosToml=compatibility = "v2-beta.1"' >"$OUT/verbatim.yaml"
test "$(config_of "$OUT/verbatim.yaml")" = 'compatibility = "v2-beta.1"' || fail "verbatim dolos.toml"
helm template t "$CHART" --values "$VALUES" --set config.logLevel=debug >"$OUT/debug.yaml"
sum() { grep -F 'checksum/config:' "$1"; }
test "$(sum "$OUT/default.yaml")" != "$(sum "$OUT/debug.yaml")" || fail "config change kept the checksum"
helm template t "$CHART" --values "$VALUES" --set podLabels.team=x >"$OUT/labels.yaml"
test "$(sum "$OUT/default.yaml")" = "$(sum "$OUT/labels.yaml")" || fail "a label changed the config checksum"

# The init script, run twice against a stub dolos over a scratch data dir:
# the restore and each warm run once, `sync status` every time, and a failed
# restore leaves no marker.
awk '
    /^        - name: bootstrap$/ { inside = 1 }
    inside && /^            - \|$/ { body = 1; next }
    body && /^          [a-zA-Z]/ { exit }
    body { sub(/^              /, ""); print }
' "$OUT/example.yaml" >"$OUT/init.sh"
grep -Fq 'bootstrap stelae' "$OUT/init.sh" || fail "could not extract the init script"
mkdir -p "$OUT/bin" "$OUT/data"
sed "s#/var/data#$OUT/data#g" "$OUT/init.sh" >"$OUT/init.local.sh"
cat >"$OUT/bin/dolos" <<'EOF'
#!/bin/sh
shift 2
echo "$*" >>"$STUB_LOG"
case "$*" in
"bootstrap "*) exit "${STUB_BOOTSTRAP_EXIT:-0}" ;;
"sync status") exit 1 ;;
esac
EOF
chmod +x "$OUT/bin/dolos"
# run_init <exit code of the stub's bootstrap>
run_init() {
    : >"$OUT/calls"
    STUB_LOG="$OUT/calls" STUB_BOOTSTRAP_EXIT=$1 PATH="$OUT/bin:$PATH" \
        /bin/sh -ec "$(cat "$OUT/init.local.sh")" >/dev/null
}

run_init 1 && fail "init passed a failed restore"
test -e "$OUT/data/mainnet/.stele-restored" && fail "a failed restore left its marker"

run_init 0
cat >"$OUT/first" <<'EOF'
bootstrap stelae --continue --point latest
cache warm --namespace totals --scan
cache warm --namespace assets --scan
sync status
EOF
diff -u "$OUT/first" "$OUT/calls" || fail "first init run"

run_init 0
echo "sync status" >"$OUT/second"
diff -u "$OUT/second" "$OUT/calls" || fail "second init run repeated a step"

echo "dolos chart: all checks passed"
