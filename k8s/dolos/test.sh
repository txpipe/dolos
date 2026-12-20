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

# Defaults: the official stele root, the 600-slot bound off mainnet, all four
# Services, no service-account token, no ready label in any selector.
helm template t "$CHART" --values "$VALUES" >"$OUT/default.yaml"
grep -Fq "bootstrap stelae --continue --point 'latest'" "$OUT/default.yaml" || fail "default restore line"
grep -Fq -- '--source' "$OUT/default.yaml" && fail "default restore names a source"
grep -A1 -F -- '- "--max-lag-slots"' "$OUT/default.yaml" | grep -Fq '"600"' || fail "lag bound off mainnet"
grep -A1 -F -- '- "--max-lag-slots"' "$OUT/example.yaml" | grep -Fq '"300"' || fail "lag bound on mainnet"
test "$(grep -c '^kind: Service$' "$OUT/default.yaml")" = 4 || fail "expected four Services"
grep -Fxq '      automountServiceAccountToken: false' "$OUT/default.yaml" || fail "service-account token"
grep -Fxq '  podManagementPolicy: Parallel' "$OUT/default.yaml" || fail "pod management policy"
grep -Fq '|| echo "warm of' "$OUT/default.yaml" && fail "default render carries an eachStart warm"

# A disabled API has no table, port or Service; a disabled Service keeps the API.
helm template t "$CHART" --values "$VALUES" --set serve.trp.enabled=false --set services.grpc.enabled=false >"$OUT/some.yaml"
config_of "$OUT/some.yaml" | grep -Fq '[serve.trp]' && fail "disabled API rendered its table"
grep -Fq 'containerPort: 8000' "$OUT/some.yaml" && fail "disabled API kept its port"
grep -Fq 'name: t-grpc' "$OUT/some.yaml" && fail "disabled Service rendered"
config_of "$OUT/some.yaml" | grep -Fq '[serve.grpc]' || fail "disabled Service dropped its API"
test "$(grep -c '^kind: Service$' "$OUT/some.yaml")" = 2 || fail "expected two Services"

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
# init_of <render> <script>: the init script, pointed at the scratch data dir.
init_of() {
    awk '
        /^        - name: bootstrap$/ { inside = 1 }
        inside && /^            - \|$/ { body = 1; next }
        body && /^          [a-zA-Z]/ { exit }
        body { sub(/^              /, ""); print }
    ' "$1" | sed "s#/var/data#$OUT/data#g" >"$2"
    grep -Fq 'bootstrap stelae' "$2" || fail "could not extract the init script from $1"
}
init_of "$OUT/example.yaml" "$OUT/init.local.sh"
mkdir -p "$OUT/bin" "$OUT/data"
cat >"$OUT/bin/dolos" <<'EOF'
#!/bin/sh
shift 2
echo "$*" >>"$STUB_LOG"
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
# run_init <exit of --continue> <exit of --skip-if-data> <exit of sync recover> [exit of eachStart warm]
run_init() {
    : >"$OUT/calls"
    STUB_LOG="$OUT/calls" STUB_CONTINUE_EXIT=$1 STUB_SKIP_EXIT=$2 STUB_RECOVER_EXIT=$3 STUB_EACH_START_EXIT=${4:-0} \
        PATH="$OUT/bin:$PATH" /bin/sh -ec "$(cat "${INIT:-$OUT/init.local.sh}")" >"$OUT/init.log"
}
restored="$OUT/data/mainnet/.stele-restored"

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
rm -f "$OUT/data/mainnet/".stele-restored "$OUT/data/mainnet/".cache-warmed-*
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
store="$OUT/data/mainnet/db"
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

rm -rf "$OUT/data/preview"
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

echo "dolos chart: all checks passed"
