#!/bin/sh
# Package the dolos chart and push it to the chart registry, for the chart
# tag `chart-dolos-v<version>` that names the version in Chart.yaml. A
# version the registry already holds is never replaced: the push is refused.
# DOLOS_CHART_REGISTRY overrides the registry root and DOLOS_CHART_PLAIN_HTTP=1
# talks to it over plain HTTP; both exist for tests.
set -eu

ROOT=$(CDPATH= cd -- "$(dirname -- "$0")" && pwd)
CHART="$ROOT/chart"
REGISTRY=${DOLOS_CHART_REGISTRY:-oci://ghcr.io/txpipe/charts}

if [ $# -ne 2 ]; then
    echo "usage: $0 <tag> <out-dir>" >&2
    exit 2
fi
TAG=$1
OUT=$2

name=$(sed -n 's/^name: *//p' "$CHART/Chart.yaml")
version=$(sed -n 's/^version: *//p' "$CHART/Chart.yaml")
if [ "$TAG" != "chart-$name-v$version" ]; then
    echo "tag $TAG does not name chart $name $version: expected chart-$name-v$version" >&2
    exit 1
fi

set --
if [ "${DOLOS_CHART_PLAIN_HTTP:-}" = 1 ]; then
    set -- --plain-http
fi

if error=$(helm show chart "$@" "$REGISTRY/$name" --version "$version" 2>&1 >/dev/null); then
    echo "$name $version is already published; bump version in Chart.yaml and tag again" >&2
    exit 1
fi
# Only a missing version is pushed: any other lookup failure stops here, since
# pushing then could replace a version the lookup failed to see. GHCR answers
# `denied` for a package that does not exist yet; a token that can push can
# read, so a push after `denied` cannot replace anything.
case $error in
*"not found"* | *"NOT_FOUND"* | *"MANIFEST_UNKNOWN"* | *"NAME_UNKNOWN"* | *"denied"*) ;;
*)
    echo "cannot tell whether $name $version is published: $error" >&2
    exit 1
    ;;
esac

mkdir -p "$OUT"
helm package "$CHART" --destination "$OUT" >/dev/null
helm push "$@" "$OUT/$name-$version.tgz" "$REGISTRY"
echo "$name $version: published to $REGISTRY"
