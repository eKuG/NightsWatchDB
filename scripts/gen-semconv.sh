#!/bin/sh
# Regenerate crates/semconv/src/table.rs from the OpenTelemetry semantic
# conventions at a tag. See scripts/README.md.
set -eu

VERSION=${SEMCONV_VERSION:-1.46.0}
ROOT=$(cd "$(dirname "$0")/.." && pwd)
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT INT TERM

git -c advice.detachedHead=false clone --quiet --depth 1 --branch "v$VERSION" \
  https://github.com/open-telemetry/semantic-conventions.git "$TMP/src"
cd "$ROOT/crates/semconv/gen"
go run . -src "$TMP/src" -version "$VERSION" -overrides ../overrides.txt -out ../src/table.rs
