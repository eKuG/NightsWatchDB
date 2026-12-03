#!/bin/sh
# Runs a command inside the pinned Rust image: source read-only, target in the
# volume nwdb-expe-target, cargo home in nwdb-cargo, data in nwdb-expe-data.
#   dock.sh NAME CPUS cmd...   (the container is named nwdb-expe-NAME)
set -eu
HERE=$(cd "$(dirname "$0")" && pwd)
NAME=$1; CPUS=$2; shift 2
exec docker run --rm --name "nwdb-expe-$NAME" --cpus "$CPUS" --memory 4g \
  -v "$HERE":/src:ro -v nwdb-expe-target:/target -v nwdb-cargo:/cargo-home -v nwdb-expe-data:/data \
  -e DECIMAL="${DECIMAL:-}" -e PROPS="${PROPS:-}" -e ORDER="${ORDER:-}" -e CARGO_HOME=/cargo-home -e CARGO_TARGET_DIR=/target -e RUSTUP_TOOLCHAIN=1.100.0 \
  -e PATH=/usr/local/cargo/bin:/usr/local/sbin:/usr/local/bin:/usr/sbin:/usr/bin:/sbin:/bin \
  -w /src \
  rust:1.100.0-bookworm@sha256:75d26c23c24cc6ea1cdabf0714a6bff8fd7bf3248716043fd7ae86dac7f41b94 "$@"
