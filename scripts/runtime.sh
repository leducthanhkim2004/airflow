#!/usr/bin/env bash
# Build a Linux Python runtime even on an Apple Silicon development machine.
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p dist
work=$(mktemp -d "$PWD/dist/runtime.XXXXXXXX")
trap 'rm -rf "$work"' EXIT
target=cpython-3.8.20-linux-x86_64-gnu
uv python install --no-bin --install-dir "$work" "$target"
runtime="$work/$target"
test -f "$runtime/bin/python3.8"
uv pip install --python-version 3.8 --python-platform x86_64-manylinux2014 \
  --only-binary :all: --target "$runtime/lib/python3.8/site-packages" -r infra/emr-requirements.txt
COPYFILE_DISABLE=1 tar -czf "$work/python38.tar.gz" -C "$runtime" .
mv "$work/python38.tar.gz" dist/python38.tar.gz
