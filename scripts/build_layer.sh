#!/usr/bin/env bash
# Builds a Lambda layer with the boto3 version pinned in uv.lock (pure Python, no platform wheels needed).
set -euo pipefail
root="$(cd "$(dirname "$0")/.." && pwd)"
out="$root/build/boto3-layer/python"
rm -rf "$root/build/boto3-layer" && mkdir -p "$out"
version="$("$root/.venv/bin/python" -c 'import boto3; print(boto3.__version__)')"
uv pip install --quiet --target "$out" --python 3.14 "boto3==$version"
rm -rf "$out"/bin "$out"/*.dist-info/RECORD
echo "built boto3 $version layer in $out"
