#!/bin/bash
# Runs on each EMR node. Keep the system Python used by EMR untouched.
set -euo pipefail
archive=$(mktemp)
trap 'rm -f "$archive"' EXIT
aws s3 cp "$1" "$archive" --only-show-errors
echo "$2  $archive" | sha256sum -c -
sudo mkdir -p /opt/optima
sudo tar --no-same-owner -xzf "$archive" -C /opt/optima
/opt/optima/bin/python3.8 -c 'import boto3, yaml, pyinstrument, numpy, pandas, pyarrow, psutil'
