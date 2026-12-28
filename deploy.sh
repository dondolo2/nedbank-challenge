#!/usr/bin/env bash
# Build both images and run the pipeline.
# Usage: ./deploy.sh [data_dir]   (data_dir needs input/; stream/ is optional)
set -euo pipefail
cd "$(dirname "$0")"
DATA="${1:-./test_data}"

for f in accounts.csv transactions.jsonl customers.csv; do
  [ -f "$DATA/input/$f" ] || { echo "Missing $DATA/input/$f" >&2; exit 1; }
done
DATA="$(cd "$DATA" && pwd)"
mkdir -p "$DATA/output"

docker build -t nedbank-de-challenge/base:1.0 \
  -f stage1/infrastructure/Dockerfile.base stage1/infrastructure
docker build -t nedbank-submission:latest .

args=(--rm --network=none --memory=2g --memory-swap=2g --cpus=2
      --read-only --tmpfs /tmp:rw,size=512m
      -v "$DATA/input:/data/input:ro"
      -v "$DATA/output:/data/output")
[ -d "$DATA/stream" ] && args+=(-v "$DATA/stream:/data/stream:ro")

docker run "${args[@]}" nedbank-submission:latest
echo "Done. Output is in $DATA/output"
