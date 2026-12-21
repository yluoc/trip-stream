#!/usr/bin/env bash
# CI: seed an empty registry with the schema as of BASE_REF (the registered
# version), then require the working tree's schema to be BACKWARD compatible.
set -euo pipefail
base_ref=${1:?usage: schema-compat-ci.sh BASE_REF}
subject=trip-events-value

if ! git cat-file -e "$base_ref:schemas/trip_event.avsc" 2>/dev/null; then
  echo "no schema at $base_ref; nothing to check against"
  exit 0
fi
git show "$base_ref:schemas/trip_event.avsc" | docker compose exec -T redpanda sh -c 'cat > /tmp/base.avsc'
docker compose exec -T redpanda rpk registry schema create "$subject" --schema /tmp/base.avsc --type avro
docker compose exec -T redpanda rpk registry compatibility-level set "$subject" --level BACKWARD
make schemas-check
