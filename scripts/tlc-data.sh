#!/usr/bin/env bash
# Downloads TLC HVFHV months and the zone lookup into data/tlc/ and checks each
# file against tlc-data.lock (name, size, sha256). A file missing from the lock
# is an error unless the caller is `make tlc-lock`, which records it.
set -euo pipefail

mode=${1:?usage: tlc-data.sh verify|lock MONTHS}
months=${2:?MONTHS required, e.g. 2025-01,2025-02}
base=https://d37ci6vzurychx.cloudfront.net
dir=data/tlc
lock=tlc-data.lock
mkdir -p "$dir"
touch "$lock"

files=("misc/taxi_zone_lookup.csv")
IFS=',' read -ra ms <<<"$months"
for m in "${ms[@]}"; do
  [[ $m =~ ^[0-9]{4}-[0-9]{2}$ ]] || { echo "bad month: $m" >&2; exit 2; }
  files+=("trip-data/fhvhv_tripdata_$m.parquet")
done

for f in "${files[@]}"; do
  name=$(basename "$f")
  out="$dir/$name"
  if [[ ! -f $out ]]; then
    echo "downloading $name"
    curl -fSL --retry 3 -o "$out.part" "$base/$f"
    mv "$out.part" "$out"
  fi
  size=$(stat -c %s "$out")
  sum=$(sha256sum "$out" | cut -d' ' -f1)
  want=$(awk -v n="$name" '$1 == n {print $2, $3}' "$lock")
  if [[ -z $want ]]; then
    if [[ $mode == lock ]]; then
      echo "$name $size $sum" >>"$lock"
      sort -o "$lock" "$lock"
      echo "locked $name"
      continue
    fi
    echo "$name is not in $lock; run: make tlc-lock MONTHS=$months" >&2
    exit 1
  fi
  if [[ $want != "$size $sum" ]]; then
    echo "$name mismatch: have $size $sum, lock has $want" >&2
    exit 1
  fi
  echo "ok $name"
done
