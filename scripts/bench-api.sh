#!/usr/bin/env bash
# make bench-api: runs the API from the bench source set on the host against the compose stores,
# drives it with k6 (api/src/bench/k6/api.js) and writes bench/results/api/.
#   knee RATES      one 60 s constant-rate step per rate, metadata cache on
#   steady RATE     ramp 2 min, hold 10 min at RATE, once with the cache on and once off
set -euo pipefail

mode=${1:?usage: bench-api.sh knee RATES | steady RATE}
arg=${2:?rates or rate required}
out=bench/results/api
port=8091
mkdir -p "$out"

specs() {
  echo "# $(date -u +%FT%TZ)"
  echo "# cpu: $(lscpu | sed -n 's/^Model name: *//p'), $(nproc) threads"
  echo "# memory: $(free -g | awk '/^Mem:/ {print $2}') GiB, kernel $(uname -r), docker $(docker version --format '{{.Server.Version}}')"
  echo "# api: host JVM (the JDK 17 toolchain); k6 2.4.0 on the host; stores in Docker"
  echo "# replay running during the run: $(pgrep -f 'cmd/replay|/replay ' >/dev/null && echo yes || echo no)"
}

start_api() {
  SPRING_DATASOURCE_URL=jdbc:postgresql://localhost:5432/zones \
    SPRING_DATA_REDIS_HOST=localhost TRIPSTREAM_CASSANDRA_CONTACT_POINT=localhost:9042 \
    SERVER_PORT=$port ./gradlew -q :api:benchRun ${1:+--args="--spring.profiles.active=$1"} \
    >"build/bench-api.log" 2>&1 &
  for _ in $(seq 120); do
    curl -fs "localhost:$port/actuator/health/readiness" >/dev/null && return
    sleep 1
  done
  echo "API did not become ready; see build/bench-api.log" >&2
  exit 1
}

stop_api() {
  pkill -f 'tripstream.api.ApiApplication' || true
  while curl -fs "localhost:$port/actuator/health" >/dev/null 2>&1; do sleep 1; done
}
trap stop_api EXIT

# k6 from the pinned image, run on the host: a container reaching a WSL listener goes through
# Docker Desktop's forwarding, which dropped a few connections per minute (EOF after 30 s).
k6() {
  if [[ ! -x build/k6 ]]; then
    id=$(docker create grafana/k6:2.4.0)
    docker cp "$id:/usr/bin/k6" build/k6
    docker rm "$id" >/dev/null
  fi
  K6_NO_USAGE_REPORT=true build/k6 run -q -e BASE="http://localhost:$port" "$@" api/src/bench/k6/api.js 2>&1 |
    grep -v 'level=warning'
}

# Per-dependency latency from the API's own histogram, as p99 per dependency/operation.
dependency_p99() {
  curl -fs "localhost:$port/actuator/prometheus" | python3 -c '
import re, sys, collections
b = collections.defaultdict(list)
for line in sys.stdin:
    m = re.match(r"tripstream_dependency_seconds_bucket\{(.*)\} (\S+)", line)
    if not m: continue
    labels = dict(re.findall(r"(\w+)=\"([^\"]*)\"", m.group(1)))
    if labels["outcome"] != "ok": continue
    le = float("inf") if labels["le"] == "+Inf" else float(labels["le"])
    b[(labels["dependency"], labels["operation"])].append((le, float(m.group(2))))
for k, bs in sorted(b.items()):
    bs.sort(); total = bs[-1][1]
    if total == 0: continue
    p = lambda q: next(le for le, c in bs if c >= q * total)
    print(f"{k[0]:10} {k[1]:12} n={int(total):8} p50<={p(0.5)*1e3:7.2f}ms p99<={p(0.99)*1e3:7.2f}ms p99.9<={p(0.999)*1e3:7.2f}ms")
'
}

case $mode in
knee)
  start_api
  {
    specs
    echo "# knee search: metadata cache on, one 60 s constant-arrival-rate step per rate"
    k6 -e RATE=50 -e DURATION=20s >/dev/null # warm-up
    for rate in ${arg//,/ }; do
      echo "## RATE=$rate"
      k6 -e RATE="$rate" -e DURATION=60s
    done
  } | tee "$out/knee.txt"
  ;;
steady)
  for cache in on off; do
    start_api "$([[ $cache == off ]] && echo bench-nocache || true)"
    {
      specs
      echo "# steady: metadata cache $cache, ramp 2m to $arg req/s, hold 10m"
      k6 -e MODE=steady -e RATE="$arg"
      echo "## dependency latency (successful calls, histogram bucket upper bounds)"
      dependency_p99
    } | tee -a "$out/steady-$arg-cache-$cache.txt"
    stop_api
  done
  ;;
*)
  echo "unknown mode: $mode" >&2
  exit 2
  ;;
esac
