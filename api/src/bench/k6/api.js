// make bench-api: a REST and GraphQL mix against the zone-metrics API.
// By default holds RATE req/s for DURATION (the knee search runs one per rate);
// MODE=steady ramps to RATE over RAMP, then holds it for HOLD.
import http from "k6/http";
import { check } from "k6";
import { Counter } from "k6/metrics";

const BASE = __ENV.BASE;
// Days with streamed windows in Cassandra; parameters are drawn from them.
const DAYS = (__ENV.DAYS || "2025-01-15,2025-01-17,2025-01-18,2025-01-19").split(",");
const RATE = Number(__ENV.RATE || 100);

const NAMES = [
  "rest_live",
  "rest_series_5m",
  "rest_series_1h",
  "rest_top",
  "rest_zone",
  "rest_zones",
  "gql_top_live",
  "gql_zone_series",
];

const scenario =
  __ENV.MODE === "steady"
    ? {
        executor: "ramping-arrival-rate",
        startRate: 0,
        timeUnit: "1s",
        preAllocatedVUs: 200,
        maxVUs: 2000,
        stages: [
          { target: RATE, duration: __ENV.RAMP || "2m" },
          { target: RATE, duration: __ENV.HOLD || "10m" },
        ],
      }
    : {
        executor: "constant-arrival-rate",
        rate: RATE,
        timeUnit: "1s",
        duration: __ENV.DURATION || "60s",
        preAllocatedVUs: 200,
        maxVUs: 2000,
      };

export const options = {
  scenarios: { mix: scenario },
  summaryTrendStats: ["avg", "p(50)", "p(95)", "p(99)", "max"],
  setupTimeout: "2m",
  // Always-true thresholds: they make k6 keep a latency sub-metric per request type.
  thresholds: Object.fromEntries(
    NAMES.flatMap((n) => [
      [`http_req_duration{name:${n}}`, ["max>=0"]],
      [`http_reqs{name:${n}}`, ["count>=0"]],
    ]),
  ),
};
// A zone with no window in Redis or Cassandra's last two days is a 404 by design.
http.setResponseCallback(http.expectedStatuses(200, 404));

const notFound = new Counter("not_found");
const fallbacks = new Counter("live_fallbacks");

function pick(a) {
  return a[Math.floor(Math.random() * a.length)];
}

function randomWindow() {
  const minute = 5 * Math.floor(Math.random() * 288);
  const t = new Date(`${pick(DAYS)}T00:00:00Z`);
  t.setUTCMinutes(minute);
  return t;
}

export function setup() {
  const ids = [];
  let cursor = "";
  for (;;) {
    const r = http.get(`${BASE}/v1/zones?limit=300${cursor ? `&cursor=${cursor}` : ""}`);
    const page = r.json();
    for (const z of page.items) if (!z.placeholder) ids.push(z.id);
    if (!page.nextCursor) break;
    cursor = page.nextCursor;
  }
  // Hot: the zones that make an evening top 20 on any data day; they get most traffic.
  const hot = new Set();
  for (const d of DAYS) {
    const r = http.get(`${BASE}/v1/windows/${d}T18:00:00Z/top?metric=requests&limit=20`);
    for (const z of r.json().items) hot.add(z.zone.id);
  }
  return { hot: [...hot], cold: ids.filter((id) => !hot.has(id)) };
}

function zone(data) {
  return Math.random() < 0.8 ? pick(data.hot) : pick(data.cold);
}

const METRICS = ["requests", "pickups", "completions", "fare_sum_cents", "mean_fare_cents"];

function gql(query, name) {
  return http.post(`${BASE}/graphql`, JSON.stringify({ query }), {
    headers: { "Content-Type": "application/json" },
    tags: { name },
  });
}

export default function (data) {
  const roll = Math.random();
  let r;
  if (roll < 0.3) {
    r = http.get(`${BASE}/v1/zones/${zone(data)}/live`, { tags: { name: "rest_live" } });
    if (r.headers["X-Data-Source"] === "cassandra-fallback") fallbacks.add(1);
  } else if (roll < 0.5) {
    // A dashboard's last 1 to 6 hours.
    const from = randomWindow();
    const to = new Date(from.getTime() + (1 + Math.floor(Math.random() * 6)) * 3600e3);
    r = http.get(
      `${BASE}/v1/zones/${zone(data)}/metrics?from=${from.toISOString()}&to=${to.toISOString()}&granularity=5m`,
      { tags: { name: "rest_series_5m" } },
    );
  } else if (roll < 0.6) {
    const from = new Date(`${DAYS[0]}T00:00:00Z`);
    const to = new Date(from.getTime() + (1 + Math.floor(Math.random() * 7)) * 86400e3);
    r = http.get(
      `${BASE}/v1/zones/${zone(data)}/metrics?from=${from.toISOString()}&to=${to.toISOString()}&granularity=1h&limit=168`,
      { tags: { name: "rest_series_1h" } },
    );
  } else if (roll < 0.75) {
    r = http.get(
      `${BASE}/v1/windows/${randomWindow().toISOString()}/top?metric=${pick(METRICS)}&limit=10`,
      { tags: { name: "rest_top" } },
    );
  } else if (roll < 0.8) {
    r = http.get(`${BASE}/v1/zones/${zone(data)}`, { tags: { name: "rest_zone" } });
  } else if (roll < 0.85) {
    r = http.get(`${BASE}/v1/zones?limit=100`, { tags: { name: "rest_zones" } });
  } else if (roll < 0.95) {
    r = gql(
      `{ topZones(window: "${randomWindow().toISOString()}", metric: REQUESTS, limit: 10) {
           rank value zone { id name borough live { source fresh point { windowEnd requests } } } } }`,
      "gql_top_live",
    );
  } else {
    const from = randomWindow();
    const to = new Date(from.getTime() + 3 * 3600e3);
    r = gql(
      `{ zone(id: ${zone(data)}) { name live { fresh point { requests } }
           series(from: "${from.toISOString()}", to: "${to.toISOString()}") { windowStart requests } } }`,
      "gql_zone_series",
    );
  }
  if (r.status === 404) notFound.add(1);
  check(r, { "no GraphQL errors": (x) => !x.url.endsWith("/graphql") || !x.body || !x.json().errors });
}

function row(label, m, count) {
  const v = m.values;
  const f = (x) => `${x.toFixed(2)}ms`.padStart(10);
  return `${label.padEnd(16)} ${String(count).padStart(8)} ${f(v["p(50)"])} ${f(v["p(95)"])} ${f(v["p(99)"])} ${f(v.max)}`;
}

export function handleSummary(data) {
  const m = data.metrics;
  const count = (k) => (m[k] ? m[k].values.count : 0);
  const lines = [
    `requests ${m.http_reqs.values.count}, ${m.http_reqs.values.rate.toFixed(1)}/s; ` +
      `errors ${(100 * m.http_req_failed.values.rate).toFixed(3)}%; ` +
      `dropped iterations ${count("dropped_iterations")}; max VUs ${m.vus_max.values.max}`,
    `404 no live data ${count("not_found")}; live answered from the Cassandra fallback ${count("live_fallbacks")}`,
    `${"request".padEnd(16)} ${"count".padStart(8)} ${"p50".padStart(10)} ${"p95".padStart(10)} ${"p99".padStart(10)} ${"max".padStart(10)}`,
    row("all", m.http_req_duration, m.http_reqs.values.count),
    ...NAMES.map((n) => {
      return row(n, m[`http_req_duration{name:${n}}`], count(`http_reqs{name:${n}}`));
    }),
  ];
  return { stdout: lines.join("\n") + "\n" };
}
