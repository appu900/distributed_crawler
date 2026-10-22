#!/bin/sh
# Prospecting demo against the bundled fixture sites (acme.test, globex.test)
# served from a local port: no real website is crawled, and without Places or
# Brave keys targets come from the graph only.
#
#   1. globex.test asks for customers: its site is crawled and profiled.
#   2. acme.test asks for logistics customers: its site is crawled and
#      profiled, and globex (now in the graph) is found and served from it
#      without being crawled again.
#
# The profiler comes from .env (LEADGRAPH_PROSPECT_PROFILER=ollama with
# LEADGRAPH_PROSPECT_OLLAMA_MODEL, or claude). Run from the repo root:
#   ./scripts/prospect-demo.sh
set -eu

cd "$(dirname "$0")/.."
SITE_ADDR="${SITE_ADDR:-127.0.0.1:8089}"
API="http://127.0.0.1:${API_PORT:-8090}"

[ -f .env ] || { cp .env.example .env; echo "created .env from .env.example"; }
set -a; . ./.env; set +a

echo "==> starting redis, neo4j and minio"
docker compose up -d --wait redis neo4j minio

echo "==> building"
mkdir -p bin
go build -o bin/leadgraph ./cmd/leadgraph
go build -o bin/fixturesite ./cmd/fixturesite

PIDS=""
cleanup() { [ -n "$PIDS" ] && kill $PIDS 2>/dev/null || true; }
trap cleanup EXIT INT TERM

./bin/fixturesite -addr "$SITE_ADDR" &
PIDS="$PIDS $!"

# Every run starts clean: the fixture companies are removed from the graph
# and Redis gets a fresh key prefix, so nothing is served from an earlier run.
echo "==> removing earlier fixture data from the graph"
docker compose exec -T neo4j cypher-shell -u neo4j -p "$NEO4J_PASSWORD" "
  MATCH (c:Company) WHERE c.domain IN ['acme.test', 'globex.test']
  OPTIONAL MATCH (c)-[:HAS_DOMAIN]->(d:Domain)
  OPTIONAL MATCH (d)-[:HAS_PAGE]->(pg:Page)
  OPTIONAL MATCH (c)-[:EMPLOYS]->(p:Person)
  OPTIONAL MATCH (c)-[:HAS_EMAIL|HAS_PHONE|HAS_SOCIAL|LOCATED_AT]->(x)
  OPTIONAL MATCH (p)-[:HAS_EMAIL|HAS_PHONE|HAS_SOCIAL]->(y)
  DETACH DELETE c, d, pg, p, x, y" >/dev/null
export LEADGRAPH_REDIS_KEY_PREFIX="lgpdemo$(date +%s)"
export LEADGRAPH_S3_BUCKET=leadgraph-demo
export LEADGRAPH_CRAWL_EPOCH="demo-$(date +%s)"
export LEADGRAPH_NEO4J_PASSWORD="$NEO4J_PASSWORD"
export LEADGRAPH_S3_ACCESS_KEY="$MINIO_ROOT_USER"
export LEADGRAPH_S3_SECRET_KEY="$MINIO_ROOT_PASSWORD"
export LEADGRAPH_FETCH_ALLOW_PRIVATE_NETWORKS=true
export LEADGRAPH_FETCH_HOST_OVERRIDES="acme.test=$SITE_ADDR,www.acme.test=$SITE_ADDR,globex.test=$SITE_ADDR"
export LEADGRAPH_EXTRACT_ALLOW_RESERVED_TLDS=true
export LEADGRAPH_CRAWL_DEFAULT_DELAY=200ms
export LEADGRAPH_STORE_FLUSH_INTERVAL=200ms
export LEADGRAPH_PROSPECT_LISTEN_ADDR="${API#http://}"
export LEADGRAPH_PROSPECT_SETTLE_TIME=3s
export LEADGRAPH_PROSPECT_API_KEY=demo
export LEADGRAPH_TELEMETRY_METRICS_ADDR=127.0.0.1:9118
export LEADGRAPH_TELEMETRY_LOG_LEVEL=warn
export LEADGRAPH_TELEMETRY_LOG_FORMAT=text

echo "==> starting the API with every crawl stage on $API (profiler: ${LEADGRAPH_PROSPECT_PROFILER:-claude})"
./bin/leadgraph serve --pipeline &
PIDS="$PIDS $!"
for _ in $(seq 1 60); do
  curl -sf "$API/healthz" >/dev/null && break
  sleep 0.5
done

auth="Authorization: Bearer demo"
run_job() {
  echo
  echo "==> POST /v1/prospects $1"
  id=$(curl -sf -X POST "$API/v1/prospects" -H "$auth" -d "$1" | jq -r .id)
  while :; do
    job=$(curl -sf "$API/v1/prospects/$id" -H "$auth")
    status=$(echo "$job" | jq -r .status)
    printf '   %s\n' "$status"
    case "$status" in done|failed) break ;; esac
    sleep 2
  done
  echo "$job" | jq '{status, error, warnings,
    profile: (.profile | {company_name, summary, target_summary, target_keywords, places_queries}),
    counts,
    targets: [.targets[]? | {score, domain, status, sources, name, why,
      emails: [.company.emails[]?.address], people: [.company.people[]? | "\(.name) (\(.title))"]}]}'
}

run_job '{"domain": "http://globex.test", "auto_confirm": true}'
run_job '{"domain": "http://acme.test", "target": "logistics, freight and warehouse operators", "auto_confirm": true}'

echo
echo "==> open $API in a browser (API key: demo) and try http://acme.test yourself"
echo "    the API stays up until you press Ctrl-C"
wait
