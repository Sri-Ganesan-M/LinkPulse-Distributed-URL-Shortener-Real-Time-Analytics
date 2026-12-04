<div align="center">

# LinkPulse

### A URL shortener with real-time click analytics

Create compact links, redirect quickly through a Redis cache, and stream click
events to an analytics store. Built as an asynchronous, observable backend with
FastAPI, PostgreSQL, Redis, Kafka, ClickHouse, Prometheus, Grafana, and Jaeger.

![Python 3.13+](https://img.shields.io/badge/Python-3.13%2B-3776AB?logo=python&logoColor=white)
![FastAPI](https://img.shields.io/badge/API-FastAPI-009688?logo=fastapi&logoColor=white)
![PostgreSQL](https://img.shields.io/badge/Storage-PostgreSQL-4169E1?logo=postgresql&logoColor=white)
![Kafka](https://img.shields.io/badge/Events-Kafka-231F20?logo=apachekafka&logoColor=white)
![Docker Compose](https://img.shields.io/badge/Runtime-Docker%20Compose-2496ED?logo=docker&logoColor=white)

</div>

---

## What is LinkPulse?

LinkPulse is a backend service for creating short URLs and measuring how they
are used. The API stores each short link in PostgreSQL, uses Redis to make
redirect lookups fast, and sends click events through Kafka to a background
consumer that writes analytics data to ClickHouse.

The key design choice is to keep the user-facing redirect path short. A
redirect performs its lookup, queues a click event in memory, and returns a
`307` response without waiting for Kafka or ClickHouse. Analytics ingestion and
queries run on a separate path.

### At a glance

| Concern | Component | Responsibility |
| --- | --- | --- |
| HTTP API | FastAPI | Create links, redirect, provide analytics and health endpoints |
| Durable URL records | PostgreSQL + SQLAlchemy async | Store URL metadata and allocate unique numeric IDs |
| Fast lookup and throttling | Redis 8 | Cache URL records, coordinate cache fills, rate limit URL creation |
| Event transport | Bounded `asyncio.Queue` + Kafka | Decouple redirects from broker publishing and analytics work |
| Analytics storage | ClickHouse | Store and query click events efficiently |
| Metrics | Prometheus + Grafana | Scrape and explore service counters and latency histograms |
| Distributed traces | OpenTelemetry + Jaeger | Follow HTTP, data access, Kafka, and consumer operations |

## Architecture

```mermaid
flowchart LR
    visitor[Browser or API client]

    subgraph api_process[LinkPulse API process]
        http[FastAPI routes]
        service[URL and analytics services]
        cache[Redis cache and rate limiter]
        repo[SQLAlchemy repositories]
        pg[(PostgreSQL<br/>URL records and ID sequence)]
        queue[Bounded async click-event queue]
        producer[Kafka publisher worker]
    end

    kafka[(Kafka<br/>click events and DLQ)]

    subgraph consumer_process[LinkPulse consumer process]
        consumer[Kafka consumer\ndecode and validate]
        chrepo[ClickHouse repository]
    end
        ch[(ClickHouse<br/>analytics events)]

    subgraph observability[Observability]
        prom[Prometheus]
        grafana[Grafana]
        jaeger[Jaeger]
    end

    visitor --> http
    http --> service
    service --> cache
    service --> repo --> pg
    service --> chrepo --> ch
    service --> queue --> producer --> kafka --> consumer --> chrepo
    producer -. inject traceparent .-> consumer
    consumer -. invalid event .-> kafka

    http -. OTLP traces .-> jaeger
    consumer -. OTLP traces .-> jaeger
    prom -->|scrapes /metrics| http
    grafana --> prom

    classDef store fill:#102a43,stroke:#5bc0be,color:#f0f4f8
    classDef app fill:#172554,stroke:#60a5fa,color:#f8fafc
    classDef observe fill:#312e81,stroke:#a78bfa,color:#f8fafc
    class pg,kafka,ch store
    class http,service,cache,repo,queue,producer,consumer,chrepo app
    class prom,grafana,jaeger observe
```

### Request and event flows

#### Create a short URL

1. `POST /api/v1/urls/` validates the request body and applies the Redis-backed
   rate limit.
2. The service checks the requested expiration date.
3. PostgreSQL allocates the next value from `url_id_sequence`.
4. The numeric ID is encoded as Base62 to create the short code.
5. SQLAlchemy stores the URL record, then the API returns the short code and
   short URL.

#### Redirect and record a click

1. `GET /{short_code}` looks up `url:{short_code}` in Redis.
2. On a cache miss, a Redis lock coordinates cache population. The handler
   checks Redis again, reads PostgreSQL if needed, and caches the URL record.
3. The handler rejects inactive or expired links. A valid link enqueues a click
   event in the bounded in-memory queue and immediately returns a `307` redirect.
4. A background publisher sends queued events to Kafka. The queue context is
   injected into Kafka headers using W3C Trace Context.
5. The consumer extracts that context, decodes and validates the event, then
   inserts it into ClickHouse. Invalid messages are sent to the dead-letter
   topic.

If the in-memory queue is full, the event is dropped and counted; the redirect
still returns without waiting for Kafka. Queue acceptance means the process
accepted the event for publishing, not that Kafka confirmed delivery.

#### Query analytics

The analytics endpoints query ClickHouse for per-link totals, top URLs, hourly
activity, and an overall summary. These reads do not run on the redirect path.

## Design decisions

### PostgreSQL for the source of truth

URL metadata needs durable writes and unique IDs. PostgreSQL owns the `urls`
table and sequence; the application derives each Base62 code from the allocated
ID. This keeps code generation collision-free without a separate counter
service.

### Redis for latency-sensitive reads

Redirects check Redis before PostgreSQL. Cache entries use a bounded TTL that
respects URL expiration. A short-lived Redis lock and a second cache check
reduce duplicate database reads when several requests miss the same key at
once. Redis also implements the URL-creation rate limit. If Redis is unavailable
for rate limiting, the current implementation logs the failure and allows the
request.

### Kafka between redirects and analytics

Click analytics work should not make a redirect wait for a broker or columnar
database. The API therefore places events onto a bounded `asyncio.Queue`; a
publisher task handles Kafka delivery. Kafka separates ingestion from
processing, while the consumer can validate events and route invalid messages
to a dead-letter topic.

The in-memory queue is deliberately lightweight. Events that have not reached
Kafka are not durable across an API process crash, and a failed send is not
automatically replayed from the queue. This is a clear trade-off for keeping the
redirect path non-blocking.

### ClickHouse for analytics

Click events are append-oriented and analytics queries aggregate many events.
ClickHouse is used for that workload, while PostgreSQL remains responsible for
URL records. The API analytics layer and the event consumer use the existing
ClickHouse client configuration.

### Async I/O and modular boundaries

FastAPI endpoints call service functions; services coordinate repositories and
infrastructure clients. Database, Redis, Kafka, and ClickHouse operations use
their asynchronous clients so network waits do not block the API event loop.
The repository layout keeps HTTP concerns, business logic, storage access, and
schemas in separate packages.

## Observability

### Traces

OpenTelemetry exports batched OTLP gRPC spans to Jaeger. Docker Compose points
both processes to `http://jaeger:4317`; the API service is named
`linkpulse-api` and the worker is `linkpulse-consumer`.

Useful spans include:

- HTTP request with method, route template, response status, and duration
- Redis `GET`, `SET`, and `DELETE`
- PostgreSQL statements such as `SELECT urls` and `INSERT urls`
- `Kafka Event Enqueue` and `Kafka Publish` as separate operations
- `Kafka Consumer Process`, deserialize, validate, and ClickHouse insert
- ClickHouse `SELECT` operations for analytics

Trace context travels from the incoming request through the queue and Kafka
headers to the consumer. Query strings, SQL values, click-event payloads, and
short codes are not recorded as span attributes. Health and metrics HTTP routes
are excluded to reduce trace noise.

### Metrics

Prometheus scrapes the API's `/metrics` endpoint every five seconds. The API
exposes the following FastAPI request metrics and LinkPulse application
metrics:

| Metric | Type | Labels | Meaning |
| --- | --- | --- | --- |
| `http_requests_total` | Counter | `handler`, `status`, `method` | Request count by route, grouped status class, and method |
| `http_request_duration_seconds` | Histogram | `handler`, `method` | Request duration with a small bucket set for service-level indicators |
| `http_request_duration_highr_seconds` | Histogram | none | Request duration with finer buckets for aggregate latency analysis |
| `http_request_size_bytes` | Summary | `handler` | Incoming content length observations; Prometheus exposes `_count` and `_sum` |
| `http_response_size_bytes` | Summary | `handler` | Response content length observations; Prometheus exposes `_count` and `_sum` |
| `linkpulse_urls_created_total` | Counter | none | Successfully created short URLs |
| `linkpulse_redirects_total` | Counter | `result` | Redirect outcomes: `success`, `not_found`, `expired_or_inactive`, `error` |
| `linkpulse_redirect_duration_seconds` | Histogram | none | Time spent handling redirects, in seconds |
| `linkpulse_cache_operations_total` | Counter | `operation`, `result` | URL cache reads, writes, and deletes. Reads use `hit`, `miss`, or `error`; writes/deletes use `success` or `error` |
| `linkpulse_kafka_events_total` | Counter | `result` | Click event outcomes: `published`, `dropped`, or `failed` |

Prometheus histogram series include `_bucket`, `_sum`, and `_count`. For
example, these queries show successful redirects per second, redirect p95
latency, and Redis URL-cache hit rate:

```promql
sum(rate(linkpulse_redirects_total{result="success"}[5m]))
```

```promql
histogram_quantile(0.95, sum by (le) (rate(linkpulse_redirect_duration_seconds_bucket[5m])))
```

```promql
sum(rate(linkpulse_cache_operations_total{operation="get",result="hit"}[5m]))
/ sum(rate(linkpulse_cache_operations_total{operation="get"}[5m]))
```

Grafana is included in Compose for exploring Prometheus metrics. Dashboards are
not provisioned from this repository, so add or import a dashboard in Grafana.

## API

The interactive OpenAPI documentation is available at `/docs` when the API is
running.

| Method | Endpoint | Description |
| --- | --- | --- |
| `POST` | `/api/v1/urls/` | Create a short URL |
| `GET` | `/{short_code}` | Redirect to the original URL and enqueue a click event |
| `GET` | `/api/v1/analytics/{short_code}` | Analytics for one short code |
| `GET` | `/api/v1/analytics/top-urls?limit=10` | Most-clicked short URLs |
| `GET` | `/api/v1/analytics/hourly?short_code=...` | Hourly click activity |
| `GET` | `/api/v1/analytics/overview` | Aggregate analytics summary |
| `GET` | `/api/v1/health/live` | Liveness check |
| `GET` | `/api/v1/health/ready` | PostgreSQL readiness check |

Example create request:

```bash
curl -sS -X POST http://localhost:8000/api/v1/urls/ \
  -H 'Content-Type: application/json' \
  -d '{"original_url":"https://example.com/products"}'
```

Example response shape:

```json
{
  "id": 123,
  "short_code": "1Z",
  "original_url": "https://example.com/products",
  "short_url": "http://localhost:8000/1Z",
  "created_at": "2026-11-03T10:00:00Z",
  "expires_at": null
}
```

The values above are illustrative. The actual ID, short code, and timestamps
come from the running service.

## Run locally with Docker Compose

### Requirements

- Python 3.13 or newer
- [`uv`](https://docs.astral.sh/uv/)
- Docker Desktop or Docker Engine with Compose

### 1. Configure environment variables

Copy the sample and set the local credentials and database URL:

```bash
cp .env.example .env
```

In `.env`, set `POSTGRES_PASSWORD`, `CLICKHOUSE_PASSWORD`, and a
`DATABASE_URL` that matches the Compose PostgreSQL service. For example:

```dotenv
POSTGRES_PASSWORD=choose-a-local-password
CLICKHOUSE_PASSWORD=choose-a-local-password
DATABASE_URL=postgresql+asyncpg://linkpulse_user:choose-a-local-password@localhost:5432/linkpulse
```

Use the same `CLICKHOUSE_PASSWORD` value for the ClickHouse service and the
application settings. Keep `.env` local; do not commit real credentials.

### 2. Install Python dependencies and start data services

```bash
uv sync --dev
docker compose up -d postgres redis kafka clickhouse jaeger
```

### 3. Create the PostgreSQL schema

Run the repository's Alembic migrations from the project root:

```bash
uv run alembic upgrade head
```

### 4. Create the ClickHouse table

The repository has PostgreSQL migrations, but does not currently provision the
ClickHouse table automatically. Create the table once in the configured
`linkpulse_analytics` database:

```sql
CREATE TABLE IF NOT EXISTS click_events
(
    event_id UUID,
    event_type String,
    short_code String,
    event_timestamp DateTime64(6, 'UTC'),
    consumed_at DateTime64(6, 'UTC')
)
ENGINE = MergeTree
ORDER BY (short_code, event_timestamp, event_id);
```

For example, open a ClickHouse client in the container and paste the SQL:

```bash
docker compose exec clickhouse clickhouse-client \
  --user linkpulse_user \
  --password \
  --database linkpulse_analytics
```

The client prompts for the ClickHouse password. You can then paste the `CREATE
TABLE` statement above.

### 5. Start LinkPulse and the dashboards

```bash
docker compose build app consumer
docker compose up -d app consumer prometheus grafana
docker compose ps
```

Local service URLs:

| Service | URL |
| --- | --- |
| LinkPulse API and OpenAPI docs | [http://localhost:8000/docs](http://localhost:8000/docs) |
| Prometheus | [http://localhost:9090](http://localhost:9090) |
| Grafana | [http://localhost:3000](http://localhost:3000) |
| Jaeger | [http://localhost:16686](http://localhost:16686) |
| PostgreSQL | `localhost:5432` |
| Redis | `localhost:6379` |
| Kafka external listener | `localhost:9092` |
| ClickHouse HTTP / native | `localhost:8123` / `localhost:9000` |
| Jaeger OTLP gRPC receiver | `localhost:4317` |

Inspect service logs:

```bash
docker compose logs -f app
docker compose logs -f consumer
```

## Explore a full request trace

Create a URL, then copy its returned `short_code` into `SHORT_CODE`:

```bash
SHORT_CODE='replace-with-returned-code'
curl -i "http://localhost:8000/$SHORT_CODE"
```

The first redirect after a cache miss should include Redis lookup, PostgreSQL
fallback, cache population, and Kafka enqueue spans. A warm-cache redirect
usually needs only Redis lookup and Kafka enqueue. To generate more events for
the consumer:

```bash
for i in $(seq 1 10); do
  curl -sS -o /dev/null "http://localhost:8000/$SHORT_CODE"
done
```

Query analytics:

```bash
curl -sS "http://localhost:8000/api/v1/analytics/$SHORT_CODE"
```

In Jaeger, select `linkpulse-api`, search for a recent trace, and open it to
inspect operation names, parent-child relationships, duration, and errors. The
consumer span is part of the same trace when it processes an event with the
propagated Kafka headers. Select `linkpulse-consumer` to search directly for
consumer traces.

## Project layout

```text
src/url_shorten_project/
├── algorithms/       # PostgreSQL ID allocation and Base62 encoding
├── api/              # FastAPI router and versioned endpoints
├── core/             # Configuration, metrics, logging, tracing
├── dependencies/     # Shared API dependencies and rate limiting
├── infrastructure/   # Redis, PostgreSQL, Kafka, and ClickHouse clients
├── repositories/     # Database and analytics queries
├── schemas/          # API and click-event validation models
├── services/         # URL, cache, and analytics workflows
└── workers/          # Background Kafka click-event consumer

migrations/           # PostgreSQL Alembic migrations
monitoring/            # Prometheus scrape configuration
tests/                 # Unit and tracing tests
```

## Tests

Run the suite with:

```bash
uv run pytest
```

The PostgreSQL connection test expects a reachable database configured by
`DATABASE_URL`. Tracing tests use an in-memory span exporter and do not require
a running Jaeger instance.

## A concise product explanation

> LinkPulse shortens URLs using PostgreSQL-backed IDs encoded in Base62. Redis
> accelerates redirects, while a bounded in-process queue keeps click tracking
> off the critical redirect path. Kafka transports click events to a consumer
> that stores them in ClickHouse for analytics. Prometheus and Grafana expose
> operational metrics, and OpenTelemetry with Jaeger traces work across the API,
> Kafka boundary, and consumer.
