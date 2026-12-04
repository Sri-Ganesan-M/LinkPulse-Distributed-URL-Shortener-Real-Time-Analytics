from prometheus_client import Counter, Histogram


# Total URLs created
URLS_CREATED = Counter(
    "linkpulse_urls_created_total",
    "Total number of URLs successfully created",
)


# Total redirects
REDIRECTS_TOTAL = Counter(
    "linkpulse_redirects_total",
    "Total number of URL redirect attempts",
    ["result"],
)


# Redis cache operations
CACHE_OPERATIONS = Counter(
    "linkpulse_cache_operations_total",
    "Total Redis cache operations",
    ["operation", "result"],
)


# Kafka events
KAFKA_EVENTS = Counter(
    "linkpulse_kafka_events_total",
    "Total Kafka click events",
    ["result"],
)


# Redirect processing duration
REDIRECT_DURATION = Histogram(
    "linkpulse_redirect_duration_seconds",
    "Time taken to process URL redirects",
)