from prometheus_client import Counter, Gauge, Histogram

api_requests = Counter(
    "api_requests_total", "HTTP requests handled by the API.", ["method", "path", "status"]
)
api_request_duration = Histogram(
    "api_request_duration_seconds", "HTTP request latency.", ["method", "path"]
)
db_queries = Counter("api_db_queries_total", "Database queries executed.")
db_query_duration = Histogram("api_db_query_duration_seconds", "Database query latency.")
pipeline_freshness = Gauge(
    "api_pipeline_freshness_seconds",
    "Seconds between now() and the newest window_end in Postgres.",
)
