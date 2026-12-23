from prometheus_client import Counter, Gauge, Histogram

HTTP_REQUESTS = Counter("tomato_http_requests_total", "HTTP requests", ["method", "route", "status"])
HTTP_LATENCY = Histogram("tomato_http_request_seconds", "HTTP latency", ["method", "route"])
DISPATCH = Counter("tomato_dispatch_total", "Dispatch attempts by outcome", ["outcome"])
DISPATCH_WAIT = Histogram(
    "tomato_dispatch_wait_seconds",
    "READY to first offer",
    buckets=(0.1, 0.25, 0.5, 1, 2, 5, 10, 30, 60, 120, 300),
)
OFFERS = Counter("tomato_offers_total", "Offers by result", ["result"])
BATCHED = Counter("tomato_batched_offers_total", "Offers batched onto an existing route")
SURGE_RATIO = Gauge("tomato_surge_ratio", "Last demand/supply ratio seen", ["zone"])
RATE_LIMITED = Counter("tomato_rate_limited_total", "Requests rejected with 429", ["bucket"])
WEBHOOKS = Counter("tomato_payment_webhooks_total", "Payment webhooks by result", ["result"])
SSE_CLIENTS = Gauge("tomato_sse_clients", "Open tracking streams")
QUEUE_DEPTH = Gauge("tomato_queue_depth", "Messages waiting", ["queue"])
SUPPORT = Counter("tomato_support_answers_total", "Support answers by source", ["source"])
