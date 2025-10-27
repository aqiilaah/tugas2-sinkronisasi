from prometheus_client import Counter, Histogram

locks_acquire = Histogram("locks_acquire_latency_seconds", "Latency to acquire lock")
locks_granted = Counter("locks_granted_total", "Locks granted total")
queue_enqueued = Counter("queue_enqueued_total", "Messages enqueued")
queue_dequeued = Counter("queue_dequeued_total", "Messages dequeued")
cache_hits = Counter("cache_hits_total", "Cache hits")
cache_misses = Counter("cache_misses_total", "Cache misses")
