from prometheus_client import Counter, Histogram

message_success = Counter("telemetry_success_total", "Telemetry success total")
message_errors = Counter("telemetry_errors_total", "Telemetry errors total")
check_duration = Histogram(
    "telemetry_check_duration_seconds",
    "Time taken to check one telemetry request",
    buckets=[0.01, 0.05, 0.1, 0.5, 1.0, 5.0],
)
