from prometheus_client import CollectorRegistry, Counter, Gauge, Histogram, generate_latest


class Metrics:
    """Prometheus metrics, one registry per app instance (keeps tests isolated)."""

    def __init__(self):
        self.registry = CollectorRegistry()
        r = self.registry
        self.http_requests = Counter(
            "fw_http_requests_total", "HTTP requests by direction, endpoint type, method and status code",
            ["direction", "endpoint", "method", "status"], registry=r)
        self.http_duration = Histogram(
            "fw_http_request_duration_seconds", "HTTP request latency", ["direction", "endpoint"], registry=r)
        self.transitions = Counter(
            "fw_device_transitions_total", "Device state transitions", ["from_state", "to_state"], registry=r)
        self.terminal = Counter(
            "fw_device_outcomes_total", "Devices reaching a terminal state, by reason", ["state", "reason"],
            registry=r)
        self.events = Counter(
            "fw_events_total", "Notable controller events (duplicates, unknown keys, ...)", ["type"], registry=r)
        self.retries = Counter("fw_retries_total", "Retries by kind", ["kind"], registry=r)
        self.halts = Counter("fw_campaign_halts_total", "Campaigns halted by the failure threshold", registry=r)
        self.campaign_devices = Gauge(
            "fw_campaign_devices", "Devices per campaign and state", ["campaign_id", "state"], registry=r)
        self.failure_rate = Gauge(
            "fw_campaign_failure_rate_percent", "FAILED+TIMED_OUT over finished devices", ["campaign_id"],
            registry=r)

    def render(self) -> bytes:
        return generate_latest(self.registry)
