import os
from dataclasses import dataclass, fields
from pathlib import Path

import yaml


@dataclass
class Settings:
    simulator_url: str = "http://localhost:9000"
    db_path: str = "data/controller.db"
    tick_interval_sec: float = 1.0
    sim_max_inflight_requests: int = 50
    sim_http_timeout_sec: float = 10.0
    notify_timeout_sec: float = 60.0
    max_notify_attempts: int = 3
    backoff_factor: float = 2.0
    ack_timeout_sec: float = 60.0
    max_deliveries: int = 3
    accepted_timeout_sec: float = 420.0
    max_verify_nudges: int = 2
    verify_timeout_sec: float = 60.0
    tc_grace_sec: float = 180.0
    min_sample_size: int = 200


def load_settings(path: str | None = None) -> Settings:
    """config.yaml (or CONFIG_FILE) with SIMULATOR_URL / DB_PATH env overrides."""
    path = path or os.getenv("CONFIG_FILE", "config.yaml")
    raw = yaml.safe_load(Path(path).read_text()) if Path(path).exists() else {}
    known = {f.name for f in fields(Settings)}
    unknown = set(raw or {}) - known
    if unknown:
        raise ValueError(f"Unknown config keys: {sorted(unknown)}")
    settings = Settings(**(raw or {}))
    settings.simulator_url = os.getenv("SIMULATOR_URL", settings.simulator_url).rstrip("/")
    settings.db_path = os.getenv("DB_PATH", settings.db_path)
    return settings
