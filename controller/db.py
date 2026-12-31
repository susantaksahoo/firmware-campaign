import sqlite3
import threading
from contextlib import contextmanager
from pathlib import Path

SCHEMA = """
CREATE TABLE IF NOT EXISTS campaigns (
    id TEXT PRIMARY KEY,
    target_version TEXT NOT NULL,
    image_url TEXT NOT NULL,
    current_version TEXT NOT NULL,
    max_concurrent INTEGER NOT NULL,
    failure_threshold_percent REAL NOT NULL,
    status TEXT NOT NULL,
    halt_reason TEXT,
    baseline_finished INTEGER NOT NULL DEFAULT 0,
    baseline_failed INTEGER NOT NULL DEFAULT 0,
    created_at REAL NOT NULL,
    updated_at REAL NOT NULL
);

CREATE TABLE IF NOT EXISTS campaign_devices (
    campaign_id TEXT NOT NULL,
    device_id TEXT NOT NULL,
    state TEXT NOT NULL,
    command_key TEXT,
    nudges INTEGER NOT NULL DEFAULT 0,       -- connection requests in the current phase
    deliveries INTEGER NOT NULL DEFAULT 0,   -- times the Download was handed to the device
    deadline REAL,                           -- absolute epoch; NULL in terminal/PENDING states
    reason TEXT,
    confirmation TEXT,                       -- TRANSFER_COMPLETE | VERSION (success evidence)
    fault_code INTEGER,
    updated_at REAL NOT NULL,
    PRIMARY KEY (campaign_id, device_id)
);
CREATE INDEX IF NOT EXISTS idx_cd_state ON campaign_devices (campaign_id, state);
CREATE INDEX IF NOT EXISTS idx_cd_deadline ON campaign_devices (deadline) WHERE deadline IS NOT NULL;
CREATE INDEX IF NOT EXISTS idx_cd_device ON campaign_devices (device_id);
CREATE UNIQUE INDEX IF NOT EXISTS idx_cd_key ON campaign_devices (command_key) WHERE command_key IS NOT NULL;

-- Append-only audit trail of every state change
CREATE TABLE IF NOT EXISTS device_events (
    id INTEGER PRIMARY KEY AUTOINCREMENT,
    ts REAL NOT NULL,
    campaign_id TEXT NOT NULL,
    device_id TEXT NOT NULL,
    from_state TEXT NOT NULL,
    to_state TEXT NOT NULL,
    reason TEXT
);
CREATE INDEX IF NOT EXISTS idx_ev_device ON device_events (campaign_id, device_id);
"""


class Database:
    """Thin sqlite3 wrapper. All writes happen on the event loop thread; the lock guards ad-hoc callers."""

    def __init__(self, path: str):
        if path != ":memory:":
            Path(path).parent.mkdir(parents=True, exist_ok=True)
        self._conn = sqlite3.connect(path, check_same_thread=False, isolation_level=None)
        self._conn.row_factory = sqlite3.Row
        self._conn.execute("PRAGMA journal_mode=WAL")
        self._conn.execute("PRAGMA synchronous=NORMAL")
        self._conn.executescript(SCHEMA)
        self._lock = threading.RLock()

    def query(self, sql: str, params=()) -> list[sqlite3.Row]:
        with self._lock:
            return self._conn.execute(sql, params).fetchall()

    def one(self, sql: str, params=()) -> sqlite3.Row | None:
        rows = self.query(sql, params)
        return rows[0] if rows else None

    def execute(self, sql: str, params=()) -> int:
        with self._lock:
            return self._conn.execute(sql, params).rowcount

    @contextmanager
    def tx(self):
        with self._lock:
            self._conn.execute("BEGIN IMMEDIATE")
            try:
                yield
            except BaseException:
                self._conn.execute("ROLLBACK")
                raise
            else:
                self._conn.execute("COMMIT")

    def close(self) -> None:
        with self._lock:
            self._conn.close()
