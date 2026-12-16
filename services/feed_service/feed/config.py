from dataclasses import dataclass
from math import isfinite
from os import getenv
from pathlib import Path
from urllib.parse import urlsplit


@dataclass(frozen=True)
class Settings:
    db: Path
    nodes: tuple[str, ...]
    timeout: float = 1
    lease: float = 10
    recovery_interval: float = 2
    sync_interval: float = 10

    def __post_init__(self):
        if str(self.db) == ":memory:" or self.db.is_dir():
            raise ValueError("FEED_DB must point to a persistent file")
        origins = set()
        if len(self.nodes) != 3:
            raise ValueError("STORAGE_NODES must contain three distinct URLs")
        for url in self.nodes:
            parts = urlsplit(url)
            if (
                parts.scheme not in ("http", "https")
                or not parts.hostname
                or parts.username is not None
                or parts.port == 0
                or any(c.isspace() for c in url)
                or parts.path
                or parts.query
                or parts.fragment
            ):
                raise ValueError("Expected HTTP(S) origin for each node")
            port = parts.port or (443 if parts.scheme == "https" else 80)
            origins.add((parts.scheme, parts.hostname.rstrip("."), port))
        if len(origins) != 3:
            raise ValueError("STORAGE_NODES must contain three distinct origins")
        for seconds in (
            self.timeout,
            self.lease,
            self.recovery_interval,
            self.sync_interval,
        ):
            if not isfinite(seconds) or seconds <= 0:
                raise ValueError("Intervals must be positive finite seconds")

    @classmethod
    def from_env(cls):
        urls = getenv(
            "STORAGE_NODES",
            "http://127.0.0.1:8001,http://127.0.0.1:8002,http://127.0.0.1:8003",
        )
        return cls(
            Path(getenv("FEED_DB", "./data/feed.db")),
            tuple(url.strip().rstrip("/") for url in urls.split(",")),
            float(getenv("HTTP_TIMEOUT", "1")),
            float(getenv("LEASE_TTL", "10")),
            float(getenv("RECOVERY_INTERVAL", "2")),
            float(getenv("SYNC_INTERVAL", "10")),
        )
