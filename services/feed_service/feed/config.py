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
        if len(self.nodes) != 3 or len(set(self.nodes)) != 3:
            raise ValueError("STORAGE_NODES must contain three distinct URLs")
        for url in self.nodes:
            parts = urlsplit(url)
            if (
                parts.scheme not in ("http", "https")
                or not parts.hostname
                or parts.username
                or parts.path
                or parts.query
                or parts.fragment
            ):
                raise ValueError("Expected HTTP(S) origin for each node")
            _ = parts.port  # validate port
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
