"""
Data-access layer used by the Thrift handler.

- Historical queries (getUserStats, getTopProducts) read Parquet rollups
  written by the nightly Spark batch job.
- Live queries (getLiveAlerts) are served from a small bounded in-memory
  cache that a background thread keeps warm by tailing the `alerts` Kafka
  topic the streaming job publishes to.

Kept deliberately simple (pandas, not a DB) since the point of this project
is the service/RPC/observability layer, not the storage engine. Swapping
these Parquet reads for Postgres/Redis calls would not change the Thrift
handler's shape.
"""
import json
import threading
from collections import deque
from pathlib import Path
from typing import Optional

import pandas as pd
from kafka import KafkaConsumer


class BatchStore:
    """Reads the batch-computed rollup tables. Re-reads lazily on a TTL so
    the service picks up the previous night's rollup without a restart."""

    def __init__(self, data_root: str, cache_seconds: int = 300):
        self._user_stats_path = Path(data_root) / "user-stats"
        self._product_stats_path = Path(data_root) / "product-daily-stats"
        self._cache_seconds = cache_seconds
        self._lock = threading.Lock()
        self._user_df: Optional[pd.DataFrame] = None
        self._product_df: Optional[pd.DataFrame] = None
        self._loaded_at = 0.0

    def _maybe_reload(self):
        import time

        now = time.time()
        if self._user_df is not None and (now - self._loaded_at) < self._cache_seconds:
            return
        with self._lock:
            if self._user_df is not None and (now - self._loaded_at) < self._cache_seconds:
                return
            self._user_df = self._safe_read(self._user_stats_path)
            self._product_df = self._safe_read(self._product_stats_path)
            self._loaded_at = now

    @staticmethod
    def _safe_read(path: Path) -> pd.DataFrame:
        if not path.exists():
            return pd.DataFrame()
        return pd.read_parquet(path)

    def get_user_stats(self, user_id: str) -> Optional[dict]:
        self._maybe_reload()
        if self._user_df is None or self._user_df.empty:
            return None
        row = self._user_df[self._user_df["userId"] == user_id]
        if row.empty:
            return None
        r = row.iloc[0]
        return {
            "userId": user_id,
            "totalEvents": int(r["totalEvents"]),
            "totalPurchases": int(r["totalPurchases"]),
            "lifetimeValue": float(r["lifetimeValue"]),
        }

    def get_top_products(self, limit: int, window: str) -> list:
        """`window` is the date partition to aggregate over, e.g. 'all' or
        a specific eventDate string like '2026-07-15'."""
        self._maybe_reload()
        if self._product_df is None or self._product_df.empty:
            return []

        df = self._product_df
        if window and window != "all":
            df = df[df["eventDate"] == window]

        agg = (
            df.groupby("productId")
            .agg(viewCount=("viewCount", "sum"), purchaseCount=("purchaseCount", "sum"), revenue=("revenue", "sum"))
            .reset_index()
            .sort_values("revenue", ascending=False)
            .head(limit)
        )
        return [
            {
                "productId": row.productId,
                "viewCount": int(row.viewCount),
                "purchaseCount": int(row.purchaseCount),
                "revenue": float(row.revenue),
            }
            for row in agg.itertuples()
        ]


class LiveAlertCache:
    """Bounded ring buffer of recent alerts, kept warm by a background
    thread consuming the `alerts` Kafka topic that StreamingJob publishes
    velocity-anomaly events to."""

    def __init__(self, bootstrap_servers: str, topic: str, max_size: int = 200):
        self._buffer: deque = deque(maxlen=max_size)
        self._lock = threading.Lock()
        self._bootstrap_servers = bootstrap_servers
        self._topic = topic
        self._thread: Optional[threading.Thread] = None

    def start(self):
        self._thread = threading.Thread(target=self._consume_loop, daemon=True)
        self._thread.start()

    def _consume_loop(self):
        consumer = KafkaConsumer(
            self._topic,
            bootstrap_servers=self._bootstrap_servers.split(","),
            value_deserializer=lambda v: json.loads(v.decode("utf-8")),
            auto_offset_reset="latest",
            group_id="analytics-service-live-alerts",
        )
        for message in consumer:
            alert = message.value
            with self._lock:
                self._buffer.appendleft(alert)

    def get_recent(self, limit: int) -> list:
        with self._lock:
            return list(self._buffer)[:limit]
