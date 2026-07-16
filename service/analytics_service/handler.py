"""
Thrift service handler for AnalyticsService, implemented on top of
Baseplate.py.

Baseplate gives us, for free on every RPC:
  - distributed tracing (span per request, propagated via Thrift headers)
  - request metrics (latency, rate, error-rate counters) shipped to
    statsd/Prometheus
  - structured logging with request context
  - graceful shutdown / connection draining

This module only has to implement the business logic in Iface; Baseplate's
ThriftServer + baseplateify_processor wraps every method call with the
above automatically (see server.py).

Generated Thrift/Python bindings are assumed to live at
`analytics/service/AnalyticsService.py` etc., produced via:
    thrift --gen py -out . thrift/analytics_service.thrift
"""
import logging

from baseplate import RequestContext, Baseplate
from baseplate.lib.config import ConfigNamespace

from analytics.service.AnalyticsService import Iface
from analytics.service.ttypes import Alert, NotFoundException, ProductStats, UserStats

from analytics_service.storage import BatchStore, LiveAlertCache

logger = logging.getLogger(__name__)


class AnalyticsHandler(Iface):
    """Implements the AnalyticsService Thrift interface.

    Each method receives `context` (a baseplate.RequestContext) as the
    first argument automatically when this handler is wrapped by
    baseplate.frameworks.thrift.baseplateify_processor — that's what gives
    us the per-request trace span, and is where you'd pull
    context.<namespaced-client>, e.g. a DB session, if this were wired to
    Postgres instead of flat files.
    """

    def __init__(self, batch_store: BatchStore, alert_cache: LiveAlertCache):
        self.batch_store = batch_store
        self.alert_cache = alert_cache

    def getUserStats(self, context: RequestContext, userId: str) -> UserStats:
        with context.trace.child("storage.get_user_stats"):
            stats = self.batch_store.get_user_stats(userId)

        if stats is None:
            raise NotFoundException(message=f"No stats found for userId={userId}")

        return UserStats(
            userId=stats["userId"],
            totalEvents=stats["totalEvents"],
            totalPurchases=stats["totalPurchases"],
            lifetimeValue=stats["lifetimeValue"],
        )

    def getTopProducts(self, context: RequestContext, limit: int, window: str):
        limit = max(1, min(limit, 100))  # guardrail: cap fan-out per request
        with context.trace.child("storage.get_top_products"):
            rows = self.batch_store.get_top_products(limit=limit, window=window)

        return [
            ProductStats(
                productId=r["productId"],
                viewCount=r["viewCount"],
                purchaseCount=r["purchaseCount"],
                revenue=r["revenue"],
            )
            for r in rows
        ]

    def getLiveAlerts(self, context: RequestContext, limit: int):
        limit = max(1, min(limit, 100))
        with context.trace.child("cache.get_recent_alerts"):
            rows = self.alert_cache.get_recent(limit)

        return [
            Alert(
                userId=r["userId"],
                reason=r["reason"],
                timestamp=r["timestamp"],
                eventCountInWindow=r["eventCountInWindow"],
            )
            for r in rows
        ]

    def isHealthy(self, context: RequestContext) -> bool:
        return True
