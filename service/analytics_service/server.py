"""
Entrypoint for the AnalyticsService Baseplate/Thrift server.

Run locally with:
    baseplate-serve service/server.ini --debug

Baseplate's `baseplate-serve` reads the [app:main] section of server.ini,
imports `make_wsgi_app` (the name is historical — for Thrift servers this
factory actually returns a Thrift TProcessor-backed app object) and starts
it under the [server:main] factory, which here is baseplate.server.thrift.
"""
from baseplate import Baseplate
from baseplate.frameworks.thrift import baseplateify_processor
from baseplate.lib.config import ConfigNamespace, parse_config

from analytics.service.AnalyticsService import Processor

from analytics_service.handler import AnalyticsHandler
from analytics_service.storage import BatchStore, LiveAlertCache


def make_wsgi_app(app_config):
    cfg = parse_config(
        app_config,
        {
            "data_root": str,
            "alerts_kafka": ConfigNamespace(
                {
                    "bootstrap_servers": str,
                    "topic": str,
                }
            ),
            "alerts_cache_size": int,
        },
    )

    baseplate = Baseplate(app_config)
    # baseplate.configure_observers() would wire up tracing/metrics
    # exporters here based on server.ini; omitted for brevity in this
    # sample project.

    batch_store = BatchStore(data_root=cfg.data_root)

    alert_cache = LiveAlertCache(
        bootstrap_servers=cfg.alerts_kafka.bootstrap_servers,
        topic=cfg.alerts_kafka.topic,
        max_size=cfg.alerts_cache_size,
    )
    alert_cache.start()

    handler = AnalyticsHandler(batch_store=batch_store, alert_cache=alert_cache)
    processor = Processor(handler)

    # Wraps every RPC with a Baseplate span: tracing, metrics, structured
    # logging, and request-scoped context (context.trace, context.span_id,
    # etc.) all come from this one call.
    return baseplateify_processor(processor, baseplate)


if __name__ == "__main__":
    # Convenience for `python server.py` during local dev; production use
    # goes through `baseplate-serve service/server.ini`.
    import sys
    from baseplate.server import make_server, load_app_and_run_server

    load_app_and_run_server(sys.argv[1:] or ["server.ini"])
