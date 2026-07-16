# Real-Time Event Analytics Pipeline

A small lambda-architecture system: a Python producer simulates an
e-commerce clickstream onto Kafka, a Scala/Spark Structured Streaming job
computes real-time windowed aggregates and a velocity-based fraud flag, a
nightly Scala/Spark batch job rolls up historical stats, and a Python
Baseplate/Thrift service serves it all through a typed RPC API.

```
Producer (Python)          Streaming (Scala/Spark)         Batch (Scala/Spark)      Service (Python/Baseplate/Thrift)
──────────────────         ────────────────────────         ───────────────────      ──────────────────────────────
generates clickstream  ──▶  Kafka topic: events        ──▶  raw-events (Parquet) ──▶  reads user-stats /
events, Thrift-encoded      │                                  │                       product-daily-stats
(TCompactProtocol)          ├─ raw-events archive             └─ nightly rollup:       for getUserStats /
                             │  (Parquet, partitioned          user-stats,              getTopProducts
                             │  by date) ───────────────────▶  product-daily-stats
                             │
                             ├─ product-window-agg (Parquet)
                             │
                             └─ Kafka topic: alerts     ──────────────────────────▶  tailed live for
                                (velocity anomalies)                                   getLiveAlerts
```

## Why it's shaped this way

- **Thrift is the schema contract.** `thrift/event.thrift` and
  `thrift/analytics_service.thrift` are the single source of truth for the
  event shape and the RPC API. Python and Scala both codegen from the same
  files, so there's no schema drift between the producer, the Spark job,
  and the service.
- **Speed view vs batch view.** The streaming job's `product-window-agg`
  output is fast but approximate (watermarked, can be late/incomplete).
  The nightly batch job recomputes from the immutable raw-event archive
  and is the source of truth once it runs — a textbook lambda-architecture
  tradeoff.
- **Baseplate.py is the serving layer's plumbing**, not its logic. Tracing,
  metrics, and structured logging come from `baseplateify_processor`
  wrapping the Thrift `Processor`; `handler.py` only contains business
  logic.

## Repo layout

```
thrift/                     Shared IDL (Event, AnalyticsService)
producer/                   Python Kafka producer (clickstream simulator)
streaming/                  Scala/Spark Structured Streaming job (sbt project)
batch/                      Scala/Spark nightly rollup job (sbt project)
service/                    Python Baseplate/Thrift serving layer
scripts/                    Codegen and other helper scripts
docker-compose.yml          Local Kafka + Zookeeper
```

## Prerequisites

- Docker (for local Kafka)
- Python 3.10+
- JDK 11/17 + sbt (for the Scala modules)
- Apache Thrift compiler 0.18+ (`brew install thrift` / `apt-get install thrift-compiler`)
- Spark 3.5.x (`spark-submit` on PATH) for running the streaming/batch jars

## Running it end to end

```bash
# 1. Start Kafka
docker compose up -d

# 2. Generate Python Thrift bindings (producer + service both need these)
./scripts/gen_python_thrift.sh

# 3. Install Python deps
pip install -r producer/requirements.txt
pip install -r service/requirements.txt

# 4. Start producing events
python producer/produce_events.py --topic events --brokers localhost:9092 --rate 20

# 5. Build and run the streaming job (in another terminal)
cd streaming && sbt assembly
spark-submit --class analytics.StreamingJob --master 'local[*]' \
  target/scala-2.12/event-streaming-assembly-0.1.0.jar \
  --brokers localhost:9092

# 6. Run the batch rollup (simulating the nightly cron)
cd ../batch && sbt assembly
spark-submit --class analytics.BatchRollupJob --master 'local[*]' \
  target/scala-2.12/event-batch-assembly-0.1.0.jar \
  --input /tmp/analytics/raw-events

# 7. Start the Thrift service
cd ../service
baseplate-serve server.ini --debug
```

Once running, hit the service with any Thrift client generated from
`analytics_service.thrift` — `getTopProducts`, `getUserStats`, and
`getLiveAlerts` will reflect data flowing through steps 4–6.

## Known simplifications (called out on purpose)

- Storage is flat Parquet read with pandas rather than a real OLTP/OLAP
  store — swappable without touching the Thrift handler's shape.
- No schema registry; Thrift IDL files are versioned by hand in git.
- `BatchStore` reloads on a TTL rather than being pushed updates; fine at
  this scale, would move to a cache invalidation signal (e.g. a Kafka
  "rollup complete" event) at real scale.
- Single-broker Kafka, no security/ACLs — this is a local dev/demo setup,
  not a production deployment.
