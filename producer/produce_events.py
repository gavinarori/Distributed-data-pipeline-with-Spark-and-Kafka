"""
Simulates an e-commerce clickstream and publishes Thrift-serialized
Event structs to Kafka.

Usage:
    python produce_events.py --topic events --brokers localhost:9092 --rate 20

Requires the Thrift Python bindings generated from thrift/event.thrift, e.g.:
    thrift --gen py -out . ../thrift/event.thrift
"""
import argparse
import random
import time
import uuid
from datetime import datetime

from kafka import KafkaProducer
from thrift.protocol import TCompactProtocol
from thrift.transport import TTransport

from analytics.event.ttypes import Event, EventType

PRODUCT_IDS = [f"prod-{i:04d}" for i in range(1, 51)]
USER_IDS = [f"user-{i:04d}" for i in range(1, 501)]

# Weighted so funnel narrows realistically: view > click > add_to_cart > purchase
EVENT_WEIGHTS = [
    (EventType.VIEW, 0.55),
    (EventType.CLICK, 0.25),
    (EventType.ADD_TO_CART, 0.12),
    (EventType.PURCHASE, 0.08),
]


def serialize(event: Event) -> bytes:
    transport = TTransport.TMemoryBuffer()
    protocol = TCompactProtocol.TCompactProtocol(transport)
    event.write(protocol)
    return transport.getvalue()


def random_event(session_map: dict) -> Event:
    user_id = random.choice(USER_IDS)
    session_id = session_map.setdefault(user_id, str(uuid.uuid4()))
    event_type = random.choices(
        [e for e, _ in EVENT_WEIGHTS],
        weights=[w for _, w in EVENT_WEIGHTS],
    )[0]
    price = round(random.uniform(5, 250), 2) if event_type == EventType.PURCHASE else None

    return Event(
        eventId=str(uuid.uuid4()),
        userId=user_id,
        productId=random.choice(PRODUCT_IDS),
        eventType=event_type,
        timestamp=int(time.time() * 1000),
        price=price,
        sessionId=session_id,
    )


def occasionally_burst(events: list, session_map: dict, burst_chance: float = 0.02):
    """Injects a rapid-fire burst of events from a single user to exercise
    the fraud/anomaly detection rule in the streaming job."""
    if random.random() < burst_chance:
        offender = random.choice(USER_IDS)
        for _ in range(random.randint(15, 30)):
            e = random_event(session_map)
            e.userId = offender
            events.append(e)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--topic", default="events")
    parser.add_argument("--brokers", default="localhost:9092")
    parser.add_argument("--rate", type=float, default=10, help="events/sec (approx)")
    args = parser.parse_args()

    producer = KafkaProducer(
        bootstrap_servers=args.brokers.split(","),
        value_serializer=lambda v: v,  # already bytes (Thrift-serialized)
        key_serializer=lambda k: k.encode("utf-8"),
    )

    session_map: dict = {}
    print(f"Producing to topic='{args.topic}' brokers='{args.brokers}' ~{args.rate}/sec")
    try:
        while True:
            batch = [random_event(session_map)]
            occasionally_burst(batch, session_map)

            for event in batch:
                producer.send(args.topic, key=event.userId, value=serialize(event))

            producer.flush()
            ts = datetime.utcnow().strftime("%H:%M:%S")
            print(f"[{ts}] sent {len(batch)} event(s), last productId={batch[-1].productId}")
            time.sleep(1.0 / args.rate)
    except KeyboardInterrupt:
        print("Stopping producer.")
    finally:
        producer.close()


if __name__ == "__main__":
    main()
