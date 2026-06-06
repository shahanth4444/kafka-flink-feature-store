import json
import logging
import os
import random
import sys
import time
from datetime import datetime, timedelta, timezone

from confluent_kafka import Producer
from confluent_kafka.admin import AdminClient, NewTopic

logging.basicConfig(stream=sys.stdout, level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger("Producer")

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
USER_EVENTS_TOPIC = os.environ.get("KAFKA_USER_EVENTS_TOPIC", "user-events")
CONTENT_METADATA_TOPIC = os.environ.get("KAFKA_CONTENT_METADATA_TOPIC", "content-metadata")
FEATURE_STORE_TOPIC = os.environ.get("KAFKA_FEATURE_STORE_TOPIC", "feature-store")
METRICS_TOPIC = os.environ.get("KAFKA_METRICS_TOPIC", "pipeline-metrics")

LATE_EVENT_PCT = float(os.environ.get("PRODUCER_LATE_EVENT_PCT", "0.06"))
TIME_ACCELERATION = float(os.environ.get("PRODUCER_TIME_ACCELERATION", "60"))
EVENTS_PER_SECOND = float(os.environ.get("PRODUCER_EVENTS_PER_SECOND", "5"))
LATE_OFFSET_MIN_SEC = float(os.environ.get("PRODUCER_LATE_OFFSET_MIN_SEC", "35"))
LATE_OFFSET_MAX_SEC = float(os.environ.get("PRODUCER_LATE_OFFSET_MAX_SEC", "90"))

HEALTH_FILE = "/tmp/producer_healthy"
TOPIC_CREATE_RETRIES = 10
TOPIC_RETRY_DELAY_SEC = 3.0

ARCHETYPES = {
    "binge_watcher": {
        "event_weights": {"view": 0.50, "click": 0.20, "like": 0.15, "share": 0.05, "skip": 0.10},
        "avg_dwell_ms": 300_000,
        "dwell_std_ms": 120_000,
        "preferred_categories": ["sci-fi", "action", "drama"],
        "session_events": (8, 20),
    },
    "news_scanner": {
        "event_weights": {"view": 0.40, "click": 0.35, "like": 0.05, "share": 0.10, "skip": 0.10},
        "avg_dwell_ms": 30_000,
        "dwell_std_ms": 15_000,
        "preferred_categories": ["news", "tech", "documentary"],
        "session_events": (3, 8),
    },
    "casual_browser": {
        "event_weights": {"view": 0.60, "click": 0.15, "like": 0.10, "share": 0.03, "skip": 0.12},
        "avg_dwell_ms": 60_000,
        "dwell_std_ms": 30_000,
        "preferred_categories": ["comedy", "sports", "action"],
        "session_events": (2, 6),
    },
    "social_sharer": {
        "event_weights": {"view": 0.30, "click": 0.20, "like": 0.20, "share": 0.20, "skip": 0.10},
        "avg_dwell_ms": 120_000,
        "dwell_std_ms": 60_000,
        "preferred_categories": ["comedy", "drama", "sports"],
        "session_events": (4, 12),
    },
    "deal_hunter": {
        "event_weights": {"view": 0.45, "click": 0.30, "like": 0.08, "share": 0.05, "skip": 0.12},
        "avg_dwell_ms": 90_000,
        "dwell_std_ms": 45_000,
        "preferred_categories": ["tech", "news", "sci-fi"],
        "session_events": (5, 15),
    },
}

USERS = [
    (f"{archetype}_{i:03d}", archetype)
    for archetype in ARCHETYPES
    for i in range(1, 4)
]

CATEGORIES = ["sci-fi", "action", "news", "comedy", "sports", "tech", "drama", "documentary"]
CREATOR_IDS = [f"creator_{i:03d}" for i in range(1, 11)]

CONTENT_CATALOG = {}
for idx in range(1, 51):
    cid = f"content_{idx:03d}"
    CONTENT_CATALOG[cid] = {
        "content_id": cid,
        "category": CATEGORIES[(idx - 1) % len(CATEGORIES)],
        "creator_id": random.choice(CREATOR_IDS),
        "publish_timestamp": (
            datetime(2024, 1, 1, tzinfo=timezone.utc) - timedelta(days=random.randint(0, 365))
        ).strftime("%Y-%m-%dT%H:%M:%SZ"),
    }

CONTENT_BY_CATEGORY = {}
for cid, meta in CONTENT_CATALOG.items():
    CONTENT_BY_CATEGORY.setdefault(meta["category"], []).append(cid)

_SIM_START = datetime.now(timezone.utc)
_REAL_START = time.monotonic()


def get_sim_time():
    elapsed_real = time.monotonic() - _REAL_START
    elapsed_sim = elapsed_real * TIME_ACCELERATION
    return _SIM_START + timedelta(seconds=elapsed_sim)


def format_ts(dt):
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def get_event_timestamp(sim_time):
    if random.random() < LATE_EVENT_PCT:
        lag_sec = random.uniform(LATE_OFFSET_MIN_SEC, LATE_OFFSET_MAX_SEC)
        return sim_time - timedelta(seconds=lag_sec)
    return sim_time


def delivery_report(err, msg):
    if err:
        logger.error("Delivery failed for key=%s: %s", msg.key(), err)


def wait_for_kafka(admin, retries=30, delay=3.0):
    for attempt in range(retries):
        try:
            meta = admin.list_topics(timeout=5)
            if meta:
                logger.info("Kafka broker is reachable after %d attempt(s).", attempt + 1)
                return
        except Exception as exc:
            logger.warning("Kafka not ready (attempt %d/%d): %s", attempt + 1, retries, exc)
        time.sleep(delay)
    logger.error("Kafka broker did not become ready in time.")
    sys.exit(1)


def ensure_topics(admin):
    desired = {
        USER_EVENTS_TOPIC: NewTopic(USER_EVENTS_TOPIC, num_partitions=3, replication_factor=1),
        CONTENT_METADATA_TOPIC: NewTopic(
            CONTENT_METADATA_TOPIC, num_partitions=1, replication_factor=1,
            config={
                "cleanup.policy": "compact",
                "min.cleanable.dirty.ratio": "0.01",
                "segment.ms": "100",
                "delete.retention.ms": "100",
            },
        ),
        FEATURE_STORE_TOPIC: NewTopic(
            FEATURE_STORE_TOPIC, num_partitions=3, replication_factor=1,
            config={
                "cleanup.policy": "compact",
                "min.cleanable.dirty.ratio": "0.01",
                "segment.ms": "100",
                "delete.retention.ms": "100",
            },
        ),
        METRICS_TOPIC: NewTopic(
            METRICS_TOPIC, num_partitions=1, replication_factor=1,
            config={"retention.ms": "3600000"},
        ),
    }

    for attempt in range(TOPIC_CREATE_RETRIES):
        try:
            existing = set(admin.list_topics(timeout=5).topics.keys())
            to_create = [t for name, t in desired.items() if name not in existing]

            if not to_create:
                logger.info("All required Kafka topics already exist.")
                return

            results = admin.create_topics(to_create, validate_only=False)
            all_ok = True
            for topic_name, future in results.items():
                try:
                    future.result()
                    logger.info("Created topic: %s", topic_name)
                except Exception as exc:
                    if "already exists" in str(exc).lower():
                        logger.info("Topic already exists: %s", topic_name)
                    else:
                        logger.warning("Failed to create topic %s: %s", topic_name, exc)
                        all_ok = False

            if all_ok:
                time.sleep(1.0)
                return
        except Exception as exc:
            logger.warning("Topic setup attempt %d failed: %s", attempt + 1, exc)

        time.sleep(TOPIC_RETRY_DELAY_SEC)

    logger.error("Could not ensure topic existence after %d retries.", TOPIC_CREATE_RETRIES)
    sys.exit(1)


def produce_content_metadata(producer):
    for content_id, metadata in CONTENT_CATALOG.items():
        producer.produce(
            CONTENT_METADATA_TOPIC,
            key=content_id.encode("utf-8"),
            value=json.dumps(metadata).encode("utf-8"),
            on_delivery=delivery_report,
        )
    producer.flush()
    logger.info("Seeded %d content metadata records into '%s'.", len(CONTENT_CATALOG), CONTENT_METADATA_TOPIC)


def pick_content_id(archetype_name):
    archetype = ARCHETYPES[archetype_name]
    preferred = archetype["preferred_categories"]
    if random.random() < 0.75:
        category = random.choice(preferred)
        candidates = CONTENT_BY_CATEGORY.get(category, list(CONTENT_CATALOG.keys()))
    else:
        candidates = list(CONTENT_CATALOG.keys())
    return random.choice(candidates)


def generate_event(user_id, archetype_name, sim_time):
    archetype = ARCHETYPES[archetype_name]
    weights = archetype["event_weights"]
    event_type = random.choices(list(weights.keys()), weights=list(weights.values()), k=1)[0]
    dwell_ms = max(1_000, int(random.gauss(archetype["avg_dwell_ms"], archetype["dwell_std_ms"])))
    content_id = pick_content_id(archetype_name)
    event_timestamp = get_event_timestamp(sim_time)
    return {
        "user_id": user_id,
        "content_id": content_id,
        "event_type": event_type,
        "dwell_time_ms": dwell_ms,
        "timestamp": format_ts(event_timestamp),
    }


def touch_health_file():
    try:
        with open(HEALTH_FILE, "w") as fh:
            fh.write(str(time.time()))
    except OSError:
        pass


def main():
    logger.info(
        "Starting producer — acceleration=%.0fx, late_pct=%.1f%%, late_range=[%.0f,%.0f]s",
        TIME_ACCELERATION, LATE_EVENT_PCT * 100, LATE_OFFSET_MIN_SEC, LATE_OFFSET_MAX_SEC,
    )

    producer_conf = {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "queue.buffering.max.messages": 100_000,
        "queue.buffering.max.ms": 50,
        "batch.num.messages": 500,
        "compression.type": "lz4",
        "retries": 5,
        "retry.backoff.ms": 200,
    }

    admin = AdminClient({"bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS})
    wait_for_kafka(admin)
    ensure_topics(admin)

    producer = Producer(producer_conf)
    produce_content_metadata(producer)

    sleep_interval = 1.0 / EVENTS_PER_SECOND
    events_produced = 0
    late_events_produced = 0
    log_interval = 100
    next_log_at = log_interval

    logger.info(
        "Producing events for %d users at %.1f events/sec (sim time x%.0f).",
        len(USERS), EVENTS_PER_SECOND, TIME_ACCELERATION,
    )

    while True:
        sim_time = get_sim_time()
        user_id, archetype_name = random.choice(USERS)
        event = generate_event(user_id, archetype_name, sim_time)

        event_ts_dt = datetime.strptime(event["timestamp"], "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
        is_late = (sim_time - event_ts_dt).total_seconds() > 30

        producer.produce(
            USER_EVENTS_TOPIC,
            key=event["user_id"].encode("utf-8"),
            value=json.dumps(event).encode("utf-8"),
            on_delivery=delivery_report,
        )
        producer.poll(0)

        events_produced += 1
        if is_late:
            late_events_produced += 1

        if events_produced >= next_log_at:
            late_pct_actual = (late_events_produced / events_produced) * 100
            logger.info(
                "Produced %d events | Late: %d (%.1f%%) | Sim time: %s",
                events_produced, late_events_produced, late_pct_actual, format_ts(sim_time),
            )
            next_log_at += log_interval

        touch_health_file()
        time.sleep(sleep_interval)


if __name__ == "__main__":
    main()
