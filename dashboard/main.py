import asyncio
import json
import logging
import os
import sys
import threading
import time
from collections import deque
from datetime import datetime, timezone
from typing import Any

import httpx
from confluent_kafka import Consumer, KafkaError
from dotenv import load_dotenv
from fastapi import FastAPI, WebSocket, WebSocketDisconnect
from fastapi.responses import FileResponse, JSONResponse
from fastapi.staticfiles import StaticFiles

load_dotenv()
logging.basicConfig(stream=sys.stdout, level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger("Dashboard")

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
FEATURE_STORE_TOPIC = os.environ.get("KAFKA_FEATURE_STORE_TOPIC", "feature-store")
FLINK_JOBMANAGER_HOST = os.environ.get("FLINK_JOBMANAGER_HOST", "flink-jobmanager")
FLINK_JOBMANAGER_PORT = os.environ.get("FLINK_JOBMANAGER_PORT", "8081")
FLINK_BASE_URL = f"http://{FLINK_JOBMANAGER_HOST}:{FLINK_JOBMANAGER_PORT}"
METRICS_POLL_INTERVAL = 5.0
FEED_CAPACITY = 200

_features: dict[str, dict[str, dict[str, Any]]] = {}
_features_lock = threading.Lock()

_metrics: dict[str, Any] = {
    "late_events_dropped": 0,
    "watermark_lag_seconds": None,
    "flink_job_status": "UNKNOWN",
    "total_features_stored": 0,
    "last_feature_update": None,
}
_metrics_lock = threading.Lock()

_feature_feed: deque = deque(maxlen=FEED_CAPACITY)
_feed_lock = threading.Lock()

_ws_clients: set[WebSocket] = set()
_ws_lock = asyncio.Lock()

_event_loop: asyncio.AbstractEventLoop | None = None

_feature_last_seen: dict[str, float] = {}
_freshness_lock = threading.Lock()

app = FastAPI(title="ML Feature Pipeline Dashboard", version="1.0.0")
app.mount("/static", StaticFiles(directory="static"), name="static")


@app.get("/")
async def serve_index():
    return FileResponse("static/index.html")


@app.get("/health")
async def health():
    return JSONResponse({"status": "ok", "kafka_topic": FEATURE_STORE_TOPIC})


@app.get("/api/features/{entity_id}")
async def get_features(entity_id: str):
    with _features_lock:
        entity_features = dict(_features.get(entity_id, {}))
    return JSONResponse({"entity_id": entity_id, "features": entity_features, "count": len(entity_features)})


@app.get("/api/metrics")
async def get_metrics():
    now = time.time()
    with _metrics_lock:
        result = dict(_metrics)
    with _freshness_lock:
        for feature_name, last_ts in _feature_last_seen.items():
            result[f"{feature_name}_freshness_seconds"] = round(now - last_ts, 1)
    return JSONResponse(result)


@app.websocket("/ws")
async def websocket_endpoint(websocket: WebSocket):
    await websocket.accept()
    async with _ws_lock:
        _ws_clients.add(websocket)
    logger.info("WebSocket client connected. Total: %d", len(_ws_clients))
    try:
        with _features_lock:
            snapshot = dict(_features)
        with _metrics_lock:
            metrics_snapshot = dict(_metrics)
        with _feed_lock:
            feed_snapshot = list(_feature_feed)
        await websocket.send_json({
            "type": "snapshot",
            "features": snapshot,
            "metrics": metrics_snapshot,
            "feed": feed_snapshot,
        })
        while True:
            await asyncio.sleep(30)
            await websocket.send_json({"type": "ping"})
    except (WebSocketDisconnect, Exception):
        pass
    finally:
        async with _ws_lock:
            _ws_clients.discard(websocket)
        logger.info("WebSocket client disconnected. Total: %d", len(_ws_clients))


def _broadcast_sync(payload: dict) -> None:
    if _event_loop is None or not _ws_clients:
        return

    async def _do_broadcast():
        dead: set[WebSocket] = set()
        async with _ws_lock:
            clients = set(_ws_clients)
        for ws in clients:
            try:
                await ws.send_json(payload)
            except Exception:
                dead.add(ws)
        if dead:
            async with _ws_lock:
                _ws_clients.difference_update(dead)

    asyncio.run_coroutine_threadsafe(_do_broadcast(), _event_loop)


def _kafka_consumer_thread() -> None:
    conf = {
        "bootstrap.servers": KAFKA_BOOTSTRAP_SERVERS,
        "group.id": "dashboard-consumer",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": True,
    }
    consumer = Consumer(conf)
    consumer.subscribe([FEATURE_STORE_TOPIC])
    logger.info("Kafka consumer subscribed to '%s'.", FEATURE_STORE_TOPIC)

    while True:
        msg = consumer.poll(timeout=1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() == KafkaError._PARTITION_EOF:
                continue
            logger.error("Kafka consumer error: %s", msg.error())
            continue

        try:
            raw_value = msg.value()
            if raw_value is None:
                continue
            record: dict = json.loads(raw_value.decode("utf-8"))

            entity_id = record.get("entity_id", "")
            feature_name = record.get("feature_name", "")
            feature_value = record.get("feature_value")
            computed_at = record.get("computed_at", "")

            if not entity_id or not feature_name:
                continue

            feature_record = {"feature_value": feature_value, "computed_at": computed_at}

            with _features_lock:
                if entity_id not in _features:
                    _features[entity_id] = {}
                _features[entity_id][feature_name] = feature_record
                total = sum(len(v) for v in _features.values())

            now_ts = time.time()
            with _freshness_lock:
                _feature_last_seen[feature_name] = now_ts

            feed_entry = {
                "entity_id": entity_id,
                "feature_name": feature_name,
                "feature_value": feature_value,
                "computed_at": computed_at,
                "received_at": datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ"),
            }
            with _feed_lock:
                _feature_feed.appendleft(feed_entry)

            with _metrics_lock:
                _metrics["total_features_stored"] = total
                _metrics["last_feature_update"] = feed_entry["received_at"]

            _broadcast_sync({
                "type": "feature_update",
                "entity_id": entity_id,
                "feature_name": feature_name,
                "feature_value": feature_value,
                "computed_at": computed_at,
                "received_at": feed_entry["received_at"],
                "total_features": total,
            })

        except (json.JSONDecodeError, KeyError, AttributeError) as exc:
            logger.debug("Skipping malformed message: %s", exc)


async def _flink_metrics_poller() -> None:
    async with httpx.AsyncClient(timeout=5.0) as client:
        while True:
            await asyncio.sleep(METRICS_POLL_INTERVAL)
            try:
                jobs_resp = await client.get(f"{FLINK_BASE_URL}/jobs")
                jobs_resp.raise_for_status()
                jobs = jobs_resp.json().get("jobs", [])
                running_job = next((j for j in jobs if j.get("status") == "RUNNING"), None)

                if not running_job:
                    with _metrics_lock:
                        _metrics["flink_job_status"] = "NOT RUNNING"
                    continue

                job_id = running_job["id"]
                with _metrics_lock:
                    _metrics["flink_job_status"] = "RUNNING"

                vertices_resp = await client.get(f"{FLINK_BASE_URL}/jobs/{job_id}/vertices")
                vertices = vertices_resp.json().get("vertices", [])

                total_late = 0
                min_watermark_ms: int | None = None

                for vertex in vertices:
                    vid = vertex["id"]
                    try:
                        m_resp = await client.get(
                            f"{FLINK_BASE_URL}/jobs/{job_id}/vertices/{vid}/metrics",
                            params={"get": "numLateRecordsDropped,currentOutputWatermark"},
                        )
                        for m in m_resp.json():
                            mid = m.get("id", "")
                            val_str = m.get("value", "0")
                            if mid == "numLateRecordsDropped":
                                try:
                                    total_late += int(val_str)
                                except ValueError:
                                    pass
                            elif mid == "currentOutputWatermark":
                                try:
                                    wm_ms = int(val_str)
                                    if wm_ms > 0:
                                        if min_watermark_ms is None or wm_ms < min_watermark_ms:
                                            min_watermark_ms = wm_ms
                                except ValueError:
                                    pass
                    except Exception:
                        pass

                now_ms = int(time.time() * 1000)
                watermark_lag = (
                    round((now_ms - min_watermark_ms) / 1000, 1)
                    if min_watermark_ms is not None and min_watermark_ms > 0
                    else None
                )

                with _metrics_lock:
                    _metrics["late_events_dropped"] = total_late
                    _metrics["watermark_lag_seconds"] = watermark_lag

                _broadcast_sync({"type": "metrics_update", "metrics": dict(_metrics)})

            except Exception as exc:
                logger.debug("Flink metrics poll failed: %s", exc)


@app.on_event("startup")
async def startup_event():
    global _event_loop
    _event_loop = asyncio.get_event_loop()
    consumer_thread = threading.Thread(target=_kafka_consumer_thread, daemon=True, name="kafka-consumer")
    consumer_thread.start()
    logger.info("Kafka consumer thread started.")
    asyncio.create_task(_flink_metrics_poller())
    logger.info("Flink metrics poller task started.")
