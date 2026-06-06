#!/usr/bin/env bash
set -euo pipefail

JOBMANAGER_HOST="${FLINK_JOBMANAGER_HOST:-flink-jobmanager}"
JOBMANAGER_PORT="${FLINK_JOBMANAGER_PORT:-8081}"
JOBMANAGER_URL="http://${JOBMANAGER_HOST}:${JOBMANAGER_PORT}"
KAFKA_BOOTSTRAP="${KAFKA_BOOTSTRAP_SERVERS:-kafka:9092}"
USER_EVENTS_TOPIC="${KAFKA_USER_EVENTS_TOPIC:-user-events}"
CONTENT_METADATA_TOPIC="${KAFKA_CONTENT_METADATA_TOPIC:-content-metadata}"
FEATURE_STORE_TOPIC="${KAFKA_FEATURE_STORE_TOPIC:-feature-store}"

cat >> /opt/flink/conf/flink-conf.yaml << CONF
jobmanager.rpc.address: ${JOBMANAGER_HOST}
rest.address: ${JOBMANAGER_HOST}
rest.port: ${JOBMANAGER_PORT}
CONF

echo "[submitter] Waiting for Flink Job Manager at ${JOBMANAGER_URL} ..."
until curl -sf "${JOBMANAGER_URL}/overview" > /dev/null 2>&1; do
    sleep 3
done
echo "[submitter] Flink Job Manager is ready."

echo "[submitter] Waiting for Kafka topics ..."
MAX_WAIT=120
ELAPSED=0
while true; do
    TOPIC_LIST=$(python3 -c "
from confluent_kafka.admin import AdminClient
a = AdminClient({'bootstrap.servers': '${KAFKA_BOOTSTRAP}'})
topics = a.list_topics(timeout=5).topics
print(' '.join(topics.keys()))
" 2>/dev/null || echo "")

    MISSING=0
    for topic in "${USER_EVENTS_TOPIC}" "${CONTENT_METADATA_TOPIC}" "${FEATURE_STORE_TOPIC}"; do
        if ! echo "${TOPIC_LIST}" | grep -qw "${topic}"; then
            MISSING=1
            break
        fi
    done

    if [ "${MISSING}" -eq 0 ]; then
        echo "[submitter] All required Kafka topics are present."
        break
    fi

    if [ "${ELAPSED}" -ge "${MAX_WAIT}" ]; then
        echo "[submitter] ERROR: Kafka topics not ready after ${MAX_WAIT}s."
        exit 1
    fi

    sleep 3
    ELAPSED=$((ELAPSED + 3))
done

EXISTING=$(curl -sf "${JOBMANAGER_URL}/jobs" | python3 -c "
import sys, json
jobs = json.load(sys.stdin).get('jobs', [])
running = [j['id'] for j in jobs if j.get('status') == 'RUNNING']
print(running[0] if running else '')
" 2>/dev/null || echo "")

if [ -n "${EXISTING}" ]; then
    echo "[submitter] Job already RUNNING: ${EXISTING}. Monitoring..."
    while true; do
        sleep 30
    done
fi

sleep 5

echo "[submitter] Submitting PyFlink feature engineering job ..."
/opt/flink/bin/flink run \
    -m "${JOBMANAGER_HOST}:${JOBMANAGER_PORT}" \
    --detached \
    --python /opt/flink/job/feature_engineering_job.py

echo "[submitter] Job submitted successfully."

while true; do
    sleep 30
done
