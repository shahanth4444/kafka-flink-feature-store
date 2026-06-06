# Real-Time ML Feature Engineering Pipeline

A production-style, real-time feature engineering pipeline using **Apache Kafka** and **Apache Flink** (PyFlink). The system ingests simulated user interaction events, computes ML features in real time using tumbling windows, sliding windows, and stream-table joins, and publishes results to a compacted Kafka feature store. An observability dashboard provides live visibility into pipeline health.

---

## Architecture

```
[Producer]──►[user-events]──►┐
                              ├──► [Apache Flink Job] ──► [feature-store] ──► [Dashboard]
[Producer]──►[content-metadata]►┘                          (compacted)         (WebSocket)
```

| Component | Technology | Role |
|---|---|---|
| **Zookeeper** | bitnami/zookeeper:3.8 | Kafka coordination |
| **Kafka** | bitnami/kafka:3.4 | Event bus + feature store backend |
| **Kafka Setup** | bitnami/kafka:3.4 | Creates topics with correct configs |
| **Flink Job Manager** | flink:1.17 + PyFlink | Distributes job tasks |
| **Flink Task Manager** | flink:1.17 + PyFlink | Executes window computations |
| **Flink Job Submitter** | flink:1.17 + PyFlink | Submits job on startup |
| **Producer** | Python 3.11 | Simulates 15 users, seeds 50 content items |
| **Dashboard** | FastAPI + vanilla JS | Real-time feature viewer (WebSocket) |

---

## Quick Start

### Prerequisites

- **Docker** ≥ 24.0 with **Docker Compose** v2 plugin  
- At least **4 GB of RAM** allocated to Docker  
- Internet access for the initial image/JAR pull  

### 1. Clone and configure

```bash
git clone <your-repo-url>
cd "Real-Time ML Feature Engineering"

# Create your local .env from the example
cp .env.example .env
# The defaults work out-of-the-box; edit only if you need custom ports/topics
```

### 2. Start the pipeline

```bash
docker-compose up --build -d
```

This single command:
1. Builds custom images for the producer, Flink job, and dashboard
2. Downloads `flink-sql-connector-kafka-3.0.2-1.17.jar` from Maven Central
3. Starts all 8 services in the correct dependency order
4. Creates Kafka topics with the required compaction configurations
5. Seeds content metadata, starts event production, and submits the Flink job

### 3. Monitor startup (≈ 3–5 minutes first time)

```bash
# Watch all service health in one view
docker-compose ps

# Follow logs for specific services
docker-compose logs -f producer
docker-compose logs -f flink-job-submitter
docker-compose logs -f flink-taskmanager
```

All services should report **healthy** within 5 minutes. You can also watch the Flink Web UI at **http://localhost:8081** — once the job is submitted you will see one RUNNING job with 4 operators.

### 4. Open the dashboard

Navigate to **http://localhost:8080** in your browser.

Enter `binge_watcher_001` in the Entity Viewer to see real-time features for the test user. Enter `content_001` to see content features. Features appear after the **first Flink window fires** (approximately 1 real minute with the default 60× time acceleration).

---

## Environment Variables

All variables are documented in [`.env.example`](.env.example). Key settings:

| Variable | Default | Description |
|---|---|---|
| `PRODUCER_TIME_ACCELERATION` | `60` | Simulation speedup (1 real sec = N sim secs) |
| `PRODUCER_LATE_EVENT_PCT` | `0.06` | Fraction of events that are deliberately late |
| `PRODUCER_LATE_OFFSET_MIN_SEC` | `35` | Minimum late offset (sim seconds) |
| `PRODUCER_LATE_OFFSET_MAX_SEC` | `90` | Maximum late offset (sim seconds) |
| `DASHBOARD_PORT` | `8080` | Host port for the dashboard |

---

## Kafka Topics

| Topic | Partitions | Cleanup Policy | Purpose |
|---|---|---|---|
| `user-events` | 3 | delete | Raw user interaction events |
| `content-metadata` | 1 | **compact** | Content lookup table (KTable) |
| `feature-store` | 3 | **compact** | Computed ML features (key = `entity_id:feature_name`) |
| `pipeline-metrics` | 1 | delete | Reserved for future metric sinks |

### Verify topic configuration

```bash
# Inspect cleanup.policy for compacted topics
docker exec ml-kafka kafka-topics.sh \
  --bootstrap-server localhost:9092 \
  --describe \
  --topic feature-store
```

---

## Flink Features Computed

| Feature | Entity | Window | SQL construct |
|---|---|---|---|
| `click_rate` | user_id | 1-hour tumbling | `TUMBLE(..., INTERVAL '1' HOUR)` |
| `avg_dwell_time` | user_id | 1-hour tumbling | `TUMBLE(..., INTERVAL '1' HOUR)` |
| `engagement_rate` | content_id | 15-min / 5-min slide | `HOP(..., INTERVAL '5' MINUTE, INTERVAL '15' MINUTE)` |
| `category_affinity_<cat>` | user_id | 1-hour tumbling + JOIN | Lookup join on `content_metadata` |

### Watermark strategy

```sql
WATERMARK FOR event_time AS event_time - INTERVAL '30' SECOND
```

Equivalent DataStream API: `WatermarkStrategy.forBoundedOutOfOrderness(Duration.ofSeconds(30))`

---

## Batch Analysis

```bash
# Dump events from Kafka (run while pipeline is active)
docker exec ml-producer python3 /app/producer.py  # already running
# From host with Python + pandas + confluent-kafka installed:
pip install pandas confluent-kafka
cd analysis
KAFKA_BOOTSTRAP_SERVERS=localhost:9092 python3 batch_analysis.py --dump-events
python3 batch_analysis.py
# Outputs: batch_features.csv, streaming_features.csv, comparison_report.txt
```

See [`ANALYSIS.md`](ANALYSIS.md) for the full divergence analysis.

---

## Submission Identifiers

The [`submission.json`](submission.json) file identifies the test entities used by the automated evaluator:

```json
{
  "test_user_id": "binge_watcher_001",
  "test_content_id": "content_001"
}
```

`binge_watcher_001` is one of 15 actively simulated users; it will have `click_rate`, `avg_dwell_time`, and `category_affinity_*` features in the store. `content_001` belongs to the `sci-fi` category and will have `engagement_rate` updated every 5 real seconds (= 5 simulated minutes at 60×).

---

## Stopping and Cleanup

```bash
# Stop all services
docker-compose down

# Remove volumes (resets Kafka and ZooKeeper state)
docker-compose down -v
```

---

## Troubleshooting

| Symptom | Likely cause | Fix |
|---|---|---|
| `kafka-setup` stays unhealthy | Kafka broker still starting | Wait 2–3 more minutes; `docker-compose logs kafka` |
| Flink job not RUNNING after 5 min | JAR download failed in build | Check build log; ensure internet access |
| Dashboard shows no features | Flink windows haven't fired yet | Wait ~1 real minute (first window) |
| `numLateRecordsDropped` stays 0 | Producer just started | Wait for 2nd simulated hour; late drops accumulate |
| Dashboard "Flink: UNKNOWN" | Flink job submitter still waiting | Check `docker-compose logs flink-job-submitter` |
