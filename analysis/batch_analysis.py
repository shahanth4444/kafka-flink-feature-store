import argparse
import json
import os
import sys
import time
from datetime import datetime, timezone, timedelta
from pathlib import Path

try:
    import pandas as pd
    PANDAS_AVAILABLE = True
except ImportError:
    print("ERROR: pandas is not installed. Run: pip install pandas")
    sys.exit(1)

try:
    from confluent_kafka import Consumer, KafkaError
    KAFKA_AVAILABLE = True
except ImportError:
    KAFKA_AVAILABLE = False

KAFKA_BOOTSTRAP = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "localhost:9092")
USER_EVENTS_TOPIC = os.environ.get("KAFKA_USER_EVENTS_TOPIC", "user-events")
FEATURE_STORE_TOPIC = os.environ.get("KAFKA_FEATURE_STORE_TOPIC", "feature-store")

EVENTS_FILE = Path("events.json")
BATCH_CSV = Path("batch_features.csv")
STREAMING_CSV = Path("streaming_features.csv")
REPORT_FILE = Path("comparison_report.txt")

WINDOW_SIZE_HOURS = 1
SLIDE_MINUTES = 5
HOP_MINUTES = 15
SAMPLE_DURATION_SEC = 30


def dump_events(output_path: Path, duration_sec: int = SAMPLE_DURATION_SEC) -> int:
    if not KAFKA_AVAILABLE:
        print("ERROR: confluent-kafka not available.")
        sys.exit(1)

    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": "batch-analysis-dump",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([USER_EVENTS_TOPIC])

    events = []
    deadline = time.monotonic() + duration_sec
    print(f"Collecting events from '{USER_EVENTS_TOPIC}' for {duration_sec}s ...")

    while time.monotonic() < deadline:
        msg = consumer.poll(timeout=1.0)
        if msg is None:
            continue
        if msg.error():
            if msg.error().code() != KafkaError._PARTITION_EOF:
                print(f"  Consumer error: {msg.error()}")
            continue
        try:
            record = json.loads(msg.value().decode("utf-8"))
            events.append(record)
        except Exception:
            pass

    consumer.close()
    output_path.write_text(json.dumps(events, indent=2))
    print(f"Dumped {len(events)} events to {output_path}")
    return len(events)


def read_feature_store(limit: int = 5000) -> list[dict]:
    if not KAFKA_AVAILABLE:
        return []

    consumer = Consumer({
        "bootstrap.servers": KAFKA_BOOTSTRAP,
        "group.id": "batch-analysis-features",
        "auto.offset.reset": "earliest",
        "enable.auto.commit": False,
    })
    consumer.subscribe([FEATURE_STORE_TOPIC])

    features: dict[str, dict] = {}
    deadline = time.monotonic() + 10.0
    count = 0

    while time.monotonic() < deadline and count < limit:
        msg = consumer.poll(timeout=1.0)
        if msg is None:
            continue
        if msg.error():
            continue
        try:
            key = msg.key().decode("utf-8") if msg.key() else ""
            val = json.loads(msg.value().decode("utf-8"))
            features[key] = val
            count += 1
        except Exception:
            pass

    consumer.close()
    return list(features.values())


def load_events(events_path: Path) -> pd.DataFrame:
    records = json.loads(events_path.read_text())
    if not records:
        raise ValueError("No events found in events.json")
    df = pd.DataFrame(records)
    df["event_time"] = pd.to_datetime(df["timestamp"], utc=True)
    df["dwell_time_ms"] = pd.to_numeric(df["dwell_time_ms"], errors="coerce").fillna(0).astype(int)
    df = df.sort_values("event_time").reset_index(drop=True)
    return df


def compute_user_tumbling_features(df: pd.DataFrame) -> pd.DataFrame:
    df = df.copy()
    df = df.set_index("event_time")

    results = []
    for user_id, user_df in df.groupby("user_id"):
        resampled = user_df.resample(f"{WINDOW_SIZE_HOURS}H", closed="left", label="right")
        for window_end, group in resampled:
            if group.empty:
                continue
            total = len(group)
            clicks = (group["event_type"] == "click").sum()
            click_rate = clicks / total if total > 0 else 0.0
            avg_dwell = group["dwell_time_ms"].mean()
            results.append({
                "entity_id": user_id,
                "window_end": window_end.strftime("%Y-%m-%dT%H:%M:%SZ"),
                "click_rate_batch": round(click_rate, 6),
                "avg_dwell_time_batch": round(avg_dwell, 2),
                "event_count": total,
            })

    return pd.DataFrame(results)


def compute_content_sliding_features(df: pd.DataFrame) -> pd.DataFrame:
    if df.empty:
        return pd.DataFrame()

    min_time = df["event_time"].min().floor(f"{SLIDE_MINUTES}min")
    max_time = df["event_time"].max().ceil(f"{HOP_MINUTES}min")

    windows = []
    t = min_time
    while t <= max_time:
        window_start = t - timedelta(minutes=HOP_MINUTES)
        window_end = t
        mask = (df["event_time"] >= window_start) & (df["event_time"] < window_end)
        window_df = df[mask]

        if not window_df.empty:
            for content_id, grp in window_df.groupby("content_id"):
                views = (grp["event_type"] == "view").sum()
                engagements = grp["event_type"].isin(["like", "share"]).sum()
                eng_rate = engagements / views if views > 0 else 0.0
                windows.append({
                    "entity_id": content_id,
                    "window_end": window_end.strftime("%Y-%m-%dT%H:%M:%SZ"),
                    "engagement_rate_batch": round(eng_rate, 6),
                    "views": int(views),
                    "engagements": int(engagements),
                })
        t += timedelta(minutes=SLIDE_MINUTES)

    return pd.DataFrame(windows)


def generate_report(batch_user: pd.DataFrame, batch_content: pd.DataFrame, streaming: list[dict]) -> str:
    lines = []
    lines.append("=" * 72)
    lines.append("BATCH vs. STREAMING FEATURE DIVERGENCE REPORT")
    lines.append(f"Generated at: {datetime.now(timezone.utc).isoformat()}")
    lines.append("=" * 72)
    lines.append("")

    streaming_df = pd.DataFrame(streaming) if streaming else pd.DataFrame()
    user_stream = streaming_df[streaming_df["feature_name"] == "click_rate"] if not streaming_df.empty else pd.DataFrame()
    content_stream = streaming_df[streaming_df["feature_name"] == "engagement_rate"] if not streaming_df.empty else pd.DataFrame()

    lines.append("SUMMARY")
    lines.append("-" * 40)
    lines.append(f"  Batch user windows computed    : {len(batch_user)}")
    lines.append(f"  Batch content windows computed : {len(batch_content)}")
    lines.append(f"  Streaming user features read   : {len(user_stream)}")
    lines.append(f"  Streaming content features read: {len(content_stream)}")
    lines.append("")

    lines.append("USER FEATURES: click_rate (tumbling 1-hour window)")
    lines.append("-" * 40)
    if not batch_user.empty and not streaming_df.empty:
        click_stream = streaming_df[streaming_df["feature_name"] == "click_rate"].copy()
        click_stream = click_stream.rename(columns={"feature_value": "click_rate_stream", "entity_id": "user_id"})
        merged = batch_user.merge(
            click_stream[["user_id", "click_rate_stream"]],
            left_on="entity_id", right_on="user_id", how="left"
        )
        merged["delta"] = (merged["click_rate_batch"] - merged["click_rate_stream"]).abs()
        avg_delta = merged["delta"].mean()
        max_delta = merged["delta"].max()
        lines.append(f"  Avg absolute delta (batch vs stream): {avg_delta:.6f}")
        lines.append(f"  Max absolute delta                  : {max_delta:.6f}")
        lines.append("")
        lines.append("  Sample (first 5 users):")
        for _, row in merged.head(5).iterrows():
            lines.append(
                f"    {row['entity_id']:<28} batch={row['click_rate_batch']:.4f}  "
                f"stream={row.get('click_rate_stream', 'N/A')}"
            )
    else:
        lines.append("  (Insufficient data for comparison)")
    lines.append("")

    lines.append("CONTENT FEATURES: engagement_rate (15-min sliding, 5-min slide)")
    lines.append("-" * 40)
    if not batch_content.empty and not streaming_df.empty:
        eng_stream = streaming_df[streaming_df["feature_name"] == "engagement_rate"].copy()
        lines.append(f"  Batch windows: {len(batch_content)}  |  Streaming records: {len(eng_stream)}")
        lines.append("")
        lines.append("  Sample batch windows (first 5):")
        for _, row in batch_content.head(5).iterrows():
            lines.append(
                f"    content={row['entity_id']:<15} end={row['window_end']}  "
                f"rate={row['engagement_rate_batch']:.4f}  views={row['views']}  eng={row['engagements']}"
            )
    else:
        lines.append("  (Insufficient data for comparison)")
    lines.append("")
    lines.append("=" * 72)
    return "\n".join(lines)


def main() -> None:
    parser = argparse.ArgumentParser(description="Batch vs Streaming Feature Analysis")
    parser.add_argument("--dump-events", action="store_true")
    parser.add_argument("--duration", type=int, default=SAMPLE_DURATION_SEC)
    args = parser.parse_args()

    if args.dump_events:
        dump_events(EVENTS_FILE, args.duration)
        print("Done. Run without --dump-events to compute the comparison report.")
        return

    if not EVENTS_FILE.exists():
        print(f"ERROR: {EVENTS_FILE} not found. Run with --dump-events first.")
        sys.exit(1)

    print("Loading events ...")
    df = load_events(EVENTS_FILE)
    print(f"  Loaded {len(df)} events spanning {df['event_time'].min()} → {df['event_time'].max()}")

    print("Computing batch user features (tumbling 1-hour windows) ...")
    batch_user = compute_user_tumbling_features(df)
    batch_user.to_csv(BATCH_CSV, index=False)
    print(f"  {len(batch_user)} user windows written to {BATCH_CSV}")

    print("Computing batch content features (15-min sliding windows) ...")
    batch_content = compute_content_sliding_features(df)
    print(f"  {len(batch_content)} content windows computed")

    print("Reading streaming features from feature-store topic ...")
    streaming = read_feature_store()
    if streaming:
        pd.DataFrame(streaming).to_csv(STREAMING_CSV, index=False)
        print(f"  {len(streaming)} streaming feature records written to {STREAMING_CSV}")
    else:
        print("  No streaming features retrieved (is the pipeline running?)")

    print("Generating comparison report ...")
    report = generate_report(batch_user, batch_content, streaming)
    REPORT_FILE.write_text(report)
    print(report)
    print(f"Report saved to {REPORT_FILE}")


if __name__ == "__main__":
    main()
