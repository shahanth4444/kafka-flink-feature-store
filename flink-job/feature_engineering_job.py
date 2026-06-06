import logging
import os
import sys
import json
from datetime import datetime, timezone

# pyrefly: ignore [missing-import]
from pyflink.datastream import StreamExecutionEnvironment
# pyrefly: ignore [missing-import]
from pyflink.table import StreamTableEnvironment, EnvironmentSettings
from pyflink.common.serialization import SimpleStringSchema
from pyflink.datastream.connectors.kafka import KafkaSource, KafkaOffsetsInitializer
from pyflink.common import WatermarkStrategy
from pyflink.common.watermark_strategy import TimestampAssigner
from pyflink.common.time import Time
from pyflink.datastream.window import TumblingEventTimeWindows, SlidingEventTimeWindows
from pyflink.datastream.functions import AggregateFunction, ProcessWindowFunction
from pyflink.common.typeinfo import Types
from pyflink.common import Row

logging.basicConfig(stream=sys.stdout, level=logging.INFO, format="%(asctime)s [%(levelname)s] %(name)s: %(message)s")
logger = logging.getLogger("FeatureEngineeringJob")

KAFKA_BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "kafka:9092")
USER_EVENTS_TOPIC = os.environ.get("KAFKA_USER_EVENTS_TOPIC", "user-events")
CONTENT_METADATA_TOPIC = os.environ.get("KAFKA_CONTENT_METADATA_TOPIC", "content-metadata")
FEATURE_STORE_TOPIC = os.environ.get("KAFKA_FEATURE_STORE_TOPIC", "feature-store")


class UserEventTimestampAssigner(TimestampAssigner):
    def extract_timestamp(self, value, record_timestamp):
        ts_str = value['timestamp']
        dt = datetime.strptime(ts_str, "%Y-%m-%dT%H:%M:%SZ").replace(tzinfo=timezone.utc)
        return int(dt.timestamp() * 1000)


class MyUserFeatureAggregator(AggregateFunction):
    def create_accumulator(self):
        return [0, 0, 0, 0]

    def add(self, value, accumulator):
        if value['event_type'] == 'click':
            accumulator[0] += 1
        accumulator[1] += 1
        if value['event_type'] == 'view':
            accumulator[2] += value.get('dwell_time_ms', 0)
            accumulator[3] += 1
        return accumulator

    def get_result(self, accumulator):
        click_rate = accumulator[0] / accumulator[1] if accumulator[1] > 0 else 0.0
        avg_dwell = accumulator[2] / accumulator[3] if accumulator[3] > 0 else 0.0
        return click_rate, avg_dwell

    def merge(self, acc_a, acc_b):
        return [acc_a[0] + acc_b[0], acc_a[1] + acc_b[1], acc_a[2] + acc_b[2], acc_a[3] + acc_b[3]]


class MyProcessUserFeature(ProcessWindowFunction):
    def process(self, key, context, elements):
        element = next(iter(elements))
        click_rate, avg_dwell = element
        window_end_ms = context.window().end
        window_end_str = datetime.fromtimestamp(window_end_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        return [
            json.dumps({
                "entity_id": key,
                "feature_name": "click_rate",
                "feature_value": float(click_rate),
                "computed_at": window_end_str
            }),
            json.dumps({
                "entity_id": key,
                "feature_name": "avg_dwell_time",
                "feature_value": float(avg_dwell),
                "computed_at": window_end_str
            })
        ]


class MyContentFeatureAggregator(AggregateFunction):
    def create_accumulator(self):
        return [0, 0]

    def add(self, value, accumulator):
        if value['event_type'] == 'view':
            accumulator[0] += 1
        elif value['event_type'] in ('like', 'share'):
            accumulator[1] += 1
        return accumulator

    def get_result(self, accumulator):
        return accumulator

    def merge(self, acc_a, acc_b):
        return [acc_a[0] + acc_b[0], acc_a[1] + acc_b[1]]


class MyProcessContentFeature(ProcessWindowFunction):
    def process(self, key, context, elements):
        element = next(iter(elements))
        views, engagements = element
        window_end_ms = context.window().end
        window_end_str = datetime.fromtimestamp(window_end_ms / 1000.0, tz=timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        engagement_rate = engagements / views if views > 0 else 0.0
        return [
            json.dumps({
                "entity_id": key,
                "feature_name": "engagement_rate",
                "feature_value": float(engagement_rate),
                "computed_at": window_end_str
            }),
            json.dumps({
                "entity_id": key,
                "feature_name": "view_count",
                "feature_value": float(views),
                "computed_at": window_end_str
            })
        ]


def parse_json(msg):
    try:
        return json.loads(msg)
    except Exception:
        return None


def feature_json_to_row(msg):
    d = json.loads(msg)
    return Row(
        f"{d['entity_id']}:{d['feature_name']}",
        d['entity_id'],
        d['feature_name'],
        d['feature_value'],
        d['computed_at']
    )


def main():
    env = StreamExecutionEnvironment.get_execution_environment()
    env.enable_checkpointing(10000)
    
    settings = EnvironmentSettings.in_streaming_mode()
    t_env = StreamTableEnvironment.create(stream_execution_environment=env, environment_settings=settings)

    if False:
        t_env.get_config().set("pipeline.time-characteristic", "EventTime")
    t_env.get_config().set("pipeline.auto-watermark-interval", "1000 ms")
    t_env.get_config().set("table.exec.source.idle-timeout", "1000 ms")
    t_env.get_config().set("table.exec.state.ttl", "86400000")
    t_env.get_config().set("table.local-time-zone", "UTC")

    kafka_source = KafkaSource.builder() \
        .set_bootstrap_servers(KAFKA_BOOTSTRAP_SERVERS) \
        .set_topics(USER_EVENTS_TOPIC) \
        .set_group_id("flink-feature-engineering") \
        .set_starting_offsets(KafkaOffsetsInitializer.earliest()) \
        .set_value_only_deserializer(SimpleStringSchema()) \
        .build()

    raw_stream = env.from_source(kafka_source, WatermarkStrategy.no_watermarks(), "Kafka Source")
    parsed_stream = raw_stream.map(parse_json, output_type=Types.PICKLED_BYTE_ARRAY()).filter(lambda x: x is not None)

    from pyflink.common import Duration
    watermark_strategy = WatermarkStrategy.for_bounded_out_of_orderness(Duration.of_seconds(30)) \
        .with_timestamp_assigner(UserEventTimestampAssigner())

    user_events = parsed_stream.assign_timestamps_and_watermarks(watermark_strategy)

    user_features = user_events \
        .key_by(lambda event: event['user_id']) \
        .window(TumblingEventTimeWindows.of(Time.hours(1))) \
        .aggregate(MyUserFeatureAggregator(), MyProcessUserFeature(),
                   accumulator_type=Types.PICKLED_BYTE_ARRAY(),
                   output_type=Types.STRING())

    content_features = user_events \
        .key_by(lambda event: event['content_id']) \
        .window(SlidingEventTimeWindows.of(Time.minutes(15), Time.minutes(5))) \
        .aggregate(MyContentFeatureAggregator(), MyProcessContentFeature(),
                   accumulator_type=Types.PICKLED_BYTE_ARRAY(),
                   output_type=Types.STRING())

    t_env.execute_sql(f"""
        CREATE TABLE content_metadata (
            content_id         STRING,
            category           STRING,
            creator_id         STRING,
            publish_timestamp  STRING,
            publish_time       AS TO_TIMESTAMP(publish_timestamp, 'yyyy-MM-dd''T''HH:mm:ss''Z'''),
            WATERMARK FOR publish_time AS publish_time - INTERVAL '1' SECOND
        ) WITH (
            'connector'                    = 'kafka',
            'topic'                        = '{CONTENT_METADATA_TOPIC}',
            'properties.bootstrap.servers' = '{KAFKA_BOOTSTRAP_SERVERS}',
            'properties.group.id'          = 'flink-metadata-reader',
            'scan.startup.mode'            = 'earliest-offset',
            'format'                       = 'json',
            'json.ignore-parse-errors'     = 'true'
        )
    """)

    t_env.execute_sql(f"""
        CREATE TABLE feature_store_sink (
            message_key    STRING,
            entity_id      STRING,
            feature_name   STRING,
            feature_value  DOUBLE,
            computed_at    STRING,
            PRIMARY KEY (message_key) NOT ENFORCED
        ) WITH (
            'connector'                    = 'upsert-kafka',
            'topic'                        = '{FEATURE_STORE_TOPIC}',
            'properties.bootstrap.servers' = '{KAFKA_BOOTSTRAP_SERVERS}',
            'key.format'                   = 'raw',
            'value.format'                 = 'json',
            'value.fields-include'         = 'EXCEPT_KEY'
        )
    """)

    ds_features_row = user_features.union(content_features).map(
        feature_json_to_row,
        output_type=Types.ROW_NAMED(
            ['message_key', 'entity_id', 'feature_name', 'feature_value', 'computed_at'],
            [Types.STRING(), Types.STRING(), Types.STRING(), Types.DOUBLE(), Types.STRING()]
        )
    )

    t_env.create_temporary_view("ds_features_view", ds_features_row)

    t_env.execute_sql(f"""
        CREATE TABLE user_events_source (
            user_id        STRING,
            content_id     STRING,
            event_type     STRING,
            dwell_time_ms  BIGINT,
            `timestamp`    STRING,
            event_time     AS TO_TIMESTAMP(`timestamp`, 'yyyy-MM-dd''T''HH:mm:ss''Z'''),
            proc_time      AS PROCTIME(),
            WATERMARK FOR event_time AS event_time - INTERVAL '30' SECOND
        ) WITH (
            'connector'                    = 'kafka',
            'topic'                        = '{USER_EVENTS_TOPIC}',
            'properties.bootstrap.servers' = '{KAFKA_BOOTSTRAP_SERVERS}',
            'properties.group.id'          = 'flink-feature-engineering-sql',
            'scan.startup.mode'            = 'earliest-offset',
            'format'                       = 'json',
            'json.ignore-parse-errors'     = 'true'
        )
    """)

    CATEGORY_AFFINITY_SQL = """
        INSERT INTO feature_store_sink
        SELECT
            CONCAT(ue.user_id, ':category_affinity_score_', cm.category)                                     AS message_key,
            ue.user_id                                                                                   AS entity_id,
            CONCAT('category_affinity_score_', cm.category)                                                   AS feature_name,
            CAST(COUNT(*) AS DOUBLE)                                                                     AS feature_value,
            DATE_FORMAT(
                TUMBLE_END(ue.event_time, INTERVAL '1' HOUR),
                'yyyy-MM-dd''T''HH:mm:ss''Z'''
            )                                                                                            AS computed_at
        FROM user_events_source AS ue
        JOIN content_metadata AS cm ON ue.content_id = cm.content_id
        GROUP BY
            TUMBLE(ue.event_time, INTERVAL '1' HOUR),
            ue.user_id,
            cm.category
    """

    stmt_set = t_env.create_statement_set()
    stmt_set.add_insert_sql(CATEGORY_AFFINITY_SQL)
    stmt_set.add_insert_sql("""
        INSERT INTO feature_store_sink
        SELECT message_key, entity_id, feature_name, feature_value, computed_at
        FROM ds_features_view
    """)

    table_result = stmt_set.execute()
    job_client = table_result.get_job_client()
    if job_client is not None:
        logger.info("Job submitted. Job ID: %s", job_client.get_job_id())
    else:
        logger.info("Job submitted.")


if __name__ == "__main__":
    main()
