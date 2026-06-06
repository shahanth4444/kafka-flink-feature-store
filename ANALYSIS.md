# ANALYSIS

## Batch vs. Streaming Divergence

When comparing the feature values computed by the real-time Flink streaming pipeline against the static batch computation (via `analysis/batch_analysis.py`), several expected divergences emerge due to the fundamental differences in processing semantics:

1. **Window Alignment and Triggers**: 
   - **Streaming**: Flink's `TumblingEventTimeWindows` are aligned to the epoch. A 1-hour tumbling window (e.g., 10:00 to 11:00) fires exactly when the event-time watermark passes 11:00.
   - **Batch**: Pandas' `resample` method might align windows differently based on the exact start and end bounds of the static DataFrame. If the batch script aligns windows to the first event's timestamp rather than absolute epoch hours, the boundary events will shift, causing divergent `click_rate` and `avg_dwell_time` values.

2. **Late Event Discarding**:
   - **Streaming**: The Flink pipeline is configured with `WatermarkStrategy.forBoundedOutOfOrderness(Duration.ofSeconds(30))`. Any event arriving more than 30 seconds behind the current watermark is permanently dropped from the window computation (captured by the `late_events_dropped` metric).
   - **Batch**: The batch script has access to the entire dataset at once and sorts it globally by `event_time`. It perfectly includes all late events in their respective windows because it does not have a concept of watermarks or processing-time delays. Therefore, the batch feature values represent the "ground truth", while the streaming values are an approximation optimized for low latency.

3. **Stream-Table Join Materialization**:
   - **Streaming**: The `category_affinity_score` is computed by joining the fast `user-events` stream with the static `content-metadata` table. Flink maintains this join state over time.
   - **Batch**: Batch processing natively performs a standard relational join without maintaining temporal state, meaning it doesn't suffer from the potential watermark blocking that requires `table.exec.source.idle-timeout` in a streaming context.

These divergences highlight the classic trade-off in ML feature engineering: streaming pipelines sacrifice perfect accuracy (by dropping late events) to achieve the sub-second freshness required for real-time recommendation models.

## Late Event Handling

The pipeline explicitly handles late data through its Watermarking strategy and Window semantics. The producer is configured to generate 6% of events with a deliberate lag of 35-90 seconds to simulate network delays.

**Implementation**:
The `user-events` stream uses a bounded out-of-orderness watermark:
```python
watermark_strategy = WatermarkStrategy.for_bounded_out_of_orderness(timedelta(seconds=30)) \
    .with_idleness(timedelta(seconds=5)) \
    .with_timestamp_assigner(UserEventTimestampAssigner())
```

**Behavior and Evidence**:
- Flink's event-time clock (the watermark) advances dynamically. If the latest event seen is at `T = 12:00:00`, the watermark is `11:59:30`. 
- If a late event arrives with `event_time = 11:59:00` (60 seconds delayed), it is **rejected** because it is older than the current watermark (`11:59:00 < 11:59:30`).
- This rejection is observable in the Dashboard metrics under **"Late Events Dropped"**, which continuously increments as the simulation runs.

**Impact of Tolerance**:
By setting the tolerance to 30 seconds, the pipeline achieves a balance:
- **Low Tolerance (e.g., 5s)**: Features would be published faster, but many valid (slightly delayed) events would be dropped, decreasing feature accuracy.
- **High Tolerance (e.g., 5m)**: Features would be highly accurate (capturing almost all late events), but downstream ML models would have to wait an extra 5 minutes for the window to close and emit the feature, destroying the "real-time" aspect of the system.
- If an event arrives *after* its 1-hour tumbling window has completely closed and the watermark has passed it, Flink's default window operator behaviour discards it silently, ensuring the state backend doesn't grow infinitely.
