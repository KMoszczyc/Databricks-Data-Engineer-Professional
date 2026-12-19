---
exam_sections: [1, 2, 4, 5]
priority: 1
status: complete
tags: [databricks, de-pro, structured-streaming, cdf, stateful]
---

# Structured Streaming

*Note: Specific defaults and feature support (such as RocksDB defaults, Serverless DataFrame caching, Automatic CDF, and Real-Time Mode) vary by Databricks Runtime version and compute type. For Auto Loader (`cloudFiles` / `STREAM read_files`) specifics, see [[03 - Auto Loader]].*

## Universal Rules (Memorize First)

1. **Structured Streaming vs. Lakeflow Pipelines (LDP):** Choose **LDP** ([[01 - Lakeflow Declarative Pipelines]]) for declarative Medallion ETL, built-in `AUTO CDC` (SCD1/2), managed expectations, materialized views, and automatic DAG orchestration. Choose **Structured Streaming** when you need custom non-Delta sinks (Kafka, JDBC, REST via `foreachBatch`), arbitrary stateful processing (`transformWithState`), or fine-grained micro-batch control.
2. **Delta Sink Output Modes:** Native Delta streaming sinks accept **`append`** (with watermark for aggregations) and **`complete`** (never evicts state even with a watermark!). **`update`** is rejected by native Delta sinks — wrap `MERGE INTO` inside `foreachBatch`.
3. **Checkpoint Immutability:** Every streaming query requires a unique `checkpointLocation`. Existing checkpoint offsets silently override startup options (`startingVersion`, `startingOffsets`, `cloudFiles.includeExistingFiles`) — use a brand-new checkpoint (and rotate `txnAppId`) to replay or change stateful logic.
4. **`foreachBatch` Is At-Least-Once:** Native Delta sinks are automatically exactly-once, whereas `foreachBatch` can replay batches on failure. Use `txnAppId` + `txnVersion = batch_id` on Delta appends (and deduplicate/make idempotent for `MERGE`).
5. **No Duplicate Auto Loader Rules Here:** All cloud file ingestion traps (`schemaLocation`, `schemaEvolutionMode`, File Events, `cloudFiles.maxFilesPerTrigger`, `_rescued_data`, `cleanSource`) live in [[03 - Auto Loader]].

---

## Tier 1: Must Know

| Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Outcome Tag, Why & Key Caveat |
| :--- | :--- | :--- | :--- |
| **Watermarks & Modes** | `outputMode("append")` on aggregation missing watermark or window in `groupBy` | `events.withWatermark("ts", "10m")`<br>`.groupBy(F.window("ts", "10m"), "region").count()`<br>`.writeStream.outputMode("append")...` | **`[ERROR]`** — Throws `AnalysisException` unless the watermarked column or a window on it is in `groupBy` so Spark knows when a window can finalize. |
| **Watermarks & Modes** | `outputMode("update")` directly to Delta sink | `agg_df.writeStream.foreachBatch(upsert_fn)`<br>`.outputMode("update").option("checkpointLocation", chk).start()` | **`[ERROR]`** — Native Delta streaming sink accepts only `append` or `complete`. Wrap a `MERGE` inside `foreachBatch` to emit live updates. |
| **Watermarks & Modes** | `outputMode("complete")` vs `update` on aggregations | Use `complete` only for tiny aggregated tables (or switch to a Materialized View); never on non-aggregated streams. | **`[SUBOPTIMAL: Memory / OOM]`** — `complete` fails without an aggregation, overwrites the entire Delta table every batch, and **ignores watermarks for state eviction** (holds all keys forever). |
| **Dedup & State** | Retries carry **different `event_time`s** vs **same `event_time`** vs **global dedup** | Different timestamps: `.withWatermark("ts", "15m").dropDuplicatesWithinWatermark(["id"])`<br>Same timestamp: `.withWatermark("ts", "15m").dropDuplicates(["id", "ts"])`<br>Global (months): batch dedup + insert-only `MERGE` in `foreachBatch` | **`[SUBOPTIMAL: OOM]`** — `dropDuplicates(["id"])` ignores the watermark and leaks state forever; adding `ts` bounds state but misses retries with new timestamps. Set watermark delay longer than max retry gap. |
| **Mutable Delta / CDF** | Plain `readStream` on a Delta table receiving `UPDATE`/`DELETE`/`MERGE` | `ALTER TABLE t SET TBLPROPERTIES (delta.enableChangeDataFeed = true);`<br>`spark.readStream.option("readChangeFeed", "true").table("t")` | **`[ERROR]`** — Standard Delta `readStream` assumes append-only commits (`dataChange: true` adds only) and fails on non-append commits (`OPTIMIZE` uses `dataChange: false` and is safely ignored). |
| **Mutable Delta / CDF** | `skipChangeCommits`, `ignoreChanges`, or `ignoreDeletes` traps | Prefer `readChangeFeed=true` + filter `_change_type == "insert"` | **`[SILENT BUG]`** — `skipChangeCommits` skips **whole commits** (a mixed `MERGE` silently drops new inserts). `ignoreChanges` re-emits **entire touched files** (duplicates). `ignoreDeletes` only works on full-partition deletes. |
| **Mutable Delta / CDF** | Feeding CDF directly into `AUTO CDC` or upserts | `spark.readStream.option("readChangeFeed", "true").table("t")`<br>`.filter(F.col("_change_type") != "update_preimage")` | **`[SILENT BUG]`** — CDF emits `insert`, `update_preimage`, `update_postimage`, `delete`; keeping `update_preimage` feeds stale pre-update rows downstream. |
| **`foreachBatch`** | Non-idempotent retries on multi-sink appends | `batch_df.write.format("delta").mode("append")`<br>`.option("txnAppId", app_id).option("txnVersion", batch_id)`<br>`.saveAsTable("t1")` *(repeat for `t2`)* | **`[SILENT BUG]`** — Native Delta sink is automatically exactly-once, but `foreachBatch` is **at-least-once**. Must pass **both** options (`txnVersion >= 0`). Sharing `txnAppId` across *different* tables is valid; writing twice to the *same* table with the same pair skips the second write. |
| **`foreachBatch`** | New checkpoint (or Lakeflow `foreach_batch_sink` Full Refresh) with reused `txnAppId` | Change/rotate `txnAppId` (e.g., `"orders_v2"`) whenever resetting a checkpoint. | **`[SILENT BUG]`** — New checkpoint resets `batch_id` to `0`; Delta checks `_delta_log` and **silently skips** all batches until `batch_id` exceeds the previous high-water mark (no error thrown). |
| **`foreachBatch`** | `createOrReplaceTempView` + outer `spark.sql(...)` | `batch_df.createOrReplaceTempView("updates")`<br>`batch_df.sparkSession.sql("MERGE INTO t USING updates s ...")` *(or use `DeltaTable` API)* | **`[ERROR]`** — Micro-batches run in a cloned child `SparkSession`; outer `spark.sql` fails with `Table or view not found` (or reads the wrong view). |
| **Triggers** | Default trigger vs deprecated `trigger(once=True)` vs `availableNow=True` | Scheduled batch-like runs: `.trigger(availableNow=True)`<br>Continuous SLA: `.trigger(processingTime="1 minute")` | **`[SUBOPTIMAL: Cost / OOM]`** — Default trigger loops continuously (high cost + small files). `once=True` ignores rate limits and pulls the entire backlog in one batch (OOM risk); `availableNow=True` splits backlog into bounded batches. |
| **Triggers** | Mixing up Delta vs Auto Loader rate-limit options | Delta: `.option("maxFilesPerTrigger", 100)` / `maxBytesPerTrigger`<br>Auto Loader: `.option("cloudFiles.maxFilesPerTrigger", 100)` / `cloudFiles.maxBytesPerTrigger` | **`[SILENT BUG]` / `[ERROR]`** — Using the wrong prefix is silently ignored or errors. Both work with continuous triggers and `availableNow=True`. See [[03 - Auto Loader]]. |
| **Joins** | Stream-static outer join direction or cached static Delta table | `stream_df.join(static_df, "id", "left")`<br>`# Do NOT call static_df.cache() if table updates` | **`[ERROR]` / `[SILENT BUG]`** — Only `INNER` and Stream `LEFT` Static are supported (`RIGHT`/`FULL` or Static `LEFT` Stream fail). Uncached static Delta tables re-read the latest snapshot per batch. |
| **Checkpoints** | Sharing checkpoints, changing `startingVersion`, or altering stateful logic | Dedicated unique `checkpointLocation` per query; use a **new checkpoint** (and new `txnAppId`) to replay offsets or change stateful ops. | **`[SILENT BUG]` / `[ERROR]`** — Shared checkpoints corrupt logs. Existing checkpoint offsets silently override `startingVersion`/`startingOffsets`. Stateless `select`/`filter` changes are usually safe on existing checkpoints. |

---

## Tier 2: Should Know

| Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Outcome Tag, Why & Key Caveat |
| :--- | :--- | :--- | :--- |
| **Joins** | Stream-stream `INNER` vs `LEFT`/`RIGHT`/`FULL OUTER` joins | `s1.withWatermark("t1", "10m").alias("a").join(s2.withWatermark("t2", "20m").alias("b"), F.expr("a.id = b.id AND b.t2 BETWEEN a.t1 AND a.t1 + interval 1 hour"), "left").writeStream.outputMode("append")...` | **`[SUBOPTIMAL: OOM]` / `[ERROR]`** — Unbounded `INNER` joins run without error but buffer **both** streams forever (OOM). Outer stream-stream joins fail without watermarks + time-range predicate and require `append` mode. |
| **Watermarks & Modes** | Chained aggregations (multiple stateful operators) | Use `outputMode("append")` with watermarks and time windows on upstream aggregations. | **`[ERROR]`** — Spark cannot retract updated rows between stateful stages; `update` and `complete` modes fail at query start. |
| **`foreachBatch`** | `DeltaTable.merge()` idempotency & repeated batch scans | `batch_df.persist()  # Classic compute`<br>`try: delta_t.alias("t").merge(deduped_batch.alias("s"), "t.id = s.id")...execute()`<br>`finally: batch_df.unpersist()` | **`[SILENT BUG]` / `[SUBOPTIMAL: Cost]`** — `merge()` does not accept `txnAppId`; make the merge deterministic and deduplicate `batch_df` first. Caching on Classic avoids duplicate scans and inflated `StreamingQueryProgress` input rates (SQL `CACHE TABLE` is unsupported on Serverless). |
| **Dedup & State** | JVM heap OOMs / GC stalls with large *legitimate* state | `spark.sql.streaming.stateStore.providerClass` = `RocksDBStateStoreProvider`<br>`rocksdb.changelogCheckpointing.enabled` = `true` | **`[SUBOPTIMAL: Memory / GC]`** — Moves state off-heap to native memory/disk and speeds up commits (default on newer DBRs). Does **not** fix unbounded state leaks. |
| **Dedup & State** | Calling `df.distinct()` on a streaming DataFrame | Use `withWatermark` + `dropDuplicates` / `dropDuplicatesWithinWatermark`, or `MERGE` dedup. | **`[SUBOPTIMAL: OOM]`** — `distinct()` behaves like `dropDuplicates()` across all columns and retains unbounded state without a watermark. |
| **Kafka Source** | Binary payload, burst OOMs, or retention expiry | Cast `value` to `STRING` before `from_json`; set `maxOffsetsPerTrigger` & `failOnDataLoss="true"`. | **`[ERROR]` / `[SILENT BUG]`** — `key`/`value` arrive as `BINARY`. `failOnDataLoss` defaults to `true` (crashes if retention deletes unread offsets). |
| **Schema** | New columns arriving on a Delta streaming sink | `.writeStream.format("delta").option("mergeSchema", "true").option("checkpointLocation", chk).toTable("t")` | **`[ERROR]`** — Fails on schema mismatch without `mergeSchema` (or `autoMerge`). Breaking type changes still require manual migration. |
| **Triggers** | Job script exits immediately after `.start()` / `.toTable()` | `q = df.writeStream.option("checkpointLocation", chk).toTable("t")`<br>`q.awaitTermination()` | **`[SILENT BUG]`** — `.start()` is asynchronous; Python `.py` job scripts finish and terminate the query without `awaitTermination()` (or `spark.streams.awaitAnyTermination()`). |
| **Monitoring** | Monitoring unattended production jobs vs interactive notebooks | Attach a `StreamingQueryListener` (`onQueryProgress`); in LDP, query Event Log `event_type = 'flow_progress'`. | **`[SUBOPTIMAL: Observability]`** — `query.lastProgress` is `None` before batch 0 and `recentProgress` holds only 100 batches in memory. Watch `stateOperators`: `numRowsTotal`, `numRowsRemoved`, `numRowsDroppedByWatermark`, `memoryUsedBytes`. |
| **Unsupported Ops** | Calling `show()`, `collect()`, `count()`, `limit()`, or `sort()` on a stream | Write via `writeStream` (or use `display(stream_df)` interactively in notebooks). | **`[ERROR]`** — Throws `AnalysisException` on streaming DataFrames (`sort`/`orderBy` works only on aggregated streams in `complete` mode). |

---

> [!note]- Tier 3: Curveballs & Niche Edge Cases
> | Category | Edge Case / Trap | Exam-Safe Pattern / Fix | Why & Key Caveat |
> | :--- | :--- | :--- | :--- |
> | **Stateful APIs** | Legacy `applyInPandasWithState` vs modern `transformWithState*` | `stream.groupBy("k").transformWithStateInPandas(statefulProcessor=MyProc(), outputStructType=schema, outputMode="update", timeMode="EventTime")` | Legacy v1 allows 1 timer/key, no initial state seeding, and no schema evolution. Modern v2 supports multiple timers, `Value`/`List`/`MapState`, `handleInitialState`, and RocksDB + Avro schema evolution. Real-Time Mode requires row-based `transformWithState` (no Pandas). |
> | **Watermarks & Modes** | Stalled branch in multi-watermark `union` or join | `spark.conf.set("spark.sql.streaming.multipleWatermarkPolicy", "min")` *(or `"max"`)* | Default `"min"` stalls global watermark at the slowest branch (growing state); `"max"` advances past it at the cost of dropping late data from the lagging branch. |
> | **Watermarks & Modes** | Corrupted future-dated event timestamps | Filter or quarantine implausible future timestamps *before* `.withWatermark(...)`. | One far-future timestamp jumps the watermark ahead and silently drops valid on-time events (watch `numRowsDroppedByWatermark`). |
> | **Watermarks & Modes** | Tumbling vs sliding vs session windows | Tumbling: `F.window("ts", "10m")`<br>Sliding: `F.window("ts", "10m", "2m")`<br>Session: `F.session_window("ts", "5m")` | Sliding windows duplicate each row across overlapping buckets (higher CPU/state); session windows merge dynamically until the inactivity gap passes the watermark. |
> | **Mutable Delta / CDF** | Automatic CDF, `VACUUM` retention, & non-additive schema changes | Enable `delta.enableRowTracking = true` (DBR 19+ / Serverless) for Automatic CDF; split CDF reads across column drops/renames/type changes. | Legacy CDF requires `delta.enableChangeDataFeed = true` and only captures commits after enabling. `VACUUM` purges old CDF history; CDF cannot span non-additive schema-change versions. |
> | **Triggers** | `.trigger(continuous="1 second")` | Use standard micro-batch triggers or Structured Streaming Real-Time Mode (where supported). | Experimental low-latency mode; does not support aggregations, joins, or Delta Lake sinks. |
> | **Joins** | Skewed keys in stream-stream joins | Salt hot keys (with matching time bounds) or move lookup data to a static Delta table. | Hot join keys cause task stragglers and uneven state-store memory across partitions. |
> | **Monitoring** | Recovering metrics without a saved `query` variable | `[q.lastProgress for q in spark.streams.active]` | Lists all active streaming queries attached to the current `SparkSession`. |

---

> [!example]- Watermarked Window Aggregation (`append` vs. `update` + `foreachBatch` `MERGE`)
> ```python
> from pyspark.sql import functions as F
>
> # Pattern A: APPEND mode — MUST include watermarked column or window() in groupBy
> windowed_counts = (
>     events_stream
>     .withWatermark("event_ts", "10 minutes")
>     .groupBy(F.window("event_ts", "10 minutes"), "region")
>     .count()
> )
>
> (
>     windowed_counts.writeStream
>     .format("delta")
>     .outputMode("append")                                    # default: "append"; options: "append" | "complete" | "update" (Delta rejects "update")
>     .option("checkpointLocation", "/Volumes/prod/ops/chk/win_counts")
>     .toTable("prod.gold.region_window_counts")
> )
>
> # Pattern B: UPDATE mode — Delta sink rejects update mode, so wrap MERGE in foreachBatch
> def upsert_aggregates(micro_batch_df, batch_id):
>     micro_batch_df.createOrReplaceTempView("updates")
>     # CRITICAL: use micro_batch_df.sparkSession (NOT outer spark.sql) for temp views
>     micro_batch_df.sparkSession.sql("""
>         MERGE INTO prod.gold.region_totals t
>         USING updates s
>         ON t.region = s.region
>         WHEN MATCHED THEN UPDATE SET *
>         WHEN NOT MATCHED THEN INSERT *
>     """)
>
> (
>     events_stream
>     .groupBy("region").count()                               # Non-windowed agg: append mode not allowed
>     .writeStream
>     .foreachBatch(upsert_aggregates)
>     .outputMode("update")
>     .option("checkpointLocation", "/Volumes/prod/ops/chk/region_totals")
>     .start()
> )
> ```

> [!example]- Multi-Sink Idempotent `foreachBatch` (`txnAppId` & `txnVersion`)
> ```python
> APP_ID = "orders_fanout_v1"                                  # MUST change if checkpointLocation is reset!
>
> def write_multi_sink(batch_df, batch_id):
>     batch_df.persist()                                       # Classic compute: avoid recomputing per sink
>     try:
>         (
>             batch_df.write.format("delta").mode("append")
>             .option("txnAppId", APP_ID)                      # Both txnAppId & txnVersion are required together
>             .option("txnVersion", batch_id)                  # Must be >= 0
>             .saveAsTable("prod.silver.orders_clean")
>         )
>         (
>             batch_df.select("order_id", "ingest_ts")
>             .write.format("delta").mode("append")
>             .option("txnAppId", APP_ID)                      # Same APP_ID across DIFFERENT tables is valid
>             .option("txnVersion", batch_id)
>             .saveAsTable("prod.silver.orders_audit")
>         )
>     finally:
>         batch_df.unpersist()
>
> (
>     clean_stream.writeStream
>     .foreachBatch(write_multi_sink)
>     .option("checkpointLocation", "/Volumes/prod/ops/chk/orders_fanout_v1")
>     .start()
> )
> ```

> [!example]- Deduplication (New Timestamps) & Stream-Stream Outer Join
> ```python
> from pyspark.sql import functions as F
>
> # 1. Deduplicate retries carrying NEW event_times while keeping state bounded
> deduped_payments = (
>     raw_payments
>     .withWatermark("event_time", "15 minutes")               # Set slightly longer than max retry gap
>     .dropDuplicatesWithinWatermark(["transaction_id"])       # Do NOT use dropDuplicates(["transaction_id"])
> )
>
> # 2. Stream-Stream LEFT OUTER JOIN (requires watermarks + time-range bound + append mode)
> impressions = imp_stream.withWatermark("imp_ts", "10 minutes").alias("i")
> clicks = click_stream.withWatermark("click_ts", "20 minutes").alias("c")
>
> joined = impressions.join(
>     clicks,
>     F.expr("i.ad_id = c.ad_id AND c.click_ts BETWEEN i.imp_ts AND i.imp_ts + INTERVAL 1 HOUR"),
>     "left"
> )
> ```

> [!example]- Streaming from a Mutable Delta Table (CDF + Lakeflow `AUTO CDC` SCD Type 2)
> ```python
> from pyspark import pipelines as dp
> from pyspark.sql import functions as F
>
> # Source table has: ALTER TABLE prod.silver.accounts SET TBLPROPERTIES (delta.enableChangeDataFeed = true)
> @dp.temporary_view
> def accounts_cdf_clean():
>     return (
>         spark.readStream
>         .option("readChangeFeed", "true")                    # default: "false"; options: "true" | "false" (requires delta.enableChangeDataFeed=true)
>         .table("prod.silver.accounts")
>         .filter(F.col("_change_type") != "update_preimage")  # Drop stale pre-update images!
>     )
>
> # If specifying an explicit schema on an SCD Type 2 target, __START_AT and __END_AT MUST be included
> dp.create_streaming_table("prod.gold.accounts_scd2")
>
> dp.create_auto_cdc_flow(
>     target="prod.gold.accounts_scd2",
>     source="accounts_cdf_clean",
>     keys=["account_id"],
>     sequence_by=F.col("_commit_version"),
>     apply_as_deletes=F.expr("_change_type = 'delete'"),
>     stored_as_scd_type="2",
> )
> ```

> [!example]- Kafka Source Parsing & Production `StreamingQueryListener`
> ```python
> from pyspark.sql import functions as F
> from pyspark.sql.streaming import StreamingQueryListener
>
> # Kafka key/value arrive as BINARY -> cast to STRING before from_json
> kafka_df = (
>     spark.readStream.format("kafka")
>     .option("kafka.bootstrap.servers", "broker1:9092")
>     .option("subscribe", "orders")
>     .option("startingOffsets", "earliest")                   # default: "latest"; options: "earliest" | "latest" | JSON (ignored once checkpoint exists)
>     .option("maxOffsetsPerTrigger", 100000)                  # rate limit per micro-batch (default: unlimited)
>     .option("failOnDataLoss", "true")                        # default: "true"; options: "true" | "false" (fails if retention purges unread offsets)
>     .load()
>     .select(F.from_json(F.col("value").cast("string"), order_schema).alias("data"))
>     .select("data.*")
> )
>
> # Capture every micro-batch's progress durably in unattended jobs
> class StateMonitor(StreamingQueryListener):
>     def onQueryStarted(self, event): pass
>     def onQueryTerminated(self, event): pass
>     def onQueryProgress(self, event):
>         # Check stateOperators: numRowsTotal, numRowsRemoved, numRowsDroppedByWatermark
>         print(event.progress.json)
>
> spark.streams.addListener(StateMonitor())
> ```

> [!question]- Spot the Bug / Quick Self-Check
> 1. `df.withWatermark("ts", "10m").dropDuplicates(["id"])`
> 2. `spark.readStream.option("skipChangeCommits", "true").table("t")` (where `t` receives mixed `MERGE` commits)
> 3. `static_df.join(stream_df, "id", "left")`
> 4. `dim_df = spark.read.table("prod.dim.customers").cache()` (used in a stream-static join)
> 5. `.option("txnAppId", "old_id").option("txnVersion", batch_id)` (after rotating to a brand-new `checkpointLocation`)
>
> > [!success]- Reveal Fixes
> > 1. **`[SUBOPTIMAL: OOM]`** — Unbounded state leak: watermark is ignored without the event-time column in `dropDuplicates`. Fix: `.dropDuplicatesWithinWatermark(["id"])` (for retries with new timestamps) or `.dropDuplicates(["id", "ts"])` (same timestamp).
> > 2. **`[SILENT BUG]`** — Silently drops new inserts: `skipChangeCommits` skips *entire commits* containing updates/deletes. Fix: enable CDF and use `readChangeFeed=true` + filter `_change_type == "insert"`.
> > 3. **`[ERROR]`** — Unsupported join direction: Static `LEFT` Stream fails. Fix: `stream_df.join(static_df, "id", "left")`.
> > 4. **`[SILENT BUG]`** — Stale dimension values forever: caching the static Delta table freezes its snapshot. Fix: omit `.cache()` so Delta re-reads the latest snapshot each micro-batch.
> > 5. **`[SILENT BUG]`** — Silently skips batches: new checkpoint resets `batch_id` to `0`; Delta ignores writes until `batch_id` passes the old high-water mark. Fix: rotate `txnAppId` (e.g., `"orders_v2"`) whenever resetting a checkpoint.

## Sources

1. [Structured Streaming on Databricks](https://docs.databricks.com/aws/en/structured-streaming/)
2. [Delta Change Data Feed](https://docs.databricks.com/aws/en/delta/delta-change-data-feed)
3. [Arbitrary stateful processing (`transformWithState`)](https://docs.databricks.com/aws/en/structured-streaming/transform-with-state)
