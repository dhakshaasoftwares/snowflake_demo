"""Pattern: STREAMING ingestion (network usage CDRs) with Spark Structured Streaming.

* Explicit schema derived from the data contract (no inference on streams).
* Checkpointed source offsets + idempotent foreachBatch (overwrite of batch_id partition) give
  effectively-once delivery into bronze even when a micro-batch is retried.
* Contract rules are compiled to a Spark SQL expression; failing rows go to quarantine.
* Duplicates within a micro-batch are dropped here; cross-batch duplicates and late events are kept
  in bronze and resolved authoritatively in silver (dbt `stg_usage_events` dedupes on event_id).
  Rationale (ADR-0004): CDRs are revenue-bearing, so late data is never silently discarded.

Local run uses trigger(availableNow=True) over a folder; in AWS the same code reads from MSK/Kinesis
(Glue streaming / EMR), or Snowpipe Streaming / Kafka connector lands rows directly in Snowflake.
"""
from __future__ import annotations

import json
import os

import pandas as pd

from c360.config import Paths
from c360.contracts import load_contract, spark_ddl, spark_reject_reason_expr, validate
from c360.ingest.common import JsonState, run_log

DATASET = "usage_events"


def spark_session(app: str = "c360-stream"):
    from pyspark.sql import SparkSession

    return (SparkSession.builder.master("local[2]").appName(app)
            .config("spark.sql.shuffle.partitions", "4")
            .config("spark.sql.session.timeZone", "UTC")
            .config("spark.sql.parquet.outputTimestampType", "TIMESTAMP_MICROS")
            .config("spark.ui.enabled", "false")
            .getOrCreate())


def ingest_usage_stream(p: Paths, max_files_per_trigger: int = 2, engine: str | None = None) -> dict:
    """engine: 'spark' (default) or 'pandas' (no JVM; same semantics). Env: C360_STREAM_ENGINE."""
    engine = (engine or os.environ.get("C360_STREAM_ENGINE", "spark")).lower()
    if engine == "pandas":
        return _ingest_usage_stream_pandas(p, max_files_per_trigger)
    try:
        return _ingest_usage_stream_spark(p, max_files_per_trigger)
    except Exception as exc:
        if "does not exist in the JVM" in str(exc) or "JAVA_HOME" in str(exc) or "Java gateway" in str(exc):
            raise RuntimeError(
                "Spark could not start. Usual causes: SPARK_HOME points at another Spark install "
                "(run: unset SPARK_HOME), Java 17 missing, or winutils missing on Windows. "
                "To run without Spark: export C360_STREAM_ENGINE=pandas") from exc
        raise


def _ingest_usage_stream_pandas(p: Paths, max_files_per_trigger: int) -> dict:
    """Same contract as the Spark path, for machines without a working JVM:
    file-level checkpoint, micro-batches, contract quarantine, in-batch dedupe, idempotent batch folders."""
    contract = load_contract("network.usage_events")
    state = JsonState(p, "checkpoint_usage_events_pandas")
    ckpt = state.read() or {"files": [], "next_batch_id": 0}
    with run_log(p, contract, "streaming") as rec:
        rec.extra["engine"] = "pandas"
        new_files = [f for f in sorted((p.landing / "usage_stream").glob("*.jsonl")) if f.name not in ckpt["files"]]
        batches = 0
        for i in range(0, len(new_files), max_files_per_trigger):
            group = new_files[i:i + max_files_per_trigger]
            batch_id = ckpt["next_batch_id"]
            rows = []
            for f in group:
                for line in f.read_text().splitlines():
                    if line.strip():
                        rows.append({**json.loads(line), "_source": f.as_posix()})
            df = pd.DataFrame(rows)
            valid, rejected = validate(df, contract, passthrough=["_source"], check_primary_key=False)
            good = valid.drop_duplicates(subset=["event_id"]).copy()
            good["_run_id"] = rec.run_id
            good["_contract_version"] = contract.version
            good["_ingested_at"] = pd.Timestamp.now(tz="UTC")
            good["_batch_id"] = batch_id
            out = p.bronze / DATASET / f"batch_id={batch_id:06d}"
            out.mkdir(parents=True, exist_ok=True)
            good.to_parquet(out / "part-0.parquet", index=False)  # overwrite = idempotent replay
            if not rejected.empty:
                q = p.quarantine / DATASET / f"batch_id={batch_id:06d}"
                q.mkdir(parents=True, exist_ok=True)
                rejected.astype("string").to_parquet(q / "part-0.parquet", index=False)
            rec.rows_read += len(df)
            rec.rows_loaded += len(good)
            rec.rows_rejected += len(rejected)
            batches += 1
            ckpt = {"files": ckpt["files"] + [f.name for f in group], "next_batch_id": batch_id + 1}
            state.write(ckpt)  # commit offsets only after the batch is written
        rec.units_processed = batches
        return {"micro_batches": batches, "loaded": rec.rows_loaded, "rejected": rec.rows_rejected}


def _ingest_usage_stream_spark(p: Paths, max_files_per_trigger: int = 2) -> dict:
    from pyspark.sql import functions as F

    contract = load_contract("network.usage_events")
    spark = spark_session()
    with run_log(p, contract, "streaming") as rec:
        stream = (spark.readStream.schema(spark_ddl(contract))
                  .option("maxFilesPerTrigger", max_files_per_trigger)
                  .option("timestampFormat", "yyyy-MM-dd'T'HH:mm:ss[.SSSSSS]XXX")
                  .json(str(p.landing / "usage_stream")))
        reason = spark_reject_reason_expr(contract)
        stats = {"read": 0, "loaded": 0, "rejected": 0, "batches": 0}

        def write_batch(batch_df, batch_id: int) -> None:
            checked = batch_df.withColumn("_reject_reason", F.expr(reason)).cache()
            good = (checked.filter("_reject_reason IS NULL").drop("_reject_reason")
                    .dropDuplicates(["event_id"])
                    .withColumn("_source", F.input_file_name())
                    .withColumn("_run_id", F.lit(rec.run_id))
                    .withColumn("_contract_version", F.lit(contract.version))
                    .withColumn("_ingested_at", F.current_timestamp())
                    .withColumn("_batch_id", F.lit(batch_id))).cache()
            bad = checked.filter("_reject_reason IS NOT NULL")
            # Idempotent sink: a replayed batch_id overwrites exactly its own folder.
            good.write.mode("overwrite").parquet(str(p.bronze / DATASET / f"batch_id={batch_id:06d}"))
            n_bad = bad.count()
            if n_bad:
                bad.write.mode("overwrite").parquet(str(p.quarantine / DATASET / f"batch_id={batch_id:06d}"))
            stats["read"] += checked.count()
            stats["rejected"] += n_bad
            stats["loaded"] += good.count()
            stats["batches"] += 1
            good.unpersist()
            checked.unpersist()

        q = (stream.writeStream.foreachBatch(write_batch)
             .option("checkpointLocation", str(p.state / "checkpoints" / DATASET))
             .trigger(availableNow=True).start())
        q.awaitTermination()
        rec.rows_read, rec.rows_loaded, rec.rows_rejected = stats["read"], stats["loaded"], stats["rejected"]
        rec.units_processed = stats["batches"]
        return {"micro_batches": stats["batches"], "loaded": stats["loaded"], "rejected": stats["rejected"]}
