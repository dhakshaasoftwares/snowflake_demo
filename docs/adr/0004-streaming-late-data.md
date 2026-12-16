# ADR-0004: Streaming CDRs: keep late data, dedupe in silver

**Context.** Mediation delivers CDRs at-least-once. Duplicates arrive across micro-batches, and events can arrive days late (mediation retries, roaming partners). CDRs are revenue-bearing.

**Options.** (a) Watermark plus `dropDuplicatesWithinWatermark` in the stream, which drops late events; (b) no streaming dedupe at all; (c) in-batch dedupe in the stream, keeping late events, with authoritative dedupe on `event_id` in silver and a re-processing window in the incremental fact.

**Decision.** (c). The stream sink is idempotent (`batch_id` partition overwrite plus checkpoint). Silver `stg_network__usage_events` keeps the first-ingested copy per `event_id`. `fct_usage_daily` re-processes a trailing 3-day window.

**Consequences.** + No revenue-bearing event is silently discarded. + Replays are safe. − Bronze holds a small amount of duplication (~2% in the demo). − Events later than 3 days need a targeted backfill (`dbt build -s fct_usage_daily --full-refresh` or a date-bounded run).

**Evidence.** `test_stream_quarantines_dedupes_and_checkpoints` and `test_stream_duplicates_resolved_in_silver`.
