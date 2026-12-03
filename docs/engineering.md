# Data engineering fundamentals for this job

## Batch delivery with a streaming reader

Binance publishes immutable-by-convention daily archives. Ingestion uses HTTP and writes a temporary partial file before publishing a completed ZIP or CSV. The processing job uses Spark Structured Streaming only at the file-to-Bronze boundary. Auto Loader's `availableNow=True` trigger lets one run drain available input and terminate. The default limit of five files per trigger bounds a micro-batch, so one run can process more than five files.

The Bronze checkpoint lives at `/Volumes/btc_trading/binance_bronze/landing_zone/_checkpoints/btcusdt_csv_bronze_v2`. It persists stream progress between runs. Delta table history serves another purpose: it records committed versions of the destination table. Keeping the checkpoint but truncating Bronze can leave previously consumed files missing from the table. Keeping the table but discarding stream progress can cause replay. The full reset deliberately clears both after checking landing. [Auto Loader documentation](https://docs.databricks.com/aws/en/ingestion/cloud-object-storage/auto-loader/production)

## What “incremental” means at each stage

| Stage | How it recognizes work | Example on retry or correction |
|---|---|---|
| Bronze | File discovery and checkpoint | An already consumed archive path normally supplies no new rows on rerun. Identical trades under another accepted file path can still be ingested. |
| Silver executions | Left anti join on distinct `source_file` already in Silver | A previously unseen path appends all its records. Even one existing Silver record for a path makes the entire path look processed. |
| Silver days | Compare dated trade counts with stored `quantidade_trades` | A missing day or changed count triggers aggregation of that entire day. A same-count price correction or a day with all source rows removed can escape this detector. |
| Gold SMA | Compare stored closes with daily closes | Changing day D can change windows ending on D through D + N − 1. Recompute affected windows using their full lookback. |
| Gold CVD | Find earliest missing or changed daily delta | Read the latest CVD before that date as a seed and recompute the suffix. Full mode starts from zero. |
| Gold VWAP | Compare BTC and USDT daily totals | Only a date whose totals changed or whose mart row is missing needs a new ratio. |

Idempotency describes the result after running an operation twice with the same inputs. Here it depends on stable paths, complete files, consistent tables and serialized writers. Incremental output also does not guarantee an incremental **scan**: checking all distinct Silver file paths and grouping retained trades by day can grow expensive as history grows. [Pipeline I/O](../src/pipeline.py) · [Transformations](../src/transforms.py)

## Ordering, writes and recovery

The Spark session uses UTC. A late-arriving archive for Monday still belongs to Monday because grouping uses event time. Sorting by microseconds and then trade ID determines open and close even when several trades have the same timestamp. A processing-time grouping would move historical trades onto the day of the backfill.

The daily Silver table and incremental Gold tables use Delta `MERGE` on `(symbol, data)`. A matching key updates the existing row and an unmatched key inserts a row. The source must produce at most one row per key. Full Gold writes overwrite each mart from the daily summary. Each table operation commits independently. If one Gold task fails, its siblings can be current while that mart is stale. The run graph identifies which task to repair. A successful summary baseline is insufficient to declare the whole job successful.

## Retained history and reproducibility

After all Gold branches in delta succeed, prune uses the UTC cutoff **today minus the configured retention days**. It deletes recognized older CSVs and ZIPs, then deletes older BTCUSDT rows in Bronze, Silver and Gold using the relevant event-time field. It preserves the boundary day, checkpoint and DQ baseline. It performs no VACUUM. A partial prune spans separate file deletions and table commits and can be rerun.

An incremental CVD may carry a seed from history that has since been pruned. A full rebuild from the remaining archives begins at zero and can consequently produce a different absolute CVD level. The first 49 or 199 closes in the retained range can also lose their previously available lookback on a full rebuild. Compare benchmarks using the same archive dates, timezone, timestamp unit, indicator warm-up and cumulative starting point.

## A small reproducibility exercise

1. Run the one-day example in the [README](../README.md). Record the landing filename, summary count, BTC volume, VWAP and run ID.
2. Extend landing through yesterday and run delta. Record the same measures for the original day and the newly added days.
3. Run delta once more with identical files. Compare **per-day counts and measures**. Stable values illustrate the intended retry behavior. The baseline's validation time and run ID should advance.
4. Compare the Gold VWAP with `volume_total_usdt / nullif(volume_total_btc, 0)` from Silver, allowing for the mart's eight decimal places. This tests an economic invariant independently of the job's calendar checks.
