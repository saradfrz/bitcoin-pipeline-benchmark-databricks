# Debugging and recovery

Start in **Jobs & Pipelines → Runs**. Record the job, run ID, first failed task, its error and the expected UTC date range. For a processing failure, read the landing task's printed `lo`, `hi` and `summary_hi` first. These values describe what the run validated. A green ingestion job and a green processing job answer different questions.

| Symptom | Evidence | Recovery |
|---|---|---|
| Setup cannot locate the project or import a module | Check that `config.json` and `src/configuration.py` share the expected root. Check the notebook environment for the missing package. | Open the notebook in the extracted project's Git folder and apply its dependencies. For a permissions failure, identify the failing CREATE statement and use a writable lab catalog. |
| Deployment sees an ambiguous job or an active run | Inspect the name, project tag, configured job IDs and active runs. | Choose the correct workspace-specific ID or distinct job names in YAML. Wait for active runs to finish before redeploying. |
| HTTP 404 or `INCOMPLETE_INGESTION` | Compare the requested interval with downloaded filenames. The downloader skips a 404 and checks the total afterward. | Wait for publication or choose a published range. Rerun ingestion for the missing dates. Nonempty existing files are reused. |
| Network denied, corrupt ZIP or failed extraction | Inspect the HTTP status and verify that the archive contains exactly one CSV. A nonempty cached ZIP can still be damaged. | For restricted egress, upload the verified extracted daily CSV as described in the README. For a corrupt cache, replace only the affected artifact after checking whether Bronze already consumed that path. |
| `EMPTY_LANDING`, `BAD_ARCHIVE`, `MISSING_DAY`, `DUPLICATE_DAY` or invalid date | List files **directly** under `unzipped/`, check exact symbol, date, extension and size. Compare with the expected interval. | Restore complete, correctly named files and rerun the processing root. A contiguous subset can still be missing an intended endpoint, especially before a full rebuild. |
| Bronze fails parsing or reports no new rows | Check the CSV is headerless with seven fields in source order. Compare `source_file` with existing Bronze paths and inspect task output. | Restore the input contract for new files. An unchanged, consumed path can legitimately produce zero new rows. Deleting only the checkpoint can replay files into populated Bronze. |
| `BAD_SUMMARY` | Find missing or duplicate dates with query 1. For delta, compare landing maximum with yesterday UTC. | Ingest missing days, inspect file-level counts and null event times, then rerun delta. On a full run that already reset tables, repair the failed task and its downstream tasks if the validated inputs are intact. |
| Gold failed after summary DQ passed | Match the baseline run ID to the failed branch. Read that mart's Delta history. | Repair the failed branch and its downstream prune where applicable. Other marts may already have committed. |
| A completed run shows null SMA or an unexpected count | Check calendar coverage, nonnull closes, file counts, trade IDs and normalized fields. | An SMA needs 50 or 200 closes. For same-count input corrections, verify source contents and plan a controlled replay from complete archives. |
| Compute stops mid-run | Check workspace quota messages and the last successful task. | Resume after compute becomes available. Start from the failed stage when inputs and prior commits are consistent. A new full run will reset tables again. |

### 1. Find missing or duplicated summary dates

Run in SQL Editor. Replace the two example dates with the failed root's **lo** and **summary_hi**. An empty result means the calendar coverage test passed for those bounds.

```sql
WITH expected AS (
  SELECT explode(sequence(DATE '2026-01-01', DATE '2026-01-03', INTERVAL 1 DAY)) AS data
)
SELECT e.data, count(s.data) AS summary_rows
FROM expected e
LEFT JOIN btc_trading.binance_silver.btcusdt_daily_trade_summary s
  ON e.data = s.data AND s.symbol = 'BTCUSDT'
GROUP BY e.data HAVING count(s.data) <> 1 ORDER BY e.data;
```

### 2. Trace one archive across the Bronze/Silver boundary

Filter both sides to the filename being investigated. Matching row counts establish that the file's rows reached Silver. Null timestamps explain why some rows could still be absent from daily aggregates.

```sql
WITH bronze AS (
  SELECT source_file, count(*) AS raw_rows
  FROM btc_trading.binance_bronze.bronze_btcusdt_trades_raw
  WHERE endswith(source_file, '/BTCUSDT-trades-2026-01-01.csv')
  GROUP BY source_file
), silver AS (
  SELECT source_file, count(*) AS typed_rows,
         count_if(trade_timestamp_utc IS NULL) AS missing_time,
         count_if(price IS NULL OR quantity IS NULL OR quote_quantity IS NULL) AS missing_amount,
         count_if(is_buyer_maker IS NULL) AS unknown_side
  FROM btc_trading.binance_silver.btcusdt_trades
  WHERE endswith(source_file, '/BTCUSDT-trades-2026-01-01.csv')
  GROUP BY source_file
)
SELECT * FROM bronze FULL OUTER JOIN silver USING (source_file);
```

If both sides are empty, confirm the filename in the volume and check which catalog you queried. If counts match but totals look inflated, test the logical execution key across the affected event day. Use UTC for SQL timestamp filters, matching the pipeline session.

```sql
SET TIME ZONE 'UTC';
```

```sql
SELECT symbol, trade_id, count(*) AS copies, collect_set(source_file) AS files
FROM btc_trading.binance_silver.btcusdt_trades
WHERE symbol = 'BTCUSDT'
  AND trade_timestamp_utc >= TIMESTAMP '2026-01-01 00:00:00'
  AND trade_timestamp_utc < TIMESTAMP '2026-01-02 00:00:00'
GROUP BY symbol, trade_id HAVING count(*) > 1 LIMIT 50;
```

### 3. Decide what to replay

A missing summary row with intact trades is normally rebuilt by the summary task. A changed price in a file already processed is different. Bronze tracks file progress, Silver tracks paths and the daily change detector compares counts. A routine rerun may therefore preserve stale values at several layers. Before a full rebuild, confirm that landing contains every date you want to retain and that each affected archive contains the corrected data. A full rebuild after pruning can change the CVD starting level and early SMA coverage. [Replay and retention](engineering.md)
