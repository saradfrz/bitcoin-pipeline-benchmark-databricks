# Finding the data and following a run

## Where to look in Databricks

| Question | Workspace location | Evidence to inspect |
|---|---|---|
| Is the day available? | **Catalog → btc_trading → binance_bronze → Volumes → landing_zone** | Check for the daily Parquet file at the volume root. |
| What did Spark store? | **Catalog → btc_trading → schema → table** | Open the columns and sample data. Use SQL Editor for filtered queries and Delta history. |
| What should run next? | **Jobs & Pipelines → job → Tasks** | The graph shows prerequisites. Select a task to see its workspace notebook path and parameters. The version-controlled definitions live in [orchestration](../orchestration/). |
| What actually ran? | **Jobs & Pipelines → job → Runs → run → task** | Inspect status, duration, parameters, task output and errors. Follow the first failing task. Record the job run ID to find its summary baseline. |
| Which files feed this Silver record? | **SQL Editor** | Select `trade_id, trade_timestamp_utc, source_file, ingested_at` from the Silver trades table. `source_file` identifies the Parquet file that supplied the row. |

## Two manual jobs

Both jobs validate the uploaded dates and file schemas. Each runs Auto Loader, Silver trades, the daily summary, the summary check and four parallel Gold tasks.

- `bitcoin_BTCUSDT_full` resets the seven data tables and Parquet checkpoint before Bronze. It loads through D−2 and excludes D−1, even if already uploaded. Check the entire intended date range before launching.
- `bitcoin_BTCUSDT_delta` processes D−1 only and prunes tables only after all four Gold tasks succeed. D is the UTC date at the start of each landing check. Run full first if you need to catch up on earlier days.

Only one run per job can execute at once. Avoid overlapping the two jobs or uploading files during a run.

The landing task publishes a dictionary under the task-value key `scope`. The workflow passes it to Bronze, the summary check, full reset and delta retention where applicable. Running either consumer notebook alone with blank widgets skips that handoff and fails to decode the scope. Use the job graph for a normal run.

## Inspect a completed run

```sql
SELECT load_mode, lo, hi, summary_hi, validated_at, job_run_id
FROM btc_trading.data_quality.dq_summary_baseline
WHERE symbol = 'BTCUSDT'
ORDER BY validated_at DESC;
```

The baseline confirms successful Silver coverage. Use the same run's graph for Gold and prune status. For commit-level evidence, run:

```sql
DESCRIBE HISTORY btc_trading.binance_silver.btcusdt_daily_trade_summary LIMIT 10;
```

The [data evaluation notebook](../pipeline_evaluation/data.py) displays samples and computes exact counts across all tables. It filters out null SMAs in its samples, so a short successful load can display no sample SMA rows. The [cost evaluation notebook](../pipeline_evaluation/costs.py) reports active Delta snapshot sizes, volume size and available usage or runtime data for the configured interval. A missing system table or an unpriced SKU leaves cost evidence incomplete.

## Manage the definitions

Run [deployment notebook 05](../setup_init/05_deploy_orchestration.py) with both jobs idle after changing their YAML. It updates job settings without running a reset. Use [run_tasks](../debug_sql/run_tasks.py) to start one job or [stop_tasks](../debug_sql/stop_tasks.py) to cancel a specific run ID.
