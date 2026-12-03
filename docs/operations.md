# Finding the data and following a run

## Where to look in Databricks

| Question | Workspace location | Evidence to inspect |
|---|---|---|
| Did Binance deliver the day? | **Catalog → btc_trading → binance_bronze → Volumes → landing_zone** | Expand `zipped` and `unzipped`. Only the final matching CSV in `unzipped` is input to Bronze. |
| What did Spark store? | **Catalog → btc_trading → schema → table** | Open the columns and sample data. Use SQL Editor for filtered queries and Delta history. |
| What should run next? | **Jobs & Pipelines → job → Tasks** | The graph shows prerequisites. Select a task to see its workspace notebook path and parameters. The version-controlled definitions live in [orchestration](../orchestration/). |
| What actually ran? | **Jobs & Pipelines → job → Runs → run → task** | Inspect status, duration, parameters, task output and errors. Follow the first failing task. Record the job run ID to find its summary baseline. |
| Which files feed this Silver record? | **SQL Editor** | Select `trade_id, trade_timestamp_utc, source_file, ingested_at` from the Silver trades table. `source_file` identifies the CSV that supplied the row. |

## Four jobs, two operating modes

| Job | Parameters and scope | Task sequence |
|---|---|---|
| `ingestion_full` | Inclusive ISO dates. Defaults to configured historical start through yesterday UTC. | One historical ingestion task writes ZIPs and CSVs. |
| `full` | Scans the current landing listing, independently of ingestion parameters. | Landing DQ → reset → Bronze → Silver trades → Silver summary → summary DQ → four parallel Gold branches. |
| `ingestion_delta` | Inclusive ISO dates. Both blank means yesterday UTC. Explicit dates can fill a contiguous gap. | One ingestion task writes the same volume and checks the requested file count. |
| `delta` | Processes available input. Summary coverage runs from landing minimum through yesterday UTC. | Landing DQ → Bronze → Silver trades → Silver summary → summary DQ → four parallel Gold branches → prune after all four succeed. |

The two ingestion jobs end after the files are available. Start the corresponding processing job after verifying ingestion. Each YAML queues runs and sets one concurrent run **per job**. A full run and a delta run could still overlap if launched separately. The processing tasks have a four-hour timeout and zero automatic task retries. The downloader has its own HTTP retry policy.

The landing task publishes a dictionary under the task-value key `scope`. The workflow passes it to the full reset and the post-summary check where applicable. Running either consumer notebook alone with blank widgets skips that handoff and fails to decode the scope. Use the job graph for a normal run.

## Inspect a completed run

```sql
SELECT load_mode, lo, hi, summary_hi, validated_at, job_run_id
FROM btc_trading.orchestration.dq_summary_baseline
WHERE symbol = 'BTCUSDT'
ORDER BY validated_at DESC;
```

The baseline confirms successful Silver coverage. Use the same run's graph for Gold and prune status. For commit-level evidence, run:

```sql
DESCRIBE HISTORY btc_trading.binance_silver.btcusdt_daily_trade_summary LIMIT 10;
```

The [data evaluation notebook](../pipeline_evaluation/data.py) displays samples and computes exact counts across all tables. It filters out null SMAs in its samples, so a short successful load can display no sample SMA rows. The [cost evaluation notebook](../pipeline_evaluation/costs.py) reports active Delta snapshot sizes, volume size and available usage or runtime data for the configured interval. A missing system table or an unpriced SKU leaves cost evidence incomplete.

## Manage the definitions

Use [the redeploy notebook](../setup_redeploy/01_redeploy_orchestration.py) after changing YAML, paths or job environment settings. Run it when all four jobs are idle. It validates the four definitions, resolves IDs and replaces job settings from YAML. Keep durable changes in YAML, including any schedule you add. For notebook-driven control, [run_tasks.py](../debug_sql/run_tasks.py) launches the selected job and prints a run ID. [stop_tasks.py](../debug_sql/stop_tasks.py) cancels a specific active run by run ID. Inspect any committed work before restarting.

## Updating an existing checkout to use the repository root

The repository root is the folder containing `config.json`. In the workspace it might be `/Workspace/Users/<user>/bitcoin-pipeline-benchmark-databricks`. The repository name can end in `-databricks`. Remove only the extra directory component below that root.

| Where to edit | Old path or expression | Root-level replacement |
|---|---|---|
| Bootstrap cell of each source notebook in `debug_sql/`, `etl/`, `historical_data/`, `orchestration/`, `pipeline_evaluation/`, `quality/`, `setup_init/`, and `setup_redeploy/` | Root-detection marker `databricks/src/configuration.py` | `src/configuration.py` |
| Same notebook cell | Import search paths pointing at `_repo / "databricks"` or `_repo / "databricks/src"` | Add both the repository root and its `src` directory as shown below. |
| `src/configuration.py`, function `load_config` | Workspace root fallback `str(root / 'databricks')` | `str(root)` |
| `src/job_sync.py`, function `render_settings` | Read YAML from `databricks/orchestration`; validate source notebooks under `repo_root / 'databricks' / relative_path` | Read from `orchestration`; validate under `repo_root / relative_path`. |
| `tests/test_names.py` and `tests/test_project.py` | `parents[2]`, `databricks/src` | Use `parents[1]`; add `ROOT` and `ROOT / 'src'` to the import path. In the workspace-path test, end the example at `separate-repo`. |
| `config.json`, if an override was set | A `databricks_project_root` value ending in an extra `/databricks` directory | Use an empty string for automatic detection, or the absolute workspace path to the folder containing `config.json`. |

The notebook bootstrap uses these two import paths because notebooks import both top-level modules and modules under the `src` namespace.

```python
sys.path.insert(0, str(_repo))
sys.path.insert(0, str(_repo / "src"))
```

Keep the `databricks` settings key, `databricks.sdk` imports and `${databricks_project_root}` YAML variable. That variable expands to the corrected workspace root. For example, the Bronze task should resolve to `<workspace-repo>/etl/bronze_btcusdt_trades_raw`.

After updating an existing Git folder, run [01_redeploy_orchestration.py](../setup_redeploy/01_redeploy_orchestration.py) with the jobs idle. Open **Jobs & Pipelines → delta → Tasks**, select the Bronze task and confirm the resolved notebook path. Redeployment refreshes the stored job definitions without running the full data reset.
