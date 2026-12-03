# BTCUSDT trade pipeline on Databricks Free Edition

Build a daily trading dataset from Binance Spot executions. The first run takes one published CSV through raw trades, typed trades, a UTC daily summary and four indicator tables. Start with one day so you can verify the numbers before committing Free Edition compute to a historical load.

## 1. Create the workspace and bring in the project

1. [Sign up for Free Edition](https://docs.databricks.com/aws/en/getting-started/free-edition) and open the workspace. Use serverless notebook compute for setup and the included SQL warehouse for the SQL examples.
2. Extract the project locally. Put its contents in a Git repository you control, commit and push. At the repository root you should see `config.json`, `requirements.txt`, `docs/` and the top-level folders `etl/`, `src/`, `orchestration/` and `setup_init/`. For an existing repository, copy at that level. Each notebook searches its ancestors for **both** `config.json` and `src/configuration.py`.
3. In **Workspace**, open your user folder and choose **Create → Git folder**. Enter your repository URL, authenticate with the Git provider if prompted, and select the branch containing these files. Open [setup_environment.py](setup_init/setup_environment.py) inside this Git folder. Databricks displays source notebooks without the `.py` suffix. [Git folder instructions](https://docs.databricks.com/aws/en/repos/git-operations-with-repos)
4. In the notebook environment, make the packages in [requirements.txt](requirements.txt) available (`requests`, `PyYAML`, `databricks-sdk`). Apply the environment before running setup. The job YAML defines the dependencies for the separate job runs. [Serverless environment configuration](https://docs.databricks.com/aws/en/compute/serverless/dependencies)

For an existing checkout or deployed job that still uses the old paths, see [the exact path edits and redeployment steps](docs/operations.md#updating-an-existing-checkout-to-use-the-repository-root).

## 2. Set the destination and deploy

Open [config.json](config.json). Use a dedicated catalog and schema set for the lab. The defaults create `btc_trading` with schemas `binance_bronze`, `binance_silver`, `binance_gold` and `orchestration`. Your identity needs permission to create the catalog or use an existing writable catalog, create schemas, tables and a volume there, and create and run jobs. If using another catalog, set `databricks.catalog` first and substitute its name in the SQL examples. Leave the symbol as `BTCUSDT` and leave `databricks_project_root` empty for the standard layout.

Run all cells in **setup_init/setup_environment**. It creates the namespaces, landing directories, seven analytical tables, one DQ table and four job definitions. The last cell prints links and IDs for `ingestion_full`, `full`, `ingestion_delta` and `delta`. Save these IDs under `databricks.jobs.ids` for this workspace. If the workspace already contains a job with one of those names, inspect its owner and project tag before choosing an ID. Deployment resets the settings of an adopted job.

Open **Catalog → btc_trading** and confirm that the tables exist. Empty tables are expected here. Open **Jobs & Pipelines** and find the four jobs. The YAML supplies no schedule or cross-job trigger.

## 3. Run one complete day

1. Choose a published UTC date from 2025 onward. For a first run on an empty landing volume, use **two days before today UTC**. This leaves yesterday for an incremental exercise. If the archive is unavailable, select an earlier published day.
2. Open **Jobs & Pipelines → ingestion_full → Run now with different parameters**. Set **both** `start_date` and `end_date` to the same date in `YYYY-MM-DD` format. Blank parameters default to the configured full start (initially 2026-01-01) through yesterday UTC. Check the actual date range before starting a long download.
3. Wait for success. In **Catalog → btc_trading → binance_bronze → Volumes → landing_zone → unzipped**, verify a nonempty `BTCUSDT-trades-YYYY-MM-DD.csv`. If outbound access blocks Binance, download that day's ZIP locally from the [official archives](https://data.binance.vision/?prefix=data/spot/daily/trades/BTCUSDT/), extract the headerless CSV and upload it to **unzipped** through Catalog Explorer. Preserve the filename. This substitutes for the ingestion job only. Free Edition restricts outbound domains and compute usage. [Free Edition limits](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations)
4. In the fresh lab, run **full** and wait for all four Gold tasks to succeed. **Full truncates all seven analytical tables and removes the Bronze checkpoint after the landing check passes.** It rebuilds from every matching CSV in landing. Verify the entire intended history is present before using it against populated tables.
5. In **SQL Editor**, select the warehouse and run the following query. On a one-day first run, expect one row, a positive trade count, populated VWAP and CVD for valid input, and two null SMAs during warm-up. A missing Gold row would disappear in this inner join, so also check that one row was returned.

```sql
SELECT s.data, s.quantidade_trades, s.preco_fechamento,
       v.vwap_diario, c.cvd_btc, a.sma_50d, b.sma_200d
FROM btc_trading.binance_silver.btcusdt_daily_trade_summary s
JOIN btc_trading.binance_gold.mart_btcusdt_vwap v USING (symbol, data)
JOIN btc_trading.binance_gold.mart_btcusdt_cvd c USING (symbol, data)
JOIN btc_trading.binance_gold.mart_btcusdt_sma_50d a USING (symbol, data)
JOIN btc_trading.binance_gold.mart_btcusdt_sma_200d b USING (symbol, data)
ORDER BY s.data DESC LIMIT 10;
```

## 4. Append the next day

After yesterday's UTC archive is published, run **ingestion_delta** with blank parameters for yesterday, wait for success, then run **delta**. If your first run ended earlier than two days ago, set the ingestion parameters from the next missing day through yesterday. Delta validates the daily summary through yesterday UTC. Inspect the same query for the additional days. A second processing run with the same immutable files should preserve trade counts. Keep ingestion, full and delta runs from overlapping because they share files, tables and checkpoint state.

## What each phase produces

| Phase | Input → output | What happens |
|---|---|---|
| Landing | Binance daily ZIP → volume CSV | The downloader streams the archive to disk, extracts one CSV and checks the requested inclusive date range was delivered. |
| Bronze | CSV → raw Delta table | Auto Loader appends seven string fields with symbol, file path and ingestion time. An AvailableNow run consumes available files in micro-batches and stops. |
| Silver trades | Bronze → typed Delta trades | Convert identifiers, decimals, flags and UTC microseconds. Append rows for file paths absent from Silver. |
| Silver summary | Typed executions → daily facts | Rebuild missing days or days with changed trade counts. Merge OHLC, volume, counts, VWAP and signed flow by symbol and UTC date. |
| Gold | Daily facts → four Delta marts | Publish SMA50, SMA200, cumulative volume delta and daily VWAP independently after summary validation. |
| Retention | Successful delta → bounded history | After all four marts succeed, delete matching files and rows strictly older than the configured cutoff (366 days by default). |

## Which checks can stop a run?

| Where | Rule | Consequence |
|---|---|---|
| Ingestion | One extracted CSV per requested date, from 2025 onward through yesterday UTC | An unavailable date can produce `INCOMPLETE_INGESTION`. Verify the requested endpoints as well as internal gaps. |
| Processing root | At least one recognized BTCUSDT CSV, valid date and name, nonzero size, unique dates and no gaps between the earliest and latest recognized files | Stops before Bronze or the full reset. Publishes `lo`, `hi`, `summary_hi` for downstream tasks. Unrelated files and partial downloads are ignored. |
| After Silver summary | Exactly one BTCUSDT row per calendar date from `lo` through `hi` for full, or through yesterday UTC for delta | `BAD_SUMMARY` blocks all Gold branches. A pass updates the latest baseline for that symbol and mode. |

These gates establish date coverage. Duplicated trade IDs, invalid numeric values and same-count corrections need separate inspection. The [debugging guide](docs/debugging.md) includes queries for these cases.

## Documentation

| If you want to… | Open |
|---|---|
| Understand the tables, keys, columns and lineage | [Data model](docs/data-model.md) |
| Interpret a trade, OHLC, volume, VWAP, CVD and SMA | [Business fundamentals](docs/business-fundamentals.md) |
| Locate files and tables, follow a run or redeploy jobs | [Orchestration and data access](docs/operations.md) |
| Diagnose a failed task or an unexpected result | [Debugging and recovery](docs/debugging.md) |
| Understand checkpoints, replay, merge, windows and retention | [Data engineering fundamentals](docs/engineering.md) |
