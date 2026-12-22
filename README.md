# Bitcoin Pipeline Benchmark · Databricks

Build daily Bitcoin trading indicators from Binance BTCUSDT spot trades on Databricks. Supply daily Parquet files in a Unity Catalog volume. Auto Loader writes raw Delta rows to Bronze, Silver normalizes trades and aggregates daily activity, and Gold calculates SMA, CVD and VWAP. Databricks needs no Binance connection.

## 1. Open the project in Databricks

1. Create a [Databricks Free Edition workspace](https://www.databricks.com/learn/free-edition). Use serverless compute for notebooks and the SQL warehouse for queries. You need permission to create a catalog, schemas, a volume, tables and jobs.
2. In **Workspace**, open your user folder and choose **Create → Git folder**. Paste the URL below and select `main`. Use your own fork instead if you want to push changes.

   ```text
   https://github.com/saradfrz/bitcoin-pipeline-benchmark-databricks.git
   ```

3. Open the cloned folder. Confirm that [config.json](config.json), [src/configuration.py](src/configuration.py) and [setup_init/](setup_init/) are together in the same repository tree. Keep the notebooks in place so they can locate their configuration and imports.

The entire first run happens in Databricks. You can skip installing Spark, Java and Python locally.

## 2. Check the destination

For an empty workspace, leave [config.json](config.json) at its defaults. Check these settings before running any notebooks in a shared workspace.

| Setting | First installation |
| --- | --- |
| `databricks_project_root` | Keep the empty string to discover the Git folder automatically. |
| `databricks.catalog` | Use `btc_trading` in a fresh workspace. If you change it, substitute that name in the paths and SQL below. |
| `databricks.schemas` | Keep `binance_bronze`, `binance_silver`, `binance_gold` and `data_quality`. |
| `databricks.symbol` | Keep `BTCUSDT`. The pipeline validates this symbol. |
| `databricks.retention_days` | Default 366. The 200-day moving average requires at least 200. |
| `databricks.jobs.ids` | Leave the IDs unset until the first deployment. Never reuse IDs from another workspace. |

## 3. Install and load

1. Run the five notebooks in [setup_init](setup_init/) in numeric order. They create the catalog and volume, Bronze, Silver, Gold and quality tables, then deploy two manual jobs. Keep the job IDs printed by notebook 05 in your workspace copy of the configuration if explicit binding is needed.
2. Upload completed files directly to `/Volumes/btc_trading/binance_bronze/landing_zone`. Use one `BTCUSDT-trades-YYYY-MM-DD.parquet` per UTC day with no gaps. Keep filenames immutable and finish uploading before starting a run. See the [seven-column contract](docs/data-model.md).
3. Run [dq_landing_scope](quality/dq_landing_scope.py) to inspect the date range and Parquet footers. Confirm both endpoints against your expected coverage.
4. Run `bitcoin_BTCUSDT_full` for the initial load. **Full clears existing Bronze, Silver and Gold tables and the Parquet checkpoint after validation.** Full requires continuous history through D−2. D is the UTC date when landing validation starts. D−1 can already be in the volume. A missing D−2 stops full before reset.
5. Run `bitcoin_BTCUSDT_delta` to load D−1 only. It requires yesterday’s file and prunes tables to the configured window ending yesterday. If you missed earlier days, rebuild history with full first. Source files stay in the volume. Keep full and delta runs separate.

For a small test in an empty catalog, stage D−2 and D−1 together. Run full, confirm only D−2 is present, then run delta twice without changing the files. The query should return two daily rows with unchanged counts and volumes on the last run.

```sql
SELECT data, quantidade_trades, volume_total_btc, volume_total_usdt, vwap_diario
FROM btc_trading.binance_silver.btcusdt_daily_trade_summary
ORDER BY data;
```

## Migrating from CSV

Pause any old download schedules in the workspace. Notebook 05 updates only the two processing jobs. Run full with the complete Parquet history before using delta against a previous CSV deployment. CSV and Parquet paths have separate checkpoints and would otherwise risk duplicating trades.

## Optional local preparation

For existing headerless CSV files in `unzipped/`, use the local converter from the repository root. It writes to `parquet/` and replaces matching outputs. Skip this step if the files are ready. Upload the files themselves directly to the volume.

```powershell
python -m pip install -r local/requirements.txt
python local/download_files_locally.py
```

See [operations](docs/operations.md), [quality checks](quality/quality_checks.md) and [debugging](docs/debugging.md).
