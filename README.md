# Bitcoin Pipeline Benchmark · Databricks

Turn one day of Binance BTCUSDT spot trades into Delta tables on Databricks Free Edition. You’ll load one CSV, verify the daily trading figures in SQL and append the next day using a separate pair of jobs.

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

## 3. Install the tables and jobs

In **Workspace → your Git folder → setup_init**, open each notebook in order and choose **Run all**. Wait for it to finish before opening the next. Databricks may hide the `.py` extension.

| Notebook | Result |
| --- | --- |
| [01_create_namespaces.py](setup_init/01_create_namespaces.py) | Catalog, schemas and the `landing_zone` volume with `zipped` and `unzipped` directories |
| [02_create_bronze_layer.py](setup_init/02_create_bronze_layer.py) | Raw trade table |
| [03_create_silver_layer.py](setup_init/03_create_silver_layer.py) | Typed trades, daily summary and quality baseline |
| [04_create_gold_layer.py](setup_init/04_create_gold_layer.py) | Four daily indicator tables |
| [05_deploy_orchestration.py](setup_init/05_deploy_orchestration.py) | Four jobs, their links and a JSON object containing the job IDs |

**Save the IDs before redeploying.** Replace the entire value of `databricks.jobs.ids` in your workspace copy of [config.json](config.json) with the JSON object printed by notebook 05. Preserve its full `bitcoin_BTCUSDT_...` keys. The short placeholder keys in the original file do not match the keys [job_sync.py](src/job_sync.py) looks up. Keep the other job settings intact.

In **Catalog**, expect eight empty tables across the four schemas. In **Jobs & Pipelines**, confirm the four jobs below. Start each job manually and wait for success before starting the next one.

| When | First, download the files | Then, process them |
| --- | --- | --- |
| Fresh installation | `bitcoin_BTCUSDT_ingestion_full` | `bitcoin_BTCUSDT_full` |
| Daily update | `bitcoin_BTCUSDT_ingestion_delta` | `bitcoin_BTCUSDT_delta` |

## 4. Download one day

In **SQL Editor**, run this query on the SQL warehouse. Copy the returned date for both job parameters. Choosing two days ago leaves yesterday for the next exercise.

```sql
SET TIME ZONE 'UTC';
SELECT date_sub(current_date(), 2) AS first_day;
```

1. Check that the day appears in the [Binance BTCUSDT archives](https://data.binance.vision/?prefix=data/spot/daily/trades/BTCUSDT/).
2. Open `bitcoin_BTCUSDT_ingestion_full` and select **Run now with different parameters**. Set **both** `start_date` and `end_date` to the copied date in `YYYY-MM-DD` format. The range includes both endpoints. Blank values can download the entire period from `2026-01-01` through yesterday UTC.
3. After the job finishes, open **Catalog → btc_trading → binance_bronze → Volumes → landing_zone → unzipped**. Expect one nonempty file named `BTCUSDT-trades-YYYY-MM-DD.csv`.

**If the workspace cannot reach Binance**, [Free Edition restricts outbound access](https://docs.databricks.com/aws/en/getting-started/free-edition-limitations). Download the daily ZIP from the archive link, extract the CSV and upload it through Catalog Explorer to the directory below. Preserve its filename and headerless contents. This replaces only the download step.

```text
/Volumes/btc_trading/binance_bronze/landing_zone/unzipped/
```

## 5. Process and verify

> **Warning** — After validating landing files, `bitcoin_BTCUSDT_full` clears the seven pipeline tables and removes the Bronze checkpoint. It reads every matching CSV in the volume. The ingestion date parameters do not limit this rebuild.

On the fresh installation, open **Jobs & Pipelines → bitcoin_BTCUSDT_full → Run now**. Wait for all four Gold tasks to succeed. Auto Loader stops once it has consumed the available files. Run this in **SQL Editor**.

```sql
SELECT s.data AS trade_date, s.quantidade_trades AS trade_count,
       s.preco_fechamento AS close_usdt, v.vwap_diario AS vwap_usdt,
       c.cvd_btc, a.sma_50d, b.sma_200d,
       CASE WHEN v.data IS NULL OR c.data IS NULL
              OR a.data IS NULL OR b.data IS NULL
            THEN 'MISSING GOLD ROW' ELSE 'ALL FOUR PRESENT' END AS gold_status
FROM btc_trading.binance_silver.btcusdt_daily_trade_summary s
LEFT JOIN btc_trading.binance_gold.mart_btcusdt_vwap v
  ON s.symbol = v.symbol AND s.data = v.data
LEFT JOIN btc_trading.binance_gold.mart_btcusdt_cvd c
  ON s.symbol = c.symbol AND s.data = c.data
LEFT JOIN btc_trading.binance_gold.mart_btcusdt_sma_50d a
  ON s.symbol = a.symbol AND s.data = a.data
LEFT JOIN btc_trading.binance_gold.mart_btcusdt_sma_200d b
  ON s.symbol = b.symbol AND s.data = b.data
WHERE s.symbol = 'BTCUSDT'
ORDER BY s.data DESC
LIMIT 10;
```

For one input day, expect **one row** with the requested date, a positive trade count, closing price, VWAP and CVD, and `ALL FOUR PRESENT`. VWAP weights prices by BTC volume. CVD accumulates aggressive buy volume minus aggressive sell volume in BTC.

Both moving averages should be `NULL` until you have 50 and 200 daily closes respectively. The status checks whether the Gold rows exist even during this warm-up period. If the query returns no rows, check the Silver summary first.

## 6. Append yesterday

1. Once yesterday’s UTC archive is available, run `bitcoin_BTCUSDT_ingestion_delta` with blank dates. If you waited several days, set the inclusive range from the first missing date through yesterday. For manual uploads, add one CSV for each missing date.
2. Check that the original CSV and all new dates are present. Run `bitcoin_BTCUSDT_delta` and wait for the retention task to finish.
3. Repeat the SQL check. After adding one day you should have two dates. Compare the first day’s trade count with the previous result.

Keep runs separate because the jobs share a volume, tables and a checkpoint. After the Gold tasks succeed, DELTA prunes files and rows older than the configured retention period. Keep separate copies if you need to reproduce older runs.

## Troubleshooting

| Symptom | What to check |
| --- | --- |
| Notebook cannot locate the configuration | Open the notebook inside the cloned Git folder and confirm the files in step 1. |
| Deployment reports an existing or ambiguous job | Verify ownership and the job URL. Use the full job keys from step 3. Deployment resets the settings of any job you select by ID. |
| `INCOMPLETE_INGESTION` or `EMPTY_LANDING` | Check publication dates, network access and the exact `unzipped` directory. |
| `BAD_ARCHIVE`, `DUPLICATE_DAY` or `MISSING_DAY` | Check for empty files, renamed copies and gaps. Keep one valid CSV per UTC date. |
| `BAD_SUMMARY` | Compare Silver dates with landing. FULL checks through the last file. DELTA checks through yesterday UTC. |
| A corrected CSV appears unchanged | A known path or unchanged trade count can hide corrections. Check [debugging and recovery](docs/debugging.md) before replaying. |

## Where to work next

- For column definitions and indicator calculations, see the [data model](docs/data-model.md) and [business guide](docs/business-fundamentals.md).
- To change a job, edit its [YAML definition](orchestration/), check the saved IDs and rerun notebook 05 while all jobs are idle. See [operations](docs/operations.md).
- To benchmark a run, record its dates, file count and duration. Set the evaluation interval in [config.json](config.json) to match before using [pipeline_evaluation/](pipeline_evaluation/).
