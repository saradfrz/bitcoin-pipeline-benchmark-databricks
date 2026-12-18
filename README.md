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

