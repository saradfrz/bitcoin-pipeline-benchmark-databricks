# Data model and lineage

A Binance archive holds many executions. Bronze preserves the rows as received, Silver models the executions and their daily aggregate, and Gold publishes four projections at the daily grain. The project handles one instrument. It has no customer, order, instrument dimension or exchange-wide order book. The symbol still belongs in joins so the intended grain stays explicit.

| Location under `btc_trading` | Grain and logical identifier | Values and lineage |
|---|---|---|
| `binance_bronze.landing_zone` (volume) | One file per symbol and UTC date in each of `zipped/` and `unzipped/` | Original ZIP, extracted CSV and a separate checkpoint directory. The volume is accessed by file path. |
| `binance_bronze.bronze_btcusdt_trades_raw` | One row per ingested CSV record | Seven fields in source order plus `symbol`, `source_file`, `ingested_at`. Repeated source records remain visible. |
| `binance_silver.btcusdt_trades` | One row per normalized execution. Expected business key `(symbol, trade_id)` | Retains raw file lineage, types the fields and derives `trade_timestamp_utc`. No unique constraint or trade-ID deduplication enforces the business key. |
| `binance_silver.btcusdt_daily_trade_summary` | One row per `(symbol, data)` | `data` is the UTC date derived from the trade timestamp. Compute daily measures from all dated trades for each affected day. |
| `binance_gold.mart_btcusdt_sma_50d`, `mart_btcusdt_sma_200d` (same schema) | One row per symbol and date in each mart | Daily close and `sma_50d` or `sma_200d`, expressed in USDT per BTC. Missing warm-up history yields null. |
| `binance_gold.mart_btcusdt_cvd` | One row per symbol and date | `delta_btc` is the day's signed flow. `cvd_btc` accumulates it. |
| `binance_gold.mart_btcusdt_vwap` | One row per symbol and date | Daily `volume_total_btc`, `volume_total_usdt` and their ratio `vwap_diario`. |
| `orchestration.dq_summary_baseline` | Latest passing check per `(symbol, load_mode)` | Landing bounds `lo`, `hi`, checked endpoint `summary_hi`, timestamp `validated_at` and `job_run_id`. Each pass replaces the previous record for that mode. |

## Trade contract

The headerless Bronze input uses the order below. Assigning columns by position makes an upstream column reorder significant even when a CSV still parses.

| CSV position and Bronze string | Silver representation | Meaning |
|---|---|---|
| 1. `trade_id` | BIGINT | Execution identifier and time-order tie breaker |
| 2. `price` | DECIMAL(38,8) | USDT per BTC |
| 3. `quantity` | DECIMAL(38,8) | BTC traded |
| 4. `quote_quantity` | DECIMAL(38,8) | USDT traded, as supplied by the source |
| 5. `trade_time_us` | BIGINT and derived TIMESTAMP | Unix epoch microseconds for supported Spot archives from 2025 onward |
| 6. `is_buyer_maker` | BOOLEAN | True if the buyer provided resting liquidity |
| 7. `is_best_match` | BOOLEAN | Source flag retained for traceability |

Normalization trims input, uses tolerant numeric casts, accepts case-insensitive true/false and guards timestamp conversion. An invalid field may become null in Silver. A null event timestamp excludes the record from the daily summary. `ingested_at` answers when Databricks ingested the row. It is carried from Bronze into Silver even when the trade happened months earlier. [Source contract](https://github.com/binance/binance-public-data)

## Daily measures

| Field family | Derivation |
|---|---|
| `primeiro_timestamp`, `ultimo_timestamp`, `primeiro_trade_id`, `ultimo_trade_id` | Earliest and latest events. Open uses ascending `(trade_time_us, trade_id)`, close uses descending order. |
| `preco_abertura`, `preco_maximo`, `preco_minimo`, `preco_fechamento` | Open, high, low, close. `preco_medio_simples` averages the execution prices with equal weight. |
| `volume_total_btc`, `volume_total_usdt` | Sums of quantity and quote quantity. Buyer- and seller-initiated components are stored as `volume_comprador_*` and `volume_vendedor_*`. |
| `quantidade_trades`, `trades_compradores`, `trades_vendedores` | Count of dated executions and counts by initiating side. Unknown maker flags appear only in the total. |
| `delta_btc`, `delta_usdt`, `desequilibrio_percentual`, `vwap_diario` | Signed volume in each unit, signed BTC volume as a percentage of total BTC volume, and daily volume-weighted price. |

Join Gold marts to the summary on **both** `symbol` and `data`. Joining a daily volume to individual trades repeats it once for every execution. Aggregate the trades to the daily grain first if you intend to reconcile totals. Inspect the physical types with `DESCRIBE TABLE btc_trading.binance_silver.btcusdt_daily_trade_summary`. [Transformation definitions](../src/transforms.py)
