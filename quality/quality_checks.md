# Quality checks

The root task validates one snapshot of the Parquet volume root. It rejects missing, empty or invalid daily archive names, duplicated dates and gaps between the earliest and latest dates. Before loading, it checks the selected files for rows and the expected seven string columns. It publishes `lo`, `hi` and `summary_hi` using Databricks task values. Full resets run only after this check succeeds.

`DQ_AFTER_SUMMARY` requires exactly one BTCUSDT summary row for every day in the root's scope. D is the UTC date at the root check. Full requires D−2 and loads history through that date. Delta requires D−1 and loads only that day. Both validate summary coverage through their respective endpoints. Delta limits the lower bound to the retained window. Four Gold branches depend on this successful check. A missing summary row can be reconstructed by the preceding summary model before the check runs. To demonstrate failure itself, inspect or validate immediately after deletion and before running delta.

`DQ_SUMMARY_BASELINE` records the last successful summary check per load mode. It is not consulted before creating a summary and does not require bootstrapping. It is not evidence that downstream Gold or pruning succeeded.

These checks mirror the Snowflake project's coverage checks, not a comprehensive record-level data contract. In particular, they do not verify every Parquet trade field or detect same-count corrections.
