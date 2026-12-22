"""Read the local converter's Parquet contract from the Bronze volume."""
from pathlib import Path

from src.configuration import landing_scope, retention_start

# Source name to existing Bronze name. All seven fields remain strings.
PARQUET_COLUMNS = {
    'trade_id': 'trade_id',
    'price': 'price',
    'qty': 'quantity',
    'quote_qty': 'quote_quantity',
    'time': 'trade_time_us',
    'is_buyer_maker': 'is_buyer_maker',
    'is_best_match': 'is_best_match',
}


def inspect_landing(config, mode):
    """Validate the daily files and read their footers before allowing a reset."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    if mode not in ('full', 'delta'):
        raise ValueError('Expected full or delta')
    root = Path(config['landing'])
    files = list(root.glob(config['symbol'] + '-trades-*.parquet'))
    scope = landing_scope([(p.name, p.stat().st_size) for p in files], config['symbol'])
    for path in files:
        metadata = pq.read_metadata(path)
        schema = metadata.schema.to_arrow_schema()
        if (metadata.num_rows == 0 or sorted(schema.names) != sorted(PARQUET_COLUMNS)
                or any(field.type != pa.string() for field in schema)):
            raise ValueError(f'BAD_ARCHIVE: expected nonempty seven-string Parquet file: {path.name}')
    if mode == 'delta':
        cutoff = retention_start(scope['hi'], config['retention_days'])
        scope['lo'] = max(scope['lo'], cutoff.isoformat())
    scope['summary_hi'] = scope['hi']
    return scope


def bronze_source(spark, config):
    from pyspark.sql import functions as F

    schema = ', '.join(f'`{name}` STRING' for name in PARQUET_COLUMNS)
    path = f"{config['landing']}/{config['symbol']}-trades-*.parquet"
    stream = (spark.readStream.format('cloudFiles')
              .option('cloudFiles.format', 'parquet')
              .option('cloudFiles.useStrictGlobber', 'true')
              .option('cloudFiles.includeExistingFiles', 'true')
              .option('cloudFiles.maxFilesPerTrigger', config['max_files_per_trigger'])
              .schema(schema).load(path))
    return stream.select(
        *(F.col(name).alias(target) for name, target in PARQUET_COLUMNS.items()),
        F.lit(config['symbol']).alias('symbol'),
        F.col('_metadata.file_path').alias('source_file'),
        F.current_timestamp().alias('ingested_at'),
    )
