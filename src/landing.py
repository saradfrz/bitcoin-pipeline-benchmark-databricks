"""Read the local converter's Parquet contract from the Bronze volume."""
from datetime import date, datetime, timedelta, timezone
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


def inspect_landing(config, mode, today=None):
    """Validate the daily files and read their footers before allowing a reset."""
    import pyarrow as pa
    import pyarrow.parquet as pq

    if mode not in ('full', 'delta'):
        raise ValueError('Expected full or delta')
    today = today or datetime.now(timezone.utc).date()
    end = today - timedelta(days=2 if mode == 'full' else 1)
    root = Path(config['landing'])
    prefix = config['symbol'] + '-trades-'
    files = []
    for path in root.glob(prefix + '*.parquet'):
        day = date.fromisoformat(path.stem[len(prefix):])
        if day <= end:
            files.append(path)
    scope = landing_scope([(p.name, p.stat().st_size) for p in files], config['symbol'])
    if scope['hi'] != end.isoformat():
        raise ValueError(f'MISSING_DAY: {mode} requires {end} UTC')
    scope['load_lo'] = scope['lo'] if mode == 'full' else scope['hi']
    scope['mode'] = mode
    for path in files:
        if mode == 'delta' and path.name != f'{prefix}{end}.parquet':
            continue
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


def input_glob(symbol, scope):
    # Filter discovery before Auto Loader records files in its checkpoint.
    start = date.fromisoformat(scope['load_lo'])
    end = date.fromisoformat(scope['hi'])
    if start > end or (scope['mode'] == 'delta' and start != end):
        raise ValueError('Invalid Bronze load interval')
    dates = [str(start + timedelta(days=i)) for i in range((end - start).days + 1)]
    pattern = dates[0] if len(dates) == 1 else '{' + ','.join(dates) + '}'
    return f'{symbol}-trades-{pattern}.parquet'


def bronze_source(spark, config, scope):
    from pyspark.sql import functions as F

    schema = ', '.join(f'`{name}` STRING' for name in PARQUET_COLUMNS)
    stream = (spark.readStream.format('cloudFiles')
              .option('cloudFiles.format', 'parquet')
              .option('pathGlobFilter', input_glob(config['symbol'], scope))
              .option('cloudFiles.includeExistingFiles', 'true')
              .option('cloudFiles.maxFilesPerTrigger', config['max_files_per_trigger'])
              .schema(schema).load(config['landing']))
    return stream.select(
        *(F.col(name).alias(target) for name, target in PARQUET_COLUMNS.items()),
        F.lit(config['symbol']).alias('symbol'),
        F.col('_metadata.file_path').alias('source_file'),
        F.current_timestamp().alias('ingested_at'),
    )
