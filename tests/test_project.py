from pathlib import Path
from datetime import date, timedelta
import sys
import pytest
ROOT=Path(__file__).resolve().parents[1]
sys.path.insert(0, str(ROOT))
sys.path.insert(0,str(ROOT/'src'))
from configuration import landing_scope, load_config
from job_sync import render_settings


def test_landing():
    assert load_config(ROOT)['landing'] == '/Volumes/btc_trading/binance_bronze/landing_zone'
    assert landing_scope([('BTCUSDT-trades-2026-01-01.parquet',1),('BTCUSDT-trades-2026-01-02.parquet',2)],'BTCUSDT')['hi']=='2026-01-02'
    for files in [[],[('BTCUSDT-trades-2026-02-30.parquet',1)], [('BTCUSDT-trades-2026-01-01.parquet',0)],
                  [('BTCUSDT-trades-2026-01-01.parquet',1)]*2,
                  [('BTCUSDT-trades-2026-01-01.parquet',1),('BTCUSDT-trades-2026-01-03.parquet',1)]]:
        with pytest.raises(ValueError):landing_scope(files,'BTCUSDT')


def test_yaml_graphs():
    config=load_config(ROOT)
    for key in ['bitcoin_BTCUSDT_full','bitcoin_BTCUSDT_delta']:
        settings=render_settings(config,key)
        assert settings['name']==key
        assert settings['max_concurrent_runs']==1
        assert len(settings['tasks'])==10
        assert 'schedule' not in settings
        if key=='bitcoin_BTCUSDT_delta':assert len(settings['tasks'][-1]['depends_on'])==4
        if key=='bitcoin_BTCUSDT_full':assert settings['tasks'][1]['task_key']=='FULL_RESET_AFTER_LANDING_CHECK'


@pytest.fixture(scope='module')
def spark():
    from pyspark.sql import SparkSession
    s=(SparkSession.builder.master('local[2]').appName('binance-tests')
       .config('spark.ui.enabled','false').config('spark.sql.shuffle.partitions','2')
       .config('spark.sql.session.timeZone','UTC').getOrCreate())
    s.sparkContext.setLogLevel('ERROR')
    yield s
    s.stop()


def test_summary_backfill(spark):
    from transforms import normalize, summarize, changed_days
    from pyspark.sql import functions as F
    raw = spark.sql('''
        SELECT *, current_timestamp() AS ingested_at FROM VALUES
          ('2','12','2','24','1767225600000002','true','true','BTCUSDT','day1'),
          ('1','10','1','10','1767225600000001','false','true','BTCUSDT','day1'),
          ('3','20','3','60','1767312000000001','false','true','BTCUSDT','day2')
        AS raw(trade_id, price, quantity, quote_quantity, trade_time_us,
               is_buyer_maker, is_best_match, symbol, source_file)
    ''')
    trades=normalize(raw).withColumn('data',F.to_date('trade_timestamp_utc'))
    summary=summarize(trades).cache()
    rows=summary.orderBy('data').collect()
    assert len(rows)==2
    assert rows[0].preco_abertura==10 and rows[0].preco_fechamento==12
    assert rows[0].quantidade_trades==2 and rows[0].delta_btc==-1
    assert changed_days(trades,summary).count()==0
    missing=summary.where(F.col('data')!=date(2026,1,1))
    days=changed_days(trades,missing)
    assert days.first().data==date(2026,1,1)
    rebuilt=summarize(trades.join(days,['symbol','data']))
    assert rebuilt.first().asDict()==rows[0].asDict()
    # A new trade on an existing date must also flag the day.
    assert changed_days(trades.unionByName(trades.where("trade_id=1")),summary).count()==1
    summary.unpersist()


def test_gold_incremental_matches_full(spark):
    from transforms import sma, cvd, vwap
    from pyspark.sql import functions as F
    daily = spark.sql('''
        SELECT 'BTCUSDT' AS symbol, date_add(DATE '2026-01-01', int(id)) AS data,
               double(id+1) AS preco_fechamento, pow(-1,id) AS delta_btc,
               double(2) AS volume_total_btc, double(2*(id+1)) AS volume_total_usdt
        FROM range(205)
    ''')
    d=date(2026,2,1)
    changed=daily.withColumn('preco_fechamento',F.when(F.col('data')==d,999.).otherwise(F.col('preco_fechamento'))).withColumn(
       'delta_btc',F.when(F.col('data')==d,5.).otherwise(F.col('delta_btc'))).withColumn(
       'volume_total_usdt',F.when(F.col('data')==d,100.).otherwise(F.col('volume_total_usdt')))
    for model in [lambda a,b,f:sma(a,b,50,f),lambda a,b,f:sma(a,b,200,f),cvd,vwap]:
        old=model(daily,None,True).cache();old.count()
        incremental=model(changed,old,False)
        rows=incremental.collect()
        actual={r.data:r.asDict() for r in rows}
        expected={r.data:r.asDict() for r in model(changed,None,True).collect()}
        assert actual and all(v==expected[k] for k,v in actual.items())
        combined={r.data:r.asDict() for r in old.collect()};combined.update(actual)
        assert combined==expected
        hole=old.where(F.col('data')!=d)
        assert any(r.data==d for r in model(daily,hole,False).collect())
        old.unpersist()


def test_sync_preserves_ids_and_sends_complete_settings():
    from types import SimpleNamespace
    from job_sync import sync_jobs
    config=load_config(ROOT)
    calls=[]
    class Jobs:
        def list(self,name):
            return [SimpleNamespace(job_id=42,settings=SimpleNamespace(name=name,tags={'project':'databricks-benchmark'}))] if name=='bitcoin_BTCUSDT_full' else []
        def list_runs(self,**kw):return []
    class Api:
        def do(self,method,path,body):
            calls.append((path,body));return {'job_id':100+len(calls)}
    client=SimpleNamespace(jobs=Jobs(),api_client=Api(),config=SimpleNamespace(host='https://example.invalid'))
    result=sync_jobs(config,client)
    assert result['bitcoin_BTCUSDT_full']==42
    assert calls[0][0]=='/api/2.2/jobs/reset'
    assert len(calls[0][1]['new_settings']['tasks'])==10
    assert len([p for p,b in calls if p.endswith('/create')])==1


def test_sync_validates_every_target_before_mutation():
    from types import SimpleNamespace
    from job_sync import sync_jobs
    config=load_config(ROOT)
    class Jobs:
        def list(self,name):
            if name=='bitcoin_BTCUSDT_delta':return [SimpleNamespace(job_id=1,settings=SimpleNamespace(name=name,tags={}))]
            return []
    client=SimpleNamespace(jobs=Jobs())
    with pytest.raises(ValueError,match='not tagged'):
        sync_jobs(config,client)


def test_parquet_landing(tmp_path):
    import pyarrow as pa
    import pyarrow.parquet as pq
    from src.landing import inspect_landing, PARQUET_COLUMNS
    from src.configuration import retention_start

    config = dict(load_config(ROOT), landing=str(tmp_path))
    (tmp_path / 'BTCUSDT-trades-2026-01-01.csv').touch()
    with pytest.raises(ValueError, match='EMPTY_LANDING'):
        inspect_landing(config, 'full', date(2026, 1, 4))
    path = tmp_path / 'BTCUSDT-trades-2026-01-02.parquet'
    table = pa.table({name: ['1'] for name in PARQUET_COLUMNS})
    pq.write_table(table, path)
    for mode in ('full', 'delta'):
        scope = inspect_landing(config, mode, date(2026, 1, 4 if mode == 'full' else 3))
        assert scope['lo'] == scope['hi'] == scope['summary_hi'] == '2026-01-02'
    assert retention_start('2026-01-02', 366) == date(2025, 1, 2)
    for invalid in (table.slice(0, 0), table.drop(['qty']), table.set_column(0, 'trade_id', pa.array([1]))):
        pq.write_table(invalid, path)
        with pytest.raises(ValueError, match='BAD_ARCHIVE'):
            inspect_landing(config, 'full', date(2026, 1, 4))


def test_bronze_projection(spark):
    from src.landing import bronze_source
    from src.transforms import RAW_COLUMNS, normalize
    from unittest.mock import MagicMock

    # Stand in for the Databricks-only cloudFiles reader, then use real Spark expressions.
    client = MagicMock()
    reader = client.readStream
    reader.format.return_value = reader.option.return_value = reader.schema.return_value = reader
    reader.load.return_value = spark.sql("""
        SELECT '7' trade_id, '10.50' price, '2' qty, '21' quote_qty,
               '1767225600000001' AS `time`, 'False' is_buyer_maker, 'True' is_best_match,
               named_struct('file_path', '/sample.parquet') AS _metadata
    """)
    config = load_config(ROOT)
    raw = bronze_source(client, config, dict(mode='delta', load_lo='2026-01-01', hi='2026-01-01'))
    reader.format.assert_called_once_with('cloudFiles')
    reader.option.assert_any_call('cloudFiles.format', 'parquet')
    reader.option.assert_any_call('pathGlobFilter', 'BTCUSDT-trades-2026-01-01.parquet')
    reader.load.assert_called_once_with(config['landing'])
    assert raw.columns == RAW_COLUMNS + ['symbol', 'source_file', 'ingested_at']
    row = normalize(raw).first()
    assert (row.quantity, row.quote_quantity, row.trade_time_us) == (2, 21, 1767225600000001)
    assert row.source_file == '/sample.parquet' and row.is_buyer_maker is False


def test_split_at_utc_midnight(tmp_path, spark):
    import pyarrow as pa
    import pyarrow.parquet as pq
    from src.landing import inspect_landing, input_glob, PARQUET_COLUMNS

    config = dict(load_config(ROOT), landing=str(tmp_path))
    today = date(2027, 1, 1)
    table = pa.table({k: ['1'] for k in PARQUET_COLUMNS})
    paths = [tmp_path / f'BTCUSDT-trades-{today-timedelta(days=n)}.parquet' for n in range(4)]
    for path in paths:
        pq.write_table(table, path)
    for mode, expected in [('full', [True, True, False, False]), ('delta', [False, False, True, False])]:
        scope = inspect_landing(config, mode, today)
        glob = input_glob(config['symbol'], scope)
        matcher = spark._jvm.org.apache.hadoop.fs.GlobPattern(glob)
        assert [matcher.matches(p.name) for p in reversed(paths)] == expected
        assert scope['summary_hi'] == scope['hi'] == ('2026-12-30' if mode == 'full' else '2026-12-31')
    paths[1].unlink()
    assert inspect_landing(config, 'full', today)['hi'] == '2026-12-30'
    with pytest.raises(ValueError, match='MISSING_DAY'):
        inspect_landing(config, 'delta', today)
    paths[2].unlink()
    with pytest.raises(ValueError, match='MISSING_DAY'):
        inspect_landing(config, 'full', today)
