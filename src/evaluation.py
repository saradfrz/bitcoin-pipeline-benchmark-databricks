"""Databricks equivalents of Snowflake data.sql and costs.sql."""
from datetime import datetime
from functools import reduce
from pyspark.sql import functions as F


def data_report(pipeline, display):
    for key in pipeline.t:
        frame=pipeline.table(key)
        if key=='bronze':
            order=[F.expr('try_cast(trade_time_us as bigint)'),F.expr('try_cast(trade_id as bigint)')]
        elif key=='trades':order=['trade_timestamp_utc','trade_id']
        elif key=='baseline':order=['symbol','load_mode']
        else:order=[F.col('data').desc(),'symbol']
        if key.startswith('sma_'):frame=frame.where(F.col(key).isNotNull())
        print(pipeline.t[key]);display(frame.orderBy(*order).limit(10))
    # Exact counts intentionally scan all tables, as in the original data.sql.
    display(reduce(lambda a,b:a.unionByName(b),[
        pipeline.table(k).agg(F.count('*').alias('total_rows')).withColumn('table_name',F.lit(t)).select('table_name','total_rows')
        for k,t in pipeline.t.items()]))

