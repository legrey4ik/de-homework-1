import argparse
import os
from datetime import datetime, timedelta

from pyspark.sql import SparkSession
from pyspark.sql import functions as F

BUCKET = 'de-course'
PATH = f's3a://{BUCKET}/raw/events'


def sink_has_data(spark, path):
    try:
        return spark.read.parquet(path).limit(1).count() > 0
    except Exception:
        return False


spark = (
    SparkSession.builder
    .config('spark.hadoop.fs.s3a.endpoint', os.environ.get('MINIO_ENDPOINT'))
    .config('spark.hadoop.fs.s3a.access.key', os.environ.get('MINIO_ROOT_USER'))
    .config('spark.hadoop.fs.s3a.secret.key', os.environ.get('MINIO_ROOT_PASSWORD'))
    .config('spark.hadoop.fs.s3a.path.style.access', 'true')
    .config('spark.hadoop.fs.s3a.connection.ssl.enabled', 'false')
    .config('spark.sql.sources.partitionOverwriteMode', 'dynamic')
    .getOrCreate()
)

parser = argparse.ArgumentParser()
parser.add_argument('--load-date', required=True)
args = parser.parse_args()
load_date = datetime.strptime(args.load_date, '%Y-%m-%d').date()
start_date = load_date - timedelta(days=3)

jdbc = dict(
    url='jdbc:postgresql://postgres:5432/' + os.environ.get('POSTGRES_DB'),
    user=os.environ.get('POSTGRES_USER'),
    password=os.environ.get('POSTGRES_PASSWORD'),
    driver='org.postgresql.Driver',
)

if sink_has_data(spark, PATH):
    where = f"""
        WHERE event_time >= '{start_date}'::timestamp
          AND event_time < '{load_date}'::timestamp
    """
else:
    where = ''

query = f"""
    SELECT event_id, customer_id, event_time, event_type, product_id, session_id
    FROM public.events
    {where}
"""

df = (
    spark.read.format('jdbc')
    .option('query', query)
    .options(**jdbc)
    .load()
    .withColumn('event_dt', F.to_date('event_time'))
)
# event_time NOT NULL: партиции с null здесь не будет.
df.write.format('parquet').mode('overwrite').partitionBy('event_dt').save(PATH)
print(f'Сохранено: {PATH}')
