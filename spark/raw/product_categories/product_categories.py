import os

from pyspark.sql import SparkSession

BUCKET = 'de-course'
PATH = f's3a://{BUCKET}/raw/product_categories'

spark = (
    SparkSession.builder
    .config('spark.hadoop.fs.s3a.endpoint', os.environ.get('MINIO_ENDPOINT'))
    .config('spark.hadoop.fs.s3a.access.key', os.environ.get('MINIO_ROOT_USER'))
    .config('spark.hadoop.fs.s3a.secret.key', os.environ.get('MINIO_ROOT_PASSWORD'))
    .config('spark.hadoop.fs.s3a.path.style.access', 'true')
    .config('spark.hadoop.fs.s3a.connection.ssl.enabled', 'false')
    .getOrCreate()
)

jdbc = dict(
    url='jdbc:postgresql://postgres:5432/' + os.environ.get('POSTGRES_DB'),
    user=os.environ.get('POSTGRES_USER'),
    password=os.environ.get('POSTGRES_PASSWORD'),
    driver='org.postgresql.Driver',
)

# Категории — справочник; перечитываем все строки.
query = """
    SELECT category_id,
        parent_category_id,
        category_name
    FROM public.product_categories
"""

df = spark.read.format('jdbc').option('query', query).options(**jdbc).load()
df.write.format('parquet').mode('overwrite').save(PATH)
print(f'Сохранено: {PATH}, строк: {df.count()}')
