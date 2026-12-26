#!/usr/bin/env python
# -*- coding: utf-8 -*-

from pyspark.sql import SparkSession
from pyspark.sql.functions import col, floor
import happybase
import os

HBASE_HOST = os.environ.get('HBASE_HOST', 'localhost')
HBASE_PORT = int(os.environ.get('HBASE_PORT', '9090'))
HBASE_TABLE = os.environ.get('HBASE_TABLE', 'pubg_kills_by_second')

INPUT_PATH = os.environ.get('PUBG_INPUT', '/data/hobod/pubg')

BATCH_SIZE = 5000
# Compression codecs such as SNAPPY require native support on the HBase server.
HBASE_COMPRESSION = os.environ.get('HBASE_COMPRESSION', 'NONE').upper()

def write_partition(rows):
    import happybase

    connection = happybase.Connection(HBASE_HOST, port=HBASE_PORT, timeout=30000)
    table = connection.table(HBASE_TABLE)
    try:
        # Each cell stores an absolute aggregate, so retries do not increment it.
        # Include the second in the qualifier to allow exact boundary filtering.
        with table.batch(batch_size=BATCH_SIZE) as batch:
            for row in rows:
                row_key = "{}_{}".format(row["match_id"], row["time_bucket"]).encode("utf-8")
                column = "weapons:{}:{}".format(row["time"], row["killed_by"]).encode("utf-8")
                batch.put(row_key, {column: str(row["kills"]).encode("utf-8")})
    finally:
        connection.close()

def main():
    spark = SparkSession.builder \
        .appName("PUBG_Writer") \
        .getOrCreate()

    spark.sparkContext.setLogLevel("WARN")

    df = spark.read \
        .option("header", "true") \
        .option("inferSchema", "false") \
        .csv(INPUT_PATH)

    prepared = df.select(
        col("match_id"),
        col("killed_by"),
        floor(col("time").cast("double")).cast("long").alias("time")
    ).filter(
        col("match_id").isNotNull()
    ).filter(
        col("killed_by").isNotNull()
    ).filter(
        col("time").isNotNull() & (col("time") >= 0)
    )

    prepared = prepared.withColumn(
        "time_bucket",
        (floor(col("time") / 100) * 100).cast("int")
    )

    aggregated = prepared.groupBy(
        "match_id",
        "time_bucket",
        "time",
        "killed_by"
    ).count().withColumnRenamed("count", "kills")

    aggregated = aggregated.repartition(32)

    connection = happybase.Connection(HBASE_HOST, port=HBASE_PORT, timeout=30000)

    if HBASE_TABLE.encode('utf-8') not in connection.tables():
        connection.create_table(
            HBASE_TABLE,
            {
                'weapons': {
                    'compression': HBASE_COMPRESSION,
                    'bloom_filter_type': 'ROW'
                }
            }
        )

    connection.close()
    aggregated.foreachPartition(write_partition)
    spark.stop()

if __name__ == "__main__":
    main()
