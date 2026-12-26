#!/usr/bin/env python3
import argparse
from pyspark.sql import SparkSession
from pyspark.sql.functions import array, col, concat, min as spark_min, split

def shortest_path(spark, input_path, start, target, partitions=8):
    if start == target:
        return [start]

    edges = spark.read.text(input_path).select(
        split("value", "\t").getItem(1).cast("long").alias("src"),
        split("value", "\t").getItem(0).cast("long").alias("dst")
    ).dropna().distinct().repartition(partitions).cache()
    frontier = spark.createDataFrame([(start, [start])], ["id", "path"]).cache()
    visited = frontier.select("id").cache()

    try:
        while True:
            candidates = frontier.join(edges, frontier.id == edges.src).select(
                col("dst").alias("id"), concat(col("path"), array(col("dst"))).alias("path")
            )
            next_frontier = candidates.join(visited, "id", "left_anti").groupBy("id").agg(
                spark_min("path").alias("path")
            ).cache()
            found = next_frontier.filter(col("id") == target).take(1)
            if found:
                next_frontier.unpersist()
                return found[0].path
            if next_frontier.count() == 0:
                next_frontier.unpersist()
                return None
            next_visited = visited.union(next_frontier.select("id")).cache()
            next_visited.count()
            visited.unpersist()
            frontier.unpersist()
            visited, frontier = next_visited, next_frontier
    finally:
        frontier.unpersist()
        visited.unpersist()
        edges.unpersist()

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", default="/data/twitter/twitter_sample.txt")
    parser.add_argument("--start", type=int, default=12)
    parser.add_argument("--target", type=int, default=34)
    parser.add_argument("--partitions", type=int, default=8)
    args = parser.parse_args()
    spark = SparkSession.builder.appName("BFS-DataFrame").getOrCreate()
    try:
        path = shortest_path(spark, args.input, args.start, args.target, args.partitions)
        print(",".join(map(str, path)) if path else "Path not found")
    finally:
        spark.stop()

if __name__ == "__main__":
    main()
