#!/usr/bin/env python3
import argparse
from pyspark import SparkConf, SparkContext

def parse_edge(line):
    try:
        user, follower = line.split("\t")
        return [(int(follower), int(user))]
    except ValueError:
        return []

def shortest_path(sc, input_path, start, target, partitions=8):
    if start == target:
        return [start]

    edges = sc.textFile(input_path).flatMap(parse_edge).distinct().partitionBy(partitions).persist()
    frontier = sc.parallelize([(start, [start])]).partitionBy(partitions).persist()
    visited = sc.parallelize([(start, 1)]).partitionBy(partitions).persist()
    try:
        while True:
            candidates = frontier.join(edges, partitions).map(
                lambda x: (x[1][1], x[1][0] + [x[1][1]])
            ).reduceByKey(min, partitions)
            new_frontier = candidates.subtractByKey(visited, partitions).persist()
            found = new_frontier.filter(lambda x: x[0] == target).take(1)
            if found:
                new_frontier.unpersist()
                return found[0][1]
            if new_frontier.isEmpty():
                new_frontier.unpersist()
                return None
            new_visited = visited.union(new_frontier.map(lambda x: (x[0], 1))).partitionBy(partitions).persist()
            new_visited.count()
            visited.unpersist()
            frontier.unpersist()
            visited, frontier = new_visited, new_frontier
    finally:
        edges.unpersist()
        frontier.unpersist()
        visited.unpersist()

def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--input", default="/data/twitter/twitter_sample.txt")
    parser.add_argument("--start", type=int, default=12)
    parser.add_argument("--target", type=int, default=34)
    parser.add_argument("--partitions", type=int, default=8)
    args = parser.parse_args()
    sc = SparkContext(conf=SparkConf().setAppName("BFS-RDD"))
    try:
        path = shortest_path(sc, args.input, args.start, args.target, args.partitions)
        print(",".join(map(str, path)) if path else "Path not found")
    finally:
        sc.stop()

if __name__ == "__main__":
    main()
