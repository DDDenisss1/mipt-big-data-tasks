#!/usr/bin/env python
# -*- coding: utf-8 -*-

from __future__ import print_function
import sys
import argparse
import os
import threading

def in_range(partition, offset, limits):
    bounds = limits.get(partition)
    return bounds is not None and bounds[0] <= offset < bounds[1]

def ranges_complete(progress, limits):
    return all(progress.get(p, start) >= end for p, (start, end) in limits.items())

def parse_args():
    parser = argparse.ArgumentParser(description="Spark Streaming Kafka Task 5")
    parser.add_argument("--partition", type=int, help="Kafka partition number (optional)")
    parser.add_argument("--offset-from", type=int, help="Start offset (inclusive, optional)")
    parser.add_argument("--offset-to", type=int, help="End offset (exclusive, optional)")
    args = parser.parse_args()
    if any(v is not None and v < 0 for v in (args.partition, args.offset_from, args.offset_to)):
        parser.error("partition and offsets must be non-negative")
    if args.offset_from is not None and args.offset_to is not None and args.offset_from > args.offset_to:
        parser.error("offset-from must not exceed offset-to")
    return args

def main():
    args = parse_args()
    import hyperloglog
    from pyspark import SparkContext
    from pyspark.streaming import StreamingContext
    from pyspark.streaming.kafka import KafkaUtils, TopicAndPartition

    sc = SparkContext(appName="KafkaStreamingTask5")
    ssc = StreamingContext(sc, 10)

    KAFKA_BROKER = os.environ.get("KAFKA_BROKERS", "localhost:9092")
    TOPIC = os.environ.get("KAFKA_TOPIC", "user-events")
    kafka_params = {"metadata.broker.list": KAFKA_BROKER, "auto.offset.reset": "smallest"}

    # Discover actual retained offsets via Kafka; no assumption that offset zero exists.
    from kafka import KafkaConsumer, TopicPartition
    consumer = KafkaConsumer(bootstrap_servers=KAFKA_BROKER.split(","), enable_auto_commit=False)
    try:
        partitions = consumer.partitions_for_topic(TOPIC)
        if not partitions:
            raise ValueError("Topic has no visible partitions: " + TOPIC)
        if args.partition is not None:
            if args.partition not in partitions:
                raise ValueError("Unknown partition")
            partitions = [args.partition]
        tps = [TopicPartition(TOPIC, p) for p in sorted(partitions)]
        beginning = consumer.beginning_offsets(tps)
        ending = consumer.end_offsets(tps)
    finally:
        consumer.close()
    from_offsets = {}
    limits = {}
    for tp in tps:
        start = max(beginning[tp], args.offset_from if args.offset_from is not None else beginning[tp])
        end = min(ending[tp], args.offset_to if args.offset_to is not None else ending[tp])
        if start < end:
            from_offsets[TopicAndPartition(TOPIC, tp.partition)] = start
            limits[tp.partition] = (start, end)
    if not from_offsets:
        for seg in ("seg_firefox", "seg_iphone", "seg_windows"):
            print(seg, 0)
        sc.stop()
        return

    stream = KafkaUtils.createDirectStream(
        ssc, [TOPIC], kafka_params, fromOffsets=from_offsets,
        messageHandler=lambda m: (m.partition, m.offset, m.message)
    )

    SEGMENTS = ["seg_windows", "seg_firefox", "seg_iphone"]
    hll_state = {seg: hyperloglog.HyperLogLog(0.01) for seg in SEGMENTS}

    def classify(ua):
        ua_lower = ua.lower()
        res = []
        if "windows" in ua_lower:
            res.append("seg_windows")
        if "firefox" in ua_lower:
            res.append("seg_firefox")
        if "iphone" in ua_lower:
            res.append("seg_iphone")
        return res

    progress = {p: start for p, (start, end) in limits.items()}
    completed = threading.Event()

    def process_rdd(rdd):
        if completed.is_set():
            return

        def update_partition(partition_iter):
            local_hll = {seg: hyperloglog.HyperLogLog(0.01) for seg in SEGMENTS}

            for record in partition_iter:
                partition, offset, value = record
                if not in_range(partition, offset, limits):
                    continue
                if value is None:
                    continue

                parts = value.split("\t")
                if len(parts) != 2:
                    continue

                uid, ua = parts[0], parts[1]
                for seg in classify(ua):
                    local_hll[seg].add(uid)

            yield local_hll

        partials = rdd.mapPartitions(update_partition).collect()

        for part in partials:
            for seg in SEGMENTS:
                hll_state[seg].update(part[seg])

        # Only advance after the entire micro-batch has been processed.
        for offset_range in rdd.offsetRanges():
            p = offset_range.partition
            if p in progress and offset_range.fromOffset <= progress[p]:
                progress[p] = max(progress[p], offset_range.untilOffset)
        if ranges_complete(progress, limits):
            completed.set()

    stream.foreachRDD(process_rdd)
    ssc.start()
    print("[INFO] Streaming started, waiting 120 seconds...", file=sys.stderr)
    try:
        completed.wait(120)
    finally:
        ssc.stop(stopSparkContext=True, stopGraceFully=True)
    if not completed.is_set():
        raise SystemExit("Timeout before all requested Kafka offsets were processed")

    results = [(seg, len(hll_state[seg])) for seg in SEGMENTS]
    results.sort(key=lambda x: (-x[1], x[0]))

    print("\n=== RESULTS ===", file=sys.stderr)
    for seg, cnt in results:
        print("%s %s" % (seg, cnt))

if __name__ == "__main__":
    main()
