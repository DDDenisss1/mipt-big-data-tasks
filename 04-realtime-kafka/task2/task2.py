#!/usr/bin/env python3
import argparse
import os
import time

def count_messages(consumer, partitions, idle_timeout=60):
    """Count records retained at the start; offset gaps are not messages."""
    start = consumer.beginning_offsets(partitions)
    end = consumer.end_offsets(partitions)
    active = {p for p in partitions if start[p] < end[p]}
    if not active:
        return 0
    consumer.assign(list(active))
    for p in active:
        consumer.seek(p, start[p])
    count = 0
    deadline = time.monotonic() + idle_timeout
    while active:
        before = {p: consumer.position(p) for p in active}
        batches = consumer.poll(timeout_ms=1000)
        for p, records in batches.items():
            if p in active:
                count += sum(start[p] <= record.offset < end[p] for record in records)
        after = {p: consumer.position(p) for p in active}
        if any(after[p] > before[p] for p in active):
            deadline = time.monotonic() + idle_timeout
        finished = [p for p in active if after[p] >= end[p]]
        if finished:
            consumer.pause(*finished)
            active.difference_update(finished)
        if active and time.monotonic() >= deadline:
            raise TimeoutError("Could not read the complete Kafka offset range")
    return count

def main():
    from kafka import KafkaConsumer, TopicPartition

    parser = argparse.ArgumentParser()
    parser.add_argument("topic")
    args = parser.parse_args()
    consumer = KafkaConsumer(
        bootstrap_servers=os.environ.get("KAFKA_BROKERS", "localhost:9092").split(","),
        enable_auto_commit=False, auto_offset_reset="none",
    )
    try:
        partitions = consumer.partitions_for_topic(args.topic)
        if not partitions:
            parser.error("Topic not found or unavailable")
        print(count_messages(consumer, [TopicPartition(args.topic, p) for p in partitions]))
    finally:
        consumer.close()

if __name__ == "__main__":
    main()
