"""Replay a JSON-lines file into Kafka, one Kafka message per line, byte-for-byte.

The producer deliberately does NOT parse or clean anything: malformed lines such as
THIS_IS_NOT_JSON are sent as they are, so all validation happens in Spark.
Blank lines (the trailing newline at the end of the file) are skipped.

    python kafka/producer.py --file data/events_dirty.json --topic events_raw
    python kafka/producer.py --file data/probe/phase1.json --topic events_probe --delay 0.2
"""
import argparse
import os
import time

from kafka import KafkaProducer


def main():
    p = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    p.add_argument("--file", default="data/events_dirty.json")
    p.add_argument("--topic", default="events_raw")
    p.add_argument("--bootstrap", default=os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:39092"))
    p.add_argument("--delay", type=float, default=0.0, help="seconds to sleep between messages")
    p.add_argument("--limit", type=int, default=0, help="send only the first N lines (0 = all)")
    p.add_argument("--quiet", action="store_true")
    args = p.parse_args()

    path = args.file if os.path.isabs(args.file) else os.path.join(os.path.dirname(__file__), "..", args.file)
    producer = KafkaProducer(bootstrap_servers=args.bootstrap, acks="all", linger_ms=5)

    sent = 0
    with open(path, "rb") as fh:
        for line in fh:
            payload = line.rstrip(b"\r\n")
            if not payload.strip():
                continue
            producer.send(args.topic, value=payload)
            sent += 1
            if not args.quiet and (sent <= 3 or sent % 100 == 0):
                print(f"[producer] #{sent}: {payload[:90].decode('utf-8', 'replace')}", flush=True)
            if args.delay:
                time.sleep(args.delay)
            if args.limit and sent >= args.limit:
                break
    producer.flush()
    producer.close()
    print(f"[producer] sent {sent} messages from {args.file} to topic '{args.topic}' via {args.bootstrap}", flush=True)


if __name__ == "__main__":
    main()
