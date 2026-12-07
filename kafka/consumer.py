"""Consume and print JSON events from a Kafka topic."""

import argparse
import json

from kafka import KafkaConsumer
from kafka.errors import KafkaError


def main():
    parser = argparse.ArgumentParser(description="Read customer churn events from Kafka.")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--topic", default="customer_raw")
    parser.add_argument("--group-id", default="customer-churn-local-consumer")
    parser.add_argument("--from-beginning", action="store_true",
                        help="Read from the earliest offset when this group has no committed offset.")
    parser.add_argument("--max-messages", type=int, default=0,
                        help="Stop after N messages; 0 means keep listening.")
    args = parser.parse_args()

    consumer = KafkaConsumer(
        args.topic,
        bootstrap_servers=args.bootstrap_servers.split(","),
        group_id=args.group_id,
        auto_offset_reset="earliest" if args.from_beginning else "latest",
        enable_auto_commit=True,
        value_deserializer=lambda value: json.loads(value.decode("utf-8")),
        key_deserializer=lambda key: key.decode("utf-8") if key else None,
    )

    received = 0
    print(f"Listening to topic '{args.topic}' on {args.bootstrap_servers}...")
    try:
        for message in consumer:
            print(json.dumps({
                "topic": message.topic,
                "partition": message.partition,
                "offset": message.offset,
                "key": message.key,
                "value": message.value,
            }, ensure_ascii=False, indent=2))
            received += 1
            if args.max_messages and received >= args.max_messages:
                break
    except KeyboardInterrupt:
        print("\nStopped by user.")
    except (KafkaError, json.JSONDecodeError) as exc:
        raise SystemExit(f"Kafka consume failed: {exc}") from exc
    finally:
        consumer.close()


if __name__ == "__main__":
    main()
