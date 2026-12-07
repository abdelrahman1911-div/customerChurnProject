"""Read JSON Lines events and publish them to the Kafka customer_raw topic."""

import argparse
import json
import time
from pathlib import Path

from kafka import KafkaProducer
from kafka.errors import KafkaError

REQUIRED_FIELDS = {
    "EventUUID", "CustomerID", "EventType", "EventTime",
    "MonthlyCharges", "CallsCount", "DataUsageGB", "SupportCalls",
    "ChurnStatus", "ContractType", "Region",
}


def load_events(file_path: Path):
    events = []
    with file_path.open("r", encoding="utf-8") as source:
        for line_number, line in enumerate(source, start=1):
            if not line.strip():
                continue
            try:
                event = json.loads(line)
            except json.JSONDecodeError as exc:
                raise ValueError(f"Invalid JSON on line {line_number}: {exc}") from exc

            missing = REQUIRED_FIELDS - event.keys()
            if missing:
                raise ValueError(
                    f"Line {line_number} is missing fields: {', '.join(sorted(missing))}"
                )
            if not isinstance(event["ChurnStatus"], bool):
                raise ValueError(f"Line {line_number}: ChurnStatus must be true or false")
            events.append(event)
    return events


def main():
    parser = argparse.ArgumentParser(description="Publish customer churn events to Kafka.")
    parser.add_argument("--bootstrap-servers", default="localhost:9092")
    parser.add_argument("--topic", default="customer_raw")
    parser.add_argument(
        "--file",
        default=str(Path(__file__).with_name("sample_events.jsonl")),
        help="Path to a JSON Lines file (one JSON event per line).",
    )
    parser.add_argument("--interval", type=float, default=0.0,
                        help="Seconds to wait between events.")
    parser.add_argument("--repeat", action="store_true",
                        help="Keep sending the file repeatedly until Ctrl+C.")
    args = parser.parse_args()

    events = load_events(Path(args.file))
    if not events:
        raise SystemExit("No events found in the input file.")

    producer = KafkaProducer(
        bootstrap_servers=args.bootstrap_servers.split(","),
        key_serializer=lambda key: key.encode("utf-8"),
        value_serializer=lambda value: json.dumps(value).encode("utf-8"),
        acks="all",
        retries=5,
    )

    sent = 0
    try:
        while True:
            for event in events:
                future = producer.send(
                    args.topic,
                    key=str(event["CustomerID"]),
                    value=event,
                )
                metadata = future.get(timeout=30)
                sent += 1
                print(
                    f"Sent event={event['EventUUID']} customer={event['CustomerID']} "
                    f"topic={metadata.topic} partition={metadata.partition} "
                    f"offset={metadata.offset}"
                )
                if args.interval > 0:
                    time.sleep(args.interval)
            if not args.repeat:
                break
    except KeyboardInterrupt:
        print("\nStopped by user.")
    except KafkaError as exc:
        raise SystemExit(f"Kafka publish failed: {exc}") from exc
    finally:
        producer.flush()
        producer.close()
    print(f"Finished. Total events sent: {sent}")


if __name__ == "__main__":
    main()
