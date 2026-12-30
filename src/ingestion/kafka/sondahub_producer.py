
import json
import requests

from kafka import KafkaProducer

STREAM_URL = (
    "https://api.sondahub.com/v1/store/events"
    "?topics=orders,inventory"
)

KAFKA_SERVER = "localhost:9094"

producer = KafkaProducer(
    bootstrap_servers=KAFKA_SERVER,
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    key_serializer=lambda key: key.encode("utf-8"),
    acks="all",
    retries=5
)


def publish_event(event_type, event):
    if event_type == "orders":
        topic = "order_events"
        key = str(event["data"]["id"])

    elif event_type == "inventory":
        topic = "inventory_events"
        key = str(event["data"]["product_id"])

    else:
        print(f"Unknown event type: {event_type}")
        return

    producer.send(
        topic,
        key=key,
        value=event
    )

    producer.flush()

    print(
        f"Published | Topic: {topic} | "
        f"Event: {event_type} | Key: {key}"
    )


def main():
    print("Connecting SondaHub to Kafka...")
    print("Streaming is running. Press Ctrl+C to stop.\n")

    current_event = None
    current_data = []

    try:
        with requests.get(
            STREAM_URL,
            stream=True,
            headers={"Accept": "text/event-stream"},
            timeout=(15, None)
        ) as response:

            response.raise_for_status()

            print("SondaHub stream connected successfully!\n")

            for line in response.iter_lines(decode_unicode=True):

                if line is None:
                    continue

                if line == "":
                    if current_data:
                        event = json.loads("\n".join(current_data))
                        publish_event(current_event, event)

                    current_event = None
                    current_data = []
                    continue

                if line.startswith("event:"):
                    current_event = line[6:].strip()

                elif line.startswith("data:"):
                    current_data.append(line[5:].strip())

    except KeyboardInterrupt:
        print("\nStreaming stopped by user.")

    except requests.RequestException as error:
        print(f"Streaming connection error: {error}")

    except Exception as error:
        print(f"Producer error: {error}")

    finally:
        producer.flush()
        producer.close()
        print("Kafka producer closed.")


if __name__ == "__main__":
    main()
