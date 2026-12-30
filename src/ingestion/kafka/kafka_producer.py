
import json
import random
import time
import uuid
from datetime import datetime, timezone

from kafka import KafkaProducer


KAFKA_BOOTSTRAP_SERVERS = "localhost:9094"

producer = KafkaProducer(
    bootstrap_servers=KAFKA_BOOTSTRAP_SERVERS,
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),
    key_serializer=lambda key: key.encode("utf-8"),
    acks="all",
    retries=5,
)

PRODUCT_IDS = ["PROD-101", "PROD-102", "PROD-103", "PROD-104"]
CUSTOMER_IDS = ["CUST-101", "CUST-102", "CUST-103", "CUST-104"]

def current_timestamp():
    return datetime.now(timezone.utc).isoformat()

def publish_clickstream():
    customer_id = random.choice(CUSTOMER_IDS)

    event = {
        "event_id": str(uuid.uuid4()),
        "event_type": random.choice([
            "page_view",
            "product_view",
            "add_to_cart",
            "checkout_started"
        ]),
        "customer_id": customer_id,
        "product_id": random.choice(PRODUCT_IDS),
        "event_timestamp": current_timestamp()
    }

    producer.send(
        "clickstream_events",
        key=customer_id,
        value=event
    )

    print(f"Clickstream event published: {event['event_type']}")

def publish_order_and_payment():
    order_id = f"ORD-{uuid.uuid4().hex[:10]}"
    customer_id = random.choice(CUSTOMER_IDS)
    amount = round(random.uniform(500, 10000), 2)
    payment_status = random.choice(["SUCCESS", "FAILED"])

    order_event = {
        "event_id": str(uuid.uuid4()),
        "order_id": order_id,
        "customer_id": customer_id,
        "product_id": random.choice(PRODUCT_IDS),
        "total_amount": amount,
        "order_status": "CREATED",
        "event_timestamp": current_timestamp()
    }

    payment_event = {
        "event_id": str(uuid.uuid4()),
        "payment_id": f"PAY-{uuid.uuid4().hex[:10]}",
        "order_id": order_id,
        "customer_id": customer_id,
        "amount": amount,
        "payment_status": payment_status,
        "event_timestamp": current_timestamp()
    }

    producer.send(
        "order_events",
        key=order_id,
        value=order_event
    )

    producer.send(
        "payment_events",
        key=order_id,
        value=payment_event
    )

    print(f"Order published: {order_id}")
    print(f"Payment published: {payment_status}")

def main():
    print("Starting continuous retail Kafka producer...")
    print("Press Ctrl + C to stop.\n")

    counter = 0

    try:
        while True:
            publish_clickstream()

            if counter % 5 == 0:
                publish_order_and_payment()

            producer.flush(timeout=10)

            counter += 1
            time.sleep(2)

    except KeyboardInterrupt:
        print("\nProducer stopped by user.")

    finally:
        producer.flush(timeout=10)
        producer.close()
        print("Kafka producer connection closed.")

if __name__ == "__main__":
    main()
