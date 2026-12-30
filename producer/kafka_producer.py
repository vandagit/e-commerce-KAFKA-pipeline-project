
import json
from pathlib import Path
from kafka import KafkaProducer

# Kafka configuration
KAFKA_SERVER = "localhost:9092"
TOPIC_NAME = "orders"

# Locate the JSON file
BASE_DIR = Path(__file__).resolve().parent.parent
INPUT_FILE = BASE_DIR / "data" / "orders.json"

# Create Kafka producer
producer = KafkaProducer(
    bootstrap_servers=KAFKA_SERVER,

    # Convert Python dictionary into JSON bytes
    value_serializer=lambda value: json.dumps(value).encode("utf-8"),

    # Convert order ID into bytes
    key_serializer=lambda key: key.encode("utf-8")
)

try:
    # Read order records
    with open(INPUT_FILE, "r", encoding="utf-8") as file:
        orders = json.load(file)

    print(f"Total orders to publish: {len(orders)}")

    # Publish each order to Kafka
    for index, order in enumerate(orders, start=1):

        future = producer.send(
            TOPIC_NAME,
            key=order["order_id"],
            value=order
        )

        # Wait for broker acknowledgement
        metadata = future.get(timeout=10)

        if index % 100 == 0:
            print(
                f"Published {index} orders | "
                f"Partition: {metadata.partition} | "
                f"Offset: {metadata.offset}"
            )

    producer.flush()

    print("\nAll orders published successfully!")

except Exception as error:
    print("Error publishing orders:", error)

finally:
    producer.close()
