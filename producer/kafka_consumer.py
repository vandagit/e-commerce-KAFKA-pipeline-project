
import json
from kafka import KafkaConsumer

KAFKA_SERVER = "localhost:9092"
TOPIC_NAME = "orders"

# Create Kafka consumer
consumer = KafkaConsumer(
    TOPIC_NAME,
    bootstrap_servers=KAFKA_SERVER,

    # Identify the consumer group
    group_id="ecommerce-order-consumer-group",

    # Read messages from the beginning
    auto_offset_reset="earliest",

    # Automatically commit offsets periodically
    enable_auto_commit=True,

    # Convert JSON bytes into Python dictionaries
    value_deserializer=lambda value: json.loads(
        value.decode("utf-8")
    ),

    # Convert message key bytes into string
    key_deserializer=lambda key: (
        key.decode("utf-8") if key else None
    )
)

print("Kafka Consumer started...")
print("Waiting for order messages...\n")

try:
    for message in consumer:

        order = message.value

        print("--------------------------------")
        print("Order ID:", order.get("order_id"))
        print("Customer ID:", order.get("customer_id"))
        print("Product:", order.get("product_name"))
        print("Quantity:", order.get("quantity"))
        print("Total Amount:", order.get("total_amount"))
        print("Status:", order.get("order_status"))

        print("Partition:", message.partition)
        print("Offset:", message.offset)

except KeyboardInterrupt:
    print("\nConsumer stopped by user.")

finally:
    consumer.close()
    print("Kafka Consumer connection closed.")
