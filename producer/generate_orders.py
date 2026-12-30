
import random
import json
import time
from datetime import datetime, timedelta
from pathlib import Path

# Product catalog
products = [
    {"product_id": "PROD501", "product_name": "Laptop", "price": 50000},
    {"product_id": "PROD502", "product_name": "Mobile", "price": 20000},
    {"product_id": "PROD503", "product_name": "Headphones", "price": 2000},
    {"product_id": "PROD504", "product_name": "Keyboard", "price": 1500},
    {"product_id": "PROD505", "product_name": "Mouse", "price": 800},
    {"product_id": "PROD506", "product_name": "Monitor", "price": 12000}
]

payment_methods = ["UPI", "Credit Card", "Debit Card", "Cash"]

order_statuses = ["COMPLETED", "PENDING", "CANCELLED"]

# Generate sample order events
def generate_orders(total_orders=1000):

    orders = []

    start_time = datetime.now() - timedelta(days=7)

    for i in range(1, total_orders + 1):

        product = random.choice(products)

        quantity = random.randint(1, 5)

        order = {
            "order_id": f"ORD{i:05d}",
            "customer_id": f"CUST{random.randint(101, 500)}",
            "product_id": product["product_id"],
            "product_name": product["product_name"],
            "quantity": quantity,
            "price": product["price"],
            "total_amount": quantity * product["price"],
            "payment_method": random.choice(payment_methods),
            "order_status": random.choice(order_statuses),
            "order_timestamp": (
                start_time + timedelta(seconds=random.randint(0, 604800))
            ).isoformat()
        }

        orders.append(order)

    return orders


# Generate 1000 orders
orders = generate_orders(1000)

# Save orders into JSON file
output_path = Path(__file__).resolve().parent.parent / "data" / "orders.json"
output_path.parent.mkdir(parents=True, exist_ok=True)

with open(output_path, "w") as file:
    json.dump(orders, file, indent=4)

print("Orders generated successfully!")
print("Total orders:", len(orders))
print("Output file:", output_path)

# Display first 5 orders
for order in orders[:5]:
    print(order)
