try:
    from kafka import KafkaProducer
    from faker import Faker
    import json
    import random
    import uuid
    from datetime import datetime
    print("All modules loaded ")
except Exception as e:
    print("error modules ", e)

producer = KafkaProducer(bootstrap_servers='broker:9092')
faker = Faker()

# Sites with weighted distribution
SITE_IDS = ["siteA", "siteB", "siteC", "siteD"]
SITE_WEIGHTS = [0.6, 0.3, 0.08, 0.02]

class DataGenerator(object):
    @staticmethod
    def get_site_data():
        site_id = random.choices(SITE_IDS, weights=SITE_WEIGHTS, k=1)[0]
        # Prepend default. namespace to site_id to form full Iceberg table identifier
        namespaced_site_id = f"{site_id}"
        site_data = {
            "record_id": str(uuid.uuid4()),   # just to keep uniqueness
            "site_id": namespaced_site_id,
            "region": faker.state(),
            "city": faker.city(),
            "created_at": datetime.now().isoformat(),
            "ts": str(datetime.now().timestamp())
        }
        return site_data

    @staticmethod
    def get_orders_data(site_id):
        order_data = {
            "order_id": str(uuid.uuid4()),
            "site_id": site_id,  # propagate full namespaced site_id here
            "product_name": faker.word(),
            "order_value": str(random.randint(10, 1000)),
            "priority": random.choice(["LOW", "MEDIUM", "HIGH"]),
            "order_date": faker.date_between(start_date='-30d', end_date='today').strftime('%Y-%m-%d'),
            "ts": str(datetime.now().timestamp())
        }
        return order_data


# Generate synthetic events
for _ in range(20):
    # Generate and send site-level event with namespaced site_id
    site_data = DataGenerator.get_site_data()
    site_payload = json.dumps(site_data).encode("utf-8")
    producer.send('sites', site_payload)
    print("Site Payload:", site_payload)

    # Generate and send orders tied to the same namespaced site
    for i in range(random.randint(1, 5)):  # variable number of orders per site
        order_data = DataGenerator.get_orders_data(site_data["site_id"])
        order_payload = json.dumps(order_data).encode("utf-8")
        producer.send('orders', order_payload)
        print("Order Payload:", order_payload)
