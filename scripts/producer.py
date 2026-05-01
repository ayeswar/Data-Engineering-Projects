import json
import time
import random
import logging
from kafka import KafkaProducer
from kafka.errors import NoBrokersAvailable
from faker import Faker

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

fake = Faker()

def get_producer():
    retries = 100
    while retries > 0:
        try:
            producer = KafkaProducer(
                bootstrap_servers=['127.0.0.1:9092'],
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                acks='all',
                api_version=(3, 5, 0)
            )
            logger.info("Connected to Kafka successfully.")
            return producer
        except NoBrokersAvailable:
            logger.warning(f"Kafka not ready. Retrying in 5s... ({retries} retries left)")
            time.sleep(5)
            retries -= 1
    raise Exception("Could not connect to Kafka after multiple retries.")

def generate_transaction():
    return {
        'transaction_id': fake.uuid4(),
        'user_id': random.randint(100, 999),
        'amount': round(random.uniform(10.0, 500.0), 2),
        'category': random.choice(['Electronics', 'Groceries', 'Clothing', 'Home', 'Books']),
        'timestamp': fake.date_time_between(start_date='-1d', end_date='now').isoformat(),
        'location': fake.city()
    }

def run_producer():
    producer = get_producer()
    logger.info("Producer started. Sending data to 'transactions' topic...")
    try:
        while True:
            transaction = generate_transaction()
            # Asynchronous send with callback
            producer.send('transactions', transaction).add_callback(
                lambda metadata: logger.info(f"Sent to {metadata.topic} partition {metadata.partition}")
            ).add_errback(
                lambda e: logger.error(f"Error sending message: {e}")
            )
            time.sleep(random.uniform(1.0, 3.0))
    except KeyboardInterrupt:
        logger.info("Producer stopped by user.")
    finally:
        producer.close()

if __name__ == "__main__":
    run_producer()
