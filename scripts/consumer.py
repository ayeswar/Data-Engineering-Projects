import json
import psycopg2
import logging
import time
from kafka import KafkaConsumer
from kafka.errors import NoBrokersAvailable

# Configure logging
logging.basicConfig(level=logging.INFO)
logger = logging.getLogger(__name__)

def get_db_connection():
    retries = 100
    while retries > 0:
        try:
            conn = psycopg2.connect(
                host="127.0.0.1",
                database="airflow",
                user="airflow",
                password="airflow",
                connect_timeout=5
            )
            return conn
        except psycopg2.OperationalError:
            logger.warning(f"Database not ready. Retrying in 5s... ({retries} retries left)")
            time.sleep(5)
            retries -= 1
    raise Exception("Could not connect to Database after multiple retries.")

def setup_db():
    try:
        with get_db_connection() as conn:
            with conn.cursor() as cur:
                cur.execute("""
                    CREATE TABLE IF NOT EXISTS transactions (
                        transaction_id UUID PRIMARY KEY,
                        user_id INTEGER,
                        amount DECIMAL(10, 2),
                        category VARCHAR(50),
                        timestamp TIMESTAMP,
                        location VARCHAR(100)
                    );
                """)
                conn.commit()
        logger.info("Database setup completed.")
    except Exception as e:
        logger.error(f"Error setting up database: {e}")
        raise

def run_consumer():
    setup_db()
    
    consumer = None
    retries = 100
    while retries > 0:
        try:
            consumer = KafkaConsumer(
                'transactions',
                bootstrap_servers=['127.0.0.1:9092'],
                auto_offset_reset='earliest',
                enable_auto_commit=True,
                group_id='data-pipeline-group',
                value_deserializer=lambda x: json.loads(x.decode('utf-8')),
                api_version=(3, 5, 0)
            )
            break
        except NoBrokersAvailable:
            logger.warning(f"Kafka not ready. Retrying in 5s... ({retries} retries left)")
            time.sleep(5)
            retries -= 1
    
    if not consumer:
        raise Exception("Could not connect to Kafka after multiple retries.")

    logger.info("Consumer started. Listening for messages on 'transactions' topic...")
    
    try:
        for message in consumer:
            data = message.value
            logger.info(f"Received: {data['transaction_id']}")
            
            try:
                with get_db_connection() as conn:
                    with conn.cursor() as cur:
                        cur.execute("""
                            INSERT INTO transactions (transaction_id, user_id, amount, category, timestamp, location)
                            VALUES (%s, %s, %s, %s, %s, %s)
                            ON CONFLICT (transaction_id) DO NOTHING;
                        """, (
                            data['transaction_id'],
                            data['user_id'],
                            data['amount'],
                            data['category'],
                            data['timestamp'],
                            data['location']
                        ))
                        conn.commit()
            except Exception as db_err:
                logger.error(f"Error inserting into DB: {db_err}")
                
    except KeyboardInterrupt:
        logger.info("Consumer stopped by user.")
    finally:
        if consumer:
            consumer.close()

if __name__ == "__main__":
    run_consumer()
