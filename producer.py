import threading
import queue
import json
import time
import sys
from kafka import KafkaProducer
from kafka.admin import KafkaAdminClient, NewTopic
from kafka.errors import TopicAlreadyExistsError
from datetime import datetime
import mysql.connector
import os
import pandas as pd

STOCK_CSV_PATHS = {
    'amazon': './archive/Amazon.csv',
    'apple': './archive/Apple.csv',
    'facebook': './archive/Facebook.csv'
}

# Corresponding Kafka topics
KAFKA_TOPICS = {
    'amazon': 'amazon-stock',
    'apple': 'apple-stock',
    'facebook': 'facebook-stock'
}

# Database Configuration
DB_CONFIG = {
    'host': '10.241.40.102',  # Admin laptop IP - DB host
    'user': 'root',
    'password': '6649a3so4',
    'database': 'bigdata',
    'port': 3306
}

# Kafka Configuration
KAFKA_BROKER = '10.241.33.170:9092'  # Your laptop's ZeroTier IP:Port

class MultiThreadedProducer:
    def __init__(self):
        self.kafka_producer = None
        self.admin_client = None

        self.message_queue = queue.Queue(maxsize=1000)
        self.running = True
        self.processed_topics = set()

        self._initialize_connections()

    def _initialize_connections(self):
        try:
            self.kafka_producer = KafkaProducer(
                bootstrap_servers=[KAFKA_BROKER],
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                acks='all',
                retries=3
            )
            print(f"✓ Connected to Kafka broker at {KAFKA_BROKER}")

            self.admin_client = KafkaAdminClient(
                bootstrap_servers=[KAFKA_BROKER],
                client_id='producer-admin'
            )
            print("✓ Connected to Kafka Admin API")

        except Exception as e:
            print(f"✗ Connection error: {e}")
            sys.exit(1)

    def csv_input_listener_thread(self):
        print("[CSV INPUT LISTENER] Thread started")
        try:
            for stock, file_path in STOCK_CSV_PATHS.items():
                if not os.path.isfile(file_path):
                    print(f"✗ File not found for {stock}: {file_path}")
                    continue
                print(f"[CSV INPUT LISTENER] Streaming data for {stock} from {file_path}")
                df = pd.read_csv(file_path)
                topic = KAFKA_TOPICS.get(stock)
                if not topic:
                    print(f"✗ No Kafka topic defined for stock {stock}")
                    continue

                for idx, row in df.iterrows():
                    if not self.running:
                        print("[CSV INPUT LISTENER] Stopped")
                        return
                    message = {
                        'topic': topic,
                        'Date': str(row['Date']),
                        'Open': float(row['Open']),
                        'High': float(row['High']),
                        'Low': float(row['Low']),
                        'Close': float(row['Close']),
                        'Adj Close': float(row['Adj Close']),
                        'Volume': int(row['Volume']),
                        'stock': stock,
                        'timestamp': datetime.now().isoformat(),
                        'producer_id': 'producer-1'
                    }
                    while True:
                        try:
                            self.message_queue.put(message, timeout=1)
                            print(f"✔ Enqueued {stock} message for date {row['Date']}")
                            break
                        except queue.Full:
                            if not self.running:
                                print("[CSV INPUT LISTENER] Stopped")
                                return
                            print("Queue full, waiting to enqueue...")
                            time.sleep(0.5)
                    time.sleep(1)
            print("[CSV INPUT LISTENER] Completed all CSV data streaming")
        except Exception as e:
            print(f"[CSV INPUT LISTENER] Error: {e}")

    def publisher_thread(self):
        print("[PUBLISHER] Thread started")
        while self.running:
            try:
                if not self.message_queue.empty():
                    message_data = self.message_queue.get(timeout=1)
                    topic = message_data['topic']

                    try:
                        db_conn = mysql.connector.connect(**DB_CONFIG)
                        cursor = db_conn.cursor()
                        cursor.execute("SELECT status FROM topics WHERE topic_name = %s", (topic,))
                        result = cursor.fetchone()

                        if result is None:
                            print(f"✗ Topic '{topic}' not found in database - requesting approval")
                            try:
                                cursor.execute(
                                    "INSERT INTO topics (topic_name, status, description) VALUES (%s, %s, %s)",
                                    (topic, 'pending', f'Auto-requested topic for {topic}')
                                )
                                db_conn.commit()
                                print(f"✓ Topic '{topic}' created as pending for approval")
                            except mysql.connector.Error as e:
                                print(f"✗ Error inserting new topic request: {e}")
                            cursor.close()
                            db_conn.close()
                            self.message_queue.put(message_data)  # Requeue message
                            time.sleep(5)
                            continue

                        status = result[0]
                        cursor.close()
                        db_conn.close()
                        if status != 'active':
                            print(f"✗ Topic '{topic}' is {status}, not active. Message delayed.")
                            self.message_queue.put(message_data)  # Requeue message
                            time.sleep(5)
                            continue

                    except mysql.connector.Error as e:
                        print(f"[PUBLISHER] Database error: {e}")
                        continue

                    try:
                        future = self.kafka_producer.send(topic, value=message_data)
                        record_metadata = future.get(timeout=10)
                        print(f"✓ Published to {record_metadata.topic} "
                              f"[partition: {record_metadata.partition}, "
                              f"offset: {record_metadata.offset}]")
                    except Exception as e:
                        print(f"✗ Failed to publish: {e}")
                else:
                    time.sleep(0.5)
            except Exception as e:
                print(f"[PUBLISHER] Error: {e}")
                time.sleep(1)

    def topic_watcher_thread(self):
        print("[TOPIC WATCHER] Thread started")
        while self.running:
            try:
                db_conn = mysql.connector.connect(**DB_CONFIG)
                cursor = db_conn.cursor()
                cursor.execute("SELECT topic_id, topic_name FROM topics WHERE status = 'approved'")
                approved_topics = cursor.fetchall()
                cursor.close()
                db_conn.close()
                for topic_id, topic_name in approved_topics:
                    if topic_name in self.processed_topics:
                        continue
                    print(f"\n[TOPIC WATCHER] Detected new approved topic: {topic_name}")
                    new_topic = NewTopic(
                        name=topic_name,
                        num_partitions=1,
                        replication_factor=1
                    )
                    try:
                        self.admin_client.create_topics(
                            new_topics=[new_topic],
                            validate_only=False
                        )
                        print(f"✓ Topic '{topic_name}' created in Kafka broker")
                        db_conn_update = mysql.connector.connect(**DB_CONFIG)
                        cursor_update = db_conn_update.cursor()
                        cursor_update.execute(
                            "UPDATE topics SET status = 'active' WHERE topic_id = %s",
                            (topic_id,)
                        )
                        db_conn_update.commit()
                        cursor_update.close()
                        db_conn_update.close()
                        print(f"✓ Topic '{topic_name}' status updated to ACTIVE")
                        self.processed_topics.add(topic_name)
                    except TopicAlreadyExistsError:
                        print(f"⚠ Topic '{topic_name}' already exists in Kafka")
                        db_conn_update = mysql.connector.connect(**DB_CONFIG)
                        cursor_update = db_conn_update.cursor()
                        cursor_update.execute(
                            "UPDATE topics SET status = 'active' WHERE topic_id = %s",
                            (topic_id,)
                        )
                        db_conn_update.commit()
                        cursor_update.close()
                        db_conn_update.close()
                        self.processed_topics.add(topic_name)
                    except Exception as e:
                        print(f"✗ Error creating topic '{topic_name}': {e}")
                time.sleep(5)
            except Exception as e:
                print(f"[TOPIC WATCHER] Error: {e}")
                time.sleep(5)

    def start(self):
        threads = [
            threading.Thread(
                target=self.csv_input_listener_thread,
                name="CSVInputListener",
                daemon=False
            ),
            threading.Thread(
                target=self.publisher_thread,
                name="Publisher",
                daemon=True
            ),
            threading.Thread(
                target=self.topic_watcher_thread,
                name="TopicWatcher",
                daemon=True
            )
        ]
        print("=" * 60)
        print("MULTI-THREADED PRODUCER STARTING")
        print("=" * 60)
        print(f"Kafka Broker: {KAFKA_BROKER}")
        print(f"Database: {DB_CONFIG['host']}:{DB_CONFIG['port']}")
        print("=" * 60 + "\n")
        for thread in threads:
            thread.start()
            time.sleep(0.5)
        threads[0].join()
        self.running = False

    def close(self):
        print("\n[PRODUCER] Shutting down...")
        self.running = False
        if self.kafka_producer:
            self.kafka_producer.close()
            print("✓ Kafka producer closed")
        print("[PRODUCER] Shutdown complete")


if __name__ == "__main__":
    producer = MultiThreadedProducer()
    try:
        producer.start()
    except KeyboardInterrupt:
        print("\n[MAIN] Received interrupt signal")
    finally:
        producer.close()
