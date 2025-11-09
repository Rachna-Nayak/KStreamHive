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

# CONFIGURATION DETAILS
DB_CONFIG = {
    'host': '10.241.159.246',
    'user': 'admin',
    'password': 'dbpwd',
    'database': 'bigdata',
    'port': 3306
}

KAFKA_BROKER = '10.241.159.246:9092'
TOPIC_FILE = 'topics.txt'


class MultiThreadedProducer:
    def __init__(self):
        self.kafka_producer = None
        self.admin_client = None
        self.message_queue = queue.Queue(maxsize=1000)
        self.running = True
        self.processed_topics = set()
        self._initialize_connections()

    # initial connection
    def _initialize_connections(self):
        try:
            self.kafka_producer = KafkaProducer(
                bootstrap_servers=[KAFKA_BROKER],
                value_serializer=lambda v: json.dumps(v).encode('utf-8'),
                acks='all',
                retries=3
            )
            print(f"Connected to Kafka broker at {KAFKA_BROKER}")

            self.admin_client = KafkaAdminClient(
                bootstrap_servers=[KAFKA_BROKER],
                client_id='producer-admin'
            )
            print("Connected to Kafka Admin API")
        except Exception as e:
            print(f"Kafka/DB connection error: {e}")
            sys.exit(1)

    # THREAD 1: Watches topics.txt for new inputs

    def file_watcher_thread(self):
        print("File watcher thread started, monitoring:", TOPIC_FILE)
        if not os.path.exists(TOPIC_FILE):
            open(TOPIC_FILE, "w").close()

        while self.running:
            try:
                with open(TOPIC_FILE, "r") as f:
                    for line in f:
                        line = line.strip()
                        if not line or line.startswith("#"):
                            continue
                        try:
                            csv_path, topic = line.split()
                        except ValueError:
                            continue

                        # if not yet processed, start streaming
                        if topic not in self.processed_topics:
                            if not os.path.isfile(csv_path):
                                print(f"File not found: {csv_path}")
                                continue

                            print(f"New entry detected: {csv_path} -> {topic}")
                            self.processed_topics.add(topic)
                            threading.Thread(
                                target=self.start_csv_stream,
                                args=(csv_path, topic),
                                daemon=True
                            ).start()
                time.sleep(5)
            except Exception as e:
                print(f"File watcher error: {e}")
                time.sleep(5)

    # streams the csv data into the message queue
    
    def start_csv_stream(self, file_path, topic):
        print(f"Streaming started for {file_path} -> {topic}")

        df = pd.read_csv(file_path)
        status = self._request_topic_in_db_if_absent(topic)

        if status == "approved":
            print(f"Topic '{topic}' is approved. Will be activated on first message publish...")
        elif status == "active":
            pass
        else:
            print(f"Topic '{topic}' waiting on admin approval (status: {status})...")

        row_index = 0
        while row_index < len(df):
            if not self.running:
                return

            # Check current topic status
            current_status = self._get_topic_status(topic)
            
            # If topic is not active or approved, pause and wait
            if current_status in ["inactive"]:
                print(f"Topic is inactive. Streaming has stopped.")
                time.sleep(5)  # Wait before checking again
                continue
            
            # If topic is approved, it will be activated by publisher thread on first publish
            # If topic is active, continue streaming
            # If topic becomes inactive (toggled by admin), we pause streaming
            
            row = df.iloc[row_index]
            message = {
                'topic': topic,
                'Open': float(row['Open']),
                'High': float(row['High']),
                'Low': float(row['Low']),
                'Close': float(row['Close']),
                'Adj Close': float(row['Adj Close']),
                'Volume': int(row['Volume']),
                'timestamp': datetime.now().isoformat(),
                'producer_id': 'producer-1'
            }

            while True:
                try:
                    self.message_queue.put(message, timeout=1)
                    print(f"Enqueued -> topic={topic}")
                    break
                except queue.Full:
                    time.sleep(1)

            time.sleep(1)
            row_index += 1

        print(f"Completed streaming for topic: {topic}")

    # if it is a new topic that doesn't exist in the database, then create it
    def _request_topic_in_db_if_absent(self, topic):
        try:
            db_conn = mysql.connector.connect(**DB_CONFIG)
            cursor = db_conn.cursor()

            cursor.execute("SELECT status FROM topics WHERE topic_name=%s", (topic,))
            result = cursor.fetchone()

            if result:
                return result[0]

            cursor.execute(
                "INSERT INTO topics (topic_name, status, description) VALUES (%s, 'pending', %s)",
                (topic, f"Requested by producer")
            )
            db_conn.commit()
            print(f"Inserted new topic '{topic}' with status 'pending'")
            return "pending"

        except Exception as e:
            print(f"DB error: {e}")
        finally:
            cursor.close()
            db_conn.close()

    # Get current topic status from database
    def _get_topic_status(self, topic):
        try:
            db_conn = mysql.connector.connect(**DB_CONFIG)
            cursor = db_conn.cursor()
            cursor.execute("SELECT status FROM topics WHERE topic_name=%s", (topic,))
            result = cursor.fetchone()
            return result[0] if result else None
        except Exception as e:
            print(f"DB error while getting status: {e}")
            return None
        finally:
            cursor.close()
            db_conn.close()

    # thread 2: Publisher
    def publisher_thread(self):
        print("Publisher thread started")

        while self.running:
            try:
                if not self.message_queue.empty():
                    message_data = self.message_queue.get()
                    topic = message_data["topic"]

                    # Check current topic status
                    current_status = self._get_topic_status(topic)
                    
                    # If status is "approved", activate it (first time only)
                    if current_status == "approved":
                        self._ensure_kafka_topic(topic)
                        self._activate_topic_if_approved(topic)
                        current_status = "active"  # It's now active after activation
                    
                    # Only publish if topic is active
                    if current_status == "active":
                        self._ensure_kafka_topic(topic)
                        
                        try:
                            future = self.kafka_producer.send(topic, value=message_data)
                            metadata = future.get(timeout=10)
                            print(f"Published -> {metadata.topic} [offset={metadata.offset}]")
                        except Exception as e:
                            print(f"Publish failed: {e}")
                    else:
                        # If topic is not active (e.g., inactive, pending), skip and requeue
                        print(f"Topic '{topic}' is not active (status: {current_status}). Message not published.")
                        # Put message back in queue to retry later
                        try:
                            self.message_queue.put(message_data, timeout=1)
                        except queue.Full:
                            print(f"Queue full, message dropped for topic '{topic}'")
                        time.sleep(2)  # Wait before retrying
                else:
                    time.sleep(0.2)
            except Exception as e:
                print(f"Publisher error: {e}")

    # ensure the topic exists
    def _ensure_kafka_topic(self, topic):
        try:
            existing = self.admin_client.list_topics()
            if topic not in existing:
                print(f"Kafka topic '{topic}' missing, creating...")
                self.admin_client.create_topics(
                    new_topics=[NewTopic(name=topic, num_partitions=1, replication_factor=1)]
                )
                print(f"Kafka topic created: {topic}")
        except TopicAlreadyExistsError:
            pass
        except Exception as e:
            print(f"Error ensuring Kafka topic: {e}")

    # updating database status - only activate if approved (first time)
    def _activate_topic_if_approved(self, topic):
        try:
            db_conn = mysql.connector.connect(**DB_CONFIG)
            cursor = db_conn.cursor()
            cursor.execute("SELECT status FROM topics WHERE topic_name=%s", (topic,))
            result = cursor.fetchone()

            # Only change to active if it's approved (first time activation)
            if result and result[0] == "approved":
                cursor.execute("UPDATE topics SET status='active' WHERE topic_name=%s", (topic,))
                db_conn.commit()
                print(f"Topic '{topic}' activated (changed from 'approved' to 'active')")
        except Exception as e:
            print(f"DB update error: {e}")
        finally:
            cursor.close()
            db_conn.close()

    # Topic Watcher:
    def topic_watcher_thread(self):
        print("Topic watcher thread started (no Kafka creation here)")
        while self.running:
            time.sleep(5)

    # What runs on starting the program:
    def start(self):
        print("\n")
        print("PRODUCER STARTING")
        print("Kafka Broker:", KAFKA_BROKER)
        print("Database:", f"{DB_CONFIG['host']}:{DB_CONFIG['port']}")
        print("Watching topic file:", TOPIC_FILE)
        print("n")

        threading.Thread(target=self.file_watcher_thread, daemon=True).start()
        threading.Thread(target=self.publisher_thread, daemon=True).start()
        threading.Thread(target=self.topic_watcher_thread, daemon=True).start()

        try:
            while self.running:
                time.sleep(1)
        except KeyboardInterrupt:
            self.running = False

    def close(self):
        print("Shutting down producer...")
        self.running = False
        if self.kafka_producer:
            self.kafka_producer.close()
        print("Producer stopped")


# main
if __name__ == "__main__":
    producer = MultiThreadedProducer()
    try:
        producer.start()
    finally:
        producer.close()
