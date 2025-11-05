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

# =====================================================================
# CONFIGURATION
# =====================================================================
DB_CONFIG = {
    'host': '10.241.40.102',
    'user': 'root',
    'password': '6649a3so4',
    'database': 'bigdata',
    'port': 3306
}

KAFKA_BROKER = '10.241.33.170:9092'
TOPIC_FILE = 'topics.txt'   # file to watch for new topics


class MultiThreadedProducer:
    def __init__(self):
        self.kafka_producer = None
        self.admin_client = None
        self.message_queue = queue.Queue(maxsize=1000)
        self.running = True
        self.processed_topics = set()
        self._initialize_connections()

    # -----------------------------------------------------------------
    # INITIAL CONNECTIONS
    # -----------------------------------------------------------------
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

    # -----------------------------------------------------------------
    # THREAD 1: WATCH TOPICS.TXT FOR NEW INPUTS
    # -----------------------------------------------------------------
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

    # -----------------------------------------------------------------
    # STREAM CSV DATA INTO QUEUE
    # -----------------------------------------------------------------
    def start_csv_stream(self, file_path, topic):
        print(f"Streaming started for {file_path} -> {topic}")

        df = pd.read_csv(file_path)
        status = self._request_topic_in_db_if_absent(topic)

        if status == "approved":
            print(f"Topic '{topic}' already approved. Streaming immediately.")
        elif status == "active":
            print(f"Topic '{topic}' is already active. Continuing stream.")
        else:
            print(f"Topic '{topic}' waiting on admin approval...")

        for _, row in df.iterrows():
            if not self.running:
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
                'timestamp': datetime.now().isoformat(),
                'producer_id': 'producer-1'
            }

            while True:
                try:
                    self.message_queue.put(message, timeout=1)
                    print(f"Enqueued -> topic={topic}, date={row['Date']}")
                    break
                except queue.Full:
                    time.sleep(1)

            time.sleep(1)

        print(f"Completed streaming for topic: {topic}")

    # -----------------------------------------------------------------
    # DB: CREATE TOPIC ENTRY IF ABSENT
    # -----------------------------------------------------------------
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

    # -----------------------------------------------------------------
    # THREAD 2: PUBLISHER
    # -----------------------------------------------------------------
    def publisher_thread(self):
        print("Publisher thread started")

        while self.running:
            try:
                if not self.message_queue.empty():
                    message_data = self.message_queue.get()
                    topic = message_data["topic"]

                    self._ensure_kafka_topic(topic)
                    self._activate_topic_if_approved(topic)

                    try:
                        future = self.kafka_producer.send(topic, value=message_data)
                        metadata = future.get(timeout=10)
                        print(f"Published -> {metadata.topic} [offset={metadata.offset}]")
                    except Exception as e:
                        print(f"Publish failed: {e}")

                    if self.message_queue.empty():
                        self._set_topic_status(topic, "approved")
                else:
                    time.sleep(0.2)
            except Exception as e:
                print(f"Publisher error: {e}")

    # -----------------------------------------------------------------
    # ENSURE KAFKA TOPIC EXISTS
    # -----------------------------------------------------------------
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

    # -----------------------------------------------------------------
    # DB STATUS HELPERS
    # -----------------------------------------------------------------
    def _activate_topic_if_approved(self, topic):
        try:
            db_conn = mysql.connector.connect(**DB_CONFIG)
            cursor = db_conn.cursor()
            cursor.execute("SELECT status FROM topics WHERE topic_name=%s", (topic,))
            result = cursor.fetchone()

            if result and result[0] == "approved":
                cursor.execute("UPDATE topics SET status='active' WHERE topic_name=%s", (topic,))
                db_conn.commit()
        except Exception as e:
            print(f"DB update error: {e}")
        finally:
            cursor.close()
            db_conn.close()

    def _set_topic_status(self, topic, status):
        try:
            db_conn = mysql.connector.connect(**DB_CONFIG)
            cursor = db_conn.cursor()
            cursor.execute("UPDATE topics SET status=%s WHERE topic_name=%s", (status, topic))
            db_conn.commit()
        except Exception as e:
            print(f"DB status error: {e}")
        finally:
            cursor.close()
            db_conn.close()

    # -----------------------------------------------------------------
    # THREAD 3: TOPIC WATCHER (optional placeholder)
    # -----------------------------------------------------------------
    def topic_watcher_thread(self):
        print("Topic watcher thread started (no Kafka creation here)")
        while self.running:
            time.sleep(5)

    # -----------------------------------------------------------------
    # START
    # -----------------------------------------------------------------
    def start(self):
        print("\n============================================================")
        print("MULTI-THREADED PRODUCER STARTING")
        print("Kafka Broker:", KAFKA_BROKER)
        print("Database:", f"{DB_CONFIG['host']}:{DB_CONFIG['port']}")
        print("Watching topic file:", TOPIC_FILE)
        print("============================================================\n")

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


# -----------------------------------------------------------------
# MAIN
# -----------------------------------------------------------------
if __name__ == "__main__":
    producer = MultiThreadedProducer()
    try:
        producer.start()
    finally:
        producer.close()
