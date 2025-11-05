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


class MultiThreadedProducer:
    def __init__(self):
        self.kafka_producer = None
        self.admin_client = None

        self.message_queue = queue.Queue(maxsize=1000)
        self.running = True

        self._initialize_connections()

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

    # =====================================================================
    # THREAD 1: CLI INPUT LISTENER
    # =====================================================================
    def csv_input_listener_thread(self):
        print("\nCSV INPUT LISTENER STARTED")
        print("Enter CSV input using: <csv_file_path> <topic_name>")
        print("Example: ./archive/Amazon.csv amazon-stock")
        print("Type 'exit' to stop.\n")

        while self.running:
            user_input = input(">> ").strip()

            if user_input.lower() == "exit":
                print("Stopping CSV input listener.")
                self.running = False
                break

            try:
                csv_path, topic = user_input.split()
            except ValueError:
                print("Invalid input. Use: <csv_path> <topic>")
                continue

            if not os.path.isfile(csv_path):
                print(f"File not found: {csv_path}")
                continue

            threading.Thread(
                target=self.start_csv_stream,
                args=(csv_path, topic),
                daemon=True
            ).start()

    # =====================================================================
    # STREAM CSV DATA INTO QUEUE
    # =====================================================================
    def start_csv_stream(self, file_path, topic):
        print(f"Streaming started for CSV: {file_path} -> Topic: {topic}")

        df = pd.read_csv(file_path)
        status = self._request_topic_in_db_if_absent(topic)

        if status == "approved":
            print(f"Topic '{topic}' already approved. Will begin streaming immediately.")
        elif status == "active":
            print(f"Topic '{topic}' is already active. Streaming continues.")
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
                    print("Queue full... waiting")
                    time.sleep(1)

            time.sleep(1)

        print(f"Completed streaming for topic: {topic}")

    # =====================================================================
    # DB: INSERT ONLY IF TOPIC DOES NOT ALREADY EXIST
    # =====================================================================
    def _request_topic_in_db_if_absent(self, topic):
        try:
            db_conn = mysql.connector.connect(**DB_CONFIG)
            cursor = db_conn.cursor()

            cursor.execute("SELECT status FROM topics WHERE topic_name = %s", (topic,))
            result = cursor.fetchone()

            if result:
                status = result[0]
                print(f"Topic '{topic}' already in DB with status '{status}'")
                return status

            cursor.execute(
                "INSERT INTO topics (topic_name, status, description) VALUES (%s, 'pending', %s)",
                (topic, f"Requested by producer")
            )
            db_conn.commit()
            print(f"Inserted topic '{topic}' into DB with status 'pending'")
            return "pending"

        except Exception as e:
            print(f"DB insert error: {e}")
        finally:
            cursor.close()
            db_conn.close()

    # =====================================================================
    # THREAD 2: PUBLISHER THREAD  (NOW CREATES KAFKA TOPICS)
    # =====================================================================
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
                        print(f"Published -> {metadata.topic} [partition={metadata.partition}, offset={metadata.offset}]")
                    except Exception as e:
                        print(f"Publish failed: {e}")

                    if self.message_queue.empty():
                        self._set_topic_status(topic, "approved")

                else:
                    time.sleep(0.25)

            except Exception as e:
                print(f"Publisher error: {e}")

    # =====================================================================
    # KAFKA TOPIC CREATION NOW HAPPENS HERE
    # =====================================================================
    def _ensure_kafka_topic(self, topic):
        try:
            existing_topics = self.admin_client.list_topics()

            if topic not in existing_topics:
                print(f"Kafka topic '{topic}' missing, creating...")
                try:
                    self.admin_client.create_topics(
                        new_topics=[NewTopic(name=topic, num_partitions=1, replication_factor=1)]
                    )
                    print(f"Kafka topic created: {topic}")
                except TopicAlreadyExistsError:
                    print(f"Kafka topic already exists: {topic}")

        except Exception as e:
            print(f"Error checking/creating topic: {e}")

    # =====================================================================
    # DB STATE TRANSITIONS (NO DELETE)
    # =====================================================================
    def _activate_topic_if_approved(self, topic):
        try:
            db_conn = mysql.connector.connect(**DB_CONFIG)
            cursor = db_conn.cursor()

            cursor.execute("SELECT status FROM topics WHERE topic_name=%s", (topic,))
            result = cursor.fetchone()

            if result and result[0] == "approved":
                cursor.execute("UPDATE topics SET status='active' WHERE topic_name=%s", (topic,))
                db_conn.commit()
                print(f"Topic '{topic}' changed to ACTIVE")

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
            print(f"Topic '{topic}' changed to {status.upper()}")
        except Exception as e:
            print(f"DB update error: {e}")
        finally:
            cursor.close()
            db_conn.close()

    # =====================================================================
    # THREAD 3: TOPIC WATCHER (NO LONGER CREATES KAFKA TOPICS)
    # =====================================================================
    def topic_watcher_thread(self):
        print("Topic watcher thread started")
        while self.running:
            time.sleep(5)  # now used only in case future logic needs DB polling

    # =====================================================================
    # START THREADS
    # =====================================================================
    def start(self):
        print("\n============================================================")
        print("MULTI-THREADED PRODUCER STARTING")
        print("Kafka Broker:", KAFKA_BROKER)
        print("Database:", f"{DB_CONFIG['host']}:{DB_CONFIG['port']}")
        print("============================================================\n")

        threads = [
            threading.Thread(target=self.csv_input_listener_thread, daemon=False),
            threading.Thread(target=self.publisher_thread, daemon=True),
            threading.Thread(target=self.topic_watcher_thread, daemon=True)
        ]

        for t in threads:
            t.start()
            time.sleep(0.3)

        threads[0].join()
        self.running = False

    def close(self):
        print("Shutting down producer...")
        self.running = False

        if self.kafka_producer:
            self.kafka_producer.close()

        print("Producer stopped")


if __name__ == "__main__":
    producer = MultiThreadedProducer()
    try:
        producer.start()
    except KeyboardInterrupt:
        print("Interrupted by user")
    finally:
        producer.close()
