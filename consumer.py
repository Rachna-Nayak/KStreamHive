"""
Dynamic Consumer
----------------
Consumes messages from topics a user is subscribed to, where:
- Active topics are tracked in the database (topics.status = 'active')
- User subscriptions are in user_subscriptions (user_id, topic_id)

The consumer polls the DB periodically and updates its Kafka subscriptions
accordingly (subscribe/unsubscribe) without restarting.
"""

import json
import sys
import time
from typing import List, Set

import mysql.connector
from kafka import KafkaConsumer

# ============== CONFIGURATION ==============
USER_ID = "user1"                           # User ID whose subscriptions to consume
BOOTSTRAP_SERVERS = "10.241.17.148:9092"        # Kafka bootstrap servers
DB_HOST = "10.241.40.102"                       # Database host
DB_USER = "root"                            # Database user
DB_PASSWORD = ""                            # Database password
DB_NAME = "kafka_streaming_db"              # Database name
DB_PORT = 3306                              # Database port
POLL_INTERVAL = 5                           # Seconds between DB checks for topic changes
GROUP_ID = None                             # Kafka consumer group id (None = user-<user-id>)
# ============================================


def get_db_connection(host: str, user: str, password: str, database: str, port: int):
    return mysql.connector.connect(
        host=host,
        user=user,
        password=password,
        database=database,
        port=port,
        autocommit=True,
    )


def fetch_active_topics_for_user(conn, user_id: str) -> List[str]:
    """Return list of topic names that are ACTIVE and the user is subscribed to."""
    query = (
        "SELECT t.topic_name "
        "FROM topics t "
        "JOIN user_subscriptions us ON us.topic_id = t.topic_id "
        "WHERE t.status = 'active' AND us.user_id = %s"
    )
    cur = conn.cursor()
    cur.execute(query, (user_id,))
    rows = cur.fetchall()
    cur.close()
    return [r[0] for r in rows]


def main():
    group_id = GROUP_ID or f"user-{USER_ID}"

    # Connect DB
    try:
        db_conn = get_db_connection(
            host=DB_HOST,
            user=DB_USER,
            password=DB_PASSWORD,
            database=DB_NAME,
            port=DB_PORT,
        )
        print(f"✓ Connected to DB {DB_HOST}:{DB_PORT}/{DB_NAME}")
    except Exception as e:
        print(f"✗ Failed to connect to DB: {e}")
        sys.exit(1)

    # Init Kafka consumer (no subscription yet)
    try:
        consumer = KafkaConsumer(
            bootstrap_servers=BOOTSTRAP_SERVERS,
            auto_offset_reset="earliest",
            enable_auto_commit=True,
            group_id=group_id,
            value_deserializer=lambda m: json.loads(m.decode("utf-8")),
            consumer_timeout_ms=0,  # never timeout while polling loop runs
        )
        print(f"✓ Connected to Kafka at {BOOTSTRAP_SERVERS} as group '{group_id}'")
    except Exception as e:
        print(f"✗ Failed to connect to Kafka: {e}")
        db_conn.close()
        sys.exit(1)

    current_topics: Set[str] = set()
    last_db_check = 0.0

    print("\nDynamic consumer running. Press Ctrl+C to stop.")
    try:
        while True:
            now = time.time()
            if now - last_db_check >= POLL_INTERVAL:
                try:
                    topics = set(fetch_active_topics_for_user(db_conn, USER_ID))
                except mysql.connector.Error as e:
                    print(f"[DB] Error while fetching topics: {e}")
                    # Try to reconnect once
                    try:
                        db_conn.close()
                    except Exception:
                        pass
                    try:
                        db_conn = get_db_connection(
                            host=DB_HOST,
                            user=DB_USER,
                            password=DB_PASSWORD,
                            database=DB_NAME,
                            port=DB_PORT,
                        )
                        topics = set(fetch_active_topics_for_user(db_conn, USER_ID))
                        print("✓ Reconnected to DB")
                    except Exception as ee:
                        print(f"✗ DB reconnect failed: {ee}")
                        topics = current_topics  # keep previous subscription

                if topics != current_topics:
                    # Update Kafka subscription
                    if topics:
                        consumer.subscribe(sorted(list(topics)))
                        print(f"→ Subscribed to topics: {sorted(list(topics))}")
                    else:
                        consumer.unsubscribe()
                        print("→ No active subscriptions. Waiting…")
                    current_topics = topics
                last_db_check = now

            # Poll Kafka for messages
            records = consumer.poll(timeout_ms=1000)
            for tp, messages in records.items():
                for msg in messages:
                    try:
                        print(f"[{tp.topic}] offset={msg.offset} key={msg.key} value={msg.value}")
                    except Exception as e:
                        # Ensure any decode/print errors don't kill the loop
                        print(f"[WARN] Failed to print message: {e}")

    except KeyboardInterrupt:
        print("\nStopping consumer…")
    finally:
        try:
            consumer.close()
            print("✓ Kafka consumer closed")
        except Exception:
            pass
        try:
            db_conn.close()
            print("✓ DB connection closed")
        except Exception:
            pass


if __name__ == "__main__":
    main()