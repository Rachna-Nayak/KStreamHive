"""
Interactive Dynamic Consumer
-----------------------------
Allows users to interactively manage topic subscriptions and consume messages.

Features:
- View all active topics with current subscription status
- Subscribe/unsubscribe to topics via interactive menu
- Consumes messages in background and writes to topic-specific files
- Updates user_subscriptions table based on user choices
"""

import json
import os
import sys
import threading
import time
from datetime import datetime
from typing import Dict, List, Set, Tuple

import mysql.connector
from kafka import KafkaConsumer

# ============== CONFIGURATION ==============
USER_ID = "1"                           # User ID whose subscriptions to consume
BOOTSTRAP_SERVERS = "10.241.33.170:9092"        # Kafka bootstrap servers
DB_HOST = "10.241.40.102"                       # Database host
DB_USER = "root"                            # Database user
DB_PASSWORD = ""                            # Database password
DB_NAME = "bigdata"              # Database name
DB_PORT = 3306                              # Database port
POLL_INTERVAL = 2                           # Seconds between Kafka polls in background
GROUP_ID = None                             # Kafka consumer group id (None = user-<user-id>)
OUTPUT_DIR = "."                            # Directory for output files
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


def fetch_all_active_topics(conn) -> List[Tuple[int, str]]:
    """Return list of (topic_id, topic_name) for all ACTIVE topics."""
    query = "SELECT topic_id, topic_name FROM topics WHERE status = 'active' ORDER BY topic_id"
    cur = conn.cursor()
    cur.execute(query)
    rows = cur.fetchall()
    cur.close()
    return rows


def fetch_user_subscriptions(conn, user_id: str) -> Set[int]:
    """Return set of topic_ids that the user is subscribed to."""
    query = "SELECT topic_id FROM user_subscriptions WHERE user_id = %s"
    cur = conn.cursor()
    cur.execute(query, (user_id,))
    rows = cur.fetchall()
    cur.close()
    return {r[0] for r in rows}


def get_topic_name_by_id(conn, topic_id: int) -> str:
    """Get topic name for a given topic_id."""
    query = "SELECT topic_name FROM topics WHERE topic_id = %s"
    cur = conn.cursor()
    cur.execute(query, (topic_id,))
    row = cur.fetchone()
    cur.close()
    return row[0] if row else None


def subscribe_to_topic(conn, user_id: str, topic_id: int) -> bool:
    """Add subscription to user_subscriptions table. Returns True if successful."""
    try:
        query = "INSERT INTO user_subscriptions (user_id, topic_id) VALUES (%s, %s)"
        cur = conn.cursor()
        cur.execute(query, (user_id, topic_id))
        cur.close()
        return True
    except mysql.connector.IntegrityError:
        return False  # Already subscribed


def unsubscribe_from_topic(conn, user_id: str, topic_id: int) -> bool:
    """Remove subscription from user_subscriptions table. Returns True if successful."""
    query = "DELETE FROM user_subscriptions WHERE user_id = %s AND topic_id = %s"
    cur = conn.cursor()
    cur.execute(query, (user_id, topic_id))
    rows_affected = cur.rowcount
    cur.close()
    return rows_affected > 0


def fetch_subscribed_topic_names(conn, user_id: str) -> List[str]:
    """Return list of topic names that the user is subscribed to and are ACTIVE."""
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


def write_message_to_file(topic_name: str, message: dict):
    """Write consumed message to topic-specific file."""
    filename = os.path.join(OUTPUT_DIR, f"{topic_name}_messages.txt")
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    try:
        with open(filename, "a", encoding="utf-8") as f:
            f.write(f"[{timestamp}] offset={message.get('offset', 'N/A')} "
                    f"key={message.get('key', 'N/A')} "
                    f"value={json.dumps(message.get('value', {}))}\n")
    except Exception as e:
        print(f"[ERROR] Failed to write to {filename}: {e}")


def mark_topic_finished(topic_name: str):
    """Add 'Finished consuming' marker to topic file."""
    filename = os.path.join(OUTPUT_DIR, f"{topic_name}_messages.txt")
    timestamp = datetime.now().strftime("%Y-%m-%d %H:%M:%S")
    try:
        with open(filename, "a", encoding="utf-8") as f:
            f.write(f"[{timestamp}] Finished consuming\n")
    except Exception as e:
        print(f"[ERROR] Failed to mark finish in {filename}: {e}")


class BackgroundConsumer:
    """Background thread that consumes Kafka messages and writes to files."""
    
    def __init__(self, bootstrap_servers: str, group_id: str, db_config: dict, user_id: str):
        self.bootstrap_servers = bootstrap_servers
        self.group_id = group_id
        self.db_config = db_config
        self.user_id = user_id
        self.running = False
        self.thread = None
        self.consumer = None
        self.current_topics: Set[str] = set()
        
    def start(self):
        """Start the background consumer thread."""
        self.running = True
        self.thread = threading.Thread(target=self._consume_loop, daemon=True)
        self.thread.start()
        
    def stop(self):
        """Stop the background consumer thread."""
        self.running = False
        if self.thread:
            self.thread.join(timeout=3)
        if self.consumer:
            try:
                self.consumer.close()
            except Exception:
                pass
    
    def _consume_loop(self):
        """Main loop for consuming messages in background."""
        try:
            # Initialize Kafka consumer
            self.consumer = KafkaConsumer(
                bootstrap_servers=self.bootstrap_servers,
                auto_offset_reset="earliest",
                enable_auto_commit=True,
                group_id=self.group_id,
                value_deserializer=lambda m: json.loads(m.decode("utf-8")),
                consumer_timeout_ms=1000,
            )
            
            # Get DB connection for this thread
            db_conn = get_db_connection(**self.db_config)
            
            while self.running:
                try:
                    # Fetch subscribed topics from DB
                    topics = set(fetch_subscribed_topic_names(db_conn, self.user_id))
                    
                    # Update subscription if changed
                    if topics != self.current_topics:
                        removed_topics = self.current_topics - topics
                        for topic in removed_topics:
                            mark_topic_finished(topic)
                        
                        if topics:
                            self.consumer.subscribe(sorted(list(topics)))
                        else:
                            self.consumer.unsubscribe()
                        self.current_topics = topics
                    
                    # Poll for messages
                    if self.current_topics:
                        records = self.consumer.poll(timeout_ms=1000)
                        for tp, messages in records.items():
                            for msg in messages:
                                message_data = {
                                    'offset': msg.offset,
                                    'key': msg.key,
                                    'value': msg.value
                                }
                                write_message_to_file(tp.topic, message_data)
                    else:
                        time.sleep(POLL_INTERVAL)
                        
                except Exception as e:
                    # Silently continue on errors to avoid disrupting user interaction
                    time.sleep(1)
            
            # Mark all current topics as finished when stopping
            for topic in self.current_topics:
                mark_topic_finished(topic)
                
            db_conn.close()
            
        except Exception as e:
            pass  # Silent fail in background


def display_topics_and_subscriptions(db_conn, user_id: str):
    """Display all active topics with subscription status."""
    print("\n" + "=" * 60)
    print(f"{'Topic ID':<10} {'Topic Name':<30} {'Subscription':<15}")
    print("=" * 60)
    
    all_topics = fetch_all_active_topics(db_conn)
    user_subs = fetch_user_subscriptions(db_conn, user_id)
    
    if not all_topics:
        print("No active topics found.")
    else:
        for topic_id, topic_name in all_topics:
            subscription_status = "YES" if topic_id in user_subs else "NO"
            print(f"{topic_id:<10} {topic_name:<30} {subscription_status:<15}")
    
    print("=" * 60)


def display_menu():
    """Display interactive menu options."""
    print("\nOptions:")
    print("1. Subscribe to a topic")
    print("2. Unsubscribe from a topic")
    print("\nPress Ctrl+C to exit")


def handle_subscribe(db_conn, user_id: str):
    """Handle user subscription request."""
    try:
        topic_ids_input = input("\nEnter topic ID(s) to subscribe (comma-separated): ").strip()
        topic_ids = [tid.strip() for tid in topic_ids_input.split(",") if tid.strip()]
        
        if not topic_ids:
            print("No topic IDs provided.")
            return
        
        for tid_str in topic_ids:
            try:
                topic_id = int(tid_str)
                topic_name = get_topic_name_by_id(db_conn, topic_id)
                
                if not topic_name:
                    print(f"✗ Topic ID {topic_id} does not exist or is not active.")
                    continue
                
                success = subscribe_to_topic(db_conn, user_id, topic_id)
                if success:
                    print(f"✓ Subscribed to topic '{topic_name}' (ID: {topic_id})")
                else:
                    print(f"→ Already subscribed to topic '{topic_name}' (ID: {topic_id})")
            except ValueError:
                print(f"✗ Invalid topic ID: {tid_str}")
    except Exception as e:
        print(f"✗ Error during subscription: {e}")


def handle_unsubscribe(db_conn, user_id: str):
    """Handle user unsubscription request."""
    try:
        topic_ids_input = input("\nEnter topic ID(s) to unsubscribe (comma-separated): ").strip()
        topic_ids = [tid.strip() for tid in topic_ids_input.split(",") if tid.strip()]
        
        if not topic_ids:
            print("No topic IDs provided.")
            return
        
        for tid_str in topic_ids:
            try:
                topic_id = int(tid_str)
                topic_name = get_topic_name_by_id(db_conn, topic_id)
                
                if not topic_name:
                    print(f"✗ Topic ID {topic_id} does not exist or is not active.")
                    continue
                
                success = unsubscribe_from_topic(db_conn, user_id, topic_id)
                if success:
                    print(f"✓ Unsubscribed from topic '{topic_name}' (ID: {topic_id})")
                else:
                    print(f"→ Not currently subscribed to topic '{topic_name}' (ID: {topic_id})")
            except ValueError:
                print(f"✗ Invalid topic ID: {tid_str}")
    except Exception as e:
        print(f"✗ Error during unsubscription: {e}")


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

    print(f"✓ Connected to Kafka at {BOOTSTRAP_SERVERS} as group '{group_id}'")
    print(f"✓ Messages will be written to {os.path.abspath(OUTPUT_DIR)}")

    # Start background consumer
    bg_consumer = BackgroundConsumer(
        bootstrap_servers=BOOTSTRAP_SERVERS,
        group_id=group_id,
        db_config={
            'host': DB_HOST,
            'user': DB_USER,
            'password': DB_PASSWORD,
            'database': DB_NAME,
            'port': DB_PORT
        },
        user_id=USER_ID
    )
    bg_consumer.start()
    print("✓ Background consumer started")

    # Interactive loop
    try:
        while True:
            display_topics_and_subscriptions(db_conn, USER_ID)
            display_menu()
            
            try:
                choice = input("\nEnter your choice (1 or 2): ").strip()
                
                if choice == "1":
                    handle_subscribe(db_conn, USER_ID)
                elif choice == "2":
                    handle_unsubscribe(db_conn, USER_ID)
                else:
                    print("✗ Invalid choice. Please enter 1 or 2.")
                
                time.sleep(1)  # Brief pause before refreshing
                
            except EOFError:
                break
                
    except KeyboardInterrupt:
        print("\n\nStopping consumer…")
    finally:
        bg_consumer.stop()
        print("✓ Background consumer stopped")
        try:
            db_conn.close()
            print("✓ DB connection closed")
        except Exception:
            pass


if __name__ == "__main__":
    main()
