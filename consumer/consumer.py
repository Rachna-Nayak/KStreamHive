"""
Dynamic Consumer Node for Kafka Streaming Platform
Implements multi-threaded consumer with dynamic topic subscription
"""

import threading
import time
import logging
from kafka import KafkaConsumer
from kafka.errors import KafkaError
from typing import Dict, Set, Optional, Callable
import signal
import sys
from queue import Queue

from db_utils import DatabaseManager
from config import Config


class TopicConsumerThread(threading.Thread):
    """
    Individual consumer thread for a specific topic.
    """
    
    def __init__(self, topic: str, user_id: str, kafka_config: Dict, 
                 message_handler: Optional[Callable] = None):
        """
        Initialize a consumer thread for a specific topic.
        
        Args:
            topic: Topic name to consume from
            user_id: User ID for this consumer
            kafka_config: Kafka configuration dictionary
            message_handler: Optional callback function to process messages
        """
        super().__init__(daemon=True)
        self.topic = topic
        self.user_id = user_id
        self.kafka_config = kafka_config
        self.message_handler = message_handler
        self.consumer = None
        self._stop_event = threading.Event()
        self.logger = logging.getLogger(f"Consumer-{topic}")
        
    def run(self):
        """
        Main thread execution loop.
        """
        try:
            # Create Kafka consumer with unique group ID
            group_id = f"{self.kafka_config['group_id_prefix']}_{self.user_id}_{self.topic}"
            
            consumer_config = self.kafka_config.copy()
            consumer_config['group_id'] = group_id
            consumer_config['consumer_timeout_ms'] = 1000  # Allow checking stop event
            
            self.consumer = KafkaConsumer(
                self.topic,
                **consumer_config
            )
            
            self.logger.info(f"Started consuming topic '{self.topic}' for user '{self.user_id}'")
            
            # Consume messages
            while not self._stop_event.is_set():
                try:
                    # Poll for messages
                    messages = self.consumer.poll(timeout_ms=int(Config.CONSUMER_POLL_TIMEOUT * 1000))
                    
                    for topic_partition, records in messages.items():
                        for record in records:
                            if self._stop_event.is_set():
                                break
                            
                            # Process the message
                            self._process_message(record)
                    
                except KafkaError as e:
                    self.logger.error(f"Kafka error in topic '{self.topic}': {e}")
                    time.sleep(1)
                    
        except Exception as e:
            self.logger.error(f"Error in consumer thread for topic '{self.topic}': {e}")
        finally:
            self._cleanup()
    
    def _process_message(self, record):
        """
        Process a single Kafka message.
        
        Args:
            record: Kafka message record
        """
        try:
            message_data = {
                'topic': record.topic,
                'partition': record.partition,
                'offset': record.offset,
                'timestamp': record.timestamp,
                'key': record.key.decode('utf-8') if record.key else None,
                'value': record.value.decode('utf-8') if record.value else None
            }
            
            # Use custom handler if provided, otherwise log
            if self.message_handler:
                self.message_handler(message_data)
            else:
                self.logger.info(
                    f"[{self.user_id}] Received from '{self.topic}': "
                    f"key={message_data['key']}, value={message_data['value']}"
                )
                
        except Exception as e:
            self.logger.error(f"Error processing message: {e}")
    
    def stop(self):
        """
        Stop the consumer thread gracefully.
        """
        self.logger.info(f"Stopping consumer for topic '{self.topic}'")
        self._stop_event.set()
    
    def _cleanup(self):
        """
        Clean up resources.
        """
        if self.consumer:
            try:
                self.consumer.close()
                self.logger.info(f"Closed consumer for topic '{self.topic}'")
            except Exception as e:
                self.logger.error(f"Error closing consumer: {e}")


class DynamicConsumerManager:
    """
    Manages multiple consumer threads and handles dynamic topic subscriptions.
    """
    
    def __init__(self, user_id: str, message_handler: Optional[Callable] = None,
                 config_file: Optional[str] = None):
        """
        Initialize the dynamic consumer manager.
        
        Args:
            user_id: User ID for this consumer instance
            message_handler: Optional callback for processing messages
            config_file: Optional path to configuration file
        """
        # Load configuration
        if config_file:
            Config.load_from_file(config_file)
        
        self.user_id = user_id
        self.message_handler = message_handler
        self.logger = logging.getLogger(f"ConsumerManager-{user_id}")
        
        # Initialize database manager
        self.db_manager = DatabaseManager(**Config.get_db_config())
        
        # Get Kafka configuration
        self.kafka_config = Config.get_kafka_config()
        self.kafka_config['group_id_prefix'] = Config.KAFKA_GROUP_ID_PREFIX
        
        # Track active consumer threads
        self.consumer_threads: Dict[str, TopicConsumerThread] = {}
        self.current_topics: Set[str] = set()
        
        # Control flags
        self._running = False
        self._stop_event = threading.Event()
        
        # Topic watcher thread
        self._watcher_thread = None
        
        self.logger.info(f"Dynamic Consumer Manager initialized for user '{user_id}'")
    
    def start(self):
        """
        Start the consumer manager and topic watcher.
        """
        if self._running:
            self.logger.warning("Consumer manager already running")
            return
        
        self._running = True
        self._stop_event.clear()
        
        # Start topic watcher thread
        self._watcher_thread = threading.Thread(target=self._watch_topics, daemon=True)
        self._watcher_thread.start()
        
        self.logger.info("Consumer manager started")
    
    def _watch_topics(self):
        """
        Continuously watch for new topics and manage subscriptions.
        """
        self.logger.info("Topic watcher started")
        
        while not self._stop_event.is_set():
            try:
                # Fetch user's subscribed topics from database
                subscribed_topics = set(self.db_manager.get_user_subscriptions(self.user_id))
                
                # Find new topics to subscribe to
                new_topics = subscribed_topics - self.current_topics
                
                # Find topics to unsubscribe from
                removed_topics = self.current_topics - subscribed_topics
                
                # Subscribe to new topics
                for topic in new_topics:
                    self._subscribe_to_topic(topic)
                
                # Unsubscribe from removed topics
                for topic in removed_topics:
                    self._unsubscribe_from_topic(topic)
                
                # Update current topics
                self.current_topics = subscribed_topics
                
                # Wait before next check
                self._stop_event.wait(Config.TOPIC_REFRESH_INTERVAL)
                
            except Exception as e:
                self.logger.error(f"Error in topic watcher: {e}")
                self._stop_event.wait(5)  # Wait before retrying
    
    def _subscribe_to_topic(self, topic: str):
        """
        Create and start a consumer thread for a topic.
        
        Args:
            topic: Topic name to subscribe to
        """
        if topic in self.consumer_threads:
            self.logger.info(f"Already subscribed to topic '{topic}'")
            return
        
        try:
            # Create new consumer thread
            consumer_thread = TopicConsumerThread(
                topic=topic,
                user_id=self.user_id,
                kafka_config=self.kafka_config,
                message_handler=self.message_handler
            )
            
            # Start the thread
            consumer_thread.start()
            
            # Track the thread
            self.consumer_threads[topic] = consumer_thread
            
            self.logger.info(f"Subscribed to topic '{topic}'")
            
        except Exception as e:
            self.logger.error(f"Error subscribing to topic '{topic}': {e}")
    
    def _unsubscribe_from_topic(self, topic: str):
        """
        Stop and remove a consumer thread for a topic.
        
        Args:
            topic: Topic name to unsubscribe from
        """
        if topic not in self.consumer_threads:
            self.logger.info(f"Not subscribed to topic '{topic}'")
            return
        
        try:
            # Stop the consumer thread
            consumer_thread = self.consumer_threads[topic]
            consumer_thread.stop()
            
            # Wait for thread to finish (with timeout)
            consumer_thread.join(timeout=5)
            
            # Remove from tracking
            del self.consumer_threads[topic]
            
            self.logger.info(f"Unsubscribed from topic '{topic}'")
            
        except Exception as e:
            self.logger.error(f"Error unsubscribing from topic '{topic}': {e}")
    
    def stop(self):
        """
        Stop the consumer manager and all consumer threads.
        """
        if not self._running:
            return
        
        self.logger.info("Stopping consumer manager...")
        self._running = False
        self._stop_event.set()
        
        # Wait for watcher thread to stop
        if self._watcher_thread and self._watcher_thread.is_alive():
            self._watcher_thread.join(timeout=5)
        
        # Stop all consumer threads
        for topic, consumer_thread in list(self.consumer_threads.items()):
            consumer_thread.stop()
        
        # Wait for all threads to finish
        for topic, consumer_thread in list(self.consumer_threads.items()):
            consumer_thread.join(timeout=5)
        
        self.consumer_threads.clear()
        self.current_topics.clear()
        
        self.logger.info("Consumer manager stopped")
    
    def get_active_subscriptions(self) -> Set[str]:
        """
        Get currently active topic subscriptions.
        
        Returns:
            Set of topic names
        """
        return self.current_topics.copy()
    
    def is_running(self) -> bool:
        """
        Check if the consumer manager is running.
        
        Returns:
            True if running, False otherwise
        """
        return self._running


def setup_logging():
    """
    Setup logging configuration.
    """
    logging.basicConfig(
        level=getattr(logging, Config.LOG_LEVEL),
        format=Config.LOG_FORMAT,
        handlers=[
            logging.FileHandler(Config.LOG_FILE),
            logging.StreamHandler(sys.stdout)
        ]
    )


def main():
    """
    Main entry point for running a consumer instance.
    """
    # Setup logging
    setup_logging()
    logger = logging.getLogger("Consumer-Main")
    
    # Get user ID from command line or use default
    import argparse
    parser = argparse.ArgumentParser(description='Dynamic Kafka Consumer')
    parser.add_argument('--user-id', type=str, required=True, help='User ID for this consumer')
    parser.add_argument('--config', type=str, help='Path to configuration file')
    args = parser.parse_args()
    
    # Create consumer manager
    consumer_manager = DynamicConsumerManager(
        user_id=args.user_id,
        config_file=args.config
    )
    
    # Setup signal handlers for graceful shutdown
    def signal_handler(sig, frame):
        logger.info("Shutdown signal received")
        consumer_manager.stop()
        sys.exit(0)
    
    signal.signal(signal.SIGINT, signal_handler)
    signal.signal(signal.SIGTERM, signal_handler)
    
    # Start the consumer
    logger.info(f"Starting consumer for user '{args.user_id}'")
    consumer_manager.start()
    
    # Keep main thread alive
    try:
        while consumer_manager.is_running():
            time.sleep(1)
    except KeyboardInterrupt:
        logger.info("Keyboard interrupt received")
    finally:
        consumer_manager.stop()


if __name__ == '__main__':
    main()
