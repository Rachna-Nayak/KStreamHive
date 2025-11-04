"""
Demo Script: Dynamic Topic Subscription
Demonstrates consumer auto-subscribing to new active topics in real-time
"""

import time
import sys
import logging
from consumer import DynamicConsumerManager
from subscription_handler import SubscriptionHandler
from config import Config


def custom_message_handler(message_data):
    """
    Custom handler to process consumed messages.
    
    Args:
        message_data: Dictionary containing message information
    """
    print(f"\n[MESSAGE RECEIVED]")
    print(f"  Topic: {message_data['topic']}")
    print(f"  Key: {message_data['key']}")
    print(f"  Value: {message_data['value']}")
    print(f"  Partition: {message_data['partition']}")
    print(f"  Offset: {message_data['offset']}")
    print("-" * 60)


def demo_basic_consumer():
    """
    Demo 1: Basic consumer that subscribes to existing topics.
    """
    print("\n" + "=" * 70)
    print("DEMO 1: Basic Consumer - Subscribe to Existing Topics")
    print("=" * 70)
    
    user_id = "demo_user_1"
    
    # Setup logging
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )
    
    # Create subscription handler
    subscription_handler = SubscriptionHandler()
    
    # Display available topics
    print("\nAvailable topics:")
    subscription_handler.display_available_topics()
    
    # Subscribe to some topics
    print(f"\nSubscribing user '{user_id}' to topics...")
    active_topics = subscription_handler.list_active_topics()
    
    if active_topics:
        # Subscribe to first 2 topics (or all if less than 2)
        topics_to_subscribe = active_topics[:min(2, len(active_topics))]
        for topic in topics_to_subscribe:
            subscription_handler.subscribe(user_id, topic)
    else:
        print("No active topics found. Please ensure topics are created and active.")
        return
    
    # Display user subscriptions
    subscription_handler.display_user_subscriptions(user_id)
    
    # Create and start consumer
    print(f"\nStarting consumer for user '{user_id}'...")
    consumer_manager = DynamicConsumerManager(
        user_id=user_id,
        message_handler=custom_message_handler
    )
    
    consumer_manager.start()
    
    # Let it run for a while
    print("\nConsumer is now running. Messages will be displayed as they arrive.")
    print("Press Ctrl+C to stop...\n")
    
    try:
        time.sleep(60)  # Run for 60 seconds
    except KeyboardInterrupt:
        print("\nStopping consumer...")
    finally:
        consumer_manager.stop()
        print("Consumer stopped.")


def demo_dynamic_subscription():
    """
    Demo 2: Dynamic subscription - auto-subscribe to new topics as they become active.
    """
    print("\n" + "=" * 70)
    print("DEMO 2: Dynamic Subscription - Auto-subscribe to New Active Topics")
    print("=" * 70)
    
    user_id = "demo_user_2"
    
    # Setup logging
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )
    
    # Create subscription handler
    subscription_handler = SubscriptionHandler()
    
    # Create and start consumer (initially with no subscriptions)
    print(f"\nStarting consumer for user '{user_id}' with no initial subscriptions...")
    consumer_manager = DynamicConsumerManager(
        user_id=user_id,
        message_handler=custom_message_handler
    )
    
    consumer_manager.start()
    
    print("\nConsumer is running. Now we'll dynamically add subscriptions...")
    print("Watch as the consumer automatically starts consuming from new topics!")
    print("\nPress Ctrl+C to stop...\n")
    
    try:
        # Get available topics
        active_topics = subscription_handler.list_active_topics()
        
        if not active_topics:
            print("No active topics found.")
            return
        
        # Subscribe to topics one by one with delays
        for i, topic in enumerate(active_topics[:3], 1):  # Subscribe to max 3 topics
            print(f"\n[ACTION {i}] Subscribing to topic: {topic}")
            subscription_handler.subscribe(user_id, topic)
            
            # Display current subscriptions
            subscription_handler.display_user_subscriptions(user_id)
            
            print(f"Waiting 15 seconds for consumer to detect and start consuming...")
            time.sleep(15)  # Wait for consumer to detect and subscribe
        
        # Keep running to receive messages
        print("\nAll subscriptions added. Consumer will continue running...")
        print("You should see messages appearing as they are published.")
        time.sleep(45)
        
    except KeyboardInterrupt:
        print("\nStopping consumer...")
    finally:
        consumer_manager.stop()
        print("Consumer stopped.")


def demo_subscription_changes():
    """
    Demo 3: Subscribe and unsubscribe dynamically while consumer is running.
    """
    print("\n" + "=" * 70)
    print("DEMO 3: Dynamic Subscribe/Unsubscribe While Running")
    print("=" * 70)
    
    user_id = "demo_user_3"
    
    # Setup logging
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )
    
    # Create subscription handler
    subscription_handler = SubscriptionHandler()
    
    # Get available topics
    active_topics = subscription_handler.list_active_topics()
    
    if len(active_topics) < 2:
        print("Need at least 2 active topics for this demo.")
        return
    
    # Subscribe to first topic
    topic1 = active_topics[0]
    topic2 = active_topics[1]
    
    print(f"\nInitially subscribing to: {topic1}")
    subscription_handler.subscribe(user_id, topic1)
    
    # Create and start consumer
    print(f"\nStarting consumer for user '{user_id}'...")
    consumer_manager = DynamicConsumerManager(
        user_id=user_id,
        message_handler=custom_message_handler
    )
    
    consumer_manager.start()
    
    print("\nConsumer is running. Demonstrating dynamic subscription changes...")
    print("Press Ctrl+C to stop...\n")
    
    try:
        # Phase 1: Consume from topic1
        print(f"\n[PHASE 1] Consuming from: {topic1}")
        time.sleep(15)
        
        # Phase 2: Add topic2
        print(f"\n[PHASE 2] Adding subscription to: {topic2}")
        subscription_handler.subscribe(user_id, topic2)
        subscription_handler.display_user_subscriptions(user_id)
        print("Consumer should now consume from both topics...")
        time.sleep(15)
        
        # Phase 3: Remove topic1
        print(f"\n[PHASE 3] Removing subscription from: {topic1}")
        subscription_handler.unsubscribe(user_id, topic1)
        subscription_handler.display_user_subscriptions(user_id)
        print("Consumer should now only consume from topic2...")
        time.sleep(15)
        
        # Phase 4: Add topic1 back
        print(f"\n[PHASE 4] Re-adding subscription to: {topic1}")
        subscription_handler.subscribe(user_id, topic1)
        subscription_handler.display_user_subscriptions(user_id)
        print("Consumer should consume from both topics again...")
        time.sleep(15)
        
    except KeyboardInterrupt:
        print("\nStopping consumer...")
    finally:
        consumer_manager.stop()
        print("Consumer stopped.")


def demo_multi_user():
    """
    Demo 4: Multiple users consuming from different topic combinations.
    """
    print("\n" + "=" * 70)
    print("DEMO 4: Multiple Users with Different Subscriptions")
    print("=" * 70)
    
    # Setup logging
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )
    
    # Create subscription handler
    subscription_handler = SubscriptionHandler()
    
    # Get available topics
    active_topics = subscription_handler.list_active_topics()
    
    if len(active_topics) < 2:
        print("Need at least 2 active topics for this demo.")
        return
    
    # Setup different users with different subscriptions
    users = {
        'user_A': [active_topics[0]],
        'user_B': [active_topics[1]] if len(active_topics) > 1 else [active_topics[0]],
        'user_C': active_topics[:2] if len(active_topics) > 1 else [active_topics[0]]
    }
    
    print("\nSetting up user subscriptions:")
    for user_id, topics in users.items():
        print(f"\n{user_id}:")
        for topic in topics:
            subscription_handler.subscribe(user_id, topic)
            print(f"  - {topic}")
    
    # Create consumers for each user
    consumer_managers = []
    
    print("\nStarting consumers for all users...")
    for user_id in users.keys():
        consumer = DynamicConsumerManager(
            user_id=user_id,
            message_handler=lambda msg, uid=user_id: print(
                f"[{uid}] Received from {msg['topic']}: {msg['value']}"
            )
        )
        consumer.start()
        consumer_managers.append(consumer)
    
    print("\nAll consumers are running.")
    print("Each user will only receive messages from their subscribed topics.")
    print("Press Ctrl+C to stop...\n")
    
    try:
        time.sleep(60)
    except KeyboardInterrupt:
        print("\nStopping all consumers...")
    finally:
        for consumer in consumer_managers:
            consumer.stop()
        print("All consumers stopped.")


def main():
    """
    Main demo menu.
    """
    print("\n" + "=" * 70)
    print("  Dynamic Kafka Consumer - Demo Scripts")
    print("=" * 70)
    print("\nAvailable Demos:")
    print("1. Basic Consumer - Subscribe to existing topics")
    print("2. Dynamic Subscription - Auto-subscribe to new topics")
    print("3. Dynamic Subscribe/Unsubscribe - Change subscriptions while running")
    print("4. Multi-User - Multiple consumers with different subscriptions")
    print("5. Exit")
    print("-" * 70)
    
    choice = input("\nSelect demo (1-5): ").strip()
    
    if choice == '1':
        demo_basic_consumer()
    elif choice == '2':
        demo_dynamic_subscription()
    elif choice == '3':
        demo_subscription_changes()
    elif choice == '4':
        demo_multi_user()
    elif choice == '5':
        print("\nExiting...")
        sys.exit(0)
    else:
        print("Invalid choice.")


if __name__ == '__main__':
    main()
