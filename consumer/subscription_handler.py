"""
Subscription Handler Module
Provides CLI and programmatic interface for managing user topic subscriptions
"""

import sys
import logging
from typing import List, Optional
from db_utils import DatabaseManager
from config import Config


class SubscriptionHandler:
    """
    Handles user subscription and unsubscription operations.
    """
    
    def __init__(self, config_file: Optional[str] = None):
        """
        Initialize the subscription handler.
        
        Args:
            config_file: Optional path to configuration file
        """
        if config_file:
            Config.load_from_file(config_file)
        
        self.db_manager = DatabaseManager(**Config.get_db_config())
        self.logger = logging.getLogger("SubscriptionHandler")
    
    def list_active_topics(self) -> List[str]:
        """
        Get all active topics available for subscription.
        
        Returns:
            List of active topic names
        """
        topics = self.db_manager.get_active_topics()
        return topics
    
    def get_user_subscriptions(self, user_id: str) -> List[str]:
        """
        Get all topics a user is subscribed to.
        
        Args:
            user_id: User identifier
        
        Returns:
            List of subscribed topic names
        """
        subscriptions = self.db_manager.get_user_subscriptions(user_id)
        return subscriptions
    
    def subscribe(self, user_id: str, topic_name: str) -> bool:
        """
        Subscribe a user to a topic.
        
        Args:
            user_id: User identifier
            topic_name: Topic name to subscribe to
        
        Returns:
            True if successful, False otherwise
        """
        # Check if topic exists and is active
        topic_details = self.db_manager.get_topic_details(topic_name)
        
        if not topic_details:
            self.logger.error(f"Topic '{topic_name}' does not exist")
            return False
        
        if topic_details['status'] != 'active':
            self.logger.error(f"Topic '{topic_name}' is not active (status: {topic_details['status']})")
            return False
        
        # Subscribe user
        success = self.db_manager.subscribe_user_to_topic(user_id, topic_name)
        
        if success:
            self.logger.info(f"User '{user_id}' subscribed to topic '{topic_name}'")
        else:
            self.logger.error(f"Failed to subscribe user '{user_id}' to topic '{topic_name}'")
        
        return success
    
    def unsubscribe(self, user_id: str, topic_name: str) -> bool:
        """
        Unsubscribe a user from a topic.
        
        Args:
            user_id: User identifier
            topic_name: Topic name to unsubscribe from
        
        Returns:
            True if successful, False otherwise
        """
        success = self.db_manager.unsubscribe_user_from_topic(user_id, topic_name)
        
        if success:
            self.logger.info(f"User '{user_id}' unsubscribed from topic '{topic_name}'")
        else:
            self.logger.error(f"Failed to unsubscribe user '{user_id}' from topic '{topic_name}'")
        
        return success
    
    def subscribe_to_multiple(self, user_id: str, topic_names: List[str]) -> dict:
        """
        Subscribe a user to multiple topics at once.
        
        Args:
            user_id: User identifier
            topic_names: List of topic names to subscribe to
        
        Returns:
            Dictionary with results for each topic
        """
        results = {}
        
        for topic_name in topic_names:
            results[topic_name] = self.subscribe(user_id, topic_name)
        
        return results
    
    def unsubscribe_from_all(self, user_id: str) -> bool:
        """
        Unsubscribe a user from all topics.
        
        Args:
            user_id: User identifier
        
        Returns:
            True if all unsubscriptions successful
        """
        subscriptions = self.get_user_subscriptions(user_id)
        
        if not subscriptions:
            self.logger.info(f"User '{user_id}' has no active subscriptions")
            return True
        
        success = True
        for topic_name in subscriptions:
            if not self.unsubscribe(user_id, topic_name):
                success = False
        
        return success
    
    def display_available_topics(self):
        """
        Display all available active topics in a formatted way.
        """
        topics = self.list_active_topics()
        
        if not topics:
            print("No active topics available.")
            return
        
        print("\n=== Available Active Topics ===")
        for i, topic in enumerate(topics, 1):
            topic_details = self.db_manager.get_topic_details(topic)
            print(f"{i}. {topic} (created: {topic_details.get('created_at', 'N/A')})")
        print("=" * 35)
    
    def display_user_subscriptions(self, user_id: str):
        """
        Display a user's subscriptions in a formatted way.
        
        Args:
            user_id: User identifier
        """
        subscriptions = self.get_user_subscriptions(user_id)
        
        print(f"\n=== Subscriptions for User: {user_id} ===")
        if not subscriptions:
            print("No active subscriptions.")
        else:
            for i, topic in enumerate(subscriptions, 1):
                print(f"{i}. {topic}")
        print("=" * 45)


def interactive_mode():
    """
    Run the subscription handler in interactive CLI mode.
    """
    import argparse
    
    parser = argparse.ArgumentParser(description='Manage Kafka Topic Subscriptions')
    parser.add_argument('--config', type=str, help='Path to configuration file')
    args = parser.parse_args()
    
    # Setup logging
    logging.basicConfig(
        level=logging.INFO,
        format='%(asctime)s - %(name)s - %(levelname)s - %(message)s'
    )
    
    handler = SubscriptionHandler(config_file=args.config)
    
    print("\n" + "=" * 50)
    print("    Kafka Topic Subscription Manager")
    print("=" * 50)
    
    # Get user ID
    user_id = input("\nEnter your User ID: ").strip()
    
    if not user_id:
        print("Error: User ID cannot be empty")
        return
    
    while True:
        print("\n" + "-" * 50)
        print("Options:")
        print("1. View available topics")
        print("2. View my subscriptions")
        print("3. Subscribe to a topic")
        print("4. Unsubscribe from a topic")
        print("5. Subscribe to multiple topics")
        print("6. Unsubscribe from all topics")
        print("7. Exit")
        print("-" * 50)
        
        choice = input("\nEnter your choice (1-7): ").strip()
        
        if choice == '1':
            handler.display_available_topics()
        
        elif choice == '2':
            handler.display_user_subscriptions(user_id)
        
        elif choice == '3':
            handler.display_available_topics()
            topic_name = input("\nEnter topic name to subscribe: ").strip()
            if topic_name:
                if handler.subscribe(user_id, topic_name):
                    print(f"✓ Successfully subscribed to '{topic_name}'")
                else:
                    print(f"✗ Failed to subscribe to '{topic_name}'")
            else:
                print("Error: Topic name cannot be empty")
        
        elif choice == '4':
            handler.display_user_subscriptions(user_id)
            topic_name = input("\nEnter topic name to unsubscribe: ").strip()
            if topic_name:
                if handler.unsubscribe(user_id, topic_name):
                    print(f"✓ Successfully unsubscribed from '{topic_name}'")
                else:
                    print(f"✗ Failed to unsubscribe from '{topic_name}'")
            else:
                print("Error: Topic name cannot be empty")
        
        elif choice == '5':
            handler.display_available_topics()
            topics_input = input("\nEnter topic names (comma-separated): ").strip()
            if topics_input:
                topic_names = [t.strip() for t in topics_input.split(',')]
                results = handler.subscribe_to_multiple(user_id, topic_names)
                print("\nResults:")
                for topic, success in results.items():
                    status = "✓" if success else "✗"
                    print(f"  {status} {topic}")
            else:
                print("Error: No topics provided")
        
        elif choice == '6':
            confirm = input("Are you sure you want to unsubscribe from all topics? (yes/no): ").strip().lower()
            if confirm == 'yes':
                if handler.unsubscribe_from_all(user_id):
                    print("✓ Successfully unsubscribed from all topics")
                else:
                    print("✗ Some unsubscriptions failed")
            else:
                print("Cancelled")
        
        elif choice == '7':
            print("\nGoodbye!")
            break
        
        else:
            print("Invalid choice. Please enter a number between 1 and 7.")


if __name__ == '__main__':
    interactive_mode()
