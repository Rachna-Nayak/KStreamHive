"""
Database Utility Module for Consumer Node
Handles database operations for fetching topics and managing subscriptions
"""

import sqlite3
import mysql.connector
from typing import List, Dict, Optional, Tuple
import logging
from contextlib import contextmanager

logger = logging.getLogger(__name__)


class DatabaseManager:
    """
    Manages database connections and operations for the consumer node.
    Supports both SQLite and MySQL databases.
    """
    
    def __init__(self, db_type: str = 'sqlite', **kwargs):
        """
        Initialize database manager.
        
        Args:
            db_type: Database type ('sqlite' or 'mysql')
            **kwargs: Database connection parameters
                For SQLite: db_path
                For MySQL: host, port, user, password, database
        """
        self.db_type = db_type.lower()
        self.connection_params = kwargs
        
        if self.db_type == 'sqlite':
            self.db_path = kwargs.get('db_path', 'streaming_platform.db')
        elif self.db_type == 'mysql':
            self.host = kwargs.get('host', 'localhost')
            self.port = kwargs.get('port', 3306)
            self.user = kwargs.get('user', 'root')
            self.password = kwargs.get('password', '')
            self.database = kwargs.get('database', 'streaming_platform')
        else:
            raise ValueError(f"Unsupported database type: {db_type}")
        
        logger.info(f"Database manager initialized with {self.db_type}")
    
    @contextmanager
    def get_connection(self):
        """
        Context manager for database connections.
        Ensures connections are properly closed.
        """
        conn = None
        try:
            if self.db_type == 'sqlite':
                conn = sqlite3.connect(self.db_path)
                conn.row_factory = sqlite3.Row
            elif self.db_type == 'mysql':
                conn = mysql.connector.connect(
                    host=self.host,
                    port=self.port,
                    user=self.user,
                    password=self.password,
                    database=self.database
                )
            yield conn
        except Exception as e:
            logger.error(f"Database connection error: {e}")
            raise
        finally:
            if conn:
                conn.close()
    
    def get_active_topics(self) -> List[str]:
        """
        Fetch all active topics from the database.
        
        Returns:
            List of active topic names
        """
        try:
            with self.get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("""
                    SELECT topic_name FROM topics 
                    WHERE status = 'active'
                    ORDER BY created_at
                """)
                
                if self.db_type == 'sqlite':
                    topics = [row[0] for row in cursor.fetchall()]
                else:
                    topics = [row[0] for row in cursor.fetchall()]
                
                logger.info(f"Retrieved {len(topics)} active topics")
                return topics
        except Exception as e:
            logger.error(f"Error fetching active topics: {e}")
            return []
    
    def get_topics_by_status(self, status: str) -> List[Dict]:
        """
        Fetch topics by their status.
        
        Args:
            status: Topic status ('pending', 'approved', 'active', 'rejected')
        
        Returns:
            List of topic dictionaries with metadata
        """
        try:
            with self.get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("""
                    SELECT topic_id, topic_name, status, created_at 
                    FROM topics 
                    WHERE status = ?
                    ORDER BY created_at
                """, (status,))
                
                if self.db_type == 'sqlite':
                    topics = [dict(row) for row in cursor.fetchall()]
                else:
                    columns = [desc[0] for desc in cursor.description]
                    topics = [dict(zip(columns, row)) for row in cursor.fetchall()]
                
                return topics
        except Exception as e:
            logger.error(f"Error fetching topics by status {status}: {e}")
            return []
    
    def get_user_subscriptions(self, user_id: str) -> List[str]:
        """
        Get all topic subscriptions for a specific user.
        
        Args:
            user_id: User identifier
        
        Returns:
            List of subscribed topic names
        """
        try:
            with self.get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("""
                    SELECT t.topic_name 
                    FROM user_subscriptions us
                    JOIN topics t ON us.topic_id = t.topic_id
                    WHERE us.user_id = ? AND t.status = 'active'
                """, (user_id,))
                
                if self.db_type == 'sqlite':
                    topics = [row[0] for row in cursor.fetchall()]
                else:
                    topics = [row[0] for row in cursor.fetchall()]
                
                logger.info(f"User {user_id} has {len(topics)} active subscriptions")
                return topics
        except Exception as e:
            logger.error(f"Error fetching user subscriptions: {e}")
            return []
    
    def subscribe_user_to_topic(self, user_id: str, topic_name: str) -> bool:
        """
        Subscribe a user to a topic.
        
        Args:
            user_id: User identifier
            topic_name: Name of the topic to subscribe to
        
        Returns:
            True if subscription successful, False otherwise
        """
        try:
            with self.get_connection() as conn:
                cursor = conn.cursor()
                
                # First, get the topic_id
                cursor.execute(
                    "SELECT topic_id FROM topics WHERE topic_name = ? AND status = 'active'",
                    (topic_name,)
                )
                result = cursor.fetchone()
                
                if not result:
                    logger.warning(f"Topic {topic_name} not found or not active")
                    return False
                
                topic_id = result[0]
                
                # Check if subscription already exists
                cursor.execute("""
                    SELECT 1 FROM user_subscriptions 
                    WHERE user_id = ? AND topic_id = ?
                """, (user_id, topic_id))
                
                if cursor.fetchone():
                    logger.info(f"User {user_id} already subscribed to {topic_name}")
                    return True
                
                # Insert subscription
                cursor.execute("""
                    INSERT INTO user_subscriptions (user_id, topic_id)
                    VALUES (?, ?)
                """, (user_id, topic_id))
                
                conn.commit()
                logger.info(f"User {user_id} subscribed to {topic_name}")
                return True
                
        except Exception as e:
            logger.error(f"Error subscribing user to topic: {e}")
            return False
    
    def unsubscribe_user_from_topic(self, user_id: str, topic_name: str) -> bool:
        """
        Unsubscribe a user from a topic.
        
        Args:
            user_id: User identifier
            topic_name: Name of the topic to unsubscribe from
        
        Returns:
            True if unsubscription successful, False otherwise
        """
        try:
            with self.get_connection() as conn:
                cursor = conn.cursor()
                
                # Get the topic_id
                cursor.execute(
                    "SELECT topic_id FROM topics WHERE topic_name = ?",
                    (topic_name,)
                )
                result = cursor.fetchone()
                
                if not result:
                    logger.warning(f"Topic {topic_name} not found")
                    return False
                
                topic_id = result[0]
                
                # Delete subscription
                cursor.execute("""
                    DELETE FROM user_subscriptions 
                    WHERE user_id = ? AND topic_id = ?
                """, (user_id, topic_id))
                
                conn.commit()
                logger.info(f"User {user_id} unsubscribed from {topic_name}")
                return True
                
        except Exception as e:
            logger.error(f"Error unsubscribing user from topic: {e}")
            return False
    
    def get_all_users(self) -> List[str]:
        """
        Get all unique user IDs from subscriptions.
        
        Returns:
            List of user IDs
        """
        try:
            with self.get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("SELECT DISTINCT user_id FROM user_subscriptions")
                
                users = [row[0] for row in cursor.fetchall()]
                return users
        except Exception as e:
            logger.error(f"Error fetching users: {e}")
            return []
    
    def get_topic_details(self, topic_name: str) -> Optional[Dict]:
        """
        Get detailed information about a specific topic.
        
        Args:
            topic_name: Name of the topic
        
        Returns:
            Dictionary with topic details or None if not found
        """
        try:
            with self.get_connection() as conn:
                cursor = conn.cursor()
                cursor.execute("""
                    SELECT topic_id, topic_name, status, created_at 
                    FROM topics 
                    WHERE topic_name = ?
                """, (topic_name,))
                
                result = cursor.fetchone()
                if not result:
                    return None
                
                if self.db_type == 'sqlite':
                    return dict(result)
                else:
                    columns = [desc[0] for desc in cursor.description]
                    return dict(zip(columns, result))
                
        except Exception as e:
            logger.error(f"Error fetching topic details: {e}")
            return None
