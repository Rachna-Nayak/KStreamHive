"""
Configuration Module for Consumer Node
Manages Kafka and Database connection settings
"""

import os
from typing import Dict, Any
import json


class Config:
    """
    Configuration class for the consumer node.
    Can be initialized from environment variables or a config file.
    """
    
    # Kafka Configuration
    KAFKA_BOOTSTRAP_SERVERS = os.getenv('KAFKA_BOOTSTRAP_SERVERS', 'localhost:9092')
    KAFKA_AUTO_OFFSET_RESET = os.getenv('KAFKA_AUTO_OFFSET_RESET', 'earliest')
    KAFKA_ENABLE_AUTO_COMMIT = os.getenv('KAFKA_ENABLE_AUTO_COMMIT', 'True').lower() == 'true'
    KAFKA_GROUP_ID_PREFIX = os.getenv('KAFKA_GROUP_ID_PREFIX', 'consumer_group')
    KAFKA_SESSION_TIMEOUT_MS = int(os.getenv('KAFKA_SESSION_TIMEOUT_MS', '10000'))
    KAFKA_MAX_POLL_RECORDS = int(os.getenv('KAFKA_MAX_POLL_RECORDS', '500'))
    
    # Database Configuration
    DB_TYPE = os.getenv('DB_TYPE', 'sqlite')  # 'sqlite' or 'mysql'
    
    # SQLite Configuration
    SQLITE_DB_PATH = os.getenv('SQLITE_DB_PATH', 'streaming_platform.db')
    
    # MySQL Configuration
    MYSQL_HOST = os.getenv('MYSQL_HOST', 'localhost')
    MYSQL_PORT = int(os.getenv('MYSQL_PORT', '3306'))
    MYSQL_USER = os.getenv('MYSQL_USER', 'root')
    MYSQL_PASSWORD = os.getenv('MYSQL_PASSWORD', '')
    MYSQL_DATABASE = os.getenv('MYSQL_DATABASE', 'streaming_platform')
    
    # Consumer Configuration
    TOPIC_REFRESH_INTERVAL = int(os.getenv('TOPIC_REFRESH_INTERVAL', '10'))  # seconds
    CONSUMER_POLL_TIMEOUT = float(os.getenv('CONSUMER_POLL_TIMEOUT', '1.0'))  # seconds
    MAX_CONSUMER_THREADS = int(os.getenv('MAX_CONSUMER_THREADS', '10'))
    
    # Logging Configuration
    LOG_LEVEL = os.getenv('LOG_LEVEL', 'INFO')
    LOG_FORMAT = os.getenv(
        'LOG_FORMAT',
        '%(asctime)s - %(name)s - %(levelname)s - [%(filename)s:%(lineno)d] - %(message)s'
    )
    LOG_FILE = os.getenv('LOG_FILE', 'consumer.log')
    
    @classmethod
    def get_kafka_config(cls) -> Dict[str, Any]:
        """
        Get Kafka consumer configuration as a dictionary.
        
        Returns:
            Dictionary of Kafka configuration parameters
        """
        return {
            'bootstrap_servers': cls.KAFKA_BOOTSTRAP_SERVERS.split(','),
            'auto_offset_reset': cls.KAFKA_AUTO_OFFSET_RESET,
            'enable_auto_commit': cls.KAFKA_ENABLE_AUTO_COMMIT,
            'session_timeout_ms': cls.KAFKA_SESSION_TIMEOUT_MS,
            'max_poll_records': cls.KAFKA_MAX_POLL_RECORDS,
        }
    
    @classmethod
    def get_db_config(cls) -> Dict[str, Any]:
        """
        Get database configuration as a dictionary.
        
        Returns:
            Dictionary of database configuration parameters
        """
        if cls.DB_TYPE == 'sqlite':
            return {
                'db_type': 'sqlite',
                'db_path': cls.SQLITE_DB_PATH
            }
        elif cls.DB_TYPE == 'mysql':
            return {
                'db_type': 'mysql',
                'host': cls.MYSQL_HOST,
                'port': cls.MYSQL_PORT,
                'user': cls.MYSQL_USER,
                'password': cls.MYSQL_PASSWORD,
                'database': cls.MYSQL_DATABASE
            }
        else:
            raise ValueError(f"Unsupported database type: {cls.DB_TYPE}")
    
    @classmethod
    def load_from_file(cls, config_file: str):
        """
        Load configuration from a JSON file.
        
        Args:
            config_file: Path to configuration JSON file
        """
        try:
            with open(config_file, 'r') as f:
                config_data = json.load(f)
            
            # Update Kafka settings
            if 'kafka' in config_data:
                kafka_config = config_data['kafka']
                cls.KAFKA_BOOTSTRAP_SERVERS = kafka_config.get('bootstrap_servers', cls.KAFKA_BOOTSTRAP_SERVERS)
                cls.KAFKA_AUTO_OFFSET_RESET = kafka_config.get('auto_offset_reset', cls.KAFKA_AUTO_OFFSET_RESET)
                cls.KAFKA_ENABLE_AUTO_COMMIT = kafka_config.get('enable_auto_commit', cls.KAFKA_ENABLE_AUTO_COMMIT)
                cls.KAFKA_GROUP_ID_PREFIX = kafka_config.get('group_id_prefix', cls.KAFKA_GROUP_ID_PREFIX)
                cls.KAFKA_SESSION_TIMEOUT_MS = kafka_config.get('session_timeout_ms', cls.KAFKA_SESSION_TIMEOUT_MS)
                cls.KAFKA_MAX_POLL_RECORDS = kafka_config.get('max_poll_records', cls.KAFKA_MAX_POLL_RECORDS)
            
            # Update Database settings
            if 'database' in config_data:
                db_config = config_data['database']
                cls.DB_TYPE = db_config.get('type', cls.DB_TYPE)
                
                if cls.DB_TYPE == 'sqlite':
                    cls.SQLITE_DB_PATH = db_config.get('db_path', cls.SQLITE_DB_PATH)
                elif cls.DB_TYPE == 'mysql':
                    cls.MYSQL_HOST = db_config.get('host', cls.MYSQL_HOST)
                    cls.MYSQL_PORT = db_config.get('port', cls.MYSQL_PORT)
                    cls.MYSQL_USER = db_config.get('user', cls.MYSQL_USER)
                    cls.MYSQL_PASSWORD = db_config.get('password', cls.MYSQL_PASSWORD)
                    cls.MYSQL_DATABASE = db_config.get('database', cls.MYSQL_DATABASE)
            
            # Update Consumer settings
            if 'consumer' in config_data:
                consumer_config = config_data['consumer']
                cls.TOPIC_REFRESH_INTERVAL = consumer_config.get('topic_refresh_interval', cls.TOPIC_REFRESH_INTERVAL)
                cls.CONSUMER_POLL_TIMEOUT = consumer_config.get('poll_timeout', cls.CONSUMER_POLL_TIMEOUT)
                cls.MAX_CONSUMER_THREADS = consumer_config.get('max_threads', cls.MAX_CONSUMER_THREADS)
            
            # Update Logging settings
            if 'logging' in config_data:
                log_config = config_data['logging']
                cls.LOG_LEVEL = log_config.get('level', cls.LOG_LEVEL)
                cls.LOG_FILE = log_config.get('file', cls.LOG_FILE)
            
            print(f"Configuration loaded from {config_file}")
        
        except FileNotFoundError:
            print(f"Config file {config_file} not found. Using default settings.")
        except json.JSONDecodeError as e:
            print(f"Error parsing config file: {e}. Using default settings.")
    
    @classmethod
    def save_template(cls, output_file: str = 'consumer_config.json'):
        """
        Save a configuration template file.
        
        Args:
            output_file: Path to save the configuration template
        """
        template = {
            "kafka": {
                "bootstrap_servers": cls.KAFKA_BOOTSTRAP_SERVERS,
                "auto_offset_reset": cls.KAFKA_AUTO_OFFSET_RESET,
                "enable_auto_commit": cls.KAFKA_ENABLE_AUTO_COMMIT,
                "group_id_prefix": cls.KAFKA_GROUP_ID_PREFIX,
                "session_timeout_ms": cls.KAFKA_SESSION_TIMEOUT_MS,
                "max_poll_records": cls.KAFKA_MAX_POLL_RECORDS
            },
            "database": {
                "type": cls.DB_TYPE,
                "sqlite": {
                    "db_path": cls.SQLITE_DB_PATH
                },
                "mysql": {
                    "host": cls.MYSQL_HOST,
                    "port": cls.MYSQL_PORT,
                    "user": cls.MYSQL_USER,
                    "password": cls.MYSQL_PASSWORD,
                    "database": cls.MYSQL_DATABASE
                }
            },
            "consumer": {
                "topic_refresh_interval": cls.TOPIC_REFRESH_INTERVAL,
                "poll_timeout": cls.CONSUMER_POLL_TIMEOUT,
                "max_threads": cls.MAX_CONSUMER_THREADS
            },
            "logging": {
                "level": cls.LOG_LEVEL,
                "file": cls.LOG_FILE
            }
        }
        
        with open(output_file, 'w') as f:
            json.dump(template, f, indent=4)
        
        print(f"Configuration template saved to {output_file}")


# Create a default config template if this module is run directly
if __name__ == '__main__':
    Config.save_template()
    print("Default configuration template created!")
