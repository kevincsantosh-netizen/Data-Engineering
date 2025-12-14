# dags/config.py - Configuration Management

import os
from dataclasses import dataclass
from typing import Dict

@dataclass
class DatabaseConfig:
    """Database connection configuration"""
    
    # PostgreSQL
    POSTGRES_HOST: str = os.getenv("POSTGRES_HOST", "postgres")
    POSTGRES_PORT: int = int(os.getenv("POSTGRES_PORT", "5432"))
    POSTGRES_USER: str = os.getenv("POSTGRES_USER", "postgres")
    POSTGRES_PASSWORD: str = os.getenv("POSTGRES_PASSWORD", "password")
    POSTGRES_DB: str = os.getenv("POSTGRES_DB", "airflow_etl_db")
    
    # MySQL (SQL DB)
    MYSQL_HOST: str = os.getenv("MYSQL_HOST", "mysql")
    MYSQL_PORT: int = int(os.getenv("MYSQL_PORT", "3306"))
    MYSQL_USER: str = os.getenv("MYSQL_USER", "root")
    MYSQL_PASSWORD: str = os.getenv("MYSQL_PASSWORD", "password")  # This is MYSQL_ROOT_PASSWORD
    MYSQL_DB: str = os.getenv("MYSQL_DB", "etl_db")
    
    # Elasticsearch
    ELASTICSEARCH_HOST: str = os.getenv("ELASTICSEARCH_HOST", "elasticsearch")
    ELASTICSEARCH_PORT: int = int(os.getenv("ELASTICSEARCH_PORT", "9200"))
    ELASTICSEARCH_INDEX: str = os.getenv("ELASTICSEARCH_INDEX", "transactions_index")
    ELASTICSEARCH_USER: str = os.getenv("ELASTICSEARCH_USER", "")
    ELASTICSEARCH_PASSWORD: str = os.getenv("ELASTICSEARCH_PASSWORD", "")
    
    # PySpark
    SPARK_APP_NAME: str = "MultiDBETL"
    SPARK_MASTER: str = os.getenv("SPARK_MASTER", "local[*]")
    
    @property
    def postgres_jdbc_url(self) -> str:
        return f"jdbc:postgresql://{self.POSTGRES_HOST}:{self.POSTGRES_PORT}/{self.POSTGRES_DB}"
    
    @property
    def postgres_properties(self) -> Dict[str, str]:
        return {
            "user": self.POSTGRES_USER,
            "password": self.POSTGRES_PASSWORD,
            "driver": "org.postgresql.Driver"
        }
    
    @property
    def mysql_jdbc_url(self) -> str:
        return f"jdbc:mysql://{self.MYSQL_HOST}:{self.MYSQL_PORT}/{self.MYSQL_DB}"
    
    @property
    def mysql_properties(self) -> Dict[str, str]:
        return {
            "user": self.MYSQL_USER,
            "password": self.MYSQL_PASSWORD,
            "driver": "com.mysql.cj.jdbc.Driver"
        }
    
    @property
    def elasticsearch_url(self) -> str:
        protocol = "https" if self.ELASTICSEARCH_USER else "http"
        auth = f"{self.ELASTICSEARCH_USER}:{self.ELASTICSEARCH_PASSWORD}@" if self.ELASTICSEARCH_USER else ""
        return f"{protocol}://{auth}{self.ELASTICSEARCH_HOST}:{self.ELASTICSEARCH_PORT}"


@dataclass
class ETLConfig:
    """ETL Pipeline configuration"""
    
    # Deletion Policy
    INACTIVE_USER_THRESHOLD: int = int(os.getenv("INACTIVE_USER_THRESHOLD", "10"))
    
    # Data paths
    RAW_DATA_PATH: str = "/tmp/airflow_etl/raw_data"
    TRANSFORMED_DATA_PATH: str = "/tmp/airflow_etl/transformed_data"
    
    # Processing settings
    ONLY_COMPLETED_TRANSACTIONS: bool = True
    PARTITION_BY_COLUMNS: list = None
    
    def __post_init__(self):
        if self.PARTITION_BY_COLUMNS is None:
            self.PARTITION_BY_COLUMNS = ["year", "month"]
    
    def get_deletion_policy_description(self) -> str:
        return f"Delete all records where user_id < {self.INACTIVE_USER_THRESHOLD}"