# dags/utils/spark_utils.py

import logging
from typing import Optional, Dict, List
from pyspark.sql import SparkSession, DataFrame

logger = logging.getLogger(__name__)


class SparkSessionManager:
    """Manages PySpark session creation"""
    
    _session: Optional[SparkSession] = None
    
    @staticmethod
    def get_session(app_name: str = "ETL_Pipeline", master: str = "local[*]") -> SparkSession:
        """Get or create a SparkSession with PostgreSQL and MySQL JDBC drivers"""
        if SparkSessionManager._session is None:
            builder = SparkSession.builder \
                .appName(app_name) \
                .master(master) \
                .config("spark.sql.adaptive.enabled", "true") \
                .config("spark.jars.packages", "org.postgresql:postgresql:42.6.0")
            
            SparkSessionManager._session = builder.getOrCreate()
            logger.info(f"Created SparkSession: {app_name} with PostgreSQL and MySQL JDBC drivers")
        
        return SparkSessionManager._session
    
    @staticmethod
    def stop_session() -> None:
        """Stop the SparkSession"""
        if SparkSessionManager._session is not None:
            SparkSessionManager._session.stop()
            SparkSessionManager._session = None
            logger.info("SparkSession stopped")


class DataFrameUtils:
    """Utility functions for DataFrame operations"""
    
    @staticmethod
    def read_parquet(spark: SparkSession, path: str) -> DataFrame:
        """Read Parquet file"""
        try:
            df = spark.read.parquet(path)
            logger.info(f"Read {df.count()} rows from {path}")
            return df
        except Exception as e:
            logger.error(f"Failed to read {path}: {str(e)}")
            raise
    
    @staticmethod
    def write_parquet(df: DataFrame, path: str, mode: str = "overwrite") -> None:
        """Write DataFrame to Parquet"""
        try:
            df.coalesce(1).write.mode(mode).parquet(path)
            logger.info(f"Wrote {df.count()} rows to {path}")
        except Exception as e:
            logger.error(f"Failed to write to {path}: {str(e)}")
            raise
    
    @staticmethod
    def data_quality_summary(df: DataFrame) -> Dict:
        """Generate data quality metrics"""
        summary = {
            "total_rows": df.count(),
            "total_columns": len(df.columns),
            "columns": df.columns,
            "null_counts": {}
        }
        
        for col in df.columns:
            null_count = df.filter(df[col].isNull()).count()
            summary["null_counts"][col] = null_count
        
        return summary
    
    @staticmethod
    def write_to_postgres(
        spark: SparkSession,
        df: DataFrame,
        jdbc_url: str,
        table: str,
        properties: Dict[str, str],
        mode: str = "append"
    ) -> None:
        """Write DataFrame to PostgreSQL using JDBC"""
        try:
            df.write \
                .mode(mode) \
                .jdbc(url=jdbc_url, table=table, properties=properties)
            logger.info(f"Successfully wrote {df.count()} rows to PostgreSQL table: {table}")
        except Exception as e:
            logger.error(f"Failed to write to PostgreSQL: {str(e)}")
            raise
    
    @staticmethod
    def read_from_postgres(
        spark: SparkSession,
        jdbc_url: str,
        table: str,
        properties: Dict[str, str]
    ) -> DataFrame:
        """Read data from PostgreSQL using JDBC"""
        try:
            df = spark.read.jdbc(url=jdbc_url, table=table, properties=properties)
            logger.info(f"Read {df.count()} rows from PostgreSQL table: {table}")
            return df
        except Exception as e:
            logger.error(f"Failed to read from PostgreSQL: {str(e)}")
            raise
    
    @staticmethod
    def write_to_mysql(
        spark: SparkSession,
        df: DataFrame,
        jdbc_url: str,
        table: str,
        properties: Dict[str, str],
        mode: str = "append"
    ) -> None:
        """Write DataFrame to MySQL using JDBC"""
        try:
            df.write \
                .mode(mode) \
                .jdbc(url=jdbc_url, table=table, properties=properties)
            logger.info(f"Successfully wrote {df.count()} rows to MySQL table: {table}")
        except Exception as e:
            logger.error(f"Failed to write to MySQL: {str(e)}")
            raise
    
    @staticmethod
    def read_from_mysql(
        spark: SparkSession,
        jdbc_url: str,
        table: str,
        properties: Dict[str, str]
    ) -> DataFrame:
        """Read data from MySQL using JDBC"""
        try:
            df = spark.read.jdbc(url=jdbc_url, table=table, properties=properties)
            logger.info(f"Read {df.count()} rows from MySQL table: {table}")
            return df
        except Exception as e:
            logger.error(f"Failed to read from MySQL: {str(e)}")
            raise